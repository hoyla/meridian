"""GACC + Eurostat trade-statistics scraper.

GACC path: walks customs.gov.cn index pages, snapshots each release page,
parses tables into structured observations, and persists them with versioning
so successive scrapes surface revisions rather than silently overwriting.

Eurostat path: downloads the monthly bulk 7z, stream-decompresses + filters,
aggregates by (reporter, partner, hs, flow), and persists the same way.

Usage:
    python scrape.py                                    # walk all configured GACC index URLs
    python scrape.py --url <url>                        # one-shot GACC fetch (index OR release URL)
    python scrape.py --eurostat-period YYYY-MM          # one-shot Eurostat month (default: partner=CN)
    python scrape.py --eurostat-period YYYY-MM --partner XX [--partner YY]
    python scrape.py --dry-run                          # fetch + parse but don't write to DB
"""

import argparse
import contextlib
import dataclasses
import logging
import os
from datetime import date, datetime, timezone
from typing import Any

from dotenv import load_dotenv

import anomalies
import api_client
import briefing_pack
import db
import eurostat
import fx
import gacc_cn
import hmrc
import labels
import llm_framing
import lookups
import parse
import periodic
import release_calendar
import sheets_export

load_dotenv()
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger(__name__)


# Index URLs and the release_kind their links represent.
# `preliminary.html` serves the current year (the year picker reflects 2026
# at time of writing); `preliminaryYYYY.html` serves the historical year-
# specific archive. GACC publishes year archives back to 2018.
SEED_INDEXES: list[tuple[str, str]] = [
    ("http://english.customs.gov.cn/statics/report/preliminary.html", "preliminary"),
    *(
        (f"http://english.customs.gov.cn/statics/report/preliminary{y}.html", "preliminary")
        for y in range(2018, 2026)
    ),
]


def _is_index_url(url: str) -> bool:
    return "/statics/report/preliminary" in url.lower() or "/statics/report/monthly" in url.lower()


def scrape_index(
    url: str, release_kind: str, dry_run: bool = False,
    *, force_refetch: bool = False,
) -> None:
    log.info("Fetching index %s", url)
    response = api_client.fetch(url)
    discovered = api_client.discover_release_urls(response.content, url)
    log.info("Discovered %d release links from %s", len(discovered), url)
    for rel in discovered:
        expected_period = None
        if rel.get("year") and rel.get("month"):
            expected_period = date(rel["year"], rel["month"], 1)
        scrape_release(
            rel["url"], release_kind=release_kind, dry_run=dry_run,
            expected_currency=rel.get("currency"),
            expected_period=expected_period,
            force_refetch=force_refetch,
        )


def scrape_release(
    url: str, release_kind: str = "preliminary", dry_run: bool = False,
    *, expected_currency: str | None = None,
    expected_period: date | None = None,
    force_refetch: bool = False,
) -> None:
    if not force_refetch and not dry_run:
        prior = db.gacc_release_url_already_processed(url)
        if prior is not None:
            log.info("Skipping %s (already %s; --force-refetch to retry)", url, prior)
            return
    log.info("Fetching release %s", url)
    run_id = db.start_run(url) if not dry_run else None
    try:
        response = api_client.fetch(url)
        if not dry_run:
            db.save_snapshot(run_id, response)
        result = parse.parse_response(
            response,
            expected_currency=expected_currency,
            expected_period=expected_period,
        )
        meta = result.metadata
        log.info(
            "Parsed %d observations from section %d (%s, %s)",
            len(result.observations), meta.section_number, meta.currency, meta.period.isoformat(),
        )
        if not result.observations:
            # A GACC page that fetched (HTTP 200) and parsed without raising
            # but yielded ZERO observations is not a benign "no data yet"
            # state: GACC publishes a release only once the table exists. An
            # empty parse almost always means the structural row detector
            # skipped every row because the column layout drifted —
            # _parse_section_4_by_country keeps only <tr>s with exactly the
            # expected cell count, so one added or removed column zeroes the
            # whole parse; _parse_section_1_totals returns nothing when it
            # cannot vouch for the headline table. Record a FAILURE
            # and create NO release row, matching the Eurostat/HMRC contract of
            # never writing a release on an empty parse. A phantom release here
            # reads as "new data" to the overdue-release alert and feeds a
            # silently-missing month to the YoY analysers (the partial_window
            # bias the Jan/Feb fix addressed) — all under a green "success".
            # status='failed' (not 'no_parser'/'success') also lets the next
            # walk retry, since gacc_release_url_already_processed skips failed.
            msg = (
                f"GACC parse yielded 0 observations for section {meta.section_number} "
                f"({meta.currency}, {meta.period.isoformat()}) — likely an upstream "
                f"column-layout change; recording failed, no release row created"
            )
            log.error(msg)
            if not dry_run:
                db.finish_run(run_id, status="failed", error_message=msg)
            return
        floor_reason = parse.release_floor_check(result.observations, meta)
        if floor_reason:
            # A parse can clear the empty guard yet still be *partial* — some
            # rows dropped by column-layout drift, or a truncated preliminary
            # table — which the YoY analysers would read as a complete month
            # under a green "success". Same contract as the empty case above:
            # record failed, create NO release row, let the next walk retry
            # (gacc_release_url_already_processed skips 'failed').
            msg = (
                f"GACC section {meta.section_number} parse failed the plausibility "
                f"floor ({meta.currency}, {meta.period.isoformat()}): {floor_reason}. "
                f"Recording failed, no release row created."
            )
            log.error(msg)
            if not dry_run:
                db.finish_run(run_id, status="failed", error_message=msg)
            return
        if not dry_run:
            # Combined Jan+Feb cumulative releases get their own
            # release_kind so the natural-key on `releases`
            # (section, currency, period, release_kind) doesn't collide
            # with a hypothetical separate-February release for the same
            # year. The period anchor for both is 1 Feb.
            effective_kind = (
                "preliminary_jan_feb" if meta.is_jan_feb_combined
                else release_kind
            )
            release_id = db.find_or_create_gacc_release(meta, release_kind=effective_kind)
            counts = db.upsert_observations(run_id, release_id, result.observations)
            log.info("Persisted: %s", counts)
            db.finish_run(run_id, status="success", http_status=response.status_code)
    except NotImplementedError as e:
        # Includes parse.UnparseableReleasePage (unrecognised title / a section-4
        # page with no table) — pages we have no parser for. Terminal 'no_parser'
        # so the walk stops retrying and the held-back alert stays quiet.
        log.warning("No parser for %s: %s", url, e)
        if run_id is not None:
            db.finish_run(run_id, status="no_parser", error_message=str(e))
    except parse.CurrencyUnitMismatch as e:
        # The release-184 currency/unit floor fired. If a live release already
        # covers this cell, the bad page is a duplicate superseded by its
        # canonical sibling — retire it 'no_parser' (terminal, not re-alerted)
        # rather than 'failed'. Only a mismatch with NO live sibling is a
        # genuine held-back release worth surfacing as 'failed'.
        superseded = db.gacc_release_exists(e.section, e.period, e.currency)
        status = "no_parser" if superseded else "failed"
        log.warning(
            "GACC currency/unit mismatch for %s (%s): recording %s — %s",
            url, "superseded by canonical sibling" if superseded
            else "no live sibling, genuine held-back release", status, e,
        )
        if run_id is not None:
            db.finish_run(run_id, status=status, error_message=str(e))
    except Exception as e:
        log.exception("Scrape failed for %s", url)
        if run_id is not None:
            db.finish_run(run_id, status="failed", error_message=str(e))


def _observation_values(observations: list[dict[str, Any]]) -> dict[tuple, Any]:
    """The values a parse yielded, keyed by the same dimensions
    db.upsert_observations versions on. Used to tell whether two pages for
    one release print the same figures."""
    return {
        (
            o.get("period_kind"), o.get("flow"), o.get("partner_country"),
            o.get("hs_code"), o.get("commodity_label"),
        ): (o.get("value"), o.get("quantity"))
        for o in observations
    }


def replay_gacc_snapshots(
    dry_run: bool = False, *, outcomes: list[dict[str, Any]] | None = None,
) -> dict[str, int]:
    """Re-parse stored GACC snapshots for URLs whose latest terminal run is
    'no_parser', persisting releases + observations for any page a
    newly-shipped parser now understands. Zero requests to GACC — the bytes
    come from `source_snapshots` (newest snapshot per URL). Built for the
    section-5/6 commodity parser backfill
    (dev_notes/2026-07-14-gacc-commodity-highlights.md), reused for the
    section-1 headline totals
    (dev_notes/2026-12-16-comparative-facts-and-published-figures.md), and
    generic: any future parser addition can reuse it instead of
    --force-refetch's thousands of live re-fetches.

    Contract: writes DB rows ONLY on a fully-successful parse (release +
    observations + a fresh 'success' scrape_run for provenance; its
    http_status stays NULL, marking it a replay). Pages that still raise
    UnparseableReleasePage/NotImplementedError are skipped silently — the
    existing terminal 'no_parser' row remains authoritative, so the walker's
    skip-guard behaviour is unchanged. Pages that now parse but trip the
    plausibility floor (or yield zero observations) are logged + counted but
    NOT recorded as 'failed': flipping a stable terminal state would put the
    URL back on the live walker's retry path every walk, churning fetches
    against a static page. Floor-fails in the summary are an investigate-by-
    hand signal. Idempotent: replayed successes are terminal, so a re-run
    skips them (same guard as the walker).

    Dollar headline pages (section 1) are held back, counted under
    `needs_migration` and named in the inventory, on a database whose unit
    constraint does not yet accept their unit. Nothing is written for them
    and their terminal state is left alone, so the replay picks them up once
    the migration is applied.

    Order of persistence. Every page is parsed first, then persisted sorted by
    (section, currency, period, publication date, first fetch, URL). GACC
    sometimes posts a second page for a release it has already published;
    db.upsert_observations versions a changed value in the order it sees the
    pages, so the later-published page must be applied last for the highest
    `version_seen` to be the newest figure. (URL order, which this function
    used until 2026-12-16, is UUID order and says nothing about recency.)

    `outcomes`, when a list is passed, receives one dict per stored page the
    parser recognised or tripped on — url, snapshot_id, outcome, section,
    currency, period, release_kind, publication_date, detail — so the caller
    can print an inventory (`format_replay_inventory`). Pages that simply
    still have no parser are counted, not listed."""
    counts = {
        "urls_considered": 0, "parsed": 0, "persisted": 0,
        "still_no_parser": 0, "skipped_missing_title_fields": 0,
        "currency_unit_mismatch": 0,
        "floor_failed": 0, "empty_parse": 0, "errored": 0,
        "needs_migration": 0,
    }

    def _note(url, snapshot_id, outcome, meta=None, detail=None) -> None:
        if outcomes is None:
            return
        outcomes.append({
            "url": url, "snapshot_id": snapshot_id, "outcome": outcome,
            "section": meta.section_number if meta else None,
            "currency": meta.currency if meta else None,
            "period": meta.period if meta else None,
            "release_kind": (
                None if meta is None
                else "preliminary_jan_feb" if meta.is_jan_feb_combined
                else "preliminary"
            ),
            "publication_date": meta.publication_date if meta else None,
            "detail": detail,
        })

    import psycopg2
    with psycopg2.connect(os.environ["DATABASE_URL"]) as conn, conn.cursor() as cur:
        # Newest snapshot per URL, restricted to URLs whose most recent
        # terminal disposition is 'no_parser' (mirrors
        # gacc_release_url_already_processed: 'success' wins over an older
        # 'no_parser'; 'failed' URLs stay the live walker's business).
        cur.execute(
            """
            WITH terminal AS (
                SELECT DISTINCT ON (source_url) source_url, status
                  FROM scrape_runs
                 WHERE source_url LIKE '%%english.customs.gov.cn/Statics/%%'
                   AND status IN ('success', 'no_parser')
              ORDER BY source_url, started_at DESC
            ),
            latest_snap AS (
                SELECT DISTINCT ON (s.url) s.url, s.id, s.content_bytes
                  FROM source_snapshots s
              ORDER BY s.url, s.fetched_at DESC
            ),
            first_fetch AS (
                SELECT url, MIN(fetched_at) AS first_fetched_at
                  FROM source_snapshots
              GROUP BY url
            )
            SELECT ls.url, ls.id, ls.content_bytes, ff.first_fetched_at
              FROM terminal t
              JOIN latest_snap ls ON ls.url = t.source_url
              JOIN first_fetch ff ON ff.url = ls.url
             WHERE t.status = 'no_parser'
          ORDER BY ls.url
            """
        )
        rows = cur.fetchall()
    counts["urls_considered"] = len(rows)
    log.info("Replay: %d no_parser GACC URLs with stored snapshots", len(rows))

    candidates: list[tuple[Any, ...]] = []
    for url, snapshot_id, content, first_fetched_at in rows:
        try:
            result = parse.parse_html(bytes(content), url)
        except NotImplementedError:
            # Still no parser for this page (sections 2/3, historical
            # shapes) — the existing no_parser row stays authoritative.
            counts["still_no_parser"] += 1
            continue
        except parse.CurrencyUnitMismatch as e:
            # The page's title and Unit row disagree. Not persisted; listed in
            # the inventory because, unlike the date-less titles below, this
            # is a page the parser recognised and refused.
            log.warning("Replay: currency/unit mismatch for %s (snapshot %d): %s",
                        url, snapshot_id, e)
            counts["currency_unit_mismatch"] += 1
            if outcomes is not None:
                outcomes.append({
                    "url": url, "snapshot_id": snapshot_id,
                    "outcome": "currency_unit_mismatch", "section": e.section,
                    "currency": e.currency, "period": e.period,
                    "release_kind": None, "publication_date": None,
                    "detail": str(e),
                })
            continue
        except ValueError as e:
            # 2018-era / annual-cumulative titles that omit the date or
            # currency: the live walker fills those from the parent index's
            # bulletin row (expected_currency/expected_period), context a
            # snapshot replay doesn't have. Verified 2026-07-14: all 183 such
            # pages are shapes we never ingest (by-trade-mode, January-December
            # annuals, Jan-2018 currency-less) — skipping loses nothing the
            # walker didn't already terminally skip. Counted, not listed in
            # the inventory.
            log.info("Replay: title lacks date/currency for %s (snapshot %d): %s",
                     url, snapshot_id, e)
            counts["skipped_missing_title_fields"] += 1
            continue
        except Exception as e:
            log.warning("Replay parse errored for %s (snapshot %d): %s",
                        url, snapshot_id, e)
            counts["errored"] += 1
            _note(url, snapshot_id, "errored", detail=str(e))
            continue

        meta = result.metadata
        counts["parsed"] += 1
        if not result.observations:
            log.warning("Replay: 0 observations for %s (section %d, %s, %s) — "
                        "not persisting", url, meta.section_number,
                        meta.currency, meta.period.isoformat())
            counts["empty_parse"] += 1
            _note(url, snapshot_id, "empty_parse", meta)
            continue
        floor_reason = parse.release_floor_check(result.observations, meta)
        if floor_reason:
            log.warning("Replay: floor rejected %s (section %d, %s, %s): %s — "
                        "not persisting", url, meta.section_number,
                        meta.currency, meta.period.isoformat(), floor_reason)
            counts["floor_failed"] += 1
            _note(url, snapshot_id, "floor_failed", meta, detail=floor_reason)
            continue
        candidates.append((url, snapshot_id, first_fetched_at, result))

    candidates.sort(key=lambda c: (
        c[3].metadata.section_number, c[3].metadata.currency,
        c[3].metadata.period, c[3].metadata.is_jan_feb_combined,
        c[3].metadata.publication_date or date.min, c[2], c[0],
    ))

    # Section 1 prints dollars in a unit the releases table refuses until
    # db.GACC_SECTION1_UNIT_MIGRATION is applied. Without this check each
    # dollar headline page would fail at insert: one stack trace and one
    # 'failed' run per page, about ninety of them. Hold them back and say why,
    # on a dry run too, so the inventory shows it before anything is written.
    hold_section1_usd = (
        any(c[3].metadata.section_number == 1 and c[3].metadata.currency == "USD"
            for c in candidates)
        and not db.gacc_section1_usd_unit_accepted()
    )

    # Values of the page already applied for each release key in this run, so
    # a second page for the same release can be reported as agreeing or not.
    applied: dict[tuple, dict[tuple, Any]] = {}
    for url, snapshot_id, _first_fetched_at, result in candidates:
        meta = result.metadata
        if hold_section1_usd and meta.section_number == 1 and meta.currency == "USD":
            counts["needs_migration"] += 1
            _note(url, snapshot_id, "needs_migration", meta,
                  detail=f"apply {db.GACC_SECTION1_UNIT_MIGRATION}, then replay again")
            continue
        log.info("Replay: parsed %d observations from %s (section %d, %s, %s)",
                 len(result.observations), url, meta.section_number,
                 meta.currency, meta.period.isoformat())
        effective_kind = (
            "preliminary_jan_feb" if meta.is_jan_feb_combined
            else "preliminary"
        )
        key = (meta.section_number, meta.currency, meta.period, effective_kind)
        values = _observation_values(result.observations)
        if key not in applied:
            detail = None
        elif applied[key] == values:
            detail = "second page for this release; same figures"
        else:
            n_diff = sum(1 for k, v in values.items() if applied[key].get(k) != v)
            detail = (f"second page for this release; {n_diff} figure(s) differ "
                      f"from the page applied before it")
        applied[key] = values
        if dry_run:
            counts["persisted"] += 1  # would-persist under --dry-run
            _note(url, snapshot_id, "would_persist", meta, detail)
            continue
        run_id = db.start_run(url)
        try:
            release_id = db.find_or_create_gacc_release(
                meta, release_kind=effective_kind)
            db.upsert_observations(run_id, release_id, result.observations)
            db.finish_run(run_id, status="success")
            counts["persisted"] += 1
            _note(url, snapshot_id, "persisted", meta, detail)
        except Exception as e:
            log.exception("Replay persist failed for %s", url)
            db.finish_run(run_id, status="failed", error_message=str(e))
            counts["errored"] += 1
            _note(url, snapshot_id, "errored", meta, detail=str(e))
    log.info("Replay summary: %s", counts)
    return counts


def format_replay_inventory(outcomes: list[dict[str, Any]]) -> str:
    """Plain-text inventory of a snapshot replay: for each (section, currency),
    which months the stored pages cover and which months inside that span are
    missing, then every page that needs a person's eye (a second page for a
    release, a floor rejection, an empty parse, an error). This is the count
    of stored pages by month that sets the window any 'record' can honestly
    be claimed over."""
    ok = [o for o in outcomes if o["outcome"] in ("persisted", "would_persist")]
    lines: list[str] = []
    groups: dict[tuple, list[dict[str, Any]]] = {}
    for o in ok:
        groups.setdefault((o["section"], o["currency"]), []).append(o)
    for (section, currency), items in sorted(groups.items()):
        months = sorted({o["period"] for o in items})
        first, last = months[0], months[-1]
        expected = []
        y, m = first.year, first.month
        while (y, m) <= (last.year, last.month):
            expected.append(date(y, m, 1))
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        combined_febs = {
            o["period"] for o in items if o["release_kind"] == "preliminary_jan_feb"
        }
        # A combined January-February release sits on February's row and
        # covers January too, so that January is not a gap.
        covered = set(months) | {date(p.year, 1, 1) for p in combined_febs}
        missing = [p for p in expected if p not in covered]
        lines.append(
            f"section {section} {currency}: {len(items)} page(s), "
            f"{len(months)} month(s), {first:%Y-%m} to {last:%Y-%m}"
            + (f", {len(combined_febs)} combined Jan-Feb" if combined_febs else "")
        )
        lines.append(
            "  missing inside that span: "
            + (", ".join(f"{p:%Y-%m}" for p in missing) if missing else "none")
        )
    held = [o for o in outcomes if o["outcome"] == "needs_migration"]
    if held:
        months = sorted({o["period"] for o in held})
        lines.append(
            f"NOT STORED: {len(held)} headline totals page(s) in dollars "
            f"({months[0]:%Y-%m} to {months[-1]:%Y-%m}). This database's unit "
            f"constraint predates the headline table. Apply "
            f"{db.GACC_SECTION1_UNIT_MIGRATION}, then run the replay again."
        )
    attention = [
        o for o in outcomes
        if o["outcome"] not in ("persisted", "would_persist", "needs_migration")
        or (o["detail"] and o["outcome"] != "needs_migration")
    ]
    if attention:
        lines.append("pages needing a look:")
        for o in sorted(attention, key=lambda o: (
            o["section"] or 0, o["currency"] or "", o["period"] or date.min, o["url"],
        )):
            where = (
                f"section {o['section']} {o['currency']} {o['period']:%Y-%m}"
                if o["period"] else "title not understood"
            )
            lines.append(
                f"  {o['outcome']}: {where} — {o['url']}"
                + (f" — {o['detail']}" if o["detail"] else "")
            )
    return "\n".join(lines) if lines else "nothing the parsers recognise"


@dataclasses.dataclass(frozen=True)
class IngestOutcome:
    """What a single-period ingest attempt did, so callers (notably
    `probe_source`) can map it to a routine_check_log result.

    status:
      success — rows ingested for the period
      absent  — the source hasn't published this period yet (no write)
      empty   — the file/response is present but held no rows for our filters
                (no release row created)
      noop    — already ingested; an idempotent no-op, not an error (the guard
                refused a duplicate re-ingest)
      skipped — a precondition was missing (e.g. HMRC FX rate absent)
      failed  — an exception during fetch/parse/persist
    """

    status: str
    rows: int = 0
    error: str | None = None


def scrape_eurostat(
    period: date,
    partners: set[str] | None = None,
    hs_prefixes: tuple[str, ...] | None = None,
    reporters: set[str] | None = None,
    dry_run: bool = False,
) -> IngestOutcome:
    """Fetch one Eurostat monthly bulk file, persist raw rows, aggregate, persist observations.

    The raw CSV rows are stored verbatim in `eurostat_raw_rows`; the aggregated
    per-cell observations in `observations` carry an FK array back to the raw
    rows so any aggregation can be audited or re-derived.

    Gated by a cheap existence probe: the bulk endpoint returns HTTP 200 with an
    HTML body for not-yet-published periods, so a blind download would feed
    garbage to py7zr. `bulk_file_exists` keys on the response headers instead;
    an unpublished period returns IngestOutcome("absent") without touching the DB.

    NB: we don't write the 44 MB raw 7z to source_snapshots — Eurostat bulk files
    are immutable per period (re-fetchable by URL) and storing them would inflate
    the DB. The release row's source_url is the audit trail.
    """
    url = eurostat.bulk_file_url(period)
    if not dry_run and not eurostat.bulk_file_exists(period):
        log.info("Eurostat bulk file for %s not published yet — skipping",
                 period.strftime("%Y-%m"))
        return IngestOutcome(status="absent")
    # Idempotency guard. The raw-row insert is append-only (no ON CONFLICT), so
    # re-ingesting a period/reporter already stored would duplicate it. Keep
    # re-ingest additive: in surgical mode (reporters given) drop those already
    # present; in whole-period mode refuse outright if anything is stored. A
    # genuine *revision* of stored values is separate, deeper work (delete +
    # observation FK re-derivation) — this guard only protects against dupes.
    if not dry_run:
        # Presence is scoped to the partner set being ingested — a new partner
        # (e.g. --partner US) into a period that already holds CN rows is NOT a
        # duplicate and must proceed.
        existing = db.eurostat_reporters_present_for_period(period, partners=partners)
        if reporters is None:
            if existing:
                log.info(
                    "Eurostat %s (partners=%s) already ingested (%d reporters "
                    "present) — skipping whole-period re-ingest to avoid "
                    "duplicate raw rows. Backfill a missing reporter with "
                    "--eurostat-reporter.",
                    period.strftime("%Y-%m"),
                    ",".join(sorted(partners)) if partners else "ANY",
                    len(existing))
                return IngestOutcome(status="noop")
        else:
            already = reporters & existing
            reporters = reporters - existing
            if already:
                log.info("Eurostat %s: skipping reporters already present: %s",
                         period.strftime("%Y-%m"), ",".join(sorted(already)))
            if not reporters:
                log.info("Eurostat %s: all requested reporters already present "
                         "— nothing to backfill", period.strftime("%Y-%m"))
                return IngestOutcome(status="noop")
    log.info("Fetching Eurostat bulk file for %s%s", period.strftime("%Y-%m"),
             f" (reporters={','.join(sorted(reporters))})" if reporters else "")
    run_id = db.start_run(url) if not dry_run else None
    try:
        response = eurostat.fetch_bulk_file(period)
        raw_rows = list(
            eurostat.iter_raw_rows(
                response.content, period, partners=partners,
                reporters=reporters, hs_prefixes=hs_prefixes
            )
        )
        log.info(
            "Fetched %d raw rows for %s (partners=%s, hs_prefixes=%s)",
            len(raw_rows), period.strftime("%Y-%m"),
            sorted(partners) if partners else "ANY",
            hs_prefixes or "ANY",
        )

        # A2 guard: the EU-27 analysers scope by EXCLUDING GB, trusting that the
        # only non-EU-27 declarant Eurostat ever ships is GB. Alert loudly if an
        # unknown reporter code appears, before it folds into EU-27 and inflates
        # a published number. Alert-only — we don't drop the rows (ingest broadly,
        # judge downstream); a human then adds a genuine new member to
        # eurostat.EU27_PARTNER_CODES or confirms the code stays out of scope.
        # Runs before the persist/dry-run branches so it surfaces in --dry-run too.
        surprise = eurostat.unexpected_reporters(r["reporter"] for r in raw_rows)
        if surprise:
            log.error(
                "Eurostat %s: unexpected reporter code(s) ingested: %s. The EU-27 "
                "analysers scope by excluding GB, so an unknown declarant (an "
                "EU/EU27_2020 aggregate row, a new member, a candidate country, or "
                "a special territory) is silently folded into EU-27 and would "
                "double-count or inflate it. Verify before trusting EU-27 figures "
                "for this period.",
                period.strftime("%Y-%m"), ", ".join(sorted(surprise)),
            )

        if dry_run:
            obs = list(eurostat.aggregate_to_observations(period, [(None, r) for r in raw_rows]))
            log.info("Dry run: would aggregate to %d observations", len(obs))
            return IngestOutcome(status="success", rows=len(raw_rows))

        if not raw_rows:
            # Published file but nothing matched our partner/HS filters. Don't
            # create an empty release — that would falsely advance max(period).
            log.info("Eurostat %s: 0 rows after filters — no release created",
                     period.strftime("%Y-%m"))
            db.finish_run(run_id, status="success", http_status=response.status_code)
            return IngestOutcome(status="empty")

        raw_ids = db.bulk_insert_eurostat_raw_rows(run_id, raw_rows)
        log.info("Inserted %d eurostat_raw_rows", len(raw_ids))
        observations = list(eurostat.aggregate_to_observations(period, list(zip(raw_ids, raw_rows))))
        log.info("Aggregated to %d observations", len(observations))
        release_id = db.find_or_create_eurostat_release(period, url)
        counts = db.upsert_observations(run_id, release_id, observations)
        log.info("Persisted: %s", counts)
        db.finish_run(run_id, status="success", http_status=response.status_code)
        return IngestOutcome(status="success", rows=len(raw_ids))
    except Exception as e:
        log.exception("Eurostat scrape failed for %s", period)
        if run_id is not None:
            db.finish_run(run_id, status="failed", error_message=str(e))
        return IngestOutcome(status="failed", error=str(e))


def _world_aggregate_hs_prefixes_from_hs_groups() -> tuple[str, ...]:
    """Read the active `hs_groups.hs_patterns` and convert them to the prefix
    set the bulk-file streamer can use, PLUS the all-goods `000TOTAL` aggregate.
    Each pattern ends with '%' (SQL LIKE convention); we strip the '%' to get a
    literal startswith prefix.

    The resulting tuple is passed to `iter_raw_rows(hs_prefixes=...)` which
    filters via `str.startswith` — so '2922%' becomes '2922' and '85044084%'
    becomes '85044084'. Eurostat product_nc is zero-padded to 8 chars, so a
    short prefix like '2922' matches every CN8 sub-code beneath HS chapter
    2922 as you'd expect.

    `000TOTAL` (the per-partner all-products aggregate row) is always included:
    its extra-EU sum is the denominator for the China all-goods-share metric
    (the dependency donut + trend, anomalies.detect_china_all_goods_share). It's
    cheap — one aggregate row per (reporter, flow) — and harmless to the
    per-group partner_share analyser, which filters on its own HS prefixes.
    """
    import psycopg2
    with psycopg2.connect(os.environ["DATABASE_URL"]) as conn, conn.cursor() as cur:
        cur.execute("SELECT hs_patterns FROM hs_groups")
        rows = cur.fetchall()
    prefixes: set[str] = {"000TOTAL"}
    for (patterns,) in rows:
        for p in (patterns or []):
            if p.endswith("%"):
                prefixes.add(p[:-1])
            else:
                prefixes.add(p)
    return tuple(sorted(prefixes))


def scrape_eurostat_world_totals(
    period: date,
    hs_prefixes: tuple[str, ...] | None = None,
    dry_run: bool = False,
) -> None:
    """Fetch one Eurostat monthly bulk file and populate
    `eurostat_world_aggregates` with all-partner sums per
    (reporter, product_nc, flow). Used as the denominator for the
    partner_share analyser (anomalies.detect_partner_share).

    Separate orchestrator from `scrape_eurostat` because the two have
    different filters: the per-partner ingest stores rows for CN/HK/MO
    only (storage-bounded); this one aggregates across all 246 partner
    codes Eurostat publishes for a focused HS-prefix subset.

    `hs_prefixes`: required in production usage (an unfiltered pass over
    all CN8 codes would balloon the aggregates table and is rarely the
    editorial need). Caller should pass the patterns from the active
    hs_groups set — see `db.list_hs_group_patterns_for_aggregates`.
    """
    url = eurostat.bulk_file_url(period)
    log.info(
        "Fetching Eurostat bulk file for world-aggregates pass (period=%s, hs_prefixes=%s)",
        period.strftime("%Y-%m"), hs_prefixes or "ANY",
    )
    run_id = db.start_run(url) if not dry_run else None
    try:
        response = eurostat.fetch_bulk_file(period)
        agg_rows = list(
            eurostat.aggregate_to_world_totals(
                response.content, period, hs_prefixes=hs_prefixes,
            )
        )
        log.info(
            "Aggregated to %d world-total rows for %s",
            len(agg_rows), period.strftime("%Y-%m"),
        )
        if dry_run:
            log.info("Dry run: would upsert %d world-aggregate rows", len(agg_rows))
            return
        n = db.bulk_upsert_eurostat_world_aggregates(run_id, agg_rows)
        log.info("Upserted %d eurostat_world_aggregates rows", n)
        db.finish_run(run_id, status="success", http_status=response.status_code)
    except Exception as e:
        log.exception("Eurostat world-aggregates scrape failed for %s", period)
        if run_id is not None:
            db.finish_run(run_id, status="failed", error_message=str(e))


# Hard cap on how many missing months one refresh will fetch. Each month is a
# full Comext bulk-file download; the cap stops a mis-seeded table (or a
# wiped one) from turning a routine run into a multi-year backfill.
WORLD_AGGREGATES_MAX_CATCHUP_MONTHS = 12


def _latest_world_aggregates_period() -> date | None:
    """The most recent period held in eurostat_world_aggregates, or None."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT MAX(period) FROM eurostat_world_aggregates")
        row = cur.fetchone()
    return row[0] if row else None


def ensure_world_aggregates_current() -> dict[str, Any]:
    """Bring `eurostat_world_aggregates` up to the latest ingested Eurostat
    period, fetching every month it is missing.

    Runs at the head of every `--periodic-run`. This exists because nothing
    refreshed the table: it is the denominator for `partner_share` and the
    China all-goods share (the dependency donut), it was loaded by hand via
    `--eurostat-world-aggregates-period`, and it froze twice in 2026 (Mar/Apr
    for four months, then August) while the analysers quietly re-confirmed
    their old windows and releases shipped share figures a month or more
    behind the rest of the page. Same failure class as the FX freeze that
    `fx.ensure_recent_rates` closed.

    Idempotent: a table already at the latest Eurostat period costs two
    MAX() queries and no network. Best-effort: `scrape_eurostat_world_totals`
    logs and swallows fetch failures, and periodic.run_periodic's staleness
    check then reports the table as behind rather than letting it pass
    silently. An empty table is left alone — seeding history is a deliberate
    manual act, not something a routine run should start.

    Returns {'status': ..., 'filled': [YYYY-MM, ...], 'latest': YYYY-MM|None}.
    """
    latest_eurostat = _latest_release_period("eurostat")
    latest_world = _latest_world_aggregates_period()
    out: dict[str, Any] = {
        "status": "current", "filled": [],
        "latest": latest_world.strftime("%Y-%m") if latest_world else None,
    }
    if latest_eurostat is None or latest_world is None:
        out["status"] = "skipped_no_anchor"
        return out
    missing: list[date] = []
    p = release_calendar.next_period(latest_world)
    while p <= latest_eurostat:
        missing.append(p)
        p = release_calendar.next_period(p)
    if not missing:
        return out
    if len(missing) > WORLD_AGGREGATES_MAX_CATCHUP_MONTHS:
        log.warning(
            "eurostat_world_aggregates is %d months behind Eurostat (%s vs %s) "
            "— more than the %d-month catch-up cap; fetching only the most "
            "recent %d. Backfill the rest with --eurostat-world-aggregates-period.",
            len(missing), latest_world.strftime("%Y-%m"),
            latest_eurostat.strftime("%Y-%m"),
            WORLD_AGGREGATES_MAX_CATCHUP_MONTHS, WORLD_AGGREGATES_MAX_CATCHUP_MONTHS,
        )
        missing = missing[-WORLD_AGGREGATES_MAX_CATCHUP_MONTHS:]
    hs_prefixes = _world_aggregate_hs_prefixes_from_hs_groups()
    for period in missing:
        log.info("World-aggregates refresh: fetching %s", period.strftime("%Y-%m"))
        scrape_eurostat_world_totals(period, hs_prefixes=hs_prefixes)
        out["filled"].append(period.strftime("%Y-%m"))
    latest_after = _latest_world_aggregates_period()
    out["latest"] = latest_after.strftime("%Y-%m") if latest_after else None
    out["status"] = (
        "refreshed" if latest_after and latest_after >= latest_eurostat
        else "still_behind"
    )
    return out


def ensure_eurostat_current_totals(*, force: bool = False) -> dict[str, Any]:
    """Read Eurostat's current headline series for EU-27 trade with China
    when a read is due, and keep it as a new version if it differs from every
    version held (eurostat_current.py).

    Runs at the head of every `--periodic-run` and of the poller's export
    cycle, before the analysers. It exists because Meridian reads each
    Eurostat month once and Eurostat goes on revising: measured on 16
    December 2026, a year-on-year rate from the stored months gave EU-27
    imports from China up 19.2% for October 2026 where Eurostat's release
    printed 14.8%. The EU-27 headline lines are therefore computed on the
    series as Eurostat currently publishes it, and this keeps that series
    current.

    Cheap and polite: one small request (totals only), at most once in 20
    hours while the version held reaches the latest ingested month, and at
    most once in 30 minutes while it does not (eurostat_current.due).
    Best-effort: a failed read is logged as a failed scrape_run and
    returned, never raised; the lines then keep the last version read, or
    give the month's figures without comparisons if none was.
    `force=True` reads now whatever the schedule says.

    Returns {'status': 'not_due' | 'no_tables' | 'stored' | 'unchanged' |
    'failed', 'reason': ..., ...}."""
    import eurostat_current

    latest = _latest_release_period("eurostat")
    with db.transaction() as conn, conn.cursor() as cur:
        if not eurostat_current.tables_present(cur):
            log.warning(
                "Eurostat current totals: tables missing; apply %s. The "
                "EU-27 headline lines give the month's figures without "
                "comparisons until it is applied.", eurostat_current.MIGRATION)
            return {"status": "no_tables", "migration": eurostat_current.MIGRATION,
                    "reason": "tables missing"}
        is_due, why = eurostat_current.due(cur, latest)
    if not is_due and not force:
        return {"status": "not_due", "reason": why}
    out = eurostat_current.fetch_and_store()
    out["reason"] = "forced" if (force and not is_due) else why
    return out


def eurostat_current_totals(*, dry_run: bool = False, force: bool = False,
                            out_dir: str | None = None) -> str:
    """`--eurostat-current-totals`: read Eurostat's current series now, say
    what it holds, how it differs from the version before and from the
    months as Meridian first stored them, then refresh the EU-27 headline
    lines. Returns the report as text.

    `dry_run`: read and compare only. Nothing is written: no snapshot, no
    version, no run row, no finding. It needs no migration, so it is also
    the way to look at the series before the tables exist."""
    import eurostat_current

    lines: list[str] = []
    if dry_run:
        parsed, sha = eurostat_current.fetch_and_parse()
        lines.append(
            f"Eurostat current totals (dry run, nothing written): "
            f"{parsed.first_period:%Y-%m} to {parsed.last_period:%Y-%m}, "
            f"{len(parsed.cells)} values, Eurostat's update stamp "
            f"{eurostat_current.stamp_words(parsed.source_updated_at)}, "
            f"sha256 {sha[:12]}.")
        if parsed.empty_periods:
            lines.append(
                "  Months listed with no value yet: "
                + ", ".join(f"{m:%Y-%m}" for m in parsed.empty_periods))
        lines += eurostat_current.drift_report(eurostat_current.china_series(parsed))
        return "\n".join(lines)

    got = ensure_eurostat_current_totals(force=True)
    status = got["status"]
    if status == "no_tables":
        return (f"Eurostat current totals: not read — the tables are missing. "
                f"Apply {got['migration']} and run this again "
                "(--dry-run reads and compares without them).")
    if status == "failed":
        lines.append(f"Eurostat current totals: read FAILED — "
                     f"{got.get('error', 'no detail')}")
    elif status == "unchanged":
        lines.append("Eurostat current totals: the response is identical to "
                     f"version {got['vintage_id']}, already held. Nothing added.")
    else:
        lines.append(f"Eurostat current totals: new version {got['vintage_id']} "
                     f"stored ({got['rows']} values).")
    with db.transaction() as conn, conn.cursor() as cur:
        meta = eurostat_current.latest_vintage(cur)
        if meta is not None:
            lines += eurostat_current.describe_vintage(cur, meta.id)
            current = eurostat_current.china_series_of(cur, meta.id)
    if meta is None:
        lines.append("No version is held, so the EU-27 headline lines give the "
                     "month's figures without comparisons.")
        return "\n".join(lines)
    lines += eurostat_current.drift_report(current)
    with _source_lock("periodic", wait=True):
        refresh = periodic.refresh_europe_comparisons(force=force, out_dir=out_dir)
    lines.append(refresh.summary())
    held = periodic.europe_comparisons_warning(_latest_release_period("eurostat"))
    if held:
        lines.append(f"WARNING: {held}")
    return "\n".join(lines)


def _gacc_headline_unit_warning() -> str | None:
    """A line for the run report while this database cannot store GACC's
    headline totals in dollars, because db.GACC_SECTION1_UNIT_MIGRATION has
    not been applied. Said on every run, so that it is read before the next
    GACC release and not on the morning of it. None once it is applied."""
    try:
        if db.gacc_section1_usd_unit_accepted():
            return None
    except Exception:
        log.exception("GACC unit-constraint check failed (continuing)")
        return None
    return ("WARNING: GACC's headline totals in dollars cannot be stored by "
            f"this database yet. Apply {db.GACC_SECTION1_UNIT_MIGRATION} "
            "before the next GACC release.")


def _eurostat_current_step(where: str) -> str | None:
    """The guarded call both export cycles make. Returns a line for the run
    report when the read failed (a human should know the lines may be
    resting on an old version), else None."""
    try:
        got = ensure_eurostat_current_totals()
    except Exception as exc:
        log.exception("Eurostat current totals refresh failed (continuing)")
        return f"Eurostat current series: read FAILED — {exc}"
    if got["status"] in ("stored", "unchanged"):
        log.info("Eurostat current totals (%s): %s", where, got)
    if got["status"] == "failed":
        return ("Eurostat current series: read FAILED — "
                f"{got.get('error', 'no detail')}. The EU-27 lines keep the "
                "last version read.")
    return None


def scrape_hmrc(
    period: date,
    country_ids: tuple[int, ...] | None = None,
    dry_run: bool = False,
) -> IngestOutcome:
    """Fetch one HMRC OTS monthly slice (period × China-and-SARs by default),
    persist raw rows, aggregate, persist observations.

    Pre-requisite: the period's OWN-MONTH GBP/EUR rate must be in
    `fx_rates`. A missing month is topped up from ECB automatically here;
    if it still cannot be found the ingest is skipped rather than run at a
    neighbouring month's rate, because the EUR value is computed here and
    stored, so a wrong rate can only be undone by re-ingesting the period.
    Run `python scrape.py --fetch-fx GBP --fx-since 2017-01` once to
    populate the full ECB history.

    HMRC has no 404 / header trick for "not published yet": the OData query
    simply returns zero rows. An empty period therefore returns
    IngestOutcome("empty") WITHOUT creating a release row (which would falsely
    advance max(period) and break the always-probe candidate computation).
    """
    if country_ids is None:
        country_ids = hmrc.DEFAULT_COUNTRY_IDS

    # Named fx_row, not fx: `fx` is the module, and shadowing it here once
    # hid the fact that this function had no way to refresh the rate.
    fx_row = lookups.lookup_fx("GBP", "EUR", period)
    if fx_row is None:
        # The month's ECB average may simply never have been fetched. Top up
        # and retry once before giving up: HMRC converts at INGEST, so the
        # rate is baked into stored rows and a wrong or absent one can only
        # be undone by re-ingesting the whole period.
        fx.ensure_recent_rates(("GBP",))
        fx_row = lookups.lookup_fx("GBP", "EUR", period)
    if fx_row is None:
        msg = (
            f"no GBP/EUR FX rate in fx_rates for {period.strftime('%Y-%m')}; "
            "run --fetch-fx GBP first"
        )
        log.error("HMRC scrape for %s skipped — %s", period.strftime("%Y-%m"), msg)
        return IngestOutcome(status="skipped", error=msg)
    fx_rate = fx_row.rate

    initial_url = hmrc.ots_query_url(period, country_ids, hmrc.DEFAULT_PAGE_SIZE)
    log.info("Fetching HMRC OTS for %s (country_ids=%s)", period.strftime("%Y-%m"), country_ids)
    run_id = db.start_run(initial_url) if not dry_run else None
    try:
        response = hmrc.fetch_ots_for_period(period, country_ids=country_ids)
        raw_rows = list(hmrc.iter_raw_rows(
            response.content, period, fx_rate_gbp_eur=fx_rate, country_ids=country_ids,
        ))
        log.info("Parsed %d HMRC raw rows for %s", len(raw_rows), period.strftime("%Y-%m"))

        if dry_run:
            obs = list(hmrc.aggregate_to_observations(period, [(None, r) for r in raw_rows]))
            log.info("Dry run: would aggregate to %d observations", len(obs))
            return IngestOutcome(status="success", rows=len(raw_rows))

        if not raw_rows:
            # OData returned nothing → period not published yet. Don't create
            # an empty release (it would falsely advance max(period)).
            log.info("HMRC %s: 0 rows — not published yet, no release created",
                     period.strftime("%Y-%m"))
            db.finish_run(run_id, status="success", http_status=response.status_code)
            return IngestOutcome(status="empty")

        # Idempotent re-ingest: atomically swap any prior raw rows for this
        # period for the fresh fetch — delete and insert share one
        # transaction, so a failed insert cannot leave the period cleared.
        # Observations are handled by upsert_observations' supersede chain.
        deleted, raw_ids = db.replace_hmrc_raw_rows_for_period(run_id, period, raw_rows)
        if deleted:
            log.info("Cleared %d stale hmrc_raw_rows for %s before re-insert",
                     deleted, period.strftime("%Y-%m"))
        log.info("Inserted %d hmrc_raw_rows", len(raw_ids))
        observations = list(hmrc.aggregate_to_observations(period, list(zip(raw_ids, raw_rows))))
        log.info("Aggregated to %d observations", len(observations))
        release_id = db.find_or_create_hmrc_release(period, initial_url)
        counts = db.upsert_observations(run_id, release_id, observations)
        log.info("Persisted: %s", counts)
        db.finish_run(run_id, status="success", http_status=response.status_code)
        return IngestOutcome(status="success", rows=len(raw_ids))
    except Exception as e:
        log.exception("HMRC scrape failed for %s", period)
        if run_id is not None:
            db.finish_run(run_id, status="failed", error_message=str(e))
        return IngestOutcome(status="failed", error=str(e))


def _latest_release_period(source: str) -> date | None:
    """The most recent month of `source` that has arrived, or None if none
    has. For GACC a month held only as headline totals (section 1) has not
    arrived: see db.month_arrival_predicate."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(period) FROM releases WHERE source = %s AND "
            + db.month_arrival_predicate(), (source,))
        row = cur.fetchone()
    return row[0] if row else None


def _count_gacc_releases() -> int:
    """Every GACC release row, headline totals included: a headline page is
    new data (the GACC track's quiet refresh picks it up) even though it
    does not make its month "arrived" (db.month_arrival_predicate)."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM releases WHERE source = 'gacc'")
        return cur.fetchone()[0]


def _gacc_headline_only_note() -> str:
    """A clause for the walk's log line when the newest GACC month is held
    only as headline totals, else ''. The line reaches the Chat space
    verbatim, and without this "fetched 2 new releases" beside a page that
    has not moved on reads as a fault."""
    month = db.gacc_headline_only_month()
    if month is None:
        return ""
    return (f"; for {month:%Y-%m} only the headline totals table is held so "
            "far: the by-country table is still to come")


def _failed_gacc_runs_since(since: datetime) -> list[str]:
    """error_message of every GACC scrape_run that ended 'failed' at/after
    `since`. These are the per-release failures the index walk swallows: an
    empty/partial parse, a plausibility-floor rejection, or an ingest exception
    on a *real current* section-4 table writes scrape_runs.status='failed' and
    returns, so run_scrape never raises and the release count is flat.

    'no_parser' is excluded — that is expected, not a failure. It now covers
    three retire-terminally cases that used to churn as 'failed' every walk:
    pages we have no parser for (non-section-4 / unrecognised-title / no-table
    historical shapes → parse.UnparseableReleasePage), and currency/unit-floor
    rejects already superseded by a live canonical sibling (see scrape_release).
    What remains here is a genuinely held-back current release. Scoped to GACC
    by source_url host so the shared scrape_runs table's Eurostat rows don't
    leak in."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT error_message
            FROM scrape_runs
            WHERE status = 'failed'
              AND started_at >= %s
              AND source_url LIKE '%%customs.gov.cn%%'
            ORDER BY started_at
            """,
            (since,),
        )
        return [r[0] for r in cur.fetchall() if r[0]]


def _outcome_to_result(
    candidate: date, outcome: "IngestOutcome",
) -> tuple[str, str | None, str | None]:
    """Map an IngestOutcome to a (result, notes, error) routine_check_log triple."""
    if outcome.status == "success":
        return "new_data", f"ingested {outcome.rows} raw rows for {candidate:%Y-%m}", None
    if outcome.status == "absent":
        return "no_change", "not published yet", None
    if outcome.status == "empty":
        return "no_change", "response present but no rows for our filters", None
    if outcome.status == "noop":
        return "no_change", "already ingested", None
    # skipped (missing precondition) or failed (exception) — both are errors
    # worth surfacing rather than silently swallowing.
    return "error", None, outcome.error


def _cn_discovery_note(cn: "gacc_cn.CnDiscoveryOutcome") -> str:
    """Notes suffix describing what the CN Express discovery walk saw.

    Empty for the quiet case (no_new) so an ordinary day's probe line is
    unchanged. The published-awaiting-bytes case is THE drop-morning signal:
    the Chinese site has the release and only the byte route (direct xls vs
    the WAF-gated WPS viewer) is missing, so a `no_change × due` reading gets
    a note explaining the data is actually out — instead of silently
    drifting toward a false `overdue` while the English translation lags."""
    parts = []
    if cn.ingested:
        parts.append(f"{cn.ingested} table(s) ingested from the Chinese site "
                     "(English pending)")
    if cn.pending:
        periods = ", ".join(sorted({a.period.strftime("%Y-%m")
                                    for a in cn.pending}))
        parts.append(f"CN Express for {periods} is published upstream "
                     f"({len(cn.pending)} table(s)) with no direct xls — "
                     "bytes WAF-locked, awaiting English release; harvest the "
                     "attachment ids and run `gacc_cn.py bridge`")
    if cn.status == "challenged":
        # Distinct from 'unavailable' on purpose: this is "we can't SEE the
        # Chinese site", not "the Chinese site is broken". Read as a quiet
        # day it would hide a live release behind a lagging translation.
        parts.append("CN index behind the JS-challenge WAF — CN discovery "
                     "blind, English-only this run")
    elif cn.status == "unavailable":
        parts.append("CN index probe unavailable")
    return ("; " + "; ".join(parts)) if parts else ""


# Postgres advisory-lock keys serialising each source's probe. The twice-daily
# Routine (`--probe-source X`) and the release-day fast poller
# (`--source-poll`) can otherwise overlap and race on the same new release
# (both see it as missing, both fetch and ingest). The `periodic` key
# serialises the export cycle the same way: the poller runs it the moment a
# Eurostat month lands, the Routine runs `--periodic-run` every fire, and two
# concurrent cycles could both see the period as unpublished. Arbitrary
# constants: the ASCII of each name.
SOURCE_LOCK_KEYS: dict[str, int] = {
    "gacc": 0x67616363,       # "gacc"
    "eurostat": 0x65757374,   # "eust"
    "hmrc": 0x686d7263,       # "hmrc"
    "periodic": 0x70657264,   # "perd"
}
GACC_WALK_LOCK_KEY = SOURCE_LOCK_KEYS["gacc"]


@contextlib.contextmanager
def _source_lock(name: str, *, wait: bool):
    """Hold `name`'s advisory lock for the duration of the block. Yields True
    if held. `wait=True` blocks until the other holder finishes (the Routine:
    it should still do its probe); `wait=False` yields False at once if
    another process holds it (the fast poller: the other probe is doing the
    job). The lock is session-level and dies with the connection, so a crashed
    probe can't strand it."""
    key = SOURCE_LOCK_KEYS[name]
    conn = db._conn()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            if wait:
                cur.execute("SELECT pg_advisory_lock(%s)", (key,))
                held = True
            else:
                cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
                held = bool(cur.fetchone()[0])
        yield held
    finally:
        conn.close()


def _gacc_walk_lock(*, wait: bool):
    return _source_lock("gacc", wait=wait)


def _gacc_fast_walk_indexes(candidate: date | None, today: date) -> list[str]:
    """The English index pages worth fetching on a fast poll: the live
    current-year page only, not the eight static year archives the full walk
    re-reads. Politeness: a drop-day poll every few minutes should cost GACC
    one English request (plus the one CN index request), not nine.

    Exception: December's figures publish in January, after the year has
    turned. Where the candidate's year is behind today's, the candidate may be
    listed on its year archive rather than the current page, so that archive
    is fetched too (its absence is tolerated by the caller)."""
    current = SEED_INDEXES[0][0]
    urls = [current]
    if candidate is not None and candidate.year < today.year:
        urls.append(current.replace("preliminary.html",
                                    f"preliminary{candidate.year}.html"))
    return urls


def _run_gacc_fast_walk(candidate: date | None, today: date) -> str | None:
    """Walk the fast-poll index subset. Returns an error string if the
    current-year page failed (the walk's authoritative surface), else None.
    A failed year-archive fetch is logged and tolerated: it may simply not
    exist yet, and the twice-daily full walk covers it either way."""
    urls = _gacc_fast_walk_indexes(candidate, today)
    error = None
    for i, url in enumerate(urls):
        try:
            scrape_index(url, release_kind="preliminary")
        except Exception as e:
            if i == 0:
                log.exception("GACC fast walk failed on %s", url)
                error = str(e)
            else:
                log.warning("GACC fast walk: optional index %s unavailable: %s",
                            url, e)
    return error


def probe_source(source: str, today: date | None = None, *,
                 fast: bool = False, wait_for_lock: bool = True) -> str:
    """Always-probe one upstream source and record the outcome.

    For eurostat / hmrc: compute the next candidate period (max published + 1
    month), attempt to fetch it (cheap existence probe gates the download),
    classify the publication-calendar expectation, and write one
    routine_check_log row carrying both the objective result and the
    expectation. For gacc: walk the indexes and compare release counts, and
    classify the same expectation axis against GACC's formula-only calendar
    (candidate = next month after the latest preliminary release in the DB).

    Replaces the old SKILL.md prose that computed candidates via psql and
    guessed a 5-week eligibility gate. Returns a one-line human-readable
    outcome (also printed to stdout for the Routine to surface).

    GACC only: `fast=True` walks just the live index page(s) (see
    `_gacc_fast_walk_indexes`) instead of the full archive walk — the
    release-day poller's mode (the eurostat / hmrc probes are already a
    single cheap request). Every source's probe is serialised by its own
    advisory lock; with `wait_for_lock=False` a probe that finds another
    one running returns a "skipped" line at once and writes no
    routine_check_log row.
    """
    import time

    today = today or date.today()
    started = time.monotonic()
    if source not in SOURCE_LOCK_KEYS or source == "periodic":
        raise ValueError(f"unknown probe source {source!r}")

    with _source_lock(source, wait=wait_for_lock) as held:
        if not held:
            what = "GACC walk" if source == "gacc" else f"{source} probe"
            line = f"{source}: skipped — another {what} is already running"
            print(line)
            return line
        if source == "gacc":
            return _probe_gacc(today, started, fast=fast)
        return _probe_period_source(source, today, started)


def _probe_gacc(today: date, started: float, *, fast: bool) -> str:
    import time
    import routine_log

    # GACC is an index walk, not a single-period fetch, so the walk always
    # runs (it's idempotent/cached and needs no candidate to discover new
    # releases). But it now carries the same expectation axis as the other
    # sources: candidate = the next reference month after the latest
    # preliminary release in the DB (all gacc SEED_INDEXES are 'preliminary',
    # so MAX(period) is that release's month). Classify it against GACC's
    # formula-only calendar (scheduled ≈ 8th of the following month, due-by
    # ~12th) so a slipped release reads `overdue` on --source-status instead
    # of a blank cell. Computed before the walk — mirroring the eurostat/hmrc
    # branch — so a release that finally lands after slipping logs the
    # informative new_data × overdue ("arrived, but late") for that one run,
    # then clears next run as the latest period advances. Empty DB → no
    # anchor → expectation stays None (the walk still runs).
    latest = _latest_release_period("gacc")
    candidate = release_calendar.next_period(latest) if latest else None
    expectation = (
        release_calendar.classify_expectation("gacc", candidate, today)
        if candidate else None
    )
    before = _count_gacc_releases()
    walk_started = datetime.now(timezone.utc)
    # ENGLISH FIRST, Chinese as the fallback. Both sites write the same
    # release rows (shared natural key) and English supersedes Chinese
    # provenance when it lands, so ordering doesn't change the end state
    # — but it does change the audit trail. Chinese-first meant that on
    # any run where both sites had the month (the normal case whenever we
    # were blind to the CN drop for a while), we fetched and ingested six
    # CN tables and then immediately overwrote their source_urls with the
    # English pages: an ingest, a snapshot and a provenance flip that
    # never needed to happen, recorded against the preferred vintage.
    # English-first makes the CN probe self-cancelling — its dedup is
    # against the DB, so once the English walk has landed the month there
    # is nothing missing and CN costs one index fetch.
    #
    # The timeliness play is untouched: on drop morning the English site
    # genuinely does not have the release, so the English walk finds
    # nothing and CN ingests exactly as before. What we give up is the
    # incidental both-sites cross-check on catch-up runs; the normal
    # timeline preserves it anyway (CN lands on the 7th, the English walk
    # re-verifies those same rows on the 15th), and `gacc_cn.py verify`
    # does it deliberately when we actually want the diff.
    en_error = None
    if fast:
        en_error = _run_gacc_fast_walk(candidate, today)
    else:
        try:
            run_scrape(urls=None, dry_run=False, force_refetch=False)
        except Exception as e:
            log.exception("GACC walk failed")
            en_error = str(e)
    # Independent of the English walk's fate: a crashed English walk is
    # precisely when the Chinese fallback earns its keep, so it must not
    # be skipped (nor its note dropped) because run_scrape raised.
    try:
        cn = gacc_cn.probe_cn_express()
    except Exception as e:  # probe_cn_express shouldn't raise; belt+braces
        log.exception("CN Express discovery failed unexpectedly")
        cn = gacc_cn.CnDiscoveryOutcome(status="unavailable", error=str(e))
    # Counted after BOTH walks so CN ingests register as new_data and CN
    # floor rejections surface as held-back errors, exactly as English
    # ones do.
    added = _count_gacc_releases() - before
    failures = _failed_gacc_runs_since(walk_started)
    cn_note = _cn_discovery_note(cn)
    if en_error:
        result, notes, error = "error", (cn_note.lstrip("; ") or None), en_error
    elif failures:
        # A held-back current release: an empty/partial parse, a
        # plausibility-floor rejection, or an ingest exception on a real
        # section-4 table is swallowed by scrape_release (writes
        # scrape_runs 'failed', returns), so the walk doesn't raise and
        # the count is flat. Surface it as 'error' — not the silent
        # 'no_change' it would otherwise read as, which would mislead
        # both --source-status and the chat notifier into treating a
        # held-back release as a quiet day. Historical dead-ends
        # (unparseable pages, floor-rejects superseded by a live
        # sibling) land 'no_parser', not 'failed', so they don't light
        # this up — see _failed_gacc_runs_since.
        result = "error"
        notes = (f"held back {len(failures)} release(s) this walk"
                 + (f"; +{added} ingested" if added > 0 else "")
                 + cn_note)
        error = " | ".join(failures)
    elif added > 0:
        result, notes, error = (
            "new_data",
            f"fetched {added} new releases" + _gacc_headline_only_note() + cn_note,
            None)
    else:
        result, notes, error = (
            "no_change",
            "walked indexes, no new releases" + cn_note, None)
    if fast:
        # Audit trail: say which walk produced this row, so a no_change from
        # the live-index-only poll is never read as "the archives were
        # re-checked too".
        notes = ((notes + "; ") if notes else "") + "fast poll (live index only)"
    # The alerting axis, orthogonal to `result`: a CN-blocked run is an
    # ordinary no_change as far as the English walk is concerned, but it
    # is the one state where a human has to do something (harvest the
    # attachment ids and bridge them). Recorded structurally so the
    # notifier never pattern-matches the prose in `notes`.
    # published-awaiting-bytes outranks challenged: we KNOW the release is
    # out and can act, versus we can't see whether it is.
    #
    # Between the two sits cn_release_due: blind to the Chinese index,
    # but GACC's own schedule says the month is due and we still don't
    # hold it. The calendar stands in for the index we can't read — the
    # drop-day prompt that was missing on 2026-12-08 (the challenged
    # signal alone never escalates, because escalation needs the index).
    signal = None
    still_missing = (
        candidate is not None
        and (_latest_release_period("gacc") or date.min) < candidate)
    if cn.pending:
        signal = routine_log.SIGNAL_CN_PUBLISHED_AWAITING_BYTES
    elif (cn.status in ("challenged", "unavailable")
          and expectation == release_calendar.DUE and still_missing):
        signal = routine_log.SIGNAL_CN_RELEASE_DUE
    elif cn.status == "challenged":
        signal = routine_log.SIGNAL_CN_CHALLENGED
    duration_ms = int((time.monotonic() - started) * 1000)
    routine_log.log_check("gacc", result, expectation=expectation,
                          candidate_period=candidate, notes=notes,
                          error=error, duration_ms=duration_ms,
                          signal=signal)
    line = (f"gacc: {result} × {expectation or '—'}"
            + (f" (candidate {candidate:%Y-%m})" if candidate else "")
            + (f" — {notes}" if notes else "")
            + (f" — {error}" if error else ""))
    print(line)
    return line


def _probe_period_source(source: str, today: date, started: float) -> str:
    import time
    import routine_log

    if source not in ("eurostat", "hmrc"):
        raise ValueError(f"unknown probe source {source!r}")

    latest = _latest_release_period(source)
    if latest is None:
        routine_log.log_check(
            source, "no_change",
            notes="no prior releases in DB; cannot compute candidate period",
        )
        line = (f"{source}: no_change — no prior releases in DB to anchor the "
                "candidate period")
        print(line)
        return line

    candidate = release_calendar.next_period(latest)
    expectation = release_calendar.classify_expectation(source, candidate, today)

    if today < release_calendar.period_close(candidate):
        # Hard floor: the candidate's reference month hasn't ended, so data for
        # it cannot exist yet — skip the network probe (a guaranteed no-op).
        # This is NOT the retired 5-week heuristic: we still probe through the
        # [period_close → expected_publish] window, so early arrivals are
        # caught and the publication lag stays un-censored. We only skip probes
        # before the month has even closed, where there is nothing to find.
        result, notes, error = "no_change", "reference month not closed yet", None
    else:
        if source == "eurostat":
            outcome = scrape_eurostat(candidate, partners={"CN", "HK", "MO"})
        else:  # hmrc
            outcome = scrape_hmrc(candidate)
        result, notes, error = _outcome_to_result(candidate, outcome)
        # Completeness guard: a late/unreported member state would silently
        # understate any aggregate spanning the gap (the NL-March-2026 case).
        # Surface it loudly rather than letting it slip into the briefing.
        if source == "eurostat" and outcome.status == "success":
            # Check the full CN+HK+MO envelope the ingest stores, not just CN —
            # a missing HK/MO reporter-month understates a spanning aggregate
            # too. CN gaps are near-certainly missing data; HK/MO can be genuine
            # no-trade (thin flows), so they're advisory — hence partner-tagged.
            gaps = db.eurostat_coverage_gaps_multi(
                anomalies._months_back(candidate, 12), candidate,
                exclude_reporters=anomalies.EU27_EXCLUDE_REPORTERS)
            if gaps:
                glist = ", ".join(f"{p:%Y-%m}/{r}/{ptnr}" for p, r, ptnr in gaps)
                log.warning("Eurostat coverage gaps in trailing 12mo (%d): %s "
                            "— CN = near-certainly missing data; HK/MO may be "
                            "genuine no-trade. Backfill real gaps with "
                            "--eurostat-period P --eurostat-reporter R",
                            len(gaps), glist)

    duration_ms = int((time.monotonic() - started) * 1000)
    routine_log.log_check(
        source, result, expectation=expectation, candidate_period=candidate,
        notes=notes, error=error, duration_ms=duration_ms,
    )
    line = (
        f"{source}: {result} × {expectation or '—'} "
        f"(candidate {candidate:%Y-%m})"
        + (f" — {notes}" if notes else "")
        + (f" — {error}" if error else "")
    )
    print(line)
    return line


def _last_check(source: str) -> tuple[datetime, str] | None:
    """(checked_at, result) of the most recent probe row for `source`, any
    caller (poller or Routine)."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT checked_at, result FROM routine_check_log "
            "WHERE source = %s ORDER BY checked_at DESC, id DESC LIMIT 1",
            (source,))
        row = cur.fetchone()
    return (row[0], row[1]) if row else None


def _last_gacc_check() -> tuple[datetime, str] | None:
    return _last_check("gacc")


@dataclasses.dataclass
class _PollTick:
    lines: list[str]
    checked: bool = False      # a probe ran and wrote a routine_check_log row
    new_data: bool = False


def _poll_tick(source: str, now: datetime, *, force: bool) -> _PollTick:
    """Gate and (if due) probe one source. No follow-ups — `source_poll`
    runs those once for the whole tick."""
    plan = release_calendar.poll_plan(source, now, _latest_release_period(source))
    prefix = f"{source}-poll"
    if not force:
        if plan.interval is None:
            line = f"{prefix}: quiet — {plan.describe()}"
            print(line)
            return _PollTick([line])
        last = _last_check(source)
        if last is not None and now - last[0] < plan.interval:
            due = last[0] + plan.interval
            line = (f"{prefix}: {plan.mode}, not due until "
                    f"{due.astimezone(timezone.utc):%H:%M} UTC — "
                    f"{plan.describe()}")
            print(line)
            return _PollTick([line])

    head = f"{prefix}: {plan.mode} — {plan.describe()}"
    print(head)
    before = _last_check(source)
    probe_line = probe_source(source, fast=True, wait_for_lock=False)  # prints
    after = _last_check(source)
    if after == before:
        # Yielded to a probe already in progress: no row was written, and the
        # other probe (Routine or an overlapping tick) owns the follow-up.
        return _PollTick([head, probe_line])
    return _PollTick([head, probe_line], checked=True,
                     new_data=after is not None and after[1] == "new_data")


def _poll_periodic_cycle(skip_llm: bool) -> str:
    """The export cycle `--periodic-run` runs, started the moment the poller
    ingests a new Eurostat month instead of at the next Routine fire. Same
    share-denominator top-up first; same idempotency (a no-op if the period
    is already published), and the same cycle lock the Routine takes, so the
    two can't both build a briefing for one period. Takes are not generated,
    and nothing is published — exactly as the Routine."""
    with _source_lock("periodic", wait=True):
        try:
            wa = ensure_world_aggregates_current()
            if wa["filled"]:
                log.info("World-aggregates refresh (from poll): %s", wa)
        except Exception:
            log.exception("World-aggregates refresh failed (continuing)")
        # Eurostat's current series, so the new month's EU-27 lines are
        # computed against it. On a release morning the data service often
        # does not carry the new month yet: the lines then give the month's
        # figures without comparisons (run_periodic's summary says so), and
        # the Routine's next --periodic-run asks again and refreshes them.
        failed = _eurostat_current_step("from poll")
        result = periodic.run_periodic(force=False, skip_llm=skip_llm)
    log.info("periodic-run (from poll): %s", result.reason)
    return "\n".join(x for x in (result.summary(), failed) if x)


def source_poll(sources: list[str] | tuple[str, ...] | None = None,
                now: datetime | None = None, *, force: bool = False,
                skip_llm: bool = False) -> str:
    """One tick of the release-day fast poller (`--source-poll`; `--gacc-poll`
    is the GACC-only form).

    Designed to be fired every few minutes by an OS scheduler (launchd), and
    to cost nothing away from release days: for each source it consults
    `release_calendar.poll_plan` and, unless the cadence says a check is due
    (and none — from this poller or the Routine — happened within the
    interval), skips it without touching the network or writing a row.

    For a source that is due it runs that source's probe (GACC in fast mode:
    live index pages only, CN Express included), which writes the usual
    routine_check_log row. Follow-ups, once per tick:
      - Eurostat new data → the periodic export cycle (as `--periodic-run`:
        bundle + portal snapshot without takes; nothing is published).
      - GACC new data → the GACC update track (as `--gacc-update-run`; does
        not upload to the portal).
      - any real check → the idempotent Chat notifier, so a new month, a
        held-back release or a newly overdue source reaches the Space within
        minutes instead of at the next Routine fire; and after a GACC check
        the reporter email (idempotent per GACC month).
    HMRC new data needs no follow-up of its own: it feeds the next export
    cycle, as it does from the Routine.

    `force=True` ignores the cadence (but still yields to a running probe)."""
    now = now or datetime.now(timezone.utc)
    sources = list(sources or release_calendar.POLL_SOURCES)
    ticks = {s: _poll_tick(s, now, force=force) for s in sources}
    lines = [ln for t in ticks.values() for ln in t.lines]

    if ticks.get("eurostat") and ticks["eurostat"].new_data:
        try:
            lines.append(_poll_periodic_cycle(skip_llm))
        except Exception as e:
            # The ingest already landed and is logged; the next Routine fire's
            # --periodic-run retries the cycle. Don't let it stop the notifier
            # from announcing the data.
            log.exception("Periodic cycle after poll failed")
            lines.append(f"periodic-run failed: {e}")
        print(lines[-1])

    if ticks.get("gacc") and ticks["gacc"].new_data:
        try:
            gacc_result = periodic.run_gacc_update(
                force=False, out_dir=None, skip_llm=skip_llm)
            log.info("gacc-update (from poll): %s", gacc_result.reason)
            lines.append(gacc_result.summary())
        except Exception as e:
            # Same reasoning: the Routine's chained --gacc-update-run retries.
            log.exception("GACC update after poll failed")
            lines.append(f"gacc-update failed: {e}")
        print(lines[-1])

    if not any(t.checked for t in ticks.values()):
        return "\n".join(lines)

    try:
        import notify
        lines.append(notify.notify_new_data().summary())
    except Exception as e:
        log.exception("Chat notify after poll failed")
        lines.append(f"notify failed: {e}")
    print(lines[-1])

    if ticks.get("gacc") and ticks["gacc"].checked:
        # Reporter email, so "at ingest" means minutes, not the next Routine
        # fire. Runs after the GACC update so its findings line can report
        # this run. Idempotent per GACC month (notification_sends), so calling
        # it on every real check is a cheap no-op except on the tick that
        # ingests a new month.
        try:
            import notify_email
            lines.append(notify_email.notify_gacc_email().summary())
        except Exception as e:
            log.exception("Reporter email after poll failed")
            lines.append(f"notify-email failed: {e}")
        print(lines[-1])
    return "\n".join(lines)


def gacc_poll(now: datetime | None = None, *, force: bool = False,
              skip_llm: bool = False) -> str:
    """One tick of the poller for GACC alone (`--gacc-poll`)."""
    return source_poll(["gacc"], now, force=force, skip_llm=skip_llm)


def _parse_period(s: str) -> date:
    """Accept YYYY-MM or YYYYMM; returns the first-of-month anchor date."""
    s = s.strip().replace("-", "")
    if len(s) != 6 or not s.isdigit():
        raise argparse.ArgumentTypeError(f"--eurostat-period must be YYYY-MM, got {s!r}")
    return date(int(s[:4]), int(s[4:]), 1)


def run_scrape(
    urls: list[str] | None = None, dry_run: bool = False,
    *, force_refetch: bool = False,
) -> None:
    if urls:
        for url in urls:
            if _is_index_url(url):
                scrape_index(
                    url, release_kind="preliminary", dry_run=dry_run,
                    force_refetch=force_refetch,
                )
            else:
                scrape_release(url, dry_run=dry_run, force_refetch=force_refetch)
        return
    for index_url, release_kind in SEED_INDEXES:
        scrape_index(
            index_url, release_kind=release_kind, dry_run=dry_run,
            force_refetch=force_refetch,
        )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--url", help="Scrape a single GACC URL (index OR release)")
    p.add_argument("--eurostat-period", type=_parse_period, metavar="YYYY-MM",
                   help="Fetch one Eurostat monthly bulk file for the given period")
    p.add_argument("--eurostat-world-aggregates-period", type=_parse_period, metavar="YYYY-MM",
                   help="Fetch one Eurostat monthly bulk file and aggregate "
                        "across all 246 partner codes for the HS prefixes "
                        "tracked by active hs_groups (or pass --hs-prefix to "
                        "override). Populates eurostat_world_aggregates — the "
                        "denominator for the partner_share analyser.")
    p.add_argument(
        "--eurostat-current-totals", action="store_true",
        help=(
            "Read Eurostat's CURRENT monthly series for EU-27 trade with "
            "China, Hong Kong and Macao (all goods, from January 2019) in "
            "one small request, keep it as a new version if it differs from "
            "every version held, print what changed and how far the series "
            "sits from the months as first stored, then recompute the "
            "EU-27 headline lines and rebuild the portal snapshot if any "
            "changed. Append-only and idempotent. --periodic-run does this "
            "by itself when a read is due; use this to read now. With "
            "--dry-run: read and compare only, write nothing. With --force: "
            "recompute and rebuild even if nothing changed."
        ),
    )
    p.add_argument("--hmrc-period", type=_parse_period, metavar="YYYY-MM",
                   help="Fetch one HMRC OTS slice for the given period (UK trade with "
                        "non-EU partners CN+HK+MO by default; pre-requires GBP/EUR FX "
                        "loaded via --fetch-fx GBP)")
    p.add_argument("--partner", action="append", metavar="CC",
                   help="ISO-2 partner country code(s) to filter Eurostat to. "
                        "Default: CN. Repeat for multiple, e.g. --partner CN --partner US")
    p.add_argument("--eurostat-reporter", action="append", metavar="CC",
                   help="Restrict an Eurostat ingest to these member-state "
                        "reporters (ISO-2). Use to surgically backfill a missing "
                        "(period, reporter); reporters already stored are skipped "
                        "so the additive re-ingest can't duplicate. Repeat for "
                        "multiple.")
    p.add_argument("--eurostat-coverage", nargs=2, metavar=("START", "END"),
                   type=_parse_period,
                   help="Report member-state months missing from the Eurostat "
                        "000TOTAL set across [START, END] (YYYY-MM each) and exit. "
                        "A coverage gap = a member state present in some months "
                        "but absent in another (silently understating aggregates).")
    p.add_argument("--audit-labels", action="store_true",
                   help="Reconcile the editorial themes (labels.py) against the "
                        "hs_groups in the connected DB and exit: dead label "
                        "references (members with no group row), live groups "
                        "carrying no theme, and subset pattern collisions "
                        "(one group's codes wholly inside another's). A "
                        "diagnostic — point it at local or production.")
    p.add_argument("--hs-prefix", action="append", metavar="HS",
                   help="HS-CN8 prefix(es) to filter Eurostat to (e.g. 87038). "
                        "Default: no HS filter. Repeat for multiple.")
    p.add_argument("--fetch-fx", metavar="CCY", action="append",
                   help="Fetch ECB monthly average rates for CCY/EUR and populate fx_rates. "
                        "Repeatable, e.g. --fetch-fx CNY --fetch-fx USD")
    p.add_argument("--fx-since", type=_parse_period, metavar="YYYY-MM",
                   help="Only fetch FX rates from this period onwards (default: full history)")
    p.add_argument("--analyse",
                   choices=["mirror-trade", "mirror-gap-trends", "hs-group-yoy",
                            "hs-group-trajectory", "cn8-biggest-mover",
                            "gacc-aggregate-yoy",
                            "gacc-bilateral-aggregate-yoy",
                            "gacc-commodity-yoy", "partner-share",
                            "trade-balance", "china-all-goods-share",
                            "comparative-facts", "llm-framing"],
                   help="Run a deterministic anomaly pass over already-ingested data, "
                        "or 'llm-framing' to generate per-hs-group lead scaffolds "
                        "(anomaly summary + 2-3 picked hypotheses + corroboration steps; "
                        "consumes existing deterministic findings)")
    p.add_argument("--facts-anchors", type=int, default=2, metavar="N",
                   help="For --analyse comparative-facts: how many of each line's "
                        "most recent months to cover (default 2: the latest month "
                        "and the one before). Use a larger number to backfill, or "
                        "12 with --facts-dry-run to count a year of releases.")
    p.add_argument("--facts-dry-run", action="store_true",
                   help="For --analyse comparative-facts: compute and print the "
                        "counts per month (lines, stored facts, notable facts by "
                        "kind, lines that would reach the 'unusual' list) and the "
                        "GACC labels and headline-table months held. Writes nothing. "
                        "This is the calibration step for the thresholds.")
    p.add_argument("--brief-dry-run", action="store_true",
                   help="Compute the comparative facts in memory and print what "
                        "both tabs would say first: the five lines, the fixed "
                        "places, the unusual list, the drivers split, the swings "
                        "since the last read and the release preview, then a "
                        "month-by-month count of the unusual list. Writes nothing "
                        "and stores no finding. Use it to read the wording and "
                        "check the selection rules on real data.")
    p.add_argument("--brief-months", type=int, default=12, metavar="N",
                   help="For --brief-dry-run: months in the calibration table "
                        "(default 12).")
    p.add_argument("--brief-period", type=str, default=None, metavar="YYYY-MM",
                   help="For --brief-dry-run: the month to print instead of the "
                        "latest held.")
    p.add_argument("--llm-model", metavar="NAME", default=None,
                   help=f"Ollama model name for --analyse llm-framing. Default: "
                        f"{llm_framing.DEFAULT_OLLAMA_MODEL}")
    p.add_argument("--comparison-scope",
                   choices=anomalies.VALID_COMPARISON_SCOPES,
                   default=anomalies.COMPARISON_SCOPE_DEFAULT,
                   help=f"Which reporter side(s) to sum on the China-trade comparison. "
                        f"'eu_27' (default): EU-27 from Eurostat (excludes UK at all times). "
                        f"'uk': UK-only from HMRC (Phase 6.1). "
                        f"'eu_27_plus_uk': EU-27 + UK summed (carries cross_source_sum caveat). "
                        f"Applies to hs-group-yoy and hs-group-trajectory. "
                        f"Pre-requires HMRC ingest for 'uk' and 'eu_27_plus_uk' — see README.")
    p.add_argument("--export-sheet", action="store_true",
                   help="Export findings to a spreadsheet (default: local .xlsx)")
    p.add_argument("--out-format", choices=["xlsx", "sheets"], default="xlsx",
                   help="Spreadsheet output format (default: xlsx)")
    p.add_argument("--out-path", metavar="PATH",
                   help="Output file path for xlsx export (default: ./exports/findings-{timestamp}.xlsx)")
    p.add_argument("--spreadsheet-id", metavar="ID",
                   help="Google Sheets spreadsheet ID (for --out-format sheets)")
    p.add_argument("--briefing-pack", action="store_true",
                   help="Export findings as a paired briefing pack + leads "
                        "doc (NotebookLM-ready). Default output: "
                        "./exports/YYYY-MM-DD-HHMM[-slug]/{findings.md, leads.md}")
    p.add_argument("--export-dir", metavar="PATH",
                   help="Output folder for the briefing pack + leads "
                        "(default: ./exports/YYYY-MM-DD-HHMM[-slug]/)")
    p.add_argument("--export-scope", metavar="LABEL",
                   help="Optional human-readable scope label (e.g. "
                        "'EV batteries (Li-ion)' or 'UK only'). Slugified "
                        "into the folder suffix and surfaced in the "
                        "headers of both the brief and the leads doc.")
    p.add_argument("--briefing-top-n", type=int, default=briefing_pack.DEFAULT_TOP_N, metavar="N",
                   help=f"Top N hs_group_yoy movers per flow direction "
                        f"(default: {briefing_pack.DEFAULT_TOP_N})")
    p.add_argument("--hs-group", action="append", metavar="NAME",
                   help="Restrict --analyse hs-group-yoy to specific group name(s); repeat for multiple")
    p.add_argument("--yoy-threshold", type=float, default=0.0, metavar="PCT",
                   help="Minimum |YoY %% as fraction| to emit hs-group-yoy findings (default 0.0 = always)")
    p.add_argument("--flow", type=int, choices=[1, 2], default=1, metavar="N",
                   help="Eurostat flow direction for hs-group-yoy: 1=EU imports from CN (default), 2=EU exports to CN")
    p.add_argument("--low-base-threshold", type=float, metavar="EUR",
                   default=anomalies.LOW_BASE_THRESHOLD_EUR,
                   help=(f"Per-12mo-window EUR threshold below which an hs-group-yoy or "
                         f"hs-group-trajectory window is flagged low-base. Default: "
                         f"€{anomalies.LOW_BASE_THRESHOLD_EUR:,.0f}. Lower for niche-commodity "
                         f"investigations; raise for macro-only analyses."))
    p.add_argument("--smooth-window", type=int, default=None, metavar="N",
                   help=f"Centered moving-average window for trajectory shape detection. "
                        f"Default {anomalies.TRAJECTORY_SMOOTH_WINDOW} (the historic behaviour). "
                        f"Pass 1 to disable smoothing — useful for analyses focused on short-"
                        f"term policy effects (tariff pre-loading spikes that 3-window "
                        f"smoothing would absorb).")
    p.add_argument("--analyse-period", type=_parse_period, metavar="YYYY-MM",
                   help="Restrict --analyse to a single period (default: all)")
    p.add_argument("--trend-window", type=int, default=6, metavar="N",
                   help="Rolling baseline window in months for trend analyses (default: 6)")
    p.add_argument("--z-threshold", type=float, default=1.5, metavar="Z",
                   help="Minimum |z| to emit a trend finding (default: 1.5)")
    p.add_argument("--dry-run", action="store_true", help="Fetch + parse but don't write to DB")
    p.add_argument(
        "--force-refetch", action="store_true",
        help=(
            "GACC walker: bypass the dedup guard and re-fetch every release "
            "URL the index pages enumerate, even ones already terminally "
            "processed (success / no_parser). Use after shipping a new HTML "
            "parser to convert prior 'no_parser' URLs into 'success'."
        ),
    )
    p.add_argument(
        "--gacc-replay-snapshots", action="store_true",
        help=(
            "Re-parse stored GACC snapshots for URLs whose latest terminal "
            "run is 'no_parser', persisting any page a newly-shipped parser "
            "now understands (e.g. the section-5/6 commodity backfill). Zero "
            "requests to GACC. Writes only on full success; pages still "
            "lacking a parser keep their terminal no_parser state. Honours "
            "--dry-run."
        ),
    )
    p.add_argument(
        "--periodic-run", action="store_true",
        help=(
            "Run the full periodic-cycle pipeline: re-run all analysers "
            "across scope/flow combos, re-run llm-framing, and write a new "
            "findings export bundle (trigger='periodic_run'). Idempotent: "
            "exits cleanly with a no-op message if the latest Eurostat "
            "period in the DB has already been published by an earlier "
            "periodic-run cycle. Pass --force to override."
        ),
    )
    p.add_argument(
        "--gacc-update-run", action="store_true",
        help=(
            "Run the GACC-track update cycle: fire on a new GACC reference "
            "month (or quietly refresh when the dual-currency second release "
            "for an already-published month arrives), re-run the GACC "
            "analyser families, and record the run on the gacc_update track. "
            "Independent of the Eurostat-gated --periodic-run cycle "
            "(supersedes within-track only — see "
            "dev_notes/2026-07-05-gacc-update-page-design.md); also chained "
            "automatically at the end of every --periodic-run invocation, so "
            "the daily Routine needs no extra step. Pass --force to re-run "
            "an already-published period."
        ),
    )
    p.add_argument(
        "--force", action="store_true",
        help="With --periodic-run / --gacc-update-run: skip the idempotency "
             "check and re-run regardless of whether the current period has "
             "already been published on that track. With --gacc-poll: check "
             "now, ignoring the drop-day cadence.",
    )
    p.add_argument(
        "--skip-llm", action="store_true",
        help="With --periodic-run: skip the llm-framing step. With "
             "--gacc-update-run (and the chained gacc step): skip generating "
             "the GACC page's synthesis/questions slots. Useful when no "
             "backend is available or for fast iterations.",
    )
    p.add_argument(
        "--portal-takes", action="store_true",
        help="With --periodic-run / --portal-snapshot: generate the LLM "
             "per-finding 'takes' for the portal snapshot. Off by default — "
             "needs an LLM backend (LLM_BACKEND=claude_api unattended, or the "
             "claude CLI in an attended dev run) and costs API spend. This is "
             "the right choice whenever the underlying content has changed.",
    )
    p.add_argument(
        "--portal-reuse-takes", action="store_true",
        help="With --portal-snapshot: carry the PREVIOUS LLM takes forward "
             "instead of regenerating them — no LLM spend. For amending an "
             "existing release (cosmetic/layout fixes, low-impact data "
             "corrections) where the prior takes still hold. Reads the live "
             "snapshot from the portal bucket (needs --portal-bucket / "
             "PORTAL_BUCKET) and only carries a take over when the data_period "
             "is unchanged AND its finding still matches; anything else is left "
             "blank. Mutually exclusive with --portal-takes.",
    )
    p.add_argument(
        "--no-record", action="store_true",
        help=(
            "With --briefing-pack: produce the export bundle without "
            "inserting a brief_runs row. The export is 'unsequenced' — it "
            "does not advance any cycle and does not become the baseline "
            "for the next export's Tier 1 'what's new' section. Use for "
            "test, preview, or on-demand renders. Has no effect on "
            "--periodic-run (which always records)."
        ),
    )
    p.add_argument(
        "--upload-to-drive", metavar="BUNDLE_DIR",
        help=(
            "Upload an already-generated local bundle directory to Google "
            "Drive: top-level .docx convert to native Google Docs and "
            "04_Data.xlsx to a Sheet, heading navigation anchors are minted, "
            "in-document links repaired, and the markdown subfolder mirrored. "
            "Expects a docx=True bundle (run `--briefing-pack --docx` or "
            "`--periodic-run` first). Run by hand — opens a browser to "
            "re-authorise if the saved OAuth token has lapsed. Target parent "
            "folder via the MERIDIAN_DRIVE_PARENT_ID env var."
        ),
    )
    p.add_argument(
        "--upload-to-portal", metavar="BUNDLE_DIR",
        help=(
            "Upload a bundle's 04_Portal snapshot (report.json + index.html) to "
            "the portal's GCS bucket: gs://<bucket>/latest/ (what the Cloud Run "
            "service serves) plus a per-period archive. Bucket from "
            "--portal-bucket or the PORTAL_BUCKET env var. Run by hand after "
            "`--periodic-run`; needs gcloud Application Default Credentials."
        ),
    )
    p.add_argument(
        "--portal-bucket", metavar="NAME", default=None,
        help="GCS bucket for --upload-to-portal (default: PORTAL_BUCKET env).",
    )
    p.add_argument(
        "--portal-warm", action="store_true",
        help="With --upload-to-portal: warm the Cloud Run service "
             "(--min-instances=1) so the freshly published report has no "
             "cold-start delay. Service/region from PORTAL_SERVICE "
             "(default meridian-portal) / PORTAL_REGION. Flip back to 0 by hand.",
    )
    p.add_argument(
        "--portal-no-publish", action="store_true",
        help="With --portal-snapshot: build the snapshot locally but DON'T "
             "publish it, even when a bucket is configured — a preview. The "
             "bucket is still read (so --portal-reuse-takes can graft the prior "
             "takes) and the grafted/generated takes are baked into the local "
             "index.html, so you can open it to check the result before going "
             "live. Publish the previewed bundle as-is with `--upload-to-portal "
             "<DIR>` (same bytes — no rebuild, no extra LLM spend).",
    )
    p.add_argument(
        "--portal-snapshot", nargs="?", const="exports/portal-snapshot",
        default=None, metavar="DIR",
        help=(
            "Build a standalone portal snapshot (report.json + index.html) "
            "into DIR/04_Portal/ WITHOUT recording a brief_runs row — an "
            "on-demand render that does NOT advance the subscriber cycle or "
            "move the 'since last brief' baseline (unlike --periodic-run, "
            "which always records). DIR defaults to exports/portal-snapshot. "
            "Honours --portal-takes (pay for fresh takes) or "
            "--portal-reuse-takes (carry the prior takes forward, free). If "
            "--portal-bucket (or PORTAL_BUCKET) is set it also publishes to GCS "
            "(and --portal-warm warms the service); otherwise — or with "
            "--portal-no-publish — it writes locally and prints the path for a "
            "later --upload-to-portal."
        ),
    )
    p.add_argument(
        "--with-provenance", action="store_true",
        help=(
            "With --briefing-pack: also bundle per-finding provenance files "
            "into the export folder's `provenance/` subdir. Only the "
            "editorially-fresh subset (Tier 1 changes, top-N movers, top-N "
            "leads) is bundled — typically ~40-60 files — to keep the "
            "export browsable. The long tail of state-of-play findings "
            "stays on-demand via --finding-provenance. Default off."
        ),
    )
    p.add_argument(
        "--docx", action="store_true",
        help=(
            "With --briefing-pack: also write a parallel `02_Findings.docx` "
            "to the export folder — the Lisa-facing surface that carries "
            "charts on top of the editorial top-N movers. The .md remains "
            "canonical (NotebookLM feed); the .docx is additive. Default off "
            "pending Lisa's review of the first cycles."
        ),
    )
    p.add_argument(
        "--groups-glossary", action="store_true",
        help=(
            "Write the HS group reference (`05_Groups.md` in a normal "
            "bundle) as a standalone, dated file at "
            "`exports/groups-glossary-YYYY-MM-DD.md`. Use `--out PATH` "
            "to override. Convenient for forwarding the glossary by "
            "itself between briefing-pack runs without regenerating "
            "the full bundle."
        ),
    )
    p.add_argument(
        "--out", metavar="PATH",
        help=(
            "With --groups-glossary: override the default output path. "
            "Ignored by other commands."
        ),
    )
    p.add_argument(
        "--finding-provenance", type=int, metavar="ID",
        help=(
            "Generate a per-finding provenance file at "
            "`provenance/finding-{ID}.md` — source URLs, methodology, "
            "caveats in plain English, cross-source check. Idempotent: "
            "skips if the file already exists. Use --force to regenerate. "
            "Currently the detailed template covers GACC bilateral "
            "aggregate findings; other subkinds get a stub."
        ),
    )
    p.add_argument(
        "--log-check", metavar="SOURCE",
        help=(
            "Write one row to routine_check_log. SOURCE is typically "
            "'eurostat', 'hmrc', or 'gacc'. Pair with --log-result; "
            "optional --log-period / --log-notes / --log-error / "
            "--log-duration-ms. Used by the daily Routine prompt to "
            "record each per-source check (debug-only telemetry; no "
            "journalist-facing surface reads from this table)."
        ),
    )
    p.add_argument(
        "--log-result",
        choices=[
            "new_data", "no_change", "error",
            "started", "completed",
        ],
        help=(
            "With --log-check: outcome of the check. The 'started' / "
            "'completed' values are reserved for the whole-Routine "
            "lifecycle bookends — paired with --log-check _routine. "
            "(The old 'not_yet_eligible' was retired 2026-06-02 — we always "
            "probe now; see --probe-source.)"
        ),
    )
    p.add_argument(
        "--log-expectation",
        choices=["none_expected", "due", "overdue"],
        help=(
            "With --log-check: the publication-calendar expectation for the "
            "candidate period (none_expected / due / overdue). Normally set "
            "automatically by --probe-source; this is for manual / test use. "
            "Omit for the _routine bookends and any check with no candidate "
            "period (e.g. an empty-DB gacc walk)."
        ),
    )
    p.add_argument(
        "--log-period", type=_parse_period, metavar="YYYY-MM",
        help=(
            "With --log-check: the candidate reference month the Routine "
            "checked (for gacc, the next month after the latest preliminary "
            "release). Omit only when there is no candidate (e.g. an empty-DB "
            "gacc walk, or the _routine bookends)."
        ),
    )
    p.add_argument(
        "--log-notes", metavar="TEXT",
        help=(
            "With --log-check: short human-readable note, e.g. "
            "'walked 9 indexes, no new releases'."
        ),
    )
    p.add_argument(
        "--log-error", metavar="TEXT",
        help="With --log-check --log-result error: the error message.",
    )
    p.add_argument(
        "--log-duration-ms", type=int, metavar="N",
        help="With --log-check: wall-clock duration of the check, milliseconds.",
    )
    p.add_argument(
        "--probe-source", metavar="SOURCE",
        choices=["eurostat", "hmrc", "gacc"],
        help=(
            "Always-probe one source and record the outcome to "
            "routine_check_log in one step: compute the next candidate period, "
            "fetch it if available (a cheap header probe gates the Eurostat "
            "download), ingest, classify the publication-calendar expectation "
            "(none_expected / due / overdue), and log result + expectation. "
            "The daily Routine calls this once per source — it replaces the "
            "old psql-candidate + 5-week-gate prose. Prints a one-line outcome."
        ),
    )
    p.add_argument(
        "--source-poll", nargs="*", metavar="SOURCE",
        choices=list(release_calendar.POLL_SOURCES),
        help=(
            "One tick of the release-day fast poller, meant to be fired every "
            "few minutes by launchd (scripts/launchd/). For each source "
            "(default: eurostat hmrc gacc) it checks only around that "
            "source's expected release date (from the publication calendar): "
            "every 10 min from the day before through the day after, hourly "
            "while late, otherwise nothing — no request, no log row. When a "
            "source is checked: its probe (GACC fast: live index + CN "
            "Express); on new Eurostat data the --periodic-run cycle, on new "
            "GACC data the GACC update track; then --notify-chat (and, after "
            "a GACC check, --notify-email). Nothing is published. --force "
            "ignores the cadence; --skip-llm passes through. See "
            "dev_notes/2026-12-09-gacc-drop-day-polling.md."
        ),
    )
    p.add_argument(
        "--gacc-poll", action="store_true",
        help="--source-poll for GACC alone (the original, GACC-only form).",
    )
    p.add_argument(
        "--source-status", action="store_true",
        help=(
            "Print a rolled-up debug view of routine_check_log: per "
            "expected source (eurostat / hmrc / gacc), when last checked, "
            "the latest result × expectation, when new data last arrived, "
            "what's the latest period in the DB, and a flag for anything "
            "overdue. No writes."
        ),
    )
    p.add_argument(
        "--notify-chat", action="store_true",
        help=(
            "Post a Google Chat (Spaces) message iff a source (Eurostat / "
            "HMRC / GACC) ingested new data since the last successful post. "
            "Reads routine_check_log for the trigger (so GACC/HMRC arrivals "
            "between Eurostat releases still notify) and the webhook URL from "
            "MERIDIAN_CHAT_WEBHOOK (unset → harmless no-op). The daily Routine "
            "calls this after the probes + --periodic-run. Idempotent: a "
            "second call in the same fire finds nothing new. Combine with "
            "--dry-run to preview the message without posting."
        ),
    )
    p.add_argument(
        "--notify-email", action="store_true",
        help=(
            "Email the reporters' Google Group (MERIDIAN_EMAIL_TO) when a new "
            "GACC reference month has been ingested: GACC source links and "
            "snapshot hashes, no figures, no portal link. One email per month, "
            "recorded in notification_sends (re-runs are no-ops; failures "
            "retry). Unset recipient or no Gmail token → logged no-op. "
            "Combine with --dry-run to preview without sending."
        ),
    )
    p.add_argument(
        "--notify-email-authorise", action="store_true",
        help=(
            "One-off: open a browser to authorise the gmail.send token used by "
            "--notify-email (saved to ~/.config/meridian/gmail-token.json)."
        ),
    )
    p.add_argument(
        "--llm-rejections", action="store_true",
        help=(
            "Print recent rows from llm_rejection_log — LLM-framing "
            "outputs the verifier rejected (parse failure or numeric "
            "verification failure). Each row shows cluster name, stage, "
            "reason, detail, and a preview of the rejected prose. Use "
            "--limit N to control how many rows to show (default 20). "
            "No writes."
        ),
    )
    p.add_argument(
        "--periodic-history", action="store_true",
        help=(
            "Print recent rows from periodic_run_log — one row per "
            "`--periodic-run` invocation, including no-ops. Pairs with "
            "brief_runs (which only has rows for cycles that wrote an "
            "export). Use --limit N. No writes."
        ),
    )
    p.add_argument(
        "--emit-history", action="store_true",
        help=(
            "Print recent rows from findings_emit_log — one row per "
            "`detect_X()` analyser invocation, with the emit counts "
            "(new / confirmed / superseded) the analyser produced. Use "
            "--limit N. No writes."
        ),
    )
    p.add_argument(
        "--limit", type=int, default=20, metavar="N",
        help=(
            "With --llm-rejections / --periodic-history / --emit-history: "
            "how many rows to show. Default 20."
        ),
    )
    args = p.parse_args()

    if args.probe_source:
        probe_source(args.probe_source)
        return

    if args.source_poll is not None:
        source_poll(args.source_poll or None, force=args.force,
                    skip_llm=args.skip_llm)
        return

    if args.gacc_poll:
        gacc_poll(force=args.force, skip_llm=args.skip_llm)
        return

    if args.log_check:
        if not args.log_result:
            p.error("--log-check requires --log-result")
        import routine_log
        rid = routine_log.log_check(
            args.log_check,
            args.log_result,
            expectation=args.log_expectation,
            candidate_period=args.log_period,
            notes=args.log_notes,
            error=args.log_error,
            duration_ms=args.log_duration_ms,
        )
        log.info(
            "routine_check_log id=%d (source=%s result=%s expectation=%s)",
            rid, args.log_check, args.log_result, args.log_expectation,
        )
        return

    if args.source_status:
        import routine_log
        statuses = routine_log.compute_status()
        lifecycle = routine_log.compute_lifecycle()
        print(routine_log.render_status_table(statuses, lifecycle), end="")
        return

    if args.notify_chat:
        import notify
        result = notify.notify_new_data(dry_run=args.dry_run)
        print(result.summary())
        if result.message and (args.dry_run or not result.posted):
            print("---")
            print(result.message)
        return

    if args.notify_email_authorise:
        import notify_email
        notify_email.authorise()
        return

    if args.notify_email:
        import notify_email
        result = notify_email.notify_gacc_email(dry_run=args.dry_run)
        print(result.summary())
        if result.body and args.dry_run:
            print("---")
            print(f"Subject: {result.subject}")
            print(result.body)
        return

    if args.llm_rejections:
        import llm_rejection_log
        rows = llm_rejection_log.recent_rejections(limit=args.limit)
        print(llm_rejection_log.render_rejections(rows), end="")
        return

    if args.periodic_history:
        import periodic_run_log
        rows = periodic_run_log.recent_cycles(limit=args.limit)
        print(periodic_run_log.render_cycles(rows), end="")
        return

    if args.emit_history:
        import findings_emit_log
        rows = findings_emit_log.recent_runs(limit=args.limit)
        print(findings_emit_log.render_runs(rows), end="")
        return

    if args.finding_provenance is not None:
        import provenance
        path = provenance.generate_for_finding(
            args.finding_provenance, force=args.force,
        )
        print(path)
        return

    if args.groups_glossary:
        from datetime import date as _date
        from pathlib import Path as _Path
        import briefing_pack.render_groups as _rg
        out = _Path(args.out) if args.out else (
            _Path(f"exports/groups-glossary-{_date.today().isoformat()}.md")
        )
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(_rg.render_groups())
        log.info("Wrote groups glossary to %s (%d bytes)", out, out.stat().st_size)
        print(out)
        return

    if args.portal_snapshot is not None:
        # Standalone, on-demand portal snapshot. Reuses the exact read-only
        # path periodic-run uses for 04_Portal/, but records NO brief_runs row
        # — so refreshing the live portal never advances the subscriber cycle
        # or moves the 'since last brief' baseline. Publishes too when a bucket
        # is configured (the common "refresh the portal now" case).
        # NB: briefing_pack and periodic are module-level imports — do NOT
        # re-import locally here, or Python makes them function-local and the
        # earlier briefing_pack.DEFAULT_TOP_N at parser-build time breaks.
        if args.portal_takes and args.portal_reuse_takes:
            print("--portal-takes and --portal-reuse-takes are mutually "
                  "exclusive: the first regenerates the takes (pays for fresh "
                  "LLM output — use it when the content changed); the second "
                  "carries the prior takes forward (free — for amending a "
                  "release). Pick one.")
            return
        out_dir = args.portal_snapshot
        period = briefing_pack.latest_eurostat_period()
        if period is None:
            print("No Eurostat data ingested yet — nothing to snapshot "
                  "(ingest a period first).")
            return
        # Resolve the bucket up front: --portal-reuse-takes reads the live
        # snapshot from it at BUILD time (the served index.html is pre-rendered,
        # so prior takes must be grafted before render — not at publish).
        bucket = args.portal_bucket or os.environ.get("PORTAL_BUCKET")
        if args.portal_reuse_takes and not bucket:
            print("--portal-reuse-takes needs a portal bucket to read the prior "
                  "takes from — pass --portal-bucket or set PORTAL_BUCKET.")
            return
        # Will this snapshot actually go live? If so, reuse-takes reads the prior
        # snapshot strictly — a read error refuses the publish rather than
        # shipping takes-less while reporting success.
        publishing = bool(bucket) and not args.portal_no_publish
        import portal_publish
        try:
            portal_dir = periodic.write_portal_snapshot(
                out_dir, period, generate_takes=args.portal_takes,
                write_workbook=True,  # so the Tables-tab /data.xlsx download resolves (no briefing-pack run on this path)
                reuse_takes=args.portal_reuse_takes, portal_bucket=bucket,
                publishing=publishing,
            )
        except portal_publish.PriorSnapshotUnreadable as e:
            print(f"Refusing to publish: --portal-reuse-takes could not read the "
                  f"prior snapshot to carry takes forward.\n  {e}\n"
                  f"  Retry with the project + --portal-bucket/PORTAL_BUCKET "
                  f"reachable, or drop --portal-reuse-takes to rebuild with "
                  f"fresh/empty takes (use --portal-no-publish to preview first).")
            return
        if portal_dir is None:
            print("Portal snapshot failed — see logs.")
            return
        print(f"Portal snapshot written to {portal_dir} "
              f"(data_period {period}; no brief_runs row — cycle unaffected).")
        if bucket and not args.portal_no_publish:
            import portal_publish
            written = portal_publish.publish_snapshot(out_dir, bucket=bucket)
            print("Published:")
            for dest in written:
                print(f"  {dest}")
            if args.portal_warm:
                service = os.environ.get("PORTAL_SERVICE", "meridian-portal")
                region = os.environ.get("PORTAL_REGION")
                if region:
                    ok = portal_publish.warm_service(service, region)
                    print(f"  warmed {service} (min-instances=1): "
                          f"{'ok' if ok else 'failed — see logs'}")
                else:
                    print("  --portal-warm skipped: set PORTAL_REGION")
        else:
            if args.portal_no_publish and bucket:
                # Preview: built (with prior takes grafted in, if --portal-reuse-
                # takes) but deliberately not published. The local index.html is
                # the exact artefact --upload-to-portal would publish.
                print(f"  --portal-no-publish: built locally, NOT published.")
                print(f"  Preview:  open {out_dir}/04_Portal/index.html")
            pub_bucket = bucket or "<NAME>"
            print(f"  To publish: python scrape.py --upload-to-portal "
                  f"{out_dir} --portal-bucket {pub_bucket}")
        return

    if args.upload_to_portal:
        import portal_publish
        written = portal_publish.publish_snapshot(
            args.upload_to_portal, bucket=args.portal_bucket,
        )
        print("Portal snapshot published:")
        for dest in written:
            print(f"  {dest}")
        if args.portal_warm:
            service = os.environ.get("PORTAL_SERVICE", "meridian-portal")
            region = os.environ.get("PORTAL_REGION")
            if region:
                ok = portal_publish.warm_service(service, region)
                print(f"  warmed {service} (min-instances=1): "
                      f"{'ok' if ok else 'failed — see logs'}")
            else:
                print("  --portal-warm skipped: set PORTAL_REGION")
        return

    if args.upload_to_drive:
        import briefing_pack.drive_export as drive_export
        res = drive_export.export_bundle_to_drive(args.upload_to_drive)
        print(f"\nDrive folder: {res['folder_name']} ({res['folder_id']})")
        for name, d in res["docs"].items():
            extra = (
                f"  ({d['anchors_minted']} anchors, "
                f"{d.get('links_fixed', 0)} links fixed)"
                if "anchors_minted" in d else "  (Sheet)"
            )
            print(f"  {name}: {d['link']}{extra}")
        print(f"  markdown subfolder: {len(res['raw'])} raw files")
        return

    if args.periodic_run:
        # Top up the share denominator before the analysers read it. Guarded:
        # a refresh failure must not sink the cycle — run_periodic's own
        # staleness check reports a table that is still behind.
        try:
            wa = ensure_world_aggregates_current()
            if wa["filled"]:
                log.info("World-aggregates refresh: %s", wa)
        except Exception:
            log.exception("World-aggregates refresh failed (continuing)")
        # Read Eurostat's current series if a read is due, before the
        # analysers: the EU-27 headline lines are computed on it. Guarded
        # the same way.
        europe_lines: list[str] = []
        fetch_failed = _eurostat_current_step("periodic-run")
        if fetch_failed:
            europe_lines.append(fetch_failed)
        # Serialised with the fast poller's cycle (see SOURCE_LOCK_KEYS): if
        # the poller is mid-cycle for a just-landed Eurostat month, wait for
        # it and then no-op on the already-published period.
        europe_refresh = None
        with _source_lock("periodic", wait=True):
            result = periodic.run_periodic(
                force=args.force,
                out_dir=args.export_dir,
                top_n=args.briefing_top_n,
                llm_model=args.llm_model,
                skip_llm=args.skip_llm,
                generate_takes=args.portal_takes,
            )
            if not result.action_taken:
                # Nothing new for the main cycle, which would have recomputed
                # every line. The EU-27 lines may still need it: a version of
                # Eurostat's series read since they were computed (the month
                # arriving in the data service after the monthly file, or a
                # revision). Findings only here; the snapshot waits until the
                # GACC track has run, so one run builds at most one.
                try:
                    europe_refresh = periodic.refresh_europe_comparisons(
                        out_dir=args.export_dir, rebuild=False)
                    log.info("eurostat-current refresh: %s", europe_refresh.reason)
                except Exception as exc:
                    log.exception("Eurostat current-series refresh failed (continuing)")
                    europe_lines.append(
                        f"Eurostat current series: refresh FAILED — {exc}")
        log.info("periodic-run: %s", result.reason)
        # The GACC track piggybacks on the same daily invocation so the
        # Routine needs no new step: a fresh GACC period (or the
        # dual-currency second release for the current one) is picked up
        # here. Guarded — a gacc-track failure must not sink the main
        # cycle's output; its crash already wrote a periodic_run_log row
        # (track='gacc') for --periodic-history. Deliberately NOT forced by
        # --force: forcing a main rerun shouldn't churn the GACC page
        # (use --gacc-update-run --force for that).
        gacc_result = None
        try:
            gacc_result = periodic.run_gacc_update(
                force=False, out_dir=args.export_dir,
                skip_llm=args.skip_llm)
            log.info("gacc-update: %s", gacc_result.reason)
            gacc_summary = gacc_result.summary()
        except Exception as exc:
            gacc_summary = (
                f"GACC update: cycle FAILED — {exc} "
                "(see `python scrape.py --periodic-history`)"
            )
        if europe_refresh is not None and europe_refresh.needs_snapshot:
            if gacc_result is not None and gacc_result.portal_dir:
                # The GACC track rebuilt the whole one-blob snapshot after
                # the EU-27 findings changed, so it already holds them.
                europe_refresh.needs_snapshot = False
                europe_refresh.snapshot_covered_by = gacc_result.bundle_dir
            else:
                try:
                    europe_refresh = periodic.snapshot_europe_refresh(
                        europe_refresh, out_dir=args.export_dir)
                except Exception:
                    log.exception("Snapshot after the Eurostat refresh failed")
                    europe_refresh.snapshot_attempted = True
        if europe_refresh is not None and europe_refresh.action_taken:
            europe_lines.append(europe_refresh.summary())
        if not result.action_taken:
            # run_periodic carries this warning itself when it writes an
            # export; on a no-op it prints no warnings, and the state can
            # last from a release morning until Eurostat's data service
            # catches up.
            try:
                held = periodic.europe_comparisons_warning(
                    _latest_release_period("eurostat"))
            except Exception:
                log.exception("EU-27 comparisons check failed")
                held = None
            if held:
                europe_lines.append(f"WARNING: {held}")
        # Human-readable per-run report for the scheduling layer (the
        # Routine agent) to surface — and, when a briefing was generated,
        # the exact manual `--upload-to-drive` command (we don't auto-publish).
        print(result.summary())
        for line in europe_lines:
            print(line)
        print(gacc_summary)
        unit_warning = _gacc_headline_unit_warning()
        if unit_warning:
            print(unit_warning)
        # Then the findings path on its own final line, so a brittle wrapper
        # can still capture it (empty string on a no-op).
        print(result.findings_path or "")
        return

    if args.gacc_update_run:
        gacc_result = periodic.run_gacc_update(
            force=args.force, out_dir=args.export_dir,
            skip_llm=args.skip_llm)
        log.info("gacc-update: %s", gacc_result.reason)
        print(gacc_result.summary())
        return

    if args.analyse == "mirror-trade":
        counts = anomalies.detect_mirror_trade_gaps(
            period=args.analyse_period,
        )
        log.info("Mirror-trade analysis: %s", counts)
        return

    if args.analyse == "mirror-gap-trends":
        counts = anomalies.detect_mirror_gap_trends(
            window_months=args.trend_window,
            z_threshold=args.z_threshold,
            period=args.analyse_period,
        )
        log.info("Mirror-gap trend analysis: %s", counts)
        return

    if args.analyse == "hs-group-yoy":
        counts = anomalies.detect_hs_group_yoy(
            group_names=args.hs_group,
            yoy_threshold_pct=args.yoy_threshold,
            flow=args.flow,
            low_base_threshold_eur=args.low_base_threshold,
            comparison_scope=args.comparison_scope,
        )
        log.info("HS-group YoY analysis (flow=%d, scope=%s): %s",
                 args.flow, args.comparison_scope, counts)
        return

    if args.analyse == "hs-group-trajectory":
        # Reads from active hs_group_yoy findings matching the scope. Re-run
        # hs-group-yoy with the matching --comparison-scope first if needed.
        counts = anomalies.detect_hs_group_trajectories(
            group_names=args.hs_group, flow=args.flow,
            low_base_threshold_eur=args.low_base_threshold,
            smooth_window=args.smooth_window,
            comparison_scope=args.comparison_scope,
        )
        log.info("HS-group trajectory analysis (flow=%d): %s", args.flow, counts)
        return

    if args.analyse == "cn8-biggest-mover":
        # Biggest single-product (CN8) mover within the watched HS prefixes —
        # finer than hs-group-yoy (roadmap "Biggest mover KPI", Option A).
        # Imports only (flow=1). Reads eurostat_raw_rows.
        counts = anomalies.detect_cn8_biggest_mover()
        log.info("CN8 biggest-mover analysis: %s", counts)
        return

    if args.analyse == "gacc-aggregate-yoy":
        # GACC-only YoY for non-EU partner aggregates (ASEAN, RCEP, Belt&Road,
        # Africa, Latin America, world Total). No mirror-comparison; the
        # editorial story is "is China-bloc trade growing or shrinking" rather
        # than "do the two sides agree".
        flow_str = "export" if args.flow == 1 else "import"
        counts = anomalies.detect_gacc_aggregate_yoy(
            flow=flow_str, yoy_threshold_pct=args.yoy_threshold,
        )
        log.info("GACC-aggregate YoY analysis (flow=%s): %s", flow_str, counts)
        return

    if args.analyse == "gacc-bilateral-aggregate-yoy":
        # Bilateral counterpart to gacc-aggregate-yoy: EU bloc + single-country
        # GACC partners. Each finding carries three YoY operators side-by-side
        # (12mo rolling, YTD cumulative, single-month) so the brief can quote
        # whichever cadence matches the story being written. Surfaces the
        # Soapbox A1 lead claim ($201bn EU exports Jan-Apr 2026, +19% YoY).
        flow_str = "export" if args.flow == 1 else "import"
        counts = anomalies.detect_gacc_bilateral_aggregate_yoy(
            flow=flow_str, yoy_threshold_pct=args.yoy_threshold,
        )
        log.info("GACC bilateral-aggregate YoY analysis (flow=%s): %s", flow_str, counts)
        return

    if args.analyse == "gacc-commodity-yoy":
        # GACC's section-5/6 headline-commodity catalogue (~30 curated
        # commodities, China↔world, no partner dimension). Single-month +
        # YTD YoY in native CNY (GACC's own comparison basis, cross-checked
        # against the pct printed on the page) plus quantity YoY — the
        # "car exports +71% to 1.06mn units" register. Feeds the GACC-only
        # page's commodity-highlights block.
        # See dev_notes/2026-07-14-gacc-commodity-highlights.md.
        flow_str = "export" if args.flow == 1 else "import"
        counts = anomalies.detect_gacc_commodity_yoy(
            flow=flow_str, yoy_threshold_pct=args.yoy_threshold,
        )
        log.info("GACC commodity YoY analysis (flow=%s): %s", flow_str, counts)
        return

    if args.analyse == "partner-share":
        # China's share of EU-27 imports/exports per HS group, by value
        # AND by quantity_kg. Numerator: eurostat_raw_rows (CN+HK+MO).
        # Denominator: eurostat_world_aggregates (all 246 partners) —
        # pre-populate via `--eurostat-world-aggregates-period YYYY-MM`
        # before running this analyser. Surfaces the Soapbox A1
        # "China supplied X% of EU imports of Y, bigger in tonnes than
        # in euros" register.
        counts = anomalies.detect_partner_share(
            group_names=args.hs_group, flow=args.flow,
        )
        log.info("partner-share analysis (flow=%d): %s", args.flow, counts)
        return

    if args.analyse == "trade-balance":
        # EU–China all-goods trade deficit (imports minus exports), framed
        # per day. No flow axis — emits both partner scopes (CN+HK+MO and
        # CN-only) in one pass. Eurostat-only; reads the 000TOTAL aggregate
        # rows. Surfaces the "€1bn a day" register the press quotes.
        counts = anomalies.detect_eu_china_trade_balance()
        log.info("EU–China trade-balance analysis: %s", counts)
        return

    if args.analyse == "china-all-goods-share":
        # China's share of EU-27 extra-EU all-goods trade — the dependency
        # donut + trend line. Numerator: eurostat_raw_rows 000TOTAL (CN+HK+MO);
        # denominator: eurostat_world_aggregates 000TOTAL (extra-EU) — populate
        # via `--eurostat-world-aggregates-period YYYY-MM` (default prefixes now
        # include 000TOTAL) before running this. From 2019-01 (pre-v2 numerator
        # dupes make 2017-18 unreliable).
        counts = anomalies.detect_china_all_goods_share()
        log.info("China all-goods share analysis: %s", counts)
        return

    if args.brief_dry_run:
        # What both tabs would say first, from facts computed in memory.
        # Read connections only; no finding is stored.
        import release_brief
        period = None
        if args.brief_period:
            y, m = args.brief_period.split("-")
            period = date(int(y), int(m), 1)
        print(release_brief.dry_run_report(months=args.brief_months, period=period))
        return

    if args.analyse == "comparative-facts":
        # Records, streaks, counts above a round number, two-year change and
        # the running total against the record year, for every monthly line
        # held, in the currency each source publishes. One finding per
        # (line, month) under subkind 'comparative_facts'.
        import comparative_facts
        counts = comparative_facts.detect_comparative_facts(
            anchors=args.facts_anchors, dry_run=args.facts_dry_run,
        )
        if args.facts_dry_run:
            print(comparative_facts.format_dry_run(counts))
        else:
            log.info("comparative-facts analysis: %s", counts)
        return

    if args.analyse == "llm-framing":
        counts = llm_framing.detect_llm_framings(
            group_names=args.hs_group,
            model=args.llm_model,
        )
        log.info("LLM framing run: %s", counts)
        return

    if args.export_sheet:
        out = sheets_export.export(
            out_format=args.out_format,
            out_path=args.out_path,
            spreadsheet_id=args.spreadsheet_id,
        )
        log.info("Exported to %s", out)
        return

    if args.briefing_pack:
        brief_path, leads_path = briefing_pack.export(
            out_dir=args.export_dir,
            scope_label=args.export_scope,
            top_n=args.briefing_top_n,
            record=not args.no_record,
            with_provenance=args.with_provenance,
            docx=args.docx,
        )
        log.info("Wrote briefing pack to %s", brief_path)
        log.info("Wrote investigation leads to %s", leads_path)
        return

    if args.fetch_fx:
        for ccy in args.fetch_fx:
            counts = fx.populate_fx_rates_from_ecb(ccy.upper(), since=args.fx_since)
            log.info("FX %s/EUR: %s", ccy.upper(), counts)
        return

    if args.audit_labels:
        with db.transaction() as conn, conn.cursor() as cur:
            cur.execute("SELECT name, hs_patterns, created_by FROM hs_groups")
            rows = cur.fetchall()
        names = {r[0] for r in rows}
        patterns_by_group = {r[0]: (r[1] or []) for r in rows}
        held = {r[0] for r in rows if db.is_held_created_by(r[2])}

        dead = labels.dead_member_refs(names)
        print(f"Dead label references ({len(dead)}):"
              if dead else "Dead label references: none — every member "
              "group resolves.")
        for lab_name, missing in dead:
            print(f"  {lab_name!r} -> missing group {missing!r}")

        unthemed = [g for g in labels.unthemed_groups(names) if g not in held]
        print(f"\nLive groups with no theme ({len(unthemed)}) — informational; "
              "broad catch-alls are theme-less by design:")
        for g in unthemed:
            print(f"  {g}")

        collisions = labels.subset_pattern_collisions(patterns_by_group)
        print(f"\nSubset pattern collisions ({len(collisions)}) — a group's "
              "codes wholly inside another's. A curated CN8 leaf inside a broad "
              "parent is expected; a same-granularity pair (a shared exact "
              "prefix, ‡) is likely a duplicate to reconcile:")
        for sub, sup in collisions:
            st, pt = labels.themes_for_group(sub), labels.themes_for_group(sup)
            # ‡ marks an exact shared prefix — the two overlap at the same
            # granularity rather than the child nesting under a broader code.
            shared = labels._prefixes([*patterns_by_group[sub]]) & \
                labels._prefixes([*patterns_by_group[sup]])
            mark = " ‡" if shared else ""
            print(f"  {sub!r} ⊆ {sup!r}{mark}  themes {st} vs {pt}")
        return

    if args.eurostat_coverage:
        start, end = args.eurostat_coverage
        partner = (args.partner[0] if args.partner else "CN")
        gaps = db.eurostat_coverage_gaps(
            start, end, partner=partner,
            exclude_reporters=anomalies.EU27_EXCLUDE_REPORTERS)
        if not gaps:
            print(f"No Eurostat 000TOTAL coverage gaps in "
                  f"{start:%Y-%m}..{end:%Y-%m}")
        else:
            print(f"Eurostat 000TOTAL coverage gaps ({len(gaps)}):")
            for period, rep in gaps:
                print(f"  {period:%Y-%m}  {rep}")
        return

    if args.eurostat_period:
        partners = set(args.partner) if args.partner else {"CN"}
        reporters = set(args.eurostat_reporter) if args.eurostat_reporter else None
        hs_prefixes = tuple(args.hs_prefix) if args.hs_prefix else None
        scrape_eurostat(args.eurostat_period, partners=partners,
                        hs_prefixes=hs_prefixes, reporters=reporters,
                        dry_run=args.dry_run)
        return

    if args.eurostat_current_totals:
        print(eurostat_current_totals(dry_run=args.dry_run, force=args.force,
                                      out_dir=args.export_dir))
        return

    if args.eurostat_world_aggregates_period:
        # If the user didn't pass --hs-prefix, derive from active hs_groups
        # so we only aggregate what the analysers care about.
        hs_prefixes = (
            tuple(args.hs_prefix)
            if args.hs_prefix
            else _world_aggregate_hs_prefixes_from_hs_groups()
        )
        scrape_eurostat_world_totals(
            args.eurostat_world_aggregates_period,
            hs_prefixes=hs_prefixes,
            dry_run=args.dry_run,
        )
        return

    if args.hmrc_period:
        scrape_hmrc(args.hmrc_period, dry_run=args.dry_run)
        return

    if args.gacc_replay_snapshots:
        outcomes: list[dict[str, Any]] = []
        counts = replay_gacc_snapshots(dry_run=args.dry_run, outcomes=outcomes)
        print(f"Replay summary: {counts}")
        print(format_replay_inventory(outcomes))
        return

    run_scrape(
        urls=[args.url] if args.url else None,
        dry_run=args.dry_run,
        force_refetch=args.force_refetch,
    )


if __name__ == "__main__":
    main()
