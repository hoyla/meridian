"""Postgres access layer.

Thin functional wrapper around psycopg2. No ORM — keeps the SQL legible and
matches the fuel-finder pattern.
"""

import json
import logging
import os
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import psycopg2
import psycopg2.errors
import psycopg2.extras

from api_client import FetchResult

if TYPE_CHECKING:
    from datetime import date
    from parse import ReleaseMetadata

log = logging.getLogger(__name__)


def _conn():
    return psycopg2.connect(os.environ["DATABASE_URL"])


@contextmanager
def transaction():
    conn = _conn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def group_display_names(cur) -> dict[str, str]:
    """name -> reader-facing display name for every hs_group.

    `name` is the stable internal key — analysers and ~all tests key off it,
    and every finding snapshots it into detail.group.name. `display_name` is
    the journalist-editable label readers should see. This resolver returns
    COALESCE(display_name, name) so render code can substitute the display
    string at output time without touching the stored key; groups with no
    display_name map to themselves (identity), so callers apply it
    unconditionally. Uses an independent cursor on the caller's connection, so
    it neither disturbs the caller's cursor state nor cares whether that cursor
    is a RealDictCursor.
    """
    with cur.connection.cursor() as c:
        c.execute("SELECT name, COALESCE(display_name, name) FROM hs_groups")
        return {r[0]: r[1] for r in c.fetchall()}


# A group is "held back" from the published rankings (the Standout movers list
# and the Biggest-mover KPI) when its `created_by` carries a hold prefix:
#   'hidden:' — analysed and previewable, deliberately staged out of the
#              rankings until a journalist promotes it (valid, just not live yet)
#   'draft:'  — methodology not yet validated (also kept out of the headlines)
# Held groups are STILL analysed and STILL listed — flagged — in Sector detail,
# so they can be eyeballed in a --portal-no-publish preview and promoted by
# editing the prefix off `created_by`. Promotion needs no schema change.
HELD_CREATED_BY_PREFIXES = ("hidden:", "draft:")


def is_held_created_by(created_by: str | None) -> bool:
    """True if a group with this `created_by` is held back from the published
    rankings (see HELD_CREATED_BY_PREFIXES)."""
    return (created_by or "").startswith(HELD_CREATED_BY_PREFIXES)


def held_group_names(cur) -> set[str]:
    """The set of hs_group `name`s held back from the published rankings.

    Single source of truth for the gate so the two ranking surfaces
    (`_compute_top_movers`, `_biggest_mover_indicator`) can't drift on the
    prefix definition. Uses an independent cursor, RealDictCursor-agnostic."""
    with cur.connection.cursor() as c:
        c.execute("SELECT name, created_by FROM hs_groups")
        return {r[0] for r in c.fetchall() if is_held_created_by(r[1])}


def start_run(source_url: str) -> int:
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (source_url,),
        )
        return cur.fetchone()[0]


def finish_run(
    run_id: int,
    status: str,
    http_status: int | None = None,
    error_message: str | None = None,
) -> None:
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE scrape_runs
               SET status = %s, http_status = %s, error_message = %s, ended_at = now()
             WHERE id = %s
            """,
            (status, http_status, error_message, run_id),
        )


def gacc_release_url_already_processed(url: str) -> str | None:
    """Return the terminal status ('success' or 'no_parser') of the most recent
    scrape_runs row for this URL, or None if no terminal row exists.

    Used by the GACC walker to skip re-fetching URLs that already have a
    deterministic outcome. 'failed' is intentionally excluded — those are
    transient errors worth retrying on the next walk.
    """
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT status
              FROM scrape_runs
             WHERE source_url = %s
               AND status IN ('success', 'no_parser')
             ORDER BY started_at DESC
             LIMIT 1
            """,
            (url,),
        )
        row = cur.fetchone()
        return row[0] if row else None


def gacc_release_exists(section_number: int, period: "date", currency: str) -> bool:
    """True if a live GACC release row already covers this (section, period,
    currency) cell — regardless of release_kind.

    Used to tell a genuinely held-back release from a page superseded by its
    canonical sibling: when a section-4 page trips the currency/unit floor
    (the release-184 shape) but a live release for the same cell already
    exists, the data is safe and the bad page is a duplicate to retire as
    'no_parser', not a 'failed' to re-alert every walk. See
    parse.CurrencyUnitMismatch and scrape.scrape_release."""
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1 FROM releases
             WHERE source = 'gacc' AND section_number = %s
               AND period = %s AND currency = %s
             LIMIT 1
            """,
            (section_number, period, currency),
        )
        return cur.fetchone() is not None


def month_arrival_predicate(alias: str = "") -> str:
    """SQL predicate on `releases`: rows that count towards "this source's
    month has arrived". `alias` is the table alias, without the dot.

    Several parts of the system take the newest month in `releases` as the
    sign that a month has arrived: the release-day poller's cadence and its
    overdue alert, the GACC page's trigger, the reporter email, the
    source-status table. For GACC that meant "a by-country or commodity
    table for the month is held", because those were the only tables with a
    parser. Since 2026-12-16 the headline totals table (section 1) is parsed
    too, and it must not count: the GACC page is built from the by-country
    table. If a headline page stored a few minutes before the by-country
    table moved the newest month on, the poller would stop polling for the
    month, the reporter email would go out with the headline links alone,
    and the by-country table would be logged against the month after.

    So a GACC month arrives exactly when it did before the headline table
    was parsed. Headline pages are still new releases: a walk that stores
    one reports new data, and the GACC track's quiet refresh rebuilds the
    page with it (briefing_pack.latest_gacc_release_seen_at reads every
    section). See dev_notes/2026-12-16-comparative-facts-and-published-
    figures.md, "When a GACC month has arrived"."""
    a = f"{alias}." if alias else ""
    return f"({a}source <> 'gacc' OR {a}section_number IS DISTINCT FROM 1)"


def gacc_headline_only_month() -> "date | None":
    """The newest GACC month for which only the headline totals table
    (section 1) is held, when it is newer than every month that has arrived
    (see `month_arrival_predicate`); else None. Used to say so in the run
    log: the month is not treated as arrived, and a reader of the log
    should know why new releases did not produce a new page."""
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT MAX(period) FILTER (WHERE section_number = 1),
                   MAX(period) FILTER (WHERE section_number IS DISTINCT FROM 1)
              FROM releases
             WHERE source = 'gacc'
            """
        )
        headline, other = cur.fetchone()
    if headline is not None and (other is None or headline > other):
        return headline
    return None


def save_snapshot(run_id: int, response: FetchResult) -> int:
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO source_snapshots
                   (scrape_run_id, url, content_type, content_sha256, content_bytes)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING id
            """,
            (
                run_id,
                response.url,
                response.content_type,
                response.sha256,
                psycopg2.Binary(response.content),
            ),
        )
        return cur.fetchone()[0]


_EUROSTAT_RAW_COLS = (
    "scrape_run_id", "period", "reporter", "partner", "trade_type", "product_nc",
    "product_sitc", "product_cpa21", "product_cpa22", "product_bec", "product_bec5",
    "product_section", "flow", "stat_procedure", "suppl_unit",
    "value_eur", "value_nac", "quantity_kg", "quantity_suppl_unit",
)


def bulk_insert_eurostat_raw_rows(scrape_run_id: int, raw_rows: list[dict]) -> list[int]:
    """Insert raw Eurostat rows verbatim. Returns the inserted ids in input order
    so the caller can pair them with their dicts for downstream aggregation."""
    if not raw_rows:
        return []
    cols_sql = ", ".join(_EUROSTAT_RAW_COLS)
    placeholders = "(" + ", ".join(["%s"] * len(_EUROSTAT_RAW_COLS)) + ")"
    rows_values = []
    for r in raw_rows:
        rows_values.append(tuple([scrape_run_id if c == "scrape_run_id" else r.get(c) for c in _EUROSTAT_RAW_COLS]))
    with transaction() as conn, conn.cursor() as cur:
        # execute_values would be ideal but psycopg2.extras adds dependency; manual mogrify is fine.
        args_str = b",".join(cur.mogrify(placeholders, v) for v in rows_values)
        cur.execute(
            f"INSERT INTO eurostat_raw_rows ({cols_sql}) VALUES " + args_str.decode("utf-8") + " RETURNING id"
        )
        return [r[0] for r in cur.fetchall()]


_EUROSTAT_WORLD_AGG_COLS = (
    "scrape_run_id", "period", "reporter", "product_nc", "flow",
    "value_eur", "quantity_kg", "quantity_suppl_unit",
    "n_partners_summed", "n_raw_rows",
)


def bulk_upsert_eurostat_world_aggregates(
    scrape_run_id: int, agg_rows: list[dict],
) -> int:
    """Upsert pre-summed all-partner totals into eurostat_world_aggregates.
    Conflict target is the natural key (period, reporter, product_nc, flow);
    on conflict, value/quantity/n_partners/n_raw_rows + scrape_run_id are
    updated to the latest computed values. Returns the number of rows
    affected (Postgres reports inserted+updated as the same)."""
    if not agg_rows:
        return 0
    cols_sql = ", ".join(_EUROSTAT_WORLD_AGG_COLS)
    placeholders = "(" + ", ".join(["%s"] * len(_EUROSTAT_WORLD_AGG_COLS)) + ")"
    rows_values = []
    for r in agg_rows:
        rows_values.append(tuple([
            scrape_run_id if c == "scrape_run_id" else r.get(c)
            for c in _EUROSTAT_WORLD_AGG_COLS
        ]))
    set_clause = ", ".join(
        f"{c} = EXCLUDED.{c}"
        for c in _EUROSTAT_WORLD_AGG_COLS
        if c not in ("period", "reporter", "product_nc", "flow")
    ) + ", computed_at = now()"
    with transaction() as conn, conn.cursor() as cur:
        args_str = b",".join(cur.mogrify(placeholders, v) for v in rows_values)
        cur.execute(
            f"INSERT INTO eurostat_world_aggregates ({cols_sql}) VALUES "
            + args_str.decode("utf-8")
            + " ON CONFLICT (period, reporter, product_nc, flow) DO UPDATE SET "
            + set_clause
        )
        return cur.rowcount


def find_or_create_eurostat_release(period: "date", source_url: str) -> int:
    """Resolve the Eurostat natural key (period) to a release id under source='eurostat'.
    GACC-only fields (section_number, currency, release_kind) stay NULL."""
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO releases (source, period, source_url)
            VALUES ('eurostat', %s, %s)
            ON CONFLICT (period) WHERE source = 'eurostat'
            DO UPDATE SET
                last_seen_at = now(),
                source_url   = EXCLUDED.source_url
            RETURNING id
            """,
            (period, source_url),
        )
        return cur.fetchone()[0]


def eurostat_reporters_present_for_period(
    period: "date", partners: set[str] | None = None,
) -> set[str]:
    """Member-state reporters that already have at least one raw row for the
    given Eurostat period, optionally scoped to a partner set. The raw-row
    insert is append-only (no ON CONFLICT), so callers use this to keep
    re-ingest *additive* — surgical backfills skip reporters already stored and
    a whole-period re-run is refused, both of which prevent silent duplication.
    The `partners` scope matters: presence is partner-specific, so ingesting a
    *new* partner (e.g. --partner US) into a period that already holds CN rows
    must not be mistaken for 'already done'. (A genuine *revision* of stored
    values is deeper work: delete + observation FK re-derivation, not a blind
    re-insert.)"""
    with transaction() as conn, conn.cursor() as cur:
        if partners:
            cur.execute(
                "SELECT DISTINCT reporter FROM eurostat_raw_rows "
                " WHERE period = %s AND partner = ANY(%s)",
                (period, sorted(partners)),
            )
        else:
            cur.execute(
                "SELECT DISTINCT reporter FROM eurostat_raw_rows WHERE period = %s",
                (period,),
            )
        return {r[0] for r in cur.fetchall()}


def eurostat_coverage_gaps(
    start: "date", end: "date", partner: str = "CN",
    exclude_reporters: tuple[str, ...] = ("GB",),
) -> list[tuple["date", str]]:
    """Member-state months missing from the Eurostat `000TOTAL` set across
    [start, end]. The expected reporter set is data-driven: the union of every
    reporter that filed a `partner` 000TOTAL row anywhere in the window. A
    reporter present in some months but absent in another is a coverage gap — a
    late/unreported member state silently dragging any spanning aggregate down
    (the failure mode that hid NL's missing March 2026). Returns (period,
    reporter) pairs, sorted.

    `exclude_reporters` drops reporters that legitimately come and go so they
    aren't flagged as gaps — defaults to GB (mirrors
    `anomalies.EU27_EXCLUDE_REPORTERS`; UK has pre-2020 EU-28 rows but no
    current ones, so a Brexit-spanning window would otherwise show spurious GB
    gaps). Note: a reporter absent across the *whole* window can't be detected
    this way — widen the window if a member state goes dark entirely."""
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            WITH present AS (
                SELECT DISTINCT period, reporter
                  FROM eurostat_raw_rows
                 WHERE partner = %s AND product_nc = '000TOTAL'
                   AND period BETWEEN %s AND %s
                   AND reporter <> ALL(%s)
            ),
            periods   AS (SELECT DISTINCT period   FROM present),
            reporters AS (SELECT DISTINCT reporter FROM present)
            SELECT p.period, r.reporter
              FROM periods p CROSS JOIN reporters r
              LEFT JOIN present pr
                     ON pr.period = p.period AND pr.reporter = r.reporter
             WHERE pr.reporter IS NULL
             ORDER BY p.period, r.reporter
            """,
            (partner, start, end, list(exclude_reporters)),
        )
        return [(row[0], row[1]) for row in cur.fetchall()]


def eurostat_coverage_gaps_multi(
    start: "date", end: "date",
    partners: tuple[str, ...] = ("CN", "HK", "MO"),
    exclude_reporters: tuple[str, ...] = ("GB",),
) -> list[tuple["date", str, str]]:
    """Coverage gaps across the full stored partner envelope (CN+HK+MO by
    default), each tagged with its partner. A thin loop over
    `eurostat_coverage_gaps` — used by the periodic completeness guard, which
    must not be blind to HK/MO: a missing HK/MO reporter-month understates the
    CN+HK+MO aggregate the briefing sums, just as a missing CN one does.

    Interpreting the result: a **CN** gap is near-certainly missing data (every
    member state trades mainland China every month). An **HK/MO** gap can be a
    genuine no-trade month for a smaller reporter (those flows are far thinner),
    so treat HK/MO as advisory — worth a glance, not automatically a backfill.
    Returns (period, reporter, partner), sorted."""
    out: list[tuple["date", str, str]] = []
    for partner in partners:
        out += [
            (period, reporter, partner)
            for (period, reporter) in eurostat_coverage_gaps(
                start, end, partner=partner, exclude_reporters=exclude_reporters)
        ]
    return sorted(out)


_HMRC_RAW_COLS = (
    "scrape_run_id", "period", "reporter", "partner",
    "product_nc", "product_hs6", "product_hs4", "product_hs2",
    "flow_type_id", "flow", "suppression_index", "port_id",
    "value_gbp", "value_eur", "net_mass_kg", "suppl_unit",
)


def _insert_hmrc_raw_rows(cur, scrape_run_id: int, raw_rows: list[dict]) -> list[int]:
    cols_sql = ", ".join(_HMRC_RAW_COLS)
    placeholders = "(" + ", ".join(["%s"] * len(_HMRC_RAW_COLS)) + ")"
    rows_values = []
    for r in raw_rows:
        rows_values.append(tuple([scrape_run_id if c == "scrape_run_id" else r.get(c) for c in _HMRC_RAW_COLS]))
    args_str = b",".join(cur.mogrify(placeholders, v) for v in rows_values)
    cur.execute(
        f"INSERT INTO hmrc_raw_rows ({cols_sql}) VALUES " + args_str.decode("utf-8") + " RETURNING id"
    )
    return [r[0] for r in cur.fetchall()]


def bulk_insert_hmrc_raw_rows(scrape_run_id: int, raw_rows: list[dict]) -> list[int]:
    """Insert raw HMRC OTS rows verbatim. Returns the inserted ids in input
    order so the caller can pair them with their dicts for downstream
    aggregation. Mirrors bulk_insert_eurostat_raw_rows."""
    if not raw_rows:
        return []
    with transaction() as conn, conn.cursor() as cur:
        return _insert_hmrc_raw_rows(cur, scrape_run_id, raw_rows)


def replace_hmrc_raw_rows_for_period(
    scrape_run_id: int, period: "date", raw_rows: list[dict],
) -> tuple[int, list[int]]:
    """Atomically swap the period's hmrc_raw_rows for a fresh fetch.

    hmrc_raw_rows has no natural-key unique constraint (the same OTS row can
    legitimately appear in multiple scrape runs), so re-ingest dedups by
    clearing the period before inserting. Delete and insert share ONE
    transaction: a failure anywhere rolls the delete back, so the raw layer
    can never be left cleared-but-unfilled for a period whose release row
    already exists (which no probe would re-ingest). The observations
    table's upsert handles its own idempotency; this only swaps the raw
    layer. Returns (deleted_count, inserted_ids)."""
    if not raw_rows:
        raise ValueError(
            "replace_hmrc_raw_rows_for_period called with no rows; "
            "refusing to clear the period's raw layer"
        )
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM hmrc_raw_rows WHERE period = %s", (period,))
        deleted = cur.rowcount
        return deleted, _insert_hmrc_raw_rows(cur, scrape_run_id, raw_rows)


def find_or_create_hmrc_release(period: "date", source_url: str) -> int:
    """Resolve the HMRC natural key (period) to a release id under source='hmrc'.
    Same pattern as Eurostat — one release per period."""
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO releases (source, period, source_url)
            VALUES ('hmrc', %s, %s)
            ON CONFLICT (period) WHERE source = 'hmrc'
            DO UPDATE SET
                last_seen_at = now(),
                source_url   = EXCLUDED.source_url
            RETURNING id
            """,
            (period, source_url),
        )
        return cur.fetchone()[0]


_GACC_CURRENCY_UNIT_PAIRS = {
    "CNY": "CNY 100 Million",
    "USD": "USD1 Million",
}

# Section 1 (headline totals) prints dollars in "USD 100 Million", not the
# "USD1 Million" of every other ingested table. Keep in step with
# parse._SECTION1_CANONICAL_UNIT and the releases_gacc_unit_consistent CHECK
# (schema.sql; migrations/2026-12-16-gacc-section1-unit-pair.sql).
_GACC_SECTION1_CURRENCY_UNIT_PAIRS = {
    "CNY": "CNY 100 Million",
    "USD": "USD 100 Million",
}


GACC_SECTION1_UNIT_MIGRATION = "migrations/2026-12-16-gacc-section1-unit-pair.sql"


class GaccSection1UnitNotMigrated(RuntimeError):
    """This database's unit constraint predates GACC's headline table: it
    refuses section 1's dollar unit until GACC_SECTION1_UNIT_MIGRATION is
    applied. Nothing is stored, and the page is retried."""


def gacc_section1_usd_unit_accepted() -> bool:
    """Whether this database's `releases_gacc_unit_consistent` CHECK accepts
    section 1's dollar unit, which is to say whether
    GACC_SECTION1_UNIT_MIGRATION has been applied. A read, so it is safe on
    a read-only connection. A database with no such constraint accepts every
    pair."""
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conname = 'releases_gacc_unit_consistent'"
        )
        row = cur.fetchone()
    return row is None or _GACC_SECTION1_CURRENCY_UNIT_PAIRS["USD"] in row[0]


def _assert_currency_unit_consistent(meta: "ReleaseMetadata") -> None:
    """Refuse to persist a GACC release whose (currency, unit) pair is mismatched.

    Release 184 (2026-05-14 incident) was stored with currency='CNY' but
    unit='USD1 Million' after a re-scrape against the USD attachment; the
    aggregate analysers then applied the USD scale to CNY-denominated
    observations and inflated every bilateral 12mo headline by ~0.6-0.7%.

    The expected unit depends on the section: section 1 has its own dollar
    scale (see `_GACC_SECTION1_CURRENCY_UNIT_PAIRS`). A section-1 release
    stored with the by-country scale, or the reverse, would be out by a
    factor of 100 once `parse_unit_scale` is applied, so each section accepts
    only its own pair.

    `unit` may be NULL for the early-2018 historical releases whose pages
    omit the annotation entirely — only enforce the pair when both fields
    are populated. Extend the pair tables if GACC ever introduces a new
    (currency, unit) combination.
    """
    if meta.unit is None or meta.currency is None:
        return
    pairs = (
        _GACC_SECTION1_CURRENCY_UNIT_PAIRS if meta.section_number == 1
        else _GACC_CURRENCY_UNIT_PAIRS
    )
    expected = pairs.get(meta.currency)
    if expected is None:
        raise ValueError(
            f"GACC release {meta.source_url}: unrecognised currency "
            f"{meta.currency!r} (expected one of "
            f"{sorted(pairs)}). Refusing to persist."
        )
    if meta.unit != expected:
        raise ValueError(
            f"GACC release {meta.source_url}: currency={meta.currency!r} "
            f"must pair with unit={expected!r}, got unit={meta.unit!r}. "
            f"Refusing to persist — see migrations/"
            f"2026-05-14-fix-release-184-cny-usd-unit-mismatch.sql for the "
            f"original incident this guard prevents recurring."
        )


def find_or_create_gacc_release(meta: "ReleaseMetadata", release_kind: str) -> int:
    """Resolve the GACC natural key (section_number, currency, period, release_kind) to
    a release id, creating the row if needed and refreshing display fields that may
    have changed since we last saw the page (e.g. revised excel_url).

    On a database whose unit constraint predates the headline table, a
    section-1 dollar page is refused by the CHECK. That is raised as
    GaccSection1UnitNotMigrated, so the failed run's message (which the
    held-back-release alert repeats) names the migration instead of quoting
    a constraint."""
    _assert_currency_unit_consistent(meta)
    try:
        with transaction() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO releases (
                    source, section_number, currency, period, release_kind,
                    description, title, source_url, publication_date, unit, excel_url
                ) VALUES ('gacc', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (section_number, currency, period, release_kind) WHERE source = 'gacc'
                DO UPDATE SET
                    last_seen_at     = now(),
                    source_url       = EXCLUDED.source_url,
                    publication_date = COALESCE(EXCLUDED.publication_date, releases.publication_date),
                    title            = COALESCE(EXCLUDED.title,            releases.title),
                    description      = COALESCE(EXCLUDED.description,      releases.description),
                    unit             = COALESCE(EXCLUDED.unit,             releases.unit),
                    excel_url        = COALESCE(EXCLUDED.excel_url,        releases.excel_url)
                RETURNING id
                """,
                (
                    meta.section_number, meta.currency, meta.period, release_kind,
                    meta.description, meta.title, meta.source_url,
                    meta.publication_date, meta.unit, meta.excel_url,
                ),
            )
            return cur.fetchone()[0]
    except psycopg2.errors.CheckViolation as e:
        if (meta.section_number == 1 and meta.currency == "USD"
                and e.diag.constraint_name == "releases_gacc_unit_consistent"):
            raise GaccSection1UnitNotMigrated(
                f"GACC headline totals in dollars for {meta.period:%Y-%m} not "
                f"stored: this database's unit constraint predates the headline "
                f"table and refuses its unit ({meta.unit!r}). Apply "
                f"{GACC_SECTION1_UNIT_MIGRATION}; the page is retried at the "
                f"next walk. Nothing was stored. ({meta.source_url})"
            ) from e
        raise


_OBS_INSERT_COLS = (
    "release_id", "scrape_run_id", "period_kind",
    "flow", "reporter_country", "partner_country",
    "partner_label_raw", "partner_indent", "partner_is_subset",
    "hs_code", "commodity_label",
    "value_amount", "value_currency", "quantity", "quantity_unit",
    "source_row", "eurostat_raw_row_ids", "hmrc_raw_row_ids", "version_seen",
)


def _obs_to_insert_tuple(release_id: int, run_id: int, obs: dict, version: int) -> tuple:
    return (
        release_id, run_id, obs.get("period_kind"),
        obs.get("flow"), obs.get("reporter_country"), obs.get("partner_country"),
        obs.get("partner_label_raw"), obs.get("partner_indent"), obs.get("partner_is_subset"),
        obs.get("hs_code"), obs.get("commodity_label"),
        obs.get("value"), obs.get("currency"),
        obs.get("quantity"), obs.get("quantity_unit"),
        json.dumps(obs.get("source_row") or {}),
        obs.get("eurostat_raw_row_ids"),
        obs.get("hmrc_raw_row_ids"),
        version,
    )


def upsert_observations(
    run_id: int,
    release_id: int,
    observations: list[dict[str, Any]],
) -> dict[str, int]:
    """Insert each observation. If an existing row with the same dimensional key
    has the same value, skip; if the value differs, insert a new row with
    version_seen bumped. Returns counts {'inserted', 'versioned', 'unchanged'}.

    Fast path: when none of the incoming observations' partner_countries already
    have rows under this release, skip the per-row SELECT and bulk-INSERT via
    execute_values. Covers both the first-ingest case and partner-additive
    extensions of an existing release (e.g. adding HK/MO to a CN-only release),
    ~1000x faster than the per-row path. Falls back to release-level freshness
    when any incoming observation has NULL partner_country.
    """
    counts = {"inserted": 0, "versioned": 0, "unchanged": 0}
    if not observations:
        return counts

    with transaction() as conn, conn.cursor() as cur:
        partners_seen = {obs.get("partner_country") for obs in observations}
        if None in partners_seen:
            cur.execute(
                "SELECT 1 FROM observations WHERE release_id = %s LIMIT 1",
                (release_id,),
            )
        else:
            cur.execute(
                "SELECT 1 FROM observations "
                " WHERE release_id = %s AND partner_country = ANY(%s) LIMIT 1",
                (release_id, sorted(partners_seen)),
            )
        is_fresh_partition = cur.fetchone() is None

        if is_fresh_partition:
            cols_sql = ", ".join(_OBS_INSERT_COLS)
            psycopg2.extras.execute_values(
                cur,
                f"INSERT INTO observations ({cols_sql}) VALUES %s",
                [_obs_to_insert_tuple(release_id, run_id, obs, 1) for obs in observations],
                page_size=1000,
            )
            counts["inserted"] = len(observations)
            return counts

        # Slow path: re-scrape of an existing release. Per-row SELECT + version logic.
        for obs in observations:
            cur.execute(
                """
                SELECT value_amount, version_seen
                  FROM observations
                 WHERE release_id        = %s
                   AND period_kind       = %s
                   AND flow              IS NOT DISTINCT FROM %s
                   AND reporter_country  IS NOT DISTINCT FROM %s
                   AND partner_country   IS NOT DISTINCT FROM %s
                   AND hs_code           IS NOT DISTINCT FROM %s
                   AND commodity_label   IS NOT DISTINCT FROM %s
              ORDER BY version_seen DESC
                 LIMIT 1
                """,
                (
                    release_id,
                    obs.get("period_kind"),
                    obs.get("flow"),
                    obs.get("reporter_country"),
                    obs.get("partner_country"),
                    obs.get("hs_code"),
                    obs.get("commodity_label"),
                ),
            )
            existing = cur.fetchone()
            new_value = obs.get("value")

            if existing is None:
                version, action = 1, "inserted"
            else:
                existing_value, existing_version = existing
                same = (
                    (existing_value is None and new_value is None)
                    or (existing_value is not None and new_value is not None
                        and float(existing_value) == float(new_value))
                )
                if same:
                    counts["unchanged"] += 1
                    continue
                version, action = existing_version + 1, "versioned"

            placeholders = "(" + ", ".join(["%s"] * len(_OBS_INSERT_COLS)) + ")"
            cols_sql = ", ".join(_OBS_INSERT_COLS)
            cur.execute(
                f"INSERT INTO observations ({cols_sql}) VALUES {placeholders}",
                _obs_to_insert_tuple(release_id, run_id, obs, version),
            )
            counts[action] += 1
    return counts
