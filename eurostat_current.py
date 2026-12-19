"""Eurostat's current headline totals for EU-27 trade with China.

Why this exists
---------------
Meridian reads each Eurostat month once, from that month's bulk file, and
never reads it again. Eurostat goes on revising. Measured on 16 December
2026, its current figures for EU-27 imports from China stood 3% to 6% above
the stored ones for every month of 2025 and for January to July 2026, about
1% above for 2024 and under 1% above for 2023; months of 2019 to 2022
agreed. A year-on-year rate computed from the stored months therefore
compares a fresh month with a stale one: for October 2026 the stored figures
give imports up 19.2%, and Eurostat's own release of 16 December 2026 prints
14.8%. Fed Eurostat's current series, the comparative-facts engine
reproduces 14.8% exactly. See
dev_notes/2026-12-16-comparative-facts-and-published-figures.md.

What it does
------------
One small request to Eurostat's Comext data service returns the whole monthly
series for EU-27 trade with China, Hong Kong and Macao (all goods, euros) as
Eurostat publishes it at that moment: one "vintage". Each distinct response
is kept. The raw bytes go to `source_snapshots`; the parsed cells go to
`eurostat_series_vintage_rows` under one `eurostat_series_vintages` row that
records Eurostat's own update stamp, the fetch time and the content hash.

* Append-only. A new response adds a vintage; nothing is updated or deleted,
  so the series as it stood at any earlier read can be rebuilt.
* Idempotent. A response whose bytes are already held adds nothing (the run
  is logged as `no_change`).
* The stored monthly observations are untouched. The two are kept side by
  side: the comparative-facts loader reads the latest vintage for the EU-27
  headline lines and records beside it what Meridian first stored.

The request is for totals only (product TOTAL), which is all the headline
lines need. Product-level series are not refreshed here.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

log = logging.getLogger(__name__)

DATASET = "DS-045409"
API_URL = ("https://ec.europa.eu/eurostat/api/comext/dissemination/statistics/"
           "1.0/data/ds-045409")
REPORTER = "EU27_2020"
PRODUCT = "TOTAL"
INDICATOR = "VALUE_IN_EUROS"
# China and the two regions the Full briefing's cards add to it. The same
# envelope as anomalies.EUROSTAT_PARTNERS.
PARTNERS: tuple[str, ...] = ("CN", "HK", "MO")
# Eurostat's flow codes, as in the bulk files.
FLOWS = {"1": "import", "2": "export"}
# The first month requested: the start of the series the headline lines use.
SINCE = date(2019, 1, 1)
# Names the request, so a later, wider request is a different set of vintages.
SERIES_SET = "eu27_cn_hk_mo_totals_from_2019"
DEFAULT_TIMEOUT = 60.0
# A response is refused unless the China lines carry at least this many
# months for both flows: a truncated or mis-filtered response must not
# become the series every comparison is made against.
MIN_MONTHS = 24

MIGRATION = "migrations/2026-12-16c-eurostat-series-vintages.sql"

# When a run reads the series again (see `due`). Eurostat updates Comext with
# its monthly release and sometimes between releases, so once a day is
# enough while the series already reaches the latest ingested month. While
# it does not (a release morning: the monthly file is in, the data service
# has not caught up), a run asks again after a short wait.
REFRESH_AFTER = timedelta(hours=20)
RETRY_AFTER = timedelta(minutes=30)
# Eurostat's update stamps are in its own local time; a date "as published
# on" is read in that zone, not in the zone of the machine that ran.
SOURCE_TIMEZONE = "Europe/Luxembourg"

_EXPECTED_DIMS = ("freq", "reporter", "partner", "product", "flow", "indicators", "time")
_PERIOD_RE = re.compile(r"^(\d{4})-(\d{2})$")


class VintageParseError(ValueError):
    """The response is not the series that was asked for."""


@dataclass(frozen=True)
class Cell:
    partner: str
    flow: str          # 'import' | 'export'
    period: date
    value_eur: Decimal


@dataclass
class ParsedVintage:
    source_updated_at: datetime | None
    cells: list[Cell]
    first_period: date
    last_period: date
    empty_periods: list[date] = field(default_factory=list)

    def value(self, partner: str, flow: str, period: date) -> Decimal | None:
        for c in self.cells:
            if c.partner == partner and c.flow == flow and c.period == period:
                return c.value_eur
        return None


def series_url(since: date = SINCE, partners: tuple[str, ...] = PARTNERS) -> str:
    """The request. Repeated `partner` and `flow` parameters select several
    values; no `untilTimePeriod`, so the response runs to the latest month."""
    parts = ["format=JSON", "freq=M", f"reporter={REPORTER}"]
    parts += [f"partner={p}" for p in partners]
    parts += [f"product={PRODUCT}", "flow=1", "flow=2",
              f"indicators={INDICATOR}", f"sinceTimePeriod={since:%Y-%m}"]
    return API_URL + "?" + "&".join(parts)


def _parse_stamp(text) -> datetime | None:
    if not text or not isinstance(text, str):
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        # '+0100' without a colon, on interpreters that want '+01:00'.
        m = re.match(r"^(.*)([+-]\d{2})(\d{2})$", text)
        if m:
            try:
                return datetime.fromisoformat(f"{m.group(1)}{m.group(2)}:{m.group(3)}")
            except ValueError:
                return None
    return None


def _only(dim: dict, name: str, expected: str) -> None:
    codes = list((dim.get("category") or {}).get("index") or {})
    if codes != [expected]:
        raise VintageParseError(
            f"dimension {name!r} should hold only {expected!r}; got {codes!r}")


def parse(content: bytes, *, partners: tuple[str, ...] = PARTNERS) -> ParsedVintage:
    """Read a JSON-stat response from the Comext data service.

    The response is checked against the request before a single value is
    used: the dimensions and their order, one reporter (EU27_2020), one
    product (TOTAL), one indicator (VALUE_IN_EUROS), monthly frequency, and
    partners and flows no wider than asked. `value` is sparse: a cell the
    source has no figure for is simply absent, and the time dimension runs
    past the latest published month (the response read on 16 December 2026
    listed November and December 2026 with no values). Absent cells are
    skipped, never read as zero."""
    try:
        doc = json.loads(content.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise VintageParseError(f"not JSON: {e}") from e
    if not isinstance(doc, dict) or doc.get("class") != "dataset":
        raise VintageParseError("not a JSON-stat dataset")
    ids = doc.get("id")
    if list(ids or []) != list(_EXPECTED_DIMS):
        raise VintageParseError(f"unexpected dimensions {ids!r}")
    sizes = doc.get("size")
    dims = doc.get("dimension") or {}
    if not isinstance(sizes, list) or len(sizes) != len(_EXPECTED_DIMS):
        raise VintageParseError(f"unexpected size {sizes!r}")
    index: dict[str, dict[str, int]] = {}
    for name, size in zip(_EXPECTED_DIMS, sizes):
        cat = ((dims.get(name) or {}).get("category") or {}).get("index")
        if not isinstance(cat, dict) or len(cat) != size:
            raise VintageParseError(f"dimension {name!r} does not match its size")
        index[name] = {str(code): int(pos) for code, pos in cat.items()}
    _only(dims["freq"], "freq", "M")
    _only(dims["reporter"], "reporter", REPORTER)
    _only(dims["product"], "product", PRODUCT)
    _only(dims["indicators"], "indicators", INDICATOR)
    unknown = set(index["partner"]) - set(partners)
    if unknown:
        raise VintageParseError(f"unrequested partners {sorted(unknown)!r}")
    if not set(index["flow"]) <= set(FLOWS):
        raise VintageParseError(f"unexpected flows {sorted(index['flow'])!r}")
    periods: dict[str, date] = {}
    for code in index["time"]:
        m = _PERIOD_RE.match(code)
        if not m or not 1 <= int(m.group(2)) <= 12:
            raise VintageParseError(f"unexpected period {code!r}")
        periods[code] = date(int(m.group(1)), int(m.group(2)), 1)

    raw = doc.get("value")
    if isinstance(raw, list):
        values = {i: v for i, v in enumerate(raw)}
    elif isinstance(raw, dict):
        try:
            values = {int(k): v for k, v in raw.items()}
        except ValueError as e:
            raise VintageParseError(f"non-numeric value index: {e}") from e
    else:
        raise VintageParseError("no values")

    # Row-major position over the dimensions in `id` order. The four
    # single-valued dimensions contribute nothing, so the position is
    # ((partner * n_flow) + flow) * n_time + time.
    n_flow, n_time = len(index["flow"]), len(index["time"])
    total = 1
    for s in sizes:
        total *= int(s)
    if any(i < 0 or i >= total for i in values):
        raise VintageParseError("a value index lies outside the dimensions")
    cells: list[Cell] = []
    for partner, p_pos in index["partner"].items():
        for flow_code, f_pos in index["flow"].items():
            for code, t_pos in index["time"].items():
                v = values.get((p_pos * n_flow + f_pos) * n_time + t_pos)
                if v is None:
                    continue
                if isinstance(v, bool) or not isinstance(v, (int, float)):
                    raise VintageParseError(
                        f"non-numeric value for {partner} {flow_code} {code}: {v!r}")
                if v < 0:
                    raise VintageParseError(
                        f"negative value for {partner} {flow_code} {code}: {v!r}")
                cells.append(Cell(partner, FLOWS[flow_code], periods[code],
                                  Decimal(str(v))))

    # The China lines are the ones every headline comparison rests on: both
    # flows, a long enough run, and no month missing inside the run.
    china = {flow: sorted(c.period for c in cells
                          if c.partner == "CN" and c.flow == flow)
             for flow in ("import", "export")}
    for flow, months in china.items():
        if len(months) < MIN_MONTHS:
            raise VintageParseError(
                f"China {flow}s: {len(months)} months, fewer than {MIN_MONTHS}")
        expected = _month_range(months[0], months[-1])
        if months != expected:
            missing = sorted(set(expected) - set(months))
            raise VintageParseError(
                f"China {flow}s: month(s) missing inside the series: "
                + ", ".join(m.strftime("%Y-%m") for m in missing[:6]))
    first = max(china["import"][0], china["export"][0])
    # The latest month both China flows have: what the vintage "covers".
    last = min(china["import"][-1], china["export"][-1])
    with_values = {c.period for c in cells}
    empty = sorted(p for p in periods.values() if p not in with_values)
    return ParsedVintage(
        source_updated_at=_parse_stamp(doc.get("updated")),
        cells=sorted(cells, key=lambda c: (c.partner, c.flow, c.period)),
        first_period=first, last_period=last, empty_periods=empty,
    )


def _month_range(first: date, last: date) -> list[date]:
    out, m = [], first
    while m <= last:
        out.append(m)
        m = date(m.year + (m.month // 12), m.month % 12 + 1, 1)
    return out


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------


def tables_present(cur) -> bool:
    """Whether the vintage tables exist. They are created by a migration
    applied by hand, so code can reach a database that lacks them."""
    cur.execute("SELECT to_regclass('eurostat_series_vintages'), "
                "to_regclass('eurostat_series_vintage_rows')")
    row = cur.fetchone()
    return bool(row and row[0] and row[1])


def _existing_vintage(cur, sha: str) -> int | None:
    cur.execute(
        "SELECT id FROM eurostat_series_vintages "
        "WHERE series_set = %s AND content_sha256 = %s",
        (SERIES_SET, sha),
    )
    row = cur.fetchone()
    return row[0] if row else None


def _existing_snapshot(cur, url: str, sha: str) -> int | None:
    cur.execute(
        "SELECT id FROM source_snapshots WHERE url = %s AND content_sha256 = %s "
        "ORDER BY id LIMIT 1",
        (url, sha),
    )
    row = cur.fetchone()
    return row[0] if row else None


def store(url: str, content: bytes, *, content_type: str | None = None,
          http_status: int | None = 200) -> dict:
    """Keep one response: the raw bytes as a snapshot, the parsed cells as a
    vintage. Returns {'status': 'stored' | 'unchanged' | 'failed' |
    'no_tables', ...}. Never raises on a bad response: the run is logged as
    failed with the reason, and the snapshot is kept for inspection."""
    import db
    import psycopg2
    import psycopg2.errors

    sha = hashlib.sha256(content).hexdigest()
    with db.transaction() as conn, conn.cursor() as cur:
        if not tables_present(cur):
            return {"status": "no_tables", "migration": MIGRATION}
        held = _existing_vintage(cur, sha)
    run_id = db.start_run(url)
    if held is not None:
        db.finish_run(run_id, "no_change", http_status=http_status)
        return {"status": "unchanged", "vintage_id": held, "sha256": sha}
    try:
        with db.transaction() as conn, conn.cursor() as cur:
            snapshot_id = _existing_snapshot(cur, url, sha)
            if snapshot_id is None:
                cur.execute(
                    """
                    INSERT INTO source_snapshots
                           (scrape_run_id, url, content_type, content_sha256, content_bytes)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (run_id, url, content_type, sha, psycopg2.Binary(content)),
                )
                snapshot_id = cur.fetchone()[0]
        parsed = parse(content)
        with db.transaction() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO eurostat_series_vintages
                       (series_set, dataset, source_url, scrape_run_id, snapshot_id,
                        content_sha256, source_updated_at, first_period,
                        last_period, n_rows)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id, fetched_at
                """,
                (SERIES_SET, DATASET, url, run_id, snapshot_id, sha,
                 parsed.source_updated_at, parsed.first_period,
                 parsed.last_period, len(parsed.cells)),
            )
            vintage_id, fetched_at = cur.fetchone()
            from psycopg2.extras import execute_values
            execute_values(
                cur,
                """
                INSERT INTO eurostat_series_vintage_rows
                       (vintage_id, reporter, partner, product, flow, period, value_eur)
                VALUES %s
                """,
                [(vintage_id, REPORTER, c.partner, PRODUCT, c.flow, c.period, c.value_eur)
                 for c in parsed.cells],
            )
    except VintageParseError as e:
        log.warning("Eurostat current totals: response refused: %s", e)
        db.finish_run(run_id, "failed", http_status=http_status, error_message=str(e))
        return {"status": "failed", "error": str(e), "sha256": sha}
    except psycopg2.errors.UniqueViolation:
        # Another run stored the same response between the check above and
        # the insert. The unique constraint is the contract; this run adds
        # nothing.
        with db.transaction() as conn, conn.cursor() as cur:
            held = _existing_vintage(cur, sha)
        db.finish_run(run_id, "no_change", http_status=http_status)
        return {"status": "unchanged", "vintage_id": held, "sha256": sha}
    except Exception as e:
        db.finish_run(run_id, "failed", http_status=http_status, error_message=str(e))
        raise
    db.finish_run(run_id, "success", http_status=http_status)
    return {
        "status": "stored", "vintage_id": vintage_id, "sha256": sha,
        "rows": len(parsed.cells),
        "first_period": parsed.first_period.isoformat(),
        "last_period": parsed.last_period.isoformat(),
        "source_updated_at": (parsed.source_updated_at.isoformat()
                              if parsed.source_updated_at else None),
        "fetched_at": fetched_at.isoformat() if fetched_at else None,
    }


def fetch_and_store(timeout: float = DEFAULT_TIMEOUT) -> dict:
    """Read Eurostat's current series and keep it if it is new. A network
    failure is logged as a failed run and returned, not raised: the pages
    fall back to the month's figures without comparisons."""
    import api_client
    import db

    with db.transaction() as conn, conn.cursor() as cur:
        if not tables_present(cur):
            log.warning("Eurostat current totals: tables missing; apply %s", MIGRATION)
            return {"status": "no_tables", "migration": MIGRATION}
    url = series_url()
    try:
        response = api_client.fetch(url, timeout=timeout)
    except Exception as e:
        run_id = db.start_run(url)
        status = getattr(getattr(e, "response", None), "status_code", None)
        db.finish_run(run_id, "failed", http_status=status, error_message=str(e))
        log.warning("Eurostat current totals: fetch failed: %s", e)
        return {"status": "failed", "error": str(e)}
    # The request URL is the identity of the series, whatever the server
    # redirected to.
    return store(url, response.content, content_type=response.content_type,
                 http_status=response.status_code)


def fetch_and_parse(timeout: float = DEFAULT_TIMEOUT) -> tuple[ParsedVintage, str]:
    """Read and check Eurostat's current series and store nothing: no
    snapshot, no vintage, no run row. For a dry run. Returns the parsed
    response and its sha256. Raises on a network failure or a refused
    response, since there is nothing to fall back to."""
    import api_client

    response = api_client.fetch(series_url(), timeout=timeout)
    return parse(response.content), hashlib.sha256(response.content).hexdigest()


# ---------------------------------------------------------------------------
# Reading the latest vintage
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VintageMeta:
    id: int
    snapshot_id: int
    source_url: str
    content_sha256: str
    source_updated_at: datetime | None
    fetched_at: datetime
    first_period: date
    last_period: date

    def as_of_date(self) -> date:
        """The day the figures are 'as published on': Eurostat's own update
        stamp, read in Eurostat's time zone, or the fetch day where it gave
        none. (A stamp read back from the database arrives in the session's
        zone, so its own `.date()` can be a day out.)"""
        stamp = self.source_updated_at or self.fetched_at
        if stamp.tzinfo is None:
            return stamp.date()
        try:
            from zoneinfo import ZoneInfo
            return stamp.astimezone(ZoneInfo(SOURCE_TIMEZONE)).date()
        except Exception:      # no zone database on this machine
            return stamp.date()

    def as_dict(self) -> dict:
        return {
            "vintage_id": self.id,
            "snapshot_id": self.snapshot_id,
            "dataset": DATASET,
            "source_url": self.source_url,
            "content_sha256": self.content_sha256,
            "source_updated_at": (self.source_updated_at.isoformat()
                                  if self.source_updated_at else None),
            "fetched_at": self.fetched_at.isoformat(),
            "as_of": self.as_of_date().isoformat(),
            "first_period": self.first_period.isoformat(),
            "covers_to": self.last_period.isoformat(),
        }


def latest_vintage(cur) -> VintageMeta | None:
    """The most recently read vintage, or None (no vintage yet, or the
    tables are not there)."""
    if not tables_present(cur):
        return None
    cur.execute(
        """
        SELECT id, snapshot_id, source_url, content_sha256, source_updated_at,
               fetched_at, first_period, last_period
          FROM eurostat_series_vintages
         WHERE series_set = %s
         ORDER BY fetched_at DESC, id DESC
         LIMIT 1
        """,
        (SERIES_SET,),
    )
    row = cur.fetchone()
    return VintageMeta(*row) if row else None


def totals(cur, vintage_id: int, flow: str,
           partners: tuple[str, ...]) -> dict[date, tuple[float, list[int]]]:
    """One vintage's monthly totals for a flow, summed over `partners`:
    {period: (value_eur, [vintage row ids])}. A month is returned only when
    China has a figure for it; Hong Kong and Macao add to it where present."""
    cur.execute(
        """
        SELECT period, SUM(value_eur), ARRAY_AGG(id ORDER BY id),
               BOOL_OR(partner = 'CN')
          FROM eurostat_series_vintage_rows
         WHERE vintage_id = %s AND flow = %s AND partner = ANY(%s)
           AND reporter = %s AND product = %s
         GROUP BY period
        """,
        (vintage_id, flow, list(partners), REPORTER, PRODUCT),
    )
    out: dict[date, tuple[float, list[int]]] = {}
    for period, value, ids, has_cn in cur.fetchall():
        if "CN" in partners and not has_cn:
            continue
        out[period] = (float(value), list(ids))
    return out


def revisions_between(cur, older_id: int, newer_id: int, *,
                      partner: str = "CN") -> list[dict]:
    """Months whose value differs between two vintages, for one partner:
    [{'period', 'flow', 'older', 'newer', 'pct'}], oldest month first."""
    cur.execute(
        """
        SELECT n.period, n.flow, o.value_eur, n.value_eur
          FROM eurostat_series_vintage_rows n
          JOIN eurostat_series_vintage_rows o
            ON o.vintage_id = %s AND o.partner = n.partner AND o.flow = n.flow
           AND o.period = n.period AND o.reporter = n.reporter
           AND o.product = n.product
         WHERE n.vintage_id = %s AND n.partner = %s
           AND n.value_eur <> o.value_eur
         ORDER BY n.period, n.flow
        """,
        (older_id, newer_id, partner),
    )
    out = []
    for period, flow, older, newer in cur.fetchall():
        older_f, newer_f = float(older), float(newer)
        out.append({"period": period.isoformat(), "flow": flow,
                    "older": older_f, "newer": newer_f,
                    "pct": (newer_f / older_f - 1) if older_f else None})
    return out


# ---------------------------------------------------------------------------
# When to read again, and what a new version changed
# ---------------------------------------------------------------------------


def last_attempt_at(cur) -> datetime | None:
    """When the series was last asked for, whatever came back."""
    cur.execute("SELECT max(started_at) FROM scrape_runs WHERE source_url = %s",
                (series_url(),))
    row = cur.fetchone()
    return row[0] if row else None


def due(cur, latest_stored: date | None, now: datetime | None = None) -> tuple[bool, str]:
    """Whether a run should read the series now, and why (or why not).

    * No version held: yes.
    * The latest version does not reach the latest month Meridian has
      ingested from Eurostat's monthly files: yes, unless it was asked for
      within RETRY_AFTER.
    * Otherwise: only when the last request is older than REFRESH_AFTER."""
    now = now or datetime.now(timezone.utc)
    if not tables_present(cur):
        return False, f"tables missing (apply {MIGRATION})"
    meta = latest_vintage(cur)
    if meta is None:
        return True, "no version held yet"
    asked = last_attempt_at(cur) or meta.fetched_at
    age = now - asked
    if latest_stored is not None and meta.last_period < latest_stored:
        if age >= RETRY_AFTER:
            return True, (f"the version held reaches {meta.last_period:%Y-%m}, "
                          f"short of the ingested {latest_stored:%Y-%m}")
        return False, (f"asked {int(age.total_seconds() // 60)} minutes ago and "
                       f"still short of {latest_stored:%Y-%m}")
    if age >= REFRESH_AFTER:
        return True, "last read more than 20 hours ago"
    return False, "read within the last 20 hours"


def stamp_words(stamp: datetime | None) -> str:
    """Eurostat's update stamp as Eurostat shows it: in its own time zone.
    (Read back from the database it arrives in the session's zone.)"""
    if stamp is None:
        return "none given"
    if stamp.tzinfo is None:
        return f"{stamp:%Y-%m-%d %H:%M}"
    try:
        from zoneinfo import ZoneInfo
        return f"{stamp.astimezone(ZoneInfo(SOURCE_TIMEZONE)):%Y-%m-%d %H:%M %Z}"
    except Exception:      # no zone database on this machine
        return stamp.isoformat()


def previous_vintage(cur, vintage_id: int) -> VintageMeta | None:
    """The version read before `vintage_id`, or None for the first."""
    cur.execute(
        """
        SELECT p.id, p.snapshot_id, p.source_url, p.content_sha256,
               p.source_updated_at, p.fetched_at, p.first_period, p.last_period
          FROM eurostat_series_vintages p, eurostat_series_vintages v
         WHERE v.id = %s AND p.series_set = v.series_set
           AND (p.fetched_at, p.id) < (v.fetched_at, v.id)
         ORDER BY p.fetched_at DESC, p.id DESC
         LIMIT 1
        """,
        (vintage_id,),
    )
    row = cur.fetchone()
    return VintageMeta(*row) if row else None


def describe_vintage(cur, vintage_id: int) -> list[str]:
    """What a version holds and how it differs from the one before it, in
    plain lines for a run log or the command line. China's lines only."""
    cur.execute(
        """
        SELECT id, snapshot_id, source_url, content_sha256, source_updated_at,
               fetched_at, first_period, last_period
          FROM eurostat_series_vintages WHERE id = %s
        """,
        (vintage_id,),
    )
    row = cur.fetchone()
    if not row:
        return [f"version {vintage_id}: not found"]
    meta = VintageMeta(*row)
    out = [f"Eurostat current totals, version {meta.id}: {meta.first_period:%Y-%m} "
           f"to {meta.last_period:%Y-%m}, Eurostat's update stamp "
           f"{stamp_words(meta.source_updated_at)}."]
    prev = previous_vintage(cur, meta.id)
    if prev is None:
        out.append("  First version held: nothing to compare with.")
        return out
    if meta.last_period > prev.last_period:
        out.append(f"  Now reaches {meta.last_period:%Y-%m} "
                   f"(the version before reached {prev.last_period:%Y-%m}).")
    revs = revisions_between(cur, prev.id, meta.id)
    if not revs:
        out.append(f"  No month of trade with China differs from version {prev.id}.")
        return out
    by_flow: dict[str, list[dict]] = {}
    for r in revs:
        by_flow.setdefault(r["flow"], []).append(r)
    for flow, rows in sorted(by_flow.items()):
        pcts = [abs(r["pct"]) for r in rows if r["pct"] is not None]
        big = max(rows, key=lambda r: abs(r["pct"] or 0))
        out.append(
            f"  {flow}s from version {prev.id}: {len(rows)} month(s) revised, "
            f"{rows[0]['period'][:7]} to {rows[-1]['period'][:7]}; the largest "
            f"is {big['period'][:7]} ({(big['pct'] or 0) * 100:+.2f}%)"
            + (f", the median {sorted(pcts)[len(pcts) // 2] * 100:.2f}%" if pcts else "")
            + ".")
    return out


# ---------------------------------------------------------------------------
# The current series against the months as Meridian stored them
# ---------------------------------------------------------------------------


def drift_by_year(current: dict[date, float], stored: dict[date, float],
                  *, equal_within: float = 0.00005) -> list[dict]:
    """How far Eurostat's current figures sit from the months as Meridian
    first stored them, per calendar year, over the months both hold.

    [{'year', 'months', 'differing', 'min_pct', 'max_pct', 'total_pct'}],
    where a pct is current / stored - 1 and 'total_pct' compares the two
    sums over the year's months. A month counts as differing when the gap
    is wider than `equal_within` (0.005%: the two sources agree to the euro
    on unrevised months, so this only absorbs float noise)."""
    by_year: dict[int, list[tuple[float, float]]] = {}
    for period in sorted(set(current) & set(stored)):
        if stored[period]:
            by_year.setdefault(period.year, []).append((current[period], stored[period]))
    out = []
    for year, pairs in sorted(by_year.items()):
        pcts = [c / s - 1 for c, s in pairs]
        out.append({
            "year": year, "months": len(pairs),
            "differing": sum(1 for x in pcts if abs(x) > equal_within),
            "min_pct": min(pcts), "max_pct": max(pcts),
            "total_pct": sum(c for c, _ in pairs) / sum(s for _, s in pairs) - 1,
        })
    return out


def _signed_pct(fraction: float) -> str:
    text = f"{fraction * 100:+.2f}%"
    return "0.00%" if text in ("+0.00%", "-0.00%") else text


def format_drift(flow: str, rows: list[dict]) -> list[str]:
    """`drift_by_year` as plain lines."""
    out = [f"  EU-27 {flow}s, China alone: Eurostat's current figure against "
           "the month as Meridian stored it"]
    if not rows:
        out.append("    no month is held in both")
        return out
    for r in rows:
        if not r["differing"]:
            out.append(f"    {r['year']}: {r['months']} month(s), all equal")
            continue
        out.append(
            f"    {r['year']}: {r['months']} month(s), {r['differing']} differ; "
            f"{_signed_pct(r['min_pct'])} to {_signed_pct(r['max_pct'])} by month, "
            f"{_signed_pct(r['total_pct'])} on the year's total")
    return out


def stored_china_totals(flow: str) -> dict[date, float]:
    """EU-27 monthly all-goods totals for trade with China alone, as
    Meridian first stored them from the monthly files: the same sum the
    Full briefing's lines are built from."""
    import anomalies

    return {p: float(v) for p, (v, _ids)
            in anomalies._eurostat_bloc_allgoods_totals(flow, ("CN",)).items()}


def drift_report(current_by_flow: dict[str, dict[date, float]]) -> list[str]:
    """Lines comparing a version of the current series (China alone, by
    flow) with the stored months. Reads the stored months; writes nothing."""
    out: list[str] = []
    for flow in ("import", "export"):
        out += format_drift(flow, drift_by_year(current_by_flow.get(flow, {}),
                                                stored_china_totals(flow)))
    return out


def china_series(parsed: ParsedVintage) -> dict[str, dict[date, float]]:
    """{'import': {period: value}, 'export': {...}} for China alone, from a
    parsed response."""
    out: dict[str, dict[date, float]] = {"import": {}, "export": {}}
    for c in parsed.cells:
        if c.partner == "CN":
            out[c.flow][c.period] = float(c.value_eur)
    return out


def china_series_of(cur, vintage_id: int) -> dict[str, dict[date, float]]:
    """The same, from a stored version."""
    return {flow: {p: v for p, (v, _ids) in totals(cur, vintage_id, flow, ("CN",)).items()}
            for flow in ("import", "export")}
