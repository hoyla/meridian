"""Responses from Eurostat's Comext data service, for tests.

Two real things and one builder:

* `REAL` is a response as the service returned it on 16 December 2026 (six
  months listed, four with values).
* `current_rows()` / `stored_rows()` are the 94 months of EU-27 trade with
  China as Eurostat published them that day and as Meridian first stored
  them (see fixtures/eurostat_current_totals.PROVENANCE.md).
* `response()` builds a response of the same JSON-stat shape from any
  series, so a test can state a revision or a late month exactly.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures"
REAL = FIXTURES / "eurostat_comext_eu27_cn_hk_mo_totals_since_2026_07.json"
STAMP = "2026-12-16T11:00:00+0100"
_PARTNER_ORDER = ("CN", "HK", "MO")
_PARTNER_LABEL = {"CN": "China", "HK": "Hong Kong", "MO": "Macao"}
_FLOW_CODE = {"import": "1", "export": "2"}


def months(first: date, last: date) -> list[date]:
    out, m = [], first
    while m <= last:
        out.append(m)
        m = date(m.year + (m.month // 12), m.month % 12 + 1, 1)
    return out


def _rows(name: str) -> dict[date, tuple[int, int]]:
    doc = json.loads((FIXTURES / name).read_text())
    return {date.fromisoformat(r[0]): (int(r[1]), int(r[2])) for r in doc["rows"]}


def current_rows() -> dict[date, tuple[int, int]]:
    """{month: (imports, exports)} as Eurostat published them on 16 December 2026."""
    return _rows("eu27_cn_only_monthly_current_2026-12-16.json")


def stored_rows() -> dict[date, tuple[int, int]]:
    """{month: (imports, exports)} as Meridian first stored them."""
    return _rows("eu27_cn_only_monthly_2019_2026.json")


def china(rows: dict[date, tuple[float, float]], *, upto: date | None = None) -> dict:
    """A series dict for `response()`: China's two flows from month rows."""
    keep = {m: v for m, v in rows.items() if upto is None or m <= upto}
    return {("CN", "import"): {m: v[0] for m, v in keep.items()},
            ("CN", "export"): {m: v[1] for m, v in keep.items()}}


def response(series: dict[tuple[str, str], dict[date, float]], *,
             updated: str | None = STAMP, listed_to: date | None = None,
             as_list: bool = False) -> bytes:
    """A Comext data-service response for `series`
    ({(partner, 'import' | 'export'): {month: value}}).

    The time dimension runs from the earliest month to `listed_to` (default:
    the latest month with a value), so months can be listed with no value,
    as the service lists months it has not published yet. `value` is sparse
    unless `as_list`, where missing cells are nulls."""
    partners = [p for p in _PARTNER_ORDER if any(k[0] == p for k in series)]
    partners += sorted({k[0] for k in series} - set(partners))
    every = sorted({m for cells in series.values() for m in cells})
    times = months(every[0], max(every[-1], listed_to or every[-1]))
    n_time = len(times)
    value: dict[str, float] = {}
    for (partner, flow), cells in series.items():
        base = (partners.index(partner) * 2 + (0 if flow == "import" else 1)) * n_time
        for month, v in cells.items():
            value[str(base + times.index(month))] = v
    total = len(partners) * 2 * n_time
    doc = {
        "version": "2.0", "class": "dataset",
        "label": "EU trade since 1988 by HS2-4-6 and CN8", "source": "ESTAT",
        "value": ([value.get(str(i)) for i in range(total)] if as_list else value),
        "id": ["freq", "reporter", "partner", "product", "flow", "indicators", "time"],
        "size": [1, 1, len(partners), 1, 2, 1, n_time],
        "dimension": {
            "freq": {"label": "Frequency",
                     "category": {"index": {"M": 0}, "label": {"M": "Monthly"}}},
            "reporter": {"label": "REPORTER", "category": {
                "index": {"EU27_2020": 0},
                "label": {"EU27_2020": "European Union - 27 countries"}}},
            "partner": {"label": "PARTNER", "category": {
                "index": {p: i for i, p in enumerate(partners)},
                "label": {p: _PARTNER_LABEL.get(p, p) for p in partners}}},
            "product": {"label": "PRODUCT", "category": {
                "index": {"TOTAL": 0}, "label": {"TOTAL": "Total"}}},
            "flow": {"label": "FLOW", "category": {
                "index": {"1": 0, "2": 1}, "label": {"1": "IMPORT", "2": "EXPORT"}}},
            "indicators": {"label": "INDICATORS", "category": {
                "index": {"VALUE_IN_EUROS": 0},
                "label": {"VALUE_IN_EUROS": "VALUE_IN_EUROS"}}},
            "time": {"label": "TIME_PERIOD", "category": {
                "index": {f"{m:%Y-%m}": i for i, m in enumerate(times)},
                "label": {f"{m:%Y-%m}": f"{m:%Y-%m}" for m in times}}},
        },
        "extension": {"id": "DS-045409", "agencyId": "ESTAT"},
    }
    if updated is not None:
        doc["updated"] = updated
    return json.dumps(doc, separators=(",", ":")).encode("utf-8")


def seed_stored_months(conn, rows: dict | None = None, *, upto: date | None = None) -> dict:
    """Insert month rows as Eurostat observations, the way the monthly files
    are stored: product 000TOTAL, one row per EU-27 reporter (two here, so
    the loader has something to sum), partner CN. Defaults to the real
    first-stored months. Commits. Returns {(month, flow): [observation ids]}."""
    rows = stored_rows() if rows is None else rows
    ids: dict = {}
    with conn.cursor() as cur:
        cur.execute("INSERT INTO scrape_runs (source_url, status) "
                    "VALUES ('test://seed/eurostat', 'success') RETURNING id")
        run_id = cur.fetchone()[0]
        for month, (imports, exports) in sorted(rows.items()):
            if upto is not None and month > upto:
                continue
            cur.execute(
                "INSERT INTO releases (source, period, source_url) "
                "VALUES ('eurostat', %s, %s) RETURNING id",
                (month, f"test://eurostat/{month:%Y%m}"))
            release_id = cur.fetchone()[0]
            for flow, value in (("import", imports), ("export", exports)):
                half = int(value) // 2
                ids[(month, flow)] = []
                for reporter, part in (("DE", half), ("FR", int(value) - half)):
                    cur.execute(
                        """INSERT INTO observations
                                  (release_id, scrape_run_id, period_kind, flow,
                                   reporter_country, partner_country, hs_code,
                                   value_amount, value_currency, source_row)
                           VALUES (%s, %s, 'monthly', %s, %s, 'CN', '000TOTAL',
                                   %s, 'EUR', '{}') RETURNING id""",
                        (release_id, run_id, flow, reporter, part))
                    ids[(month, flow)].append(cur.fetchone()[0])
    conn.commit()
    return ids
