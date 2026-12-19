"""In-memory lines for the release-brief tests: no database.

Builds `comparative_facts.Line` objects the way the loaders do (a partner is
three lines: exports, imports and the balance) from plain functions of the
month, then lets `release_brief.facts_in_memory` compute their facts. The
figures are synthetic and shaped for the rule under test; a test that pins a
real figure says so.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Callable

import comparative_facts as cf
import eurostat_current
import release_brief as rb
from comparative_facts import Line, Point, Series, Wording, month_add

START = date(2019, 1, 1)
ANCHOR = date(2026, 11, 1)

# Dollars to euros, flat, so a euro contribution is the dollar one times 0.9.
USD_EUR = 0.9


def months(start: date = START, end: date = ANCHOR) -> list[date]:
    out, m = [], start
    while m <= end:
        out.append(m)
        m = month_add(m, 1)
    return out


def fx_table(start: date = START, end: date = ANCHOR) -> dict:
    return {("USD", m): USD_EUR for m in months(start, end)}


_IDS = iter(range(1, 10_000_000))


def series(fn: Callable[[int, date], float | None], *, start: date = START,
           end: date = ANCHOR, printed: dict[date, float] | None = None,
           skip: tuple[date, ...] = ()) -> Series:
    """One dollar series: `fn(n, month)` is the value for the n-th month
    from `start` (None leaves the month out, as does naming it in `skip`).
    `printed` gives the source's own printed year-on-year rates."""
    pts = []
    for n, m in enumerate(months(start, end)):
        v = fn(n, m)
        if v is None or m in skip:
            continue
        pts.append(Point(m, float(v), obs_ids=(next(_IDS),),
                         printed_yoy=(printed or {}).get(m)))
    return Series(pts, kind="flow")


def gacc_partner(line_id: str, name: str | None, exports: Series,
                 imports: Series, *, fixed: str | None = None,
                 entrepot: bool = False, aggregate_kind: str | None = None,
                 iso2: str | None = None) -> list[Line]:
    """A GACC partner's three lines, as `load_gacc_lines` builds them.
    `name=None` is the world total."""
    balance = cf._balance_series(exports, imports)
    out = []
    for flow, s in (("export", exports), ("import", imports), ("balance", balance)):
        subject = cf._gacc_subject(flow, name)
        out.append(Line(
            key=f"gacc:{line_id}:{flow}", family="gacc", flow=flow,
            subject=subject,
            entity={"line_id": line_id, "labels": [name or "Total"],
                    "raw_label": name or "Total", "iso2": iso2,
                    "aggregate_kind": aggregate_kind,
                    "name": name or "the world"},
            bases={"USD": s},
            wordings={"USD": Wording(
                subject=subject, currency="USD",
                kind="balance" if flow == "balance" else "flow",
                total_note="GACC's preliminary cumulative figures")},
            primary_order=("USD", "CNY"),
            anchors=sorted(p.period for p in s.points if not p.derived),
            fixed_place=fixed, entrepot=entrepot,
            caveat_codes=["first_print"],
            partner_key=f"gacc:{line_id}",
        ))
    return out


# The day and hour Eurostat's data service stamped on the series read on
# 16 December 2026 (the real stamp; see tests/fixtures/
# eurostat_current_totals.PROVENANCE.md).
VINTAGE_STAMP = datetime(2026, 12, 16, 11, 0, tzinfo=timezone(timedelta(hours=1)))
GBP_EUR = 1.15


def _totals(s: Series) -> dict:
    return {p.period: (p.value, tuple(p.obs_ids)) for p in s.points}


def vintage_meta(first: date, last: date, *, vintage_id: int = 1,
                 stamp: datetime = VINTAGE_STAMP) -> eurostat_current.VintageMeta:
    """A version of Eurostat's current series reaching `last`, as
    `eurostat_current.latest_vintage` returns it."""
    return eurostat_current.VintageMeta(
        id=vintage_id, snapshot_id=vintage_id,
        source_url=eurostat_current.series_url(),
        content_sha256=f"{vintage_id:064x}", source_updated_at=stamp,
        fetched_at=stamp + timedelta(hours=1), first_period=first, last_period=last)


def current_series(imports: Series, exports: Series, *, reaches: date | None = None,
                   vintage_id: int = 1) -> dict:
    """Eurostat's current series as `comparative_facts._eurostat_current`
    returns it, from two series. `reaches` cuts it short of the stored
    months (the state on a release morning, before Eurostat's data service
    carries the new month)."""
    imp = {p.period: (p.value, [next(_IDS)]) for p in imports.points
           if reaches is None or p.period <= reaches}
    exp = {p.period: (p.value, [next(_IDS)]) for p in exports.points
           if reaches is None or p.period <= reaches}
    last = min(max(imp), max(exp))
    return {"meta": vintage_meta(min(imp), last, vintage_id=vintage_id),
            "import": imp, "export": exp}


def europe_reporter(family: str, reporter: str, imports: Series,
                    exports: Series, *, currency: str,
                    footing: str | None = None,
                    stored_imports: Series | None = None,
                    stored_exports: Series | None = None,
                    scope: str = "cn_only") -> list[Line]:
    """Eurostat's EU-27 lines or HMRC's UK lines, built by the same
    functions `load_europe_lines` uses (the balance is imports minus
    exports).

    For Eurostat, `imports` and `exports` are Eurostat's current series and
    `footing` picks the state a run can be in:
      'current' (the default): the current series reaches the latest month.
          `stored_imports` / `stored_exports` give what Meridian first
          stored where that differs (the same figures by default).
      'pending': the current series stops a month short of the latest
          stored month.
      'stored_withheld': no current series has been read; the lines are on
          `stored_*` (or on `imports` / `exports`) alone.
    HMRC lines are always 'stored' (as first stored, drift not measured)."""
    partners = ["CN"] if scope == "cn_only" else ["CN", "HK", "MO"]
    if family == "hmrc":
        assert footing in (None, "stored") and currency == "GBP"
        uk_imp = {p.period: (p.value, p.value * GBP_EUR) for p in imports.points}
        uk_exp = {p.period: (p.value, p.value * GBP_EUR) for p in exports.points}
        return cf.uk_lines(scope, partners, uk_imp, uk_exp, ids_resolver=None)
    assert family == "eurostat" and reporter == "eu27" and currency == "EUR"
    footing = footing or "current"
    stored_imp = _totals(stored_imports or imports)
    stored_exp = _totals(stored_exports or exports)
    if footing == "current":
        current = current_series(imports, exports)
    elif footing == "pending":
        latest = min(max(stored_imp), max(stored_exp))
        current = current_series(imports, exports, reaches=month_add(latest, -1))
    elif footing == "stored_withheld":
        current = None
    else:
        raise ValueError(footing)
    return cf.eu27_lines(scope, partners, stored_imp, stored_exp, current)


REAL_EU_LAST = date(2026, 10, 1)


def real_eu_series(which: str) -> tuple[Series, Series]:
    """The real EU-27/China monthly series (imports, exports), January 2019
    to October 2026: 'current' as Eurostat published it on 16 December 2026,
    'stored' as Meridian first stored it
    (fixtures/eurostat_current_totals.PROVENANCE.md)."""
    import json
    from pathlib import Path

    name = {"current": "eu27_cn_only_monthly_current_2026-12-16.json",
            "stored": "eu27_cn_only_monthly_2019_2026.json"}[which]
    rows = json.loads((Path(__file__).parent / "fixtures" / name).read_text())["rows"]
    by_month = {date.fromisoformat(iso): (imp, exp) for iso, imp, exp in rows}
    assert max(by_month) == REAL_EU_LAST and min(by_month) == START
    imp = Series([Point(m, float(v[0]), obs_ids=(1000 + n,))
                  for n, (m, v) in enumerate(sorted(by_month.items()))])
    exp = Series([Point(m, float(v[1]), obs_ids=(2000 + n,))
                  for n, (m, v) in enumerate(sorted(by_month.items()))])
    return imp, exp


def real_eu_lines(footing: str, *, scope: str = "cn_only") -> list[Line]:
    """The EU-27 lines on the real figures, in one footing (see
    `europe_reporter`)."""
    cur_imp, cur_exp = real_eu_series("current")
    sto_imp, sto_exp = real_eu_series("stored")
    return europe_reporter("eurostat", "eu27", cur_imp, cur_exp, currency="EUR",
                           footing=footing, stored_imports=sto_imp,
                           stored_exports=sto_exp, scope=scope)


def facts(lines: list[Line], anchor: date = ANCHOR, *, family: str = "gacc",
          fx: dict | None = None) -> dict[str, rb.Fact]:
    return rb.facts_in_memory(lines, anchor, fx if fx is not None else fx_table(),
                              family=family)


def steady(base: float, step: float = 0.0, **at: float) -> Callable[[int, date], float]:
    """`base + n * step`, with named months overridden: steady(10e9, 0.1e9,
    **{"2026-11": 14e9})."""
    fixed = {date.fromisoformat(k + "-01"): v for k, v in at.items()}

    def fn(n: int, m: date) -> float:
        return fixed.get(m, base + n * step)
    return fn
