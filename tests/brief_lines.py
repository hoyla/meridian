"""In-memory lines for the release-brief tests: no database.

Builds `comparative_facts.Line` objects the way the loaders do (a partner is
three lines: exports, imports and the balance) from plain functions of the
month, then lets `release_brief.facts_in_memory` compute their facts. The
figures are synthetic and shaped for the rule under test; a test that pins a
real figure says so.
"""

from __future__ import annotations

from datetime import date
from typing import Callable

import comparative_facts as cf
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


def europe_reporter(family: str, reporter: str, imports: Series,
                    exports: Series, *, currency: str) -> list[Line]:
    """Eurostat's EU-27 lines or HMRC's UK lines for China alone, as
    `load_europe_lines` builds them (the balance is imports minus exports)."""
    who, whose = (("EU-27", "the EU-27's") if reporter == "eu27"
                  else ("UK", "the UK's"))
    balance = cf._balance_series(imports, exports)
    subjects = {"import": f"{who} imports from China",
                "export": f"{who} exports to China",
                "balance": f"{whose} goods trade balance with China"}
    out = []
    for flow, s in (("import", imports), ("export", exports), ("balance", balance)):
        out.append(Line(
            key=f"{family}:{reporter}:cn_only:{flow}", family=family, flow=flow,
            subject=subjects[flow],
            entity={"reporter_scope": reporter, "partner_scope": "cn_only",
                    "partners": ["CN"], "name": who},
            bases={currency: s},
            wordings={currency: Wording(
                subject=subjects[flow], currency=currency,
                kind="balance" if flow == "balance" else "flow",
                positive_noun="deficit", negative_noun="surplus")},
            primary_order=(currency,),
            anchors=sorted(p.period for p in s.points),
            fixed_place="eu" if reporter == "eu27" else "uk",
            caveat_codes=["first_print"],
            partner_key=f"{family}:{reporter}:cn_only",
        ))
    return out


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
