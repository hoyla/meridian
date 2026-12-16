"""Structured, portal-native provenance payloads — the data behind the
"click a number to see where it came from" drawers (journalist-usability
iteration 3: the self-verifying portal).

Distinct from `provenance.py`, which renders full markdown audit *documents* for
the bundle/CLI. This module returns structured data that is baked into the
portal snapshot (`report.json`) so the STATIC portal can show a per-finding
provenance drawer with NO database access:

  - the **source-URL trail** — the primary "where did this come from", a link
    per release the finding’s observations came from;
  - the headline **arithmetic** — how the figure was computed;
  - the plain-English **caveats**;
  - a collapsed **replay-SQL** "for the record".

The source trail is GENERIC — any finding’s `observation_ids` resolve to their
release source URLs — so the KPIs (`trade_balance`, `china_all_goods_share`) are
covered even though they have no per-subkind markdown renderer in
`provenance.py`. The arithmetic is best-effort per gated subkind family with a
graceful fallback to none (the drawer still shows sources + caveats).
"""
from __future__ import annotations

import logging
from typing import Any

# Formatting is deliberately NOT local (2026-07-01 fresh review, F3): a drawer
# that restates a card's value in a different rendering ("≈€1.0bn/day" under a
# "€1,027M/day" card) leaks trust at exactly the moment a journalist is
# double-checking. Values that appear on a card face use that face's formatter
# (_fmt_eur_per_day, _fmt_pct_kpi); everything else uses the bundle-wide
# _fmt_eur/_fmt_pct.
from briefing_pack._helpers import (
    _fmt_eur,
    _fmt_eur_per_day,
    _fmt_pct,
    _fmt_pct_kpi,
)
from provenance import _CAVEAT_GLOSSARY

log = logging.getLogger(__name__)

_SOURCE_LABEL = {
    "eurostat": "Eurostat", "gacc": "GACC (China Customs)", "hmrc": "HMRC",
}


def _obs_sources(cur, observation_ids: list[int]) -> list[dict]:
    """Source-URL trail for observation-based findings (trade_balance,
    china_all_goods_share, GACC bilateral …): one entry per distinct release the
    finding’s observations came from. Generic across eurostat / gacc / hmrc."""
    if not observation_ids:
        return []
    cur.execute(
        """
        SELECT r.period, r.source, r.source_url, r.title,
               array_agg(DISTINCT o.period_kind) AS period_kinds
          FROM observations o JOIN releases r ON r.id = o.release_id
         WHERE o.id = ANY(%s)
      GROUP BY r.period, r.source, r.source_url, r.title
      ORDER BY r.period
        """,
        (list(observation_ids),),
    )
    out: list[dict] = []
    for r in cur.fetchall():
        period = r["period"]
        cumulative = "cumulative_jan_feb" in (r["period_kinds"] or [])
        out.append({
            "period": period.isoformat() if period else None,
            "source": _SOURCE_LABEL.get(r["source"], r["source"]),
            "url": r["source_url"],
            "label": r["title"] or (period.strftime("%b %Y") if period else r["source_url"]),
            "coverage": "Jan+Feb cumulative" if cumulative else None,
        })
    return out


def _window_source_kinds(subkind: str) -> list[str]:
    """Which release sources a window-based (raw-row) finding draws on, inferred
    from its scope suffix. EU-27 = Eurostat; UK = HMRC; combined = both."""
    if "_combined" in subkind:
        return ["eurostat", "hmrc"]
    if "_uk" in subkind:
        return ["hmrc"]
    return ["eurostat"]


def _window_sources(cur, subkind: str, detail: dict) -> list[dict]:
    """Source-URL trail for findings that read the raw rows directly and so carry
    no observation_ids (e.g. hs_group_yoy): the source releases for each month in
    the finding’s *current* 12-month window — the figure being quoted."""
    w = (detail or {}).get("windows") or {}
    start, end = w.get("current_start"), w.get("current_end")
    if not (start and end):
        return []
    cur.execute(
        """
        SELECT period, source, source_url, title
          FROM releases
         WHERE source = ANY(%s) AND period BETWEEN %s AND %s
         ORDER BY period
        """,
        (_window_source_kinds(subkind), start, end),
    )
    out: list[dict] = []
    for r in cur.fetchall():
        period = r["period"]
        out.append({
            "period": period.isoformat() if period else None,
            "source": _SOURCE_LABEL.get(r["source"], r["source"]),
            "url": r["source_url"],
            "label": r["title"] or (period.strftime("%b %Y") if period else r["source_url"]),
            "coverage": None,
        })
    return out


def _arithmetic(subkind: str, detail: dict | None) -> list[str]:
    """Best-effort headline-arithmetic lines for the gated subkind families.
    Returns [] when the shape isn’t recognised — the drawer then shows just the
    source trail + caveats, which is still the core 'where did this come from'."""
    d = detail or {}
    if subkind.startswith("trade_balance"):
        roll = (d.get("totals") or {}).get("rolling_12mo") or {}
        imp, exp = roll.get("import_eur"), roll.get("export_eur")
        defi, per_day = roll.get("deficit_eur"), roll.get("deficit_per_day_eur")
        out = []
        if imp is not None and exp is not None:
            out.append(f"Imports {_fmt_eur(imp)} − exports {_fmt_eur(exp)} = "
                       f"{'deficit' if (defi or 0) >= 0 else 'surplus'} {_fmt_eur(abs(defi or 0))} "
                       f"(rolling 12 months).")
        if per_day is not None:
            # The card's own face format — the restated figure must match it.
            out.append(f"Over the window’s days ≈ {_fmt_eur_per_day(abs(per_day))}.")
        if roll.get("yoy_pct") is not None:
            out.append(f"Year on year: {_fmt_pct(roll['yoy_pct'])} vs the prior 12 months.")
        return out
    if subkind.startswith("china_all_goods_share"):
        roll = d.get("rolling_12mo") or {}
        num, den, share = roll.get("numerator_eur"), roll.get("denominator_eur"), roll.get("share")
        out = []
        if num is not None and den is not None and share is not None:
            # Shares stay bare .1f — the donut centre's own face format.
            out.append(f"CN+HK+MO {_fmt_eur(num)} ÷ extra-EU {_fmt_eur(den)} = "
                       f"{float(share) * 100:.1f}% (rolling 12 months, all goods).")
        if roll.get("share_cn_only") is not None:
            out.append(f"China-only comparator: {float(roll['share_cn_only']) * 100:.1f}%.")
        return out
    if subkind.startswith("hs_group_yoy"):
        t = d.get("totals") or {}
        cur_, pri = t.get("current_12mo_eur"), t.get("prior_12mo_eur")
        out = []
        if cur_ is not None and pri is not None:
            out.append(f"12 months {_fmt_eur(cur_)} vs {_fmt_eur(pri)} the prior 12 months "
                       f"= {_fmt_pct(t.get('yoy_pct'))} by value.")
        if t.get("current_12mo_kg") is not None and t.get("prior_12mo_kg") is not None:
            out.append(f"By volume: {_fmt_pct(t.get('yoy_pct_kg'))} "
                       f"({t['current_12mo_kg']:,.0f} kg vs {t['prior_12mo_kg']:,.0f} kg).")
        if t.get("low_base"):
            out.append("Low base — quote the € amount, not the percentage.")
        return out
    if subkind.startswith(("gacc_aggregate_yoy", "gacc_bilateral_aggregate_yoy")):
        # The GACC page's strip/standout figures: single-month face first
        # (that's the card's own register), then YTD and the rolling window.
        t = d.get("totals") or {}
        out = []
        sm = t.get("single_month") or {}
        if sm.get("current_eur") is not None and sm.get("prior_eur") is not None:
            out.append(f"Latest month {_fmt_eur(sm['current_eur'])} vs "
                       f"{_fmt_eur(sm['prior_eur'])} the same month last year "
                       f"= {_fmt_pct(sm.get('yoy_pct'))}.")
        ytd = t.get("ytd_cumulative") or {}
        if ytd.get("current_eur") is not None and ytd.get("prior_eur") is not None:
            mo = (f" ({ytd['months_in_ytd']}-month cumulative)"
                  if ytd.get("months_in_ytd") else "")
            out.append(f"Year to date {_fmt_eur(ytd['current_eur'])} vs "
                       f"{_fmt_eur(ytd['prior_eur'])} = "
                       f"{_fmt_pct(ytd.get('yoy_pct'))}{mo}.")
        cur_, pri = t.get("current_12mo_eur"), t.get("prior_12mo_eur")
        if cur_ is not None and pri is not None:
            out.append(f"Rolling 12 months {_fmt_eur(cur_)} vs {_fmt_eur(pri)} "
                       f"= {_fmt_pct(t.get('yoy_pct'))}.")
        if out:
            out.append("China's own customs figures (GACC), EUR-equivalent at "
                       "per-period rates — growth rates will not exactly match "
                       "GACC's published CNY/USD figures.")
        return out
    if subkind.startswith("gacc_commodity_yoy"):
        # The commodities block: CNY-basis arithmetic (GACC's own comparison
        # basis) with the derived-prior method spelled out, the volume rate,
        # and GACC's published cumulative pct beside ours — the defensible
        # published figure always one click away.
        t = d.get("totals") or {}
        sm = t.get("single_month") or {}
        ytd = t.get("ytd_cumulative") or {}
        com = d.get("commodity") or {}
        out = []
        if sm.get("current_value_cny") is not None and sm.get("prior_value_cny") is not None:
            out.append(
                f"Latest month CNY {sm['current_value_cny']:,.1f} (100M) vs a "
                f"derived CNY {sm['prior_value_cny']:,.1f} for the same month "
                f"last year = {_fmt_pct(sm.get('value_yoy_pct'))} by value "
                f"(CNY terms)."
            )
            if sm.get("prior_derivation") == "prior_ytd_adjacent_page_difference":
                out.append(
                    "The prior-year month is the difference of two prior-year "
                    "cumulative columns printed on this month's and last "
                    "month's release pages — GACC's own (revised) comparison "
                    "basis; typically ~0.3% from the originally-published "
                    "month."
                )
        if sm.get("quantity_yoy_pct") is not None and sm.get("current_quantity") is not None:
            unit = com.get("quantity_unit") or sm.get("quantity_unit") or ""
            out.append(
                f"By volume: {_fmt_pct(sm['quantity_yoy_pct'])} "
                f"({sm['current_quantity']:,.1f} vs {sm['prior_quantity']:,.1f} "
                f"{unit}) — unit counts, no currency in the comparison."
            )
            if (sm.get("current_value_cny") is not None
                    and sm.get("prior_value_cny") is not None
                    and sm["current_quantity"] > 0
                    and (sm.get("prior_quantity") or 0) > 0):
                # Same derivation the table column uses (report_builder.
                # _implied_unit_value): value is published in 100M CNY, the
                # quantity in its printed scale ("10,000 Autos"), so both are
                # taken to absolute units before dividing.
                from report_builder import (_qty_units_absolute,
                                            _unit_noun_singular)
                cur_q, noun = _qty_units_absolute(sm["current_quantity"], unit)
                pri_q, _ = _qty_units_absolute(sm["prior_quantity"], unit)
                cur_uv = sm["current_value_cny"] * 1e8 / cur_q
                pri_uv = sm["prior_value_cny"] * 1e8 / pri_q
                count_noun = (noun or unit or "units").lower()
                per = _unit_noun_singular(noun or unit)
                out.append(
                    f"Implied average value per unit: CNY {sm['current_value_cny']:,.1f} "
                    f"× 10⁸ ÷ {cur_q:,.0f} {count_noun} = CNY {cur_uv:,.2f} per {per}, "
                    f"vs CNY {pri_uv:,.2f} a year earlier "
                    f"({_fmt_pct(cur_uv / pri_uv - 1)}). Not a price: a "
                    f"catalogue line is a basket, and a shift in its mix "
                    f"towards dearer goods moves this ratio with no price "
                    f"change at all."
                )
        if ytd.get("value_yoy_pct") is not None:
            pub = ytd.get("published_yoy_value_pct")
            line = (f"Year to date: {_fmt_pct(ytd['value_yoy_pct'])} by value "
                    f"(both sides printed on the same release page)")
            if pub is not None:
                line += (f"; GACC's own published figure is {pub}% — the two "
                         f"are cross-checked and emission is withheld when "
                         f"they disagree beyond printed-cell rounding")
            out.append(line + ".")
        if t.get("eur_month") is not None:
            out.append(f"EUR display level: {_fmt_eur(t['eur_month'])} in the "
                       f"month, converted at the month's rate — display only; "
                       f"the growth rates above are CNY-denominated.")
        out.append("World totals from GACC's commodity catalogue — no "
                   "country split exists in this source; not an EU-specific "
                   "figure.")
        return out
    if subkind.startswith("comparative_facts"):
        return _comparative_facts_arithmetic(d)
    if subkind.startswith("cn8_yoy_mover"):
        t = d.get("totals") or {}
        prod = d.get("product") or {}
        cur_, pri = t.get("current_12mo_eur"), t.get("prior_12mo_eur")
        out = []
        if prod.get("cn8"):
            out.append(f"CN8 {prod['cn8']}"
                       + (f" — {prod.get('denomination') or prod.get('label_short')}"
                          if (prod.get('denomination') or prod.get('label_short')) else "")
                       + ".")
        if cur_ is not None and pri is not None:
            # _fmt_pct_kpi: the mover card's 0dp face — the restated % must
            # match the card, not the 1dp bundle style.
            out.append(f"12 months {_fmt_eur(cur_)} vs {_fmt_eur(pri)} the prior 12 months "
                       f"= {_fmt_pct_kpi(t.get('yoy_pct'))} by value.")
        persist = (d.get("persistence") or {}).get("anchor_yoys") or []
        if persist:
            out.append("Held across the last "
                       + ", ".join(_fmt_pct(y) for y in persist)
                       + " (most recent first), and survives dropping its single "
                       "largest month — so it isn't one shipment.")
        groups = d.get("parent_groups") or []
        out.append("Single product within the watched chapters"
                   + (f", inside the displayed group {groups[0]}." if groups
                      else ", outside any displayed group.")
                   + " A 'worth a look' cue, not a headline-grade finding.")
        return out
    return []


_CURRENCY_WORDS = {"USD": "dollars", "CNY": "yuan", "EUR": "euros", "GBP": "sterling"}
_CURRENCY_ADJ = {"USD": "dollar", "CNY": "yuan", "EUR": "euro", "GBP": "sterling"}


# What a cross-check between GACC's two tables covers, in words.
_CHECK_SPAN_WORDS = {
    "monthly": "the month",
    "ytd": "the year to date",
    "cumulative_jan_feb": "January and February together",
}

# A kind of claim, in words, for the sentence that says where GACC's dollar
# and yuan tables support different ones.
_CLAIM_WORDS = {
    ("extreme", "high"): "a high in the monthly figure",
    ("extreme", "low"): "a low in the monthly figure",
    ("rate_extreme", "high"): "a high in the growth rate",
    ("rate_extreme", "low"): "a low in the growth rate",
    ("same_month_extreme", "high"): "a high for the calendar month",
    ("same_month_extreme", "low"): "a low for the calendar month",
    ("streak", "run"): "a run of rises or falls",
    ("streak", "break"): "the end of a run of rises or falls",
}


def _comparative_facts_arithmetic(d: dict) -> list[str]:
    """The drawer for a comparative_facts finding: the level and its rates in
    each published currency (printed and computed side by side), every fact
    with the months and figures it compared, the window, and the conversion
    paths behind any euro figure shown beside it."""
    import comparative_facts as cf
    from datetime import date as _date

    out: list[str] = []
    bases = d.get("bases") or {}
    primary = d.get("primary_basis")
    order = ([primary] if primary in bases else []) + [c for c in sorted(bases) if c != primary]

    def month_words(iso: str, months: int = 1) -> str:
        m = _date.fromisoformat(iso)
        return f"January-February {m.year}" if months == 2 else cf.fmt_month(m)

    def signed(pct: float) -> str:
        return f"{pct * 100:+.1f}%"

    for ccy in order:
        b = bases[ccy]
        lvl, yoy = b["level"], (b.get("changes") or {}).get("yoy") or {}
        line = (f"In {_CURRENCY_WORDS.get(ccy, ccy)}, as published: {lvl['text']} "
                f"in {month_words(lvl['period'], lvl.get('months', 1))}.")
        if yoy.get("prior_value") is not None:
            line += f" A year earlier: {cf.fmt_money(yoy['prior_value'], ccy)}"
            if yoy.get("pct") is not None:
                line += (f", so {signed(yoy['pct'])} computed from the stored "
                         "first-release figures")
            if yoy.get("printed_pct") is not None:
                line += f"; the source's own printed rate is {signed(yoy['printed_pct'])}"
            line += "."
        elif yoy.get("reason") == "combined_release":
            line += (" No like-for-like month a year earlier: January and February "
                     "were published as one figure that year.")
        out.append(line)
        roll = (b.get("changes") or {}).get("rolling_12m") or {}
        if roll.get("value") is not None and roll.get("end"):
            line = (f"Over the 12 months to {month_words(roll['end'])}: "
                    f"{cf.fmt_money(roll['value'], ccy)}")
            if roll.get("prior_value") is not None:
                line += f"; the 12 months before: {cf.fmt_money(roll['prior_value'], ccy)}"
                if roll.get("pct") is not None:
                    line += f", so {signed(roll['pct'])}"
            out.append(line + ". Summed from the stored first-release months.")
        if ccy != primary and primary in bases:
            # The page states its comparisons in the primary currency. The
            # same comparisons in this one are stored with the finding
            # (detail.bases); repeating them here doubled every drawer, and a
            # claim that differs between the two currencies is named below.
            if b.get("facts"):
                out.append(
                    f"The comparisons above were also computed in "
                    f"{_CURRENCY_WORDS.get(ccy, ccy)} and are stored with the "
                    "finding.")
            continue
        for f in b.get("facts") or []:
            ev = "; ".join(
                f"{month_words(e['period'], e.get('months', 1)) if e.get('months', 1) <= 2 else e['period'][:4]} "
                f"{cf.fmt_money(e['value'], ccy)}"
                for e in f.get("evidence") or []
            )
            text = f["text"][:1].upper() + f["text"][1:]
            out.append(f"{text}." + (f" Figures compared: {ev}." if ev else ""))
        win = (b.get("window") or {}).get("statement")
        if win:
            out.append(win)
    diffs = d.get("cross_currency") or []
    if diffs and primary in bases:
        # Named in words and by currency: a month can be a high in dollars
        # and a low in yuan, and a reporter has to see which is which.
        others = [c for c in order if c != primary]
        other = others[0] if others else None
        p_words = _CURRENCY_WORDS.get(primary, primary)
        o_words = _CURRENCY_WORDS.get(other, other)
        only_p, only_o, both = [], [], []
        for df in diffs:
            words = _CLAIM_WORDS.get(tuple(df.get("claim") or ()),
                                     " ".join(str(x) for x in df.get("claim") or ()))
            in_p, in_o = df.get(primary) is not None, df.get(other) is not None
            (both if in_p and in_o else only_p if in_p else only_o).append(words)
        parts = []
        if only_p:
            parts.append(f"In {p_words} but not in {o_words}: {', '.join(only_p)}.")
        if only_o:
            parts.append(f"In {o_words} but not in {p_words}: {', '.join(only_o)}.")
        if both:
            parts.append("In both, but reaching back to a different month or "
                         f"running for a different length: {', '.join(both)}.")
        out.append(
            f"GACC's {_CURRENCY_ADJ.get(primary, primary)} and "
            f"{_CURRENCY_ADJ.get(other, other)} tables do not support the same "
            "claims this month. " + " ".join(parts)
            + f" The difference is the exchange rate. The claims listed above are "
            f"the ones in {p_words}; those in {o_words} are stored with the finding."
        )
    check = d.get("printed_check") or {}
    for ccy, kinds in sorted(check.items()):
        for kind, chk in sorted(kinds.items()):
            head = chk.get("headline_table_value")
            if head is None:
                continue
            span = _CHECK_SPAN_WORDS.get(kind, kind.replace("_", " "))
            verdict = ("they agree" if chk.get("agree")
                       else "they DISAGREE beyond rounding")
            if chk.get("partner_table_value") is not None:
                out.append(
                    f"Cross-check: GACC's headline table gives "
                    f"{cf.fmt_money(head, ccy)} for {span} and its by-country "
                    f"table {cf.fmt_money(chk['partner_table_value'], ccy)}: "
                    f"{verdict}.")
            elif chk.get("computed_value") is not None:
                # World balance only: GACC prints it, and it is also exports
                # minus imports. Positive is a surplus in China's figures.
                def bal(v: float) -> str:
                    return (f"a {'surplus' if v >= 0 else 'deficit'} of "
                            f"{cf.fmt_money(v, ccy)}")
                out.append(
                    f"Cross-check: GACC's headline table prints {bal(head)} for "
                    f"{span}; exports minus imports give "
                    f"{bal(chk['computed_value'])}: {verdict}.")
    eur = d.get("eur") or {}
    paths = []
    if (eur.get("via_cny") or {}).get("value") is not None:
        paths.append(f"{cf.fmt_money(eur['via_cny']['value'], 'EUR')} converting the yuan table")
    if (eur.get("via_usd") or {}).get("value") is not None:
        paths.append(f"{cf.fmt_money(eur['via_usd']['value'], 'EUR')} converting the dollar table")
    if paths:
        out.append("Euro context, at ECB monthly average rates: " + ", ".join(paths)
                   + ". A conversion, not a published figure; no record is claimed in euros.")
    if (eur.get("stored") or {}).get("value") is not None:
        out.append(f"Euro context: {cf.fmt_money(eur['stored']['value'], 'EUR')}, "
                   "as converted from sterling when the month was ingested.")
    if d.get("withheld_bases"):
        out.append("Nothing is claimed in "
                   + " or ".join(_CURRENCY_WORDS.get(c, c) for c in d["withheld_bases"])
                   + " for this month: GACC's headline table and its by-country "
                   "table disagree beyond rounding, so neither is preferred.")
    if out:
        out.append("First-release figures throughout: each month as stored when it "
                   "was first published, without the source's later revisions.")
    return out


def _replay_sql(observation_ids: list[int]) -> str | None:
    """A generic fact-checker query: pull the exact observation rows (and their
    source releases) that the figure summed. Honest and runnable by anyone with
    DB access; the drawer keeps it collapsed 'for the record'."""
    if not observation_ids:
        return None
    ids = ", ".join(str(int(i)) for i in observation_ids[:300])
    more = "" if len(observation_ids) <= 300 else f"  -- (+{len(observation_ids) - 300} more ids)"
    return (
        "SELECT o.id, r.source, r.period, r.source_url, o.flow,\n"
        "       o.value_amount, o.value_currency\n"
        "  FROM observations o JOIN releases r ON r.id = o.release_id\n"
        f" WHERE o.id IN ({ids}){more}\n"
        " ORDER BY r.period, o.id;"
    )


def build_payload(cur, finding: dict) -> dict:
    """One structured provenance payload for a finding row (id, subkind, title,
    detail, observation_ids)."""
    obs = list(finding.get("observation_ids") or [])
    detail = finding.get("detail") or {}
    subkind = finding["subkind"]
    # Observation-based findings (trade_balance, china_share, GACC bilateral) cite
    # their releases via observation_ids; raw-row-based ones (hs_group_yoy) carry
    # none, so fall back to the source releases for the finding's window.
    sources = _obs_sources(cur, obs) if obs else _window_sources(cur, subkind, detail)
    caveats = [
        {"code": c, "gloss": _CAVEAT_GLOSSARY.get(c, "")}
        for c in (detail.get("caveat_codes") or [])
    ]
    return {
        "finding_id": finding["id"],
        "title": finding.get("title"),
        "sources": sources,
        "arithmetic": _arithmetic(subkind, detail),
        "caveats": caveats,
        "replay_sql": _replay_sql(obs) if obs else None,
    }


def build_payloads_for(cur, finding_ids) -> dict[str, dict]:
    """Build provenance payloads for a set of finding ids, keyed by str(id)
    (JSON object keys are strings). Best-effort per finding — a payload that
    fails to build is logged and skipped rather than sinking the snapshot."""
    ids = sorted({int(i) for i in finding_ids if i is not None})
    if not ids:
        return {}
    cur.execute(
        "SELECT id, subkind, title, detail, observation_ids "
        "FROM findings WHERE id = ANY(%s)",
        (ids,),
    )
    rows = cur.fetchall()
    out: dict[str, dict] = {}
    for f in rows:
        try:
            out[str(f["id"])] = build_payload(cur, f)
        except Exception:
            log.exception("provenance payload failed for finding %s", f.get("id"))
    return out
