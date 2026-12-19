"""Release briefs: what both tabs say first.

Reads live `comparative_facts` findings (comparative_facts.py) and turns them
into the page furniture the review of 15 December 2026 asked for:

* the release in five lines (total, balance, Europe, drivers, next release),
  each line carrying the comparison that gives it meaning;
* the GACC cards' published-figure-first faces (dollars, then euros);
* fixed places for the world, EU, UK and US lines, an "unusual this month"
  list ranked by rarity above a value floor, and the partners behind the
  change in exports ranked by money;
* "since the last read" with those fixed lines always present;
* a preview of the next release: the values that would set a record and the
  known distortions in the month.

Nothing here computes a record, a rank or a streak. Every such claim is read
from a stored finding and cited by its id; this module only selects, orders
and words. Its rules are plain constants, and `method_guides()` returns them
as copy for the Method tab, so the page states the rules it actually used.

See dev_notes/2026-12-16-comparative-facts-and-published-figures.md.
"""

from __future__ import annotations

import calendar
import json
import logging
from datetime import date
from typing import Any

import comparative_facts as cf
import release_calendar

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Rules (printed on the Method tab by method_guides)
# ---------------------------------------------------------------------------

# Rows in the "unusual this month" list. The list says how many lines
# qualified, so a cap never hides that more exist.
UNUSUAL_CAP = 6
# Lines that qualified but are not among the UNUSUAL_CAP shown are listed in
# a fold, up to this many (production, 24 months to November 2026: between 0
# and 27 lines qualified in a month, 13 or more in most months of 2026).
UNUSUAL_REST_CAP = 12
# Facts listed against one fixed-place row before "more in the drawers".
FIXED_NOTES_CAP = 3
# Partner lines named in the drivers sentence (the table carries them all).
DRIVERS_IN_SENTENCE = 3
# The largest move against the total is named in the drivers sentence only
# when it is at least this share of the total change. Below it the sentence
# says how few partners moved the other way instead. (Production, November
# 2026: "exports to Australia fell by $142m" beside a $99.4bn rise.)
DRIVERS_AGAINST_MIN_SHARE = 0.02
# "Since the last read": swings listed after the fixed rows.
SINCE_LAST_OTHERS = 6
# A base effect is mentioned before the next release when the comparison
# month itself moved by at least this much on a year earlier.
BASE_EFFECT_NOTE = 0.10

# Partners that add up without double counting: the EU and ASEAN as blocs
# (never their members), the two regions GACC totals itself, and the named
# partners outside all four. Whatever GACC does not name is "the rest of the
# world", computed as the world total minus this cast.
GACC_DRIVER_CAST: tuple[str, ...] = (
    "gacc:agg:eu_bloc",
    "gacc:agg:asean",
    "gacc:agg:region:latin-america",
    "gacc:agg:region:africa",
    "gacc:iso:US",
    "gacc:iso:GB",
    "gacc:iso:JP",
    "gacc:iso:KR",
    "gacc:iso:RU",
    "gacc:iso:AU",
    "gacc:iso:CA",
    "gacc:iso:NZ",
    "gacc:iso:IN",
    "gacc:iso:HK",
    "gacc:iso:TW",
)

GACC_FIXED_PLACES: tuple[tuple[str, str, str], ...] = (
    ("world", "World", "gacc:agg:world"),
    ("eu", "EU", "gacc:agg:eu_bloc"),
    ("uk", "UK", "gacc:iso:GB"),
    ("us", "US", "gacc:iso:US"),
)

# The Full briefing's lines are for China alone: the scope of Eurostat's own
# monthly headline and of HMRC's country total. Its cards and sector tables
# keep the wider China, Hong Kong and Macao envelope, and each says so.
EUROPE_SCOPE = "cn_only"

_CCY_WORDS = {"USD": "dollars", "CNY": "yuan", "EUR": "euros", "GBP": "sterling"}
_CCY_ADJ = {"USD": "dollar", "CNY": "yuan", "EUR": "euro", "GBP": "sterling"}
_MONTHS = cf._MONTH_NAMES


# ---------------------------------------------------------------------------
# Reading the stored facts
# ---------------------------------------------------------------------------


class Fact:
    """One live comparative_facts finding, read on one of its currencies
    (its primary one unless `currency` names another it holds)."""

    __slots__ = ("fid", "detail", "currency", "basis", "withheld_basis")

    def __init__(self, fid: int, detail: dict, currency: str | None = None) -> None:
        self.fid = fid
        self.detail = detail or {}
        bases = self.detail.get("bases") or {}
        ccy = currency if currency in bases else self.detail.get("primary_basis")
        if ccy not in bases and bases:
            ccy = sorted(bases)[0]
        self.currency = ccy
        full = bases.get(ccy) or {}
        self.withheld_basis: dict | None = None
        if (self.detail.get("vintage") or {}).get("comparisons") == "withheld":
            # The one gate. The finding's comparisons rest on earlier months
            # that are not on the same footing as its month (see
            # comparative_facts._vintage_block), so everything but the
            # month's own figure is taken out of reach here, once, and no
            # sentence builder below can show a rate, a record, a run, a
            # running total or a threshold from it. The comparisons as
            # computed stay on `withheld_basis` for the dry run.
            nxt = full.get("next_release") or {}
            self.withheld_basis = full
            full = {
                "currency": full.get("currency"), "kind": full.get("kind"),
                "level": full.get("level") or {},
                "changes": {}, "facts": [],
                "next_release": {k: nxt[k] for k in ("period", "months", "shape")
                                 if k in nxt},
                "window": full.get("window") or {},
            }
        self.basis = full

    # -- identity -----------------------------------------------------------

    @property
    def series(self) -> dict:
        return self.detail.get("series") or {}

    @property
    def key(self) -> str:
        return self.series.get("key") or ""

    @property
    def family(self) -> str:
        return self.series.get("family") or ""

    @property
    def flow(self) -> str:
        return self.series.get("flow") or ""

    @property
    def subject(self) -> str:
        return self.series.get("subject") or ""

    @property
    def entity(self) -> dict:
        return self.series.get("entity") or {}

    @property
    def name(self) -> str:
        return self.entity.get("name") or ""

    @property
    def promotion(self) -> dict:
        return self.detail.get("promotion") or {}

    # -- footing ------------------------------------------------------------

    @property
    def vintage(self) -> dict:
        """What footing the finding's months are on
        (comparative_facts._vintage_block)."""
        return self.detail.get("vintage") or {}

    @property
    def comparisons_ok(self) -> bool:
        """False when only the month's own figure may be shown."""
        return self.vintage.get("comparisons") != "withheld"

    @property
    def on_current_series(self) -> bool:
        """Whether the figures are the source's current series (Eurostat's,
        read from its data service) and not months as first stored."""
        return (self.vintage.get("basis") == cf.VINTAGE_SOURCE_CURRENT
                and self.comparisons_ok)

    def as_of_words(self) -> str:
        """'16 December 2026': the day the current series was published."""
        iso = self.vintage.get("as_of")
        return _day_month_year(date.fromisoformat(iso)) if iso else ""

    @property
    def footing(self) -> str:
        """One word for what the page may say about the line:

        'first_release'    each month from the source's own first release
                           (GACC).
        'current'          the source's current series, comparisons shown
                           (Eurostat, once its series includes the month).
        'pending'          a current series is held but does not reach the
                           month yet: the month's figure only.
        'stored_withheld'  stored months only, and they are known to have
                           drifted: the month's figure only.
        'stored'           months as first stored, comparisons shown, drift
                           not measured (HMRC)."""
        basis = self.vintage.get("basis") or cf.VINTAGE_FIRST_RELEASE
        if basis == cf.VINTAGE_SOURCE_CURRENT:
            return "current" if self.comparisons_ok else "pending"
        if basis == cf.VINTAGE_FIRST_STORED:
            return "stored" if self.comparisons_ok else "stored_withheld"
        return "first_release"

    def covers_to_words(self) -> str:
        """'September 2026': the latest month the current series reaches."""
        iso = self.vintage.get("covers_to")
        return cf.fmt_month(date.fromisoformat(iso)) if iso else ""

    # -- figures ------------------------------------------------------------

    @property
    def level(self) -> dict:
        return self.basis.get("level") or {}

    @property
    def value(self) -> float | None:
        return self.level.get("value")

    @property
    def months(self) -> int:
        return int(self.level.get("months") or 1)

    @property
    def period(self) -> date | None:
        iso = self.level.get("period")
        return date.fromisoformat(iso) if iso else None

    @property
    def changes(self) -> dict:
        return self.basis.get("changes") or {}

    @property
    def yoy(self) -> dict:
        return self.changes.get("yoy") or {}

    def rate(self) -> tuple[float | None, str | None]:
        """The year-on-year rate a page shows and its basis: the source's own
        printed rate where it prints one, otherwise the rate computed from
        the line's own series (see `rate_basis_words` for how each is
        labelled). No rate at all when comparisons are withheld."""
        y = self.yoy
        if y.get("printed_pct") is not None:
            return float(y["printed_pct"]), "printed"
        if y.get("pct") is not None:
            return float(y["pct"]), "computed"
        return None, None

    def previous_rate(self, basis: str | None) -> tuple[float, date, int] | None:
        """The rate one period earlier on the SAME basis as the shown rate;
        None when that basis has no figure for it (never a mixed pair)."""
        yp = self.changes.get("yoy_previous")
        if not yp or basis is None:
            return None
        pct = yp.get("printed_pct") if basis == "printed" else yp.get("pct")
        if pct is None:
            return None
        return float(pct), date.fromisoformat(yp["period"]), int(yp.get("months") or 1)

    # -- facts --------------------------------------------------------------

    def notable(self) -> list[dict]:
        return cf.ranked_facts(self.basis)

    def fact(self, kind: str) -> dict | None:
        for f in self.basis.get("facts") or []:
            if f.get("kind") == kind:
                return f
        return None

    def lead_fact(self) -> dict | None:
        """The one fact a top line carries for this figure: the first notable
        fact in display order. Running totals are left to the balance line
        (unless the year is complete or the record is already passed) and
        two-year comparisons to `base_effect_sentence`."""
        period = self.period
        for f in self.notable():
            if f["kind"] == "two_year":
                continue
            if f["kind"] == "running_total" and self.flow != "balance":
                if not (f.get("exceeded") or (period and period.month == 12)):
                    continue
            if f["kind"] == "running_total" and self.flow == "balance":
                continue
            return f
        return None


def facts_at(cur, anchor: date, *, family: str | None = None) -> dict[str, Fact]:
    """Live comparative_facts findings anchored on `anchor`, by series key."""
    cur.execute(
        """
        SELECT id, detail
          FROM findings
         WHERE superseded_at IS NULL
           AND subkind = %s
           AND detail->'windows'->>'anchor_period' = %s
        """,
        (cf.SUBKIND, anchor.isoformat()),
    )
    out: dict[str, Fact] = {}
    for row in cur.fetchall():
        fid, detail = row[0], row[1] or {}
        series = detail.get("series") or {}
        if family and series.get("family") != family:
            continue
        key = series.get("key")
        if key:
            out[key] = Fact(fid, detail)
    return out


def latest_anchor(cur, key: str) -> date | None:
    """The latest month a line has a live comparative_facts finding for."""
    cur.execute(
        """
        SELECT max((detail->'windows'->>'anchor_period')::date)
          FROM findings
         WHERE superseded_at IS NULL
           AND subkind = %s
           AND detail->'series'->>'key' = %s
        """,
        (cf.SUBKIND, key),
    )
    row = cur.fetchone()
    return row[0] if row else None


# ---------------------------------------------------------------------------
# Wording helpers
# ---------------------------------------------------------------------------


def _cap(text: str) -> str:
    return text[:1].upper() + text[1:] if text else text


def _pct(p: float) -> str:
    return cf.fmt_pct(p)


def signed_pct(p: float | None) -> str:
    return f"{p * 100:+.1f}%" if p is not None else "—"


def _updown(p: float) -> str:
    if abs(p) < 0.0005:
        return "unchanged"
    return f"{'up' if p > 0 else 'down'} {_pct(p)}"


def _when(period: date, months: int = 1) -> str:
    if months == 2:
        return f"January and February {period.year} together"
    return cf.fmt_month(period)


def _when_short(period: date, months: int, anchor: date) -> str:
    """A nearby period named as briefly as is unambiguous."""
    if months == 2:
        return ("January and February together" if period.year == anchor.year
                else f"January and February {period.year} together")
    if period.year == anchor.year:
        return _MONTHS[period.month - 1]
    return cf.fmt_month(period)


def rate_basis_words(f: Fact, basis: str | None) -> str:
    """The label a growth rate carries, so two rates on one page can never
    be mistaken for each other."""
    if f.family == "gacc":
        if basis == "printed":
            return "GACC's printed rate"
        return f"computed from GACC's {_CCY_ADJ.get(f.currency, f.currency)} table as first published"
    if f.on_current_series:
        return f"computed from Eurostat's figures as published on {f.as_of_words()}"
    return "computed from the figures as Meridian first stored them"


# The lines GACC prints a MONTHLY growth rate for: the world totals, in its
# headline table (section 1). Its by-country table prints cumulative rates
# only, and its headline table prints "-" in the balance row's rate cells
# (seen on the pages for June 2019, January-February 2020 and November 2026).
GACC_PRINTS_MONTHLY_RATE = frozenset({
    "gacc:agg:world:export", "gacc:agg:world:import"})


def headline_rate_not_held(f: Fact | None) -> bool:
    """True for a world-total line whose rate is computed because GACC's
    printed rate is not held for the month in the line's currency.

    GACC prints a monthly rate for these lines, so a page must say that the
    rate is missing here and never that GACC prints none. That happens
    before the stored headline pages are replayed, on a release morning
    when the by-country table is read before the headline table, and
    whenever the headline parser refuses a page."""
    return (f is not None and f.key in GACC_PRINTS_MONTHLY_RATE
            and f.rate()[1] == "computed")


def _rate_clause(f: Fact, *, previous: bool = True) -> str:
    pct, basis = f.rate()
    if pct is None:
        if f.yoy.get("reason") == "combined_release":
            return ("with no like-for-like figure a year earlier (January and "
                    "February were published together that year)")
        if f.yoy.get("reason") == "sign_change":
            prior = f.yoy.get("prior_value")
            if prior is not None:
                noun = _noun(f, prior)
                return f"against a {noun} of {cf.fmt_money(prior, f.currency)} a year earlier"
        return "with no comparable figure a year earlier in the data held"
    out = f"{_updown(pct)} on a year earlier"
    if previous:
        prev = f.previous_rate(basis)
        if prev is not None:
            ppct, pperiod, pmonths = prev
            when = _when_short(pperiod, pmonths, f.period)
            if abs(ppct) < 0.0005:
                out += f" after no change in {when}"
            elif ppct > 0 and pct > 0:
                # "up 30.2% after 35.2% in October" reads unambiguously only
                # when both are rises; every other pairing names its direction.
                out += f" after {_pct(ppct)} in {when}"
            else:
                out += f" after a {'rise' if ppct > 0 else 'fall'} of {_pct(ppct)} in {when}"
    return out


def _noun(f: Fact, value: float) -> str:
    """'surplus' or 'deficit' for a balance value, in the line's own terms."""
    cur_noun = f.level.get("noun")
    cur_value = f.value
    if cur_noun and cur_value is not None and (value >= 0) == (cur_value >= 0):
        return cur_noun
    if f.family == "gacc":
        return "surplus" if value >= 0 else "deficit"
    # Eurostat and HMRC balances are imports minus exports.
    return "deficit" if value >= 0 else "surplus"


def _balance_subject(f: Fact) -> str:
    noun = f.level.get("noun") or "balance"
    return f.subject.replace("trade balance", f"trade {noun}")


def short_text(fact: dict) -> str:
    """A fact's wording for a page that states shared qualifications once:
    the stored short form where the finding has one, else the full text."""
    return fact.get("text_short") or fact["text"]


def combined_months_note(facts: list[dict]) -> str:
    """The note that replaces two per-fact qualifications, for the facts a
    block actually shows: GACC's combined January-February figures, which
    cannot be compared month by month, and months that are not held at all.
    Empty when none of the facts skipped either."""
    out = []
    years = sorted({p[:4] for f in facts for p in (f.get("not_comparable") or [])})
    if years:
        span = years[0] if len(years) == 1 else f"{years[0]} to {years[-1]}"
        if len(years) > 2 and len(years) != int(years[-1]) - int(years[0]) + 1:
            span = ", ".join(years[:-1]) + " and " + years[-1]
        out.append("Highs and lows compare months published on their own. GACC's "
                   f"combined January–February figures ({span}) cannot be compared "
                   "month by month, so a higher or lower single month inside one of "
                   "them would not show.")
    # Months with no figure at all inside a comparison's span. The stored
    # facts name them one by one; a page says it once.
    missing = sorted({m for f in facts for m in (f.get("missing_months") or [])})
    if missing:
        words = cf.missing_months_words(missing)
        out.append(f"{words[0].upper()}{words[1:]}, so "
                   f"{'it is' if len(missing) == 1 else 'they are'} in none of "
                   "these comparisons.")
    return " ".join(out)


def fact_sentence(f: Fact, fact: dict | None, *, core: bool = False) -> str:
    """A stored fact as a clause that follows the figure it describes.
    `core` drops the runner-up ("the previous high was ...") for a sentence
    that is one of several on a line."""
    if not fact:
        return ""
    if core and fact.get("text_core"):
        return fact["text_core"]
    return short_text(fact)


def base_effect_sentence(f: Fact) -> str:
    """'The rise follows a fall of 28.6% the year before, which leaves the
    figure 0.1% above its level of two years earlier.' Only when the stored
    two-year fact is flagged as a base effect."""
    fact = f.fact("two_year")
    if not fact or not fact.get("notable"):
        return ""
    now, prior, both = fact["leg_now_pct"], fact["leg_prior_pct"], fact["pct"]
    if abs(both) < 0.005:
        tail = "level with two years earlier"
    else:
        tail = f"{_pct(both)} {'above' if both > 0 else 'below'} its level of two years earlier"
    lead = "The rise follows" if now > 0 else "The fall follows"
    return (f"{lead} a {'rise' if prior > 0 else 'fall'} of {_pct(prior)} the year "
            f"before, which leaves the figure {tail}.")


def combined_year_earlier(f: Fact | None) -> str:
    """For a February published on its own whose year-earlier February sat
    inside a combined January-February figure, there is no like-for-like
    month to compare with. The comparison that can be made is the two months
    together, which the finding stores as worded text. Returns that text, or
    '' when the line has a year-on-year rate of its own or no such block."""
    if f is None or f.rate()[0] is not None:
        return ""
    if f.yoy.get("reason") != "combined_release":
        return ""
    return (f.basis.get("jan_feb") or {}).get("text") or ""


def _figure_and_rate(s: str, f: Fact, *, previous: bool) -> str:
    """Append the year-on-year comparison to a sentence that has just stated
    the month's figure: the rate as a clause, or, where only the two-month
    comparison exists, that comparison in brackets."""
    if not f.comparisons_ok:
        # The month's own figure and nothing after it.
        return s
    both = combined_year_earlier(f)
    if both:
        return f"{s} ({both})"
    return f"{s}, {_rate_clause(f, previous=previous)}"


def flow_sentence(f: Fact, *, subject: str | None = None, when: bool = True,
                  previous: bool = True, lead: bool = True,
                  core: bool = False, aside: str = "") -> str:
    """'China's exports were $429.7bn in November 2026, up 30.2% on a year
    earlier after 35.2% in October: the highest monthly figure in ...'
    `aside` is a bracket placed straight after the rate it qualifies (the
    same rate in another currency), before any lead fact."""
    subj = subject or f.subject
    s = f"{_cap(subj)} were {cf.fmt_money(f.value, f.currency)}"
    if when:
        s += f" in {_when(f.period, f.months)}"
    s = _figure_and_rate(s, f, previous=previous)
    if aside:
        s += f" ({aside})"
    fact = f.lead_fact() if lead else None
    if fact and fact["kind"] == "running_total":
        # A running total describes the year, not the month, so it is a
        # sentence of its own rather than a clause on the month's figure.
        return s + ". " + running_total_sentence(f, always=True)
    if fact:
        s += f": {fact_sentence(f, fact, core=core)}"
    return s + "."


def balance_sentence(f: Fact, *, subject: str | None = None, when: bool = True,
                     previous: bool = True, lead: bool = True,
                     core: bool = False) -> str:
    """'China's trade surplus was $117.5bn in November 2026, up 20.1% on a
    year earlier, against $105.3bn in October: the largest monthly ...'"""
    subj = subject or _balance_subject(f)
    s = f"{_cap(subj)} was {cf.fmt_money(f.value, f.currency)}"
    if when:
        s += f" in {_when(f.period, f.months)}"
    s = _figure_and_rate(s, f, previous=False)
    mom = f.changes.get("mom") or {}
    fact = f.lead_fact() if lead else None
    # When the lead fact names last month as the previous extreme, it already
    # gives last month's figure; saying it twice wastes the line.
    runner = (fact or {}).get("runner_up") or {}
    restated = bool(fact and fact.get("kind") == "extreme"
                    and runner.get("period") == mom.get("prev_period"))
    if previous and mom.get("prev_value") is not None and not restated:
        prev_value = mom["prev_value"]
        prev_period = date.fromisoformat(mom["prev_period"])
        words = cf.fmt_money(prev_value, f.currency)
        if (prev_value >= 0) != ((f.value or 0) >= 0):
            words = f"a {_noun(f, prev_value)} of {words}"
        s += f", against {words} in {_when_short(prev_period, 1, f.period)}"
    if fact:
        s += f": {fact_sentence(f, fact, core=core)}"
    return s + "."


def running_total_sentence(f: Fact, *, always: bool = False) -> str:
    """The stored running-total fact as a sentence, when it is notable (or
    `always`)."""
    fact = f.fact("running_total")
    if not fact or not (fact.get("notable") or always):
        return ""
    period = f.period
    lead = ("The full-year figure is" if period and period.month == 12
            else "The running total is")
    return f"{lead} {fact['text']}."


def rolling_sentence(f: Fact, *, subject: str | None = None) -> str:
    """'Over the 12 months to October 2026 imports were €X, up Y%.'"""
    r = f.changes.get("rolling_12m")
    if not r or r.get("value") is None:
        return ""
    end = date.fromisoformat(r["end"])
    subj = subject or f.subject
    verb = "was" if f.flow == "balance" else "were"
    words = cf.fmt_money(r["value"], f.currency)
    if f.flow == "balance":
        words = f"a {_noun(f, r['value'])} of {words}"
    s = f"Over the 12 months to {cf.fmt_month(end)} {subj} {verb} {words}"
    if r.get("pct") is not None:
        s += f", {_updown(r['pct'])} on the 12 months before"
    return s + "."


def _flows_words(facts: list[Fact]) -> str:
    """'exports', 'imports' or 'exports and imports', for the flows of the
    lines given."""
    words = []
    for f in facts:
        w = {"export": "exports", "import": "imports"}.get(f.flow, f.flow)
        if w not in words:
            words.append(w)
    return " and ".join(words)


def _basis_note(facts: list[Fact], *, family: str) -> str:
    """One label for a line's figures: currency, whose data, and what the
    growth rates are."""
    facts = [f for f in facts if f is not None]
    if not facts:
        return ""
    ccys = {f.currency for f in facts}
    bases = {f.rate()[1] for f in facts if f.flow != "balance"} - {None}
    if family == "gacc":
        ccy = next(iter(ccys)) if len(ccys) == 1 else None
        if ccy == "USD":
            head = "China's customs figures in dollars, as GACC published them."
        elif ccy == "CNY":
            head = ("China's customs figures in yuan, as GACC published them "
                    "(its dollar tables for this month are not in yet).")
        else:
            head = "China's customs figures, each in the currency named."
        adj = _CCY_ADJ.get(ccy or "USD", "dollar")
        rated = [f for f in facts if f.flow != "balance" and f.rate()[1]]
        printed = [f for f in rated if f.rate()[1] == "printed"]
        # A rate GACC prints (the world totals) that is not held. Never
        # "GACC prints none" for these: what is true is that it is missing.
        not_held = [f for f in rated if headline_rate_not_held(f)]
        if rated and len(printed) == len(rated):
            tail = " Growth rates are GACC's own printed rates."
        elif not_held and len(not_held) == len(rated):
            tail = (" GACC prints growth rates for these lines in its headline "
                    "totals table, and Meridian does not hold them for this "
                    f"month. The rates here are computed from its {adj} figures "
                    "as first published; GACC's printed rates may differ.")
        elif not_held and len(not_held) + len(printed) == len(rated):
            one = len(printed) == 1
            tail = (f" The growth rate{'' if one else 's'} for "
                    f"{_flows_words(printed)} {'is' if one else 'are'} GACC's "
                    f"printed rate{'' if one else 's'}. Meridian does not hold "
                    f"GACC's printed rate for {_flows_words(not_held)} for this "
                    f"month, so that is computed from its {adj} figures as "
                    "first published; GACC's printed rate may differ.")
        elif rated and not printed and not not_held:
            tail = (" GACC prints no monthly growth rate for these lines, so the "
                    f"rates are computed from its {adj} table as first published.")
        elif rated:
            tail = (" Growth rates are GACC's printed rates where Meridian "
                    "holds them, otherwise computed from its tables as first "
                    "published.")
        elif any(f.flow == "balance" and f.rate()[0] is not None for f in facts):
            tail = (" GACC prints no growth rate for the balance, so the change "
                    f"on a year earlier is computed from its {adj} figures as "
                    "first published.")
        else:
            tail = ""
        return head + tail
    if family == "eurostat":
        f = facts[0]
        head = ("Eurostat, EU-27, trade with China alone (no Hong Kong or "
                "Macao), in euros")
        if f.footing == "current":
            return (f"{head}: Eurostat's figures as published on "
                    f"{f.as_of_words()}, with earlier months as Eurostat has "
                    "revised them. Rates are computed from that series, as "
                    "Eurostat's own release computes them.")
        if not f.comparisons_ok:
            # The reason is stated once, in the note under the lines.
            return (f"{head}, from Eurostat's monthly file. The month's "
                    f"figure only: {_withheld_short(f)}.")
        return (f"{head}. Rates are computed from the figures as Meridian "
                "first stored them.")
    if family == "hmrc":
        return ("HMRC, UK trade with China alone, in sterling, each month as "
                "Meridian first stored it. HMRC's later revisions are not "
                "applied and their size has not been measured. A single UK "
                "month can be moved by one-off shipments (gold, aircraft, "
                "machinery).")
    return ""


_WITHHELD_ADVICE = "Take year-on-year rates from Eurostat's release."


def _withheld_short(f: Fact) -> str:
    """The reason in a clause, for a place that points to the full note."""
    if f.footing == "pending":
        return (f"Eurostat's current series does not yet include "
                f"{cf.fmt_month(f.period)}")
    return "Eurostat's current series has not been read"


def _withheld_reason(f: Fact) -> str:
    """Why a line shows the month's figure and nothing else, in a sentence
    a reporter can act on."""
    if f.footing == "pending":
        return (f"Eurostat's current series, as published on {f.as_of_words()}, "
                f"reaches {f.covers_to_words()} and does not yet include "
                f"{cf.fmt_month(f.period)}, so rates, records and running "
                "totals are held back until it does.")
    return ("Eurostat has revised earlier months since Meridian stored them ("
            + cf.EUROSTAT_DRIFT_MEASURED + "), and its current series has not "
            "been read, so rates, records and running totals are held back.")


def _line(key: str, label: str, sentences: list[str], facts: list[Fact | None],
          *, basis: str = "") -> dict | None:
    text = " ".join(s for s in sentences if s)
    if not text:
        return None
    fids: list[int] = []
    for f in facts:
        if f is not None and f.fid not in fids:
            fids.append(f.fid)
    return {"key": key, "label": label, "text": text, "basis": basis,
            "finding_ids": fids}


def _day_month_year(d: date) -> str:
    return f"{d.day} {_MONTHS[d.month - 1]} {d.year}"


# ---------------------------------------------------------------------------
# The next release: dates, thresholds, distortions
# ---------------------------------------------------------------------------


def expected_release(source: str, period: date) -> dict | None:
    """When `source`'s figures for `period` are due, and whether that date is
    the source's published calendar or our estimate."""
    got = release_calendar.expected_publish_date_detail(source, period)
    if got is None:
        return None
    when, official = got
    names = {"gacc": "GACC", "eurostat": "Eurostat", "hmrc": "HMRC"}
    return {
        "source": names.get(source, source),
        "date": when.isoformat(),
        "date_label": _day_month_year(when),
        "official": bool(official),
        "label": ("its published calendar" if official else
                  "our estimate from past years; its calendar for that date "
                  "is not yet entered"),
    }


def _next_block(f: Fact | None) -> dict:
    return (f.basis.get("next_release") or {}) if f is not None else {}


_RECORD_YEAR_KINDS = ("record_year", "record_year_remaining", "record_year_passed")


def _record_year_in_reach(f: Fact) -> bool:
    """Whether the line's running total is notable against its record year:
    already past it, at least 90% of it, or within what the same remaining
    months came to a year earlier (comparative_facts sets the flag). A
    record-year threshold for a line that is nowhere near its record is
    arithmetic nobody needs, and reads as a forecast."""
    rt = f.fact("running_total")
    return bool(rt and rt.get("notable"))


def select_thresholds(f: Fact) -> list[dict]:
    """The thresholds worth a reporter's attention for one line: the record
    year where it is in reach, the nearest threshold above and below the
    latest figure, the line that separates a rise from a fall, and a large
    base effect. For a combined January-February release every stored
    threshold is kept (there is no latest two-month figure to measure
    distance from)."""
    nxt = _next_block(f)
    ths = list(nxt.get("thresholds") or [])
    if not ths:
        return []
    if nxt.get("shape") == "jan_feb_combined":
        return [dict(t, finding_id=f.fid) for t in ths]
    latest = f.value
    chosen: list[dict] = []

    def take(t: dict | None) -> None:
        if t is not None and all(t is not c for c in chosen):
            chosen.append(t)

    if _record_year_in_reach(f):
        for t in ths:
            if t["kind"] in _RECORD_YEAR_KINDS:
                take(t)
    levels = [t for t in ths
              if t.get("value") is not None
              and t["kind"] not in _RECORD_YEAR_KINDS + ("base_effect",)]
    if latest is not None and levels:
        above = sorted((t for t in levels if t["value"] >= latest), key=lambda t: t["value"])
        below = sorted((t for t in levels if t["value"] < latest), key=lambda t: -t["value"])
        take(above[0] if above else None)
        take(below[0] if below else None)
    sign = next((t for t in ths if t["kind"] == "yoy_sign"), None)
    if sign is not None:
        # Last year's figure is often also the highest (or lowest) of its
        # calendar month, or the record itself. One line then says both,
        # instead of two lines carrying the same number.
        same = [t for t in chosen if t.get("value") == sign.get("value")
                and t["kind"] in ("same_month_high", "same_month_low",
                                  "record_high", "record_low")]
        if same:
            chosen = [t for t in chosen if all(t is not x for x in same)]
            sign = dict(sign)
            month = _MONTHS[date.fromisoformat(nxt["period"]).month - 1]
            extra = []
            for t in same:
                what = ("monthly figure" if t["kind"].startswith("record")
                        else month)
                holder = ((f.basis or {}).get("window") or {}).get("holder") or "data held"
                held = f"in {holder} since {_window_start_words(f)}"
                if t["kind"].endswith("high"):
                    extra.append(f"a rise would also be the highest {what} {held}")
                else:
                    extra.append(f"a fall would also be the lowest {what} {held}")
            sign["text"] = sign["text"] + ". " + _cap("; ".join(extra))
    take(sign)
    for t in ths:
        if t["kind"] == "base_effect" and abs(t.get("pct") or 0.0) >= BASE_EFFECT_NOTE:
            take(t)
    return [dict(t, finding_id=f.fid) for t in chosen]


def key_threshold(facts: dict[str, Fact], keys: tuple[str, ...]) -> dict | None:
    """The single threshold the opening lines carry: the record year where
    one is in reach, else the first selected threshold of the first line."""
    for key in keys:
        f = facts.get(key)
        if f is None:
            continue
        if not _record_year_in_reach(f):
            continue
        for t in (_next_block(f).get("thresholds") or []):
            if t["kind"] in _RECORD_YEAR_KINDS:
                return dict(t, finding_id=f.fid, subject=f.subject)
    for key in keys:
        f = facts.get(key)
        if f is None:
            continue
        sel = select_thresholds(f)
        if sel:
            return dict(sel[0], subject=f.subject)
    return None


def lunar_new_year_note(next_period: date, months: int) -> str | None:
    """The holiday's dates for the year of the next figures and the year
    before, when the next reference period sits next to it."""
    if months != 2 and next_period.month not in (1, 2, 3):
        return None
    this = release_calendar.lunar_new_year(next_period.year)
    last = release_calendar.lunar_new_year(next_period.year - 1)
    if this is None or last is None:
        return None
    dates = (f"Lunar New Year falls on {_day_month_year(this)}, against "
             f"{_day_month_year(last)} a year earlier.")
    if months == 2 or next_period.month in (1, 2):
        return (dates + " The holiday moves trade between January and "
                "February, so the two months are compared together; a single "
                "January or February is not like-for-like with a year earlier.")
    return (dates + " The date of the holiday moves the restart of "
            "shipments, so March's comparison with a year earlier is "
            "affected as well.")


def known_distortions(family: str, facts: dict[str, Fact], keys: tuple[str, ...]) -> list[str]:
    """What is already known to bend the next figures, before they exist."""
    lead = next((facts[k] for k in keys if k in facts), None)
    nxt = _next_block(lead)
    if not nxt:
        return []
    period = date.fromisoformat(nxt["period"])
    months = int(nxt.get("months") or 1)
    out: list[str] = []
    if family == "gacc":
        note = lunar_new_year_note(period, months)
        if note:
            out.append(note)
        if nxt.get("shape_note"):
            out.append(nxt["shape_note"])
        if months == 1 and period.month == 12:
            out.append(
                "December's release carries the first full-year totals. They "
                "are GACC's preliminary figures, and are compared here with "
                "earlier years' preliminary cumulative figures, like with like.")
    for key in keys:
        f = facts.get(key)
        if f is None or f.flow == "balance":
            continue
        for t in (_next_block(f).get("thresholds") or []):
            if t["kind"] == "base_effect" and abs(t.get("pct") or 0.0) >= BASE_EFFECT_NOTE:
                out.append(f"Base effect for {f.subject}: {t['text']}.")
    if family == "hmrc" or any(k.startswith("hmrc:") for k in keys if k in facts):
        out.append("A single UK month can be moved by one-off shipments (gold, "
                   "aircraft, machinery): check the commodity detail before "
                   "reading a monthly record as a trend.")
    out.append(_revision_note(family, lead, facts))
    return out


def _revision_note(family: str, lead: Fact | None,
                   facts: dict[str, Fact] | None = None) -> str:
    """What revisions do to the thresholds, for the footing the line is on."""
    if family == "gacc":
        return ("First print: GACC's preliminary figures are revised later, "
                "and Meridian compares each month as it was first published.")
    if family == "eurostat" and lead is not None and lead.footing == "current":
        note = ("Revisions: the thresholds are measured against Eurostat's "
                f"figures as published on {lead.as_of_words()}. Eurostat "
                "revises earlier months with each release, so a threshold can "
                "move before the next figures arrive, and the first figure "
                "for a month is provisional.")
        record = revision_record_words((facts or {}).get(_eu_key("import")),
                                       (facts or {}).get(_eu_key("export")))
        return note + (" " + record if record else "")
    if family == "hmrc":
        return ("First stored: HMRC revises earlier months, and each UK month "
                "is compared as Meridian first stored it. How far the stored "
                "months have drifted has not been measured.")
    return ("First figures are revised later, and each month is compared as "
            "Meridian first stored it.")


def build_preview(facts: dict[str, Fact], lines: tuple[tuple[str, str], ...],
                  *, family: str, expected: list[dict | None]) -> dict | None:
    """The release preview: when the next figures are due, the thresholds for
    each fixed line and the known distortions. None when no line has facts."""
    present = [(key, label) for key, label in lines if key in facts]
    if not present:
        return None
    lead = facts[present[0][0]]
    nxt = _next_block(lead)
    if not nxt:
        return None
    period = date.fromisoformat(nxt["period"])
    months = int(nxt.get("months") or 1)
    rows = []
    for key, label in present:
        f = facts[key]
        ths = select_thresholds(f)
        if not ths:
            continue
        latest = (f"{f.level.get('text')} in {_when(f.period, f.months)}"
                  if f.value is not None else "")
        rows.append({
            "key": key, "label": label, "latest": latest,
            "thresholds": [{"kind": t["kind"], "text": _cap(t["text"]),
                            "finding_id": t["finding_id"]} for t in ths],
            "finding_id": f.fid,
        })
    withheld = not lead.comparisons_ok
    if not rows and not withheld:
        return None
    block = {
        "period": period.isoformat(),
        "period_label": _when(period, months),
        "shape": nxt.get("shape") or "single",
        "expected": [e for e in expected if e],
        "lines": rows,
        "distortions": known_distortions(family, facts, tuple(k for k, _ in present)),
        "caution": ("Thresholds, not forecasts. Each says what the next figure "
                    "would have to be to set a record or change direction. "
                    "None says what is likely."),
    }
    if withheld:
        # A threshold is a comparison with earlier months. When those are
        # held back, the block keeps the date the next figures are due and
        # says why it lists nothing, instead of vanishing.
        block.update({
            "lines": [], "distortions": [], "caution": "",
            "note": ("No thresholds are listed for these lines: a threshold "
                     "is measured against earlier months, and "
                     f"{_withheld_short(lead)}."),
            "finding_ids": [lead.fid],
        })
    return block


def _due_words(e: dict) -> str:
    when = f"on {e['date_label']}" if e["official"] else f"about {e['date_label']}"
    return f"from {e['source']} {when} ({e['label']})"


def _next_line(facts: dict[str, Fact], keys: tuple[str, ...],
               due: list[tuple[str, dict | None]]) -> dict | None:
    """The fifth line. `due` pairs what is awaited ("Figures for November
    2026 are") with a source's expected release; sources awaiting the same
    thing share a sentence, and a source on a different month gets its own,
    so no date is ever attached to the wrong month."""
    groups: dict[str, list[dict]] = {}
    for what, e in due:
        if e:
            groups.setdefault(what, []).append(e)
    if not groups:
        return None
    sentences = [f"{what} due " + " and ".join(_due_words(e) for e in es) + "."
                 for what, es in groups.items()]
    kt = key_threshold(facts, keys)
    fids: list[Fact | None] = []
    if kt:
        sentences.append(f"To watch, for {kt['subject']}: {kt['text']}.")
        owner = next((f for f in facts.values() if f.fid == kt["finding_id"]), None)
        fids.append(owner)
    # The note under the line describes the line: where it names no
    # threshold (none is in reach, or comparisons are held back) it does not
    # say "a threshold".
    basis = ("A threshold, not a forecast. The full list is under Before the "
             "next release." if kt else
             "Dates only. Any thresholds are listed under Before the next release.")
    return _line("next", "Next", sentences, fids, basis=basis)


# ---------------------------------------------------------------------------
# The GACC page
# ---------------------------------------------------------------------------


def gacc_available(facts: dict[str, Fact]) -> bool:
    """The page leads with published figures only when the world export line
    has facts for the month; otherwise it keeps its previous form."""
    return "gacc:agg:world:export" in facts


def gacc_drivers(facts: dict[str, Fact], flow: str = "export") -> dict | None:
    """Who accounts for the change in China's exports (or imports) on a year
    earlier: a split over partners that do not overlap, in the currency GACC
    published, with the unnamed remainder shown as the rest of the world."""
    world = facts.get(f"gacc:agg:world:{flow}")
    if world is None:
        return None
    ccy = world.currency
    total = world.yoy
    if total.get("abs") is None or total.get("prior_value") is None:
        return None
    rows = []
    sum_now = sum_prior = 0.0
    left_out: list[str] = []
    for pk in GACC_DRIVER_CAST:
        f = facts.get(f"{pk}:{flow}")
        if f is None:
            continue
        if ccy not in (f.detail.get("bases") or {}):
            left_out.append(f.name)
            continue
        f = f if f.currency == ccy else Fact(f.fid, f.detail, ccy)
        y = f.yoy
        if y.get("abs") is None or y.get("prior_value") is None or f.months != world.months:
            left_out.append(f.name)
            continue
        sum_now += f.value
        sum_prior += y["prior_value"]
        pct, basis = f.rate()
        rows.append({
            "key": f.key, "name": f.name, "value": f.value,
            "prior_value": y["prior_value"], "abs": y["abs"],
            "pct": pct, "rate_basis": basis,
            "entrepot": bool(f.promotion.get("entrepot")),
            "finding_id": f.fid,
        })
    if not rows:
        return None
    rest_now = world.value - sum_now
    rest_prior = total["prior_value"] - sum_prior
    tolerance = abs(world.value) * 0.005
    if rest_now < -tolerance or rest_prior < -tolerance:
        # The cast adds up to more than the world total: for this data it
        # overlaps, so no split is shown rather than a wrong one.
        return {"ok": False, "flow": flow, "currency": ccy,
                "reason": ("The partner lines held add up to more than GACC's "
                           "world total for this month, so no split is shown.")}
    total_abs = total["abs"]
    for r in rows:
        r["share"] = (r["abs"] / total_abs) if total_abs else None
    rows.sort(key=lambda r: -r["abs"] if total_abs >= 0 else r["abs"])
    rest = {
        "name": "the rest of the world",
        "value": rest_now, "prior_value": rest_prior,
        "abs": rest_now - rest_prior,
        "share": ((rest_now - rest_prior) / total_abs) if total_abs else None,
        "pct": ((rest_now - rest_prior) / rest_prior) if rest_prior > 0 else None,
        "left_out": left_out,
    }
    wpct, wbasis = world.rate()
    total_row = {"value": world.value, "prior_value": total["prior_value"],
                 "abs": total_abs, "pct": total.get("pct"),
                 "shown_pct": wpct, "rate_basis": wbasis,
                 "share": 1.0 if total_abs else None,
                 "finding_id": world.fid}
    # Display strings are made here, not in the renderer, which also runs
    # against a report.json round trip with no formatters in scope.
    for r in rows + [rest, total_row]:
        shown = r.get("shown_pct", r.get("pct"))
        r["value_display"] = cf.fmt_money(r["value"], ccy)
        r["prior_display"] = cf.fmt_money(r["prior_value"], ccy)
        r["abs_display"] = (("+" if r["abs"] >= 0 else "−")
                            + cf.fmt_money(abs(r["abs"]), ccy))
        r["share_display"] = (f"{r['share'] * 100:+.1f}%"
                              if r.get("share") is not None else None)
        r["pct_display"] = signed_pct(shown) if shown is not None else None
    return {
        "ok": True, "flow": flow, "currency": ccy,
        "currency_words": _CCY_WORDS.get(ccy, ccy),
        "period": world.period.isoformat(), "months": world.months,
        "period_label": _when(world.period, world.months),
        "total": total_row,
        "rows": rows, "rest": rest,
        "note": ("Partners that do not overlap: the EU and ASEAN are counted "
                 "as blocs, not through their members. The rest of the world "
                 "is GACC's total minus the partners listed, and includes "
                 "everything GACC does not name, such as the Middle East."),
    }


def drivers_sentence(drivers: dict | None, world: Fact | None) -> str:
    """The split in a sentence: the three partners that account for most of
    the change, the largest move against it, the unnamed remainder where it
    is the largest part, and any entrepot on its own, so that routing never
    leads the list."""
    if not drivers or not drivers.get("ok") or world is None:
        return ""
    ccy = drivers["currency"]
    total = drivers["total"]["abs"]
    if not total:
        return ""
    noun = "exports" if drivers["flow"] == "export" else "imports"
    prep = "to" if drivers["flow"] == "export" else "from"
    rose = total > 0
    same = [r for r in drivers["rows"] if (r["abs"] > 0) == rose and r["abs"] != 0]
    against = [r for r in drivers["rows"] if (r["abs"] > 0) != rose and r["abs"] != 0]
    named = [r for r in same if not r["entrepot"]][:DRIVERS_IN_SENTENCE]
    if not named:
        return ""

    def share(r: dict) -> str:
        return f" ({abs(r['share']) * 100:.0f}%)" if r.get("share") is not None else ""

    bits = []
    for i, r in enumerate(named):
        verb = "accounts for " if i == 0 else "for "
        bits.append(f"{r['name']} {verb}{cf.fmt_money(r['abs'], ccy)}{share(r)}")
    if len(bits) == 1:
        listed = bits[0]
    else:
        listed = ", ".join(bits[:-1]) + " and " + bits[-1]
    s = (f"Of the {cf.fmt_money(total, ccy)} {'rise' if rose else 'fall'} in "
         f"China's {noun} on a year earlier, {listed}")
    # Counter-evidence, always stated: the largest move the other way when
    # it is material, else how few partners moved the other way.
    n_all = len([r for r in drivers["rows"] if r["abs"] != 0])
    other = "fell" if rose else "rose"
    if against:
        worst = max(against, key=lambda r: abs(r["abs"]))
        worst_money = cf.fmt_money(abs(worst["abs"]), ccy)
        if abs(worst["abs"]) >= DRIVERS_AGAINST_MIN_SHARE * abs(total):
            s += f"; {noun} {prep} {worst['name']} {other} by {worst_money}"
        elif len(against) == 1:
            s += (f"; {noun} {other} {prep} only one of the {n_all} partners in "
                  f"the split, {worst['name']}, by {worst_money}")
        else:
            s += (f"; {noun} {other} {prep} {len(against)} of the {n_all} partners "
                  f"in the split, none by more than {worst_money}")
    elif n_all > len(named):
        s += f"; {noun} {'rose' if rose else 'fell'} {prep} all {n_all} partners in the split"
    s += "."
    rest = drivers.get("rest") or {}
    if (rest.get("share") is not None and named[0].get("share") is not None
            and rest["share"] > named[0]["share"]):
        # The largest part of the change is in partners GACC does not name:
        # say so rather than let the named partners read as the whole story.
        s += (f" The largest part, {cf.fmt_money(abs(rest['abs']), ccy)} "
              f"({abs(rest['share']) * 100:.0f}%), is in the rest of the world, "
              "which GACC's table does not break out.")
    # An entrepot that would have made the list on size is reported apart:
    # most goods sent there move on, so its line is routing, not demand.
    floor = abs(named[-1]["abs"])
    for r in same:
        if r["entrepot"] and abs(r["abs"]) >= floor:
            s += (f" {_cap(r['name'])}, an entrepôt, accounts for a further "
                  f"{cf.fmt_money(r['abs'], ccy)}{share(r)}; most goods sent "
                  "there move on, so read that line as routing.")
    return s


def gacc_brief(facts: dict[str, Fact], *, period: date,
               eur_rates: dict[str, float] | None = None,
               drivers: dict | None = None) -> dict | None:
    """The GACC release in five lines. None when the world export line has
    no facts (the page then keeps its previous form)."""
    if not gacc_available(facts):
        return None
    eur_rates = eur_rates or {}
    wx, wm, wb = (facts.get(f"gacc:agg:world:{fl}") for fl in ("export", "import", "balance"))
    ex, eb = facts.get("gacc:agg:eu_bloc:export"), facts.get("gacc:agg:eu_bloc:balance")
    ukx = facts.get("gacc:iso:GB:export")
    usx = facts.get("gacc:iso:US:export")
    lines: list[dict] = []

    # 1. Total
    sentences = [flow_sentence(wx)]
    if wm is not None:
        sentences.append(flow_sentence(wm, subject="imports", when=False, core=True))
    for f, word in ((wx, "Exports"), (wm, "Imports")):
        jf = (f.basis.get("jan_feb") if f is not None else None)
        # Where February has a rate of its own, the two months together are
        # still the comparison that survives the moving Lunar New Year, so
        # they get a sentence. Where it has none, the figure's own sentence
        # already carries the two-month comparison in brackets.
        if jf and jf.get("pct") is not None and not combined_year_earlier(f):
            sentences.append(
                f"{word} for January and February together were "
                f"{cf.fmt_money(jf['value'], f.currency)}, {_updown(jf['pct'])} "
                "on a year earlier.")
    ln = _line("total", "Total", sentences, [wx, wm],
               basis=_basis_note([wx, wm], family="gacc"))
    if ln:
        lines.append(ln)

    # 2. Balance
    if wb is not None:
        ln = _line("balance", "Balance",
                   [balance_sentence(wb), running_total_sentence(wb)], [wb],
                   basis=_basis_note([wb], family="gacc"))
        if ln:
            lines.append(ln)

    # 3. Europe
    sentences, used = [], []
    if ex is not None:
        eur = eur_rates.get(ex.key)
        if eur is None:
            eur = ((ex.detail.get("eur") or {}).get("via_cny") or {}).get("yoy_pct")
        # The euro rate sits beside the dollar rate it restates, never after
        # a later sentence (the running total), where "that" would be read
        # as the total. A line with no monthly rate of its own already
        # carries a bracket, so the euro rate is left to the cards there.
        aside = ""
        if eur is not None and ex.rate()[0] is not None:
            aside = f"{_updown(eur)} in euros, by our conversion"
        sentences.append(flow_sentence(ex, when=False, core=True, aside=aside))
        used.append(ex)
    if eb is not None:
        sentences.append(balance_sentence(eb, when=False, previous=False, core=True))
        used.append(eb)
    if ukx is not None:
        sentences.append(flow_sentence(ukx, when=False, previous=False, core=True))
        used.append(ukx)
    ln = _line("europe", "Europe", sentences, used,
               basis=_basis_note(used, family="gacc"))
    if ln:
        lines.append(ln)

    # 4. Drivers
    sentences, used = [], []
    ds = drivers_sentence(drivers, wx)
    if ds:
        sentences.append(ds)
        used.append(wx)
    if usx is not None:
        be = base_effect_sentence(usx)
        if be:
            pct, _basis = usx.rate()
            lead = (f"Exports to the US were {_updown(pct)} on a year earlier."
                    if pct is not None else "")
            sentences.append(f"{lead} {be}".strip())
            used.append(usx)
    ln = _line("drivers", "Drivers", sentences, used,
               basis=("Partners that do not overlap, in the currency GACC "
                      "published. The full split is under What stands out."))
    if ln:
        lines.append(ln)

    # 5. Next
    nxt = _next_block(wx)
    if nxt:
        nperiod = date.fromisoformat(nxt["period"])
        nmonths = int(nxt.get("months") or 1)
        what = f"Figures for {_when(nperiod, nmonths)}"
        if nmonths == 1 and nperiod.month == 12:
            what += " and the full year"
        ln = _next_line(
            facts, ("gacc:agg:world:balance", "gacc:agg:world:export"),
            [(what + " are", expected_release("gacc", nperiod))])
        if ln:
            lny = lunar_new_year_note(nperiod, nmonths)
            if lny:
                ln["text"] += " " + lny
            lines.append(ln)

    if not lines:
        return None
    wording = _gacc_wording(ex, wx)
    caution = ("One month is not a trend. Each line carries the comparison "
               "that places the month; the slower 12-month figures are in the "
               "sections below.")
    shown = [lf for lf in (f.lead_fact() for f in (wx, wm, wb, ex, eb, ukx)
                           if f is not None) if lf]
    combined = combined_months_note(shown)
    if combined:
        caution += " " + combined
    lny_now = lunar_new_year_note(period, wx.months)
    if lny_now:
        caution += " " + lny_now
    return {
        "title": f"{_cap(_when(period, wx.months))} in five lines",
        "kicker": ("China's customs figures as GACC published them. Computed "
                   "lines with no model in the path; each cites the findings "
                   "behind it."),
        "lines": lines,
        "wording": wording,
        "caution": caution,
    }


def _window_start_words(f: Fact) -> str:
    start = (f.basis.get("window") or {}).get("start")
    return cf.fmt_month(date.fromisoformat(start)) if start else "the start of the data held"


def _gacc_wording(ex: Fact | None, wx: Fact) -> list[dict]:
    """Paired examples for the two traps these lines create: the mirror
    direction, and a record claimed from a short window."""
    pairs = []
    if ex is not None:
        pct, _b = ex.rate()
        if pct is not None:
            ccy = _CCY_ADJ.get(ex.currency, ex.currency)
            pairs.append({
                "say": (f"China's customs data show exports to the EU "
                        f"{_updown(pct)} in {ccy} terms."),
                "not": f"EU imports from China {'rose' if pct > 0 else 'fell'} {_pct(pct)}.",
                "why": ("Eurostat measures the EU's imports, on a different "
                        "valuation and timing, and publishes about five weeks "
                        "later. The two never match."),
            })
    pairs.append({
        "say": (f"The highest since {_window_start_words(wx)}, the start of "
                "the data Meridian holds."),
        "not": "A record.",
        "why": ("\"In data held\" is not \"on record\". Meridian's GACC series "
                "starts in January 2019 (March 2020 for the EU, whose earlier "
                "figures include the UK). Check a longer series before "
                "writing \"record\"."),
    })
    return pairs


def gacc_fixed(facts: dict[str, Fact]) -> list[dict]:
    """The world, EU, UK and US lines, whatever they did this month: the
    month's exports, imports and balance, and every notable fact about each."""
    out = []
    for place, label, pk in GACC_FIXED_PLACES:
        cells: dict[str, dict | None] = {}
        notes: list[dict] = []
        for flow in ("export", "import", "balance"):
            f = facts.get(f"{pk}:{flow}")
            if f is None or f.value is None:
                cells[flow] = None
                continue
            pct, basis = f.rate()
            cells[flow] = {
                "value": (f.level.get("text") if flow == "balance"
                          else cf.fmt_money(f.value, f.currency)),
                "rate": signed_pct(pct) if pct is not None else None,
                "rate_value": pct,
                "rate_basis": basis,
                # GACC prints this rate and it is not held: the table's note
                # must not say that GACC prints none.
                "rate_not_held": headline_rate_not_held(f),
                "currency": f.currency,
                "finding_id": f.fid,
            }
            for fact in f.notable():
                notes.append({"flow": flow, "kind": fact["kind"],
                              "text": short_text(fact),
                              "rarity_months": fact.get("rarity_months", 0),
                              "not_comparable": fact.get("not_comparable") or [],
                              "missing_months": fact.get("missing_months") or [],
                              "finding_id": f.fid})
        if not any(cells.values()):
            continue
        order = {k: i for i, k in enumerate(cf.FACT_PRIORITY)}
        flow_order = {"balance": 0, "export": 1, "import": 2}
        notes.sort(key=lambda n: (order.get(n["kind"], 99), -n["rarity_months"],
                                  flow_order.get(n["flow"], 9)))
        out.append({
            "place": place, "label": label, "cells": cells,
            "notes": notes[:FIXED_NOTES_CAP],
            "notes_total": len(notes),
        })
    return out


def _fact_direction(fact: dict) -> int:
    """+1 for a high, a fastest rate or a run of rises; -1 for a low, a
    steepest fall or a run of falls; 0 where the fact has no direction."""
    d = fact.get("direction")
    if d in ("high", "rise"):
        return 1
    if d in ("low", "fall"):
        return -1
    return 0


def gacc_unusual(facts: dict[str, Fact]) -> dict:
    """Partner lines, outside the fixed places, that did something rare this
    month, rarest first. States its own null result, how the qualifying
    lines split by direction, and keeps the last place for the rarest line
    that moved against the others when the list would otherwise point one
    way only: in a boom month most partners set highs, and the exception is
    the lead a ranking by rarity alone would bury."""
    cands = []
    for f in facts.values():
        if f.family != "gacc" or not cf.qualifies_as_unusual(f.detail):
            continue
        uf = cf.unusual_facts(f.basis)
        if not uf:
            continue
        contribution = ((f.promotion.get("contribution") or {}).get("eur")) or 0.0
        cands.append((f, uf, contribution))
    cands.sort(key=lambda t: (-t[1][0].get("rarity_months", 0), -abs(t[2]), t[0].key))

    shown = cands[:UNUSUAL_CAP]
    against_key = None
    if len(cands) > UNUSUAL_CAP:
        directions = {_fact_direction(uf[0]) for _f, uf, _c in shown}
        if len(directions) == 1 and 0 not in directions:
            (way,) = directions
            other = next((c for c in cands[UNUSUAL_CAP:]
                          if _fact_direction(c[1][0]) == -way), None)
            if other is not None:
                shown = shown[:-1] + [other]
                against_key = other[0].key
    shown_keys = {f.key for f, _uf, _c in shown}

    def row(f: Fact, uf: list[dict]) -> dict:
        pct, basis = f.rate()
        return {
            "key": f.key, "subject": f.subject, "name": f.name, "flow": f.flow,
            "value": cf.fmt_money(f.value, f.currency),
            "rate": signed_pct(pct) if pct is not None else None,
            "rate_value": pct, "rate_basis": basis,
            "text": short_text(uf[0]),
            "more": [short_text(u) for u in uf[1:]],
            "rarity_months": uf[0].get("rarity_months", 0),
            "direction": _fact_direction(uf[0]),
            "against_the_others": f.key == against_key,
            "not_comparable": sorted({p for u in uf for p in (u.get("not_comparable") or [])}),
            "missing_months": sorted({m for u in uf for m in (u.get("missing_months") or [])}),
            "currency": f.currency,
            "finding_id": f.fid,
        }

    rows = [row(f, uf) for f, uf, _c in shown]
    rest_all = [row(f, uf) for f, uf, _c in cands if f.key not in shown_keys]
    rest = rest_all[:UNUSUAL_REST_CAP]
    ups = sum(1 for _f, uf, _c in cands if _fact_direction(uf[0]) > 0)
    downs = sum(1 for _f, uf, _c in cands if _fact_direction(uf[0]) < 0)
    split = ""
    if len(cands) > 1:
        # Every fact that qualifies has a direction: a high or low in value
        # or in growth rate, or the first move one way after a run the other.
        up_words = ("a high in value or growth rate, or a first rise after a "
                    "long run of falls")
        down_words = ("a low in value or growth rate, or a first fall after a "
                      "long run of rises")
        n = len(cands)
        if ups and downs:
            split = (f"Of the {n} lines that qualified, {ups} "
                     f"{'points' if ups == 1 else 'point'} up ({up_words}) and "
                     f"{downs} {'points' if downs == 1 else 'point'} down "
                     f"({down_words}).")
        elif ups:
            split = (f"All {n} lines that qualified point up ({up_words}). "
                     "None points down.")
        elif downs:
            split = (f"All {n} lines that qualified point down ({down_words}). "
                     "None points up.")
    floor = cf.fmt_money(cf.VALUE_FLOOR_EUR_12M, "EUR", trim=True)
    rule = (f"Lines for partners with at least {floor} of trade with China in "
            f"12 months (exports plus imports, so a small flow can appear for "
            f"a large partner), whose month or growth rate is the highest or lowest for at "
            f"least {cf.NOTABLE_SPAN_MONTHS} months, or which broke a run of "
            f"at least {cf.NOTABLE_BREAK_AFTER}. Rarest first; where the "
            "rarity is equal, the larger change in money first.")
    if against_key:
        rule += (" The last place is kept for the rarest line that moved "
                 "against the others.")
    return {
        "rows": rows, "qualified": len(cands), "shown": len(rows),
        "rest": rest, "rest_unlisted": len(rest_all) - len(rest),
        "split": split,
        "rule": rule,
        "null": (None if cands else
                 "No partner line above the value floor set a two-year high or "
                 "low or broke a long run this month."),
    }


def gacc_since_last(facts: dict[str, Fact]) -> dict | None:
    """How each line's year-on-year rate moved against the previous month's:
    the world, EU, UK and US lines always, then the swings worth the most
    money. One rate basis per row; the two months of a row never mix bases."""
    world = facts.get("gacc:agg:world:export")
    if world is None:
        return None
    yp = world.changes.get("yoy_previous")
    if not yp:
        return {"prev_period": None, "rows": []}
    fixed_keys = [f"{pk}:{flow}" for _p, _l, pk in GACC_FIXED_PLACES
                  for flow in ("export", "import")]

    def row(f: Fact, fixed: bool) -> dict | None:
        if f.flow == "balance":
            return None
        pct, basis = f.rate()
        prev = f.previous_rate(basis)
        if prev is None and basis == "printed" and f.yoy.get("pct") is not None:
            # GACC's printed rate is held for this month but not for the one
            # before (its headline page for that month is not parsed). The
            # row then uses the computed pair, so it is still one basis and
            # a fixed row does not vanish.
            pct, basis = float(f.yoy["pct"]), "computed"
            prev = f.previous_rate(basis)
        if pct is None or prev is None:
            return None
        prior_value = f.yoy.get("prior_value")
        delta = pct - prev[0]
        return {
            "label": f.name, "flow": f.flow,
            "basis": f"single-month, {_CCY_WORDS.get(f.currency, f.currency)}",
            "prev_yoy": prev[0], "cur_yoy": pct, "delta": delta,
            "money": (delta * prior_value) if prior_value is not None else None,
            "currency": f.currency, "fixed": fixed,
            "rate_basis": basis, "finding_id": f.fid,
        }

    rows = []
    for key in fixed_keys:
        f = facts.get(key)
        r = row(f, True) if f is not None else None
        if r:
            rows.append(r)
    others = []
    for f in facts.values():
        if f.family != "gacc" or f.key in fixed_keys:
            continue
        promo = f.promotion
        if promo.get("fixed_place") or promo.get("entrepot") or not promo.get("floor_met"):
            continue
        if f.entity.get("aggregate_kind") in cf.OVERLAPPING_AGGREGATES:
            continue
        r = row(f, False)
        if r and r["money"] is not None:
            others.append(r)
    others.sort(key=lambda r: -abs(r["money"]))
    rows += others[:SINCE_LAST_OTHERS]
    for r in rows:
        r["money_display"] = (
            ("+" if r["money"] >= 0 else "−") + cf.fmt_money(r["money"], r["currency"])
            if r.get("money") is not None else None)
    prev_months = int(yp.get("months") or 1)
    prev = date.fromisoformat(str(yp["period"])[:10])
    return {
        "prev_period": yp["period"],
        "prev_months": prev_months,
        # The release the rates are compared with, named as sentence copy.
        "prev_label": (f"January and February {prev.year}" if prev_months == 2
                       else cf.fmt_month(prev)),
        "rows": rows,
        "ranked": True,
        "basis_note": (
            "Year-on-year rates in the currency GACC published. World rows use "
            "GACC's printed rates where held; partner rows are computed from "
            "its table as first published, because GACC prints no monthly rate "
            "by partner. After the world, EU, UK and US rows, swings are "
            "ranked by the money they represent (the change in rate times the "
            "month's value a year earlier), not by percentage points."),
    }


def gacc_card_face(f: Fact) -> dict:
    """The parts of a published-figure-first card for one line."""
    pct, basis = f.rate()
    cum = f.changes.get("cumulative") or {}
    cum_pct = cum.get("printed_pct") if cum.get("printed_pct") is not None else cum.get("pct")
    period = f.period
    span = None
    if cum_pct is not None and period is not None and f.months == 1 and period.month > 1:
        span = f"Jan–{_MONTHS[period.month - 1][:3]}"
    return {
        "value": cf.fmt_money(f.value, f.currency),
        "currency": f.currency,
        "currency_words": _CCY_WORDS.get(f.currency, f.currency),
        "pct": pct,
        "pct_display": signed_pct(pct) if pct is not None else None,
        "rate_basis": basis,
        "rate_label": (rate_basis_words(f, basis) if pct is not None else None),
        "cumulative_pct": cum_pct if span else None,
        "cumulative_span": span,
        "cumulative_printed": bool(span and cum.get("printed_pct") is not None),
        "finding_id": f.fid,
    }


def gacc_conversion_note(world: Fact, *, eur_pct: float | None) -> dict:
    """What the cards lead with, and the same month's world export growth on
    every basis a reporter may meet, with the conversion path stated.

    Always returns a dict with `cards_basis: "published"`, so the page never
    falls back to "all percentages are in euros" above dollar-first cards.
    The three-way comparison is included only when dollars, yuan and euros
    are all available (`complete`); a partial comparison misleads more than
    none, so otherwise the note says only what the cards show."""
    bases = world.detail.get("bases") or {}
    usd, cny = bases.get("USD"), bases.get("CNY")
    note: dict[str, Any] = {
        "cards_basis": "published",
        "card_currency": world.currency,
        "card_currency_words": _CCY_WORDS.get(world.currency, world.currency),
        "month_label": _when(world.period, world.months),
        "complete": False,
    }
    if not usd or not cny:
        return note
    uy = (usd.get("changes") or {}).get("yoy") or {}
    cy = (cny.get("changes") or {}).get("yoy") or {}
    eur = world.detail.get("eur") or {}
    via_cny = (eur.get("via_cny") or {}).get("yoy_pct")
    via_usd = (eur.get("via_usd") or {}).get("yoy_pct")
    shown_eur = eur_pct if eur_pct is not None else via_cny
    usd_shown = uy.get("printed_pct") if uy.get("printed_pct") is not None else uy.get("pct")
    cny_shown = cy.get("printed_pct") if cy.get("printed_pct") is not None else cy.get("pct")
    if usd_shown is None or cny_shown is None or shown_eur is None:
        return note
    usd_printed = uy.get("printed_pct") is not None
    computed = uy.get("pct")
    note.update({
        "complete": True,
        "usd_pct": usd_shown, "cny_pct": cny_shown, "eur_pct": shown_eur,
        "usd_display": signed_pct(usd_shown),
        "usd_printed": usd_printed,
        # Shown beside the printed rate only when the two differ at the
        # precision printed: the figure a reporter gets by doing the sum.
        "usd_computed_display": (
            signed_pct(computed)
            if usd_printed and computed is not None
            and signed_pct(computed) != signed_pct(usd_shown) else None),
        "cny_display": signed_pct(cny_shown),
        "cny_printed": cy.get("printed_pct") is not None,
        "eur_display": signed_pct(shown_eur),
        "eur_via_usd_display": (
            signed_pct(via_usd)
            if via_usd is not None and signed_pct(via_usd) != signed_pct(shown_eur)
            else None),
    })
    return note


GACC_PREVIEW_LINES: tuple[tuple[str, str], ...] = (
    ("gacc:agg:world:export", "China's exports"),
    ("gacc:agg:world:import", "China's imports"),
    ("gacc:agg:world:balance", "China's trade balance"),
    ("gacc:agg:eu_bloc:export", "Exports to the EU"),
    ("gacc:agg:eu_bloc:balance", "Balance with the EU"),
    ("gacc:iso:GB:export", "Exports to the UK"),
    ("gacc:iso:US:export", "Exports to the US"),
)


def gacc_preview(facts: dict[str, Fact]) -> dict | None:
    lead = facts.get("gacc:agg:world:export")
    nxt = _next_block(lead)
    if not nxt:
        return None
    return build_preview(
        facts, GACC_PREVIEW_LINES, family="gacc",
        expected=[expected_release("gacc", date.fromisoformat(nxt["period"]))])


def cited_ids(*blocks: Any) -> set[int]:
    """Every finding id cited by the blocks a page was given, so their
    provenance drawers are baked into the snapshot."""
    ids: set[int] = set()

    def walk(obj: Any) -> None:
        if isinstance(obj, dict):
            for k, v in obj.items():
                if k == "finding_id" and isinstance(v, int):
                    ids.add(v)
                elif k == "finding_ids" and isinstance(v, list):
                    ids.update(i for i in v if isinstance(i, int))
                else:
                    walk(v)
        elif isinstance(obj, (list, tuple)):
            for v in obj:
                walk(v)

    for b in blocks:
        walk(b)
    return ids


# ---------------------------------------------------------------------------
# The Full briefing (Eurostat and HMRC)
# ---------------------------------------------------------------------------


def _eu_key(flow: str) -> str:
    return f"eurostat:eu27:{EUROPE_SCOPE}:{flow}"


def _uk_key(flow: str) -> str:
    return f"hmrc:uk:{EUROPE_SCOPE}:{flow}"


def europe_available(eu: dict[str, Fact]) -> bool:
    return _eu_key("import") in eu and _eu_key("balance") in eu


def _per_day(value: float, period: date, months: int = 1) -> float:
    days = calendar.monthrange(period.year, period.month)[1]
    if months == 2:
        days += calendar.monthrange(period.year, 1)[1]
    return value / days


def europe_group_drivers(cur, *, limit: int = 3) -> dict | None:
    """The watched product groups whose 12-month value changed most in euros,
    for EU-27 imports from and exports to China. Reads the live hs_group_yoy
    findings at the family's latest anchor; held-back groups are left out."""
    import db

    cur.execute(
        """
        SELECT MAX((detail->'windows'->>'current_end')::date)
          FROM findings
         WHERE subkind IN ('hs_group_yoy', 'hs_group_yoy_export')
           AND superseded_at IS NULL
        """
    )
    row = cur.fetchone()
    anchor = row[0] if row else None
    if anchor is None:
        return None
    cur.execute(
        """
        SELECT id, subkind,
               detail->'group'->>'name'                         AS group_name,
               (detail->'totals'->>'current_12mo_eur')::numeric AS current_eur,
               (detail->'totals'->>'prior_12mo_eur')::numeric   AS prior_eur
          FROM findings
         WHERE subkind IN ('hs_group_yoy', 'hs_group_yoy_export')
           AND superseded_at IS NULL
           AND (detail->'windows'->>'current_end')::date = %s
           AND detail->'totals'->>'current_12mo_eur' IS NOT NULL
           AND detail->'totals'->>'prior_12mo_eur' IS NOT NULL
        """,
        (anchor,),
    )
    held = db.held_group_names(cur)
    names = db.group_display_names(cur)
    by_flow: dict[str, list[dict]] = {"import": [], "export": []}
    for fid, subkind, group, current, prior in cur.fetchall():
        if group in held or current is None or prior is None:
            continue
        flow = "export" if subkind.endswith("_export") else "import"
        by_flow[flow].append({
            "group": names.get(group, group), "finding_id": fid,
            "current": float(current), "prior": float(prior),
            "abs": float(current) - float(prior),
        })
    for flow in by_flow:
        by_flow[flow].sort(key=lambda r: -abs(r["abs"]))
        by_flow[flow] = by_flow[flow][:limit]
    if not by_flow["import"] and not by_flow["export"]:
        return None
    return {"anchor": anchor.isoformat(), "import": by_flow["import"],
            "export": by_flow["export"]}


def _group_words(rows: list[dict]) -> str:
    bits = []
    for r in rows:
        sign = "+" if r["abs"] >= 0 else "−"
        bits.append(f"{r['group']} ({sign}{cf.fmt_money(r['abs'], 'EUR')}, to "
                    f"{cf.fmt_money(r['current'], 'EUR')})")
    if len(bits) <= 1:
        return "".join(bits)
    return ", ".join(bits[:-1]) + " and " + bits[-1]


def europe_brief(eu: dict[str, Fact], uk: dict[str, Fact], *,
                 groups: dict | None = None,
                 uk_latest: dict[str, Fact] | None = None) -> dict | None:
    """The Eurostat and HMRC month in five lines, for China alone. None when
    the EU-27 lines have no facts (the tab then keeps its previous form).

    `eu` and `uk` are the facts for the briefing's own month (the tab is
    single-period). `uk_latest` is HMRC's facts at its own latest month,
    used only to say when HMRC's next figures are due: HMRC and Eurostat do
    not always publish the same month in the same week."""
    if not europe_available(eu):
        return None
    ei, ee, eb = eu.get(_eu_key("import")), eu.get(_eu_key("export")), eu.get(_eu_key("balance"))
    ui, ue, ub = uk.get(_uk_key("import")), uk.get(_uk_key("export")), uk.get(_uk_key("balance"))
    lines: list[dict] = []

    # 1. Total
    sentences = [flow_sentence(ei)]
    if ee is not None:
        sentences.append(flow_sentence(ee, subject="exports to China", when=False, core=True))
    r_imp = rolling_sentence(ei, subject="imports")
    if r_imp:
        r_exp = (ee.changes.get("rolling_12m") if ee is not None else None) or {}
        if r_exp.get("value") is not None:
            tail = f", and exports {cf.fmt_money(r_exp['value'], ee.currency)}"
            if r_exp.get("pct") is not None:
                tail += f", {_updown(r_exp['pct'])}"
            r_imp = r_imp[:-1] + tail + "."
        sentences.append(r_imp)
    ln = _line("total", "Total", sentences, [ei, ee],
               basis=_basis_note([ei], family="eurostat"))
    if ln:
        lines.append(ln)

    # 2. Balance
    if eb is not None and eb.value is not None:
        s = balance_sentence(eb)
        per_day = _per_day(eb.value, eb.period, eb.months)
        marker = f" in {_when(eb.period, eb.months)}"
        if marker in s:
            s = s.replace(marker, f"{marker}, or {cf.fmt_money(per_day, eb.currency)} a day", 1)
        sentences = [s, running_total_sentence(eb)]
        roll = eb.changes.get("rolling_12m") or {}
        if roll.get("value") is not None:
            end = date.fromisoformat(roll["end"])
            start = date.fromisoformat(roll["start"])
            days = (date(end.year + (end.month // 12), end.month % 12 + 1, 1) - start).days
            sentences.append(
                f"Over the 12 months to {cf.fmt_month(end)} it was "
                f"{cf.fmt_money(roll['value'], eb.currency)}, or "
                f"{cf.fmt_money(roll['value'] / days, eb.currency)} a day.")
        ln = _line("balance", "Balance", sentences, [eb],
                   basis=_basis_note([eb], family="eurostat"))
        if ln:
            lines.append(ln)

    # 3. UK
    sentences, used = [], []
    if ui is not None:
        sentences.append(flow_sentence(ui))
        used.append(ui)
    if ue is not None:
        sentences.append(flow_sentence(ue, subject="exports to China", when=False,
                                       previous=False, core=True))
        used.append(ue)
    if ub is not None and ub.value is not None:
        sentences.append(balance_sentence(ub, when=False, previous=False, core=True))
        used.append(ub)
    ln = _line("uk", "UK", sentences, used, basis=_basis_note(used, family="hmrc"))
    if ln:
        lines.append(ln)

    # 4. Drivers (watched product groups, 12 months)
    if groups and (groups.get("import") or groups.get("export")):
        end = cf.fmt_month(date.fromisoformat(groups["anchor"]))
        sentences = []
        if groups.get("import"):
            sentences.append(
                f"Among the product groups Meridian watches, the largest "
                f"changes in EU-27 imports over the 12 months to {end} were "
                f"{_group_words(groups['import'])}.")
        if groups.get("export"):
            sentences.append(
                f"In EU-27 exports to China: {_group_words(groups['export'])}.")
        fids = [r["finding_id"] for r in (groups.get("import") or []) + (groups.get("export") or [])]
        lines.append({
            "key": "drivers", "label": "Drivers", "text": " ".join(sentences),
            "basis": ("12-month totals against the 12 months before, with Hong "
                      "Kong and Macao, each month as Meridian first stored it "
                      "(Eurostat's later revisions are not applied, and their "
                      "size for product groups has not been measured). Watched "
                      "groups overlap and do not cover all trade, so these do "
                      "not add up to the total change."),
            "finding_ids": fids,
        })

    # 5. Next
    due: list[tuple[str, dict | None]] = []
    nxt_eu = _next_block(ei)
    if nxt_eu:
        p = date.fromisoformat(nxt_eu["period"])
        due.append((f"Figures for {cf.fmt_month(p)} are", expected_release("eurostat", p)))
    ui_latest = (uk_latest or {}).get(_uk_key("import")) or ui
    nxt_uk = _next_block(ui_latest)
    if nxt_uk:
        p = date.fromisoformat(nxt_uk["period"])
        due.append((f"Figures for {cf.fmt_month(p)} are", expected_release("hmrc", p)))
    if nxt_eu:
        merged = dict(eu)
        merged.update(uk)
        ln = _next_line(merged, (_eu_key("balance"), _eu_key("import")), due)
        if ln:
            lines.append(ln)

    if not lines:
        return None
    tail = (" The cards below give the slower 12-month figures, which include "
            "Hong Kong and Macao. Computed lines with no model in the path.")
    notes: list[dict] = []
    if ei.footing == "current":
        kicker = ("The single month first, for China alone. EU-27 figures are "
                  f"Eurostat's as published on {ei.as_of_words()}, with earlier "
                  "months as revised; UK figures are HMRC's as Meridian first "
                  "stored them." + tail)
        caution = ("One month is not a trend. Each line carries the comparison "
                   "that places the month.")
        for note in (_first_figure_note(ei, ee), _cards_note(eu)):
            if note:
                notes.append(note)
    elif not ei.comparisons_ok:
        kicker = ("The single month first, for China alone: the EU-27 month as "
                  "Eurostat first published it, and the UK month as Meridian "
                  "first stored it." + tail)
        caution = ("One month is not a trend. The EU-27 lines give the month's "
                   "figures only, for the reason stated under them.")
        notes.append({
            "key": "comparisons_withheld",
            "label": "Comparisons held back",
            "text": _withheld_reason(ei) + " " + _WITHHELD_ADVICE,
            "finding_ids": [ei.fid],
        })
    else:
        kicker = ("The single month first, for China alone, from Eurostat "
                  "and HMRC as Meridian first stored each month." + tail)
        caution = ("One month is not a trend. Each line carries the comparison "
                   "that places the month.")
    return {
        "title": f"{cf.fmt_month(ei.period)} in five lines",
        "kicker": kicker,
        "lines": lines,
        "notes": notes,
        "wording": _europe_wording(ei, eb),
        "caution": caution,
    }


# The first-figure note is shown when Eurostat has moved at least one of the
# twelve months before the month by this much since Meridian first stored it.
FIRST_FIGURE_NOTE_MIN = 0.01


def _moved_range_words(lo: float, hi: float) -> str:
    """Where a range of revisions stands against the first-stored figures:
    '0.6% to 6.0% above', 'between 0.3% below and 1.5% above', 'level with'."""
    tiny = cf.REVISION_SHOWN_MIN
    if lo >= tiny:
        return (f"{_pct(hi)} above" if _pct(lo) == _pct(hi)
                else f"{_pct(lo)} to {_pct(hi)} above")
    if hi <= -tiny:
        return (f"{_pct(abs(lo))} below" if _pct(abs(lo)) == _pct(abs(hi))
                else f"{_pct(abs(hi))} to {_pct(abs(lo))} below")
    if lo > -tiny and hi < tiny:
        return "level with"
    if lo > -tiny:
        return f"up to {_pct(hi)} above"
    if hi < tiny:
        return f"up to {_pct(abs(lo))} below"
    return f"between {_pct(abs(lo))} below and {_pct(hi)} above"


def _twelve_before(f: Fact | None) -> dict:
    if f is None or f.footing != "current":
        return {}
    return ((f.vintage.get("first_stored") or {}).get("twelve_before")) or {}


def revision_record_words(ei: Fact | None, ee: Fact | None = None) -> str | None:
    """How far Eurostat has moved the twelve months before the month since
    Meridian first stored each, for imports and (where held) exports, from
    the stored comparison in the findings. None when no finding carries it."""
    tb = _twelve_before(ei)
    if not tb:
        return None
    span = (f"{cf.fmt_month(date.fromisoformat(tb['start']))} to "
            f"{cf.fmt_month(date.fromisoformat(tb['end']))}")
    out = (f"For the {tb['months']} months before ({span}), Eurostat's current "
           f"import figures stand {_moved_range_words(tb['min_pct'], tb['max_pct'])} "
           "what Meridian stored when it first read each month")
    te = _twelve_before(ee)
    if te and (te["start"], te["end"]) == (tb["start"], tb["end"]):
        words = _moved_range_words(te["min_pct"], te["max_pct"])
        out += ("; its export figures are unchanged" if words == "level with"
                else f"; its export figures stand {words}")
    return out + "."


def _first_figure_note(ei: Fact, ee: Fact | None) -> dict | None:
    """Beside rates computed as Eurostat's release computes them: the latest
    month is a first figure and the months it is set against are revised.
    The size of what that can be worth is measured, not asserted: how far
    Eurostat has moved the twelve months before since Meridian first stored
    each (detail.vintage.first_stored.twelve_before). Shown when at least
    one of those months moved by FIRST_FIGURE_NOTE_MIN."""
    tb = _twelve_before(ei)
    if not tb:
        return None
    te = _twelve_before(ee)
    widest = max([abs(tb["min_pct"]), abs(tb["max_pct"])]
                 + ([abs(te["min_pct"]), abs(te["max_pct"])] if te else []))
    if widest < FIRST_FIGURE_NOTE_MIN:
        return None
    month = cf.fmt_month(ei.period)
    moved = ((ei.vintage.get("first_stored") or {}).get("anchor") or {}).get("pct")
    if moved is not None and abs(moved) >= cf.REVISION_SHOWN_MIN:
        first = (f"Eurostat has so far moved its import figure for {month} "
                 f"{'up' if moved > 0 else 'down'} by {_pct(abs(moved))} since "
                 "Meridian first stored it, and the rates above set that month "
                 "against months Eurostat has had longer to revise.")
    else:
        first = (f"{month} is Eurostat's first figure for the month, and the "
                 "rates above set it against months Eurostat has since "
                 "revised, as its own release does.")
    text = first + " " + revision_record_words(ei, ee)
    pct, _basis = ei.rate()
    every_up = tb["down"] == 0 and tb["up"] == tb["months"]
    every_down = tb["up"] == 0 and tb["down"] == tb["months"]
    if pct is not None and abs(pct) >= cf.REVISION_SHOWN_MIN and (every_up or every_down):
        # Arithmetic, not a forecast: the same revision applied to the month
        # itself moves its rate this way.
        rising = pct > 0
        larger = rising == every_up
        text += (f" If {month}'s imports are {'raised' if every_up else 'lowered'} "
                 f"in the same way, the {'rise' if rising else 'fall'} on a year "
                 f"earlier will come out {'larger' if larger else 'smaller'} than "
                 f"{_pct(abs(pct))}.")
    fids = [ei.fid] + ([ee.fid] if te else [])
    return {"key": "first_figure", "label": "First figure", "text": text,
            "finding_ids": fids}


# The Full briefing's cards are built by the 12-month analysers on the months
# as Meridian first stored them, and they include Hong Kong and Macao. A gap
# from Eurostat's current series below this share is not worth a note.
CARDS_NOTE_MIN_GAP = 0.005


def _cards_note(eu: dict[str, Fact]) -> dict | None:
    """How far the cards' 12-month totals stand from Eurostat's current
    figures, from the stored comparison in the cn_hk_mo findings
    (detail.vintage.first_stored.rolling_12m). None when no finding carries
    the comparison or the gap is small."""
    wide = "eurostat:eu27:cn_hk_mo"
    parts: list[str] = []
    fids: list[int] = []
    end = None
    for flow, words in (("import", "imports"), ("export", "exports"),
                        ("balance", "the goods trade deficit")):
        f = eu.get(f"{wide}:{flow}")
        if f is None or f.footing != "current":
            continue
        r = ((f.vintage.get("first_stored") or {}).get("rolling_12m")) or {}
        if r.get("pct") is None or abs(r["pct"]) < CARDS_NOTE_MIN_GAP:
            continue
        if flow == "balance" and (r["stored"] < 0 or r["current"] < 0):
            continue                      # a surplus: not worded here
        end = end or date.fromisoformat(r["end"])
        gap = f"{_pct(abs(r['pct']))} {'more' if r['pct'] > 0 else 'less'}"
        parts.append(f"{words} {cf.fmt_money(r['stored'], f.currency)} on the "
                     f"stored months and {cf.fmt_money(r['current'], f.currency)} "
                     f"on Eurostat's current figures ({gap})")
        fids.append(f.fid)
    if not parts:
        return None
    listed = parts[0] if len(parts) == 1 else "; ".join(parts[:-1]) + "; and " + parts[-1]
    return {
        "key": "cards_on_stored_months",
        "label": "The 12-month cards",
        "text": ("The cards below are built on the months as Meridian first "
                 "stored them, not on Eurostat's revised series. For EU-27 "
                 "trade with China, Hong Kong and Macao over the 12 months to "
                 f"{cf.fmt_month(end)}: {listed}. Check a 12-month total "
                 "from a card against Eurostat's current figures before "
                 "quoting it."),
        "finding_ids": fids,
    }


def _europe_wording(ei: Fact, eb: Fact | None) -> list[dict]:
    month = _MONTHS[ei.period.month - 1]
    money = cf.fmt_money(ei.value, ei.currency)
    on = ("on Eurostat's figures as published on " + ei.as_of_words()
          if ei.footing == "current" else "on Eurostat's first figures")
    pairs = [{
        "say": f"EU imports from China were {money} in {month}, {on}.",
        "not": f"China exported {money} to the EU.",
        "why": ("China's own customs figures count the same trade on a "
                "different valuation and timing. They are on the GACC-only tab."),
    }]
    if not ei.comparisons_ok:
        pairs.append({
            "say": "The year-on-year rate Eurostat's release gives for the month.",
            "not": ("A rate worked out against an older download of the month "
                    "a year earlier."),
            "why": ("Eurostat revises earlier months ("
                    + cf.EUROSTAT_DRIFT_MEASURED + ")."),
        })
        return pairs
    rate_pair = _revised_rate_pair(ei)
    if rate_pair:
        pairs.append(rate_pair)
    ref = eb or ei
    pairs.append({
        "say": (f"The largest since {_window_start_words(ref)}, the start of "
                "the series Meridian uses."),
        "not": "A record.",
        "why": ("\"In data held\" is not \"on record\". These Eurostat and "
                "HMRC series start in January 2019. Check a longer series "
                "before writing \"record\"."),
    })
    return pairs


# A rate on the stored months must differ from the rate on Eurostat's
# current series by at least this (in rate points) to be worth a paired
# example.
REVISED_RATE_PAIR_MIN = 0.005


def _revised_rate_pair(ei: Fact) -> dict | None:
    """'Say up 14.8%. Not up 19.2%.' The trap the stored months set, shown
    with the line's own figures: the rate on Eurostat's current series and the
    rate on the same two months as Meridian first stored them. Both are in the
    finding (detail.vintage.first_stored). The reason names whichever of the
    two months Eurostat has moved; a month that has not moved is not named."""
    if ei.footing != "current":
        return None
    pct, basis = ei.rate()
    fs = ei.vintage.get("first_stored") or {}
    stored_pct = fs.get("stored_yoy_pct")
    if pct is None or stored_pct is None:
        return None
    if abs(stored_pct - pct) < REVISED_RATE_PAIR_MIN:
        return None
    moved: list[str] = []
    for name in ("year_earlier", "anchor"):
        blk = fs.get(name) or {}
        if blk.get("pct") is None or abs(blk["pct"]) < cf.REVISION_SHOWN_MIN:
            continue
        moved.append(f"{cf.fmt_month(date.fromisoformat(blk['period']))} "
                     f"{'up' if blk['pct'] > 0 else 'down'} by {_pct(abs(blk['pct']))}")
    if not moved:
        return None
    one = len(moved) == 1
    why = (f"Eurostat has revised {' and '.join(moved)} since Meridian "
           f"first stored {'it' if one else 'them'}. Against the first-stored "
           f"{'figure' if one else 'figures'} the change comes out at "
           f"{_pct(abs(stored_pct))}, which is not the rate Eurostat's "
           "release gives.")
    prior = fs.get("year_earlier") or {}
    if one and abs(prior.get("pct") or 0.0) >= cf.REVISION_SHOWN_MIN:
        # Only the year-earlier month has moved, so the stored rate sets two
        # first-stored figures against each other: exactly the rate a like
        # revision of the month itself would produce.
        why += (f" It is the rate that would result if {cf.fmt_month(ei.period)} "
                "were in time revised by as much.")
    return {
        "say": (f"EU imports from China were {_updown(pct)} on a year earlier "
                f"({rate_basis_words(ei, basis)})."),
        "not": f"{_cap(_updown(stored_pct))}.",
        "why": why,
    }


EUROPE_PREVIEW_LINES: tuple[tuple[str, str], ...] = (
    (_eu_key("import"), "EU-27 imports from China"),
    (_eu_key("export"), "EU-27 exports to China"),
    (_eu_key("balance"), "EU-27 balance with China"),
)
UK_PREVIEW_LINES: tuple[tuple[str, str], ...] = (
    (_uk_key("import"), "UK imports from China"),
    (_uk_key("export"), "UK exports to China"),
    (_uk_key("balance"), "UK balance with China"),
)


def europe_preview(eu: dict[str, Fact], uk: dict[str, Fact]) -> dict | None:
    """The Full briefing's preview: the EU-27 lines, then the UK lines (which
    can be for a different month, so each block names its own)."""
    blocks = []
    lead = eu.get(_eu_key("import"))
    if _next_block(lead):
        p = date.fromisoformat(_next_block(lead)["period"])
        b = build_preview(eu, EUROPE_PREVIEW_LINES, family="eurostat",
                          expected=[expected_release("eurostat", p)])
        if b:
            b["source"] = "Eurostat"
            blocks.append(b)
    lead = uk.get(_uk_key("import"))
    if _next_block(lead):
        p = date.fromisoformat(_next_block(lead)["period"])
        b = build_preview(uk, UK_PREVIEW_LINES, family="hmrc",
                          expected=[expected_release("hmrc", p)])
        if b:
            b["source"] = "HMRC"
            blocks.append(b)
    if not blocks:
        return None
    first = dict(blocks[0])
    first["more"] = blocks[1:]
    return first


# ---------------------------------------------------------------------------
# The rules, as copy for the Method tab
# ---------------------------------------------------------------------------


def method_guides() -> list[dict]:
    """The selection and wording rules above, generated from the constants
    that apply them, so the Method tab cannot drift from the code."""
    floor = cf.fmt_money(cf.VALUE_FLOOR_EUR_12M, "EUR", trim=True)
    return [
        {
            "title": "Records, runs and running totals (comparative facts)",
            "body": (
                "Phrases such as **the highest since**, **the sixth month "
                "running** and **98% of the record year** are computed by "
                "code from the stored figures and kept as findings, so each "
                "cites the rows it compared. Seven rules govern them.\n"
                "\n"
                "- **The window is stated.** GACC series start in January "
                "2019 (March 2020 for the EU, whose earlier figures include "
                "the UK); Eurostat and HMRC series start in January 2019. "
                "\"The highest in data held\" is not an all-time record.\n"
                "- **The published currency comes first.** GACC facts are "
                "computed in dollars and in yuan, as GACC published them. No "
                "record is claimed in euros, because a record in euros can "
                "come from the exchange rate alone. UK facts are in sterling.\n"
                "- **Printed and computed rates are kept apart.** Where GACC "
                "prints a growth rate (the world totals, in its headline "
                "table) and Meridian holds it, that rate is shown and "
                "labelled. Elsewhere the rate is computed, and labelled with "
                "the figures it is computed from. Where a rate GACC prints "
                "is not held for the month, the line says so and does not "
                "say that GACC prints none. A comparison of rates uses one "
                "basis throughout.\n"
                "- **Each line says what footing its months are on.** GACC "
                "months are first releases: each is read from that month's "
                "own release, and GACC's later revisions are not applied. "
                "EU-27 lines use Eurostat's current series, read from its "
                "data service and kept as a dated version each time it "
                "changes, so earlier months are as Eurostat has revised them "
                "and rates are computed as Eurostat's own release computes "
                "them. That sets the latest month, a first figure, against "
                "months Eurostat has since revised; a note under the lines "
                "says how far it has moved each of the twelve months before, "
                "measured against what Meridian first stored. (Eurostat's "
                "release of 13 February 2026 gave imports from China in "
                "December 2025 as €45.2bn, up 10.2%; its series as published "
                "on 16 December 2026 gives €47.4bn, up 13.8%.) UK months are "
                "as Meridian first stored them; HMRC's later revisions are "
                "not applied and their size has not been measured. Below the "
                "five lines, the Full briefing's 12-month cards, product "
                "groups and tables are still built on each month as first "
                "stored.\n"
                "- **A comparison is held back when its months are not on one "
                "footing.** Meridian stores each Eurostat month once, from "
                "that month's file, and Eurostat goes on revising: "
                + cf.EUROSTAT_DRIFT_MEASURED + ". On the stored months, "
                "October 2026 imports came out up 19.2% on a year earlier; "
                "Eurostat's release of 16 December 2026 printed 14.8%, which "
                "its current series reproduces. So when Eurostat's current "
                "series does not yet include the month, or has not been read, "
                "the page gives the month's figure and no rate, record, run "
                "or running total. They stay in the finding, marked as "
                "withheld.\n"
                f"- **A record by a hair is worded as one.** Where a new high "
                f"or low beats the previous one by less than "
                f"{cf.NARROW_RECORD_MARGIN * 100:g}%, the line says \"by a "
                "narrow margin\" and gives both figures, because a revision "
                "could reverse it. For EU-27 lines the margin is "
                f"{cf.NARROW_RECORD_MARGIN_REVISED_SERIES * 100:g}%: "
                "Eurostat was found to have moved the latest months by up to "
                "about that much after first publishing them.\n"
                "- **A month that is not held is named.** A comparison that "
                "spans a month with no stored figure says which month, and a "
                "run that crosses it is worded \"at least\".\n"
                "\n"
                "A combined January–February figure is never split. It is "
                "compared as a two-month total, and where that cannot settle "
                "a month-by-month comparison the page says so."
            ),
        },
        {
            "title": "What goes at the top of a page, and why",
            "body": (
                "Both tabs open with the month in five lines: the total, the "
                "balance, the Europe line, the main drivers and the next "
                "release. The lines are computed, with no model in the path. "
                "The ranking below them follows fixed rules, which encode "
                "editorial judgement and are set out here so they can be "
                "challenged.\n"
                "\n"
                "- **Fixed places.** The world, EU, UK and US lines always "
                "appear, whatever they did.\n"
                f"- **Unusual this month.** Other partner lines appear only "
                f"when the partner has at least {floor} of trade with China "
                f"in 12 months (exports plus imports) and the month, or its "
                f"growth rate, is the highest or lowest for at least "
                f"{cf.NOTABLE_SPAN_MONTHS} months, or it broke a run of at "
                f"least {cf.NOTABLE_BREAK_AFTER} months. They are listed "
                f"rarest first and, where the rarity is equal, the larger "
                f"change in money first. The first {UNUSUAL_CAP} are shown in "
                f"full and up to {UNUSUAL_REST_CAP} more in a fold. The page "
                "says how many qualified and how they divide between lines "
                "pointing up and lines pointing down, because in a strong "
                "month most partners set highs and the count is the context "
                "for any one of them. When the lines shown all point one way "
                "and a qualifying line points the other, the last place is "
                "kept for the rarest such line. When no line qualifies, the "
                "page says so.\n"
                "- **Left out of the ranked lists.** Hong Kong and Macao, "
                "because most goods sent there move on (they keep their rows "
                "in By country), and the RCEP and Belt and Road blocs, "
                "because they contain most other partners.\n"
                "- **Drivers by money, not percentage.** The change in "
                "China's exports is split over partners that do not overlap "
                "(the EU and ASEAN as blocs, not through their members), in "
                "dollars, with everything GACC does not name shown as the "
                "rest of the world. On the Full briefing the drivers are the "
                "watched product groups with the largest change in euros "
                "over 12 months; those groups overlap and do not cover all "
                "trade.\n"
                "- **Since the last read.** The world, EU, UK and US rows "
                "come first. Other swings are ranked by the money they "
                "represent (the change in the growth rate times the month's "
                "value a year earlier), so a volatile small line cannot "
                "outrank a large one.\n"
                "- **Machine-drafted leads come after the computed lines**, "
                "folded, and say which basis their percentages use."
            ),
        },
        {
            "title": "Before the next release: thresholds, not forecasts",
            "body": (
                "Each page lists, for its fixed lines, what the next figure "
                "would have to be to set a record, to extend or break a run, "
                "or to take the year past its record. These are thresholds "
                "read from the stored figures. They say nothing about what is "
                "likely.\n"
                "\n"
                "For each line the page keeps the record-year threshold, the "
                "nearest threshold above and below the latest figure, the "
                "level that separates a rise from a fall on a year earlier, "
                f"and a base effect of at least {BASE_EFFECT_NOTE * 100:.0f}%. "
                "Known distortions are listed beside them: the date of Lunar "
                "New Year against the year before, GACC's combined "
                "January–February release, the first full-year totals in "
                "December, one-off shipments in UK months, and the fact that "
                "every first figure is revised later. Thresholds for the "
                "EU-27 lines are measured against Eurostat's current series "
                "and can move when Eurostat revises an earlier month; when "
                "that series does not yet include the latest month, no "
                "threshold is listed. Release dates are marked as the "
                "source's published calendar or as our estimate."
            ),
        },
    ]


# ---------------------------------------------------------------------------
# Dry run: what the pages would say, computed in memory, nothing written
# ---------------------------------------------------------------------------
#
# `python scrape.py --brief-dry-run` computes the comparative facts from the
# stored figures WITHOUT storing them and prints what both tabs would say
# first. It exists to look at real data before a rule reaches a page: how
# many lines qualify as unusual each month, whether the drivers split adds
# up, whether the sentences read. It opens read connections only.


def facts_in_memory(lines: list, anchor: date, fx: dict, *,
                    family: str | None = None, first_id: int = -1) -> dict[str, Fact]:
    """The facts for one month, computed from the stored figures and held in
    memory only. Their ids are negative placeholders: no finding is stored,
    so nothing printed from them can be cited."""
    by_key = {l.key: l for l in lines}
    out: dict[str, Fact] = {}
    n = first_id
    for line in lines:
        if family and line.family != family:
            continue
        if anchor not in line.anchors:
            continue
        built = cf._build_finding(line, anchor, by_key, fx)
        if not built or "detail" not in built:
            continue
        # A JSON round trip, so the detail is read exactly as a stored
        # finding's would be (dates as strings, tuples as lists).
        out[line.key] = Fact(n, json.loads(json.dumps(built["detail"], default=str)))
        n -= 1
    return out


def _dry_brief(brief: dict | None) -> list[str]:
    if not brief:
        return ["  (no five lines: the lead line has no facts for this month)"]
    out = [brief["title"], brief["kicker"], ""]
    for ln in brief["lines"]:
        out.append(f"[{ln['label']}] {ln['text']}")
        if ln.get("basis"):
            out.append(f"      basis: {ln['basis']}")
        out.append("")
    for n in brief.get("notes") or []:
        out.append(f"  NOTE ({n['label']}): {n['text']}")
    for w in brief.get("wording") or []:
        out.append(f"  SAY: {w['say']}")
        out.append(f"  NOT: {w['not']}  ({w['why']})")
    out.append(f"  CAUTION: {brief['caution']}")
    return out


def _dry_footing(facts: dict[str, Fact], keys: tuple[str, ...]) -> list[str]:
    """What footing each named line's months are on and, where comparisons
    are withheld from the pages, what they would have said (so a run shows
    what is being held back)."""
    out = ["Footing"]
    for key in keys:
        f = facts.get(key)
        if f is None:
            continue
        v = f.vintage
        out.append(f"  {f.subject}: {v.get('label') or f.footing} "
                   f"[{f.footing}; comparisons {v.get('comparisons') or 'ok'}]")
        fs = v.get("first_stored") or {}
        for name, words in (("anchor", "the month"), ("year_earlier", "a year earlier")):
            blk = fs.get(name) or {}
            if blk.get("pct") is not None:
                out.append(f"      {words}: stored {cf.fmt_money(blk['stored'], f.currency)}, "
                           f"current {cf.fmt_money(blk['current'], f.currency)} "
                           f"({blk['pct'] * 100:+.2f}%)")
        if fs.get("stored_yoy_pct") is not None:
            out.append(f"      rate on the stored months: {signed_pct(fs['stored_yoy_pct'])}")
        if f.withheld_basis is not None:
            wy = (f.withheld_basis.get("changes") or {}).get("yoy") or {}
            if wy.get("pct") is not None:
                out.append(f"      WITHHELD rate: {signed_pct(wy['pct'])}")
            held = [x["text"] for x in (f.withheld_basis.get("facts") or []) if x.get("notable")]
            for text in held:
                out.append(f"      WITHHELD: {text}")
    return out


def _dry_preview(preview: dict | None) -> list[str]:
    if not preview:
        return ["  (no preview)"]
    out = []
    for block in [preview] + list(preview.get("more") or []):
        due = "; ".join(
            f"{e['source']} {'on' if e['official'] else 'about'} {e['date_label']} ({e['label']})"
            for e in block.get("expected") or [])
        src = f" [{block['source']}]" if block.get("source") else ""
        out.append(f"Before the next release{src}: {block['period_label']}"
                   + (f", due {due}" if due else ""))
        for row in block["lines"]:
            out.append(f"  {row['label']} (latest: {row['latest']})")
            for t in row["thresholds"]:
                out.append(f"     - {t['text']}  <{t['kind']}>")
        if block.get("note"):
            out.append(f"  NOTE: {block['note']}")
        for d in block.get("distortions") or []:
            out.append(f"  ! {d}")
        if block.get("caution"):
            out.append(f"  {block['caution']}")
    return out


def _dry_drivers(d: dict | None, label: str) -> list[str]:
    if d is None:
        return [f"{label}: no split (the world line has no year-earlier figure)"]
    if not d.get("ok"):
        return [f"{label}: {d.get('reason')}"]
    ccy = d["currency"]
    t = d["total"]
    out = [f"{label}: {cf.fmt_money(t['value'], ccy)}, change "
           f"{cf.fmt_money(t['abs'], ccy)} on a year earlier"]
    for r in d["rows"] + [d["rest"]]:
        share = f"{r['share'] * 100:+.0f}%" if r.get("share") is not None else "n/a"
        pct = signed_pct(r.get("pct"))
        tag = " [entrepôt]" if r.get("entrepot") else ""
        sign = "+" if r["abs"] >= 0 else "−"
        out.append(f"   {r['name']:<24}{cf.fmt_money(r['value'], ccy):>12}"
                   f"{sign + cf.fmt_money(r['abs'], ccy):>12}{share:>7} of the change"
                   f"{pct:>9}{tag}")
    if d["rest"].get("left_out"):
        out.append("   not in the split (no comparable figure): "
                   + ", ".join(d["rest"]["left_out"]))
    return out


def _dry_gacc(facts: dict[str, Fact], anchor: date) -> list[str]:
    out = [f"== GACC, {cf.fmt_month(anchor)}: {len(facts)} lines with facts ==", ""]
    if not gacc_available(facts):
        return out + ["The world export line has no facts for this month; the "
                      "page would keep its previous form."]
    drivers = gacc_drivers(facts, "export")
    out += _dry_brief(gacc_brief(facts, period=anchor, drivers=drivers))
    out += ["", "Fixed places"]
    for row in gacc_fixed(facts):
        cells = []
        for flow in ("export", "import", "balance"):
            c = row["cells"].get(flow)
            if c:
                rate = f" {c['rate']} ({c['rate_basis']})" if c.get("rate") else ""
                cells.append(f"{flow} {c['value']}{rate}")
        out.append(f"  {row['label']:<6}" + " | ".join(cells))
        for n in row["notes"]:
            out.append(f"       - [{n['flow']}] {n['text']}")
        if row["notes_total"] > len(row["notes"]):
            out.append(f"       ({row['notes_total'] - len(row['notes'])} more in the drawers)")
    un = gacc_unusual(facts)
    out += ["", f"Unusual this month: {un['qualified']} qualified, {un['shown']} shown",
            f"  rule: {un['rule']}"]
    if un["null"]:
        out.append(f"  {un['null']}")
    if un["split"]:
        out.append(f"  split: {un['split']}")
    for r in un["rows"]:
        rate = f", {r['rate']} ({r['rate_basis']})" if r.get("rate") else ""
        mark = " [against the others]" if r["against_the_others"] else ""
        out.append(f"  - {r['subject']}{mark}: {r['value']}{rate}: {r['text']} "
                   f"[{r['rarity_months']} months]")
        for more in r["more"]:
            out.append(f"       also: {more}")
    if un["rest"]:
        out.append(f"  the other {len(un['rest']) + un['rest_unlisted']} that "
                   "qualified (in a fold on the page):")
        for r in un["rest"]:
            rate = f", {r['rate']} ({r['rate_basis']})" if r.get("rate") else ""
            out.append(f"     . {r['subject']}: {r['value']}{rate}: {r['text']} "
                       f"[{r['rarity_months']} months]")
        if un["rest_unlisted"]:
            out.append(f"     and {un['rest_unlisted']} more, not listed")
    out += [""] + _dry_drivers(drivers, "Drivers of the change in exports")
    out += [""] + _dry_drivers(gacc_drivers(facts, "import"),
                               "Drivers of the change in imports")
    sl = gacc_since_last(facts)
    out += [""]
    if not sl or not sl.get("prev_period"):
        out.append("Since the last read: no comparable previous month")
    else:
        out.append(f"Since the last read (against {sl['prev_period'][:7]})")
        for r in sl["rows"]:
            mark = "*" if r["fixed"] else " "
            out.append(f"  {mark} {r['flow']:<7}{r['label']:<22}"
                       f"{signed_pct(r['prev_yoy']):>8} to {signed_pct(r['cur_yoy']):>8}"
                       f"{r['delta'] * 100:>+8.1f}pp{(r.get('money_display') or ''):>12}"
                       f"  ({r['rate_basis']})")
        out.append("  (* fixed rows; the others are ranked by money)")
    world = facts["gacc:agg:world:export"]
    note = gacc_conversion_note(world, eur_pct=None)
    out += ["", "Conversion note: " + ", ".join(
        f"{k}={v}" for k, v in note.items() if k.endswith("_display") or k in (
            "card_currency", "complete", "usd_printed", "cny_printed"))]
    out += [""] + _dry_preview(gacc_preview(facts))
    return out


# The calibration table names this many qualifying lines per month, rarest
# first; the count column still gives them all.
_CALIBRATION_NAMES = 8


def _dry_gacc_calibration(lines: list, fx: dict, anchors: list[date]) -> list[str]:
    """One row per month: how many lines would reach the unusual list, which
    ones, and how much of the world total the drivers cast covers."""
    out = ["", f"== GACC calibration, last {len(anchors)} months ==",
           f"{'month':<9}{'lines':>6}{'unusual':>9}{'cast % of world exp':>21}"
           f"{'imp':>6}  qualified lines (lead fact, months)"]
    for anchor in anchors:
        facts = facts_in_memory(lines, anchor, fx, family="gacc")
        if not gacc_available(facts):
            out.append(f"{anchor:%Y-%m}   no world export facts")
            continue
        shares = []
        for flow in ("export", "import"):
            d = gacc_drivers(facts, flow)
            if d is None:
                shares.append("n/a")
            elif not d.get("ok"):
                shares.append("OVER")
            else:
                total = d["total"]["value"]
                shares.append(f"{(1 - d['rest']['value'] / total) * 100:.0f}%" if total else "n/a")
        cands = []
        for f in facts.values():
            if not cf.qualifies_as_unusual(f.detail):
                continue
            uf = cf.unusual_facts(f.basis)
            if uf:
                cands.append((uf[0].get("rarity_months", 0), f, uf[0]))
        cands.sort(key=lambda t: (-t[0], t[1].key))
        names = "; ".join(
            f"{f.name} {f.flow} ({u['kind']}"
            + (f" {u.get('direction') or u.get('state') or ''}".rstrip())
            + f", {m})" for m, f, u in cands[:_CALIBRATION_NAMES])
        if len(cands) > _CALIBRATION_NAMES:
            names += f"; and {len(cands) - _CALIBRATION_NAMES} more"
        out.append(f"{anchor:%Y-%m}  {len(facts):>6}{len(cands):>9}{shares[0]:>21}"
                   f"{shares[1]:>6}  {names}")
    out += ["",
            f"unusual = lines that qualify for the list (cap shown on the page: {UNUSUAL_CAP}).",
            "cast %  = the drivers cast's share of GACC's world total. Above 100% the",
            "          cast overlaps and the page shows no split (OVER)."]
    return out


# The alternatives the sensitivity table tries. A span below NOTABLE_SPAN_MONTHS
# cannot be tried here: the stored facts are only marked from that span up.
_SENSITIVITY_FLOORS_EUR = (5e9, 10e9, 20e9, 50e9)
_SENSITIVITY_SPANS = (24, 36, 60)


def _unusual_count(facts: dict[str, Fact], floor_eur: float, span: int) -> int:
    """How many lines the unusual rule would list with another value floor
    and another span, everything else as the rule stands."""
    n = 0
    for f in facts.values():
        promo = f.promotion
        series = f.series
        if promo.get("fixed_place") or promo.get("entrepot") or f.flow == "balance":
            continue
        if (series.get("entity") or {}).get("aggregate_kind") in cf.OVERLAPPING_AGGREGATES:
            continue
        trade = promo.get("trade_12m_eur")
        if trade is None or trade < floor_eur:
            continue
        for fact in f.basis.get("facts") or []:
            if not fact.get("notable"):
                continue
            if (fact["kind"] in ("extreme", "rate_extreme")
                    and fact.get("rarity_months", 0) >= span):
                n += 1
                break
            if fact["kind"] == "streak" and fact.get("state") == "break":
                n += 1
                break
    return n


def _dry_gacc_sensitivity(lines: list, fx: dict, anchors: list[date]) -> list[str]:
    """How the length of the unusual list would change with another value
    floor or span: the evidence for the two constants, one row per month."""
    grid = [(fl, sp) for fl in _SENSITIVITY_FLOORS_EUR for sp in _SENSITIVITY_SPANS]
    head = "".join(f"{f'€{fl / 1e9:.0f}bn/{sp}m':>11}" for fl, sp in grid)
    out = ["", "== GACC sensitivity: lines on the unusual list by value floor and span ==",
           f"{'month':<9}{head}"]
    for anchor in anchors:
        facts = facts_in_memory(lines, anchor, fx, family="gacc")
        if not gacc_available(facts):
            continue
        out.append(f"{anchor:%Y-%m}  " + "".join(
            f"{_unusual_count(facts, fl, sp):>11}" for fl, sp in grid))
    out += ["",
            f"The rule as it stands is €{cf.VALUE_FLOOR_EUR_12M / 1e9:.0f}bn and "
            f"{cf.NOTABLE_SPAN_MONTHS} months."]
    return out


def _dry_gacc_lines(lines: list, facts: dict[str, Fact]) -> list[str]:
    """Every GACC partner held, largest first: its labels as GACC printed
    them, the months held, its 12 months of trade in euros and how the rules
    treat it. The check on the drivers cast and on label spellings."""
    by_partner: dict[str, dict] = {}
    for line in lines:
        if line.family != "gacc" or line.partner_key is None or line.flow != "export":
            continue
        f = facts.get(line.key)
        entity = line.entity or {}
        tags = []
        if line.fixed_place:
            tags.append("fixed")
        if line.entrepot:
            tags.append("entrepôt")
        if entity.get("aggregate_kind") in cf.OVERLAPPING_AGGREGATES:
            tags.append("overlapping bloc")
        if line.partner_key in GACC_DRIVER_CAST:
            tags.append("cast")
        by_partner[line.partner_key] = {
            "name": entity.get("name") or line.subject,
            "labels": entity.get("labels") or [entity.get("raw_label")],
            "first": line.anchors[0] if line.anchors else None,
            "last": line.anchors[-1] if line.anchors else None,
            "n": len(line.anchors),
            "trade": (f.promotion.get("trade_12m_eur") if f is not None else None),
            "tags": tags,
        }
    rows = sorted(by_partner.items(),
                  key=lambda kv: (-(kv[1]["trade"] or 0.0), kv[0]))
    out = ["", f"== GACC partners held: {len(rows)} ==",
           f"{'partner':<34}{'12m trade':>11}  {'months held':<24}rules / labels as printed"]
    for key, r in rows:
        trade = cf.fmt_money(r["trade"], "EUR") if r["trade"] is not None else "n/a"
        held = (f"{r['first']:%Y-%m} to {r['last']:%Y-%m} ({r['n']})"
                if r["first"] else "none")
        labels = " | ".join(str(x) for x in (r["labels"] or []) if x)
        out.append(f"{key:<34}{trade:>11}  {held:<24}"
                   f"[{', '.join(r['tags']) or '-'}] {labels}")
    out += ["",
            "12m trade = exports plus imports over the 12 months to the month shown, in",
            "euros at ECB monthly averages (n/a where a month or a rate is missing)."]
    return out


def dry_run_report(months: int = 12, period: date | None = None) -> str:
    """What both tabs would say first, computed in memory from the stored
    figures. Writes nothing. `period` picks a month other than the latest
    (applied to both tracks where they hold it)."""
    import anomalies

    lines, inventory = cf.load_lines()
    fx = cf._fx_table()
    out = ["Release brief, dry run. Nothing is written.",
           "Finding ids are placeholders: no finding is stored by this command.",
           ""]
    world = next((l for l in lines if l.key == "gacc:agg:world:export"), None)
    if world is not None and world.anchors:
        anchor = period if period in world.anchors else world.anchors[-1]
        gacc_facts = facts_in_memory(lines, anchor, fx, family="gacc")
        out += _dry_gacc(gacc_facts, anchor)
        idx = world.anchors.index(anchor)
        window = world.anchors[max(0, idx - months + 1): idx + 1]
        out += _dry_gacc_calibration(lines, fx, window)
        out += _dry_gacc_sensitivity(lines, fx, window)
        out += _dry_gacc_lines(lines, gacc_facts)
    else:
        out.append("== GACC: no world export line held ==")

    eu_line = next((l for l in lines if l.key == _eu_key("import")), None)
    out += ["", ""]
    if eu_line is not None and eu_line.anchors:
        anchor = period if period in eu_line.anchors else eu_line.anchors[-1]
        eu = facts_in_memory(lines, anchor, fx, family="eurostat")
        uk = facts_in_memory(lines, anchor, fx, family="hmrc", first_id=-1000)
        uk_line = next((l for l in lines if l.key == _uk_key("import")), None)
        uk_latest = None
        if uk_line is not None and uk_line.anchors and uk_line.anchors[-1] != anchor:
            uk_latest = facts_in_memory(lines, uk_line.anchors[-1], fx,
                                        family="hmrc", first_id=-2000)
        out.append(f"== Eurostat and HMRC, {cf.fmt_month(anchor)}: "
                   f"{len(eu)} EU-27 lines, {len(uk)} UK lines with facts ==")
        if uk_line is not None and uk_line.anchors:
            out.append(f"   (HMRC's latest month held: {uk_line.anchors[-1]:%Y-%m})")
        out.append("")
        groups = None
        try:
            with anomalies._conn() as conn, conn.cursor() as cur:
                groups = europe_group_drivers(cur)
        except Exception as e:   # the lines stand without the product groups
            out.append(f"   (product-group drivers unavailable: {e})")
        out += _dry_brief(europe_brief(eu, uk, groups=groups, uk_latest=uk_latest))
        out += [""] + _dry_footing(dict(eu, **uk), (
            _eu_key("import"), _eu_key("export"), _eu_key("balance"),
            _uk_key("import"), _uk_key("export"), _uk_key("balance")))
        out += [""] + _dry_preview(europe_preview(eu, uk_latest or uk))
    else:
        out.append("== Eurostat: no EU-27 China-only import line held ==")

    orphans = (inventory or {}).get("gacc_labels_without_a_line") or {}
    out += ["", "== Inventory =="]
    if orphans:
        out.append("GACC partner labels held but attached to no line:")
        out += [f"  {label!r}: {n} observations" for label, n in orphans.items()]
    else:
        out.append("Every GACC partner label held is attached to a line.")
    out += cf.gaps_report(inventory or {})
    for ccy, held in ((inventory or {}).get("gacc_headline_months") or {}).items():
        out.append(f"GACC headline table ({ccy}): "
                   + (f"{len(held)} months, {held[0][:7]} to {held[-1][:7]}" if held
                      else "none held (printed rates unavailable until the stored "
                           "pages are replayed)"))
    return "\n".join(out)
