"""Comparative facts: the comparisons that turn a figure into a story.

A level or a growth rate on its own is not news. What a reporter needs is the
comparison that gives it meaning: the highest since when, the third month
running, the fourth month above a round number, flat over two years, how far
the running total is from the record year. This module computes those
comparisons deterministically for every monthly series Meridian holds and
stores each set as a finding (subkind ``comparative_facts``), so a "record"
on a page carries a citation back to the observations it was computed from.

Layout
------
1. A pure engine (no database): ``Point``, ``Series``, ``Wording`` and
   ``compute_basis``. Everything in it is arithmetic on a list of monthly
   points plus plain-English wording; it is unit-tested without Postgres.
2. Loaders that build ``Series`` from stored observations (GACC by partner in
   dollars and yuan, Eurostat in euros, HMRC in sterling).
3. The analyser ``detect_comparative_facts``, which emits one finding per
   (line, anchor month) through the usual append-plus-supersede chain, and a
   dry-run mode that only counts (the calibration tool).

Guards (from the review of 15 December 2026; see
dev_notes/2026-12-16-comparative-facts-and-published-figures.md)
----------------------------------------------------------------------
* The window is stated with every claim. A record is "the highest in data
  held since <month>", never an unqualified record.
* Facts are computed on the currency the source published. Euros appear on
  GACC lines only as labelled context: a record in euros can come from the
  exchange rate alone.
* Printed and computed rates are kept side by side. A comparison of rates
  uses one basis throughout: the source's printed rates only when every month
  in the window has one, otherwise rates computed from the stored figures.
* Every finding says what footing its months are on (`detail.vintage`).
  GACC months are first releases, each read from its own release page.
  Eurostat's EU-27 lines are computed on Eurostat's current series, read from
  its data service and kept as dated versions (eurostat_current.py), because
  the months Meridian stored have drifted 3% to 6% from Eurostat's revised
  figures; where that series does not reach the month, only the month's own
  figure is given and the comparisons are marked withheld. HMRC months are as
  first stored, and say so.
* A combined January-February figure is never split. In an all-months
  comparison it is compared as its two-month mean, which can prove that a
  later month did NOT beat it (the larger of two numbers is at least their
  mean) but can never prove that it did; when the mean does not settle the
  comparison the block is listed as not comparable month by month.
* Wording is a rank or a date ("the highest since March 2021"), never a
  z-score.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
from dataclasses import dataclass
from datetime import date
from typing import Any, Iterable

log = logging.getLogger(__name__)

METHOD = "comparative_facts_v1"
SUBKIND = "comparative_facts"
SOURCE_URL = "analysis://comparative_facts/v1"

# ---------------------------------------------------------------------------
# Thresholds. Each is a storage or promotion rule, not a statistical test.
# They were set from the Eurostat and HMRC series in the bundle of
# 16 December 2026, then counted against the GACC partner series in
# production on the same day (read-only). Those counts changed the wording
# rules and what the page says about its lists, not these values. Run
# `python scrape.py --analyse comparative-facts --facts-dry-run` to count
# what they produce before changing one (dev note, "Calibration").
# ---------------------------------------------------------------------------

# An all-months extreme ("highest since ...") is stored once the figure is the
# highest or lowest for at least this many months.
MIN_STORE_SPAN_MONTHS = 12
# ... and is eligible for the top of a page ("notable") at this span.
NOTABLE_SPAN_MONTHS = 24
# "The highest in the data held" is only worded as such, and only notable,
# when the window is at least this long. Guards against a false record from a
# short window.
MIN_WINDOW_FOR_RECORD_MONTHS = 36
# A record in the data held that beats the previous one by less than this
# share is worded as narrow and prints both figures to an extra decimal
# place. First prints are revised, and a margin this small can reverse.
# (Production, November 2026: China's surplus with the EU read "$34.8bn, the
# largest ...; the previous high was a surplus of $34.8bn".)
NARROW_RECORD_MARGIN = 0.005
# The same rule for a series whose latest months the source is still
# revising. Measured on 16 December 2026 against the months as first stored:
# Eurostat had moved August 2026 imports from China by 1.4%, September 2026
# by 0.6%, and exports for those months by 1.5% and 0.9%. A record that beats
# a month of the last year by less than this is one revision from reversing.
NARROW_RECORD_MARGIN_REVISED_SERIES = 0.015
# A release-day rate on the source's current series sets a first figure
# against revised ones. Beside it the finding records how far the source has
# moved the twelve months before the month since Meridian first stored each
# (detail.vintage.first_stored.twelve_before). At least this many of the
# twelve must be held on both footings for the record to be kept.
# Why it matters, from Eurostat's own pages: its release of 13 February 2026
# gave EU-27 imports from China in December 2025 as 45.2bn euros, up 10.2%;
# its series as published on 16 December 2026 gives 47.4bn, up 13.8%.
REVISION_RECORD_MIN_MONTHS = 6
# A difference that would print as 0.0% is not a revision a reader can use
# (and can be a euro of rounding between two files).
REVISION_SHOWN_MIN = 0.0005
# A same-month comparison ("the lowest October") needs this many years.
MIN_YEARS_SAME_MONTH = 5
# A run of rises or falls is notable from this many periods. Three was
# tried first and made a run notable on most lines in most months of the
# Eurostat and HMRC series (70 of 205 notable facts over twelve releases),
# which is not rarity ...
NOTABLE_STREAK_PERIODS = 6
# ... and a break is notable when it ends a run at least this long.
NOTABLE_BREAK_AFTER = 6
# "The Nth month above X" is stored while N is at most this.
COUNT_ABOVE_MAX_STORED = 12
COUNT_ABOVE_NOTABLE = 3
# A running total is notable once it reaches this share of the record year.
RUNNING_TOTAL_NOTABLE_SHARE = 0.9
# ... or, with at most this many months of the year left, when the same
# remaining months a year earlier would be enough to pass the record. Without
# the limit the second test fires from January ("17% of the record; the
# remaining 10 months need more than ..."), which reads as a forecast.
RUNNING_TOTAL_PACE_MONTHS_LEFT = 3
# A two-year comparison is notable when the two one-year legs point opposite
# ways and each is at least this large (a base effect).
TWO_YEAR_BASE_EFFECT_LEG = 0.10


# ---------------------------------------------------------------------------
# Small date and formatting helpers
# ---------------------------------------------------------------------------


def month_add(d: date, n: int) -> date:
    """First-of-month date `n` months after `d` (negative `n` goes back)."""
    idx = d.year * 12 + (d.month - 1) + n
    return date(idx // 12, idx % 12 + 1, 1)


def months_between(earlier: date, later: date) -> int:
    return (later.year - earlier.year) * 12 + (later.month - earlier.month)


_MONTH_NAMES = (
    "January", "February", "March", "April", "May", "June", "July",
    "August", "September", "October", "November", "December",
)


def fmt_month(d: date) -> str:
    """'November 2026'. Full month names: these strings are sentence copy."""
    return f"{_MONTH_NAMES[d.month - 1]} {d.year}"


_CURRENCY_PREFIX = {"USD": "$", "EUR": "€", "GBP": "£"}


def fmt_money(value: float, currency: str, *, trim: bool = False,
              extra: int = 0) -> str:
    """Magnitude of `value` in house style: '$117.5bn', '€1.16tn', '£6.79bn',
    '3.05tn yuan'. Always the absolute value; the sign is carried by the
    surrounding words (surplus/deficit, up/down). `trim` drops trailing
    zeros, for round thresholds ('$100bn', not '$100.0bn'). `extra` adds
    decimal places, for two figures too close to tell apart otherwise
    ('$34.83bn' against '$34.79bn')."""
    n = abs(float(value))
    if n >= 1e12:
        num, unit = f"{n / 1e12:.{2 + extra}f}", "tn"
    elif n >= 1e10:
        num, unit = f"{n / 1e9:.{1 + extra}f}", "bn"
    elif n >= 1e9:
        num, unit = f"{n / 1e9:.{2 + extra}f}", "bn"
    elif n >= 1e8:
        num, unit = f"{n / 1e6:.{0 + extra}f}", "m"
    elif n >= 1e6:
        num, unit = f"{n / 1e6:.{1 + extra}f}", "m"
    else:
        num, unit = f"{n:,.0f}", ""
    if trim and "." in num:
        num = num.rstrip("0").rstrip(".")
    body = f"{num}{unit}"
    prefix = _CURRENCY_PREFIX.get(currency)
    if prefix:
        return f"{prefix}{body}"
    if currency == "CNY":
        return f"{body} yuan"
    return f"{body} {currency}"


def fmt_pct(fraction: float) -> str:
    """Magnitude of a rate held as a fraction: 0.302 -> '30.2%'."""
    return f"{abs(fraction) * 100:.1f}%"


_ORDINALS = (
    "first", "second", "third", "fourth", "fifth", "sixth", "seventh",
    "eighth", "ninth", "tenth", "eleventh", "twelfth",
)


def ordinal(n: int) -> str:
    if 1 <= n <= len(_ORDINALS):
        return _ORDINALS[n - 1]
    if 10 <= n % 100 <= 20:
        suffix = "th"
    else:
        suffix = {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suffix}"


def missing_months_words(missing: list[str]) -> str:
    """Months inside a comparison's span that are not held, named while
    there are few enough to name: 'June 2025 is not held'."""
    names = [fmt_month(date.fromisoformat(m)) for m in sorted(missing)]
    if not names:
        return ""
    if len(names) == 1:
        return f"{names[0]} is not held"
    if len(names) <= 3:
        return f"{', '.join(names[:-1])} and {names[-1]} are not held"
    return f"{len(names)} months in between are not held"


def round_rung(value: float) -> float | None:
    """The largest one-significant-figure number at or below |value|:
    429.7bn -> 400bn, 117.5bn -> 100bn, 34.9bn -> 30bn. None for zero."""
    n = abs(float(value))
    if n <= 0 or math.isnan(n) or math.isinf(n):
        return None
    k = math.floor(math.log10(n))
    step = 10.0 ** k
    lead = math.floor(n / step + 1e-12)
    return lead * step


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Point:
    """One published figure.

    `months` is 1 for an ordinary month. It is 2 for a combined
    January-February figure, which is anchored on February: GACC published
    one number for the two months in 2020 to 2025 and it is never split.
    `derived` marks a January recovered as (January-February cumulative minus
    February), an identity on two published figures. `printed_yoy` and
    `printed_mom` are the source's own printed rates, as fractions."""

    period: date
    value: float
    months: int = 1
    obs_ids: tuple = ()
    derived: bool = False
    printed_yoy: float | None = None
    printed_mom: float | None = None

    def __post_init__(self) -> None:
        if self.period.day != 1:
            raise ValueError(f"period must be a first-of-month date: {self.period}")
        if self.months not in (1, 2):
            raise ValueError(f"months must be 1 or 2: {self.months}")
        if self.months == 2 and self.period.month != 2:
            raise ValueError("a combined figure is anchored on February")


@dataclass(frozen=True)
class Wording:
    """How a line is named in sentences.

    `subject` is the noun phrase for the series ("China's exports to the
    EU"). For `kind='balance'` a positive value is `positive_noun` and a
    negative one `negative_noun` (China's books: surplus/deficit; the EU's
    and the UK's books, where the balance is imports minus exports:
    deficit/surplus)."""

    subject: str
    currency: str
    kind: str = "flow"
    positive_noun: str = "surplus"
    negative_noun: str = "deficit"
    holder: str = "first-release data held"
    # How the figures a computed rate rests on are named ("on rates computed
    # from ...").
    figures: str = "the stored first-release figures"
    total_note: str | None = None
    # Below this margin over the previous high (low), a record is worded "by
    # a narrow margin" with both figures.
    narrow_margin: float = NARROW_RECORD_MARGIN


class Series:
    """Monthly points for one line in one currency.

    `ytd` maps a month to the source's own published cumulative for January
    to that month (GACC prints one in every release); where present it is
    preferred to a sum of the months, because it is the published figure.
    `combined_jan_feb_release` says the source's first release of a year
    normally covers January and February together (GACC), which shapes the
    thresholds for the next release."""

    def __init__(
        self,
        points: Iterable[Point],
        *,
        kind: str = "flow",
        ytd: dict[date, Point] | None = None,
        combined_jan_feb_release: bool = False,
    ) -> None:
        if kind not in ("flow", "balance"):
            raise ValueError(f"kind must be 'flow' or 'balance': {kind!r}")
        pts = sorted(points, key=lambda p: p.period)
        by_period: dict[date, Point] = {}
        for p in pts:
            if p.period in by_period:
                raise ValueError(f"two points for {p.period}")
            by_period[p.period] = p
        for p in pts:
            if p.months == 2 and date(p.period.year, 1, 1) in by_period:
                raise ValueError(
                    f"{p.period.year} has both a January figure and a "
                    "combined January-February figure"
                )
        self.points = pts
        self.by_period = by_period
        self.kind = kind
        self.ytd = dict(ytd or {})
        self.combined_jan_feb_release = combined_jan_feb_release

    # -- coverage -----------------------------------------------------------

    def covers(self, month: date) -> bool:
        if month in self.by_period:
            return True
        if month.month == 1:
            feb = self.by_period.get(date(month.year, 2, 1))
            return feb is not None and feb.months == 2
        return False

    def jan_feb_total(self, year: int) -> tuple[float, tuple, str] | None:
        """January plus February of `year` as one figure: the combined
        release where there is one, else the published cumulative to
        February, else the sum of the two months."""
        feb = self.by_period.get(date(year, 2, 1))
        if feb is not None and feb.months == 2:
            return feb.value, tuple(feb.obs_ids), "published_combined"
        cum = self.ytd.get(date(year, 2, 1))
        if cum is not None:
            return cum.value, tuple(cum.obs_ids), "published_cumulative"
        jan = self.by_period.get(date(year, 1, 1))
        if feb is not None and jan is not None:
            ids = tuple(sorted(set(jan.obs_ids) | set(feb.obs_ids)))
            return jan.value + feb.value, ids, "sum_of_months"
        return None

    def comparator(self, point: Point, years_back: int = 1):
        """The like-for-like figure `years_back` years before `point`.
        Returns (value, period, obs_ids, how) or (None, period, (), reason)."""
        prior_period = date(point.period.year - years_back, point.period.month, 1)
        if point.months == 2:
            got = self.jan_feb_total(prior_period.year)
            if got is None:
                return None, prior_period, (), "missing"
            return got[0], prior_period, got[1], got[2]
        prior = self.by_period.get(prior_period)
        if prior is None:
            reason = "missing"
            if prior_period.month == 1 and self.covers(prior_period):
                reason = "combined_release"
            return None, prior_period, (), reason
        if prior.months != 1:
            return None, prior_period, (), "combined_release"
        return prior.value, prior_period, tuple(prior.obs_ids), "published"

    def cumulative(self, year: int, month: int) -> tuple[float, tuple, str] | None:
        """January to `month` of `year`: the published cumulative where held,
        else the sum of the months when every one of them is covered."""
        cum = self.ytd.get(date(year, month, 1))
        if cum is not None:
            return cum.value, tuple(cum.obs_ids), "published_cumulative"
        total = 0.0
        ids: set = set()
        m = 1
        while m <= month:
            p = self.by_period.get(date(year, m, 1))
            if p is None:
                if m == 1:
                    feb = self.by_period.get(date(year, 2, 1))
                    if feb is not None and feb.months == 2 and month >= 2:
                        total += feb.value
                        ids |= set(feb.obs_ids)
                        m = 3
                        continue
                return None
            if p.months == 2:
                # Reached only when January was a separate point, which the
                # constructor forbids alongside a combined figure.
                return None
            total += p.value
            ids |= set(p.obs_ids)
            m += 1
        return total, tuple(sorted(ids)), "sum_of_months"


@dataclass(frozen=True)
class _Item:
    """A comparable entry in a scan: `cmp` is the value to compare (for a
    combined figure, its monthly mean), `value` what was published."""

    period: date
    months: int
    cmp: float
    value: float
    obs_ids: tuple


def _scan_since(earlier: list[_Item], anchor_value: float, direction: str,
                *, nonneg: bool = False):
    """Walk back from the anchor to the most recent entry that beats it.

    A combined January-February entry stops the scan when its monthly mean
    already beats (or equals) the anchor: one of the two months was then at
    least that high (or low). Otherwise it cannot be compared month by month
    and is skipped and reported, with one exception that is arithmetic, not
    judgement: when the values cannot be negative (`nonneg`, a flow) and the
    two months TOGETHER are no higher than the anchor, neither month alone
    can have been higher, so the block is no obstacle to a "highest since"
    and is not reported. (No such bound exists for a low, or for a balance.)
    Returns (stop, ties, skipped)."""
    if direction == "high":
        def beats(a: float, b: float) -> bool:
            return a > b
    else:
        def beats(a: float, b: float) -> bool:
            return a < b
    stop = None
    ties: list[_Item] = []
    skipped: list[_Item] = []
    for it in sorted(earlier, key=lambda i: i.period, reverse=True):
        if it.months == 1:
            if beats(it.cmp, anchor_value):
                stop = it
                break
            if it.cmp == anchor_value:
                ties.append(it)
        else:
            if beats(it.cmp, anchor_value) or it.cmp == anchor_value:
                stop = it
                break
            if direction == "high" and nonneg and it.value <= anchor_value:
                continue
            skipped.append(it)
    return stop, ties, skipped


def _evidence(period: date, value: float, obs_ids, role: str, *, months: int = 1) -> dict:
    return {
        "role": role,
        "period": period.isoformat(),
        "months": months,
        "value": value,
        "obs_ids": sorted(set(obs_ids)),
    }


# ---------------------------------------------------------------------------
# The engine
# ---------------------------------------------------------------------------


class _Calc:
    def __init__(self, series: Series, anchor: Point, wording: Wording) -> None:
        self.s = series
        self.a = anchor
        self.w = wording
        self.before = [p for p in series.points if p.period < anchor.period]
        self.upto = self.before + [anchor]
        self.first = self.upto[0].period
        self.window_first_month = (
            date(self.first.year, 1, 1) if self.upto[0].months == 2 else self.first
        )
        self.rate_basis = self._choose_rate_basis()
        self._rates = self._rate_table()

    # -- wording helpers ----------------------------------------------------

    def money(self, v: float) -> str:
        return fmt_money(v, self.w.currency)

    def noun_for(self, v: float) -> str:
        return self.w.positive_noun if v >= 0 else self.w.negative_noun

    def describe(self, v: float) -> str:
        """A value in words: '$34.9bn' for a flow, 'a surplus of $34.9bn'
        for a balance."""
        if self.s.kind == "balance":
            return f"a {self.noun_for(v)} of {self.money(v)}"
        return self.money(v)

    def held_since(self) -> str:
        return f"{self.w.holder} since {fmt_month(self.window_first_month)}"

    def window_months(self) -> int:
        return months_between(self.window_first_month, self.a.period) + 1

    # -- rates --------------------------------------------------------------

    def _computed_yoy(self, p: Point) -> dict | None:
        prior, prior_period, prior_ids, how = self.s.comparator(p, 1)
        if prior is None:
            return {"pct": None, "abs": None, "prior_value": None,
                    "prior_period": prior_period.isoformat(), "reason": how,
                    "prior_obs_ids": []}
        pct = None
        reason = None
        if prior == 0:
            reason = "zero_prior"
        elif self.s.kind == "balance" and (prior > 0) != (p.value > 0):
            # A percentage change across a change of sign is not a
            # meaningful number; the absolute change is given instead.
            reason = "sign_change"
        else:
            pct = (p.value - prior) / abs(prior)
        return {"pct": pct, "abs": p.value - prior, "prior_value": prior,
                "prior_period": prior_period.isoformat(), "reason": reason,
                "prior_how": how, "prior_obs_ids": sorted(set(prior_ids))}

    def _choose_rate_basis(self) -> str:
        """'printed' only when every published point up to the anchor carries
        the source's printed rate; one missing month and the whole comparison
        falls back to rates computed from the stored figures.

        A derived January (cumulative minus February) is not a published
        point and has no printed rate, so it does not count against the
        printed basis: it simply has no rate there, as it has none on the
        computed basis either (its year-earlier January sits inside a
        combined figure). Without this exception one derived January, which
        2026 has, would rule out GACC's printed rates for every later month."""
        if self.s.kind != "flow":
            return "computed"
        published = [p for p in self.upto if not p.derived]
        if published and all(p.printed_yoy is not None for p in published):
            return "printed"
        return "computed"

    def _rate_table(self) -> dict[date, float | None]:
        out: dict[date, float | None] = {}
        for p in self.upto:
            if self.rate_basis == "printed":
                out[p.period] = p.printed_yoy
            else:
                got = self._computed_yoy(p)
                out[p.period] = got["pct"] if got else None
        return out

    # -- blocks -------------------------------------------------------------

    def level_block(self) -> dict:
        a = self.a
        block = {
            "period": a.period.isoformat(),
            "months": a.months,
            "value": a.value,
            "obs_ids": sorted(set(a.obs_ids)),
            "derived": a.derived,
            "text": self.describe(a.value),
        }
        if self.s.kind == "balance":
            block["noun"] = self.noun_for(a.value)
        return block

    def mom_block(self) -> dict | None:
        a = self.a
        if a.months != 1:
            return None
        prev_period = month_add(a.period, -1)
        prev = self.s.by_period.get(prev_period)
        out: dict[str, Any] = {
            "prev_period": prev_period.isoformat(),
            "printed_pct": a.printed_mom,
        }
        if prev is None or prev.months != 1:
            out.update({"prev_value": None, "abs": None, "pct": None,
                        "reason": "combined_release" if self.s.covers(prev_period) else "missing",
                        "prev_obs_ids": []})
            return out
        pct = None
        if prev.value != 0 and not (
            self.s.kind == "balance" and (prev.value > 0) != (a.value > 0)
        ):
            pct = (a.value - prev.value) / abs(prev.value)
        out.update({"prev_value": prev.value, "abs": a.value - prev.value,
                    "pct": pct, "prev_obs_ids": sorted(set(prev.obs_ids)),
                    "prev_derived": prev.derived})
        return out

    def yoy_block(self) -> dict:
        a = self.a
        got = self._computed_yoy(a) or {}
        got["printed_pct"] = a.printed_yoy
        got["basis_used_for_comparisons"] = self.rate_basis
        return got

    def yoy_previous_block(self) -> dict | None:
        """The rate one period earlier, on the same basis as the anchor's:
        'up 30.2% after 35.2% in October'."""
        if not self.before:
            return None
        prev = self.before[-1]
        if months_between(prev.period, self.a.period) != 1:
            return None
        computed = self._computed_yoy(prev)
        return {
            "period": prev.period.isoformat(),
            "months": prev.months,
            "pct": computed["pct"] if computed else None,
            "printed_pct": prev.printed_yoy,
            "obs_ids": sorted(set(prev.obs_ids)),
        }

    def cumulative_block(self) -> dict | None:
        a = self.a
        cur = self.s.cumulative(a.period.year, a.period.month)
        if cur is None:
            return None
        prior = self.s.cumulative(a.period.year - 1, a.period.month)
        pct = None
        if prior is not None and prior[0] != 0 and not (
            self.s.kind == "balance" and (prior[0] > 0) != (cur[0] > 0)
        ):
            pct = (cur[0] - prior[0]) / abs(prior[0])
        printed = None
        pub = self.s.ytd.get(a.period)
        if pub is not None:
            printed = pub.printed_yoy
        return {
            "months": a.period.month,
            "value": cur[0],
            "how": cur[2],
            "obs_ids": sorted(set(cur[1])),
            "prior_value": prior[0] if prior else None,
            "prior_how": prior[2] if prior else None,
            "prior_obs_ids": sorted(set(prior[1])) if prior else [],
            "pct": pct,
            "printed_pct": printed,
        }

    def _trailing_sum(self, end: date, n: int = 12) -> float | None:
        """Sum of the `n` calendar months ending at `end`, or None when a
        month is not held or the window would cut a combined
        January-February figure in half."""
        total = 0.0
        k = 0
        while k < n:
            m = month_add(end, -k)
            p = self.s.by_period.get(m)
            if p is None:
                feb = self.s.by_period.get(date(m.year, 2, 1)) if m.month == 1 else None
                if feb is not None and feb.months == 2 and k > 0:
                    # January sits inside the combined figure already added.
                    k += 1
                    continue
                return None
            if p.months == 2 and k == n - 1:
                return None
            total += p.value
            k += 1
        return total

    def rolling_block(self) -> dict | None:
        """The twelve months ending at the anchor against the twelve before:
        the slow figure that gives a single month its context. A sum of the
        monthly figures in `series`, so it is cited by its month range."""
        a = self.a
        cur = self._trailing_sum(a.period)
        if cur is None:
            return None
        prior = self._trailing_sum(month_add(a.period, -12))
        pct = None
        if prior is not None and prior != 0 and not (
            self.s.kind == "balance" and (prior > 0) != (cur > 0)
        ):
            pct = (cur - prior) / abs(prior)
        return {
            "months": 12,
            "start": month_add(a.period, -11).isoformat(),
            "end": a.period.isoformat(),
            "value": cur,
            "prior_value": prior,
            "abs": (cur - prior) if prior is not None else None,
            "pct": pct,
            "how": "sum_of_months",
        }

    # -- facts: extremes ----------------------------------------------------

    def _missing_between(self, start_exclusive: date, end_exclusive: date) -> list[str]:
        out = []
        m = month_add(start_exclusive, 1)
        while m < end_exclusive:
            if not self.s.covers(m):
                out.append(m.isoformat())
            m = month_add(m, 1)
        return out

    def _month_words(self, period: date) -> str:
        """A month named in a claim. A derived January is marked, because
        the source never published it: 'January 2026 (derived: the two-month
        total minus February)'."""
        p = self.s.by_period.get(period)
        if p is not None and p.derived:
            return f"{fmt_month(period)} (derived: the two-month total minus February)"
        return fmt_month(period)

    def _extreme_words(self, direction: str) -> str:
        if self.s.kind == "balance":
            noun = self.noun_for(self.a.value)
            if self.a.value >= 0:
                adj = "largest" if direction == "high" else "smallest"
            else:
                adj = "largest" if direction == "low" else "smallest"
            return f"{adj} monthly {noun}"
        return f"{'highest' if direction == 'high' else 'lowest'} monthly figure"

    def _suffixes(self, ties, skipped, missing) -> str:
        bits = []
        if ties:
            bits.append(f"matching {fmt_month(ties[0].period)}")
        if skipped:
            years = ", ".join(str(i.period.year) for i in sorted(skipped, key=lambda i: i.period))
            bits.append(
                "the combined January-February figures for "
                f"{years} cannot be compared month by month"
            )
        if missing:
            bits.append(missing_months_words(missing))
        return ("; " + "; ".join(bits)) if bits else ""

    def level_extremes(self) -> list[dict]:
        a = self.a
        if a.months != 1 or not self.before:
            return []
        items = [
            _Item(p.period, p.months, p.value / p.months, p.value, tuple(p.obs_ids))
            for p in self.before
        ]
        singles = [i for i in items if i.months == 1]
        out = []
        for direction in ("high", "low"):
            stop, ties, skipped = _scan_since(
                items, a.value, direction, nonneg=self.s.kind == "flow")
            window_record = stop is None
            if window_record:
                span = self.window_months()
                missing = self._missing_between(month_add(self.window_first_month, -1), a.period)
            else:
                span = months_between(stop.period, a.period)
                missing = self._missing_between(stop.period, a.period)
            # A month that equals the anchor is not beaten by it, so the scan
            # passes it. But the level was last reached then, and that is how
            # rare this month is, however long ago a higher (lower) one was.
            # Without this a flat series sets a "record" every month.
            rarity = months_between(ties[0].period, a.period) if ties else span
            if rarity < MIN_STORE_SPAN_MONTHS:
                continue
            tied_record = window_record and bool(ties)
            if direction == "high":
                better = sum(1 for i in singles if i.cmp > a.value)
            else:
                better = sum(1 for i in singles if i.cmp < a.value)
            runner = None
            if singles:
                pick = max if direction == "high" else min
                r = pick(singles, key=lambda i: i.cmp)
                runner = {"period": r.period.isoformat(), "value": r.value,
                          "obs_ids": sorted(set(r.obs_ids))}
            words = self._extreme_words(direction)
            evidence = [_evidence(a.period, a.value, a.obs_ids, "anchor")]
            narrow = False
            margin = None
            if window_record:
                long_enough = self.window_months() >= MIN_WINDOW_FOR_RECORD_MONTHS
                if long_enough:
                    text = f"the {words} in {self.held_since()}"
                else:
                    text = f"the {words} in the {self.window_months()} months of data held"
                core = text
                if tied_record:
                    # Equal to the highest (lowest) figure held: a joint
                    # record, worded as one, and never "by a narrow margin".
                    others = len(ties) - 1
                    also = self._month_words(ties[0].period)
                    if others:
                        also += f" and {others} earlier month{'s' if others != 1 else ''}"
                    text = core = f"equal to {text} (matching {also})"
                    evidence.append(_evidence(ties[0].period, ties[0].value,
                                              ties[0].obs_ids, "equals"))
                elif runner is not None:
                    label = "high" if direction == "high" else "low"
                    runner_month = self._month_words(date.fromisoformat(runner["period"]))
                    if runner["value"]:
                        margin = abs(a.value - runner["value"]) / abs(runner["value"])
                    narrow = margin is not None and margin < self.w.narrow_margin
                    if narrow:
                        # Print both figures at the first precision that
                        # tells them apart (the usual one, then one and two
                        # more decimal places); say so when none does.
                        now_words = was_words = ""
                        for extra in (0, 1, 2):
                            now_words = fmt_money(a.value, self.w.currency, extra=extra)
                            was_words = fmt_money(runner["value"], self.w.currency, extra=extra)
                            if now_words != was_words:
                                break
                        core += ", by a narrow margin"
                        if now_words != was_words:
                            text = f"{core}: {now_words} against {was_words} in {runner_month}"
                        else:
                            text = (f"{core}: within {margin * 100:.2f}% of the previous "
                                    f"{label}, in {runner_month}")
                    elif self.s.kind == "balance":
                        text += (f"; the previous {label} was {self.describe(runner['value'])} "
                                 f"in {runner_month}")
                    else:
                        text += (f"; the previous {label} was {self.money(runner['value'])} "
                                 f"in {runner_month}")
                    evidence.append(_evidence(date.fromisoformat(runner["period"]),
                                              runner["value"], runner["obs_ids"], "previous_extreme"))
                notable = long_enough and (not tied_record or rarity >= NOTABLE_SPAN_MONTHS)
            else:
                if stop.months == 2:
                    text = (
                        f"the {words} since at least the combined January-February "
                        f"{stop.period.year} figure (a monthly average of {self.describe(stop.cmp)})"
                    )
                else:
                    text = f"the {words} since {self._month_words(stop.period)} ({self.describe(stop.value)})"
                core = text
                evidence.append(_evidence(stop.period, stop.value, stop.obs_ids,
                                          "last_beaten_by", months=stop.months))
                notable = rarity >= NOTABLE_SPAN_MONTHS
            # `text` is the whole claim with every qualification. `text_short`
            # leaves out the two notes that are normally the same for every
            # line of a source: the combined January-February figures and the
            # months not held. A page states each once (from `not_comparable`
            # and `missing_months`) instead of in every sentence. `text_core`
            # is the claim alone (no runner-up), for a sentence that already
            # carries several figures.
            # A joint record already names the month it matches.
            shown_ties = [] if tied_record else ties
            text_short = text + self._suffixes(shown_ties, [], [])
            text_core = core + self._suffixes(shown_ties, [], [])
            text += self._suffixes(shown_ties, skipped, missing)
            out.append({
                "kind": "extreme",
                "direction": direction,
                "since": None if window_record else stop.period.isoformat(),
                "since_value": None if window_record else stop.value,
                "since_is_combined": bool(stop is not None and stop.months == 2),
                "window_record": window_record,
                "tied": bool(ties),
                "window_start": self.window_first_month.isoformat(),
                "months_span": span,
                "rarity_months": rarity,
                "rank": better + 1,
                "n_compared": len(singles) + 1,
                "runner_up": runner,
                "ties": [i.period.isoformat() for i in ties],
                "not_comparable": [i.period.isoformat() for i in skipped],
                "missing_months": missing,
                "narrow": bool(narrow),
                "margin_pct": margin if window_record else None,
                "notable": bool(notable),
                "text": text,
                "text_short": text_short,
                "text_core": text_core,
                "evidence": evidence,
            })
        return out

    def same_month_extremes(self) -> list[dict]:
        """'The lowest October in data held': the anchor against the same
        calendar month of earlier years. A combined January-February anchor
        is compared with the January-February totals of other years."""
        a = self.a
        items: list[_Item] = []
        not_comparable: list[int] = []
        first_year = self.window_first_month.year
        for year in range(first_year, a.period.year):
            if a.months == 2:
                got = self.s.jan_feb_total(year)
                if got is None:
                    continue
                items.append(_Item(date(year, 2, 1), 1, got[0], got[0], got[1]))
            else:
                p = self.s.by_period.get(date(year, a.period.month, 1))
                if p is None:
                    if a.period.month == 1 and self.s.covers(date(year, 1, 1)):
                        not_comparable.append(year)
                    continue
                if p.months != 1:
                    not_comparable.append(year)
                    continue
                items.append(_Item(p.period, 1, p.value, p.value, tuple(p.obs_ids)))
        n_years = len(items) + 1
        if n_years < MIN_YEARS_SAME_MONTH:
            return []
        if a.months == 2:
            name = "January-February total"
        else:
            name = _MONTH_NAMES[a.period.month - 1]
        out = []
        for direction in ("high", "low"):
            stop, ties, _ = _scan_since(items, a.value, direction)
            if stop is not None:
                gap_years = a.period.year - stop.period.year
                if gap_years < 3:
                    continue
            # The same level in a recent year is not rare either (see
            # level_extremes): a year that equals the anchor counts as the
            # last time the level was reached.
            if ties and a.period.year - ties[0].period.year < 3:
                continue
            if self.s.kind == "balance":
                noun = self.noun_for(a.value)
                if a.value >= 0:
                    adj = "largest" if direction == "high" else "smallest"
                else:
                    adj = "largest" if direction == "low" else "smallest"
                words = f"{adj} {name} {noun}" if a.months == 1 else f"{adj} {noun} for January and February together"
            else:
                adj = "highest" if direction == "high" else "lowest"
                words = f"{adj} {name}"
            evidence = [_evidence(a.period, a.value, a.obs_ids, "anchor", months=a.months)]
            if stop is None and ties:
                text = (f"equal to the {words} in {self.held_since()} "
                        f"({n_years} years compared, matching {ties[0].period.year})")
            elif stop is None:
                text = f"the {words} in {self.held_since()} ({n_years} years compared)"
            else:
                text = f"the {words} since {stop.period.year} ({self.describe(stop.value)})"
                evidence.append(_evidence(stop.period, stop.value, stop.obs_ids, "last_beaten_by"))
                if ties:
                    text += f"; matching {ties[0].period.year}"
            if not_comparable:
                yrs = ", ".join(str(y) for y in not_comparable)
                text += f"; {yrs} excluded because January and February were published as one figure"
            out.append({
                "kind": "same_month_extreme",
                "direction": direction,
                "since_year": None if stop is None else stop.period.year,
                "since_value": None if stop is None else stop.value,
                "window_record": stop is None,
                "tied": bool(ties),
                "years_compared": n_years,
                "not_comparable_years": not_comparable,
                "rarity_months": 12 * (n_years if stop is None else a.period.year - stop.period.year),
                "notable": stop is None,
                "text": text,
                "evidence": evidence,
            })
        return out

    def rate_extremes(self) -> list[dict]:
        """'The fastest growth since May 2021', on one rate basis throughout.
        Flows only: a growth rate of a balance is not a stable quantity."""
        if self.s.kind != "flow":
            return []
        a = self.a
        if a.months != 1:
            # A combined figure's rate sits between its two months' rates,
            # so "the fastest since" is not a clean claim for it.
            return []
        r = self._rates.get(a.period)
        if r is None:
            return []
        items = []
        for p in self.before:
            pr = self._rates.get(p.period)
            if pr is None:
                continue
            items.append(_Item(p.period, p.months, pr, pr, tuple(p.obs_ids)))
        if not items:
            return []
        first_rate_period = min(i.period for i in items)
        rate_window = months_between(first_rate_period, a.period) + 1
        out = []
        for direction in ("high", "low"):
            stop, ties, _skipped = _scan_since(
                # A combined figure's rate is a weighted mean of its two
                # months' rates (weights: the positive year-earlier values),
                # so the same mean rule applies; `cmp` is the rate itself.
                items, r, direction,
            )
            window_record = stop is None
            span = rate_window if window_record else months_between(stop.period, a.period)
            # As for levels: an equal rate is the last time this rate was
            # reached. Printed rates carry one decimal, so ties are ordinary.
            rarity = months_between(ties[0].period, a.period) if ties else span
            if rarity < MIN_STORE_SPAN_MONTHS:
                continue
            if direction == "high":
                words = "fastest year-on-year growth" if r > 0 else "smallest year-on-year fall"
            else:
                words = "steepest year-on-year fall" if r < 0 else "slowest year-on-year growth"
            basis_words = (
                "on the source's printed rates" if self.rate_basis == "printed"
                else f"on rates computed from {self.w.figures}"
            )
            evidence = [_evidence(a.period, a.value, a.obs_ids, "anchor", months=a.months)]
            if window_record:
                long_enough = rate_window >= MIN_WINDOW_FOR_RECORD_MONTHS
                text = (
                    f"the {words} in rates held since {fmt_month(first_rate_period)} "
                    f"({basis_words})"
                    if long_enough else
                    f"the {words} in the {rate_window} months of rates held ({basis_words})"
                )
                if ties:
                    text = f"equal to {text}, matching {fmt_month(ties[0].period)}"
                notable = long_enough and (not ties or rarity >= NOTABLE_SPAN_MONTHS)
            else:
                moved = "up" if stop.cmp >= 0 else "down"
                if stop.months == 2:
                    when = f"the combined January-February {stop.period.year} figure"
                else:
                    when = fmt_month(stop.period)
                text = f"the {words} since {when} ({moved} {fmt_pct(stop.cmp)}, {basis_words})"
                evidence.append(_evidence(stop.period, stop.value, stop.obs_ids,
                                          "last_beaten_by", months=stop.months))
                notable = rarity >= NOTABLE_SPAN_MONTHS
                if ties:
                    text += f"; matching {fmt_month(ties[0].period)}"
            out.append({
                "kind": "rate_extreme",
                "direction": direction,
                "rate": r,
                "rate_basis": self.rate_basis,
                "since": None if window_record else stop.period.isoformat(),
                "since_rate": None if window_record else stop.cmp,
                "window_record": window_record,
                "tied": bool(ties),
                "window_start": first_rate_period.isoformat(),
                "months_span": span,
                "rarity_months": rarity,
                "ties": [i.period.isoformat() for i in ties],
                "notable": bool(notable),
                "text": text,
                "evidence": evidence,
            })
        return out

    # -- facts: streaks -----------------------------------------------------

    def _runs(self, signs: list[tuple[Point, int | None]]):
        """`signs` newest first. Returns (run, previous_run), each a dict or
        None: the run that includes the anchor and the one before it."""
        def take(start: int):
            if start >= len(signs):
                return None, start
            p0, s0 = signs[start]
            if not s0:
                return None, start
            periods, months = 0, 0
            i = start
            truncated = False
            started = p0.period
            expected = p0.period
            while i < len(signs):
                p, s = signs[i]
                if p.period != expected:
                    truncated = True
                    break
                if s is None:
                    truncated = True
                    break
                if s != s0:
                    break
                periods += 1
                months += p.months
                started = p.period
                expected = month_add(p.period, -p.months)
                i += 1
            else:
                truncated = True
            return {"sign": s0, "periods": periods, "months": months,
                    "truncated": truncated, "started": started.isoformat()}, i
        run, nxt = take(0)
        if run is None:
            return None, None
        prev, _ = take(nxt) if not run["truncated"] else (None, nxt)
        return run, prev

    def streak_facts(self) -> list[dict]:
        a = self.a
        newest_first = list(reversed(self.upto))
        if self.s.kind == "flow":
            signs = []
            for p in newest_first:
                r = self._rates.get(p.period)
                signs.append((p, None if r is None else (1 if r > 0 else (-1 if r < 0 else 0))))
            run, prev = self._runs(signs)
            if run is None:
                return []
            up, down = "rise", "fall"
            word = up if run["sign"] > 0 else down
            all_single = run["months"] == run["periods"]
            evidence = [_evidence(a.period, a.value, a.obs_ids, "anchor", months=a.months)]
            if run["periods"] >= 2:
                least = "at least " if run["truncated"] else ""
                unit = "monthly " if all_single else ""
                text = (f"{least}the {ordinal(run['periods'])} consecutive {unit}{word} "
                        "on a year earlier")
                if not all_single:
                    text += f" (covering {run['months']} months, with January and February published together)"
                return [{
                    "kind": "streak", "state": "run", "direction": word,
                    "periods": run["periods"], "months": run["months"],
                    "truncated": run["truncated"], "started": run["started"],
                    "rate_basis": self.rate_basis,
                    "rarity_months": run["months"],
                    "notable": run["periods"] >= NOTABLE_STREAK_PERIODS,
                    "text": text, "evidence": evidence,
                }]
            if prev is not None and prev["periods"] >= 2:
                prev_word = (up if prev["sign"] > 0 else down) + "s"
                least = "at least " if prev["truncated"] else ""
                text = (f"the first {word} on a year earlier after {least}"
                        f"{prev['periods']} consecutive {prev_word}")
                if prev["months"] != prev["periods"]:
                    text += f" (covering {prev['months']} months)"
                return [{
                    "kind": "streak", "state": "break", "direction": word,
                    "periods": 1, "months": a.months,
                    "previous_run": prev, "rate_basis": self.rate_basis,
                    "rarity_months": prev["months"],
                    "notable": prev["periods"] >= NOTABLE_BREAK_AFTER,
                    "text": text, "evidence": evidence,
                }]
            return []
        # Balance: runs of the same sign (a surplus or a deficit), reported
        # only when the sign has changed within the window.
        signs = [(p, 1 if p.value > 0 else (-1 if p.value < 0 else 0)) for p in newest_first]
        run, prev = self._runs(signs)
        if run is None or prev is None or run["periods"] > 12:
            return []
        noun = self.w.positive_noun if run["sign"] > 0 else self.w.negative_noun
        prev_noun = self.w.positive_noun if prev["sign"] > 0 else self.w.negative_noun
        evidence = [_evidence(a.period, a.value, a.obs_ids, "anchor", months=a.months)]
        if run["periods"] == 1:
            least = "at least " if prev["truncated"] else ""
            plural = "es" if prev_noun.endswith("s") else "s"
            text = (f"the first {noun} after {least}{prev['periods']} consecutive "
                    f"{prev_noun}{plural if prev['periods'] != 1 else ''}")
            notable = prev["periods"] >= NOTABLE_BREAK_AFTER
            rarity = prev["months"]
        else:
            text = f"the {ordinal(run['periods'])} consecutive monthly {noun}"
            notable = run["periods"] >= NOTABLE_STREAK_PERIODS
            rarity = run["months"]
        return [{
            "kind": "streak", "state": "break" if run["periods"] == 1 else "run",
            "direction": noun, "periods": run["periods"], "months": run["months"],
            "previous_run": prev, "rarity_months": rarity,
            "notable": bool(notable), "text": text, "evidence": evidence,
        }]

    # -- facts: counts, two-year, running total -----------------------------

    def count_above_fact(self) -> list[dict]:
        a = self.a
        if a.months != 1 or a.value == 0:
            return []
        rung = round_rung(a.value)
        if rung is None:
            return []
        sign = 1 if a.value > 0 else -1
        singles = [p for p in self.upto if p.months == 1]
        hits = [p for p in singles if (p.value * sign) >= rung]
        blocks = [p for p in self.upto if p.months == 2]
        count = len(hits)
        if count > COUNT_ABOVE_MAX_STORED:
            return []
        in_year = [p for p in hits if p.period.year == a.period.year]
        earlier_hits = [p for p in hits if p.period < a.period]
        rung_words = fmt_money(rung, self.w.currency, trim=True)
        if self.s.kind == "balance":
            what = f"monthly {self.noun_for(a.value)} above {rung_words}"
        else:
            what = f"month above {rung_words}"
        text = f"the {ordinal(count)} {what} in {self.held_since()}"
        if count > 1 and len(in_year) != count:
            text += f", and the {ordinal(len(in_year))} in {a.period.year}"
        if blocks:
            text += "; combined January-February figures are not counted"
        evidence = [_evidence(a.period, a.value, a.obs_ids, "anchor")]
        for p in earlier_hits[-3:]:
            evidence.append(_evidence(p.period, p.value, p.obs_ids, "earlier_occasion"))
        return [{
            "kind": "count_above",
            "threshold": rung * sign,
            "count": count,
            "count_in_year": len(in_year),
            "occasions": [p.period.isoformat() for p in hits],
            "blocks_not_counted": [p.period.isoformat() for p in blocks],
            "rarity_months": self.window_months() // max(count, 1),
            "notable": count <= COUNT_ABOVE_NOTABLE,
            "text": text,
            "evidence": evidence,
        }]

    def two_year_block(self) -> dict | None:
        a = self.a
        if self.s.kind != "flow":
            return None
        p12, per12, ids12, _ = self.s.comparator(a, 1)
        p24, per24, ids24, _ = self.s.comparator(a, 2)
        if p12 is None or p24 is None or p12 <= 0 or p24 <= 0:
            return None
        return {
            "prior_period": per24.isoformat(),
            "prior_value": p24,
            "prior_obs_ids": sorted(set(ids24)),
            "middle_period": per12.isoformat(),
            "middle_value": p12,
            "middle_obs_ids": sorted(set(ids12)),
            "pct": (a.value - p24) / p24,
            "leg_now_pct": (a.value - p12) / p12,
            "leg_prior_pct": (p12 - p24) / p24,
        }

    def two_year_fact(self, block: dict | None) -> list[dict]:
        if block is None:
            return []
        now, prior, both = block["leg_now_pct"], block["leg_prior_pct"], block["pct"]
        if abs(both) < 0.005:
            tail = "level with two years earlier"
        else:
            tail = f"{fmt_pct(both)} {'above' if both > 0 else 'below'} the level of two years earlier"
        # A leg that prints as 0.0% is neither a rise nor a fall.
        flat = 0.0005
        now_words = ("unchanged on a year earlier" if abs(now) < flat else
                     f"{'up' if now > 0 else 'down'} {fmt_pct(now)} on a year earlier")
        prior_words = ("no change the year before" if abs(prior) < flat else
                       f"a {fmt_pct(prior)} {'rise' if prior > 0 else 'fall'} the year before")
        text = f"{now_words} after {prior_words}: {tail}"
        base_effect = (
            (now > 0) != (prior > 0)
            and abs(now) >= TWO_YEAR_BASE_EFFECT_LEG
            and abs(prior) >= TWO_YEAR_BASE_EFFECT_LEG
        )
        a = self.a
        return [{
            "kind": "two_year",
            "pct": both, "leg_now_pct": now, "leg_prior_pct": prior,
            "base_effect": bool(base_effect),
            "rarity_months": 0,
            "notable": bool(base_effect),
            "text": text,
            "evidence": [
                _evidence(a.period, a.value, a.obs_ids, "anchor", months=a.months),
                _evidence(date.fromisoformat(block["middle_period"]), block["middle_value"],
                          block["middle_obs_ids"], "year_earlier", months=a.months),
                _evidence(date.fromisoformat(block["prior_period"]), block["prior_value"],
                          block["prior_obs_ids"], "two_years_earlier", months=a.months),
            ],
        }]

    def running_total(self) -> dict | None:
        """January to the anchor month against complete earlier years."""
        a = self.a
        cur = self.s.cumulative(a.period.year, a.period.month)
        if cur is None:
            return None
        full: dict[int, tuple[float, tuple, str]] = {}
        same: dict[int, tuple[float, tuple, str]] = {}
        for year in range(self.window_first_month.year, a.period.year):
            got = self.s.cumulative(year, 12)
            if got is not None:
                full[year] = got
            sp = self.s.cumulative(year, a.period.month)
            if sp is not None:
                same[year] = sp
        positive = cur[0] >= 0
        pick = max if positive else min
        out: dict[str, Any] = {
            "year": a.period.year,
            "months": a.period.month,
            "value": cur[0],
            "how": cur[2],
            "obs_ids": sorted(set(cur[1])),
            "full_years": {str(y): v[0] for y, v in sorted(full.items())},
            "same_period": {str(y): v[0] for y, v in sorted(same.items())},
        }
        if same:
            if positive:
                better = sum(1 for v in same.values() if v[0] > cur[0])
            else:
                better = sum(1 for v in same.values() if v[0] < cur[0])
            out["same_period_rank"] = better + 1
            out["same_period_years"] = len(same) + 1
        if full:
            rec_year = pick(full, key=lambda y: full[y][0])
            rec = full[rec_year]
            exceeded = cur[0] > rec[0] if positive else cur[0] < rec[0]
            out.update({
                "record_year": rec_year,
                "record_value": rec[0],
                "record_how": rec[2],
                "record_obs_ids": sorted(set(rec[1])),
                "share_of_record": (cur[0] / rec[0]) if rec[0] else None,
                "needed": rec[0] - cur[0],
                "months_left": 12 - a.period.month,
                "exceeded": bool(exceeded),
            })
            if a.period.month == 12:
                if positive:
                    better = sum(1 for v in full.values() if v[0] > cur[0])
                else:
                    better = sum(1 for v in full.values() if v[0] < cur[0])
                out["full_year_rank"] = better + 1
                out["full_years_compared"] = len(full) + 1
            else:
                # What the same remaining months came to a year earlier: the
                # yardstick that makes "needs more than X" readable.
                last_full = full.get(a.period.year - 1)
                last_same = same.get(a.period.year - 1)
                if last_full is not None and last_same is not None:
                    out["remaining_months_last_year"] = last_full[0] - last_same[0]
        return out

    def running_total_fact(self, rt: dict | None) -> list[dict]:
        if rt is None or "record_year" not in rt:
            return []
        a = self.a
        cur = rt["value"]
        rec = rt["record_value"]
        year = rt["year"]
        if (rec > 0) != (cur > 0):
            # A surplus so far against record years of deficit (or the
            # reverse): there is no like-for-like record to measure against.
            return []
        if self.s.kind == "balance":
            noun = self.noun_for(cur)
            thing = f"a {noun} of {self.money(cur)}"
            rec_words = f"the full-year record {noun} of {self.money(rec)} in {rt['record_year']}"
            biggest = "largest"
        else:
            thing = self.money(cur)
            rec_words = f"the full-year record of {self.money(rec)} in {rt['record_year']}"
            biggest = "highest"
        note = f" ({self.w.total_note})" if self.w.total_note else ""
        span = "January" if a.period.month == 1 else f"January to {_MONTH_NAMES[a.period.month - 1]}"
        if a.period.month == 12:
            rank = rt.get("full_year_rank", 1)
            n = rt.get("full_years_compared", 1)
            if rank == 1:
                text = (f"{thing} for {year}, the {biggest} full-year total in "
                        f"{self.w.holder} since {self.window_first_month.year}, "
                        f"above {self.money(rec)} in {rt['record_year']}{note}")
            else:
                text = (f"{thing} for {year}, the {ordinal(rank)}-{biggest} full-year total "
                        f"of the {n} years held; the record is {self.money(rec)} "
                        f"in {rt['record_year']}{note}")
            notable = True
            notable_reason = "full_year"
        elif rt["exceeded"]:
            text = (f"{thing} for {span} {year}, already above {rec_words}{note}")
            notable = True
            notable_reason = "record_passed"
        else:
            share = rt.get("share_of_record") or 0.0
            left = rt["months_left"]
            need = self.money(rt["needed"])
            if left == 1:
                tail = f"December needs more than {need} to pass it"
            else:
                tail = f"the remaining {left} months need more than {need} between them to pass it"
            last = rt.get("remaining_months_last_year")
            if last is not None:
                # "Added", not "was": for GACC this is the difference between
                # two published cumulatives, which is not exactly the month's
                # own first figure because the later cumulative carries
                # revisions (December 2025: $113.1bn added, against a first
                # monthly figure of $114.1bn).
                when = f"December {year - 1}" if left == 1 else f"the same months of {year - 1}"
                tail += f"; {when} added {self.money(last)}"
            share_words = f"{share * 100:.0f}%"
            if share < 1 and share_words == "100%":
                # Short of the record, however narrowly: a rounded "100%"
                # beside "needs more than X to pass it" contradicts itself.
                share_words = "just under 100%"
            text = (f"{thing} for {span} {year}, {share_words} of {rec_words}; {tail}{note}")
            # Notable when the total is already close to the record, or, late
            # in the year, when the same remaining months a year earlier would
            # be enough to pass it (89% with two months left can be nearer a
            # record than 95% with one). The second test is arithmetic on
            # stored figures, not a forecast, and the sentence states both
            # numbers; it is limited to the last months of the year because
            # early in the year it says little more than "last year was big".
            sign = 1.0 if cur > 0 else -1.0
            on_pace = (last is not None
                       and left <= RUNNING_TOTAL_PACE_MONTHS_LEFT
                       and (last - rt["needed"]) * sign >= 0)
            notable = share >= RUNNING_TOTAL_NOTABLE_SHARE or on_pace
            notable_reason = ("share_of_record" if share >= RUNNING_TOTAL_NOTABLE_SHARE
                              else "last_years_remaining_months" if on_pace else None)
        evidence = [
            _evidence(a.period, cur, rt["obs_ids"], "cumulative_to_anchor", months=a.period.month),
            _evidence(date(rt["record_year"], 12, 1), rec, rt["record_obs_ids"],
                      "record_full_year", months=12),
        ]
        return [{
            "kind": "running_total",
            "value": cur,
            "record_year": rt["record_year"],
            "record_value": rec,
            "share_of_record": rt.get("share_of_record"),
            "needed": rt["needed"],
            "months_left": rt["months_left"],
            "remaining_months_last_year": rt.get("remaining_months_last_year"),
            "exceeded": rt["exceeded"],
            "full_year_rank": rt.get("full_year_rank"),
            "how": rt["how"],
            "rarity_months": 0,
            "notable": bool(notable),
            "notable_reason": notable_reason,
            "text": text,
            "evidence": evidence,
        }]

    # -- February: the two months together ----------------------------------

    def jan_feb_block(self) -> dict | None:
        """On a single-month February anchor, January and February together,
        which is the comparison that survives the moving Lunar New Year."""
        a = self.a
        if a.months != 1 or a.period.month != 2:
            return None
        cur = self.s.jan_feb_total(a.period.year)
        if cur is None:
            return None
        prior = self.s.jan_feb_total(a.period.year - 1)
        pct = None
        if prior is not None and prior[0] != 0 and not (
            self.s.kind == "balance" and (prior[0] > 0) != (cur[0] > 0)
        ):
            pct = (cur[0] - prior[0]) / abs(prior[0])
        text = f"January and February together: {self.describe(cur[0])}"
        if pct is not None:
            text += f", {'up' if pct >= 0 else 'down'} {fmt_pct(pct)} on a year earlier"
        return {
            "value": cur[0], "how": cur[2], "obs_ids": sorted(set(cur[1])),
            "prior_value": prior[0] if prior else None,
            "prior_how": prior[2] if prior else None,
            "prior_obs_ids": sorted(set(prior[1])) if prior else [],
            "pct": pct,
            "text": text,
        }

    # -- thresholds for the next release ------------------------------------

    def _beyond(self, value: float, direction: str, scope: str) -> str:
        """'above €61.1bn would be the highest monthly figure' or, for a
        balance, 'a deficit above €42.2bn would be the largest monthly
        deficit'. `scope` is 'monthly' or a month name ('November')."""
        money = self.money(value)
        if self.s.kind != "balance":
            adj = "highest" if direction == "high" else "lowest"
            side = "above" if direction == "high" else "below"
            what = "monthly figure" if scope == "monthly" else scope
            return f"{side} {money} would be the {adj} {what}"
        noun = self.noun_for(value)
        # Beyond the highest value: a bigger positive balance, or a smaller
        # negative one. Beyond the lowest: the reverse.
        bigger = (direction == "high") == (value >= 0)
        side, adj = ("above", "largest") if bigger else ("below", "smallest")
        what = f"monthly {noun}" if scope == "monthly" else f"{scope} {noun}"
        return f"a {noun} {side} {money} would be the {adj} {what}"

    def next_release(self, rt: dict | None) -> dict:
        """What the next figure would have to be to set each kind of record.
        Thresholds, not forecasts: they say nothing about what is likely."""
        a = self.a
        nxt = month_add(a.period, 1)
        thresholds: list[dict] = []
        singles = [p for p in self.upto if p.months == 1]
        held = self.held_since()
        if self.s.combined_jan_feb_release and nxt.month == 1:
            target = date(nxt.year, 2, 1)
            totals = {}
            for year in range(self.window_first_month.year, nxt.year):
                got = self.s.jan_feb_total(year)
                if got is not None:
                    totals[year] = got
            out = {
                "period": target.isoformat(), "months": 2, "shape": "jan_feb_combined",
                "shape_note": (
                    "The first figures of the year normally cover January and "
                    "February together, so these thresholds are for the two "
                    "months combined."
                ),
                "thresholds": thresholds,
            }
            if len(totals) + 1 >= MIN_YEARS_SAME_MONTH:
                hi_year = max(totals, key=lambda y: totals[y][0])
                lo_year = min(totals, key=lambda y: totals[y][0])
                thresholds.append({
                    "kind": "record_high", "value": totals[hi_year][0],
                    "text": (f"above {self.describe(totals[hi_year][0])} would be the highest "
                             f"January-February total in {held} (the {hi_year} figure)"),
                    "obs_ids": sorted(set(totals[hi_year][1])),
                })
                thresholds.append({
                    "kind": "record_low", "value": totals[lo_year][0],
                    "text": (f"below {self.describe(totals[lo_year][0])} would be the lowest "
                             f"January-February total in {held} (the {lo_year} figure)"),
                    "obs_ids": sorted(set(totals[lo_year][1])),
                })
            prior = totals.get(nxt.year - 1)
            if prior is not None and self.s.kind == "flow":
                thresholds.append({
                    "kind": "yoy_sign", "value": prior[0],
                    "text": (f"above {self.money(prior[0])} would be a rise on January and "
                             f"February {nxt.year - 1} together; below it, a fall"),
                    "obs_ids": sorted(set(prior[1])),
                })
                before = totals.get(nxt.year - 2)
                if before is not None and before[0] > 0:
                    base = (prior[0] - before[0]) / before[0]
                    thresholds.append({
                        "kind": "base_effect", "pct": base,
                        "text": (f"the comparison period, January and February {nxt.year - 1}, "
                                 f"was itself {'up' if base >= 0 else 'down'} {fmt_pct(base)} "
                                 "on a year earlier"),
                        "obs_ids": sorted(set(prior[1]) | set(before[1])),
                    })
            return out

        out = {"period": nxt.isoformat(), "months": 1, "shape": "single",
               "shape_note": None, "thresholds": thresholds}
        name = _MONTH_NAMES[nxt.month - 1]
        if singles and self.window_months() >= MIN_WINDOW_FOR_RECORD_MONTHS:
            hi = max(singles, key=lambda p: p.value)
            lo = min(singles, key=lambda p: p.value)
            thresholds.append({
                "kind": "record_high", "value": hi.value,
                "text": (f"{self._beyond(hi.value, 'high', 'monthly')} in {held} "
                         f"(the {fmt_month(hi.period)} figure)"),
                "obs_ids": sorted(set(hi.obs_ids)),
            })
            thresholds.append({
                "kind": "record_low", "value": lo.value,
                "text": (f"{self._beyond(lo.value, 'low', 'monthly')} in {held} "
                         f"(the {fmt_month(lo.period)} figure)"),
                "obs_ids": sorted(set(lo.obs_ids)),
            })
        same = [p for p in singles if p.period.month == nxt.month]
        if len(same) + 1 >= MIN_YEARS_SAME_MONTH:
            hi = max(same, key=lambda p: p.value)
            lo = min(same, key=lambda p: p.value)
            thresholds.append({
                "kind": "same_month_high", "value": hi.value,
                "text": (f"{self._beyond(hi.value, 'high', name)} in "
                         f"{held} (the {hi.period.year} figure)"),
                "obs_ids": sorted(set(hi.obs_ids)),
            })
            thresholds.append({
                "kind": "same_month_low", "value": lo.value,
                "text": (f"{self._beyond(lo.value, 'low', name)} in "
                         f"{held} (the {lo.period.year} figure)"),
                "obs_ids": sorted(set(lo.obs_ids)),
            })
        prior = self.s.by_period.get(month_add(nxt, -12))
        if prior is not None and prior.months == 1 and self.s.kind == "flow":
            text = (f"above {self.money(prior.value)} would be a rise on "
                    f"{fmt_month(prior.period)}; below it, a fall")
            facts = self.streak_facts()
            if facts:
                f0 = facts[0]
                if f0["state"] == "run":
                    n = f0["periods"]
                    same_word, other_word = f0["direction"], ("fall" if f0["direction"] == "rise" else "rise")
                    # A run cut short by a comparison that cannot be made (a
                    # month not held a year earlier, or the start of the
                    # data) is a floor, not a count. Production, November
                    # 2026: every dollar line read "the sixth in a row"
                    # because June 2025 is not held in dollars.
                    least = "at least " if f0.get("truncated") else ""
                    text += (f". A {same_word} would be {least}the {ordinal(n + 1)} in a row; "
                             f"a {other_word} would be the first after {least}{n} "
                             f"consecutive {same_word}s")
            thresholds.append({
                "kind": "yoy_sign", "value": prior.value, "text": text,
                "obs_ids": sorted(set(prior.obs_ids)),
            })
            before = self.s.by_period.get(month_add(nxt, -24))
            if before is not None and before.months == 1 and before.value > 0:
                base = (prior.value - before.value) / before.value
                thresholds.append({
                    "kind": "base_effect", "pct": base,
                    "text": (f"the comparison month, {fmt_month(prior.period)}, was itself "
                             f"{'up' if base >= 0 else 'down'} {fmt_pct(base)} on a year earlier"),
                    "obs_ids": sorted(set(prior.obs_ids) | set(before.obs_ids)),
                })
            rates = [(p, self._rates.get(p.period)) for p in self.upto]
            rates = [(p, r) for p, r in rates if r is not None]
            if rates and months_between(rates[0][0].period, a.period) + 1 >= MIN_WINDOW_FOR_RECORD_MONTHS:
                top_p, top_r = max(rates, key=lambda pr: pr[1])
                if top_r > 0:
                    thresholds.append({
                        "kind": "rate_record_high", "pct": top_r,
                        "value": prior.value * (1 + top_r),
                        "text": (f"growth above {fmt_pct(top_r)} (a figure above about "
                                 f"{self.money(prior.value * (1 + top_r))}) would be the fastest "
                                 f"in rates held since {fmt_month(rates[0][0].period)}"),
                        "obs_ids": sorted(set(top_p.obs_ids)),
                    })
        if (rt is not None and "record_year" in rt and nxt.year == a.period.year
                and (rt["record_value"] > 0) == (rt["value"] > 0)):
            rec_words = f"record of {self.money(rt['record_value'])} in {rt['record_year']}"
            if self.s.kind == "balance":
                rec_words = (f"record {self.noun_for(rt['record_value'])} of "
                             f"{self.money(rt['record_value'])} in {rt['record_year']}")
            if rt["exceeded"]:
                thresholds.append({
                    "kind": "record_year_passed", "value": None,
                    "text": (f"the {a.period.year} running total is already above the "
                             f"full-year {rec_words}"),
                    "obs_ids": rt["record_obs_ids"],
                })
            elif rt["months_left"] == 1:
                thresholds.append({
                    "kind": "record_year", "value": rt["needed"],
                    "text": (f"above {self.money(rt['needed'])} would take the {a.period.year} "
                             f"total past the full-year {rec_words}"),
                    "obs_ids": rt["record_obs_ids"],
                })
            else:
                thresholds.append({
                    "kind": "record_year_remaining", "value": rt["needed"],
                    "text": (f"the {a.period.year} total passes the full-year "
                             f"{rec_words} once the remaining {rt['months_left']} months add "
                             f"more than {self.money(rt['needed'])}"),
                    "obs_ids": rt["record_obs_ids"],
                })
        return out

    # -- window -------------------------------------------------------------

    def window_block(self) -> dict:
        blocks = [p.period.year for p in self.upto if p.months == 2]
        derived = [p.period.isoformat() for p in self.upto if p.derived]
        missing = self._missing_between(month_add(self.window_first_month, -1), self.a.period)
        statement = (
            f"Compared against {self.w.holder} from {fmt_month(self.window_first_month)} "
            f"to {fmt_month(self.a.period)} ({self.window_months()} months). Earlier figures "
            "are not held, so the highest or lowest \"in data held\" is not an all-time record."
        )
        if blocks:
            statement += (
                " January and February were published as one combined figure in "
                + ", ".join(str(y) for y in blocks)
                + "; those figures are compared as two-month totals, never split."
            )
        if missing:
            statement += f" {len(missing)} month(s) in the window are not held."
        return {
            "start": self.window_first_month.isoformat(),
            "end": self.a.period.isoformat(),
            # Whose figures the window is ("Eurostat's current figures",
            # "first-release data held"), for wording built later from the
            # stored finding.
            "holder": self.w.holder,
            "months": self.window_months(),
            "n_points": len(self.upto),
            "combined_jan_feb_years": blocks,
            "derived_months": derived,
            "missing_months": missing,
            "statement": statement,
        }

    def run(self) -> dict:
        two_year = self.two_year_block()
        rt = self.running_total()
        facts: list[dict] = []
        facts += self.level_extremes()
        facts += self.same_month_extremes()
        facts += self.rate_extremes()
        facts += self.streak_facts()
        facts += self.count_above_fact()
        facts += self.two_year_fact(two_year)
        facts += self.running_total_fact(rt)
        # A same-month extreme adds nothing next to a notable all-months
        # extreme in the same direction; keep it stored, do not promote it.
        strong = {f["direction"] for f in facts if f["kind"] == "extreme" and f["notable"]}
        for f in facts:
            if f["kind"] == "same_month_extreme" and f["direction"] in strong:
                f["notable"] = False
                f["redundant_with"] = "extreme"
        return {
            "currency": self.w.currency,
            "kind": self.s.kind,
            "rate_basis": self.rate_basis,
            "level": self.level_block(),
            "changes": {
                "mom": self.mom_block(),
                "yoy": self.yoy_block(),
                "yoy_previous": self.yoy_previous_block(),
                "two_year": two_year,
                "cumulative": self.cumulative_block(),
                "rolling_12m": self.rolling_block(),
            },
            "jan_feb": self.jan_feb_block(),
            "running_total": rt,
            "facts": facts,
            "next_release": self.next_release(rt),
            "window": self.window_block(),
            "series": [
                {"period": p.period.isoformat(), "value": p.value,
                 "months": p.months, "derived": p.derived}
                for p in self.upto
            ],
        }


def compute_basis(series: Series, anchor: date, wording: Wording) -> dict | None:
    """Every comparative fact for `series` at `anchor`, in the series' own
    currency. None when the series has no figure for the anchor month."""
    pt = series.by_period.get(anchor)
    if pt is None:
        return None
    return _Calc(series, pt, wording).run()


def facts_digest(bases: dict[str, dict]) -> str:
    """A stable digest of every fact's claim (not its wording), used in the
    finding's value signature so a changed claim supersedes the finding."""
    claims = []
    for ccy in sorted(bases):
        for f in bases[ccy].get("facts", []):
            claims.append({
                "ccy": ccy,
                "kind": f.get("kind"),
                "direction": f.get("direction"),
                "state": f.get("state"),
                "since": f.get("since") or f.get("since_year"),
                "window_record": f.get("window_record"),
                "tied": f.get("tied"),
                "periods": f.get("periods"),
                "count": f.get("count"),
                "threshold": f.get("threshold"),
                "record_year": f.get("record_year"),
                "exceeded": f.get("exceeded"),
                "full_year_rank": f.get("full_year_rank"),
                "notable": f.get("notable"),
            })
    blob = json.dumps(claims, sort_keys=True, separators=(",", ":"))
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()[:16]


def inputs_digest(bases: dict[str, "Series"], anchor: date) -> str:
    """A stable digest of every figure a finding at `anchor` can rest on:
    each currency's months up to the anchor, with their printed rates, and
    the source's published cumulatives.

    `facts_digest` covers what is claimed, not the figures behind it, so a
    revision to an earlier month that moves a running total, a twelve-month
    sum or the size of a previous high would leave it unchanged. For series
    whose earlier months the source revises (Eurostat's current series),
    that would keep a stale finding live. With this in the value signature,
    a change to any input produces a new version of the finding, and a
    re-read that changes nothing confirms the existing one."""
    rows = []
    for ccy in sorted(bases):
        series = bases[ccy]
        for p in series.points:
            if p.period <= anchor:
                rows.append([ccy, "m", p.period.isoformat(), p.months,
                             round(p.value, 2), p.printed_yoy, p.printed_mom,
                             bool(p.derived)])
        for month in sorted(series.ytd):
            if month <= anchor:
                c = series.ytd[month]
                rows.append([ccy, "ytd", month.isoformat(), c.months,
                             round(c.value, 2), c.printed_yoy, None, False])
    blob = json.dumps(rows, separators=(",", ":"))
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()[:16]


# ===========================================================================
# Lines: the series that get a set of facts
# ===========================================================================
#
# Everything below reads the database. Imports of the analyser module are
# local to the functions so the engine above stays importable on its own.

# Promotion: a line reaches the "unusual this month" list on a page only when
# the partner's trade is above this floor (twelve months of exports plus
# imports, in euros at ECB monthly averages). Carried over from the previous
# standout rule. In production, with this floor, between 0 and 27 partner
# lines qualified in a month over the 24 months to November 2026. The page
# states the count and folds the rest; whether a higher floor would serve
# better is an editorial question, and `--brief-dry-run` prints the list's
# length under other floors and spans to inform it (dev note, "Calibration").
VALUE_FLOOR_EUR_12M = 10e9

# Lines with a fixed place at the top of a page, whatever they did.
FIXED_PLACES = ("world", "eu", "uk", "us")

# Hong Kong and Macao are entrepot rows on GACC's partner table: most of what
# China "exports" to them moves on elsewhere. They keep their facts but are
# never candidates for the standout.
ENTREPOT_ISO2 = ("HK", "MO")

# Blocs that contain most of the other partners (RCEP holds ASEAN, Japan,
# South Korea, Australia and New Zealand; Belt and Road holds much of the
# world). Their facts are stored like any line's, but they are left out of
# the ranked lists on a page: a record there repeats its members' records.
OVERLAPPING_AGGREGATES = ("rcep", "belt_road")

# GACC changed some partner labels over time. A label listed here is read as
# an older spelling of the line named by the key. Only spellings confirmed in
# stored data are listed (the United States pair is the one
# report_builder._PARTNER_CHART_REGIONS already unions).
GACC_LABEL_HISTORY: dict[str, tuple[str, ...]] = {
    "United States (US)": ("United States",),
    # The five below were listed by the read-only dry run against production
    # on 2026-12-16 as labels held but attached to no line: the 2019 pages'
    # spellings ("Incl:" marks a member listed under its bloc). They carry
    # January to September 2019 for the four countries and the twelve months
    # of 2019 for the UK.
    "United Kingdom (UK)": ("United Kingdom",),
    "Germany": ("Incl: Germany",),
    "Vietnam": ("Incl: Vietnam",),
    "Brazil": ("Incl: Brazil",),
    "South Africa": ("Incl: South Africa",),
}

# GACC: "From February 1, 2020, the EU trade value does not include UK data,
# with adjustment made in year-on-year data thereof." 2019 EU rows include
# the UK and the combined January-February 2020 figure straddles the change,
# so the first clean month is March 2020 and the first clean calendar-year
# cumulative is 2021.
GACC_EU_FIRST_CLEAN_MONTH = date(2020, 3, 1)
GACC_EU_FIRST_CLEAN_CUMULATIVE = date(2021, 1, 1)

# How much two renderings of the same GACC figure may differ through rounding:
# the headline table prints 100 million units to one decimal (half a unit is
# 5 million), the partner table prints millions.
GACC_SECTION1_ROUNDING = 6e6

# Lists of observation ids longer than this are kept on the finding's
# observation_ids column but not repeated inside the detail JSON (an HMRC
# month is several thousand CN8 rows).
EVIDENCE_IDS_INLINE_MAX = 200

_GACC_SUBJECT_NAMES = {
    "European Union": "the EU",
    "United States (US)": "the US",
    "United Kingdom (UK)": "the UK",
    "Hong Kong, China": "Hong Kong",
    "Taiwan, China": "Taiwan",
    "R. O. Korea": "South Korea",
    "Russian Federation": "Russia",
    "Regional Comprehensive Economic Partnership": "RCEP members",
    "Jointly build the countries along Belt and Road Routes": "Belt and Road countries",
    "Netherlands": "the Netherlands",
    "Philippines": "the Philippines",
}


# What footing a line's months are on.
#   first_release:  each month from the source's own first release of it
#                   (GACC: one release page per month).
#   first_stored:   each month as Meridian stored it when the month was first
#                   read, never read again (Eurostat's and HMRC's monthly
#                   files). The source has revised since.
#   source_current: the whole series as the source publishes it on one day,
#                   read from its data service and kept as a dated version
#                   (eurostat_current.py).
VINTAGE_FIRST_RELEASE = "first_release"
VINTAGE_FIRST_STORED = "first_stored"
VINTAGE_SOURCE_CURRENT = "source_current"

# What was measured when the stored Eurostat months were compared with
# Eurostat's current series, month by month from January 2019. It is the
# reason comparisons on stored Eurostat months are withheld, and is quoted
# with its date wherever the pages say so.
EUROSTAT_DRIFT_MEASURED = (
    "measured on 16 December 2026: Eurostat's current figures for EU-27 "
    "imports from China stood 3% to 6% above the stored ones for 2025 and "
    "for January to July 2026"
)


@dataclass
class Line:
    """One series to compute facts for, in one or more published currencies."""

    key: str                      # stable identity, e.g. 'gacc:agg:eu_bloc:export'
    family: str                   # 'gacc' | 'eurostat' | 'hmrc'
    flow: str                     # 'export' | 'import' | 'balance'
    subject: str
    entity: dict
    bases: dict                   # currency -> Series
    wordings: dict                # currency -> Wording
    primary_order: tuple
    anchors: list                 # months with a published (not derived) figure
    fixed_place: str | None = None
    entrepot: bool = False
    notes: list | None = None
    caveat_codes: list | None = None
    printed_checks: dict | None = None    # (currency, period) -> dict
    eur_native: dict | None = None        # period -> EUR value where the source stores one
    partner_key: str | None = None        # groups a partner's three lines
    # Where a month is thousands of source rows (HMRC), points carry no ids
    # and this fetches them for the months a finding actually cites.
    ids_resolver: Any = None
    # What footing the series' months are on: a dict with `basis` (one of
    # the VINTAGE_* values below) and, for a series read from the source's
    # data service, which version it is and the month it reaches. None means
    # first releases. See _vintage_block.
    vintage: dict | None = None
    # period -> the value Meridian first stored for the month, where the
    # series itself is a later version of the source's figures. Kept beside
    # the series, never merged into it.
    first_stored: dict | None = None
    # period -> ids of the observations behind each first-stored value, so
    # the comparison with what Meridian first stored can be drilled into.
    first_stored_ids: dict | None = None
    # periods -> ids of the vintage rows behind those months (a series read
    # from the source's data service cites those rows, not observations).
    vintage_rows: Any = None


def _slug(text: str) -> str:
    out = []
    for ch in text.lower():
        out.append(ch if ch.isalnum() else "-")
    return "-".join(part for part in "".join(out).split("-") if part)


def _pct(value) -> float | None:
    """A printed percentage (30.2) as a fraction (0.302)."""
    if value is None:
        return None
    try:
        return float(value) / 100.0
    except (TypeError, ValueError):
        return None


def _fx_table() -> dict[tuple[str, date], float]:
    """Every ECB monthly average rate into euros held, keyed by (currency,
    month). Same strictness as lookups.lookup_fx: a month's own rate or
    nothing."""
    import anomalies

    out: dict[tuple[str, date], float] = {}
    with anomalies._conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (currency_from, rate_date)
                   currency_from, rate_date, rate
              FROM fx_rates
             WHERE currency_to = 'EUR'
          ORDER BY currency_from, rate_date, id DESC
            """
        )
        for ccy, rate_date, rate in cur.fetchall():
            out[(ccy, rate_date.replace(day=1))] = float(rate)
    return out


# ---------------------------------------------------------------------------
# GACC
# ---------------------------------------------------------------------------


def _gacc_rows(currency: str) -> list[dict]:
    """The latest stored version of every partner row (section 4) and headline
    row (section 1) GACC published in `currency`."""
    import anomalies
    import psycopg2.extras

    with anomalies._conn() as conn, conn.cursor(
        cursor_factory=psycopg2.extras.DictCursor
    ) as cur:
        cur.execute(
            """
            SELECT section_number, release_kind, release_id, period, unit,
                   partner_country, flow, period_kind, value_amount, obs_id,
                   source_row
              FROM (
                SELECT DISTINCT ON (
                           o.release_id, o.partner_country, o.period_kind,
                           o.flow, o.hs_code
                       )
                       r.section_number, r.release_kind, r.id AS release_id,
                       r.period, r.unit, o.partner_country, o.flow,
                       o.period_kind, o.value_amount, o.id AS obs_id,
                       o.source_row
                  FROM observations o
                  JOIN releases r ON r.id = o.release_id
                 WHERE r.source = 'gacc'
                   AND r.currency = %s
                   AND r.section_number IN (1, 4)
                   AND o.commodity_label IS NULL
                   AND o.value_amount IS NOT NULL
                   AND o.flow IN ('export', 'import', 'balance')
                   AND o.period_kind IN ('monthly', 'ytd', 'cumulative_jan_feb')
              ORDER BY o.release_id, o.partner_country, o.period_kind,
                       o.flow, o.hs_code, o.version_seen DESC
              ) latest
          ORDER BY period, release_id, obs_id
            """,
            (currency,),
        )
        return [dict(r) for r in cur.fetchall()]


def _index_gacc_rows(rows: list[dict], currency: str) -> dict:
    """{(section, label): {flow: {period_kind: {period: row}}}} with one row
    per cell: the preliminary release where several releases cover a month,
    then the earliest release. Values are scaled to currency units."""
    import anomalies

    out: dict = {}
    for r in rows:
        scale, unit_ccy = anomalies.parse_unit_scale(r["unit"])
        if scale is None or (unit_ccy and unit_ccy != currency):
            log.warning("comparative_facts: skipping GACC row with unit %r (%s)",
                        r["unit"], currency)
            continue
        section = r["section_number"]
        label = r["partner_country"] if section == 4 else None
        if section == 4 and not label:
            continue
        if section == 1 and r["partner_country"] is not None:
            continue
        rank = (0 if (r["release_kind"] or "").startswith("preliminary") else 1,
                r["release_id"])
        cell = (out.setdefault((section, label), {})
                   .setdefault(r["flow"], {})
                   .setdefault(r["period_kind"], {}))
        row = {
            "value": float(r["value_amount"]) * scale,
            "obs_id": r["obs_id"],
            "source_row": r["source_row"] or {},
            "rank": rank,
            "period": r["period"],
        }
        prev = cell.get(r["period"])
        if prev is None or rank < prev["rank"]:
            cell[r["period"]] = row
    return out


def _merge_labels(index: dict, labels: list[str], flow: str, kind: str) -> dict:
    """One {period: row} for a logical line that GACC has spelled several
    ways. `labels` is current spelling first; an older spelling only fills
    months the current one lacks."""
    out: dict = {}
    for label in labels:
        cell = index.get((4, label), {}).get(flow, {}).get(kind, {})
        for period, row in cell.items():
            out.setdefault(period, row)
    return out


def _gacc_flow_series(
    index: dict, labels: list[str], flow: str, *,
    section1: dict | None = None,
    monthly_floor: date | None = None,
    cumulative_floor: date | None = None,
    checks: dict | None = None,
    currency: str = "",
) -> Series | None:
    """Monthly points, combined January-February figures, derived Januaries
    and published cumulatives for one partner and flow. `section1`, for the
    world line, supplies GACC's printed rates and fills months the partner
    table lacks."""
    monthly = _merge_labels(index, labels, flow, "monthly")
    cum = _merge_labels(index, labels, flow, "ytd")
    blocks = _merge_labels(index, labels, flow, "cumulative_jan_feb")
    s1 = (section1 or {}).get(flow, {})
    s1_monthly, s1_cum, s1_blocks = (
        s1.get("monthly", {}), s1.get("ytd", {}), s1.get("cumulative_jan_feb", {}))

    def printed(row, key):
        return _pct((row or {}).get("source_row", {}).get(key))

    def agree(period, kind, row4, row1) -> bool:
        ok = abs(row4["value"] - row1["value"]) <= GACC_SECTION1_ROUNDING + abs(row4["value"]) * 1e-6
        if checks is not None:
            checks[(currency, flow, kind, period)] = {
                "partner_table_value": row4["value"],
                "headline_table_value": row1["value"],
                "agree": ok,
                "obs_ids": [row4["obs_id"], row1["obs_id"]],
            }
        return ok

    points: dict[date, Point] = {}
    for period in sorted(set(monthly) | set(s1_monthly)):
        if monthly_floor and period < monthly_floor:
            continue
        row4, row1 = monthly.get(period), s1_monthly.get(period)
        row = row4 or row1
        ids = [row["obs_id"]]
        p_yoy = p_mom = None
        if row1 is not None:
            if row4 is None or agree(period, "monthly", row4, row1):
                p_yoy = printed(row1, "published_yoy_pct")
                p_mom = printed(row1, "published_mom_pct")
                if row4 is not None:
                    ids.append(row1["obs_id"])
        points[period] = Point(period, row["value"], obs_ids=tuple(ids),
                               printed_yoy=p_yoy, printed_mom=p_mom)

    for period in sorted(set(blocks) | set(s1_blocks)):
        if period.month != 2:
            continue
        if monthly_floor and date(period.year, 1, 1) < monthly_floor:
            continue
        if period in points or date(period.year, 1, 1) in points:
            # GACC also published the months separately: prefer those.
            continue
        row4, row1 = blocks.get(period), s1_blocks.get(period)
        row = row4 or row1
        ids = [row["obs_id"]]
        p_yoy = printed(row4, f"published_cumulative_yoy_{flow}_pct")
        if row1 is not None and (row4 is None or agree(period, "cumulative_jan_feb", row4, row1)):
            p_yoy = printed(row1, "published_cumulative_yoy_pct")
            if row4 is not None:
                ids.append(row1["obs_id"])
        points[period] = Point(period, row["value"], months=2, obs_ids=tuple(ids),
                               printed_yoy=p_yoy)

    ytd: dict[date, Point] = {}
    for period in sorted(set(cum) | set(s1_cum)):
        if cumulative_floor and period < cumulative_floor:
            continue
        row4, row1 = cum.get(period), s1_cum.get(period)
        row = row4 or row1
        ids = [row["obs_id"]]
        p_yoy = printed(row4, f"published_ytd_yoy_{flow}_pct")
        if row1 is not None and (row4 is None or agree(period, "ytd", row4, row1)):
            p_yoy = printed(row1, "published_ytd_yoy_pct")
            if row4 is not None:
                ids.append(row1["obs_id"])
        ytd[period] = Point(period, row["value"], obs_ids=tuple(ids), printed_yoy=p_yoy)

    # January recovered from a standalone February release: cumulative minus
    # February. An identity on two published figures (see
    # anomalies._gacc_derived_january_by_year for the history).
    cum_all = dict(cum)
    for period, row in s1_cum.items():
        cum_all.setdefault(period, row)
    for feb, feb_pt in list(points.items()):
        if feb.month != 2 or feb_pt.months != 1:
            continue
        jan = date(feb.year, 1, 1)
        if jan in points or (monthly_floor and jan < monthly_floor):
            continue
        cum_row = cum_all.get(feb)
        if cum_row is None:
            continue
        jan_value = cum_row["value"] - feb_pt.value
        if jan_value <= 0:
            log.warning("comparative_facts: derived January %s not positive for %r/%s",
                        feb.year, labels[0], flow)
            continue
        points[jan] = Point(jan, jan_value, derived=True,
                            obs_ids=tuple(sorted({cum_row["obs_id"], *feb_pt.obs_ids})))
    if not points:
        return None
    return Series(points.values(), kind="flow", ytd=ytd, combined_jan_feb_release=True)


def _balance_series(positive: Series | None, negative: Series | None) -> Series | None:
    """`positive` minus `negative`, month by month, where both have a figure
    of the same shape. For GACC: exports minus imports (a positive value is
    China's surplus). For Eurostat and HMRC: imports minus exports (a
    positive value is the reporter's deficit)."""
    if positive is None or negative is None:
        return None
    pts = []
    for period, a in positive.by_period.items():
        b = negative.by_period.get(period)
        if b is None or a.months != b.months:
            continue
        pts.append(Point(period, a.value - b.value, months=a.months,
                         obs_ids=tuple(sorted(set(a.obs_ids) | set(b.obs_ids))),
                         derived=a.derived or b.derived))
    ytd = {}
    for period, a in positive.ytd.items():
        b = negative.ytd.get(period)
        if b is None:
            continue
        ytd[period] = Point(period, a.value - b.value,
                            obs_ids=tuple(sorted(set(a.obs_ids) | set(b.obs_ids))))
    if not pts:
        return None
    return Series(pts, kind="balance", ytd=ytd,
                  combined_jan_feb_release=positive.combined_jan_feb_release)


def _gacc_logical_lines() -> list[dict]:
    """GACC partners as logical lines: {line_id, labels (current first),
    iso2, aggregate_kind, alias_ids}. Spellings that share an ISO code are
    one line; so are the pairs in GACC_LABEL_HISTORY."""
    import anomalies

    with anomalies._conn() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT id, raw_label, iso2, aggregate_kind
                 FROM country_aliases
                WHERE source = 'gacc'
             ORDER BY id"""
        )
        aliases = cur.fetchall()
    groups: dict[str, dict] = {}
    for alias_id, raw_label, iso2, kind in aliases:
        if iso2:
            line_id = f"iso:{iso2}"
        elif kind in ("eu_bloc", "asean", "rcep", "belt_road", "world"):
            line_id = f"agg:{kind}"
        else:
            line_id = f"agg:{kind or 'other'}:{_slug(raw_label)}"
        g = groups.setdefault(line_id, {
            "line_id": line_id, "labels": [], "iso2": iso2,
            "aggregate_kind": kind, "alias_ids": [],
        })
        # Later alias rows are newer spellings: keep them first.
        g["labels"].insert(0, raw_label)
        g["alias_ids"].insert(0, alias_id)
    for g in groups.values():
        for current, older in GACC_LABEL_HISTORY.items():
            if current in g["labels"]:
                for label in older:
                    if label not in g["labels"]:
                        g["labels"].append(label)
    return sorted(groups.values(), key=lambda g: g["line_id"])


def _gacc_subject(flow: str, name: str | None) -> str:
    if name is None:
        return {"export": "China's exports", "import": "China's imports",
                "balance": "China's trade balance"}[flow]
    return {"export": f"China's exports to {name}",
            "import": f"China's imports from {name}",
            "balance": f"China's trade balance with {name}"}[flow]


def load_gacc_lines() -> tuple[list[Line], dict]:
    """Every GACC partner line (exports, imports, balance) in the currencies
    GACC published, plus an inventory of what was and was not used."""
    indexes = {ccy: _index_gacc_rows(_gacc_rows(ccy), ccy) for ccy in ("USD", "CNY")}
    logical = _gacc_logical_lines()
    used_labels: set[str] = set()
    lines: list[Line] = []
    for g in logical:
        used_labels.update(g["labels"])
        is_world = g["aggregate_kind"] == "world"
        is_eu = g["aggregate_kind"] == "eu_bloc"
        name = None if is_world else _GACC_SUBJECT_NAMES.get(g["labels"][0], g["labels"][0])
        fixed = None
        if is_world:
            fixed = "world"
        elif is_eu:
            fixed = "eu"
        elif g["iso2"] == "GB":
            fixed = "uk"
        elif g["iso2"] == "US":
            fixed = "us"
        notes: list[str] = []
        caveats = ["first_print"]
        if is_eu:
            notes.append(
                "GACC's EU figures include the UK until January 2020, so this "
                "series starts in March 2020 (the combined January-February 2020 "
                "figure straddles the change) and full-year totals start in 2021."
            )
            caveats.append("gacc_eu_series_starts_2020_03")
        if len(g["labels"]) > 1:
            notes.append("GACC labels read as one line: " + "; ".join(g["labels"]) + ".")
        per_flow: dict[str, dict[str, Series]] = {"export": {}, "import": {}, "balance": {}}
        checks: dict = {}
        for ccy, index in indexes.items():
            section1 = index.get((1, None)) if is_world else None
            kw = dict(
                section1=section1,
                monthly_floor=GACC_EU_FIRST_CLEAN_MONTH if is_eu else None,
                cumulative_floor=GACC_EU_FIRST_CLEAN_CUMULATIVE if is_eu else None,
                checks=checks, currency=ccy,
            )
            exp = _gacc_flow_series(index, g["labels"], "export", **kw)
            imp = _gacc_flow_series(index, g["labels"], "import", **kw)
            if exp is not None:
                per_flow["export"][ccy] = exp
            if imp is not None:
                per_flow["import"][ccy] = imp
            bal = _balance_series(exp, imp)
            if bal is not None:
                per_flow["balance"][ccy] = bal
                if is_world:
                    # GACC prints the balance; keep it beside the computed one.
                    for kind in ("monthly", "ytd", "cumulative_jan_feb"):
                        for period, row1 in (section1 or {}).get("balance", {}).get(kind, {}).items():
                            if kind == "ytd":
                                computed = bal.ytd.get(period)
                            else:
                                computed = bal.by_period.get(period)
                            if computed is None:
                                continue
                            checks[(ccy, "balance", kind, period)] = {
                                "computed_value": computed.value,
                                "headline_table_value": row1["value"],
                                "agree": abs(computed.value - row1["value"]) <= 2 * GACC_SECTION1_ROUNDING,
                                "obs_ids": sorted({row1["obs_id"], *computed.obs_ids}),
                            }
        for flow in ("export", "import", "balance"):
            bases = per_flow[flow]
            if not bases:
                continue
            subject = _gacc_subject(flow, name)
            wordings = {
                ccy: Wording(
                    subject=subject, currency=ccy,
                    kind="balance" if flow == "balance" else "flow",
                    positive_noun="surplus", negative_noun="deficit",
                    total_note="GACC's preliminary cumulative figures",
                )
                for ccy in bases
            }
            anchors = sorted({
                p.period for s in bases.values() for p in s.points if not p.derived
            })
            lines.append(Line(
                key=f"gacc:{g['line_id']}:{flow}",
                family="gacc", flow=flow, subject=subject,
                entity={
                    "line_id": g["line_id"], "labels": g["labels"],
                    "raw_label": g["labels"][0], "iso2": g["iso2"],
                    "aggregate_kind": g["aggregate_kind"],
                    "alias_id": g["alias_ids"][0] if g["alias_ids"] else None,
                    "name": name or "the world",
                },
                bases=bases, wordings=wordings, primary_order=("USD", "CNY"),
                anchors=anchors, fixed_place=fixed,
                entrepot=g["iso2"] in ENTREPOT_ISO2,
                notes=list(notes), caveat_codes=list(caveats),
                printed_checks=checks if is_world else None,
                partner_key=f"gacc:{g['line_id']}",
            ))
    seen_labels: dict[str, int] = {}
    for index in indexes.values():
        for (section, label), flows in index.items():
            if section != 4 or label in used_labels:
                continue
            n = sum(len(cells) for kinds in flows.values() for cells in kinds.values())
            seen_labels[label] = seen_labels.get(label, 0) + n
    # Months inside a line's own span with no figure, by published currency.
    # A gap removes the year-on-year rate twelve months later, restarts runs
    # and is named beside every "since" claim that spans it, so it is worth
    # seeing before it reaches a page. (Balances follow their two flows.)
    gaps: dict[str, dict[str, int]] = {}
    flow_lines: dict[str, int] = {}
    for line in lines:
        if line.flow == "balance":
            continue
        for ccy, series in line.bases.items():
            flow_lines[ccy] = flow_lines.get(ccy, 0) + 1
            m, last = series.points[0].period, series.points[-1].period
            while m < last:
                if not series.covers(m):
                    by_month = gaps.setdefault(ccy, {})
                    by_month[m.isoformat()] = by_month.get(m.isoformat(), 0) + 1
                m = month_add(m, 1)
    inventory = {
        "gacc_months_not_held": {
            ccy: dict(sorted(by_month.items())) for ccy, by_month in sorted(gaps.items())
        },
        "gacc_flow_lines_by_currency": dict(sorted(flow_lines.items())),
        "gacc_labels_without_a_line": dict(sorted(seen_labels.items())),
        "gacc_headline_months": {
            ccy: sorted(
                p.isoformat()
                for p in indexes[ccy].get((1, None), {}).get("export", {}).get("monthly", {})
            )
            for ccy in indexes
        },
    }
    return lines, inventory


# ---------------------------------------------------------------------------
# Eurostat and HMRC
# ---------------------------------------------------------------------------


def _hmrc_allgoods_totals(flow: str, partners: tuple) -> dict:
    """All-goods UK totals per month: {period: (gbp, eur, n_rows)}.

    Sterling is the currency HMRC publishes: the sum of `_value_gbp_total`
    over the CN8 detail rows. The euro figure is the same rows' stored value
    (converted at ingest), as anomalies._hmrc_allgoods_totals sums it. A
    month where any row lacks its sterling value is left out rather than
    undercounted. Observation ids are NOT returned: a month is several
    thousand rows, so they are fetched only for the months a finding cites
    (see _hmrc_ids)."""
    import anomalies

    out: dict[date, tuple[float, float, int]] = {}
    with anomalies._conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.period,
                   SUM((o.source_row->>'_value_gbp_total')::numeric) AS total_gbp,
                   COALESCE(SUM(o.value_amount), 0) AS total_eur,
                   COUNT(*) AS n_rows,
                   COUNT(*) FILTER (WHERE o.source_row->>'_value_gbp_total' IS NULL) AS missing
              FROM observations o
              JOIN releases r ON r.id = o.release_id
             WHERE r.source = 'hmrc'
               AND o.flow = %s
               AND o.period_kind = 'monthly'
               AND o.partner_country = ANY(%s)
          GROUP BY r.period
            """,
            (flow, list(partners)),
        )
        for period, gbp, eur, n_rows, missing in cur.fetchall():
            if gbp is None or missing:
                continue
            out[period] = (float(gbp), float(eur), int(n_rows))
    return out


def _hmrc_ids(flows: tuple, partners: tuple, periods) -> list[int]:
    """Observation ids of the HMRC rows behind the given months and flows."""
    import anomalies

    periods = sorted(set(periods))
    if not periods:
        return []
    with anomalies._conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT o.id
              FROM observations o
              JOIN releases r ON r.id = o.release_id
             WHERE r.source = 'hmrc'
               AND o.flow = ANY(%s)
               AND o.period_kind = 'monthly'
               AND o.partner_country = ANY(%s)
               AND r.period = ANY(%s)
          ORDER BY o.id
            """,
            (list(flows), list(partners), periods),
        )
        return [r[0] for r in cur.fetchall()]


def _series_from_totals(totals: dict, floor: date | None) -> Series | None:
    pts = [Point(p, v, obs_ids=tuple(ids)) for p, (v, ids) in totals.items()
           if floor is None or p >= floor]
    return Series(pts, kind="flow") if pts else None


def _eurostat_current(partners: tuple) -> dict | None:
    """The latest version held of Eurostat's current series, summed over a
    partner set: {'meta': VintageMeta, 'import': {period: (value, row_ids)},
    'export': {...}}. None when no version is held (or the tables are not
    there yet), and the EU-27 lines then rest on the stored months."""
    import anomalies
    import eurostat_current

    with anomalies._conn() as conn, conn.cursor() as cur:
        meta = eurostat_current.latest_vintage(cur)
        if meta is None:
            return None
        got = {"meta": meta}
        for flow in ("import", "export"):
            got[flow] = eurostat_current.totals(cur, meta.id, flow, tuple(partners))
    if not got["import"] or not got["export"]:
        return None
    return got


def _merge_current(current: dict, stored: dict, covers_to: date) -> dict:
    """One series from two: Eurostat's current figures up to the month that
    version reaches, then the stored month(s) after it. A month the current
    series reaches is never taken from the stored figures, so the two are
    never mixed inside the span that comparisons are made over."""
    out = {p: (v, ()) for p, (v, _ids) in current.items() if p <= covers_to}
    for p, (v, ids) in stored.items():
        if p > covers_to:
            out[p] = (v, tuple(ids))
    return out


def load_europe_lines(reporters: tuple = ("eu27", "uk")) -> list[Line]:
    """EU-27 (Eurostat, euros) and UK (HMRC, sterling) trade with China:
    imports, exports and the balance, for China alone and for China with
    Hong Kong and Macao. `reporters` limits which of the two are read.

    The EU-27 lines are built on Eurostat's current series where a version
    of it is held (eurostat_current.py), with the months Meridian first
    stored kept beside it. With no version held they are built on the stored
    months and marked so that no comparison from them reaches a page: the
    stored months have drifted from Eurostat's revised figures by several
    per cent (EUROSTAT_DRIFT_MEASURED). The UK lines are on the stored
    months; their drift has not been measured."""
    import anomalies

    floor = anomalies.CHINA_SHARE_MIN_ANCHOR
    lines: list[Line] = []
    for scope, partners in anomalies.TRADE_BALANCE_PARTNER_SCOPES.items():
        for reporter in reporters:
            if reporter == "eu27":
                lines += eu27_lines(
                    scope, partners,
                    anomalies._eurostat_bloc_allgoods_totals("import", partners),
                    anomalies._eurostat_bloc_allgoods_totals("export", partners),
                    _eurostat_current(tuple(partners)), floor=floor)
            elif reporter == "uk":
                lines += uk_lines(
                    scope, partners,
                    _hmrc_allgoods_totals("import", partners),
                    _hmrc_allgoods_totals("export", partners), floor=floor)
    return lines


_SCOPE_WORDS = {"cn_only": "China", "cn_hk_mo": "China, Hong Kong and Macao"}


def eu27_lines(scope: str, partners, stored_imp: dict, stored_exp: dict,
               current: dict | None, *, floor: date | None = None) -> list[Line]:
    """The three EU-27 lines for one partner scope.

    `stored_imp` / `stored_exp`: {period: (value_eur, observation ids)}, the
    months as Meridian first stored them. `current`: the latest version held
    of Eurostat's current series ({'meta', 'import', 'export'}, see
    `_eurostat_current`), or None. No database is read here, so the lines
    can be built from fixtures exactly as a run builds them."""
    if current is not None and stored_imp and stored_exp:
        meta = current["meta"]
        # A month Eurostat's service already carries but whose monthly file
        # Meridian has not ingested is left out: the briefing's month is the
        # latest ingested one, and every other figure on the page is for it.
        latest_stored = min(max(stored_imp), max(stored_exp))
        current = dict(current, **{
            flow: {p: v for p, v in current[flow].items() if p <= latest_stored}
            for flow in ("import", "export")})
        imp_t = _merge_current(current["import"], stored_imp, meta.last_period)
        exp_t = _merge_current(current["export"], stored_exp, meta.last_period)
        vintage = dict(meta.as_dict(), basis=VINTAGE_SOURCE_CURRENT)
        first_stored = {
            "import": {p: v for p, (v, _i) in stored_imp.items()},
            "export": {p: v for p, (v, _i) in stored_exp.items()},
            "ids": {
                "import": {p: tuple(i) for p, (_v, i) in stored_imp.items()},
                "export": {p: tuple(i) for p, (_v, i) in stored_exp.items()},
            },
        }
        rows_by_flow = {
            flow: {p: list(ids) for p, (_v, ids) in current[flow].items()}
            for flow in ("import", "export")
        }
        holder = figures = "Eurostat's current figures"
        narrow = NARROW_RECORD_MARGIN_REVISED_SERIES
        notes = [
            "Eurostat all-goods totals (product TOTAL) for the EU-27 as a "
            "whole, from Eurostat's Comext data service. Imports are valued "
            "CIF and exports FOB.",
            "The series is read from January 2019.",
        ]
    else:
        imp_t, exp_t = stored_imp, stored_exp
        first_stored = rows_by_flow = None
        vintage = {"basis": VINTAGE_FIRST_STORED, "withhold_comparisons": True,
                   "why": "eurostat_current_series_not_read"}
        holder = "data held"
        figures = "the figures as Meridian first stored them"
        narrow = NARROW_RECORD_MARGIN
        notes = [
            "Eurostat all-goods totals (product 000TOTAL), EU-27 reporters. "
            "Imports are valued CIF and exports FOB.",
            "Series start in January 2019: the stored 2017 and 2018 rows are "
            "duplicated and are not used.",
        ]
    return _europe_lines(
        "eurostat", "eu27", scope, partners, "EUR", "EU-27", "the EU-27's",
        imp_t, exp_t, floor=floor, vintage=vintage, first_stored=first_stored,
        rows_by_flow=rows_by_flow, holder=holder, figures=figures, notes=notes,
        caveats=[], narrow_margin=narrow)


def uk_lines(scope: str, partners, uk_imp: dict, uk_exp: dict, *,
             floor: date | None = None, ids_resolver: Any = "hmrc") -> list[Line]:
    """The three UK lines for one partner scope. `uk_imp` / `uk_exp`:
    {period: (value_gbp, value_eur)} as `_hmrc_allgoods_totals` returns.
    `ids_resolver='hmrc'` cites HMRC's stored rows by month on demand; pass
    None for lines built from fixtures."""
    imp_t = {p: (v[0], ()) for p, v in uk_imp.items()}
    exp_t = {p: (v[0], ()) for p, v in uk_exp.items()}
    notes = [
        "HMRC Overseas Trade Statistics, summed over commodity detail. HMRC "
        "suppresses some values, so this can sit a little below its "
        "published UK-China total.",
        "A single UK month can be moved by one-off shipments (gold, "
        "aircraft, machinery): check the commodity detail before reading a "
        "monthly record as a trend.",
    ]
    return _europe_lines(
        "hmrc", "uk", scope, partners, "GBP", "UK", "the UK's", imp_t, exp_t,
        floor=floor,
        vintage={"basis": VINTAGE_FIRST_STORED, "drift": "not_measured"},
        first_stored=None, rows_by_flow=None, holder="data held",
        figures="the figures as Meridian first stored them", notes=notes,
        caveats=["uk_single_month_lumpy"],
        eur_imp={p: v[1] for p, v in uk_imp.items()},
        eur_exp={p: v[1] for p, v in uk_exp.items()},
        hmrc_ids=(ids_resolver == "hmrc"))


def _europe_lines(family: str, reporter: str, scope: str, partners, ccy: str,
                  who: str, whose: str, imp_t: dict, exp_t: dict, *,
                  floor: date | None, vintage: dict, first_stored: dict | None,
                  rows_by_flow: dict | None, holder: str, figures: str,
                  notes: list, caveats: list, eur_imp: dict | None = None,
                  eur_exp: dict | None = None, hmrc_ids: bool = False,
                  narrow_margin: float = NARROW_RECORD_MARGIN) -> list[Line]:
    partner_words = _SCOPE_WORDS.get(scope, scope)
    imp = _series_from_totals(imp_t, floor)
    exp = _series_from_totals(exp_t, floor)
    bal = _balance_series(imp, exp)
    subjects = {
        "import": f"{who} imports from {partner_words}",
        "export": f"{who} exports to {partner_words}",
        "balance": f"{whose} goods trade balance with {partner_words}",
    }
    lines: list[Line] = []
    for flow, series in (("import", imp), ("export", exp), ("balance", bal)):
        if series is None:
            continue
        eur_native = None
        if eur_imp is not None and eur_exp is not None:
            if flow == "import":
                eur_native = dict(eur_imp)
            elif flow == "export":
                eur_native = dict(eur_exp)
            else:
                eur_native = {p: eur_imp[p] - eur_exp[p]
                              for p in set(eur_imp) & set(eur_exp)}
        stored_for_flow = stored_ids = None
        if first_stored is not None:
            ids = first_stored.get("ids") or {"import": {}, "export": {}}
            if flow == "balance":
                both = set(first_stored["import"]) & set(first_stored["export"])
                stored_for_flow = {p: first_stored["import"][p] - first_stored["export"][p]
                                   for p in both}
                stored_ids = {p: tuple(sorted(set(ids["import"].get(p, ()))
                                              | set(ids["export"].get(p, ()))))
                              for p in both}
            else:
                stored_for_flow = dict(first_stored[flow])
                stored_ids = dict(ids[flow])
        vintage_rows = None
        if rows_by_flow is not None:
            flows = ("import", "export") if flow == "balance" else (flow,)
            vintage_rows = (
                lambda periods, _fl=flows, _rows=rows_by_flow: sorted(
                    {i for f in _fl for p in periods for i in _rows[f].get(p, ())})
            )
        lines.append(Line(
            key=f"{family}:{reporter}:{scope}:{flow}",
            family=family, flow=flow, subject=subjects[flow],
            entity={"reporter_scope": reporter, "partner_scope": scope,
                    "partners": list(partners), "name": who},
            bases={ccy: series},
            wordings={ccy: Wording(
                subject=subjects[flow], currency=ccy,
                kind="balance" if flow == "balance" else "flow",
                # Imports minus exports: a positive balance is a deficit.
                positive_noun="deficit", negative_noun="surplus",
                holder=holder, figures=figures, narrow_margin=narrow_margin,
            )},
            primary_order=(ccy,),
            anchors=sorted(p.period for p in series.points),
            fixed_place="eu" if reporter == "eu27" else "uk",
            notes=list(notes), caveat_codes=list(caveats),
            eur_native=eur_native,
            partner_key=f"{family}:{reporter}:{scope}",
            ids_resolver=(
                (lambda periods, _f=flow, _p=tuple(partners): _hmrc_ids(
                    ("import", "export") if _f == "balance" else (_f,), _p, periods))
                if hmrc_ids else None
            ),
            vintage=dict(vintage), first_stored=stored_for_flow,
            first_stored_ids=stored_ids, vintage_rows=vintage_rows,
        ))
    return lines


# ===========================================================================
# The analyser
# ===========================================================================


def _slim_ids(obj, cap: int = EVIDENCE_IDS_INLINE_MAX):
    """Replace very long observation-id lists inside a detail blob by a
    count. The ids themselves stay on the finding's observation_ids."""
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if (k.endswith("obs_ids") and isinstance(v, list) and len(v) > cap):
                out[k] = []
                out[k[:-3] + "count"] = len(v)
                out[k[:-3] + "note"] = "listed on the finding's observation_ids"
            else:
                out[k] = _slim_ids(v, cap)
        return out
    if isinstance(obj, list):
        return [_slim_ids(v, cap) for v in obj]
    return obj


def _collect_ids(basis: dict) -> set:
    """Observation ids that back a basis: the anchor, its comparators and
    every fact's evidence. Not the whole window."""
    ids: set = set(basis["level"]["obs_ids"])
    ch = basis["changes"]
    for block, keys in (
        (ch.get("mom"), ("prev_obs_ids",)),
        (ch.get("yoy"), ("prior_obs_ids",)),
        (ch.get("yoy_previous"), ("obs_ids",)),
        (ch.get("two_year"), ("prior_obs_ids", "middle_obs_ids")),
        (ch.get("cumulative"), ("obs_ids", "prior_obs_ids")),
        (basis.get("jan_feb"), ("obs_ids", "prior_obs_ids")),
    ):
        if block:
            for k in keys:
                ids.update(block.get(k) or [])
    for f in basis["facts"]:
        for e in f.get("evidence", []):
            ids.update(e.get("obs_ids") or [])
    for t in basis["next_release"]["thresholds"]:
        ids.update(t.get("obs_ids") or [])
    return ids


def _evidence_periods(basis: dict) -> set:
    """The single months a basis cites: the anchor, its comparators and each
    fact's evidence. Sums of many months (a running total) are left out: they
    are cited by their month range, not row by row."""
    out: set = {date.fromisoformat(basis["level"]["period"])}
    ch = basis["changes"]
    if ch.get("mom") and ch["mom"].get("prev_value") is not None:
        out.add(date.fromisoformat(ch["mom"]["prev_period"]))
    if ch.get("yoy") and ch["yoy"].get("prior_value") is not None:
        out.add(date.fromisoformat(ch["yoy"]["prior_period"]))
    if ch.get("yoy_previous"):
        out.add(date.fromisoformat(ch["yoy_previous"]["period"]))
    if ch.get("two_year"):
        out.add(date.fromisoformat(ch["two_year"]["prior_period"]))
        out.add(date.fromisoformat(ch["two_year"]["middle_period"]))
    for f in basis["facts"]:
        for e in f.get("evidence", []):
            if e.get("months", 1) <= 2:
                out.add(date.fromisoformat(e["period"]))
    return out


def _cross_currency(bases: dict) -> list[dict]:
    """Where the same kind of claim comes out differently in dollars and in
    yuan. Both are published by GACC, so neither is wrong; the difference is
    the exchange rate and belongs in front of the reporter."""
    if len(bases) < 2:
        return []
    def claims(basis):
        out = {}
        for f in basis["facts"]:
            if f["kind"] in ("extreme", "rate_extreme", "same_month_extreme"):
                out[(f["kind"], f["direction"])] = f.get("since") or f.get("since_year") or "window"
            elif f["kind"] == "streak":
                out[("streak", f["state"])] = f"{f['direction']}:{f['periods']}"
        return out
    ccys = sorted(bases)
    a, b = claims(bases[ccys[0]]), claims(bases[ccys[1]])
    diffs = []
    for key in sorted(set(a) | set(b)):
        if a.get(key) != b.get(key):
            diffs.append({"claim": list(key), ccys[0]: a.get(key), ccys[1]: b.get(key)})
    return diffs


def _eur_context(line: Line, anchor: date, fx: dict) -> dict | None:
    """Euro equivalents for context. GACC lines: both conversion paths, each
    month at its own ECB monthly average. HMRC lines: the euro value stored
    at ingest. Eurostat lines are already in euros."""
    if line.family == "eurostat":
        return None
    if line.family == "hmrc":
        native = line.eur_native or {}
        cur = native.get(anchor)
        prior = native.get(date(anchor.year - 1, anchor.month, 1))
        yoy = None
        if cur is not None and prior and (prior > 0) == (cur > 0):
            yoy = (cur - prior) / abs(prior)
        return {
            "stored": {"value": cur, "prior_value": prior, "yoy_pct": yoy},
            "note": ("Euro value as converted from sterling when the month was "
                     "ingested, for comparison with the EU figures only."),
        }
    out: dict[str, Any] = {}
    for ccy, path in (("CNY", "via_cny"), ("USD", "via_usd")):
        series = line.bases.get(ccy)
        if series is None:
            continue
        p = series.by_period.get(anchor)
        if p is None:
            continue
        rate = fx.get((ccy, anchor))
        if rate is None:
            out[path] = {"value": None, "reason": "no_fx_rate"}
            continue
        value = p.value * rate
        prior_v, prior_period, _ids, _how = series.comparator(p, 1)
        prior_rate = fx.get((ccy, prior_period))
        prior_eur = yoy = None
        if prior_v is not None and prior_rate is not None:
            prior_eur = prior_v * prior_rate
            if prior_eur != 0 and (prior_eur > 0) == (value > 0):
                yoy = (value - prior_eur) / abs(prior_eur)
        out[path] = {"value": value, "rate": rate, "prior_value": prior_eur,
                     "prior_rate": prior_rate, "yoy_pct": yoy}
    if not out:
        return None
    out["note"] = (
        "Euro figures are conversions of GACC's published yuan and dollar "
        "tables at ECB monthly average rates, each month at its own rate. "
        "They are context, not a published figure, and the two paths differ "
        "because the yuan-dollar rate GACC used is not the ECB's."
    )
    return out


def _trade_12m_eur(lines_by_key: dict, line: Line, anchor: date, fx: dict) -> float | None:
    """Twelve months of exports plus imports for the line's partner, in
    euros, ending at the anchor: the size test for promotion."""
    if line.partner_key is None:
        return None
    total = 0.0
    for flow in ("export", "import"):
        other = lines_by_key.get(f"{line.partner_key}:{flow}")
        if other is None:
            return None
        if other.family == "hmrc":
            native = other.eur_native or {}
            for k in range(12):
                v = native.get(month_add(anchor, -k))
                if v is None:
                    return None
                total += v
            continue
        ccy = "EUR" if other.family == "eurostat" else ("CNY" if "CNY" in other.bases else "USD")
        series = other.bases.get(ccy)
        if series is None:
            return None
        k = 0
        while k < 12:
            m = month_add(anchor, -k)
            p = series.by_period.get(m)
            rate = 1.0 if ccy == "EUR" else fx.get((ccy, m))
            if p is None and m.month == 1:
                # January inside a combined figure: counted with February.
                feb = series.by_period.get(date(m.year, 2, 1))
                if feb is not None and feb.months == 2 and k > 0:
                    k += 1
                    continue
                return None
            if p is None or rate is None:
                return None
            if p.months == 2 and k == 11:
                return None          # the window would cut the block in half
            total += p.value * rate
            k += 1
    return total


_VINTAGE_CAVEAT = {
    "first_release": "first_print",
    "first_stored": "first_stored",
    "source_current": "eurostat_current_series",
}


def _caveat_codes(line: Line, bases: dict, vintage: dict | None = None) -> list[str]:
    """The line's standing caveats, the caveat for the footing its months
    are on, and the two existing GACC window caveats where they apply to the
    months actually compared."""
    codes = list(line.caveat_codes or [])
    if vintage:
        withheld = vintage.get("comparisons") == "withheld"
        # A month the current series does not reach is a stored month.
        basis = "first_stored" if withheld else vintage.get("basis")
        code = _VINTAGE_CAVEAT.get(basis)
        if code and code not in codes:
            codes.insert(0, code)
        if withheld:
            codes.append("comparisons_withheld")
    if any(b["window"]["combined_jan_feb_years"] for b in bases.values()):
        codes.append("jan_feb_combined")
    if any(b["window"]["derived_months"] for b in bases.values()):
        codes.append("jan_derived_from_feb")
    return codes


def _day_words(d: date) -> str:
    return f"{d.day} {_MONTH_NAMES[d.month - 1]} {d.year}"


def _first_stored_block(line: Line, anchor: date, pb: dict,
                        series: "Series | None" = None) -> dict | None:
    """Beside figures from Eurostat's current series, what Meridian first
    stored for the same months: the anchor, the month a year earlier, the
    twelve months to the anchor, and each of the twelve months before the
    anchor. It shows how far the source has revised, and what the stored
    months would have said."""
    stored = line.first_stored
    if not stored:
        return None

    ids = line.first_stored_ids or {}

    def one(period: date, current) -> dict | None:
        was = stored.get(period)
        if was is None or current is None:
            return None
        return {"period": period.isoformat(), "stored": was, "current": current,
                "abs": current - was,
                "pct": (current - was) / abs(was) if was else None,
                "obs_ids": sorted(ids.get(period, ()))}

    out: dict[str, Any] = {"anchor": one(anchor, pb["level"]["value"])}
    yoy = pb["changes"].get("yoy") or {}
    if yoy.get("prior_value") is not None and yoy.get("prior_period"):
        prior_period = date.fromisoformat(yoy["prior_period"])
        out["year_earlier"] = one(prior_period, yoy["prior_value"])
        now, prior = stored.get(anchor), stored.get(prior_period)
        if now is not None and prior and (prior > 0) == (now > 0):
            out["stored_yoy_pct"] = (now - prior) / abs(prior)
    roll = pb["changes"].get("rolling_12m") or {}
    if roll.get("value") is not None:
        months = [month_add(anchor, -k) for k in range(12)]
        if all(m in stored for m in months):
            total = sum(stored[m] for m in months)
            blk = {
                "start": months[-1].isoformat(), "end": anchor.isoformat(),
                "stored": total, "current": roll["value"],
                "abs": roll["value"] - total,
                "pct": (roll["value"] - total) / abs(total) if total else None,
                "current_yoy_pct": roll.get("pct"),
            }
            before = [month_add(anchor, -k) for k in range(12, 24)]
            if all(m in stored for m in before):
                prior = sum(stored[m] for m in before)
                if prior and (prior > 0) == (total > 0):
                    blk["stored_yoy_pct"] = (total - prior) / abs(prior)
            out["rolling_12m"] = blk
    if series is not None:
        # The anchor's figure is new. The months before it have had time to
        # be revised, and this is what the source has done to each of them.
        moves = []
        for k in range(12, 0, -1):
            month = month_add(anchor, -k)
            was = stored.get(month)
            now = series.by_period.get(month)
            if not was or now is None or now.months != 1:
                continue
            moves.append({"period": month.isoformat(), "stored": was,
                          "current": now.value,
                          "pct": (now.value - was) / abs(was)})
        if len(moves) >= REVISION_RECORD_MIN_MONTHS:
            pcts = [m["pct"] for m in moves]
            out["twelve_before"] = {
                "start": moves[0]["period"], "end": moves[-1]["period"],
                "months": len(moves),
                "min_pct": min(pcts), "max_pct": max(pcts),
                "up": sum(1 for x in pcts if x >= REVISION_SHOWN_MIN),
                "down": sum(1 for x in pcts if x <= -REVISION_SHOWN_MIN),
                "by_month": moves,
            }
    return out


def first_stored_digest(line: Line, anchor: date) -> str | None:
    """A digest of what Meridian first stored for the 24 months to the
    anchor: every stored figure the comparison in
    detail.vintage.first_stored can rest on. Stored months do not normally
    change, but a late member-state file can add rows to one (history,
    22 June 2026). In the value signature, so that such a change makes a new
    version of the finding rather than leaving a stale comparison live."""
    stored = line.first_stored
    if not stored:
        return None
    rows = []
    for k in range(23, -1, -1):
        month = month_add(anchor, -k)
        if month in stored:
            rows.append([month.isoformat(), round(stored[month], 2)])
    blob = json.dumps(rows, separators=(",", ":"))
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()[:16]


def _vintage_block(line: Line, anchor: date, pb: dict,
                   series: "Series | None" = None) -> dict:
    """What footing the finding's months are on, and whether its comparisons
    may be shown (see VINTAGE_*).

    `comparisons` is 'ok' or 'withheld'. Withheld means the month's own
    figure stands, but its rate, records, runs and running totals rest on
    earlier months that are not on the same footing as the month. No page
    shows them. They stay in the finding, marked, for audit."""
    v = dict(line.vintage or {})
    basis = v.get("basis") or VINTAGE_FIRST_RELEASE
    if basis == VINTAGE_FIRST_RELEASE:
        return {
            "basis": basis, "first_print": True, "comparisons": "ok",
            "label": "first-release figures",
            "statement": ("Each month as the source first published it, read from "
                          "that month's own release. Later revisions by the source "
                          "are not applied."),
        }
    if basis == VINTAGE_FIRST_STORED:
        if v.get("withhold_comparisons"):
            return {
                "basis": basis, "first_print": False, "comparisons": "withheld",
                "withheld_reason": v.get("why") or "stored_months_have_drifted",
                "label": "figures as Meridian first stored them",
                "statement": (
                    "Each month as Meridian stored it when the month was first "
                    "read. Eurostat has revised earlier months since ("
                    + EUROSTAT_DRIFT_MEASURED + "), and its current series has "
                    "not been read, so the comparisons computed on the stored "
                    "months are withheld."),
            }
        return {
            "basis": basis, "first_print": False, "comparisons": "ok",
            "drift": v.get("drift") or "not_measured",
            "label": "figures as Meridian first stored them",
            "statement": (
                "Each month as Meridian stored it when the month was first read; "
                "the months have not been read again. The source revises earlier "
                "months, and how far the stored months have drifted from its "
                "current figures has not been measured."),
        }
    covers_to = date.fromisoformat(v["covers_to"])
    as_of = date.fromisoformat(v["as_of"])
    out: dict[str, Any] = {
        k: v.get(k) for k in ("vintage_id", "snapshot_id", "dataset", "source_url",
                              "content_sha256", "source_updated_at", "fetched_at",
                              "as_of", "covers_to")
    }
    out["basis"] = basis
    out["first_print"] = False
    if anchor > covers_to:
        out.update({
            "comparisons": "withheld",
            "withheld_reason": "current_series_does_not_reach_the_month",
            "label": "the month as first stored",
            "statement": (
                f"Eurostat's current series, as published on {_day_words(as_of)}, "
                f"reaches {fmt_month(covers_to)} and does not yet include "
                f"{fmt_month(anchor)}. The month's figure is the one Meridian "
                "stored from Eurostat's monthly file; comparisons are withheld "
                "until the current series includes the month."),
        })
        return out
    out.update({
        "comparisons": "ok",
        "label": f"Eurostat's figures as published on {_day_words(as_of)}",
        "statement": (
            f"Eurostat's figures as published on {_day_words(as_of)}, with earlier "
            "months as Eurostat has revised them: the basis of the growth rates "
            "in its own release. Read from its Comext data service and kept as a "
            "dated version; every version read is kept."),
        "first_stored": _first_stored_block(line, anchor, pb, series),
    })
    return out


def _build_finding(line: Line, anchor: date, lines_by_key: dict, fx: dict) -> dict | None:
    """Everything `emit_finding` needs for one line at one anchor, or None
    when no currency has a figure for the month."""
    bases: dict[str, dict] = {}
    withheld: list[str] = []
    for ccy, series in line.bases.items():
        check = (line.printed_checks or {}).get((ccy, line.flow, "monthly", anchor))
        if check is None:
            check = (line.printed_checks or {}).get((ccy, line.flow, "cumulative_jan_feb", anchor))
        if check is not None and not check["agree"]:
            # GACC's two tables disagree about this month beyond rounding:
            # say nothing in this currency rather than pick one.
            withheld.append(ccy)
            continue
        basis = compute_basis(series, anchor, line.wordings[ccy])
        if basis is not None:
            bases[ccy] = basis
    if not bases:
        return {"withheld": withheld} if withheld else None
    primary = next((c for c in line.primary_order if c in bases), sorted(bases)[0])
    pb = bases[primary]
    obs_ids: set = set()
    for basis in bases.values():
        obs_ids |= _collect_ids(basis)
    cited_by_month_range = False
    if line.ids_resolver is not None:
        periods: set = set()
        for basis in bases.values():
            periods |= _evidence_periods(basis)
        obs_ids |= set(line.ids_resolver(periods))
        cited_by_month_range = True
    vint = _vintage_block(line, anchor, pb, line.bases[primary])
    withheld_comparisons = vint["comparisons"] == "withheld"
    if line.vintage_rows is not None and not withheld_comparisons:
        # A series read from the source's data service cites the rows of that
        # version, in their own table, for the months the finding cites.
        periods = set()
        for basis in bases.values():
            periods |= _evidence_periods(basis)
        vint["row_ids"] = list(line.vintage_rows(periods))
        vint["rows_cover"] = ("the anchor month, each comparator month and each "
                              "fact's evidence months; sums of many months are "
                              "cited by their month range")
        # What Meridian first stored, shown beside the current figures, is
        # drillable too: the observations behind the month and the month a
        # year earlier go on the finding.
        for name in ("anchor", "year_earlier"):
            blk = (vint.get("first_stored") or {}).get(name) or {}
            obs_ids |= set(blk.get("obs_ids") or ())
    notable = [] if withheld_comparisons else [f for f in pb["facts"] if f["notable"]]
    trade_12m = _trade_12m_eur(lines_by_key, line, anchor, fx)
    yoy = pb["changes"]["yoy"]
    rate_to_eur = 1.0 if primary == "EUR" else fx.get((primary, anchor))
    contribution = None
    if yoy.get("abs") is not None:
        contribution = {
            "currency": primary,
            "abs": yoy["abs"],
            "eur": yoy["abs"] * rate_to_eur if rate_to_eur is not None else None,
        }
    printed = None
    if line.printed_checks:
        printed = {}
        for (ccy, flow, kind, period), chk in line.printed_checks.items():
            if flow == line.flow and period == anchor:
                printed.setdefault(ccy, {})[kind] = chk
    period_words = (
        f"January-February {anchor.year}" if pb["level"]["months"] == 2 else fmt_month(anchor)
    )
    head = f"{line.subject}, {period_words}: {pb['level']['text']}"
    rate_words = None
    shown = yoy.get("printed_pct") if yoy.get("printed_pct") is not None else yoy.get("pct")
    if shown is not None and not withheld_comparisons:
        rate_words = (f"{'up' if shown >= 0 else 'down'} {fmt_pct(shown)} on a year earlier"
                      + (" (printed rate)" if yoy.get("printed_pct") is not None else ""))
        head += f", {rate_words}"
    if withheld_comparisons:
        # The title and the opening line carry the month's figure and
        # nothing else: no rate and no record reaches a list of findings.
        title = head + " (comparisons withheld)"
        body_lines = [head + ". " + vint["statement"]]
    else:
        title = head + (f"; {notable[0]['text']}" if notable else "")
        body_lines = [head + "."]
    for ccy in ([primary] + [c for c in sorted(bases) if c != primary]):
        b = bases[ccy]
        body_lines.append("")
        if withheld_comparisons:
            body_lines.append(
                f"Computed, and WITHHELD from every page ({ccy}, "
                f"{b['level']['text']}):")
        else:
            body_lines.append(f"In {ccy}, as published, {b['level']['text']}:")
        if not b["facts"]:
            body_lines.append("  no comparative fact met the storage thresholds.")
        for f in b["facts"]:
            body_lines.append(f"  {'*' if f['notable'] else '-'} {f['text']}")
        body_lines.append(f"  {b['window']['statement']}")
    if not withheld_comparisons:
        body_lines.append("")
        body_lines.append(vint["statement"])
        if vint["basis"] != VINTAGE_SOURCE_CURRENT:
            body_lines.append(
                "A rate computed here can differ from the rate the source prints."
            )
    fs = vint.get("first_stored") or {}
    for key, what in (("anchor", "the month"), ("year_earlier", "the month a year earlier")):
        blk = fs.get(key)
        # At one decimal place: a gap that would print as 0.0% is left out.
        if blk and blk.get("pct") is not None and abs(blk["pct"]) >= REVISION_SHOWN_MIN:
            body_lines.append(
                f"Meridian first stored {what} ({fmt_month(date.fromisoformat(blk['period']))}) "
                f"as {fmt_money(blk['stored'], primary)}; Eurostat's current figure is "
                f"{fmt_money(blk['current'], primary)} ({blk['pct'] * 100:+.1f}%)."
            )
    before = fs.get("twelve_before")
    if before:
        body_lines.append(
            f"Eurostat's current figures for the {before['months']} months before "
            f"({fmt_month(date.fromisoformat(before['start']))} to "
            f"{fmt_month(date.fromisoformat(before['end']))}) against what Meridian "
            f"first stored for each: {before['min_pct'] * 100:+.1f}% to "
            f"{before['max_pct'] * 100:+.1f}% ({before['up']} higher, "
            f"{before['down']} lower)."
        )
    for note in line.notes or []:
        body_lines.append(note)
    if withheld:
        body_lines.append(
            "Withheld in " + ", ".join(withheld) + ": GACC's headline table and "
            "partner table disagree about this month beyond rounding."
        )
    detail = {
        "method": METHOD,
        "series": {
            "key": line.key, "family": line.family, "flow": line.flow,
            "subject": line.subject, "entity": line.entity,
            "currencies": sorted(bases),
        },
        "windows": {"anchor_period": anchor.isoformat(),
                    "anchor_months": pb["level"]["months"]},
        "primary_basis": primary,
        "bases": bases,
        "cross_currency": _cross_currency(bases),
        "eur": _eur_context(line, anchor, fx),
        "printed_check": printed,
        "withheld_bases": withheld,
        "promotion": {
            "fixed_place": line.fixed_place,
            "entrepot": line.entrepot,
            "trade_12m_eur": trade_12m,
            "value_floor_eur": VALUE_FLOOR_EUR_12M,
            "floor_met": bool(trade_12m is not None and trade_12m >= VALUE_FLOOR_EUR_12M),
            "contribution": contribution,
            "notable_count": len(notable),
            "max_rarity_months": max((f["rarity_months"] for f in notable), default=0),
            "comparisons": vint["comparisons"],
        },
        "vintage": vint,
        "citation": (
            {
                "observation_ids_cover": (
                    "the month and the month a year earlier as Meridian first "
                    "stored them (the comparison under vintage.first_stored). "
                    "The figures themselves are from Eurostat's current series, "
                    "whose rows are listed under vintage.row_ids"),
                "vintage_rows_cover": vint["rows_cover"],
            } if vint.get("row_ids") is not None else {
                "observation_ids_cover": (
                    "the anchor month, each comparator month and each fact's evidence months"
                    + ("; running totals are cited by their month range, because each "
                       "month is thousands of source rows" if cited_by_month_range else "")
                ),
            }
        ),
        "notes": list(line.notes or []),
        "caveat_codes": _caveat_codes(line, bases, vint),
    }
    value_fields = {
        "method": METHOD,
        "anchor": anchor.isoformat(),
        "primary_basis": primary,
        "bases": sorted(bases),
        "level": round(pb["level"]["value"], 2),
        "yoy_pct": round(yoy["pct"], 6) if yoy.get("pct") is not None else None,
        "printed_yoy_pct": yoy.get("printed_pct"),
        "facts_digest": facts_digest(bases),
        # Every figure the facts rest on, so a revised earlier month makes a
        # new version even where no claim changes (see inputs_digest).
        "inputs_digest": inputs_digest(
            {ccy: line.bases[ccy] for ccy in bases}, anchor),
        "floor_met": detail["promotion"]["floor_met"],
        # A finding moves from 'withheld' to 'ok' when the current series
        # arrives; that is a new version even where no number changed.
        "vintage_basis": vint["basis"],
        "comparisons": vint["comparisons"],
    }
    if vint.get("first_stored"):
        # The stored figures shown beside the current ones (see
        # first_stored_digest). Absent for a line with no such comparison.
        value_fields["first_stored_digest"] = first_stored_digest(line, anchor)
    return {
        "natural_key": (line.key, anchor.strftime("%Y-%m")),
        "value_fields": value_fields,
        "observation_ids": sorted(obs_ids),
        "score": float(len(notable)),
        "title": title,
        "body": "\n".join(body_lines),
        "detail": _slim_ids(detail),
        "bases": bases,
        "withheld": withheld,
    }


def load_lines(families: tuple | None = None) -> tuple[list[Line], dict]:
    """Every line, or only the families asked for (a family that is not
    wanted is not read at all: HMRC's months are thousands of rows each)."""
    want = set(families) if families else {"gacc", "eurostat", "hmrc"}
    gacc, inventory = load_gacc_lines() if "gacc" in want else ([], {})
    reporters = tuple(r for r, fam in (("eu27", "eurostat"), ("uk", "hmrc"))
                      if fam in want)
    europe = load_europe_lines(reporters) if reporters else []
    return gacc + europe, inventory


def detect_comparative_facts(
    anchors: int = 2,
    *,
    dry_run: bool = False,
    families: tuple | None = None,
) -> dict:
    """Compute comparative facts for every line at its latest `anchors`
    months and store one finding per (line, month).

    `anchors`: how many of each line's most recent published months to
    cover. The default of two keeps the latest month and the one before it
    current (so a late revision to the previous month is picked up); pass a
    larger number to backfill.

    `dry_run`: compute and count, write nothing. The returned dict then
    carries `by_anchor` (per month: lines, stored facts, notable facts by
    kind, lines above the value floor with a two-year extreme) and the
    loader's inventory, for calibrating the thresholds before they reach a
    page.

    Returns counts: emitted, inserted_new, confirmed_existing, superseded,
    lines, skipped_no_basis, withheld_crosscheck.
    """
    import anomalies
    import findings_io

    counts: dict[str, Any] = {
        "emitted": 0, "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "lines": 0, "skipped_no_basis": 0, "withheld_crosscheck": 0,
    }
    lines, inventory = load_lines(families)
    if families:
        lines = [l for l in lines if l.family in families]
    counts["lines"] = len(lines)
    fx = _fx_table()
    lines_by_key = {l.key: l for l in lines}

    def work():
        for line in lines:
            for anchor in line.anchors[-anchors:] if anchors else line.anchors:
                built = _build_finding(line, anchor, lines_by_key, fx)
                if built is None:
                    counts["skipped_no_basis"] += 1
                    continue
                if built.get("withheld"):
                    counts["withheld_crosscheck"] += len(built["withheld"])
                if "detail" not in built:
                    continue
                yield line, anchor, built

    if dry_run:
        by_anchor: dict[str, dict] = {}
        for line, anchor, built in work():
            row = by_anchor.setdefault(anchor.isoformat(), {
                "lines": 0, "facts_stored": 0, "facts_notable": 0,
                "notable_by_kind": {}, "window_records": 0,
                "lines_for_unusual_list": 0, "by_family": {},
            })
            row["lines"] += 1
            row["by_family"][line.family] = row["by_family"].get(line.family, 0) + 1
            primary = built["bases"][built["detail"]["primary_basis"]]
            for f in primary["facts"]:
                row["facts_stored"] += 1
                if f["notable"]:
                    row["facts_notable"] += 1
                    row["notable_by_kind"][f["kind"]] = row["notable_by_kind"].get(f["kind"], 0) + 1
                if f.get("window_record") and f["kind"] == "extreme":
                    row["window_records"] += 1
            if qualifies_as_unusual(built["detail"]):
                row["lines_for_unusual_list"] += 1
        counts["dry_run"] = True
        counts["by_anchor"] = dict(sorted(by_anchor.items()))
        counts["inventory"] = inventory
        return counts

    with anomalies._conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]
    try:
        for line, anchor, built in work():
            with anomalies._conn() as conn, conn.cursor() as cur:
                _, action = findings_io.emit_finding(
                    cur,
                    scrape_run_id=analysis_run_id,
                    kind="anomaly",
                    subkind=SUBKIND,
                    natural_key=findings_io.nk_comparative_facts(*built["natural_key"]),
                    value_fields=built["value_fields"],
                    observation_ids=built["observation_ids"],
                    score=built["score"],
                    title=built["title"],
                    body=built["body"],
                    detail=built["detail"],
                )
            anomalies._tally(counts, action)
        with anomalies._conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("comparative-facts analysis failed")
        with anomalies._conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def gaps_report(inventory: dict) -> list[str]:
    """Lines for a dry run: the months GACC partner lines lack inside their
    own spans, by published currency."""
    gaps = inventory.get("gacc_months_not_held")
    if gaps is None:
        return []
    totals = inventory.get("gacc_flow_lines_by_currency") or {}
    if not any(gaps.values()):
        return ["GACC partner lines: no month is missing inside any line's own span."]
    out = ["GACC months not held inside a line's own span (export and import "
           "lines; a gap removes the year-on-year rate twelve months later, "
           "restarts runs, and is named beside each \"since\" claim that spans it):"]
    for ccy, by_month in gaps.items():
        for month, n in by_month.items():
            out.append(f"  {ccy} {month[:7]}: {n} of {totals.get(ccy, 0)} lines")
    return out


def format_dry_run(counts: dict) -> str:
    """The dry run as a table a person can read in a terminal: one row per
    month, then what the loaders did and did not use."""
    lines = [
        "Comparative facts, dry run (nothing written).",
        f"Lines: {counts.get('lines', 0)}   "
        f"withheld by the GACC table cross-check: {counts.get('withheld_crosscheck', 0)}",
        "",
        f"{'month':<9}{'lines':>6}{'stored':>8}{'notable':>9}{'records':>9}{'unusual':>9}  notable by kind",
    ]
    for anchor, row in (counts.get("by_anchor") or {}).items():
        kinds = ", ".join(f"{k} {v}" for k, v in sorted(row["notable_by_kind"].items()))
        lines.append(
            f"{anchor[:7]:<9}{row['lines']:>6}{row['facts_stored']:>8}"
            f"{row['facts_notable']:>9}{row['window_records']:>9}"
            f"{row['lines_for_unusual_list']:>9}  {kinds}"
        )
    lines += [
        "",
        "stored  = facts that met the storage thresholds (primary currency)",
        "notable = facts eligible for the top of a page",
        "records = monthly figures that are the highest or lowest in the data held",
        "unusual = lines that would reach the 'unusual this month' list: no fixed",
        "          place, not an entrepot, above the value floor, with a two-year",
        "          high or low or a broken run. If this runs to dozens, raise",
        "          VALUE_FLOOR_EUR_12M or NOTABLE_SPAN_MONTHS before it reaches a page.",
    ]
    inv = counts.get("inventory") or {}
    orphans = inv.get("gacc_labels_without_a_line") or {}
    lines.append("")
    if orphans:
        lines.append("GACC partner labels held but attached to no line "
                     "(add a country_aliases row, or a GACC_LABEL_HISTORY entry "
                     "for an older spelling):")
        for label, n in orphans.items():
            lines.append(f"  {label!r}: {n} observations")
    else:
        lines.append("Every GACC partner label held is attached to a line.")
    lines += gaps_report(inv)
    for ccy, months in (inv.get("gacc_headline_months") or {}).items():
        if months:
            lines.append(f"GACC headline table ({ccy}): {len(months)} months, "
                         f"{months[0][:7]} to {months[-1][:7]}. A world record can "
                         "only be claimed inside the months held.")
        else:
            lines.append(f"GACC headline table ({ccy}): none held. Run "
                         "`python scrape.py --gacc-replay-snapshots` to parse the stored pages.")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Promotion rules (read by the page builders; printed on the Method tab)
# ---------------------------------------------------------------------------

# Facts in the order a page shows them for a line.
FACT_PRIORITY = (
    "extreme", "rate_extreme", "running_total", "streak", "count_above",
    "same_month_extreme", "two_year",
)


def ranked_facts(basis: dict, *, notable_only: bool = True) -> list[dict]:
    """A basis's facts in display order: by kind (FACT_PRIORITY), then the
    rarer first."""
    facts = [f for f in basis.get("facts", []) if f["notable"] or not notable_only]
    order = {k: i for i, k in enumerate(FACT_PRIORITY)}
    return sorted(facts, key=lambda f: (order.get(f["kind"], 99), -f.get("rarity_months", 0)))


def qualifies_as_unusual(detail: dict) -> bool:
    """The rule for the "unusual this month" list: a line without a fixed
    place, not an entrepot, not a bloc that overlaps most other partners, a
    flow (not a balance), above the value floor, whose figure or growth rate
    is the highest or lowest for at least NOTABLE_SPAN_MONTHS, or which broke
    a run of at least NOTABLE_BREAK_AFTER."""
    promo = detail.get("promotion") or {}
    if promo.get("fixed_place") or promo.get("entrepot") or not promo.get("floor_met"):
        return False
    if promo.get("comparisons") == "withheld":
        return False
    series = detail.get("series") or {}
    if series.get("flow") == "balance":
        return False
    if (series.get("entity") or {}).get("aggregate_kind") in OVERLAPPING_AGGREGATES:
        return False
    basis = (detail.get("bases") or {}).get(detail.get("primary_basis")) or {}
    return bool(unusual_facts(basis))


def unusual_facts(basis: dict) -> list[dict]:
    out = []
    for f in basis.get("facts", []):
        if not f["notable"]:
            continue
        if f["kind"] in ("extreme", "rate_extreme") and f.get("rarity_months", 0) >= NOTABLE_SPAN_MONTHS:
            out.append(f)
        elif f["kind"] == "streak" and f.get("state") == "break":
            out.append(f)
    return sorted(out, key=lambda f: -f.get("rarity_months", 0))
