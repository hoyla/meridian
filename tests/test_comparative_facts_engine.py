"""The comparative-facts engine: arithmetic and wording, no database.

The rules under test are the guards in the module docstring of
comparative_facts.py. Real figures are used where they exist: GACC's
headline table for November 2026 and the Eurostat EU-27/China series in
tests/fixtures/eu27_cn_only_monthly_2019_2026.json.
"""

from __future__ import annotations

import json
import pathlib
from datetime import date

import pytest

import comparative_facts as cf
from comparative_facts import Point, Series, Wording, compute_basis, month_add

FIXTURES = pathlib.Path(__file__).parent / "fixtures"

W_FLOW = Wording(subject="exports", currency="USD")
W_BAL = Wording(subject="the balance", currency="USD", kind="balance")


def _monthly(start: date, values, **kw) -> list[Point]:
    return [Point(month_add(start, i), float(v), obs_ids=(1000 + i,), **kw)
            for i, v in enumerate(values)]


def _facts(basis, kind, **match):
    out = [f for f in basis["facts"] if f["kind"] == kind]
    for k, v in match.items():
        out = [f for f in out if f.get(k) == v]
    return out


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def test_money_is_house_style_and_always_a_magnitude():
    assert cf.fmt_money(117.54e9, "USD") == "$117.5bn"
    assert cf.fmt_money(-117.54e9, "USD") == "$117.5bn"
    assert cf.fmt_money(1.1595e12, "USD") == "$1.16tn"
    assert cf.fmt_money(6.79e9, "GBP") == "£6.79bn"
    assert cf.fmt_money(41.74e9, "EUR") == "€41.7bn"
    assert cf.fmt_money(3.05e12, "CNY") == "3.05tn yuan"
    assert cf.fmt_money(4.2e8, "EUR") == "€420m"
    assert cf.fmt_money(100e9, "USD", trim=True) == "$100bn"
    assert cf.fmt_money(8e9, "EUR", trim=True) == "€8bn"


def test_round_rung_is_one_significant_figure_at_or_below():
    assert cf.round_rung(429.7e9) == 400e9
    assert cf.round_rung(117.5e9) == 100e9
    assert cf.round_rung(34.9e9) == 30e9
    assert cf.round_rung(-34.9e9) == 30e9
    assert cf.round_rung(0) is None


def test_ordinals():
    assert [cf.ordinal(n) for n in (1, 3, 12, 13, 21, 22, 111)] == [
        "first", "third", "twelfth", "13th", "21st", "22nd", "111th"]


def test_point_and_series_refuse_malformed_input():
    with pytest.raises(ValueError):
        Point(date(2026, 3, 15), 1.0)
    with pytest.raises(ValueError):
        Point(date(2026, 3, 1), 1.0, months=2)       # a block sits on February
    with pytest.raises(ValueError):
        Series([Point(date(2026, 3, 1), 1.0), Point(date(2026, 3, 1), 2.0)])
    with pytest.raises(ValueError):                   # January AND a combined figure
        Series([Point(date(2025, 1, 1), 1.0), Point(date(2025, 2, 1), 2.0, months=2)])


# ---------------------------------------------------------------------------
# Extremes
# ---------------------------------------------------------------------------


def test_highest_since_names_the_month_that_last_beat_it():
    # 40 months; a peak of 90 at month 10, then lower, then 80 at the end.
    values = [50] * 10 + [90] + [60] * 28 + [80]
    s = Series(_monthly(date(2023, 1, 1), values))
    anchor = month_add(date(2023, 1, 1), len(values) - 1)
    b = compute_basis(s, anchor, W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["since"] == month_add(date(2023, 1, 1), 10).isoformat()
    assert f["months_span"] == 29
    assert f["window_record"] is False
    assert f["rank"] == 2 and f["n_compared"] == 40
    assert f["notable"] is True                      # 29 months >= 24
    assert f["text"].startswith("the highest monthly figure since November 2023 ($90")
    # The evidence carries the anchor and the month that beat it.
    roles = {e["role"] for e in f["evidence"]}
    assert roles == {"anchor", "last_beaten_by"}
    assert f["evidence"][1]["obs_ids"] == [1010]


def test_an_extreme_under_a_year_is_not_stored():
    values = [50] * 30 + [70] + [60] * 5 + [65]     # 70 was six months ago
    s = Series(_monthly(date(2023, 1, 1), values))
    b = compute_basis(s, month_add(date(2023, 1, 1), len(values) - 1), W_FLOW)
    assert _facts(b, "extreme", direction="high") == []


def test_record_states_its_window_and_the_previous_high():
    values = list(range(10, 50))                     # 40 rising months
    s = Series(_monthly(date(2023, 1, 1), values))
    b = compute_basis(s, date(2026, 4, 1), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["window_record"] is True and f["since"] is None
    assert f["window_start"] == "2023-01-01"
    assert "in first-release data held since January 2023" in f["text"]
    assert "the previous high was" in f["text"] and "March 2026" in f["text"]
    assert f["notable"] is True


def test_a_record_on_a_short_window_is_worded_as_such_and_not_promoted():
    """The false-record guard: fourteen months of data cannot support
    'the highest in data held since ...' as a headline."""
    s = Series(_monthly(date(2025, 1, 1), list(range(10, 24))))   # 14 months
    b = compute_basis(s, date(2026, 2, 1), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["window_record"] is True
    assert f["notable"] is False
    assert "in the 14 months of data held" in f["text"]


def test_missing_months_inside_the_span_are_declared():
    pts = _monthly(date(2023, 1, 1), [90] + [50] * 30)
    pts = [p for p in pts if p.period not in (date(2024, 5, 1), date(2024, 6, 1))]
    pts.append(Point(date(2025, 8, 1), 80.0, obs_ids=(7,)))
    b = compute_basis(Series(pts), date(2025, 8, 1), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["missing_months"] == ["2024-05-01", "2024-06-01"]
    # Named while there are few enough to name ...
    assert "May 2024 and June 2024 are not held" in f["text"]
    # ... and left to the page, which says it once, in the short forms.
    assert "not held" not in f["text_short"]
    assert "not held" not in f["text_core"]


def test_many_missing_months_are_counted_not_listed():
    assert cf.missing_months_words(["2025-06-01"]) == "June 2025 is not held"
    assert cf.missing_months_words(["2025-06-01", "2023-01-01", "2024-03-01"]) == (
        "January 2023, March 2024 and June 2025 are not held")
    four = ["2023-01-01", "2023-02-01", "2024-03-01", "2025-06-01"]
    assert cf.missing_months_words(four) == "4 months in between are not held"
    assert cf.missing_months_words([]) == ""


def test_a_record_by_a_narrow_margin_says_so_and_prints_both_figures():
    """Production, November 2026: China's surplus with the EU was the largest
    in data held by about 0.1%, and both months printed as '$34.8bn'. First
    prints revise, so a margin under NARROW_RECORD_MARGIN is worded as
    narrow, with an extra decimal place on both figures."""
    values = [20e9] * 40 + [34.79e9, 30e9, 34.83e9]
    w = Wording(subject="China's trade balance with the EU", currency="USD", kind="balance")
    b = compute_basis(Series(_monthly(date(2023, 6, 1), values), kind="balance"),
                      date(2026, 12, 1), w)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["window_record"] is True and f["narrow"] is True
    assert f["margin_pct"] == pytest.approx((34.83 - 34.79) / 34.79)
    assert f["text"] == ("the largest monthly surplus in first-release data held since "
                         "June 2023, by a narrow margin: $34.83bn against $34.79bn in "
                         "October 2026")
    assert f["text_core"] == ("the largest monthly surplus in first-release data held "
                              "since June 2023, by a narrow margin")
    assert f["notable"] is True          # still a record; the wording carries the caution


def test_a_narrow_record_keeps_the_usual_precision_when_that_already_differs():
    values = [200e9] * 40 + [288.0e9, 289.0e9]           # 0.35% apart
    b = compute_basis(Series(_monthly(date(2023, 6, 1), values)), date(2026, 11, 1), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["narrow"] is True
    assert f["text"].endswith("by a narrow margin: $289.0bn against $288.0bn in October 2026")


def test_a_derived_january_named_in_a_claim_is_marked_as_derived():
    """Production, June 2026: 'the previous high was a surplus of $122.6bn in
    January 2026', a month GACC never published on its own."""
    values = [20e9] * 31 + [40e9, 25e9, 25e9, 25e9, 25e9, 45e9]     # Jan 2026 = 40
    pts = _monthly(date(2023, 6, 1), values)
    jan = date(2026, 1, 1)
    pts = [Point(p.period, p.value, derived=(p.period == jan)) for p in pts]
    b = compute_basis(Series(pts), date(2026, 6, 1), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["text"].endswith("the previous high was $40.0bn in January 2026 "
                              "(derived: the two-month total minus February)")
    # ... and when it is the month last beaten by.
    b = compute_basis(Series([p for p in pts if p.period <= date(2026, 5, 1)]),
                      date(2026, 5, 1), W_FLOW)
    assert not _facts(b, "extreme", direction="high")       # 25 after 40: span under 12 months


def test_a_clear_record_is_not_called_narrow():
    values = [20e9] * 40 + [30e9, 34.83e9]
    b = compute_basis(Series(_monthly(date(2023, 6, 1), values)), date(2026, 11, 1), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["narrow"] is False
    assert "narrow" not in f["text"] and "the previous high was" in f["text"]


def test_a_margin_too_small_to_print_is_given_as_a_percentage():
    values = [20e9] * 40 + [34.8300e9, 34.8301e9]
    b = compute_basis(Series(_monthly(date(2023, 6, 1), values)), date(2026, 11, 1), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["narrow"] is True
    assert f["text"].endswith("by a narrow margin: within 0.00% of the previous high, "
                              "in October 2026")


def test_a_flat_series_sets_no_record():
    """Every month equals every other, so nothing beats the anchor and a scan
    for 'the highest since' never stops. That is not a record: the level was
    reached last month."""
    b = compute_basis(Series(_monthly(date(2023, 1, 1), [15e9] * 47)),
                      date(2026, 11, 1), W_FLOW)
    assert _facts(b, "extreme") == []
    assert _facts(b, "rate_extreme") == []
    assert _facts(b, "same_month_extreme") == []
    zeros = compute_basis(Series(_monthly(date(2023, 1, 1), [0.0] * 47)),
                          date(2026, 11, 1), W_FLOW)
    assert _facts(zeros, "extreme") == []


def test_matching_an_old_high_is_a_joint_record_not_a_new_one():
    values = [50e9] * 5 + [90e9] + [60e9] * 40 + [90e9]
    start = date(2023, 1, 1)
    b = compute_basis(Series(_monthly(start, values)), month_add(start, 46), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["window_record"] is True and f["tied"] is True
    assert f["text"] == ("equal to the highest monthly figure in first-release data "
                         "held since January 2023 (matching June 2023)")
    assert f["text_core"] == f["text"]
    assert f["narrow"] is False and "narrow" not in f["text"]
    # Rare because the level was last reached 41 months earlier, not because
    # the window is 47 months long.
    assert f["rarity_months"] == 41 and f["months_span"] == 47
    assert f["notable"] is True
    assert {e["role"] for e in f["evidence"]} == {"anchor", "equals"}


def test_the_same_level_a_few_months_ago_is_not_rare_however_old_the_last_higher_month():
    values = [95e9] + [60e9] * 40 + [90e9, 70e9, 90e9]
    start = date(2023, 1, 1)
    b = compute_basis(Series(_monthly(start, values)), month_add(start, 43), W_FLOW)
    # 'The highest since January 2023; matching September 2026' is true and
    # says nothing: two months ago is not rare.
    assert _facts(b, "extreme", direction="high") == []


def test_a_tie_shortens_the_rarity_of_a_since_claim():
    values = [95e9] + [60e9] * 3 + [90e9] + [60e9] * 38 + [90e9]
    start = date(2023, 1, 1)
    b = compute_basis(Series(_monthly(start, values)), month_add(start, 43), W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["text"].startswith("the highest monthly figure since January 2023 ($95.0bn)")
    assert f["text"].endswith("; matching May 2023")
    assert f["months_span"] == 43 and f["rarity_months"] == 39 and f["tied"] is True


def test_equal_printed_rates_are_a_joint_fastest_not_a_new_one():
    """GACC prints rates to one decimal place, so equal rates are ordinary."""
    start = date(2023, 1, 1)
    values = [100e9 + i * 1e9 for i in range(47)]
    rates = {month_add(start, i): 0.05 for i in range(47)}
    rates[month_add(start, 14)] = 0.302
    rates[month_add(start, 46)] = 0.302
    pts = [Point(p.period, p.value, obs_ids=p.obs_ids, printed_yoy=rates[p.period])
           for p in _monthly(start, values)]
    b = compute_basis(Series(pts), month_add(start, 46), W_FLOW)
    (f,) = _facts(b, "rate_extreme", direction="high")
    assert f["tied"] is True and f["rarity_months"] == 32
    assert f["text"] == ("equal to the fastest year-on-year growth in rates held since "
                         "January 2023 (on the source's printed rates), matching March 2024")
    # The same rate a month earlier would not be stored at all.
    rates[month_add(start, 45)] = 0.302
    pts = [Point(p.period, p.value, obs_ids=p.obs_ids, printed_yoy=rates[p.period])
           for p in _monthly(start, values)]
    b = compute_basis(Series(pts), month_add(start, 46), W_FLOW)
    assert _facts(b, "rate_extreme", direction="high") == []


def test_the_same_calendar_month_at_the_same_level_is_not_a_record():
    """Six Novembers at one level: 'the highest November in data held' would
    be true of every one of them."""
    start = date(2020, 1, 1)
    flat = [10e9 + (i % 12) * 1e9 for i in range(83)]          # each month repeats yearly
    b = compute_basis(Series(_monthly(start, flat)), date(2026, 11, 1), W_FLOW)
    assert _facts(b, "same_month_extreme") == []
    # Matching a November of four years earlier is a joint record, and says so.
    values = list(flat)
    for year, v in ((2020, 9e9), (2021, 9e9), (2022, 30e9), (2023, 9e9), (2024, 9e9),
                    (2025, 9e9), (2026, 30e9)):
        values[(year - 2020) * 12 + 10] = v
    b = compute_basis(Series(_monthly(start, values)), date(2026, 11, 1), W_FLOW)
    (f,) = _facts(b, "same_month_extreme", direction="high")
    assert f["tied"] is True
    assert f["text"] == ("equal to the highest November in first-release data held "
                         "since January 2020 (7 years compared, matching 2022)")


def test_balance_extremes_are_worded_by_sign():
    values = [10] * 36 + [30]
    b = compute_basis(Series(_monthly(date(2023, 1, 1), values), kind="balance"),
                      date(2026, 1, 1), W_BAL)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["text"].startswith("the largest monthly surplus in first-release data held")
    # A deficit: the LOW extreme is the largest deficit.
    values = [-10] * 36 + [-30]
    b = compute_basis(Series(_monthly(date(2023, 1, 1), values), kind="balance"),
                      date(2026, 1, 1), W_BAL)
    (f,) = _facts(b, "extreme", direction="low")
    assert f["text"].startswith("the largest monthly deficit in first-release data held")


# ---------------------------------------------------------------------------
# The combined January-February rule
# ---------------------------------------------------------------------------


def _with_block(block_value: float, anchor_value: float):
    """Twelve months of 2024 at 50, a combined Jan-Feb 2025 figure, then
    March 2025 to February 2027 at 50 with the anchor last."""
    pts = _monthly(date(2024, 1, 1), [50] * 12)
    pts.append(Point(date(2025, 2, 1), block_value, months=2, obs_ids=(77,)))
    pts += _monthly(date(2025, 3, 1), [50] * 23 + [anchor_value])
    return Series(pts), date(2027, 2, 1)


def test_block_whose_mean_beats_the_anchor_stops_the_scan():
    """Jan-Feb 2025 combined = 200, a mean of 100 a month. One of the two
    months was at least 100, so an anchor of 80 cannot be the highest since
    before that block."""
    s, anchor = _with_block(200.0, 80.0)
    b = compute_basis(s, anchor, W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["since"] == "2025-02-01" and f["since_is_combined"] is True
    assert f["months_span"] == 24
    assert "since at least the combined January-February 2025 figure" in f["text"]
    assert "a monthly average of $100" in f["text"]


def test_block_whose_mean_is_below_the_anchor_is_skipped_and_declared():
    """Jan-Feb 2025 combined = 120, a mean of 60. An anchor of 80 beats the
    mean, but one of the two months could still have been above 80 (say 85
    and 35). The block is neither counted as beaten nor as beating."""
    s, anchor = _with_block(120.0, 80.0)
    b = compute_basis(s, anchor, W_FLOW)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["window_record"] is True
    assert f["not_comparable"] == ["2025-02-01"]
    assert "combined January-February figures for 2025 cannot be compared month by month" in f["text"]
    # The rank is among single months only.
    assert f["n_compared"] == 12 + 23 + 1


def test_block_anchor_gets_no_all_month_extreme_but_is_compared_with_other_jan_feb_totals():
    pts = []
    for year, total in ((2020, 100), (2021, 140), (2022, 150), (2023, 145), (2024, 160)):
        pts.append(Point(date(year, 2, 1), float(total), months=2, obs_ids=(year,)))
        pts += _monthly(date(year, 3, 1), [70] * 10)
    pts.append(Point(date(2025, 2, 1), 170.0, months=2, obs_ids=(2025,)))
    b = compute_basis(Series(pts), date(2025, 2, 1), W_FLOW)
    assert _facts(b, "extreme") == []
    (f,) = _facts(b, "same_month_extreme", direction="high")
    assert f["window_record"] is True and f["years_compared"] == 6
    assert "highest January-February total" in f["text"]
    # Year-on-year for a block is against the previous year's block.
    assert b["changes"]["yoy"]["pct"] == pytest.approx(170 / 160 - 1)


def test_single_january_is_not_compared_with_years_published_as_one_figure():
    pts = []
    for year in (2020, 2021, 2022, 2023, 2024, 2025):
        pts.append(Point(date(year, 2, 1), 100.0, months=2))
        pts += _monthly(date(year, 3, 1), [50] * 10)
    pts += _monthly(date(2026, 1, 1), [55, 45])
    s = Series(pts)
    b = compute_basis(s, date(2026, 2, 1), W_FLOW)
    # No like-for-like February a year earlier: the rate is withheld with a reason.
    assert b["changes"]["yoy"]["pct"] is None
    assert b["changes"]["yoy"]["reason"] == "combined_release"
    # But January and February together ARE comparable.
    jf = b["jan_feb"]
    assert jf["value"] == 100.0 and jf["how"] == "sum_of_months"
    assert jf["prior_value"] == 100.0 and jf["prior_how"] == "published_combined"
    assert jf["pct"] == pytest.approx(0.0)


def test_published_cumulative_is_preferred_for_jan_feb_together():
    pts = _monthly(date(2026, 1, 1), [55, 45])
    ytd = {date(2026, 2, 1): Point(date(2026, 2, 1), 100.4, obs_ids=(9,))}
    s = Series(pts, ytd=ytd)
    assert s.jan_feb_total(2026) == (100.4, (9,), "published_cumulative")


# ---------------------------------------------------------------------------
# Same-month extremes
# ---------------------------------------------------------------------------


def test_lowest_october_is_found_when_no_all_month_low_exists():
    """Real case: EU-27 exports to China in October 2026 were not the lowest
    month in the series, but they were the lowest October."""
    raw = json.loads((FIXTURES / "eu27_cn_only_monthly_2019_2026.json").read_text())
    pts = [Point(date.fromisoformat(p), float(exp)) for p, _imp, exp in raw["rows"]]
    b = compute_basis(Series(pts), date(2026, 10, 1),
                      Wording(subject="EU-27 exports to China", currency="EUR"))
    assert _facts(b, "extreme", direction="low") == []
    (f,) = _facts(b, "same_month_extreme", direction="low")
    assert f["window_record"] is True and f["years_compared"] == 8
    assert f["text"].startswith("the lowest October in first-release data held since January 2019")


def test_same_month_extreme_needs_five_years():
    s = Series(_monthly(date(2023, 1, 1), list(range(10, 50))))
    b = compute_basis(s, date(2026, 4, 1), W_FLOW)
    assert _facts(b, "same_month_extreme") == []


def test_same_month_extreme_is_not_promoted_beside_a_notable_all_month_extreme():
    raw = json.loads((FIXTURES / "eu27_cn_only_monthly_2019_2026.json").read_text())
    pts = [Point(date.fromisoformat(p), float(imp)) for p, imp, _exp in raw["rows"]]
    b = compute_basis(Series(pts), date(2026, 10, 1),
                      Wording(subject="EU-27 imports from China", currency="EUR"))
    (hi,) = _facts(b, "extreme", direction="high")
    assert hi["since"] == "2022-09-01" and hi["notable"] is True
    (same,) = _facts(b, "same_month_extreme", direction="high")
    assert same["notable"] is False and same["redundant_with"] == "extreme"


# ---------------------------------------------------------------------------
# Real Eurostat series: the checks made by hand on 16 December 2026
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def eu_rows():
    raw = json.loads((FIXTURES / "eu27_cn_only_monthly_2019_2026.json").read_text())
    return [(date.fromisoformat(p), float(i), float(e)) for p, i, e in raw["rows"]]


def test_eu_deficit_october_2026_is_the_largest_in_the_series(eu_rows):
    pts = [Point(p, i - e) for p, i, e in eu_rows]
    w = Wording(subject="the EU-27's goods trade balance with China", currency="EUR",
                kind="balance", positive_noun="deficit", negative_noun="surplus")
    b = compute_basis(Series(pts, kind="balance"), date(2026, 10, 1), w)
    assert b["level"]["text"] == "a deficit of €42.2bn"
    (f,) = _facts(b, "extreme", direction="high")
    assert f["window_record"] is True
    assert f["runner_up"]["period"] == "2026-09-01"
    assert f["text"] == (
        "the largest monthly deficit in first-release data held since January 2019; "
        "the previous high was a deficit of €41.7bn in September 2026"
    )
    (c,) = _facts(b, "count_above")
    assert c["threshold"] == 40e9 and c["count"] == 3 and c["count_in_year"] == 2
    assert c["occasions"] == ["2022-09-01", "2026-09-01", "2026-10-01"]
    assert c["text"] == ("the third monthly deficit above €40bn in first-release data "
                         "held since January 2019, and the second in 2026")


def test_eu_running_total_measures_against_the_2022_record_year(eu_rows):
    pts = [Point(p, i - e) for p, i, e in eu_rows]
    w = Wording(subject="the EU-27's goods trade balance with China", currency="EUR",
                kind="balance", positive_noun="deficit", negative_noun="surplus")
    b = compute_basis(Series(pts, kind="balance"), date(2026, 10, 1), w)
    rt = b["running_total"]
    assert rt["record_year"] == 2022
    assert rt["record_value"] == pytest.approx(397.8e9, rel=1e-3)   # the published €397bn
    assert rt["how"] == "sum_of_months" and rt["months_left"] == 2
    assert rt["exceeded"] is False
    (f,) = _facts(b, "running_total")
    assert "89% of the full-year record deficit of €397.8bn in 2022" in f["text"]
    assert "; the same months of 2025 added €59.1bn" in f["text"]


def test_eu_imports_streak_and_thresholds_for_the_next_release(eu_rows):
    pts = [Point(p, i) for p, i, _e in eu_rows]
    b = compute_basis(Series(pts), date(2026, 10, 1),
                      Wording(subject="EU-27 imports from China", currency="EUR"))
    (st,) = _facts(b, "streak")
    assert st["state"] == "run" and st["direction"] == "rise" and st["periods"] == 12
    assert st["text"] == "the twelfth consecutive monthly rise on a year earlier"
    nxt = b["next_release"]
    assert nxt["period"] == "2026-11-01" and nxt["shape"] == "single"
    by_kind = {t["kind"]: t for t in nxt["thresholds"]}
    assert by_kind["record_high"]["value"] == pytest.approx(61.06e9, rel=1e-3)
    assert "the September 2022 figure" in by_kind["record_high"]["text"]
    assert "A rise would be the 13th in a row" in by_kind["yoy_sign"]["text"]
    assert "the first after 12 consecutive rises" in by_kind["yoy_sign"]["text"]
    assert by_kind["base_effect"]["text"].startswith("the comparison month, November 2025, was itself up")


def test_a_run_cut_short_by_a_month_not_held_is_a_floor_in_the_preview():
    """Production, November 2026: June 2025 is not held in dollars, so June
    2026 has no year-on-year rate and every run restarts in July 2026. The
    run is then 'at least' five long, and the threshold for the next month
    must not call a sixth rise 'the sixth in a row'."""
    start = date(2023, 1, 1)
    pts = [Point(month_add(start, i), 100.0 * (1.02 ** i)) for i in range(47)]   # to Nov 2026
    pts = [p for p in pts if p.period != date(2025, 6, 1)]
    b = compute_basis(Series(pts), date(2026, 11, 1), W_FLOW)
    (st,) = _facts(b, "streak")
    assert st["periods"] == 5 and st["truncated"] is True
    assert st["text"] == "at least the fifth consecutive monthly rise on a year earlier"
    by_kind = {t["kind"]: t for t in b["next_release"]["thresholds"]}
    assert ("A rise would be at least the sixth in a row; a fall would be the first "
            "after at least 5 consecutive rises") in by_kind["yoy_sign"]["text"]


# ---------------------------------------------------------------------------
# Rates: one basis throughout
# ---------------------------------------------------------------------------


def test_printed_rates_are_used_only_when_every_month_has_one():
    pts = [Point(month_add(date(2023, 1, 1), i), 100.0 + i, printed_yoy=0.05)
           for i in range(40)]
    assert compute_basis(Series(pts), pts[-1].period, W_FLOW)["rate_basis"] == "printed"
    gap = list(pts)
    gap[10] = Point(gap[10].period, gap[10].value)          # one month lacks a printed rate
    b = compute_basis(Series(gap), gap[-1].period, W_FLOW)
    assert b["rate_basis"] == "computed"
    # Both anchor rates are still stored side by side.
    assert b["changes"]["yoy"]["printed_pct"] == 0.05
    assert b["changes"]["yoy"]["pct"] == pytest.approx((139 - 127) / 127)


def test_a_derived_january_does_not_rule_out_the_printed_basis():
    """2026: GACC published February on its own, so January is recovered as
    the cumulative minus February. It is not a published figure and has no
    printed rate. Every published month has one, so comparisons stay on
    GACC's printed rates, and the derived month simply has no rate."""
    pts = [Point(month_add(date(2023, 1, 1), i), 100.0 + i, printed_yoy=0.05)
           for i in range(40)]
    pts[36] = Point(pts[36].period, pts[36].value, derived=True)     # January 2026
    assert pts[36].period == date(2026, 1, 1)
    b = compute_basis(Series(pts), pts[-1].period, W_FLOW)
    assert b["rate_basis"] == "printed"
    # A published month without a printed rate still forces the fallback.
    pts[20] = Point(pts[20].period, pts[20].value)
    assert compute_basis(Series(pts), pts[-1].period, W_FLOW)["rate_basis"] == "computed"


def test_fastest_growth_since_on_printed_rates():
    """Shaped on GACC's imports in November 2026: +41.8%, the fastest since
    May 2021 (+51.1% as printed then)."""
    start = date(2019, 1, 1)
    rates = {date(2021, 5, 1): 0.511, date(2026, 10, 1): 0.352, date(2026, 11, 1): 0.418}
    pts = []
    m = start
    while m <= date(2026, 11, 1):
        pts.append(Point(m, 100.0, printed_yoy=rates.get(m, 0.05)))
        m = month_add(m, 1)
    b = compute_basis(Series(pts), date(2026, 11, 1), Wording(subject="imports", currency="USD"))
    (f,) = _facts(b, "rate_extreme", direction="high")
    assert f["since"] == "2021-05-01" and f["rate_basis"] == "printed"
    assert f["text"] == ("the fastest year-on-year growth since May 2021 "
                         "(up 51.1%, on the source's printed rates)")
    assert f["notable"] is True
    prev = b["changes"]["yoy_previous"]
    assert prev["period"] == "2026-10-01" and prev["printed_pct"] == 0.352


def test_no_rate_facts_for_a_balance():
    b = compute_basis(Series(_monthly(date(2022, 1, 1), [10] * 48), kind="balance"),
                      date(2025, 12, 1), W_BAL)
    assert _facts(b, "rate_extreme") == []
    assert b["changes"]["two_year"] is None


def test_percentage_change_is_withheld_across_a_change_of_sign():
    pts = _monthly(date(2024, 1, 1), [5] * 12 + [-3] * 12)
    b = compute_basis(Series(pts, kind="balance"), date(2025, 6, 1), W_BAL)
    yoy = b["changes"]["yoy"]
    assert yoy["pct"] is None and yoy["reason"] == "sign_change"
    assert yoy["abs"] == -8.0


# ---------------------------------------------------------------------------
# Streaks
# ---------------------------------------------------------------------------


def _from_rates(rates, start=date(2024, 1, 1)):
    """A series whose computed year-on-year rates are `rates` (a year of
    base values at 100 is prepended)."""
    base = [100.0] * 12
    values = list(base)
    for i, r in enumerate(rates):
        values.append(values[i] * (1 + r))
    return Series(_monthly(month_add(start, -12), values)), month_add(start, len(rates) - 1)


def test_run_of_rises_counts_periods():
    s, anchor = _from_rates([-0.02, 0.01, 0.02, 0.03])
    (f,) = _facts(compute_basis(s, anchor, W_FLOW), "streak")
    assert f["state"] == "run" and f["periods"] == 3 and f["truncated"] is False
    assert f["text"] == "the third consecutive monthly rise on a year earlier"
    assert f["notable"] is False                    # under six periods


def test_first_fall_after_a_long_run_is_a_break():
    s, anchor = _from_rates([-0.01] + [0.02] * 7 + [-0.04])
    (f,) = _facts(compute_basis(s, anchor, W_FLOW), "streak")
    assert f["state"] == "break" and f["direction"] == "fall"
    assert f["previous_run"]["periods"] == 7
    assert f["text"] == "the first fall on a year earlier after 7 consecutive rises"
    assert f["notable"] is True


def test_run_that_reaches_the_start_of_the_data_says_at_least():
    s, anchor = _from_rates([0.02] * 8)
    (f,) = _facts(compute_basis(s, anchor, W_FLOW), "streak")
    assert f["truncated"] is True
    assert f["text"].startswith("at least the eighth consecutive monthly rise")


def test_a_flat_month_ends_a_run():
    s, anchor = _from_rates([0.02, 0.02, 0.0, 0.02, 0.02])
    (f,) = _facts(compute_basis(s, anchor, W_FLOW), "streak")
    assert f["periods"] == 2


def test_combined_figure_counts_as_one_period_and_two_months():
    pts = _monthly(date(2023, 3, 1), [100] * 10)                  # Mar-Dec 2023
    pts.append(Point(date(2023, 2, 1), 200.0, months=2))
    pts.append(Point(date(2024, 2, 1), 220.0, months=2))          # +10%
    pts += _monthly(date(2024, 3, 1), [110] * 3)                  # +10% each
    (f,) = _facts(compute_basis(Series(pts), date(2024, 5, 1), W_FLOW), "streak")
    assert f["periods"] == 4 and f["months"] == 5
    assert "covering 5 months" in f["text"]


def test_balance_reports_a_change_of_sign_only():
    always = Series(_monthly(date(2023, 1, 1), [5] * 40), kind="balance")
    assert _facts(compute_basis(always, date(2026, 4, 1), W_BAL), "streak") == []
    flipped = Series(_monthly(date(2023, 1, 1), [5] * 39 + [-2]), kind="balance")
    (f,) = _facts(compute_basis(flipped, date(2026, 4, 1), W_BAL), "streak")
    assert f["text"] == "the first deficit after at least 39 consecutive surpluses"


# ---------------------------------------------------------------------------
# Counts, two-year change
# ---------------------------------------------------------------------------


def test_first_month_above_a_round_number():
    values = [80] * 36 + [117.5]
    s = Series([Point(p.period, p.value * 1e9) for p in _monthly(date(2023, 1, 1), values)],
               kind="balance")
    (f,) = _facts(compute_basis(s, date(2026, 1, 1), W_BAL), "count_above")
    assert f["threshold"] == 100e9 and f["count"] == 1
    assert f["text"] == ("the first monthly surplus above $100bn in first-release data "
                         "held since January 2023")
    assert f["notable"] is True


def test_count_above_is_dropped_once_it_is_commonplace():
    s = Series(_monthly(date(2023, 1, 1), [150] * 40))
    assert _facts(compute_basis(s, date(2026, 4, 1), W_FLOW), "count_above") == []


def test_two_year_change_exposes_a_base_effect():
    """Shaped on China's exports to the US in November 2026: up 40.2% after
    a 28.6% fall a year earlier, which is flat over two years."""
    pts = [Point(date(2024, 11, 1), 100.0), Point(date(2025, 11, 1), 71.4),
           Point(date(2026, 11, 1), 71.4 * 1.402)]
    b = compute_basis(Series(pts), date(2026, 11, 1), W_FLOW)
    ty = b["changes"]["two_year"]
    assert ty["leg_now_pct"] == pytest.approx(0.402)
    assert ty["leg_prior_pct"] == pytest.approx(-0.286)
    assert ty["pct"] == pytest.approx(0.001, abs=1e-3)
    (f,) = _facts(b, "two_year")
    assert f["base_effect"] is True and f["notable"] is True
    assert f["text"] == ("up 40.2% on a year earlier after a 28.6% fall the year before: "
                         "level with two years earlier")


# ---------------------------------------------------------------------------
# Running total against the record year (GACC's real November 2026 figures)
# ---------------------------------------------------------------------------


def _gacc_balance_series():
    """Monthly world balance is flat filler except the anchor; the cumulative
    figures are GACC's printed ones: 11,595.1 for January-November 2026 and
    11,889.8 for 2025 (USD 100 million, preliminary)."""
    pts = []
    for year in (2023, 2024, 2025):
        pts += _monthly(date(year, 1, 1), [80e9] * 12)
    pts += _monthly(date(2026, 1, 1), [100e9] * 10 + [117.54e9])
    ytd = {
        date(2023, 12, 1): Point(date(2023, 12, 1), 823.2e9, obs_ids=(2312,)),
        date(2024, 12, 1): Point(date(2024, 12, 1), 992.2e9, obs_ids=(2412,)),
        date(2025, 12, 1): Point(date(2025, 12, 1), 1188.98e9, obs_ids=(2512,)),
        date(2025, 11, 1): Point(date(2025, 11, 1), 1075.8e9, obs_ids=(2511,)),
        date(2026, 11, 1): Point(date(2026, 11, 1), 1159.51e9, obs_ids=(2611,)),
    }
    return Series(pts, kind="balance", ytd=ytd, combined_jan_feb_release=True)


def test_running_total_uses_the_published_cumulative_and_names_what_december_needs():
    w = Wording(subject="China's trade balance", currency="USD", kind="balance",
                total_note="preliminary cumulative figures")
    b = compute_basis(_gacc_balance_series(), date(2026, 11, 1), w)
    rt = b["running_total"]
    assert rt["how"] == "published_cumulative" and rt["obs_ids"] == [2611]
    assert rt["record_year"] == 2025 and rt["record_obs_ids"] == [2512]
    assert rt["needed"] == pytest.approx(29.47e9)
    assert rt["remaining_months_last_year"] == pytest.approx(1188.98e9 - 1075.8e9)
    (f,) = _facts(b, "running_total")
    assert f["notable"] is True                      # 98% of the record
    assert f["text"] == (
        "a surplus of $1.16tn for January to November 2026, 98% of the full-year record "
        "surplus of $1.19tn in 2025; December needs more than $29.5bn to pass it; "
        "December 2025 added $113.2bn (preliminary cumulative figures)"
    )
    by_kind = {t["kind"]: t for t in b["next_release"]["thresholds"]}
    assert by_kind["record_year"]["value"] == pytest.approx(29.47e9)
    assert by_kind["record_year"]["text"] == (
        "above $29.5bn would take the 2026 total past the full-year record surplus "
        "of $1.19tn in 2025"
    )


def test_december_reports_the_full_year_and_its_rank():
    s = _gacc_balance_series()
    pts = list(s.points) + [Point(date(2026, 12, 1), 120e9)]
    ytd = dict(s.ytd)
    ytd[date(2026, 12, 1)] = Point(date(2026, 12, 1), 1279.5e9, obs_ids=(2612,))
    s2 = Series(pts, kind="balance", ytd=ytd, combined_jan_feb_release=True)
    b = compute_basis(s2, date(2026, 12, 1), W_BAL)
    (f,) = _facts(b, "running_total")
    assert f["full_year_rank"] == 1
    assert f["text"].startswith("a surplus of $1.28tn for 2026, the largest full-year total")
    assert "above $1.19tn in 2025" in f["text"]
    # After December, GACC's next figures cover January and February together.
    nxt = b["next_release"]
    assert nxt["shape"] == "jan_feb_combined" and nxt["period"] == "2027-02-01"
    assert "January and February together" in nxt["shape_note"].replace("\n", " ")


def test_running_total_is_withheld_when_a_month_is_missing_and_no_cumulative_is_published():
    pts = [p for p in _monthly(date(2024, 1, 1), [10] * 30) if p.period != date(2026, 3, 1)]
    b = compute_basis(Series(pts), date(2026, 6, 1), W_FLOW)
    assert b["running_total"] is None
    assert _facts(b, "running_total") == []


def test_no_record_comparison_across_a_change_of_sign():
    pts = _monthly(date(2023, 1, 1), [-5] * 24 + [4] * 6)
    b = compute_basis(Series(pts, kind="balance"), date(2025, 6, 1), W_BAL)
    assert _facts(b, "running_total") == []


# ---------------------------------------------------------------------------
# Next-release thresholds, window statement, digest
# ---------------------------------------------------------------------------


def test_january_february_thresholds_compare_two_month_totals():
    pts = []
    for year, total in ((2021, 400), (2022, 500), (2023, 480), (2024, 520), (2025, 540)):
        pts.append(Point(date(year, 2, 1), float(total), months=2, obs_ids=(year,)))
        pts += _monthly(date(year, 3, 1), [260] * 10)
    pts += _monthly(date(2026, 1, 1), [280, 290])
    pts += _monthly(date(2026, 3, 1), [300] * 10)
    s = Series(pts, combined_jan_feb_release=True)
    nxt = compute_basis(s, date(2026, 12, 1), W_FLOW)["next_release"]
    assert nxt["shape"] == "jan_feb_combined" and nxt["months"] == 2
    by_kind = {t["kind"]: t for t in nxt["thresholds"]}
    # 2026 published the two months separately: its total is their sum, 570.
    assert by_kind["record_high"]["value"] == 570.0
    assert "the highest January-February total" in by_kind["record_high"]["text"]
    assert by_kind["yoy_sign"]["value"] == 570.0
    assert by_kind["base_effect"]["pct"] == pytest.approx(570 / 540 - 1)


def test_series_without_the_gacc_release_shape_gets_single_month_thresholds_in_january():
    s = Series(_monthly(date(2022, 1, 1), list(range(100, 148))))
    nxt = compute_basis(s, date(2025, 12, 1), W_FLOW)["next_release"]
    assert nxt["shape"] == "single" and nxt["period"] == "2026-01-01"


def test_window_statement_names_the_window_blocks_and_gaps():
    pts = [Point(date(2025, 2, 1), 100.0, months=2)] + _monthly(date(2025, 3, 1), [50] * 12)
    pts = [p for p in pts if p.period != date(2025, 7, 1)]
    w = compute_basis(Series(pts), date(2026, 2, 1), W_FLOW)["window"]
    assert w["start"] == "2025-01-01" and w["months"] == 14
    assert w["combined_jan_feb_years"] == [2025]
    assert w["missing_months"] == ["2025-07-01"]
    assert "not an all-time record" in w["statement"]
    assert "one combined figure in 2025" in w["statement"]


def test_no_basis_without_a_figure_for_the_anchor():
    assert compute_basis(Series(_monthly(date(2024, 1, 1), [1, 2, 3])), date(2025, 1, 1), W_FLOW) is None


def test_digest_tracks_claims_not_wording():
    s = Series(_monthly(date(2023, 1, 1), list(range(10, 50))))
    b1 = compute_basis(s, date(2026, 4, 1), W_FLOW)
    b2 = compute_basis(s, date(2026, 4, 1), Wording(subject="something else", currency="USD"))
    assert cf.facts_digest({"USD": b1}) == cf.facts_digest({"USD": b2})
    b3 = compute_basis(Series(_monthly(date(2023, 1, 1), list(range(10, 49)) + [5])),
                       date(2026, 4, 1), W_FLOW)
    assert cf.facts_digest({"USD": b1}) != cf.facts_digest({"USD": b3})


def test_every_fact_carries_text_evidence_and_a_notable_flag():
    raw = json.loads((FIXTURES / "eu27_cn_only_monthly_2019_2026.json").read_text())
    pts = [Point(date.fromisoformat(p), float(imp), obs_ids=(n,))
           for n, (p, imp, _exp) in enumerate(raw["rows"])]
    b = compute_basis(Series(pts), date(2026, 10, 1),
                      Wording(subject="EU-27 imports from China", currency="EUR"))
    assert b["facts"]
    for f in b["facts"]:
        assert f["text"] and isinstance(f["notable"], bool)
        assert f["evidence"] and all("obs_ids" in e and "period" in e for e in f["evidence"])
        assert "rarity_months" in f


# ---------------------------------------------------------------------------
# Bounds and edges found while testing the pages
# ---------------------------------------------------------------------------


def test_a_combined_figure_too_small_to_hide_a_higher_month_is_no_obstacle_to_a_high():
    """Jan-Feb 2025 combined = 70. A flow cannot be negative, so neither
    month alone was above 70, and an anchor of 80 beats both without knowing
    the split. The block is not reported as incomparable."""
    s, anchor = _with_block(70.0, 80.0)
    (f,) = _facts(compute_basis(s, anchor, W_FLOW), "extreme", direction="high")
    assert f["window_record"] is True and f["not_comparable"] == []
    assert "cannot be compared month by month" not in f["text"]


def test_that_bound_does_not_hold_for_a_balance_or_for_a_low():
    # A balance can be negative: 70 together could be +90 and -20.
    pts = list(_with_block(70.0, 80.0)[0].points)
    b = compute_basis(Series(pts, kind="balance"), date(2027, 2, 1), W_BAL)
    (f,) = _facts(b, "extreme", direction="high")
    assert f["not_comparable"] == ["2025-02-01"]
    assert "cannot be compared month by month" in f["text"]
    # A low: 120 together could be 110 and 10, below an anchor of 20.
    s, anchor = _with_block(120.0, 20.0)
    (f,) = _facts(compute_basis(s, anchor, W_FLOW), "extreme", direction="low")
    assert f["not_comparable"] == ["2025-02-01"]


def test_the_twelve_month_figure_sums_calendar_months_and_needs_all_twelve():
    pts = _monthly(date(2023, 1, 1), [10] * 12 + [12] * 12 + [15] * 12)
    roll = compute_basis(Series(pts), date(2025, 12, 1), W_FLOW)["changes"]["rolling_12m"]
    assert (roll["start"], roll["end"]) == ("2025-01-01", "2025-12-01")
    assert (roll["value"], roll["prior_value"]) == (180.0, 144.0)
    assert roll["abs"] == 36.0 and roll["pct"] == pytest.approx(0.25)
    assert roll["how"] == "sum_of_months"
    # Twelve months held but not the twelve before: a level and no rate.
    roll = compute_basis(Series(pts), date(2023, 12, 1), W_FLOW)["changes"]["rolling_12m"]
    assert roll["value"] == 120.0 and roll["prior_value"] is None and roll["pct"] is None
    # Fewer than twelve months held: no figure at all, not a part-year sum.
    assert compute_basis(Series(pts), date(2023, 6, 1), W_FLOW)["changes"]["rolling_12m"] is None
    # A month missing inside the window: the same.
    gap = [p for p in pts if p.period != date(2025, 3, 1)]
    assert compute_basis(Series(gap), date(2025, 12, 1), W_FLOW)["changes"]["rolling_12m"] is None
    # A month missing in the twelve before: the level stands, the rate does not.
    gap = [p for p in pts if p.period != date(2024, 3, 1)]
    roll = compute_basis(Series(gap), date(2025, 12, 1), W_FLOW)["changes"]["rolling_12m"]
    assert roll["value"] == 180.0 and roll["pct"] is None


def test_a_twelve_month_window_can_hold_a_combined_figure_but_not_half_of_one():
    pts = _monthly(date(2023, 1, 1), [10] * 12)
    pts.append(Point(date(2024, 2, 1), 24.0, months=2))
    pts += _monthly(date(2024, 3, 1), [12] * 10)
    pts.append(Point(date(2025, 2, 1), 30.0, months=2))
    pts += _monthly(date(2025, 3, 1), [15] * 10 + [16])       # to January 2026
    s = Series(pts)
    # The calendar year holds the whole of January-February 2025.
    roll = compute_basis(s, date(2025, 12, 1), W_FLOW)["changes"]["rolling_12m"]
    assert (roll["value"], roll["prior_value"]) == (180.0, 144.0)
    # So does the year to February 2025, which ends on the combined figure.
    roll = compute_basis(s, date(2025, 2, 1), W_FLOW)["changes"]["rolling_12m"]
    assert (roll["start"], roll["value"], roll["prior_value"]) == ("2024-03-01", 150.0, 124.0)
    # February 2025 to January 2026 would need February 2025 alone, which
    # GACC never published: no figure, not one with January 2025 inside it.
    assert compute_basis(s, date(2026, 1, 1), W_FLOW)["changes"]["rolling_12m"] is None


def test_no_twelve_month_rate_across_a_change_of_sign():
    pts = _monthly(date(2023, 1, 1), [-1] * 12 + [2] * 12)
    roll = compute_basis(Series(pts, kind="balance"), date(2024, 12, 1),
                         W_BAL)["changes"]["rolling_12m"]
    assert (roll["value"], roll["prior_value"], roll["abs"]) == (24.0, -12.0, 36.0)
    assert roll["pct"] is None


def _year_so_far(months_2026: int, monthly_2026: float, *, last_two_of_2025=(90.0, 250.0),
                 sign: float = 1.0) -> dict:
    """2024 is the record year (12 x 100 = 1,200). 2025 ran below it and
    ended strongly or weakly as given. 2026 runs at `monthly_2026`."""
    values = ([100.0] * 12 + [80.0] * 10 + list(last_two_of_2025)
              + [monthly_2026] * months_2026)
    pts = _monthly(date(2024, 1, 1), [sign * v for v in values])
    s = Series(pts, kind="balance" if sign < 0 else "flow")
    b = compute_basis(s, date(2026, months_2026, 1), W_BAL if sign < 0 else W_FLOW)
    (f,) = _facts(b, "running_total")
    return f


@pytest.mark.parametrize("months, monthly, last_two, notable, reason", [
    # 92% of the record with one month left: close enough on its own.
    (11, 100.0, (90.0, 250.0), True, "share_of_record"),
    # 83% with two months left, and the same two months of 2025 added 340
    # against the 200 needed: nearer a record than the share suggests.
    (10, 100.0, (90.0, 250.0), True, "last_years_remaining_months"),
    (9, 100.0, (90.0, 250.0), True, "last_years_remaining_months"),
    # The same arithmetic with four or more months left says little more
    # than "last year was big", so it promotes nothing.
    (8, 100.0, (90.0, 250.0), False, None),
    (6, 100.0, (90.0, 250.0), False, None),
    # Late in the year but out of reach on last year's showing.
    (10, 85.0, (80.0, 80.0), False, None),
    (11, 85.0, (80.0, 80.0), False, None),
])
def test_a_running_total_is_promoted_when_close_or_late_and_within_last_years_reach(
        months, monthly, last_two, notable, reason):
    f = _year_so_far(months, monthly, last_two_of_2025=last_two)
    assert (f["notable"], f["notable_reason"]) == (notable, reason)
    assert f["months_left"] == 12 - months


def test_the_same_rule_holds_for_a_running_deficit():
    f = _year_so_far(10, 100.0, sign=-1.0)
    assert (f["notable"], f["notable_reason"]) == (True, "last_years_remaining_months")
    assert f["text"] == (
        "a deficit of $1,000 for January to October 2026, 83% of the full-year record "
        "deficit of $1,200 in 2024; the remaining 2 months need more than $200 between "
        "them to pass it; the same months of 2025 added $340")
    assert _year_so_far(6, 100.0, sign=-1.0)["notable"] is False


def test_a_running_total_already_past_the_record_says_so_and_names_no_requirement():
    f = _year_so_far(10, 130.0, last_two_of_2025=(80.0, 80.0))
    assert f["exceeded"] is True and f["notable_reason"] == "record_passed"
    assert f["text"] == ("$1,300 for January to October 2026, already above the "
                         "full-year record of $1,200 in 2024")


def test_a_running_total_just_short_of_the_record_is_not_called_100_percent():
    """1,196 of 1,200 rounds to 100%, which beside "December needs more to
    pass it" would contradict itself."""
    f = _year_so_far(11, 1196.0 / 11, last_two_of_2025=(80.0, 80.0))
    assert f["share_of_record"] == pytest.approx(0.99667, abs=1e-5)
    assert f["exceeded"] is False
    assert ", just under 100% of the full-year record of $1,200 in 2024; December needs " in f["text"]
    # An ordinary share is still a plain rounded percentage.
    assert ", 92% of the full-year record" in _year_so_far(11, 100.0)["text"]


def test_a_flat_leg_is_neither_a_rise_nor_a_fall():
    pts = [Point(date(2024, 11, 1), 50.0), Point(date(2025, 11, 1), 50.0),
           Point(date(2026, 11, 1), 51.0)]
    (f,) = _facts(compute_basis(Series(pts), date(2026, 11, 1), W_FLOW), "two_year")
    assert f["text"] == ("up 2.0% on a year earlier after no change the year before: "
                         "2.0% above the level of two years earlier")
    pts = [Point(date(2024, 11, 1), 40.0), Point(date(2025, 11, 1), 50.0),
           Point(date(2026, 11, 1), 50.0)]
    (f,) = _facts(compute_basis(Series(pts), date(2026, 11, 1), W_FLOW), "two_year")
    assert f["text"] == ("unchanged on a year earlier after a 25.0% rise the year "
                         "before: 25.0% above the level of two years earlier")
    assert f["notable"] is False


def test_the_gaps_report_lists_months_not_held_by_currency_or_says_there_are_none():
    assert cf.gaps_report({}) == []
    assert cf.gaps_report({"gacc_months_not_held": {"USD": {}, "CNY": {}}}) == [
        "GACC partner lines: no month is missing inside any line's own span."]
    out = cf.gaps_report({
        "gacc_months_not_held": {"USD": {"2025-06-01": 62}, "CNY": {}},
        "gacc_flow_lines_by_currency": {"USD": 64, "CNY": 64}})
    assert out[0].startswith("GACC months not held inside a line's own span")
    assert out[1:] == ["  USD 2025-06: 62 of 64 lines"]
