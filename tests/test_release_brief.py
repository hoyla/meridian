"""The release brief: selection, ordering and wording, with no database.

Facts are computed in memory by the real engine from synthetic lines
(tests/brief_lines.py), then handed to release_brief exactly as stored
findings would be. Real figures are used where they exist: GACC's world
totals for November 2026 and the Eurostat EU-27/China series in
tests/fixtures/eu27_cn_only_monthly_2019_2026.json.

The rules under test are the ones the review of 15 December 2026 asked for:
the published figure first, one rate basis per comparison, fixed places, a
list of the unusual that states its own null result and its counter-evidence,
drivers by money, and thresholds that are never worded as forecasts.
"""

from __future__ import annotations

import json
import pathlib
from datetime import date

import pytest

import comparative_facts as cf
import release_brief as rb
from comparative_facts import Point, Series, month_add
from tests.brief_lines import (
    ANCHOR, START, europe_reporter, facts, fx_table, gacc_partner, months, series,
    steady,
)

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
OCT, NOV = date(2026, 10, 1), date(2026, 11, 1)


# ---------------------------------------------------------------------------
# A synthetic GACC month
# ---------------------------------------------------------------------------


def _world(**kw):
    """World totals. November 2026 is GACC's real pair (exports $429.73bn,
    imports $312.19bn) with its printed export rates for October and
    November (35.2% and 30.2%); the history is a steady rise."""
    printed = kw.pop("printed", {OCT: 0.352, NOV: 0.302})
    exp = series(steady(200e9, 1e9, **{"2026-11": 429.73e9}), printed=printed)
    imp = series(steady(150e9, 0.5e9, **{"2026-11": 312.19e9}))
    return gacc_partner("agg:world", None, exp, imp, fixed="world",
                        aggregate_kind="world")


def _eu():
    exp = series(steady(38e9, 0.12e9, **{"2026-11": 51.9e9, "2026-10": 49.5e9}),
                 start=date(2020, 3, 1))
    imp = series(steady(20e9, 0.05e9), start=date(2020, 3, 1))
    return gacc_partner("agg:eu_bloc", "the EU", exp, imp, fixed="eu",
                        aggregate_kind="eu_bloc")


def _us():
    # A fall a year earlier (the base), then a rebound: +40.4% on a low base.
    exp = series(steady(42e9, -0.05e9, **{"2025-11": 28.0e9, "2026-11": 39.3e9,
                                          "2026-10": 31e9}))
    return gacc_partner("iso:US", "the US", exp, series(steady(12e9)),
                        fixed="us", iso2="US")


def _uk():
    return gacc_partner("iso:GB", "the UK", series(steady(6e9, 0.005e9)),
                        series(steady(1.6e9)), fixed="uk", iso2="GB")


def _asean():
    return gacc_partner("agg:asean", "ASEAN", series(steady(30e9, 0.35e9)),
                        series(steady(22e9, 0.2e9)), aggregate_kind="asean")


def _japan():
    # Exports at their lowest in the data held; imports unremarkable.
    exp = series(steady(14e9, **{"2026-11": 11.2e9}))
    imp = series(lambda n, m: 15e9 + (n % 7) * 0.1e9)
    return gacc_partner("iso:JP", "Japan", exp, imp, iso2="JP")


def _hong_kong():
    # An entrepot spike that would lead any list ranked by size.
    exp = series(steady(24e9, **{"2026-11": 41e9}))
    return gacc_partner("iso:HK", "Hong Kong", exp, series(steady(1.2e9)),
                        iso2="HK", entrepot=True)


def _month(*extra, world=None):
    lines = (world or _world()) + _eu() + _us() + _uk() + _asean() + _japan() + _hong_kong()
    for more in extra:
        lines += more
    return facts(lines)


@pytest.fixture(scope="module")
def month():
    return _month()


def _wavy(base: float, amp: float = 0.4e9):
    """A line that sets no high, no low and no long run: it wobbles."""
    return lambda n, m: base + ((n * 7) % 5 - 2) * amp


# ---------------------------------------------------------------------------
# Sentences
# ---------------------------------------------------------------------------


def test_a_flow_sentence_carries_figure_rate_previous_rate_and_one_fact(month):
    assert rb.flow_sentence(month["gacc:agg:world:export"]) == (
        "China's exports were $429.7bn in November 2026, up 30.2% on a year "
        "earlier after 35.2% in October: the highest monthly figure in "
        "first-release data held since January 2019; the previous high was "
        "$293.0bn in October 2026.")


def test_the_core_form_drops_the_runner_up_and_the_month(month):
    s = rb.flow_sentence(month["gacc:agg:world:import"], subject="imports",
                         when=False, core=True)
    assert s.startswith("Imports were $312.2bn, up ")
    assert s.endswith("the highest monthly figure in first-release data held "
                      "since January 2019.")
    assert "previous high" not in s and "November" not in s


def test_two_rates_in_one_sentence_are_on_one_basis():
    """The shown rate is GACC's printed one. If no printed rate is held for
    the month before, the sentence gives no previous rate at all: a printed
    30.2% is never set beside a computed 35.9%."""
    f = _month(world=_world(printed={NOV: 0.302}))["gacc:agg:world:export"]
    assert f.rate() == (0.302, "printed")
    assert f.previous_rate("printed") is None
    assert f.previous_rate("computed") is not None
    s = rb.flow_sentence(f)
    assert "up 30.2% on a year earlier:" in s and " after " not in s


def test_rates_of_opposite_sign_name_their_direction(month):
    s = rb.flow_sentence(month["gacc:iso:US:export"], lead=False)
    assert s == ("China's exports to the US were $39.3bn in November 2026, up "
                 "40.4% on a year earlier after a fall of 18.3% in October.")


def test_an_aside_sits_beside_the_rate_it_restates(month):
    """The euro rate must follow the dollar rate directly. After a later
    clause (a record, a running total) 'that' would be read as the record."""
    s = rb.flow_sentence(month["gacc:agg:eu_bloc:export"], when=False, core=True,
                         aside="up 31.6% in euros, by our conversion")
    assert ("after 7.5% in October (up 31.6% in euros, by our conversion): "
            "the highest monthly figure") in s


def test_a_balance_sentence_does_not_give_last_month_twice(month):
    """When the record's runner-up is last month, the fact already states
    last month's figure."""
    s = rb.balance_sentence(month["gacc:agg:world:balance"])
    assert s == ("China's trade surplus was $117.5bn in November 2026, up 29.2% "
                 "on a year earlier: the largest monthly surplus in first-release "
                 "data held since January 2019; the previous high was a surplus "
                 "of $96.5bn in October 2026.")
    assert s.count("October") == 1
    # With no fact to carry it, last month's figure is stated.
    quiet = gacc_partner("iso:KR", "South Korea", series(_wavy(12e9)),
                         series(_wavy(9e9, 0.3e9)), iso2="KR")
    f = facts(_world() + quiet)["gacc:iso:KR:balance"]
    assert f.lead_fact() is None
    assert ", against $" in rb.balance_sentence(f)
    assert rb.balance_sentence(f).endswith(" in October.")


def test_a_balance_that_changed_sign_gets_no_percentage():
    """A surplus this year against a deficit a year earlier: a percentage
    change across zero means nothing, so the earlier figure is named."""
    exp = series(steady(10e9, **{"2026-11": 13e9}))
    imp = series(steady(9e9, **{"2025-11": 12e9}))
    f = facts(_world() + gacc_partner("iso:AU", "Australia", exp, imp,
                                      iso2="AU"))["gacc:iso:AU:balance"]
    assert f.rate() == (None, None) and f.yoy["reason"] == "sign_change"
    s = rb.balance_sentence(f, previous=False, lead=False)
    assert s == ("China's trade surplus with Australia was $4.00bn in November "
                 "2026, against a deficit of $2.00bn a year earlier.")


def test_the_running_total_is_a_sentence_of_its_own(month):
    s = rb.running_total_sentence(month["gacc:agg:world:balance"])
    # $4.96bn short of the record: never a rounded "100%" beside the
    # requirement that follows it.
    assert s.startswith("The running total is a surplus of $1.06tn for January "
                        "to November 2026, just under 100% of the full-year "
                        "record surplus")
    assert "December needs more than $4.96bn to pass it" in s
    # December reports the year, not a running total.
    dec = facts(_world() + _eu(), date(2025, 12, 1))["gacc:agg:world:balance"]
    assert rb.running_total_sentence(dec, always=True).startswith(
        "The full-year figure is ")


def test_a_base_effect_is_spelled_out(month):
    assert rb.base_effect_sentence(month["gacc:iso:US:export"]) == (
        "The rise follows a fall of 27.3% the year before, which leaves the "
        "figure 2.1% above its level of two years earlier.")
    # No base effect, no sentence.
    assert rb.base_effect_sentence(month["gacc:agg:asean:export"]) == ""


@pytest.mark.parametrize("pct, words", [
    (0.302, "up 30.2%"), (-0.014, "down 1.4%"), (0.0004, "unchanged"),
])
def test_updown(pct, words):
    assert rb._updown(pct) == words


def test_every_line_says_whose_figures_and_which_rates(month):
    wx, wm = month["gacc:agg:world:export"], month["gacc:agg:world:import"]
    ex = month["gacc:agg:eu_bloc:export"]
    assert rb._basis_note([wx], family="gacc") == (
        "China's customs figures in dollars, as GACC published them. Growth "
        "rates are GACC's own printed rates.")
    assert rb._basis_note([wx, wm], family="gacc").endswith(
        "Growth rates are GACC's printed rates where it prints them, otherwise "
        "computed from its tables as first published.")
    assert rb._basis_note([ex], family="gacc").endswith(
        "GACC prints no monthly growth rate for these lines, so the rates are "
        "computed from its dollar table as first published.")
    assert "no Hong Kong or Macao" in rb._basis_note([wx], family="eurostat")
    assert "one-off shipments" in rb._basis_note([wx], family="hmrc")
    assert rb.rate_basis_words(wx, "printed") == "GACC's printed rate"
    assert rb.rate_basis_words(ex, "computed") == (
        "computed from GACC's dollar table as first published")


# ---------------------------------------------------------------------------
# The five lines
# ---------------------------------------------------------------------------


def test_the_gacc_release_in_five_lines(month):
    drivers = rb.gacc_drivers(month, "export")
    brief = rb.gacc_brief(month, period=ANCHOR, drivers=drivers,
                          eur_rates={"gacc:agg:eu_bloc:export": 0.316})
    assert brief["title"] == "November 2026 in five lines"
    assert [ln["key"] for ln in brief["lines"]] == [
        "total", "balance", "europe", "drivers", "next"]
    by_key = {ln["key"]: ln for ln in brief["lines"]}
    # Every line cites the findings behind it, and says what its rates are.
    for ln in brief["lines"]:
        assert ln["finding_ids"] and ln["basis"]
    assert by_key["total"]["finding_ids"] == [
        month["gacc:agg:world:export"].fid, month["gacc:agg:world:import"].fid]
    assert "(up 31.6% in euros, by our conversion)" in by_key["europe"]["text"]
    assert "China's exports to the UK were" in by_key["europe"]["text"]
    # The US line explains a large rate that is mostly its base.
    assert ("Exports to the US were up 40.4% on a year earlier. The rise "
            "follows a fall of 27.3% the year before") in by_key["drivers"]["text"]
    assert by_key["next"]["text"].startswith(
        "Figures for December 2026 and the full year are due from GACC about "
        "13 January 2027 (our estimate from past years")
    assert "To watch, for China's trade balance: above $4.96bn would take the " \
           "2026 total past the full-year record surplus" in by_key["next"]["text"]
    assert by_key["next"]["basis"].startswith("A threshold, not a forecast.")
    assert brief["caution"].startswith("One month is not a trend.")
    assert "Lunar New Year" not in brief["caution"]          # November: no holiday


def test_the_five_lines_carry_say_and_do_not_say_pairs(month):
    brief = rb.gacc_brief(month, period=ANCHOR)
    mirror, record = brief["wording"]
    assert mirror["say"] == ("China's customs data show exports to the EU up "
                             "12.4% in dollar terms.")
    assert mirror["not"] == "EU imports from China rose 12.4%."
    assert "Eurostat measures the EU's imports" in mirror["why"]
    assert record["not"] == "A record."
    assert record["say"].startswith("The highest since January 2019, the start of")


def test_no_five_lines_without_the_world_export_line():
    f = facts(_eu() + _us())
    assert rb.gacc_available(f) is False
    assert rb.gacc_brief(f, period=ANCHOR) is None


def test_a_month_beside_lunar_new_year_says_so_in_the_caution():
    lines = _world() + _eu()
    feb = date(2026, 2, 1)
    f = rb.facts_in_memory(lines, feb, fx_table(), family="gacc")
    brief = rb.gacc_brief(f, period=feb)
    assert ("Lunar New Year falls on 17 February 2026, against 29 January 2025 "
            "a year earlier.") in brief["caution"]
    assert "the two months are compared together" in brief["caution"]


# ---------------------------------------------------------------------------
# Fixed places
# ---------------------------------------------------------------------------


def test_the_world_eu_uk_and_us_lines_always_appear(month):
    fixed = rb.gacc_fixed(month)
    assert [r["label"] for r in fixed] == ["World", "EU", "UK", "US"]
    for r in fixed:
        assert set(r["cells"]) == {"export", "import", "balance"}
        assert len(r["notes"]) <= rb.FIXED_NOTES_CAP
        assert r["notes_total"] >= len(r["notes"])
    world = fixed[0]["cells"]
    assert world["export"]["value"] == "$429.7bn"
    assert world["export"]["rate"] == "+30.2%" and world["export"]["rate_basis"] == "printed"
    assert world["import"]["rate_basis"] == "computed"
    assert world["balance"]["value"] == "a surplus of $117.5bn"
    assert world["export"]["finding_id"] == month["gacc:agg:world:export"].fid


def test_a_fixed_place_with_no_facts_is_left_out_not_invented():
    fixed = rb.gacc_fixed(facts(_world() + _us()))
    assert [r["label"] for r in fixed] == ["World", "US"]


# ---------------------------------------------------------------------------
# Unusual this month
# ---------------------------------------------------------------------------


def _rising(line_id, name, base, step=0.1e9, **kw):
    """A partner whose exports and imports set a new high every month."""
    return gacc_partner(line_id, name, series(steady(base, step)),
                        series(steady(base * 0.6, step * 0.6)), **kw)


def test_the_unusual_list_states_its_own_null_result():
    quiet = gacc_partner("iso:KR", "South Korea", series(_wavy(12e9)),
                         series(_wavy(9e9, 0.3e9)), iso2="KR")
    un = rb.gacc_unusual(facts(_world() + _us() + quiet))
    assert un["rows"] == [] and un["rest"] == [] and un["qualified"] == 0
    assert un["null"] == ("No partner line above the value floor set a two-year "
                          "high or low or broke a long run this month.")
    assert un["split"] == ""


def test_fixed_places_entrepots_overlapping_blocs_and_small_partners_never_qualify(month):
    rcep = _rising("agg:rcep", "RCEP members", 60e9, 0.5e9, aggregate_kind="rcep")
    belt = _rising("agg:belt_road", "Belt and Road countries", 90e9, 0.5e9,
                   aggregate_kind="belt_road")
    # A record for a partner with under EUR 10bn of trade in 12 months.
    tiny = gacc_partner("iso:NZ", "New Zealand",
                        series(steady(0.05e9, **{"2026-11": 0.45e9})),
                        series(steady(0.07e9)), iso2="NZ")
    f = _month(rcep, belt, tiny)
    keys = {r["key"] for r in rb.gacc_unusual(f)["rows"] + rb.gacc_unusual(f)["rest"]}
    assert keys == {"gacc:agg:asean:export", "gacc:agg:asean:import",
                    "gacc:iso:JP:export"}
    # Each of those was left out for a stated reason, not for want of a fact.
    for key in ("gacc:agg:world:export", "gacc:iso:HK:export", "gacc:agg:rcep:export",
                "gacc:iso:NZ:export"):
        assert cf.unusual_facts(f[key].basis), key
        assert not cf.qualifies_as_unusual(f[key].detail), key
    assert f["gacc:iso:NZ:export"].promotion["floor_met"] is False


def test_unusual_lines_are_ranked_by_rarity_then_by_money(month):
    un = rb.gacc_unusual(month)
    assert [r["key"] for r in un["rows"]] == [
        "gacc:agg:asean:export",      # +$4.2bn on a year earlier
        "gacc:iso:JP:export",         # -$2.8bn
        "gacc:agg:asean:import",      # +$2.4bn
    ]
    # Equal rarity (the whole window, January 2019 to November 2026), so the
    # order is by the size of the change in money, whichever way it went.
    assert [r["rarity_months"] for r in un["rows"]] == [95, 95, 95]
    row = un["rows"][1]
    assert row["value"] == "$11.2bn" and row["rate"] == "-20.0%"
    assert row["rate_basis"] == "computed" and row["direction"] == -1
    assert row["text"].startswith("the lowest monthly figure in first-release data "
                                  "held since January 2019")
    assert row["finding_id"] == month["gacc:iso:JP:export"].fid
    assert un["qualified"] == 3 and un["shown"] == 3 and un["rest"] == []
    assert un["split"] == (
        "Of the 3 lines that qualified, 2 point up (a high in value or growth "
        "rate, or a first rise after a long run of falls) and 1 points down (a "
        "low in value or growth rate, or a first fall after a long run of rises).")
    assert "The last place is kept" not in un["rule"]
    assert "exports plus imports" in un["rule"]


def _boom(n: int, *, with_faller: bool):
    """`n` partners all setting highs, the larger ones first by money, and
    optionally one partner at its low by a margin worth less money than any
    of them, so a ranking by rarity and money puts it last."""
    names = ["Vietnam", "India", "Brazil", "Mexico", "Thailand", "Malaysia",
             "Indonesia", "Singapore", "Turkey", "Poland", "Chile", "Peru"]
    isos = ["VN", "IN", "BR", "MX", "TH", "MY", "ID", "SG", "TR", "PL", "CL", "PE"]
    lines = _world() + _us()
    for i in range(n):
        lines += _rising(f"iso:{isos[i]}", names[i], 20e9 - i * 1e9,
                         0.3e9 - i * 0.02e9, iso2=isos[i])
    if with_faller:
        lines += gacc_partner(
            "iso:JP", "Japan", series(steady(14e9, **{"2026-11": 13.6e9})),
            series(_wavy(15e9, 0.1e9)), iso2="JP")
    return facts(lines)


def test_the_rarest_line_moving_against_the_others_keeps_the_last_place():
    """In a boom most partners set highs. The one at a low is the lead a
    ranking by rarity and money would bury under the cap."""
    f = _boom(5, with_faller=True)            # 10 lines at a high, 1 at a low
    un = rb.gacc_unusual(f)
    assert un["qualified"] == 11 and un["shown"] == rb.UNUSUAL_CAP
    assert [r["direction"] for r in un["rows"]] == [1, 1, 1, 1, 1, -1]
    last = un["rows"][-1]
    assert last["key"] == "gacc:iso:JP:export" and last["against_the_others"] is True
    assert not any(r["against_the_others"] for r in un["rows"][:-1])
    assert un["rule"].endswith("The last place is kept for the rarest line that "
                               "moved against the others.")
    assert un["split"].startswith("Of the 11 lines that qualified, 10 point up ")
    assert "and 1 points down" in un["split"]
    # The line it displaced is in the fold, not dropped.
    shown = {r["key"] for r in un["rows"]}
    rest = {r["key"] for r in un["rest"]}
    assert len(rest) == 5 and not (shown & rest)
    assert un["rest_unlisted"] == 0


def test_a_one_sided_month_says_that_nothing_moved_the_other_way():
    un = rb.gacc_unusual(_boom(5, with_faller=False))
    assert un["qualified"] == 10
    assert not any(r["against_the_others"] for r in un["rows"])
    assert un["split"] == (
        "All 10 lines that qualified point up (a high in value or growth rate, "
        "or a first rise after a long run of falls). None points down.")


def test_the_fold_is_capped_and_says_how_many_it_leaves_out():
    un = rb.gacc_unusual(_boom(12, with_faller=False))     # 24 lines qualify
    assert un["qualified"] == 24 and un["shown"] == rb.UNUSUAL_CAP
    assert len(un["rest"]) == rb.UNUSUAL_REST_CAP
    assert un["rest_unlisted"] == 24 - rb.UNUSUAL_CAP - rb.UNUSUAL_REST_CAP
    # Nothing is counted twice and nothing is lost.
    keys = [r["key"] for r in un["rows"] + un["rest"]]
    assert len(keys) == len(set(keys)) == rb.UNUSUAL_CAP + rb.UNUSUAL_REST_CAP


# ---------------------------------------------------------------------------
# Drivers
# ---------------------------------------------------------------------------


def test_the_drivers_split_adds_up_to_the_world_total(month):
    d = rb.gacc_drivers(month, "export")
    assert d["ok"] is True and d["currency"] == "USD"
    total = d["total"]
    assert total["value"] == pytest.approx(429.73e9)
    parts = sum(r["abs"] for r in d["rows"]) + d["rest"]["abs"]
    assert parts == pytest.approx(total["abs"])
    assert sum(r["share"] for r in d["rows"]) + d["rest"]["share"] == pytest.approx(1.0)
    # Ranked by money, with the entrepot marked rather than removed.
    assert [r["name"] for r in d["rows"]] == [
        "Hong Kong", "the US", "the EU", "ASEAN", "the UK", "Japan"]
    assert d["rows"][0]["entrepot"] is True
    assert d["rows"][-1]["abs"] < 0
    assert d["rest"]["name"] == "the rest of the world"
    # The world row shows GACC's printed rate beside the computed change.
    assert total["rate_basis"] == "printed" and total["pct_display"] == "+30.2%"
    assert d["rows"][1]["abs_display"] == "+$11.3bn"
    assert d["rows"][-1]["abs_display"] == "−$2.80bn"
    assert d["rows"][1]["share_display"] == "+7.6%"


def test_no_split_is_shown_when_the_partners_add_up_to_more_than_the_world():
    """A cast that overlaps would produce a split that looks right and is
    wrong. Refuse instead."""
    big = gacc_partner("agg:asean", "ASEAN", series(steady(500e9)),
                       series(steady(100e9)), aggregate_kind="asean")
    d = rb.gacc_drivers(facts(_world() + big), "export")
    assert d["ok"] is False
    assert d["reason"].startswith("The partner lines held add up to more than "
                                  "GACC's world total")
    assert rb.drivers_sentence(d, None) == ""


def test_a_partner_with_no_year_earlier_figure_is_counted_in_the_rest_and_named():
    new = gacc_partner("iso:IN", "India", series(steady(11e9), start=date(2026, 3, 1)),
                       series(steady(2e9), start=date(2026, 3, 1)), iso2="IN")
    d = rb.gacc_drivers(facts(_world() + _us() + new), "export")
    assert d["ok"] is True
    assert [r["name"] for r in d["rows"]] == ["the US"]
    assert d["rest"]["left_out"] == ["India"]
    assert d["rest"]["value"] == pytest.approx(429.73e9 - 39.3e9)


def test_the_drivers_sentence_names_three_partners_and_reports_the_entrepot_apart(month):
    s = rb.drivers_sentence(rb.gacc_drivers(month, "export"),
                            month["gacc:agg:world:export"])
    assert s.startswith(
        "Of the $147.7bn rise in China's exports on a year earlier, the US "
        "accounts for $11.3bn (8%), the EU for $5.74bn (4%) and ASEAN for "
        "$4.20bn (3%);")
    # Hong Kong is the largest single line and is not in the list of three.
    assert s.endswith(
        "Hong Kong, an entrepôt, accounts for a further $17.0bn (12%); most "
        "goods sent there move on, so read that line as routing.")
    # Most of the change is in partners GACC does not name: the sentence says
    # so rather than let three partners read as the whole story.
    assert ("The largest part, $112.2bn (76%), is in the rest of the world, "
            "which GACC's table does not break out.") in s


def _drivers_with(rows, total_abs=100e9):
    """A drivers block with given (name, abs, entrepot) rows, for the
    wording of the counter-evidence clause."""
    out = [{"name": n, "abs": a, "share": a / total_abs, "entrepot": e}
           for n, a, e in rows]
    out.sort(key=lambda r: -r["abs"])
    return {"ok": True, "flow": "export", "currency": "USD",
            "total": {"abs": total_abs}, "rows": out,
            "rest": {"abs": 1e9, "share": 0.01}}


def test_the_drivers_sentence_always_states_the_counter_evidence(month):
    world = month["gacc:agg:world:export"]
    up = [("the US", 30e9, False), ("the EU", 20e9, False), ("ASEAN", 10e9, False),
          ("India", 5e9, False)]
    # A material fall is named with its size.
    s = rb.drivers_sentence(_drivers_with(up + [("Japan", -4e9, False)]), world)
    assert "; exports to Japan fell by $4.00bn." in s
    # A trivial one is put in proportion instead (production, November 2026:
    # "exports to Australia fell by $142m" beside a $99.4bn rise).
    s = rb.drivers_sentence(_drivers_with(up + [("Australia", -0.142e9, False)]), world)
    assert ("; exports fell to only one of the 5 partners in the split, "
            "Australia, by $142m.") in s
    s = rb.drivers_sentence(_drivers_with(
        up + [("Australia", -0.142e9, False), ("Canada", -0.05e9, False)]), world)
    assert ("; exports fell to 2 of the 6 partners in the split, none by more "
            "than $142m.") in s
    # And when nothing moved the other way, that is said too.
    s = rb.drivers_sentence(_drivers_with(up), world)
    assert s.endswith("; exports rose to all 4 partners in the split.")


# ---------------------------------------------------------------------------
# Since the last read
# ---------------------------------------------------------------------------


def test_since_the_last_read_puts_the_fixed_rows_first_then_ranks_by_money(month):
    sl = rb.gacc_since_last(month)
    assert sl["prev_period"] == "2026-10-01" and sl["ranked"] is True
    fixed = [r for r in sl["rows"] if r["fixed"]]
    assert [(r["label"], r["flow"]) for r in fixed] == [
        ("the world", "export"), ("the world", "import"), ("the EU", "export"),
        ("the EU", "import"), ("the UK", "export"), ("the UK", "import"),
        ("the US", "export"), ("the US", "import")]
    assert sl["rows"][:len(fixed)] == fixed
    others = [r for r in sl["rows"] if not r["fixed"]]
    assert len(others) <= rb.SINCE_LAST_OTHERS
    money = [abs(r["money"]) for r in others]
    assert money == sorted(money, reverse=True)
    # Hong Kong's swing is the largest of all and is not ranked: routing.
    assert "Hong Kong" not in {r["label"] for r in sl["rows"]}
    world = fixed[0]
    assert world["rate_basis"] == "printed"
    assert (world["prev_yoy"], world["cur_yoy"]) == (0.352, 0.302)
    assert world["money_display"] == "−$14.1bn"


def test_a_fixed_row_falls_back_to_one_computed_pair_rather_than_vanish():
    """GACC's printed rate is held for November but not for October. The row
    must not mix the two bases, and must not disappear either."""
    f = _month(world=_world(printed={NOV: 0.302}))
    world = rb.gacc_since_last(f)["rows"][0]
    assert (world["label"], world["flow"], world["fixed"]) == ("the world", "export", True)
    assert world["rate_basis"] == "computed"
    wx = f["gacc:agg:world:export"]
    assert world["cur_yoy"] == pytest.approx(wx.yoy["pct"])
    assert world["cur_yoy"] != 0.302


def test_since_the_last_read_has_no_rows_when_the_month_before_has_no_rate():
    # A series one year long: October 2026 is held, but nothing a year
    # before it, so it has no year-on-year rate to compare with.
    lines = gacc_partner("agg:world", None,
                         series(steady(200e9, 1e9), start=date(2025, 11, 1)),
                         series(steady(150e9), start=date(2025, 11, 1)),
                         fixed="world", aggregate_kind="world")
    sl = rb.gacc_since_last(facts(lines))
    assert sl["prev_period"] == "2026-10-01"
    assert sl["rows"] == []


def test_since_the_last_read_names_the_release_it_compares_with():
    assert rb.gacc_since_last(_month())["prev_label"] == "October 2026"

    # March set against GACC's combined January and February release.
    def combined(base, step):
        pts = []
        for n, m in enumerate(months(START, date(2025, 3, 1))):
            v = base + step * n
            if m.year >= 2020 and m.month == 1:
                continue
            if m.year >= 2020 and m.month == 2:
                pts.append(Point(m, 2 * v, months=2, obs_ids=(9000 + n,)))
            else:
                pts.append(Point(m, v, obs_ids=(9000 + n,)))
        return Series(pts, kind="flow", combined_jan_feb_release=True)

    lines = gacc_partner("agg:world", None, combined(200e9, 1e9), combined(150e9, 0.5e9),
                         fixed="world", aggregate_kind="world")
    sl = rb.gacc_since_last(facts(lines, anchor=date(2025, 3, 1)))
    assert (sl["prev_period"], sl["prev_months"]) == ("2025-02-01", 2)
    assert sl["prev_label"] == "January and February 2025"
    assert [r["label"] for r in sl["rows"]] == ["the world", "the world"]


def test_since_the_last_read_names_no_previous_month_when_it_is_not_held():
    lines = gacc_partner("agg:world", None,
                         series(steady(200e9, 1e9), skip=(OCT,)),
                         series(steady(150e9), skip=(OCT,)),
                         fixed="world", aggregate_kind="world")
    assert rb.gacc_since_last(facts(lines)) == {"prev_period": None, "rows": []}


# ---------------------------------------------------------------------------
# Cards and the conversion note
# ---------------------------------------------------------------------------


def test_a_card_leads_with_the_published_figure_and_labels_its_rate(month):
    face = rb.gacc_card_face(month["gacc:agg:world:export"])
    assert face["value"] == "$429.7bn" and face["currency_words"] == "dollars"
    assert face["pct_display"] == "+30.2%" and face["rate_basis"] == "printed"
    assert face["rate_label"] == "GACC's printed rate"
    assert face["cumulative_span"] == "Jan–Nov"
    assert face["cumulative_printed"] is False
    eu = rb.gacc_card_face(month["gacc:agg:eu_bloc:export"])
    assert eu["rate_label"] == "computed from GACC's dollar table as first published"


def test_the_conversion_note_never_shows_a_partial_comparison(month):
    """Dollars only (no yuan table held): the note says what the cards lead
    with and nothing else. Two of three bases mislead more than none."""
    note = rb.gacc_conversion_note(month["gacc:agg:world:export"], eur_pct=0.37)
    assert note["cards_basis"] == "published" and note["card_currency"] == "USD"
    assert note["complete"] is False
    assert "usd_display" not in note and "eur_display" not in note


def test_the_conversion_note_gives_every_basis_a_reporter_may_meet():
    usd = series(steady(200e9, 1e9, **{"2026-11": 429.73e9}),
                 printed={OCT: 0.352, NOV: 0.302})
    imp = series(steady(150e9, 0.5e9))
    lines = gacc_partner("agg:world", None, usd, imp, fixed="world",
                         aggregate_kind="world")
    # The same line in yuan, at 7.0 to the dollar a year earlier and 7.4 now.
    for line in lines:
        s = line.bases["USD"]
        line.bases["CNY"] = Series(
            [Point(p.period, p.value * (7.4 if p.period.year == 2026 else 7.0),
                   obs_ids=p.obs_ids) for p in s.points], kind=s.kind)
        line.wordings["CNY"] = cf.Wording(
            subject=line.subject, currency="CNY",
            kind="balance" if line.flow == "balance" else "flow")
    fx = fx_table()
    fx.update({("CNY", m): 0.125 for (_c, m) in list(fx)})
    world = facts(lines, fx=fx)["gacc:agg:world:export"]
    note = rb.gacc_conversion_note(world, eur_pct=None)
    assert note["complete"] is True
    assert note["usd_display"] == "+30.2%" and note["usd_printed"] is True
    # The figure a reporter gets by doing the sum on GACC's own table.
    assert note["usd_computed_display"] == "+52.4%"
    assert note["cny_printed"] is False
    assert note["cny_display"] == "+61.1%"
    assert note["eur_display"] == note["cny_display"]      # flat yuan-euro rate
    # Converting the dollar table gives a different euro rate; shown because
    # it is the one a reporter converting a wire figure would get.
    assert note["eur_via_usd_display"] == "+52.4%"


# ---------------------------------------------------------------------------
# Before the next release
# ---------------------------------------------------------------------------


def test_the_preview_is_worded_as_thresholds_and_says_so(month):
    p = rb.gacc_preview(month)
    assert p["period"] == "2026-12-01" and p["period_label"] == "December 2026"
    assert p["caution"] == ("Thresholds, not forecasts. Each says what the next "
                            "figure would have to be to set a record or change "
                            "direction. None says what is likely.")
    (due,) = p["expected"]
    assert due["source"] == "GACC" and due["date"] == "2027-01-13"
    assert due["official"] is False and "our estimate" in due["label"]
    labels = [row["label"] for row in p["lines"]]
    assert labels == ["China's exports", "China's imports", "China's trade balance",
                      "Exports to the EU", "Balance with the EU", "Exports to the UK",
                      "Exports to the US"]
    for row in p["lines"]:
        assert row["latest"].endswith("in November 2026")
        for t in row["thresholds"]:
            text = t["text"].lower()
            assert t["finding_id"] == row["finding_id"]
            for forecast in ("will ", "expected to", "likely", "forecast", "on track"):
                assert forecast not in text, t["text"]


def test_a_record_year_threshold_appears_only_when_the_record_is_in_reach(month):
    kinds = {row["label"]: [t["kind"] for t in row["thresholds"]]
             for row in rb.gacc_preview(month)["lines"]}
    assert kinds["China's trade balance"][0] == "record_year"
    # The US line's year is nowhere near its record: a threshold for it would
    # be arithmetic nobody needs, and would read as a forecast.
    assert not any(k.startswith("record_year") for k in kinds["Exports to the US"])
    us = month["gacc:iso:US:export"]
    stored = {t["kind"] for t in us.basis["next_release"]["thresholds"]}
    assert stored & set(rb._RECORD_YEAR_KINDS)                  # stored, not shown


def test_one_line_says_both_things_when_last_years_figure_is_also_the_record(month):
    row = next(r for r in rb.gacc_preview(month)["lines"]
               if r["label"] == "China's exports")
    by_kind = {t["kind"]: t["text"] for t in row["thresholds"]}
    assert "same_month_high" not in by_kind
    assert by_kind["yoy_sign"].startswith(
        "Above $283.0bn would be a rise on December 2025; below it, a fall.")
    assert by_kind["yoy_sign"].endswith(
        "A rise would also be the highest December in data held since January 2019")


def test_known_distortions_are_listed_before_the_figures_arrive(month):
    d = rb.gacc_preview(month)["distortions"]
    assert d[0].startswith("December's release carries the first full-year totals.")
    assert d[-1] == ("First print: GACC's preliminary figures are revised later, "
                     "and Meridian compares each month as it was first published.")
    # The US fell 27.3% in November 2025... but December's base is ordinary.
    assert not any(x.startswith("Base effect") for x in d)


def test_a_large_base_effect_in_the_comparison_month_is_a_known_distortion():
    exp = series(steady(40e9, **{"2025-12": 28e9}))      # December 2025 fell 30%
    us = gacc_partner("iso:US", "the US", exp, series(steady(12e9)),
                      fixed="us", iso2="US")
    p = rb.gacc_preview(facts(_world() + us))
    base = [x for x in p["distortions"] if x.startswith("Base effect")]
    assert len(base) == 1
    assert base[0].startswith("Base effect for China's exports to the US: ")
    row = next(r for r in p["lines"] if r["label"] == "Exports to the US")
    assert "base_effect" in [t["kind"] for t in row["thresholds"]]


@pytest.mark.parametrize("period, months, expect", [
    (date(2027, 2, 1), 2, "the two months are compared together"),
    (date(2027, 1, 1), 1, "the two months are compared together"),
    (date(2027, 3, 1), 1, "March's comparison with a year earlier is affected"),
    (date(2026, 12, 1), 1, None),
    (date(2027, 4, 1), 1, None),
])
def test_lunar_new_year_note(period, months, expect):
    note = rb.lunar_new_year_note(period, months)
    if expect is None:
        assert note is None
    else:
        assert note.startswith("Lunar New Year falls on 6 February 2027, against "
                               "17 February 2026 a year earlier.")
        assert expect in note


def test_no_preview_without_a_next_release_block():
    assert rb.gacc_preview(facts(_eu())) is None
    assert rb.build_preview({}, rb.GACC_PREVIEW_LINES, family="gacc", expected=[]) is None


# ---------------------------------------------------------------------------
# Shared notes and citations
# ---------------------------------------------------------------------------


def test_the_combined_months_note_is_stated_once_for_the_facts_shown():
    a = {"not_comparable": ["2020-02-01", "2021-02-01", "2022-02-01"]}
    b = {"not_comparable": ["2022-02-01"], "missing_months": ["2025-06-01"]}
    note = rb.combined_months_note([a, b])
    assert "combined January–February figures (2020 to 2022)" in note
    assert note.endswith("June 2025 is not held, so it is in none of these comparisons.")
    # Years that are not consecutive are listed, not given as a false range.
    gappy = rb.combined_months_note([{"not_comparable": ["2020-02-01", "2021-02-01",
                                                         "2025-02-01"]}])
    assert "(2020, 2021 and 2025)" in gappy
    assert rb.combined_months_note([{}, {"not_comparable": []}]) == ""
    two = rb.combined_months_note([{"missing_months": ["2025-06-01", "2023-01-01"]}])
    assert two == ("January 2023 and June 2025 are not held, so they are in none "
                   "of these comparisons.")


def test_cited_ids_finds_every_finding_a_block_cites():
    block = {"lines": [{"finding_ids": [3, 4]}, {"finding_ids": [4]}],
             "unusual": {"rows": [{"finding_id": 9}], "rest": [{"finding_id": 12}]},
             "drivers": {"total": {"finding_id": 3}, "rows": ({"finding_id": 21},)},
             "noise": {"finding_id": None, "finding_ids": ["7", 8]}}
    assert rb.cited_ids(block, None, [{"finding_id": 30}]) == {3, 4, 8, 9, 12, 21, 30}


def test_every_block_a_page_shows_is_cited(month):
    """The page gates its provenance drawers on these ids. A finding/N token
    with no drawer behind it is a dead end."""
    drivers = rb.gacc_drivers(month, "export")
    ids = rb.cited_ids(rb.gacc_brief(month, period=ANCHOR, drivers=drivers),
                       {"fixed": rb.gacc_fixed(month), "unusual": rb.gacc_unusual(month),
                        "drivers": drivers}, rb.gacc_preview(month),
                       rb.gacc_since_last(month))
    by_id = {f.fid: key for key, f in month.items()}
    assert ids <= set(by_id)
    for key in ("gacc:agg:world:export", "gacc:agg:world:balance",
                "gacc:agg:eu_bloc:export", "gacc:iso:GB:export", "gacc:iso:US:export",
                "gacc:iso:JP:export", "gacc:iso:HK:export"):
        assert month[key].fid in ids, key


def test_the_method_tab_copy_is_generated_from_the_rules():
    guides = rb.method_guides()
    assert [g["title"] for g in guides] == [
        "Records, runs and running totals (comparative facts)",
        "What goes at the top of a page, and why",
        "Before the next release: thresholds, not forecasts"]
    text = " ".join(g["body"] for g in guides)
    assert f"at least {cf.NOTABLE_SPAN_MONTHS} months" in text
    assert f"The first {rb.UNUSUAL_CAP} are shown in full and up to " \
           f"{rb.UNUSUAL_REST_CAP} more in a fold" in text
    assert "less than 0.5%" in text and "by a narrow margin" in text
    assert "€10bn" in text and "exports plus imports" in text
    assert "the last place is kept for the rarest such line" in text
    assert f"a base effect of at least {rb.BASE_EFFECT_NOTE * 100:.0f}%" in text
    assert "They say nothing about what is likely." in text
    for relative in ("today", "tomorrow", "yesterday", "this week", "recently"):
        assert relative not in text.lower()


# ---------------------------------------------------------------------------
# The Full briefing (Eurostat and HMRC)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def europe():
    """Eurostat's EU-27 series for China alone as first stored (real figures,
    January 2019 to October 2026) and a synthetic UK series in sterling."""
    rows = json.loads((FIXTURES / "eu27_cn_only_monthly_2019_2026.json").read_text())["rows"]
    by_month = {date.fromisoformat(iso): (imp, exp) for iso, imp, exp in rows}
    last = max(by_month)
    assert last == OCT
    eu_imp = Series([Point(m, v[0], obs_ids=(1,)) for m, v in by_month.items()])
    eu_exp = Series([Point(m, v[1], obs_ids=(2,)) for m, v in by_month.items()])
    uk_imp = series(steady(5.2e9, 0.022e9), end=last)
    uk_exp = series(_wavy(2.2e9, 0.1e9), end=last)
    lines = (europe_reporter("eurostat", "eu27", eu_imp, eu_exp, currency="EUR")
             + europe_reporter("hmrc", "uk", uk_imp, uk_exp, currency="GBP"))
    eu = rb.facts_in_memory(lines, last, {}, family="eurostat")
    uk = rb.facts_in_memory(lines, last, {}, family="hmrc", first_id=-1000)
    uk_prev = rb.facts_in_memory(lines, month_add(last, -1), {}, family="hmrc",
                                 first_id=-2000)
    return {"eu": eu, "uk": uk, "uk_prev": uk_prev}


GROUPS = {"anchor": "2026-10-01",
          "import": [{"group": "Electric vehicles", "finding_id": 11,
                      "current": 9.1e9, "prior": 6.0e9, "abs": 3.1e9},
                     {"group": "Solar panels", "finding_id": 12,
                      "current": 4.0e9, "prior": 6.5e9, "abs": -2.5e9}],
          "export": [{"group": "Pork", "finding_id": 13,
                      "current": 1.2e9, "prior": 2.0e9, "abs": -0.8e9}]}


def test_the_full_briefing_leads_with_the_month_for_china_alone(europe):
    brief = rb.europe_brief(europe["eu"], europe["uk"], groups=GROUPS)
    assert brief["title"] == "October 2026 in five lines"
    assert [ln["key"] for ln in brief["lines"]] == [
        "total", "balance", "uk", "drivers", "next"]
    by_key = {ln["key"]: ln["text"] for ln in brief["lines"]}
    # Real figures: Eurostat's first print for October 2026.
    assert by_key["total"].startswith(
        "EU-27 imports from China were €58.5bn in October 2026, up 19.2% on a "
        "year earlier after 15.8% in September: the highest monthly figure "
        "since September 2022 (€61.1bn).")
    # The month first, and the 12-month figure as its context.
    assert ("Over the 12 months to October 2026 imports were €609.0bn, up 10.0% "
            "on the 12 months before, and exports €196.3bn, down 0.7%.") in by_key["total"]
    assert by_key["balance"].startswith(
        "The EU-27's goods trade deficit with China was €42.2bn in October "
        "2026, or €1.36bn a day, up 30.7% on a year earlier: the largest "
        "monthly deficit in first-release data held since January 2019")
    assert ("89% of the full-year record deficit of €397.8bn in 2022; the "
            "remaining 2 months need more than €44.2bn between them to pass "
            "it") in by_key["balance"]
    assert "or €1.13bn a day." in by_key["balance"]
    assert by_key["uk"].startswith("UK imports from China were £")
    assert "the cards below give the slower 12-month figures" in brief["kicker"].lower()
    assert "include Hong Kong and Macao" in brief["kicker"]


def test_product_group_drivers_say_that_they_do_not_add_up(europe):
    brief = rb.europe_brief(europe["eu"], europe["uk"], groups=GROUPS)
    line = next(ln for ln in brief["lines"] if ln["key"] == "drivers")
    assert line["text"] == (
        "Among the product groups Meridian watches, the largest changes in "
        "EU-27 imports over the 12 months to October 2026 were Electric "
        "vehicles (+€3.10bn, to €9.10bn) and Solar panels (−€2.50bn, to "
        "€4.00bn). In EU-27 exports to China: Pork (−€800m, to €1.20bn).")
    assert "do not add up to the total change" in line["basis"]
    assert line["finding_ids"] == [11, 12, 13]
    # No watched groups, no drivers line (and no invented one).
    none = rb.europe_brief(europe["eu"], europe["uk"], groups=None)
    assert "drivers" not in [ln["key"] for ln in none["lines"]]


def test_two_sources_due_for_the_same_month_share_a_sentence(europe):
    brief = rb.europe_brief(europe["eu"], europe["uk"], groups=None)
    text = brief["lines"][-1]["text"]
    assert text.startswith(
        "Figures for November 2026 are due from Eurostat about 15 January 2027 "
        "(our estimate from past years; its calendar for that date is not yet "
        "entered) and from HMRC on 15 January 2027 (its published calendar).")
    assert ("To watch, for the EU-27's goods trade balance with China: the 2026 "
            "total passes the full-year record deficit of €397.8bn in 2022 once "
            "the remaining 2 months add more than €44.2bn.") in text


def test_a_source_on_another_month_gets_its_own_sentence(europe):
    """HMRC a month behind Eurostat: its date must never be attached to
    Eurostat's month. The UK line is left out, because the tab shows one
    month."""
    brief = rb.europe_brief(europe["eu"], {}, groups=None, uk_latest=europe["uk_prev"])
    assert [ln["key"] for ln in brief["lines"]] == ["total", "balance", "next"]
    text = brief["lines"][-1]["text"]
    assert "Figures for November 2026 are due from Eurostat about 15 January 2027" in text
    assert "Figures for October 2026 are due from HMRC on 11 December 2026" in text
    assert " and from HMRC" not in text


def test_no_full_briefing_lines_without_the_eu_lines(europe):
    assert rb.europe_brief({}, europe["uk"], groups=GROUPS) is None
    assert rb.europe_available(europe["eu"]) is True
    assert rb.europe_preview({}, {}) is None


def test_the_full_briefing_preview_names_each_sources_month(europe):
    p = rb.europe_preview(europe["eu"], europe["uk_prev"])
    assert p["source"] == "Eurostat" and p["period_label"] == "November 2026"
    assert [row["label"] for row in p["lines"]] == [
        "EU-27 imports from China", "EU-27 exports to China", "EU-27 balance with China"]
    (uk,) = p["more"]
    assert uk["source"] == "HMRC" and uk["period_label"] == "October 2026"
    assert uk["expected"][0]["official"] is True
    assert any("one-off shipments" in d for d in uk["distortions"])
    assert p["distortions"][-1].startswith("First print: Eurostat's first figures")
    balance = next(r for r in p["lines"] if r["label"] == "EU-27 balance with China")
    assert balance["thresholds"][0]["kind"] == "record_year_remaining"


def test_the_full_briefing_say_and_do_not_say_pair(europe):
    mirror, record = rb.europe_brief(europe["eu"], europe["uk"])["wording"]
    assert mirror["say"] == ("EU imports from China were €58.5bn in October, on "
                             "Eurostat's first figures.")
    assert mirror["not"] == "China exported €58.5bn to the EU."
    assert record["say"].startswith("The largest since January 2019")
