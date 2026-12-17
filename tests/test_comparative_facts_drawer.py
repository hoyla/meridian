"""The provenance drawer of a comparative_facts finding, with no database.

The drawer is where a reporter checks a claim before using it, so it has to
show the figure as published, both growth rates side by side, every stored
claim with the months and figures it compared, the window the claim holds
in, and how any euro figure beside it was converted. Details are built by
the real engine from in-memory lines (tests/brief_lines.py) and read exactly
as a stored finding's would be.
"""

from __future__ import annotations

import dataclasses
from datetime import date

import provenance_payload as pp
import release_brief as rb
from comparative_facts import Point, Series, Wording
from tests.brief_lines import ANCHOR, fx_table, gacc_partner, months, series, steady

OCT, NOV = date(2026, 10, 1), date(2026, 11, 1)


def _world_export_detail() -> dict:
    """World exports: GACC's real figures for November 2025 and 2026
    ($330.35bn and $429.73bn, a computed +30.1% against its printed 30.2%)
    on a steady history."""
    exp = series(steady(200e9, 1e9, **{"2025-11": 330.35e9, "2026-11": 429.73e9}),
                 printed={OCT: 0.352, NOV: 0.302})
    imp = series(steady(150e9, 0.5e9, **{"2026-11": 312.19e9}))
    lines = gacc_partner("agg:world", None, exp, imp, fixed="world",
                         aggregate_kind="world")
    facts = rb.facts_in_memory(lines, ANCHOR, fx_table(), family="gacc")
    return facts["gacc:agg:world:export"].detail


def _two_currency_detail(nov_usd: float, nov_cny_rate: float) -> dict:
    """The EU export line held in dollars and in yuan: flat at $50bn and
    7 yuan to the dollar, except November 2026."""
    def rate(m: date) -> float:
        return nov_cny_rate if m == NOV else 7.0

    exp = series(steady(50e9, **{"2026-11": nov_usd}))
    imp = series(steady(30e9))
    lines = gacc_partner("agg:eu_bloc", "the EU", exp, imp, fixed="eu",
                         aggregate_kind="eu_bloc")
    usd = lines[0].bases["USD"]
    cny = Series([Point(p.period, p.value * rate(p.period), obs_ids=(50000 + i,))
                  for i, p in enumerate(usd.points)], kind="flow")
    both = dataclasses.replace(
        lines[0], bases={"USD": usd, "CNY": cny},
        wordings={"USD": lines[0].wordings["USD"],
                  "CNY": Wording(subject=lines[0].subject, currency="CNY")})
    fx = fx_table()
    for m in months():
        fx[("CNY", m)] = 0.9 / rate(m)
    facts = rb.facts_in_memory([both] + lines[1:], ANCHOR, fx, family="gacc")
    return facts["gacc:agg:eu_bloc:export"].detail


def test_the_drawer_opens_on_the_published_figure_with_both_rates_side_by_side():
    out = pp._comparative_facts_arithmetic(_world_export_detail())
    assert out[0] == (
        "In dollars, as published: $429.7bn in November 2026. A year earlier: "
        "$330.4bn, so +30.1% computed from the stored first-release figures; "
        "the source's own printed rate is +30.2%.")


def test_the_twelve_month_figure_gives_both_windows_and_says_how_it_was_summed():
    out = pp._comparative_facts_arithmetic(_world_export_detail())
    assert out[1].startswith("Over the 12 months to November 2026: $")
    assert "; the 12 months before: $" in out[1]
    assert out[1].endswith(". Summed from the stored first-release months.")


def test_every_stored_claim_is_listed_with_the_months_and_figures_it_compared():
    d = _world_export_detail()
    out = pp._comparative_facts_arithmetic(d)
    stored = d["bases"]["USD"]["facts"]
    assert len(stored) >= 4
    for f in stored:
        text = f["text"][:1].upper() + f["text"][1:]
        (line,) = [ln for ln in out if ln.startswith(text + ".")]
        assert " Figures compared: November 2026 $429.7bn" in line or (
            " Figures compared: 2026 $" in line)      # a running total cites years
    # The record names the figure it beat, so the comparison can be redone.
    (record,) = [ln for ln in out if ln.startswith("The highest monthly figure")]
    assert "Figures compared: November 2026 $429.7bn; " in record


def test_the_window_closes_the_claims_and_first_release_closes_the_drawer():
    out = pp._comparative_facts_arithmetic(_world_export_detail())
    assert ("Compared against first-release data held from January 2019 to "
            "November 2026 (95 months). Earlier figures are not held, so the "
            "highest or lowest \"in data held\" is not an all-time record.") in out
    assert out[-1] == ("First-release figures throughout: each month as stored when "
                       "it was first published, without the source's later revisions.")


def test_a_euro_figure_names_its_conversion_path_and_claims_no_record():
    out = pp._comparative_facts_arithmetic(_world_export_detail())
    (line,) = [ln for ln in out if ln.startswith("Euro context")]
    # One table held (dollars), so one path: $429.73bn at 0.9.
    assert line == ("Euro context, at ECB monthly average rates: €386.8bn "
                    "converting the dollar table. A conversion, not a published "
                    "figure; no record is claimed in euros.")


def test_a_second_currency_adds_its_figure_and_one_sentence_not_a_second_list():
    d = _two_currency_detail(nov_usd=51e9, nov_cny_rate=7.0)
    out = pp._comparative_facts_arithmetic(d)
    assert d["primary_basis"] == "USD" and not d["cross_currency"]
    at = out.index("In yuan, as published: 357.0bn yuan in November 2026. A year "
                   "earlier: 350.0bn yuan, so +2.0% computed from the stored "
                   "first-release figures.")
    assert out[at + 1].startswith("Over the 12 months to November 2026: 4.21tn yuan")
    assert out[at + 2] == ("The comparisons above were also computed in yuan and "
                           "are stored with the finding.")
    # The yuan claims are stored, but the drawer does not print them twice.
    assert d["bases"]["CNY"]["facts"]
    assert sum(ln.startswith("The highest monthly figure") for ln in out) == 1
    # Both conversion paths, since both tables are held.
    (eur,) = [ln for ln in out if ln.startswith("Euro context")]
    assert "converting the yuan table" in eur and "converting the dollar table" in eur


def test_where_the_two_tables_support_different_claims_the_drawer_says_which():
    """A high in dollars in a month when the yuan rose 5% against the
    dollar: the same goods are a low in yuan."""
    d = _two_currency_detail(nov_usd=51e9, nov_cny_rate=6.65)
    assert {tuple(x["claim"]) for x in d["cross_currency"]} >= {
        ("extreme", "high"), ("extreme", "low")}
    out = pp._comparative_facts_arithmetic(d)
    (line,) = [ln for ln in out if "do not support the same claims" in ln]
    assert line.startswith("GACC's dollar and yuan tables do not support the same "
                           "claims this month. In dollars but not in yuan: a high "
                           "in the monthly figure, ")
    assert "In yuan but not in dollars: a low in the monthly figure, " in line
    assert line.endswith("The difference is the exchange rate. The claims listed "
                         "above are the ones in dollars; those in yuan are stored "
                         "with the finding.")
    # No internal claim identifiers reach the reader.
    assert "extreme" not in line and "/" not in line


def test_a_claim_made_in_both_currencies_with_a_different_reach_is_named_as_such():
    d = _two_currency_detail(nov_usd=51e9, nov_cny_rate=7.0)
    d["cross_currency"] = [
        {"claim": ["extreme", "high"], "USD": "2021-03-01", "CNY": "2022-09-01"},
        {"claim": ["streak", "run"], "USD": "rise:9", "CNY": "rise:7"}]
    (line,) = [ln for ln in pp._comparative_facts_arithmetic(d)
               if "do not support the same claims" in ln]
    assert ("In both, but reaching back to a different month or running for a "
            "different length: a high in the monthly figure, a run of rises or "
            "falls.") in line
    assert "but not in" not in line


def _bare(**kw) -> dict:
    d = {"primary_basis": "USD",
         "bases": {"USD": {"level": {"text": "$250.0bn", "period": "2026-02-01",
                                     "months": 1},
                           "changes": {"yoy": {}}, "facts": [], "window": {}}}}
    d.update(kw)
    return d


def test_no_like_for_like_month_a_year_earlier_is_said_in_words():
    d = _bare()
    d["bases"]["USD"]["changes"]["yoy"] = {"reason": "combined_release"}
    out = pp._comparative_facts_arithmetic(d)
    assert out[0] == ("In dollars, as published: $250.0bn in February 2026. No "
                      "like-for-like month a year earlier: January and February "
                      "were published as one figure that year.")


def test_a_combined_figure_is_named_as_two_months():
    d = _bare()
    d["bases"]["USD"]["level"] = {"text": "$540.0bn", "period": "2025-02-01", "months": 2}
    assert pp._comparative_facts_arithmetic(d)[0] == (
        "In dollars, as published: $540.0bn in January-February 2025.")


def test_the_cross_check_between_gacc_s_two_tables_is_shown_with_both_figures():
    d = _bare(printed_check={"USD": {
        "monthly": {"headline_table_value": 429.73e9, "partner_table_value": 429.73e9,
                    "agree": True},
        "ytd": {"headline_table_value": 3400e9, "partner_table_value": 3391e9,
                "agree": False}}})
    out = pp._comparative_facts_arithmetic(d)
    assert ("Cross-check: GACC's headline table gives $429.7bn for the month and "
            "its by-country table $429.7bn: they agree.") in out
    assert ("Cross-check: GACC's headline table gives $3.40tn for the year to date "
            "and its by-country table $3.39tn: they DISAGREE beyond rounding.") in out


def test_the_printed_balance_is_checked_against_exports_minus_imports():
    d = _bare(printed_check={"USD": {
        "monthly": {"headline_table_value": 117.54e9, "computed_value": 117.54e9,
                    "agree": True}}})
    assert ("Cross-check: GACC's headline table prints a surplus of $117.5bn for "
            "the month; exports minus imports give a surplus of $117.5bn: they "
            "agree.") in pp._comparative_facts_arithmetic(d)
    # A deficit is named as one, not printed as a bare magnitude.
    d = _bare(printed_check={"USD": {
        "monthly": {"headline_table_value": -2e9, "computed_value": -2.1e9,
                    "agree": True}}})
    assert ("prints a deficit of $2.00bn for the month; exports minus imports give "
            "a deficit of $2.10bn") in " ".join(pp._comparative_facts_arithmetic(d))


def test_a_currency_withheld_by_the_cross_check_is_named_in_words():
    out = pp._comparative_facts_arithmetic(_bare(withheld_bases=["CNY"]))
    assert ("Nothing is claimed in yuan for this month: GACC's headline table and "
            "its by-country table disagree beyond rounding, so neither is "
            "preferred.") in out


def test_a_uk_line_says_its_euro_figure_was_converted_at_ingest():
    d = {"primary_basis": "GBP",
         "bases": {"GBP": {"level": {"text": "£5.90bn", "period": "2026-10-01"},
                           "changes": {}, "facts": [], "window": {}}},
         "eur": {"stored": {"value": 6.8e9}}}
    out = pp._comparative_facts_arithmetic(d)
    assert out[0] == "In sterling, as published: £5.90bn in October 2026."
    assert ("Euro context: €6.80bn, as converted from sterling when the month was "
            "ingested.") in out


def test_an_empty_detail_gives_an_empty_drawer():
    assert pp._comparative_facts_arithmetic({}) == []


# ---------------------------------------------------------------------------
# What footing the months are on
# ---------------------------------------------------------------------------
# The EU-27 figures are real: Eurostat's current series as published on 16
# December 2026 and the same months as Meridian first stored them. On the
# stored months October 2026 gives imports up 19.2%; Eurostat prints 14.8%.

import pytest                                               # noqa: E402

from tests.brief_lines import (                             # noqa: E402
    europe_reporter, real_eu_lines,
)

IMPORTS = "eurostat:eu27:cn_only:import"


def _eu_detail(footing: str, key: str = IMPORTS, *, scope: str = "cn_only") -> dict:
    lines = real_eu_lines(footing, scope=scope)
    return rb.facts_in_memory(lines, OCT, {}, family="eurostat")[key].detail


def test_on_eurostats_current_series_every_rate_says_which_figures_it_is_from():
    out = pp._comparative_facts_arithmetic(_eu_detail("current"))
    assert out[0] == ("In euros, as published: €58.5bn in October 2026. A year earlier: "
                      "€50.9bn, so +14.8% computed from Eurostat's figures as published "
                      "on 16 December 2026.")
    assert out[1] == ("Over the 12 months to October 2026: €627.6bn; the 12 months "
                      "before: €571.6bn, so +9.8%. Summed from Eurostat's figures as "
                      "published on 16 December 2026.")
    text = " ".join(out)
    assert "First-release figures throughout" not in text
    assert "the stored first-release" not in text


def test_the_drawer_shows_what_meridian_first_stored_beside_eurostats_figure():
    out = pp._comparative_facts_arithmetic(_eu_detail("current"))
    assert ("Meridian first stored the month a year earlier (October 2025) as €49.1bn; "
            "Eurostat's current figure is €50.9bn (+3.8%).") in out
    # What the stored months would have said is in the drawer and nowhere else.
    assert ("Against the first-stored figures the change on a year earlier would be "
            "+19.2%. That is not the rate Eurostat's release gives, and it is not "
            "shown on the page.") in out
    assert ("The same 12 months summed from the months as first stored: €609.0bn "
            "(-3.0% against the current figure), +10.0% on the 12 months before.") in out
    # October 2026 had just been published: the two agree, so nothing is said
    # about it (a euro of rounding is not a revision).
    assert not [line for line in out if line.startswith("Meridian first stored this month")]


def test_the_drawer_lists_what_eurostat_has_done_to_each_of_the_twelve_months_before():
    """The page quotes a range ("0.6% to 6.0% above"). The drawer gives the
    month-by-month figures the range summarises."""
    out = pp._comparative_facts_arithmetic(_eu_detail("current"))
    assert (
        "Eurostat's current figures for the 12 months before, against what "
        "Meridian stored when it first read each month: October 2025 +3.8%, "
        "November 2025 +3.1%, December 2025 +4.5%, January 2026 +4.2%, February "
        "2026 +3.2%, March 2026 +3.9%, April 2026 +3.8%, May 2026 +6.0%, June "
        "2026 +4.3%, July 2026 +3.2%, August 2026 +1.4%, September 2026 +0.6%. "
        "The month itself is newer than any of them, so a rate on it sets a "
        "first figure against revised ones.") in out


def test_the_drawer_says_nothing_about_months_eurostat_has_not_moved():
    imp = series(steady(40e9, 0.1e9), end=OCT)
    exp = series(steady(15e9, 0.01e9), end=OCT)
    lines = europe_reporter("eurostat", "eu27", imp, exp, currency="EUR")
    detail = rb.facts_in_memory(lines, OCT, {}, family="eurostat")[IMPORTS].detail
    out = pp._comparative_facts_arithmetic(detail)
    assert not [line for line in out if "first read each month" in line]
    assert not [line for line in out if line.startswith("Meridian first stored")]


def test_the_drawer_names_the_version_of_the_series_and_where_its_bytes_are():
    out = pp._comparative_facts_arithmetic(_eu_detail("current"))
    assert out[-2].startswith("Eurostat's figures as published on 16 December 2026, with "
                              "earlier months as Eurostat has revised them")
    assert out[-1] == (
        "Version 1 of the series held (eurostat_series_vintages): Eurostat's update "
        "stamp 2026-12-16 11:00 CET, read 2026-12-16 11:00 UTC, raw response kept as "
        "snapshot 1 (sha256 0000000000000000…).")


@pytest.mark.parametrize("footing, why", [
    ("pending", "Eurostat's current series, as published on 16 December 2026, reaches "
                "September 2026 and does not yet include October 2026."),
    ("stored_withheld", "its current series has not been read, so the comparisons "
                        "computed on the stored months are withheld."),
])
def test_a_withheld_finding_gets_the_months_figure_and_the_reason_and_nothing_else(
        footing, why):
    detail = _eu_detail(footing)
    # The comparisons were computed and are in the finding.
    assert detail["bases"]["EUR"]["changes"]["yoy"]["pct"] is not None
    out = pp._comparative_facts_arithmetic(detail)
    assert len(out) == 3
    assert out[0] == "In euros, as published: €58.5bn in October 2026."
    assert why in out[1]
    assert out[2] == ("The rate, records, runs and running totals computed for this "
                      "month are stored with the finding (detail.bases), marked as "
                      "withheld, and are not shown on any page.")
    text = " ".join(out)
    for never in ("19.2", "14.8", "year earlier", "highest", "consecutive", "12 months"):
        assert never not in text, never


def test_the_comext_request_is_the_first_source_only_when_the_figures_are_from_it():
    (src,) = pp._vintage_source(_eu_detail("current"))
    assert src["source"] == "Eurostat" and src["period"] == "2026-10-01"
    assert src["url"].startswith(
        "https://ec.europa.eu/eurostat/api/comext/dissemination/statistics/1.0/data/ds-045409?")
    assert src["label"] == (
        "Comext data service, dataset DS-045409: EU-27 trade with China, Hong Kong and "
        "Macao, all goods, monthly from January 2019 to October 2026, as published on "
        "16 December 2026")
    assert src["coverage"] == "the request Meridian made; the response is JSON"
    # A month the series does not reach is from the monthly file, which the
    # observation trail already names.
    assert pp._vintage_source(_eu_detail("pending")) == []
    assert pp._vintage_source(_eu_detail("stored_withheld")) == []
    assert pp._vintage_source(_world_export_detail()) == []


def test_the_replay_query_selects_the_whole_series_of_that_version_up_to_the_month():
    sql = pp._vintage_replay_sql(_eu_detail("current"))
    assert "FROM eurostat_series_vintage_rows r" in sql
    assert "WHERE r.vintage_id = 1" in sql
    assert "r.partner IN ('CN') AND r.flow IN ('import')" in sql
    assert "r.period <= DATE '2026-10-01'" in sql
    balance = pp._vintage_replay_sql(_eu_detail("current", "eurostat:eu27:cn_only:balance"))
    assert "r.flow IN ('import', 'export')" in balance
    wide = pp._vintage_replay_sql(
        _eu_detail("current", "eurostat:eu27:cn_hk_mo:import", scope="cn_hk_mo"))
    assert "r.partner IN ('CN', 'HK', 'MO')" in wide
    assert pp._vintage_replay_sql(_eu_detail("pending")) is None
    assert pp._vintage_replay_sql(_world_export_detail()) is None


def test_the_replay_query_is_not_built_from_anything_but_plain_codes():
    detail = _eu_detail("current")
    detail["series"]["entity"]["partners"] = ["CN'); DROP TABLE findings; --"]
    assert pp._vintage_replay_sql(detail) is None


def test_a_uk_line_closes_by_saying_its_months_are_as_first_stored():
    imp = series(steady(5.2e9, 0.022e9), end=OCT)
    exp = series(steady(2.2e9), end=OCT)
    lines = europe_reporter("hmrc", "uk", imp, exp, currency="GBP")
    detail = rb.facts_in_memory(lines, OCT, {}, family="hmrc")["hmrc:uk:cn_only:import"].detail
    out = pp._comparative_facts_arithmetic(detail)
    assert "computed from the figures as Meridian first stored them" in out[0]
    assert out[-1].startswith("Each month as Meridian stored it when the month was first read")
    assert out[-1].endswith("has not been measured.")
    assert pp._vintage_source(detail) == []


def test_stamps_read_in_eurostats_zone_and_read_times_in_utc():
    assert pp._stamp_words("2026-12-16T10:00:00+00:00", source_zone=True) == (
        "2026-12-16 11:00 CET")
    assert pp._stamp_words("2026-12-17T03:34:03.110631+00:00") == "2026-12-17 03:34 UTC"
    assert pp._stamp_words(None) == "not given"
    assert pp._stamp_words("not a date") == "not a date"
