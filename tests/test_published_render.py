"""The HTML of the computed blocks, with no database and no builder.

Each test hands a render helper a small dict of the shape release_brief
produces and reads the markup back. Three things are pinned here that the
end-to-end page tests (tests/test_published_pages.py) only touch in passing:

- one provenance drawer per finding per tab panel, with every later citation
  a link to it, and no token left without a route to its sources;
- the counts and null results a list states about itself;
- escaping. Partner labels reach these blocks from scraped GACC tables, so
  computed copy is escaped wherever it lands, including inside the chart.
"""

from __future__ import annotations

import re
from datetime import date

import pytest

import report_render_html as rr
from report_model import GaccPage, Indicator, LLMSlot, Provenance

NASTY = '<script>alert("x")</script> & Sons'
NASTY_ESCAPED = "&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt; &amp; Sons"


def _payload(title: str = "Exports to the world, November 2026: up 30.2%",
             url: str = "http://english.customs.gov.cn/Statics/x.html") -> dict:
    return {
        "title": title,
        "sources": [{"url": url, "label": "GACC release, November 2026",
                     "source": "GACC"}],
        "arithmetic": ["429.73 / 330.05 - 1 = +30.2%"],
        "caveats": [{"code": "first_print", "gloss": "GACC's preliminary figure"}],
    }


def _page(**kw) -> GaccPage:
    return GaccPage(data_period=date(2026, 11, 1),
                    tab_label="GACC-only (Nov 2026)", **kw)


# ---------------------------------------------------------------------------
# Citation tokens and the one-drawer-per-panel rule
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fids", [None, [], [None]])
def test_nothing_to_cite_renders_nothing(fids):
    assert rr._prov_tokens(fids, {"7": _payload()}) == ""


def test_a_finding_without_a_payload_is_a_plain_token():
    out = rr._prov_tokens([7], {})
    assert out == '<div class="mover-prov"><span class="token">finding/7</span></div>'


def test_the_first_citation_in_a_panel_bakes_the_drawer_and_later_ones_link_to_it():
    scope = rr._ProvScope({"7": _payload()}, "g")
    first = rr._prov_tokens([7], scope)
    assert '<details class="prov" id="prov-g-7">' in first
    assert "english.customs.gov.cn/Statics/x.html" in first
    assert scope.anchors == {7: "prov-g-7"}

    later = rr._prov_tokens([7], scope)
    assert "<details" not in later
    assert '<a class="prov-ref" href="#prov-g-7"' in later
    assert '<span class="token">finding/7</span>' in later


def test_two_panels_each_bake_their_own_drawer():
    payloads = {"7": _payload()}
    gacc, briefing = rr._ProvScope(payloads, "g"), rr._ProvScope(payloads, "b")
    assert 'id="prov-g-7"' in rr._prov_tokens([7], gacc)
    # A hidden tab panel's drawer cannot be opened from another panel, so the
    # second panel bakes its own rather than linking across.
    assert 'id="prov-b-7"' in rr._prov_tokens([7], briefing)


def test_several_findings_on_one_line_share_one_drawer_with_a_part_each():
    scope = rr._ProvScope({"7": _payload(),
                           "8": _payload("Imports from the world, November 2026: up 41.8%",
                                         url="http://english.customs.gov.cn/Statics/y.html")},
                          "g")
    out = rr._prov_tokens([7, 8, 7, None], scope)
    assert out.count("<details class=\"prov\"") == 1
    assert out.count('<div class="prov-one">') == 2
    # Each part is headed by its finding and the first clause of its title.
    assert '<div class="prov-fid">finding/7 · Exports to the world, November 2026</div>' in out
    assert '<div class="prov-fid">finding/8 · Imports from the world, November 2026</div>' in out
    # Both findings now live in the one drawer, under the first one's anchor.
    assert scope.anchors == {7: "prov-g-7", 8: "prov-g-7"}
    assert 'href="#prov-g-7"' in rr._prov_tokens([8], scope)


def test_a_line_citing_a_drawn_and_a_fresh_finding_links_one_and_opens_the_other():
    scope = rr._ProvScope({"7": _payload(), "8": _payload("Imports: up")}, "g")
    rr._prov_tokens([7], scope)
    out = rr._prov_tokens([7, 8], scope)
    assert '<a class="prov-ref" href="#prov-g-7"' in out
    assert '<details class="prov" id="prov-g-8">' in out
    # Citation order is kept: the link to 7 comes before the token for 8.
    assert out.index("finding/7") < out.index("finding/8")
    # One fresh finding needs no sub-heading inside its own drawer.
    assert "prov-fid" not in out


def test_a_fresh_finding_without_a_payload_beside_a_drawn_one_stays_a_plain_token():
    scope = rr._ProvScope({"7": _payload()}, "g")
    rr._prov_tokens([7], scope)
    out = rr._prov_tokens([7, 9], scope)
    assert "<details" not in out
    assert '<a class="prov-ref" href="#prov-g-7"' in out
    assert '<span class="token">finding/9</span>' in out
    assert 9 not in scope.anchors


def test_without_a_panel_scope_every_citation_bakes_its_own_drawer():
    payloads = {"7": _payload()}
    a, b = rr._prov_tokens([7], payloads), rr._prov_tokens([7], payloads)
    assert a == b
    assert a.startswith('<details class="prov"><summary')


def test_the_drawer_escapes_what_the_payload_carries():
    payload = _payload(title=f"{NASTY}: up")
    payload["sources"][0]["label"] = NASTY
    payload["arithmetic"] = [NASTY]
    payload["caveats"] = [{"code": "c", "gloss": NASTY}]
    scope = rr._ProvScope({"7": payload, "8": _payload()}, "g")
    out = rr._prov_tokens([7, 8], scope)
    assert "<script>" not in out
    assert out.count("&lt;script&gt;") == 4  # sub-heading, source, arithmetic, caveat


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("delta, want", [
    (-0.0004, "0.0pp"), (0.0004, "0.0pp"), (0.0, "0.0pp"),
    (0.0123, "+1.2pp"), (-0.05, "-5.0pp"), (0.0005, "+0.1pp"),
])
def test_a_swing_that_rounds_to_nothing_carries_no_sign(delta, want):
    assert rr._swing_pp(delta) == want


def test_a_swing_that_prints_as_nothing_is_not_coloured_as_a_fall_or_a_rise():
    assert rr._swing_colour(-0.0004) == rr._swing_colour(0.0004) == rr._MUTED
    assert rr._swing_colour(0.012) == rr._UP
    assert rr._swing_colour(-0.012) == rr._DOWN
    # In the table and in the chart alike.
    rows = [_swing("the UK", 0.0090, 0.0088), _swing("the EU", 0.037, 0.085)]
    gp = _page(brief={"lines": [{}]},
               since_last={"ranked": True, "prev_period": "2026-10-01",
                           "prev_label": "October 2026", "rows": rows})
    out = rr._gacc_since_last_html(gp, {})
    assert f'<td class="num" style="color:{rr._MUTED}">0.0pp</td>' in out
    assert f'<td class="num" style="color:{rr._UP}">+4.8pp</td>' in out
    assert re.search(rf'<text[^>]*fill="{rr._MUTED}"[^>]*>0\.0pp</text>', out)


def test_computed_copy_is_escaped_and_keeps_typographic_apostrophes():
    assert rr._t("China's <b>exports</b> & imports") == (
        "China’s &lt;b&gt;exports&lt;/b&gt; &amp; imports")
    assert rr._t(None) == ""


@pytest.mark.parametrize("section, want", [
    # Directly under the heading.
    ("<h2>T</h2><p>body</p>", "<h2>T</h2>[N]<p>body</p>"),
    # Under the heading's kicker, where one follows directly.
    ('<h2 class="lead">T</h2><p class="kicker">k</p><table></table>',
     '<h2 class="lead">T</h2><p class="kicker">k</p>[N]<table></table>'),
    ('<h2>T</h2>\n<p class="kicker">k</p>rest',
     '<h2>T</h2>\n<p class="kicker">k</p>[N]rest'),
    # A kicker further down is not the heading's.
    ('<h2>T</h2><p>x</p><p class="kicker">k</p>',
     '<h2>T</h2>[N]<p>x</p><p class="kicker">k</p>'),
    # Only the first heading counts.
    ("<h2>A</h2><h2>B</h2>", "<h2>A</h2>[N]<h2>B</h2>"),
    # No heading: the note goes first.
    ("<p>body</p>", "[N]<p>body</p>"),
])
def test_a_section_note_goes_under_the_heading_not_above_it(section, want):
    assert rr._after_heading(section, "[N]") == want


def test_no_note_leaves_the_section_untouched():
    assert rr._after_heading("<h2>T</h2><p>body</p>", "") == "<h2>T</h2><p>body</p>"


# ---------------------------------------------------------------------------
# What stands out: fixed places, the unusual list, the drivers split
# ---------------------------------------------------------------------------


def _unusual_row(subject="China's exports to Japan", **kw) -> dict:
    row = {"subject": subject, "value": "$13.6bn", "rate": "+5.0%",
           "rate_basis": "computed",
           "text": "the highest monthly figure in first-release data held since "
                   "January 2019",
           "more": [], "finding_id": 21}
    row.update(kw)
    return row


def _ranked(**unusual) -> GaccPage:
    base = {"rows": [], "qualified": 0, "shown": 0, "rest": [], "rest_unlisted": 0,
            "split": "", "rule": "Rule.", "null": ""}
    base.update(unusual)
    return _page(ranked={"unusual": base})


def test_the_null_result_is_stated_as_a_result():
    out = rr._gacc_ranked_html(
        _ranked(null="No partner line above the floor did anything rare this month."),
        {})
    assert ('<p class="null-result">No partner line above the floor did anything '
            "rare this month.</p>") in out
    assert '<ol class="movers unusual">' not in out
    # With nothing qualifying the rule is stated without a count.
    assert '<p class="note">Rule.</p>' in out


@pytest.mark.parametrize("qualified, shown, want", [
    (1, 1, "Rule. The one line that qualified is shown."),
    (3, 3, "Rule. All 3 lines that qualified are shown."),
    (15, 6, "Rule. 6 of the 15 lines that qualified are shown in full."),
])
def test_the_list_says_how_many_lines_qualified_and_how_many_it_shows(
        qualified, shown, want):
    out = rr._gacc_ranked_html(
        _ranked(rows=[_unusual_row()], qualified=qualified, shown=shown), {})
    assert f'<p class="note">{want}</p>' in out


def test_an_unusual_row_names_the_line_its_figure_and_how_the_rate_was_got():
    computed = rr._gacc_ranked_html(_ranked(rows=[_unusual_row()], qualified=1, shown=1), {})
    assert ("<li><strong>China’s exports to Japan</strong>: $13.6bn, +5.0% on a "
            "year earlier (computed). The highest monthly figure in first-release "
            "data held since January 2019.") in computed
    printed = rr._gacc_ranked_html(
        _ranked(rows=[_unusual_row(rate_basis="printed")], qualified=1, shown=1), {})
    assert "+5.0% on a year earlier (GACC’s rate)." in printed
    # No rate held (a month with no comparable year earlier): none is implied.
    bare = rr._gacc_ranked_html(
        _ranked(rows=[_unusual_row(rate=None)], qualified=1, shown=1), {})
    assert "</strong>: $13.6bn. The highest" in bare


def test_a_sentence_never_ends_with_two_full_stops():
    out = rr._gacc_ranked_html(
        _ranked(rows=[_unusual_row(text="a record.", more=["Second fact."])],
                rest=[_unusual_row(subject="China's exports to Korea", text="a low.")],
                qualified=2, shown=1), {})
    assert ".." not in out


def test_only_the_line_kept_for_moving_against_the_others_is_tagged():
    rows = [_unusual_row(),
            _unusual_row(subject="China's exports to Korea", finding_id=22,
                         against_the_others=True)]
    out = rr._gacc_ranked_html(_ranked(rows=rows, qualified=2, shown=2), {})
    assert out.count('<span class="cell-tag">against the others</span>') == 1
    assert ('<strong>China’s exports to Korea</strong> <span class="cell-tag">'
            "against the others</span>") in out


def test_the_direction_split_follows_the_list():
    split = "All 2 lines that qualified point up. None points down."
    out = rr._gacc_ranked_html(
        _ranked(rows=[_unusual_row()], qualified=2, shown=1, split=split), {})
    assert f'<p class="unusual-split">{split}</p>' in out
    assert out.index('<ol class="movers unusual">') < out.index("unusual-split")


@pytest.mark.parametrize("listed, unlisted, summary, tail", [
    (1, 0, "The other 1 line that qualified", None),
    (2, 0, "The other 2 lines that qualified", None),
    (2, 7, "The other 9 lines that qualified",
     "A further 7 qualified and are not listed."),
])
def test_the_fold_counts_every_other_line_including_those_it_does_not_list(
        listed, unlisted, summary, tail):
    rest = [_unusual_row(subject=f"China's exports to partner {i}", finding_id=30 + i,
                         text="the lowest monthly figure in 30 months")
            for i in range(listed)]
    out = rr._gacc_ranked_html(
        _ranked(rows=[_unusual_row()], rest=rest, rest_unlisted=unlisted,
                qualified=1 + listed + unlisted, shown=1), {})
    assert f'<details class="gdetail"><summary>{summary}</summary>' in out
    assert out.count("<li><strong>China’s exports to partner") == listed
    assert ("<li><strong>China’s exports to partner 0</strong>: $13.6bn (+5.0%), "
            "the lowest monthly figure in 30 months.") in out
    if tail:
        assert f'<p class="note">{tail}</p>' in out
    else:
        assert "qualified and are not listed" not in out


def _fixed_row(**kw) -> dict:
    row = {"label": "World", "cells": {
        "export": {"value": "$429.7bn", "rate": "+30.2%", "rate_basis": "printed",
                   "finding_id": 7},
        "import": {"value": "$312.2bn", "rate": "+42.8%", "rate_basis": "computed",
                   "finding_id": 8},
        "balance": {"value": "$117.5bn surplus", "rate": None, "finding_id": 9}},
        "notes": [], "notes_total": 0}
    row.update(kw)
    return row


def test_a_fixed_place_always_has_a_row_and_says_when_nothing_was_rare():
    out = rr._gacc_ranked_html(_page(ranked={"fixed": [_fixed_row()]}), {})
    assert "<td><strong>World</strong></td>" in out
    assert '<li class="fixed-more">Nothing rare this month.</li>' in out
    # Each rate says whether GACC printed it or it was computed from its table.
    assert ('$429.7bn<span class="cellsub">+30.2% <span class="cell-tag">GACC’s rate'
            "</span></span>") in out
    assert ('$312.2bn<span class="cellsub">+42.8% <span class="cell-tag">computed'
            "</span></span>") in out
    # A balance has no growth rate, and none is shown.
    assert '<td class="num">$117.5bn surplus</td>' in out


def test_the_fixed_places_note_says_when_a_world_rate_is_missing_not_unprinted():
    """"Computed" has two different reasons. For a partner, GACC prints no
    monthly rate. For the world totals it prints one, and a computed rate
    there means the headline table is not held for the month."""
    usual = rr._gacc_ranked_html(_page(ranked={"fixed": [_fixed_row()]}), {})
    assert "because GACC prints no monthly rate for that line.</p>" in usual
    assert "The reason is different" not in usual

    row = _fixed_row()
    row["cells"]["import"]["rate_not_held"] = True
    out = rr._gacc_ranked_html(_page(ranked={"fixed": [row]}), {})
    assert ("because GACC prints no monthly rate for that line. The reason is "
            "different for the World row’s imports this month: GACC prints "
            "growth rates for its world totals, in its headline totals table, "
            "and Meridian does not hold the printed rate for imports for this "
            "month. What is shown there is computed, and GACC’s printed rate "
            "may differ.</p>") in out

    row["cells"]["export"]["rate_not_held"] = True
    both = rr._gacc_ranked_html(_page(ranked={"fixed": [row]}), {})
    assert "for the World row’s exports and imports this month" in both
    assert "the printed rate for exports and imports for this month" in both


def test_a_fixed_place_with_a_flow_not_held_shows_a_dash_not_a_gap():
    row = _fixed_row(label="The UK")
    row["cells"] = {"export": row["cells"]["export"]}
    out = rr._gacc_ranked_html(_page(ranked={"fixed": [row]}), {})
    assert out.count('<td class="num">—</td>') == 2


def test_fixed_place_notes_say_how_many_more_are_in_the_drawers():
    notes = [{"flow": "exports", "text": "the highest month held"},
             {"flow": "balance", "text": "the largest surplus held."}]
    out = rr._gacc_ranked_html(
        _page(ranked={"fixed": [_fixed_row(notes=notes, notes_total=5)]}), {})
    assert ('<li><span class="cell-tag">exports</span> the highest month held.</li>'
            in out)
    assert ('<li><span class="cell-tag">balance</span> the largest surplus held.</li>'
            in out)
    assert '<li class="fixed-more">and 3 more in the drawers</li>' in out
    assert "Nothing rare this month" not in out


def test_a_fixed_row_cites_every_cell_in_one_drawer():
    payloads = {str(n): _payload(f"Line {n}: text") for n in (7, 8, 9)}
    out = rr._gacc_ranked_html(_page(ranked={"fixed": [_fixed_row()]}),
                               rr._ProvScope(payloads, "g"))
    assert out.count('<details class="prov"') == 1
    for n in (7, 8, 9):
        assert f"finding/{n}" in out


def _drivers(**kw) -> dict:
    d = {"ok": True, "period_label": "November 2026", "currency_words": "dollars",
         "note": "The named partners account for 58% of the rise.",
         "rows": [
             {"name": "ASEAN", "value_display": "$62.1bn", "prior_display": "$36.2bn",
              "abs_display": "+$25.9bn", "share_display": "26%",
              "pct_display": "+71.5%", "rate_basis": "computed", "finding_id": 41},
             {"name": "the EU", "value_display": "$58.7bn", "prior_display": "$47.1bn",
              "abs_display": "+$11.6bn", "share_display": "12%",
              "pct_display": "+24.6%", "rate_basis": "computed", "finding_id": 42},
             {"name": "Hong Kong", "value_display": "$40.0bn", "prior_display": "$30.0bn",
              "abs_display": "+$10.0bn", "share_display": "10%",
              "pct_display": "+33.3%", "rate_basis": "computed", "finding_id": 43,
              "entrepot": True}],
         "rest": {"value_display": "$268.9bn", "prior_display": "$216.8bn",
                  "abs_display": "+$52.1bn", "share_display": "52%",
                  "pct_display": "+24.0%"},
         "total": {"value_display": "$429.7bn", "prior_display": "$330.1bn",
                   "abs_display": "+$99.6bn", "share_display": "100%",
                   "pct_display": "+30.2%", "rate_basis": "printed", "finding_id": 7}}
    d.update(kw)
    return d


def test_the_drivers_table_ends_with_the_unnamed_remainder_and_the_world_total():
    out = rr._gacc_ranked_html(_page(ranked={"drivers": _drivers()}), {})
    order = [out.index(s) for s in (
        "<td>ASEAN</td>", "<td>The EU</td>", "<td>Hong Kong ",
        "Rest of the world (not broken out by GACC)", "World total")]
    assert order == sorted(order)
    assert '<tr class="row-rest">' in out and '<tr class="row-total">' in out
    # The entrepôt is marked in the table as well as reported apart in the text.
    assert '<td>Hong Kong <span class="cell-tag">entrepôt</span></td>' in out
    # The world's rate is the one GACC printed and is marked, because the two
    # columns beside it can imply a different last digit.
    assert out.count('<span class="cell-tag">GACC’s rate</span>') == 1
    assert ("The named partners account for 58% of the rise. In dollars, as GACC "
            "published.") in out
    # The remainder cites no finding of its own: it is the total less the rows.
    rest_row = out[out.index('<tr class="row-rest">'):out.index('<tr class="row-total">')]
    assert "finding/" not in rest_row


def test_a_split_that_cannot_be_made_says_why_instead_of_showing_a_table():
    out = rr._gacc_ranked_html(_page(ranked={"drivers": {
        "ok": False, "reason": "The partner rows add up to more than the world "
                               "total this month, so no split is shown."}}), {})
    assert '<p class="null-result">The partner rows add up to more than' in out
    assert "<table" not in out


def test_partners_left_out_of_the_split_are_named():
    d = _drivers()
    d["rest"]["left_out"] = ["Russia", "India"]
    out = rr._gacc_ranked_html(_page(ranked={"drivers": d}), {})
    assert ("Not in the split, for want of a comparable figure a year earlier: "
            "Russia, India. They are counted in the rest of the world.") in out


def test_the_import_split_is_kept_but_folded():
    out = rr._gacc_ranked_html(
        _page(ranked={"drivers": _drivers(), "drivers_import": _drivers()}), {})
    assert out.count("<table") == 2
    assert ('<details class="gdetail"><summary>Who accounts for the change in '
            "imports</summary>") in out
    # A split that could not be made for imports is left out, not explained
    # twice: the exports block already carries the reason.
    out = rr._gacc_ranked_html(
        _page(ranked={"drivers": _drivers(),
                      "drivers_import": {"ok": False, "reason": "no"}}), {})
    assert "change in imports" not in out


def test_the_combined_months_note_is_printed_when_the_builder_passes_one():
    out = rr._gacc_ranked_html(_page(ranked={
        "combined_note": "GACC published January and February as one figure in "
                         "2020 to 2025."}), {})
    assert ('<p class="note">GACC published January and February as one figure in '
            "2020 to 2025.</p>") in out


def test_scraped_labels_are_escaped_everywhere_in_what_stands_out():
    d = _drivers()
    d["rows"][0]["name"] = NASTY
    d["rest"]["left_out"] = [NASTY]
    d["note"] = NASTY
    fixed = _fixed_row(label=NASTY, notes=[{"flow": NASTY, "text": NASTY}],
                       notes_total=1)
    fixed["cells"]["export"]["value"] = NASTY
    fixed["cells"]["export"]["rate"] = NASTY
    gp = _page(ranked={
        "fixed": [fixed],
        "unusual": {"rows": [_unusual_row(subject=NASTY, value=NASTY, rate=NASTY,
                                          text=NASTY, more=[NASTY])],
                    "rest": [_unusual_row(subject=NASTY, value=NASTY, rate=NASTY,
                                          text=NASTY)],
                    "qualified": 2, "shown": 1, "rest_unlisted": 0,
                    "split": NASTY, "rule": NASTY, "null": NASTY},
        "combined_note": NASTY,
        "drivers": d,
        "drivers_import": {"ok": False, "reason": NASTY}})
    out = rr._gacc_ranked_html(gp, {})
    assert "<script>" not in out and "</script>" not in out
    assert "& Sons" not in out
    # 5 in the fixed row, 5 + 4 in the list and its fold, split, rule, null,
    # combined note, and 3 in the drivers block (name, note, left out).
    assert out.count("&lt;script&gt;") == 21

    out = rr._gacc_ranked_html(_page(ranked={"drivers": {"ok": False, "reason": NASTY}}), {})
    assert "<script>" not in out and NASTY_ESCAPED in out


# ---------------------------------------------------------------------------
# Since the last read
# ---------------------------------------------------------------------------


def _swing(label, prev, cur, *, flow="export", basis="single-month, dollars", **kw) -> dict:
    row = {"label": label, "flow": flow, "basis": basis, "prev_yoy": prev,
           "cur_yoy": cur, "delta": cur - prev, "finding_id": 50}
    row.update(kw)
    return row


def _swing_labels(svg: str) -> dict[str, tuple[float, str]]:
    """{swing text: (x, anchor)} for the swing figures in a dumbbell chart."""
    return {m.group(3): (float(m.group(1)), m.group(2)) for m in re.finditer(
        r'<text x="([\d.]+)"[^>]*text-anchor="(\w+)" font-weight="600"[^>]*>'
        r"([^<]+)</text>", svg)}


def _dots(svg: str) -> list[tuple[float, float]]:
    """(previous-month x, this-month x) per row, in row order."""
    prev = [float(x) for x in re.findall(r'<circle cx="([\d.]+)"[^>]*r="4" ', svg)]
    cur = [float(x) for x in re.findall(r'<circle cx="([\d.]+)"[^>]*r="4.5"', svg)]
    return list(zip(prev, cur))


def test_a_swing_figure_never_runs_into_the_row_labels_or_off_the_chart():
    rows = [_swing("the world", 0.10, 0.60),        # rises to the right edge
            _swing("the EU", 0.20, -0.40),          # falls to the left edge
            _swing("the United States", 0.00, 0.05)]  # a small rise mid-chart
    svg = rr._gacc_since_last_dumbbell_svg(rows)
    labels, dots = _swing_labels(svg), _dots(svg)
    assert set(labels) == {"+50.0pp", "-60.0pp", "+5.0pp"}

    # Rising to the right edge: the figure would run off the chart, so it
    # sits left of the previous-month dot instead.
    x, anchor = labels["+50.0pp"]
    assert anchor == "end" and x == pytest.approx(dots[0][0] - 9, abs=0.11)
    # Falling to the left edge: it would run into the row labels, so it sits
    # right of the previous-month dot.
    x, anchor = labels["-60.0pp"]
    assert anchor == "start" and x == pytest.approx(dots[1][0] + 9, abs=0.11)
    # Mid-chart: just past this month's dot, on the side the bar is not.
    x, anchor = labels["+5.0pp"]
    assert anchor == "start" and x == pytest.approx(dots[2][1] + 9, abs=0.11)

    # Every figure stays inside the plot area on its own side.
    for text, (x, anchor) in labels.items():
        width = 6.4 * len(text)
        left, right = (x, x + width) if anchor == "start" else (x - width, x)
        assert left >= 211 and right <= 656, text


def test_swing_figures_carry_a_halo_so_they_read_on_the_zero_line():
    svg = rr._gacc_since_last_dumbbell_svg(
        [_swing("the world", 0.10, 0.12), _swing("the EU", -0.02, 0.03)])
    figures = re.findall(r"<text[^>]*font-weight=\"600\"[^>]*>", svg)
    assert len(figures) == 2
    assert all('paint-order="stroke" stroke="#fff"' in f for f in figures)


def test_the_chart_plots_one_basis_and_says_what_it_left_to_the_table():
    rows = [_swing("the world", 0.10, 0.12), _swing("the EU", -0.02, 0.03),
            _swing("Japan", 0.01, 0.02, basis="12-month, euros")]
    svg = rr._gacc_since_last_dumbbell_svg(rows)
    assert "Japan" not in svg
    assert "(single-month, dollars basis)" in svg
    assert "1 reading on another basis shown in the table only" in svg
    # One row is not a chart.
    assert rr._gacc_since_last_dumbbell_svg(rows[:1]) == ""
    assert rr._gacc_since_last_dumbbell_svg([]) == ""


def _since(**kw) -> dict:
    sl = {"ranked": True, "prev_period": "2026-10-01", "prev_months": 1,
          "prev_label": "October 2026",
          "basis_note": "Year-on-year rates in the currency GACC published.",
          "rows": [
              _swing("the world", 0.352, 0.302, fixed=True, money_display="−$16.5bn",
                     finding_id=7),
              _swing("the EU", 0.20, 0.246, fixed=True, money_display="+$2.2bn",
                     finding_id=42),
              _swing("ASEAN", 0.30, 0.715, money_display=None, finding_id=41)]}
    sl.update(kw)
    return sl


def test_the_published_since_last_table_has_fixed_rows_and_a_money_column():
    gp = _page(brief={"lines": [{}]}, since_last=_since())
    out = rr._gacc_since_last_html(gp, {})
    assert "against the October 2026 release" in out
    assert out.count('<span class="cell-tag">fixed place</span>') == 2
    assert ">Worth</th>" in out
    assert '<td class="num">−$16.5bn</td>' in out
    # No money figure held for a row: a dash, not a blank cell.
    assert '<td class="num">—</td>' in out
    assert '<p class="note">Year-on-year rates in the currency GACC published.</p>' in out
    # The published form has no "Basis" column: one basis, stated in the note.
    assert "<th>Basis</th>" not in out


def test_the_previous_release_is_named_as_the_builder_named_it():
    gp = _page(brief={"lines": [{}]},
               since_last=_since(prev_period="2025-02-01", prev_months=2,
                                 prev_label="January and February 2025"))
    assert ("against the January and February 2025 release"
            in rr._gacc_since_last_html(gp, {}))
    # A report built before the label existed still names the release.
    sl = _since()
    del sl["prev_label"]
    assert ("against the 2026-10-01 release"
            in rr._gacc_since_last_html(_page(brief={"lines": [{}]}, since_last=sl), {}))


def test_dollar_cards_over_a_euro_since_last_table_say_so():
    # The builder keeps the euro-basis rows when the month has no
    # like-for-like previous month on the published basis.
    legacy = {"prev_period": "2026-10-01", "rows": [
        _swing("EU", 0.20, 0.316, basis="single-month"),
        _swing("ASEAN", 0.30, 0.715, basis="single-month")]}
    euro = ("These readings are on the euro basis (our conversion), unlike the "
            "cards above")
    assert euro in rr._gacc_since_last_html(_page(brief={"lines": [{}]},
                                                  since_last=legacy), {})
    # On a page still in its earlier form the table needs no such note.
    out = rr._gacc_since_last_html(_page(since_last=legacy), {})
    assert euro not in out and "<th>Basis</th>" in out


def test_no_previous_month_and_no_overlap_are_two_different_sentences():
    none = rr._gacc_since_last_html(_page(since_last={"prev_period": None, "rows": []}), {})
    assert "No directly comparable previous GACC month" in none
    empty = rr._gacc_since_last_html(
        _page(since_last={"prev_period": "2026-10-01", "rows": []}), {})
    assert "No overlapping readings to compare." in empty
    assert "the Oct 2026 release" in empty


def test_scraped_labels_are_escaped_in_since_last_table_and_chart():
    sl = _since(basis_note=NASTY)
    for r in sl["rows"]:
        r["label"] = NASTY
        r["money_display"] = NASTY
    out = rr._gacc_since_last_html(_page(brief={"lines": [{}]}, since_last=sl), {})
    assert "<script>" not in out and "& Sons" not in out
    # Three chart labels, three table labels, three money cells, the note.
    assert out.count("&lt;script&gt;") == 10

    legacy = {"prev_period": "2026-10-01", "rows": [
        _swing(NASTY, 0.20, 0.316, basis=NASTY), _swing(NASTY, 0.30, 0.715, basis=NASTY)]}
    out = rr._gacc_since_last_html(_page(since_last=legacy), {})
    assert "<script>" not in out and "& Sons" not in out


# ---------------------------------------------------------------------------
# The release in five lines
# ---------------------------------------------------------------------------


def _brief(**kw) -> dict:
    b = {"title": "November 2026 in five lines",
         "kicker": "China's customs figures as GACC published them.",
         "lines": [
             {"label": "Exports", "text": "China's exports were $429.7bn, up 30.2%.",
              "basis": "Dollars. GACC's printed rate.", "finding_ids": [7]},
             {"label": "Balance", "text": "The surplus was $117.5bn.",
              "basis": "", "finding_ids": [9, 7]}],
         "wording": [{"say": "China's customs data show exports to the EU up 24.6% "
                             "in dollar terms",
                      "not": "EU imports from China rose 24.6%",
                      "why": "That is Eurostat's to measure about five weeks later."}],
         "caution": "One month is not a trend."}
    b.update(kw)
    return b


@pytest.mark.parametrize("b", [None, {}, {"title": "T", "lines": []}])
def test_a_page_without_lines_opens_as_it_did_before(b):
    assert rr._brief_html(b, {}) == ""


def test_the_five_lines_then_the_wording_pairs_then_the_caution():
    out = rr._brief_html(_brief(), {})
    assert out.startswith('<h2 class="lead">November 2026 in five lines</h2>'
                          '<p class="kicker">China’s customs figures as GACC '
                          "published them.</p>")
    assert out.count('<div class="fl">') == 2
    assert ('<div class="fl-label">Exports</div><div class="fl-body">'
            '<p class="fl-text">China’s exports were $429.7bn, up 30.2%.</p>'
            '<p class="fl-basis">Dollars. GACC’s printed rate.</p>') in out
    # A line with no basis note has no empty paragraph for one.
    assert out.count('<p class="fl-basis">') == 1
    order = [out.index(s) for s in (
        '<div class="fivelines">', "<summary>How to word these figures</summary>",
        '<p class="note">One month is not a trend.</p>')]
    assert order == sorted(order)
    assert ('<p><span class="say">Say</span> China’s customs data show exports to '
            "the EU up 24.6% in dollar terms</p>") in out
    assert ('<p><span class="say say-not">Do not say</span> EU imports from China '
            "rose 24.6%</p>") in out
    assert '<p class="saynot-why">That is Eurostat’s to measure' in out


def test_each_line_cites_its_findings_and_a_repeat_is_a_link():
    scope = rr._ProvScope({"7": _payload(), "9": _payload("Balance: surplus")}, "g")
    out = rr._brief_html(_brief(), scope)
    assert out.count('<details class="prov"') == 2
    assert '<details class="prov" id="prov-g-7"><summary class="fl-prov">' in out
    # The balance line cites 9 (fresh) and 7 (already drawn in the line above).
    assert '<a class="prov-ref" href="#prov-g-7"' in out


def test_no_wording_pairs_and_no_caution_means_neither_block():
    out = rr._brief_html(_brief(wording=[], caution="", kicker=""), {})
    assert "How to word these figures" not in out
    assert '<p class="note">' not in out and '<p class="kicker">' not in out


def test_the_five_lines_escape_computed_copy():
    b = _brief(title=NASTY, kicker=NASTY, caution=NASTY,
               lines=[{"label": NASTY, "text": NASTY, "basis": NASTY, "finding_ids": []}],
               wording=[{"say": NASTY, "not": NASTY, "why": NASTY}])
    out = rr._brief_html(b, {})
    assert "<script>" not in out and "& Sons" not in out
    assert out.count("&lt;script&gt;") == 9


# ---------------------------------------------------------------------------
# Before the next release
# ---------------------------------------------------------------------------


def _preview(**kw) -> dict:
    pv = {"source": "GACC", "period_label": "December 2026",
          "expected": [{"source": "GACC", "date_label": "13 January 2027",
                        "official": False,
                        "label": "our estimate from past years; its calendar for "
                                 "that date is not yet entered"}],
          "lines": [{"label": "China's exports to the world",
                     "latest": "$429.7bn in November 2026",
                     "thresholds": [
                         {"kind": "record_high",
                          "text": "A record needs more than $429.7bn."},
                         {"kind": "yoy_sign", "text": "A fall needs less than $335.6bn"}],
                     "finding_id": 7}],
          "distortions": ["December 2025 was itself a record, so the base is high."],
          "caution": "Thresholds, not forecasts."}
    pv.update(kw)
    return pv


@pytest.mark.parametrize("pv", [None, {}, {"lines": [], "caution": "c"}])
def test_no_thresholds_means_no_preview_section(pv):
    assert rr._preview_html(pv, {}) == ""


def test_the_caution_leads_the_preview_and_the_due_date_says_how_firm_it_is():
    out = rr._preview_html(_preview(), {})
    assert out.startswith('<h2 class="lead">Before the next release</h2>'
                          '<p class="note preview-caution">Thresholds, not forecasts.</p>')
    assert ("Figures for December 2026 are due from GACC about 13 January 2027 "
            "(our estimate from past years; its calendar for that date is not "
            "yet entered).") in out
    # One source on the tab: no per-source heading.
    assert '<h3 class="pp-group">' not in out
    # Each threshold is one sentence with one full stop, whether or not the
    # stored text carried it.
    assert "<li>A record needs more than $429.7bn.</li>" in out
    assert "<li>A fall needs less than $335.6bn.</li>" in out
    assert ('<p class="preview-h">Known before the figures arrive</p>'
            '<ul class="preview-known"><li>December 2025 was itself a record, so '
            "the base is high.</li></ul>") in out


def test_an_official_date_is_on_the_day_and_two_sources_can_share_a_sentence():
    pv = _preview(expected=[
        {"source": "Eurostat", "date_label": "15 January 2027", "official": False,
         "label": "our estimate"},
        {"source": "HMRC", "date_label": "15 January 2027", "official": True,
         "label": "its published calendar"}])
    out = rr._preview_html(pv, {})
    assert ("are due from Eurostat about 15 January 2027 (our estimate) and from "
            "HMRC on 15 January 2027 (its published calendar).") in out


def test_a_tab_covering_two_sources_heads_each_block_with_its_source_and_month():
    uk = _preview(source="HMRC", period_label="November 2026", caution="",
                  lines=[{"label": "UK imports from China", "latest": "£5.9bn",
                          "thresholds": [{"text": "A record needs more than £7.1bn"}],
                          "finding_id": 60}])
    out = rr._preview_html(_preview(source="Eurostat", more=[uk]), {})
    assert '<h3 class="pp-group">Eurostat: December 2026</h3>' in out
    assert '<h3 class="pp-group">HMRC: November 2026</h3>' in out
    assert out.count("<table") == 2
    # One caution for the section, stated once and first.
    assert out.count("preview-caution") == 1


def test_a_block_with_no_known_distortions_has_no_empty_list():
    out = rr._preview_html(_preview(distortions=[]), {})
    assert "Known before the figures arrive" not in out


def test_the_preview_escapes_computed_copy():
    pv = _preview(source=NASTY, period_label=NASTY, caution=NASTY,
                  distortions=[NASTY],
                  expected=[{"source": NASTY, "date_label": NASTY, "official": True,
                             "label": NASTY}],
                  lines=[{"label": NASTY, "latest": NASTY,
                          "thresholds": [{"text": NASTY}], "finding_id": None}])
    pv["more"] = [dict(pv)]
    out = rr._preview_html(pv, {})
    assert "<script>" not in out and "& Sons" not in out
    assert NASTY_ESCAPED in out


# ---------------------------------------------------------------------------
# Cards and the conversion note
# ---------------------------------------------------------------------------


def _card(**kw) -> Indicator:
    args = dict(
        key="gacc_strip_world", label="China’s exports to the world",
        value=429.73e9, unit="usd", formatted="$429.7bn", kicker="Exports",
        delta={"formatted": "+30.2%", "direction": "up",
               "label": "on a year earlier, in dollars · GACC’s printed rate"},
        note=("November 2026, in dollars · €371.2bn at ECB monthly average rates, "
              "+37.3% on a year earlier in euros · $3.4tn in January to November"),
        provenance=Provenance(finding_ids=[7, 104], source="gacc",
                              as_of=date(2026, 11, 1)))
    args.update(kw)
    return Indicator(**args)


def test_a_published_card_labels_its_rate_and_gives_each_basis_a_line():
    out = rr._indicator_card(_card(), {}, published=True)
    assert '<div class="kpi-value">$429.7bn</div>' in out
    assert ('+30.2%<span class="kpi-pct-label">on a year earlier, in dollars · '
            "GACC’s printed rate</span>") in out
    assert out.count('<span class="kpi-line">') == 3
    assert ('<span class="kpi-line">€371.2bn at ECB monthly average rates, +37.3% '
            "on a year earlier in euros</span>") in out
    # Both the fact and the euro finding behind the conversion are cited.
    assert "finding/7" in out and "finding/104" in out
    assert "GACC · as of Nov 2026" in out


def test_a_published_card_opens_both_findings_in_one_drawer():
    scope = rr._ProvScope({"7": _payload(), "104": _payload("Euro basis: up 37.3%")}, "g")
    out = rr._indicator_card(_card(), scope.payloads, published=True, scope=scope)
    assert out.count('<details class="prov"') == 1
    assert out.count('<div class="prov-one">') == 2
    assert '<summary class="kpi-prov">' in out
    assert scope.anchors == {7: "prov-g-7", 104: "prov-g-7"}


def test_a_card_in_the_earlier_form_is_unchanged():
    out = rr._indicator_card(_card(), {})
    # One citation, the note inline, no line per basis.
    assert "finding/7" in out and "finding/104" not in out
    assert "kpi-line" not in out and '<span class="kpi-desc-rest">' in out


def test_only_a_growth_rate_face_is_coloured_by_sign():
    assert 'class="kpi-value" style=' not in rr._indicator_card(_card(), {}, published=True)
    rate = _card(unit="yoy_pct", value=-0.05, formatted="−5.0%", delta=None)
    assert f'class="kpi-value" style="color:{rr._DOWN}"' in rr._indicator_card(rate, {})


def test_a_published_card_escapes_its_copy():
    card = _card(label=NASTY, formatted=NASTY, kicker=NASTY, note=f"{NASTY} · {NASTY}",
                 delta={"formatted": NASTY, "direction": "up", "label": NASTY})
    out = rr._indicator_card(card, {}, published=True)
    assert "<script>" not in out and "& Sons" not in out
    assert out.count("&lt;script&gt;") == 7


def _conversion(**kw) -> dict:
    cb = {"cards_basis": "published", "card_currency": "USD",
          "card_currency_words": "dollars", "complete": True,
          "month_label": "November 2026",
          "usd_display": "+30.2%", "usd_printed": True, "usd_computed_display": "+30.1%",
          "cny_display": "+29.4%", "cny_printed": True,
          "eur_display": "+37.3%", "eur_via_usd_display": "+36.0%"}
    cb.update(kw)
    return cb


def test_the_conversion_note_gives_the_same_month_on_every_basis_and_how_each_was_got():
    out = rr._gacc_conversion_note_html(_conversion())
    assert out.startswith('<p class="note"><strong>The cards lead with GACC’s '
                          "published figures in dollars; euro figures are our "
                          "conversion.</strong>")
    assert ("China’s exports to the world in November 2026 changed on a year "
            "earlier by +30.2% in dollars (GACC’s printed rate; +30.1% computed "
            "from its table), +29.4% in yuan (GACC’s printed rate) and +37.3% in "
            "euros (our conversion of the yuan table at ECB monthly average "
            "rates; converting the dollar table instead gives +36.0%).") in out
    assert "a record in euros can come from the exchange rate alone" in out


def test_the_conversion_note_says_when_a_rate_was_computed_not_printed():
    out = rr._gacc_conversion_note_html(_conversion(
        usd_printed=False, usd_computed_display=None, cny_printed=False,
        eur_via_usd_display=None))
    assert "+30.2% in dollars (computed from GACC’s dollar table)," in out
    assert "+29.4% in yuan (computed from GACC’s yuan table)" in out
    assert "converting the dollar table instead" not in out


def test_a_partial_comparison_is_not_shown():
    out = rr._gacc_conversion_note_html(_conversion(complete=False))
    assert "The basis changes the growth rate" not in out
    assert "+30.2%" not in out
    assert ("Euro figures convert GACC’s tables at ECB monthly average rates and "
            "are labelled wherever they appear.") in out
    assert "computed in the published currency, never in euros" in out


def test_yuan_cards_say_the_dollar_tables_are_not_in_yet():
    out = rr._gacc_conversion_note_html(_conversion(
        card_currency="CNY", card_currency_words="yuan", complete=False))
    assert "published figures in yuan" in out
    assert ("GACC’s dollar tables for this month are not in yet, so the cards "
            "are in yuan for now.") in out


def test_the_note_under_the_cards_follows_the_cards_basis():
    published = rr._gacc_currency_basis_html(_page(currency_basis=_conversion()))
    assert "The cards lead with GACC’s published figures" in published
    legacy = {"month_label": "November 2026", "eur_display": "+37.3%",
              "usd_display": "+30.1%", "cny_display": "+29.4%"}
    earlier = rr._gacc_currency_basis_html(_page(currency_basis=legacy))
    assert "All percentages on this page are computed in euros." in earlier
    # The earlier note is all or nothing, like the new one.
    del legacy["cny_display"]
    assert rr._gacc_currency_basis_html(_page(currency_basis=legacy)) == ""
    assert rr._gacc_currency_basis_html(_page()) == ""


def test_the_conversion_note_escapes_its_figures():
    out = rr._gacc_conversion_note_html(_conversion(
        month_label=NASTY, usd_display=NASTY, usd_computed_display=NASTY,
        cny_display=NASTY, eur_display=NASTY, eur_via_usd_display=NASTY,
        card_currency_words=NASTY))
    assert "<script>" not in out and "& Sons" not in out
    assert out.count("&lt;script&gt;") == 7


# ---------------------------------------------------------------------------
# Machine-drafted leads, folded under the computed blocks
# ---------------------------------------------------------------------------


def _synthesis_page() -> GaccPage:
    return _page(
        synthesis={"summary": "Exports rose 37.3% in euros.", "hypotheses": [],
                   "citations": [104]},
        questions=LLMSlot(slot_type="general", status="generated",
                          questions=[{"q": "Is the rise front-loading?",
                                      "answerable": ""}]))


def test_machine_leads_are_folded_and_labelled_with_their_basis():
    out = rr._gacc_synthesis_html(_synthesis_page(), folded=True)
    assert out.startswith('<details class="more machine-fold"><summary>Machine-drafted '
                          "leads for this release (euro basis)</summary>")
    assert ("its percentages are in euros and will not match the dollar figures "
            "on the cards and in the lines above") in out
    assert "<h2" not in out
    assert "Exports rose 37.3% in euros." in out
    assert "Is the rise front-loading?" in out


def test_machine_leads_in_the_earlier_form_keep_their_heading():
    out = rr._gacc_synthesis_html(_synthesis_page())
    assert out.startswith('<h2 class="lead">The story of this release</h2>')
    assert "machine-fold" not in out


def test_no_leads_means_no_fold():
    assert rr._gacc_synthesis_html(_page(), folded=True) == ""
    placeholder = _page(questions=LLMSlot(slot_type="general"))
    assert rr._gacc_synthesis_html(placeholder, folded=True) == ""
