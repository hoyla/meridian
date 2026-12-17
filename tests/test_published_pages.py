"""Both tabs, end to end, against a live Postgres: seed figures, run the
analysers, build the report, render it.

One dataset is seeded for the module and the pages are built from it twice:
before any comparative_facts finding exists (the GACC page must keep its
previous form) and after (it leads with the published figures). The tests
read the built artefacts; none of them writes.

World totals for November 2026 are GACC's real figures. The EU-27 months
are Eurostat's as Meridian first stored them, and the version of Eurostat's
current series stored half way through is the real one of 16 December 2026
(tests/fixtures/eurostat_current_totals.PROVENANCE.md), so the Full briefing
is built in both states: comparisons held back, then Eurostat's own rates.
Partner lines and the UK series are synthetic.
"""

from __future__ import annotations

import json
import pathlib
import re
from datetime import date

import psycopg2
import psycopg2.extras
import pytest

import anomalies
from tests import comext_fixture as cx
import comparative_facts as cf
import eurostat_current
import lookups
import release_brief
import report_builder
import report_render_html
from comparative_facts import month_add
from report_render_html import render_html
from tests.conftest import _truncate_all
from tests.test_comparative_facts_analyser import FX_SOURCE, Seeder

FIXTURES = pathlib.Path(__file__).parent / "fixtures"
START = date(2022, 1, 1)
OCT, NOV = date(2026, 10, 1), date(2026, 11, 1)
CNY_PER_USD = 7.0


def _months(start: date, end: date):
    m = start
    while m <= end:
        yield m
        m = month_add(m, 1)


def _seed_gacc(s: Seeder, label: str, exports, imports, *,
               currencies=("USD", "CNY"), headline: bool = False) -> None:
    """One GACC partner from START to November 2026, in the release shapes
    GACC used: a combined January-February figure for 2022 to 2025, and for
    2026 a February published alone with its cumulative."""
    for ccy in currencies:
        k = 1.0 if ccy == "USD" else CNY_PER_USD
        ytd_e = ytd_i = 0.0
        for n, m in enumerate(_months(START, NOV)):
            if m.month == 1:
                ytd_e = ytd_i = 0.0
            exp, imp = exports(n, m) * k, imports(n, m) * k
            ytd_e += exp
            ytd_i += imp
            if m.month == 1:
                continue                                   # never a January release
            if m.month == 2 and m.year <= 2025:
                s.gacc_partner(label, m, ytd_e, ytd_i, currency=ccy, combined=True)
                continue
            s.gacc_partner(label, m, exp, imp, currency=ccy, ytd=(ytd_e, ytd_i))
            if headline and ccy == "USD" and m >= date(2026, 9, 1):
                yoy_e = {OCT: 35.2, NOV: 30.2}.get(m, 8.0)
                yoy_i = {NOV: 41.8}.get(m, 6.0)
                s.gacc_headline(m, "export", exp, ytd=ytd_e, mom=4.2, yoy=yoy_e, ytd_yoy=23.4)
                s.gacc_headline(m, "import", imp, ytd=ytd_i, mom=1.6, yoy=yoy_i, ytd_yoy=30.2)
                s.gacc_headline(m, "balance", exp - imp, ytd=ytd_e - ytd_i)


def _at(base, step=0.0, **fixed):
    at = {date.fromisoformat(k + "-01"): v for k, v in fixed.items()}
    return lambda n, m: at.get(m, base + n * step)


def _seed_everything(conn) -> None:
    s = Seeder(conn)
    for m in _months(START, NOV):
        s.fx("USD", m, 0.90)
        s.fx("CNY", m, 0.125)
    # World: GACC's real November 2026 figures on a steadily rising history.
    _seed_gacc(s, "Total", _at(300e9, 1e9, **{"2026-11": 429.73e9}),
               _at(200e9, 0.5e9, **{"2026-11": 312.19e9}), headline=True)
    _seed_gacc(s, "European Union",
               _at(40e9, 0.12e9, **{"2026-10": 49.5e9, "2026-11": 51.9e9}),
               _at(22e9, 0.05e9))
    # The US: a fall a year earlier, then a rebound on that low base.
    _seed_gacc(s, "United States (US)",
               _at(42e9, -0.05e9, **{"2025-11": 28.0e9, "2026-10": 31.0e9,
                                     "2026-11": 39.3e9}),
               _at(12e9))
    _seed_gacc(s, "United Kingdom (UK)", _at(6e9, 0.005e9), _at(1.6e9))
    _seed_gacc(s, "ASEAN", _at(40e9, 0.35e9), _at(30e9, 0.2e9))
    # Japan: exports at their lowest in the data held.
    _seed_gacc(s, "Japan", _at(14e9, **{"2026-11": 11.2e9}),
               lambda n, m: 15e9 + (n % 7) * 0.1e9)
    # Hong Kong: the largest percentage move on the page, and an entrepot.
    _seed_gacc(s, "Hong Kong, China", _at(24e9, **{"2026-11": 41e9}), _at(1.2e9))
    # Eurostat, EU-27 and China alone: the real first-stored series, plus Hong
    # Kong rows that the China-only lines must ignore.
    rows = json.loads((FIXTURES / "eu27_cn_only_monthly_2019_2026.json").read_text())["rows"]
    for iso, imp, exp in rows:
        m = date.fromisoformat(iso)
        s.eurostat(m, "import", "DE", "CN", imp)
        s.eurostat(m, "export", "DE", "CN", exp)
        s.eurostat(m, "import", "DE", "HK", 1.0e9)
        s.eurostat(m, "export", "DE", "HK", 2.5e9)
    # HMRC: a synthetic sterling series to October 2026.
    for n, m in enumerate(_months(date(2019, 1, 1), OCT)):
        imp = 5.2e9 + n * 0.022e9
        exp = 2.2e9 + ((n * 5) % 7) * 0.12e9
        for code, part in (("85171300", 0.7), ("95030041", 0.3)):
            s.hmrc(m, "import", "CN", code, imp * part)
            s.hmrc(m, "export", "CN", code, exp * part)
    s.commit()


def _count(conn, sql: str, args=()) -> int:
    with conn.cursor() as cur:
        cur.execute(sql, args)
        n = cur.fetchone()[0]
    conn.commit()
    return n


@pytest.fixture(scope="module")
def built(test_db_url):
    """Seed once; build the GACC page before and after the comparative facts
    exist; build both report variants; run the dry run on a read-only
    connection. Yields everything the tests read."""
    mp = pytest.MonkeyPatch()
    mp.setenv("DATABASE_URL", test_db_url)
    conn = psycopg2.connect(test_db_url)
    _truncate_all(conn)
    with conn.cursor() as cur:
        cur.execute("DELETE FROM fx_rates WHERE rate_source = %s", (FX_SOURCE,))
    conn.commit()
    out: dict = {"db_url": test_db_url}
    try:
        _seed_everything(conn)
        # The page builders look up one exchange rate per month per line, on
        # a new connection each time (about 2,000 for this dataset). The
        # rates cannot change once seeded, so remember them for the module.
        real_lookup, rates = lookups.lookup_fx, {}

        def remembered(ccy_from, ccy_to, period):
            key = (ccy_from, ccy_to, period.replace(day=1))
            if key not in rates:
                rates[key] = real_lookup(ccy_from, ccy_to, period)
            return rates[key]

        mp.setattr(lookups, "lookup_fx", remembered)
        for flow in ("export", "import"):
            anomalies.detect_gacc_aggregate_yoy(flow=flow)
            anomalies.detect_gacc_bilateral_aggregate_yoy(flow=flow)

        # 1. No comparative facts yet: the page keeps its previous form.
        out["legacy"] = report_builder.build_report(source_trigger="gacc", data_period=NOV)
        out["legacy_html"] = render_html(out["legacy"])

        # 2. A dry run on a connection that cannot write.
        before = _count(conn, "SELECT count(*) FROM findings")
        with pytest.MonkeyPatch.context() as ro:
            ro.setenv("PGOPTIONS", "-c default_transaction_read_only=on")
            out["dry_run"] = release_brief.dry_run_report(months=3)
            out["facts_dry_run"] = cf.detect_comparative_facts(anchors=1, dry_run=True)
        out["findings_before_dry_run"] = before
        out["findings_after_dry_run"] = _count(conn, "SELECT count(*) FROM findings")

        # 3. Store the facts; both tabs now lead with them.
        out["facts_counts"] = cf.detect_comparative_facts()
        out["gacc"] = report_builder.build_report(source_trigger="gacc", data_period=NOV)
        out["gacc_html"] = render_html(out["gacc"])
        # No version of Eurostat's current series is held yet: the Full
        # briefing gives the month's EU-27 figures and holds comparisons back.
        out["eurostat_held_back"] = report_builder.build_report(
            source_trigger="eurostat", data_period=OCT)
        out["eurostat_held_back_html"] = render_html(out["eurostat_held_back"])

        # 4. Eurostat's current series is read (the real figures of 16
        # December 2026, with Hong Kong as stored) and the EU-27 lines are
        # recomputed on it: the page now carries Eurostat's own rates.
        series = cx.china(cx.current_rows())
        series[("HK", "import")] = {m: 1.0e9 for m in series[("CN", "import")]}
        series[("HK", "export")] = {m: 2.5e9 for m in series[("CN", "export")]}
        stored = eurostat_current.store(
            eurostat_current.series_url(),
            cx.response(series, listed_to=date(2026, 12, 1)))
        assert stored["status"] == "stored", stored
        out["vintage"] = stored
        out["refresh_counts"] = cf.detect_comparative_facts(families=("eurostat",))
        out["eurostat"] = report_builder.build_report(source_trigger="eurostat",
                                                      data_period=OCT)
        out["eurostat_html"] = render_html(out["eurostat"])
        with mp.context() as flip:
            flip.setattr(report_render_html, "_BRIEFING_LEAD_WITH_MONTH", False)
            out["eurostat_html_cards_first"] = render_html(out["eurostat"])
        with conn.cursor() as cur:
            out["facts"] = release_brief.facts_at(cur, NOV, family="gacc")
        conn.commit()
        yield out
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM fx_rates WHERE rate_source = %s", (FX_SOURCE,))
        conn.commit()
        conn.close()
        mp.undo()


def _panel(html_text: str, tab: str) -> str:
    """The HTML of one tab panel."""
    start = html_text.index(f'id="{tab}"')
    nxt = html_text.find('class="tabpanel', start + 1)
    return html_text[start: nxt if nxt > 0 else len(html_text)]


def _order(html_text: str, *needles: str) -> list[int]:
    found = [html_text.find(n) for n in needles]
    assert all(i >= 0 for i in found), dict(zip(needles, found))
    return found


# ---------------------------------------------------------------------------
# The GACC page before the facts exist
# ---------------------------------------------------------------------------


def test_without_comparative_facts_the_gacc_page_keeps_its_previous_form(built):
    page = built["legacy"].gacc_page
    assert page is not None and page.data_period == NOV
    assert page.brief is None and page.ranked is None and page.preview is None
    # The previous card led with the euro-basis growth rate, not a level.
    world = next(c for c in page.strip if c.key == "gacc_strip_world")
    assert world.unit == "yoy_pct" and world.formatted.endswith("%")
    assert (world.delta or {}).get("label") is None
    assert (page.currency_basis or {}).get("cards_basis") != "published"
    assert not (page.since_last or {}).get("ranked")
    panel = _panel(built["legacy_html"], "tab-gacc")
    for marker in ('id="gacc-brief"', 'id="gacc-preview"', "What stands out",
                   "Euro basis.", "in five lines", "Before the next release"):
        assert marker not in panel, marker
    assert 'id="gacc-standout"' in panel and 'id="gacc-sincelast"' in panel
    # No release-brief furniture on the other tab either.
    assert built["legacy"].brief is None and built["legacy"].preview is None


def test_the_previous_standout_rule_can_no_longer_choose_an_entrepot(built):
    """Hong Kong has the largest single-month percentage on the page (+71%)
    and enough trade to pass the size floor. By country marks it as routing,
    so it cannot be the page's standout. (Review of 15 December 2026: the
    rule had chosen Hong Kong for November.)"""
    st = built["legacy"].gacc_page.standout
    assert st is not None
    assert st.subject["group_name"] == "United States (US)"
    assert "Hong Kong" not in st.prose


# ---------------------------------------------------------------------------
# The dry run
# ---------------------------------------------------------------------------


def test_the_dry_runs_work_on_a_read_only_connection_and_write_nothing(built):
    assert built["findings_after_dry_run"] == built["findings_before_dry_run"]
    report = built["dry_run"]
    assert report.startswith("Release brief, dry run. Nothing is written.")
    assert "November 2026 in five lines" in report
    assert "October 2026 in five lines" in report
    assert "== GACC calibration, last 3 months ==" in report
    assert "== GACC sensitivity" in report and "== GACC partners held" in report
    assert "Unusual this month:" in report and "  split: " in report
    assert "Drivers of the change in exports" in report
    assert "Before the next release" in report
    counts = built["facts_dry_run"]
    assert counts["dry_run"] is True and counts["emitted"] == 0


# ---------------------------------------------------------------------------
# The GACC page once the facts exist
# ---------------------------------------------------------------------------


def test_the_cards_lead_with_gaccs_published_dollar_figure(built):
    page = built["gacc"].gacc_page
    cards = {c.key: c for c in page.strip}
    assert list(cards) == ["gacc_strip_eu", "gacc_strip_us", "gacc_strip_asean",
                           "gacc_strip_world"]
    world = cards["gacc_strip_world"]
    assert world.unit == "usd" and world.formatted == "$429.7bn"
    assert world.delta["formatted"] == "+30.2%"
    assert world.delta["label"] == ("on a year earlier, in dollars · GACC’s "
                                    "printed rate")
    eu = cards["gacc_strip_eu"]
    assert eu.formatted == "$51.9bn"
    assert eu.delta["label"] == ("on a year earlier, in dollars · computed from "
                                 "GACC’s table")
    # Two rates on one card, each labelled; the euro one is called ours.
    assert "in dollars as GACC published" in eu.note
    assert "in euros, our conversion: €" in eu.note
    assert "12 months" in eu.note and eu.note.rstrip().endswith("in euros")
    # A card cites the comparative-facts finding and the euro finding behind it.
    fact_id = built["facts"]["gacc:agg:eu_bloc:export"].fid
    assert eu.provenance.finding_ids[0] == fact_id
    assert len(eu.provenance.finding_ids) == 2


def test_the_conversion_note_states_the_path_and_never_says_all_in_euros(built):
    note = built["gacc"].gacc_page.currency_basis
    assert note["cards_basis"] == "published" and note["card_currency"] == "USD"
    assert note["complete"] is True
    assert note["usd_display"] == "+30.2%" and note["usd_printed"] is True
    assert note["usd_computed_display"] is not None       # the reporter's own sum
    panel = _panel(built["gacc_html"], "tab-gacc")
    assert "The cards lead with GACC’s published figures in dollars" in panel
    assert "our conversion of the yuan table at ECB monthly average rates" in panel
    assert "never in euros, because a record in euros can come from the exchange " \
           "rate alone" in panel


def test_the_page_opens_on_computed_lines_and_folds_the_older_reading_order(built):
    page = built["gacc"].gacc_page
    assert page.brief["title"] == "November 2026 in five lines"
    assert [ln["key"] for ln in page.brief["lines"]] == [
        "total", "balance", "europe", "drivers", "next"]
    panel = _panel(built["gacc_html"], "tab-gacc")
    order = _order(panel, 'id="gacc-brief"', 'class="kpis kpis-4"',
                   'id="gacc-standout"', 'id="gacc-preview"', 'id="gacc-sincelast"',
                   "China and the world</h2>", "By country</h2>")
    assert order == sorted(order)
    # The lines' text is on the page as built, with its say/do-not-say pairs.
    total = page.brief["lines"][0]["text"]
    assert total.startswith("China's exports were $429.7bn in November 2026, up "
                            "30.2% on a year earlier after 35.2% in October")
    assert "China’s exports were $429.7bn in November 2026" in panel \
        or "China&#x27;s exports were $429.7bn in November 2026" in panel
    assert "One month is not a trend." in panel
    assert "EU imports from China rose" in panel          # the "do not say" example


def test_fixed_places_always_appear_and_the_entrepot_is_never_promoted(built):
    ranked = built["gacc"].gacc_page.ranked
    assert [r["label"] for r in ranked["fixed"]] == ["World", "EU", "UK", "US"]
    listed = {r["key"] for r in ranked["unusual"]["rows"] + ranked["unusual"]["rest"]}
    assert "gacc:iso:JP:export" in listed
    assert not any("iso:HK" in k for k in listed)
    for place in ("agg:world", "agg:eu_bloc", "iso:GB", "iso:US"):
        assert not any(place in k for k in listed), place
    # Hong Kong still has its row in the drivers split, marked.
    hk = next(r for r in ranked["drivers"]["rows"] if r["name"] == "Hong Kong")
    assert hk["entrepot"] is True
    st = built["gacc"].gacc_page.standout
    assert st is not None and st.metrics["rule"] == "rarity"
    assert "Hong Kong" not in st.subject["group_name"]
    panel = _panel(built["gacc_html"], "tab-gacc")
    assert "Fixed places" in panel and "Unusual this month" in panel
    assert "Who accounts for the change in exports" in panel
    assert ">entrepôt<" in panel.lower() or "entrepôt" in panel


def test_since_the_last_read_has_the_fixed_rows_and_a_money_column(built):
    sl = built["gacc"].gacc_page.since_last
    assert sl["ranked"] is True and sl["prev_period"] == "2026-10-01"
    fixed = [(r["label"], r["flow"]) for r in sl["rows"] if r["fixed"]]
    assert fixed[:2] == [("the world", "export"), ("the world", "import")]
    assert ("the EU", "export") in fixed and ("the US", "export") in fixed
    assert ("the UK", "export") in fixed
    world = sl["rows"][0]
    assert world["rate_basis"] == "printed"
    assert (round(world["prev_yoy"], 3), round(world["cur_yoy"], 3)) == (0.352, 0.302)
    panel = _panel(built["gacc_html"], "tab-gacc")
    assert ">Worth<" in panel and "fixed place" in panel
    assert "which is not the same as the most percentage points" in panel


def test_the_release_preview_is_on_the_page_as_thresholds(built):
    preview = built["gacc"].gacc_page.preview
    assert preview["period_label"] == "December 2026"
    assert preview["expected"][0]["date"] == "2027-01-13"
    panel = _panel(built["gacc_html"], "tab-gacc")
    assert "Before the next release" in panel
    assert "Thresholds, not forecasts." in panel
    assert "our estimate from past years" in panel
    assert "December’s release carries the first full-year totals" in panel \
        or "December&#x27;s release carries the first full-year totals" in panel


def test_sections_still_on_the_euro_basis_say_so_under_their_headings(built):
    panel = _panel(built["gacc_html"], "tab-gacc")
    flag = '<p class="note basis-flag"><strong>Euro basis.</strong>'
    assert panel.count(flag) == 2                     # world, by country
    world_h2, first_flag = _order(panel, "China and the world</h2>", flag)
    assert world_h2 < first_flag                      # under the heading, not above
    country_h2 = panel.index("By country</h2>")
    assert panel.index(flag, country_h2) > country_h2
    # The About copy matches: the Currency paragraph is the published one.
    about = built["gacc"].gacc_page.understanding
    assert "lead with the figures GACC published" in about
    assert "about 11% higher" in about and "~20% above" not in about


def test_every_citation_on_the_computed_blocks_reaches_a_drawer(built):
    """Provenance: a finding/N token with nothing behind it is a dead end.
    Each cited finding has a baked payload, one drawer per tab panel, and
    every later citation links to that drawer."""
    report = built["gacc"]
    page = report.gacc_page
    cited = release_brief.cited_ids(page.brief, page.ranked, page.preview,
                                    page.since_last)
    assert len(cited) >= 15
    assert not [i for i in cited if str(i) not in report.provenance_payloads]
    panel = _panel(built["gacc_html"], "tab-gacc")
    anchors = re.findall(r'<details class="prov" id="(prov-g-\d+)"', panel)
    assert len(anchors) == len(set(anchors))          # one drawer per finding
    links = set(re.findall(r'class="prov-ref" href="#(prov-g-\d+)"', panel))
    assert links and links <= set(anchors)            # no link to nowhere
    drawn = {int(a.rsplit("-", 1)[1]) for a in anchors}
    cited_in_panel = {int(n) for n in re.findall(r"finding/(\d+)", panel)}
    fact_ids = {f.fid for f in built["facts"].values()}
    # Every comparative-facts finding cited in the panel is reachable.
    for fid in cited_in_panel & fact_ids:
        assert fid in drawn or f'href="#prov-g-{fid}"' in panel or any(
            f"finding/{fid}</span>" in d for d in re.findall(
                r'<details class="prov" id="prov-g-\d+">.*?</details>', panel, re.S)), fid


def test_the_machine_drafted_leads_are_fed_one_basis_only(built):
    """The cards lead with dollars; the drafted leads are still given the
    euro-basis facts. Whatever the cards show, no dollar rate may reach the
    model beside a euro one."""
    page = built["gacc"].gacc_page
    with psycopg2.connect(built["db_url"]) as conn, conn.cursor(
            cursor_factory=psycopg2.extras.DictCursor) as cur:
        rows = report_builder._gacc_rows_at(cur, NOV)
        eur_since = report_builder._gacc_since_last(cur, rows, NOV)
    facts = report_builder._gacc_llm_facts(page, rows, NOV, since_last=eur_since)
    text = "\n".join(facts["lines"])
    assert "$" not in text and "dollar" not in text.lower()
    assert ("Most unusual line this month: China’s exports to ASEAN (rose 7.5% "
            "YoY, euro basis)") in text
    # Hong Kong's swing is the largest on the page (+70.8 points) and is in
    # the euro-basis table. It is routing, so it is not offered as a lead.
    assert eur_since["rows"][0]["label"] == "Hong Kong, China"
    assert "Hong Kong" not in text
    swings = [ln for ln in facts["lines"] if ln.startswith("Swing since last month")]
    assert len(swings) == 3
    assert not any(" Total " in ln for ln in swings)      # "the world", not GACC's label


def test_the_method_tab_states_the_rules_the_page_used(built):
    method = _panel(built["gacc_html"], "tab-methodology")
    assert "Records, runs and running totals (comparative facts)" in method
    assert "What goes at the top of a page, and why" in method
    assert "Before the next release: thresholds, not forecasts" in method
    assert "the last place is kept for the rarest such line" in method


def test_the_gacc_variant_puts_no_floating_lines_on_the_briefing_tab(built):
    """The Full briefing is single-period and carries no GACC content
    (ruling of 15 July 2026): on the GACC variant its five lines are absent."""
    assert built["gacc"].brief is None and built["gacc"].preview is None
    assert 'id="brief-fivelines"' not in built["gacc_html"]


# ---------------------------------------------------------------------------
# The Full briefing
# ---------------------------------------------------------------------------


def test_the_full_briefing_opens_with_the_month_for_china_alone(built):
    report = built["eurostat"]
    assert report.brief["title"] == "October 2026 in five lines"
    keys = [ln["key"] for ln in report.brief["lines"]]
    assert keys[:3] == ["total", "balance", "uk"] and keys[-1] == "next"
    total = report.brief["lines"][0]["text"]
    # Eurostat's real figures, China alone (the Hong Kong rows are not in
    # it), and the rate Eurostat's own release prints.
    assert total.startswith("EU-27 imports from China were €58.5bn in October 2026, "
                            "up 14.8% on a year earlier after 12.1% in September")
    assert report.preview["source"] == "Eurostat"
    assert [b["source"] for b in report.preview["more"]] == ["HMRC"]
    h = built["eurostat_html"]
    assert 'id="brief-fivelines"' in h and 'id="brief-preview"' in h
    assert "include Hong Kong and Macao" in h
    cited = release_brief.cited_ids(report.brief, report.preview)
    assert cited and not [i for i in cited if str(i) not in report.provenance_payloads]
    panel = _panel(h, "tab-briefing")
    anchors = re.findall(r'<details class="prov" id="(prov-b-\d+)"', panel)
    assert anchors and len(anchors) == len(set(anchors))
    assert set(re.findall(r'class="prov-ref" href="#(prov-b-\d+)"', panel)) <= set(anchors)


def test_until_eurostats_series_is_read_the_briefing_gives_the_month_and_says_why(built):
    """The safe state, built end to end: stored months only, so no rate,
    record, run or running total for the EU-27 reaches the page."""
    report = built["eurostat_held_back"]
    total, balance = (ln["text"] for ln in report.brief["lines"][:2])
    assert total == ("EU-27 imports from China were €58.5bn in October 2026. "
                     "Exports to China were €16.3bn.")
    assert balance == ("The EU-27's goods trade deficit with China was €42.2bn in "
                       "October 2026, or €1.36bn a day.")
    assert report.brief["lines"][0]["basis"].endswith(
        "The month's figure only: Eurostat's current series has not been read.")
    (note,) = report.brief["notes"]
    assert note["label"] == "Comparisons held back"
    assert note["text"].endswith("Take year-on-year rates from Eurostat's release.")
    # No threshold for the EU-27 either: a threshold is a comparison.
    assert report.preview["lines"] == [] and report.preview["note"].startswith(
        "No thresholds are listed for these lines")
    assert "To watch" not in report.brief["lines"][-1]["text"]
    assert report.brief["lines"][-1]["basis"] == (
        "Dates only. Any thresholds are listed under Before the next release.")
    # The UK lines are untouched: their comparisons are shown, with their caveat.
    uk = next(ln for ln in report.brief["lines"] if ln["key"] == "uk")
    assert "on a year earlier" in uk["text"]
    assert [b["source"] for b in report.preview["more"]] == ["HMRC"]
    assert report.preview["more"][0]["lines"]
    panel = _panel(built["eurostat_held_back_html"], "tab-briefing")
    assert "Comparisons held back" in panel
    # The rate the stored months give is nowhere on the tab, drawers included.
    assert "19.2%" not in panel and "14.8%" not in panel
    assert "the highest monthly figure in data held since September 2022" not in panel


def test_a_held_back_lines_drawer_names_the_months_source_and_nothing_it_does_not_show(built):
    report = built["eurostat_held_back"]
    fid = report.brief["lines"][0]["finding_ids"][0]
    payload = report.provenance_payloads[str(fid)]
    assert payload["title"] == ("EU-27 imports from China, October 2026: €58.5bn "
                                "(comparisons withheld)")
    (source,) = payload["sources"]
    assert source["period"] == "2026-10-01" and source["source"] == "Eurostat"
    assert source["coverage"] == "the month's figure"
    assert payload["arithmetic"][0] == "In euros, as published: €58.5bn in October 2026."
    assert payload["arithmetic"][-1].startswith("What was computed and withheld rests on ")
    assert payload["arithmetic"][-1].endswith(
        "Their rows are cited on the finding and listed by the query below.")
    assert [c["code"] for c in payload["caveats"]] == ["first_stored", "comparisons_withheld"]
    assert all(c["gloss"] for c in payload["caveats"])
    assert "FROM observations o" in payload["replay_sql"]
    assert "eurostat_series_vintage_rows" not in payload["replay_sql"]


def test_reading_eurostats_series_replaces_the_held_back_lines_with_its_own_rates(built):
    # Twelve findings move (six lines at September and October); every
    # earlier version is kept.
    counts = built["refresh_counts"]
    assert (counts["superseded"], counts["inserted_new"]) == (12, 0)
    report = built["eurostat"]
    total, balance = (ln["text"] for ln in report.brief["lines"][:2])
    # Eurostat's release of 16 December 2026, China row: imports +14.8%,
    # exports -2.7%; the deficit €42.2bn against €34.2bn a year earlier.
    assert "Exports to China were €16.3bn, down 2.7% on a year earlier" in total
    assert "imports were €627.6bn, up 9.8% on the 12 months before" in total
    assert balance.startswith("The EU-27's goods trade deficit with China was €42.2bn in "
                              "October 2026, or €1.36bn a day, up 23.5% on a year earlier")
    assert "92% of the full-year record deficit of €397.8bn in 2022" in balance
    assert report.brief["lines"][0]["basis"].startswith(
        "Eurostat, EU-27, trade with China alone (no Hong Kong or Macao), in euros: "
        "Eurostat's figures as published on 16 December 2026")
    assert "To watch, for the EU-27's goods trade balance with China" in (
        report.brief["lines"][-1]["text"])
    # Under the lines: the month is a first figure set against revised ones,
    # with what Eurostat has done to the twelve months before it, drillable
    # to the two findings that hold the month-by-month figures.
    first, note = report.brief["notes"]
    assert first["label"] == "First figure"
    assert ("Eurostat's current import figures stand 0.6% to 6.0% above what "
            "Meridian stored when it first read each month; its export figures "
            "stand between 0.3% below and 1.5% above. If October 2026's imports "
            "are raised in the same way, the rise on a year earlier will come out "
            "larger than 14.8%.") in first["text"]
    assert len(first["finding_ids"]) == 2
    assert set(map(str, first["finding_ids"])) <= set(report.provenance_payloads)
    drawer = report.provenance_payloads[str(first["finding_ids"][0])]
    assert any("May 2026 +6.0%" in line and "September 2026 +0.6%" in line
               for line in drawer["arithmetic"])
    # The cards below still sum the stored months, and the page says so, with
    # both totals (the wider partner set the cards use).
    assert note["label"] == "The 12-month cards"
    assert "imports €621.0bn on the stored months and €639.6bn on Eurostat's current " \
           "figures (3.0% more)" in note["text"]
    assert set(map(str, note["finding_ids"])) <= set(report.provenance_payloads)
    panel = _panel(built["eurostat_html"], "tab-briefing")
    assert "Comparisons held back" not in panel and "comparisons withheld" not in panel
    assert "First figure" in panel
    assert "the rise on a year earlier will come out larger than 14.8%" in panel
    # The stored months' rate appears only as the thing not to say and in
    # the drawer that shows the arithmetic behind that advice.
    assert panel.count("19.2%") == 3
    assert "Do not say</span> Up 19.2%." in panel
    assert "would be +19.2%. That is not the rate Eurostat&#x27;s release gives" in panel


def test_a_line_on_eurostats_series_cites_the_request_the_version_and_the_stored_months(built):
    report = built["eurostat"]
    fid = report.brief["lines"][0]["finding_ids"][0]
    payload = report.provenance_payloads[str(fid)]
    first, *stored = payload["sources"]
    assert first["url"] == eurostat_current.series_url()
    assert first["label"].endswith("as published on 16 December 2026")
    assert [s["period"] for s in stored] == ["2025-10-01", "2026-10-01"]
    assert {s["coverage"] for s in stored} == {
        "the month as Meridian first stored it, for comparison"}
    version = built["vintage"]["vintage_id"]
    assert any(line.startswith(f"Version {version} of the series held "
                               "(eurostat_series_vintages): Eurostat's update stamp "
                               "2026-12-16 11:00 CET, read ")
               for line in payload["arithmetic"])
    assert [c["code"] for c in payload["caveats"]] == ["eurostat_current_series"]
    series_sql, stored_sql = payload["replay_sql"].split("\n\n")
    assert f"WHERE r.vintage_id = {version}" in series_sql
    assert "FROM observations o" in stored_sql
    # The queries run, and return the figures on the page.
    conn = psycopg2.connect(built["db_url"])
    try:
        with conn.cursor() as cur:
            cur.execute(series_sql.rstrip(";"))
            rows = cur.fetchall()
            assert len(rows) == 94 and float(rows[-1][-1]) == 58504514971
            cur.execute(stored_sql.rstrip(";"))
            assert [float(r[5]) for r in cur.fetchall()] == [49077976992, 58504514972]
    finally:
        conn.close()


def test_whether_the_briefing_leads_with_the_month_is_one_switch(built):
    """The desk's choice (review of 15 December 2026). True: the five lines
    come first. False: the 12-month cards keep the top and the lines follow
    directly."""
    lead = built["eurostat_html"]
    cards_first = built["eurostat_html_cards_first"]
    marker, about = 'id="brief-fivelines"', "About this site"
    assert marker in lead and marker in cards_first
    assert lead.index(marker) < lead.index(about)
    assert cards_first.index(marker) < cards_first.index(about)
    kpis = '<section class="kpis">'
    if kpis in lead:
        assert lead.index(marker) < lead.index(kpis)
        assert cards_first.index(kpis) < cards_first.index(marker)


def test_report_json_round_trips_the_new_blocks(built):
    """The portal publishes report.json (asdict + JSON) and renders from it,
    so every display string must already be in the model."""
    from dataclasses import asdict
    blob = json.loads(json.dumps(asdict(built["gacc"]), default=str))
    gp = blob["gacc_page"]
    assert gp["brief"]["lines"][0]["text"] == built["gacc"].gacc_page.brief["lines"][0]["text"]
    assert gp["ranked"]["drivers"]["rows"][0]["abs_display"].startswith(("+$", "−$"))
    assert gp["ranked"]["unusual"]["split"] == built["gacc"].gacc_page.ranked["unusual"]["split"]
    assert gp["since_last"]["rows"][0]["money_display"]
    assert blob["meta"]["schema_version"] == "0.5.0"
