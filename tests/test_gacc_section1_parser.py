"""GACC section 1, "China's Total Export & Import Values": the headline table
of China's trade with the world (total, exports, imports, balance; month and
cumulative; GACC's own printed growth rates). Parsed since 2026-12-16; see
dev_notes/2026-12-16-comparative-facts-and-published-figures.md.

Fixtures are four real pages, each kept as the article block of the page as
a page-reader service returned it on 2026-12-16 (provenance is in a comment
at the top of each file; they are not byte-identical to stored snapshots):

  nov2026_usd     regular release, modern layout
  jun2019_usd     regular release, 2019 layout, MM/DD/YYYY date, month names
                  in the column headers
  janfeb2020_cny  combined January-February release, the table printed twice
                  on the page, a negative balance
  janfeb2023_usd  combined January-February release whose every row ends in
                  a zero-width empty cell, with a YYYY/MM/DD date. The read-
                  only replay of production's stored pages on 2026-12-16
                  reported this page (and its yuan twin) as the only two
                  headline pages the parser could not read.

Synthetic HTML is used only for the failure shapes no real page shows, and is
built by editing a real fixture so that everything else stays true to source.
"""
from __future__ import annotations

import dataclasses
import hashlib
from datetime import date
from pathlib import Path

import psycopg2
import pytest
from bs4 import BeautifulSoup

import api_client
import db
import parse
import scrape

FIXTURES = Path(__file__).parent / "fixtures"
NOV2026 = "release_section1_totals_nov2026_usd.html"
JUN2019 = "release_section1_totals_jun2019_usd.html"
JANFEB2020 = "release_section1_totals_janfeb2020_cny.html"
JANFEB2023 = "release_section1_totals_janfeb2023_usd.html"
URLS = {
    JANFEB2023: "http://english.customs.gov.cn/Statics/cee30b2c-db78-46b2-8416-b85550e79b9d.html",
    NOV2026: "http://english.customs.gov.cn/Statics/498f08eb-8264-4b09-b32f-2a9e356cf59f.html",
    JUN2019: "http://english.customs.gov.cn/Statics/c3a4d1c3-ca33-4d12-9e6c-afc13bb583dd.html",
    JANFEB2020: "http://english.customs.gov.cn/Statics/6e759864-240f-4968-bc6e-9c064cccc6bd.html",
}


def _bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def _parse(name: str) -> parse.ParseResult:
    return parse.parse_html(_bytes(name), URLS[name])


def _by(obs, kind: str) -> dict[str, float]:
    return {o["flow"]: o["value"] for o in obs if o["period_kind"] == kind}


# --- the three real pages ----------------------------------------------------

def test_regular_release_values_and_metadata():
    res = _parse(NOV2026)
    m = res.metadata
    assert (m.section_number, m.currency, m.period) == (1, "USD", date(2026, 11, 1))
    assert m.unit == "USD 100 Million"
    assert m.unit_printed == "USD 100 Million"
    assert m.publication_date == date(2026, 12, 9)
    assert m.is_jan_feb_combined is False
    assert m.excel_url.endswith("_USD45.xls") and "\\" not in m.excel_url

    assert len(res.observations) == 8
    assert _by(res.observations, "monthly") == {
        "total": 7419.1, "export": 4297.3, "import": 3121.9, "balance": 1175.4,
    }
    assert _by(res.observations, "ytd") == {
        "total": 72648.8, "export": 42122.0, "import": 30526.9, "balance": 11595.1,
    }
    assert parse.section1_floor_check(res.observations, m) is None
    assert parse.release_floor_check(res.observations, m) is None


def test_printed_rates_are_kept_in_source_row_not_as_observations():
    res = _parse(NOV2026)
    rows = {o["flow"]: o["source_row"] for o in res.observations
            if o["period_kind"] == "monthly"}
    assert rows["export"]["published_mom_pct"] == 4.2
    assert rows["export"]["published_yoy_pct"] == 30.2
    assert rows["export"]["published_ytd_yoy_pct"] == 23.4
    assert rows["import"]["published_yoy_pct"] == 41.8
    assert rows["total"]["published_yoy_pct"] == 34.9
    # GACC prints no rates for the balance ("-").
    assert rows["balance"]["published_mom_pct"] is None
    assert rows["balance"]["published_yoy_pct"] is None
    assert rows["balance"]["published_ytd_yoy_pct"] is None
    # Evidence text for the columns, as printed.
    assert rows["export"]["raw_label"] == "Total Export"
    assert rows["export"]["header"] == [
        "Item | 11 | 1-to-11 | 11 | 1-to-11",
        "Month-on-Month ±% | Year-on-Year ±% | Year-on-Year ±%",
    ]
    assert rows["export"]["unit_printed"] == "USD 100 Million"
    # No observation carries a percentage: every value is a level.
    assert {o["period_kind"] for o in res.observations} == {"monthly", "ytd"}


def test_rows_carry_no_partner_or_commodity():
    """These are China-with-the-world totals. The by-country table's 'Total'
    row is the same quantity in another unit, and the aggregate analysers
    select on partner_country = 'Total' with no section filter, so a partner
    label here would be summed into theirs."""
    for name in (NOV2026, JUN2019, JANFEB2020):
        for o in _parse(name).observations:
            assert o.get("partner_country") is None
            assert o.get("partner_label_raw") is None
            assert o.get("commodity_label") is None
            assert o.get("hs_code") is None


def test_2019_layout_and_month_first_date():
    res = _parse(JUN2019)
    m = res.metadata
    assert (m.section_number, m.currency, m.period) == (1, "USD", date(2019, 6, 1))
    assert m.unit == "USD 100 Million"
    # Printed "07/12/2019": 12 July 2019, the day the June figures came out.
    assert m.publication_date == date(2019, 7, 12)
    assert _by(res.observations, "monthly") == {
        "total": 3747.0, "export": 2128.4, "import": 1618.6, "balance": 509.8,
    }
    assert _by(res.observations, "ytd") == {
        "total": 21611.5, "export": 11711.5, "import": 9899.9, "balance": 1811.6,
    }
    row = next(o["source_row"] for o in res.observations if o["flow"] == "import")
    assert (row["published_mom_pct"], row["published_yoy_pct"],
            row["published_ytd_yoy_pct"]) == (-6.0, -7.3, -4.3)
    assert row["header"][0] == "Item | June | Jan-June | June | Jan-June"
    assert parse.section1_floor_check(res.observations, m) is None


def test_combined_january_february_release():
    res = _parse(JANFEB2020)
    m = res.metadata
    assert (m.section_number, m.currency, m.period) == (1, "CNY", date(2020, 2, 1))
    assert m.is_jan_feb_combined is True
    assert m.unit == "CNY 100 Million"
    assert m.publication_date == date(2020, 3, 7)

    assert {o["period_kind"] for o in res.observations} == {"cumulative_jan_feb"}
    assert _by(res.observations, "cumulative_jan_feb") == {
        "total": 41237.6, "export": 20405.8, "import": 20831.7, "balance": -425.9,
    }
    row = next(o["source_row"] for o in res.observations if o["flow"] == "export")
    assert row["cumulative_value"] == 20405.8
    assert row["published_cumulative_yoy_pct"] == -15.9
    assert parse.section1_floor_check(res.observations, m) is None


def test_combined_release_with_a_trailing_spacer_cell_in_every_row():
    """January-February 2023: each row is label | 1-to-2 | year-on-year % plus
    a zero-width fourth cell with no text. The spacer is dropped, the three
    real cells are read, and the stored row says a cell was dropped."""
    res = _parse(JANFEB2023)
    m = res.metadata
    assert (m.section_number, m.currency, m.period) == (1, "USD", date(2023, 2, 1))
    assert m.is_jan_feb_combined is True
    assert m.unit == "USD 100 Million"
    # Printed "2023/03/08": year first, unlike the 2019 and 2020 pages.
    assert m.publication_date == date(2023, 3, 8)

    assert {o["period_kind"] for o in res.observations} == {"cumulative_jan_feb"}
    assert _by(res.observations, "cumulative_jan_feb") == {
        "total": 8957.2, "export": 5063.0, "import": 3894.2, "balance": 1168.9,
    }
    rows = {o["flow"]: o["source_row"] for o in res.observations}
    assert rows["export"]["published_cumulative_yoy_pct"] == -6.8
    assert rows["import"]["published_cumulative_yoy_pct"] == -10.2
    assert rows["balance"]["published_cumulative_yoy_pct"] is None
    assert rows["export"]["header"] == ["Item | 1-to-2 | Year-on-Year %"]
    assert {r["trailing_empty_cells_dropped"] for r in rows.values()} == {1}
    assert parse.section1_floor_check(res.observations, m) is None
    assert parse.release_floor_check(res.observations, m) is None


def test_pages_without_spacer_cells_keep_the_source_row_they_had():
    """The spacer count is recorded only where a cell was dropped, so a
    re-parse of any other stored page yields the same source_row as before
    (and the replay stays a no-op for rows already held)."""
    for name in (NOV2026, JUN2019, JANFEB2020):
        for o in _parse(name).observations:
            assert "trailing_empty_cells_dropped" not in o["source_row"]


def test_an_empty_value_cell_is_not_mistaken_for_a_spacer():
    """Only cells BEYOND the expected width are dropped. Blank the value of
    the 'Total Import' row on the 2023 page: the row keeps its three real
    cells, the import value reads as absent rather than shifting the rate
    into its place, and the arithmetic floor check refuses the page."""
    html = _bytes(JANFEB2023).decode("utf-8")
    assert html.count(">3,894.2&nbsp;<") == 1
    html = html.replace(">3,894.2&nbsp;<", ">&nbsp;<")
    res = parse.parse_html(html.encode("utf-8"), URLS[JANFEB2023])
    values = _by(res.observations, "cumulative_jan_feb")
    assert "import" not in values
    assert values["export"] == 5063.0
    reason = parse.section1_floor_check(res.observations, res.metadata)
    assert reason is not None and "import" in reason


def test_a_wider_row_whose_extra_cell_has_text_is_still_refused():
    html = _bytes(JANFEB2023).decode("utf-8")
    spacer = '''<td style="border:none;" width="0" height="19">
				<br />
			</td>'''
    assert html.count(spacer) == 4
    html = html.replace(spacer, '''<td style="border:none;" width="0" height="19">
				7.7
			</td>''', 1)
    res = parse.parse_html(html.encode("utf-8"), URLS[JANFEB2023])
    assert res.observations == []


def test_table_printed_twice_is_read_once():
    """The January-February 2020 page carries the same table twice. Reading
    both would double every row; the parser reads the first and records that
    a second, equal copy was present."""
    res = _parse(JANFEB2020)
    assert len(res.observations) == 4
    row = res.observations[0]["source_row"]
    assert row["table_index"] == 0
    assert row["tables_with_totals"] == 2


# --- pages the parser must refuse -------------------------------------------

def _soup_meta(html: str, url: str = "http://english.customs.gov.cn/Statics/synthetic.html"):
    soup = BeautifulSoup(html, "lxml")
    return soup, parse.extract_metadata(soup, url)


def test_two_tables_that_disagree_yield_nothing():
    html = _bytes(JANFEB2020).decode("utf-8")
    first = html.index("20,405.8")
    second = html.index("20,405.8", first + 1)
    html = html[:second] + "20,405.9" + html[second + len("20,405.8"):]
    res = parse.parse_html(html.encode("utf-8"), URLS[JANFEB2020])
    assert res.observations == []


def test_misordered_rate_headers_yield_nothing():
    """The three printed rates are adjacent bare numbers. If the headers do not
    read month-on-month, year-on-year, year-on-year in that order, the parser
    cannot say which rate is which and must not guess."""
    html = _bytes(NOV2026).decode("utf-8")
    first = html.index("Month-on-Month")
    html = html[:first] + "Year-on-Year" + html[first + len("Month-on-Month"):]
    res = parse.parse_html(html.encode("utf-8"), URLS[NOV2026])
    assert res.observations == []


def test_page_without_a_unit_row_yields_nothing():
    """Sections 4-6 assume their canonical unit when a page prints none.
    Section 1 does not: the dollar scale differs between tables, so a scale
    the page does not state is not supplied for it."""
    html = _bytes(NOV2026).decode("utf-8").replace("Unit: USD 100 Million", "")
    soup, meta = _soup_meta(html)
    assert meta.unit is None and meta.unit_printed is None
    assert parse._parse_section_1_totals(soup, meta) == []


def test_unit_spacing_variant_is_the_same_unit():
    html = _bytes(NOV2026).decode("utf-8").replace(
        "Unit: USD 100 Million", "Unit: USD100 Million")
    res = parse.parse_html(html.encode("utf-8"), URLS[NOV2026])
    assert res.metadata.unit == "USD 100 Million"       # canonical spacing
    assert res.metadata.unit_printed == "USD100 Million"  # as the page prints it
    assert len(res.observations) == 8
    assert res.observations[0]["source_row"]["unit_printed"] == "USD100 Million"


@pytest.mark.parametrize("bad_unit", ["CNY 100 Million", "USD1 Million"])
def test_unit_row_of_another_currency_or_scale_is_refused(bad_unit):
    """The release-184 shape on the headline table: a dollar-titled page whose
    Unit row names another currency, or the by-country table's scale."""
    html = _bytes(NOV2026).decode("utf-8").replace(
        "Unit: USD 100 Million", f"Unit: {bad_unit}")
    with pytest.raises(parse.CurrencyUnitMismatch) as ei:
        parse.parse_html(html.encode("utf-8"), URLS[NOV2026])
    assert (ei.value.section, ei.value.period, ei.value.currency) == (
        1, date(2026, 11, 1), "USD")


def test_row_of_unexpected_width_yields_nothing():
    # Drop the last cell of the 'Total Import' row: 5 cells where 6 are expected.
    html = _bytes(NOV2026).decode("utf-8")
    cell = '''<td align="right" class="style12">
				<span>30.2</span>
			</td>
		</tr>
		<tr>
			<td class="style14" bgcolor="#C0C0C0">'''
    assert html.count(cell) == 1
    html = html.replace(cell, '''</tr>
		<tr>
			<td class="style14" bgcolor="#C0C0C0">''')
    res = parse.parse_html(html.encode("utf-8"), URLS[NOV2026])
    assert res.observations == []


def test_the_zero_prefixed_totals_table_is_not_section_1():
    """GACC also publishes a differently shaped table numbered (0), with one
    row per period and the flows as columns (seen for January-February 2020,
    'Unit: USD100 Million'). Its title carries the same description, so the
    section number is what keeps it away from this parser."""
    html = """
    <html><body>
      <div class="atcl-ttl">(0) China's Total Export &amp; Import Values, January-February 2020 (in USD)</div>
      <div class="atcl-cnt"><table>
        <tr><td>Unit: USD100 Million</td></tr>
        <tr><td>Month/Year</td><td>Export&amp;Import</td><td>Export</td><td>Import</td><td>Trade Balance</td></tr>
        <tr><td>1-2/2020</td><td>5,919.9</td><td>2,924.5</td><td>2,995.4</td><td>-70.9</td></tr>
      </table></div>
    </body></html>
    """
    soup, meta = _soup_meta(html)
    assert meta.section_number == 0
    with pytest.raises(NotImplementedError):
        parse.parse_html(html.encode("utf-8"), "http://english.customs.gov.cn/Statics/zero.html")


def test_other_untitled_pages_falling_to_section_1_stay_unparseable():
    """Section 1 is the catch-all for titles with no '(N)' prefix whose
    description names no other section. Only the headline-totals description
    is read as this table."""
    html = """
    <html><body>
      <div class="atcl-ttl">China's Exports of High-tech Products, March 2018 (in CNY)</div>
      <div class="atcl-cnt"><table>
        <tr><td>Unit: CNY 100 Million</td></tr>
        <tr><td>Total Export</td><td>1.0</td><td>2.0</td><td>3.0</td><td>4.0</td><td>5.0</td></tr>
      </table></div>
    </body></html>
    """
    soup, meta = _soup_meta(html)
    assert meta.section_number == 1
    with pytest.raises(parse.UnparseableReleasePage):
        parse.parse_html(html.encode("utf-8"), "http://english.customs.gov.cn/Statics/other.html")


@pytest.mark.parametrize("description,expected", [
    ("China's Total Export & Import Values", True),
    ("China’s Total Export & Import Values", True),
    ("China's Total Export and Import Values", True),
    ("China's Total Export & Import Values by Country/Region", False),
    ("China's Total Export & Import Values by Trade Mode", False),
    ("China's Major Exports by Quantity and Value", False),
    (None, False),
])
def test_headline_totals_description(description, expected):
    assert parse.is_section1_totals_description(description) is expected


# --- the arithmetic floor -----------------------------------------------------

def test_floor_rejects_a_missing_row():
    res = _parse(NOV2026)
    thin = [o for o in res.observations if o["flow"] != "balance"]
    reason = parse.section1_floor_check(thin, res.metadata)
    assert reason and "balance" in reason


def test_floor_rejects_rows_that_do_not_add_up():
    res = _parse(NOV2026)
    obs = [dict(o) for o in res.observations]
    for o in obs:
        if o["flow"] == "export" and o["period_kind"] == "monthly":
            o["value"] = 4927.3  # two digits transposed
    reason = parse.section1_floor_check(obs, res.metadata)
    assert reason and "do not equal the total" in reason


def test_floor_rejects_swapped_month_and_cumulative_columns():
    res = _parse(NOV2026)
    obs = [dict(o) for o in res.observations]
    for o in obs:
        o["period_kind"] = "ytd" if o["period_kind"] == "monthly" else "monthly"
    reason = parse.section1_floor_check(obs, res.metadata)
    assert reason and "smaller than the month" in reason


def test_floor_rejects_the_wrong_period_kinds_for_the_release_shape():
    res = _parse(JANFEB2020)
    regular = dataclasses.replace(res.metadata, is_jan_feb_combined=False)
    reason = parse.section1_floor_check(res.observations, regular)
    assert reason and "period kinds" in reason


def test_floor_allows_rounding_in_the_identities():
    # November 2026 as printed: 4,297.3 + 3,121.9 = 7,419.2 against 7,419.1.
    res = _parse(NOV2026)
    m = _by(res.observations, "monthly")
    assert round(m["export"] + m["import"] - m["total"], 1) == 0.1
    assert parse.section1_floor_check(res.observations, res.metadata) is None


def test_floor_is_scoped_to_section_1():
    res = _parse(NOV2026)
    other = dataclasses.replace(res.metadata, section_number=4)
    assert parse.section1_floor_check([], other) is None


# --- section 4 now keeps GACC's printed cumulative rates ----------------------

def test_section4_keeps_printed_ytd_rates_in_source_row():
    name = "release_section4_by_country_mar2026_cny.html"
    res = parse.parse_html(
        _bytes(name),
        "http://english.customs.gov.cn/Statics/2e61c8a1-17b2-4074-b909-c039ccf8c8fb.html",
    )
    total = next(o["source_row"] for o in res.observations
                 if o["partner_country"] == "Total")
    assert (total["published_ytd_yoy_total_pct"],
            total["published_ytd_yoy_export_pct"],
            total["published_ytd_yoy_import_pct"]) == (15.0, 11.9, 19.6)
    # Unchanged: six value observations per partner row, no rate observations.
    assert len(res.observations) == 30 * 6


def test_section4_combined_release_keeps_printed_cumulative_rates():
    name = "release_section4_by_country_janfeb2025_cny.html"
    res = parse.parse_html(_bytes(name), f"file://{name}", expected_currency="CNY")
    total = next(o["source_row"] for o in res.observations
                 if o["partner_country"] == "Total")
    for key in ("published_cumulative_yoy_total_pct",
                "published_cumulative_yoy_export_pct",
                "published_cumulative_yoy_import_pct"):
        assert isinstance(total[key], float), key


# --- persistence: the section-aware unit rule ---------------------------------

def _meta(section: int, currency: str, unit: str | None) -> parse.ReleaseMetadata:
    return parse.ReleaseMetadata(
        section_number=section, description="China's Total Export & Import Values",
        period=date(2026, 11, 1), currency=currency, publication_date=date(2026, 12, 9),
        unit=unit, excel_url=None,
        source_url=f"http://english.customs.gov.cn/Statics/unit-{section}-{currency}.html",
        title="t",
    )


def test_section1_pairs_are_accepted(clean_db, test_db_url):
    assert db.find_or_create_gacc_release(
        _meta(1, "USD", "USD 100 Million"), release_kind="preliminary") > 0
    assert db.find_or_create_gacc_release(
        _meta(1, "CNY", "CNY 100 Million"), release_kind="preliminary") > 0


def test_section1_with_the_by_country_dollar_scale_is_rejected(clean_db, test_db_url):
    with pytest.raises(ValueError, match="must pair with unit='USD 100 Million'"):
        db.find_or_create_gacc_release(
            _meta(1, "USD", "USD1 Million"), release_kind="preliminary")


def test_section4_with_the_headline_dollar_scale_is_rejected(clean_db, test_db_url):
    with pytest.raises(ValueError, match="must pair with unit='USD1 Million'"):
        db.find_or_create_gacc_release(
            _meta(4, "USD", "USD 100 Million"), release_kind="preliminary")


@pytest.mark.parametrize("section,unit,ok", [
    (1, "USD 100 Million", True),
    (1, "USD1 Million", False),
    (4, "USD1 Million", True),
    (4, "USD 100 Million", False),
    (5, "USD 100 Million", False),
])
def test_check_constraint_is_section_aware(clean_db, test_db_url, section, unit, ok):
    """The database refuses the wrong pair even if db.py's guard is bypassed
    (hand-written SQL, a future code path)."""
    sql = ("INSERT INTO releases (source, section_number, currency, period, "
           "release_kind, source_url, unit) "
           "VALUES ('gacc', %s, 'USD', '2026-11-01', 'preliminary', 'http://x', %s)")
    conn = psycopg2.connect(test_db_url)
    try:
        with conn.cursor() as cur:
            if ok:
                cur.execute(sql, (section, unit))
            else:
                with pytest.raises(psycopg2.errors.CheckViolation):
                    cur.execute(sql, (section, unit))
    finally:
        conn.rollback()
        conn.close()


# --- persistence: live walker and snapshot replay ------------------------------

def _fetch_result(url: str, content: bytes) -> api_client.FetchResult:
    return api_client.FetchResult(
        url=url, status_code=200, content_type="text/html",
        content=content, sha256=hashlib.sha256(content).hexdigest(),
    )


def _stored(cur) -> list[tuple]:
    cur.execute(
        """SELECT r.section_number, r.currency, r.period, r.release_kind, r.unit,
                  o.period_kind, o.flow, o.value_amount::float, o.version_seen,
                  o.partner_country
             FROM observations o JOIN releases r ON r.id = o.release_id
            ORDER BY r.period, o.period_kind, o.flow, o.version_seen"""
    )
    return cur.fetchall()


def test_live_scrape_persists_the_headline_table(clean_db, test_db_url, monkeypatch):
    url = URLS[NOV2026]
    monkeypatch.setattr(
        api_client, "fetch", lambda u, *a, **k: _fetch_result(u, _bytes(NOV2026)))
    scrape.scrape_release(url)

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        rows = _stored(cur)
        cur.execute("SELECT status FROM scrape_runs ORDER BY id DESC LIMIT 1")
        assert cur.fetchone()[0] == "success"
        cur.execute("SELECT publication_date, excel_url FROM releases")
        pub, excel = cur.fetchone()
    assert len(rows) == 8
    assert {r[:5] for r in rows} == {
        (1, "USD", date(2026, 11, 1), "preliminary", "USD 100 Million")}
    assert all(r[9] is None for r in rows)  # no partner
    assert {(r[5], r[6]): r[7] for r in rows}[("monthly", "export")] == 4297.3
    assert pub == date(2026, 12, 9) and excel.endswith(".xls")


def test_live_scrape_of_an_unreadable_headline_table_is_failed_not_silent(
    clean_db, test_db_url, monkeypatch,
):
    """A headline-totals page whose table the parser cannot vouch for must be
    surfaced ('failed', retried and alerted), with no release row."""
    html = _bytes(NOV2026).decode("utf-8")
    first = html.index("Month-on-Month")
    html = html[:first] + "Year-on-Year" + html[first + len("Month-on-Month"):]
    monkeypatch.setattr(
        api_client, "fetch", lambda u, *a, **k: _fetch_result(u, html.encode("utf-8")))
    scrape.scrape_release(URLS[NOV2026])

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT status FROM scrape_runs ORDER BY id DESC LIMIT 1")
        assert cur.fetchone()[0] == "failed"
        cur.execute("SELECT count(*) FROM releases")
        assert cur.fetchone()[0] == 0


def _seed_no_parser(url: str, content: bytes) -> None:
    """A page as the walker left it before the parser existed: fetched,
    snapshotted, retired 'no_parser'."""
    run_id = db.start_run(url)
    db.save_snapshot(run_id, _fetch_result(url, content))
    db.finish_run(run_id, status="no_parser", error_message="no parser for section 1")


def test_replay_dry_run_reports_and_writes_nothing(clean_db, test_db_url):
    for name in (NOV2026, JUN2019, JANFEB2020):
        _seed_no_parser(URLS[name], _bytes(name))

    outcomes: list[dict] = []
    counts = scrape.replay_gacc_snapshots(dry_run=True, outcomes=outcomes)

    assert counts["urls_considered"] == 3
    assert counts["persisted"] == 3  # would persist
    assert {o["outcome"] for o in outcomes} == {"would_persist"}
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM releases")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT count(*) FROM observations")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT count(*) FROM scrape_runs WHERE status = 'success'")
        assert cur.fetchone()[0] == 0

    inventory = scrape.format_replay_inventory(outcomes)
    assert "section 1 USD: 2 page(s), 2 month(s), 2019-06 to 2026-11" in inventory
    assert "section 1 CNY: 1 page(s), 1 month(s), 2020-02 to 2020-02, 1 combined Jan-Feb" in inventory
    # Every month between the two dollar pages is absent from this seed.
    assert "2019-07" in inventory and "2026-10" in inventory


def test_replay_persists_once_and_is_idempotent(clean_db, test_db_url):
    for name in (NOV2026, JANFEB2020):
        _seed_no_parser(URLS[name], _bytes(name))

    first = scrape.replay_gacc_snapshots()
    assert first["persisted"] == 2
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        rows = _stored(cur)
        cur.execute(
            "SELECT count(*) FROM scrape_runs WHERE status = 'success' "
            "AND http_status IS NULL")
        assert cur.fetchone()[0] == 2  # replays are marked by a NULL http_status
    assert len(rows) == 8 + 4
    kinds = {(r[1], r[3]) for r in rows}
    assert kinds == {("USD", "preliminary"), ("CNY", "preliminary_jan_feb")}

    second = scrape.replay_gacc_snapshots()
    assert second["urls_considered"] == 0 and second["persisted"] == 0
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        assert len(_stored(cur)) == 8 + 4


def test_replay_applies_two_pages_for_one_release_in_publication_order(
    clean_db, test_db_url,
):
    """GACC sometimes posts a second page for a release. The later-published
    page must be applied last, so the highest version_seen is the newest
    figure. Here the later page has the URL that sorts FIRST, which is the
    order the replay used before 2026-12-16."""
    earlier = _bytes(NOV2026)
    later = (
        earlier.decode("utf-8")
        .replace("2026/12/09", "2026/12/18")
        .replace("4,297.3", "4,297.4")     # exports revised up by 0.1
        .replace("1,175.4", "1,175.5")     # so the balance moves with it
        .encode("utf-8")
    )
    url_later = "http://english.customs.gov.cn/Statics/00000000-later.html"
    url_earlier = "http://english.customs.gov.cn/Statics/ffffffff-earlier.html"
    _seed_no_parser(url_later, later)
    _seed_no_parser(url_earlier, earlier)

    outcomes: list[dict] = []
    counts = scrape.replay_gacc_snapshots(outcomes=outcomes)
    assert counts["persisted"] == 2
    assert [o["url"] for o in outcomes] == [url_earlier, url_later]
    assert "2 figure(s) differ" in outcomes[1]["detail"]

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT o.version_seen, o.value_amount::float
                 FROM observations o
                WHERE o.flow = 'export' AND o.period_kind = 'monthly'
             ORDER BY o.version_seen""")
        assert cur.fetchall() == [(1, 4297.3), (2, 4297.4)]
        cur.execute("SELECT count(*), max(publication_date) FROM releases")
        assert cur.fetchone() == (1, date(2026, 12, 18))
    assert "pages needing a look" in scrape.format_replay_inventory(outcomes)


def test_replay_does_not_persist_a_floor_failure(clean_db, test_db_url):
    broken = _bytes(NOV2026).decode("utf-8").replace("3,121.9", "3,211.9").encode("utf-8")
    _seed_no_parser(URLS[NOV2026], broken)

    outcomes: list[dict] = []
    counts = scrape.replay_gacc_snapshots(outcomes=outcomes)
    assert counts["floor_failed"] == 1 and counts["persisted"] == 0
    assert outcomes[0]["outcome"] == "floor_failed"
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM releases")
        assert cur.fetchone()[0] == 0
        # The terminal state is left alone: no new run of any status.
        cur.execute("SELECT array_agg(status) FROM scrape_runs")
        assert cur.fetchone()[0] == ["no_parser"]


# ---------------------------------------------------------------------------
# A database where migrations/2026-12-16-gacc-section1-unit-pair.sql has not
# been applied yet. Production is in that state between the merge and the
# migration, so what the new code does there is tested, not assumed.
# ---------------------------------------------------------------------------

_UNIT_CONSTRAINT_BEFORE_THE_MIGRATION = (
    "CHECK (source <> 'gacc' OR unit IS NULL "
    "OR (currency = 'CNY' AND unit = 'CNY 100 Million') "
    "OR (currency = 'USD' AND unit = 'USD1 Million'))"
)


def _unit_constraint(cur) -> str:
    cur.execute(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conname = 'releases_gacc_unit_consistent'")
    return cur.fetchone()[0]


def _rule(definition: str) -> str:
    """The constraint's rule without a trailing NOT VALID. Another test
    (test_anomalies, the unrecognised-unit case) leaves the constraint marked
    NOT VALID, which changes what is checked for rows already stored and not
    the rule itself."""
    return definition.removesuffix(" NOT VALID")


def _apply_the_unit_migration(test_db_url) -> None:
    """Run the migration file itself, as psql would."""
    sql = (Path(db.__file__).parent / db.GACC_SECTION1_UNIT_MIGRATION).read_text()
    conn = psycopg2.connect(test_db_url)
    conn.autocommit = True  # the file carries its own BEGIN and COMMIT
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
    finally:
        conn.close()


@pytest.fixture
def before_the_unit_migration(clean_db, test_db_url):
    """The releases table with the unit constraint as main had it before
    2026-12-16. The current definition is read from the catalogue first and
    put back afterwards whatever the test did, so no later test sees the old
    rule."""
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        current = _unit_constraint(cur)
        cur.execute("ALTER TABLE releases DROP CONSTRAINT releases_gacc_unit_consistent")
        cur.execute("ALTER TABLE releases ADD CONSTRAINT releases_gacc_unit_consistent "
                    + _UNIT_CONSTRAINT_BEFORE_THE_MIGRATION)
    try:
        yield
    finally:
        with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
            cur.execute("ALTER TABLE releases DROP CONSTRAINT releases_gacc_unit_consistent")
            cur.execute(
                f"ALTER TABLE releases ADD CONSTRAINT releases_gacc_unit_consistent {current}")


def test_the_schema_accepts_the_headline_tables_dollar_unit(clean_db):
    assert db.gacc_section1_usd_unit_accepted()
    assert scrape._gacc_headline_unit_warning() is None


def test_the_run_report_names_the_migration_while_it_is_missing(before_the_unit_migration):
    line = scrape._gacc_headline_unit_warning()
    assert line.startswith("WARNING: ") and db.GACC_SECTION1_UNIT_MIGRATION in line


def test_replay_holds_dollar_headline_pages_until_the_migration_is_applied(
    before_the_unit_migration, test_db_url,
):
    """Run before the migration, the replay must not try the dollar pages:
    each would fail at insert and leave a 'failed' run behind (about ninety of
    them in production). It stores the yuan pages, says which pages it held
    and which file to apply, and picks the held pages up afterwards."""
    assert not db.gacc_section1_usd_unit_accepted()
    for name in (NOV2026, JUN2019, JANFEB2020):
        _seed_no_parser(URLS[name], _bytes(name))

    # The dry run shows the hold before anything is written.
    outcomes: list[dict] = []
    dry = scrape.replay_gacc_snapshots(dry_run=True, outcomes=outcomes)
    assert dry["needs_migration"] == 2 and dry["persisted"] == 1 and dry["errored"] == 0
    inventory = scrape.format_replay_inventory(outcomes)
    assert ("NOT STORED: 2 headline totals page(s) in dollars (2019-06 to 2026-11)"
            in inventory)
    assert db.GACC_SECTION1_UNIT_MIGRATION in inventory
    assert "section 1 CNY: 1 page(s)" in inventory and "section 1 USD" not in inventory
    assert "pages needing a look" not in inventory  # the hold is said once, above

    outcomes = []
    real = scrape.replay_gacc_snapshots(outcomes=outcomes)
    assert real["needs_migration"] == 2 and real["persisted"] == 1 and real["errored"] == 0
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT currency, count(*) FROM releases GROUP BY 1")
        assert cur.fetchall() == [("CNY", 1)]
        cur.execute("SELECT count(*) FROM scrape_runs WHERE status = 'failed'")
        assert cur.fetchone()[0] == 0
    # The held pages keep their terminal state, so the walker goes on skipping
    # them and the replay still sees them.
    for name in (NOV2026, JUN2019):
        assert db.gacc_release_url_already_processed(URLS[name]) == "no_parser"

    _apply_the_unit_migration(test_db_url)
    assert db.gacc_section1_usd_unit_accepted()
    after = scrape.replay_gacc_snapshots()
    assert after["urls_considered"] == 2 and after["persisted"] == 2
    assert after["needs_migration"] == 0
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT currency, unit, count(*) FROM releases GROUP BY 1, 2 ORDER BY 1")
        assert cur.fetchall() == [
            ("CNY", "CNY 100 Million", 1), ("USD", "USD 100 Million", 2)]


def test_a_live_dollar_headline_page_before_the_migration_names_the_migration(
    before_the_unit_migration, test_db_url, monkeypatch,
):
    """On a live walk the page is fetched and its bytes kept; the insert is
    refused by the old constraint. The run is 'failed' (so it is retried and
    reported as held back) and its message says which migration to apply.
    Nothing is stored for the release. Once the migration is applied the next
    walk stores it."""
    url = URLS[NOV2026]
    monkeypatch.setattr(
        api_client, "fetch", lambda u, *a, **k: _fetch_result(u, _bytes(NOV2026)))

    scrape.scrape_release(url)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT status, error_message FROM scrape_runs ORDER BY id DESC LIMIT 1")
        status, message = cur.fetchone()
        assert status == "failed"
        assert db.GACC_SECTION1_UNIT_MIGRATION in message
        assert "2026-11" in message and "Nothing was stored" in message
        assert "violates check constraint" not in message
        cur.execute("SELECT (SELECT count(*) FROM releases), (SELECT count(*) FROM observations)")
        assert cur.fetchone() == (0, 0)
        cur.execute("SELECT count(*) FROM source_snapshots")
        assert cur.fetchone()[0] == 1  # the fetched bytes are kept all the same
    assert db.gacc_release_url_already_processed(url) is None  # so it is retried

    _apply_the_unit_migration(test_db_url)
    scrape.scrape_release(url)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT status FROM scrape_runs ORDER BY id DESC LIMIT 1")
        assert cur.fetchone()[0] == "success"
        rows = _stored(cur)
    assert len(rows) == 8 and {r[4] for r in rows} == {"USD 100 Million"}


def test_a_yuan_headline_page_is_stored_before_the_migration(
    before_the_unit_migration, test_db_url, monkeypatch,
):
    monkeypatch.setattr(
        api_client, "fetch", lambda u, *a, **k: _fetch_result(u, _bytes(JANFEB2020)))
    scrape.scrape_release(URLS[JANFEB2020])
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT status FROM scrape_runs ORDER BY id DESC LIMIT 1")
        assert cur.fetchone()[0] == "success"
        cur.execute("SELECT currency, unit FROM releases")
        assert cur.fetchall() == [("CNY", "CNY 100 Million")]


def test_the_unit_migration_leaves_the_schemas_own_constraint(clean_db, test_db_url):
    """schema.sql is what CI loads and the migration is what a live database
    gets. Applied to a database that already has the schema's rule, the
    migration must leave the same rule (it is idempotent)."""
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        before = _rule(_unit_constraint(cur))
    _apply_the_unit_migration(test_db_url)
    _apply_the_unit_migration(test_db_url)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        assert _rule(_unit_constraint(cur)) == before
        assert "USD 100 Million" in before and "USD1 Million" in before
