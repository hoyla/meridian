"""The comparative-facts loaders and analyser against a live Postgres.

Seeds GACC partner tables (section 4) and headline tables (section 1) in
dollars and yuan, Eurostat 000TOTAL rows and HMRC CN8 rows, then checks what
the analyser stores. The November 2026 world figures are GACC's real ones
(exports 4,297.3 and imports 3,121.9 in USD 100 million; printed rates 30.2%
and 41.8%); everything else is synthetic and shaped for the rule under test.
"""

from __future__ import annotations

import json
from datetime import date

import psycopg2
import psycopg2.extras
import pytest

import comparative_facts as cf
from comparative_facts import month_add

FX_SOURCE = "test-comparative-facts"
START = date(2019, 1, 1)
END = date(2026, 11, 1)


# ---------------------------------------------------------------------------
# Seeding helpers
# ---------------------------------------------------------------------------


class Seeder:
    def __init__(self, conn):
        self.conn = conn
        self.cur = conn.cursor()
        self.cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES ('test://seed', 'success') RETURNING id")
        self.run_id = self.cur.fetchone()[0]
        self._releases: dict = {}

    def release(self, source, period, *, section=None, currency=None,
                kind="preliminary", unit=None) -> int:
        key = (source, period, section, currency, kind)
        if key not in self._releases:
            self.cur.execute(
                """INSERT INTO releases (source, section_number, currency, period,
                                         release_kind, source_url, unit)
                   VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id""",
                (source, section, currency, period,
                 kind if source == "gacc" else None,
                 f"test://{source}/{section}/{currency}/{period}/{kind}", unit),
            )
            self._releases[key] = self.cur.fetchone()[0]
        return self._releases[key]

    def obs(self, release_id, *, period_kind, flow, value, partner=None,
            reporter=None, hs_code=None, currency=None, source_row=None) -> int:
        self.cur.execute(
            """INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                         reporter_country, partner_country, hs_code,
                                         value_amount, value_currency, source_row)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
            (release_id, self.run_id, period_kind, flow, reporter, partner, hs_code,
             value, currency, json.dumps(source_row or {})),
        )
        return self.cur.fetchone()[0]

    # -- GACC ---------------------------------------------------------------

    def gacc_partner(self, label, period, exports, imports, *, currency="USD",
                     ytd=None, combined=False, source_row=None):
        """One partner row of section 4. `exports`/`imports` in currency
        units; stored in the table's own unit (USD1 Million / CNY 100 Million)."""
        unit, scale = (("USD1 Million", 1e6) if currency == "USD"
                       else ("CNY 100 Million", 1e8))
        kind = "preliminary_jan_feb" if combined else "preliminary"
        rid = self.release("gacc", period, section=4, currency=currency, kind=kind, unit=unit)
        ids = {}
        for flow, value in (("export", exports), ("import", imports)):
            if value is None:
                continue
            ids[flow] = self.obs(
                rid, period_kind="cumulative_jan_feb" if combined else "monthly",
                flow=flow, value=value / scale, partner=label, currency=currency,
                source_row=source_row)
        if ytd is not None and not combined:
            for flow, value in zip(("export", "import"), ytd):
                ids[f"ytd_{flow}"] = self.obs(
                    rid, period_kind="ytd", flow=flow, value=value / scale,
                    partner=label, currency=currency, source_row=source_row)
        return ids

    def gacc_headline(self, period, flow, month, *, currency="USD", ytd=None,
                      mom=None, yoy=None, ytd_yoy=None):
        """One row of section 1 (headline totals), in 100 million units."""
        unit = "USD 100 Million" if currency == "USD" else "CNY 100 Million"
        rid = self.release("gacc", period, section=1, currency=currency, unit=unit)
        row = {"monthly_value": month / 1e8, "ytd_value": None if ytd is None else ytd / 1e8,
               "published_mom_pct": mom, "published_yoy_pct": yoy,
               "published_ytd_yoy_pct": ytd_yoy}
        out = {"monthly": self.obs(rid, period_kind="monthly", flow=flow,
                                   value=round(month / 1e8, 1), currency=currency,
                                   source_row=row)}
        if ytd is not None:
            out["ytd"] = self.obs(rid, period_kind="ytd", flow=flow,
                                  value=round(ytd / 1e8, 1), currency=currency,
                                  source_row=row)
        return out

    # -- Eurostat / HMRC ----------------------------------------------------

    def eurostat(self, period, flow, reporter, partner, value_eur):
        rid = self.release("eurostat", period)
        return self.obs(rid, period_kind="monthly", flow=flow, value=value_eur,
                        reporter=reporter, partner=partner, hs_code="000TOTAL",
                        currency="EUR")

    def hmrc(self, period, flow, partner, hs_code, value_gbp, rate=1.15):
        rid = self.release("hmrc", period)
        return self.obs(rid, period_kind="monthly", flow=flow, value=value_gbp * rate,
                        reporter="GB", partner=partner, hs_code=hs_code, currency="EUR",
                        source_row={"_value_gbp_total": value_gbp, "_source": "hmrc_ots"})

    def fx(self, currency, period, rate):
        self.cur.execute(
            """INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source)
               VALUES (%s, 'EUR', %s, %s, %s)
               ON CONFLICT (currency_from, currency_to, rate_date, rate_source)
               DO UPDATE SET rate = EXCLUDED.rate""",
            (currency, period, rate, FX_SOURCE))

    def commit(self):
        self.conn.commit()


@pytest.fixture
def seed(clean_db, test_db_url):
    conn = psycopg2.connect(test_db_url)
    with conn.cursor() as cur:
        cur.execute("DELETE FROM fx_rates WHERE rate_source = %s", (FX_SOURCE,))
    conn.commit()
    s = Seeder(conn)
    yield s
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute("DELETE FROM fx_rates WHERE rate_source = %s", (FX_SOURCE,))
    conn.commit()
    conn.close()


def _months(start=START, end=END):
    m = start
    while m <= end:
        yield m
        m = month_add(m, 1)


def _seed_world(s: Seeder, *, currencies=("USD", "CNY"), headline=True):
    """World totals for January 2019 to November 2026. Exports rise by $1bn a
    month from $200bn; November 2026 is GACC's real figure. 2020 to 2025
    publish January and February as one figure; 2026 publishes February
    alone with a cumulative, so January 2026 is derivable."""
    cny_per_usd = 7.0
    for ccy in currencies:
        k = 1.0 if ccy == "USD" else cny_per_usd
        ytd_e = ytd_i = 0.0
        for n, m in enumerate(_months()):
            if m.month == 1:
                ytd_e = ytd_i = 0.0
            exp = (200e9 + n * 1e9) * k
            imp = (150e9 + n * 0.5e9) * k
            if m == date(2026, 11, 1):
                exp, imp = 429.73e9 * k, 312.19e9 * k
            ytd_e += exp
            ytd_i += imp
            combined_year = 2020 <= m.year <= 2025
            if m.month == 1 and (combined_year or m.year == 2026):
                continue                       # no January release in these years
            if m.month == 2 and combined_year:
                s.gacc_partner("Total", m, ytd_e, ytd_i, currency=ccy, combined=True)
                continue
            s.gacc_partner("Total", m, exp, imp, currency=ccy, ytd=(ytd_e, ytd_i))
            if headline and ccy == "USD" and m >= date(2026, 9, 1):
                yoy_e = {date(2026, 10, 1): 35.2, date(2026, 11, 1): 30.2}.get(m, 8.0)
                yoy_i = {date(2026, 11, 1): 41.8}.get(m, 6.0)
                s.gacc_headline(m, "export", exp, ytd=ytd_e, mom=4.2, yoy=yoy_e, ytd_yoy=23.4)
                s.gacc_headline(m, "import", imp, ytd=ytd_i, mom=1.6, yoy=yoy_i, ytd_yoy=30.2)
                s.gacc_headline(m, "balance", exp - imp, ytd=ytd_e - ytd_i)
        for m in _months():
            if ccy == "USD":
                s.fx("USD", m, 0.90)
            else:
                s.fx("CNY", m, 0.125)
    s.commit()


def _live(conn, key=None, anchor=None):
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        sql = ("SELECT * FROM findings WHERE subkind = 'comparative_facts' "
               "AND superseded_at IS NULL")
        args: list = []
        if key:
            sql += " AND detail->'series'->>'key' = %s"
            args.append(key)
        if anchor:
            sql += " AND detail->'windows'->>'anchor_period' = %s"
            args.append(anchor.isoformat())
        cur.execute(sql + " ORDER BY id", args)
        return [dict(r) for r in cur.fetchall()]


# ---------------------------------------------------------------------------
# GACC world line
# ---------------------------------------------------------------------------


def test_world_line_leads_with_dollars_and_keeps_printed_and_computed_rates(seed):
    _seed_world(seed)
    counts = cf.detect_comparative_facts(anchors=1, families=("gacc",))
    assert counts["inserted_new"] == 3            # exports, imports, balance
    (f,) = _live(seed.conn, "gacc:agg:world:export", END)
    d = f["detail"]
    assert d["primary_basis"] == "USD" and d["series"]["currencies"] == ["CNY", "USD"]
    usd = d["bases"]["USD"]
    assert usd["level"]["value"] == pytest.approx(429.73e9)
    assert usd["level"]["text"] == "$429.7bn"
    yoy = usd["changes"]["yoy"]
    assert yoy["printed_pct"] == pytest.approx(0.302)      # GACC's printed rate
    assert yoy["pct"] == pytest.approx(429.73 / 282.0 - 1)  # computed from stored figures
    # Rates are compared on one basis: the headline table is held for three
    # months only, so comparisons fall back to computed rates.
    assert usd["rate_basis"] == "computed"
    assert usd["changes"]["yoy_previous"]["printed_pct"] == pytest.approx(0.352)
    assert usd["changes"]["mom"]["printed_pct"] == pytest.approx(0.042)
    assert usd["changes"]["cumulative"]["how"] == "published_cumulative"
    assert usd["changes"]["cumulative"]["printed_pct"] == pytest.approx(0.234)
    assert f["title"].startswith(
        "China's exports, November 2026: $429.7bn, up 30.2% on a year earlier (printed rate)")
    # The two GACC tables agree within rounding, and the check is on the finding.
    chk = d["printed_check"]["USD"]["monthly"]
    assert chk["agree"] is True
    assert chk["headline_table_value"] == pytest.approx(429.73e9)   # printed as 4,297.3
    assert chk["partner_table_value"] == pytest.approx(429.73e9)    # printed as 429,730
    assert d["promotion"]["fixed_place"] == "world"
    assert d["vintage"]["first_print"] is True and "first_print" in d["caveat_codes"]
    assert d["method"] == cf.METHOD


def test_world_balance_is_exports_minus_imports_with_gaccs_printed_figure_beside_it(seed):
    _seed_world(seed)
    cf.detect_comparative_facts(anchors=1, families=("gacc",))
    (f,) = _live(seed.conn, "gacc:agg:world:balance", END)
    usd = f["detail"]["bases"]["USD"]
    assert usd["kind"] == "balance"
    assert usd["level"]["value"] == pytest.approx(117.54e9)
    assert usd["level"]["text"] == "a surplus of $117.5bn"
    chk = f["detail"]["printed_check"]["USD"]["monthly"]
    assert chk["agree"] is True
    assert chk["headline_table_value"] == pytest.approx(117.54e9)   # printed as 1,175.4
    # The running total uses GACC's published cumulatives, not a sum of months.
    assert usd["running_total"]["how"] == "published_cumulative"
    assert usd["running_total"]["record_year"] == 2025


def test_combined_years_are_blocks_and_january_2026_is_derived_but_never_an_anchor(seed):
    _seed_world(seed, currencies=("USD",), headline=False)
    lines, _inv = cf.load_gacc_lines()
    line = next(l for l in lines if l.key == "gacc:agg:world:export")
    s = line.bases["USD"]
    assert s.by_period[date(2021, 2, 1)].months == 2
    assert date(2021, 1, 1) not in s.by_period
    jan26 = s.by_period[date(2026, 1, 1)]
    assert jan26.derived is True
    # January 2026 = cumulative to February minus February: (284bn + 285bn) - 285bn.
    assert jan26.value == pytest.approx(284e9)
    assert len(jan26.obs_ids) == 2                 # both published figures are cited
    assert date(2026, 1, 1) not in line.anchors
    assert date(2026, 2, 1) in line.anchors and date(2021, 2, 1) in line.anchors
    assert s.combined_jan_feb_release is True


def test_disagreeing_tables_withhold_that_currency_only(seed):
    _seed_world(seed)
    # Corrupt the headline table's November export figure in dollars.
    seed.cur.execute(
        """UPDATE observations o SET value_amount = 4500.0
             FROM releases r
            WHERE r.id = o.release_id AND r.section_number = 1 AND r.currency = 'USD'
              AND r.period = %s AND o.flow = 'export' AND o.period_kind = 'monthly'""",
        (END,))
    seed.commit()
    counts = cf.detect_comparative_facts(anchors=1, families=("gacc",))
    assert counts["withheld_crosscheck"] == 1
    (f,) = _live(seed.conn, "gacc:agg:world:export", END)
    d = f["detail"]
    assert d["withheld_bases"] == ["USD"]
    assert d["primary_basis"] == "CNY" and list(d["bases"]) == ["CNY"]
    assert "disagree about this month beyond rounding" in f["body"]


# ---------------------------------------------------------------------------
# Partner lines
# ---------------------------------------------------------------------------


def _seed_partner(s: Seeder, label, *, start=START, end=END, base=20e9, step=0.1e9,
                  currencies=("USD",), imports_ratio=0.5):
    for ccy in currencies:
        k = 1.0 if ccy == "USD" else 7.0
        ytd_e = ytd_i = 0.0
        for n, m in enumerate(_months(start, end)):
            if m.month == 1:
                ytd_e = ytd_i = 0.0
            exp = (base + n * step) * k
            imp = exp * imports_ratio
            ytd_e += exp
            ytd_i += imp
            s.gacc_partner(label, m, exp, imp, currency=ccy, ytd=(ytd_e, ytd_i))
    s.commit()


def test_eu_series_starts_in_march_2020_and_says_why(seed):
    _seed_partner(seed, "European Union")
    cf.detect_comparative_facts(anchors=1, families=("gacc",))
    (f,) = _live(seed.conn, "gacc:agg:eu_bloc:export", END)
    d = f["detail"]
    usd = d["bases"]["USD"]
    assert usd["window"]["start"] == "2020-03-01"
    assert usd["series"][0]["period"] == "2020-03-01"
    assert "gacc_eu_series_starts_2020_03" in d["caveat_codes"]
    assert any("include the UK until January 2020" in n for n in d["notes"])
    # Full-year totals only from 2021: 2020's cumulative includes a UK month.
    assert "2020" not in usd["running_total"]["full_years"]
    assert "2021" in usd["running_total"]["full_years"]
    assert d["promotion"]["fixed_place"] == "eu"
    (rec,) = [x for x in usd["facts"] if x["kind"] == "extreme" and x["direction"] == "high"]
    assert rec["text"].startswith(
        "the highest monthly figure in first-release data held since March 2020")


def test_united_states_reads_both_label_spellings_as_one_line(seed):
    _seed_partner(seed, "United States", end=date(2020, 2, 1))
    _seed_partner(seed, "United States (US)", start=date(2020, 3, 1), base=21.4e9)
    lines, inventory = cf.load_gacc_lines()
    line = next(l for l in lines if l.key == "gacc:iso:US:export")
    assert line.entity["labels"] == ["United States (US)", "United States"]
    assert line.bases["USD"].points[0].period == date(2019, 1, 1)
    assert line.fixed_place == "us"
    assert "United States" not in inventory["gacc_labels_without_a_line"]


def test_labels_without_an_alias_are_reported_not_silently_dropped(seed):
    _seed_partner(seed, "Atlantis", end=date(2019, 6, 1))
    _lines, inventory = cf.load_gacc_lines()
    assert inventory["gacc_labels_without_a_line"] == {"Atlantis": 24}


def test_hong_kong_keeps_its_facts_but_is_marked_an_entrepot(seed):
    _seed_partner(seed, "Hong Kong, China")
    cf.detect_comparative_facts(anchors=1, families=("gacc",))
    (f,) = _live(seed.conn, "gacc:iso:HK:export", END)
    assert f["detail"]["promotion"]["entrepot"] is True
    assert cf.qualifies_as_unusual(f["detail"]) is False


def test_euro_context_gives_both_conversion_paths(seed):
    _seed_partner(seed, "Vietnam", currencies=("USD", "CNY"))
    for m in _months():
        seed.fx("USD", m, 0.90)
        seed.fx("CNY", m, 0.125)
    # A weaker dollar a year earlier: 0.95 in November 2025.
    seed.fx("USD", date(2025, 11, 1), 0.95)
    seed.commit()
    cf.detect_comparative_facts(anchors=1, families=("gacc",))
    (f,) = _live(seed.conn, "gacc:iso:VN:export", END)
    eur = f["detail"]["eur"]
    usd_level = f["detail"]["bases"]["USD"]["level"]["value"]
    assert eur["via_usd"]["value"] == pytest.approx(usd_level * 0.90)
    assert eur["via_cny"]["value"] == pytest.approx(usd_level * 7.0 * 0.125)
    # Same published growth, different euro growth, because of the rate alone.
    usd_yoy = f["detail"]["bases"]["USD"]["changes"]["yoy"]["pct"]
    assert eur["via_cny"]["yoy_pct"] == pytest.approx(usd_yoy)
    assert eur["via_usd"]["yoy_pct"] == pytest.approx((1 + usd_yoy) * 0.90 / 0.95 - 1)
    assert "context, not a published figure" in eur["note"]
    promo = f["detail"]["promotion"]
    assert promo["trade_12m_eur"] > cf.VALUE_FLOOR_EUR_12M and promo["floor_met"] is True
    assert promo["contribution"]["currency"] == "USD"
    assert promo["contribution"]["eur"] == pytest.approx(promo["contribution"]["abs"] * 0.90)


def test_small_partner_is_below_the_floor(seed):
    _seed_partner(seed, "New Zealand", base=0.4e9, step=0.0)
    for m in _months():
        seed.fx("USD", m, 0.90)
    seed.commit()
    cf.detect_comparative_facts(anchors=1, families=("gacc",))
    (f,) = _live(seed.conn, "gacc:iso:NZ:export", END)
    promo = f["detail"]["promotion"]
    assert promo["trade_12m_eur"] == pytest.approx(12 * 0.4e9 * 1.5 * 0.90)
    assert promo["floor_met"] is False
    assert cf.qualifies_as_unusual(f["detail"]) is False


# ---------------------------------------------------------------------------
# Store behaviour: append-only, idempotent
# ---------------------------------------------------------------------------


def test_rerun_confirms_and_a_changed_claim_supersedes(seed):
    _seed_partner(seed, "Vietnam")
    first = cf.detect_comparative_facts(anchors=2, families=("gacc",))
    assert first["inserted_new"] == 6 and first["confirmed_existing"] == 0
    again = cf.detect_comparative_facts(anchors=2, families=("gacc",))
    assert again["inserted_new"] == 0 and again["confirmed_existing"] == 6
    # GACC republishes November lower: the finding is superseded, not edited.
    seed.cur.execute(
        """UPDATE observations o SET value_amount = 1000
             FROM releases r
            WHERE r.id = o.release_id AND r.period = %s AND o.flow = 'export'
              AND o.period_kind = 'monthly' AND o.partner_country = 'Vietnam'""",
        (END,))
    seed.commit()
    third = cf.detect_comparative_facts(anchors=2, families=("gacc",))
    assert third["superseded"] == 2                # export and balance at November
    with seed.conn.cursor() as cur:
        cur.execute("""SELECT count(*) FILTER (WHERE superseded_at IS NULL),
                              count(*) FILTER (WHERE superseded_at IS NOT NULL)
                         FROM findings WHERE subkind = 'comparative_facts'""")
        assert cur.fetchone() == (6, 2)


def test_findings_cite_the_observations_behind_each_claim(seed):
    _seed_partner(seed, "Vietnam")
    cf.detect_comparative_facts(anchors=1, families=("gacc",))
    (f,) = _live(seed.conn, "gacc:iso:VN:export", END)
    usd = f["detail"]["bases"]["USD"]
    anchor_ids = usd["level"]["obs_ids"]
    assert anchor_ids and set(anchor_ids) <= set(f["observation_ids"])
    prior_ids = usd["changes"]["yoy"]["prior_obs_ids"]
    assert prior_ids and set(prior_ids) <= set(f["observation_ids"])
    # Not the whole window: far fewer ids than months held.
    assert len(f["observation_ids"]) < 40
    with seed.conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM observations WHERE id = ANY(%s)",
                    (f["observation_ids"],))
        assert cur.fetchone()[0] == len(f["observation_ids"])


def test_dry_run_counts_and_writes_nothing(seed):
    _seed_partner(seed, "Vietnam")
    _seed_partner(seed, "Atlantis", end=date(2019, 3, 1))
    for m in _months():
        seed.fx("USD", m, 0.90)
    seed.commit()
    out = cf.detect_comparative_facts(anchors=12, dry_run=True, families=("gacc",))
    assert out["dry_run"] is True and out["emitted"] == 0
    assert len(out["by_anchor"]) == 12
    nov = out["by_anchor"][END.isoformat()]
    assert nov["lines"] == 3 and nov["facts_stored"] >= 3
    assert nov["window_records"] >= 1              # a steadily rising series
    assert out["inventory"]["gacc_labels_without_a_line"] == {"Atlantis": 12}
    with seed.conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM findings")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT count(*) FROM scrape_runs WHERE source_url = %s", (cf.SOURCE_URL,))
        assert cur.fetchone()[0] == 0


# ---------------------------------------------------------------------------
# Eurostat and HMRC
# ---------------------------------------------------------------------------


def _seed_europe(s: Seeder, *, start=date(2018, 1, 1), end=date(2026, 10, 1)):
    for n, m in enumerate(_months(start, end)):
        # Two EU-27 reporters and the UK as a pre-Brexit Eurostat reporter.
        for reporter, share in (("DE", 0.6), ("FR", 0.4), ("GB", 0.3)):
            s.eurostat(m, "import", reporter, "CN", (40e9 + n * 0.2e9) * share)
            s.eurostat(m, "export", reporter, "CN", 17e9 * share)
            s.eurostat(m, "import", reporter, "HK", 1e9 * share)
            s.eurostat(m, "export", reporter, "HK", 2e9 * share)
        for code, part in (("85171300", 0.7), ("95030041", 0.3)):
            s.hmrc(m, "import", "CN", code, (5e9 + n * 0.02e9) * part)
            s.hmrc(m, "export", "CN", code, 3e9 * part)
    s.commit()


def test_eurostat_lines_are_in_euros_from_2019_and_a_positive_balance_is_a_deficit(seed):
    _seed_europe(seed)
    counts = cf.detect_comparative_facts(anchors=1, families=("eurostat",))
    assert counts["inserted_new"] == 6             # 2 scopes x imports, exports, balance
    anchor = date(2026, 10, 1)
    (f,) = _live(seed.conn, "eurostat:eu27:cn_only:balance", anchor)
    d = f["detail"]
    assert d["primary_basis"] == "EUR" and d["eur"] is None
    eur = d["bases"]["EUR"]
    # 2017 and 2018 rows are not used; the UK reporter is not in the EU-27.
    assert eur["window"]["start"] == "2019-01-01"
    n = 105                                        # months from January 2018 to October 2026
    assert eur["level"]["value"] == pytest.approx((40e9 + n * 0.2e9) - 17e9)
    assert eur["level"]["text"].startswith("a deficit of €")
    assert f["title"].startswith("the EU-27's goods trade balance with China, October 2026")
    (wide,) = _live(seed.conn, "eurostat:eu27:cn_hk_mo:import", anchor)
    assert wide["detail"]["series"]["subject"] == "EU-27 imports from China, Hong Kong and Macao"
    assert wide["detail"]["bases"]["EUR"]["level"]["value"] == pytest.approx(40e9 + n * 0.2e9 + 1e9)


def test_uk_lines_are_in_sterling_with_the_stored_euro_value_as_context(seed):
    _seed_europe(seed)
    cf.detect_comparative_facts(anchors=1, families=("hmrc",))
    anchor = date(2026, 10, 1)
    (f,) = _live(seed.conn, "hmrc:uk:cn_only:import", anchor)
    d = f["detail"]
    assert d["primary_basis"] == "GBP"
    gbp = d["bases"]["GBP"]
    n = 105
    assert gbp["level"]["value"] == pytest.approx(5e9 + n * 0.02e9)
    assert gbp["level"]["text"] == "£7.10bn"
    assert d["eur"]["stored"]["value"] == pytest.approx((5e9 + n * 0.02e9) * 1.15)
    assert "uk_single_month_lumpy" in d["caveat_codes"]
    assert d["promotion"]["fixed_place"] == "uk"
    # An HMRC month is thousands of rows: ids are fetched for the months the
    # finding cites (here two CN8 rows a month) and sit on the finding, not
    # inside the detail blob.
    assert gbp["level"]["obs_ids"] == []
    with seed.conn.cursor() as cur:
        cur.execute(
            """SELECT o.id FROM observations o JOIN releases r ON r.id = o.release_id
                WHERE r.source = 'hmrc' AND o.flow = 'import' AND r.period = ANY(%s)""",
            ([anchor, date(2025, 10, 1)],))
        cited = {r[0] for r in cur.fetchall()}
    assert len(cited) == 4 and cited <= set(f["observation_ids"])
    assert "month range" in d["citation"]["observation_ids_cover"]
    (bal,) = _live(seed.conn, "hmrc:uk:cn_only:balance", anchor)
    with seed.conn.cursor() as cur:
        cur.execute(
            """SELECT array_agg(DISTINCT o.flow ORDER BY o.flow) FROM observations o
                WHERE o.id = ANY(%s)""", (bal["observation_ids"],))
        assert cur.fetchone()[0] == ["export", "import"]


def test_a_month_missing_its_sterling_value_is_left_out_not_undercounted(seed):
    _seed_europe(seed, start=date(2025, 1, 1))
    seed.cur.execute(
        """UPDATE observations o SET source_row = source_row - '_value_gbp_total'
             FROM releases r
            WHERE r.id = o.release_id AND r.source = 'hmrc' AND r.period = %s
              AND o.flow = 'import' AND o.hs_code = '95030041'""",
        (date(2026, 10, 1),))
    seed.commit()
    totals = cf._hmrc_allgoods_totals("import", ("CN",))
    assert date(2026, 10, 1) not in totals and date(2026, 9, 1) in totals
    gbp, eur, n_rows = totals[date(2026, 9, 1)]
    assert n_rows == 2 and eur == pytest.approx(gbp * 1.15)


def test_long_id_lists_are_counted_in_the_detail_and_kept_on_the_finding():
    blob = {"level": {"obs_ids": list(range(500))},
            "facts": [{"evidence": [{"obs_ids": list(range(3))}]}]}
    slim = cf._slim_ids(blob)
    assert slim["level"]["obs_ids"] == [] and slim["level"]["obs_count"] == 500
    assert slim["facts"][0]["evidence"][0]["obs_ids"] == [0, 1, 2]
