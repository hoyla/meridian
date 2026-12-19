"""Tests for the mirror-trade comparator in anomalies.py.

Sets up minimal GACC + Eurostat observations + an FX rate, runs the comparator,
verifies the resulting finding's structure (provenance, caveat citations,
arithmetic, country alias FK, fx_rates FK).
"""

import json
from datetime import date

import psycopg2
import pytest

import anomalies
import db


@pytest.fixture(autouse=True)
def _direct_db_url(test_db_url, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", test_db_url)


@pytest.fixture
def empty_op_tables(test_db_url):
    """Truncate operational tables; preserve seeded country_aliases + caveats."""
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "TRUNCATE findings, observations, source_snapshots, eurostat_raw_rows, "
            "scrape_runs, releases, fx_rates RESTART IDENTITY CASCADE"
        )
    yield


def _seed_one_pair(conn, period: date) -> tuple[int, list[int]]:
    """Insert: one GACC release+observation (export to Germany) + one FX rate +
    one Eurostat release+observation. Returns (gacc_obs_id, eurostat_obs_ids)."""
    cur = conn.cursor()

    # GACC release + observation: China exported 1000 (CNY 100M) = 100B CNY to Germany
    cur.execute(
        """
        INSERT INTO releases (source, section_number, currency, period, release_kind,
                              source_url, unit, title, description)
        VALUES ('gacc', 4, 'CNY', %s, 'preliminary', %s, 'CNY 100 Million', 't', 'd')
        RETURNING id
        """,
        (period, "http://example/gacc.html"),
    )
    gacc_release_id = cur.fetchone()[0]

    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES ('http://example/gacc.html', 'success') RETURNING id",
    )
    gacc_run_id = cur.fetchone()[0]

    cur.execute(
        """
        INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                  partner_country, value_amount, value_currency, source_row)
        VALUES (%s, %s, 'monthly', 'export', 'Germany', 1000, 'CNY', '{}')
        RETURNING id
        """,
        (gacc_release_id, gacc_run_id),
    )
    gacc_obs_id = cur.fetchone()[0]

    # Eurostat release + 2 observations summing to €11_000_000_000 (DE imports from CN)
    cur.execute(
        """
        INSERT INTO releases (source, period, source_url) VALUES ('eurostat', %s, %s) RETURNING id
        """,
        (period, "http://example/eurostat.7z"),
    )
    eurostat_release_id = cur.fetchone()[0]
    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES ('http://example/eurostat.7z', 'success') RETURNING id",
    )
    eu_run_id = cur.fetchone()[0]

    # CN8 detail rows (7B + 4B) PLUS the 000TOTAL all-goods aggregate row
    # Eurostat ships alongside them (= 11B, the sum). The analyser must read
    # 000TOTAL alone (→ 11B); summing detail + aggregate would double-count
    # to 22B. Seeding both is what makes that regression detectable.
    # Returns only the 000TOTAL observation id — that's the row the finding
    # cites now that the analyser reads the aggregate, not the detail.
    eu_obs_ids = []
    for hs, val in [
        ("87038010", 7_000_000_000),
        ("87038090", 4_000_000_000),
        ("000TOTAL", 11_000_000_000),
    ]:
        cur.execute(
            """
            INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                      reporter_country, partner_country, hs_code,
                                      value_amount, value_currency, source_row)
            VALUES (%s, %s, 'monthly', 'import', 'DE', 'CN', %s, %s, 'EUR', '{}')
            RETURNING id
            """,
            (eurostat_release_id, eu_run_id, hs, val),
        )
        obs_id = cur.fetchone()[0]
        if hs == "000TOTAL":
            eu_obs_ids.append(obs_id)

    # FX rate: 1 CNY = 0.125 EUR (so 100B CNY = €12.5B)
    cur.execute(
        """
        INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source, rate_source_url, notes)
        VALUES ('CNY', 'EUR', %s, 0.125, 'ECB monthly average', 'http://example/ecb', 't')
        """,
        (period,),
    )
    conn.commit()
    return gacc_obs_id, eu_obs_ids


def test_unit_scale_parses_known_forms():
    assert anomalies.parse_unit_scale("CNY 100 Million") == (1e8, "CNY")
    assert anomalies.parse_unit_scale("USD 1 Million") == (1e6, "USD")
    assert anomalies.parse_unit_scale("EUR Billion") == (1e9, "EUR")
    assert anomalies.parse_unit_scale("EUR") == (1.0, "EUR")
    assert anomalies.parse_unit_scale(None) == (1.0, None)
    assert anomalies.parse_unit_scale("") == (1.0, None)
    # Numeric-only multipliers are still recognised (currency required, but no
    # scale-word needed).
    assert anomalies.parse_unit_scale("USD 10000") == (10000.0, "USD")
    # No-space variant — GACC uses 'USD1 Million' (no space between ISO code
    # and the multiplier digit) for USD-side release pages. Half the live
    # GACC dataset uses this form, so the regex must accept it.
    assert anomalies.parse_unit_scale("USD1 Million") == (1e6, "USD")
    assert anomalies.parse_unit_scale("CNY100 Million") == (1e8, "CNY")


def test_unit_scale_unrecognised_returns_none_not_silent_fallback(caplog):
    """Phase 1.2: a non-empty unit string we can't parse must signal failure
    via (None, None), not silently fall back to (1.0, None) which can produce
    a converted EUR value off by orders of magnitude. Logs at ERROR."""
    import logging as _logging
    with caplog.at_level(_logging.ERROR, logger="anomalies"):
        result = anomalies.parse_unit_scale("CNY 万")  # Chinese-style scale not in regex
    assert result == (None, None)
    assert any("Unrecognised unit string" in rec.message for rec in caplog.records)
    assert any(rec.levelno == _logging.ERROR for rec in caplog.records)


def _seed_pair_for_partner(conn, period: date, gacc_label: str,
                            eurostat_reporter: str,
                            gacc_value: int = 1000) -> tuple[int, list[int]]:
    """Variant of _seed_one_pair for a specific partner. Used for the
    transshipment-hub tests in Phase 2.1.

    Default gacc_value=1000 (×100M CNY ×0.125 FX = €12.5bn) exceeds the €11bn
    Eurostat 000TOTAL seed → a NEGATIVE gap (Eurostat < GACC). Pass a smaller
    value (e.g. 50 → €0.625bn) for a positive gap."""
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO releases (source, section_number, currency, period, release_kind, "
        "                      source_url, unit, title, description) "
        "VALUES ('gacc', 4, 'CNY', %s, 'preliminary', %s, 'CNY 100 Million', 't', 'd') "
        "RETURNING id",
        (period, f"http://example/gacc-{gacc_label}.html"),
    )
    gacc_release_id = cur.fetchone()[0]
    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES "
        "(%s, 'success') RETURNING id",
        (f"http://example/gacc-{gacc_label}.html",),
    )
    gacc_run_id = cur.fetchone()[0]
    cur.execute(
        "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow, "
        "                          partner_country, value_amount, value_currency, source_row) "
        "VALUES (%s, %s, 'monthly', 'export', %s, %s, 'CNY', '{}') RETURNING id",
        (gacc_release_id, gacc_run_id, gacc_label, gacc_value),
    )
    gacc_obs_id = cur.fetchone()[0]
    cur.execute(
        "INSERT INTO releases (source, period, source_url) VALUES "
        "('eurostat', %s, %s) RETURNING id",
        (period, f"http://example/eurostat-{eurostat_reporter}.7z"),
    )
    eu_release = cur.fetchone()[0]
    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES "
        "(%s, 'success') RETURNING id",
        (f"http://example/eurostat-{eurostat_reporter}.7z",),
    )
    eu_run = cur.fetchone()[0]
    # CN8 detail (7B + 4B) plus the 000TOTAL all-goods aggregate (= 11B).
    # The analyser reads 000TOTAL only; the detail rows are decoys that a
    # no-filter sum would erroneously add (the double-count this guards).
    eu_obs_ids = []
    for hs, val in [
        ("87038010", 7_000_000_000),
        ("87038090", 4_000_000_000),
        ("000TOTAL", 11_000_000_000),
    ]:
        cur.execute(
            "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow, "
            "                          reporter_country, partner_country, hs_code, "
            "                          value_amount, value_currency, source_row) "
            "VALUES (%s, %s, 'monthly', 'import', %s, 'CN', %s, %s, 'EUR', '{}') RETURNING id",
            (eu_release, eu_run, eurostat_reporter, hs, val),
        )
        eu_obs_ids.append(cur.fetchone()[0])
    cur.execute(
        "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source, "
        "                      rate_source_url, notes) "
        "VALUES ('CNY', 'EUR', %s, 0.125, 'ECB monthly average', 'http://example/ecb', 't')",
        (period,),
    )
    conn.commit()
    return gacc_obs_id, eu_obs_ids


def test_mirror_gap_attaches_transshipment_caveat_for_known_hub(
    empty_op_tables, test_db_url,
):
    """Phase 2.1: when the partner iso2 is in transshipment_hubs (NL is
    seeded), the mirror_gap finding gets the `transshipment_hub` caveat
    and a hub annotation in the body. This is editorial framing — the
    gap level for hubs reflects routing, not direct trade."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Netherlands", "NL")

    counts = anomalies.detect_mirror_trade_gaps(period=period)
    assert counts["emitted"] == 1, f"counts={counts}"

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT body, detail FROM findings WHERE subkind = 'mirror_gap'"
        )
        body, detail = cur.fetchone()

    assert detail["transshipment_hub"] is not None
    assert detail["transshipment_hub"]["iso2"] == "NL"
    assert "transshipment_hub" in detail["caveat_codes"]
    assert "TRANSSHIPMENT-HUB CONTEXT" in body
    # Evidence URL travels with the finding so a journalist can audit.
    assert detail["transshipment_hub"]["evidence_url"]


def test_mirror_gap_no_transshipment_caveat_for_non_hub(empty_op_tables, test_db_url):
    """Germany is not in transshipment_hubs — finding emits without the caveat."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Germany", "DE")

    anomalies.detect_mirror_trade_gaps(period=period)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT body, detail FROM findings WHERE subkind = 'mirror_gap'"
        )
        body, detail = cur.fetchone()

    assert detail["transshipment_hub"] is None
    assert "transshipment_hub" not in detail["caveat_codes"]
    assert "TRANSSHIPMENT-HUB CONTEXT" not in body
    assert detail["partner_note"] is None


def test_mirror_gap_partner_note_attaches_without_hub_caveat(
    empty_op_tables, test_db_url,
):
    """A mirror_gap_partner_notes row (Italy is seeded) travels with the
    finding as context, but must NOT attach the transshipment_hub caveat:
    the note exists precisely because routing is not established for IT."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Italy", "IT")

    anomalies.detect_mirror_trade_gaps(period=period)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT body, detail FROM findings WHERE subkind = 'mirror_gap'"
        )
        body, detail = cur.fetchone()

    assert detail["partner_note"]["iso2"] == "IT"
    assert "not established" in detail["partner_note"]["notes"]
    assert detail["partner_note"]["evidence_url"]
    assert detail["transshipment_hub"] is None
    assert "transshipment_hub" not in detail["caveat_codes"]
    assert "PARTNER CONTEXT" in body
    assert "TRANSSHIPMENT-HUB CONTEXT" not in body


def test_mirror_gap_negative_gap_has_null_excess(empty_op_tables, test_db_url):
    """B1: for a negative gap (Eurostat < GACC) the CIF/FOB freight markup
    doesn't apply, so excess_over_baseline_pct is None — not |gap| - baseline,
    which the abs() previously turned into a spurious figure. The default seed
    gives GACC €12.5bn > Eurostat €11bn (DE is the real-world negative-gap case
    post-000TOTAL-fix)."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Germany", "DE")

    anomalies.detect_mirror_trade_gaps(period=period)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT body, detail FROM findings WHERE subkind = 'mirror_gap'")
        body, detail = cur.fetchone()

    assert float(detail["gap_pct"]) < 0, "default seed should produce a negative gap"
    assert detail["excess_over_baseline_pct"] is None
    assert "does not apply" in body
    assert "excess over the CIF/FOB freight baseline is" not in body


def test_mirror_gap_positive_gap_excess_is_gap_minus_baseline(
    empty_op_tables, test_db_url,
):
    """Control: a positive gap (Eurostat > GACC) still computes
    excess = gap_pct - baseline_pct (a real number, unchanged by the B1 fix).
    gacc_value=50 → GACC €0.625bn << Eurostat €11bn → positive gap."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Germany", "DE", gacc_value=50)

    anomalies.detect_mirror_trade_gaps(period=period)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT body, detail FROM findings WHERE subkind = 'mirror_gap'")
        body, detail = cur.fetchone()

    gap_pct = float(detail["gap_pct"])
    baseline = float(detail["cif_fob_baseline_pct"])
    excess = detail["excess_over_baseline_pct"]
    assert gap_pct > 0, "small GACC value should produce a positive gap"
    assert excess is not None
    assert abs(float(excess) - (gap_pct - baseline)) < 1e-9
    assert "excess over the CIF/FOB freight baseline is" in body


def _seed_extra_eurostat_partner(conn, period: date, reporter: str,
                                  partner_iso2: str, value: float) -> None:
    """Add one extra Eurostat import row with a non-CN partner_country (e.g.
    'HK') for an existing reporter+period. Used by Phase 2.3 multi-partner
    tests. Seeded as the 000TOTAL all-goods aggregate row for that partner,
    since that is what the analyser sums."""
    cur = conn.cursor()
    # Find the existing eurostat release for this period.
    cur.execute(
        "SELECT id FROM releases WHERE source = 'eurostat' AND period = %s",
        (period,),
    )
    rel = cur.fetchone()
    assert rel is not None, "expected a Eurostat release seeded for the period"
    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES "
        "('http://example/extra-partner', 'success') RETURNING id"
    )
    run = cur.fetchone()[0]
    cur.execute(
        "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow, "
        "                          reporter_country, partner_country, hs_code, "
        "                          value_amount, value_currency, source_row) "
        "VALUES (%s, %s, 'monthly', 'import', %s, %s, '000TOTAL', %s, 'EUR', '{}')",
        (rel[0], run, reporter, partner_iso2, value),
    )
    conn.commit()


def test_mirror_gap_partner_set_is_cn_hk_mo(empty_op_tables, test_db_url):
    """The Eurostat partner set is hardcoded to CN+HK+MO — the editorially-
    correct 'Chinese trade' envelope. A Eurostat partner=HK row IS counted
    in the mirror-gap sum. `multi_partner_sum` is universal for mirror_gap
    findings (see anomalies.UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY); it is
    NOT attached per-finding."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Germany", "DE")
        # Add a HK-routed €1B import for DE — included by default in the sum.
        _seed_extra_eurostat_partner(conn, period, "DE", "HK", 1_000_000_000)

    anomalies.detect_mirror_trade_gaps(period=period)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT detail FROM findings WHERE subkind = 'mirror_gap'"
        )
        detail = cur.fetchone()[0]
    assert detail["eurostat"]["partners_summed"] == ["CN", "HK", "MO"]
    # multi_partner_sum is universal — rendered once in the brief footer,
    # not on the finding.
    assert "multi_partner_sum" not in detail["caveat_codes"]
    assert "multi_partner_sum" in anomalies.UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY["mirror_gap"]
    # Eurostat total = 12B (CN + HK; MO has no rows but is requested).
    assert abs(detail["eurostat"]["total_eur"] - 12_000_000_000) < 1


def test_mirror_gap_eurostat_total_is_000total_not_detail_sum(empty_op_tables, test_db_url):
    """Regression for the 2026-06-17 double-count bug. The Eurostat side
    must read the 000TOTAL all-goods aggregate row (11B), NOT the sum of
    that row plus the CN8 detail rows (7B + 4B + 11B = 22B). _seed_pair_for_partner
    seeds both, so a regression to a no-filter sum would surface here as a
    2x total."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Germany", "DE")

    anomalies.detect_mirror_trade_gaps(period=period)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT detail FROM findings WHERE subkind = 'mirror_gap'")
        detail = cur.fetchone()[0]

    # 11B (the 000TOTAL row), not 22B (000TOTAL + 7B + 4B detail).
    assert abs(detail["eurostat"]["total_eur"] - 11_000_000_000) < 1
    # Provenance points only at the aggregate row, not the CN8 detail.
    assert detail["eurostat"]["n_aggregate_rows"] == 1


def test_mirror_gap_records_cif_fob_baseline_provenance(empty_op_tables, test_db_url):
    """Phase 2.2: each finding records exactly which CIF/FOB baseline row
    drove the comparison — including a `source` string and `source_url`
    for editorial audit. Default is the global row seeded at 7.5%."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_pair_for_partner(conn, period, "Germany", "DE")

    anomalies.detect_mirror_trade_gaps(period=period)
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT detail FROM findings WHERE subkind = 'mirror_gap'"
        )
        detail = cur.fetchone()[0]

    cf = detail["cif_fob_baseline"]
    assert cf["scope"] == "global"
    assert cf["partner_iso2"] is None
    assert abs(cf["baseline_pct"] - 0.075) < 1e-9
    assert "UNCTAD" in cf["source"]
    assert cf["source_url"]


def test_mirror_gap_uses_per_partner_cif_fob_override(empty_op_tables, test_db_url):
    """Phase 2.2: when a per-partner row exists in cif_fob_baselines, the
    analyser prefers it over the global default. Editorial use: a
    journalist sourcing a UNCTAD per-route figure can override one
    partner without touching the global.

    The test mutates cif_fob_baselines (a lookup table not covered by the
    empty_op_tables fixture, which truncates only operational tables),
    so we wrap in try/finally to delete the override after the assertions
    — otherwise it leaks into subsequent tests."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        # gacc_value=50 → positive gap, so the per-partner CIF/FOB override is
        # exercised against a computed excess (negative gaps now have
        # excess=None by design — see test_mirror_gap_negative_gap_has_null_excess).
        _seed_pair_for_partner(conn, period, "Germany", "DE", gacc_value=50)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO cif_fob_baselines (partner_iso2, baseline_pct, source, source_url, notes) "
                "VALUES ('DE', 0.12, 'Test override', 'http://example/de-cif', 't')"
            )
            conn.commit()

    try:
        anomalies.detect_mirror_trade_gaps(period=period)
        with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT detail FROM findings WHERE subkind = 'mirror_gap'"
            )
            detail = cur.fetchone()[0]

        cf = detail["cif_fob_baseline"]
        assert cf["scope"] == "per-partner"
        assert cf["partner_iso2"] == "DE"
        assert abs(cf["baseline_pct"] - 0.12) < 1e-9
        # Excess is recomputed using the new baseline (positive gap → applies).
        expected_excess = detail["gap_pct"] - 0.12
        assert abs(detail["excess_over_baseline_pct"] - expected_excess) < 1e-9
    finally:
        with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM cif_fob_baselines WHERE partner_iso2 = 'DE'")
            conn.commit()


def test_mirror_gap_skips_unrecognised_unit(empty_op_tables, test_db_url):
    """End-to-end: a GACC release with an unrecognised unit string must NOT
    produce a mirror_gap finding. The skip is tallied under
    skipped_unrecognised_unit so journalists notice the gap.

    The 2026-05-14 `releases_gacc_unit_consistent` CHECK constraint
    blocks non-canonical unit strings at insert/update time, which is
    the *first* line of defence. This test pokes through the
    constraint to verify the analyser's *second* line of defence —
    the parser-level skip in `_gacc_aggregate_per_period_totals` —
    fires correctly in case a bad unit somehow slips into the table
    (manual SQL, schema rollback, future GACC release format we
    haven't taught the parser yet). Drop + restore the constraint
    inside the same transaction so other tests see no change."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        gacc_obs_id, _ = _seed_one_pair(conn, period)
        with conn.cursor() as cur:
            # Restore the constraint exactly as the schema defines it, read
            # back from the catalogue rather than retyped here: a hardcoded
            # copy silently reverted the test DB to an older rule for every
            # test that ran afterwards (it predated the section-1 pair added
            # on 2026-12-16).
            cur.execute(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conname = 'releases_gacc_unit_consistent'"
            )
            constraint_def = cur.fetchone()[0]
            if not constraint_def.rstrip().upper().endswith("NOT VALID"):
                # NOT VALID so the pre-existing bad row is allowed
                constraint_def += " NOT VALID"
            cur.execute(
                "ALTER TABLE releases DROP CONSTRAINT "
                "releases_gacc_unit_consistent"
            )
            cur.execute(
                "UPDATE releases SET unit = 'CNY 万' "  # Chinese ten-thousand — not in regex
                "WHERE source = 'gacc' AND period = %s",
                (period,),
            )
            cur.execute(
                "ALTER TABLE releases ADD CONSTRAINT "
                f"releases_gacc_unit_consistent {constraint_def}"
            )
            conn.commit()

    counts = anomalies.detect_mirror_trade_gaps(period=period)
    assert counts["skipped_unrecognised_unit"] == 1
    assert counts["emitted"] == 0
    assert counts["inserted_new"] == 0

    # No mirror_gap finding should have been written.
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM findings WHERE subkind = 'mirror_gap'")
        assert cur.fetchone()[0] == 0


def test_mirror_gap_emits_finding_with_provenance(empty_op_tables, test_db_url):
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        gacc_obs_id, eu_obs_ids = _seed_one_pair(conn, period)

    counts = anomalies.detect_mirror_trade_gaps(period=period)
    assert counts["emitted"] == 1
    assert counts["inserted_new"] == 1  # empty DB → first emission inserts new
    # No skip categories should fire on this clean seeded data.
    assert all(v == 0 for k, v in counts.items() if k.startswith("skipped_"))

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT scrape_run_id, kind, subkind, observation_ids, score, title, body, detail "
            "FROM findings ORDER BY id"
        )
        run_id, kind, subkind, obs_ids, score, title, body, detail = cur.fetchone()

    assert kind == "anomaly"
    assert subkind == "mirror_gap"
    # GACC obs id + both Eurostat obs ids in observation_ids[]
    assert obs_ids[0] == gacc_obs_id
    assert set(obs_ids[1:]) == set(eu_obs_ids)
    # GACC: 1000 × 1e8 CNY × 0.125 EUR/CNY = €12.5B
    # Eurostat: 7B + 4B = €11B
    # Gap: €11B - €12.5B = -€1.5B (GACC > Eurostat)
    # Larger = €12.5B; gap_pct = -1.5/12.5 = -0.12
    assert abs(detail["gap_eur"] + 1_500_000_000) < 1e-3
    assert abs(detail["gap_pct"] + 0.12) < 1e-6
    assert abs(float(score) - 0.12) < 1e-6
    assert "Germany" in body or "DE" in title  # both sides mentioned somewhere
    # Universal caveats (cif_fob, currency_timing, ...) are NOT attached
    # per-finding — they're documented once in the brief footer. The
    # finding's caveat_codes carries only what varies per-finding.
    assert "cif_fob" not in detail["caveat_codes"]
    assert "currency_timing" not in detail["caveat_codes"]
    assert "cif_fob" in anomalies.UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY["mirror_gap"]
    assert "currency_timing" in anomalies.UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY["mirror_gap"]
    # FX provenance
    assert detail["fx"]["rate"] == 0.125
    assert detail["fx"]["from_currency"] == "CNY"
    # Country alias FK present (the alias for "Germany" is in seed data)
    assert detail["country_alias_id"] is not None


def test_aggregate_eu_skips_when_no_members_seeded(empty_op_tables, test_db_url):
    """A bloc that has no member rows in country_aggregate_members can't be
    expanded, so the comparator skips with the dedicated counter rather than
    guessing a definition."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        cur = conn.cursor()
        # Drop EU member seed for this test only
        cur.execute("TRUNCATE country_aggregate_members RESTART IDENTITY")
        cur.execute(
            """
            INSERT INTO releases (source, section_number, currency, period, release_kind,
                                  source_url, unit) VALUES ('gacc', 4, 'CNY', %s, 'preliminary', 'x', 'CNY 100 Million')
            RETURNING id
            """,
            (period,),
        )
        rel = cur.fetchone()[0]
        cur.execute("INSERT INTO scrape_runs (source_url, status) VALUES ('x', 'success') RETURNING id")
        run = cur.fetchone()[0]
        for label in ["European Union", "ASEAN"]:
            cur.execute(
                """
                INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                          partner_country, value_amount, value_currency, source_row)
                VALUES (%s, %s, 'monthly', 'export', %s, 1000, 'CNY', '{}')
                """,
                (rel, run, label),
            )
        cur.execute(
            "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source) "
            "VALUES ('CNY', 'EUR', %s, 0.125, 'ECB monthly average')",
            (period,),
        )
        conn.commit()

    counts = anomalies.detect_mirror_trade_gaps(period=period)
    assert counts["skipped_aggregate_no_members"] == 2
    assert counts["emitted"] == 0


def test_aggregate_eu_emits_finding_with_member_provenance(empty_op_tables, test_db_url, monkeypatch):
    """With EU members seeded (default state) and Eurostat data for those members,
    an EU-aggregate GACC observation produces a finding with the member list and
    the aggregate_composition caveat in detail."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        cur = conn.cursor()
        # Re-seed EU 27 in case a prior test cleared it (tests aren't strictly ordered)
        cur.execute(
            """
            INSERT INTO country_aggregate_members (aggregate_alias_id, member_iso2, source)
            SELECT ca.id, m, 'test seed'
              FROM country_aliases ca,
                   unnest(ARRAY['DE','FR','IT','NL']) m
             WHERE ca.source='gacc' AND ca.raw_label='European Union'
            ON CONFLICT DO NOTHING
            """
        )
        # GACC: China exported 5000 (CNY 100M) = 500B CNY to EU
        cur.execute(
            """
            INSERT INTO releases (source, section_number, currency, period, release_kind, source_url, unit)
            VALUES ('gacc', 4, 'CNY', %s, 'preliminary', 'g', 'CNY 100 Million') RETURNING id
            """,
            (period,),
        )
        gacc_rel = cur.fetchone()[0]
        cur.execute("INSERT INTO scrape_runs (source_url, status) VALUES ('g', 'success') RETURNING id")
        run = cur.fetchone()[0]
        cur.execute(
            """
            INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                      partner_country, value_amount, value_currency, source_row)
            VALUES (%s, %s, 'monthly', 'export', 'European Union', 5000, 'CNY', '{}')
            """,
            (gacc_rel, run),
        )

        # Eurostat: all-goods 000TOTAL imports from CN by DE/FR/IT/NL —
        # totals to €70B. (000TOTAL is the aggregate row the analyser reads.)
        cur.execute(
            "INSERT INTO releases (source, period, source_url) VALUES ('eurostat', %s, 'e') RETURNING id",
            (period,),
        )
        eu_rel = cur.fetchone()[0]
        for reporter, val in [("DE", 20e9), ("FR", 15e9), ("IT", 13e9), ("NL", 22e9)]:
            cur.execute(
                """
                INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                          reporter_country, partner_country, hs_code,
                                          value_amount, value_currency, source_row)
                VALUES (%s, %s, 'monthly', 'import', %s, 'CN', '000TOTAL', %s, 'EUR', '{}')
                """,
                (eu_rel, run, reporter, val),
            )

        cur.execute(
            "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source) "
            "VALUES ('CNY', 'EUR', %s, 0.125, 'ECB monthly average')",
            (period,),
        )
        conn.commit()

    counts = anomalies.detect_mirror_trade_gaps(period=period)
    # With only the EU obs in this test, we should get 1 emitted finding
    assert counts["emitted"] == 1, f"counts={counts}"

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT title, body, detail FROM findings ORDER BY id DESC LIMIT 1")
        title, body, detail = cur.fetchone()

    assert "eu_bloc" in title or "EU" in title or "BLOC" in title
    assert detail["is_aggregate"] is True
    assert detail["aggregate"]["kind"] == "eu_bloc"
    assert "DE" in detail["aggregate"]["members_iso2"]
    assert "aggregate_composition" in detail["caveat_codes"]
    # GACC: 5000 × 1e8 × 0.125 = €62.5B; Eurostat: 70B; gap = +7.5B / 70B = +10.71%
    assert abs(detail["gap_pct"] - 0.10714) < 1e-3


def test_mirror_gap_skips_when_no_fx(empty_op_tables, test_db_url):
    """No FX rate means we cannot convert; comparator must skip rather than guess."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_one_pair(conn, period)
        # Nuke the FX rate that _seed_one_pair inserted
        with conn.cursor() as cur:
            cur.execute("TRUNCATE fx_rates")
        conn.commit()

    counts = anomalies.detect_mirror_trade_gaps(period=period)
    assert counts["skipped_no_fx"] == 1
    assert counts["emitted"] == 0


def _seed_mirror_gap_findings(conn, iso2: str, gap_pcts: list[tuple[date, float]]) -> list[int]:
    """Insert a series of mirror_gap findings for the given iso2 across periods.
    Each finding gets a stub GACC observation+release so the trend detector can
    join through observation_ids[1] to recover the period."""
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES ('seed', 'success') RETURNING id",
    )
    run_id = cur.fetchone()[0]

    finding_ids = []
    for period, gap_pct in gap_pcts:
        cur.execute(
            """
            INSERT INTO releases (source, section_number, currency, period, release_kind, source_url, unit)
            VALUES ('gacc', 4, 'CNY', %s, 'preliminary', 'x', 'CNY 100 Million')
            RETURNING id
            """,
            (period,),
        )
        rel_id = cur.fetchone()[0]
        cur.execute(
            """
            INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                      partner_country, value_amount, value_currency, source_row)
            VALUES (%s, %s, 'monthly', 'export', %s, 1000, 'CNY', '{}')
            RETURNING id
            """,
            (rel_id, run_id, iso2),
        )
        gacc_obs_id = cur.fetchone()[0]
        detail = {
            "method": "mirror_trade_v1",
            "iso2": iso2,
            "gap_pct": gap_pct,
        }
        cur.execute(
            """
            INSERT INTO findings (scrape_run_id, kind, subkind, observation_ids, score,
                                  title, body, detail)
            VALUES (%s, 'anomaly', 'mirror_gap', %s, %s, %s, %s, %s::jsonb)
            RETURNING id
            """,
            (run_id, [gacc_obs_id], abs(gap_pct), f"seed {iso2} {period}", "seed body",
             '{"method":"mirror_trade_v1","iso2":"' + iso2 + '","gap_pct":' + str(gap_pct) + '}'),
        )
        finding_ids.append(cur.fetchone()[0])
    conn.commit()
    return finding_ids


def test_trend_emits_finding_when_gap_jumps(empty_op_tables, test_db_url):
    """A steady ~50% baseline followed by a sudden jump to 80% should fire a
    z-score finding for that period."""
    with psycopg2.connect(test_db_url) as conn:
        # 6 months of baseline at 50%, 51%, 49%, 50%, 50%, 51%, then 80% (the jump)
        series = [
            (date(2025, 7, 1), 0.50),
            (date(2025, 8, 1), 0.51),
            (date(2025, 9, 1), 0.49),
            (date(2025, 10, 1), 0.50),
            (date(2025, 11, 1), 0.50),
            (date(2025, 12, 1), 0.51),
            (date(2026, 1, 1), 0.80),  # the news
        ]
        _seed_mirror_gap_findings(conn, "NL", series)

    counts = anomalies.detect_mirror_gap_trends(window_months=6, z_threshold=1.5, min_baseline_n=3)
    assert counts["emitted"] == 1, f"expected 1 finding, got counts={counts}"
    # i=0,1,2 lack a 3-point baseline; i=3,4,5 are within-baseline noise (below threshold);
    # i=6 is the jump and fires.
    assert counts["skipped_insufficient_baseline"] == 3
    assert counts["skipped_below_threshold"] == 3

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT subkind, score, title, detail FROM findings WHERE subkind='mirror_gap_zscore'"
        )
        subkind, score, title, detail = cur.fetchone()
    assert subkind == "mirror_gap_zscore"
    assert "NL" in title
    assert "2026-01" in title
    # Baseline mean ≈ 0.5017; stdev ≈ 0.008; jump to 0.80 → z ≈ 38; well above threshold
    assert detail["z_score"] > 5
    assert float(score) == abs(detail["z_score"])
    assert detail["baseline"]["n"] == 6
    assert detail["underlying_mirror_gap_finding_id"] is not None
    # Phase 1.4: with n=6, the baseline is right at the confidence threshold,
    # so no low_baseline_n caveat should fire here.
    assert "low_baseline_n" not in detail["caveat_codes"]


def test_trend_logs_staleness_warning_when_upstream_lags(
    empty_op_tables, test_db_url, caplog,
):
    """Phase 2.6: when the latest active mirror_gap finding's period is
    older than the latest Eurostat/GACC release, a WARNING fires before
    the trend analyser runs. The journalist sees the staleness instead
    of receiving findings built silently on stale input."""
    import logging as _logging
    # Seed: an old mirror_gap finding (Sep 2025) but a newer Eurostat
    # release (Feb 2026) — so the upstream pass clearly hasn't been
    # re-run after newer data landed.
    with psycopg2.connect(test_db_url) as conn:
        _seed_mirror_gap_findings(conn, "DE", [
            (date(2025, 9, 1), 0.50),
        ])
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO releases (source, period, source_url) "
                "VALUES ('eurostat', '2026-02-01', 'http://example/eu-feb')"
            )
            cur.execute(
                "INSERT INTO releases (source, period, source_url) "
                "VALUES ('gacc', '2026-02-01', 'http://example/gacc-feb')"
            )
            conn.commit()

    with caplog.at_level(_logging.WARNING, logger="anomalies"):
        anomalies.detect_mirror_gap_trends(
            window_months=6, z_threshold=1.5, min_baseline_n=3,
        )

    staleness = [r for r in caplog.records
                 if "staleness" in r.message and r.levelno == _logging.WARNING]
    assert len(staleness) >= 1, (
        f"expected a staleness WARNING; got records: "
        f"{[(r.levelname, r.message) for r in caplog.records]}"
    )


def test_trend_attaches_low_baseline_n_caveat_below_threshold(empty_op_tables, test_db_url):
    """Phase 1.4: with only 4 baseline points (≥ min_baseline_n=3 but
    < LOW_BASELINE_N_THRESHOLD=6), the z-score finding still emits but
    must carry the `low_baseline_n` caveat. Editorial honesty over silent
    drops."""
    with psycopg2.connect(test_db_url) as conn:
        # 4 months of low-noise baseline, then a jump.
        series = [
            (date(2025, 9, 1), 0.50),
            (date(2025, 10, 1), 0.51),
            (date(2025, 11, 1), 0.49),
            (date(2025, 12, 1), 0.50),
            (date(2026, 1, 1), 0.80),  # jump
        ]
        _seed_mirror_gap_findings(conn, "BE", series)

    counts = anomalies.detect_mirror_gap_trends(
        window_months=6, z_threshold=1.5, min_baseline_n=3,
    )
    assert counts["emitted"] == 1, f"counts={counts}"

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT detail, body FROM findings WHERE subkind='mirror_gap_zscore'"
        )
        detail, body = cur.fetchone()
    assert detail["baseline"]["n"] == 4
    assert detail["baseline"]["low_n_flag"] is True
    assert detail["baseline"]["low_n_threshold"] == anomalies.LOW_BASELINE_N_THRESHOLD
    assert "low_baseline_n" in detail["caveat_codes"]
    assert "LOW BASELINE-N FLAG" in body


def test_trend_silent_when_below_threshold(empty_op_tables, test_db_url):
    """A noisy series with no real shift should produce no findings."""
    import random
    random.seed(42)
    with psycopg2.connect(test_db_url) as conn:
        series = [(date(2025, m, 1), 0.50 + random.uniform(-0.02, 0.02)) for m in range(3, 13)]
        _seed_mirror_gap_findings(conn, "DE", series)

    counts = anomalies.detect_mirror_gap_trends(window_months=6, z_threshold=2.0, min_baseline_n=3)
    assert counts["emitted"] == 0


def test_trend_skips_when_baseline_too_short(empty_op_tables, test_db_url):
    """Only 2 periods of history → can't form a baseline of n>=3."""
    with psycopg2.connect(test_db_url) as conn:
        _seed_mirror_gap_findings(conn, "FR", [
            (date(2025, 11, 1), 0.50),
            (date(2025, 12, 1), 0.80),
        ])

    counts = anomalies.detect_mirror_gap_trends(window_months=6, z_threshold=1.0, min_baseline_n=3)
    assert counts["emitted"] == 0
    # 2 points: i=0 has 0 prior, i=1 has 1 prior. Both < 3.
    assert counts["skipped_insufficient_baseline"] == 2


def test_mirror_gap_skips_when_no_eurostat(empty_op_tables, test_db_url):
    """If only GACC has data for that period, comparator skips — no half-comparisons."""
    period = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO releases (source, section_number, currency, period, release_kind, source_url, unit)
            VALUES ('gacc', 4, 'CNY', %s, 'preliminary', 'x', 'CNY 100 Million') RETURNING id
            """,
            (period,),
        )
        rel = cur.fetchone()[0]
        cur.execute("INSERT INTO scrape_runs (source_url, status) VALUES ('x', 'success') RETURNING id")
        run = cur.fetchone()[0]
        cur.execute(
            """
            INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,
                                      partner_country, value_amount, value_currency, source_row)
            VALUES (%s, %s, 'monthly', 'export', 'Germany', 1000, 'CNY', '{}')
            """,
            (rel, run),
        )
        cur.execute(
            "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source) "
            "VALUES ('CNY', 'EUR', %s, 0.125, 'ECB monthly average')",
            (period,),
        )
        conn.commit()

    counts = anomalies.detect_mirror_trade_gaps(period=period)
    assert counts["skipped_no_eurostat"] == 1
    assert counts["emitted"] == 0


def _seed_gacc_aggregate_24mo(
    conn, aggregate_label: str, anchor_period: date,
    prior_monthly: list[float], current_monthly: list[float],
):
    """Seed 24 months of GACC observations for a non-EU aggregate label.
    Each month gets one CNY release + a CNY/EUR FX rate. value_amount is
    in 'CNY 100 Million' units (matches the standard GACC unit).
    `prior_monthly`: 12 values for months [t-23 .. t-12].
    `current_monthly`: 12 values for months [t-11 .. t]."""
    assert len(prior_monthly) == 12 and len(current_monthly) == 12
    monthlies = prior_monthly + current_monthly
    cur = conn.cursor()
    for i, val in enumerate(monthlies):
        period = _add_months(anchor_period, -23 + i)
        # If a release for this (section, currency, period, kind) already
        # exists from a prior seed call (e.g. seeding a second aggregate
        # under the same kind to test natural-key distinctness), reuse it
        # rather than failing the uq_releases_gacc constraint.
        cur.execute(
            "SELECT id FROM releases WHERE source='gacc' AND section_number=4 "
            "AND currency='CNY' AND period=%s AND release_kind='preliminary'",
            (period,),
        )
        existing = cur.fetchone()
        if existing:
            rel_id = existing[0]
        else:
            cur.execute(
                """
                INSERT INTO releases (source, section_number, currency, period, release_kind,
                                      source_url, unit, title, description)
                VALUES ('gacc', 4, 'CNY', %s, 'preliminary', %s, 'CNY 100 Million', 't', 'd')
                RETURNING id
                """,
                (period, f"http://example/gacc-agg-{period.isoformat()}.html"),
            )
            rel_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'success') RETURNING id",
            (f"http://example/gacc-agg-{period.isoformat()}.html",),
        )
        run_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow, "
            "                          partner_country, value_amount, value_currency, source_row) "
            "VALUES (%s, %s, 'monthly', 'export', %s, %s, 'CNY', '{}')",
            (rel_id, run_id, aggregate_label, val),
        )
        cur.execute(
            "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source, "
            "                      rate_source_url, notes) "
            "VALUES ('CNY', 'EUR', %s, 0.125, 'test', 'http://example/fx', 't') "
            "ON CONFLICT (currency_from, currency_to, rate_date, rate_source) DO NOTHING",
            (period,),
        )
    conn.commit()


def _add_months(d: date, n: int) -> date:
    """date + n months (n may be negative). Anchors on first of month."""
    y, m = d.year, d.month + n
    while m <= 0:
        y -= 1; m += 12
    while m > 12:
        y += 1; m -= 12
    return date(y, m, 1)


def test_gacc_aggregate_yoy_emits_finding_for_asean(empty_op_tables, test_db_url):
    """ASEAN, 24 months: prior averaged 800 (CNY 100M each), current averaged
    1200 → YoY = +50%. Should emit one finding under subkind
    `gacc_aggregate_yoy` with the canonical natural key (aggregate_kind,
    current_end_yyyymm) and the multi_partner_sum caveat absent (this is
    GACC-only — Eurostat partners aren't relevant here)."""
    anchor = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_gacc_aggregate_24mo(
            conn, "ASEAN", anchor,
            prior_monthly=[800.0] * 12,
            current_monthly=[1200.0] * 12,
        )

    counts = anomalies.detect_gacc_aggregate_yoy(
        flow="export", aggregate_kinds=["asean"], yoy_threshold_pct=0.10,
    )
    assert counts["emitted"] >= 1, f"counts={counts}"

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT title, detail FROM findings "
            "WHERE subkind='gacc_aggregate_yoy' "
            "  AND (detail->'totals'->>'partial_window')::boolean = false "
            "ORDER BY score DESC LIMIT 1"
        )
        title, detail = cur.fetchone()

    assert "ASEAN" in title
    assert "+50.0%" in title or "+50.00%" in title
    # Arithmetic: 1200 * 1e8 (unit_scale) * 0.125 (FX) = 1.5e10 EUR per month
    # × 12 months = 1.8e11 = €180B current 12mo
    assert abs(detail["totals"]["current_12mo_eur"] - 180_000_000_000.0) < 1_000_000
    assert abs(detail["totals"]["prior_12mo_eur"] - 120_000_000_000.0) < 1_000_000
    assert abs(detail["totals"]["yoy_pct"] - 0.5) < 1e-9
    assert detail["aggregate"]["kind"] == "asean"
    assert detail["aggregate"]["raw_label"] == "ASEAN"
    # No multi_partner_sum — this analyser doesn't sum Eurostat partners.
    assert "multi_partner_sum" not in detail["caveat_codes"]
    assert detail["method"] == "gacc_aggregate_yoy_v5_jan_feb_combined_caveat"
    # v4: the three YoY operators sit side-by-side in detail.totals.
    # 12mo rolling is always present (the analyser's primary).
    # ytd_cumulative and single_month are NULL here because the test
    # fixture only seeds monthly observations (no period_kind='ytd' rows)
    # — the analyser's helper finds no prior-year YTD to compare against.
    # Real-world findings carry them when GACC publishes the YTD rows.
    assert "ytd_cumulative" in detail["totals"]
    assert "single_month" in detail["totals"]


def test_gacc_aggregate_yoy_distinguishes_aggregates_of_same_kind(
    empty_op_tables, test_db_url,
):
    """Regression: two aggregates that share aggregate_kind='region'
    (Africa and Latin America) must produce distinct findings rather
    than supersedeing each other.

    Prior to 2026-05-11 the natural key was just (aggregate_kind,
    current_end), which silently collapsed Africa and LatAm into a single
    finding stream. The fix added alias_id to the natural key. This test
    locks in the behaviour: two finding rows, two distinct labels."""
    anchor = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_gacc_aggregate_24mo(
            conn, "Africa", anchor,
            prior_monthly=[800.0] * 12,
            current_monthly=[1000.0] * 12,
        )
        _seed_gacc_aggregate_24mo(
            conn, "Latin America", anchor,
            prior_monthly=[500.0] * 12,
            current_monthly=[1200.0] * 12,
        )

    anomalies.detect_gacc_aggregate_yoy(
        flow="export", aggregate_kinds=["region"], yoy_threshold_pct=0.0,
    )

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT detail->'aggregate'->>'raw_label' AS agg,
                   (detail->'totals'->>'yoy_pct')::numeric AS yoy,
                   superseded_at
              FROM findings
             WHERE subkind = 'gacc_aggregate_yoy'
               AND (detail->'totals'->>'partial_window')::boolean = false
            """
        )
        rows = list(cur.fetchall())

    active = [r for r in rows if r[2] is None]
    assert len(active) == 2, f"expected 2 active findings, got {active}"
    by_label = {r[0]: float(r[1]) for r in active}
    assert "Africa" in by_label
    assert "Latin America" in by_label
    # Africa: 800 → 1000 = +25%. LatAm: 500 → 1200 = +140%.
    assert abs(by_label["Africa"] - 0.25) < 1e-9
    assert abs(by_label["Latin America"] - 1.40) < 1e-9


def test_gacc_aggregate_per_period_totals_dedups_versioned_rows(
    empty_op_tables, test_db_url,
):
    """Regression for the 2026-05-19 release-184 recurrence: two
    observations with the same natural key (release_id, partner_country,
    period_kind, flow, hs_code) but different version_seen carrying
    identical value_amount must contribute the value ONCE, not twice.

    Pre-fix behavior (sum-and-append in `_gacc_aggregate_per_period_totals`)
    inflated Thailand's rolling 12mo by exactly the duplicated month's
    value, flipping its YoY from -0.3% to +9.5%. This test locks in the
    DISTINCT-ON dedup so a future double-version artefact can't recur."""
    period = date(2025, 6, 1)
    with psycopg2.connect(test_db_url) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO releases (source, section_number, currency, period,
                                  release_kind, source_url, unit, title,
                                  description)
            VALUES ('gacc', 4, 'CNY', %s, 'preliminary',
                    'http://example/dup.html', 'CNY 100 Million', 't', 'd')
            RETURNING id
            """,
            (period,),
        )
        rel_id = cur.fetchone()[0]
        # Same scrape_run for both rows (the bug's exact shape — two
        # version_seen on the same (release_id, natural-key) tuple).
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES "
            "('http://example/dup.html', 'success') RETURNING id"
        )
        run_id = cur.fetchone()[0]
        for version in (1, 3):
            cur.execute(
                "INSERT INTO observations (release_id, scrape_run_id, "
                "    period_kind, flow, partner_country, value_amount, "
                "    value_currency, version_seen, source_row) "
                "VALUES (%s, %s, 'monthly', 'import', 'Thailand', 358.4, "
                "        'CNY', %s, '{}')",
                (rel_id, run_id, version),
            )
        cur.execute(
            "INSERT INTO fx_rates (currency_from, currency_to, rate_date, "
            "    rate, rate_source, rate_source_url, notes) "
            "VALUES ('CNY', 'EUR', %s, 0.125, 'test', 'http://example/fx', 't') "
            "ON CONFLICT (currency_from, currency_to, rate_date, rate_source) "
            "DO NOTHING",
            (period,),
        )
        conn.commit()

    totals = anomalies._gacc_aggregate_per_period_totals(
        "Thailand", flow="import",
    )
    assert len(totals) == 1
    p, eur, ids = totals[0]
    assert p == period
    # 358.4 × 1e8 (CNY 100M scale) × 0.125 (FX) = 4.48e9 EUR.
    # If the dedup were missing, both versions would sum → 8.96e9.
    assert abs(eur - 4_480_000_000.0) < 1.0, (
        f"expected single-count €4.48B, got €{eur:.2f} — duplicate "
        f"version_seen rows are being summed, not deduped"
    )
    # The higher-version row should win.
    assert len(ids) == 1


def test_gacc_aggregate_yoy_skips_when_no_history(empty_op_tables, test_db_url):
    """Aggregate label with only 6 months of data shouldn't produce a finding
    (insufficient for a 24-month YoY window). Counter to the inverse case
    above — proves the partial_window tolerance only allows 1 missing month,
    not a half-empty history."""
    anchor = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        cur = conn.cursor()
        for i in range(6):
            period = _add_months(anchor, -5 + i)
            cur.execute(
                "INSERT INTO releases (source, section_number, currency, period, release_kind, "
                "                      source_url, unit, title, description) "
                "VALUES ('gacc', 4, 'CNY', %s, 'preliminary', %s, 'CNY 100 Million', 't', 'd') "
                "RETURNING id",
                (period, f"http://example/short-{period.isoformat()}.html"),
            )
            rel_id = cur.fetchone()[0]
            cur.execute(
                "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'success') RETURNING id",
                (f"http://example/short-{period.isoformat()}.html",),
            )
            run_id = cur.fetchone()[0]
            cur.execute(
                "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow, "
                "                          partner_country, value_amount, value_currency, source_row) "
                "VALUES (%s, %s, 'monthly', 'export', 'ASEAN', 1000, 'CNY', '{}')",
                (rel_id, run_id),
            )
            cur.execute(
                "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source, "
                "                      rate_source_url, notes) "
                "VALUES ('CNY', 'EUR', %s, 0.125, 'test', 'http://example/fx', 't')",
                (period,),
            )
        conn.commit()

    counts = anomalies.detect_gacc_aggregate_yoy(
        flow="export", aggregate_kinds=["asean"],
    )
    assert counts["emitted"] == 0
    assert counts["skipped_insufficient_history"] >= 1


# =============================================================================
# gacc_bilateral_aggregate_yoy — EU bloc + single-country GACC partners
# =============================================================================


def _seed_gacc_bilateral_24mo(
    conn, partner_label: str, anchor_period: date,
    prior_monthly: list[float], current_monthly: list[float],
):
    """Seed 24 months of GACC observations (monthly + matching YTD) for a
    bilateral partner label. Each month gets monthly + ytd observations.
    YTD is the cumulative-from-January running sum across that calendar year."""
    assert len(prior_monthly) == 12 and len(current_monthly) == 12
    monthlies = prior_monthly + current_monthly
    cur = conn.cursor()
    ytd_running: dict[int, float] = {}  # year -> running total
    for i, val in enumerate(monthlies):
        period = _add_months(anchor_period, -23 + i)
        # YTD running sum resets each January.
        if period.month == 1:
            ytd_running[period.year] = 0.0
        ytd_running[period.year] = ytd_running.get(period.year, 0.0) + val
        ytd_val = ytd_running[period.year]

        cur.execute(
            "SELECT id FROM releases WHERE source='gacc' AND section_number=4 "
            "AND currency='CNY' AND period=%s AND release_kind='preliminary'",
            (period,),
        )
        existing = cur.fetchone()
        if existing:
            rel_id = existing[0]
        else:
            cur.execute(
                "INSERT INTO releases (source, section_number, currency, period, release_kind, "
                "                      source_url, unit, title, description) "
                "VALUES ('gacc', 4, 'CNY', %s, 'preliminary', %s, "
                "        'CNY 100 Million', 't', 'd') RETURNING id",
                (period, f"http://example/gacc-bilat-{period.isoformat()}.html"),
            )
            rel_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'success') RETURNING id",
            (f"http://example/gacc-bilat-{period.isoformat()}.html",),
        )
        run_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow, "
            "                          partner_country, value_amount, value_currency, source_row) "
            "VALUES (%s, %s, 'monthly', 'export', %s, %s, 'CNY', '{}')",
            (rel_id, run_id, partner_label, val),
        )
        cur.execute(
            "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow, "
            "                          partner_country, value_amount, value_currency, source_row) "
            "VALUES (%s, %s, 'ytd', 'export', %s, %s, 'CNY', '{}')",
            (rel_id, run_id, partner_label, ytd_val),
        )
        cur.execute(
            "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source, "
            "                      rate_source_url, notes) "
            "VALUES ('CNY', 'EUR', %s, 0.125, 'test', 'http://example/fx', 't') "
            "ON CONFLICT (currency_from, currency_to, rate_date, rate_source) DO NOTHING",
            (period,),
        )
    conn.commit()


def test_gacc_bilateral_aggregate_yoy_eu_carries_three_operators(empty_op_tables, test_db_url):
    """The EU bloc (aggregate_kind=eu_bloc) is covered by the new analyser;
    each finding carries rolling_12mo, ytd_cumulative, and single_month
    YoY operators in detail.totals. Anchor 2025-12: prior 12mo = 12 × 800,
    current 12mo = 12 × 1200, YoY = +50% on all three operators (since
    every month is uniform within each year)."""
    anchor = date(2025, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_gacc_bilateral_24mo(
            conn, "European Union", anchor,
            prior_monthly=[800.0] * 12,
            current_monthly=[1200.0] * 12,
        )

    counts = anomalies.detect_gacc_bilateral_aggregate_yoy(
        flow="export", partner_labels=["European Union"], yoy_threshold_pct=0.0,
    )
    assert counts["emitted"] >= 1, f"counts={counts}"

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT title, detail FROM findings "
            "WHERE subkind='gacc_bilateral_aggregate_yoy' "
            "  AND (detail->'totals'->>'partial_window')::boolean = false "
            "ORDER BY score DESC LIMIT 1"
        )
        title, detail = cur.fetchone()

    assert "European Union" in title
    assert detail["partner"]["kind"] == "eu_bloc"

    totals = detail["totals"]
    # All three operators present + agree (uniform monthlies → +50% across).
    assert abs(totals["yoy_pct"] - 0.5) < 1e-9
    assert totals["ytd_cumulative"] is not None
    assert abs(totals["ytd_cumulative"]["yoy_pct"] - 0.5) < 1e-9
    assert totals["ytd_cumulative"]["months_in_ytd"] == 12  # anchor 2025-12
    assert totals["single_month"] is not None
    assert abs(totals["single_month"]["yoy_pct"] - 0.5) < 1e-9

    # Natural key includes alias_id (not aggregate_kind), so per-partner
    # supersede streams are independent of the existing gacc_aggregate_yoy
    # family which keys on aggregate_kind.
    method = detail["method"]
    assert method.startswith("gacc_bilateral_aggregate_yoy_")


# =============================================================================
# partner_share analyser — China's share of EU-27 imports
# =============================================================================


def _seed_partner_share_24mo(
    conn, group_id: int, hs_pattern: str, anchor: date,
    cn_monthly_eur: list[float], cn_monthly_kg: list[float],
    world_monthly_eur: list[float], world_monthly_kg: list[float],
    reporter: str = "DE",
):
    """Seed eurostat_raw_rows (CN+HK+MO partner) AND
    eurostat_world_aggregates (all-partner totals) for a single HS pattern
    over 24 months. Both halves of each window are uniform within their
    respective monthly arrays so the analyser's per-period sum is exact.

    `cn_monthly_*` index 0 = months [t-23 .. t-12], index 1 = [t-11 .. t]
    is wrong — actually each list has 12 entries covering the 12-month
    window of interest. We only need 12 months for a single 12mo share
    snapshot; the analyser doesn't require 24mo here (unlike YoY)."""
    assert len(cn_monthly_eur) == 12 and len(cn_monthly_kg) == 12
    assert len(world_monthly_eur) == 12 and len(world_monthly_kg) == 12

    cur = conn.cursor()
    # Reuse the project's _add_months helper (already defined above).
    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'success') RETURNING id",
        ("test://partner-share-seed",),
    )
    run_id = cur.fetchone()[0]
    for i in range(12):
        period = _add_months(anchor, -11 + i)
        # CN side: one raw row for partner=CN
        cur.execute(
            """
            INSERT INTO eurostat_raw_rows
                (scrape_run_id, period, reporter, partner, product_nc, flow,
                 value_eur, quantity_kg)
            VALUES (%s, %s, %s, 'CN', %s, 1, %s, %s)
            """,
            (run_id, period, reporter, hs_pattern.rstrip('%'),
             cn_monthly_eur[i], cn_monthly_kg[i]),
        )
        # World side: one aggregate row
        cur.execute(
            """
            INSERT INTO eurostat_world_aggregates
                (scrape_run_id, period, reporter, product_nc, flow,
                 value_eur, quantity_kg, n_partners_summed, n_raw_rows)
            VALUES (%s, %s, %s, %s, 1, %s, %s, 1, 1)
            """,
            (run_id, period, reporter, hs_pattern.rstrip('%'),
             world_monthly_eur[i], world_monthly_kg[i]),
        )
    conn.commit()


def test_partner_share_emits_finding_with_value_and_qty_share(empty_op_tables, test_db_url):
    """Seed CN-side 88% of world value AND 92% of world qty for an
    HS group → the analyser emits one partner_share finding with
    share_value = 0.88, share_kg = 0.92, qty_minus_value_pp = +4.0 pp."""
    anchor = date(2025, 12, 1)
    # Choose an existing hs_group: Amino acids (HS 2922).
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM hs_groups WHERE name = 'Amino acids (HS 2922)'")
        row = cur.fetchone()
        assert row, "Amino acids (HS 2922) hs_group should exist (seed:soapbox_a1_2026_05_12)"
        group_id = row[0]

    # 12 months of CN-side value summing to 88, CN-side kg summing to 920.
    # World value summing to 100, world kg summing to 1000.
    cn_eur = [88.0 / 12] * 12
    cn_kg = [920.0 / 12] * 12
    world_eur = [100.0 / 12] * 12
    world_kg = [1000.0 / 12] * 12
    with psycopg2.connect(test_db_url) as conn:
        _seed_partner_share_24mo(
            conn, group_id, "292210", anchor,
            cn_eur, cn_kg, world_eur, world_kg,
        )

    counts = anomalies.detect_partner_share(
        group_names=["Amino acids (HS 2922)"], flow=1,
    )
    assert counts["emitted"] >= 1, f"counts={counts}"

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT title, detail FROM findings WHERE subkind='partner_share' "
            "ORDER BY id DESC LIMIT 1"
        )
        title, detail = cur.fetchone()

    assert "Amino acids (HS 2922)" in title
    totals = detail["totals"]
    assert abs(totals["share_value"] - 0.88) < 1e-6
    assert abs(totals["share_kg"] - 0.92) < 1e-6
    # Gap: 92% - 88% = +4pp (positive = qty share exceeds value share).
    assert abs(totals["qty_minus_value_pp"] - 4.0) < 1e-6


# ---------------------------------------------------------------------------
# Deriving January from a standalone February release.
#
# GACC bundled Jan+Feb into one cumulative release every Chinese New Year from
# 2020 to 2025; 2026 broke that pattern and published February as an ordinary
# release with both a Monthly column (February alone) and a YTD column
# (January + February). January is then `ytd - monthly` by definition.
#
# Without the derivation a rolling-12mo window ending after February 2026 sums
# 11 months against a 12-month prior half — the same lopsided-window fault the
# 2026-05-15 combined-release work removed, reappearing from the other side.
# On the 2026-09-09 August page it reported China's 12-month exports to the EU
# at -0.4% when the true figure was about +9.1%.
# ---------------------------------------------------------------------------

def _seed_feb_release(
    conn, label: str, year: int, *, monthly: float, ytd: float,
    flow: str = "export", combined: bool = False, rate: float = 0.125,
):
    """One February release. combined=True writes the pre-2026 bundled shape
    (a single `cumulative_jan_feb` observation); otherwise the 2026 shape with
    separate `monthly` and `ytd` observations."""
    period = date(year, 2, 1)
    kind = "preliminary_jan_feb" if combined else "preliminary"
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO releases (source, section_number, currency, period, release_kind,"
        " source_url, unit, title, description)"
        " VALUES ('gacc', 4, 'CNY', %s, %s, %s, 'CNY 100 Million', 't', 'd')"
        " ON CONFLICT DO NOTHING RETURNING id",
        (period, kind, f"http://example/gacc-feb-{year}-{kind}.html"),
    )
    row = cur.fetchone()
    if row is None:
        cur.execute(
            "SELECT id FROM releases WHERE source='gacc' AND section_number=4"
            " AND currency='CNY' AND period=%s AND release_kind=%s", (period, kind))
        row = cur.fetchone()
    rel_id = row[0]
    cur.execute(
        "INSERT INTO scrape_runs (source_url, status) VALUES (%s,'success') RETURNING id",
        (f"http://example/gacc-feb-{year}-{kind}.html",))
    run_id = cur.fetchone()[0]
    kinds = ([("cumulative_jan_feb", ytd)] if combined
             else [("monthly", monthly), ("ytd", ytd)])
    for period_kind, val in kinds:
        cur.execute(
            "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,"
            " partner_country, value_amount, value_currency, source_row)"
            " VALUES (%s,%s,%s,%s,%s,%s,'CNY','{}')",
            (rel_id, run_id, period_kind, flow, label, val))
    for m in (1, 2):
        cur.execute(
            "INSERT INTO fx_rates (currency_from, currency_to, rate_date, rate, rate_source)"
            " VALUES ('CNY','EUR',%s,%s,'test')"
            " ON CONFLICT (currency_from, currency_to, rate_date, rate_source) DO NOTHING",
            (date(year, m, 1), rate))
    conn.commit()


def test_january_derived_from_a_standalone_february_release(
    empty_op_tables, test_db_url,
):
    """ytd - monthly, converted at January's OWN rate, citing both sources."""
    with psycopg2.connect(test_db_url) as conn:
        _seed_feb_release(conn, "ASEAN", 2026, monthly=300.0, ytd=1000.0)
        # January's rate deliberately differs from February's: a derived
        # January must convert at its own month, never at February's.
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE fx_rates SET rate = 0.100 WHERE currency_from='CNY'"
                " AND rate_date = %s", (date(2026, 1, 1),))
        conn.commit()

    got = anomalies._gacc_derived_january_by_year("ASEAN", flow="export")

    assert set(got) == {2026}
    eur, obs_ids = got[2026]
    # (1000 - 300) * 1e8 * 0.100 = 7.0e9
    assert abs(eur - 7_000_000_000.0) < 1.0
    assert len(obs_ids) == 2, "both the ytd and the monthly source must be cited"


def test_bundled_jan_feb_release_is_never_split(empty_op_tables, test_db_url):
    """The pre-2026 combined shape must fall to the 2-month-chunk path.

    Splitting a cumulative would invent per-month figures the source never
    asserted — the distinction that makes the derivation legitimate.
    """
    with psycopg2.connect(test_db_url) as conn:
        _seed_feb_release(conn, "ASEAN", 2024, monthly=0.0, ytd=900.0, combined=True)

    assert anomalies._gacc_derived_january_by_year("ASEAN", flow="export") == {}


def test_a_published_january_is_never_overwritten(empty_op_tables, test_db_url):
    """2019-style years publish January in its own right; leave them alone."""
    with psycopg2.connect(test_db_url) as conn:
        _seed_feb_release(conn, "ASEAN", 2019, monthly=300.0, ytd=1000.0)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO releases (source, section_number, currency, period,"
                " release_kind, source_url, unit, title, description)"
                " VALUES ('gacc',4,'CNY',%s,'preliminary',%s,'CNY 100 Million','t','d')"
                " RETURNING id", (date(2019, 1, 1), "http://example/gacc-jan-2019.html"))
            rel = cur.fetchone()[0]
            cur.execute("INSERT INTO scrape_runs (source_url, status)"
                        " VALUES ('http://example/gacc-jan-2019.html','success') RETURNING id")
            run = cur.fetchone()[0]
            cur.execute(
                "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,"
                " partner_country, value_amount, value_currency, source_row)"
                " VALUES (%s,%s,'monthly','export','ASEAN',777,'CNY','{}')", (rel, run))
        conn.commit()

    assert anomalies._gacc_derived_january_by_year("ASEAN", flow="export") == {}


def test_derivation_refuses_when_ytd_is_not_above_the_monthly(
    empty_op_tables, test_db_url,
):
    """A non-positive January means the pair is not the cumulative we assume."""
    with psycopg2.connect(test_db_url) as conn:
        _seed_feb_release(conn, "ASEAN", 2026, monthly=900.0, ytd=900.0)

    assert anomalies._gacc_derived_january_by_year("ASEAN", flow="export") == {}


def test_derived_january_completes_the_window_and_fixes_the_yoy(
    empty_op_tables, test_db_url,
):
    """End to end: the window must sum 12 months against 12, not 11 against 12.

    Prior half is a full 12 × 800. Current half has 11 published months of
    1200 plus a January recoverable from the February release. Without the
    derivation the current sum is 11 × 1200 and the YoY reads +37.5%; with it
    the sum is 12 × 1200 and the YoY is the true +50%.
    """
    anchor = date(2026, 12, 1)
    with psycopg2.connect(test_db_url) as conn:
        _seed_gacc_aggregate_24mo(
            conn, "ASEAN", anchor,
            prior_monthly=[800.0] * 12,
            current_monthly=[1200.0] * 12,
        )
        # Remove the seeded standalone January 2026 and replace it with the
        # real-world shape: a February release whose ytd covers Jan+Feb.
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM observations o USING releases r WHERE o.release_id=r.id"
                " AND r.source='gacc' AND r.period=%s", (date(2026, 1, 1),))
            cur.execute(
                "INSERT INTO observations (release_id, scrape_run_id, period_kind, flow,"
                " partner_country, value_amount, value_currency, source_row)"
                " SELECT r.id, s.id, 'ytd', 'export', 'ASEAN', 2400, 'CNY', '{}'"
                "   FROM releases r, scrape_runs s WHERE r.source='gacc' AND r.period=%s"
                "   ORDER BY s.id LIMIT 1", (date(2026, 2, 1),))
        conn.commit()

    anomalies.detect_gacc_aggregate_yoy(
        flow="export", aggregate_kinds=["asean"], yoy_threshold_pct=0.10)

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT detail FROM findings WHERE subkind='gacc_aggregate_yoy'"
            "   AND (detail->'windows'->>'current_end')::date = %s"
            "   AND superseded_at IS NULL", (anchor,))
        detail = cur.fetchone()[0]

    totals = detail["totals"]
    assert totals["missing_months_current"] == [], (
        "January must be filled, not reported missing"
    )
    assert abs(totals["yoy_pct"] - 0.5) < 1e-9, (
        f"expected the true +50%, got {totals['yoy_pct']:.4f} — a lopsided "
        f"11-vs-12 window reads +37.5%"
    )
    assert totals["jan_derived_years"] == [2026]
    assert "jan_derived_from_feb" in detail["caveat_codes"]
