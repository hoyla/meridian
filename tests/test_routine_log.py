"""Tests for routine_log — the daily-Routine source-check telemetry."""
from __future__ import annotations

from datetime import date

import psycopg2
import pytest

import routine_log


def _seed_releases(test_db_url: str) -> None:
    """Pre-populate one release per source so latest_period_in_db reads non-None
    in the rollup. Periods chosen to mirror the live DB shape: Eurostat / HMRC
    on 2026-02 (the latest published periods), GACC on 2026-04 (preliminaries
    publish ~10 days after period close so a more recent month is plausible)."""
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO releases (source, source_url, period, section_number, currency, release_kind)
            VALUES
                ('eurostat', 'http://example/eu202602', %s, NULL, NULL, NULL),
                ('hmrc',     'http://example/hmrc202602', %s, NULL, NULL, NULL),
                ('gacc',     'http://example/gacc1', %s, 4, 'CNY', 'preliminary')
            """,
            (date(2026, 2, 1), date(2026, 2, 1), date(2026, 4, 1)),
        )
        conn.commit()


def test_log_check_rejects_unknown_result(clean_db):
    with pytest.raises(ValueError, match="result must be one of"):
        routine_log.log_check("eurostat", "definitely_not_a_result")


def test_log_check_rejects_retired_not_yet_eligible(clean_db):
    # The 5-week gate was retired 2026-06-02; the app no longer writes it.
    with pytest.raises(ValueError, match="result must be one of"):
        routine_log.log_check("eurostat", "not_yet_eligible")


def test_log_check_rejects_unknown_expectation(clean_db):
    with pytest.raises(ValueError, match="expectation must be one of"):
        routine_log.log_check("eurostat", "no_change", expectation="someday_maybe")


def test_log_check_inserts_row_and_returns_id(clean_db, test_db_url):
    rid = routine_log.log_check(
        "eurostat",
        "new_data",
        expectation="due",
        candidate_period=date(2026, 3, 1),
        notes="fetched 47k rows",
        duration_ms=12_345,
    )
    assert isinstance(rid, int) and rid > 0

    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT source, result, expectation, candidate_period, notes, duration_ms "
            "FROM routine_check_log WHERE id = %s",
            (rid,),
        )
        row = cur.fetchone()
    assert row == (
        "eurostat", "new_data", "due", date(2026, 3, 1), "fetched 47k rows", 12_345,
    )


def test_compute_status_returns_all_expected_sources_when_empty(clean_db):
    """No log rows yet → one entry per expected source, all telemetry None."""
    statuses = routine_log.compute_status()
    assert [s.source for s in statuses] == list(routine_log.EXPECTED_SOURCES)
    for s in statuses:
        assert s.last_check_at is None
        assert s.last_result is None
        assert s.last_expectation is None
        assert s.last_new_data_at is None
        assert s.latest_period_in_db is None


def test_compute_status_picks_most_recent_per_source(clean_db, test_db_url):
    _seed_releases(test_db_url)

    # Eurostat: earlier quiet check (data not expected yet), later successful fetch.
    routine_log.log_check(
        "eurostat", "no_change",
        expectation="none_expected",
        candidate_period=date(2026, 3, 1),
        notes="not published yet",
    )
    routine_log.log_check(
        "eurostat", "new_data",
        expectation="due",
        candidate_period=date(2026, 2, 1),
        notes="fetched 47k rows",
    )

    # HMRC: last attempt errored.
    routine_log.log_check("hmrc", "error", error="psycopg2.OperationalError: timeout")

    # GACC: only ever no_change so far — never brought back new data through the
    # routine. Logged here without an expectation (as on an empty-anchor walk),
    # so last_expectation stays None even though gacc now has a calendar.
    routine_log.log_check("gacc", "no_change", notes="walked indexes, no new releases")

    by_src = {s.source: s for s in routine_log.compute_status()}

    eu = by_src["eurostat"]
    assert eu.last_result == "new_data"
    assert eu.last_expectation == "due"
    assert eu.last_period_brought_back == date(2026, 2, 1)
    assert eu.latest_period_in_db == date(2026, 2, 1)
    assert eu.error is None

    hmrc = by_src["hmrc"]
    assert hmrc.last_result == "error"
    assert hmrc.last_new_data_at is None  # never a new_data row
    assert hmrc.last_period_brought_back is None
    assert "OperationalError" in (hmrc.error or "")

    gacc = by_src["gacc"]
    assert gacc.last_result == "no_change"
    assert gacc.last_expectation is None  # this row was logged without one
    assert gacc.last_new_data_at is None
    assert gacc.latest_period_in_db == date(2026, 4, 1)  # from releases, not the log


def test_compute_status_falls_back_to_releases_when_source_unlogged(clean_db, test_db_url):
    """The 'GACC has data in DB but the Routine hasn't been polling it' case —
    `latest_period_in_db` should still come back even with no log rows."""
    _seed_releases(test_db_url)
    by_src = {s.source: s for s in routine_log.compute_status()}
    assert by_src["gacc"].latest_period_in_db == date(2026, 4, 1)
    assert by_src["gacc"].last_check_at is None  # never logged


def test_render_status_table_aligns_and_surfaces_errors(clean_db, test_db_url):
    _seed_releases(test_db_url)
    routine_log.log_check("eurostat", "new_data", candidate_period=date(2026, 2, 1))
    routine_log.log_check("hmrc", "error", error="HTTP 503 from uktradeinfo.com")

    out = routine_log.render_status_table(routine_log.compute_status())
    # Header row + all three expected sources rendered, regardless of log presence.
    assert "source" in out and "last_check" in out
    assert "expectation" in out  # the new axis column
    for src in routine_log.EXPECTED_SOURCES:
        assert src in out
    # Errors get a trailing line in the extras block.
    assert "HTTP 503" in out


def test_render_status_table_flags_overdue(clean_db, test_db_url):
    _seed_releases(test_db_url)
    # Eurostat candidate is past its scheduled date with nothing fetched.
    routine_log.log_check(
        "eurostat", "no_change", expectation="overdue",
        candidate_period=date(2026, 3, 1), notes="not published yet",
    )
    out = routine_log.render_status_table(routine_log.compute_status())
    assert "overdue" in out                 # the per-source column value
    assert "OVERDUE: eurostat" in out       # the prominent alert line
    # A non-overdue source must not raise the alert.
    routine_log.log_check(
        "hmrc", "no_change", expectation="none_expected",
        candidate_period=date(2026, 3, 1),
    )
    out2 = routine_log.render_status_table(routine_log.compute_status())
    assert "OVERDUE: hmrc" not in out2


def test_missing_months_finds_holes_and_respects_january():
    # Contiguous → no gaps.
    assert routine_log._missing_months(
        [date(2026, 1, 1), date(2026, 2, 1), date(2026, 3, 1)],
        allow_january_gap=False) == []
    # A hole behind the frontier is reported.
    assert routine_log._missing_months(
        [date(2026, 1, 1), date(2026, 3, 1), date(2026, 4, 1)],
        allow_january_gap=False) == [date(2026, 2, 1)]
    # GACC: a missing January is structural (skipped) ...
    assert routine_log._missing_months(
        [date(2025, 12, 1), date(2026, 2, 1), date(2026, 3, 1)],
        allow_january_gap=True) == []
    # ... but the same hole IS a gap without the carve-out.
    assert routine_log._missing_months(
        [date(2025, 12, 1), date(2026, 2, 1), date(2026, 3, 1)],
        allow_january_gap=False) == [date(2026, 1, 1)]
    # Fewer than two periods → nothing to interpolate.
    assert routine_log._missing_months([date(2026, 4, 1)], allow_january_gap=False) == []


def test_a_month_held_only_as_headline_totals_has_not_arrived(clean_db, test_db_url):
    """GACC's headline totals table (section 1) does not make a month
    "arrived": it is not the latest month in the status table, and it does
    not fill a gap in the by-country series (which would hide a missing
    table). See db.month_arrival_predicate."""
    import db

    def _add(period, section, currency="CNY"):
        with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO releases (source, source_url, period, section_number, "
                "currency, release_kind) VALUES ('gacc', %s, %s, %s, %s, 'preliminary')",
                (f"http://example/gacc-{period:%Y%m}-s{section}", period,
                 section, currency))
            conn.commit()

    # By-country tables for March and May 2026; headline totals for March,
    # April, May and June. April's by-country table is missing.
    for month, section in ((3, 4), (5, 4), (3, 1), (4, 1), (5, 1), (6, 1)):
        _add(date(2026, month, 1), section)

    gacc = {s.source: s for s in routine_log.compute_status()}["gacc"]
    assert gacc.latest_period_in_db == date(2026, 5, 1)
    assert gacc.period_gaps == (date(2026, 4, 1),)
    assert db.gacc_headline_only_month() == date(2026, 6, 1)

    # Once June's by-country table is in, June has arrived.
    _add(date(2026, 6, 1), 4)
    gacc = {s.source: s for s in routine_log.compute_status()}["gacc"]
    assert gacc.latest_period_in_db == date(2026, 6, 1)
    assert db.gacc_headline_only_month() is None


def test_the_arrival_rule_leaves_other_sources_alone(clean_db, test_db_url):
    """Eurostat and HMRC release rows carry no section number; a row of
    another source that happened to carry section 1 would still count."""
    import db
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO releases (source, source_url, period, section_number) VALUES "
            "('eurostat', 'http://example/eu', %s, NULL), "
            "('hmrc', 'http://example/hmrc', %s, 1)",
            (date(2026, 10, 1), date(2026, 9, 1)))
        cur.execute("SELECT source, MAX(period) FROM releases WHERE "
                    + db.month_arrival_predicate() + " GROUP BY source")
        got = dict(cur.fetchall())
        cur.execute("SELECT count(*) FROM releases r WHERE "
                    + db.month_arrival_predicate("r"))
        aliased = cur.fetchone()[0]
    assert got == {"eurostat": date(2026, 10, 1), "hmrc": date(2026, 9, 1)}
    assert aliased == 2
    assert db.gacc_headline_only_month() is None


def test_render_status_table_flags_period_gaps(clean_db, test_db_url):
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        # HMRC published Jan, Mar, Apr 2026 — Feb is a hole behind the frontier.
        for m in (1, 3, 4):
            cur.execute(
                "INSERT INTO releases (source, source_url, period) "
                "VALUES ('hmrc', %s, %s)",
                (f"http://example/hmrc-{m}", date(2026, m, 1)),
            )
        # GACC published Dec 2025, Feb, Mar 2026 — the absent Jan 2026 is
        # structural (Chinese New Year) and must NOT be flagged.
        for yr, m in ((2025, 12), (2026, 2), (2026, 3)):
            cur.execute(
                "INSERT INTO releases (source, source_url, period, section_number, "
                "currency, release_kind) VALUES ('gacc', %s, %s, 4, 'CNY', 'preliminary')",
                (f"http://example/gacc-{yr}{m:02d}", date(yr, m, 1)),
            )
        conn.commit()

    out = routine_log.render_status_table(routine_log.compute_status())
    assert "GAPS: hmrc — missing from the published series: 2026-02" in out
    assert "GAPS: gacc" not in out  # structural January, not a gap


# --- Run-level lifecycle (started / completed / error on source='_routine') ---


def test_compute_lifecycle_when_never_started(clean_db):
    lc = routine_log.compute_lifecycle()
    assert lc.last_started_at is None
    assert lc.last_finished_at is None
    assert lc.in_flight is False


def test_compute_lifecycle_marks_in_flight_when_no_completion(clean_db):
    """A 'started' with no later 'completed' / 'error' row → died mid-run."""
    routine_log.log_check(
        routine_log.ROUTINE_LIFECYCLE_SOURCE, "started", notes="scheduled fire",
    )
    lc = routine_log.compute_lifecycle()
    assert lc.last_started_at is not None
    assert lc.in_flight is True
    assert lc.last_finished_at is None


def test_compute_lifecycle_clears_in_flight_after_completed(clean_db):
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "started")
    routine_log.log_check(
        routine_log.ROUTINE_LIFECYCLE_SOURCE, "completed",
        notes="no-op: data_period 2026-02 unchanged",
    )
    lc = routine_log.compute_lifecycle()
    assert lc.in_flight is False
    assert lc.last_finished_result == "completed"
    assert lc.last_finished_error is None


def test_compute_lifecycle_records_explicit_error(clean_db):
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "started")
    routine_log.log_check(
        routine_log.ROUTINE_LIFECYCLE_SOURCE, "error",
        error="orchestrator crashed: psycopg2.OperationalError",
    )
    lc = routine_log.compute_lifecycle()
    assert lc.in_flight is False
    assert lc.last_finished_result == "error"
    assert "OperationalError" in (lc.last_finished_error or "")


def test_compute_lifecycle_in_flight_when_started_after_previous_completion(clean_db):
    """A new 'started' after an earlier completed pair → in-flight again."""
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "started")
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "completed")
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "started")
    lc = routine_log.compute_lifecycle()
    assert lc.in_flight is True


def test_render_status_table_surfaces_in_flight_header(clean_db, test_db_url):
    _seed_releases(test_db_url)
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "started")
    routine_log.log_check(
        "eurostat", "no_change", expectation="none_expected",
        candidate_period=date(2026, 3, 1),
    )
    # No 'completed' — simulates a Routine that died after step 2.

    out = routine_log.render_status_table(
        routine_log.compute_status(),
        routine_log.compute_lifecycle(),
    )
    assert "STARTED" in out  # uppercase in header signals the mid-run failure
    assert "no completion event" in out


def test_render_status_table_surfaces_clean_completion_header(clean_db, test_db_url):
    _seed_releases(test_db_url)
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "started")
    routine_log.log_check(routine_log.ROUTINE_LIFECYCLE_SOURCE, "completed")
    out = routine_log.render_status_table(
        routine_log.compute_status(),
        routine_log.compute_lifecycle(),
    )
    assert "routine fire: started" in out
    assert "(completed)" in out
