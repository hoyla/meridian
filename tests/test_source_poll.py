"""Tests for the release-day fast poller across all three sources.

The GACC-specific behaviour (fast index walk, CN fallback, the original
cadence cases) stays in test_gacc_poll.py. Here: the Eurostat and HMRC
cadences (publisher time zones), the multi-source tick (one notifier call per
tick, the Eurostat → export-cycle follow-up), and the per-source locks.
Network ingest, the export cycle and the notifiers are mocked; the DB is real.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import psycopg2
import pytest

import gacc_cn
import notify
import notify_email
import periodic
import release_calendar as rc
import scrape

UTC = timezone.utc


# --- the pure cadence --------------------------------------------------------

# Eurostat 2026-10 is officially due Wed 16 Dec 2026 (G.3 calendar).
@pytest.mark.parametrize("now,mode", [
    (datetime(2026, 12, 14, 22, 59, tzinfo=UTC), rc.POLL_QUIET),        # 23:59 Brussels on the 14th
    (datetime(2026, 12, 14, 23, 0, tzinfo=UTC), rc.POLL_DROP_WINDOW),   # 00:00 Brussels on the 15th
    (datetime(2026, 12, 16, 10, 0, tzinfo=UTC), rc.POLL_DROP_WINDOW),   # release day, 11:00 CET
    (datetime(2026, 12, 17, 22, 59, tzinfo=UTC), rc.POLL_DROP_WINDOW),
    (datetime(2026, 12, 17, 23, 0, tzinfo=UTC), rc.POLL_LATE),
])
def test_eurostat_window_in_brussels_time(now, mode):
    plan = rc.poll_plan("eurostat", now, date(2026, 9, 1))
    assert plan.candidate == date(2026, 10, 1)
    assert plan.expected == date(2026, 12, 16) and plan.expected_is_official
    assert plan.mode == mode
    assert "Brussels" in plan.describe()


def test_hmrc_window_in_london_time():
    # HMRC 2026-11 is officially due 15 Jan 2027.
    plan = rc.poll_plan("hmrc", datetime(2027, 1, 14, 0, 0, tzinfo=UTC),
                        date(2026, 10, 1))
    assert plan.expected == date(2027, 1, 15)
    assert plan.mode == rc.POLL_DROP_WINDOW
    assert plan.interval == rc.POLL_DROP_INTERVAL
    assert rc.poll_plan("hmrc", datetime(2027, 1, 13, 23, 59, tzinfo=UTC),
                        date(2026, 10, 1)).mode == rc.POLL_QUIET


def test_estimated_dates_open_three_days_early():
    # Eurostat 2026-11 is beyond the hand-entered 2026 calendar → formula.
    plan = rc.poll_plan("eurostat", datetime(2027, 1, 1, 12, tzinfo=UTC),
                        date(2026, 10, 1))
    assert plan.expected_is_official is False
    assert plan.window_opens == plan.expected - timedelta(days=3)


def test_every_probed_source_has_a_poll_cadence():
    assert set(rc.POLL_SOURCES) == set(rc.CALENDARS)
    assert set(rc.POLL_TIMEZONES) == set(rc.CALENDARS)


def test_unknown_source_rejected():
    with pytest.raises(ValueError):
        rc.poll_plan("gacc_bulletin", datetime(2026, 12, 1, tzinfo=UTC), date(2026, 10, 1))


# --- the tick (DB-backed) -----------------------------------------------------

class _FixedDate(date):
    @classmethod
    def today(cls):
        return cls(2026, 12, 16)


@pytest.fixture
def env(clean_db, test_db_url, monkeypatch):
    """Eurostat through 2026-09 (candidate 2026-10, due 16 Dec), HMRC through
    2026-10 (candidate 2026-11, due 15 Jan → quiet on 16 Dec), GACC through
    2026-11 (candidate 2026-12, due ~13 Jan → quiet). Every outward-facing
    step mocked, calls recorded."""
    calls = {"eurostat": 0, "hmrc": 0, "gacc_index": 0, "periodic": 0,
             "gacc_update": 0, "notify": 0, "email": 0, "wa": 0,
             "current": 0, "order": []}
    for source, period in (("eurostat", date(2026, 9, 1)),
                           ("hmrc", date(2026, 10, 1)),
                           ("gacc", date(2026, 11, 1))):
        _seed(test_db_url, source, period)
    monkeypatch.setattr(scrape, "date", _FixedDate)

    def _eurostat(*a, **k):
        calls["eurostat"] += 1
        return scrape.IngestOutcome(status="absent")
    monkeypatch.setattr(scrape, "scrape_eurostat", _eurostat)

    def _hmrc(*a, **k):
        calls["hmrc"] += 1
        return scrape.IngestOutcome(status="empty")
    monkeypatch.setattr(scrape, "scrape_hmrc", _hmrc)

    def _index(*a, **k):
        calls["gacc_index"] += 1
    monkeypatch.setattr(scrape, "scrape_index", _index)
    monkeypatch.setattr(gacc_cn, "probe_cn_express",
                        lambda *a, **k: gacc_cn.CnDiscoveryOutcome(status="no_new"))

    class _Res:
        reason = "fired"
        def summary(self):
            return "periodic: fired"

    def _periodic(**k):
        calls["periodic"] += 1
        calls["order"].append("periodic")
        assert k.get("generate_takes") in (None, False)  # never paid takes
        return _Res()
    monkeypatch.setattr(periodic, "run_periodic", _periodic)

    def _wa():
        calls["wa"] += 1
        return {"filled": []}
    monkeypatch.setattr(scrape, "ensure_world_aggregates_current", _wa)

    def _current(**k):
        # Eurostat's current series: read before the analysers run.
        calls["current"] += 1
        calls["order"].append("current")
        return {"status": "unchanged", "vintage_id": 1, "reason": "test"}
    monkeypatch.setattr(scrape, "ensure_eurostat_current_totals", _current)

    def _gacc_update(**k):
        calls["gacc_update"] += 1
        return _Res()
    monkeypatch.setattr(periodic, "run_gacc_update", _gacc_update)

    def _notify(**k):
        calls["notify"] += 1
        return notify.NotifyResult(posted=False, reason="test")
    monkeypatch.setattr(notify, "notify_new_data", _notify)

    def _email(**k):
        calls["email"] += 1
        return notify_email.EmailResult(sent=False, reason="test")
    monkeypatch.setattr(notify_email, "notify_gacc_email", _email)
    calls["url"] = test_db_url
    return calls


def _seed(url, source, period):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO releases (source, source_url, period, section_number, "
            "currency, release_kind) VALUES (%s, %s, %s, NULL, NULL, NULL)",
            (source, f"http://example/{source}/{period:%Y%m}", period))
        conn.commit()


def _rows(url, source):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT result FROM routine_check_log WHERE source = %s "
                    "ORDER BY id", (source,))
        return [r[0] for r in cur.fetchall()]


RELEASE_MORNING = datetime(2026, 12, 16, 10, 5, tzinfo=UTC)  # 11:05 CET


def test_release_day_checks_only_the_source_that_is_due(env):
    out = scrape.source_poll(now=RELEASE_MORNING)
    assert env["eurostat"] == 1
    assert env["hmrc"] == 0 and env["gacc_index"] == 0
    assert _rows(env["url"], "eurostat") == ["no_change"]
    assert _rows(env["url"], "hmrc") == [] and _rows(env["url"], "gacc") == []
    assert "eurostat-poll: drop_window" in out
    assert "hmrc-poll: quiet" in out and "gacc-poll: quiet" in out
    assert env["notify"] == 1           # one notifier call for the tick
    assert env["email"] == 0            # reporter email follows GACC checks only
    assert env["periodic"] == 0         # nothing new → no export cycle


def test_new_eurostat_month_runs_the_export_cycle_then_notifies(env, monkeypatch):
    def _landed(*a, **k):
        _seed(env["url"], "eurostat", date(2026, 10, 1))
        return scrape.IngestOutcome(status="success", rows=47000)
    monkeypatch.setattr(scrape, "scrape_eurostat", _landed)
    out = scrape.source_poll(now=RELEASE_MORNING)
    assert _rows(env["url"], "eurostat") == ["new_data"]
    assert env["wa"] == 1 and env["periodic"] == 1 and env["notify"] == 1
    assert env["gacc_update"] == 0
    assert "periodic: fired" in out
    # Eurostat's current series is read first, so the new month's EU-27
    # lines are computed against it.
    assert env["order"] == ["current", "periodic"]
    # Candidate has advanced to 2026-11 (formula date mid-Jan) → quiet.
    later = RELEASE_MORNING + timedelta(minutes=15)
    assert "eurostat-poll: quiet" in scrape.source_poll(now=later)


def test_export_cycle_failure_does_not_stop_the_notifier(env, monkeypatch):
    def _landed(*a, **k):
        _seed(env["url"], "eurostat", date(2026, 10, 1))
        return scrape.IngestOutcome(status="success", rows=1)

    def _boom(**k):
        raise RuntimeError("analyser crashed")
    monkeypatch.setattr(scrape, "scrape_eurostat", _landed)
    monkeypatch.setattr(periodic, "run_periodic", _boom)
    out = scrape.source_poll(now=RELEASE_MORNING)
    assert "periodic-run failed: analyser crashed" in out
    assert env["notify"] == 1


def test_a_failed_read_of_eurostats_series_is_reported_and_stops_nothing(env, monkeypatch):
    def _landed(*a, **k):
        _seed(env["url"], "eurostat", date(2026, 10, 1))
        return scrape.IngestOutcome(status="success", rows=1)
    monkeypatch.setattr(scrape, "scrape_eurostat", _landed)
    monkeypatch.setattr(
        scrape, "ensure_eurostat_current_totals",
        lambda **k: {"status": "failed", "error": "HTTP 503", "reason": "test"})
    out = scrape.source_poll(now=RELEASE_MORNING)
    assert env["periodic"] == 1 and env["notify"] == 1
    assert "periodic: fired" in out
    assert ("Eurostat current series: read FAILED — HTTP 503. The EU-27 lines "
            "keep the last version read.") in out


def test_a_crash_in_the_read_of_eurostats_series_stops_nothing(env, monkeypatch):
    def _landed(*a, **k):
        _seed(env["url"], "eurostat", date(2026, 10, 1))
        return scrape.IngestOutcome(status="success", rows=1)

    def _boom(**k):
        raise RuntimeError("tables locked")
    monkeypatch.setattr(scrape, "scrape_eurostat", _landed)
    monkeypatch.setattr(scrape, "ensure_eurostat_current_totals", _boom)
    out = scrape.source_poll(now=RELEASE_MORNING)
    assert env["periodic"] == 1
    assert "Eurostat current series: read FAILED — tables locked" in out


def test_recent_routine_check_holds_the_poller_back(env):
    with psycopg2.connect(env["url"]) as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO routine_check_log (source, checked_at, result) "
                    "VALUES ('eurostat', %s, 'no_change')",
                    (RELEASE_MORNING - timedelta(minutes=3),))
        conn.commit()
    out = scrape.source_poll(now=RELEASE_MORNING)
    assert "eurostat-poll: drop_window, not due until" in out
    assert env["eurostat"] == 0 and env["notify"] == 0


def test_all_quiet_tick_touches_nothing(env):
    scrape.source_poll(now=datetime(2026, 12, 5, 12, tzinfo=UTC))
    assert env["eurostat"] == env["hmrc"] == env["gacc_index"] == 0
    assert env["notify"] == 0


def test_subset_of_sources(env):
    out = scrape.source_poll(["hmrc"], now=RELEASE_MORNING, force=True)
    assert env["hmrc"] == 1 and env["eurostat"] == 0
    assert "eurostat-poll" not in out
    assert _rows(env["url"], "hmrc") == ["no_change"]


def test_yields_to_a_eurostat_probe_already_running(env):
    import db
    holder = db._conn()
    holder.autocommit = True
    try:
        with holder.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(%s)",
                        (scrape.SOURCE_LOCK_KEYS["eurostat"],))
        out = scrape.source_poll(now=RELEASE_MORNING)
    finally:
        holder.close()
    assert "another eurostat probe is already running" in out
    assert env["eurostat"] == 0 and env["notify"] == 0
    assert _rows(env["url"], "eurostat") == []


def test_lock_keys_are_distinct():
    keys = list(scrape.SOURCE_LOCK_KEYS.values())
    assert len(keys) == len(set(keys))
    assert scrape.GACC_WALK_LOCK_KEY == scrape.SOURCE_LOCK_KEYS["gacc"]
