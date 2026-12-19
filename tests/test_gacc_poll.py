"""Tests for the GACC drop-day fast poller.

Two layers:
- `release_calendar.gacc_poll_plan` — the pure cadence (no DB): when is a
  check worth making, keyed on the expected publication date in Beijing time.
- `scrape.gacc_poll` — the tick: gating against the last routine_check_log
  row, the fast (live-index-only) walk, the walk lock, and the follow-ups
  (GACC update on new data, Chat notifier after any real check). Network
  ingest, the update track and the notifier are mocked; the DB is real.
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


def _bj(y, m, d, hh=12, mm=0) -> datetime:
    """A Beijing wall-clock instant."""
    return datetime(y, m, d, hh, mm, tzinfo=rc.BEIJING)


# --- the pure cadence --------------------------------------------------------

# Latest in DB = 2026-10 → candidate 2026-11, official date 8 Dec 2026
# (公告2025年第240号). Official → window opens the day before.
@pytest.mark.parametrize("now,mode", [
    (_bj(2026, 12, 6, 23, 59), rc.POLL_QUIET),
    (_bj(2026, 12, 7, 0, 0), rc.POLL_DROP_WINDOW),   # day before
    (_bj(2026, 12, 8, 9, 30), rc.POLL_DROP_WINDOW),  # drop morning
    (_bj(2026, 12, 9, 23, 59), rc.POLL_DROP_WINDOW), # day after (EN lag)
    (_bj(2026, 12, 10, 0, 0), rc.POLL_LATE),
    (_bj(2027, 1, 7, 12), rc.POLL_LATE),             # day 30
    (_bj(2027, 1, 8, 12), rc.POLL_QUIET),            # structural, not polling's job
])
def test_official_date_window(now, mode):
    plan = rc.gacc_poll_plan(now, date(2026, 10, 1))
    assert plan.mode == mode
    assert plan.candidate == date(2026, 11, 1)
    assert plan.expected == date(2026, 12, 8)
    assert plan.expected_is_official is True
    want = {rc.POLL_QUIET: None,
            rc.POLL_DROP_WINDOW: rc.GACC_POLL_DROP_INTERVAL,
            rc.POLL_LATE: rc.GACC_POLL_LATE_INTERVAL}[mode]
    assert plan.interval == want


def test_window_is_read_in_beijing_time():
    # 16:30 UTC on 6 Dec is 00:30 on 7 Dec in Beijing — window already open,
    # although it's still the 6th in London.
    now = datetime(2026, 12, 6, 16, 30, tzinfo=UTC)
    assert rc.gacc_poll_plan(now, date(2026, 10, 1)).mode == rc.POLL_DROP_WINDOW
    now = datetime(2026, 12, 6, 15, 59, tzinfo=UTC)
    assert rc.gacc_poll_plan(now, date(2026, 10, 1)).mode == rc.POLL_QUIET


def test_estimated_date_opens_earlier():
    # Latest = 2026-11 → candidate 2026-12, a quarter-end month with no 2027
    # calendar yet → formula 13 Jan 2027, estimated → open three days early.
    plan = rc.gacc_poll_plan(_bj(2027, 1, 10, 0, 0), date(2026, 11, 1))
    assert plan.expected == date(2027, 1, 13)
    assert plan.expected_is_official is False
    assert plan.window_opens == date(2027, 1, 10)
    assert plan.mode == rc.POLL_DROP_WINDOW
    assert rc.gacc_poll_plan(_bj(2027, 1, 9, 23, 59),
                             date(2026, 11, 1)).mode == rc.POLL_QUIET


def test_january_candidate_keys_on_combined_jan_feb_release():
    # Latest = 2026-12 → candidate 2027-01, which GACC folds into the Jan+Feb
    # release on February's schedule (formula ~8 Mar). No polling in February.
    plan = rc.gacc_poll_plan(_bj(2027, 2, 9), date(2026, 12, 1))
    assert plan.expected == date(2027, 3, 8)
    assert plan.mode == rc.POLL_QUIET


def test_empty_db_is_quiet():
    plan = rc.gacc_poll_plan(_bj(2026, 12, 8), None)
    assert plan.mode == rc.POLL_QUIET and plan.candidate is None


def test_naive_datetime_rejected():
    with pytest.raises(ValueError):
        rc.gacc_poll_plan(datetime(2026, 12, 8, 2, 0), date(2026, 10, 1))


def test_fast_walk_indexes():
    current = scrape.SEED_INDEXES[0][0]
    assert scrape._gacc_fast_walk_indexes(date(2026, 11, 1), date(2026, 12, 8)) == [current]
    # December's data published in January: also its year archive.
    assert scrape._gacc_fast_walk_indexes(date(2026, 12, 1), date(2027, 1, 13)) == [
        current, current.replace("preliminary.html", "preliminary2026.html")]


# --- the tick (DB-backed) -----------------------------------------------------

@pytest.fixture
def poll_env(clean_db, test_db_url, monkeypatch):
    """Seed GACC through 2026-10 (candidate 2026-11, expected 8 Dec) and mock
    every outward-facing step, recording calls."""
    calls = {"index": [], "update": 0, "notify": 0, "email": 0, "full_walk": 0}
    _seed(test_db_url, date(2026, 10, 1))
    monkeypatch.setattr(gacc_cn, "probe_cn_express",
                        lambda *a, **k: gacc_cn.CnDiscoveryOutcome(status="no_new"))
    monkeypatch.setattr(scrape, "scrape_index",
                        lambda url, **k: calls["index"].append(url))

    def _full(*a, **k):
        calls["full_walk"] += 1
    monkeypatch.setattr(scrape, "run_scrape", _full)

    class _Upd:
        reason = "fired"
        def summary(self):
            return "gacc-update: fired"

    def _update(**k):
        calls["update"] += 1
        return _Upd()
    monkeypatch.setattr(periodic, "run_gacc_update", _update)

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


def _seed(url, period):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO releases (source, source_url, period, section_number, "
            "currency, release_kind) VALUES ('gacc', %s, %s, NULL, NULL, NULL)",
            (f"http://example/gacc/{period:%Y%m}", period))
        conn.commit()


def _log_check_at(url, when, result="no_change"):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO routine_check_log (source, checked_at, result) "
                    "VALUES ('gacc', %s, %s)", (when, result))
        conn.commit()


def _gacc_rows(url):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT result, notes FROM routine_check_log "
                    "WHERE source = 'gacc' ORDER BY id")
        return cur.fetchall()


def test_quiet_tick_touches_nothing(poll_env):
    out = scrape.gacc_poll(now=_bj(2026, 11, 25))
    assert out.startswith("gacc-poll: quiet")
    assert poll_env["index"] == [] and poll_env["notify"] == 0
    assert poll_env["email"] == 0
    assert _gacc_rows(poll_env["url"]) == []


def test_drop_window_tick_walks_live_index_only_and_notifies(poll_env):
    out = scrape.gacc_poll(now=_bj(2026, 12, 8, 9, 0))
    assert poll_env["index"] == [scrape.SEED_INDEXES[0][0]]
    assert poll_env["full_walk"] == 0
    rows = _gacc_rows(poll_env["url"])
    assert len(rows) == 1 and rows[0][0] == "no_change"
    assert "fast poll (live index only)" in rows[0][1]
    assert poll_env["update"] == 0          # nothing new → no update run
    assert poll_env["notify"] == 1          # alerts still get their chance
    assert "drop_window" in out


def test_recent_check_within_interval_is_not_repeated(poll_env):
    now = _bj(2026, 12, 8, 9, 0)
    _log_check_at(poll_env["url"], now - timedelta(minutes=4))
    out = scrape.gacc_poll(now=now)
    assert "not due until" in out
    assert poll_env["index"] == []
    # …but a Routine check 11 minutes ago doesn't hold the poller back.
    _log_check_at(poll_env["url"], now - timedelta(minutes=11))
    with psycopg2.connect(poll_env["url"]) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM routine_check_log WHERE checked_at > %s",
                    (now - timedelta(minutes=5),))
        conn.commit()
    scrape.gacc_poll(now=now)
    assert poll_env["index"] == [scrape.SEED_INDEXES[0][0]]


def test_late_mode_polls_hourly(poll_env):
    now = _bj(2026, 12, 12, 9, 0)
    _log_check_at(poll_env["url"], now - timedelta(minutes=30))
    assert "not due until" in scrape.gacc_poll(now=now)
    _log_check_at(poll_env["url"], now - timedelta(minutes=61))
    with psycopg2.connect(poll_env["url"]) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM routine_check_log WHERE checked_at > %s",
                    (now - timedelta(minutes=35),))
        conn.commit()
    assert "late" in scrape.gacc_poll(now=now)
    assert len(poll_env["index"]) == 1


def test_new_data_runs_the_gacc_update_then_notifies(poll_env, monkeypatch):
    monkeypatch.setattr(scrape, "scrape_index",
                        lambda url, **k: _seed(poll_env["url"], date(2026, 11, 1)))
    out = scrape.gacc_poll(now=_bj(2026, 12, 8, 10, 30))
    assert _gacc_rows(poll_env["url"])[-1][0] == "new_data"
    assert poll_env["update"] == 1 and poll_env["notify"] == 1
    assert poll_env["email"] == 1           # reporters hear within the tick
    assert "gacc-update: fired" in out
    # Next tick: the candidate has advanced to 2026-12 (Jan 2027) → quiet.
    assert scrape.gacc_poll(now=_bj(2026, 12, 8, 10, 45)).startswith("gacc-poll: quiet")


def _seed_table(url, period, section, currency):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO releases (source, source_url, period, section_number, "
            "currency, release_kind) VALUES ('gacc', %s, %s, %s, %s, 'preliminary')",
            (f"http://example/gacc/{period:%Y%m}/s{section}/{currency}",
             period, section, currency))
        conn.commit()


def _checks_happened_at(url, when):
    """log_check stamps rows with the real clock; the tick under test runs at
    a simulated time. Move the rows there so the next tick's interval test
    reads them as the previous tick's."""
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("UPDATE routine_check_log SET checked_at = %s "
                    "WHERE source = 'gacc'", (when,))
        conn.commit()


def test_a_headline_page_alone_does_not_end_the_drop_window(poll_env, monkeypatch):
    """GACC's headline totals table (section 1, parsed since 2026-12-16)
    stored before the by-country table. It is new data, and the log line
    says what is and is not held. The month has not arrived, so the poller
    keeps polling for it; it goes quiet only once the by-country table is
    in. (Before the rule, the headline page moved the newest month on, the
    poller went quiet, and the by-country table waited for the next Routine
    fire.)"""
    url, november = poll_env["url"], date(2026, 11, 1)
    walks = []

    def _headline_lands(index_url, **k):
        walks.append("headline")
        _seed_table(url, november, 1, "USD")
    monkeypatch.setattr(scrape, "scrape_index", _headline_lands)
    t1 = _bj(2026, 12, 8, 10, 30)
    scrape.gacc_poll(now=t1)
    result, notes = _gacc_rows(url)[-1]
    assert result == "new_data"
    assert ("for 2026-11 only the headline totals table is held so far: "
            "the by-country table is still to come") in notes
    assert poll_env["update"] == 1      # the track gets its quiet refresh
    assert scrape._latest_release_period("gacc") == date(2026, 10, 1)
    _checks_happened_at(url, t1)

    # Fifteen minutes on: still the drop window for November, and it walks.
    def _nothing_new(index_url, **k):
        walks.append("nothing")
    monkeypatch.setattr(scrape, "scrape_index", _nothing_new)
    t2 = _bj(2026, 12, 8, 10, 45)
    out = scrape.gacc_poll(now=t2)
    assert "drop_window" in out and "quiet" not in out
    assert walks == ["headline", "nothing"]
    assert _gacc_rows(url)[-1][0] == "no_change"
    _checks_happened_at(url, t2)

    # The by-country table lands: November has arrived.
    def _by_country_lands(index_url, **k):
        walks.append("by_country")
        _seed_table(url, november, 4, "CNY")
    monkeypatch.setattr(scrape, "scrape_index", _by_country_lands)
    t3 = _bj(2026, 12, 8, 11, 0)
    scrape.gacc_poll(now=t3)
    result, notes = _gacc_rows(url)[-1]
    assert result == "new_data" and "headline totals" not in notes
    assert poll_env["update"] == 2
    assert scrape._latest_release_period("gacc") == november
    assert scrape.gacc_poll(now=_bj(2026, 12, 8, 11, 15)).startswith("gacc-poll: quiet")


def test_a_headline_page_after_the_by_country_table_is_plain_new_data(poll_env, monkeypatch):
    """The usual order when the two are not stored in one walk (the Chinese
    site's by-country table first, the English headline page later): new
    data, no note, and the month stays arrived."""
    url, november = poll_env["url"], date(2026, 11, 1)
    _seed_table(url, november, 4, "CNY")
    monkeypatch.setattr(scrape, "scrape_index",
                        lambda index_url, **k: _seed_table(url, november, 1, "USD"))
    scrape.gacc_poll(now=_bj(2026, 12, 8, 10, 30), force=True)
    result, notes = _gacc_rows(url)[-1]
    assert result == "new_data" and "headline totals" not in notes
    assert poll_env["update"] == 1
    assert scrape._latest_release_period("gacc") == november


def test_force_ignores_cadence(poll_env):
    scrape.gacc_poll(now=_bj(2026, 11, 25), force=True)
    assert poll_env["index"] == [scrape.SEED_INDEXES[0][0]]


def test_yields_to_a_walk_already_running(poll_env, monkeypatch):
    import db
    holder = db._conn()
    holder.autocommit = True
    try:
        with holder.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(%s)", (scrape.GACC_WALK_LOCK_KEY,))
        out = scrape.gacc_poll(now=_bj(2026, 12, 8, 9, 0))
    finally:
        holder.close()
    assert "another GACC walk is already running" in out
    assert poll_env["index"] == [] and poll_env["notify"] == 0
    assert poll_env["email"] == 0
    assert _gacc_rows(poll_env["url"]) == []


def test_optional_year_archive_failure_is_tolerated(poll_env, monkeypatch):
    # Candidate 2026-12 polled in January 2027: the 2026 archive may not
    # exist yet. Its 404 must not turn the check into an error.
    _seed(poll_env["url"], date(2026, 11, 1))

    def _idx(url, **k):
        poll_env["index"].append(url)
        if "preliminary2026" in url:
            raise RuntimeError("404")
    monkeypatch.setattr(scrape, "scrape_index", _idx)
    monkeypatch.setattr(scrape, "date", _FixedDate)
    scrape.gacc_poll(now=_bj(2027, 1, 13, 10, 0))
    assert len(poll_env["index"]) == 2
    assert _gacc_rows(poll_env["url"])[-1][0] == "no_change"


class _FixedDate(date):
    @classmethod
    def today(cls):
        return cls(2027, 1, 13)
