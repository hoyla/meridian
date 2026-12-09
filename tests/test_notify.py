"""Tests for notify — Google Chat new-data alerts.

The transport (post_to_chat) is exercised with httpx mocked; the trigger /
watermark / idempotency logic runs against the live test DB (same pattern as
test_routine_log). The two subtle guarantees under test:

  * the trigger reads routine_check_log, so a GACC/HMRC-only run (no Eurostat
    export) still notifies — the whole reason we don't hang off the export; and
  * a successful post advances a high-water mark, so re-running is a no-op,
    while a *failed* post leaves the mark put so the next run retries.
"""
from __future__ import annotations

from datetime import date

import pytest

import notify
import routine_log


# --- transport (no DB) -------------------------------------------------------


class _FakeResponse:
    def __init__(self, raises: Exception | None = None):
        self._raises = raises

    def raise_for_status(self) -> None:
        if self._raises is not None:
            raise self._raises


def test_post_to_chat_noop_without_webhook(monkeypatch):
    monkeypatch.delenv(notify.WEBHOOK_ENV, raising=False)
    # No env var and no explicit url → harmless no-op, returns False.
    assert notify.post_to_chat("hi") is False


def test_post_to_chat_posts_and_returns_true(monkeypatch):
    captured = {}

    def fake_post(url, json, timeout):
        captured["url"] = url
        captured["json"] = json
        return _FakeResponse()

    monkeypatch.setattr(notify.httpx, "post", fake_post)
    ok = notify.post_to_chat("*hello*", webhook_url="https://chat.example/x")
    assert ok is True
    assert captured["url"] == "https://chat.example/x"
    assert captured["json"] == {"text": "*hello*"}


def test_post_to_chat_swallows_transport_error(monkeypatch):
    def fake_post(url, json, timeout):
        return _FakeResponse(raises=RuntimeError("503"))

    monkeypatch.setattr(notify.httpx, "post", fake_post)
    # raise_for_status blows up inside → caught → False, never propagates.
    assert notify.post_to_chat("x", webhook_url="https://chat.example/x") is False


# --- trigger / watermark / idempotency (live test DB) ------------------------


@pytest.fixture
def stub_post(monkeypatch):
    """Replace post_to_chat with a recorder; default success. Set
    `stub_post.ok = False` to simulate a failed send."""
    calls: list[str] = []

    def _stub(text, *, webhook_url=None, timeout=notify.POST_TIMEOUT_SECONDS):
        calls.append(text)
        return _stub.ok

    _stub.ok = True
    _stub.calls = calls
    monkeypatch.setattr(notify, "post_to_chat", _stub)
    return _stub


def test_no_post_when_nothing_new(clean_db, stub_post):
    res = notify.notify_new_data()
    assert res.posted is False
    assert "no new data" in res.reason
    assert stub_post.calls == []


def test_posts_on_new_data_and_writes_watermark(clean_db, test_db_url, stub_post):
    routine_log.log_check(
        "eurostat", "new_data", expectation="due",
        candidate_period=date(2026, 4, 1), notes="ingested 159260 raw rows for 2026-04",
    )
    res = notify.notify_new_data()

    assert res.posted is True
    assert len(stub_post.calls) == 1
    assert "Eurostat" in stub_post.calls[0]
    # A _notify completed row (the watermark + audit trail) was written.
    import psycopg2
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT result, notes FROM routine_check_log WHERE source = %s",
            (notify.NOTIFY_SOURCE,),
        )
        rows = cur.fetchall()
    assert rows == [("completed", "posted: Eurostat")]


def test_gacc_only_run_still_notifies(clean_db, stub_post):
    """The core requirement: GACC brings new data with no Eurostat advance and
    no export — the alert must still fire (and carry no briefing line)."""
    routine_log.log_check("gacc", "new_data", notes="fetched 2 new releases")
    res = notify.notify_new_data()

    assert res.posted is True
    msg = stub_post.calls[0]
    assert "GACC" in msg
    assert "fetched 2 new releases" in msg
    assert "fresh briefing" not in msg  # no periodic_run_log export → no briefing line


def test_idempotent_second_call_is_noop(clean_db, stub_post):
    routine_log.log_check("hmrc", "new_data", notes="ingested 38236 raw rows for 2026-04")

    first = notify.notify_new_data()
    assert first.posted is True

    # Same data, no new rows since the watermark → nothing to post.
    second = notify.notify_new_data()
    assert second.posted is False
    assert "no new data" in second.reason
    assert len(stub_post.calls) == 1  # posted exactly once across both calls


def test_failed_post_does_not_advance_watermark(clean_db, test_db_url, stub_post):
    routine_log.log_check("gacc", "new_data", notes="fetched 1 new release")
    stub_post.ok = False  # simulate Google Chat being unreachable

    failed = notify.notify_new_data()
    assert failed.posted is False
    assert "retry" in failed.reason

    # An _notify *error* row was written, but no *completed* — so the mark
    # didn't advance.
    import psycopg2
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT result FROM routine_check_log WHERE source = %s",
            (notify.NOTIFY_SOURCE,),
        )
        assert cur.fetchall() == [("error",)]

    # Next run (chat back up) retries the same data and posts.
    stub_post.ok = True
    retry = notify.notify_new_data()
    assert retry.posted is True
    assert len(stub_post.calls) == 2


def test_dry_run_builds_message_without_posting(clean_db, test_db_url, stub_post):
    routine_log.log_check("eurostat", "new_data", candidate_period=date(2026, 4, 1),
                          notes="ingested rows")
    res = notify.notify_new_data(dry_run=True)

    assert res.posted is False
    assert "dry-run" in res.reason
    assert res.message and "Eurostat" in res.message
    assert stub_post.calls == []  # nothing sent

    # No watermark written on a dry run.
    import psycopg2
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM routine_check_log WHERE source = %s",
            (notify.NOTIFY_SOURCE,),
        )
        assert cur.fetchone()[0] == 0


def test_message_includes_export_line_when_briefing_written(clean_db, stub_post):
    """When a periodic-run wrote an export this cycle, the alert carries the
    briefing period + bundle path."""
    routine_log.log_check("eurostat", "new_data", candidate_period=date(2026, 4, 1),
                          notes="ingested rows")
    import periodic_run_log
    periodic_run_log.log_run(
        action_taken=True,
        reason="new export written for data_period 2026-04",
        data_period=date(2026, 4, 1),
        findings_path="exports/2026-06-16-0841/02_Findings.md",
        analyser_counts=None,
        duration_ms=1000,
        forced=False,
        skip_llm=False,
    )
    notify.notify_new_data()
    msg = stub_post.calls[0]
    assert "fresh briefing" in msg
    assert "2026-04" in msg
    assert "exports/2026-06-16-0841/02_Findings.md" in msg


def test_message_includes_gacc_page_line_and_export_ignores_gacc_rows(
        clean_db, stub_post):
    """When the GACC-track cycle acted this run, the alert carries the
    tab-labelled GACC-only page line — and the gacc row must NOT masquerade
    as a fresh briefing (the export enrichment is track-scoped to main)."""
    routine_log.log_check("gacc", "new_data", notes="new period ingested")
    import periodic_run_log
    periodic_run_log.log_run(
        action_taken=True,
        reason="new GACC period 2026-06-01 recorded",
        data_period=date(2026, 6, 1),
        findings_path=None,
        track="gacc",
    )
    notify.notify_new_data()
    msg = stub_post.calls[0]
    assert "GACC-only (Jun 2026)" in msg
    assert "New GACC month" in msg
    assert "fresh briefing" not in msg  # gacc row is not a main-track export


def test_gacc_refresh_line_reads_quiet(clean_db, stub_post):
    routine_log.log_check("gacc", "new_data", notes="second currency release")
    import periodic_run_log
    periodic_run_log.log_run(
        action_taken=True,
        reason="refreshed already-published GACC period 2026-06-01",
        data_period=date(2026, 6, 1),
        findings_path=None,
        track="gacc",
    )
    notify.notify_new_data()
    msg = stub_post.calls[0]
    assert "quietly refreshed" in msg
    assert "GACC-only (Jun 2026)" in msg


def test_posts_on_newly_overdue_source(clean_db, stub_post):
    """A source that has just gone overdue (past its scheduled date, nothing
    seen) fires an alert even with no new data this run."""
    routine_log.log_check("hmrc", "no_change", expectation="due",
                          candidate_period=date(2026, 3, 1), notes="not published yet")
    routine_log.log_check("hmrc", "no_change", expectation="overdue",
                          candidate_period=date(2026, 3, 1), notes="not published yet")
    res = notify.notify_new_data()
    assert res.posted is True
    msg = stub_post.calls[0]
    assert "overdue" in msg.lower()
    assert "HMRC" in msg
    assert "2026-03" in msg


def test_overdue_does_not_refire_while_still_overdue(clean_db, stub_post):
    """One alert per overdue spell: a later probe with the source still overdue
    (already alerted) must not post again."""
    routine_log.log_check("hmrc", "no_change", expectation="due",
                          candidate_period=date(2026, 3, 1))
    routine_log.log_check("hmrc", "no_change", expectation="overdue",
                          candidate_period=date(2026, 3, 1))
    assert notify.notify_new_data().posted is True
    # Another day, still overdue — must not re-alert.
    routine_log.log_check("hmrc", "no_change", expectation="overdue",
                          candidate_period=date(2026, 3, 1))
    second = notify.notify_new_data()
    assert second.posted is False
    assert len(stub_post.calls) == 1


def test_late_arrival_reports_as_new_data_not_overdue(clean_db, stub_post):
    """A release that finally lands logs new_data × overdue — reported by the
    new-data path, not as an overdue alert."""
    routine_log.log_check("hmrc", "no_change", expectation="overdue",
                          candidate_period=date(2026, 3, 1))
    routine_log.log_check("hmrc", "new_data", expectation="overdue",
                          candidate_period=date(2026, 3, 1),
                          notes="ingested 38935 raw rows for 2026-03")
    res = notify.notify_new_data()
    assert res.posted is True
    msg = stub_post.calls[0]
    assert "new trade data" in msg
    assert "ingested 38935" in msg
    assert "source release overdue" not in msg


def test_posts_on_newly_errored_source(clean_db, stub_post):
    """A source whose probe has just entered an error state (a release held back
    by a failed ingest) fires an alert even with no new data this run — the
    error message is surfaced verbatim so the reason is visible in chat."""
    routine_log.log_check("gacc", "no_change", notes="walked indexes, no new releases")
    routine_log.log_check(
        "gacc", "error", candidate_period=date(2026, 6, 1),
        notes="held back 1 release(s) this walk",
        error="GACC section 4 parse failed the plausibility floor "
              "(CNY, 2026-06-01): only 3 top-level partners parsed",
    )
    res = notify.notify_new_data()
    assert res.posted is True
    msg = stub_post.calls[0]
    assert "held back" in msg.lower()
    assert "GACC" in msg
    assert "plausibility floor" in msg
    assert "2026-06" in msg


def test_error_does_not_refire_while_still_erroring(clean_db, stub_post):
    """One alert per error spell: a later probe still erroring must not re-post
    (mirrors the overdue-spell behaviour)."""
    routine_log.log_check("gacc", "no_change")
    routine_log.log_check("gacc", "error", notes="held back 1 release(s) this walk")
    assert notify.notify_new_data().posted is True
    # Another run, still failing — must not re-alert.
    routine_log.log_check("gacc", "error", notes="held back 1 release(s) this walk")
    second = notify.notify_new_data()
    assert second.posted is False
    assert len(stub_post.calls) == 1


# ---------------------------------------------------------------------------
# CN-blocked alerts (Luke, 2026-08-07). The GACC probe can end a run in a
# state that is neither new data nor an error but still needs a human: the
# Chinese site has published the month and we can't pull the bytes. Before
# this it logged a plain `no_change` and the Space stayed silent through
# exactly the window where acting was worth anything.
# ---------------------------------------------------------------------------

def test_posts_when_cn_is_published_but_bytes_are_unfetchable(clean_db, stub_post):
    routine_log.log_check("gacc", "no_change", notes="walked indexes, no new releases")
    routine_log.log_check(
        "gacc", "no_change", candidate_period=date(2026, 7, 1),
        notes=("walked indexes, no new releases; CN Express for 2026-07 is "
               "published upstream (6 table(s)) with no direct xls"),
        signal=routine_log.SIGNAL_CN_PUBLISHED_AWAITING_BYTES,
    )
    res = notify.notify_new_data()
    assert res.posted is True
    msg = stub_post.calls[0]
    assert "action needed" in msg.lower()
    assert "2026-07" in msg
    # Must carry the remediation, not just the diagnosis.
    assert "gacc_cn.py bridge" in msg
    assert "real browser" in msg


def test_challenged_alone_no_longer_pings(clean_db, stub_post):
    """2026-12-09: from the operator's machine `cn_challenged` is the steady
    state, so its once-per-spell alert fired once (August 2026) and then
    never again, leaving drop day silent. It is still logged, but the alert
    now comes from the calendar (`cn_release_due`) instead."""
    routine_log.log_check("gacc", "no_change")
    routine_log.log_check(
        "gacc", "no_change", candidate_period=date(2026, 7, 1),
        notes="walked indexes, no new releases; CN index behind the JS-challenge WAF",
        signal=routine_log.SIGNAL_CN_CHALLENGED,
    )
    assert notify.notify_new_data().posted is False
    assert stub_post.calls == []


def test_posts_on_drop_day_when_blind_to_the_chinese_site(clean_db, stub_post):
    routine_log.log_check("gacc", "no_change",
                          signal=routine_log.SIGNAL_CN_CHALLENGED)
    routine_log.log_check(
        "gacc", "no_change", expectation="due",
        candidate_period=date(2026, 11, 1),
        signal=routine_log.SIGNAL_CN_RELEASE_DUE,
    )
    res = notify.notify_new_data()
    assert res.posted is True
    msg = stub_post.calls[0]
    assert "action needed" in msg.lower()
    assert "2026-11" in msg
    assert "8 Dec 2026" in msg            # the scheduled date, from the calendar
    assert "harvest-ingest" in msg        # the remediation, not just the diagnosis
    assert "real browser" in msg


def test_drop_day_alert_fires_once_then_again_next_month(clean_db, stub_post):
    def _run(signal, period=date(2026, 11, 1)):
        routine_log.log_check("gacc", "no_change", candidate_period=period,
                              signal=signal)
        return notify.notify_new_data().posted

    assert _run(routine_log.SIGNAL_CN_CHALLENGED) is False
    assert _run(routine_log.SIGNAL_CN_RELEASE_DUE) is True
    assert _run(routine_log.SIGNAL_CN_RELEASE_DUE) is False   # same spell
    # English lands; back to the blind steady state — silent.
    assert _run(routine_log.SIGNAL_CN_CHALLENGED, date(2026, 12, 1)) is False
    # Next month's drop day pings again.
    assert _run(routine_log.SIGNAL_CN_RELEASE_DUE, date(2026, 12, 1)) is True
    assert len(stub_post.calls) == 2


def test_blocked_does_not_refire_while_still_blocked(clean_db, stub_post):
    """One alert per spell — the GACC probe runs twice daily and a release can
    sit unfetchable for a week; re-firing would train the reader to ignore it."""
    routine_log.log_check("gacc", "no_change")
    routine_log.log_check(
        "gacc", "no_change",
        signal=routine_log.SIGNAL_CN_PUBLISHED_AWAITING_BYTES)
    assert notify.notify_new_data().posted is True
    routine_log.log_check(
        "gacc", "no_change",
        signal=routine_log.SIGNAL_CN_PUBLISHED_AWAITING_BYTES)
    second = notify.notify_new_data()
    assert second.posted is False
    assert len(stub_post.calls) == 1


def test_escalation_from_due_to_published_refires(clean_db, stub_post):
    """Spells are per-signal: 'it's scheduled' → 'it's out, go get it' is new
    information and must ping, not be swallowed as a continuation."""
    routine_log.log_check("gacc", "no_change")
    routine_log.log_check("gacc", "no_change",
                          signal=routine_log.SIGNAL_CN_RELEASE_DUE)
    assert notify.notify_new_data().posted is True
    routine_log.log_check(
        "gacc", "no_change",
        signal=routine_log.SIGNAL_CN_PUBLISHED_AWAITING_BYTES)
    assert notify.notify_new_data().posted is True
    assert len(stub_post.calls) == 2
    assert "gacc_cn.py bridge" in stub_post.calls[1]


def test_quiet_day_still_posts_nothing(clean_db, stub_post):
    # The guard that keeps the new column from turning every run into a ping.
    routine_log.log_check("gacc", "no_change", notes="walked indexes, no new releases")
    assert notify.notify_new_data().posted is False
    assert stub_post.calls == []


def test_log_check_rejects_an_unknown_signal(clean_db):
    with pytest.raises(ValueError):
        routine_log.log_check("gacc", "no_change", signal="not_a_real_signal")
