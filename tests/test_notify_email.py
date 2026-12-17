"""Tests for notify_email — reporter email on a new GACC month.

The message builder is pure. Trigger / idempotency / retry / staleness run
against the live test DB (same pattern as test_notify); the Gmail transport is
replaced by an injected sender, so nothing leaves the machine.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import psycopg2
import pytest

import notify_email

TO = "reporters@example.org"
NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
SEEN = NOW - timedelta(hours=3)


class Sender:
    def __init__(self):
        self.calls: list[tuple[str, str, str]] = []
        self.fail = False

    def __call__(self, recipient, subject, body):
        self.calls.append((recipient, subject, body))
        if self.fail:
            raise RuntimeError("smtp down")
        return f"msg-{len(self.calls)}"


def _insert_release(dburl, url, *, period=date(2026, 11, 1), section=4,
                    currency="CNY", first_seen=SEEN, excel=None, snap=True):
    with psycopg2.connect(dburl) as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO releases (source, section_number, currency,
                   release_kind, period, title, source_url, excel_url,
                   publication_date, first_seen_at)
               VALUES ('gacc', %s, %s, 'preliminary', %s, %s, %s, %s, %s, %s)
               RETURNING id""",
            (section, currency, period, f"Section {section} {currency}", url,
             excel, period + timedelta(days=37), first_seen),
        )
        rid = cur.fetchone()[0]
        if snap:
            cur.execute("INSERT INTO scrape_runs (source_url, status) "
                        "VALUES (%s, 'success') RETURNING id", (url,))
            run = cur.fetchone()[0]
            cur.execute(
                """INSERT INTO source_snapshots (scrape_run_id, url,
                       content_sha256, content_bytes, fetched_at)
                   VALUES (%s, %s, %s, %s, %s)""",
                (run, url, "ab" * 32, b"x", first_seen),
            )
    return rid


@pytest.fixture
def db(clean_db, test_db_url):
    return test_db_url


def _rows(test_db_url):
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT result, event_key, release_ids, body_sha256 "
                    "FROM notification_sends ORDER BY id")
        return cur.fetchall()


# --- pure builder ------------------------------------------------------------

def _rel(**kw):
    base = dict(
        id=7, section_number=4, currency="CNY", release_kind="preliminary",
        title="T", source_url="https://gacc/p", excel_url="https://gacc/x.xls",
        publication_date=date(2026, 12, 8), first_seen_at=SEEN,
        snapshots=(notify_email.SnapshotRef("https://gacc/p", "f" * 64, SEEN),),
    )
    base.update(kw)
    return notify_email.ReleaseRow(**base)


def test_build_email_one_line_per_release_with_links():
    subject, body = notify_email.build_email(
        date(2026, 11, 1), [_rel(), _rel(id=8, currency="USD",
                                         source_url="https://gacc/q",
                                         excel_url=None)], None)
    assert subject == "Meridian: GACC figures for November 2026 are in"
    assert ("* Section 4, CNY, preliminary, published 08 Dec 2026: "
            "https://gacc/p (spreadsheet: https://gacc/x.xls)") in body
    assert "* Section 4, USD, preliminary, published 08 Dec 2026: https://gacc/q\n" in body
    # Provenance detail lives in notification_sends, not the inbox.
    assert "f" * 64 not in body and "release id" not in body
    assert "have not yet run" in body
    assert "Meridian keeps a dated copy" in body
    assert "run.app" not in body  # no portal link


def test_build_email_no_snapshot_claim_without_snapshots():
    _, body = notify_email.build_email(
        date(2026, 11, 1), [_rel(snapshots=())], None)
    assert "dated copy" not in body


def test_analysis_line_counts_only_new_findings():
    run = notify_email.AnalysisRun(
        invoked_at=SEEN, reason="new period",
        counts={
            "gacc_aggregate_yoy_export": {"emitted": 8000,
                                          "confirmed_existing": 7900,
                                          "inserted_new": 100},
            "gacc_commodity_yoy_import": {"emitted": 956, "inserted_new": 25},
            "fx_refresh": {"inserted_new": 99},  # non-gacc key ignored
        },
    )
    line = notify_email._analysis_line(run)
    assert "125 new findings" in line
    assert "8000" not in line and "7900" not in line


def test_analysis_line_reports_nothing_new_explicitly():
    run = notify_email.AnalysisRun(
        invoked_at=SEEN, reason="new period",
        counts={"gacc_aggregate_yoy_export": {"emitted": 500,
                                              "inserted_new": 0}},
    )
    assert "flagged nothing new" in notify_email._analysis_line(run)


# --- trigger / idempotency (live test DB) ------------------------------------

def test_no_recipient_is_noop(monkeypatch):
    monkeypatch.delenv(notify_email.RECIPIENT_ENV, raising=False)
    sender = Sender()
    res = notify_email.notify_gacc_email(sender=sender)
    assert res.sent is False and sender.calls == []


def test_sends_once_per_month_across_currencies(db):
    rid1 = _insert_release(db, "https://gacc/cny")
    sender = Sender()
    first = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert first.sent is True
    assert len(sender.calls) == 1

    # Re-run: no-op.
    again = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert again.sent is False and "already emailed" in again.reason

    # The USD release for the same month lands: still no second email.
    _insert_release(db, "https://gacc/usd", currency="USD")
    third = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert third.sent is False
    assert len(sender.calls) == 1

    rows = _rows(db)
    assert [(r[0], r[1], r[2]) for r in rows] == [
        ("sent", "gacc:new_period:2026-11", [rid1])]


def test_new_month_sends_again(db):
    _insert_release(db, "https://gacc/oct", period=date(2026, 10, 1))
    sender = Sender()
    notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    _insert_release(db, "https://gacc/nov", period=date(2026, 11, 1))
    res = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert res.sent is True
    assert "November 2026" in sender.calls[1][1]


def test_a_headline_page_alone_is_not_a_new_month(db):
    """The email goes out once per GACC month. November's headline totals
    table (section 1) stored before its by-country table must not spend it:
    nothing is sent until the month has arrived, and the one email then
    lists the headline page with the rest."""
    _insert_release(db, "https://gacc/oct", period=date(2026, 10, 1))
    sender = Sender()
    notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert len(sender.calls) == 1

    _insert_release(db, "https://gacc/nov-headline", section=1, currency="USD")
    res = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert res.sent is False and "2026-10 already emailed" in res.reason
    assert len(sender.calls) == 1

    _insert_release(db, "https://gacc/nov-by-country")
    res = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert res.sent is True
    _, subject, body = sender.calls[1]
    assert "November 2026" in subject
    assert "https://gacc/nov-headline" in body
    assert "https://gacc/nov-by-country" in body
    assert [r[1] for r in _rows(db)] == [
        "gacc:new_period:2026-10", "gacc:new_period:2026-11"]


def test_failure_is_recorded_and_retried(db, monkeypatch):
    import notify
    chat = []
    monkeypatch.setattr(notify, "post_to_chat", lambda text, **k: chat.append(text) or True)
    _insert_release(db, "https://gacc/cny")
    sender = Sender()
    sender.fail = True
    failed = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert failed.sent is False and "retry" in failed.reason
    assert len(chat) == 1 and "reporter email failed" in chat[0]
    # A second failure for the same month does not re-alert.
    notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert len(chat) == 1

    sender.fail = False
    ok = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert ok.sent is True
    assert [r[0] for r in _rows(db)] == ["error", "error", "sent"]


def test_stale_month_not_emailed(db):
    _insert_release(db, "https://gacc/old", first_seen=NOW - timedelta(days=30))
    sender = Sender()
    res = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender)
    assert res.sent is False and "older than" in res.reason
    assert sender.calls == [] and _rows(db) == []


def test_dry_run_sends_and_writes_nothing(db):
    _insert_release(db, "https://gacc/cny")
    sender = Sender()
    res = notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=sender,
                                         dry_run=True)
    assert res.sent is False and res.body and "https://gacc/cny" in res.body
    assert sender.calls == [] and _rows(db) == []


def test_unique_index_blocks_a_second_sent_row(db):
    _insert_release(db, "https://gacc/cny")
    notify_email.notify_gacc_email(recipient=TO, now=NOW, sender=Sender())
    with psycopg2.connect(db) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg2.errors.UniqueViolation):
            cur.execute(
                """INSERT INTO notification_sends (channel, recipient,
                       event_key, result, subject, body_text, body_sha256,
                       release_ids)
                   VALUES ('email', %s, 'gacc:new_period:2026-11', 'sent',
                           's', 'b', 'h', '{}')""", (TO,))


def test_send_via_gmail_builds_raw_message(monkeypatch):
    import base64
    import email

    sent = {}

    class _Svc:
        def users(self): return self
        def messages(self): return self
        def send(self, userId, body):
            sent["userId"], sent["raw"] = userId, body["raw"]
            return self
        def execute(self): return {"id": "gm-1"}

    monkeypatch.setattr(notify_email, "get_gmail_credentials",
                        lambda *, interactive: object())
    import googleapiclient.discovery
    monkeypatch.setattr(googleapiclient.discovery, "build",
                        lambda *a, **k: _Svc())
    mid = notify_email.send_via_gmail(TO, "Subj", "Body line\n")
    assert mid == "gm-1" and sent["userId"] == "me"
    msg = email.message_from_bytes(base64.urlsafe_b64decode(sent["raw"]))
    assert msg["To"] == TO and msg["Subject"] == "Subj"
    assert "Body line" in msg.get_payload()
