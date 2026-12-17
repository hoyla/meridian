"""Email the reporters' Google Group when a new GACC reference month lands.

Companion to `notify.py` (the operator-facing Google Chat ping). This one is
reporter-facing, so it says less and cites more:

  * Trigger: the newest GACC reference month in `releases` that has no 'sent'
    row in `notification_sends`. One email per month, sent on the run that
    ingests it — at ingest, not after portal review (decided 2026-12-09).
    The second-currency release for the same month (CNY then USD) does not
    re-send.
  * Content: deterministic facts only. Which GACC releases arrived, GACC's own
    publication date and links to GACC's pages and spreadsheets, one line
    per release. The release ids and the SHA-256
    of each stored snapshot are recorded in `notification_sends` (via
    `release_ids`) rather than in the inbox. No LLM text, no
    figures, and no portal link: the portal is published only after review,
    and it serves only its latest snapshot, so a link would not be a stable
    citation. An analysis line is always present, including when the GACC
    analysers flagged nothing new, so a quiet month is reported as quiet.
  * Idempotency + audit: every attempt is a new `notification_sends` row with
    the exact subject/body and the `releases` ids it describes. A partial
    unique index allows one 'sent' row per (channel, recipient, event_key), so
    re-runs are no-ops; 'error' rows don't block, so failures retry next run.
  * Staleness guard: a month first seen more than MAX_EVENT_AGE ago is not
    emailed. Switching this on, or restoring a DB, must not mail reporters
    about a month they already have.

Transport: Gmail API, scope `gmail.send` only, sending as the authorised
account. Same OAuth client as the Drive export, but its own token file, so
neither token silently gains the other's scope. Authorise once by hand with
`python scrape.py --notify-email-authorise`. Unattended runs never open a
browser: an unusable token is logged as an 'error' row and retried.

Best-effort throughout: a missing recipient, missing token or transport
failure never raises into the pipeline.
"""
from __future__ import annotations

import base64
import dataclasses
import hashlib
import logging
import os
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path

import db

log = logging.getLogger(__name__)

RECIPIENT_ENV = "MERIDIAN_EMAIL_TO"
CHANNEL = "email"

GMAIL_SCOPES = ["https://www.googleapis.com/auth/gmail.send"]
GMAIL_TOKEN = Path(os.path.expanduser("~/.config/meridian/gmail-token.json"))
_REAUTH_HINT = (
    "Re-authorise once, interactively: "
    "`python scrape.py --notify-email-authorise`."
)

MAX_EVENT_AGE = timedelta(days=14)

_SOURCE_NAME = "China's General Administration of Customs (GACC)"


@dataclasses.dataclass(frozen=True)
class SnapshotRef:
    url: str
    sha256: str
    fetched_at: datetime


@dataclasses.dataclass(frozen=True)
class ReleaseRow:
    id: int
    section_number: int | None
    currency: str | None
    release_kind: str | None
    title: str | None
    source_url: str
    excel_url: str | None
    publication_date: date | None
    first_seen_at: datetime
    snapshots: tuple[SnapshotRef, ...] = ()


@dataclasses.dataclass(frozen=True)
class AnalysisRun:
    invoked_at: datetime
    reason: str
    counts: dict


@dataclasses.dataclass(frozen=True)
class EmailResult:
    sent: bool
    reason: str
    subject: str | None = None
    body: str | None = None

    def summary(self) -> str:
        if self.sent:
            return f"notify-email: sent ({self.reason})"
        return f"notify-email: not sent ({self.reason})"


def event_key(period: date) -> str:
    return f"gacc:new_period:{period:%Y-%m}"


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------

def _latest_gacc_period(cur) -> date | None:
    """The newest GACC month that has arrived. A month held only as headline
    totals (section 1) has not: the email goes out once per month, and must
    not be spent on the headline links alone when the by-country table lands
    minutes later (db.month_arrival_predicate). Once the month has arrived
    its headline pages are listed with the rest."""
    cur.execute("SELECT MAX(period) FROM releases WHERE source = 'gacc' AND "
                + db.month_arrival_predicate())
    row = cur.fetchone()
    return row[0] if row else None


def _releases_for_period(cur, period: date) -> list[ReleaseRow]:
    cur.execute(
        """
        SELECT id, section_number, currency, release_kind, title, source_url,
               excel_url, publication_date, first_seen_at
        FROM releases
        WHERE source = 'gacc' AND period = %s
        ORDER BY first_seen_at, section_number NULLS LAST, currency, id
        """,
        (period,),
    )
    rows = cur.fetchall()
    out: list[ReleaseRow] = []
    for r in rows:
        urls = [u for u in (r[5], r[6]) if u]
        # Newest stored snapshot per cited URL: the bytes the figures came
        # from. A URL with no snapshot is cited without a hash rather than
        # dropped.
        cur.execute(
            """
            SELECT DISTINCT ON (url) url, content_sha256, fetched_at
            FROM source_snapshots
            WHERE url = ANY(%s)
            ORDER BY url, fetched_at DESC
            """,
            (urls,),
        )
        snaps = tuple(SnapshotRef(url=s[0], sha256=s[1], fetched_at=s[2])
                      for s in cur.fetchall())
        out.append(ReleaseRow(
            id=r[0], section_number=r[1], currency=r[2], release_kind=r[3],
            title=r[4], source_url=r[5], excel_url=r[6],
            publication_date=r[7], first_seen_at=r[8], snapshots=snaps,
        ))
    return out


def _analysis_run(cur, period: date) -> AnalysisRun | None:
    """The latest successful GACC-track cycle for this month, if it has run.
    Best-effort enrichment: absent means the analysers haven't run yet."""
    try:
        cur.execute(
            """
            SELECT invoked_at, reason, analyser_counts
            FROM periodic_run_log
            WHERE track = 'gacc' AND action_taken = TRUE AND error IS NULL
              AND data_period = %s
            ORDER BY invoked_at DESC
            LIMIT 1
            """,
            (period,),
        )
        row = cur.fetchone()
    except Exception:
        log.exception("notify-email: failed to read periodic_run_log")
        return None
    if row is None:
        return None
    return AnalysisRun(invoked_at=row[0], reason=row[1], counts=row[2] or {})


def _already_sent(cur, recipient: str, key: str) -> bool:
    cur.execute(
        """
        SELECT 1 FROM notification_sends
        WHERE channel = %s AND recipient = %s AND event_key = %s
          AND result = 'sent'
        LIMIT 1
        """,
        (CHANNEL, recipient, key),
    )
    return cur.fetchone() is not None


# ---------------------------------------------------------------------------
# Message
# ---------------------------------------------------------------------------

def _release_label(r: ReleaseRow) -> str:
    parts = []
    if r.section_number is not None:
        parts.append(f"Section {r.section_number}")
    if r.currency:
        parts.append(r.currency)
    if r.release_kind:
        parts.append(r.release_kind)
    return ", ".join(parts) or "release"


def _fmt_utc(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def _analysis_line(run: AnalysisRun | None) -> str:
    """One line on what the GACC analysers added in THIS run. Deliberately
    reports only `inserted_new`: `emitted` / `confirmed_existing` count every
    period the analysers cover, and a reporter reads any number in a
    new-month email as being about that month."""
    if run is None:
        return ("Meridian's analysers have not yet run on these figures. "
                "Nothing has been flagged yet; that is not the same as "
                "nothing being there.")
    new = 0
    for key, c in run.counts.items():
        if not key.startswith("gacc_") or not isinstance(c, dict):
            continue
        v = c.get("inserted_new")
        if isinstance(v, (int, float)):
            new += int(v)
    if new == 0:
        return "Meridian's analysers ran on these figures and flagged nothing new."
    noun = "finding" if new == 1 else "findings"
    return (f"Meridian's analysers flagged {new} new {noun} in these figures. "
            "They are leads to check, not conclusions, and appear on the "
            "portal once it has been reviewed and published.")


def _release_line(r: ReleaseRow) -> str:
    when = (f", published {r.publication_date:%d %b %Y}"
            if r.publication_date else "")
    line = f"* {_release_label(r)}{when}: {r.source_url}"
    if r.excel_url:
        line += f" (spreadsheet: {r.excel_url})"
    return line


def build_email(
    period: date, releases: list[ReleaseRow], analysis: AnalysisRun | None,
) -> tuple[str, str]:
    """Return (subject, plain-text body). Pure: no DB, no network.

    Kept short for a reporter's inbox: one line per release with GACC's own
    links. The full provenance (release ids, stored-snapshot SHA-256s, the
    exact body sent) is in `notification_sends`, not repeated here."""
    subject = f"Meridian: GACC figures for {period:%B %Y} are in"
    lines = [
        f"{_SOURCE_NAME} has published trade figures for {period:%B %Y}.",
        "",
        *(_release_line(r) for r in releases),
        "",
        _analysis_line(analysis),
        "",
        *(["The links above are GACC's own pages. Meridian keeps a dated "
           "copy of each, with its hash, so the figures can be traced to "
           "exactly what GACC published.", ""]
          if releases and all(r.snapshots for r in releases) else
          ["The links above are GACC's own pages.", ""]),
        "--",
        "Sent automatically by Meridian when a new GACC month is ingested. "
        "To stop receiving these, leave the Google Group this was sent to.",
    ]
    return subject, "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Transport
# ---------------------------------------------------------------------------

def get_gmail_credentials(*, interactive: bool):
    from briefing_pack import drive_export
    return drive_export.get_credentials(
        interactive=interactive, scopes=GMAIL_SCOPES,
        token_path=GMAIL_TOKEN, reauth_hint=_REAUTH_HINT,
    )


def send_via_gmail(recipient: str, subject: str, body: str) -> str:
    """Send one message as the authorised account. Returns the Gmail message
    id. Raises on any failure (the caller records it)."""
    from googleapiclient.discovery import build

    creds = get_gmail_credentials(interactive=False)
    msg = EmailMessage()
    msg["To"] = recipient
    msg["Subject"] = subject
    msg.set_content(body)
    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode("ascii")
    service = build("gmail", "v1", credentials=creds, cache_discovery=False)
    resp = service.users().messages().send(
        userId="me", body={"raw": raw}).execute()
    return resp.get("id", "")


def _record(cur, *, recipient, key, result, subject, body, release_ids,
            provider_message_id=None, error=None) -> None:
    cur.execute(
        """
        INSERT INTO notification_sends
            (channel, recipient, event_key, result, subject, body_text,
             body_sha256, release_ids, provider_message_id, error)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (CHANNEL, recipient, key, result, subject, body,
         hashlib.sha256(body.encode("utf-8")).hexdigest(), release_ids,
         provider_message_id, error),
    )


def _has_error(cur, recipient: str, key: str) -> bool:
    cur.execute(
        """
        SELECT 1 FROM notification_sends
        WHERE channel = %s AND recipient = %s AND event_key = %s
          AND result = 'error'
        LIMIT 1
        """,
        (CHANNEL, recipient, key),
    )
    return cur.fetchone() is not None


def _alert_chat_on_failure(period: date, error: str | None) -> None:
    """Tell the operator Space, once per month, that the reporter email is
    failing. Without this a failure is only in notification_sends and the
    logs, and the commonest one (an expired or revoked OAuth token) needs a
    human. Once per event_key, not per attempt: the drop-day poller retries
    every few minutes. Best-effort."""
    try:
        import notify
        notify.post_to_chat(
            f"*Meridian — reporter email failed* for GACC {period:%Y-%m}: "
            f"{error or 'unknown error'}\n"
            "_It retries on every run. If the Gmail token has expired or been "
            "revoked, re-authorise with `python scrape.py "
            "--notify-email-authorise`. History: the notification_sends table._"
        )
    except Exception:
        log.exception("notify-email: failed to post failure alert to Chat")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def notify_gacc_email(
    *,
    recipient: str | None = None,
    dry_run: bool = False,
    now: datetime | None = None,
    sender=None,
) -> EmailResult:
    """Email the configured recipient iff the newest GACC month hasn't been
    sent yet and was first seen within MAX_EVENT_AGE. `sender` defaults to
    `send_via_gmail` (injectable for tests)."""
    recipient = recipient or os.environ.get(RECIPIENT_ENV, "").strip()
    if not recipient:
        log.warning("notify-email: %s not set — skipping (no-op, not an "
                    "error)", RECIPIENT_ENV)
        return EmailResult(sent=False, reason=f"{RECIPIENT_ENV} not set")
    sender = sender or send_via_gmail
    now = now or datetime.now(timezone.utc)

    with db.transaction() as conn, conn.cursor() as cur:
        period = _latest_gacc_period(cur)
        if period is None:
            return EmailResult(sent=False, reason="no GACC data ingested yet")
        key = event_key(period)
        if _already_sent(cur, recipient, key):
            return EmailResult(
                sent=False, reason=f"{period:%Y-%m} already emailed")
        releases = _releases_for_period(cur, period)
        first_seen = min(r.first_seen_at for r in releases)
        if now - first_seen > MAX_EVENT_AGE:
            return EmailResult(
                sent=False,
                reason=(f"{period:%Y-%m} first seen {_fmt_utc(first_seen)}, "
                        f"older than {MAX_EVENT_AGE.days} days — not emailing "
                        "a month reporters already have"),
            )
        analysis = _analysis_run(cur, period)

    subject, body = build_email(period, releases, analysis)
    release_ids = [r.id for r in releases]

    if dry_run:  # preview only: no send, no row (matches --dry-run's "no DB writes")
        return EmailResult(sent=False, reason=f"dry-run — would email "
                           f"{period:%Y-%m}", subject=subject, body=body)

    try:
        message_id = sender(recipient, subject, body)
        result, error = "sent", None
    except Exception as exc:
        log.exception("notify-email: send failed")
        message_id, result = None, "error"
        error = f"{type(exc).__name__}: {exc}"

    first_failure = False
    try:
        with db.transaction() as conn, conn.cursor() as cur:
            if result == "error":
                first_failure = not _has_error(cur, recipient, key)
            _record(cur, recipient=recipient, key=key, result=result,
                    subject=subject, body=body, release_ids=release_ids,
                    provider_message_id=message_id, error=error)
    except Exception:
        # The mail went (or didn't) but the audit row failed. Log loudly:
        # if it was sent, the next run may send again.
        log.exception("notify-email: failed to write notification_sends row")

    if first_failure:
        _alert_chat_on_failure(period, error)

    if result == "sent":
        return EmailResult(sent=True, reason=f"emailed {period:%Y-%m}",
                           subject=subject, body=body)
    return EmailResult(sent=False, reason=f"send failed ({error}) — will "
                       "retry next run", subject=subject, body=body)


def authorise() -> None:
    """One-off interactive consent for the gmail.send token."""
    get_gmail_credentials(interactive=True)
    print(f"Gmail send token saved to {GMAIL_TOKEN}")
