"""Outbound notification to a Google Chat (Spaces) incoming webhook.

The daily Routine (`.claude/scheduled-tasks/meridian-daily-periodic-run/`)
probes Eurostat / HMRC / GACC, writing one `routine_check_log` row per source
with `result ∈ {new_data, no_change, error}`. After the probes + the
`--periodic-run` orchestrator, the Routine calls `scrape.py --notify-chat`,
which posts to the Space when a source ingests new data, a source newly slips
past its scheduled date (overdue), or a release is held back by a failed ingest
(a parse-floor rejection surfaces here) — the "something a human should see"
signal.

Why anchor on `routine_check_log` and not `PeriodicRunResult.new_data`:
only Eurostat advances the export cycle, so the export-side signal is silent
on the days GACC/HMRC bring fresh rows but Eurostat doesn't. The per-source
probe rows fire regardless, so they're the correct trigger.

High-water mark + audit trail (no migration): each successful post writes a
`source='_notify', result='completed'` row to `routine_check_log` (the `notes`
column carries the one-line summary that was posted). The next run only
considers `new_data` rows newer than that mark, so:
  * re-running `--notify-chat` in the same fire is a no-op (idempotent), and
  * the twice-daily Routine only re-posts when something genuinely newer
    landed since the previous post.
A failed post writes `result='error'` (mark does NOT advance, so the next run
retries the same data). `source` has no CHECK constraint and `result` already
permits completed/error (schema.sql:860), so this needs no schema change.

Transport is a single HTTPS POST — no OAuth, no refresh token to expire — so
it runs unattended from cron indefinitely. Best-effort throughout: a missing
webhook or a transport failure never raises into the pipeline.
"""
from __future__ import annotations

import dataclasses
import logging
import os
from datetime import date, datetime, timedelta, timezone

import httpx

import db
import release_calendar
import routine_log

log = logging.getLogger(__name__)

WEBHOOK_ENV = "MERIDIAN_CHAT_WEBHOOK"

# Reserved routine_check_log.source for the notifier's own high-water mark /
# audit rows (mirrors routine_log.ROUTINE_LIFECYCLE_SOURCE = '_routine').
NOTIFY_SOURCE = "_notify"

# Upstream sources whose `new_data` rows trigger a notification.
TRIGGER_SOURCES: tuple[str, ...] = ("eurostat", "hmrc", "gacc")

# First-run bootstrap: if there is neither a prior `_notify` mark nor a
# `_routine started` row to anchor to, only consider new_data from this far
# back — so a fresh/manual invocation can't replay the entire history.
BOOTSTRAP_LOOKBACK = timedelta(hours=24)

POST_TIMEOUT_SECONDS = 10.0


@dataclasses.dataclass(frozen=True)
class NewDataRow:
    source: str
    notes: str | None
    candidate_period: date | None
    checked_at: datetime


@dataclasses.dataclass(frozen=True)
class OverdueRow:
    source: str
    candidate_period: date | None
    scheduled: date | None  # the scheduled publication date that has passed
    checked_at: datetime


@dataclasses.dataclass(frozen=True)
class ErrorRow:
    source: str
    candidate_period: date | None
    notes: str | None
    error: str | None
    checked_at: datetime


@dataclasses.dataclass(frozen=True)
class BlockedRow:
    """A probe that is neither new data nor an error, but needs a human:
    GACC's Chinese site has the month and we can't pull the bytes, or the
    challenge WAF is blocking discovery so we can't tell."""
    source: str
    signal: str
    candidate_period: date | None
    notes: str | None
    checked_at: datetime


@dataclasses.dataclass(frozen=True)
class NotifyResult:
    posted: bool
    reason: str
    message: str | None = None  # the text built (whether or not it was sent)

    def summary(self) -> str:
        if self.posted:
            return f"notify-chat: posted to Space ({self.reason})"
        return f"notify-chat: no post ({self.reason})"


def post_to_chat(
    text: str,
    *,
    webhook_url: str | None = None,
    timeout: float = POST_TIMEOUT_SECONDS,
) -> bool:
    """POST a plain-text message to the Google Chat webhook. Best-effort:
    returns True on a 2xx, False on a missing webhook or any failure (never
    raises). Google Chat accepts simple `*bold*`, `_italic_`, `<url|label>`
    links, and newlines in the `text` field."""
    url = webhook_url or os.environ.get(WEBHOOK_ENV)
    if not url:
        log.warning(
            "notify: %s not set — skipping chat post (this is a no-op, not "
            "an error)", WEBHOOK_ENV,
        )
        return False
    try:
        resp = httpx.post(url, json={"text": text}, timeout=timeout)
        resp.raise_for_status()
        return True
    except Exception:
        log.exception("notify: failed to POST to Google Chat webhook")
        return False


def _last_notify_mark() -> datetime | None:
    """checked_at of the most recent successful post (the high-water mark)."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT MAX(checked_at) FROM routine_check_log
            WHERE source = %s AND result = 'completed'
            """,
            (NOTIFY_SOURCE,),
        )
        return cur.fetchone()[0]


def _last_routine_start() -> datetime | None:
    """checked_at of the most recent `_routine started` bookend — the
    fallback anchor on the first-ever notify run."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT MAX(checked_at) FROM routine_check_log
            WHERE source = %s AND result = 'started'
            """,
            (routine_log.ROUTINE_LIFECYCLE_SOURCE,),
        )
        return cur.fetchone()[0]


def _resolve_mark() -> datetime:
    """The lower bound for 'new data since the last notification'. Prefer the
    last successful post; fall back to this fire's start; else a bounded
    lookback so a first/manual run can't replay all history."""
    mark = _last_notify_mark()
    if mark is not None:
        return mark
    started = _last_routine_start()
    if started is not None:
        return started
    return datetime.now(timezone.utc) - BOOTSTRAP_LOOKBACK


def _new_data_since(mark: datetime) -> list[NewDataRow]:
    """The latest `new_data` row per trigger source newer than `mark`."""
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (source)
                source, notes, candidate_period, checked_at
            FROM routine_check_log
            WHERE source = ANY(%s)
              AND result = 'new_data'
              AND checked_at > %s
            ORDER BY source, checked_at DESC
            """,
            (list(TRIGGER_SOURCES), mark),
        )
        rows = cur.fetchall()
    # Stable, human-sensible order: Eurostat, HMRC, GACC.
    order = {s: i for i, s in enumerate(TRIGGER_SOURCES)}
    return sorted(
        (NewDataRow(source=r[0], notes=r[1], candidate_period=r[2], checked_at=r[3])
         for r in rows),
        key=lambda r: order.get(r.source, 99),
    )


def _is_overdue_waiting(result: str | None, expectation: str | None) -> bool:
    """A source is 'overdue-waiting' when its probe is past the scheduled date
    with no data yet — `expectation == overdue` and the result is not
    `new_data`. A late arrival logs `new_data × overdue` ('arrived, but late'),
    which is the new-data path's job to report, not an overdue alert."""
    return expectation == release_calendar.OVERDUE and result != "new_data"


def _newly_overdue(mark: datetime) -> list[OverdueRow]:
    """Trigger sources that have *just* entered an overdue-waiting spell: the
    most recent probe is overdue-waiting, the probe before it was not, and the
    transition is newer than the last notification. One alert per spell — a
    source that stays overdue does not re-fire each day."""
    out: list[OverdueRow] = []
    with db.transaction() as conn, conn.cursor() as cur:
        for source in TRIGGER_SOURCES:
            cur.execute(
                """
                SELECT result, expectation, candidate_period, checked_at
                FROM routine_check_log
                WHERE source = %s
                ORDER BY checked_at DESC
                LIMIT 2
                """,
                (source,),
            )
            rows = cur.fetchall()
            if not rows:
                continue
            result, expectation, candidate, checked_at = rows[0]
            if not _is_overdue_waiting(result, expectation):
                continue
            if checked_at <= mark:
                continue
            if len(rows) > 1 and _is_overdue_waiting(rows[1][0], rows[1][1]):
                continue  # already alerted at the start of this overdue spell
            scheduled = (
                release_calendar.expected_publish_date(source, candidate)
                if candidate else None
            )
            out.append(OverdueRow(
                source=source, candidate_period=candidate,
                scheduled=scheduled, checked_at=checked_at,
            ))
    order = {s: i for i, s in enumerate(TRIGGER_SOURCES)}
    out.sort(key=lambda r: order.get(r.source, 99))
    return out


def _newly_errored(mark: datetime) -> list[ErrorRow]:
    """Trigger sources whose probe has *just* entered an error state: the most
    recent probe is result='error', the one before it was not, and the
    transition is newer than the last notification. One alert per error spell —
    a release that keeps failing each run does not re-fire daily — mirroring
    `_newly_overdue`. This is where a held-back release surfaces: the source
    probe logs result='error' when the index walk swallowed a per-release ingest
    failure (a parse-floor rejection or a crash)."""
    out: list[ErrorRow] = []
    with db.transaction() as conn, conn.cursor() as cur:
        for source in TRIGGER_SOURCES:
            cur.execute(
                """
                SELECT result, candidate_period, notes, error, checked_at
                FROM routine_check_log
                WHERE source = %s
                ORDER BY checked_at DESC
                LIMIT 2
                """,
                (source,),
            )
            rows = cur.fetchall()
            if not rows:
                continue
            result, candidate, notes, error, checked_at = rows[0]
            if result != "error":
                continue
            if checked_at <= mark:
                continue
            if len(rows) > 1 and rows[1][0] == "error":
                continue  # already alerted at the start of this error spell
            out.append(ErrorRow(
                source=source, candidate_period=candidate,
                notes=notes, error=error, checked_at=checked_at,
            ))
    order = {s: i for i, s in enumerate(TRIGGER_SOURCES)}
    out.sort(key=lambda r: order.get(r.source, 99))
    return out


def _newly_blocked(mark: datetime) -> list[BlockedRow]:
    """Trigger sources whose probe has *just* entered a blocked spell: the most
    recent probe carries an alerting `signal`, the one before it did not, and
    the transition is newer than the last notification. One alert per spell,
    mirroring `_newly_overdue` / `_newly_errored` — the GACC probe runs twice
    daily and a release can sit unfetchable for a week, so re-firing every run
    would train the reader to ignore the Space.

    Deliberately keyed on `signal`, never on `notes`: the prose gets edited,
    and an alert that silently stops firing is worse than no alert at all.

    A spell is per-signal, so an escalation still pings — a source that goes
    `cn_challenged` (we can't see) → `cn_published_awaiting_bytes` (it's out,
    go get it) is genuinely new information, not a continuation."""
    out: list[BlockedRow] = []
    with db.transaction() as conn, conn.cursor() as cur:
        for source in TRIGGER_SOURCES:
            cur.execute(
                """
                SELECT signal, candidate_period, notes, checked_at
                FROM routine_check_log
                WHERE source = %s
                ORDER BY checked_at DESC
                LIMIT 2
                """,
                (source,),
            )
            rows = cur.fetchall()
            if not rows:
                continue
            signal, candidate, notes, checked_at = rows[0]
            if not signal or signal in routine_log.QUIET_SIGNALS:
                continue
            if checked_at <= mark:
                continue
            if len(rows) > 1 and rows[1][0] == signal:
                continue  # already alerted at the start of this spell
            out.append(BlockedRow(
                source=source, signal=signal, candidate_period=candidate,
                notes=notes, checked_at=checked_at,
            ))
    order = {s: i for i, s in enumerate(TRIGGER_SOURCES)}
    out.sort(key=lambda r: order.get(r.source, 99))
    return out


def _latest_export_since(mark: datetime) -> tuple[date | None, str | None] | None:
    """If a `--periodic-run` cycle wrote a fresh export after `mark`, return
    (data_period, findings_path); else None. Best-effort — a missing/empty
    periodic_run_log just means no export enrichment. Track-scoped to the
    MAIN cycle: a gacc-track action row carries a GACC-month data_period and
    no findings path, and must not masquerade as a fresh briefing."""
    try:
        with db.transaction() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT data_period, findings_path
                FROM periodic_run_log
                WHERE action_taken = TRUE AND invoked_at > %s
                  AND track = 'main'
                ORDER BY invoked_at DESC
                LIMIT 1
                """,
                (mark,),
            )
            row = cur.fetchone()
        if row is None:
            return None
        return row[0], row[1]
    except Exception:
        log.exception("notify: failed to read periodic_run_log for export enrichment")
        return None


def _latest_gacc_update_since(mark: datetime) -> tuple[date | None, bool] | None:
    """If the GACC-track cycle acted after `mark`, return (data_period,
    is_refresh); else None. The refresh flag distinguishes the dual-currency
    second-release rebuild (quiet, mentioned but not headlined) from a new
    GACC month. Best-effort, same posture as `_latest_export_since`."""
    try:
        with db.transaction() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT data_period, reason
                FROM periodic_run_log
                WHERE action_taken = TRUE AND invoked_at > %s
                  AND track = 'gacc' AND error IS NULL
                ORDER BY invoked_at DESC
                LIMIT 1
                """,
                (mark,),
            )
            row = cur.fetchone()
        if row is None:
            return None
        return row[0], str(row[1] or "").startswith("refreshed")
    except Exception:
        log.exception("notify: failed to read periodic_run_log for gacc enrichment")
        return None


def _source_label(source: str) -> str:
    return {"eurostat": "Eurostat", "hmrc": "HMRC", "gacc": "GACC"}.get(
        source, source
    )


# The drop-day remediation, shared by the "published" and "due" alerts.
_HARVEST_HOWTO = (
    "  _To pull it now (~2 min): open "
    "http://tjs.customs.gov.cn/tjs/sjgb/tjkx/index.html in your own Chrome "
    "(a real browser: automated ones fail the site's challenge), click the "
    "Meridian harvest bookmark, press Copy, then run "
    "`pbpaste | .venv/bin/python gacc_cn.py harvest-ingest -` in the "
    "meridian folder. If the release isn't up yet the bookmark says so; try "
    "again later. Setup and the manual fallback (`gacc_cn.py bridge`): "
    "dev_notes/2026-12-09-gacc-cn-drop-day-harvest.md_"
)


def build_message(
    new_rows: list[NewDataRow],
    overdue_rows: list[OverdueRow],
    export: tuple[date | None, str | None] | None,
    gacc_update: tuple[date | None, bool] | None = None,
    error_rows: list[ErrorRow] | None = None,
    blocked_rows: list[BlockedRow] | None = None,
) -> str:
    """Render the Google Chat text payload: a 'new data ingested' block (one
    bullet per source, notes verbatim, plus an export line when a briefing was
    written this cycle and a GACC-only-page line when that track acted) and/or
    a 'source overdue' block (a source past its scheduled date with nothing
    seen). The caller only builds a message when at least one block has
    content."""
    lines: list[str] = []

    if blocked_rows:
        # First in the message on purpose: this is the only block that asks
        # the reader to DO something now, and the window it covers is short —
        # the value of acting decays as the English release approaches.
        lines.append("*Meridian — action needed: Chinese customs figures "
                     "to fetch by hand*")
        for row in blocked_rows:
            label = _source_label(row.source)
            period = (
                f" ({row.candidate_period:%Y-%m})" if row.candidate_period else ""
            )
            if row.signal == routine_log.SIGNAL_CN_PUBLISHED_AWAITING_BYTES:
                lines.append(
                    f"• {label}{period} — China's customs site has published "
                    "the month, but no article carries a direct spreadsheet "
                    "link, so the figures can't be downloaded automatically."
                )
                lines.append(_HARVEST_HOWTO)
            elif row.signal == routine_log.SIGNAL_CN_RELEASE_DUE:
                due = (release_calendar.expected_publish_date(
                    row.source, row.candidate_period)
                    if row.candidate_period else None)
                when = f" ({due:%-d %b %Y})" if due else ""
                lines.append(
                    f"• {label}{period} — GACC's official schedule puts this "
                    f"month's preliminary release on or before today{when}. "
                    "The Chinese site usually posts around 09:30–10:30 "
                    "Beijing time (01:30–02:30 UK), many hours before the "
                    "English pages, but we can't read it automatically."
                )
                lines.append(_HARVEST_HOWTO)
            elif row.signal == routine_log.SIGNAL_CN_CHALLENGED:
                # QUIET_SIGNALS filters this out of _newly_blocked; kept so a
                # direct build_message caller still renders it sensibly.
                lines.append(
                    f"• {label}{period} — China's customs index is behind its "
                    "anti-bot challenge, so we can't see whether the month is "
                    "out. The English site is all we have this run."
                )
            else:  # unknown signal — say so rather than swallow it
                lines.append(f"• {label}{period} — {row.notes or row.signal}")
        lines.append(
            "_Nothing is wrong with the pipeline; the English release will "
            "land on its own schedule and supersede whatever we bridge._"
        )

    if error_rows:
        lines.append("*Meridian — ingest problem: a release was held back*")
        for row in error_rows:
            label = _source_label(row.source)
            period = (
                f" ({row.candidate_period:%Y-%m})" if row.candidate_period else ""
            )
            reason = row.error or row.notes or "ingest failed"
            lines.append(f"• {label}{period} — {reason}")
        lines.append(
            "_No release row was written; the next scheduled run retries. "
            "Check `--source-status` / logs._"
        )

    if new_rows:
        if lines:
            lines.append("")
        lines.append("*Meridian — new trade data ingested*")
        for row in new_rows:
            label = _source_label(row.source)
            period = (
                f" ({row.candidate_period:%Y-%m})" if row.candidate_period else ""
            )
            detail = f" — {row.notes}" if row.notes else ""
            lines.append(f"• {label}{period}{detail}")

        if export is not None:
            data_period, findings_path = export
            period_str = data_period.strftime("%Y-%m") if data_period else "?"
            lines.append("")
            lines.append(
                f"A fresh briefing was written for *{period_str}* — review & "
                "publish (the portal is not auto-published)."
            )
            if findings_path:
                lines.append(f"Bundle: {findings_path}")

        if gacc_update is not None:
            # The label matches the portal tab ("GACC-only (Jun 2026)") so the
            # ping→tab mapping is instant (design doc § tab labels).
            gacc_period, is_refresh = gacc_update
            tab = (f"GACC-only ({gacc_period:%b %Y})" if gacc_period
                   else "GACC-only")
            lines.append("")
            if is_refresh:
                lines.append(
                    f"The *{tab}* page was quietly refreshed (further GACC "
                    "release for the same month) — review & publish."
                )
            else:
                lines.append(
                    f"New GACC month: the *{tab}* page was rebuilt — review & "
                    "publish (the portal is not auto-published)."
                )

    if overdue_rows:
        if lines:
            lines.append("")
        lines.append("*Meridian — source release overdue*")
        for row in overdue_rows:
            label = _source_label(row.source)
            period = (
                f" ({row.candidate_period:%Y-%m})" if row.candidate_period else ""
            )
            scheduled = (
                f" — scheduled {row.scheduled:%Y-%m-%d}" if row.scheduled else ""
            )
            lines.append(f"• {label}{period}{scheduled}; still nothing.")

    return "\n".join(lines)


def notify_new_data(
    *,
    webhook_url: str | None = None,
    dry_run: bool = False,
) -> NotifyResult:
    """Post to the Space iff a trigger source ingested new data since the last
    successful post. Writes the high-water-mark / audit row on a real send.

    `dry_run` builds and returns the message without POSTing or moving the
    watermark — for previewing what a run would say."""
    mark = _resolve_mark()
    new_rows = _new_data_since(mark)
    overdue_rows = _newly_overdue(mark)
    error_rows = _newly_errored(mark)
    blocked_rows = _newly_blocked(mark)
    if not new_rows and not overdue_rows and not error_rows and not blocked_rows:
        return NotifyResult(
            posted=False,
            reason=("no new data, overdue, ingest error or blocked source "
                    f"since {mark:%Y-%m-%d %H:%M}"),
        )

    export = _latest_export_since(mark) if new_rows else None
    gacc_update = _latest_gacc_update_since(mark) if new_rows else None
    text = build_message(new_rows, overdue_rows, export, gacc_update,
                         error_rows, blocked_rows)

    # Audit-note summary. New-data sources stay first and bare so the
    # new-data-only note is unchanged ("posted: Eurostat"); overdue is appended
    # only when present.
    note_parts: list[str] = []
    if new_rows:
        note_parts.append(", ".join(_source_label(r.source) for r in new_rows))
    if overdue_rows:
        note_parts.append(
            "overdue: " + ", ".join(_source_label(r.source) for r in overdue_rows)
        )
    if error_rows:
        note_parts.append(
            "held back: " + ", ".join(_source_label(r.source) for r in error_rows)
        )
    if blocked_rows:
        note_parts.append(
            "blocked: " + ", ".join(
                f"{_source_label(r.source)} ({r.signal})" for r in blocked_rows)
        )
    summary = "; ".join(note_parts)

    if dry_run:
        return NotifyResult(
            posted=False,
            reason=f"dry-run — would post ({summary})",
            message=text,
        )

    ok = post_to_chat(text, webhook_url=webhook_url)
    # Record the outcome. On success this advances the watermark and serves as
    # the send audit trail; on failure the watermark stays put so the next run
    # retries the same data.
    try:
        routine_log.log_check(
            NOTIFY_SOURCE,
            "completed" if ok else "error",
            notes=(f"posted: {summary}" if ok else None),
            error=(None if ok else "Google Chat POST failed (see logs)"),
        )
    except Exception:
        log.exception("notify: failed to write _notify audit row")

    reason = (
        f"posted ({summary})" if ok
        else "post failed — watermark not advanced, will retry next run"
    )
    return NotifyResult(posted=ok, reason=reason, message=text)
