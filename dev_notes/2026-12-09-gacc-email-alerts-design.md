# Design: email the principal reporters when new GACC results land

Drafted 2026-12-09 against `hoyla/meridian` at the `main` commit pushed 2026-11-16.
Implemented in `notify_email.py` + `scrape.py --notify-email` on branch
`claude/gacc-email-alerts`. Where the implementation departs from the
proposal, the "As built" section at the end says so.

## What already exists

- `notify.py` (`scrape.py --notify-chat`) posts to a Google Chat Space via an
  incoming webhook. It fires on per-source `new_data` probe rows in
  `routine_check_log`, plus overdue, ingest-error and "published but can't
  fetch" signals. It is operator-facing: it tells Luke what to review and publish.
- Idempotency is a high-water mark: each successful post writes a
  `routine_check_log` row with `source='_notify', result='completed'`; a failed
  post writes `result='error'` and the mark does not move, so the next run retries.
- A new GACC month is already detected precisely: `periodic.run_gacc_update()`
  fires once per GACC *reference period* (not per CNY/USD release), and writes
  `periodic_run_log` with `track='gacc'`. The second-currency arrival is a
  "quiet refresh" (`reason` starts with `refreshed`).
- Every GACC release row carries `source_url`, `excel_url`, `publication_date`,
  `first_seen_at`, and its raw bytes sit in `source_snapshots` with a SHA-256.
- There is no email code anywhere in the repo. The roadmap (§ "Decide on
  delivery vector") deliberately left email / Slack / Drive unpicked.
- The portal serves only `latest/`. Per-publish archives exist in the bucket
  (`periods/<data_period>/<snapshot_id>/`) but `portal_service/app.py` does not
  serve them, so a portal link in an email will point at whatever is latest
  when it is clicked, not at what the email described.

## Proposed design

### Trigger

A new GACC reference month, keyed on the `periodic_run_log` row with
`track='gacc'`, `action_taken=TRUE`, `error IS NULL`, and a reason that is not a
refresh. One email per month. The quiet CNY→USD refresh does not email by
default (it can be switched on per list later).

Decided by Luke on 2026-12-09: send at ingest, with source links only. The
email does not wait for the GACC-only portal page to be reviewed and published
with `--upload-to-portal`.

### Content (plain text + simple HTML, no LLM prose)

Deterministic facts only, so nothing in the email needs editorial review:

1. Subject: `Meridian: GACC figures for <Mon YYYY> are in`.
2. Which GACC releases arrived for that month: section, currency, release kind,
   GACC's own publication date, and when Meridian first saw it
   (`releases.first_seen_at`).
3. A link to each GACC source page (`releases.source_url`) and spreadsheet
   (`excel_url`), plus the snapshot SHA-256 so a reporter can cite exactly the
   bytes the figures came from.
4. A link to the portal's GACC-only tab, labelled with the snapshot date, and a
   one-line warning that the portal link shows the latest snapshot, not
   necessarily this one (until archive URLs are served; see "Follow-up").
5. Null-findings line, always present: the count of GACC findings emitted for
   the month, including "no notable movers" when that is the result, so a quiet
   month is reported as quiet rather than not reported.
6. Footer: how to unsubscribe (leave the Google Group) and who runs the tool.

Optional (off by default): the top N headline figures from the GACC-track
findings, each with its finding id so it can be drilled back in the portal.
I would leave these out of v1: numbers in an inbox get quoted, and they travel
further than the caveats that sit beside them on the portal.

### Recipients

A single address, ideally a Google Group (for example a group Luke creates in
Guardian Workspace), held in an env var `MERIDIAN_EMAIL_TO`. Membership is then
managed in Workspace, not in code, and no reporter addresses enter the repo or
the DB. A comma-separated list in the env var also works if a group is not
possible.

### Transport

Recommended: the Gmail API with OAuth user credentials, scope `gmail.send`
only, reusing the `briefing_pack/drive_export.py` pattern (token file under
`~/.config/meridian/`, non-interactive mode that raises rather than opening a
browser). Mail comes from a real Guardian account, so it passes SPF/DKIM and is
not junked. Because the OAuth client is Internal to the Guardian Workspace, the
refresh token does not hit the 7-day testing expiry.

Alternatives: the Guardian's SMTP relay if IT prefers it (stdlib `smtplib`,
no new dependency), or a third-party sender (Postmark, SendGrid). I would avoid
the third-party option: it sends unpublished-story signals through an outside
service.

### Idempotency and audit trail

`notify.py` gets away without a migration because one Space is one recipient.
Email needs a per-recipient, per-event record, so add one append-only table:

```sql
CREATE TABLE notification_sends (
    id             BIGSERIAL PRIMARY KEY,
    channel        TEXT        NOT NULL,          -- 'email'
    recipient      TEXT        NOT NULL,          -- the group address, not individuals
    event_key      TEXT        NOT NULL,          -- 'gacc:new_period:2026-11'
    attempted_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    result         TEXT        NOT NULL CHECK (result IN ('sent','error','dry_run')),
    subject        TEXT        NOT NULL,
    body_text      TEXT        NOT NULL,          -- exactly what was sent
    body_sha256    TEXT        NOT NULL,
    release_ids    BIGINT[]    NOT NULL,          -- the releases rows it describes
    provider_message_id TEXT,
    error          TEXT
);
CREATE UNIQUE INDEX uq_notification_sends_sent
    ON notification_sends (channel, recipient, event_key)
    WHERE result = 'sent';
```

- Re-runs are no-ops: the unique index on `sent` rows makes a second send for
  the same month impossible, and the code checks it before sending.
- Failures retry: `error` rows do not block, so the next run tries again.
- Defensibility: the stored body plus `release_ids` lets anyone see exactly what
  a reporter was told and which source rows it came from.
- Nothing is updated or deleted; every attempt is a new row.

### Wiring

- New `notify_email.py` (or a second transport inside `notify.py`) with
  `notify_gacc_email(dry_run=False)`.
- New CLI flag `scrape.py --notify-email`, run by the Routine right after
  `--notify-chat`. Missing env var or token → logs and no-ops, never breaks the
  pipeline (same posture as the chat webhook).
- `--dry-run` prints the email and writes a `dry_run` row, so the first real
  month can be previewed.
- Tests: message builder (pure), idempotency and retry against the test DB,
  transport mocked, mirroring `tests/test_notify.py`.

## Decisions (all taken 2026-12-09)

1. Timing: at ingest, GACC source links only.
2. Recipients: a Google Group, in `MERIDIAN_EMAIL_TO`.
3. Transport: Gmail API from Luke's account.
4. CNY→USD refresh: no email (default kept).

## Follow-up worth doing regardless

Serve the archived snapshots (`periods/<data_period>/<snapshot_id>/`) from the
portal so any alert, chat or email, can link to the exact snapshot it
describes. Without that, a link from an email is not a stable citation.

## As built (2026-12-09)

- Decisions: email at ingest with GACC source links only; Gmail API from
  Luke's account; recipient in `MERIDIAN_EMAIL_TO` (a Google Group).
- Trigger is read from `releases` directly (newest GACC `period` with no
  `sent` row), not from `periodic_run_log`, so the email does not depend on
  the GACC-track cycle having succeeded. The analysis line reads
  `periodic_run_log` when that cycle has run and says so plainly when it has not.
- Staleness guard: a month first seen more than 14 days before the run is not
  emailed, so switching the feature on cannot mail an old month.
- Plain-text only (no HTML part) in v1.
- `--dry-run` previews without sending and writes no row (consistent with the
  flag's "no DB writes" meaning elsewhere), so `notification_sends.result` is
  `sent | error` only.
- The quiet CNY→USD refresh does not email.
- Gmail token lives at `~/.config/meridian/gmail-token.json`, separate from the
  Drive token; `drive_export.get_credentials` gained `scopes` / `token_path`
  parameters to support that.

### Trim after the first dry run on real data (2026-12-09)

The first dry run against the live DB (November 2026, six releases) showed two
problems, both fixed in a follow-up PR:

- The analysis line summed `emitted` / `confirmed_existing` across every
  period the GACC analysers cover (8,956 / 8,831), which a reporter would read
  as this month's count. It now reports only `inserted_new` from the run
  (125 for November), or "flagged nothing new".
- Seven lines per release (title, hash, release id, first-seen time…) was a
  provenance record, not an email. Each release is now one line with GACC's
  links. Release ids are stored in `notification_sends.release_ids`, and the
  snapshot hashes are reachable from them via `source_snapshots`.
