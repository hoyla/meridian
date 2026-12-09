-- 2026-12-09 — append-only log of outbound reporter notifications (email).
--
-- notify.py (Google Chat) needs no table: one Space is one recipient, so a
-- watermark row in routine_check_log is enough. Reporter email is
-- per-recipient and per-event, and what a reporter was told has to be
-- recoverable afterwards, so every attempt is recorded here with the exact
-- subject/body sent and the `releases` rows it described.
--
-- Contract:
--   * Append-only. Every attempt (sent or error) is a new row; nothing
--     is updated or deleted.
--   * Idempotent: at most one 'sent' row per (channel, recipient, event_key),
--     enforced by the partial unique index. 'error' rows do not block, so a
--     failed send is retried on the next run.
--   * `recipient` is the configured address (a Google Group), not individual
--     reporters — membership lives in Workspace, not in this database.

CREATE TABLE IF NOT EXISTS notification_sends (
    id                  BIGSERIAL PRIMARY KEY,
    channel             TEXT        NOT NULL CHECK (channel IN ('email')),
    recipient           TEXT        NOT NULL,
    event_key           TEXT        NOT NULL,
    attempted_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    result              TEXT        NOT NULL CHECK (result IN ('sent', 'error')),
    subject             TEXT        NOT NULL,
    body_text           TEXT        NOT NULL,
    body_sha256         TEXT        NOT NULL,
    release_ids         BIGINT[]    NOT NULL,
    provider_message_id TEXT,
    error               TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_notification_sends_sent
    ON notification_sends (channel, recipient, event_key)
    WHERE result = 'sent';
CREATE INDEX IF NOT EXISTS idx_notification_sends_attempted_at
    ON notification_sends (attempted_at DESC);
