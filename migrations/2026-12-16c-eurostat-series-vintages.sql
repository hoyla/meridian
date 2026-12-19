-- 2026-12-16c — keep each version of Eurostat's current headline series.
--
-- Meridian reads each Eurostat month once, from that month's bulk file, and
-- Eurostat goes on revising. Measured on 16 December 2026, Eurostat's current
-- figures for EU-27 imports from China stood 3% to 6% above the stored ones
-- for every month of 2025 and for January to July 2026, so a year-on-year
-- rate computed from the stored months did not match Eurostat's own release
-- (October 2026: +19.2% stored, +14.8% printed). eurostat_current.py reads
-- the whole monthly series for EU-27 trade with China, Hong Kong and Macao
-- (all goods) from Eurostat's Comext data service in one small request and
-- keeps every distinct response here. Background:
-- dev_notes/2026-12-16-comparative-facts-and-published-figures.md
--
-- Contract:
--   * Two new tables. No existing table, row or constraint is touched.
--   * Append-only. Each distinct response is one vintage and its rows;
--     nothing is updated or deleted, so the series as it stood at any
--     earlier read can be rebuilt. The raw response bytes are kept in
--     source_snapshots (snapshot_id).
--   * Idempotent ingest: at most one vintage per (series_set,
--     content_sha256). A response whose bytes are already held adds nothing.
--   * This file is idempotent too (IF NOT EXISTS throughout).
--
-- Apply by hand:
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
--     -f migrations/2026-12-16c-eurostat-series-vintages.sql
-- Until it is applied the fetch is skipped with a warning that names this
-- file, and the Full briefing's Eurostat lines give the month's figures
-- without comparisons.

CREATE TABLE IF NOT EXISTS eurostat_series_vintages (
    id                 BIGSERIAL   PRIMARY KEY,
    series_set         TEXT        NOT NULL,   -- names the request, e.g. 'eu27_cn_hk_mo_totals_from_2019'
    dataset            TEXT        NOT NULL,   -- Eurostat's dataset code, 'DS-045409'
    source_url         TEXT        NOT NULL,   -- the request as sent
    scrape_run_id      BIGINT      NOT NULL REFERENCES scrape_runs(id),
    snapshot_id        BIGINT      NOT NULL REFERENCES source_snapshots(id),
    content_sha256     TEXT        NOT NULL,
    source_updated_at  TIMESTAMPTZ,            -- Eurostat's own 'updated' stamp on the data
    fetched_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    first_period       DATE        NOT NULL,
    last_period        DATE        NOT NULL,   -- latest month with both China flows: what the vintage covers
    n_rows             INT         NOT NULL,
    CONSTRAINT uq_eurostat_series_vintage UNIQUE (series_set, content_sha256)
);
CREATE INDEX IF NOT EXISTS idx_eurostat_series_vintages_fetched
    ON eurostat_series_vintages (series_set, fetched_at DESC);

CREATE TABLE IF NOT EXISTS eurostat_series_vintage_rows (
    id          BIGSERIAL PRIMARY KEY,
    vintage_id  BIGINT    NOT NULL REFERENCES eurostat_series_vintages(id),
    reporter    TEXT      NOT NULL,            -- 'EU27_2020'
    partner     TEXT      NOT NULL,            -- ISO-2: 'CN' | 'HK' | 'MO'
    product     TEXT      NOT NULL,            -- 'TOTAL'
    flow        TEXT      NOT NULL CHECK (flow IN ('import', 'export')),
    period      DATE      NOT NULL,            -- first of the month
    value_eur   NUMERIC   NOT NULL,
    CONSTRAINT uq_eurostat_series_vintage_row
        UNIQUE (vintage_id, reporter, partner, product, flow, period)
);
CREATE INDEX IF NOT EXISTS idx_eurostat_series_vintage_rows_cell
    ON eurostat_series_vintage_rows (partner, flow, period, vintage_id);
