-- Initial schema for the gacc project.
-- Apply with: psql $DATABASE_URL < schema.sql
-- Move to Alembic on the first schema change after we have data we care about.

CREATE TABLE scrape_runs (
    id              BIGSERIAL PRIMARY KEY,
    source_url      TEXT        NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at        TIMESTAMPTZ,
    status          TEXT        NOT NULL CHECK (status IN ('running', 'success', 'failed', 'no_change', 'no_parser')),
    http_status     INT,
    error_message   TEXT,
    notes           JSONB
);
CREATE INDEX idx_scrape_runs_url_started ON scrape_runs (source_url, started_at DESC);

CREATE TABLE source_snapshots (
    id              BIGSERIAL PRIMARY KEY,
    scrape_run_id   BIGINT      NOT NULL REFERENCES scrape_runs(id),
    url             TEXT        NOT NULL,
    content_type    TEXT,
    content_sha256  TEXT        NOT NULL,
    content_bytes   BYTEA       NOT NULL,
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_snapshots_url ON source_snapshots (url, fetched_at DESC);
CREATE INDEX idx_snapshots_sha ON source_snapshots (content_sha256);

CREATE TABLE releases (
    id                BIGSERIAL PRIMARY KEY,
    source            TEXT        NOT NULL CHECK (source IN ('gacc', 'eurostat', 'hmrc')),
    -- GACC-specific (NULL for Eurostat)
    section_number    INT,
    currency          TEXT,                        -- 'CNY' | 'USD' for GACC
    release_kind      TEXT,                        -- 'preliminary' | 'monthly' | 'revised' for GACC
    -- Common
    period            DATE        NOT NULL,        -- anchor date, 1st of month
    description       TEXT,
    title             TEXT,
    source_url        TEXT        NOT NULL,
    publication_date  DATE,
    unit              TEXT,
    excel_url         TEXT,
    first_seen_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- GACC release pages have been observed self-inconsistent (currency in
    -- the title disagreeing with the page's "Unit:" annotation); this
    -- constraint prevents the corrupted state from committing. Other
    -- sources keep both columns NULL and are unaffected.
    -- Section 1 (headline totals, ingested since 2026-12-16) prints dollars
    -- in "USD 100 Million"; every other ingested section uses "USD1 Million".
    -- Each section accepts only its own pair, because the two differ by a
    -- factor of 100. See migrations/2026-12-16-gacc-section1-unit-pair.sql.
    CONSTRAINT releases_gacc_unit_consistent CHECK (
            source <> 'gacc'
         OR unit IS NULL
         OR (currency = 'CNY' AND unit = 'CNY 100 Million')
         OR (currency = 'USD' AND unit = 'USD1 Million'
             AND section_number IS DISTINCT FROM 1)
         OR (currency = 'USD' AND unit = 'USD 100 Million'
             AND section_number = 1)
    )
);
-- Per-source natural identity, expressed as partial unique indexes.
CREATE UNIQUE INDEX uq_releases_gacc
    ON releases (section_number, currency, period, release_kind)
    WHERE source = 'gacc';
CREATE UNIQUE INDEX uq_releases_eurostat
    ON releases (period)
    WHERE source = 'eurostat';
CREATE UNIQUE INDEX uq_releases_hmrc
    ON releases (period)
    WHERE source = 'hmrc';
CREATE INDEX idx_releases_period ON releases (period DESC);
CREATE INDEX idx_releases_source ON releases (source, period DESC);

-- Eurostat raw rows — one row per CSV line in the bulk file, preserved exactly.
-- The aggregated `observations` rows derived from these reference back via
-- observations.eurostat_raw_row_ids (BIGINT[]). The aggregation method is therefore
-- inspectable: for any observation, you can SELECT the raw rows and re-derive.
CREATE TABLE eurostat_raw_rows (
    id                    BIGSERIAL PRIMARY KEY,
    scrape_run_id         BIGINT      NOT NULL REFERENCES scrape_runs(id),
    period                DATE        NOT NULL,
    reporter              TEXT        NOT NULL,
    partner               TEXT        NOT NULL,
    trade_type            TEXT,
    product_nc            TEXT        NOT NULL,    -- HS-CN8, zero-padded 8 chars
    product_sitc          TEXT,
    product_cpa21         TEXT,
    product_cpa22         TEXT,
    product_bec           TEXT,
    product_bec5          TEXT,
    product_section       TEXT,
    flow                  INT         NOT NULL,    -- 1 = import, 2 = export (Eurostat native code)
    stat_procedure        TEXT,
    suppl_unit            TEXT,
    value_eur             NUMERIC,
    value_nac             NUMERIC,
    quantity_kg           NUMERIC,
    quantity_suppl_unit   NUMERIC,
    inserted_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_eu_raw_period_partner ON eurostat_raw_rows (period, partner, reporter, product_nc);
CREATE INDEX idx_eu_raw_run ON eurostat_raw_rows (scrape_run_id);
-- Covering index for the hs-group analyser helpers in anomalies.py. The
-- column order matches the WHERE clauses (flow first, then partner, then
-- prefix-LIKE on product_nc via text_pattern_ops, then period for range
-- queries); INCLUDE columns turn the per-anchor aggregations into
-- index-only scans (no heap visits). See _hs_pattern_or_clause in
-- anomalies.py for the matching SQL-shape requirement (multi-pattern
-- OR rather than LIKE ANY, which the planner refuses to push down).
CREATE INDEX idx_eu_raw_analyser ON eurostat_raw_rows
  USING btree (flow, partner, product_nc text_pattern_ops, period)
  INCLUDE (value_eur, quantity_kg, reporter);
-- Natural-key UNIQUE backstop. The append-only ingest guard
-- (db.eurostat_reporters_present_for_period) is a check-then-insert across two
-- transactions, so it isn't concurrency-safe; this index makes the DB refuse a
-- duplicate raw line so a race or guard bug can't silently duplicate a row and
-- inflate the aggregates derived from it. The key is every DIMENSION column,
-- never the measures — Eurostat masks confidential NC8 codes to chapter stubs
-- (e.g. '28XXXXXX') distinguished only by their classification columns, so those
-- must be in the key or legitimately-distinct flows would collide. COALESCE on
-- the nullable dims so NULLs don't slip past dedup (NULL != NULL in a plain
-- unique index). PARTIAL, 2019+: the pre-v2 2017–2018 bulk format emitted genuine
-- duplicate lines (separate forward-work to dedupe/re-ingest); scope to the era
-- that's already clean. See migrations/2026-06-24-eurostat-raw-rows-unique-natural-key.sql.
CREATE UNIQUE INDEX uq_eurostat_raw_natural_key ON eurostat_raw_rows (
    period, reporter, partner,
    COALESCE(trade_type, ''),
    product_nc,
    COALESCE(product_sitc, ''),
    COALESCE(product_cpa21, ''),
    COALESCE(product_cpa22, ''),
    COALESCE(product_bec, ''),
    COALESCE(product_bec5, ''),
    COALESCE(product_section, ''),
    flow,
    COALESCE(stat_procedure, ''),
    COALESCE(suppl_unit, '')
) WHERE period >= DATE '2019-01-01';

-- Eurostat extra-EU aggregates per (period, reporter, product_nc, flow).
-- Populated from the same bulk files as `eurostat_raw_rows` but with no
-- partner filter — except that the 27 EU-27 ISO-2 partner codes are
-- EXCLUDED at aggregation time so the resulting sum represents
-- **extra-EU imports** (each EU member's imports from non-EU partners
-- combined). The editorial purpose is the partner_share metric: divide
-- our existing CN+HK+MO partner sum into this denominator to get
-- "China's share of EU imports of X" — the Soapbox A1 register.
--
-- Intra-EU trade dwarfs extra-EU trade for most HS chapters, so including
-- intra-EU in the denominator would conflate "share of EU consumption"
-- (small) with "share of non-EU imports" (the editorial point). The
-- aggregator filters intra-EU explicitly — see EU27_PARTNER_CODES in
-- eurostat.py.
--
-- We don't store individual non-CN partner rows in eurostat_raw_rows
-- (storage cost is too high for the breadth of HS codes journalists ask
-- about — 246 partners × full CN8 detail × 110 historical periods = tens of
-- GB). Instead we precompute the SUM at ingest time and store just the
-- extra-EU aggregate. Trade-off: any future "share of imports from a
-- specific non-CN partner" question requires re-ingesting that partner;
-- the "share of extra-EU imports" question (Soapbox A1) is fast.
--
-- Schema mirrors eurostat_raw_rows's content columns so the partner_share
-- analyser can subtract one from the other without column-name gymnastics.
-- Populated only for the HS prefixes our hs_groups currently track —
-- adding a new hs_group requires backfilling the aggregates table for that
-- prefix.
CREATE TABLE eurostat_world_aggregates (
    id                    BIGSERIAL PRIMARY KEY,
    scrape_run_id         BIGINT      NOT NULL REFERENCES scrape_runs(id),
    period                DATE        NOT NULL,
    reporter              TEXT        NOT NULL,
    product_nc            TEXT        NOT NULL,    -- HS-CN8, zero-padded 8 chars
    flow                  INT         NOT NULL,    -- 1 = import, 2 = export
    value_eur             NUMERIC,                 -- SUM across all partners
    quantity_kg           NUMERIC,
    quantity_suppl_unit   NUMERIC,
    n_partners_summed     INT         NOT NULL,    -- how many distinct partner codes fed this row
    n_raw_rows            INT         NOT NULL,    -- how many raw bulk-file rows fed it (≥ n_partners_summed)
    computed_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (period, reporter, product_nc, flow)
);
CREATE INDEX idx_eu_world_analyser ON eurostat_world_aggregates
  USING btree (flow, product_nc text_pattern_ops, period)
  INCLUDE (value_eur, quantity_kg, reporter);

-- Eurostat's current headline series, one row per version read ("vintage").
-- The monthly bulk files above are read once per month and never again, and
-- Eurostat goes on revising: on 16 December 2026 its current figures for
-- EU-27 imports from China stood 3% to 6% above the stored ones for 2025 and
-- January to July 2026. eurostat_current.py reads the whole monthly series
-- for EU-27 trade with China, Hong Kong and Macao (all goods) from Eurostat's
-- Comext data service in one request and keeps every distinct response:
-- the raw bytes in source_snapshots, the parsed cells below. Append-only;
-- at most one vintage per (series_set, content_sha256). The comparative-facts
-- loader reads the latest vintage for the EU-27 headline lines. See
-- migrations/2026-12-16c-eurostat-series-vintages.sql.
CREATE TABLE eurostat_series_vintages (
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
CREATE INDEX idx_eurostat_series_vintages_fetched
    ON eurostat_series_vintages (series_set, fetched_at DESC);

CREATE TABLE eurostat_series_vintage_rows (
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
CREATE INDEX idx_eurostat_series_vintage_rows_cell
    ON eurostat_series_vintage_rows (partner, flow, period, vintage_id);

-- HMRC OTS (Overseas Trade Statistics) raw rows. Phase 6.1: parallel to
-- eurostat_raw_rows but for UK-side (reporter=GB) trade. Sourced from
-- https://api.uktradeinfo.com/OTS via OData. UK uses CN8 codes (matching
-- Eurostat one-for-one). Native currency is GBP; value_eur is computed at
-- ingest using the period's GBP/EUR FX rate so analyser queries can sum
-- across sources without per-row FX lookups. flow_type_id is HMRC's
-- native code (1=EU Imports, 2=EU Exports, 3=Non-EU Imports, 4=Non-EU
-- Exports); the normalised flow column collapses imports (1+3) and
-- exports (2+4) so the analyser can use the same predicate as it does
-- for eurostat. SuppressionIndex flags rows where Value is suppressed
-- for confidentiality (small numbers from few traders); analysers should
-- typically filter SuppressionIndex = 0.
CREATE TABLE hmrc_raw_rows (
    id                    BIGSERIAL PRIMARY KEY,
    scrape_run_id         BIGINT      NOT NULL REFERENCES scrape_runs(id),
    period                DATE        NOT NULL,
    reporter              TEXT        NOT NULL DEFAULT 'GB',
    partner               TEXT        NOT NULL,    -- ISO-2 from CountryCodeAlpha
    product_nc            TEXT        NOT NULL,    -- Cn8Code, zero-padded 8 chars
    product_hs6           TEXT,
    product_hs4           TEXT,
    product_hs2           TEXT,
    flow_type_id          SMALLINT    NOT NULL,    -- HMRC native: 1/2/3/4
    flow                  INT         NOT NULL,    -- normalised: 1=any import, 2=any export
    suppression_index     SMALLINT    NOT NULL DEFAULT 0,
    port_id               INTEGER,
    value_gbp             NUMERIC,
    value_eur             NUMERIC,                  -- ingest-time conversion via fx_rates
    net_mass_kg           NUMERIC,
    suppl_unit            NUMERIC,
    inserted_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_hmrc_raw_period_partner ON hmrc_raw_rows (period, partner, product_nc);
CREATE INDEX idx_hmrc_raw_run ON hmrc_raw_rows (scrape_run_id);
-- Mirror of idx_eu_raw_analyser shape. The hs-group analyser helpers
-- (Phase 6.0.6) want flow + partner + product_nc-prefix index-only scans;
-- INCLUDE value_eur + net_mass_kg keeps it covering. value_eur is the
-- pre-converted column so the analyser sums in EUR directly.
CREATE INDEX idx_hmrc_raw_analyser ON hmrc_raw_rows
  USING btree (flow, partner, product_nc text_pattern_ops, period)
  INCLUDE (value_eur, net_mass_kg, reporter);

CREATE TABLE observations (
    id                  BIGSERIAL PRIMARY KEY,
    release_id          BIGINT      NOT NULL REFERENCES releases(id),
    scrape_run_id       BIGINT      NOT NULL REFERENCES scrape_runs(id),
    -- Period window
    period_kind         TEXT        NOT NULL,      -- 'monthly' | 'ytd'
    -- Dimensions
    flow                TEXT,                      -- 'export' | 'import' | 'total'
    reporter_country    TEXT,                      -- NULL for GACC (China implicit); ISO-2 EU member state for Eurostat
    partner_country     TEXT,                      -- ISO-2 for Eurostat; free-text label for GACC
    partner_label_raw   TEXT,
    partner_indent      INT,
    partner_is_subset   BOOLEAN,
    hs_code             TEXT,                      -- HS-CN8 from Eurostat (zero-padded 8 chars); NULL for GACC headline rows
    commodity_label     TEXT,                      -- e.g. 'Plastic products' for GACC; NULL for Eurostat (use hs_code)
    -- Measures
    value_amount        NUMERIC,
    value_currency      TEXT,                      -- 'CNY' | 'USD' | 'EUR'
    quantity            NUMERIC,
    quantity_unit       TEXT,
    -- Provenance + versioning (within a single release)
    source_row          JSONB       NOT NULL,      -- aggregation metadata for Eurostat; raw parsed row for GACC
    eurostat_raw_row_ids BIGINT[],                 -- FK array into eurostat_raw_rows for Eurostat-derived observations
    hmrc_raw_row_ids     BIGINT[],                 -- FK array into hmrc_raw_rows for HMRC-derived observations
    version_seen        INT         NOT NULL DEFAULT 1,
    inserted_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_obs_release ON observations (release_id);
CREATE INDEX idx_obs_dims ON observations (release_id, flow, period_kind, reporter_country, partner_country, hs_code);
CREATE INDEX idx_obs_hs ON observations (hs_code) WHERE hs_code IS NOT NULL;

-- Journalist-curated product groupings. Empty by default; populated per-investigation.
-- hs_patterns are SQL LIKE patterns matched against observations.hs_code, e.g. {'870380%', '870370%'}
-- for plug-in hybrid passenger cars.
CREATE TABLE hs_groups (
    id              BIGSERIAL PRIMARY KEY,
    name            TEXT        NOT NULL UNIQUE,  -- stable internal key: findings snapshot it into detail.group.name; analysers + tests key off it. Don't rename in place without superseding affected findings.
    display_name    TEXT,                         -- journalist-editable reader-facing label; NULL → use name. Resolved COALESCE(display_name, name) at render time (db.group_display_names) so the display can change without touching the key.
    description     TEXT,
    hs_patterns     TEXT[]      NOT NULL,
    created_by      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- hs_patterns are journalist-editable and spliced into SQL LIKE clauses, so
    -- a malformed entry silently produces a wrong group total. Enforce the
    -- convention: each pattern is 2–8 digits then '%' (e.g. '85%', '850760%'),
    -- the array is non-empty, and no element is NULL. This blocks junk like
    -- '8%', a stray '%', or a missing '%'; it deliberately can't catch a
    -- semantically-wrong-but-valid prefix (that's an editorial judgement). The
    -- 000TOTAL sweep that a regex-valid '00%'/'000%' would cause is closed at
    -- query level in anomalies._hs_pattern_or_clause. See finding A3,
    -- dev_notes/2026-06-25-adversarial-correctness-review.md.
    CONSTRAINT hs_groups_patterns_valid CHECK (
        array_position(hs_patterns, NULL) IS NULL
        AND array_to_string(hs_patterns, ',') ~ '^[0-9]{2,8}%(,[0-9]{2,8}%)*$'
    )
);

-- =============================================================================
-- Lookup tables for cross-source work.
-- These exist to keep normalisation logic transparent (principle: don't bury
-- mappings in code). Each derived/linked record FKs back to rows here.
-- =============================================================================

-- Country-name → ISO-2 mapping per source. Aggregate labels (e.g. "European Union")
-- have iso2 = NULL and aggregate_kind populated. Confidence allows journalists to
-- weigh how sure we are about a mapping when interpreting findings.
CREATE TABLE country_aliases (
    id              BIGSERIAL PRIMARY KEY,
    source          TEXT        NOT NULL,        -- 'gacc' | 'eurostat' | etc.
    raw_label       TEXT        NOT NULL,
    iso2            TEXT,                        -- NULL for aggregate labels
    aggregate_kind  TEXT,                        -- 'eu_bloc' | 'asean' | 'rcep' | 'belt_road' | 'region' | 'world' | NULL
    confidence      TEXT        NOT NULL CHECK (confidence IN ('high', 'probable', 'tentative')),
    method          TEXT        NOT NULL,        -- e.g. 'name match', 'iso2 native', 'aggregate'
    notes           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, raw_label)
);
CREATE INDEX idx_country_aliases_lookup ON country_aliases (source, raw_label);

-- Composition of aggregate labels (EU bloc, ASEAN, etc.). Every member is recorded
-- as a row with provenance + optional valid_from/valid_to so historical bloc
-- changes (e.g. Brexit) are queryable rather than implicit.
CREATE TABLE country_aggregate_members (
    id                  BIGSERIAL PRIMARY KEY,
    aggregate_alias_id  BIGINT      NOT NULL REFERENCES country_aliases(id) ON DELETE CASCADE,
    member_iso2         TEXT        NOT NULL,
    valid_from          DATE,                        -- NULL = no lower bound
    valid_to            DATE,                        -- NULL = current
    source              TEXT        NOT NULL,        -- citation for the membership claim
    notes               TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (aggregate_alias_id, member_iso2, valid_from)
);
CREATE INDEX idx_agg_members_alias ON country_aggregate_members (aggregate_alias_id);
CREATE INDEX idx_agg_members_iso2  ON country_aggregate_members (member_iso2);

-- Known caveats journalists should be aware of when interpreting cross-source comparisons.
-- Findings reference caveats by code so we don't duplicate the explanation each time.
CREATE TABLE caveats (
    code            TEXT        PRIMARY KEY,
    summary         TEXT        NOT NULL,
    detail          TEXT,
    applies_to      TEXT[],                      -- finding subkinds this caveat applies to, e.g. {mirror_gap}
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Known transshipment hubs. When a mirror_gap finding's partner_iso2 sits in
-- this table, the analyser auto-attaches a `transshipment_hub` caveat and
-- adds a body annotation flagging that the gap may reflect routing rather
-- than direct trade. Membership is journalist-editable (each row has an
-- evidence_url so the editorial basis is queryable). Phase 2.1 of
-- dev_notes/history.md.
CREATE TABLE transshipment_hubs (
    iso2          TEXT        PRIMARY KEY,
    notes         TEXT,
    evidence_url  TEXT,
    created_by    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Reader-facing context for a mirror_gap partner that is NOT a documented
-- transshipment hub but whose gap still needs explaining (e.g. Italy: large
-- and persistent, cause not established). Deliberately separate from
-- transshipment_hubs so a note here never attaches the `transshipment_hub`
-- caveat — that would assert a routing explanation the evidence doesn't
-- support. The analyser copies the note into detail.partner_note and the
-- renderers show it beside the finding. Journalist-editable, like the hubs.
CREATE TABLE mirror_gap_partner_notes (
    iso2          TEXT        PRIMARY KEY,
    notes         TEXT        NOT NULL,
    evidence_url  TEXT,
    created_by    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- CIF/FOB baseline percentages with provenance. `partner_iso2 IS NULL` is the
-- global default (UNCTAD/WTO ~7.5% Eurostat-higher than GACC for the same
-- flow, before any other effects). Per-partner rows override the global
-- default when present. The mirror_gap analyser records both the value used
-- and the source row in each finding's `detail.cif_fob_baseline` block, so
-- a journalist can audit the editorial basis. Phase 2.2 of
-- dev_notes/history.md.
CREATE TABLE cif_fob_baselines (
    id            BIGSERIAL   PRIMARY KEY,
    partner_iso2  TEXT,                            -- NULL = global default; otherwise specific partner
    baseline_pct  NUMERIC     NOT NULL,            -- e.g. 0.075 for 7.5%
    source        TEXT        NOT NULL,            -- citation, e.g. 'UNCTAD Maritime Transport Review 2024'
    source_url    TEXT,
    notes         TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- At most one active row per partner (or one global) makes lookup deterministic.
CREATE UNIQUE INDEX uq_cif_fob_baselines_partner ON cif_fob_baselines ((COALESCE(partner_iso2, '_GLOBAL_')));

-- FX rates with explicit provenance. We never mutate observation values; conversions
-- to a common currency (e.g. EUR) are derived at query time using these rates.
CREATE TABLE fx_rates (
    id              BIGSERIAL PRIMARY KEY,
    currency_from   TEXT        NOT NULL,        -- ISO-4217 e.g. 'CNY', 'USD'
    currency_to     TEXT        NOT NULL,        -- usually 'EUR'
    rate_date       DATE        NOT NULL,
    rate            NUMERIC     NOT NULL,        -- amount_in_to = amount_in_from * rate
    rate_source     TEXT        NOT NULL,        -- e.g. 'ECB monthly average'
    rate_source_url TEXT,
    notes           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (currency_from, currency_to, rate_date, rate_source)
);
CREATE INDEX idx_fx_lookup ON fx_rates (currency_from, currency_to, rate_date DESC);

-- Cross-source links between observations. Confidence is editorial: never assert
-- universal identity — surface that this PAIR is a candidate / probable /
-- corroborated linkage, with the method spelled out.
CREATE TABLE cross_source_links (
    id              BIGSERIAL PRIMARY KEY,
    obs_a_id        BIGINT      NOT NULL REFERENCES observations(id),
    obs_b_id        BIGINT      NOT NULL REFERENCES observations(id),
    link_kind       TEXT        NOT NULL,        -- 'mirror_trade' | 'aggregate_member' | 'hs_group' | etc.
    confidence      TEXT        NOT NULL CHECK (confidence IN ('candidate', 'probable', 'corroborated')),
    method_notes    JSONB       NOT NULL,        -- the comparison method, normalisation steps used, etc.
    caveat_codes    TEXT[],                      -- FK into caveats.code
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_csl_obs_a ON cross_source_links (obs_a_id);
CREATE INDEX idx_csl_obs_b ON cross_source_links (obs_b_id);
CREATE INDEX idx_csl_kind ON cross_source_links (link_kind, confidence);

CREATE TABLE findings (
    id                  BIGSERIAL PRIMARY KEY,
    scrape_run_id       BIGINT      NOT NULL REFERENCES scrape_runs(id),
    kind                TEXT        NOT NULL,    -- 'anomaly' | 'llm_topline'
    subkind             TEXT,                    -- 'zscore' | 'yoy' | 'mom' | 'rank_shift' | 'mirror_gap' | 'mix_substitution' | 'narrative'
    observation_ids     BIGINT[],                -- supporting rows for provenance
    hs_group_ids        BIGINT[],                -- which group(s) this finding pertains to
    score               NUMERIC,
    title               TEXT,
    body                TEXT,
    detail              JSONB,
    editorial_status    TEXT        NOT NULL DEFAULT 'open'
                        CHECK (editorial_status IN ('open', 'noted', 'investigating', 'published', 'dismissed')),
    editorial_notes     TEXT,
    editorial_updated_at TIMESTAMPTZ,
    -- Idempotency + revision history (Phase 1.1, see dev_notes/history.md):
    -- Each emitted finding declares a `natural_key_hash` (deterministic hash of
    -- subkind + identity fields, e.g. (hs_group_id, period)) and a `value_signature`
    -- (hash of the meaningful values that would change story-wise if the underlying
    -- data revised). On re-run, the emit_finding helper looks up the existing
    -- un-superseded row by natural_key_hash and either bumps `last_confirmed_at`
    -- (values unchanged) or inserts a new row + supersedes the old one (values
    -- moved). The supersede chain preserves the revision history — newsworthy in
    -- itself when Eurostat republishes data.
    natural_key_hash         TEXT,
    value_signature          TEXT,
    superseded_at            TIMESTAMPTZ,
    superseded_by_finding_id BIGINT      REFERENCES findings(id),
    last_confirmed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_findings_run ON findings (scrape_run_id);
CREATE INDEX idx_findings_kind ON findings (kind, subkind);
CREATE INDEX idx_findings_status ON findings (editorial_status, created_at DESC);
-- DB-enforced idempotency: at most one active (un-superseded) finding per natural key.
CREATE UNIQUE INDEX uq_findings_active_natural_key
    ON findings (natural_key_hash) WHERE superseded_at IS NULL;
CREATE INDEX idx_findings_supersede_chain
    ON findings (superseded_by_finding_id) WHERE superseded_by_finding_id IS NOT NULL;

-- =============================================================================
-- Seed data
-- =============================================================================

-- GACC partner labels observed in section-4 release pages, mapped to ISO-2.
-- Aggregate labels (EU, ASEAN, regions) have iso2 = NULL; their aggregate_kind
-- tells the comparator how to handle them.
INSERT INTO country_aliases (source, raw_label, iso2, aggregate_kind, confidence, method, notes) VALUES
  ('gacc', 'Germany',                                                  'DE',  NULL,         'high', 'name match', NULL),
  ('gacc', 'France',                                                   'FR',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Italy',                                                    'IT',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Netherlands',                                              'NL',  NULL,         'high', 'name match', NULL),
  ('gacc', 'United States (US)',                                       'US',  NULL,         'high', 'name match', NULL),
  ('gacc', 'United Kingdom (UK)',                                      'GB',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Japan',                                                    'JP',  NULL,         'high', 'name match', NULL),
  ('gacc', 'R. O. Korea',                                              'KR',  NULL,         'high', 'name match', 'Republic of Korea (South Korea)'),
  ('gacc', 'Russian Federation',                                       'RU',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Australia',                                                'AU',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Canada',                                                   'CA',  NULL,         'high', 'name match', NULL),
  ('gacc', 'New Zealand',                                              'NZ',  NULL,         'high', 'name match', NULL),
  ('gacc', 'India',                                                    'IN',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Brazil',                                                   'BR',  NULL,         'high', 'name match', NULL),
  ('gacc', 'South Africa',                                             'ZA',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Vietnam',                                                  'VN',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Malaysia',                                                 'MY',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Thailand',                                                 'TH',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Singapore',                                                'SG',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Indonesia',                                                'ID',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Philippines',                                              'PH',  NULL,         'high', 'name match', NULL),
  ('gacc', 'Hong Kong, China',                                         'HK',  NULL,         'high', 'name match', 'SAR of China — Eurostat may not match composition'),
  ('gacc', 'Taiwan, China',                                            'TW',  NULL,         'high', 'name match', 'Eurostat reporter convention may differ'),
  ('gacc', 'European Union',                                           NULL,  'eu_bloc',    'high', 'aggregate',  'Composition per release footnote (27 countries as of 2026)'),
  ('gacc', 'ASEAN',                                                    NULL,  'asean',      'high', 'aggregate',  'Brunei, Myanmar, Cambodia, Indonesia, Laos, Malaysia, Philippines, Singapore, Thailand, Vietnam'),
  ('gacc', 'Latin America',                                            NULL,  'region',     'high', 'aggregate',  'Region; GACC does not enumerate composition'),
  ('gacc', 'Africa',                                                   NULL,  'region',     'high', 'aggregate',  'Region'),
  ('gacc', 'Regional Comprehensive Economic Partnership',              NULL,  'rcep',       'high', 'aggregate',  'RCEP — Brunei, Myanmar, Cambodia, Indonesia, Laos, Malaysia, Philippines, Singapore, Thailand, Vietnam, Japan, South Korea, Australia, New Zealand'),
  ('gacc', 'Jointly build the countries along Belt and Road Routes',   NULL,  'belt_road',  'high', 'aggregate',  'Per https://www.yidaiyilu.gov.cn — composition varies'),
  ('gacc', 'Total',                                                    NULL,  'world',      'high', 'aggregate',  'World total — China''s reported total trade');

-- EU 27 membership for the 'European Union' aggregate (per the GACC release
-- footnote, which lists 27 countries as of 2026). Note Eurostat uses GR (not EL)
-- for Greece so the iso2 codes here align with our `eurostat_raw_rows.reporter`.
INSERT INTO country_aggregate_members (aggregate_alias_id, member_iso2, source, notes)
SELECT ca.id, m, 'GACC release footnote, Mar 2026', 'EU 27 as of 2026; Brexit reflected (UK absent)'
  FROM country_aliases ca,
       unnest(ARRAY[
           'AT','BE','BG','CY','CZ','DE','DK','EE','ES','FI','FR','GR','HR','HU',
           'IE','IT','LT','LU','LV','MT','NL','PL','PT','RO','SE','SI','SK'
       ]) m
 WHERE ca.source = 'gacc' AND ca.raw_label = 'European Union';

-- HS-CN8 patterns for component-trend analysis. Patterns use SQL LIKE
-- semantics; '850760%' matches every 8-digit code starting 850760.
-- This list is journalist-editable: refine via SQL UPDATE (the patterns are
-- a TEXT[] column) or add new groups via INSERT. New findings will be
-- generated against the new definitions on the next analysis run.
INSERT INTO hs_groups (name, description, hs_patterns, created_by) VALUES
  ('EV batteries (Li-ion)',
   'Lithium-ion accumulators (HS 850760) — the dominant battery type for electric vehicles and stationary storage.',
   ARRAY['850760%'], 'seed'),
  ('Solar PV cells & modules',
   'Photovoltaic cells assembled (HS 854142) and PV cells in modules/panels (HS 854143). Captures Chinese-manufactured solar panels imported into the EU.',
   ARRAY['854142%', '854143%'], 'seed'),
  ('Solar/grid inverters (broad)',
   'Static converters HS 850440 — includes solar inverters but also non-solar grid inverters and other DC-DC converters. Broad bucket; refine to specific CN8 codes (e.g. 85044020) if a tighter solar-only signal is needed.',
   ARRAY['850440%'], 'seed'),
  -- NB "Wind turbine components" was retired 2026-06-22 (material-vs-application
  -- audit): two of its three patterns (850300 generator parts, 730820 steel
  -- towers) weren't wind-specific, so it conflated wind with general
  -- electrical/steel trade. The precise "Wind generating sets only" (850231)
  -- below survives; the "Wind power" theme in labels.py gathers wind-relevant
  -- groups as an overlapping lens. See migrations/2026-06-22b-display-name-col-and-retire-wind.sql.
  ('Rare-earth materials',
   'Rare-earth metals (280530), cerium compounds (284610), other rare-earth compounds (284690).',
   ARRAY['280530%', '284610%', '284690%'], 'seed'),
  ('Steel (broad)',
   'HS chapter 72 — iron and steel. Broad chapter; finer subgroups can be added (e.g. just flat-rolled finished steel) for specific stories.',
   ARRAY['72%'], 'seed'),
  ('Aluminium (broad)',
   'HS chapter 76 — aluminium and articles thereof.',
   ARRAY['76%'], 'seed'),
  ('Motor-vehicle parts',
   'HS 8708 — parts and accessories of motor vehicles. Includes the components flagged in editorial brief (axles, brakes, clutches, etc.) but not engines or batteries.',
   ARRAY['8708%'], 'seed'),
  ('Machine tools',
   'HS 8456-8463 — metalworking machine tools (numerically-controlled, conventional, presses, lathes, etc.).',
   ARRAY['8456%', '8457%', '8458%', '8459%', '8460%', '8461%', '8462%', '8463%'], 'seed'),
  ('Industrial fasteners',
   'Threaded fasteners — screws and bolts (731815), nuts (731816), other threaded articles (731819).',
   ARRAY['731815%', '731816%', '731819%'], 'seed'),
  ('Electrical equipment & machinery (chapters 84-85, broad)',
   'HS chapters 84 (machinery and mechanical appliances) + 85 (electrical machinery and equipment). Broad — useful for the headline component-trade total often cited in trade press. Refine to specific HS-4 sub-headings for narrower investigations.',
   ARRAY['84%', '85%'], 'seed'),
  -- Added after Lisa O'Carroll's Apr 2026 piece — these groups produce findings
  -- that map directly onto sentences in her article ("Chinese EV sales doubled",
  -- "China still accounts for 93% of permanent magnets", etc.).
  ('Permanent magnets',
   'HS 8505 — electromagnets and permanent magnets. Lisa O''Carroll (Apr 2026): China supplies 93% of EU permanent magnet imports, volumes up 18% YoY.',
   ARRAY['8505%'], 'seed:lisa_article'),
  ('Finished cars (broad)',
   'HS 8703 — motor cars and other motor vehicles principally designed for the transport of persons. Headline "China shock" category.',
   ARRAY['8703%'], 'seed:lisa_article'),
  ('EV + hybrid passenger cars',
   'HS 870380 (battery-electric, BEV), 870360 (plug-in hybrid, petrol) and 870370 (plug-in hybrid, diesel) — the battery-electric + plug-in-hybrid set that makes up China''s new-energy-vehicle (NEV) export category (ex-FCEV), whose surge from $11bn to $20.6bn Q1 YoY drove the Apr 2026 Guardian story. CORRECTION (2026-06-22): the prior description mislabelled 870360 as "HEV non-plug-in" and 870370 as plain "PHEV" — per HS 2022 both 870360 (petrol) and 870370 (diesel) are PLUG-IN hybrids; the non-plug-in hybrids are 870340/870350 and live in the sibling "Conventional hybrids (HEV, non-plug-in)" group. The HS patterns were always correct (BEV + both PHEV codes); only the prose was wrong. NB the EU''s Oct 2024 countervailing duties hit BEVs (870380) only — the two plug-in-hybrid codes here are outside that tariff scope, which is what makes a BEV-vs-PHEV split editorially live.',
   ARRAY['870380%', '870370%', '870360%'], 'seed:lisa_article'),
  ('Pork (HS 0203)',
   'HS 0203 — meat of swine, fresh, chilled or frozen. EU exports to China declined notably in Feb 2026 (Soapbox/Lisa).',
   ARRAY['0203%'], 'seed:lisa_article'),
  -- Added after Tan's May 2026 The Conversation piece on wind turbines —
  -- isolates finished generating sets from the broader components group
  -- so 'is China selling more turbines' can be answered without confusion
  -- with 'is China selling more wind-related metalwork'.
  ('Wind generating sets only',
   'HS 850231 — wind-powered electric generating sets: the finished-turbine flow, cleanly isolated from generator parts and steel towers. (Supersedes the retired broad "Wind turbine components" group, whose 850300/730820 patterns weren''t wind-specific; the "Wind power" theme in labels.py now gathers wind-relevant groups as a lens.)',
   ARRAY['850231%'], 'seed:tan_article'),
  -- Added after the Soapbox validation pass (dev_notes/2026-05-11-soapbox-validation.md).
  -- Soapbox routinely cites pork meat and pork offal separately — both as
  -- targets of China''s anti-dumping action and the resulting volume drops
  -- (e.g. 2025 meat -11%, offal -3%). The existing Pork (HS 0203) group covers
  -- meat only; offal sits in HS 0206 sub-codes which were previously
  -- invisible to the tool.
  ('Pork offal (HS 0206 swine)',
   'HS 0206 swine sub-codes — 020630 (fresh/chilled), 020641 (frozen liver), 020649 (frozen other). Sibling to "Pork (HS 0203)". Soapbox tracks pork meat and pork offal separately when reporting on EU-China pork trade and China''s anti-dumping action; surfacing each as its own finding makes both story sides directly quotable.',
   ARRAY['020630%', '020641%', '020649%'], 'seed:soapbox_validation'),
  -- Added after the Soapbox validation pass (dev_notes/2026-05-11-soapbox-validation.md).
  -- The broad Permanent magnets (HS 8505) group spans electromagnets,
  -- electromagnetic couplings and various other 8505 sub-codes. The
  -- editorially-loaded story — sintered NdFeB magnets, ~93% from China,
  -- critical for EV motors / wind turbines / advanced electronics — sits in
  -- CN8 85051110 specifically. Broad-group volume YoY at 2026-02 was +1.4%;
  -- 85051110 alone is +18% (matches Soapbox 2026-04-27 to the percentage
  -- point). Sub-group surfaces the editorial signal that the broad chapter
  -- dilutes. Also the same code Phase 3 found qwen3 hallucinating about
  -- (the "93% of permanent magnets" line) — having the tool emit this
  -- finding independently closes that LLM-hallucination loop.
  ('Sintered NdFeB magnets (CN8 85051110)',
   'CN8 85051110 — sintered neodymium-iron-boron permanent magnets. Narrower than "Permanent magnets" (HS 8505 broad). Critical input for EV traction motors, wind-turbine generators, robotics, advanced electronics. China supplies the dominant share of extra-EU imports.',
   ARRAY['85051110%'], 'seed:soapbox_validation'),
  -- Added after the Soapbox validation pass (dev_notes/2026-05-11-soapbox-validation.md, A2.3).
  -- Natural graphite in powder/flake form (HS 250410) has been under
  -- China export-licence control since late 2023 on dual-use grounds.
  -- Soapbox 2026-04-27: "EU imports of natural graphite from China fell
  -- 22% in early 2026" — directly testable. HS 250490 (other graphite,
  -- mostly bulk/lump) is a much smaller flow and editorially separate.
  ('Natural graphite (HS 250410)',
   'CN8 250410 — natural graphite in powder or flake form. Under China export-licence control since late 2023 on dual-use grounds; supply concentration and policy direction are recurring Soapbox / Reuters / FT story material. Narrower than chapter-level HS 2504 (which also includes lump and other forms).',
   ARRAY['250410%'], 'seed:soapbox_validation'),
  -- Added after the 2026-05-12 A1 re-test
  -- (dev_notes/2026-05-11-soapbox-validation.md#a1-2026-05-11). Soapbox's
  -- A1 headline analytical move is the "China share of EU imports by qty
  -- vs value" pattern across less-visible inputs: amino acids, adipic acid,
  -- choline, vanillin, ethylvanillin, feed premixes, inorganic acids,
  -- aldehyde/ketone acids. China-side YoY at HS-group granularity is
  -- directly testable today; the share metric needs the partner_share
  -- analyser (roadmap step 4). These groups give us the YoY half on the
  -- next periodic run.
  ('Amino acids (HS 2922)',
   'HS 2922 — oxygen-function amino-compounds (broad chapter). Strictly speaking the chapter covers amino-alcohols, amino-phenols, amino-ethers and amino-aldehydes as well as classical amino acids (lysine, methionine, threonine and the wider feed/food/pharma family) — frame findings as "oxygen-function amino-compounds" or "the HS 2922 amino-compound family" rather than implying every line is a pure amino acid. Refine to specific CN8 sub-codes if a story rests on one compound.',
   ARRAY['2922%'], 'seed:soapbox_a1_2026_05_12'),
  ('Adipic acid (HS 291712)',
   'HS 291712 — adipic acid (hexanedioic acid), its salts and esters. Key feedstock for nylon-66 fibre and polyurethanes; recurring anti-dumping flashpoint.',
   ARRAY['291712%'], 'seed:soapbox_a1_2026_05_12'),
  ('Choline (HS 292310)',
   'HS 292310 — choline and its salts (incl. choline chloride). Feed additive (animal nutrition) and pharma-adjacent input.',
   ARRAY['292310%'], 'seed:soapbox_a1_2026_05_12'),
  ('Vanillin and ethylvanillin (HS 29124100 + 29124200)',
   'CN8 29124100 (vanillin) + 29124200 (ethylvanillin). Flavouring and fragrance inputs; pharma-adjacent. Sibling codes carried in one group so headline findings cover both compounds.',
   ARRAY['29124100%', '29124200%'], 'seed:soapbox_a1_2026_05_12'),
  ('Feed premixes (HS 230990)',
   'HS 230990 — preparations of a kind used in animal feeding, other than dog or cat food (broad chapter). "Premixes" is the editorial shorthand but the chapter also includes other compound-feed preparations, mineral mixes and feed-grade vitamin blends. Frame findings as "HS 230990 animal-feeding preparations" rather than narrowing to "premixes" specifically.',
   ARRAY['230990%'], 'seed:soapbox_a1_2026_05_12'),
  ('Inorganic acids (HS 2811)',
   'HS 2811 — other inorganic acids and other inorganic oxygen compounds of non-metals (broad chapter). Mixes acids, oxides and halides — frame findings as "HS 2811 inorganic chemicals" rather than narrowing to "inorganic acids" alone. Refine to specific CN8 sub-codes if a story rests on a particular compound.',
   ARRAY['2811%'], 'seed:soapbox_a1_2026_05_12'),
  ('Aldehyde/ketone acids (HS 2918)',
   'HS 2918 — carboxylic acids with additional oxygen function (broad chapter; covers aldehyde-acids, ketone-acids, hydroxy-acids and related). Frame findings as "HS 2918 oxygen-functional carboxylic acids" rather than narrowing to one sub-class.',
   ARRAY['2918%'], 'seed:soapbox_a1_2026_05_12'),
  -- Rare-earth sub-buckets matching the 2023 EU CN8 revision split of
  -- HS 284690. Soapbox A1 contrasts a "dark-red bucket" (90% China share,
  -- bulk volume) with a "blue bucket" containing dysprosium and terbium.
  -- The blue bucket maps cleanly to CN8 28469060 (compounds of gadolinium,
  -- terbium or dysprosium). Adding all four post-2023 splits so the
  -- existing broad "Rare-earth materials" group stops conflating heavy and
  -- light REE flows. Element labels per Eurostat CN8 2024 nomenclature.
  ('Lanthanum compounds (CN8 28469040)',
   'CN8 28469040 — lanthanum compounds (inorganic or organic). Bulk-volume light rare-earth element; principal end uses are fluid-cracking catalysts (petroleum refining) and certain battery alloys. The high-tonnage bucket within the post-2023 EU CN8 split of HS 284690.',
   ARRAY['28469040%'], 'seed:soapbox_a1_2026_05_12'),
  ('Praseodymium/neodymium/samarium compounds (CN8 28469050)',
   'CN8 28469050 — compounds of praseodymium, neodymium or samarium. Neodymium is the key element in NdFeB permanent magnets (EV traction motors, wind-turbine generators). Smaller tonnage than the lanthanum bucket but a directly magnet-relevant flow.',
   ARRAY['28469050%'], 'seed:soapbox_a1_2026_05_12'),
  ('Gadolinium/terbium/dysprosium compounds (CN8 28469060)',
   'CN8 28469060 — compounds of gadolinium, terbium or dysprosium. Dy and Tb are added in small quantities to high-end NdFeB magnets to maintain coercivity at elevated operating temperatures. Small tonnage, high unit value — the heavy-REE bucket whose value can move sharply on small volume swings.',
   ARRAY['28469060%'], 'seed:soapbox_a1_2026_05_12'),
  ('Europium/holmium/erbium/thulium/ytterbium/lutetium/yttrium compounds (CN8 28469070)',
   'CN8 28469070 — compounds of europium, holmium, erbium, thulium, ytterbium, lutetium or yttrium. The other heavy-and-yttrium bucket in the post-2023 EU CN8 split. Yttrium dominates by volume (phosphors, ceramics, lasers); the heavier lanthanide elements are smaller flows but strategically tracked.',
   ARRAY['28469070%'], 'seed:soapbox_a1_2026_05_12'),
  -- Tier 2 article-exposed gaps. MPPT inverters: CN8 85044084 was only
  -- introduced from 1 Jan 2026, so the analyser will skip with
  -- insufficient_history until ~mid-2027. Adding now so the 24mo window
  -- catches the code's first finding when ready. Civil aircraft: covers
  -- the EU-side import story (Comac C919 ramp); the article''s Boeing-
  -- vs-Airbus claim is China-as-importer which our partner-side ingest
  -- can''t reach, but the EU-side flow is editorially adjacent.
  ('MPPT solar inverters (CN8 85044084)',
   'CN8 85044084 — MPPT solar photovoltaic inverters, separated out by the EU from 1 Jan 2026 from the broader HS 850440 bucket. Will skip with insufficient_history until ~24 months of data accumulate; included now so the next valid window picks it up automatically.',
   ARRAY['85044084%'], 'seed:soapbox_a1_2026_05_12'),
  ('Photovoltaic inverters (CN8 85044086)',
   'CN8 85044086 — photovoltaic inverters (the sub-code of HS 850440 explicitly for PV inverters, distinct from IT power supplies, traction converters, etc. also classified under 850440). This is the narrowest available pre-2026 code matching Soapbox A1''s "EU solar inverter imports" framing. From 1 Jan 2026 onward Eurostat split out CN8 85044084 (MPPT specifically) from this code, so trend continuity post-2026 may need both codes combined.',
   ARRAY['85044086%'], 'seed:soapbox_a1_2026_05_12'),
  ('Civil aircraft (HS 8802)',
   'HS 8802 — powered aircraft (broad chapter; covers helicopters, aeroplanes, gliders and unmanned aircraft across all weights). "Civil aircraft" is the editorial shorthand for the predominantly civil flows seen in EU trade. Large civil aircraft specifically sit at CN8 880240 (unladen weight >15,000 kg) — refine to that sub-code if a story rests on the wide-body / jetliner segment. Captures EU-side imports from China and exports to China; the China-as-importer flow is not in this dataset.',
   ARRAY['8802%'], 'seed:soapbox_a1_2026_05_12'),
  -- Added after Lisa O'Carroll's Jun 2026 sector-coverage questions
  -- (dev_notes/2026-06-22-lisa-sector-coverage-questions.md). Q1 was whether
  -- we cover the post-EV-tariff pivot toward plug-in hybrids and critical EV
  -- parts. Investigation found (a) the "EV + hybrid passenger cars" prose
  -- mislabelled the plug-in codes (corrected above), (b) conventional
  -- non-plug-in hybrids (870340/870350) were claimed but not actually in any
  -- group, and (c) electric traction motors had no coverage at all. These two
  -- groups close (b) and (c).
  ('Conventional hybrids (HEV, non-plug-in)',
   'HS 870340 (petrol + electric) and 870350 (diesel + electric) — full/mild hybrid cars that CANNOT be charged from an external source. Sibling to "EV + hybrid passenger cars" (which holds the battery-electric 870380 and the two plug-in-hybrid codes 870360/870370). Like PHEVs, conventional hybrids sit outside the EU''s Oct 2024 BEV-only countervailing duties, so this group lets the non-plug-in slice of the post-tariff import mix be tracked separately from BEVs and PHEVs.',
   ARRAY['870340%', '870350%'], 'seed:lisa_sector_q_2026_06'),
  ('Electric motors & generators (HS 8501, broad)',
   'HS 8501 — electric motors and generators (excluding generating sets). BROAD chapter: spans sub-watt motors, large industrial machines and alternators alike, so it is NOT an EV-traction-motor signal on its own. EV drive motors concentrate in the higher-power multiphase AC codes — chiefly CN8 85015350-85015399 (AC motors > 75 kW) — refine to those if a tighter EV signal is needed. Added for Lisa''s Jun 2026 question on the post-tariff pivot toward critical EV components: traction motors are the principal EV part captured by neither "Motor-vehicle parts" (HS 8708, which excludes motors and batteries) nor "EV batteries (Li-ion)" (HS 850760).',
   ARRAY['8501%'], 'seed:lisa_sector_q_2026_06'),
  -- Q2 expansion (Lisa, 2026-06-22): refined critical minerals + pharma APIs,
  -- material-named with applications carried by themes (labels.py). First
  -- tranche of dev_notes/2026-06-22-lisa-sector-coverage-questions.md;
  -- cosmetics/paint deferred to a round 2.
  ('Lithium chemicals (carbonate + hydroxide)',
   'Refined battery-grade lithium — lithium carbonate (283691) and lithium oxide/hydroxide (282520). The cathode-precursor feedstock; refining is heavily China-concentrated.',
   ARRAY['283691%', '282520%'], 'seed:lisa_q2_2026_06'),
  ('Cobalt (oxides, hydroxides & unwrought)',
   'Cobalt oxides/hydroxides (282200) and unwrought cobalt (810520). Battery-cathode input — DRC-mined, largely China-refined.',
   ARRAY['282200%', '810520%'], 'seed:lisa_q2_2026_06'),
  ('Manganese oxides',
   'Manganese oxides (282010) — battery-cathode (NMC) and steel input.',
   ARRAY['282010%'], 'seed:lisa_q2_2026_06'),
  ('Tungsten (HS 8101)',
   'Tungsten and articles, incl. powders and carbide (HS 8101). Under China export licensing from 2025; critical for cutting tools and defence.',
   ARRAY['8101%'], 'seed:lisa_q2_2026_06'),
  ('Gallium, germanium & other minor metals (HS 8112)',
   'HS 8112 — gallium, germanium, indium and other minor base metals (BROAD: also beryllium, chromium, hafnium, etc.). Gallium and germanium are the headline China export controls (2023); refine to CN8 (e.g. 811292) for a tighter Ga/Ge-only signal.',
   ARRAY['8112%'], 'seed:lisa_q2_2026_06'),
  ('Antimony (HS 8110)',
   'Antimony and articles (HS 8110). Under China export licensing from 2024; flame retardants, defence, PV glass.',
   ARRAY['8110%'], 'seed:lisa_q2_2026_06'),
  ('Titanium dioxide (CN8 320611)',
   'Titanium dioxide pigment (CN8 320611) — the dominant white pigment for paint, plastics and cosmetics, and a refined-mineral product. Its Paint and Cosmetics themes arrive with the round-2 expansion; until then it sits in its SITC division only.',
   ARRAY['320611%'], 'seed:lisa_q2_2026_06'),
  ('Antibiotics (HS 2941)',
   'HS 2941 — antibiotics. A core "Europe leans on Chinese active ingredients" category.',
   ARRAY['2941%'], 'seed:lisa_q2_2026_06'),
  ('Ibuprofen-class monocarboxylic acids (HS 2916)',
   'HS 2916 — unsaturated acyclic and cyclic monocarboxylic acids (BROAD; ibuprofen sits here among many others). Frame findings as "the HS 2916 acid family", not ibuprofen alone; refine to CN8 for a single API.',
   ARRAY['2916%'], 'seed:lisa_q2_2026_06'),
  ('Paracetamol-class amides (HS 2924)',
   'HS 2924 — carboxyamide-function compounds (BROAD; paracetamol/acetaminophen sits here). Frame findings as "the HS 2924 amide family"; refine to CN8 for a single API.',
   ARRAY['2924%'], 'seed:lisa_q2_2026_06'),
  ('Vitamins & provitamins (HS 2936)',
   'HS 2936 — provitamins and vitamins, unmixed or mixed. Feed/food/pharma input with China-concentrated supply.',
   ARRAY['2936%'], 'seed:lisa_q2_2026_06'),
  -- Engine parts + engines (Lisa, 2026-06-22): "more engine parts" for vehicles,
  -- domestic and industrial. 8708 (Motor-vehicle parts) excludes engines, so
  -- this is the engine side of the powertrain — alongside electric motors
  -- (8501), vehicle parts (8708) and batteries (850760).
  ('Engine parts (CN8 84099100 + 84099900)',
   'Parts of spark-ignition (84099100) and compression-ignition (84099900) piston engines. One bucket covers both passenger and industrial vehicle engines — HS does not split engine parts by vehicle class. Excludes aircraft engine parts (84091000). Complements "Motor-vehicle parts" (HS 8708), which excludes engines and motors.',
   ARRAY['84099100%', '84099900%'], 'seed:lisa_engine_parts_2026_06'),
  ('Internal-combustion engines (HS 8407 + 8408)',
   'Spark-ignition petrol (8407) and compression-ignition diesel (8408) piston engines. BROAD: road-vehicle engines sit in 8407.3x/8408.20, industrial/other in 8408.90, and marine/aircraft in 8407.1-2x/8408.10 — refine to those subheadings to separate domestic-vehicle from industrial engines if a story needs it.',
   ARRAY['8407%', '8408%'], 'seed:lisa_engine_parts_2026_06'),
  -- Q2 round 2 (Lisa, 2026-06-22): cosmetics + paint. Completes the Q2
  -- expansion. Material-named; the two new themes (Cosmetics & personal care,
  -- Paint & coatings) live in labels.py and also pick up the existing
  -- Titanium dioxide (320611) group as the pigment bridge between them.
  -- Deferred: surfactants (3402 — more cleaning than cosmetics) and broad
  -- pigments (3206 — overlaps the TiO2 group).
  ('Essential oils & fragrance mixtures (HS 3301 + 3302)',
   'Essential oils (3301) and the odoriferous fragrance mixtures (3302) blended from them — the scent base for perfumery and cosmetics (3302 also serves food/drink flavouring).',
   ARRAY['3301%', '3302%'], 'seed:lisa_q2_round2_2026_06'),
  ('Beauty, make-up & skin-care preparations (HS 3304)',
   'HS 3304 — finished beauty, make-up and skin-care preparations (incl. sunscreen, manicure/pedicure). The consumer cosmetics end-product.',
   ARRAY['3304%'], 'seed:lisa_q2_round2_2026_06'),
  ('Paints & varnishes (HS 3208-3210)',
   'Paints and varnishes — synthetic-polymer-based (3208), other (3209), and other paints/varnishes incl. prepared water pigments (3210). Finished coatings; the titanium-dioxide pigment that whitens most of them is its own group (CN8 320611).',
   ARRAY['3208%', '3209%', '3210%'], 'seed:lisa_q2_round2_2026_06'),
  -- Reporter-requested (2026-06), two clusters: (A) China→EU consumer/industrial
  -- exports — vapes/nicotine, nuclear, arms, munitions, coin-op gaming; and
  -- (B) energy/petrochemicals — crude (2709), refined (2710), gases (2711) — to
  -- test a reselling hypothesis on the export leg (member-state exports to China).
  -- See migrations/2026-06-24b-reporter-hs-groups.sql for the editorial note.
  ('Vapes, heated tobacco & nicotine products (HS 2404)',
   'HS 2404 — products for inhalation without combustion and other nicotine-intake products: e-cigarette/vape liquids and devices (240412/240419), heated-tobacco sticks (240411) and oral nicotine pouches (240491). A heading created in the 2022 HS revision, so the China→EU series starts 2022. China (Shenzhen especially) is the dominant global manufacturer of vaping hardware, making this a live consumer-health and disposable-vape-ban story.',
   ARRAY['2404%'], 'seed:reporter_request_2026_06'),
  ('Nuclear reactors & fuel elements (HS 8401)',
   'HS 8401 — nuclear reactors (840110), isotopic-separation machinery (840120), non-irradiated fuel elements/cartridges (840130) and parts (840140). Low-volume and lumpy — a single reactor component can spike a month — so read levels and multi-month windows rather than single-period YoY.',
   ARRAY['8401%'], 'seed:reporter_request_2026_06'),
  ('Arms parts & accessories (HS 9305)',
   'HS 9305 — parts and accessories of the weapons in headings 9301–9304 (military weapons, revolvers/pistols, other firearms, other arms). Pairs with "Munitions & ammunition (HS 9306)". Small and sensitive trade; dual-use and export-control angles make even modest flows newsworthy.',
   ARRAY['9305%'], 'seed:reporter_request_2026_06'),
  ('Munitions & ammunition (HS 9306)',
   'HS 9306 — bombs, grenades, missiles and other munitions of war (930690), plus shotgun cartridges (930621) and other cartridges/ammunition and parts (930630). Sibling to "Arms parts & accessories (HS 9305)". Low-volume and politically sensitive; treat single-month spikes with care.',
   ARRAY['9306%'], 'seed:reporter_request_2026_06'),
  ('Coin- & token-operated games (CN8 9504.30)',
   'CN8 9504.30 — games operated by coins, banknotes, cards or tokens (arcade and amusement machines), excluding automatic bowling equipment. Deliberately the 9504.30 subheading only, NOT all of HS 9504: it excludes video-game consoles (950450) and playing cards (950440), which are far larger and a different story.',
   ARRAY['950430%'], 'seed:reporter_request_2026_06'),
  ('Refined petroleum products (HS 2710)',
   'HS 2710 — petroleum oils other than crude: gas oil/diesel and light oils/motor spirit (271019/271012), kerosene/jet, fuel oils, lubricants and waste oils. The likeliest re-export bucket for the reselling hypothesis — EU refining/blending hubs re-sell product they did not extract. BROAD heading; refine to CN8 for a specific cut. Same lens: member-state exports to China (flow 2).',
   ARRAY['2710%'], 'seed:reporter_request_2026_06'),
  ('Natural gas & other petroleum gases (HS 2711)',
   'HS 2711 — petroleum gases and other gaseous hydrocarbons: LNG (271111) and gaseous natural gas (271121), plus LPG — propane (271112), butanes (271113) — and petrochemical feedstock gases (271114). Broader than LNG alone, per the reporter request; for an LNG-only cut, narrow to CN8 271111. Same reselling lens: member-state exports to China (flow 2), expected small.',
   ARRAY['2711%'], 'seed:reporter_request_2026_06'),
  ('Integrated circuits (HS 8542)',
   'HS 8542 — electronic integrated circuits: processors and controllers (854231 — where GPUs, CPUs and MCUs all land when shipped as bare chips), memories (854232), amplifiers (854233), other ICs (854239) and parts (854290). Europe is a net EXPORTER to China at this heading (~EUR 6.8bn out vs ~EUR 4.8bn in, rolling 12mo) — automotive/industrial silicon (Infineon, ST, NXP) against Chinese legacy chips. HS granularity cannot isolate GPUs or AI accelerators: bare accelerator chips are indistinguishable from CPUs inside 854231, and assembled cards classify as computer parts (8473). Do not present any cut of this group as a GPU number.',
   ARRAY['8542%'], 'seed:semiconductors_2026_07'),
  ('Semiconductor devices excl. solar PV (HS 8541)',
   'HS 8541 minus photovoltaics — diodes (854110), transistors (854121/29), thyristors (854130), LEDs (854141), photosensitive devices (854149), legacy other-devices (854150) and its HS2022 successors semiconductor transducers/other (854151/59), piezo crystals (854160), parts (854190). Excludes PV cells 854142/854143 (the "Solar PV cells & modules" group) AND the pre-2022 mixed code 854140, which bundled LEDs and photosensitive devices WITH PV cells — so LEDs/photosensitive enter this series only from 2022-01 (the HS2022 restructure). YoY and rolling-12mo comparisons anchored 2023+ are clean; a from-2019 trend shows a 2022 step. Roughly EUR 2bn each way with China per 12mo (EUR 2.1bn export / EUR 2.3bn import, 12mo to 2026-05).',
   ARRAY['854110%', '854121%', '854129%', '854130%', '854141%', '854149%',
         '854150%', '854151%', '854159%', '854160%', '854190%'],
   'seed:semiconductors_2026_07'),
  ('Doped wafers (HS 3818)',
   'HS 3818 — chemical elements and compounds doped for use in electronics, in discs, wafers or similar forms: the silicon-wafer feedstock stage between polysilicon (280461, tracked under Solar) and chip fabrication. Small EU–China flow (~EUR 0.2bn each way per 12mo) but completes the upstream of the Semiconductors theme. Needs a one-off eurostat_world_aggregates backfill for the China-share metric (no existing group covers chapter 38 at this prefix).',
   ARRAY['3818%'], 'seed:semiconductors_2026_07'),
  ('Electric bicycles, pedal-assist (CN8 87116010)',
   'CN8 87116010 — bicycles, tricycles and quadricycles with pedal assistance, auxiliary electric motor <= 250 W: the classic European commuter e-bike. The trade-policy story: EU anti-dumping + countervailing duties on the Chinese product (combined up to ~79%) took effect January 2019 and imports collapsed ~90% in a year — EUR 313m (2017) / EUR 302m (2018) -> EUR 33m (2019); still depressed (~EUR 60-140m/yr since). Watch for circumvention: production shifting to third countries our China-partner lens cannot see, or drift into the un-dutied 87116090. E-bikes above 250 W classify there, not here.',
   ARRAY['87116010%'], 'seed:micromobility_2026_07'),
  ('Electric motorcycles, scooters & mopeds (CN8 87116090)',
   'CN8 87116090 — electrically-propelled motorcycles, mopeds and cycles EXCEPT pedal-assist <= 250 W e-bikes (87116010): stand-up e-scooters, e-mopeds, e-motorcycles and higher-powered e-bikes in ONE code — the constituents cannot be separated at CN8 granularity, so never present this as an e-scooter-only (or e-motorbike-only) number. The boom code: EU imports from China EUR 225m (2017) -> EUR 1.37bn (2022), ~EUR 0.9-1bn/12mo since. NOT covered by the 2019 e-bike anti-dumping duties — which also makes it the place reclassified flows would surface.',
   ARRAY['87116090%'], 'seed:micromobility_2026_07'),
  ('Bicycles, non-motorised (HS 8712)',
   'HS 8712 — pedal bicycles and other non-motorised cycles (CN8 87120030 ball-bearing bicycles, 87120070 other incl. delivery tricycles). In the Micromobility theme as the substitution/trade-policy baseline rather than for an electric angle: Chinese bicycles have carried EU anti-dumping duties since 1993 — the bloc''s longest-running measure, repeatedly extended and covering circumvention via third countries. EU imports from China ~EUR 120-210m/yr across our window.',
   ARRAY['8712%'], 'seed:micromobility_2026_07'),
  ('Penicillin-family APIs (CN8 29411000)',
   'CN8 29411000 — penicillins and derivatives with a penicillanic-acid structure: the amoxicillin code, and the categorisation caveat comes first: amoxicillin has no EU customs line of its own, so this bucket ALSO contains ampicillin, piperacillin and the rest of the penicillin family — never present it as an amoxicillin-only number (China''s own customs does split amoxicillin at 8 digits; EU data cannot). China supplied ~87% of extra-EU import quantity in 2025 but ~73% by value. Live policy hook: Sandoz''s May 2026 anti-dumping complaint (its Kundl, Austria site is the EU''s only vertically integrated amoxicillin producer) — watch this series for a pre-duty surge or post-duty cliff, cf. the 2019 e-bike collapse under 87116010. Child of "Antibiotics (HS 2941)".',
   ARRAY['29411000%'], 'seed:soapbox_amoxicillin_2026_07');

-- Reader-facing display name for the EV-battery group. `name` stays the stable
-- internal key (findings snapshot it into detail.group.name; analysers + tests
-- key off it); display_name is what readers see, resolved COALESCE at render
-- time (db.group_display_names). Idempotent; safe to re-run. Companion:
-- migrations/2026-06-22c-ev-batteries-display-name.sql.
UPDATE hs_groups SET display_name = 'Lithium-ion accumulators (HS 850760)' WHERE name = 'EV batteries (Li-ion)';

-- Caveats journalists should weigh when reading cross-source findings.
INSERT INTO caveats (code, summary, detail, applies_to) VALUES
  ('cif_fob',
   'CIF (imports) vs FOB (exports) pricing',
   'Eurostat imports are reported CIF (cost+insurance+freight included); GACC exports are reported FOB (free-on-board). The expected baseline gap is therefore EU-import value > GACC-export value by ~5-10% (the freight & insurance component). Only deviations from that baseline should be treated as anomalous.',
   ARRAY['mirror_gap']),
  ('reporting_lag',
   'Different publication lags across sources',
   'GACC preliminary releases come out ~10 days after period close; Eurostat data lags 6-8 weeks. When comparing the same period, ensure both sources have published. Also: GACC may revise figures between preliminary and monthly bulletin before Eurostat ever sees them.',
   ARRAY['mirror_gap']),
  ('general_vs_special_trade',
   'Trade-definition differences',
   'GACC and Eurostat may differ on what counts as "trade" (general vs special trade) — bonded zones, transit goods, processing trade are treated differently. Effects vary by HS chapter.',
   ARRAY['mirror_gap']),
  ('transshipment',
   'Transshipment via third countries',
   'Goods exported from China may be reported by Eurostat under a non-China origin if they pass through (and are partially transformed in) a third country. Mirror gaps may reflect routing rather than direct trade. Watch country-of-origin shifts in particular.',
   ARRAY['mirror_gap']),
  ('classification_drift',
   'HS classification at 8-digit can diverge',
   'GACC uses CHS8 (Chinese 8-digit harmonised classification); Eurostat uses CN8. The two systems agree at HS-2/4/6 by international standard but diverge at HS-8. Comparisons at HS-8 may compare different commodity definitions; aggregate to HS-6 to minimise.',
   ARRAY['mirror_gap', 'mix_substitution']),
  ('currency_timing',
   'FX conversion is sensitive to which day''s rate is used',
   'When converting CNY/USD to EUR (or vice versa), the choice of day''s rate matters. We use the ECB monthly-average reference rate per period; differences from end-of-period or trade-weighted rates can be 1-3%.',
   ARRAY['mirror_gap']),
  ('aggregate_composition',
   'Aggregate-region composition may differ between sources',
   'Regional aggregates ("EU", "ASEAN", "Latin America") may have slightly different country lists or as-of dates between GACC and Eurostat (e.g. Brexit timing for EU). Always check composition before comparing aggregates directly.',
   ARRAY['mirror_gap']),
  ('eurostat_stat_procedure_mix',
   'Eurostat trade splits across tariff regimes (STAT_PROCEDURE)',
   'Eurostat reports trade by STAT_PROCEDURE — preferential, MFN, special-regime imports etc. Our `observations` row is the sum across regimes; the breakdown is in `eurostat_raw_rows`. Some stories live in the regime mix itself (e.g. surge in inward-processing imports may indicate a re-export pattern).',
   ARRAY['mirror_gap', 'mix_substitution']),
  ('low_base_effect',
   'Percentage change rests on a tiny denominator',
   'YoY percentages for HS groups whose prior or current 12-month total is small in absolute terms can look dramatic without being journalistically significant. A "+750%" rise on a €5M base is a €40M absolute move — meaningful for a niche subgroup but not "China shock" headline material. Always interpret a flagged finding alongside its absolute EUR totals before quoting the percentage.',
   ARRAY['hs_group_yoy', 'hs_group_trajectory']),
  ('low_baseline_n',
   'Z-score baseline is below the confidence threshold',
   'The z-score for this finding rests on fewer than 6 prior periods (the threshold for one full default rolling window). Stdev estimates are noisy at this baseline length: a z=2.0 from a 4-point baseline does not carry the same weight as a z=2.0 from a 12-point baseline. The |z| value is mathematically correct but the editorial confidence is limited until the partner has accumulated more history. Re-evaluate when the baseline grows past the threshold.',
   ARRAY['mirror_gap_zscore']),
  ('low_kg_coverage',
   'Volume / unit-price decomposition suppressed (kg coverage too low)',
   'Less than 80% of the value_eur in the rolling 12-month window for this group is backed by an actual quantity_kg measurement — the rest is rows whose primary supplementary unit was something other than kg (pieces, litres, etc.). A unit price computed as eur/kg over only the kg-reporting subset, then compared against value YoY, would mislead. The decomposition (volume- vs. price-driven) and the per-kg unit price are therefore omitted from this finding. The value YoY itself remains valid.',
   ARRAY['hs_group_yoy', 'hs_group_yoy_export']),
  ('transshipment_hub',
   'Partner is a known transshipment hub — gap may reflect routing not direct trade',
   'The partner country in this mirror_gap finding is a known transshipment hub (Rotterdam for NL, Antwerp for BE, port-based re-export economies for HK/SG/AE, Pacific gateway for MX). Goods reported by China as exported to a third country may transit through the hub before being declared by Eurostat as imported from China by a different EU member, and vice versa. Persistent large gaps for hub partners are therefore primarily a routing artefact — distinct from CIF/FOB baseline (cif_fob caveat) and from sudden gap movements (mirror_gap_zscore). Editorial weight should be on movements relative to the hub''s own baseline, not on the absolute level.',
   ARRAY['mirror_gap']),
  ('multi_partner_sum',
   'Eurostat side sums across multiple partner_country codes (e.g. CN + HK)',
   'The EU import side of this finding sums across multiple Eurostat partner_country codes — typically CN + HK to capture Hong-Kong-routed Chinese trade (~15% of China''s exports). The aggregate view is more inclusive of de-facto Chinese trade than a CN-only view, but is not directly comparable to single-partner findings. If you compare findings emitted with different partner lists, you are comparing different methodological choices, not different data realities. detail.eurostat.partners_summed records the exact list used.',
   ARRAY['mirror_gap']),
  ('partial_window',
   'YoY computed on a 24-month window with 1 missing month',
   'This hs_group_yoy finding rests on a 24-month window where 1 month is missing from Eurostat (most commonly the most-recent month, which lags publication by 6-8 weeks). The current/prior totals sum what was available; the YoY percentage is computed against partial-window denominators. detail.totals.missing_months_current and missing_months_prior list which months were absent. Re-check the finding once the missing month has been ingested.',
   ARRAY['hs_group_yoy', 'hs_group_yoy_export']),
  ('cn8_revision',
   'YoY window spans a Eurostat CN8 nomenclature revision boundary',
   'Eurostat revises the Combined Nomenclature (CN8) annually, effective each January. When a 24-month YoY window spans a calendar-year boundary (which is true for most of them) the LIKE patterns this analyser uses may capture a subtly different commodity scope pre- and post-revision. Most revisions are minor — a code split, a new sub-heading, a description change — but for stories that rest on a precise YoY figure for a specific HS-CN8 code, verify the code definition didn''t change at the year boundary. A full concordance table is roadmap Phase 4 work; this caveat is the cheap-honesty interim flag.',
   ARRAY['hs_group_yoy', 'hs_group_yoy_export']),
  ('aggregate_composition_drift',
   'Z-score baseline composition may drift across the rolling window',
   'mirror_gap_zscore findings compare the latest period''s gap against a rolling baseline of prior periods for the same partner. The baseline''s underlying HS-mix and partner-bloc composition may itself drift over the baseline window — a gap that looks anomalous against the baseline mean might partly reflect a slow compositional shift in what was being traded, not an inflection in the latest period alone. The |z| value remains mathematically correct; the editorial weight should account for whether the trade-mix in the baseline window is a like-for-like comparator for the latest point.',
   ARRAY['mirror_gap_zscore']),
  ('cross_source_sum',
   'Combined-scope total sums Eurostat (EUR-native) and HMRC (GBP→EUR via period FX)',
   'Findings emitted under comparison_scope=eu_27_plus_uk add the EU-27 total (sourced from Eurostat, native EUR) to the UK total (sourced from HMRC, GBP converted to EUR using the ECB monthly average for each period). The two sources differ on threshold rules (HMRC suppresses small flows), revision cycles (Eurostat revises later than HMRC), and methodology (e.g. CIF vs FOB treatment, partner-attribution rules for transit goods). The combined number is a useful editorial approximation of "Chinese trade with the British Isles" but is not a like-for-like aggregate from a single statistical agency. Single-scope EU-27 (Eurostat) or UK (HMRC) findings remain the methodologically clean comparators.',
   ARRAY['hs_group_yoy_combined', 'hs_group_yoy_combined_export',
         'hs_group_trajectory_combined', 'hs_group_trajectory_combined_export']),
  ('extra_eu_definitional_drift',
   'Share denominator sums 246 partner reporters whose CN8 mappings drift year-on-year',
   'partner_share findings divide our CN+HK+MO partner sum (eurostat_raw_rows) into an all-partner sum (eurostat_world_aggregates) computed across the 246 ISO-2 partner codes Eurostat publishes. The denominator therefore mixes 246 customs authorities whose own product-classification practices vary slightly across CN8 revisions — a small flow originally booked under one CN8 code in 2024 may appear under a sibling code in 2026, shifting the denominator without any real trade change. The editorial direction of the share (rising, falling, qty>value, etc.) is robust to this drift; the absolute share figure should be quoted with the caveat that "EU imports of HS X" in our data means "the sum across all 246 partner reporters as classified at ingest". Methodologically distinct from cn8_revision, which covers Eurostat''s own revisions on the numerator side.',
   ARRAY['partner_share', 'partner_share_export']),
  ('jan_feb_combined',
   'Rolling-12mo sum includes a Jan+Feb cumulative chunk rather than separate monthly observations',
   'GACC bundles January and February into a single cumulative release each Chinese New Year (the publication pattern across 2020-2025; 2026 was the recent exception). When the rolling-12mo window covers such a year''s Jan + Feb, the analyser uses the Jan+Feb cumulative value as a single 2-month chunk in the sum. The cumulative is NOT split 50/50 between Jan and Feb — interpolation would invent per-month figures the source never asserted. Editorial implication: the rolling-12mo total and YoY are based on honest accounting (12 months of data, even though some of those months arrive as a 2-month sum), but a per-month series for those years is unavailable from GACC; questions like "what was the Feb 2024 single-month figure?" can''t be answered from the China side without a separate Eurostat / HMRC cross-check. detail.totals.jan_feb_combined_years lists which years contributed a cumulative chunk to this finding''s window.',
   ARRAY['gacc_bilateral_aggregate_yoy', 'gacc_bilateral_aggregate_yoy_import',
         'gacc_aggregate_yoy', 'gacc_aggregate_yoy_import']);

INSERT INTO caveats (code, summary, detail, applies_to) VALUES
  ('jan_derived_from_feb',
   'January is computed as (February-release YTD − February-release Monthly), not published as its own release',
   'From 2026 GACC publishes February as an ordinary release carrying both a Monthly column (February alone) and a YTD column (January + February), instead of the single Jan+Feb cumulative it issued each Chinese New Year from 2020 to 2025. January therefore has no release of its own, but it is not missing: it is the YTD minus the Monthly, an exact identity on two figures GACC itself published. That is arithmetic, not interpolation, which is why it is safe where splitting a combined Jan+Feb cumulative 50/50 would not be — the analyser still refuses to do the latter. The derived month fills rolling-12mo windows but never anchors a finding, because no January release exists to date one against. Both source observations are carried in the finding''s observation_ids so the provenance drawer shows the whole chain. detail.totals.jan_derived_years lists which years a window relied on. Editorial implication: the 12-month total and YoY cover all 12 months and are directly comparable with a prior half that used a bundled Jan+Feb chunk; without the derivation they would not be.',
   ARRAY['gacc_bilateral_aggregate_yoy', 'gacc_bilateral_aggregate_yoy_import',
         'gacc_aggregate_yoy', 'gacc_aggregate_yoy_import']);

-- Caveats carried by comparative_facts findings (2026-12-16). See
-- migrations/2026-12-16b-comparative-facts-caveats.sql.
INSERT INTO caveats (code, summary, detail, applies_to) VALUES
  ('first_print',
   'Compared on GACC''s first-release figures; its later revisions are not applied',
   'Comparative facts on GACC lines (the highest since, runs of rises, running totals against a record year) compare each month as GACC first published it, read from that month''s own release page. GACC revises earlier months afterwards, and the growth rates it prints compare with its revised year-earlier figure. In the month checked the two differ by a tenth of a percentage point (November 2026 exports: 30.1% computed from first releases, 30.2% printed). Editorial implication: where GACC prints a growth rate, that printed rate is shown and is the figure to quote; a record on first-release figures is worded ''in first-release data held'', and a narrow one says so.',
   ARRAY['comparative_facts']),
  ('first_stored',
   'Compared on months as Meridian first stored them; the source has revised since',
   'Each month of this series was stored once, when Meridian first read it, and has not been read again, while the source goes on revising earlier months. For Eurostat the drift is measured and large: on 16 December 2026 its current figures for EU-27 imports from China stood 3% to 6% above the stored ones for 2025 and for January to July 2026, so comparisons on stored Eurostat months are withheld from the pages. For HMRC the drift has not been measured; the one printed rate checked matched (UK imports from China, October 2026, up 11%). Editorial implication: treat a rate, record or running total on first-stored months as Meridian''s arithmetic and not the source''s figure, and take the rate for publication from the source''s own release.',
   ARRAY['comparative_facts']),
  ('eurostat_current_series',
   'Computed on Eurostat''s current series, with earlier months as Eurostat has revised them',
   'These comparisons use the whole monthly series as Eurostat published it on the date named with the figure, read from its Comext data service and kept as a dated version. Earlier months are as Eurostat has revised them, which is the basis of the growth rates in Eurostat''s own release. The latest month is a first estimate set against revised months, and Eurostat''s first figures for imports from China have later been raised by several per cent: its release of 13 February 2026 gave December 2025 as 45.2bn euros, up 10.2%, and its series as published on 16 December 2026 gives 47.4bn, up 13.8%. A later version of the series can therefore change a rate, a record or a running total; each version read is kept, and each finding records how far Eurostat has moved the twelve months before its month. Editorial implication: give the date with the figure (''on Eurostat''s figures as published on ...''), call the latest month''s figure provisional, and do not treat a first rate as settled.',
   ARRAY['comparative_facts']),
  ('comparisons_withheld',
   'Only the month''s own figure is given; comparisons are withheld',
   'The finding holds the month''s figure, but its rate, records, runs and running totals are shown on no page, because the earlier months they would be compared with are not on the same footing as the month itself: either Eurostat''s current series has not been read, or it had not yet been updated with this month when the finding was computed. The comparisons computed on the stored months are kept in the finding for audit and marked as withheld. Editorial implication: take year-on-year rates from Eurostat''s release until the current series has been read.',
   ARRAY['comparative_facts']),
  ('gacc_eu_series_starts_2020_03',
   'GACC''s EU series is read from March 2020, the first month published on its own after the UK left it',
   'GACC states: ''From February 1, 2020, the EU trade value does not include UK data, with adjustment made in year-on-year data thereof.'' Its 2019 EU rows include the UK, and the combined January-February 2020 figure straddles the change. The comparative-facts series for the EU therefore starts in March 2020 and full-year totals start in 2021. Editorial implication: ''the highest in data held'' for China''s trade with the EU means since March 2020, not since 2019.',
   ARRAY['comparative_facts']),
  ('uk_single_month_lumpy',
   'A single UK month can be moved by one-off shipments',
   'HMRC''s monthly UK-China totals are small enough for a single consignment of gold, aircraft or machinery to move them. In 2026 UK exports to China and imports from China both roughly trebled for two months on that basis. Editorial implication: check the commodity detail before reading a monthly high, low or broken run on a UK line as a change in the trend, and prefer the 12-month figure for the level.',
   ARRAY['comparative_facts']);

-- Phase 2.1: known transshipment hubs. Each row should carry an evidence_url
-- documenting the editorial basis. These are starting points — journalists
-- can extend the table for new investigations.
INSERT INTO transshipment_hubs (iso2, notes, evidence_url, created_by) VALUES
  ('NL', 'Rotterdam effect (quasi-transit): Chinese goods bound for other EU countries are often unloaded and cleared into the EU in Dutch ports, so Eurostat records them as Dutch imports while China records them as exports to the country of final destination. The Netherlands therefore normally shows more imports than China reports sending it, and destination countries such as Germany show fewer. The size of the Dutch gap is not news; a move away from its usual level may be.',
   'https://ec.europa.eu/eurostat/statistics-explained/index.php?title=International_trade_statistics_-_background',
   'seed:roadmap_phase_2'),
  ('BE', 'Antwerp — second-largest EU container port; secondary hub to Rotterdam.',
   'https://unctad.org/topic/transport-and-trade-logistics/review-of-maritime-transport',
   'seed:roadmap_phase_2'),
  ('HK', 'Hong Kong — major China re-export economy; ~15% of China''s reported exports route through HK, often re-exported to third destinations. Important note: in Eurostat reporting, HK trade is reported under partner=HK (not CN), so the mirror gap to CN under-counts goods Chinese in origin but routed via HK. Phase 2.3 (multi-partner support) addresses this directly.',
   'https://www.censtatd.gov.hk/en/page_8000.html',
   'seed:roadmap_phase_2'),
  ('SG', 'Singapore — pan-Asian port hub; petrochemicals and electronics commonly transit.',
   'https://www.mpa.gov.sg/maritime-singapore/about-mpa',
   'seed:roadmap_phase_2'),
  ('AE', 'United Arab Emirates (Jebel Ali) — Middle East gateway; growing role in China-Europe routing post-2020.',
   'https://www.dpworld.com/jebel-ali',
   'seed:roadmap_phase_2'),
  ('MX', 'Mexico (Manzanillo, Lázaro Cárdenas) — Pacific gateway; secondary China-Latam transshipment route.',
   'https://en.wikipedia.org/wiki/Port_of_Manzanillo_(Mexico)',
   'seed:roadmap_phase_2');

-- Context for mirror_gap partners that are not documented hubs (no caveat).
INSERT INTO mirror_gap_partner_notes (iso2, notes, evidence_url, created_by) VALUES
  ('IT', 'Italy is not a documented transshipment hub, and the cause of its gap is not established. Italy has usually reported importing substantially more from China than China reports exporting to it since 2022, having been close to level in 2019-21, and the gap swings sharply from month to month. Explanations to test before reporting it: goods cleared through Italian ports for other EU destinations (the mechanism Eurostat documents for the Netherlands and Belgium, but not for Italy), differences in how the two sides assign the partner country, and shipping-time lags between the export and import months. Do not read the gap as evidence of transshipment or under-declaration.',
   'https://ec.europa.eu/eurostat/statistics-explained/index.php?title=International_trade_statistics_-_background',
   'editorial:2026-09-15');

-- Phase 2.2: CIF/FOB baselines. The single global default replaces the
-- previous CIF_FOB_BASELINE_PCT = 0.075 constant; per-partner overrides go
-- in this table when journalists source citable per-route figures.
INSERT INTO cif_fob_baselines (partner_iso2, baseline_pct, source, source_url, notes) VALUES
  (NULL, 0.075,
   'UNCTAD/WTO global default — Eurostat (CIF) typically reports 5-10% higher than GACC (FOB) for the same flow before any other effects',
   'https://unctad.org/topic/transport-and-trade-logistics/review-of-maritime-transport',
   'Global default. Per-partner rows override; route-specific UNCTAD figures (CN→DE container vs. CN→landlocked-EU) are deferred to Phase 4 of the roadmap when we need the granularity for a specific investigation.');

-- Phase 6.8: findings-export generation log. Each row records one
-- briefing_pack.export() call so the next export can compute "what changed
-- since the previous one" by querying findings created/superseded after
-- the previous row's generated_at. Editorially this lets a journalist
-- scanning the document see at a glance which findings have moved since
-- they last looked.
-- (Table name retained from when the document was called "brief"; the
-- module is briefing_pack.py and the bundle is still a "briefing pack",
-- but the reader-facing document is `findings.md`.)
--
-- Phase 6.9 (periodic runs): `data_period` records the latest Eurostat
-- release period the export reflects, so the periodic-run orchestrator
-- can skip re-running when nothing fresher has been ingested. `trigger`
-- distinguishes manual (ad-hoc) renders from periodic-run cycle outputs;
-- only the latter participate in the global sequence a regular subscriber
-- follows. On-demand renders for new users are 'manual' and don't
-- advance the cycle (see dev_notes/2026-05-11-periodic-runs-design.md).
CREATE TABLE brief_runs (
    id              BIGSERIAL PRIMARY KEY,
    generated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    output_path     TEXT,
    top_n           INT,
    notes           TEXT,
    data_period     DATE,
    trigger         TEXT NOT NULL DEFAULT 'manual'
);
CREATE INDEX idx_brief_runs_generated_at ON brief_runs (generated_at DESC);

-- Daily-Routine per-source check telemetry (debug-only). One row per source
-- per Routine fire, recording whether the check found new data, found
-- nothing new, was skipped because the next candidate period isn't due yet
-- (Eurostat / HMRC), or errored. `python scrape.py --source-status` rolls
-- this up into a 3-row table; see routine_log.py.
-- `source='_routine'` (with result 'started' / 'completed') marks the
-- bookend events for an entire Routine fire — so a started-without-
-- completed pair makes mid-run failures unambiguous, distinct from "every
-- step said no_change" or "Routine never fired at all".
CREATE TABLE routine_check_log (
    id               BIGSERIAL PRIMARY KEY,
    source           TEXT        NOT NULL,
    checked_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    result           TEXT        NOT NULL,
    -- Derived from the source's publication calendar (release_calendar.py).
    -- NULL for gacc (no candidate-period concept) and the _routine bookends.
    expectation      TEXT,
    candidate_period DATE,
    notes            TEXT,
    error            TEXT,
    duration_ms      INT,
    -- Machine-readable probe state for alerting, orthogonal to `result`: a
    -- run can be an ordinary 'no_change' and still need a human (GACC's
    -- Chinese site has the month but no fetchable spreadsheet; the challenge
    -- WAF is blocking discovery). NULL = nothing beyond result/expectation.
    -- Vocabulary lives in routine_log.VALID_SIGNALS, NOT in a CHECK here:
    -- probe signals are expected to grow, and a new one must never make an
    -- audit-trail INSERT fail. See migrations/2026-08-07-routine-check-log-signal.sql.
    signal           TEXT,
    -- 'not_yet_eligible' is retained for historical rows only — the app no
    -- longer writes it (the 5-week fetch-gate was replaced by the expectation
    -- axis 2026-06-02; we always probe now). See the migration note.
    CHECK (result IN (
        'new_data', 'no_change', 'not_yet_eligible', 'error',
        'started', 'completed'
    )),
    CHECK (expectation IS NULL OR expectation IN (
        'none_expected', 'due', 'overdue'
    ))
);
CREATE INDEX idx_routine_check_log_source_checked
    ON routine_check_log (source, checked_at DESC);

-- LLM-framing rejections: every output the verifier rejects (parse fail
-- or numeric verification fail). Captures raw output + reason + detail
-- + model so the failed prose is inspectable post-hoc. See
-- dev_notes/2026-05-15-logging-policy.md.
CREATE TABLE llm_rejection_log (
    id              BIGSERIAL PRIMARY KEY,
    rejected_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    scrape_run_id   BIGINT REFERENCES scrape_runs(id),
    cluster_name    TEXT NOT NULL,
    model           TEXT,
    stage           TEXT NOT NULL,
    reason          TEXT NOT NULL,
    detail          TEXT,
    raw_output      TEXT,
    closest_fact_path  TEXT,
    closest_fact_value DOUBLE PRECISION,
    CHECK (stage IN ('parse', 'validate'))
);
CREATE INDEX idx_llm_rejection_log_rejected_at
    ON llm_rejection_log (rejected_at DESC);
CREATE INDEX idx_llm_rejection_log_cluster
    ON llm_rejection_log (cluster_name);

-- Periodic-run cycle log: one row per orchestrator invocation
-- (`--periodic-run` on the main track, `--gacc-update-run` on the gacc
-- track), regardless of whether it acted or no-op'd. brief_runs only has
-- rows for cycles that wrote — this captures the no-ops too. `track`
-- vocabulary mirrors periodic_run_log.VALID_TRACKS (write guard); see
-- migrations/2026-07-05-periodic-run-log-track.sql.
CREATE TABLE periodic_run_log (
    id              BIGSERIAL PRIMARY KEY,
    invoked_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    action_taken    BOOLEAN NOT NULL,
    reason          TEXT NOT NULL,
    data_period     DATE,
    findings_path   TEXT,
    analyser_counts JSONB,
    duration_ms     INT,
    forced          BOOLEAN NOT NULL DEFAULT FALSE,
    skip_llm        BOOLEAN NOT NULL DEFAULT FALSE,
    error           TEXT,
    track           TEXT NOT NULL DEFAULT 'main'
                    CHECK (track IN ('main', 'gacc'))
);
CREATE INDEX idx_periodic_run_log_invoked_at
    ON periodic_run_log (invoked_at DESC);

-- One row per `detect_X()` analyser invocation. Covers periodic-run
-- cycles AND ad-hoc CLI runs; the scrape_runs row links each entry to
-- its analyser_run context.
CREATE TABLE findings_emit_log (
    id               BIGSERIAL PRIMARY KEY,
    logged_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    scrape_run_id    BIGINT REFERENCES scrape_runs(id),
    analyser_method  TEXT NOT NULL,
    subkind          TEXT NOT NULL,
    comparison_scope TEXT,
    flow             INT,
    counts           JSONB NOT NULL,
    duration_ms      INT
);
CREATE INDEX idx_findings_emit_log_logged_at
    ON findings_emit_log (logged_at DESC);
CREATE INDEX idx_findings_emit_log_subkind
    ON findings_emit_log (subkind, logged_at DESC);

-- Outbound reporter notifications (email). Append-only; see
-- migrations/2026-12-09-notification-sends.sql for the contract.
CREATE TABLE notification_sends (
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
CREATE UNIQUE INDEX uq_notification_sends_sent
    ON notification_sends (channel, recipient, event_key)
    WHERE result = 'sent';
CREATE INDEX idx_notification_sends_attempted_at
    ON notification_sends (attempted_at DESC);
