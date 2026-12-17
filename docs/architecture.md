# Architecture

How the tool works, end-to-end. For the journalism it serves see
[editorial-sources.md](editorial-sources.md); for what each finding
means and how to interpret it see [methodology.md](methodology.md);
for unfamiliar terms see [glossary.md](glossary.md).

> **TL;DR.** Three customs sources (GACC / Eurostat / HMRC), three
> data layers (`raw_rows` → `observations` → `findings`), an
> append-plus-supersede chain on findings, a per-export folder
> bundle of five artefacts (`01_Read_Me_First.md` + `03_Leads.md` +
> `02_Findings.md` + `04_Data.xlsx` + `05_Groups.md`), optionally with
> a `provenance/` subdir of per-finding audit files. A daily periodic-
> run pipeline re-emits the bundle when a new Eurostat release lands;
> idempotent on no-op days.
>
> Reading paths:
> - **Adding a new analyser kind?** Start with
>   [Three-layer data flow](#three-layer-data-flow) →
>   [Append-plus-supersede chain](#append-plus-supersede-chain).
> - **Wiring a new data source?** Same two sections, then
>   [Storage layout](#storage-layout-key-tables) and
>   [External dependencies](#external-dependencies).
> - **Setting up a fresh deployment?** [CLI surface](#cli-surface)
>   → [Configuration](#configuration) → the README's setup block.

## Two-source-by-design (now three)

The original brief was a cross-source comparison: how does what
China's customs (GACC) says it exported to a country differ from
what that country's customs says it imported from China? The
*divergence* is the editorial story; building a tool that ingests
both sides under a shared schema is the technical prerequisite.

Today the tool ingests three sources:

| Source | What it reports | Native form | Frequency |
|---|---|---|---|
| **GACC** (China) | Chinese customs declarations of trade with named countries / regions | HTML release pages, CNY/USD, FOB | Monthly preliminary, then revised |
| **Eurostat** | EU member states' customs declarations of trade with non-EU partners | Bulk `.7z` files, EUR-native, CIF | Monthly, ~6-8 week lag |
| **HMRC OTS** | UK customs declarations of trade with all partners | OData REST API, GBP-native, CIF | Monthly |

The schema anticipated the second source from the start; the third
([HMRC](glossary.md#hmrc-ots-overseas-trade-statistics), Phase 6.1)
slotted in cleanly behind the same interface. The analysers all
support a `--comparison-scope` flag that picks
[EU-27 / UK / EU-27 + UK combined](glossary.md#eu-27-vs-eu-27--uk-comparison-scopes).

## Three-layer data flow

```
                ┌──────────────────────────────────────────┐
                │  external sources                        │
                │  english.customs.gov.cn (GACC HTML)      │
                │  ec.europa.eu/eurostat (bulk 7z; and the │
                │    Comext data service, headline totals) │
                │  api.uktradeinfo.com (HMRC OData)        │
                │  data-api.ecb.europa.eu (FX rates)       │
                └──────────────────────────────────────────┘
                                  │
                          [scrape.py --url … / --eurostat-period …]
                                  │
                                  ▼
                ┌──────────────────────────────────────────┐
                │  raw_rows (preserved verbatim)           │
                │  • eurostat_raw_rows                     │
                │  • hmrc_raw_rows                         │
                │  • source_snapshots (GACC HTML bytes,    │
                │    Comext data-service responses)        │
                │  • eurostat_series_vintages (+ _rows)    │
                │  • releases (per source × period)        │
                └──────────────────────────────────────────┘
                                  │
                          [parsers + aggregators]
                                  │
                                  ▼
                ┌──────────────────────────────────────────┐
                │  observations (per cell, normalised)     │
                │  flow × reporter × partner × period      │
                │  × HS-code, in EUR                       │
                │  • observations.eurostat_raw_row_ids[]   │
                │  • observations.hmrc_raw_row_ids[]       │
                └──────────────────────────────────────────┘
                                  │
                          [scrape.py --analyse …]
                                  │
                                  ▼
                ┌──────────────────────────────────────────┐
                │  findings (anomaly subkinds + LLM leads) │
                │  • mirror_gap / mirror_gap_zscore        │
                │  • hs_group_yoy{,_export}                │
                │  • hs_group_trajectory{,_export}         │
                │  • narrative_hs_group (LLM scaffold)     │
                │  • comparative_facts (records, runs,     │
                │    running totals; one per line × month) │
                │  • append-plus-supersede chain           │
                └──────────────────────────────────────────┘
                                  │
                ┌─────────────┬─────────────┬─────────────────┬─────────────┐
                ▼             ▼             ▼                 ▼             ▼
        02_Findings.md   03_Leads.md   04_Data.xlsx      05_Groups.md  provenance/
          (markdown,      (markdown,   (xlsx, 10 tabs;   (markdown,    (markdown,
           deterministic   LLM-drafted  Google Sheets     HS group      per-finding,
           — no LLM in the leads,       writer stubbed)   reference     opt-in via
           loop;           companion    Same DB           — what each   --with-provenance
           NotebookLM-     to findings) snapshot;         group         or on-demand via
           ready)                       also LLM-free.    contains)     --finding-provenance)
```

Three layers because each has a distinct concern:

- **`raw_rows`** preserves every CSV line / HTML page byte exactly
  as the source published it. So provenance is verifiable down to
  the specific upstream row, and re-parsing is always possible
  without re-fetching.
- **`observations`** is the normalised, cross-source view: the same
  flow expressed as a single EUR figure regardless of which source
  it came from, with an `*_raw_row_ids` array linking back. This
  is what cross-source queries (mirror-gap) join on.
- **`findings`** is editorial output: one row per anomaly the
  analyser detected, with a `detail` JSONB blob carrying enough
  context (window dates, totals, caveat codes, score) for the findings document
  to render without re-querying the underlying observations.

## Append-plus-supersede chain

[Findings](glossary.md#finding) are versioned, not over-written.
When the analyser re-runs and concludes the same
[*natural key*](glossary.md#natural-key) (e.g. `(group_id,
period_end)`) should produce a different value, the prior row gets
`superseded_at = now()` + `superseded_by_finding_id` set; a new row
is inserted with the same natural-key.

Three things this gives us:

1. **Idempotency.** Re-running an analyser on unchanged data is a
   no-op at the row level (`last_confirmed_at` ticks; nothing
   inserts).
2. **Revision history.** "EU imports of EV batteries +34% YoY"
   moving to "+18% YoY" because Eurostat revised Feb 2026 leaves a
   trace; the brief-versioning section ("Changes since previous
   export") reads it directly.
3. **Method-version propagation.** Every finding's `value_fields`
   includes the analyser's method tag (e.g.
   `mirror_trade_v5_per_country_cif_fob_baselines`). Bumping the
   method version causes a clean supersede pass on next run, so
   improvements ripple through the findings document without manual cleanup.

`findings_io.emit_finding` is the canonical write path. Each call
site declares:

- a **natural key** (`nk_mirror_gap(iso2, period)`,
  `nk_hs_group_yoy(group_id, period_end)`, etc. — one per subkind);
- a **value-fields dict** (the values that, if they move, mean the
  finding has revised);
- the **detail JSONB** (everything else — window dates, totals,
  observation IDs, caveat codes).

The helper computes `natural_key_hash` and `value_signature`, looks
up the un-superseded row with the same hash, and decides
insert / confirm / supersede. A partial unique index on
`(natural_key_hash) WHERE superseded_at IS NULL` enforces "at most
one active finding per natural key" at the DB level.

## CLI surface

`scrape.py` is the single entry point, multi-modal. Grouped by
purpose:

### Ingest

```bash
# GACC (Chinese customs)
scrape.py --url http://english.customs.gov.cn/statics/report/preliminary.html
scrape.py --url http://english.customs.gov.cn/statics/report/preliminary2024.html

# Eurostat (bulk 7z file per month)
scrape.py --eurostat-period 2026-02

# HMRC (OData REST)
scrape.py --hmrc-period 2026-02

# ECB FX rates (for GBP→EUR conversion)
scrape.py --fetch-fx CNY --fetch-fx GBP

# GACC: re-parse stored pages a newly added parser can read (no request to GACC)
scrape.py --gacc-replay-snapshots [--dry-run]

# Eurostat: read its CURRENT monthly totals for EU-27 trade with China and
# keep them as a dated version (see "Eurostat's current series" below)
scrape.py --eurostat-current-totals [--dry-run] [--force]
```

`--gacc-replay-snapshots` parses every stored page whose latest
terminal state is `no_parser`, then persists in order of section,
currency, period and publication date, so that a later-published
second page for a release is applied last. It prints an inventory by
section and currency (months held, gaps, pages that need a look);
`--dry-run` prints the same and writes nothing. It was built for the
commodity tables and reused on 2026-12-16 for GACC's headline totals
table (section 1). On a database where
`migrations/2026-12-16-gacc-section1-unit-pair.sql` has not been
applied it holds the dollar headline pages back, names the migration
in the inventory and writes nothing for them, so the same command
stores them afterwards. `--periodic-run` prints a `WARNING:` line
naming that migration on every run until it is applied.

### Analyse

```bash
# Deterministic anomaly passes
scrape.py --analyse mirror-trade
scrape.py --analyse mirror-gap-trends
scrape.py --analyse hs-group-yoy [--flow 1|2] [--comparison-scope SCOPE]
scrape.py --analyse hs-group-trajectory [--flow 1|2] [--comparison-scope SCOPE]
scrape.py --analyse gacc-aggregate-yoy
scrape.py --analyse comparative-facts [--facts-anchors N] [--facts-dry-run]

# LLM lead-scaffold (consumes existing findings)
scrape.py --analyse llm-framing [--llm-model NAME]

# What both tabs would say first, computed in memory. Stores nothing.
scrape.py --brief-dry-run [--brief-period YYYY-MM] [--brief-months N]
```

`comparative-facts` stores one finding per line per month for each
line's two most recent months (`--facts-anchors` to cover more).
`--facts-dry-run` counts what the thresholds produce and writes
nothing: the calibration step. `--brief-dry-run` prints the five
lines, the fixed places, the unusual list, the drivers split, the
swings since the last read and the release preview for the latest
month of each track, from facts computed in memory. Both open read
connections only, so they can be pointed at a database that must not
be written to (`scripts/readonly_dry_run.sh` does that, and refuses to
start unless Postgres confirms the connection is read-only).

The four hs-group passes are scope-aware: re-run them with
`--comparison-scope eu_27 / uk / eu_27_plus_uk` to fill the findings
document's three per-scope sections.

### Source freshness

```bash
# Always-probe one source for the next due period and record the outcome
scrape.py --probe-source eurostat   # (also: hmrc, gacc)
scrape.py --source-status           # rolled-up per-source view of routine_check_log
```

`--probe-source` computes the next candidate period for a source, does a
cheap HTTP header check (which gates the expensive Eurostat bulk
download), ingests if new, classifies the publication-calendar
*expectation* (`none_expected` / `due` / `overdue`), and writes the
outcome to `routine_check_log` in one step. The expectation is derived
by `release_calendar.py` — a pure module (no DB, no network) of
hand-entered Eurostat/HMRC calendar constants — and recorded alongside,
but independent of, the *result* (`new_data` / `no_change` / `error`),
so a release missing past its date surfaces as `no_change × overdue`.
This replaced the old hardcoded "fetch 5 weeks after period close" gate
(the retired `not_yet_eligible` result) on 2026-06-02 — the tool now
probes every cycle. The `--log-*` flags (`--log-check`, `--log-result`,
`--log-expectation`, …) write a routine-check row by hand; `--no-record`
suppresses the write. See [methodology.md §0 "Source
freshness"](methodology.md#source-freshness-the-expectation-axis).

### Periodic-run orchestrator (Phase 6.9)

```bash
scrape.py --periodic-run [--force] [--skip-llm] [--export-dir PATH]
```

Deployment-agnostic Layer-1 pipeline. Chains the ingest+analyse+render
steps with idempotency: if the latest Eurostat `releases.period` in
the DB is no fresher than what the last `trigger='periodic_run'` row
in `brief_runs` already published, exits cleanly as a no-op. Otherwise
runs every analyser kind across all scope/flow combos (idempotent
per-row via the supersede chain), optionally runs `llm-framing`
(`--skip-llm` to omit), and writes the bundled findings export. Prints a
per-run summary to stdout — which sources brought new data this cycle
and, when a briefing was generated, the exact manual `--upload-to-drive`
command to publish it — followed by the new `02_Findings.md` path
(empty string on no-op) on its own final line, so the calling wrapper
(Routine, GHA cron, etc.) can branch on it.

The orchestrator deliberately does NOT fetch new Eurostat / HMRC
periods — fetch is the scheduler layer's responsibility, which probes
each source with `--probe-source` (see [Source
freshness](#source-freshness)). Keeping network and analyser as separate
concerns means a network failure during fetch doesn't leave the pipeline
in flight.

Layer 2 (scheduler) is currently a Claude Code Routine
(`gacc-daily-periodic-run`, cron `0 9 * * *`). Layer 3 (delivery to
the journalist) is currently manual. See
`dev_notes/2026-05-11-periodic-runs-design.md`.

#### Eurostat's current series (2026-12-17)

One exception to "the orchestrator does not fetch". Each Eurostat
month is stored once, and Eurostat goes on revising, so the stored
months drift from its current figures (measured on 16 December 2026:
3% to 6% for imports from China in 2025 and 2026; see
[methodology.md §7](methodology.md#7-known-fragility)). The EU-27
headline lines are therefore computed on Eurostat's current series,
which `eurostat_current.py` reads from the Comext data service in one
small request (totals only) and keeps as a dated version each time
the response differs from every version held.

- `--periodic-run` and the poller's export cycle make that read first,
  when one is due: at most once in 20 hours while the version held
  reaches the latest ingested month, at most once in 30 minutes while
  it does not. A failed read is logged and the run continues.
- After a main cycle that had nothing to do,
  `periodic.refresh_europe_comparisons` recomputes the EU-27 lines if
  a version has been read since they were last computed, and rebuilds
  the portal snapshot only if a finding changed. It records no
  `brief_runs` row and does not advance the subscriber cycle. A run
  that also rebuilds the snapshot on the GACC track builds one
  snapshot.
- While the series does not reach the month just ingested (usual on a
  release morning: the monthly file lands before the data service is
  updated), the page gives the month's EU-27 figures without rates,
  records or running totals, and the run report carries a `WARNING:`
  line saying so and why. The next run asks again.
- `--eurostat-current-totals` does the read at once and reports what
  changed. With `--dry-run` it reads and compares and writes nothing,
  and needs no migration.

### The GACC-update track (second release track, 2026-07-05)

```bash
scrape.py --gacc-update-run [--force] [--skip-llm]   # also chained inside every --periodic-run
```

GACC publishes ~8–10 days after its reference month — one month AHEAD of
the Eurostat/HMRC pair that lands days later — so the portal runs **two
release tracks that supersede independently**: the Full briefing
(Eurostat+HMRC month) and the GACC-only tab (China's own figures for the
month Europe hasn't confirmed yet). The rule: **supersession follows
source-track + reference period, never calendar arrival** — a new GACC
month replaces the previous GACC page; the Eurostat cycle never does
(it covers an older month by construction). Design + the full rationale:
`dev_notes/2026-07-05-gacc-update-page-design.md`.

Mechanics mirror the main orchestrator: idempotent on the GACC reference
*period* (not release — GACC publishes each month twice, CNY then USD;
the second arrival is a quiet refresh), recording `brief_runs` rows under
its own `trigger='gacc_update'` whose `data_period` is the **GACC month**
— which is why every "since the last brief" baseline is trigger-scoped
(`MAIN_TRACK_TRIGGERS` inclusion list; an unscoped MAX would let one
track no-op the other). `periodic_run_log.track` keeps the two cycles'
telemetry distinguishable.

**The page has two reading orders (2026-12-16).** Once the month's
world export line has `comparative_facts` findings, the GACC page
leads with the release in five lines and with cards showing the figure
GACC published (dollars, then the euro conversion); until then it
renders as before. Design and the rulings this reverses:
`dev_notes/2026-12-16-comparative-facts-and-published-figures.md`.

**When a GACC month has arrived.** GACC's headline totals pages are
stored as releases too, but a month held only as headline totals has
not arrived: the page is built from the by-country table.
`db.month_arrival_predicate()` states that once, and the poller, this
track's trigger, the reporter email and the source-status table all
apply it. A headline page that arrives separately is new data and
takes the quiet-refresh path.

Both tracks rebuild the ONE portal snapshot (tabs are client-side panels
of a single static blob): a GACC-triggered rebuild recomputes the
briefing's deterministic content unchanged and grafts its LLM takes
forward; a main-track rebuild carries the GACC page's LLM slots the same
way, each graft gated on its own track's month. The operational
takes-lifecycle is documented in `portal_service/README.md`
§ "The second track".

### Export

`briefing_pack.export()` writes a five-artefact bundle per call,
into a per-export folder so all share a single DB snapshot:

```
exports/
  2026-05-15-1430/
    01_Read_Me_First.md   ← copied verbatim from briefing_pack/templates/;
                             sorts first in most file viewers (leading 01_).
                             Custom per-cycle orientation file; the only
                             artefact a journalist receiving the pack cold
                             really needs to read first.
    02_Findings.md        ← deterministic Markdown; NotebookLM-ready, no LLM
                             in the loop. Opens with the "If you read only
                             this page" front page, then Tier 1/2/3.
                             Reading-order first of the auto-generated
                             artefacts (renumbered ahead of Leads 2026-06-11
                             when the front page became the entry point —
                             numeric order IS the recommended reading order).
    03_Leads.md           ← LLM lead-scaffold companion. Top N leads at top,
                             full per-group blocks below. Cross-references the
                             finding IDs in 02_Findings.md.
    04_Data.xlsx          ← 10-tab spreadsheet, LLM-free. Same DB snapshot.
    05_Groups.md          ← HS group reference. One section per row in `hs_groups`:
                             description, HS patterns, top contributing CN8 codes,
                             sibling groups. Read once to orient before quoting any
                             category figure.
    provenance/           ← (opt-in via --with-provenance) per-finding audit
      finding-57378.md       trail files for the editorially-fresh subset
      finding-57608.md       (Tier 1 changes + front page + Top leads).
      …                      The long tail is on-demand via the CLI.
  2026-05-15-1500-ev-batteries-li-ion/   ← future scoped export
    01_Read_Me_First.md
    02_Findings.md
    03_Leads.md
    04_Data.xlsx
    05_Groups.md
```

Filenames carry `NN_` prefixes so file viewers (Drive, Finder, GitHub
web UI) list them lexically in the suggested reading order. The
numbering reflects the routing in `01_Read_Me_First.md`: orient via
the read-me, read the findings front page ("If you read only this
page"), scan the LLM-scaffolded leads for angles, drop into the
spreadsheet for filterable detail, and consult the group glossary
when a category name needs disambiguation.

The layout above is the quick `--briefing-pack` shape (markdown only).
With `docx=True` (the default in scheduled/periodic runs) the documents
are additionally rendered as styled Word files and the folder is
**restructured to mirror the Google Drive upload**: the `.docx` (and
`04_Data.xlsx`) sit at the top level, and the raw `.md` files plus a
duplicate `04_Data.xlsx` move into a `Markdown versions for use with LLMs
etc/` subfolder.

Publishing that bundle to Drive is a **deliberate, hand-run step** — the
tool never auto-uploads (the shared folder is journalist-facing and the
format is still settling):

```bash
scrape.py --upload-to-drive exports/2026-05-15-1430   # a docx=True bundle dir
```

`briefing_pack/drive_export.py` then converts the top-level `.docx` to
native Google Docs and the xlsx to a Sheet; mints heading navigation
anchors (Google's `.docx` import omits the `headingId`s, so a batched
style-flip pass forces them); repoints in-document links (e.g. the Groups
"Quick index") via `headingId`; and mirrors the markdown subfolder. The
upload is idempotent — it matches by name within the parent folder,
updating in place. OAuth scope is `drive.file`; the target parent folder
comes from `MERIDIAN_DRIVE_PARENT_ID` and export folders inherit its
sharing. A hand-run upload may open a browser to (re)authorise; an
unattended caller (`get_credentials(interactive=False)`) instead raises
`TokenUnusableError`, so a dead token fails loud rather than blocking on
a consent prompt. The `--periodic-run` summary prints the exact
`--upload-to-drive` command for the bundle it just wrote, so the
scheduler can hand a journalist the publish step without auto-publishing.

**Templates pipeline (since 2026-05-13)**: every file dropped into
`briefing_pack/templates/` (except its own `README.md`) is copied
verbatim into every export folder, preserving filenames. The intended
use is a per-cycle orientation piece. Edit the template in place
between exports if a cycle's framing needs to differ.

Folder name pattern: `YYYY-MM-DD-HHMM[-slug]/`. The optional slug
comes from `scope_label` (slugified to kebab-case) when set; full-
brief exports have no suffix. Each doc surfaces the scope in its
header so a doc shared standalone still announces what slice of the
data it covers.

Each export records a row in `brief_runs` so the next export can
compute its "Changes since previous brief" section. The leads file
isn't versioned in `brief_runs` (it doesn't need a diff yet — add
one if a journalist asks for "what leads changed?"). `brief_runs`
also stamps the Eurostat `data_period` the export reflects, plus a
`trigger` column distinguishing `'periodic_run'` (canonical
subscriber-facing cycle) from `'manual'` (ad-hoc / test / preview).
The `--no-record` flag (or `record=False` kwarg) produces an
"unsequenced" export that doesn't insert a row — useful for test or
preview renders that shouldn't pollute the cycle baseline.

The findings document opens with the front page — **"If you read
only this page"** (since 2026-06-11; previously "Top 5 movers this
cycle") — then three explicit tiers separated by `---` and named in
their `## Tier N — ...` headings:

- **Front page**: the composite-ranked top movers
  (|yoy_pct| × log10(current_12mo_eur), filtered to ≥10pp move,
  ≥€100M current 12mo, not low-base, predictability ≠ 🔴,
  `current_end` = latest anchor) rendered as publishable hedged
  sentences — verb by direction, value + volume named, the
  stability hedge graded by badge, citation token at the end —
  plus a "Since the last pack" digest computed from the same
  `_DiffData` Tier 1 renders. Same mover scoring drives the
  spreadsheet `top_movers_rank` / `top_movers_score` columns and
  the Top N leads section at the top of `03_Leads.md`.
- **Tier 1 — What's new this cycle**: the diff against the previous
  `trigger='periodic_run'` row. Auto-suppressed on method-bump
  cycles (≥95% value-identical supersedes + zero material shifts
  → one-line "this cycle is plumbing" notice).
- **Tier 2 — Current state of play**: compact summary, one block
  per HS group + one per GACC bilateral partner + one per GACC
  partner aggregate (ASEAN / Africa / Latin America / world Total).
  Each row labels value and volume explicitly and shows the 12mo
  rolling YoY AND single-month "Latest month" YoY inline (Phase
  6.10; single-month swings beyond ±300% carry an inline
  not-quotable warning). 🔴-badged groups get an explicit
  verify-before-quoting line under the heading. Trend annotations
  are suppressed inline when shape is `volatile` (since
  2026-05-13) — absence signals "no useful narrative shape; rely
  on the headline %."
- **Tier 3 — Full detail by HS group**: per-finding mover sections
  (each opening with a plain-English **Quotability** verdict that
  applies methodology §9/§10 at the point of quotation; UK-scope
  blocks also disclose HMRC suppression counts), trajectory shape
  buckets, mirror gaps, partner share, low-base review.

A reader's-guide section right after the headline names the tiers
and includes the shared "Reading the numbers" key, so journalists
know where to dive in (regular subscriber: front page → Tier 1; new
joiner: front page → Tier 2 → Tier 3).

Note: `scope_label` is currently metadata only — the findings document
and leads still render the full finding set. Scoped *filtering* (only emit
findings for one HS group, only one comparison scope) is forward
work; the naming convention is in place so scoped exports can land
cleanly when needed.

Sheets export ships local `.xlsx`. The in-place `GoogleSheetsWriter`
(service-account, writing into an existing spreadsheet) remains stubbed
pending credentials; but the Drive delivery path (`drive_export.py`,
OAuth `drive.file`) does convert the `.xlsx` to a native Google Sheet on
upload, so a journalist-ready Sheet is produced today via that route.

### Per-finding provenance (`provenance.py`)

A journalist asking "where exactly did `finding/57378` come from?"
gets a self-contained Markdown file at `provenance/finding-57378.md`
listing: every source URL the finding rests on (per-month GACC release
pages, Eurostat bulk-file URLs, or HMRC OData query URLs), the ECB FX
rates used, plain-English glosses of each caveat code on the finding,
a cross-source corroboration block where applicable, the headline
arithmetic decomposition, and a fact-checker replay-SQL appendix.

Frozen-snapshot semantics: each file is written once at generation
time and not refreshed. If the finding is later superseded, a fresh
file is generated for the new finding id; the old one is left in
place so a journalist re-reading an older export sees what they read.
Pass `--force` to regenerate.

Two entry points:

- **CLI on-demand**: `python scrape.py --finding-provenance N`. Use
  when a specific finding gets challenged. Writes to
  `provenance/finding-N.md` relative to repo root, prints the path.
- **Bundled with an export (opt-in)**: `python scrape.py --briefing-pack
  --with-provenance` copies the editorially-fresh subset (Tier 1
  changes + Top-N movers + Top-N leads, typically ~5-15 files) into
  the export folder's `provenance/` subdir. Long-tail Tier 2 / Tier 3
  findings stay on-demand to keep the bundle browsable.

Detailed templates exist for the GACC bilateral aggregate, `hs_group_yoy*`,
and `hs_group_trajectory*` families; other subkinds get a stub noting
"generator pending" with a SQL hint for the underlying row. Extend
`provenance._RENDERERS` to add coverage.

### HS group reference (`05_Groups.md`)

A sister reference document in every export bundle, generated from the
`hs_groups` table. One section per group: editorial description, HS
LIKE patterns, top contributing CN8 codes (from the most recent active
`hs_group_yoy*` finding for the group, with a concentration warning if
a single code is >80% of the value), and sibling groups (auto-discovered
by 4-digit HS prefix overlap). Draft groups (`created_by` starting with
`draft:`) are quarantined in their own section so journalists don't
quote unvalidated figures.

Also available standalone via `python scrape.py --groups-glossary
[--out PATH]`, useful for forwarding the glossary between briefing-
pack runs.

## Configuration

### Environment variables

| Var | Purpose |
|---|---|
| `DATABASE_URL` | Postgres connection (live `gacc` DB) |
| `GACC_TEST_DATABASE_URL` | Test DB for pytest |
| `GACC_LIVE_DATABASE_URL` | Optional: lets opt-in tests check the live DB |
| `LLM_BACKEND` | `ollama` (default) or future alternatives |
| `GACC_PERMALINK_BASE` | If set, 02_Findings.md renders trace tokens as Markdown links to a hosted finding viewer |

### Schema-table seeds

Several lookup tables exist to keep policy out of code, and editable
by journalists who don't want to read Python:

| Table | What it holds | Seeded in `schema.sql`? |
|---|---|---|
| `hs_groups` | Editorial HS-code clusters (HS patterns + name + description) | Yes (~17 seed groups + 13 added Phase 5) |
| `caveats` | Canonical summary + detail text per caveat code | Yes |
| `transshipment_hubs` | iso2 + evidence_url for known transshipment partners | Yes (NL, BE, HK, SG, AE, MX) |
| `mirror_gap_partner_notes` | iso2 + reader-facing context + evidence_url for a mirror-gap partner that is *not* a documented hub; attaches no caveat | Yes (IT) |
| `cif_fob_baselines` | Per-(partner, baseline_pct) CIF/FOB margin overrides | Yes (28 EU-27+GB rows from OECD ITIC + 1 global default) |
| `country_aliases` | Maps GACC partner labels → ISO-2 codes | Yes |

Add a row to `hs_groups` and the next analyser run will produce
findings for it; no code change required.

## Storage layout (key tables)

```
releases               (per source × period; one row per ingestable file/page)
   │
   ├──── eurostat_raw_rows ──────┐
   ├──── hmrc_raw_rows ──────────┤
   └──── source_snapshots        │   (GACC HTML bytes, sha256-deduped)
            │                    │
            └── eurostat_series_vintages ── eurostat_series_vintage_rows
                                 │   (each distinct response of Eurostat's
                                 │    current headline series, append-only;
                                 │    not joined to releases)
                                 │
                                 ▼
                      observations (normalised cells)
                                 │
                                 ▼
                      findings (versioned editorial output)
                                 │
                                 └──── brief_runs (per export timestamp)

lookup tables (read-side only):
  hs_groups, caveats, transshipment_hubs, mirror_gap_partner_notes,
  cif_fob_baselines, country_aliases, fx_rates

operational telemetry (scheduler-side, no journalist surface):
  routine_check_log   (per probe: source × period × result × expectation)
  periodic_run_log    (per --periodic-run: action_taken × reason)
  findings_emit_log   (per analyser pass: new / confirmed / superseded counts)
  llm_rejection_log   (per llm-framing pass: parse / verification failures)
```

Re-derivability is the discipline: any aggregated number can be
walked back to the specific raw rows it summed (via
`observations.*_raw_row_ids[]`), and any finding can be walked back
to the observations it cited (via `findings.observation_ids[]`).
The brief's "Sources" appendix lists every third-party URL the
brief rests on with fetch timestamps.

A `comparative_facts` finding on Eurostat's current series cites two
things: the rows of the version it was computed from
(`detail.vintage.row_ids`, in `eurostat_series_vintage_rows`, whose
version row points at the raw response in `source_snapshots`), and,
as `observation_ids`, the stored observations for the month and the
month a year earlier, so that the difference between what Eurostat
publishes on that date and what was first stored can be drilled into.

**Kept in the repository, not the database:**
`reference/coverage_ledger/` holds the coverage ledger, four
append-only CSV files that log what news organisations and the
statistical offices published after each release and score it against
the page a reporter could see. See [coverage-ledger.md](coverage-ledger.md).

## External dependencies

What fails (and how the tool degrades) if each is unreachable:

| Dependency | What breaks | Degradation |
|---|---|---|
| `english.customs.gov.cn` | GACC ingest | Existing data still queryable; brief's mirror-trade section ages |
| Eurostat bulk file server | New-period Eurostat ingest | Existing periods unaffected; trajectories shrink at the leading edge |
| Eurostat Comext data service (`ec.europa.eu/eurostat/api/comext/dissemination`) | Reading Eurostat's current headline series | The EU-27 lines keep the last version read. If none was read, or it does not reach the month, they give the month's figures without comparisons, and the run report says so |
| `api.uktradeinfo.com` | HMRC OData ingest | UK scope's findings age; eu_27 + eu_27_plus_uk unaffected |
| ECB SDMX | FX rate refresh | New CNY/GBP→EUR conversions can't run; cached rates work |
| Ollama daemon (`localhost:11434`) | LLM lead-scaffold pass | Leads file empty / stale; brief is unaffected (no LLM in the loop) |
| OECD SDMX | (One-off) refreshing CIF/FOB baselines | Existing per-country baselines stay; new-year refresh waits |

The CLI handles each failure as a normal logged error rather than
crashing — a `scrape_runs` row is left with `status='failed'` and
`error_message` populated, and the next pass picks up where it left
off.

## What this tool deliberately doesn't do

- **Predict.** Findings describe the past, not the future.
- **Compute live.** Every analyser pass writes findings to disk;
  the findings document and spreadsheet read findings, not raw data. So
  "what does the findings document currently say" is always answered without
  the analyser running.
- **Auto-publish.** The journalist pulls; the tool doesn't push.
  No webhooks, no Slack postings, no auto-emails — by design,
  because a finding misclassified once should never have already
  hit a desk.
- **Free-form LLM narrative.** The LLM lead-scaffold layer picks
  hypotheses from a curated catalog and writes one-line rationales
  for each, both numerically verified. It does NOT draft top-line
  prose. (See [methodology.md](methodology.md) §5.)
