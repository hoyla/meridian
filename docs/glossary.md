# Glossary

For when a term in the docs / `02_Findings.md` / `04_Data.xlsx` /
`03_Leads.md` looks unfamiliar. Each entry is a sentence or two;
cross-links lead to where the methodology or architecture goes
deeper.

- [Economic & data terms](#economic--data-terms) — trade
  economics, customs/HS codes, comparison cadences.
- [Sources](#sources) — the customs feeds, FX rates, and the
  analytical publications this tool serves alongside.
- [System & methodology terms](#system--methodology-terms) — how
  this project names its pipeline parts and editorial decisions.

The three docs that reference these terms in depth:
- [architecture.md](architecture.md) — system overview.
- [methodology.md](methodology.md) — what each finding means and
  when to quote it.
- [editorial-sources.md](editorial-sources.md) — the journalism
  the tool exists to support.

---

## Economic & data terms

### CIF / FOB
**CIF** (Cost, Insurance, Freight) is the import-side valuation
including freight and insurance to the destination port. **FOB**
(Free On Board) is the export-side valuation at the port of
loading. Eurostat and HMRC report CIF on imports; GACC reports
FOB on exports. The structural gap (typically 3–8% of value for
EU-CN trade) is captured per-partner in `cif_fob_baselines`; the
per-finding **excess over baseline** is the editorial signal.
See [methodology.md §0](methodology.md#why-the-same-trade-flow-has-different-numbers).

### CN8 (Combined Nomenclature, 8-digit)
The EU's 8-digit version of the HS classification system. Each
annual revision (every January) can add, split, or retire codes.
The universal `cn8_revision` caveat fires on any 24-month YoY
window because those always span at least one revision. Distinct
from **CHS8** — China's parallel 8-digit version, which diverges
from CN8 even though both align on HS-2 / HS-4 / HS-6.

### CN+HK+MO
The default partner set the tool sums on the Eurostat side,
treating Hong Kong (HK) and Macao (MO) as part of "Chinese
trade" since ~15% of China's exports to the EU route via HK.
For a CN-only spot check against a Soapbox or Merics figure,
query `eurostat_raw_rows` directly with `partner = 'CN'`.

### EU-27 vs EU-27 + UK (comparison scopes)
The three **scope** options on hs-group findings:
- `eu_27` = the 27 current EU member states, Eurostat reporters,
  GB excluded at all times (including pre-Brexit, for
  consistency).
- `uk` = UK-only, HMRC reporter.
- `eu_27_plus_uk` = sum of both; carries the `cross_source_sum`
  caveat reflecting methodological non-comparability.
See [methodology.md §2](methodology.md#2-the-three-comparison-scopes).

### Extra-EU
Trade with countries outside the EU-27. The `partner_share`
analyser uses extra-EU as its denominator (not all-partners)
because intra-EU trade dwarfs extra-EU trade for most products;
Soapbox-style "China's share of EU imports of Y" colloquially
means "of *extra-EU* imports of Y".

### First figure / revised figure
A **first figure** is a source's first published value for a month. A
**revised figure** is what the source publishes for the same month
later. GACC's monthly release is a first figure, and each GACC month
is kept as first released. Eurostat goes on revising for years:
measured on 16 December 2026, its current figures for EU-27 imports
from China stood 3% to 6% above what had been stored for 2025 and for
January to July 2026. A release-day rate sets a first figure against
revised earlier months. For each month from January to July 2026 a
rate built that way is 3 to 6 points lower than the rate Eurostat's
revised series gives. See
[Footing](#footing), [Current series (Eurostat)](#current-series-eurostat) and
[methodology.md §7](methodology.md#revised-figures-and-first-figures-measured-2026-12-16).

### HS-code (Harmonized System)
The international tariff classification standard, hierarchical:
HS-2 (chapter, e.g. 87 = vehicles), HS-4 (heading, 8703 = motor
cars), HS-6 (subheading, internationally aligned), HS-8
(national: **CN8** in EU, **CHS8** in China). Aggregating to
HS-6 minimises cross-source divergence for HS-level
comparisons.

### Jan+Feb combined release
GACC's Chinese-New-Year publishing pattern: a single cumulative
release covering both January and February of a given year, rather
than two separate monthly releases. Observed for 2020-2025. The
release page is titled "...January-February YYYY (in CCY)" and the
table publishes one Jan+Feb cumulative value per flow (not separate
month + YTD columns). The parser stores it as one
`period_kind='cumulative_jan_feb'` observation per partner × flow,
anchored at Feb 1 of the year. The two GACC YoY analysers
(`gacc_aggregate_yoy`, `gacc_bilateral_aggregate_yoy`) treat each
cumulative as a 2-month chunk filling the window's Jan + Feb gap
honestly — the value is added once, the two months are marked
covered, and the cumulative is *not* split 50/50 across Jan and
Feb (interpolation would invent per-month figures the source never
asserted). Findings whose windows use one of these chunks carry the
`jan_feb_combined` caveat code and a `jan_feb_combined_years` list
in their `detail.totals`. See `methodology.md` § "Jan+Feb combined
releases" for the full editorial framing.

### kg coverage
The fraction of a finding's `value_eur` backed by an actual
`quantity_kg` measurement. Groups dominated by HS codes whose
primary unit is pieces, litres, or supplementary units have low
kg coverage; unit-price decomposition (€/kg) is suppressed below
the 80% default and the `low_kg_coverage` caveat fires.

### Low base
A YoY finding whose smaller-of-(current_12mo, prior_12mo) sits
below the `low_base_threshold_eur` (default €50M). The
percentage rests on a small denominator and can swing widely;
quote alongside the absolute figures. Carries the
`low_base_effect` caveat.

### Mirror trade / mirror gap
**Mirror trade** is the cross-source comparison: what China's
customs says it exported to country X vs what X's customs says
it imported from China. **Mirror gap** is the (signed)
difference, normalised by the larger side. The structural gap
reflects CIF/FOB pricing, transshipment routing, classification
drift, etc.; the `mirror_gap_zscore` family flags partners whose
gap deviates from their own multi-period baseline.
See [methodology.md §1 → `mirror_gap`](methodology.md#mirror_gap-mirror-trade).

### Partial window
A YoY finding where 1 of the 24 months in the comparison is
missing (usually the most recent — Eurostat lags publication by
~6–8 weeks). Sums use what's there and the finding carries the
`partial_window` caveat.

### Partner share
The fraction of EU-27 *extra-EU* imports (or exports) of an HS
group that comes from / goes to China (CN+HK+MO summed).
Surfaces the Soapbox-style "qty share > value share" pattern
when China is shipping cheaper-per-kg than the rest-of-world
average.

### Printed rate / computed rate
A **printed rate** is a percentage change the source publishes
itself. GACC prints year-on-year and month-on-month changes in its
[headline table](#headline-table-gacc-section-1), and cumulative
year-on-year changes by partner in its by-country table. A **computed
rate** is one worked out from the figures held. The two differ by
rounding, and by more when the source has revised an earlier month
that is held as first published. Cards and lines say which one they
show, and a comparison of rates across months ("the fastest since")
uses one basis for every month in it. GACC prints no monthly rate by
partner and none for the balance, so those are always computed. For
the world totals it prints one, and where that is not held for the
month the line says the printed rate is missing; it does not say
that GACC prints none. Eurostat's release table is not
parsed: EU-27 rates are computed on
[Eurostat's current series](#current-series-eurostat), which
reproduced the rates printed in its release of 16 December 2026.

### Record ("highest since", "lowest since")
A record on these pages is a statement about the months held, in the
currency the source published, and the line gives both: "the highest
since March 2021", or "the highest in data held since January 2019".
GACC series are held from January 2019. GACC's EU series starts in
March 2020: its EU figures exclude the UK from February 2020, and
January and February 2020 were published as one combined figure. The
EU-27 and UK headline series are compared from January 2019. No record is claimed in euros
on a GACC line, because a record in euros can come from the exchange
rate alone. A window shorter than 36 months is not worded as a
record. See [Comparative fact](#comparative-fact).

### Single-month / 2-month / 12mo-rolling / YTD YoY
Four operators the tool emits per hs_group_yoy finding:
- **12mo rolling**: SUM(last 12 months) vs SUM(prior 12 months).
  Smooths seasonality; the editorial default.
- **Single-month**: latest month vs same month one year earlier.
- **2-month cumulative**: last two months vs same two months a
  year earlier.
- **YTD cumulative** (on `gacc_aggregate_yoy` /
  `gacc_bilateral_aggregate_yoy`): Jan-to-anchor of current year
  vs same range prior year.

Soapbox / Lisa usually quote single-month or YTD; 12mo rolling
is the "where does this trend stand" anchor.

### SITC bucket
The UN **Standard International Trade Classification** (Rev 4)
— the authoritative product taxonomy this tool uses as a
structural spine, separate from the journalist-curated **HS
groups**. Two levels, both loosely called "buckets": a 1-digit
**section** (10 coarse buckets — Machinery & transport,
Chemicals, Food & live animals, … plus "Other / unclassified"
for codes that map to none) and a 2-digit **division** (~60
finer buckets). The **Sector detail** list groups the curated
HS groups by their primary SITC section; the **Trade map**
places every CN8 code by its SITC division. Derived from the
UNSD HS→SITC correspondence tables (committed in-repo at
`reference/un_classifications/`).

### Stat procedure (Eurostat)
A reporter's tariff-regime breakdown per (period, partner, flow,
product): preferential tariff, MFN, special-regime, inward
processing, etc. The `observations` table sums across procedures;
the `eurostat_stat_procedure_mix` caveat fires universally because
a shift in the mix over a YoY window can itself be a story we're
not surfacing.

### Transshipment / transshipment hub
Goods physically Chinese in origin that an importer attributes to
a third country (Rotterdam in NL is the canonical hub for
EU-bound trade). The `transshipment_hubs` lookup seeds NL, BE,
HK, SG, AE, MX with citable `evidence_url`s; the mirror-trade
analyser attaches the `transshipment_hub` caveat when the
partner matches.

### YoY (Year-over-Year)
Percentage change between a window and the same-shape window
one year earlier. The tool emits four YoY operators — see
[Single-month / 2-month / 12mo-rolling / YTD YoY](#single-month--2-month--12mo-rolling--ytd-yoy).

### YTD (Year-to-Date)
SUM(Jan through anchor month) of the current year vs the same
range in the prior year. Emitted on `gacc_aggregate_yoy` and
`gacc_bilateral_aggregate_yoy` findings; captures the Soapbox
register "Jan-Apr trade +N%".

---

## Sources

### GACC (General Administration of Customs of the PRC)
China's customs agency. The English-side site
`english.customs.gov.cn` publishes monthly bulletins as HTML
release pages with section-numbered tables. The tool ingests
section 1 (the [headline table](#headline-table-gacc-section-1),
added 2026-12-16), section 4 (by country/region) and sections 5 and 6
(exports and imports by commodity). Currency CNY or USD per release;
valuation FOB.

### Eurostat Comext
The EU's external-trade statistics. Bulk monthly `.7z` files at
`ec.europa.eu/eurostat`. One CN8 row per `(reporter, partner,
flow, stat_procedure, product)`. EUR-native; CIF on imports.
Each month's file is read once. The EU-27 totals for trade with
China, Hong Kong and Macao are also read as a whole monthly series
from Eurostat's Comext data service (dataset DS-045409; added
2026-12-17); see [Current series (Eurostat)](#current-series-eurostat).

### HMRC OTS (Overseas Trade Statistics)
UK customs declarations of trade with all partners, via the
`api.uktradeinfo.com` OData REST API. Post-Brexit canonical
source for UK-China trade. GBP-native; converted to EUR at
ingest using the ECB monthly-average rate.

### ECB (European Central Bank)
Daily and monthly-average FX rates from the SDMX endpoint
`data-api.ecb.europa.eu`. CNY/EUR for GACC, USD/EUR for the
USD-side GACC rows, GBP/EUR for HMRC.

### OECD ITIC
The OECD's International Transport and Insurance Costs of
merchandise trade dataset. Source of the per-(EU member, China)
CIF/FOB baselines in `cif_fob_baselines` (2022 values).
Reproducibility notes in
[`dev_notes/2026-05-10-cif-fob-baselines.md`](../dev_notes/2026-05-10-cif-fob-baselines.md).

### Soapbox Trade
The Substack at <https://soapboxtrade.substack.com>. The model
for the kind of analysis this tool helps Guardian journalists
do on their own schedule. Lisa O'Carroll relies on Soapbox for
headline figures. Range covers EVs, pharma APIs, honey, gold,
photovoltaics, wine, semiconductors, etc.
See [editorial-sources.md](editorial-sources.md#soapbox-trade).

### Merics (Mercator Institute for China Studies)
Quantitative analytical work on Chinese trade and policy. Lisa
cites them frequently. Useful cross-check before publication.
<https://merics.org/>

### Bruegel
Brussels economic think-tank. Mostly qualitative — useful for
"what does this mean for EU policy" framing alongside the raw
numbers. <https://www.bruegel.org/>

---

## System & methodology terms

### Anomaly subkind
The specific classification of a finding. Currently emitted:
- `mirror_gap` / `mirror_gap_zscore` — cross-source comparisons
- `hs_group_yoy{,_export,_uk,_uk_export,_combined,_combined_export}` — YoY by HS group, six scope×flow combos
- `hs_group_trajectory{,_*scopes...}` — shape of a YoY series
- `gacc_aggregate_yoy{,_import}` — non-EU bloc partner aggregates
- `gacc_bilateral_aggregate_yoy{,_import}` — EU bloc + single-country GACC partners
- `partner_share{,_export}` — China's share of EU-27 extra-EU imports/exports per HS group
- `comparative_facts` — records, runs, ranks and thresholds for every monthly line held (see [Comparative fact](#comparative-fact))
- `narrative_hs_group` — LLM lead scaffold (leads only, not in the headline findings)

### Arrived (GACC month)
A GACC month has arrived when a table other than the
[headline table](#headline-table-gacc-section-1) is held for it, in
practice the by-country table. GACC can publish the headline table
first. On its own a headline page does not end the release-day
poller's watch for the month, send the reporter email or move the
GACC page to the new month: it is logged as new data with a note that
the by-country table is still to come. One rule,
`db.month_arrival_predicate()`, is applied wherever the newest GACC
month is read.
See [architecture.md §The GACC-update track](architecture.md#the-gacc-update-track-second-release-track-2026-07-05),
"When a GACC month has arrived".

### Brief / findings document <!--web-hide-->
<!-- web-hide: documents the docx-bundle file 02_Findings.md; meaningless on the web portal. Kept here for the bundle/GitHub glossary. -->

The deterministic Markdown rendering at `02_Findings.md`. Three
tiers ([Tier 1 / 2 / 3](#tier-1--2--3)). Pure SQL → text; no LLM
in the loop. Pairs with `04_Data.xlsx` and `03_Leads.md` per export
folder.

### Brief run
A row in `brief_runs` recording a brief generation. Stamps the
Eurostat `data_period` (latest release at render time) and a
`trigger` (`'periodic_run'` vs `'manual'`). The periodic-run
pipeline's idempotency check reads these.

### Caveat
A named limitation on a finding. **Family-universal** caveats
fire on every finding of a subkind family (`cif_fob`,
`multi_partner_sum`, `cn8_revision`, etc.) and render once in
the brief's methodology footer. **Per-finding-variable** caveats
(`low_base_effect`, `partial_window`, `transshipment_hub`,
`low_kg_coverage`, etc.) ride on each finding's `caveat_codes`
array and surface inline.
See [methodology.md §3](methodology.md#3-caveats-reference).

### Comparative fact
A comparison that says how unusual a figure is: the highest since a
named month, the sixth rise in a row, the fourth month above a round
number, the year so far against the record year. Computed for every
monthly line held and stored as one [finding](#finding) per line per
month (subkind `comparative_facts`), so a claim on a page cites the
rows it was computed from. Every claim states its window and its
currency, and every finding states its [footing](#footing). The
[release in five lines](#release-in-five-lines), the GACC cards, the
"unusual this month" list and the [release preview](#release-preview)
are read from these findings.
See [methodology.md §1 → `comparative_facts`](methodology.md#comparative_facts).

### Coverage ledger
Four append-only CSV files in `reference/coverage_ledger/` that log
the facts news organisations and the statistical offices published
after each release, and score each one against the page a reporter
could see at the time (yes, partly, no). It is reviewed by class of
story, so that it shows which kinds of fact the pages miss and does
not become a list of single misses to patch.
`python scripts/coverage_ledger.py check` validates the files and
`summary` prints the scores by class.
See [coverage-ledger.md](coverage-ledger.md).

### Current series (Eurostat)
Eurostat's whole monthly series for EU-27 trade with China, Hong Kong
and Macao (all goods, from January 2019), as its Comext data service
publishes it on one day. Each distinct response is kept as a dated
**version** (`eurostat_series_vintages`, append-only, one version per
content hash). The Full briefing's EU-27 headline lines are computed
on the latest version and name its date. The monthly observations,
read once from each month's bulk file, are not changed by it. See
[First figure / revised figure](#first-figure--revised-figure) and
[architecture.md §Eurostat's current series](architecture.md#eurostats-current-series-2026-12-17).

### Expectation axis (none_expected / due / overdue)
Whether a source's data for a candidate period is *due yet*, derived
from the source's own publication schedule (see
[Release calendar](#release-calendar)). `none_expected` — today is
before the scheduled publication date, so a quiet gap is normal. `due`
— today is on/just after the scheduled date (a small grace window
absorbs weekend shifts); data is expected now. `overdue` — the
scheduled date has passed and the data still hasn't appeared. The
expectation is recorded alongside, but independent of, the
[probe](#probe-source-probe) *result* (`new_data` / `no_change` /
`error`): a release missing past its date is `no_change × overdue`
(worth a human glance); an early arrival is `new_data × none_expected`.
Replaced the old hardcoded "fetch 5 weeks after period close" gate on
2026-06-02.
See [methodology.md §0](methodology.md#source-freshness-the-expectation-axis).

### Finding
One row in the `findings` table. Has a `kind` (always `anomaly`
or `llm_topline`), a `subkind` (see [Anomaly subkind](#anomaly-subkind)),
a `natural_key_hash` + `value_signature` for idempotency, a
`detail` JSONB blob with all editorial context, and a stable
integer `id` that `finding/{id}` citation tokens point at.

### Finding ID / trace token
Every quotable number carries a
`finding/{id}` citation token (e.g. `finding/41349`). The integer
is the row's primary key. Stable across re-runs of the analyser —
when a finding revises, the new value gets a fresh id and the
old one is superseded but remains queryable.

### Footing
What the months behind a [comparative fact](#comparative-fact) are,
recorded on the finding as `detail.vintage`: `first_release` (GACC:
each month from its own release page), `source_current` (EU-27:
[Eurostat's current series](#current-series-eurostat) as published on
a named date) or `first_stored` (UK: each month as stored when it was
first read; how far HMRC has revised since has not been measured). An
EU-27 finding whose month the current series does not reach yet has
its comparisons **withheld**: the page gives the month's own figure
and no rate, record, run, running total or threshold. The withheld
values stay in the finding, marked, for audit.
See [methodology.md §7](methodology.md#revised-figures-and-first-figures-measured-2026-12-16).

### Headline table (GACC section 1)
GACC's table 1, "China's Total Export & Import Values": total trade,
exports, imports and the balance, for the month and for the year so
far, with GACC's own month-on-month and year-on-year changes. Its
dollar edition is the figure wire services lead with. Its parser was
added on 2026-12-16 and keeps GACC's printed rates beside each value. It
prints dollars in units of 100 million, where the by-country and
commodity tables print dollars in units of 1 million (yuan is in
units of 100 million in every table). A headline page alone does not
mean the month has [arrived](#arrived-gacc-month).
See [methodology.md §0](methodology.md#gacc--general-administration-of-customs-of-the-peoples-republic-of-china).

### HS group
A journalist-editable cluster of HS-code patterns that the
analyser treats as a single editorial group. Defined in the
`hs_groups` table; the `created_by` column tags which editorial
input prompted each addition (e.g. `seed:lisa_article`,
`seed:soapbox_a1_2026_05_12`).

### Lead scaffold <!--web-hide-->
<!-- web-hide: the 03_Leads.md docx-bundle construct; not a web-portal surface. -->

The LLM-produced output for each HS group: anomaly summary +
2–3 hypotheses picked from a curated catalog of standard causes
+ deterministic corroboration steps. Rendered in `03_Leads.md`,
NOT in `02_Findings.md`, to keep deterministic output
downstream-LLM-safe. Every number cited must round-trip to a fact
in the prompt or the whole scaffold is rejected.

### Method version
A version string in every finding's `detail.method` field, e.g.
`hs_group_yoy_v11_per_reporter_breakdown`. Bumping the version
in the analyser code triggers supersedes across all existing
findings of that family on next run. Tracks methodology
evolution at the row level rather than via DB migration.

### Natural key
The identity tuple that says "this is the same finding in
editorial terms" — e.g. `(hs_group_id, current_end_yyyymm)` for
hs_group_yoy. The DB enforces "at most one active finding per
natural key" via a partial unique index on `natural_key_hash
WHERE superseded_at IS NULL`.

### Observation
One row in the `observations` table — a normalised per-cell
trade flow (flow × reporter × partner × period × HS-code), in
EUR, with an array of `eurostat_raw_row_ids` /
`hmrc_raw_row_ids` linking back to the verbatim source rows.

### Periodic run
The deployment-agnostic orchestrator: `python scrape.py
--periodic-run`. Idempotency-checks against
`brief_runs.data_period`, re-runs every analyser kind across
scope/flow combos, regenerates the findings export bundle.
Wrapped in a Claude Code Routine that fires daily.
See [architecture.md §Periodic-run orchestrator](architecture.md#periodic-run-orchestrator-phase-69).

### Probe (source probe)
A single always-on check of one upstream source for the next candidate
period: `python scrape.py --probe-source {eurostat|hmrc|gacc}`. It
computes the next period due, does a cheap HTTP header check (which
gates the expensive Eurostat bulk download), ingests if new, classifies
the [expectation](#expectation-axis-none_expected--due--overdue), and
records the outcome to the `routine_check_log` table.
`--source-status` prints a rolled-up view. The tool now probes every
cycle rather than waiting on a fixed lag.

### Release calendar
The hand-entered publication schedule per source, used to derive the
[expectation axis](#expectation-axis-none_expected--due--overdue).
Provenance: the Eurostat "G.3 Trade in goods Publication Calendar" PDF
(extra-EU detailed trade — our CN/HK/MO partners — lands ~46 days after
the reference month ends) and the HMRC OTS release calendar (~6-week
lag, usually a few days ahead of Eurostat for the same month). Lives in
`release_calendar.py`.

### Release in five lines
The block at the top of each portal tab (added 2026-12-16): five
labelled lines of plain sentences, each read from
[comparative-facts](#comparative-fact) findings and citing them. On
the GACC page they are Total, Balance, Europe, Drivers and Next, and
they give GACC's published figure in dollars first. On the Full
briefing they are Total, Balance, UK, Drivers and Next, for EU-27 and
UK trade with China alone, which is the scope of Eurostat's monthly
headline and HMRC's country total.

### Release preview
The block that says, before the next release, what the next figure
would have to be for something to become true: a record, a rise
turning into a fall, the year's total passing the record year. The
thresholds are arithmetic on figures already held.
They are not forecasts, and the block says so. It also lists known
distortions, such as the date of Lunar New Year against the year
before and GACC's combined January-February release.

### Predictability badge
🟢 / 🟡 / 🔴 next to each HS group heading in the brief.
Computed across all available (scope, flow) permutations at T
vs T-6: 🟢 = ≥67% of permutations stayed on-direction with
shift <5pp, 🟡 = 33–67%, 🔴 = <33%. Suppressed when fewer than
3 permutations have T-6 data.
See [methodology.md §10](methodology.md#10-known-editorial-output-limitations).

### Supersede chain
How the `findings` table tracks revisions. When an analyser
re-emits a finding with a different value signature (e.g.
underlying data revised, method version bumped), the prior row
gets `superseded_at = now()` and `superseded_by_finding_id`
pointing at the new row. Active findings are those with
`superseded_at IS NULL`.
See [architecture.md §Append-plus-supersede chain](architecture.md#append-plus-supersede-chain).

### Tier 1 / 2 / 3 <!--web-hide-->
<!-- web-hide: the three sections of the docx-bundle 02_Findings.md; the web portal has its own tabs, so this is confusing on the web surface. -->

The three sections of `02_Findings.md`:
- **Tier 1 — What's new this cycle.** Diff against previous brief.
  Auto-suppressed on method-bump cycles where ≥95% of supersede
  pairs are value-identical (renders a one-line "this cycle is
  plumbing" notice instead of a long churn list).
- **Tier 2 — Current state of play.** Compact per-HS-group summary.
  Inline `Trend: …` annotations are dropped when shape is
  `volatile` — absence signals "no useful narrative shape; lean on
  the headline %". 🔴-badged groups carry an explicit
  verify-before-quoting line under their heading.
- **Tier 3 — Full detail.** Per-finding mover sections, each
  opening with a plain-English **Quotability** verdict.

The brief opens with [**"If you read only this page"**](#front-page)
above Tier 1. A regular subscriber reads the front page → Tier 1; a
new joiner reads the front page → Tier 2 → Tier 3.

### Front page <!--web-hide-->
<!-- web-hide: the one-page top of the docx-bundle 02_Findings.md; the portal's Briefing tab is the web equivalent. -->

"If you read only this page" — the one-page brief at the top of
`02_Findings.md` (since 2026-06-11; previously "Top 5 movers this
cycle"). The composite-ranked top movers rendered as publishable
hedged sentences (no LLM — template-rendered from the deterministic
findings), plus a "Since the last pack" cycle digest. Filter rules
for the movers: |yoy_pct| ≥ 10pp, current_12mo_eur ≥ €100M, not
low-base, predictability badge ≠ 🔴, current_end = latest anchor
across the family (recency filter). Score is
|yoy_pct| × log10(current_12mo_eur) — rewards "big move on a
meaningful base" without favouring either dimension alone. Same
scoring drives the `top_movers_rank` / `top_movers_score`
columns in `04_Data.xlsx` and the Top N leads at the top of
`03_Leads.md`, so a journalist sorting the spreadsheet by score
lands on the same picks as the front page.

### Threshold fragility
A finding whose smaller-of-(current_12mo_eur, prior_12mo_eur)
sits within 1.5× of `low_base_threshold_eur` (above OR below) —
the classification is sensitive to a small threshold movement.
Surfaced as ⚖️ in the Markdown, `near_low_base_threshold = TRUE`
in the spreadsheet.

### Trajectory shape
One of 12 vocabulary entries classifying a 24-month YoY series:
rising / falling (+ accel/decel), `inverse_u_peak`
(peak-and-fall), `u_recovery` (trough-and-recovery),
`dip_recovery`, `failed_recovery`, `volatile`, `flat`. Editorial
care: `volatile` over-fires at HS-group granularity (~68% of
trajectories at the current anchor).
See [methodology.md §4](methodology.md#4-trajectory-shape-vocabulary).

### Value signature
A deterministic hash of the editorially-meaningful values of a
finding (the YoY, the totals, the method tag, etc.). When two
re-runs produce the same signature, the existing finding is just
re-confirmed; when they produce a different signature, the old
row is superseded and a new one is inserted.

### Provenance file <!--web-hide-->
<!-- web-hide: the provenance/finding-N.md repo files generated via CLI; a web reader can't produce or open them. -->

A per-finding audit-trail Markdown file at `provenance/finding-N.md`
(at repo root) listing the source URLs, FX rates, plain-English
caveats, cross-source check, headline arithmetic, and replay SQL
for one specific finding. Generated on-demand via
`python scrape.py --finding-provenance N`, or bundled with the
editorially-fresh subset of findings in an export by
`--briefing-pack --with-provenance`. Frozen at generation time —
re-running on the same finding is a no-op unless `--force` is
passed. Detailed templates currently cover
`gacc_bilateral_aggregate_yoy{,_import}`, `hs_group_yoy*` (six
scope/flow variants), and `hs_group_trajectory*` (six scope/flow
variants); other subkinds emit a stub.

### Groups glossary <!--web-hide-->
<!-- web-hide: the 05_Groups.md docx-bundle sister document. -->

The `05_Groups.md` sister document in every export bundle, plus
its standalone form at `exports/groups-glossary-YYYY-MM-DD.md`
(via `--groups-glossary`). One section per HS group: editorial
description, HS LIKE patterns, top contributing CN8 codes from
the latest active `hs_group_yoy*` finding, and sibling groups
auto-discovered by 4-digit HS prefix overlap. Read once before
quoting any category figure — it makes explicit what each named
group does and does not contain.
