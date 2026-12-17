# Methodology

What each finding actually means, what its limits are, and when it's
quotable. Aimed at a journalist asking "can I use this in copy?".

For the system that produces the findings, see
[architecture.md](architecture.md). For the journalism the tool
serves, see [editorial-sources.md](editorial-sources.md). For
unfamiliar terms see [glossary.md](glossary.md).

> **TL;DR.** This is the doc that says what each finding *means*,
> what its limits are, and when you can quote a number with
> confidence. By audience / reading goal:
>
> - **About to quote a number?** §9 [What to quote vs hedge vs
>   not quote](#9-what-to-quote-vs-hedge-vs-not-quote) is the
>   rubric; §3 [Caveats reference](#3-caveats-reference) tells you
>   what a caveat code means.
> - **Auditing the methodology?** §0 [Why sources don't agree](#0-sources-and-why-they-dont-agree)
>   + §7 [Known fragility](#7-known-fragility) + §10
>   [Known editorial-output limitations](#10-known-editorial-output-limitations).
> - **Brand new to the tool?** §0 → §1 [Anomaly subkinds catalogue](#1-anomaly-subkinds-catalogue)
>   → §3 → §9, in that order.
> - **Want the story-shape vocabulary?** §4
>   [Trajectory shape vocabulary](#4-trajectory-shape-vocabulary).
> - **Why does an LLM appear at all?** §5
>   [The hypothesis catalog](#5-the-hypothesis-catalog) + §6
>   [Numeric verification rules](#6-numeric-verification-rules).

## 0. Sources, and why they don't agree

The tool ingests three customs sources. They report — nominally —
the same trade. They never agree exactly. The divergences are
themselves the editorial story: a [*mirror gap*](glossary.md#mirror-trade--mirror-gap)
between what [GACC](glossary.md#gacc-general-administration-of-customs-of-the-prc)
says China exported to country X and what X's customs says it
imported from China is the headline product of this tool.

But the divergences come from real causes, not bookkeeping
mistakes. Before quoting any cross-source comparison, you need to
know what each source IS and what it's NOT.

### GACC — General Administration of Customs of the People's Republic of China

- **What:** monthly bulletins of Chinese customs declarations of
  trade with named countries / regions.
- **Reported on:** `english.customs.gov.cn` (English) and
  `customs.gov.cn` (Chinese).
- **Currency:** CNY or USD per release.
- **Valuation:** **FOB** (Free On Board) — value at the port of
  loading in China; freight + insurance to the destination NOT
  included.
- **Lag:** preliminary release ~10 days after period close;
  monthly bulletin follows.
- **Coverage:** China's perspective only. So GACC reports
  "exports to NL = X" but doesn't tell you what NL declared as
  imports from China.
- **Format:** HTML release pages (parsed) + per-format URL
  conventions; some 2018 pages embed PNG screenshots instead of
  tables and aren't ingestable.
- **Headline table:** GACC's table 1, "China's Total Export & Import
  Values", is parsed (parser added 2026-12-16; earlier months are
  read back from the stored pages by a one-off replay). It is the
  only place GACC prints its own month-on-month and year-on-year
  rates for the world totals, and its dollar edition is the figure
  wire services lead with. Its dollars are in units of 100 million;
  the by-country and commodity tables use units of 1 million.
- **Revisions:** each month is read from that month's own release
  page and kept as first released. GACC revises earlier months
  afterwards, and the rates it prints compare with its revised
  year-earlier figure, so a rate computed from two first releases can
  differ from the printed one. Where GACC prints a rate and it is
  held, the pages show the printed rate and label it. GACC prints a
  monthly rate for the world totals only; where that rate is not held
  for the month (before the stored headline pages are replayed, or on
  a morning when the by-country table is read first), the line shows a
  computed rate and says that GACC's printed rate is missing and may
  differ. It does not say that GACC prints none.

### Eurostat — Statistical Office of the European Union

- **What:** bulk dumps of EU member states' customs declarations of
  trade with non-EU partners. We use the monthly `full_v2_YYYYMM.7z`
  files, one CN8 (8-digit Combined Nomenclature) row per
  `(reporter, partner, flow, stat_procedure, product_nc)`.
- **Reported on:** `ec.europa.eu/eurostat`.
- **Currency:** EUR-native.
- **Valuation:** **CIF** (Cost, Insurance, Freight) on the import
  side — value at the point of entry into the importing country,
  including freight + insurance from origin.
- **Lag:** ~6-8 weeks behind the period being reported.
- **Coverage:** EU-27 only. UK reporter rows exist pre-2021 (we
  exclude them — see "EU-27 means EU-27" in §3 below). HK / MO
  appear as separate `partner_country` codes, not as part of CN.
- **Quirks:** the bulk file ships a `product_nc='000TOTAL'`
  per-(reporter, period, partner, flow, stat_procedure) row that
  sums all CN8 detail rows — naïve `SUM(value_eur)` would
  double-count by ~2x. The `'85XXXXXX'` and `'850610XX'` style
  codes are confidentiality residuals, NOT chapter aggregates.
- **Revisions:** each month's bulk file is read once and not read
  again, and Eurostat goes on revising. Measured on 16 December
  2026, Eurostat's current figures for EU-27 imports from China
  stood 3% to 6% above the stored ones for 2025 and for January to
  July 2026 (about 1% above for 2024, under 1% for 2023, equal for
  2019 to 2022). The cause is not established. The EU-27
  headline lines for China are computed on Eurostat's current
  series, read from its Comext data service and kept as a dated
  version each time it changes (added 2026-12-17). Everything else on the Full
  briefing (12-month cards, product groups, tables, the workbook)
  still uses each month as first stored. See §7.

### HMRC OTS — UK HM Revenue & Customs, Overseas Trade Statistics

- **What:** UK customs declarations of trade with all partners
  (EU and non-EU).
- **Reported on:** `api.uktradeinfo.com` (OData REST).
- **Currency:** GBP-native; we convert to EUR at ingest time using
  the period's ECB monthly-average rate.
- **Valuation:** CIF on imports.
- **Lag:** ~6 weeks behind the period being reported, usually a few
  days ahead of Eurostat for the same reference month.
- **Coverage:** UK only — sole post-Brexit source for UK trade
  with China. Carries its own `SuppressionIndex` flag where small
  flows from few traders would breach confidentiality.
- **Revisions:** each month is stored once and not read again. How
  far the stored months have drifted from HMRC's current figures has
  not been measured. UK lines say so.

### Why the same trade flow has different numbers

A non-exhaustive list, in rough order of magnitude:

1. **CIF vs FOB pricing baseline.** Eurostat (CIF imports) is
   structurally higher than GACC (FOB exports) for the same flow
   by roughly the freight + insurance cost from China to the
   destination port. The OECD ITIC dataset gives per-(country)
   margins: typically **3–8%** for EU-27 + UK destinations
   (e.g. NL 6.55%, DE 6.50%, FR 7.22%). We populate
   `cif_fob_baselines` from ITIC; mirror-gap findings expose the
   excess **over** this expected baseline. (See §3 caveat
   `cif_fob`.)

2. **Partner attribution.** Goods physically Chinese in origin can
   be reported by Eurostat under partner=HK / partner=MO if the
   shipping documentation routes them via Hong Kong or Macao.
   ~15% of China's reported exports route via HK. We sum CN + HK + MO
   on the Eurostat side (`anomalies.EUROSTAT_PARTNERS`). For a CN-only
   spot check against a Soapbox / Merics single-partner figure, query
   `eurostat_raw_rows` directly with `partner = 'CN'` — the analyser no
   longer accepts a partner-set override since CN+HK+MO is the
   editorially-correct production envelope. (See §3 caveat
   `multi_partner_sum`, which is family-universal.) The portal makes this
   explicit on the surface (2026-06): the headline KPIs are labelled
   "…with China, Hong Kong & Macao" and carry the **China-only** counterpart —
   the figure single-partner sources cite — inline with its own YoY.

3. **Transshipment via third countries.** Goods might leave China
   FOB-declared to NL, transit Rotterdam, then be declared by DE
   as imported from CN under DE's mirror flow — or under partner=NL
   if the importer is Dutch. The known transshipment hubs (NL, BE,
   HK, SG, AE, MX) get a `transshipment_hub` caveat
   automatically. A hub's positive gap is largely this re-routing,
   NOT a smuggling story — though it travels with ordinary
   statistical discrepancy, so we treat transshipment as the
   dominant component, not the whole residual. The mechanism cuts
   both ways: a member state reporting *less* than GACC (a negative
   gap, e.g. DE) can be the counterpart — goods declared by the hub,
   not the destination — rather than an independent discrepancy.
   (See §3 caveat `transshipment_hub`.) Eurostat documents this
   "Rotterdam effect" (quasi-transit) for the Netherlands and, to a
   lesser extent, Belgium. Italy's gap is also large and persistent,
   but no such mechanism is documented for it, so Italy carries a
   plain context note (`mirror_gap_partner_notes`) saying the cause is
   not established — never the `transshipment_hub` caveat.

4. **Different HS classifications at HS-8.** GACC uses CHS8
   (Chinese 8-digit harmonised); Eurostat uses CN8 (Combined
   Nomenclature). Both align with the HS-2 / HS-4 / HS-6
   international standard, but HS-8 codes diverge. So a
   GACC-vs-Eurostat HS-8 comparison may compare different
   commodity definitions. Aggregate to HS-6 to minimise.
   (See §3 caveat `classification_drift`.)

5. **Stat-procedure mix.** Eurostat splits by `STAT_PROCEDURE` —
   preferential tariff, MFN, special-regime imports, inward
   processing. Our `observations` row sums across all procedures;
   the per-procedure detail lives in `eurostat_raw_rows`. A surge
   in inward-processing imports may indicate a re-export pattern
   that the totals would obscure. (See §3 caveat
   `eurostat_stat_procedure_mix`.)

6. **Trade-definition differences.** GACC and Eurostat differ on
   what counts as "trade" — bonded zones, transit goods,
   processing trade are treated differently. Effects vary by HS
   chapter. (See §3 caveat `general_vs_special_trade`.)

7. **CN8 nomenclature revisions.** Eurostat revises CN8 annually
   each January. A 24-month YoY window spanning a year boundary
   may capture a subtly different commodity scope pre- and post-
   revision. Most revisions are minor; the `cn8_revision` caveat
   fires automatically when relevant. (See §3.)

8. **FX-conversion timing.** Cross-source comparisons in EUR rest
   on a chosen day's FX rate. We use the ECB monthly-average for
   each period; differences from end-of-period or trade-weighted
   rates can be 1-3%. (See §3 caveat `currency_timing`.)

9. **Reporting lags + revision cycles.** GACC publishes ~10 days
   after period close; Eurostat lags ~6-8 weeks; HMRC ~6 weeks
   (typically a few days ahead of Eurostat for the same month).
   Comparing the same period across sources requires both to have
   reported. Revisions also happen on different schedules. The tool
   tracks each source's publication calendar so it can tell a
   not-yet-due gap from a genuinely overdue one — see "Source
   freshness" below. (For GACC specifically: the preliminary release we
   ingest is immutable once published; the revised/final figures live in
   a separate Monthly Bulletin series we do not ingest, and at the
   headline level revisions are ~0.001%. See
   `dev_notes/2026-06-22-gacc-revision-coverage-investigation.md` for the
   evidence and the decision not to ingest it.)

10. **Confidentiality suppression.** Eurostat aggregates flows that
    would identify a single trader into HS-X-suffix residual codes;
    HMRC carries its own `SuppressionIndex`. Per-reporter CN8
    detail is typically 0-5% lower than the corresponding `'000TOTAL'`
    row — that gap is the suppression rate.

The net effect: a positive mirror gap of, say, +20% for NL breaks
down as ~6.5pp of CIF/FOB freight markup and a ~13.5pp residual.
For a hub like NL that residual is dominated by transshipment
(Rotterdam re-routing) — but it isn't *only* transshipment;
statistical discrepancy, timing and classification differences sit
in there too, and we don't try to split them. So the gap *level*
isn't itself the story; the *change* in a partner's gap, when its
gap is normally stable, is what `mirror_gap_zscore` flags. (Before
the 2026-06-17 000TOTAL fix this example read +65% with a ≈65%
transshipment share — both artefacts of a doubled Eurostat total;
see §1 `mirror_gap`.)

### Source freshness: the expectation axis

The same publication lags above also tell the tool *when to expect* a
source's next release — which lets it distinguish "data isn't here yet,
but that's normal" from "data is genuinely late." Each cycle the tool
probes Eurostat, HMRC and GACC for the next period due and classifies
the outcome against the source's own published calendar:

- **none_expected** — today is before the scheduled publication date; a
  quiet gap is normal, no flag.
- **due** — today is on or just after the scheduled date (a small grace
  window absorbs weekend shifts); the release is expected now.
- **overdue** — the scheduled date has passed and the data still hasn't
  appeared; this is the one worth a human glance.

This *expectation* is recorded independently of the *result* of the
probe (`new_data` / `no_change` / `error`), and the two combine into the
editorially useful signals: a release still missing past its date reads
as `no_change × overdue` ("where's the release?"); an unusually early
arrival reads as `new_data × none_expected` (the source beat its own
calendar). The calendar dates are hand-entered annual constants with
provenance — the Eurostat "G.3 Trade in goods Publication Calendar" PDF
(extra-EU detailed trade for our CN/HK/MO partners lands ~46 days after
the reference month ends) and the HMRC OTS release calendar. GACC has no
calendar axis: its schedule varies, and the tool indexes it by walking
the live site. (This replaced a hardcoded "fetch 5 weeks after period
close" rule on 2026-06-02; the mechanism lives in `release_calendar.py`
and is surfaced by `scrape.py --probe-source` / `--source-status`.)

## 1. Anomaly subkinds catalogue

Every finding lives in the `findings` table with `kind` (always
`anomaly` or `llm_topline`) and `subkind` (the specific
classification). All subkinds carry `detail` JSONB with the values
the findings document renders.

### `mirror_gap` (mirror-trade)

For a (period, country) pair where both GACC and Eurostat have
data, computes `gap_pct = (eurostat_eur - gacc_eur) / max(...)`.
Stores `excess_over_baseline_pct = gap_pct - cif_fob_baseline_pct` for a
positive gap (Eurostat higher); **null for a negative gap**, where the CIF/FOB
freight markup — which only makes Eurostat *higher* — doesn't apply. (The
earlier `|gap_pct|` form manufactured a value for negative-gap partners; see the
B1 correction, method `mirror_trade_v7`.)

The Eurostat side reads the **`000TOTAL` all-goods aggregate row**, not a
sum over the CN8 detail. The `observations` table holds both the detail
rows and that aggregate row (which already sums them), so a sum with no
`hs_code` filter double-counts. **This was a live bug until 2026-06-17
(method `mirror_trade_v6_000total_allgoods_fix`)**: the Eurostat totals
were ~2×, which inflated every gap and manufactured a spurious
transshipment signal — e.g. the Netherlands gap read ~+61% when the
corrected figure is ~+20% (≈+13.5pp over the CIF/FOB baseline). Re-running
the analyser append-supersedes the affected findings with corrected
numbers; see `migrations/2026-06-17-mirror-gap-000total-fix.sql` for the
matching editorial-note correction.

What's in `detail`: GACC value (raw + EUR-converted), Eurostat all-goods
total + how many 000TOTAL aggregate rows contributed, FX rate used,
transshipment flag if applicable, the CIF/FOB baseline that was applied
(and its source). Where in the findings document: "Mirror-trade gaps"
section.

### `mirror_gap_zscore` (mirror-gap-trends)

For each partner with a multi-period mirror_gap series, computes
z-score against the rolling baseline. Emits when |z| ≥ 1.5
(default). Carries `low_baseline_n` caveat if fewer than 6 prior
periods.

What's in `detail`: z-score, rolling mean + stdev, current gap_pct,
baseline composition. Where in the findings document: same "Mirror-trade
gaps" section, headed by z-score magnitude.

### `hs_group_yoy` / `hs_group_yoy_export` / `_uk` / `_uk_export` / `_combined` / `_combined_export`

For each HS group, computes the rolling 12-month total (current
window vs prior window) and the YoY %. The subkind suffix encodes
flow + scope:

- bare `hs_group_yoy` = imports, EU-27 (Eurostat)
- `_export` = exports
- `_uk` = UK (HMRC)
- `_uk_export` = UK exports
- `_combined` = EU-27 + UK summed (carries `cross_source_sum`)
- `_combined_export` = same, exports

What's in `detail`: window dates, current + prior 12mo EUR + KG
totals, yoy_pct, yoy_pct_kg, unit_price_pct_change, low_base flag,
kg_coverage_pct, top contributing CN8 codes, per-reporter
breakdown (current/prior/delta/YoY + share-of-group-delta). Where
in the findings document: per-scope "Top movers" sections.

**Phase 6.10 — single-month + 2-month-cumulative YoY**: every
`hs_group_yoy*` finding under method `v10` also carries two
sub-blocks: `detail.totals.single_month` (latest month vs same
month a year earlier) and `detail.totals.two_month_cumulative`
(last two months vs corresponding pair a year earlier). Both
include current/prior eur+kg and yoy_pct/yoy_pct_kg; either
yoy_pct is None when the underlying period is missing (we don't
impute). Editorial register: Soapbox / Lisa routinely quote single-
period operators ("Feb 2026 vs Feb 2025") rather than 12mo rolling,
so the Tier 2 render shows BOTH the 12mo and the latest-month YoY
inline. Method version bump propagates supersedes as usual; older
v9 findings still render — the brief just omits the "Latest month"
suffix where the field isn't populated.

**Phase 6.11 — per-reporter breakdown**: every `hs_group_yoy*`
finding under method `v11` also carries `detail.per_reporter_breakdown`
— a list of up to 10 entries, one per EU member state (or `GB` under
the `uk` / `_combined` scopes), ranked by `|delta_eur|` between the
current and prior 12mo windows. Each entry has `reporter`,
`current_eur`, `prior_eur`, `delta_eur`, `yoy_pct`,
`current_kg`, `prior_kg`, `yoy_pct_kg`, and
`share_of_group_delta_pct` — the reporter's delta divided by the
group's overall delta, in percentage-point form. Same sign as the
group delta when a reporter pushed in the headline direction;
opposite sign when it pushed against. NULL when the group's
overall delta is zero. Editorial register: Soapbox routinely
attributes EU-wide moves to a single member state ("Germany alone
accounts for 66% of the EU-wide drop in car-part exports",
"Germany dragged the January export drop, offset by FR/IT/PL").
The brief renders the top 5 reporters under each mover's
"Reporter contributions" sub-bullet; the full top 10 lives in the
`hs_yoy_reporter_movers` spreadsheet tab.

### `hs_group_trajectory` (+ same suffixes as yoy)

Reads `hs_group_yoy*` findings as a time series (one yoy% per
anchor period) and classifies the shape into one of 12 vocabulary
entries (see §4). Uses Theil-Sen slope (not OLS) to be robust to
endpoint outliers; tolerates gaps via longest-contiguous-run.

What's in `detail`: shape + shape_label, last/max/min YoY,
n_windows, smoothing_window, seasonal_signal_strength, the
effective_first/last_period actually used. Where in the findings
document: per-scope "Trajectories" sections, grouped by shape.

### `narrative_hs_group` (LLM lead-scaffold)

Per HS group with active findings, the LLM produces a structured
JSON: anomaly_summary (one sentence), 2-3 hypotheses picked from
the curated catalog (each with a one-line rationale), and
deterministic corroboration steps (looked up from the catalog).

What's in `detail`: lead_scaffold (the structured payload),
underlying_finding_ids, model used, full prompt facts. Where:
in the **companion leads document** (`leads-<timestamp>.md`), NOT
in the findings document itself. It is deterministic-only so a
downstream LLM tool (NotebookLM, etc.) is reasoning over the raw
findings, not over another LLM's interpretation of them.

### `gacc_aggregate_yoy` / `gacc_aggregate_yoy_import`

Year-on-year movement on GACC's own partner-aggregate trade totals
(not HS-group-level). Covers ASEAN, RCEP, Belt & Road, Africa, Latin
America, world Total. The EU bloc and single-country partners are
covered by the bilateral analyser below — this one's scope is the
multi-country non-EU aggregates. See `anomalies.py:GACC_AGGREGATE_KINDS`.
Findings have the aggregate label under `detail.aggregate.raw_label`
and the bucket under `detail.aggregate.kind` (NOT `detail.group.name`
like hs_group_yoy).

**Natural-key fix 2026-05-11**: the key is `(alias_id,
aggregate_kind, current_end_yyyymm)`. Before the alias_id was added,
Africa and Latin America (both kind=`region`) collided and silently
overwrote each other on every analyser run — Africa was completely
invisible in active findings. Method bumped
`v2_loose_partial_window` → `v3_per_alias_natural_key`.

**YTD + single-month extension 2026-05-12**: each finding now carries
`ytd_cumulative` and `single_month` sub-fields in `detail.totals`
alongside the 12mo rolling — mirrors the Phase 6.10 design on
`hs_group_yoy` and the design on `gacc_bilateral_aggregate_yoy`. Method
bumped `v3_per_alias_natural_key` →
`v4_ytd_and_single_month_operators`. The brief's partner-aggregate
block surfaces all three operators at once so Soapbox-style "China-X
Jan-N trade +Y%" or single-month claims have direct finding citations.

Where in the findings document: Tier 2 has a dedicated per-aggregate
state-of-play block alongside the per-HS-group blocks (Phase 6.10).

### `partner_share` / `partner_share_export`

China's share of EU-27 *extra-EU* imports/exports per HS group, by
value AND by quantity_kg. Added 2026-05-12 after the Soapbox A1 re-
test confirmed the metric gap: every claim of the form "China
supplied X% of EU imports of Y" was unverifiable from our DB
because `eurostat.py` filters at ingest to partner ∈ {CN, HK, MO}
— we had the numerator but no denominator.

**Numerator**: SUM(value_eur), SUM(quantity_kg) from
`eurostat_raw_rows` for partner ∈ {CN, HK, MO}, EU-27 reporters
only, 12mo rolling window.

**Denominator**: SUM(value_eur), SUM(quantity_kg) from
`eurostat_world_aggregates` — pre-summed at ingest across all
Eurostat partner codes EXCEPT the 27 EU-27 ISO-2 codes (so the
denominator is "imports from outside the EU"). Same reporter
scope, same window.

Why extra-EU and not all-partner: intra-EU trade dwarfs extra-EU
trade for most HS chapters (German imports from the Netherlands
exceed German imports from China by an order of magnitude for
many products). Including intra-EU in the denominator would
conflate "share of EU consumption" (a very different metric)
with "share of non-EU imports" (the editorial point). Soapbox
always means the latter; this analyser matches that convention.

**Why the bulk-file aggregation route**: Eurostat's Comext bulk
files contain only per-country (ISO-2) rows — no pre-computed
`EXTRA_EU27` or `WORLD` aggregate codes. The share denominator
therefore has to be computed by summing across partner codes at
ingest. The work runs in a single streaming pass through the
bulk file (~11s per period); the resulting table is filtered to
just the HS prefixes our hs_groups care about so storage stays
bounded.

**Findings** carry `share_value`, `share_kg`, and
`qty_minus_value_pp` (qty share minus value share, in percentage
points). The gap is the Soapbox-signature "bigger in tonnes than
in euros" signal: positive gap = unit-price pressure (China is
shipping more cheaply per kg than the rest-of-world average);
negative gap = premium pricing.

**Coverage limitation**: EU-27 scope only — there is no HMRC-side
world-aggregate equivalent yet.

### `trade_balance` (+ `_uk` / `_combined` reporter suffixes, `_cn_only` partner suffix)

Europe's all-goods goods-trade **balance** with China — imports minus
exports — read straight from Eurostat and HMRC. Added 2026-06-17 after a
journalist flagged that the tool never surfaced the single biggest
Eurostat story of the cycle: the deficit running at roughly €1bn a
*day*. Every other family measures one flow at a time and reports a
year-on-year *change*; the deficit is a standing *level* that barely
moves cycle to cycle, so it tripped none of the "what's new"
thresholds. This family closes that gap.

**Source per reporter scope.** EU-27 reads Eurostat's `000TOTAL` all-goods
aggregate row — Eurostat ships, per (reporter, partner, flow, period), one
`product_nc='000TOTAL'` row that already sums every CN8 detail row, so
summing detail *and* the aggregate would double-count; this family uses
`000TOTAL` alone. EU-27 = every Eurostat reporter except GB (pre-Brexit GB
excluded at all times for cross-period comparability). The UK scope reads
HMRC OTS, which ships **no** `000TOTAL` row, so the all-goods total there is
a genuine SUM over the CN8 detail (no double-count risk — the opposite of
the Eurostat case). HMRC values are stored EUR-converted at ingest, so the
two sides add directly with no FX step. Caveat: OTS suppresses some
commodity values for disclosure control, so the HMRC sum can modestly
undercount HMRC's published UK–China headline (`hmrc_detail_sum_suppression`).

**Each finding carries three registers side-by-side** in
`detail.totals`, every one with a `deficit_per_day_eur`:

- `single_month` — the anchor month's deficit. The register the press
  quotes ("€31.9bn in April → €1.06bn a day").
- `rolling_12mo` — trailing-12-month deficit + its YoY vs the prior 12
  months. Emitted only when the current window is complete (12/12
  months on both flows).
- `ytd` — Jan-to-anchor of the current year vs the same range a year
  earlier. Null when the prior-year range is incomplete.

**Scopes (reporter × partner) emitted side by side.** Three reporter
scopes — `eu27` (Eurostat), `uk` (HMRC), `eu27_plus_uk` (the two summed per
month, restricted to months present on both sides) — each on two partner
envelopes: CN+HK+MO (our editorial standard, same China definition every
other family uses) and CN-only (the `_cn_only` suffix; matches the slice
Eurostat and HMRC use in their *own* published China headlines, so the
figure reconciles against the press number). Subkind = `trade_balance` +
reporter suffix (`` / `_uk` / `_combined`) + partner suffix (`` /
`_cn_only`); bare `trade_balance` is EU-27 × CN+HK+MO.

The `eu27_plus_uk` scope carries the `cross_source_sum` caveat — two
agencies with different revision cycles and suppression rules, so it is a
close approximation, never presented as a single-source number.

The brief renders one compact line per reporter scope at the top of the
document in the "standing picture" block (`trade_balance.py`), each led by
its 12-month figure and €/day. UK is led by the 12-month figure only — the
UK single month is too lumpy (aircraft, gold) to frame per-day, and can
even flip to a surplus. The EU-27 line carries its CN-only press figure in
parentheses.

**Natural key**: `(reporter_scope, partner_scope, anchor_yyyymm)` —
e.g. `('eu27', 'cn_only', '2026-04')`. Both scope axes are also mirrored in
the subkind suffix. Method version `eu_china_trade_balance_v1_000total`.

### `gacc_bilateral_aggregate_yoy` / `gacc_bilateral_aggregate_yoy_import`

Bilateral counterpart to `gacc_aggregate_yoy`. Same GACC-side data,
but covers the EU bloc + every single-country GACC partner (those
that `gacc_aggregate_yoy` deliberately omits). Added 2026-05-12
after the Soapbox A1 re-test confirmed the gap: Soapbox's lead claim
("China's exports to the EU reached US\$201bn ... +19% YoY in Jan-Apr
2026") was sitting in our `observations` table as a `period_kind='ytd'`
row but no analyser promoted it to a finding.

**Each finding carries three YoY operators side-by-side** in
`detail.totals`:

- `yoy_pct` (with `current_12mo_eur` / `prior_12mo_eur`) — 12mo
  rolling. Same operator as `gacc_aggregate_yoy`. Drives `score`
  and the supersede-chain trigger.
- `ytd_cumulative.yoy_pct` — Jan-to-anchor of current year vs same
  range prior year. The Soapbox A1 register: "Jan-Apr exports +19%".
  Null when the prior-year YTD observation is absent. (As of 2026-05-15
  the Jan-Feb-combined Chinese-New-Year gap is mostly closed for
  2020-2025 — see "Jan+Feb combined releases" below — but specific
  pre-2020 anchors may still lack a comparator.)
- `single_month.yoy_pct` — anchor month vs same month prior year.
  The Soapbox A3 register: "EU exports to China Feb 2026 -16.2%".
  Null when prior month is missing.

Sharing one finding keeps the supersede chain coherent — when
underlying data revises, all three operators move together. The
brief renders all three in `state_of_play_bilaterals.py`; a
journalist picks whichever cadence matches the story.

**Natural key**: `(alias_id, current_end_yyyymm)`. Flow direction
encoded in subkind. Method version
`gacc_bilateral_aggregate_yoy_v2_jan_feb_combined_caveat`.

#### Jan+Feb combined releases (Chinese New Year)

GACC bundles January and February into a single cumulative release
each Chinese New Year — the publication pattern observed from 2020
through 2025 (2026 was the exception, publishing a separate February
release alongside a January YTD). The combined release page has a
narrower table layout: "Monthly" and "YTD" columns collapse to one
Jan+Feb cumulative value per flow.

Before 2026-05-15 the parser skipped these pages and the rolling-12mo
analysers carried a load-bearing `partial_window` caveat (windows
were comparing 10 or 11 months against 12 or vice versa, which made
YoYs look ~15-20pp more positive than they should have been). The
fix:

- The parser recognises the "January-February YYYY" title shape,
  anchors the release at Feb 1 of the year, and emits one
  `period_kind='cumulative_jan_feb'` observation per partner × flow.
  Release kind: `'preliminary_jan_feb'` (distinct from `'preliminary'`)
  so the natural key on `releases` doesn't collide.
- The two YoY analysers (`gacc_aggregate_yoy`,
  `gacc_bilateral_aggregate_yoy`) treat each `cumulative_jan_feb`
  observation as a **2-month chunk** filling the Jan + Feb gap for
  its year. Honest accounting: the cumulative is added to the
  window's sum once and both calendar months are marked covered.
  The cumulative is NOT split 50/50 across Jan and Feb —
  interpolation would invent per-month figures the source never
  asserted.
- A finding whose window uses a cumulative chunk carries the
  `jan_feb_combined` caveat code and a `detail.totals.jan_feb_combined_years`
  list. The brief's Tier 2 row, the `gacc_bilateral_yoy` spreadsheet
  tab, and the per-finding provenance file all surface this to the
  journalist.

What this doesn't fix: years where GACC publishes February as a
separate release (2026 onwards) but no standalone January exists.
For those, January can be derived as `(Feb release's YTD) − (Feb
release's Monthly)` — a deterministic, no-interpolation
calculation that's queued as a follow-up enhancement. Until that
lands, the rolling-12mo `partial_window` caveat fires on these
anchors with one missing month on the current side.

Where in the findings document: Tier 2 has a dedicated per-bilateral
state-of-play block, between the per-HS-group view (narrower) and
the non-EU aggregate view (wider). Reader narrows scope rather than
widens.

### `comparative_facts`

The comparisons that turn a figure into a story: the highest since
when, the sixth month running, the fourth month above a round number,
flat over two years, how far the year so far is from the record year.
Added 2026-12-16. One finding per line per month, for every GACC
partner (exports, imports, balance) in dollars and yuan, EU-27 trade
with China in euros, and UK trade with China in sterling. The five
lines at the top of each tab, the GACC cards, the "unusual this month"
list and the release preview are all read from these findings and cite
them. Nothing on those blocks is computed at render time.

**How to read one.**

- **The window is part of the claim.** "The highest in data held since
  January 2019" is not an all-time record. GACC's EU series starts in
  March 2020: its EU figures exclude the UK from February 2020, and
  January and February 2020 were published as one combined figure. A
  window shorter than three years is never worded as a record.
- **The currency is the one the source published.** GACC facts are in
  dollars and in yuan, UK facts in sterling. No record is claimed in
  euros, because a record in euros can come from the exchange rate
  alone. Where the dollar and yuan series disagree about a claim, the
  drawer says which claims hold in one currency only.
- **A rate says whether it is printed or computed.** GACC's printed
  rate is shown where GACC prints one. A comparison of rates ("the
  fastest since") uses one basis for every month in it.
- **A combined January-February figure is never split.** It is compared
  as a two-month total. Where that cannot settle a month-by-month
  comparison the finding says so.
- **"By a narrow margin"** means the new high or low beats the previous
  one by under 0.5% (1.5% for EU-27 lines), and both figures are
  printed. A revision could reverse it.
- **"At least the sixth in a row"** means the run crosses a month that
  is not held, and the month is named.
- **Thresholds are not forecasts.** "A figure above X next month would
  be a record" is arithmetic on stored figures. It says nothing about
  what is likely.

**Footing.** Each finding says what its months are
(`detail.vintage`): GACC first releases; Eurostat's current series as
published on a named date; or months as first stored (UK). An EU-27
finding whose month Eurostat's current series does not reach yet
carries the month's figure and nothing else: its rate, records and
running total are computed and stored, marked as withheld, and shown
on no page. See §7.

**Natural key**: `(line key, anchor YYYY-MM)`, for example
`('gacc:agg:eu_bloc:export', '2026-11')`. The value signature includes
a digest of every figure the finding rests on, so a revision to an
earlier month produces a new version. Method version
`comparative_facts_v1`.

The thresholds, and the evidence for each, are in
[`dev_notes/2026-12-16-comparative-facts-and-published-figures.md`](../dev_notes/2026-12-16-comparative-facts-and-published-figures.md)
under "Calibration". The rules for what goes at the top of a page are
printed on the portal's Method tab, generated from the constants that
apply them.

## 2. The three comparison scopes

Each hs-group analyser supports `--comparison-scope`:

| Scope | Source | What it answers | When to use |
|---|---|---|---|
| `eu_27` (default) | Eurostat, partners CN+HK+MO | EU-27 trade with China (excluding UK at all times) | Headline EU-side stories |
| `uk` | HMRC, partner CN | UK-only post-Brexit trade with China | Guardian-direct UK angles |
| `eu_27_plus_uk` | both, summed in EUR | "British Isles" envelope | Cross-source sum; carries `cross_source_sum` caveat warning that the two sources differ in methodology |

The three scopes render as three distinct sections in the findings document.
For most stories, pick one scope and stay with it; the combined
view is for headline framing only.

`eu_27` excludes UK reporter rows from Eurostat at all times
(pre-Brexit GB rows in 2017–2020 are dropped) so the EU-27 series
is consistent through the Brexit transition. UK-CN trade is then
captured separately under the `uk` scope from HMRC.

## 3. Caveats reference

Caveat codes split two ways. *Family-universal* codes fire on every
finding of a given analyser family — they are not attached to
individual findings; they are documented once in the brief's
Methodology footer, sourced from
`anomalies.UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY`. *Per-finding-variable*
codes ride on each finding's `caveat_codes` array and surface inline.
Canonical text for each code lives in the `caveats` schema table.

### Family-universal (rendered once in Methodology footer)

These fire on every active finding within the relevant subkind family.
They reflect inherent methodology, not anything unusual about a
specific finding.

| Code | Applies to | What it means |
|---|---|---|
| `cif_fob` | mirror_gap, mirror_gap_zscore, hs_group_yoy*, hs_group_trajectory* | CIF (imports) vs FOB (exports) baseline gap |
| `classification_drift` | hs_group_yoy*, hs_group_trajectory* | CHS8 vs CN8 divergence at HS-8 |
| `cn8_revision` | hs_group_yoy*, hs_group_trajectory* | 24-month window always spans Eurostat's annual CN8 revision |
| `currency_timing` | mirror_gap*, hs_group_yoy*, hs_group_trajectory* | FX rate sensitive to which day's used |
| `eurostat_stat_procedure_mix` | mirror_gap*, hs_group_yoy*, hs_group_trajectory* | Sum across tariff regimes hides the mix |
| `multi_partner_sum` | all Eurostat-side | EU side sums across CN+HK+MO partners |
| `general_vs_special_trade` | mirror_gap* | Different definitions of "trade" |
| `transshipment` | mirror_gap* | Generic transshipment caveat (not the per-hub one below) |
| `aggregate_composition_drift` | mirror_gap_zscore | Z-score baseline's underlying composition may shift |
| `llm_drafted` | narrative_hs_group | Editorial framing produced by LLM (with verification) |

### Per-finding-variable (rendered inline; signal something specific)

| Code | Applies to | What it means |
|---|---|---|
| `partial_window` | hs_group_yoy*, gacc_aggregate_yoy | 1 missing month in either current or prior 12mo window |
| `low_base_effect` | hs_group_yoy*, hs_group_trajectory* | Smaller of current/prior 12mo EUR is below €50M threshold; percentage rests on small base |
| `low_baseline_n` | mirror_gap_zscore | Z-score baseline has fewer than 6 prior periods; stdev estimate is noisy |
| `low_kg_coverage` | hs_group_yoy* | Less than 80% of value_eur is backed by an actual quantity_kg measurement; unit-price decomposition suppressed |
| `transshipment_hub` | mirror_gap | Partner is in `transshipment_hubs` table (NL, BE, HK, SG, AE, MX) |
| `aggregate_composition` | mirror_gap | Comparison is aggregate-to-aggregate (e.g. EU bloc); member definitions may differ across sources |
| `cross_source_sum` | hs_group_yoy_combined* | Combined-scope finding sums Eurostat (EUR-native) + HMRC (GBP→EUR via period FX) |
| `first_print` | comparative_facts (GACC lines) | Compared on GACC's first-release figures; its later revisions are not applied |
| `first_stored` | comparative_facts (UK lines; EU-27 lines when withheld) | Compared on months as first stored; the source has revised since |
| `eurostat_current_series` | comparative_facts (EU-27 lines) | Computed on Eurostat's current series as published on the date named; the latest month is a first figure set against revised ones |
| `comparisons_withheld` | comparative_facts (EU-27 lines) | Only the month's own figure is given; the earlier months are not on the same footing |
| `gacc_eu_series_starts_2020_03` | comparative_facts (GACC EU lines) | GACC's EU figures include the UK until January 2020, so the series starts in March 2020 |
| `uk_single_month_lumpy` | comparative_facts (UK lines) | A single UK month can be moved by one shipment of gold, aircraft or machinery |

### CIF/FOB baselines: per-country detail

`cif_fob_baselines` ships 28 per-(EU member state + UK) values from
the OECD ITIC dataset (2022, all commodities, China as origin), plus
one global default (7.5%, UNCTAD/WTO derived) for any partner
without a specific row. Range across EU-27+GB: 3.15% (SK) to 7.79%
(BG); unweighted mean 6.65%. Northwest-European core (DE, NL, FR,
IT, BE) clusters around 6.5–7.2%.

To refresh in a future year, the OECD ITIC SDMX endpoint at
`sdmx.oecd.org/sti-public/rest/data/OECD.SDD.TPS,DSD_ITIC@DF_ITIC,1.1/`
supports the same query shape. See
[`dev_notes/2026-05-10-cif-fob-baselines.md`](../dev_notes/2026-05-10-cif-fob-baselines.md)
for the reproducibility notes.

## 4. Trajectory shape vocabulary

The hs_group_trajectory analyser classifies each 24-month YoY series
into one of 12 shapes. Editorial framing matters: some shapes are
narrative-rich (a comeback, a peak-and-fall); others are flat or
volatile.

| Shape | Editorial label | What it looks like |
|---|---|---|
| `rising` | Rising | Sustained positive YoY |
| `rising_accelerating` | Rising, accelerating | Positive YoY with a positive slope (gaining speed) |
| `rising_decelerating` | Rising, decelerating | Positive YoY but slope flattening |
| `falling` | Falling | Sustained negative YoY |
| `falling_accelerating` | Falling, accelerating | Negative YoY getting more negative |
| `falling_decelerating` | Falling, decelerating | Negative YoY but slope flattening |
| `inverse_u_peak` | Peak-and-fall (was rising, now falling) | Classic policy-bite shape |
| `u_recovery` | Trough-and-recovery (was falling, now rising) | Post-crisis bounce |
| `dip_recovery` | Dip-and-recovery (was rising, dipped, now rising again) | Brief disruption then resumption |
| `failed_recovery` | Failed recovery (was falling, briefly rose, now falling again) | Dead-cat bounce |
| `flat` | Flat / stable | No meaningful directional movement |
| `volatile` | Volatile (multiple direction changes) | Multiple inflections; story is the noise itself |

Seasonality is handled as a feature, not a shape: any series with
strong lag-12 autocorrelation gets `has_strong_seasonal_signal=true`
and a 📅 annotation in the body, regardless of the shape that gets
classified.

## 5. The hypothesis catalog

The LLM lead-scaffold layer (Phase 6.4) does NOT draft prose. It
picks 2-3 hypothesis ids from a curated catalog
([`hypothesis_catalog.py`](../hypothesis_catalog.py)) and writes a
one-line rationale per pick. Corroboration steps come
deterministically from the catalog (the LLM doesn't invent them).

Twelve hypotheses currently in the catalog, each with a description
(visible to the LLM in the prompt) and a list of corroboration
steps (attached to the lead post-pick):

`tariff_preloading`, `capacity_expansion_china`, `eu_demand_pull`,
`transshipment_reroute`, `russia_substitution`, `currency_effect`,
`friend_shoring_decline`, `trade_defence_outcome`,
`cn8_reclassification`, `base_effect`, `energy_transition`,
`post_pandemic_normalisation`.

To add a hypothesis: append to `CAUSAL_HYPOTHESES` with a unique
snake_case id, a label, a description, and a list of corroboration
steps. The next LLM run can pick it. Removing entries is similarly
trivial — the LLM's vocabulary is exactly the catalog.

## 6. Numeric verification rules

Before a `narrative_hs_group` finding is persisted, every number
in the LLM's output (anomaly_summary OR any rationale) must
round-trip to a fact within tolerance. Tolerances:

| Kind | Tolerance | Example |
|---|---|---|
| Percentage | ±0.5 pp absolute | fact +34.2% accepts "34%" or "34.2%" but not "35%" |
| Currency | ±5% relative | fact €26.9B accepts "€27B" |
| Count | ±0.5 absolute | exact integer match |

Sign inference: percentages get their sign from the prose's
movement verbs ("a 36.8% drop" parses as -36.8%) so a stock-vs-flow
hallucination ("rose 36%" when fact is -36%) gets caught.
Currencies are stocks and don't sign-flip.

Pre-extraction strips: calendar years (`19xx`, `20xx`), time
periods ("12 months", "24-month"), and HS-code references
("HS 2941", "HS 850760") — these are editorial scaffolding, not
facts to verify.

Rejection: if any number doesn't round-trip OR any picked hypothesis
id isn't in the catalog, the entire lead is rejected. Tally goes to
`skipped_unverified`. Editorial cost: silence on that group.
Editorial benefit: never confidently wrong.

## 7. Known fragility

Three known sensitivities, with pointers to the artefact reports
that quantify each:

### Threshold sensitivity (Phase 6.3)

See [`dev_notes/2026-05-10-sensitivity-sweep.md`](../dev_notes/2026-05-10-sensitivity-sweep.md)
for the full numbers.

- `low_base_threshold_eur` (default €50M) is **highly sensitive**:
  ~7,100 findings (49% of all hs_group_yoy*) flip classification
  across the €5M–€500M sweep range. The single largest methodology
  choice driving editorial framing.
- `kg_coverage_threshold` (default 0.80) is **insensitive** in
  production: 84% of findings sit at 0.90–1.00 coverage; only 7
  findings near the threshold.
- `z_threshold` (default 1.5) is **moderately sensitive**: 18 of 74
  mirror_gap_zscore findings sit within ±0.3 of the default. NL
  Rotterdam-transshipment z-scores cluster in the marginal band.

### YoY rolling-window stability (Phase 6.6)

See [`dev_notes/2026-05-10-out-of-sample-backtest.md`](../dev_notes/2026-05-10-out-of-sample-backtest.md).

Comparing each `hs_group_yoy*` finding at the latest period T
against the same (group, subkind) at T-6: 31% of YoY signals
sign-flip across 6 months; 43% shift by ≥5pp same-sign; only 26%
are persistent. Per-group predictability ranges 100% (broad chapter
groups like Electrical 84-85) to 0% (Telecoms / Pharma niche
groups, Industrial fasteners, EV+hybrid passenger cars,
Motor-vehicle parts, Semicon mfg eqpt).

### EU-27 absolute-total reconciliation

See history.md (resolved 2026-05-10).

If summing `eurostat_raw_rows.value_eur` directly, MUST filter
`product_nc != '000TOTAL'` — otherwise you double-count by ~2x.
HS-pattern LIKE filters in the analysers exclude `'000TOTAL'`
naturally. Tests in `tests/test_eurostat_scale_reconciliation.py`
guard against regression.

### Revised figures and first figures (measured 2026-12-16)

See [`dev_notes/2026-12-16-comparative-facts-and-published-figures.md`](../dev_notes/2026-12-16-comparative-facts-and-published-figures.md),
"Eurostat's revisions", for the month-by-month tables and sources.

Two separate problems, both about EU-27 imports from China.

1. **Stored months go stale.** A year-on-year rate from two stored
   months compared a fresh month with one Eurostat had since raised.
   For October 2026 the stored months gave imports up 19.2%;
   Eurostat's release of 16 December 2026 printed 14.8%. The headline
   lines no longer use stored months for comparisons. The 12-month
   cards, product groups and tables still do: the page published on
   16 December 2026 gives 12-month imports from China as €608.96bn
   where Eurostat's current series gives €627.6bn. Whether product
   groups have drifted in the same way has not been measured.
2. **A first figure is set against revised ones.** Computing on
   Eurostat's current series reproduces Eurostat's release, and
   inherits what the release does. Eurostat's release of 13 February
   2026 gave December 2025 imports from China as €45.2bn, up 10.2%;
   its series as published on 16 December 2026 gives €47.4bn, up
   13.8%. For each month from January to July 2026, a first figure
   set against the revised year-earlier month gives a rate 3 to 6
   points below the rate the revised series gives (1.6 points below
   for August 2026 and 0.7 for September 2026, months Eurostat had
   revised less by 16 December 2026). The Full briefing says this under its five lines,
   with the measured size of the revisions to the twelve months
   before. It does not predict the revision to the latest month.

The same is true in principle of GACC and HMRC first figures. For
GACC the printed and computed rates differed by a tenth of a point in
the one month checked (China's exports in dollars for November 2026:
30.2% printed, 30.1% computed from the stored first releases). For
HMRC it has not been measured.

## 8. Transparency annotations in the findings document and spreadsheet

The Phase 6.3 sensitivity sweep and Phase 6.6 backtest produced
editorial signal that's surfaced *in the findings document and
spreadsheet themselves*, not just in dev_notes reports. Three
annotations to look for when scanning:

- **Per-group YoY-predictability badge** (🟢 / 🟡 / 🔴) next to
  each HS group heading in the findings document, and as a
  `predictability_badge` + `predictability_pct` column in the
  spreadsheet. 🟢 = ≥67% of recent (scope, flow) permutations
  stayed on-direction with shift <5pp at T-6 vs T (quote with
  confidence); 🟡 = noisy; 🔴 = volatile (lean on the trajectory
  shape, not the headline percentage). Empty if no T-6 history
  exists yet (fresh DB).
- **Threshold-fragility flag** (⚖️ Near low-base threshold in the
  Markdown, `near_low_base_threshold = TRUE` in the spreadsheet)
  for findings whose smaller-of-(curr, prior) sits within 1.5×
  the low_base threshold (above OR below). A finding at €48M
  (low_base) and one at €52M (not low_base) are equally fragile
  to a small threshold move; this annotation surfaces that without
  making editorial claims about which way the classification
  "should" go.
- **Per-finding CIF/FOB baseline display** in the mirror-gap
  section (Markdown: a "**CIF/FOB baseline**: 6.55% (per-partner);
  excess over baseline = +52.8 pp" line; spreadsheet:
  `cif_fob_baseline_pct`, `cif_fob_baseline_scope`,
  `excess_over_baseline_pp` columns). Surfaces the per-country
  OECD ITIC baseline plus the excess-over-baseline split, so a
  journalist can see what the structural CIF/FOB component is and
  what the residual editorial signal is.

The spreadsheet additionally exposes a `predictability_index` tab
listing every group's badge + persistence-rate, so a data
journalist can sort/filter on robustness directly.

## 9. What to quote vs hedge vs not quote

A practical rubric. Since 2026-06-11 the brief applies this rubric
*at render time*: every Tier 3 mover block opens with a plain-English
**Quotability** verdict composed from the same rules below (low base →
🔴 stability → threshold fragility → badge-graded go-ahead), and the
front page's sentences carry the hedge inline. The rubric here remains
the reference definition the renderer implements.

### Quote with confidence
- A YoY finding for a group with a 🟢 predictability badge and
  meaningful base (>€100M).
- A trajectory shape that's `inverse_u_peak`, `u_recovery`, or
  `dip_recovery` — these are narrative-rich and reflect real
  inflections.
- A mirror_gap_zscore finding with |z| ≥ 2.5.
- An LLM-scaffolded lead's anomaly summary (it's been numerically
  verified).
- A level or rate GACC printed, in the currency it printed it, from a
  card or line that labels it as printed.
- A "highest since" or "Nth month running" from a comparative-facts
  line, **with its window and currency** as the line gives them.

### Quote with hedging
- Any group with a 🟡 (noisy) predictability badge — quote the
  trajectory shape rather than the headline %.
- Any finding carrying `low_base_effect`, `low_baseline_n`,
  `low_kg_coverage`, or `partial_window`. Mention the caveat in
  the copy.
- Any finding flagged ⚖️ near low-base threshold (or
  `near_low_base_threshold = TRUE` in the spreadsheet) — the
  classification is fragile to small methodology choices.
- Any mirror_gap finding for a transshipment-hub partner — the
  gap mostly reflects routing, not direct trade.
- A YoY % from a niche group with low Phase 6.6 predictability —
  rely on the trajectory shape rather than the headline percentage.
- A `_combined` (EU-27 + UK) figure — it sums two methodologically
  distinct sources.
- An EU-27 rate for the latest month. It is Eurostat's first figure
  set against revised months. For imports from China, the rate for
  December 2025 stands 3.6 points higher in Eurostat's series of 16
  December 2026 than in its release, and rates built the same way
  for January to July 2026 stand 3 to 6 points higher (§7). Say
  "according to Eurostat's first estimate".
- A record "by a narrow margin". Give both figures.
- A high, low or broken run on a UK line. Check the commodity detail
  first: one shipment can move a UK month.
- A euro figure on the GACC page. It is our conversion of GACC's
  figure, and the page states the conversion path.

### Don't quote without further investigation
- Any group with a 🔴 (volatile) predictability badge —
  the headline percentage hasn't held over 6 months; rely on the
  trajectory shape or skip the group.
- A YoY % over 100% on a low-base group — almost always a base-effect
  artefact, not a real surge.
- An LLM-scaffolded hypothesis as the cause — the catalog is
  scaffolding for investigation, not a verdict. Use the
  corroboration steps.
- An absolute EU-27 total without filtering `'000TOTAL'` from the
  source query — see §7.
- "A record" without its window. The data held starts in January
  2019 (March 2020 for GACC's EU series).
- A threshold from the release preview as an expectation. It is the
  level at which something would become true, not a forecast.
- A year-on-year rate you computed yourself from two stored Eurostat
  months of different ages — see §7.

When in doubt, click through the trace token (`finding/12345`) to
the underlying detail. Every claim has a citation chain back to the
raw rows; quote only the parts that hold up under that walk.

## 10. Known editorial-output limitations

§7 covered known fragility in the underlying methodology. This
section covers known limitations in the *reading layer* — places
where the findings document or spreadsheet may say something the
journalist needs to discount. Each is a real, observed effect from
the 2026-05-12 first-export audit; each has a known mitigation
path (some shipped, some not yet).

### Trajectory shape "volatile" over-fires

Roughly two-thirds of `hs_group_trajectory*` findings classify as
`volatile (multiple direction changes)`. This is partly correct
— the Phase 6.6 backtest established that HS-group YoY series are
noisy at 6-month horizons (31% sign flips, 43% magnitude shifts).
The classifier is doing its job, but `volatile` carries no
narrative shape a journalist can lean on; the methodology
rubric's "Quote with confidence: inverse_u_peak / u_recovery /
dip_recovery" applies to a smaller fraction of the brief than the
structure implies.

**Rendering fix (Tier 2 only)**: the inline `Trajectory: …`
annotation on each per-group state-of-play row is suppressed when
the underlying shape is `volatile`. Absence of the annotation
means the analyser tried to classify and got no useful narrative
shape — the journalist's cue to rely on the headline %, the
predictability badge, and the absolute figures rather than a
trajectory story. Non-volatile shapes (rising / falling /
peak-and-fall / u-recovery / etc.) still render inline.

The Tier 3 `Trajectory shapes` section in `02_Findings.md` still
shows a `Volatile` bucket counting the suppressed entries, and
the spreadsheet's `trajectories` tab keeps every row regardless
of shape (the journalist's audit use case wants the full picture
even when the editorial-display heuristic suppresses it). The
`--smooth-window N` CLI knob remains available for journalists
who want to re-run with heavier smoothing; production default
is 3 months.

### LLM-lead hypothesis catalog can skew toward universal caveats

Before the 2026-05-12 prompt fix, the LLM picked
`cn8_reclassification` for 33 of 99 hypothesis slots — primarily
because the universal `cn8_revision` caveat sat in the typed-facts
block and the LLM treated it as a per-finding signal. The fix
filters universal caveats out of the prompt and updates the rule
about caveat-driven picks; the picks-by-id distribution should
rebalance on the next `--analyse llm-framing` pass. Watch for
recurrence: if any single hypothesis ID exceeds ~25% of total
picks in future leads, suspect a prompt-side bias rather than a
real story.

### Predictability badges depend on having enough (scope, flow) permutations

The 🟢 / 🟡 / 🔴 badge is computed across up to 6 (scope, flow)
permutations per HS group at T vs T-6. Groups with fewer than 3
permutations carrying T-6 history don't get a badge displayed
(`PREDICTABILITY_MIN_PAIRS = 3`) — the signal is too sparse to
support an editorial confidence cue. A group that was added very
recently with limited CN8 history (e.g. MPPT inverters CN8
85044084 which only became reportable separately from 2026-01)
will show no badge until enough permutations accumulate
T-6 pairs.

### Tier 1 method-bump suppression

After a method-version bump (e.g. Phase 6.11 v10 → v11), the
analyser produces a supersede pair for every active finding. The
diff section detects when ≥95% of these pairs are value-identical
(YoY moved by less than 0.01pp) AND no material shifts surfaced;
in that case Tier 1 renders a one-line "this cycle is a
method-version bump, not editorial movement" notice instead of a
long count of new findings. If you see that notice, the brief is
working as designed — the methodology rippled, the world didn't
move.

### Single-month YoY on lumpy categories

The Phase 6.10 single-month YoY view (rendered in Tier 2 as
"Latest month: ±X%") is exact on the data but misleading on
categories with low monthly cadence — Civil aircraft (HS 8802),
Wind generating sets, etc., where one shipment dominates a month.
A 12mo rolling figure of +57% paired with a "Latest month: -99%"
is the typical shape. Use the 12mo figure as the editorial
anchor; treat single-month as a "what's the very latest direction"
hint, not a quotable percentage. Since 2026-06-11 the brief
enforces the extreme end of this at render time: any single-month
figure beyond ±300% renders with an inline "extreme swing — not
quotable" warning (the number still shows; it is annotated, never
hidden).

### "Combined" scope is methodologically imperfect

The `_combined` (EU-27 + UK) view sums Eurostat-side EUR-native
totals with HMRC-side GBP→EUR-converted totals. The two sources
have different threshold rules, suppression policies, and
revision cycles. The `cross_source_sum` caveat fires on every
combined finding. Use this scope for headline framing only ("the
EU+UK envelope"); cite per-scope figures (`eu_27` or `uk`) when
the precision matters.
