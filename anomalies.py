"""Deterministic anomaly detection over observations.

The LLM never touches raw numbers. This module computes the actual stats and
writes findings rows; the LLM layer narrates them.

v1 anomaly types:
- mirror_gap: GACC's reported export to a partner vs Eurostat's reported import
  from China by that partner, in EUR. Computed at country-pair total level
  (GACC section 4 export totals × FX → EUR, vs Eurostat sum across all HS
  codes). Each finding cites the country-alias row used, the fx_rates row used,
  and the underlying observation_ids, plus a list of caveat codes journalists
  should weigh.

Future types (not yet implemented):
- yoy: same-month year-on-year change; z-score against history
- mom: month-on-month
- mix_substitution: shift in HS-code distribution within a category
- rank_shift: changes in partner-share rankings
"""

import calendar
import logging
import math
import os
import re
import statistics
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from typing import Any

import psycopg2
import psycopg2.extras

import findings_io
import lookups

log = logging.getLogger(__name__)

ANALYSIS_SOURCE_URL = "analysis://mirror_trade/v1"


def _tally(counts: dict, action: findings_io.EmitAction) -> None:
    """Bump granular action counter + the `emitted` total.

    `emitted` is the sum of inserted_new + confirmed_existing + superseded.
    Useful as a one-number summary; the breakdown matters when the analyser
    is re-run (most actions will be confirmed_existing in steady-state)."""
    counts[action] = counts.get(action, 0) + 1
    counts["emitted"] = counts.get("emitted", 0) + 1

TREND_ANALYSIS_SOURCE_URL = "analysis://mirror_gap_trends/v1"
HS_GROUP_TREND_SOURCE_URL = "analysis://hs_group_trends/v1"
HS_GROUP_TRAJECTORY_SOURCE_URL = "analysis://hs_group_trajectory/v1"

# Universal caveats per finding-family. These are caveats that apply to EVERY
# finding of the given subkind family — they're methodological properties of
# the analyser, not facts about individual findings. They're rendered once in
# the briefing pack's methodology footer and are NOT attached to per-finding
# `caveat_codes` arrays. The per-finding array carries only caveats that vary
# between findings of the same family (low_base_effect, partial_window,
# transshipment_hub, low_baseline_n, low_kg_coverage, cross_source_sum,
# aggregate_composition).
#
# Subkind suffixes (_export, _uk, _combined) inherit the family's universal
# set; see UNIVERSAL_CAVEATS_FOR_SUBKIND below.
#
# The briefing pack imports this dict to render the universal-caveats section
# and to know which codes to exclude from per-finding caveat lines. If you add
# a caveat to an analyser, decide first: does it fire on every finding of that
# family? Add it here. Does it fire conditionally? Append it to the per-finding
# `caveat_codes` instead.
UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY: dict[str, list[str]] = {
    "mirror_gap": [
        "cif_fob", "currency_timing", "general_vs_special_trade",
        "transshipment", "eurostat_stat_procedure_mix", "multi_partner_sum",
    ],
    "mirror_gap_zscore": [
        "cif_fob", "currency_timing", "general_vs_special_trade",
        "transshipment", "eurostat_stat_procedure_mix", "multi_partner_sum",
        "aggregate_composition_drift",
    ],
    "hs_group_yoy": [
        "cif_fob", "currency_timing", "classification_drift",
        "eurostat_stat_procedure_mix", "multi_partner_sum", "cn8_revision",
    ],
    "hs_group_trajectory": [
        "cif_fob", "currency_timing", "classification_drift",
        "eurostat_stat_procedure_mix", "multi_partner_sum", "cn8_revision",
    ],
    "narrative_hs_group": ["llm_drafted"],
    "partner_share": [
        # Same Eurostat-source universal caveats as the hs_group families.
        "cif_fob", "currency_timing", "classification_drift",
        "eurostat_stat_procedure_mix", "multi_partner_sum", "cn8_revision",
        # New, specific to the share metric: the all-partner denominator
        # mixes 246 reporting partners whose mapping from world commodity
        # flows into Eurostat's CN8 nomenclature varies year-to-year.
        # Editorially the caveat hedges the absolute share figure while
        # leaving the *direction* of qty-vs-value pressure intact.
        "extra_eu_definitional_drift",
    ],
}


def universal_caveats_for_subkind(subkind: str) -> list[str]:
    """Map a concrete subkind (possibly with _export/_uk/_combined suffixes)
    to the universal-caveat list of its family. Returns [] for subkinds with
    no defined family (e.g. gacc_aggregate_yoy, which is GACC-only and shares
    no caveats with the Eurostat/HMRC families)."""
    # Strip flow suffix first, then scope suffix.
    base = subkind
    if base.endswith("_export"):
        base = base[: -len("_export")]
    for scope_suffix in ("_combined", "_uk"):
        if base.endswith(scope_suffix):
            base = base[: -len(scope_suffix)]
            break
    return UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY.get(base, [])

# Phase 2.2: CIF/FOB baseline now lives in the `cif_fob_baselines` table
# (lookups.lookup_cif_fob_baseline). This constant is kept as a
# last-resort fallback only — used if the table is somehow empty (e.g. a
# fresh DB before seed data has been applied). In normal operation the
# lookup returns either a per-partner row or the global default seeded
# from this same value.
CIF_FOB_BASELINE_PCT_FALLBACK = 0.075

# A 12-month total below this threshold is "low base": a percentage change on
# such a small denominator can look dramatic but doesn't carry the editorial
# weight of a comparable percentage on a larger base. €50M is a defensible
# floor for an EU-wide HS-group total; below it the absolute change might be
# under €10M which is niche-story territory, not "China shock" headline.
# Configurable per-call via the analyser's threshold parameter.
LOW_BASE_THRESHOLD_EUR = 50_000_000

# When the trajectory analyser sees this fraction or more of the windows
# tagged as low-base, the trajectory finding itself flags low_base_effect.
TRAJECTORY_LOW_BASE_FRACTION = 0.5

# Interim per-reporter floor (2026-07-01 fresh review, F2). The €50M group
# gate says nothing about a single reporter's slice inside a passing group:
# a member state going €150k → €9M renders "+5,900%" beneath a green
# group-level verdict. A reporter slice whose prior-window base is below
# this floor gets its YoY % suppressed at render time — the € figures still
# show (a material move off a tiny base is information; the naked % is what
# misleads). Render-time gate like the Quotability rubric: no method bump,
# no supersede churn, and it applies retroactively to stored findings.
# Proper calibration belongs to iteration 4, alongside LOW_BASE_THRESHOLD_EUR.
REPORTER_LOW_BASE_THRESHOLD_EUR = 5_000_000


def reporter_yoy_is_low_base(prior_eur: float | None) -> bool:
    """True when a per-reporter YoY % rests on a prior-window base too small
    to quote (missing, zero, or below REPORTER_LOW_BASE_THRESHOLD_EUR).
    Shared by every surface that renders per_reporter_breakdown percentages,
    so the rule is stated once."""
    if prior_eur is None:
        return True
    return abs(float(prior_eur)) < REPORTER_LOW_BASE_THRESHOLD_EUR

# --- CN8 "biggest mover" analyser (Option A; roadmap "Biggest mover KPI") ---
# Single-product (CN8) movers within the watched HS prefixes — finer than the
# ~46 displayed groups, to surface a product the group aggregation masks. The
# data look (3,045 codes; the naive leader was +2,515,745% on €0.55M) showed the
# gates below are load-bearing, not cosmetic.
CN8_MOVER_SOURCE_URL = "analysis://cn8_biggest_mover/v1"
# Both the current AND prior 12mo window must clear this (a current-only floor
# still let +39,926% on €40M-from-€0.1M through). Lower than the €50M group
# floor because a single CN8 is finer-grained.
CN8_MOVER_MIN_WINDOW_EUR = 25_000_000
CN8_MOVER_MIN_YOY_ABS = 0.25            # |12mo YoY| at the anchor
CN8_MOVER_MIN_MONTHS_PER_WINDOW = 10    # of 12 in each of current/prior (continuity)
# Persistence (Luke, 2026-06-24): the move must hold same-direction across the
# last N rolling anchors, each genuinely elevated — smooths brief anomalies.
CN8_MOVER_PERSIST_ANCHORS = 3
CN8_MOVER_PERSIST_MIN_ABS = 0.10
# Leave-one-out: the move must survive dropping the single largest month from
# the window that would most flatter it (current for a rise, prior for a fall) —
# i.e. no one shipment is the whole story.
CN8_MOVER_LOO_MIN_ABS = 0.15

# Eurostat partners for "Chinese trade" — CN plus the two Special
# Administrative Regions. Editorially, China-via-Hong-Kong is still Chinese
# trade for Lisa O'Carroll's "China shock" framing; Eurostat reports it under
# partner=HK because HK is a separate trade jurisdiction, but a journalist
# investigating Chinese trade volumes wants HK and MO summed in. All
# analysers that sum on the China side use this list. The previous
# `--eurostat-partners` CLI knob has been removed: in practice we always want
# the CN+HK+MO envelope, and the rare validation against a CN-only Soapbox /
# Merics figure is a one-off comparator, not a production analyser config.
# If you need a CN-only spot check, query observations / eurostat_raw_rows
# directly rather than re-running the analyser with a narrowed partner set.
# The `multi_partner_sum` caveat is now universal for the affected families
# (see UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY above) — it no longer needs to be
# attached per-finding.
EUROSTAT_PARTNERS: tuple[str, ...] = ("CN", "HK", "MO")

# EU-27 means EU-27 at all times. Our eurostat_raw_rows table contains
# UK-reporter (GB) rows for 2017–Q1 2020 because the UK was an EU-28 reporter
# until Brexit; without filtering, hs-group analyses for those years silently
# answer "EU-28 incl. UK" while later years answer "EU-27 excl. UK", which
# breaks any cross-Brexit comparison. The hs-group helpers exclude GB so
# their "EU" sums are EU-27 across the whole range. The GB rows stay in the
# DB (audit + future "uk" scope cross-checks) — only the analyser queries
# filter them out. mirror-trade is unaffected: its single-country and EU-bloc
# (member-list) queries already scope the reporter set explicitly.
EU27_EXCLUDE_REPORTERS: tuple[str, ...] = ("GB",)

# Eurostat bulk-file aggregate row code. Eurostat ships, per
# (reporter, period, partner, flow, stat_procedure), a `product_nc='000TOTAL'`
# row that sums the per-CN8-detail rows for the same slice. Naïve
# `SUM(value_eur) FROM eurostat_raw_rows` would add detail + total = ~2x.
# All analyser queries below apply HS-pattern LIKE filters (e.g. '8507%')
# that don't match '000TOTAL' so they're unaffected, but ANY ad-hoc
# direct sum (sanity checks, validation scripts) MUST exclude it. See
# `dev_notes/history.md` ("Eurostat aggregate-scale 2x mystery —
# RESOLVED") for the full investigation.
EUROSTAT_AGGREGATE_PRODUCT_NC: str = "000TOTAL"

# Comparison scope: which reporter side(s) to sum on the China-trade
# comparison. Phase 6.1 introduced the UK as a separate ingestable
# source (HMRC OTS via OData) so analysers can answer three editorially
# distinct questions:
# - eu_27: how is EU-27 (excluding UK) trade with China moving?
# - uk: how is UK-only trade with China moving? (HMRC-side, post-Brexit
#   the only canonical UK trade source; pre-Brexit also includes UK
#   transactions reported under reporter=GB in Eurostat — Phase 6.1d
#   prefers HMRC for both periods for a consistent UK series.)
# - eu_27_plus_uk: combined view; carries a `cross_source_sum` caveat
#   because the sources have different threshold rules, suppression
#   policies, and revision cycles, so direct addition is methodologically
#   imperfect (close enough editorially when the caveat is surfaced).
COMPARISON_SCOPE_DEFAULT: str = "eu_27"
VALID_COMPARISON_SCOPES: tuple[str, ...] = ("eu_27", "uk", "eu_27_plus_uk")
COMPARISON_SCOPE_SUBKIND_SUFFIX: dict[str, str] = {
    "eu_27": "",          # backward compat: EU-27 default keeps existing subkind
    "uk": "_uk",
    "eu_27_plus_uk": "_combined",
}
COMPARISON_SCOPE_SOURCES: dict[str, tuple[str, ...]] = {
    "eu_27": ("eurostat",),
    "uk": ("hmrc",),
    "eu_27_plus_uk": ("eurostat", "hmrc"),
}


def _hs_pattern_or_clause(patterns: list[str]) -> tuple[str, list[str]]:
    """Build `(product_nc LIKE %s OR product_nc LIKE %s ...)` for a pattern list.

    Why not `product_nc LIKE ANY(%s)`: PostgreSQL doesn't push down
    multi-pattern LIKE ANY through the text_pattern_ops btree index;
    instead it falls back to a Parallel Seq Scan over the full table
    (~800ms per call vs ~3ms with the index). Rewriting the predicate
    as separate ORed LIKEs lets the planner build a Bitmap OR of index
    scans, which is what the idx_eu_raw_analyser index was designed for.

    Returns (sql_fragment, params_for_query) — params get spliced into
    the call site's parameter tuple in order. An empty pattern list
    returns FALSE so the caller's surrounding query degenerates to no
    rows rather than a SQL error."""
    if not patterns:
        return ("FALSE", [])
    likes = " OR ".join(["product_nc LIKE %s"] * len(patterns))
    # product_nc <> '000TOTAL' guard: hs_patterns are journalist-editable and
    # matched with LIKE, so a regex-valid but over-broad pattern ('00%', '000%')
    # would otherwise sweep the Eurostat all-goods 000TOTAL aggregate rows
    # (~40k of them in eurostat_raw_rows) into a group total and 2x-inflate it
    # under a clean "success". No CN8 detail code equals '000TOTAL' and HMRC
    # ships no such row, so this is a no-op for every legitimate pattern and on
    # the HMRC branch. Stated once here so all six hs-group callers inherit it.
    # (The schema CHECK on hs_groups.hs_patterns blocks structurally-malformed
    # entries, but '00%'/'000%' are regex-valid, so this query-level backstop is
    # load-bearing, not just defence-in-depth.) See finding A3 of
    # dev_notes/2026-06-25-adversarial-correctness-review.md.
    fragment = f"(product_nc <> '000TOTAL' AND ({likes}))"
    return (fragment, list(patterns))


def _conn():
    return psycopg2.connect(os.environ["DATABASE_URL"])


@dataclass
class _MirrorGapResult:
    period: date
    gacc_partner_label: str
    iso2: str                      # ISO-2 for single-country, 'BLOC:{kind}' for aggregates
    gacc_obs_id: int
    gacc_value_raw: float          # in unit-currency (e.g. CNY 100 Million)
    gacc_value_currency: str
    gacc_unit_scale: float         # multiplier to get raw currency (e.g. 1e8 for "CNY 100 Million")
    gacc_value_eur: float
    eurostat_total_eur: float
    eurostat_obs_ids: list[int]
    eurostat_n_aggregate_rows: int
    fx_rate_id: int
    fx_rate: float
    fx_rate_date: date
    alias_id: int
    gap_eur: float                 # eurostat - gacc_eur (positive = EU reports more)
    gap_pct: float                 # gap_eur / max(both)
    excess_over_cif_fob_baseline_pct: float | None   # None when gap ≤ 0 (CIF/FOB N/A)
    cif_fob_baseline: lookups.CifFobBaseline | None
    transshipment_hub: lookups.TransshipmentHub | None
    partner_note: lookups.PartnerNote | None   # context for a non-hub partner (e.g. IT); no caveat
    eurostat_partners: list[str]   # partners summed on the EU import side (always EUROSTAT_PARTNERS = CN+HK+MO)
    # Aggregate-specific (None for single-country comparisons)
    aggregate_kind: str | None = None
    aggregate_members: list[str] | None = None
    aggregate_sources: list[str] | None = None


# Whitespace between the ISO-4217 currency code and the multiplier number is
# optional: GACC uses both "CNY 100 Million" and "USD1 Million" (no space)
# in production release pages. Without the `\s*` (vs `\s+`), every USD-side
# release silently failed the unit parse — half the GACC dataset.
_UNIT_RE = re.compile(r"^([A-Z]{3})(?:\s*(\d+(?:[.,]\d+)?))?(?:\s+(Thousand|Million|Billion))?\s*$")


def parse_unit_scale(unit: str | None) -> tuple[float | None, str | None]:
    """Parse a release.unit string like 'CNY 100 Million' into (multiplier, currency).

    Two distinct "no useful info" return shapes, on purpose:
    - `(1.0, None)` — the unit field is *missing* (None or empty). The
      caller can safely treat the value as a raw, un-scaled amount.
    - `(None, None)` — a unit string was provided but did not match any
      recognised form. The caller MUST treat this as a skip and emit an
      ERROR. Silently applying multiplier 1.0 here would produce a
      converted value off by potentially orders of magnitude (e.g. a
      release stating "USD 10,000" would be read as 1× when the real
      scale was 10⁴), which is a bug-class error rather than a hedge.
    Phase 1.2 of dev_notes/history.md.
    """
    if not unit:
        return 1.0, None
    m = _UNIT_RE.match(unit.strip())
    if not m:
        log.error(
            "Unrecognised unit string %r — skipping row. Silently applying "
            "multiplier 1.0 here would risk an order-of-magnitude error in "
            "the converted EUR value, so we refuse rather than guess. "
            "Either extend _UNIT_RE to handle this form or correct the "
            "release's unit field.",
            unit,
        )
        return None, None
    currency, magnitude_str, scale_word = m.groups()
    multiplier = 1.0
    if magnitude_str:
        multiplier *= float(magnitude_str.replace(",", ""))
    if scale_word == "Thousand":
        multiplier *= 1_000
    elif scale_word == "Million":
        multiplier *= 1_000_000
    elif scale_word == "Billion":
        multiplier *= 1_000_000_000
    return multiplier, currency


def detect_mirror_trade_gaps(
    period: date | None = None,
) -> dict[str, int]:
    """Compare GACC China-export-to-X to Eurostat X-import-from-China for each
    overlapping (period, partner) pair. Each comparison emits a findings row of
    kind='anomaly', subkind='mirror_gap'.

    The Eurostat partner set is fixed at CN+HK+MO (see EUROSTAT_PARTNERS):
    that's the editorially-correct "Chinese trade" envelope. The
    multi_partner_sum caveat is rendered once in the briefing pack
    methodology footer, not attached per finding.

    Args:
        period: if specified, only analyse that period; otherwise all periods
                that have GACC data.

    Returns counts: {'emitted', 'skipped_no_eurostat', 'skipped_no_fx',
                     'skipped_aggregate', 'skipped_unmapped', 'skipped_no_value'}.
    """
    eurostat_partners = list(EUROSTAT_PARTNERS)
    counts = {
        "emitted": 0,
        "inserted_new": 0,
        "confirmed_existing": 0,
        "superseded": 0,
        "skipped_no_eurostat": 0,
        "skipped_no_fx": 0,
        "skipped_aggregate_no_members": 0,
        "skipped_aggregate_no_eurostat_counterpart": 0,
        "skipped_unmapped": 0,
        "skipped_unrecognised_unit": 0,
        "skipped_no_value": 0,
    }

    # One scrape_run per analysis call — gives the resulting findings a consistent
    # FK so journalists can group "what came out of this analysis pass".
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (ANALYSIS_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        gacc_rows = _select_gacc_export_rows(period)
        for gr in gacc_rows:
            result = _compute_one_gap(gr)
            if isinstance(result, str):
                counts[result] += 1
                continue
            action = _insert_finding(analysis_run_id, result)
            _tally(counts, action)
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("Mirror-gap analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _select_gacc_export_rows(period: date | None) -> list[dict]:
    where = ""
    params: tuple = ()
    if period:
        where = "AND r.period = %s"
        params = (period,)
    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        # currency = 'CNY' pin: GACC publishes each monthly bulletin in two
        # editions (in CNY and in USD) — discover_release_urls matches both,
        # and the seed walk ingests both into separate `releases` rows (same
        # section 4, different release_id and currency). Without this filter
        # the DISTINCT ON below — whose key includes release_id — keeps BOTH
        # the CNY and the USD row for every partner, so each mirror gap is
        # computed twice down two FX paths under one natural key (iso2,
        # period); which edition wins the supersede race then decides the
        # active finding's value and its provenance obs_id. The GACC aggregate
        # selectors already pin CNY; this export selector was the one missing
        # it. (CNY is the canonical edition everywhere else in the system.)
        #
        # DISTINCT ON dedup so a re-scrape that bumped version_seen on a
        # row (without changing its content, or with the bad content the
        # parser now rejects) doesn't produce two mirror-gap findings for
        # the same observation. See `_gacc_aggregate_per_period_totals`
        # for the full rationale.
        cur.execute(
            f"""
            SELECT obs_id, partner_country, value_amount, value_currency,
                   period, unit
            FROM (
                SELECT DISTINCT ON (
                           o.release_id, o.partner_country, o.period_kind,
                           o.flow, o.hs_code
                       )
                       o.id           AS obs_id,
                       o.partner_country,
                       o.value_amount,
                       o.value_currency,
                       r.period,
                       r.unit
                  FROM observations o
                  JOIN releases r ON r.id = o.release_id
                 WHERE r.source = 'gacc'
                   AND r.currency = 'CNY'
                   AND o.flow = 'export'
                   AND o.period_kind = 'monthly'
                   AND o.partner_country != 'Total'
                   AND o.value_amount IS NOT NULL
                   {where}
              ORDER BY o.release_id, o.partner_country, o.period_kind,
                       o.flow, o.hs_code, o.version_seen DESC
            ) latest
            ORDER BY period, partner_country
            """,
            params,
        )
        return [dict(r) for r in cur.fetchall()]


def _compute_one_gap(
    gr: dict,
) -> _MirrorGapResult | str:
    """Returns the result, OR a sentinel string naming the skip reason for counts."""
    eurostat_partners = list(EUROSTAT_PARTNERS)
    if gr["value_amount"] is None or float(gr["value_amount"]) == 0:
        return "skipped_no_value"

    resolved = lookups.resolve_country("gacc", gr["partner_country"])
    if resolved is None:
        log.info("Unmapped GACC partner label: %r", gr["partner_country"])
        return "skipped_unmapped"

    period = gr["period"]

    # Branch: single country vs aggregate.
    aggregate_members: list[str] | None = None
    aggregate_kind: str | None = None
    aggregate_sources: list[str] | None = None

    if resolved.iso2 is None:
        # Aggregate label. We can only compare against Eurostat if the bloc has
        # an EU-side equivalent — i.e. its members are EU reporter codes. For
        # ASEAN, RCEP, Latin America, Africa, Belt&Road etc. we'd need a different
        # source (UN Comtrade or similar) and skip for now.
        membership = lookups.lookup_aggregate_members(resolved.alias_id, period=period)
        if membership is None:
            return "skipped_aggregate_no_members"
        # Only the eu_bloc has Eurostat counterparts under our current source set.
        if membership.aggregate_kind != "eu_bloc":
            return "skipped_aggregate_no_eurostat_counterpart"
        aggregate_members = membership.members_iso2
        aggregate_kind = membership.aggregate_kind
        aggregate_sources = membership.sources
        eurostat_total, eurostat_ids, n_hs = _eurostat_aggregate_for_members(
            period, aggregate_members, partners=eurostat_partners,
        )
        result_iso2 = f"BLOC:{membership.aggregate_kind}"
    else:
        eurostat_total, eurostat_ids, n_hs = _eurostat_aggregate_for(
            period, resolved.iso2, partners=eurostat_partners,
        )
        result_iso2 = resolved.iso2

    if eurostat_total is None:
        return "skipped_no_eurostat"

    unit_scale, unit_currency = parse_unit_scale(gr["unit"])
    if unit_scale is None:
        # Unrecognised unit format — refuse to compute a possibly off-by-10⁴
        # converted EUR value. parse_unit_scale already logged ERROR.
        return "skipped_unrecognised_unit"
    currency_for_fx = unit_currency or gr["value_currency"]
    fx = lookups.lookup_fx(currency_for_fx, "EUR", period)
    if fx is None:
        return "skipped_no_fx"

    gacc_raw_currency = float(gr["value_amount"]) * unit_scale
    gacc_value_eur = gacc_raw_currency * fx.rate
    gap_eur = float(eurostat_total) - gacc_value_eur
    larger = max(abs(gacc_value_eur), abs(float(eurostat_total)))
    gap_pct = gap_eur / larger if larger else 0.0

    # Phase 2.2: CIF/FOB baseline now comes from the lookup table — per-partner
    # row if present, else global default. Fallback to the in-code constant
    # only if the table is somehow empty (which would be a config error).
    # The lookup applies to single-country partners only; for aggregates we
    # use the global default (per-partner baselines for blocs aren't a
    # well-defined concept yet).
    lookup_partner_iso2 = resolved.iso2 if aggregate_kind is None else None
    cif_fob = lookups.lookup_cif_fob_baseline(lookup_partner_iso2)
    baseline_pct = cif_fob.baseline_pct if cif_fob else CIF_FOB_BASELINE_PCT_FALLBACK
    # CIF/FOB freight markup only explains a POSITIVE gap (Eurostat values
    # imports CIF, structurally higher than GACC's FOB). For a negative gap
    # (Eurostat < GACC) it does not apply, so excess-over-baseline is undefined
    # (None) — not |gap_pct| - baseline, which the abs() previously turned into a
    # spurious figure (e.g. DE post-000TOTAL-fix: |−4.5%| − 6.5% = −2pp of
    # nothing). See B1, dev_notes/2026-06-25-adversarial-correctness-review.md.
    excess = (gap_pct - baseline_pct) if gap_pct > 0 else None

    # Phase 2.1: transshipment hub auto-flag. Aggregates don't have an
    # iso2; only check single-country partners.
    transshipment_hub = (
        lookups.lookup_transshipment_hub(resolved.iso2)
        if aggregate_kind is None and resolved.iso2 else None
    )
    # Context note for a partner that is not a documented hub (e.g. Italy).
    # Attaches no caveat; a hub row takes precedence in the renderers.
    partner_note = (
        lookups.lookup_mirror_gap_partner_note(resolved.iso2)
        if aggregate_kind is None and resolved.iso2 else None
    )

    return _MirrorGapResult(
        period=period,
        gacc_partner_label=gr["partner_country"],
        iso2=result_iso2,
        gacc_obs_id=gr["obs_id"],
        gacc_value_raw=float(gr["value_amount"]),
        gacc_value_currency=currency_for_fx,
        gacc_unit_scale=unit_scale,
        gacc_value_eur=gacc_value_eur,
        eurostat_total_eur=float(eurostat_total),
        eurostat_obs_ids=eurostat_ids,
        eurostat_n_aggregate_rows=n_hs,
        fx_rate_id=fx.rate_id,
        fx_rate=fx.rate,
        fx_rate_date=fx.rate_date,
        alias_id=resolved.alias_id,
        gap_eur=gap_eur,
        gap_pct=gap_pct,
        excess_over_cif_fob_baseline_pct=excess,
        cif_fob_baseline=cif_fob,
        transshipment_hub=transshipment_hub,
        partner_note=partner_note,
        eurostat_partners=list(eurostat_partners),
        aggregate_kind=aggregate_kind,
        aggregate_members=aggregate_members,
        aggregate_sources=aggregate_sources,
    )


def _eurostat_aggregate_for(
    period: date, iso2: str, partners: list[str] | None = None,
) -> tuple[float | None, list[int], int]:
    return _eurostat_aggregate_for_members(period, [iso2], partners=partners)


def _eurostat_aggregate_for_members(
    period: date, member_iso2s: list[str],
    partners: list[str] | None = None,
) -> tuple[float | None, list[int], int]:
    """Sum Eurostat imports from `partners` (default EUROSTAT_PARTNERS
    = CN+HK+MO) across the given list of EU member ISO-2 codes for the given
    period. The multi-partner sum is universal for the analyser families
    that call this — see UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY.

    Reads the `000TOTAL` all-goods aggregate row, NOT a sum over the CN8
    detail rows. Eurostat ships, per (reporter, partner, flow, period), one
    `product_nc='000TOTAL'` row that already sums every CN8 detail row for
    that slice (see EUROSTAT_AGGREGATE_PRODUCT_NC). The `observations` table
    holds BOTH the detail rows and that aggregate row, so a sum with no
    hs_code filter double-counts (detail + aggregate ≈ 2×). This was a live
    bug until 2026-06-17: the mirror-trade gap's Eurostat totals were ~2×,
    which inflated every gap and manufactured a spurious transshipment
    signal for high-volume partners. The hs_code='000TOTAL' clause is the
    fix; the same canonical-aggregate approach is used by the
    trade_balance family (`_eurostat_bloc_allgoods_totals`).

    Returns (total_eur, obs_ids, n_aggregate_rows) — n is the count of
    000TOTAL rows summed (one per member × partner present), NOT a CN8
    count."""
    if not member_iso2s:
        return None, [], 0
    if partners is None:
        partners = list(EUROSTAT_PARTNERS)
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COALESCE(SUM(o.value_amount), 0) AS total_eur,
                COALESCE(ARRAY_AGG(o.id ORDER BY o.id), '{}') AS obs_ids,
                COUNT(*) AS n_obs
              FROM observations o
              JOIN releases r ON r.id = o.release_id
             WHERE r.source = 'eurostat'
               AND r.period = %s
               AND o.flow = 'import'
               AND o.hs_code = %s
               AND o.reporter_country = ANY(%s)
               AND o.partner_country = ANY(%s)
            """,
            (period, EUROSTAT_AGGREGATE_PRODUCT_NC, member_iso2s, partners),
        )
        total, ids, n = cur.fetchone()
    if n == 0:
        return None, [], 0
    return total, list(ids), n


def _insert_finding(analysis_run_id: int, r: _MirrorGapResult) -> findings_io.EmitAction:
    direction = "Eurostat > GACC" if r.gap_eur > 0 else "GACC > Eurostat"
    is_aggregate = r.aggregate_kind is not None
    label = f"{r.aggregate_kind} ({len(r.aggregate_members or [])} members)" if is_aggregate else r.iso2
    eurostat_descriptor = (
        f"the {len(r.aggregate_members)} EU members ({', '.join(r.aggregate_members)})"
        if is_aggregate else r.iso2
    )

    title = (
        f"Mirror-trade gap, China ↔ {label}, {r.period.strftime('%Y-%m')}: "
        f"GACC reports €{r.gacc_value_eur:,.0f}, Eurostat reports €{r.eurostat_total_eur:,.0f} "
        f"({r.gap_pct*100:+.1f}%, {direction})"
    )
    baseline_pct = (
        r.cif_fob_baseline.baseline_pct if r.cif_fob_baseline else CIF_FOB_BASELINE_PCT_FALLBACK
    )
    baseline_scope = (
        f"per-partner ({r.cif_fob_baseline.partner_iso2})"
        if r.cif_fob_baseline and r.cif_fob_baseline.partner_iso2 else "global default"
    )
    body = (
        f"GACC: China's reported {r.gacc_value_raw:,.1f} ({r.gacc_value_currency} ×{r.gacc_unit_scale:,.0f}) "
        f"export to '{r.gacc_partner_label}', converted at the ECB "
        f"{r.gacc_value_currency}/EUR rate of {r.fx_rate:.6f} for {r.fx_rate_date.strftime('%Y-%m')}, "
        f"= €{r.gacc_value_eur:,.0f}.\n\n"
        f"Eurostat: all-goods imports from CN+HK+MO, read from the 000TOTAL "
        f"aggregate row(s) for {eurostat_descriptor} ({r.eurostat_n_aggregate_rows:,} "
        f"aggregate row(s)) = €{r.eurostat_total_eur:,.0f}.\n\n"
        f"Gap: €{r.gap_eur:,.0f} ({r.gap_pct*100:+.1f}% of larger value). "
    )
    if r.excess_over_cif_fob_baseline_pct is not None:
        body += (
            f"CIF/FOB baseline ({baseline_scope}) expects ~{baseline_pct*100:.1f}% "
            f"Eurostat-higher; excess over the CIF/FOB freight baseline is "
            f"{r.excess_over_cif_fob_baseline_pct*100:+.1f} percentage points."
        )
    else:
        # Negative gap (Eurostat < GACC): the CIF/FOB freight markup only
        # explains Eurostat being *higher*, so excess-over-baseline is undefined
        # here — not |gap| - baseline (the B1 abs() bug). Factual note only; the
        # richer "counterpart to a hub's inflation" framing is the relabel PR.
        body += (
            f"CIF/FOB baseline ({baseline_scope}, ~{baseline_pct*100:.1f}% "
            f"Eurostat-higher) does not apply: Eurostat reports less than GACC, "
            f"a gap freight/insurance cost cannot explain."
        )
    if r.transshipment_hub is not None:
        # Phase 2.1: editorial framing for known hubs. The body annotation is
        # what a journalist sees; the caveat code is what the LLM framing
        # layer / briefing pack will surface.
        body += (
            f"\n\n⚓ TRANSSHIPMENT-HUB CONTEXT: {r.iso2} is a known transshipment "
            f"hub. Persistent gaps for hub partners primarily reflect routing "
            f"rather than direct trade: goods Chinese-in-origin may transit "
            f"through {r.iso2} before being declared by another EU member, or "
            f"vice versa. The absolute gap level is therefore not the editorial "
            f"signal — movements relative to {r.iso2}'s own baseline are. "
            f"See caveat 'transshipment_hub'. Hub note: {r.transshipment_hub.notes or '—'}"
        )
    elif r.partner_note is not None:
        # Context for a non-hub partner. No caveat: the note exists because a
        # routing explanation is NOT established for this partner.
        body += f"\n\nℹ️ PARTNER CONTEXT ({r.iso2}): {r.partner_note.notes}"
    if is_aggregate:
        body += (
            f"\n\nThis is an aggregate-to-aggregate comparison. GACC's '{r.gacc_partner_label}' "
            f"label is matched to Eurostat by summing the {len(r.aggregate_members)} member-state "
            f"reporters. The 'aggregate_composition' caveat applies: the GACC-side bloc "
            f"definition (per release footnote) and the Eurostat-side reporter set may differ in "
            f"composition or as-of date. Sources cited: {', '.join(r.aggregate_sources or [])}."
        )

    # Per-finding caveats: only the codes that vary between findings. The
    # universal ones (cif_fob, currency_timing, general_vs_special_trade,
    # transshipment, eurostat_stat_procedure_mix, multi_partner_sum) are
    # rendered once in the briefing pack methodology footer — see
    # UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY.
    caveat_codes: list[str] = []
    if is_aggregate:
        caveat_codes.append("aggregate_composition")
    if r.transshipment_hub is not None:
        caveat_codes.append("transshipment_hub")

    detail = {
        "method": "mirror_trade_v7_negative_gap_excess_na",
        # Caveat codes — journalists should weigh these when interpreting the gap.
        # Promote to a dedicated findings.caveat_codes column when the schema
        # gets its first migration after the lookups went in.
        "caveat_codes": caveat_codes,
        "is_aggregate": is_aggregate,
        "aggregate": {
            "kind": r.aggregate_kind,
            "members_iso2": r.aggregate_members,
            "n_members": len(r.aggregate_members) if r.aggregate_members else 0,
            "sources": r.aggregate_sources,
        } if is_aggregate else None,
        "gacc": {
            "obs_id": r.gacc_obs_id,
            "partner_label_raw": r.gacc_partner_label,
            "value_raw": r.gacc_value_raw,
            "currency": r.gacc_value_currency,
            "unit_scale": r.gacc_unit_scale,
            "value_eur_converted": r.gacc_value_eur,
        },
        "eurostat": {
            "obs_ids_count": len(r.eurostat_obs_ids),
            "n_aggregate_rows": r.eurostat_n_aggregate_rows,
            "total_eur": r.eurostat_total_eur,
            "partners_summed": r.eurostat_partners,  # Phase 2.3
        },
        "fx": {
            "rate_id": r.fx_rate_id,
            "rate": r.fx_rate,
            "rate_date": r.fx_rate_date.isoformat(),
            "from_currency": r.gacc_value_currency,
            "to_currency": "EUR",
        },
        "country_alias_id": r.alias_id,
        "iso2": r.iso2,
        "gap_eur": r.gap_eur,
        "gap_pct": r.gap_pct,
        # Phase 2.2: record exactly which CIF/FOB baseline was used and where
        # it came from, so a journalist can audit. Falls back to the in-code
        # constant only when the lookup table is empty (config error).
        "cif_fob_baseline": (
            {
                "baseline_pct": r.cif_fob_baseline.baseline_pct,
                "scope": ("per-partner" if r.cif_fob_baseline.partner_iso2 else "global"),
                "partner_iso2": r.cif_fob_baseline.partner_iso2,
                "source": r.cif_fob_baseline.source,
                "source_url": r.cif_fob_baseline.source_url,
                "baseline_id": r.cif_fob_baseline.baseline_id,
            } if r.cif_fob_baseline else
            {"baseline_pct": CIF_FOB_BASELINE_PCT_FALLBACK,
             "scope": "fallback_constant",
             "source": "in-code fallback (cif_fob_baselines table empty)"}
        ),
        # Phase 2.1: record the hub flag with its provenance, so the editorial
        # context travels with the finding. Null when the partner isn't a hub
        # or when the comparison is aggregate-level.
        "transshipment_hub": (
            {
                "iso2": r.transshipment_hub.iso2,
                "notes": r.transshipment_hub.notes,
                "evidence_url": r.transshipment_hub.evidence_url,
            } if r.transshipment_hub else None
        ),
        # Reader-facing context for a non-hub partner (mirror_gap_partner_notes),
        # with its provenance. Null for hubs' partners without a row and aggregates.
        "partner_note": (
            {
                "iso2": r.partner_note.iso2,
                "notes": r.partner_note.notes,
                "evidence_url": r.partner_note.evidence_url,
            } if r.partner_note else None
        ),
        # Legacy fields retained for downstream compatibility (used by
        # existing tests and the briefing pack).
        "cif_fob_baseline_pct": (
            r.cif_fob_baseline.baseline_pct if r.cif_fob_baseline else CIF_FOB_BASELINE_PCT_FALLBACK
        ),
        "excess_over_baseline_pct": r.excess_over_cif_fob_baseline_pct,
    }
    score = abs(r.gap_pct) if r.gap_pct is not None else None
    obs_ids = [r.gacc_obs_id] + r.eurostat_obs_ids
    period_yyyymm = r.period.strftime("%Y-%m")

    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind="mirror_gap",
            natural_key=findings_io.nk_mirror_gap(r.iso2, period_yyyymm),
            # Editorially-meaningful values: if any of these move, the finding
            # is a revision and should supersede the prior row. We deliberately
            # exclude observation_ids and string descriptors that change without
            # the *story* changing. `method` is included so an analyser version
            # bump triggers supersedes even when numbers don't move (e.g. a
            # caveat-list change).
            value_fields={
                "method": detail["method"],
                "gacc_value_eur": round(r.gacc_value_eur, 2),
                "eurostat_total_eur": round(r.eurostat_total_eur, 2),
                "gap_eur": round(r.gap_eur, 2),
                "gap_pct": round(r.gap_pct, 6) if r.gap_pct is not None else None,
                "is_aggregate": is_aggregate,
                # cif_fob baseline is editorially load-bearing (the "expected"
                # gap that excess_over_baseline_pct is measured against).
                # Including it here means a baseline update — e.g. swapping the
                # global default for a per-country OECD ITIC value — propagates
                # as a supersede so the briefing pack picks up the new framing.
                "cif_fob_baseline_pct": round(detail["cif_fob_baseline_pct"], 6),
                # The transshipment-hub note is editorial content that travels
                # in the finding body + detail. Including it here means an edit
                # to a hub's note (e.g. correcting the stale "~65-70%" gap claim
                # after the 000TOTAL double-count fix) propagates as a supersede,
                # rather than leaving already-emitted findings citing the old
                # text until their numbers happen to move.
                "transshipment_note": (
                    r.transshipment_hub.notes if r.transshipment_hub else None
                ),
                # Same reasoning for a non-hub partner's context note: an edit
                # to it supersedes, so findings never cite stale context.
                "partner_note": (
                    r.partner_note.notes if r.partner_note else None
                ),
            },
            observation_ids=obs_ids,
            score=score,
            title=title,
            body=body,
            detail=detail,
        )
    return action


# =============================================================================
# Trend / time-series anomaly detection over the mirror_gap series itself.
# =============================================================================
# The structural mirror-gap (a positive gap from CIF/FOB, plus quasi-transit
# for the NL hub; IT's is also persistent but its cause is not established —
# see mirror_gap_partner_notes) is a known fact of EU-China
# trade reporting and isn't itself news. The story is when
# that gap *moves*: a partner whose gap was steady and suddenly shifts is the
# kind of thing a desk wants flagged. This module computes a rolling-baseline
# z-score of each (iso2, period) gap_pct against its prior `window_months`
# of values, and emits 'mirror_gap_zscore' findings where |z| > threshold.


@dataclass
class _GapPoint:
    finding_id: int
    iso2: str
    period: date
    gap_pct: float
    observation_ids: list[int]


def _select_latest_mirror_gap_series(period_filter: date | None) -> list[_GapPoint]:
    """Return the latest mirror_gap finding's gap_pct per (iso2, period). If a
    period_filter is given, the SERIES still spans all periods (we need the
    history for the baseline) — the period_filter only restricts which periods
    we *generate trend findings for* downstream, not what we read here."""
    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (f.detail->>'iso2', r.period)
                f.id              AS finding_id,
                f.detail->>'iso2' AS iso2,
                r.period          AS period,
                (f.detail->>'gap_pct')::numeric AS gap_pct,
                f.observation_ids
              FROM findings f
              JOIN observations o ON o.id = f.observation_ids[1]
              JOIN releases r     ON r.id = o.release_id
             WHERE f.subkind = 'mirror_gap'
          ORDER BY f.detail->>'iso2', r.period, f.created_at DESC
            """
        )
        rows = cur.fetchall()
    return [
        _GapPoint(
            finding_id=row["finding_id"], iso2=row["iso2"], period=row["period"],
            gap_pct=float(row["gap_pct"]),
            observation_ids=list(row["observation_ids"] or []),
        )
        for row in rows
    ]


LOW_BASELINE_N_THRESHOLD = 6
"""Below this many baseline points, mirror_gap_zscore findings are flagged
with a `low_baseline_n` caveat. The mathematical floor (`min_baseline_n`,
configurable per call) stays low — you can compute *something* with 3 points
— but the editorial confidence in that z-score is limited until the baseline
has at least one full default window (6 months) behind it. Phase 1.4 of
dev_notes/history.md."""


def _log_mirror_gap_staleness() -> None:
    """Phase 2.6: log a WARNING when the latest active mirror_gap finding's
    period is older than the latest available Eurostat or GACC release.
    The trend analyser then builds on stale input — not silently dangerous,
    but the journalist should know to re-run --analyse mirror-trade first.

    No-op when fully fresh (logs INFO with period summary instead). Never
    raises; never blocks the analyser. Editorial intent: surface the state,
    let the journalist decide."""
    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        # GACC's newest month leaves out one held only as headline totals
        # (section 1): a mirror gap needs the by-country table, so that
        # month cannot make the gaps stale (db.month_arrival_predicate).
        cur.execute(
            """
            SELECT
              (SELECT MAX(r.period) FROM observations o
                 JOIN releases r ON r.id = o.release_id
                WHERE o.id = ANY(
                  SELECT unnest(observation_ids) FROM findings
                   WHERE subkind = 'mirror_gap' AND superseded_at IS NULL
                )
              ) AS latest_mirror_gap_period,
              (SELECT MAX(period) FROM releases WHERE source = 'eurostat') AS latest_eurostat_period,
              (SELECT MAX(period) FROM releases
                WHERE source = 'gacc' AND section_number IS DISTINCT FROM 1) AS latest_gacc_period
            """
        )
        row = cur.fetchone()
    latest_mg = row["latest_mirror_gap_period"]
    latest_eu = row["latest_eurostat_period"]
    latest_gacc = row["latest_gacc_period"]

    if latest_mg is None:
        log.info(
            "Mirror-gap-trends staleness check: no active mirror_gap findings "
            "exist yet. The trend pass will be a no-op until you run "
            "--analyse mirror-trade first."
        )
        return

    upstream_latest = max(filter(None, [latest_eu, latest_gacc])) if (latest_eu or latest_gacc) else None
    if upstream_latest is None or latest_mg >= upstream_latest:
        log.info(
            "Mirror-gap-trends staleness check OK: latest mirror_gap is %s; "
            "latest Eurostat=%s, latest GACC=%s.",
            latest_mg, latest_eu, latest_gacc,
        )
        return

    log.warning(
        "Mirror-gap-trends staleness: latest active mirror_gap finding is %s, "
        "but Eurostat data extends to %s and GACC to %s. "
        "Re-run --analyse mirror-trade first to refresh the upstream findings, "
        "or expect this trend pass to operate on stale input.",
        latest_mg, latest_eu, latest_gacc,
    )


def detect_mirror_gap_trends(
    window_months: int = 6,
    period: date | None = None,
    z_threshold: float = 1.5,
    min_baseline_n: int = 3,
) -> dict[str, int]:
    """Compute rolling z-score of each (iso2, period) gap_pct against the prior
    `window_months` for the same iso2. Emit a 'mirror_gap_zscore' finding when
    |z| >= z_threshold. Below threshold, the period-iso2 pair is silently
    skipped (so the findings table stays signal-only).

    The structural baseline gap is partner-specific (a hub like NL runs a
    modest positive gap; a sudden jump is the news), so we baseline per-iso2
    rather than across all partners.

    Args:
        window_months: rolling baseline length (default 6).
        period: if given, only generate trend findings for that period; the
                baseline always uses the full prior history available.
        z_threshold: minimum |z| to emit a finding (default 1.5 — generous;
                     tune up as more history accrues).
        min_baseline_n: hard floor — below this, refuse to compute a z-score
                        at all (default 3, the minimum for a meaningful
                        stdev). Findings with 3 ≤ n < LOW_BASELINE_N_THRESHOLD
                        DO emit but carry a `low_baseline_n` caveat so a
                        journalist knows the confidence is limited.

    Returns counts: {'emitted', 'inserted_new', 'confirmed_existing',
                     'superseded', 'skipped_insufficient_baseline',
                     'skipped_zero_stdev', 'skipped_below_threshold'}.
    """
    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_insufficient_baseline": 0,
        "skipped_zero_stdev": 0, "skipped_below_threshold": 0,
    }

    # Phase 2.6: staleness check. The trend analyser builds on existing
    # mirror_gap findings, so if the upstream pass hasn't been re-run after
    # new Eurostat data landed, the trend pass is operating on stale input.
    # We log a WARNING with the exact periods so the journalist sees what's
    # happening — not auto-triggering, because that hides which pass
    # produced what.
    _log_mirror_gap_staleness()

    series_all = _select_latest_mirror_gap_series(period_filter=None)
    if not series_all:
        return counts

    by_iso2: dict[str, list[_GapPoint]] = defaultdict(list)
    for p in series_all:
        by_iso2[p.iso2].append(p)
    for points in by_iso2.values():
        points.sort(key=lambda p: p.period)

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (TREND_ANALYSIS_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for iso2, points in by_iso2.items():
            for i, point in enumerate(points):
                if period is not None and point.period != period:
                    continue
                baseline = points[max(0, i - window_months):i]
                if len(baseline) < min_baseline_n:
                    counts["skipped_insufficient_baseline"] += 1
                    continue
                baseline_pcts = [b.gap_pct for b in baseline]
                mean = statistics.mean(baseline_pcts)
                stdev = statistics.stdev(baseline_pcts) if len(baseline_pcts) > 1 else 0.0
                if stdev == 0:
                    counts["skipped_zero_stdev"] += 1
                    continue
                z = (point.gap_pct - mean) / stdev
                if abs(z) < z_threshold:
                    counts["skipped_below_threshold"] += 1
                    continue
                action = _insert_zscore_finding(
                    analysis_run_id, point, baseline, mean, stdev, z, window_months,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("Mirror-gap trend analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _insert_zscore_finding(
    analysis_run_id: int,
    point: _GapPoint,
    baseline: list[_GapPoint],
    mean: float,
    stdev: float,
    z: float,
    window_months: int,
) -> findings_io.EmitAction:
    direction = "above" if z > 0 else "below"
    title = (
        f"Mirror-gap shift, China ↔ {point.iso2}, {point.period.strftime('%Y-%m')}: "
        f"{point.gap_pct*100:+.1f}% gap is {abs(z):.1f}σ {direction} "
        f"the {len(baseline)}-month baseline mean of {mean*100:+.1f}%"
    )
    body = (
        f"The mirror-trade gap for {point.iso2} in {point.period.strftime('%Y-%m')} "
        f"({point.gap_pct*100:+.1f}%) is {abs(z):.2f} standard deviations {direction} "
        f"the rolling {window_months}-month baseline (mean {mean*100:+.2f}%, "
        f"stdev {stdev*100:.2f}%, n={len(baseline)} prior periods).\n\n"
        f"Underlying mirror_gap finding id: {point.finding_id}.\n"
        f"Baseline window periods: {baseline[0].period.strftime('%Y-%m')} → "
        f"{baseline[-1].period.strftime('%Y-%m')}.\n\n"
        f"Caveats inherited from the underlying mirror_gap finding apply; the "
        f"'currency_timing' caveat is especially relevant here because we use "
        f"the ECB monthly average rate for the period being scored."
    )
    if len(baseline) < LOW_BASELINE_N_THRESHOLD:
        body += (
            f"\n\n⚠ LOW BASELINE-N FLAG: this z-score rests on only "
            f"{len(baseline)} prior periods (below the "
            f"{LOW_BASELINE_N_THRESHOLD}-point confidence threshold). The "
            f"stdev estimate is noisy at this baseline length; the |z| value "
            f"is mathematically computed but should not be quoted as if it "
            f"carried the same weight as a full-window baseline. See caveat "
            f"`low_baseline_n`."
        )
    # Per-finding caveats: only what varies. Universal mirror_gap_zscore
    # caveats (cif_fob, currency_timing, general_vs_special_trade,
    # transshipment, eurostat_stat_procedure_mix, multi_partner_sum,
    # aggregate_composition_drift) render once in the brief footer.
    caveat_codes: list[str] = []
    # Phase 1.4: flag low-confidence z-scores rather than dropping them.
    # The mathematical floor was already enforced upstream (min_baseline_n);
    # this caveat says "we computed a z-score, but the baseline is short
    # enough that a journalist should weigh it accordingly."
    if len(baseline) < LOW_BASELINE_N_THRESHOLD:
        caveat_codes.append("low_baseline_n")
    detail = {
        "method": "mirror_gap_zscore_v2_low_baseline_n_caveat",
        "iso2": point.iso2,
        "period": point.period.isoformat(),
        "gap_pct": point.gap_pct,
        "z_score": z,
        "baseline": {
            "window_months": window_months,
            "n": len(baseline),
            "mean": mean,
            "stdev": stdev,
            "first_period": baseline[0].period.isoformat(),
            "last_period": baseline[-1].period.isoformat(),
            "values": [{"period": b.period.isoformat(), "gap_pct": b.gap_pct} for b in baseline],
            "low_n_threshold": LOW_BASELINE_N_THRESHOLD,
            "low_n_flag": len(baseline) < LOW_BASELINE_N_THRESHOLD,
        },
        "underlying_mirror_gap_finding_id": point.finding_id,
        "caveat_codes": caveat_codes,
    }
    score = abs(z)
    period_yyyymm = point.period.strftime("%Y-%m")

    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind="mirror_gap_zscore",
            natural_key=findings_io.nk_mirror_gap_zscore(point.iso2, period_yyyymm),
            # If any of (gap_pct, baseline mean/stdev, z) moves, the finding
            # has revised — supersede. `method` included so version bumps
            # propagate even when numbers don't move.
            value_fields={
                "method": detail["method"],
                "gap_pct": round(point.gap_pct, 6),
                "z_score": round(z, 4),
                "baseline_mean": round(mean, 6),
                "baseline_stdev": round(stdev, 6),
                "baseline_n": len(baseline),
            },
            observation_ids=point.observation_ids,
            score=score,
            title=title,
            body=body,
            detail=detail,
        )
    return action


# =============================================================================
# HS-group component-trend analysis.
# =============================================================================
# For each (hs_group, period) we compute the rolling 12-month total of EU
# imports from CN matching the group's hs_patterns, compare to the prior
# 12-month rolling total, and emit a 'hs_group_yoy' finding when |YoY| >=
# threshold. detail.* carries the full method (which patterns, which months,
# which CN8 codes contributed most, which EU reporters imported most) so the
# finding is auditable end-to-end.
#
# This module DOES NOT bake the observation_ids[] for every contributing
# Eurostat row into each finding — chapter-wide groups (84+85, etc.) match
# millions of rows. Instead the finding records the SQL query definition
# (patterns, period window, partner, flow) that produced the totals, so a
# journalist or downstream tool can re-derive evidence on demand.


@dataclass
class _HsGroup:
    id: int
    name: str
    description: str | None
    hs_patterns: list[str]


def _list_hs_groups(group_names: list[str] | None = None) -> list[_HsGroup]:
    sql = "SELECT id, name, description, hs_patterns FROM hs_groups"
    params: tuple = ()
    if group_names:
        sql += " WHERE name = ANY(%s)"
        params = (group_names,)
    sql += " ORDER BY id"
    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(sql, params)
        return [_HsGroup(id=r["id"], name=r["name"], description=r["description"],
                         hs_patterns=list(r["hs_patterns"] or [])) for r in cur.fetchall()]


def _hs_group_per_period_totals(
    patterns: list[str], flow: int = 1,
    partners: tuple[str, ...] | list[str] = EUROSTAT_PARTNERS,
    source: str = "eurostat",
) -> list[tuple[date, float, float, int, float]]:
    """Returns (period, total_eur, total_kg, n_raw_rows, eur_with_kg) per period.

    The 5th tuple element (`eur_with_kg`) is the value_eur summed only over
    rows where quantity_kg is non-null and > 0. The ratio
    `eur_with_kg / total_eur` over a window is the kg-coverage metric used
    by the unit-price decomposition (Phase 1.5 of dev_notes/history.md).

    Why this matters: groups dominated by HS codes that report a primary
    supplementary unit other than kg (machine tools by pieces, vehicles by
    units, beverages by litres) have low kg coverage. Computing a unit
    price as eur/kg over those groups is misleading — most of the
    transactions don't carry a kg value at all, so eur/kg is just (sum of
    eur over ALL transactions) / (sum of kg over the SUBSET that reported
    kg). The decomposition narrative (volume- vs. price-driven) is then
    derived from a partly-unrelated denominator.

    Queries eurostat_raw_rows rather than observations because raw_rows
    preserves quantity_kg as a native column. The aggregated
    `observations.quantity` field holds either the supplementary unit
    (PST, kg, etc.) or kg as fallback, which means cross-HS kg totals
    from observations would silently drop the kg of rows whose primary
    unit is something else.

    Periods with no matching rows are absent — caller handles gaps.
    """
    like_clause, like_params = _hs_pattern_or_clause(patterns)
    if source == "eurostat":
        sql = f"""
            SELECT period,
                   SUM(value_eur)                                            AS total_eur,
                   SUM(quantity_kg)                                          AS total_kg,
                   COUNT(*)                                                  AS n_raw,
                   SUM(value_eur) FILTER (WHERE quantity_kg IS NOT NULL
                                            AND quantity_kg > 0)             AS eur_with_kg
              FROM eurostat_raw_rows
             WHERE flow = %s
               AND partner = ANY(%s)
               AND {like_clause}
               AND reporter <> ALL(%s)   -- EU-27 excludes UK at all times
          GROUP BY period
          ORDER BY period
            """
        params = (flow, list(partners), *like_params, list(EU27_EXCLUDE_REPORTERS))
    elif source == "hmrc":
        # net_mass_kg is the HMRC equivalent of Eurostat quantity_kg.
        # SuppressionIndex != 0 means HMRC suppressed the value for
        # confidentiality; exclude those rows from the sum (already
        # excluded by the ingest aggregator but raw rows preserve them).
        sql = f"""
            SELECT period,
                   SUM(value_eur)                                            AS total_eur,
                   SUM(net_mass_kg)                                          AS total_kg,
                   COUNT(*)                                                  AS n_raw,
                   SUM(value_eur) FILTER (WHERE net_mass_kg IS NOT NULL
                                            AND net_mass_kg > 0)             AS eur_with_kg
              FROM hmrc_raw_rows
             WHERE flow = %s
               AND partner = ANY(%s)
               AND {like_clause}
               AND suppression_index = 0
          GROUP BY period
          ORDER BY period
            """
        params = (flow, list(partners), *like_params)
    else:
        raise ValueError(f"unknown source {source!r}; expected 'eurostat' or 'hmrc'")
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return [
            (row[0], float(row[1] or 0), float(row[2] or 0),
             int(row[3]), float(row[4] or 0))
            for row in cur.fetchall()
        ]


def _source_published_periods(
    flow: int, partners: tuple[str, ...] | list[str], source: str,
) -> set[date]:
    """Reference periods `source` has *any* matching rows for (flow + partners),
    independent of HS group — the publication-coverage oracle for the combined
    (eu_27_plus_uk) scope. Mirrors the per-source WHERE clauses of
    `_hs_group_per_period_totals` minus the HS-pattern filter, so "did this
    source publish month M" is judged exactly the way the per-group totals are
    summed.

    Deliberately group-independent: a narrow group with a legitimate zero in a
    month the source DID publish must stay in the combined series (summed as
    + 0), not be dropped as if the month were one-sided. That is why this can't
    just intersect the per-group result periods (see `_coverage_aligned_periods`).
    """
    if source == "eurostat":
        sql = """
            SELECT DISTINCT period
              FROM eurostat_raw_rows
             WHERE flow = %s
               AND partner = ANY(%s)
               AND reporter <> ALL(%s)
        """
        params: tuple = (flow, list(partners), list(EU27_EXCLUDE_REPORTERS))
    elif source == "hmrc":
        sql = """
            SELECT DISTINCT period
              FROM hmrc_raw_rows
             WHERE flow = %s
               AND partner = ANY(%s)
               AND suppression_index = 0
        """
        params = (flow, list(partners))
    else:
        raise ValueError(f"unknown source {source!r}; expected 'eurostat' or 'hmrc'")
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return {row[0] for row in cur.fetchall()}


def _coverage_aligned_periods(coverage: dict[str, set[date]]) -> set[date]:
    """Periods present in EVERY source's publication coverage — the set the
    combined (eu_27_plus_uk) scope may safely sum.

    A combined total is only honest for a month both sources have published.
    HMRC normally lands ~2 days before Eurostat, but it can slip — HMRC March
    2026 was not ingested until 13 June, while the 19 May briefing already had
    Eurostat March — and the unguarded sum then shipped a full Eurostat month
    against a missing UK side, labelled "12mo to March". Intersecting coverage
    drops that one-sided month (and any leading month only one source has
    backfilled) instead. Empty `coverage` -> empty set; a single-source dict
    returns that source's coverage unchanged, so single-scope callers are a
    no-op.

    Distinct from the trade-balance guard (`_reporter_allgoods_totals`), which
    intersects all-goods totals directly: safe there because every published
    month has an all-goods row, but false for a narrow HS group, so coverage is
    judged group-independently here (see `_source_published_periods`).
    """
    if not coverage:
        return set()
    return set.intersection(*coverage.values())


def _hs_group_top_cn8s(
    patterns: list[str], start: date, end: date, flow: int = 1, limit: int = 10,
    partners: tuple[str, ...] | list[str] = EUROSTAT_PARTNERS,
    source: str = "eurostat",
) -> list[dict]:
    """Top contributing HS-CN8 codes within a group across [start, end]."""
    like_clause, like_params = _hs_pattern_or_clause(patterns)
    if source == "eurostat":
        sql = f"""
            SELECT product_nc,
                   SUM(value_eur) AS total_eur,
                   SUM(quantity_kg) AS total_kg,
                   COUNT(*) AS n_raw
              FROM eurostat_raw_rows
             WHERE period >= %s AND period <= %s
               AND flow = %s AND partner = ANY(%s)
               AND {like_clause}
               AND reporter <> ALL(%s)
          GROUP BY product_nc
          ORDER BY SUM(value_eur) DESC NULLS LAST
             LIMIT %s
            """
        params = (start, end, flow, list(partners), *like_params, list(EU27_EXCLUDE_REPORTERS), limit)
    elif source == "hmrc":
        sql = f"""
            SELECT product_nc,
                   SUM(value_eur) AS total_eur,
                   SUM(net_mass_kg) AS total_kg,
                   COUNT(*) AS n_raw
              FROM hmrc_raw_rows
             WHERE period >= %s AND period <= %s
               AND flow = %s AND partner = ANY(%s)
               AND {like_clause}
               AND suppression_index = 0
          GROUP BY product_nc
          ORDER BY SUM(value_eur) DESC NULLS LAST
             LIMIT %s
            """
        params = (start, end, flow, list(partners), *like_params, limit)
    else:
        raise ValueError(f"unknown source {source!r}")
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return [{"hs_code": r[0], "total_eur": float(r[1] or 0),
                 "total_kg": float(r[2] or 0), "n_raw": int(r[3])}
                for r in cur.fetchall()]


def _hs_group_per_reporter_window_totals(
    patterns: list[str], start: date, end: date, flow: int = 1,
    partners: tuple[str, ...] | list[str] = EUROSTAT_PARTNERS,
    source: str = "eurostat",
) -> dict[str, tuple[float, float]]:
    """Sum (value_eur, quantity_kg) per reporter across [start, end] for one
    hs_group and flow. Returned as {reporter_iso2: (eur, kg)}.

    Phase 6.11 (per-reporter breakdown): the caller in detect_hs_group_yoy
    invokes this twice per (group, anchor) — once for the current 12mo
    window, once for the prior. The merged result drives the per-reporter
    delta + share-of-group-delta surfaced in the finding's detail and the
    'Reporter contributions' sub-block in the brief.

    For source='hmrc' the only reporter is GB; this returns at most one
    entry but keeps the same shape so the combined (eu_27_plus_uk) scope
    can merge dict keys uniformly.
    """
    like_clause, like_params = _hs_pattern_or_clause(patterns)
    if source == "eurostat":
        sql = f"""
            SELECT reporter,
                   SUM(value_eur) AS total_eur,
                   SUM(quantity_kg) AS total_kg
              FROM eurostat_raw_rows
             WHERE period >= %s AND period <= %s
               AND flow = %s AND partner = ANY(%s)
               AND {like_clause}
               AND reporter <> ALL(%s)
          GROUP BY reporter
            """
        params = (start, end, flow, list(partners), *like_params, list(EU27_EXCLUDE_REPORTERS))
    elif source == "hmrc":
        sql = f"""
            SELECT reporter,
                   SUM(value_eur) AS total_eur,
                   SUM(net_mass_kg) AS total_kg
              FROM hmrc_raw_rows
             WHERE period >= %s AND period <= %s
               AND flow = %s AND partner = ANY(%s)
               AND {like_clause}
               AND suppression_index = 0
          GROUP BY reporter
            """
        params = (start, end, flow, list(partners), *like_params)
    else:
        raise ValueError(f"unknown source {source!r}")
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return {
            r[0]: (float(r[1] or 0), float(r[2] or 0))
            for r in cur.fetchall()
        }


def _build_per_reporter_breakdown(
    patterns: list[str], flow: int, partners: tuple[str, ...] | list[str],
    sources: tuple[str, ...],
    start_curr: date, end_curr: date, start_prior: date, end_prior: date,
    group_current_eur: float, group_prior_eur: float,
    limit: int = 10,
) -> list[dict]:
    """Per-reporter current/prior totals + delta + YoY + share-of-group-delta.

    Sorted by abs(delta_eur) desc — the journalist's primary register is
    "which reporter drove the move", not "which has the biggest absolute
    flow". A reporter at €60M whose prior was €450M (Germany-shape) ranks
    above one at €1B flat. Capped at `limit` entries.

    `share_of_group_delta_pct` is delta_reporter / delta_group when the
    group delta is non-zero. Same sign as the reporter's delta —
    positive when a reporter contributed to the direction the group
    moved, negative when it pushed against. NULL when group_delta_eur
    is 0 (rare; division undefined and the share has no editorial
    interpretation).
    """
    curr_by_reporter: dict[str, tuple[float, float]] = {}
    prior_by_reporter: dict[str, tuple[float, float]] = {}
    for src in sources:
        for r, (eur, kg) in _hs_group_per_reporter_window_totals(
            patterns, start_curr, end_curr, flow=flow,
            partners=partners, source=src,
        ).items():
            ce, ck = curr_by_reporter.get(r, (0.0, 0.0))
            curr_by_reporter[r] = (ce + eur, ck + kg)
        for r, (eur, kg) in _hs_group_per_reporter_window_totals(
            patterns, start_prior, end_prior, flow=flow,
            partners=partners, source=src,
        ).items():
            pe, pk = prior_by_reporter.get(r, (0.0, 0.0))
            prior_by_reporter[r] = (pe + eur, pk + kg)

    reporters = set(curr_by_reporter) | set(prior_by_reporter)
    group_delta = group_current_eur - group_prior_eur
    out: list[dict] = []
    for r in reporters:
        ce, ck = curr_by_reporter.get(r, (0.0, 0.0))
        pe, pk = prior_by_reporter.get(r, (0.0, 0.0))
        delta = ce - pe
        yoy = (delta / abs(pe)) if pe != 0 else None
        yoy_kg = ((ck - pk) / abs(pk)) if pk != 0 else None
        share = (delta / group_delta) if group_delta != 0 else None
        out.append({
            "reporter": r,
            "current_eur": ce,
            "prior_eur": pe,
            "delta_eur": delta,
            "yoy_pct": yoy,
            "current_kg": ck,
            "prior_kg": pk,
            "yoy_pct_kg": yoy_kg,
            "share_of_group_delta_pct": share,
        })
    out.sort(key=lambda d: abs(d["delta_eur"]), reverse=True)
    return out[:limit]


def _months_back(period: date, n: int) -> date:
    """Subtract n months from a first-of-month date."""
    total = period.year * 12 + (period.month - 1) - n
    return date(total // 12, total % 12 + 1, 1)


def detect_hs_group_yoy(
    group_names: list[str] | None = None,
    yoy_threshold_pct: float = 0.0,
    flow: int = 1,
    low_base_threshold_eur: float = LOW_BASE_THRESHOLD_EUR,
    comparison_scope: str = COMPARISON_SCOPE_DEFAULT,
) -> dict[str, int]:
    """For each (hs_group, period_t) where 24 months of history exist, compute:
        current_12mo  = sum(value_eur) for periods [t-11 .. t]
        prior_12mo    = sum(value_eur) for periods [t-23 .. t-12]
        yoy_pct       = (current_12mo - prior_12mo) / abs(prior_12mo)
    Emit a finding when |yoy_pct| >= yoy_threshold_pct. Default 0.0 means emit
    one finding per (group, period) — useful for a 'current state' snapshot.

    `flow`: 1 = EU imports from China (default — the 'is China selling more X
    to Europe' question); 2 = EU exports to China (the 'is Europe selling more
    X to China' question, e.g. for the 'EU pork to China declining' angle).

    The Chinese-trade partner set is fixed at CN+HK+MO (see EUROSTAT_PARTNERS);
    the multi_partner_sum caveat is universal and lives in the methodology
    footer, not per-finding.

    Returns counts: {'emitted', 'skipped_insufficient_history', 'skipped_below_threshold', 'skipped_zero_prior'}.
    """
    if flow not in (1, 2):
        raise ValueError(f"flow must be 1 (import) or 2 (export); got {flow}")
    if comparison_scope not in VALID_COMPARISON_SCOPES:
        raise ValueError(
            f"comparison_scope must be one of {VALID_COMPARISON_SCOPES}; got {comparison_scope!r}"
        )
    partners: tuple[str, ...] = EUROSTAT_PARTNERS
    sources = COMPARISON_SCOPE_SOURCES[comparison_scope]

    # Combined-scope guard: only sum a period the combined (eu_27_plus_uk) scope
    # if EVERY source has published it. Without this, a month one source lags on
    # (HMRC trailing Eurostat — the 2026-03 case) is summed half-sourced and
    # labelled complete. Coverage is group-independent, so this is computed once
    # here rather than per group; single-source scopes skip it (no-op filter).
    aligned_periods: set[date] | None = None
    if len(sources) > 1:
        coverage = {src: _source_published_periods(flow, partners, src) for src in sources}
        aligned_periods = _coverage_aligned_periods(coverage)

    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_insufficient_history": 0,
        "skipped_below_threshold": 0, "skipped_zero_prior": 0,
    }

    groups = _list_hs_groups(group_names)
    if not groups:
        return counts

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (HS_GROUP_TREND_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for group in groups:
            # Sum per-period totals across the configured comparison sources.
            # For eu_27_plus_uk we add EU-27 + UK rows per period; per-period
            # tuple shape (period, eur, kg, n_raw, eur_with_kg) matches the
            # single-source return type so downstream YoY logic is unchanged.
            per_period: dict[date, list[float | int]] = {}
            for src in sources:
                for (p, eur, kg, n, ek) in _hs_group_per_period_totals(
                    group.hs_patterns, flow=flow, partners=partners, source=src,
                ):
                    if p not in per_period:
                        per_period[p] = [0.0, 0.0, 0, 0.0]
                    per_period[p][0] += eur
                    per_period[p][1] += kg
                    per_period[p][2] += n
                    per_period[p][3] += ek
            # Drop any period not present in every source's coverage so the
            # combined scope never ships a half-sourced month (see
            # `_coverage_aligned_periods`). None => single-source scope, keep all.
            series = [
                (p, *per_period[p])
                for p in sorted(per_period)
                if aligned_periods is None or p in aligned_periods
            ]
            eur_by_period: dict[date, float] = {p: e for p, e, _, _, _ in series}
            kg_by_period:  dict[date, float] = {p: k for p, _, k, _, _ in series}
            n_by_period:   dict[date, int]   = {p: n for p, _, _, n, _ in series}
            # Per-period: how much of value_eur was backed by an actual kg
            # measurement. Groups dominated by pieces/litres have low coverage.
            eur_with_kg_by_period: dict[date, float] = {
                p: ek for p, _, _, _, ek in series
            }
            if not series:
                counts["skipped_insufficient_history"] += 1
                continue

            periods_sorted = sorted(eur_by_period.keys())

            # Walk possible 'current month' anchors. Need 24 months ending at t.
            for t in periods_sorted:
                start_curr = _months_back(t, 11)
                end_curr   = t
                start_prior = _months_back(t, 23)
                end_prior   = _months_back(t, 12)

                # Phase 2.7: allow up to 1 missing month per window. The
                # most-recent Eurostat month often lags publication by 6-8
                # weeks; if we required all 24 months strictly we'd skip
                # every "close to current" window. Compromise: tolerate 1
                # gap, sum what's there, and tag the finding with a
                # `partial_window` caveat. 2+ gaps still skip.
                want = []
                p = start_prior
                while p <= end_curr:
                    want.append(p)
                    p = _months_back(p, -1)
                want_curr = [p for p in want if start_curr <= p <= end_curr]
                want_prior = [p for p in want if start_prior <= p <= end_prior]
                missing_curr = [p for p in want_curr if p not in eur_by_period]
                missing_prior = [p for p in want_prior if p not in eur_by_period]
                missing_total = len(missing_curr) + len(missing_prior)
                if missing_total > 1:
                    counts["skipped_insufficient_history"] += 1
                    continue
                partial_window = missing_total == 1

                current_eur = sum(eur_by_period[p] for p in want_curr if p in eur_by_period)
                prior_eur   = sum(eur_by_period[p] for p in want_prior if p in eur_by_period)
                current_kg  = sum(kg_by_period[p]  for p in want_curr if p in kg_by_period)
                prior_kg    = sum(kg_by_period[p]  for p in want_prior if p in kg_by_period)
                # kg coverage over the current rolling window: fraction of
                # value_eur backed by an actual kg measurement. Below the
                # threshold (default 80%) the unit-price decomposition is
                # suppressed downstream — see _insert_hs_group_yoy_finding.
                current_eur_with_kg = sum(
                    eur_with_kg_by_period[p] for p in want_curr
                    if p in eur_with_kg_by_period
                )
                kg_coverage_pct = (current_eur_with_kg / current_eur) if current_eur else 0.0

                if prior_eur == 0:
                    counts["skipped_zero_prior"] += 1
                    continue
                yoy_pct_eur = (current_eur - prior_eur) / abs(prior_eur)
                yoy_pct_kg  = ((current_kg - prior_kg) / abs(prior_kg)) if prior_kg else None

                # Single-month and 2-month-cumulative YoY (Phase 6.10).
                # Soapbox routinely quotes "Feb 2026 vs Feb 2025" or
                # "Jan-Feb 2026 vs Jan-Feb 2025" — single-period operators
                # rather than 12mo rolling. Compute them here so each
                # hs_group_yoy finding carries both views; the brief / xlsx
                # can render either depending on editorial register.
                #
                # end_prior is exactly 12 months before end_curr (set by the
                # 12mo window math above). So single-month YoY is
                # eur_by_period[end_curr] vs eur_by_period[end_prior];
                # 2-month-cumulative YoY is the last two months of each
                # window. Either becomes None if its period is missing —
                # we don't impute.
                def _yoy_or_none(c: float, p: float) -> float | None:
                    return ((c - p) / abs(p)) if (p is not None and p != 0) else None

                sm_curr_eur = eur_by_period.get(end_curr)
                sm_prior_eur = eur_by_period.get(end_prior)
                sm_curr_kg = kg_by_period.get(end_curr)
                sm_prior_kg = kg_by_period.get(end_prior)
                single_month: dict[str, Any] = {
                    "current_period": end_curr.isoformat(),
                    "prior_period": end_prior.isoformat(),
                    "current_eur": sm_curr_eur,
                    "prior_eur": sm_prior_eur,
                    "current_kg": sm_curr_kg,
                    "prior_kg": sm_prior_kg,
                    "yoy_pct": _yoy_or_none(sm_curr_eur, sm_prior_eur),
                    "yoy_pct_kg": _yoy_or_none(sm_curr_kg, sm_prior_kg),
                }

                # 2-month cumulative: end_curr + the month before, vs
                # end_prior + the month before that. want_curr[-2:] is the
                # last two months in the current window by construction;
                # likewise want_prior[-2:].
                last2_curr = want_curr[-2:] if len(want_curr) >= 2 else []
                last2_prior = want_prior[-2:] if len(want_prior) >= 2 else []
                t2_curr_eur = sum(eur_by_period.get(p, 0) for p in last2_curr) if last2_curr else None
                t2_prior_eur = sum(eur_by_period.get(p, 0) for p in last2_prior) if last2_prior else None
                t2_curr_kg = sum(kg_by_period.get(p, 0) for p in last2_curr) if last2_curr else None
                t2_prior_kg = sum(kg_by_period.get(p, 0) for p in last2_prior) if last2_prior else None
                two_month_cumulative: dict[str, Any] = {
                    "current_periods": [p.isoformat() for p in last2_curr],
                    "prior_periods": [p.isoformat() for p in last2_prior],
                    "current_eur": t2_curr_eur,
                    "prior_eur": t2_prior_eur,
                    "current_kg": t2_curr_kg,
                    "prior_kg": t2_prior_kg,
                    "yoy_pct": _yoy_or_none(t2_curr_eur, t2_prior_eur),
                    "yoy_pct_kg": _yoy_or_none(t2_curr_kg, t2_prior_kg),
                }

                # Keep the threshold gating on the EUR YoY (the editorial-relevance
                # signal). Even if kg YoY is small, big EUR moves matter.
                if abs(yoy_pct_eur) < yoy_threshold_pct:
                    counts["skipped_below_threshold"] += 1
                    continue

                # For top_cn8s, sum across configured sources too.
                top_cn8s_by_code: dict[str, dict] = {}
                for src in sources:
                    for c in _hs_group_top_cn8s(
                        group.hs_patterns, start_curr, end_curr,
                        flow=flow, partners=partners, source=src,
                    ):
                        existing = top_cn8s_by_code.get(c["hs_code"])
                        if existing is None:
                            top_cn8s_by_code[c["hs_code"]] = dict(c)
                        else:
                            existing["total_eur"] += c["total_eur"]
                            existing["total_kg"] += c["total_kg"]
                            existing["n_raw"] += c["n_raw"]
                top_cn8s = sorted(top_cn8s_by_code.values(), key=lambda c: -c["total_eur"])[:10]

                # Per-reporter breakdown (Phase 6.11): sums each reporter's
                # current vs prior 12mo windows, ranks by |delta_eur|, attaches
                # share-of-group-delta. Surfaces "Germany alone accounts for
                # 66% of the EU-wide drop" story shapes (Soapbox A5.6, A4.5).
                per_reporter_breakdown = _build_per_reporter_breakdown(
                    group.hs_patterns, flow, partners, sources,
                    start_curr, end_curr, start_prior, end_prior,
                    group_current_eur=current_eur,
                    group_prior_eur=prior_eur,
                )

                low_base = (
                    current_eur < low_base_threshold_eur
                    or prior_eur < low_base_threshold_eur
                )
                action = _insert_hs_group_yoy_finding(
                    analysis_run_id, group, t, start_curr, end_curr,
                    start_prior, end_prior,
                    current_eur, prior_eur, yoy_pct_eur,
                    current_kg,  prior_kg,  yoy_pct_kg,
                    series, top_cn8s, per_reporter_breakdown, n_by_period,
                    kg_coverage_pct=kg_coverage_pct,
                    flow=flow, low_base=low_base,
                    low_base_threshold_eur=low_base_threshold_eur,
                    partial_window=partial_window,
                    missing_curr=missing_curr,
                    missing_prior=missing_prior,
                    partners=partners,
                    comparison_scope=comparison_scope,
                    single_month=single_month,
                    two_month_cumulative=two_month_cumulative,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("HS-group trend analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise

    return counts


KG_COVERAGE_DECOMPOSITION_THRESHOLD = 0.80
"""Below this fraction of value_eur backed by an actual kg value, the unit-
price decomposition is suppressed (NULL in detail.totals + body annotation
+ low_kg_coverage caveat). Phase 1.5 of dev_notes/history.md."""


def _insert_hs_group_yoy_finding(
    analysis_run_id: int,
    group: _HsGroup,
    anchor_period: date,
    start_curr: date,
    end_curr: date,
    start_prior: date,
    end_prior: date,
    current_eur: float,
    prior_eur: float,
    yoy_pct_eur: float,
    current_kg: float,
    prior_kg: float,
    yoy_pct_kg: float | None,
    series: list[tuple[date, float, float, int, float]],
    top_cn8s: list[dict],
    per_reporter_breakdown: list[dict],
    n_obs_by_period: dict[date, int],
    kg_coverage_pct: float = 1.0,
    flow: int = 1,
    low_base: bool = False,
    low_base_threshold_eur: float = LOW_BASE_THRESHOLD_EUR,
    partial_window: bool = False,
    missing_curr: list[date] | None = None,
    missing_prior: list[date] | None = None,
    partners: tuple[str, ...] | list[str] = EUROSTAT_PARTNERS,
    comparison_scope: str = COMPARISON_SCOPE_DEFAULT,
    single_month: dict[str, Any] | None = None,
    two_month_cumulative: dict[str, Any] | None = None,
) -> findings_io.EmitAction:
    direction = "up" if yoy_pct_eur > 0 else "down"
    kg_yoy_str = f"{yoy_pct_kg*100:+.1f}%" if yoy_pct_kg is not None else "n/a"
    # Reporter-side label depends on scope (editorial framing for the journalist).
    if comparison_scope == "eu_27":
        reporter_label = "EU imports from CN" if flow == 1 else "EU exports to CN"
    elif comparison_scope == "uk":
        reporter_label = "UK imports from CN" if flow == 1 else "UK exports to CN"
    else:  # eu_27_plus_uk
        reporter_label = "EU+UK imports from CN" if flow == 1 else "EU+UK exports to CN"
    flow_label = reporter_label
    flow_subkind_suffix = "" if flow == 1 else "_export"
    scope_subkind_suffix = COMPARISON_SCOPE_SUBKIND_SUFFIX[comparison_scope]
    low_base_marker = " ⚠ low-base" if low_base else ""
    # Phase 1.5: only compute and report unit prices when kg coverage is
    # high enough that eur/kg is editorially meaningful. For groups dominated
    # by pieces (machine tools, EV cars) or litres (beverages), kg coverage
    # is sparse and the decomposition is misleading.
    decomposition_suppressed = kg_coverage_pct < KG_COVERAGE_DECOMPOSITION_THRESHOLD
    if decomposition_suppressed:
        unit_price_curr = None
        unit_price_prior = None
        unit_price_pct = None
    else:
        unit_price_curr = (current_eur / current_kg) if current_kg else None
        unit_price_prior = (prior_eur / prior_kg) if prior_kg else None
        unit_price_pct = (
            ((unit_price_curr - unit_price_prior) / abs(unit_price_prior))
            if unit_price_curr is not None and unit_price_prior is not None and unit_price_prior != 0
            else None
        )

    title = (
        f"Component trend ({flow_label}): {group.name}, rolling 12mo to {end_curr.strftime('%Y-%m')}: "
        f"€{current_eur/1e9:,.2f}B ({yoy_pct_eur*100:+.1f}% {direction} value, "
        f"{kg_yoy_str} kg){low_base_marker}"
    )

    # Decompose value change into volume × price effects so the "is it shipping
    # more or just charging more" question is answerable inline.
    body_lines = [
        f"Group: {group.name}",
        f"Definition: HS-CN8 codes matching {group.hs_patterns}",
        "",
        f"Rolling 12 months ending {end_curr.strftime('%Y-%m')}:",
        f"  Value:    €{current_eur:,.0f} ({yoy_pct_eur*100:+.2f}% YoY vs €{prior_eur:,.0f})",
        f"  Quantity: {current_kg:,.0f} kg ({kg_yoy_str} YoY vs {prior_kg:,.0f} kg)",
    ]
    if decomposition_suppressed:
        body_lines.append(
            f"  Unit price (€/kg): SUPPRESSED — only {kg_coverage_pct*100:.0f}% of "
            f"value_eur in this group is backed by a non-zero kg measurement "
            f"(threshold {KG_COVERAGE_DECOMPOSITION_THRESHOLD*100:.0f}%). The group is "
            f"dominated by HS codes whose primary unit is something other than kg "
            f"(pieces, litres, etc.); a unit price computed as eur/kg over the "
            f"subset that did report kg would be misleading. The volume- vs. "
            f"price-driven decomposition is therefore omitted. See caveat "
            f"'low_kg_coverage'."
        )
    elif unit_price_curr is not None and unit_price_prior is not None:
        body_lines.append(
            f"  Unit price: €{unit_price_curr:,.4f}/kg current vs €{unit_price_prior:,.4f}/kg prior"
            f" ({unit_price_pct*100:+.2f}% change)"
        )
        body_lines.append(
            f"  kg coverage in current 12mo: {kg_coverage_pct*100:.0f}% of value_eur."
        )
        if abs(yoy_pct_eur) > 0.01 and unit_price_pct is not None:
            # Decomposition note — this is what tells the journalist
            # whether a value rise is volume-driven or price-driven.
            volume_share = (yoy_pct_kg / yoy_pct_eur) if yoy_pct_kg is not None and yoy_pct_eur else None
            if volume_share is not None:
                body_lines.append(
                    f"  Decomposition: {'volume' if abs(volume_share) > 0.5 else 'price'}-driven "
                    f"(kg YoY contributes ~{volume_share*100:.0f}% of value YoY)."
                )
    body_lines.append("")
    body_lines.append("Top 5 contributing HS-CN8 codes in the rolling 12mo window:")
    for c in top_cn8s[:5]:
        unit_str = (
            f" (€{c['total_eur']/c['total_kg']:,.2f}/kg)" if c.get("total_kg") else ""
        )
        body_lines.append(f"  {c['hs_code']}: €{c['total_eur']:,.0f}, {c['total_kg']:,.0f} kg{unit_str}")
    body_lines.append("")
    body_lines.append(
        "Top 5 reporter contributions to the 12mo YoY (current 12mo vs prior 12mo):"
    )
    for r in per_reporter_breakdown[:5]:
        yoy_str = (
            f"{r['yoy_pct']*100:+.1f}% YoY" if r["yoy_pct"] is not None
            else "YoY n/a"
        )
        share_str = (
            f", {r['share_of_group_delta_pct']*100:+.0f}% of group's delta"
            if r["share_of_group_delta_pct"] is not None else ""
        )
        body_lines.append(
            f"  {r['reporter']}: €{r['current_eur']:,.0f} current "
            f"vs €{r['prior_eur']:,.0f} prior ({yoy_str}{share_str})"
        )
    body_lines.append("")
    body_lines.append(
        "Unit prices computed as value/kg from raw rows. Methodological caveats "
        "that apply to every hs_group_yoy finding (cif_fob, currency_timing, "
        "classification_drift, eurostat_stat_procedure_mix, multi_partner_sum, "
        "cn8_revision) are documented once in the briefing pack methodology footer."
    )
    if low_base:
        body_lines.append("")
        body_lines.append(
            f"⚠ LOW-BASE FLAG: prior 12mo €{prior_eur:,.0f} (or current €{current_eur:,.0f}) "
            f"is below the €{low_base_threshold_eur:,.0f} threshold. The {yoy_pct_eur*100:+.1f}% "
            f"figure rests on a small denominator — interpret alongside the absolute figures "
            f"and consider whether a single shipment or a niche reclassification could have "
            f"driven the apparent change. See caveat 'low_base_effect'."
        )

    # Per-finding caveats: only what varies. Universal hs_group_yoy caveats
    # (cif_fob, currency_timing, classification_drift,
    # eurostat_stat_procedure_mix, multi_partner_sum, cn8_revision) render
    # once in the brief footer. cn8_revision is universal because the
    # analyser's 24-month window always spans at least one CN8 revision
    # boundary (Eurostat revises annually each January).
    caveat_codes: list[str] = []
    if low_base:
        caveat_codes.append("low_base_effect")
    if decomposition_suppressed:
        caveat_codes.append("low_kg_coverage")
    if partial_window:
        # Phase 2.7: window has 1 missing month. Sums are incomplete; YoY
        # comparison is on partial data. Editorially we keep the finding
        # rather than dropping signal, but a journalist quoting the % must
        # weigh the partial-window caveat.
        caveat_codes.append("partial_window")
        body_lines.append("")
        missing_strs = ", ".join(
            d.strftime("%Y-%m") for d in (missing_curr or []) + (missing_prior or [])
        )
        body_lines.append(
            f"⚠ PARTIAL WINDOW: 1 month is missing from this 24-month window "
            f"({missing_strs}). The current/prior totals sum what's there; "
            f"the YoY comparison is therefore on partial data. The most-recent "
            f"Eurostat month often lags publication by 6-8 weeks — re-check the "
            f"finding once that month has been ingested. See caveat 'partial_window'."
        )

    partner_list = list(partners)
    if comparison_scope == "eu_27_plus_uk":
        # Cross-source sum: Eurostat (EUR-native) + HMRC (GBP→EUR via period
        # FX). The two sources have different threshold rules, suppression
        # policies, and revision cycles; direct addition is a useful editorial
        # approximation but the journalist should know.
        caveat_codes.append("cross_source_sum")

    sources_used = list(COMPARISON_SCOPE_SOURCES[comparison_scope])
    detail = {
        "method": "hs_group_yoy_v11_per_reporter_breakdown",
        "method_query": {
            "sources": sources_used,
            "comparison_scope": comparison_scope,
            "flow": flow,
            "partners": partner_list,
            "flow_label": flow_label,
            "hs_patterns": group.hs_patterns,
            "rolling_window_months": 12,
        },
        "group": {
            "id": group.id, "name": group.name, "description": group.description,
            "hs_patterns": group.hs_patterns,
        },
        "windows": {
            "current_start": start_curr.isoformat(), "current_end": end_curr.isoformat(),
            "prior_start": start_prior.isoformat(), "prior_end": end_prior.isoformat(),
        },
        "totals": {
            "current_12mo_eur": current_eur,
            "prior_12mo_eur": prior_eur,
            "delta_eur": current_eur - prior_eur,
            "yoy_pct": yoy_pct_eur,
            "current_12mo_kg": current_kg,
            "prior_12mo_kg": prior_kg,
            "delta_kg": current_kg - prior_kg,
            "yoy_pct_kg": yoy_pct_kg,
            "current_unit_price_eur_per_kg": unit_price_curr,
            "prior_unit_price_eur_per_kg": unit_price_prior,
            "unit_price_pct_change": unit_price_pct,
            "kg_coverage_pct": kg_coverage_pct,
            "kg_coverage_threshold": KG_COVERAGE_DECOMPOSITION_THRESHOLD,
            "decomposition_suppressed": decomposition_suppressed,
            "low_base": low_base,
            "low_base_threshold_eur": low_base_threshold_eur,
            # Phase 2.7
            "partial_window": partial_window,
            "missing_months_current": [d.isoformat() for d in (missing_curr or [])],
            "missing_months_prior": [d.isoformat() for d in (missing_prior or [])],
            "n_months_used_current": 12 - len(missing_curr or []),
            "n_months_used_prior": 12 - len(missing_prior or []),
            # Phase 6.10: single-month and 2-month-cumulative YoY views,
            # for editorial registers that quote a single recent month
            # (Soapbox: "Feb 2026 EU-CN exports -16.2% YoY") or the latest
            # 2-month cumulative (Soapbox: "Jan-Feb 2026 -11% YoY") rather
            # than the 12mo rolling default. Either yoy_pct is None when
            # the underlying period is missing — we don't impute.
            "single_month": single_month,
            "two_month_cumulative": two_month_cumulative,
        },
        "monthly_series": [
            {"period": p.isoformat(), "value_eur": e, "quantity_kg": k,
             "unit_price_eur_per_kg": (e / k) if k else None,
             "n_raw_rows": n_obs_by_period.get(p, 0)}
            for (p, e, k, _, _) in series
            if start_prior <= p <= end_curr
        ],
        "top_cn8_codes_in_current_12mo": top_cn8s,
        # Phase 6.11: per-reporter breakdown with current/prior totals,
        # delta, YoY, and share-of-group-delta. Surfaces "Germany alone
        # accounts for 66% of the EU-wide drop" story shapes (Soapbox
        # A5.6, A4.5). Capped at the top 10 reporters by |delta_eur|;
        # for the `uk` scope it carries a single GB entry.
        "per_reporter_breakdown": per_reporter_breakdown,
        "caveat_codes": caveat_codes,
    }
    # Score reflects EUR YoY (the editorial-comparable signal across groups).
    score = abs(yoy_pct_eur)

    # Subkind layout (Phase 6.1d): 'hs_group_yoy{scope_suffix}{flow_suffix}'.
    # scope_suffix is '' for eu_27 (default, backward-compatible), '_uk', or
    # '_combined'. flow_suffix is '' for imports (flow=1), '_export' for
    # flow=2. Examples: hs_group_yoy / hs_group_yoy_export / hs_group_yoy_uk
    # / hs_group_yoy_uk_export / hs_group_yoy_combined / hs_group_yoy_combined_export.
    subkind = f"hs_group_yoy{scope_subkind_suffix}{flow_subkind_suffix}"
    current_end_yyyymm = end_curr.strftime("%Y-%m")
    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_hs_group_yoy(group.id, current_end_yyyymm),
            # Editorially-meaningful values: the headline numbers a journalist
            # would notice if they shifted. Top-N CN8 / reporter lists and the
            # full monthly_series live in `detail` but aren't part of the
            # signature — they shift constantly without the *story* changing.
            # `method` included so version bumps propagate.
            value_fields={
                "method": detail["method"],
                "yoy_pct": round(yoy_pct_eur, 6) if yoy_pct_eur is not None else None,
                "current_eur": round(current_eur, 2),
                "prior_eur": round(prior_eur, 2),
                "yoy_pct_kg": round(yoy_pct_kg, 6) if yoy_pct_kg is not None else None,
                "current_kg": round(current_kg, 2) if current_kg is not None else None,
                "unit_price_pct": round(unit_price_pct, 6) if unit_price_pct is not None else None,
                "low_base": low_base,
            },
            hs_group_ids=[group.id],
            score=score,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


# =============================================================================
# CN8 "biggest mover" — single-product movers within the watched HS prefixes.
# =============================================================================
# Finer than the ~46 displayed hs_groups: a product the group aggregation masks.
# Option A of the roadmap "Biggest mover KPI" (the stepping stone to the Option-B
# blind-spot radar). The card (report_builder._biggest_mover_indicator) picks the
# headline one, preferring codes whose parent group isn't already a Standout
# mover. Gates are load-bearing — see the data look in the roadmap entry.


def _cn8_mover_gates(
    series: dict[date, float], latest: date,
    min_window_eur: float, min_yoy_abs: float,
) -> dict[str, Any] | None:
    """Apply the five gates to one CN8 code's monthly value_eur series.
    Returns the computed window stats if it qualifies as a robust mover at
    `latest`, else None. See CN8_MOVER_* constants for the thresholds."""

    def window(anchor: date) -> dict[str, Any] | None:
        cur_w = [_months_back(anchor, i) for i in range(12)]       # anchor..-11
        pri_w = [_months_back(anchor, i) for i in range(12, 24)]   # -12..-23
        cur_present = {p: series[p] for p in cur_w if p in series}
        pri_present = {p: series[p] for p in pri_w if p in series}
        if (len(cur_present) < CN8_MOVER_MIN_MONTHS_PER_WINDOW
                or len(pri_present) < CN8_MOVER_MIN_MONTHS_PER_WINDOW):
            return None
        cur_eur, pri_eur = sum(cur_present.values()), sum(pri_present.values())
        if pri_eur <= 0:
            return None
        return {"cur_eur": cur_eur, "pri_eur": pri_eur,
                "yoy": (cur_eur - pri_eur) / pri_eur,
                "cur_months": cur_present, "pri_months": pri_present}

    w0 = window(latest)
    if w0 is None:
        return None
    # (1) both-sides value floor + (2) magnitude.
    if w0["cur_eur"] < min_window_eur or w0["pri_eur"] < min_window_eur:
        return None
    if abs(w0["yoy"]) < min_yoy_abs:
        return None
    rising = w0["yoy"] > 0
    # (4) persistence: same-direction & elevated across the last N anchors.
    anchor_yoys: list[float] = []
    for a in (_months_back(latest, i) for i in range(CN8_MOVER_PERSIST_ANCHORS)):
        wa = window(a)
        if wa is None:
            return None
        anchor_yoys.append(wa["yoy"])
        if (wa["yoy"] > 0) != rising or abs(wa["yoy"]) < CN8_MOVER_PERSIST_MIN_ABS:
            return None
    # (5) leave-one-out: drop the largest month from the window that most
    # flatters the move (current for a rise, prior baseline for a fall).
    if rising:
        loo_cur = w0["cur_eur"] - max(w0["cur_months"].values())
        loo_yoy = (loo_cur - w0["pri_eur"]) / w0["pri_eur"]
        if loo_yoy < CN8_MOVER_LOO_MIN_ABS:
            return None
    else:
        loo_pri = w0["pri_eur"] - max(w0["pri_months"].values())
        if loo_pri <= 0:
            return None
        loo_yoy = (w0["cur_eur"] - loo_pri) / loo_pri
        if loo_yoy > -CN8_MOVER_LOO_MIN_ABS:
            return None
    return {"anchor": latest, "current_eur": w0["cur_eur"],
            "prior_eur": w0["pri_eur"], "yoy_pct": w0["yoy"],
            "anchor_yoys": anchor_yoys, "loo_yoy": loo_yoy,
            "cur_months": w0["cur_months"], "pri_months": w0["pri_months"]}


def _insert_cn8_mover_finding(
    analysis_run_id: int, code: str, desc: dict[str, str],
    res: dict[str, Any], kg_series: dict[date, float],
    parents: list[_HsGroup], flow: int, min_window_eur: float,
) -> findings_io.EmitAction:
    anchor = res["anchor"]
    yoy = res["yoy_pct"]
    direction = "up" if yoy > 0 else "down"
    label = desc.get("short") or code
    full = desc.get("full") or ""
    end_yyyymm = anchor.strftime("%Y-%m")
    current_kg = sum(kg_series.get(p, 0.0) for p in res["cur_months"])
    parent_names = [g.name for g in parents]
    title = (
        f"Single-product mover (EU imports from CN): {code} {label} — "
        f"rolling 12mo to {end_yyyymm}: €{res['current_eur']/1e6:,.1f}M "
        f"({yoy*100:+.1f}% {direction} value)"
    )
    body_lines = [f"CN8 {code}: {label}"]
    if full and full != label:
        body_lines.append(f"Full denomination: {full}")
    body_lines += [
        "",
        f"EU-27 imports from CN+HK+MO, rolling 12 months to {end_yyyymm}:",
        f"  Value: €{res['current_eur']:,.0f} ({yoy*100:+.2f}% YoY vs €{res['prior_eur']:,.0f})",
        "  Persistence: YoY "
        + ", ".join(f"{y*100:+.0f}%" for y in res["anchor_yoys"])
        + f" over the last {CN8_MOVER_PERSIST_ANCHORS} anchors (most recent first).",
        f"  Leave-one-out YoY (largest month dropped): {res['loo_yoy']*100:+.1f}%.",
        (f"  Parent group(s): {', '.join(parent_names)}." if parent_names
         else "  Not in any displayed group — outside the watchlist."),
        "",
        "A single-product (CN8) mover within the watched HS prefixes — finer "
        "than the displayed groups; a 'worth a look' cue, not a headline-grade "
        "finding.",
    ]
    months = sorted(set(res["cur_months"]) | set(res["pri_months"]))
    detail = {
        "method": "cn8_yoy_mover_v1",
        "method_query": {
            "source": "eurostat", "flow": flow,
            "partners": list(EUROSTAT_PARTNERS),
            "rolling_window_months": 12, "min_window_eur": min_window_eur,
        },
        "product": {"cn8": code, "label_short": label, "denomination": full},
        "windows": {
            "current_start": _months_back(anchor, 11).isoformat(),
            "current_end": anchor.isoformat(),
            "prior_start": _months_back(anchor, 23).isoformat(),
            "prior_end": _months_back(anchor, 12).isoformat(),
        },
        "totals": {
            "current_12mo_eur": res["current_eur"],
            "prior_12mo_eur": res["prior_eur"],
            "delta_eur": res["current_eur"] - res["prior_eur"],
            "yoy_pct": yoy,
            "current_12mo_kg": current_kg,
            "low_base": False,  # both windows clear the floor by construction
        },
        "persistence": {
            "anchors": CN8_MOVER_PERSIST_ANCHORS,
            "anchor_yoys": res["anchor_yoys"],   # most-recent first
            "min_abs": CN8_MOVER_PERSIST_MIN_ABS,
        },
        "leave_one_out": {"yoy": res["loo_yoy"], "min_abs": CN8_MOVER_LOO_MIN_ABS},
        "parent_groups": parent_names,
        "monthly_series": [
            {"period": p.isoformat(),
             "value_eur": res["cur_months"].get(p) or res["pri_months"].get(p)}
            for p in months
        ],
        "caveat_codes": [],
    }
    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind="cn8_yoy_mover",
            natural_key=findings_io.nk_cn8_yoy_mover(code, end_yyyymm),
            value_fields={
                "method": "cn8_yoy_mover_v1", "cn8": code,
                "yoy_pct": round(yoy, 6),
                "current_eur": round(res["current_eur"], 2),
                "prior_eur": round(res["prior_eur"], 2),
            },
            hs_group_ids=[g.id for g in parents] or None,
            score=abs(yoy),
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


def detect_cn8_biggest_mover(
    flow: int = 1,
    min_window_eur: float = CN8_MOVER_MIN_WINDOW_EUR,
    min_yoy_abs: float = CN8_MOVER_MIN_YOY_ABS,
) -> dict[str, int]:
    """Emit a `cn8_yoy_mover` finding for every single CN8 product that is a
    *robust* 12-month YoY mover within the watched HS prefixes (flow=1, EU-27
    imports from CN+HK+MO). The watched prefixes are exactly what we ingest, so
    "everything" here = every CN8 beneath the watched chapters — finer than the
    displayed groups, but not (yet) the out-of-watchlist blind spots (Option B).

    Gates (CN8_MOVER_* constants): (1) both current & prior 12mo ≥ floor,
    (2) |YoY| ≥ threshold, (3) ≥N months per window, (4) same-direction &
    elevated across the last 3 rolling anchors, (5) survives leave-one-out of
    the largest month. Append-only / idempotent via the (code, anchor)
    natural key. Imports only in v1 (exports → a later `_export` subkind)."""
    if flow != 1:
        raise ValueError("detect_cn8_biggest_mover: only flow=1 (imports) in v1")
    import classifications

    counts = {"emitted": 0, "inserted_new": 0, "confirmed_existing": 0,
              "superseded": 0, "candidates": 0, "skipped_gated": 0}
    groups = _list_hs_groups()
    prefixes = sorted({
        (p[:-1] if p.endswith("%") else p)
        for g in groups for p in g.hs_patterns
    } - {"000TOTAL"})
    if not prefixes:
        return counts

    like = " OR ".join(["product_nc LIKE %s"] * len(prefixes))
    with _conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT MAX(period) FROM eurostat_raw_rows WHERE flow=%s", (flow,))
        latest = cur.fetchone()[0]
        if latest is None:
            return counts
        cur.execute(
            f"""SELECT product_nc, period,
                       SUM(value_eur) AS eur, SUM(quantity_kg) AS kg
                  FROM eurostat_raw_rows
                 WHERE flow = %s AND partner = ANY(%s) AND reporter <> ALL(%s)
                   AND product_nc <> '000TOTAL'
                   AND ({like})
                   AND period > (%s::date - INTERVAL '26 months')
              GROUP BY product_nc, period""",
            (flow, list(EUROSTAT_PARTNERS), list(EU27_EXCLUDE_REPORTERS),
             *[p + "%" for p in prefixes], latest),
        )
        rows = cur.fetchall()
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s,'running') RETURNING id",
            (CN8_MOVER_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    eur_by_code: dict[str, dict[date, float]] = {}
    kg_by_code: dict[str, dict[date, float]] = {}
    for code, p, e, k in rows:
        eur_by_code.setdefault(code, {})[p] = float(e or 0.0)
        kg_by_code.setdefault(code, {})[p] = float(k or 0.0)

    try:
        desc = classifications.cn8_description_lookup()
        for code, series in eur_by_code.items():
            res = _cn8_mover_gates(series, latest, min_window_eur, min_yoy_abs)
            if res is None:
                counts["skipped_gated"] += 1
                continue
            counts["candidates"] += 1
            parents = [
                g for g in groups
                if any(code.startswith(pat[:-1] if pat.endswith("%") else pat)
                       for pat in g.hs_patterns)
            ]
            action = _insert_cn8_mover_finding(
                analysis_run_id, code, desc.get(code, {}), res,
                kg_by_code.get(code, {}), parents, flow, min_window_eur,
            )
            _tally(counts, action)
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("CN8 biggest-mover analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


# =============================================================================
# Trajectory-shape classification of the HS-group YoY series.
# =============================================================================
# A single per-window YoY says "+16.9%". A trajectory says "U-shape recovery,
# decelerating from +48% peak in Jul 2025." The latter is the framing a
# journalist actually writes; this analyser reads existing hs_group_yoy
# findings, classifies the shape, and emits one 'hs_group_trajectory' finding
# per group with the supporting feature stats.

# Shape vocabulary. Each is human-readable and journalist-citable.
SHAPE_LABELS = {
    "flat":                  "flat",
    "rising":                "sustained rising",
    "rising_accelerating":   "rising, accelerating",
    "rising_decelerating":   "rising, decelerating",
    "falling":               "sustained falling",
    "falling_accelerating":  "falling, accelerating",
    "falling_decelerating":  "falling, decelerating",
    "u_recovery":            "U-shape recovery (was falling, now rising)",
    "inverse_u_peak":        "peak-and-fall (was rising, now falling)",
    "dip_recovery":          "dip-and-recovery (was rising, dipped, now rising again)",
    "failed_recovery":       "failed recovery (was falling, briefly rose, now falling again)",
    "volatile":              "volatile (multiple direction changes)",
    "insufficient_data":     "insufficient data to classify",
}

# Thresholds — tuned for our scale of YoY values (typically -0.5..+1.0).
# These are conservative defaults; explained explicitly in the finding body
# so a journalist can see why a series was/wasn't classified a given way.
TRAJECTORY_FLAT_MEAN_ABS_YOY = 0.02   # mean |YoY| < 2% → flat
TRAJECTORY_FLAT_STDEV = 0.05          #   AND stdev < 5%
TRAJECTORY_SLOPE_SIGNIFICANT = 0.005  # |slope| > 0.5pp/window → meaningful direction in YoY
TRAJECTORY_MIN_WINDOWS = 6            # fewer than this can't classify reliably
TRAJECTORY_SMOOTH_WINDOW = 3          # centered moving-average window for shape detection
                                      # — suppresses 1-period zero-crossing flickers that
                                      # would otherwise trigger spurious 'volatile' labels.


def _theil_sen_slope(xs: list[float], ys: list[float]) -> float:
    """Theil-Sen slope estimator: median of pairwise slopes.

    Used in place of OLS for the trajectory classifier (Phase 1.3 of
    dev_notes/history.md). OLS is sensitive to outliers at
    the endpoints — a single extreme first or last window can flip the
    accelerating/decelerating classification. Theil-Sen takes the
    median of all pairwise slopes, which gives the same answer as OLS
    on clean data but is unmoved by individual outliers.

    Cost is O(n²) but at our series lengths (24–50 windows) that's
    300–1200 pairwise comparisons, well under a millisecond.

    Returns 0 if N < 2 or all xs are equal.
    """
    n = len(xs)
    if n < 2:
        return 0.0
    slopes: list[float] = []
    for i in range(n):
        for j in range(i + 1, n):
            dx = xs[j] - xs[i]
            if dx != 0:
                slopes.append((ys[j] - ys[i]) / dx)
    if not slopes:
        return 0.0
    return statistics.median(slopes)


def _smooth_centered(ys: list[float], window: int) -> list[float]:
    """Centered moving average. End points use the largest centered window that
    fits — so a 3-window smooth on [a,b,c,d] yields [(a+b)/2, (a+b+c)/3, (b+c+d)/3, (c+d)/2]."""
    n = len(ys)
    if n == 0 or window <= 1:
        return list(ys)
    half = window // 2
    out = []
    for i in range(n):
        lo, hi = max(0, i - half), min(n, i + half + 1)
        out.append(sum(ys[lo:hi]) / (hi - lo))
    return out


def _count_sign_changes(signs: list[int]) -> int:
    """Sign changes ignoring zeroes (zero is ambiguous, doesn't count as a change)."""
    changes = 0
    last_nonzero = next((s for s in signs if s != 0), 0)
    for s in signs:
        if s != 0 and last_nonzero != 0 and s != last_nonzero:
            changes += 1
            last_nonzero = s
        elif s != 0:
            last_nonzero = s
    return changes


def _sign_runs(signs: list[int]) -> list[tuple[int, int, int]]:
    """Collapse a sign sequence into [(sign, start_idx, end_idx_inclusive), ...].
    Zero values are absorbed into the surrounding non-zero run; if the series
    starts with zeros, they're absorbed into the first non-zero run."""
    n = len(signs)
    if n == 0:
        return []
    # Find first non-zero sign to anchor. If the whole thing is zero, return one zero run.
    first_nz = next((s for s in signs if s != 0), 0)
    if first_nz == 0:
        return [(0, 0, n - 1)]
    runs: list[tuple[int, int, int]] = []
    current = first_nz
    start = 0
    for i in range(n):
        s = signs[i]
        if s != 0 and s != current:
            runs.append((current, start, i - 1))
            current = s
            start = i
    runs.append((current, start, n - 1))
    return runs


SEASONAL_AUTOCORR_LAG = 12   # lag-12 autocorrelation captures annual seasonality
SEASONAL_SIGNAL_THRESHOLD = 0.5  # |autocorr| above this counts as a strong seasonal signal


def _autocorrelation_at_lag(ys: list[float], lag: int) -> float | None:
    """Detrended Pearson correlation between `ys[:-lag]` and `ys[lag:]` —
    used to detect *seasonality*, not generic linear trend. Returns None
    if the series is too short (< lag+2 points) or either slice has zero
    variance after detrending.

    A naive Pearson autocorrelation at lag k is high for any
    monotonically-trending series (a straight line correlates with its
    shifted self), which is not what we want here — we want to flag
    series that *oscillate* annually, distinct from series that simply
    rise or fall. The fix is to subtract a Theil-Sen linear fit before
    computing the correlation; the residual carries the cyclical
    component if any exists.

    Editorial use: lag-12 autocorrelation on the rolling-12mo YoY series
    captures whether the YoY shape itself oscillates annually — e.g. a
    group whose YoY pattern repeats year-on-year (Christmas surge,
    Lunar-New-Year dip) rather than progressing linearly. Phase 2.5 of
    dev_notes/history.md."""
    n = len(ys)
    if n < lag + 2:
        return None
    # Detrend with Theil-Sen (robust). For a linear series the residuals
    # are essentially zero and we'll return None via zero-variance.
    xs = list(range(n))
    slope = _theil_sen_slope(xs, list(ys))
    # Intercept: median of (y_i - slope * x_i), the Theil-Sen intercept.
    intercept = statistics.median([ys[i] - slope * xs[i] for i in range(n)])
    residuals = [ys[i] - (slope * xs[i] + intercept) for i in range(n)]

    a = residuals[:-lag]
    b = residuals[lag:]
    m = len(a)
    mean_a = sum(a) / m
    mean_b = sum(b) / m
    cov = sum((a[i] - mean_a) * (b[i] - mean_b) for i in range(m))
    var_a = sum((a[i] - mean_a) ** 2 for i in range(m))
    var_b = sum((b[i] - mean_b) ** 2 for i in range(m))
    if var_a == 0 or var_b == 0:
        return None
    return cov / ((var_a * var_b) ** 0.5)


def _classify_trajectory(yoys: list[float], smooth_window: int | None = None) -> tuple[str, dict]:
    """Returns (shape_key, features_dict). The features carry the numeric
    evidence so a finding's body can spell out *why* it got the shape it did.

    Shape detection uses a smoothed copy of the YoY series so 1-period
    zero-crossings (typical of noisy real-world trade data) don't get labelled
    as 'volatile'. Raw stats are still reported in features for transparency.
    """
    n = len(yoys)
    if n < TRAJECTORY_MIN_WINDOWS:
        return "insufficient_data", {"n": n, "min_required": TRAJECTORY_MIN_WINDOWS}

    # Phase 2.4: smoothing window is now configurable. Default 3 (the historic
    # behaviour). Pass smooth_window=1 to disable smoothing for analyses
    # focused on short-term policy effects (tariff pre-loading, single-month
    # spikes that 3-window smoothing would absorb).
    if smooth_window is None:
        smooth_window = TRAJECTORY_SMOOTH_WINDOW
    smoothed = _smooth_centered(yoys, smooth_window)

    # Raw stats (for transparency in the finding body)
    raw_signs = [1 if y > 0 else (-1 if y < 0 else 0) for y in yoys]
    raw_sign_changes = _count_sign_changes(raw_signs)
    mean_y = sum(yoys) / n
    mean_abs = sum(abs(y) for y in yoys) / n
    var = sum((y - mean_y) ** 2 for y in yoys) / n
    stdev = var ** 0.5

    # Smoothed signs (used for shape decision)
    smoothed_signs = [1 if y > 0 else (-1 if y < 0 else 0) for y in smoothed]
    smoothed_sign_changes = _count_sign_changes(smoothed_signs)

    # Slope of the smoothed YoY series. Positive slope = YoY values rising over
    # time (growth accelerating if positive, decline easing if negative).
    overall_slope = _theil_sen_slope(list(range(n)), smoothed)
    # Two-half slopes kept in features as additional evidence (not used in primary
    # classification — overall_slope handles the core distinction more robustly).
    half = n // 2
    earlier_slope = _theil_sen_slope(list(range(half)), smoothed[:half])
    recent_slope = _theil_sen_slope(list(range(n - half)), smoothed[half:])

    max_y = max(yoys); max_idx = yoys.index(max_y)
    min_y = min(yoys); min_idx = yoys.index(min_y)

    # Phase 2.5: detrended lag-12 autocorrelation of the raw YoY series.
    # POSITIVE autocorrelation at lag 12 means values 12 months apart move
    # together — the editorial signature of an annual cycle (Christmas
    # surge, Lunar-New-Year dip repeating year-on-year). Negative values
    # at lag 12 are common artefacts of detrending a U-shape or
    # inverse-U-shape (the second half mirrors the first), and are NOT
    # seasonality — they're already captured by the directional shape
    # vocabulary. So the strong-signal gate is positive-only.
    seasonal_autocorr = _autocorrelation_at_lag(yoys, SEASONAL_AUTOCORR_LAG)

    features = {
        "n": n,
        "first_yoy": yoys[0], "last_yoy": yoys[-1],
        "max_yoy": max_y, "max_idx": max_idx,
        "min_yoy": min_y, "min_idx": min_idx,
        "mean_yoy": mean_y, "stdev_yoy": stdev, "mean_abs_yoy": mean_abs,
        "sign_changes": raw_sign_changes,
        "smoothed_sign_changes": smoothed_sign_changes,
        "smoothed_first": smoothed[0], "smoothed_last": smoothed[-1],
        "earlier_slope": earlier_slope, "recent_slope": recent_slope,
        "overall_slope": overall_slope,
        "smoothing_window": smooth_window,
        "seasonal_signal_strength": seasonal_autocorr,
        "seasonal_signal_lag": SEASONAL_AUTOCORR_LAG,
        "seasonal_signal_threshold": SEASONAL_SIGNAL_THRESHOLD,
        "has_strong_seasonal_signal": (
            seasonal_autocorr is not None
            and seasonal_autocorr >= SEASONAL_SIGNAL_THRESHOLD
        ),
        "thresholds": {
            "flat_mean_abs_yoy": TRAJECTORY_FLAT_MEAN_ABS_YOY,
            "flat_stdev": TRAJECTORY_FLAT_STDEV,
            "slope_significant": TRAJECTORY_SLOPE_SIGNIFICANT,
        },
    }

    # Order matters: most specific first.
    if mean_abs < TRAJECTORY_FLAT_MEAN_ABS_YOY and stdev < TRAJECTORY_FLAT_STDEV:
        return "flat", features

    if smoothed_sign_changes == 2:
        # Detect dip_recovery (positive → negative → positive) and
        # failed_recovery (negative → positive → negative) patterns by looking
        # at the run sequence on the smoothed series. These are common in
        # post-COVID trade data — a clean shape that 'volatile' was hiding.
        runs = _sign_runs(smoothed_signs)
        features["smoothed_runs"] = [
            {"sign": s, "start_idx": a, "end_idx": b, "length": b - a + 1}
            for (s, a, b) in runs
        ]
        if len(runs) == 3:
            first_sign, _, _ = runs[0]
            mid_sign, _, _ = runs[1]
            last_sign, _, _ = runs[2]
            if first_sign == last_sign and mid_sign == -first_sign and first_sign != 0:
                if last_sign > 0:
                    return "dip_recovery", features
                return "failed_recovery", features
        return "volatile", features

    if smoothed_sign_changes >= 3:
        return "volatile", features

    if smoothed_sign_changes == 1:
        # Find the cross-zero index in the smoothed series for context.
        for i in range(1, n):
            if smoothed_signs[i] != 0 and smoothed_signs[i - 1] != 0 and smoothed_signs[i] != smoothed_signs[i - 1]:
                features["cross_zero_idx"] = i
                break
        if smoothed[-1] > 0:
            return "u_recovery", features
        return "inverse_u_peak", features

    # No sign changes (smoothed) — sustained direction. Use the overall slope
    # of the smoothed YoY series itself to distinguish accel/decel:
    #   YoY values rising over time + already positive  → growth accelerating
    #   YoY values falling over time + still positive   → growth decelerating
    #   YoY values falling over time + already negative → decline accelerating
    #   YoY values rising over time + still negative    → decline easing
    last_positive = smoothed[-1] > 0
    if last_positive:
        if overall_slope > TRAJECTORY_SLOPE_SIGNIFICANT:
            return "rising_accelerating", features
        if overall_slope < -TRAJECTORY_SLOPE_SIGNIFICANT:
            return "rising_decelerating", features
        return "rising", features
    if overall_slope < -TRAJECTORY_SLOPE_SIGNIFICANT:
        return "falling_accelerating", features
    if overall_slope > TRAJECTORY_SLOPE_SIGNIFICANT:
        return "falling_decelerating", features
    return "falling", features


def detect_hs_group_trajectories(
    group_names: list[str] | None = None,
    flow: int = 1,
    low_base_threshold_eur: float = LOW_BASE_THRESHOLD_EUR,
    smooth_window: int | None = None,
    comparison_scope: str = COMPARISON_SCOPE_DEFAULT,
) -> dict[str, int]:
    """For each hs_group, classify the rolling-12mo-EUR YoY series across all
    available windows into a trajectory shape. Reads the matching hs_group_yoy
    findings (subkind 'hs_group_yoy' for flow=1, 'hs_group_yoy_export' for
    flow=2), one per period, emits one trajectory finding per group capturing
    the shape + supporting feature stats + underlying yoy finding ids.

    `flow`: 1 = imports (CN→EU); 2 = exports (EU→CN). The two are analysed
    separately and emit different subkinds ('hs_group_trajectory' vs
    'hs_group_trajectory_export') so their series can't accidentally mix.

    `low_base_threshold_eur`: per-window EUR threshold below which a YoY
    window counts as "low-base" for the low_base_majority feature. Defaults
    to LOW_BASE_THRESHOLD_EUR (€50M); pass a smaller value for niche-
    commodity investigations or a larger one for macro-only analysis.
    Phase 1.6 of dev_notes/history.md.

    Returns counts: {'emitted', 'skipped_insufficient_data', 'skipped_no_findings'}.
    """
    if flow not in (1, 2):
        raise ValueError(f"flow must be 1 (import) or 2 (export); got {flow}")
    if comparison_scope not in VALID_COMPARISON_SCOPES:
        raise ValueError(
            f"comparison_scope must be one of {VALID_COMPARISON_SCOPES}; got {comparison_scope!r}"
        )
    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_insufficient_data": 0, "skipped_no_findings": 0,
        "skipped_incomplete_series": 0,
    }

    groups = _list_hs_groups(group_names)
    if not groups:
        return counts

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (HS_GROUP_TRAJECTORY_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for group in groups:
            series = _fetch_group_yoy_series(group.id, flow=flow, comparison_scope=comparison_scope)
            if not series:
                counts["skipped_no_findings"] += 1
                continue
            # Phase 6.0.7: prior behaviour was to refuse to classify on any
            # series with a gap. That was too strict — most groups have at
            # least one missing month somewhere across the 8+ year backfill
            # (a publication-lag gap, a single-month YoY skip from
            # `skipped_zero_prior`, etc.), so trajectory was producing
            # ~5/58 expected findings. Replace with longest-contiguous-run:
            # find the longest unbroken stretch and classify on that. Honest
            # because we record exactly what window the shape was fitted to,
            # in `features.effective_first_period` and
            # `features.effective_last_period`. The min-windows safeguard
            # below still rejects too-short remnants.
            full_periods = [s["period"] for s in series]
            run_start, run_end = _longest_contiguous_run(full_periods)
            effective_series = series[run_start:run_end + 1]
            n_dropped = len(series) - len(effective_series)
            if n_dropped > 0:
                log.info(
                    "Trajectory truncated for group %r (flow=%d): YoY series had %d "
                    "missing periods between %s and %s; classifying on the longest "
                    "contiguous run %s → %s (%d windows kept, %d dropped).",
                    group.name, flow, len(full_periods) - len(effective_series),
                    series[0]["period"], series[-1]["period"],
                    effective_series[0]["period"], effective_series[-1]["period"],
                    len(effective_series), n_dropped,
                )
            yoys = [s["yoy_pct"] for s in effective_series]
            shape, features = _classify_trajectory(yoys, smooth_window=smooth_window)
            if shape == "insufficient_data":
                counts["skipped_insufficient_data"] += 1
                continue
            n_low_base = sum(1 for s in effective_series if s["current_eur"] < low_base_threshold_eur)
            features["n_low_base_windows"] = n_low_base
            features["low_base_threshold_eur"] = low_base_threshold_eur
            features["low_base_majority"] = (n_low_base / len(effective_series)) >= TRAJECTORY_LOW_BASE_FRACTION
            features["effective_first_period"] = effective_series[0]["period"].isoformat()
            features["effective_last_period"] = effective_series[-1]["period"].isoformat()
            features["original_series_length"] = len(series)
            features["effective_series_length"] = len(effective_series)
            features["dropped_periods_due_to_gaps"] = n_dropped
            action = _insert_trajectory_finding(
                analysis_run_id, group, effective_series, shape, features,
                flow=flow, comparison_scope=comparison_scope,
            )
            _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("HS-group trajectory classification failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _detect_series_gaps(periods: list[date]) -> list[date]:
    """Return the list of months missing from `periods` (sorted ascending).
    A continuous monthly series should have no gaps; a returned list of one
    or more periods means the trajectory classifier needs to handle the gap
    (Phase 6.0.7: truncate to longest contiguous run rather than skip the
    group entirely; see _longest_contiguous_run). Originally Phase 1.7 of
    dev_notes/history.md."""
    if len(periods) < 2:
        return []
    sorted_periods = sorted(periods)
    missing: list[date] = []
    p = sorted_periods[0]
    end = sorted_periods[-1]
    present = set(sorted_periods)
    while p < end:
        # Advance one month.
        p = date(p.year + 1, 1, 1) if p.month == 12 else date(p.year, p.month + 1, 1)
        if p > end:
            break
        if p not in present:
            missing.append(p)
    return missing


def _longest_contiguous_run(periods: list[date]) -> tuple[int, int]:
    """For a sorted list of monthly `periods`, return (start_idx, end_idx)
    INCLUSIVE — the slice spanning the longest contiguous stretch of
    consecutive months. Used by the trajectory classifier so it can fit
    on the longest unbroken sub-series rather than refusing to fit when
    any gap exists. For a series with no gaps, returns (0, len-1).
    Phase 6.0.7."""
    if not periods:
        return (0, -1)
    sorted_periods = sorted(periods)
    # Walk through the series; reset the run when a gap is found; track
    # the longest run seen so far.
    best_start = 0
    best_end = 0
    cur_start = 0
    for i in range(1, len(sorted_periods)):
        prev = sorted_periods[i - 1]
        expected = date(prev.year + 1, 1, 1) if prev.month == 12 else date(prev.year, prev.month + 1, 1)
        if sorted_periods[i] != expected:
            # Gap: previous run ended at i-1; start a new one at i.
            if (i - 1) - cur_start > best_end - best_start:
                best_start, best_end = cur_start, i - 1
            cur_start = i
    # Final run.
    if (len(sorted_periods) - 1) - cur_start > best_end - best_start:
        best_start, best_end = cur_start, len(sorted_periods) - 1
    return (best_start, best_end)


def _fetch_group_yoy_series(
    group_id: int, flow: int = 1,
    comparison_scope: str = COMPARISON_SCOPE_DEFAULT,
) -> list[dict]:
    """Return [{period, yoy_pct, finding_id, current_eur}] for the given group,
    one row per period (latest finding per period if there are duplicates).
    Subkind is built from flow + comparison_scope (Phase 6.1d):
    eu_27/uk/eu_27_plus_uk × import/export → six possible subkinds.
    Filters to active (un-superseded) findings only — trajectory always
    builds on the current revision."""
    flow_suffix = "" if flow == 1 else "_export"
    scope_suffix = COMPARISON_SCOPE_SUBKIND_SUFFIX[comparison_scope]
    subkind = f"hs_group_yoy{scope_suffix}{flow_suffix}"
    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            """
            SELECT DISTINCT ON ((detail->'windows'->>'current_end')::date)
                id AS finding_id,
                (detail->'windows'->>'current_end')::date AS period,
                (detail->'totals'->>'yoy_pct')::numeric AS yoy_pct,
                (detail->'totals'->>'current_12mo_eur')::numeric AS current_eur,
                (detail->'totals'->>'yoy_pct_kg')::numeric AS yoy_pct_kg
              FROM findings
             WHERE subkind = %s
               AND %s = ANY(hs_group_ids)
               AND superseded_at IS NULL
          ORDER BY (detail->'windows'->>'current_end')::date, created_at DESC
            """,
            (subkind, group_id),
        )
        return [
            {
                "finding_id": r["finding_id"],
                "period": r["period"],
                "yoy_pct": float(r["yoy_pct"]),
                "current_eur": float(r["current_eur"] or 0),
                "yoy_pct_kg": float(r["yoy_pct_kg"]) if r["yoy_pct_kg"] is not None else None,
            }
            for r in cur.fetchall()
        ]


def _insert_trajectory_finding(
    analysis_run_id: int,
    group: _HsGroup,
    series: list[dict],
    shape: str,
    features: dict,
    flow: int = 1,
    comparison_scope: str = COMPARISON_SCOPE_DEFAULT,
) -> findings_io.EmitAction:
    first = series[0]
    last  = series[-1]
    peak  = max(series, key=lambda s: s["yoy_pct"])
    trough = min(series, key=lambda s: s["yoy_pct"])

    if comparison_scope == "eu_27":
        flow_label = "EU imports from CN" if flow == 1 else "EU exports to CN"
    elif comparison_scope == "uk":
        flow_label = "UK imports from CN" if flow == 1 else "UK exports to CN"
    else:
        flow_label = "EU+UK imports from CN" if flow == 1 else "EU+UK exports to CN"
    flow_subkind_suffix = "" if flow == 1 else "_export"
    scope_subkind_suffix = COMPARISON_SCOPE_SUBKIND_SUFFIX[comparison_scope]
    low_base_marker = " ⚠ low-base" if features.get("low_base_majority") else ""
    title = (
        f"Trajectory ({flow_label}): {group.name} — {SHAPE_LABELS.get(shape, shape)} "
        f"(latest {last['yoy_pct']*100:+.1f}% YoY, "
        f"peak {peak['yoy_pct']*100:+.1f}% in {peak['period'].strftime('%Y-%m')}, "
        f"trough {trough['yoy_pct']*100:+.1f}% in {trough['period'].strftime('%Y-%m')}){low_base_marker}"
    )

    body_lines = [
        f"Group: {group.name}",
        f"Definition: HS-CN8 codes matching {group.hs_patterns}",
        "",
        f"Trajectory shape: {shape} ({SHAPE_LABELS.get(shape, '')})",
        "",
        f"Series length: {features['n']} rolling-12mo YoY windows from "
        f"{first['period'].strftime('%Y-%m')} to {last['period'].strftime('%Y-%m')}.",
        f"  First YoY: {first['yoy_pct']*100:+.2f}%",
        f"  Last YoY:  {last['yoy_pct']*100:+.2f}%",
        f"  Peak:      {peak['yoy_pct']*100:+.2f}% in {peak['period'].strftime('%Y-%m')}",
        f"  Trough:    {trough['yoy_pct']*100:+.2f}% in {trough['period'].strftime('%Y-%m')}",
        f"  Sign changes: {features['sign_changes']}",
        f"  Mean YoY: {features['mean_yoy']*100:+.2f}%, stdev: {features['stdev_yoy']*100:.2f}%",
        f"  Earlier-half slope: {features['earlier_slope']:+.5f} per window; "
        f"recent-half slope: {features['recent_slope']:+.5f} per window.",
        "",
    ]

    # Classifier reasoning — explicit so the journalist can see WHY the shape was assigned.
    if shape == "flat":
        body_lines.append(
            f"Reasoning: mean |YoY| {features['mean_abs_yoy']*100:.2f}% < threshold "
            f"{TRAJECTORY_FLAT_MEAN_ABS_YOY*100:.0f}% AND stdev {features['stdev_yoy']*100:.2f}% < "
            f"{TRAJECTORY_FLAT_STDEV*100:.0f}%."
        )
    elif shape == "volatile":
        body_lines.append(f"Reasoning: {features['sign_changes']} sign changes across the series.")
    elif shape == "u_recovery":
        cross = series[features.get("cross_zero_idx", 0)]
        body_lines.append(
            f"Reasoning: 1 sign change. Series went from negative ({first['yoy_pct']*100:+.1f}%) "
            f"to positive ({last['yoy_pct']*100:+.1f}%), crossing zero around "
            f"{cross['period'].strftime('%Y-%m')}."
        )
    elif shape == "inverse_u_peak":
        cross = series[features.get("cross_zero_idx", 0)]
        body_lines.append(
            f"Reasoning: 1 sign change. Series went from positive ({first['yoy_pct']*100:+.1f}%) "
            f"to negative ({last['yoy_pct']*100:+.1f}%), crossing zero around "
            f"{cross['period'].strftime('%Y-%m')}."
        )
    elif shape.endswith("_accelerating"):
        direction_word = "rising" if shape.startswith("rising") else "falling"
        body_lines.append(
            f"Reasoning: no sign changes. The smoothed YoY series itself is "
            f"{direction_word} (overall slope {features['overall_slope']:+.5f} per window, "
            f"|slope| > significance threshold {TRAJECTORY_SLOPE_SIGNIFICANT})."
        )
    elif shape.endswith("_decelerating"):
        direction_word = "rising but slowing" if shape.startswith("rising") else "still falling but easing"
        body_lines.append(
            f"Reasoning: no sign changes; latest YoY is {'positive' if shape.startswith('rising') else 'negative'} "
            f"but the smoothed YoY series is moving against the direction "
            f"({direction_word}; overall slope {features['overall_slope']:+.5f} per window)."
        )
    else:
        body_lines.append("Reasoning: sustained direction with no notable acceleration/deceleration.")

    body_lines.append("")
    body_lines.append(
        "This finding rests on the underlying hs_group_yoy findings whose ids are listed in "
        "detail.underlying_yoy_finding_ids. Each of those carries kg + €/kg figures, top "
        "contributing CN8 codes, and top importing EU members."
    )
    if features.get("n_low_base_windows", 0) > 0:
        n_lb = features["n_low_base_windows"]
        body_lines.append("")
        body_lines.append(
            f"⚠ Low-base context: {n_lb} of {features['n']} 12-month windows have a current "
            f"total below the €{features['low_base_threshold_eur']:,.0f} low-base threshold. "
            + ("Most windows are low-base — the trajectory shape is dominated by small "
               "denominators and any percentage figures should be interpreted alongside "
               "absolute totals."
               if features.get("low_base_majority") else
               "Some windows are low-base; spot-check the underlying findings before "
               "quoting any single percentage."
            )
        )

    if features.get("has_strong_seasonal_signal"):
        # Phase 2.5: surface seasonality as body context, not as a 13th
        # shape. The shape vocabulary stays clean for editorial sorting;
        # the seasonal note pairs with whatever directional shape was
        # assigned ("dip_recovery with strong seasonal component").
        ac = features["seasonal_signal_strength"]
        body_lines.append("")
        body_lines.append(
            f"📅 Seasonal signal: lag-12 autocorrelation = {ac:+.2f} "
            f"(threshold ±{SEASONAL_SIGNAL_THRESHOLD:.2f}). The YoY series "
            f"oscillates annually — interpret the assigned shape "
            f"('{shape}') as the *direction* of the trend, with the "
            f"seasonal pattern overlaid. Compare period-to-same-period-"
            f"prior-year rather than month-to-month."
        )

    detail = {
        "method": "hs_group_trajectory_v8_comparison_scope",
        "flow": flow,
        "flow_label": flow_label,
        "comparison_scope": comparison_scope,
        "group": {"id": group.id, "name": group.name, "hs_patterns": group.hs_patterns},
        "shape": shape,
        "shape_label": SHAPE_LABELS.get(shape, shape),
        "features": {
            **features,
            "first_period": first["period"].isoformat(),
            "last_period": last["period"].isoformat(),
            "peak_period": peak["period"].isoformat(),
            "trough_period": trough["period"].isoformat(),
        },
        "series": [
            {"period": s["period"].isoformat(), "yoy_pct": s["yoy_pct"],
             "current_eur": s["current_eur"], "yoy_pct_kg": s["yoy_pct_kg"]}
            for s in series
        ],
        "underlying_yoy_finding_ids": [s["finding_id"] for s in series],
        # Per-finding caveats: only what varies. Universal hs_group_trajectory
        # caveats (cif_fob, currency_timing, classification_drift,
        # eurostat_stat_procedure_mix, multi_partner_sum, cn8_revision)
        # render once in the brief footer.
        "caveat_codes": (
            ["low_base_effect"] if features.get("low_base_majority") else []
        ),
    }
    # Score = absolute latest YoY; lets journalists rank by "how much movement is happening now".
    score = abs(last["yoy_pct"])

    # Subkind: hs_group_trajectory{scope_suffix}{flow_suffix} — same convention
    # as hs_group_yoy. eu_27 default keeps the bare subkind; uk and combined
    # get their own subkinds so trajectory findings don't supersede across scopes.
    subkind = f"hs_group_trajectory{scope_subkind_suffix}{flow_subkind_suffix}"
    with _conn() as conn, conn.cursor() as cur:
        # Trajectory natural key is just (hs_group_id) per flow — there's only
        # one current trajectory per group per flow at any time. New data lands
        # via supersede when shape or features change.
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_hs_group_trajectory(group.id),
            value_fields={
                "method": detail["method"],
                "shape": shape,
                "last_yoy": round(last["yoy_pct"], 6) if last.get("yoy_pct") is not None else None,
                "last_period": last["period"].isoformat(),
                "first_period": first["period"].isoformat(),
                "max_yoy": round(features.get("max_yoy", 0), 6),
                "min_yoy": round(features.get("min_yoy", 0), 6),
                "n": features.get("n"),
                "low_base_majority": features.get("low_base_majority"),
                # Phase 2.5: include the seasonal flag so changes propagate
                # via supersede. The numeric strength isn't included
                # (round-to-2dp would defeat the deterministic-hash purpose
                # for borderline values); the boolean flag is the editorial
                # signal that matters.
                "has_strong_seasonal_signal": features.get("has_strong_seasonal_signal", False),
                "smoothing_window": features.get("smoothing_window"),
            },
            hs_group_ids=[group.id],
            score=score,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


# =============================================================================
# GACC-aggregate YoY for non-EU partner aggregates (ASEAN, RCEP, Belt&Road, ...)
# =============================================================================
# Mirror-trade compares per-partner pairs where both GACC and Eurostat have
# data — i.e. EU members only (Eurostat doesn't cover non-EU partners). This
# analyser handles the other editorial story: tracking China's reported trade
# with non-EU aggregates over time, GACC-side only. No mirror-comparison, but
# a 12mo rolling YoY answers "is China-ASEAN trade growing or shrinking?" —
# exactly the kind of pattern story Soapbox / Merics regularly cover.
#
# Pre-requisite: country_aliases must have aggregate_kind set for the labels
# we want to analyse. Schema seeds these:
#   asean, rcep, belt_road, region (Africa, LatAm), world (Total).
# eu_bloc is excluded — mirror-trade handles EU.

GACC_AGGREGATE_KINDS: tuple[str, ...] = ("asean", "rcep", "belt_road", "region", "world")
GACC_AGGREGATE_TREND_SOURCE_URL = "analysis://gacc_aggregate_yoy/v1"


def detect_gacc_aggregate_yoy(
    flow: str = "export",
    aggregate_kinds: list[str] | None = None,
    yoy_threshold_pct: float = 0.0,
) -> dict[str, int]:
    """For each (aggregate, anchor_period) where 24 months of GACC history
    exist, compute the 12mo rolling YoY in EUR-equivalent. Emits one finding
    per (aggregate, anchor) under subkind 'gacc_aggregate_yoy[_import]'.

    Editorial use: surfaces "China-ASEAN trade rose +X%", "China-Belt&Road
    contracted -Y%" stories that mirror-trade can't tell because Eurostat
    has no data for non-EU partners. GACC-only — no mirror gap.

    `flow`: 'export' (China selling to bloc) or 'import' (China buying).
    `aggregate_kinds`: subset of GACC_AGGREGATE_KINDS. Default: all five.
    `yoy_threshold_pct`: minimum |yoy_pct| to emit (0.0 = emit one per anchor).
    """
    if flow not in ("export", "import"):
        raise ValueError(f"flow must be 'export' or 'import'; got {flow!r}")
    kinds = list(aggregate_kinds or GACC_AGGREGATE_KINDS)
    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_insufficient_history": 0,
        "skipped_zero_prior": 0,
        "skipped_below_threshold": 0,
        "skipped_no_aggregates": 0,
    }

    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            """
            SELECT id AS alias_id, raw_label, aggregate_kind
              FROM country_aliases
             WHERE source = 'gacc'
               AND aggregate_kind = ANY(%s)
          ORDER BY aggregate_kind, raw_label
            """,
            (kinds,),
        )
        aggregates = [dict(r) for r in cur.fetchall()]

    if not aggregates:
        counts["skipped_no_aggregates"] += 1
        return counts

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (GACC_AGGREGATE_TREND_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for agg in aggregates:
            series = _gacc_aggregate_per_period_totals(agg["raw_label"], flow=flow)
            if not series:
                counts["skipped_insufficient_history"] += 1
                continue
            # YTD observations for the same aggregate label. Used to compute
            # the YTD-cumulative YoY operator alongside the 12mo rolling.
            # Helper is shared with the bilateral analyser (same partner-
            # country label semantics in `observations`).
            ytd_by_period = _gacc_partner_ytd_by_period(agg["raw_label"], flow=flow)
            # Jan+Feb cumulative observations (released when GACC bundles
            # Chinese-New-Year months into a single cumulative release).
            # Each entry covers BOTH January and February of its year as
            # a 2-month chunk — see `_add_jan_feb_combined_to_window`.
            jan_feb_by_year = _gacc_jan_feb_cumulatives_by_year(
                agg["raw_label"], flow=flow,
            )
            eur_by_period: dict[date, float] = {p: e for p, e, _ in series}
            obs_by_period: dict[date, list[int]] = {p: ids for p, _, ids in series}
            periods_sorted = sorted(eur_by_period.keys())
            # Fill any January recoverable from a standalone February
            # release as `ytd - monthly`. Done AFTER `periods_sorted` so a
            # derived January fills windows but never becomes an ANCHOR:
            # GACC published no January release, so a finding dated "as at
            # January" would imply a release that does not exist.
            derived_jan = _gacc_derived_january_by_year(agg["raw_label"], flow=flow)
            derived_jan_periods: set[date] = set()
            for _yr, (_eur, _ids) in derived_jan.items():
                _jan = date(_yr, 1, 1)
                if _jan not in eur_by_period:
                    eur_by_period[_jan] = _eur
                    obs_by_period[_jan] = _ids
                    derived_jan_periods.add(_jan)


            for t in periods_sorted:
                start_curr = _months_back(t, 11)
                end_curr   = t
                start_prior = _months_back(t, 23)
                end_prior   = _months_back(t, 12)

                # Walk through the 24-month window. GACC sometimes publishes
                # Jan + Feb as a combined cumulative release (Chinese New
                # Year disruption); when our parser captures one of those
                # the Jan+Feb chunk fills the window-side gap honestly
                # (added as a 2-month sum, not split into per-month
                # estimates). Looser tolerance than hs_group_yoy: accept up
                # to 4 missing months per 24-month window (covers 2 Jan +
                # 2 Feb), set partial_window when ANY months are missing,
                # and require at least 8 of 12 months in EACH half so we
                # don't compute YoY on a half-empty side.
                want = []
                p = start_prior
                while p <= end_curr:
                    want.append(p)
                    p = _months_back(p, -1)
                want_curr = [p for p in want if start_curr <= p <= end_curr]
                want_prior = [p for p in want if start_prior <= p <= end_prior]
                # Fold in Jan+Feb cumulative coverage from combined releases
                # per window-half, separately so the missing-month accounting
                # stays exact for each half.
                extra_curr_eur, extra_curr_obs, covered_curr = _add_jan_feb_combined_to_window(
                    eur_by_period=eur_by_period,
                    jan_feb_by_year=jan_feb_by_year,
                    want_months=want_curr,
                )
                extra_prior_eur, extra_prior_obs, covered_prior = _add_jan_feb_combined_to_window(
                    eur_by_period=eur_by_period,
                    jan_feb_by_year=jan_feb_by_year,
                    want_months=want_prior,
                )
                covered_curr_set = set(covered_curr)
                covered_prior_set = set(covered_prior)
                missing_curr = [
                    p for p in want_curr
                    if p not in eur_by_period and p not in covered_curr_set
                ]
                missing_prior = [
                    p for p in want_prior
                    if p not in eur_by_period and p not in covered_prior_set
                ]
                n_curr = 12 - len(missing_curr)
                n_prior = 12 - len(missing_prior)
                if n_curr < 8 or n_prior < 8:
                    counts["skipped_insufficient_history"] += 1
                    continue
                partial_window = (len(missing_curr) + len(missing_prior)) > 0

                current_eur = (
                    sum(eur_by_period[p] for p in want_curr if p in eur_by_period)
                    + extra_curr_eur
                )
                prior_eur = (
                    sum(eur_by_period[p] for p in want_prior if p in eur_by_period)
                    + extra_prior_eur
                )
                if prior_eur == 0:
                    counts["skipped_zero_prior"] += 1
                    continue
                yoy_pct = (current_eur - prior_eur) / abs(prior_eur)
                if abs(yoy_pct) < yoy_threshold_pct:
                    counts["skipped_below_threshold"] += 1
                    continue

                # ----- YTD cumulative YoY -----
                # Compare YTD-at-anchor vs YTD-at-anchor-one-year-earlier.
                # Null when prior-year YTD is missing (GACC Jan-Feb-combined
                # gap means early-year anchors often lack a prior-year
                # comparator). Editorially: Soapbox "Jan-N exports +X% YoY".
                ytd_block: dict | None = None
                t_minus_12 = date(t.year - 1, t.month, 1)
                curr_ytd = ytd_by_period.get(t)
                prior_ytd = ytd_by_period.get(t_minus_12)
                if curr_ytd is not None and prior_ytd is not None:
                    curr_ytd_eur, _ = curr_ytd
                    prior_ytd_eur, _ = prior_ytd
                    if prior_ytd_eur != 0:
                        ytd_yoy = (curr_ytd_eur - prior_ytd_eur) / abs(prior_ytd_eur)
                        ytd_block = {
                            "current_eur": curr_ytd_eur,
                            "prior_eur": prior_ytd_eur,
                            "delta_eur": curr_ytd_eur - prior_ytd_eur,
                            "yoy_pct": ytd_yoy,
                            "months_in_ytd": t.month,
                            "prior_period": t_minus_12.isoformat(),
                        }

                # ----- Single-month YoY -----
                # Anchor month vs same month prior year. Null when the
                # prior-year monthly is missing. Editorially: Soapbox A3
                # "EU-X trade Feb 2026 -16.2% YoY" register.
                sm_block: dict | None = None
                curr_sm = eur_by_period.get(t)
                prior_sm = eur_by_period.get(t_minus_12)
                if curr_sm is not None and prior_sm is not None and prior_sm != 0:
                    sm_yoy = (curr_sm - prior_sm) / abs(prior_sm)
                    sm_block = {
                        "current_eur": curr_sm,
                        "prior_eur": prior_sm,
                        "delta_eur": curr_sm - prior_sm,
                        "yoy_pct": sm_yoy,
                        "current_period": t.isoformat(),
                        "prior_period": t_minus_12.isoformat(),
                    }

                # Collect underlying observation_ids across the full window
                # so the finding can be traced back to source rows. Also
                # include the YTD observation ids when present so the
                # supersede chain spans the same source rows as the body.
                # Jan+Feb combined-release obs ids ride in via
                # extra_curr_obs / extra_prior_obs.
                obs_ids: list[int] = []
                for p in want_curr + want_prior:
                    obs_ids.extend(obs_by_period.get(p, []))
                obs_ids.extend(extra_curr_obs)
                obs_ids.extend(extra_prior_obs)
                if curr_ytd is not None:
                    obs_ids.extend(curr_ytd[1])
                if prior_ytd is not None:
                    obs_ids.extend(prior_ytd[1])

                jan_feb_years_used = sorted(
                    {m.year for m in covered_curr + covered_prior}
                )
                jan_derived_used = sorted(
                    {d.year for d in derived_jan_periods
                     if start_prior <= d <= end_curr}
                )
                action = _insert_gacc_aggregate_yoy_finding(
                    analysis_run_id, agg, t, start_curr, end_curr,
                    start_prior, end_prior,
                    current_eur, prior_eur, yoy_pct,
                    series, obs_ids, flow=flow,
                    partial_window=partial_window,
                    missing_curr=missing_curr,
                    missing_prior=missing_prior,
                    ytd_block=ytd_block,
                    sm_block=sm_block,
                    jan_feb_combined_years=jan_feb_years_used,
                    jan_derived_years=jan_derived_used,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("GACC-aggregate YoY analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _gacc_aggregate_per_period_totals(
    aggregate_label: str, flow: str = "export", period_kind: str = "monthly",
) -> list[tuple[date, float, list[int]]]:
    """Returns (period, total_eur, [observation_ids]) per period for the given
    GACC aggregate label. Filters to canonical CNY releases (USD releases
    duplicate the same underlying transactions in a different currency); does
    FX conversion to EUR via lookups.lookup_fx. Periods with no FX rate are
    skipped silently — the YoY analyser sees a gap and applies its
    partial_window tolerance.

    `period_kind` selects the observation grain: the default 'monthly' is the
    discrete per-month figure the YoY/rolling analysers consume; 'ytd' is
    GACC's year-to-date cumulative (each release carries the running total of
    the calendar year so far), which the portal's annual-per-region charts use
    — the December (or latest-month) cumulative IS that year's annual total.

    Editorial subtlety: aggregating partner='ASEAN' (etc.) sums the values as
    GACC published them; we don't decompose to per-member country totals. The
    GACC bloc total may differ from sum-of-individual-members on the same
    release if GACC reports a Total cell using different rounding."""
    with _conn() as conn, conn.cursor() as cur:
        # DISTINCT ON takes the most recent version_seen per natural key.
        # Versioned re-scrapes of the same release (incl. content-identical
        # ones that the upsert path failed to deduplicate — see release 184,
        # 2026-05-19) would otherwise be summed by the per-period loop below
        # and double-count. The dedup key is the observation natural key
        # plus release_id, so a future preliminary-then-revised release for
        # the same period (different release_ids) still contributes both
        # rows and the Python loop merges them.
        cur.execute(
            """
            SELECT period, value_amount, unit, obs_id FROM (
                SELECT DISTINCT ON (
                           o.release_id, o.partner_country, o.period_kind,
                           o.flow, o.hs_code
                       )
                       r.period,
                       o.value_amount,
                       r.unit,
                       o.id AS obs_id,
                       o.version_seen
                  FROM observations o
                  JOIN releases r ON r.id = o.release_id
                 WHERE r.source = 'gacc'
                   AND r.currency = 'CNY'
                   AND o.flow = %s
                   AND o.period_kind = %s
                   AND o.partner_country = %s
                   AND o.value_amount IS NOT NULL
              ORDER BY o.release_id, o.partner_country, o.period_kind,
                       o.flow, o.hs_code, o.version_seen DESC
            ) latest
            ORDER BY period, obs_id
            """,
            (flow, period_kind, aggregate_label),
        )
        rows = cur.fetchall()

    by_period: dict[date, tuple[float, list[int]]] = {}
    for period, value_amount, unit, obs_id in rows:
        scale, currency = parse_unit_scale(unit)
        if scale is None:
            log.warning(
                "Skipping GACC aggregate %r row at %s — unrecognised unit %r",
                aggregate_label, period, unit,
            )
            continue
        ccy = currency or "CNY"
        fx = lookups.lookup_fx(ccy, "EUR", period)
        if fx is None:
            log.info(
                "Skipping GACC aggregate %r row at %s — no FX rate for %s/EUR",
                aggregate_label, period, ccy,
            )
            continue
        eur = float(value_amount) * scale * fx.rate
        existing = by_period.get(period)
        if existing is None:
            by_period[period] = (eur, [obs_id])
        else:
            # Two release_ids contributing to the same period (e.g. a future
            # revised release alongside the preliminary). Sum and append.
            old_eur, old_ids = existing
            by_period[period] = (old_eur + eur, old_ids + [obs_id])

    return [(p, eur, ids) for p, (eur, ids) in sorted(by_period.items())]


def _gacc_jan_feb_cumulatives_by_year(
    aggregate_label: str, flow: str = "export",
) -> dict[int, tuple[float, list[int]]]:
    """Returns {year: (eur, [obs_ids])} for each Jan+Feb cumulative release
    matching the given partner + flow. Same currency / FX convention as
    `_gacc_aggregate_per_period_totals` so the values are directly
    comparable in a windowed sum.

    Used by the rolling-12mo analysers to fill the Jan + Feb gap on years
    that publish a single combined release rather than separate monthly
    figures. The cumulative value covers both Jan and Feb of the release's
    year; the caller treats it as a 2-month chunk in the window — NOT as
    a January or February monthly observation."""
    with _conn() as conn, conn.cursor() as cur:
        # See `_gacc_aggregate_per_period_totals` for the DISTINCT-ON
        # dedup rationale — same shape, different period_kind.
        cur.execute(
            """
            SELECT period, value_amount, unit, obs_id FROM (
                SELECT DISTINCT ON (
                           o.release_id, o.partner_country, o.period_kind,
                           o.flow, o.hs_code
                       )
                       r.period,
                       o.value_amount,
                       r.unit,
                       o.id AS obs_id
                  FROM observations o
                  JOIN releases r ON r.id = o.release_id
                 WHERE r.source = 'gacc'
                   AND r.currency = 'CNY'
                   AND o.flow = %s
                   AND o.period_kind = 'cumulative_jan_feb'
                   AND o.partner_country = %s
                   AND o.value_amount IS NOT NULL
              ORDER BY o.release_id, o.partner_country, o.period_kind,
                       o.flow, o.hs_code, o.version_seen DESC
            ) latest
            """,
            (flow, aggregate_label),
        )
        rows = cur.fetchall()
    by_year: dict[int, tuple[float, list[int]]] = {}
    for period, value_amount, unit, obs_id in rows:
        scale, currency = parse_unit_scale(unit)
        if scale is None:
            continue
        ccy = currency or "CNY"
        fx = lookups.lookup_fx(ccy, "EUR", period)
        if fx is None:
            continue
        eur = float(value_amount) * scale * fx.rate
        year = period.year
        existing = by_year.get(year)
        if existing is None:
            by_year[year] = (eur, [obs_id])
        else:
            old_eur, old_ids = existing
            by_year[year] = (old_eur + eur, old_ids + [obs_id])
    return by_year


def _gacc_derived_january_by_year(
    aggregate_label: str, flow: str = "export",
) -> dict[int, tuple[float, list[int]]]:
    """Returns {year: (eur, [obs_ids])} for each January recoverable from a
    STANDALONE February release, as `ytd - monthly`.

    GACC usually bundles Chinese-New-Year January and February into one
    cumulative release, which `_gacc_jan_feb_cumulatives_by_year` handles as
    an unsplittable 2-month chunk. 2026 broke that pattern: February was
    published as an ordinary release carrying both a Monthly column (February
    alone) and a YTD column (January + February). When that happens January
    is not missing at all — it is `ytd - monthly` by definition, since the
    cumulative IS Jan+Feb and the monthly IS Feb.

    This is an algebraic identity on two published figures, not interpolation
    and not estimation, which is why it is safe where splitting a combined
    cumulative 50/50 would not be. Both source observations are returned so
    the finding's provenance shows the whole arithmetic chain.

    Without this, a rolling-12mo window ending after February compares 11
    months against a 12-month prior half — the exact lopsided-window fault
    the 2026-05-15 combined-release work was built to remove, reappearing
    from the other side. On the 2026-09-09 August page it put China's
    12-month exports to the EU at -0.4% when the true figure was about
    +9.1%, a sign flip.

    Only years with a real Feb release AND no standalone January observation
    are derived; a year that already has its own January is left alone.
    """
    with _conn() as conn, conn.cursor() as cur:
        # Same DISTINCT-ON dedup shape as `_gacc_aggregate_per_period_totals`.
        # release_kind excludes the bundled Jan+Feb pages: those carry a
        # `cumulative_jan_feb` observation instead and must NOT be split.
        cur.execute(
            """
            SELECT period, period_kind, value_amount, unit, obs_id FROM (
                SELECT DISTINCT ON (
                           o.release_id, o.partner_country, o.period_kind,
                           o.flow, o.hs_code
                       )
                       r.period,
                       o.period_kind,
                       o.value_amount,
                       r.unit,
                       o.id AS obs_id
                  FROM observations o
                  JOIN releases r ON r.id = o.release_id
                 WHERE r.source = 'gacc'
                   AND r.currency = 'CNY'
                   AND r.release_kind <> 'preliminary_jan_feb'
                   AND EXTRACT(MONTH FROM r.period) = 2
                   AND o.flow = %s
                   AND o.period_kind IN ('monthly', 'ytd')
                   AND o.partner_country = %s
                   AND o.value_amount IS NOT NULL
              ORDER BY o.release_id, o.partner_country, o.period_kind,
                       o.flow, o.hs_code, o.version_seen DESC
            ) latest
            """,
            (flow, aggregate_label),
        )
        feb_rows = cur.fetchall()

        # Years that already publish a standalone January — never derive over
        # a figure GACC actually reported.
        cur.execute(
            """
            SELECT DISTINCT EXTRACT(YEAR FROM r.period)::int
              FROM observations o
              JOIN releases r ON r.id = o.release_id
             WHERE r.source = 'gacc'
               AND r.currency = 'CNY'
               AND EXTRACT(MONTH FROM r.period) = 1
               AND o.period_kind = 'monthly'
               AND o.flow = %s
               AND o.partner_country = %s
               AND o.value_amount IS NOT NULL
            """,
            (flow, aggregate_label),
        )
        have_january = {r[0] for r in cur.fetchall()}

    # Collect the Feb monthly and ytd sides per year, summing where several
    # releases contribute to the same slot (mirrors the sibling helpers).
    per_year: dict[int, dict[str, tuple[float, list[int], str | None]]] = {}
    for period, period_kind, value_amount, unit, obs_id in feb_rows:
        scale, currency = parse_unit_scale(unit)
        if scale is None:
            continue
        native = float(value_amount) * scale
        slot = per_year.setdefault(period.year, {})
        prev = slot.get(period_kind)
        if prev is None:
            slot[period_kind] = (native, [obs_id], currency)
        else:
            slot[period_kind] = (prev[0] + native, prev[1] + [obs_id], prev[2])

    out: dict[int, tuple[float, list[int]]] = {}
    for year, slot in per_year.items():
        if year in have_january:
            continue
        if "monthly" not in slot or "ytd" not in slot:
            continue
        feb_native, feb_ids, ccy_m = slot["monthly"]
        ytd_native, ytd_ids, ccy_y = slot["ytd"]
        jan_native = ytd_native - feb_native
        if jan_native <= 0:
            # ytd below its own monthly means the pair is not the clean
            # Jan+Feb cumulative we think it is. Refuse rather than emit a
            # negative or zero month.
            log.warning(
                "Skipping derived January %s for %r/%s — ytd (%s) is not "
                "above the February monthly (%s)",
                year, aggregate_label, flow, ytd_native, feb_native,
            )
            continue
        jan_period = date(year, 1, 1)
        fx = lookups.lookup_fx(ccy_m or ccy_y or "CNY", "EUR", jan_period)
        if fx is None:
            # January's own rate, never February's — a neighbouring month's
            # rate is exactly what `lookups.lookup_fx` now refuses to supply.
            log.info(
                "Cannot derive January %s for %r/%s — no own-month FX rate",
                year, aggregate_label, flow,
            )
            continue
        out[year] = (jan_native * fx.rate, sorted(set(ytd_ids + feb_ids)))
    return out


def _add_jan_feb_combined_to_window(
    *,
    eur_by_period: dict[date, float],
    jan_feb_by_year: dict[int, tuple[float, list[int]]],
    want_months: list[date],
) -> tuple[float, list[int], list[date]]:
    """Given an expected list of calendar months `want_months`, return
    (extra_eur, extra_obs_ids, covered_months) describing how Jan+Feb
    combined observations fill the window's Jan/Feb gap.

    Honest accounting: each Jan+Feb combined observation covers both
    January and February of its year. We add the cumulative value to
    the window once when BOTH calendar months are inside the window AND
    BOTH are missing from per-month monthlies — and we mark both as
    covered. We do NOT split the cumulative 50/50; interpolation would
    invent per-month figures the source never asserted."""
    extra_eur = 0.0
    extra_obs: list[int] = []
    covered: list[date] = []
    want_set = set(want_months)
    for year in {m.year for m in want_months}:
        jan = date(year, 1, 1)
        feb = date(year, 2, 1)
        if jan not in want_set or feb not in want_set:
            continue
        if jan in eur_by_period or feb in eur_by_period:
            # A separate monthly observation exists for at least one of
            # Jan/Feb; skip the combined to avoid double-counting. The
            # caller's missing-month accounting handles the remaining
            # gap (where derivation from a separate Feb release is a
            # potential follow-up enhancement).
            continue
        if year not in jan_feb_by_year:
            continue
        eur, ids = jan_feb_by_year[year]
        extra_eur += eur
        extra_obs.extend(ids)
        covered.append(jan)
        covered.append(feb)
    return extra_eur, extra_obs, covered


def _insert_gacc_aggregate_yoy_finding(
    analysis_run_id: int,
    agg: dict,
    anchor_period: date,
    start_curr: date,
    end_curr: date,
    start_prior: date,
    end_prior: date,
    current_eur: float,
    prior_eur: float,
    yoy_pct: float,
    series: list[tuple[date, float, list[int]]],
    obs_ids: list[int],
    flow: str = "export",
    partial_window: bool = False,
    missing_curr: list[date] | None = None,
    missing_prior: list[date] | None = None,
    ytd_block: dict | None = None,
    sm_block: dict | None = None,
    jan_feb_combined_years: list[int] | None = None,
    jan_derived_years: list[int] | None = None,
) -> findings_io.EmitAction:
    direction = "up" if yoy_pct > 0 else "down"
    flow_label = "China exports to" if flow == "export" else "China imports from"
    flow_subkind_suffix = "" if flow == "export" else "_import"

    title = (
        f"GACC aggregate ({flow_label} {agg['raw_label']}): rolling 12mo to "
        f"{end_curr.strftime('%Y-%m')}: €{current_eur/1e9:,.2f}B "
        f"({yoy_pct*100:+.1f}% {direction} YoY)"
    )

    body_lines = [
        f"GACC aggregate: {agg['raw_label']} (kind={agg['aggregate_kind']})",
        f"Direction: {flow_label} {agg['raw_label']}",
        "",
        f"Rolling 12 months ending {end_curr.strftime('%Y-%m')}:",
        f"  Value:  €{current_eur:,.0f} ({yoy_pct*100:+.2f}% YoY vs €{prior_eur:,.0f})",
    ]
    if ytd_block is not None:
        body_lines += [
            "",
            f"Year-to-date through {end_curr.strftime('%Y-%m')}:",
            f"  Value:  €{ytd_block['current_eur']:,.0f} "
            f"({ytd_block['yoy_pct']*100:+.2f}% YoY vs €{ytd_block['prior_eur']:,.0f})",
            f"  ({ytd_block['months_in_ytd']} months cumulative)",
        ]
    if sm_block is not None:
        body_lines += [
            "",
            f"Single-month ({end_curr.strftime('%Y-%m')}) vs same month prior year:",
            f"  Value:  €{sm_block['current_eur']:,.0f} "
            f"({sm_block['yoy_pct']*100:+.2f}% YoY vs €{sm_block['prior_eur']:,.0f})",
        ]
    body_lines += [
        "",
        ("This is GACC-side data only; no Eurostat counterpart exists for "
         "non-EU partner aggregates. Cross-reference with UN Comtrade or "
         "destination-country customs data when corroborating."),
    ]
    caveat_codes: list[str] = []
    if partial_window:
        caveat_codes.append("partial_window")
        n_missing = len(missing_curr or []) + len(missing_prior or [])
        missing_strs = ", ".join(
            d.strftime("%Y-%m") for d in (missing_curr or []) + (missing_prior or [])
        )
        body_lines.append("")
        body_lines.append(
            f"⚠ PARTIAL WINDOW: {n_missing} of 24 months missing from this window "
            f"({missing_strs}). Sums are over available data only; treat the "
            f"YoY as approximate. See caveat 'partial_window'."
        )
    if jan_derived_years:
        caveat_codes.append("jan_derived_from_feb")
        dyears = ", ".join(str(y) for y in sorted(jan_derived_years))
        body_lines.append("")
        body_lines.append(
            f"ℹ JANUARY DERIVED: January {dyears} is not published as its own "
            f"GACC release; it is computed as (February-release YTD − "
            f"February-release Monthly), an exact identity on two published "
            f"figures rather than an estimate. Both source observations are "
            f"cited. See caveat 'jan_derived_from_feb'."
        )
    if jan_feb_combined_years:
        caveat_codes.append("jan_feb_combined")
        years_str = ", ".join(str(y) for y in sorted(jan_feb_combined_years))
        body_lines.append("")
        body_lines.append(
            f"ℹ JAN+FEB CUMULATIVE USED: This rolling-12mo sum includes a "
            f"Jan+Feb cumulative chunk for year(s) {years_str} — GACC's "
            f"Chinese-New-Year combined release format. The cumulative is "
            f"added once as a 2-month sum; the source doesn't publish "
            f"separate January and February monthly figures for these years "
            f"and we don't synthesise them. See caveat 'jan_feb_combined'."
        )

    detail = {
        "method": "gacc_aggregate_yoy_v5_jan_feb_combined_caveat",
        "method_query": {
            "source": "observations (source=gacc)",
            "flow": flow,
            "partner_country_label": agg["raw_label"],
            "aggregate_kind": agg["aggregate_kind"],
            "rolling_window_months": 12,
        },
        "aggregate": {
            "alias_id": agg["alias_id"],
            "raw_label": agg["raw_label"],
            "kind": agg["aggregate_kind"],
        },
        "windows": {
            "current_start": start_curr.isoformat(), "current_end": end_curr.isoformat(),
            "prior_start": start_prior.isoformat(), "prior_end": end_prior.isoformat(),
        },
        "totals": {
            "current_12mo_eur": current_eur,
            "prior_12mo_eur": prior_eur,
            "delta_eur": current_eur - prior_eur,
            "yoy_pct": yoy_pct,
            "partial_window": partial_window,
            "missing_months_current": [d.isoformat() for d in (missing_curr or [])],
            "missing_months_prior": [d.isoformat() for d in (missing_prior or [])],
            # Years that contributed a Jan+Feb cumulative observation
            # to the windowed sum (GACC's Chinese-New-Year publishing
            # pattern; see caveat 'jan_feb_combined'). Empty list when
            # no combined-release coverage was used.
            "jan_feb_combined_years": sorted(jan_feb_combined_years or []),
            "jan_derived_years": sorted(jan_derived_years or []),
            # YTD cumulative — Jan..anchor of current year vs same range
            # prior year. Null when either side is missing (GACC's Jan-Feb-
            # combined gap means early-year anchors often lack a comparable
            # prior-year YTD). Soapbox / Merics "Jan-N exports +X% YoY" register.
            "ytd_cumulative": ytd_block,
            # Single-month YoY — anchor month vs same month prior year.
            # Null when prior month is missing. Soapbox A3 register
            # ("EU-X trade Feb 2026 -16.2% YoY").
            "single_month": sm_block,
        },
        "monthly_series": [
            {"period": p.isoformat(), "value_eur": e}
            for (p, e, _) in series
            if start_prior <= p <= end_curr
        ],
        "caveat_codes": caveat_codes,
    }
    score = abs(yoy_pct)
    subkind = f"gacc_aggregate_yoy{flow_subkind_suffix}"
    current_end_yyyymm = end_curr.strftime("%Y-%m")

    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_gacc_aggregate_yoy(
                agg["alias_id"], agg["aggregate_kind"], current_end_yyyymm,
            ),
            value_fields={
                "method": detail["method"],
                "yoy_pct": round(yoy_pct, 6),
                "current_eur": round(current_eur, 2),
                "prior_eur": round(prior_eur, 2),
                "partial_window": partial_window,
                # New v4 operators: include in the value signature so a
                # finding gets superseded when either side moves on a re-run
                # (otherwise a YTD shift on stable rolling-12mo would not
                # trigger an update).
                "ytd_yoy_pct": (
                    round(ytd_block["yoy_pct"], 6) if ytd_block else None
                ),
                "sm_yoy_pct": (
                    round(sm_block["yoy_pct"], 6) if sm_block else None
                ),
            },
            observation_ids=sorted(set(obs_ids)),
            score=score,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


# =============================================================================
# GACC-bilateral aggregate YoY: EU bloc + single-country GACC partners.
# =============================================================================
# Complementary to `gacc_aggregate_yoy`: that one covers multi-country non-EU
# aggregates (ASEAN, RCEP, Africa, Latin America, Belt & Road, world Total).
# This one covers the gap surfaced by the 2026-05-12 Soapbox A1 re-test —
# the EU bloc and individual partner countries. The article's lead claim
# ("China's exports to the EU reached US$201bn ... +19% YoY in Jan-Apr 2026")
# is a bilateral YTD-cumulative figure that nothing in the existing pipeline
# emits as a finding, though the underlying observations are in the DB.
#
# Each finding carries three YoY operators side-by-side in detail.totals:
# - rolling_12mo: 12mo to anchor vs 12mo to anchor-12 (matches the existing
#   gacc_aggregate_yoy operator)
# - ytd_cumulative: Jan-to-anchor of current year vs Jan-to-anchor of prior
#   year (the Soapbox A1 framing)
# - single_month: anchor month vs same month prior year (the Soapbox A3
#   framing, "EU exports to China Feb 2026 -16.2% YoY")
# Sharing one finding keeps the supersede chain coherent — when underlying
# data revises, all three operators move together.

GACC_BILATERAL_TREND_SOURCE_URL = "analysis://gacc_bilateral_aggregate_yoy/v1"


def _gacc_partner_ytd_by_period(
    partner_label: str, flow: str,
) -> dict[date, tuple[float, list[int]]]:
    """Return {period: (eur_total, [obs_ids])} for the partner's
    period_kind='ytd' observations. Same currency + FX convention as
    `_gacc_aggregate_per_period_totals` so values are directly comparable."""
    with _conn() as conn, conn.cursor() as cur:
        # DISTINCT ON dedup — same rationale as
        # `_gacc_aggregate_per_period_totals`.
        cur.execute(
            """
            SELECT period, value_amount, unit, obs_id FROM (
                SELECT DISTINCT ON (
                           o.release_id, o.partner_country, o.period_kind,
                           o.flow, o.hs_code
                       )
                       r.period,
                       o.value_amount,
                       r.unit,
                       o.id AS obs_id
                  FROM observations o
                  JOIN releases r ON r.id = o.release_id
                 WHERE r.source = 'gacc'
                   AND r.currency = 'CNY'
                   AND o.flow = %s
                   AND o.period_kind = 'ytd'
                   AND o.partner_country = %s
                   AND o.value_amount IS NOT NULL
              ORDER BY o.release_id, o.partner_country, o.period_kind,
                       o.flow, o.hs_code, o.version_seen DESC
            ) latest
            ORDER BY period, obs_id
            """,
            (flow, partner_label),
        )
        rows = cur.fetchall()
    by_period: dict[date, tuple[float, list[int]]] = {}
    for period, value_amount, unit, obs_id in rows:
        scale, currency = parse_unit_scale(unit)
        if scale is None:
            continue
        ccy = currency or "CNY"
        fx = lookups.lookup_fx(ccy, "EUR", period)
        if fx is None:
            continue
        eur = float(value_amount) * scale * fx.rate
        existing = by_period.get(period)
        if existing is None:
            by_period[period] = (eur, [obs_id])
        else:
            old_eur, old_ids = existing
            by_period[period] = (old_eur + eur, old_ids + [obs_id])
    return by_period


def detect_gacc_bilateral_aggregate_yoy(
    flow: str = "export",
    partner_labels: list[str] | None = None,
    yoy_threshold_pct: float = 0.0,
) -> dict[str, int]:
    """For each (bilateral partner, anchor_period) where ≥1 of the three
    YoY operators can be computed, emit one finding under subkind
    'gacc_bilateral_aggregate_yoy[_import]'.

    Coverage: EU bloc (country_aliases.aggregate_kind='eu_bloc') plus
    every single-country partner (aggregate_kind IS NULL) that has at
    least one matching GACC observation. The multi-country non-EU
    aggregates remain the domain of `detect_gacc_aggregate_yoy`.

    `flow`: 'export' (China selling to partner) or 'import' (China buying).
    `partner_labels`: subset of partner raw_labels. Default: all eligible.
    `yoy_threshold_pct`: minimum |rolling_12mo_yoy_pct| to emit. Default 0.0
        emits one finding per (partner, anchor) regardless of size — useful
        for state-of-play renders that want a finding for every period.

    Returns counts: emitted, inserted_new, confirmed_existing, superseded,
    skipped_insufficient_history, skipped_zero_prior, skipped_below_threshold.
    """
    if flow not in ("export", "import"):
        raise ValueError(f"flow must be 'export' or 'import'; got {flow!r}")

    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_insufficient_history": 0,
        "skipped_zero_prior": 0,
        "skipped_below_threshold": 0,
        "skipped_no_partners": 0,
    }

    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        if partner_labels:
            cur.execute(
                """
                SELECT id AS alias_id, raw_label, aggregate_kind
                  FROM country_aliases
                 WHERE source = 'gacc'
                   AND raw_label = ANY(%s)
                   AND (aggregate_kind = 'eu_bloc' OR aggregate_kind IS NULL)
              ORDER BY raw_label
                """,
                (partner_labels,),
            )
        else:
            cur.execute(
                """
                SELECT id AS alias_id, raw_label, aggregate_kind
                  FROM country_aliases
                 WHERE source = 'gacc'
                   AND (aggregate_kind = 'eu_bloc' OR aggregate_kind IS NULL)
              ORDER BY aggregate_kind NULLS LAST, raw_label
                """
            )
        partners = [dict(r) for r in cur.fetchall()]

    if not partners:
        counts["skipped_no_partners"] += 1
        return counts

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (GACC_BILATERAL_TREND_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for p in partners:
            monthly_series = _gacc_aggregate_per_period_totals(p["raw_label"], flow=flow)
            if not monthly_series:
                counts["skipped_insufficient_history"] += 1
                continue
            ytd_by_period = _gacc_partner_ytd_by_period(p["raw_label"], flow=flow)
            # Jan+Feb cumulative observations (when GACC bundles the
            # Chinese-New-Year months into one combined release). The
            # rolling-12mo window uses each as a 2-month chunk filling
            # the Jan/Feb gap for the release's year.
            jan_feb_by_year = _gacc_jan_feb_cumulatives_by_year(
                p["raw_label"], flow=flow,
            )
            eur_by_period: dict[date, float] = {pd: e for pd, e, _ in monthly_series}
            obs_by_period: dict[date, list[int]] = {pd: ids for pd, _, ids in monthly_series}
            periods_sorted = sorted(eur_by_period.keys())
            # Fill any January recoverable from a standalone February
            # release as `ytd - monthly`. Done AFTER `periods_sorted` so a
            # derived January fills windows but never becomes an ANCHOR:
            # GACC published no January release, so a finding dated "as at
            # January" would imply a release that does not exist.
            derived_jan = _gacc_derived_january_by_year(p["raw_label"], flow=flow)
            derived_jan_periods: set[date] = set()
            for _yr, (_eur, _ids) in derived_jan.items():
                _jan = date(_yr, 1, 1)
                if _jan not in eur_by_period:
                    eur_by_period[_jan] = _eur
                    obs_by_period[_jan] = _ids
                    derived_jan_periods.add(_jan)


            for t in periods_sorted:
                # ----- 12mo rolling YoY -----
                start_curr = _months_back(t, 11)
                end_curr   = t
                start_prior = _months_back(t, 23)
                end_prior   = _months_back(t, 12)
                want = []
                pd = start_prior
                while pd <= end_curr:
                    want.append(pd)
                    pd = _months_back(pd, -1)
                want_curr = [pd for pd in want if start_curr <= pd <= end_curr]
                want_prior = [pd for pd in want if start_prior <= pd <= end_prior]
                # Jan+Feb cumulative coverage from combined releases per
                # window-half (so missing-month accounting stays exact).
                extra_curr_eur, extra_curr_obs, covered_curr = _add_jan_feb_combined_to_window(
                    eur_by_period=eur_by_period,
                    jan_feb_by_year=jan_feb_by_year,
                    want_months=want_curr,
                )
                extra_prior_eur, extra_prior_obs, covered_prior = _add_jan_feb_combined_to_window(
                    eur_by_period=eur_by_period,
                    jan_feb_by_year=jan_feb_by_year,
                    want_months=want_prior,
                )
                covered_curr_set = set(covered_curr)
                covered_prior_set = set(covered_prior)
                missing_curr = [
                    pd for pd in want_curr
                    if pd not in eur_by_period and pd not in covered_curr_set
                ]
                missing_prior = [
                    pd for pd in want_prior
                    if pd not in eur_by_period and pd not in covered_prior_set
                ]
                n_curr = 12 - len(missing_curr)
                n_prior = 12 - len(missing_prior)
                if n_curr < 8 or n_prior < 8:
                    counts["skipped_insufficient_history"] += 1
                    continue
                partial_window = (len(missing_curr) + len(missing_prior)) > 0
                current_eur = (
                    sum(eur_by_period[pd] for pd in want_curr if pd in eur_by_period)
                    + extra_curr_eur
                )
                prior_eur = (
                    sum(eur_by_period[pd] for pd in want_prior if pd in eur_by_period)
                    + extra_prior_eur
                )
                if prior_eur == 0:
                    counts["skipped_zero_prior"] += 1
                    continue
                rolling_yoy = (current_eur - prior_eur) / abs(prior_eur)
                if abs(rolling_yoy) < yoy_threshold_pct:
                    counts["skipped_below_threshold"] += 1
                    continue

                # ----- YTD cumulative YoY -----
                # YTD at T = Jan..T of T's year (read from period_kind='ytd' obs).
                # YTD prior = same range one year earlier — look up the YTD
                # observation at the equivalent month of the prior year.
                ytd_block: dict | None = None
                t_minus_12 = date(t.year - 1, t.month, 1)
                curr_ytd = ytd_by_period.get(t)
                prior_ytd = ytd_by_period.get(t_minus_12)
                if curr_ytd is not None and prior_ytd is not None:
                    curr_ytd_eur, curr_ytd_obs = curr_ytd
                    prior_ytd_eur, prior_ytd_obs = prior_ytd
                    if prior_ytd_eur != 0:
                        ytd_yoy = (curr_ytd_eur - prior_ytd_eur) / abs(prior_ytd_eur)
                        ytd_block = {
                            "current_eur": curr_ytd_eur,
                            "prior_eur": prior_ytd_eur,
                            "delta_eur": curr_ytd_eur - prior_ytd_eur,
                            "yoy_pct": ytd_yoy,
                            "months_in_ytd": t.month,
                            "prior_period": t_minus_12.isoformat(),
                        }

                # ----- Single-month YoY -----
                sm_block: dict | None = None
                curr_sm = eur_by_period.get(t)
                prior_sm = eur_by_period.get(t_minus_12)
                if curr_sm is not None and prior_sm is not None and prior_sm != 0:
                    sm_yoy = (curr_sm - prior_sm) / abs(prior_sm)
                    sm_block = {
                        "current_eur": curr_sm,
                        "prior_eur": prior_sm,
                        "delta_eur": curr_sm - prior_sm,
                        "yoy_pct": sm_yoy,
                        "current_period": t.isoformat(),
                        "prior_period": t_minus_12.isoformat(),
                    }

                obs_ids: list[int] = []
                for pd in want_curr + want_prior:
                    obs_ids.extend(obs_by_period.get(pd, []))
                obs_ids.extend(extra_curr_obs)
                obs_ids.extend(extra_prior_obs)
                if curr_ytd is not None:
                    obs_ids.extend(curr_ytd[1])
                if prior_ytd is not None:
                    obs_ids.extend(prior_ytd[1])

                jan_feb_years_used = sorted(
                    {m.year for m in covered_curr + covered_prior}
                )
                jan_derived_used = sorted(
                    {d.year for d in derived_jan_periods
                     if start_prior <= d <= end_curr}
                )
                action = _insert_gacc_bilateral_aggregate_yoy_finding(
                    analysis_run_id, p, t,
                    start_curr, end_curr, start_prior, end_prior,
                    current_eur, prior_eur, rolling_yoy,
                    ytd_block, sm_block,
                    monthly_series, obs_ids, flow=flow,
                    partial_window=partial_window,
                    missing_curr=missing_curr,
                    missing_prior=missing_prior,
                    jan_feb_combined_years=jan_feb_years_used,
                    jan_derived_years=jan_derived_used,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("GACC-bilateral-aggregate YoY analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _insert_gacc_bilateral_aggregate_yoy_finding(
    analysis_run_id: int,
    partner: dict,
    anchor_period: date,
    start_curr: date,
    end_curr: date,
    start_prior: date,
    end_prior: date,
    current_eur: float,
    prior_eur: float,
    rolling_yoy: float,
    ytd_block: dict | None,
    sm_block: dict | None,
    monthly_series: list[tuple[date, float, list[int]]],
    obs_ids: list[int],
    flow: str = "export",
    partial_window: bool = False,
    missing_curr: list[date] | None = None,
    missing_prior: list[date] | None = None,
    jan_feb_combined_years: list[int] | None = None,
    jan_derived_years: list[int] | None = None,
) -> findings_io.EmitAction:
    direction = "up" if rolling_yoy > 0 else "down"
    flow_label = "China exports to" if flow == "export" else "China imports from"
    flow_subkind_suffix = "" if flow == "export" else "_import"

    title = (
        f"GACC bilateral ({flow_label} {partner['raw_label']}): rolling 12mo to "
        f"{end_curr.strftime('%Y-%m')}: €{current_eur/1e9:,.2f}B "
        f"({rolling_yoy*100:+.1f}% {direction} YoY)"
    )

    body_lines = [
        f"GACC bilateral partner: {partner['raw_label']} "
        f"(kind={partner['aggregate_kind'] or 'single_country'})",
        f"Direction: {flow_label} {partner['raw_label']}",
        "",
        f"Rolling 12 months ending {end_curr.strftime('%Y-%m')}:",
        f"  Value:  €{current_eur:,.0f} ({rolling_yoy*100:+.2f}% YoY vs €{prior_eur:,.0f})",
    ]
    if ytd_block is not None:
        body_lines += [
            "",
            f"Year-to-date through {end_curr.strftime('%Y-%m')}:",
            f"  Value:  €{ytd_block['current_eur']:,.0f} "
            f"({ytd_block['yoy_pct']*100:+.2f}% YoY vs €{ytd_block['prior_eur']:,.0f})",
            f"  ({ytd_block['months_in_ytd']} months cumulative)",
        ]
    if sm_block is not None:
        body_lines += [
            "",
            f"Single-month ({end_curr.strftime('%Y-%m')}) vs same month prior year:",
            f"  Value:  €{sm_block['current_eur']:,.0f} "
            f"({sm_block['yoy_pct']*100:+.2f}% YoY vs €{sm_block['prior_eur']:,.0f})",
        ]
    body_lines += [
        "",
        ("GACC-side data only; the bilateral counterpart from the partner's "
         "own customs authority (Eurostat for EU members, HMRC for UK) is "
         "tracked via the mirror_gap and hs_group_yoy families. The bilateral "
         "aggregate here is the editorial register Soapbox / Merics quote "
         "directly — \"China-X trade rose Y%\" — and the natural framing for "
         "Jan-N month-to-date headlines."),
    ]

    caveat_codes: list[str] = []
    if partial_window:
        caveat_codes.append("partial_window")
        n_missing = len(missing_curr or []) + len(missing_prior or [])
        missing_strs = ", ".join(
            d.strftime("%Y-%m") for d in (missing_curr or []) + (missing_prior or [])
        )
        body_lines.append("")
        body_lines.append(
            f"⚠ PARTIAL WINDOW: {n_missing} of 24 months missing from the rolling-12mo window "
            f"({missing_strs}). For 2026 onwards GACC publishes February as "
            f"its own release and a January monthly can be derived from "
            f"(Feb-release YTD − Feb-release Monthly); the derivation is "
            f"queued as a follow-up. Sums are over available data; treat "
            f"the YoY as approximate. The YTD operator is unaffected — "
            f"it reads each year's YTD cell directly. See caveat "
            f"'partial_window'."
        )
    if jan_derived_years:
        caveat_codes.append("jan_derived_from_feb")
        dyears = ", ".join(str(y) for y in sorted(jan_derived_years))
        body_lines.append("")
        body_lines.append(
            f"ℹ JANUARY DERIVED: January {dyears} is not published as its own "
            f"GACC release; it is computed as (February-release YTD − "
            f"February-release Monthly), an exact identity on two published "
            f"figures rather than an estimate. Both source observations are "
            f"cited. See caveat 'jan_derived_from_feb'."
        )
    if jan_feb_combined_years:
        caveat_codes.append("jan_feb_combined")
        years_str = ", ".join(str(y) for y in sorted(jan_feb_combined_years))
        body_lines.append("")
        body_lines.append(
            f"ℹ JAN+FEB CUMULATIVE USED: This rolling-12mo sum includes a "
            f"Jan+Feb cumulative chunk for year(s) {years_str} — GACC's "
            f"Chinese-New-Year combined release format. The cumulative is "
            f"added once as a 2-month sum; the source doesn't publish "
            f"separate January and February monthly figures for these "
            f"years and we don't synthesise them. The 12mo total and YoY "
            f"are based on honest accounting (full 12 months of data); a "
            f"per-month series for these years isn't available. See caveat "
            f"'jan_feb_combined'."
        )

    detail = {
        "method": "gacc_bilateral_aggregate_yoy_v2_jan_feb_combined_caveat",
        "method_query": {
            "source": "observations (source=gacc)",
            "flow": flow,
            "partner_country_label": partner["raw_label"],
            "aggregate_kind": partner["aggregate_kind"],
            "rolling_window_months": 12,
        },
        "partner": {
            "alias_id": partner["alias_id"],
            "raw_label": partner["raw_label"],
            "kind": partner["aggregate_kind"] or "single_country",
        },
        "windows": {
            "current_start": start_curr.isoformat(), "current_end": end_curr.isoformat(),
            "prior_start": start_prior.isoformat(), "prior_end": end_prior.isoformat(),
        },
        "totals": {
            # 12mo rolling — the primary operator + the one the analyser uses
            # for scoring and supersede-chain triggering. Sub-keys mirror the
            # hs_group_yoy "totals" block so downstream renders can share
            # formatters.
            "current_12mo_eur": current_eur,
            "prior_12mo_eur": prior_eur,
            "delta_eur": current_eur - prior_eur,
            "yoy_pct": rolling_yoy,
            "partial_window": partial_window,
            "missing_months_current": [d.isoformat() for d in (missing_curr or [])],
            "missing_months_prior": [d.isoformat() for d in (missing_prior or [])],
            # Years that contributed a Jan+Feb cumulative observation
            # to the windowed sum (GACC's Chinese-New-Year publishing
            # pattern; see caveat 'jan_feb_combined'). Empty list when
            # no combined-release coverage was used.
            "jan_feb_combined_years": sorted(jan_feb_combined_years or []),
            "jan_derived_years": sorted(jan_derived_years or []),
            # YTD cumulative — Jan..anchor of current year vs same range prior
            # year. Null when either side is missing. This is the Soapbox A1
            # editorial register ("Jan-Apr exports +19% YoY").
            "ytd_cumulative": ytd_block,
            # Single-month YoY — anchor month vs same month prior year. The
            # Soapbox A3 register ("Feb 2026 -16.2% YoY"). Null when prior
            # month is missing.
            "single_month": sm_block,
        },
        "monthly_series": [
            {"period": p.isoformat(), "value_eur": e}
            for (p, e, _) in monthly_series
            if start_prior <= p <= end_curr
        ],
        "caveat_codes": caveat_codes,
    }
    score = abs(rolling_yoy)
    subkind = f"gacc_bilateral_aggregate_yoy{flow_subkind_suffix}"
    current_end_yyyymm = end_curr.strftime("%Y-%m")

    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_gacc_bilateral_aggregate_yoy(
                partner["alias_id"], current_end_yyyymm,
            ),
            value_fields={
                "method": detail["method"],
                "yoy_pct": round(rolling_yoy, 6),
                "current_eur": round(current_eur, 2),
                "prior_eur": round(prior_eur, 2),
                "ytd_yoy_pct": (
                    round(ytd_block["yoy_pct"], 6) if ytd_block else None
                ),
                "sm_yoy_pct": (
                    round(sm_block["yoy_pct"], 6) if sm_block else None
                ),
                "partial_window": partial_window,
            },
            observation_ids=sorted(set(obs_ids)),
            score=score,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


# =============================================================================
# GACC commodity YoY: the headline-commodity catalogue (sections 5/6).
# =============================================================================
# Added 2026-07-14 (dev_notes/2026-07-14-gacc-commodity-highlights.md) after
# FT coverage of the June GACC drop led with sector facts (cars +71% YoY to
# 1.06mn units) that the partners-only GACC page couldn't show. Sections 5/6
# are GACC's own curated ~30-commodity list (no HS codes), China↔world, with
# physical quantity + value. One finding per (commodity, anchor), subkind
# 'gacc_commodity_yoy[_import]'.
#
# Denomination differs from the partner families ON PURPOSE: value YoYs here
# are computed in native CNY (canonical releases), matching GACC's own
# published comparison basis — every cumulative YoY we emit is cross-checked
# against the pct printed on the page, and a divergence beyond rounding
# blocks emission. EUR appears as display levels only (converted at the
# anchor month's rate). The partner families are EUR-denominated
# (rolling-window sums need a common currency); a same-basis cross-check
# like this one isn't available there. Caveat code 'cny_denominated' marks
# the distinction for the drawer.
#
# Single-month prior-year values are DERIVED, not read from the prior year's
# page: prior-May = (prior-year 1-5 cumulative on the May page) minus
# (prior-year 1-4 cumulative on the April page), both current-era pages.
# Two reasons: (1) the catalogue's labels drift across eras ("Agricultural"
# → "Agriculture products", "Grain" → "Grain food"), so a cross-era label
# join silently loses renamed commodities; (2) GACC revises — the prior-year
# columns on current pages carry the revised basis its own published YoY
# uses, so differencing them compares like with like. The residual vs the
# original prior-year page is ~0.3% (cars, May 2025: derived 69.3万 vs
# originally-published 69.5万). Quantity YoY (unitless, FX-free) is derived
# the same way and is often the more quotable number ("+42.6% by volume").

GACC_COMMODITY_TREND_SOURCE_URL = "analysis://gacc_commodity_yoy/v1"

# Our recomputed cumulative YoY must agree with the pct GACC printed on the
# same page to within ROUNDING — but "rounding" is value-dependent: GACC
# computes its published pct on unrounded internal values while the table
# prints value cells at 0.1 (CNY 100M) precision, so recomputing from the
# printed cells inherits up to ±0.05 on each side. Propagated through
# pct = (c−p)/p that is 0.05·(c+p)/p² (×100 for pp) — negligible for the
# big commodities (prior ~4,000 → ~0.005pp) but several tenths of a pp for
# small ones (Rice 2019, prior ~15 → ~0.4pp legitimately). The floor term
# covers GACC's own 1-decimal pct rounding. Beyond the propagated bound,
# something is structurally wrong — a misread column, a scale shift — and
# the finding must not emit.
GACC_COMMODITY_CROSSCHECK_FLOOR_PP = 0.06


def _gacc_commodity_crosscheck_tolerance_pp(current: float, prior: float) -> float:
    propagated = 100.0 * 0.05 * (abs(current) + abs(prior)) / (prior * prior)
    return GACC_COMMODITY_CROSSCHECK_FLOOR_PP + propagated


# ---------------------------------------------------------------------------
# Catalogue-rename aliases.
#
# The family's default is that a renamed commodity starts a FRESH series
# (see _gacc_commodity_history's docstring): splicing two labels that turn
# out to be different catalogue lines is far worse than losing continuity.
# But GACC sometimes renames a line it keeps publishing unchanged, and then
# the default splits one real series in two — losing the 12-month trend and
# any run-rate that spans the change.
#
# This map is the narrow, evidence-based exception. An entry earns its place
# ONLY when GACC printed BOTH labels for the same period with identical
# value, quantity and unit — i.e. the rename is provably cosmetic. Nothing
# fuzzy: near-matching names ("Machine tools*" the aggregate vs "Machine
# tools" the leaf) are exactly the collision the keying guards against.
#
# Verified entries:
#   Integrated circuits / Integrated Circuits → Electronic integrated
#   circuits. GACC ran both lines in parallel on the English section-5 and
#   section-6 pages for 2026-02, -03 and -04, with byte-identical figures
#   (e.g. 2026-04 exports: both 2,143.4 CNY 100M, 320.4 "100 Million PCS"),
#   then retired the old label from 2026-05. The 2026-07 CN-sourced release
#   uses the new label, so the Chinese dictionary agrees with current
#   English — this is GACC's catalogue moving, not our two ingest paths
#   disagreeing.
#
# Keys are casefolded so 'Integrated Circuits' (section 6's capitalisation)
# and 'Integrated circuits' (section 5's) both resolve.
_GACC_COMMODITY_LABEL_ALIASES: dict[str, str] = {
    "integrated circuits": "Electronic integrated circuits",
}


def _canonical_gacc_commodity_label(label: str) -> str:
    """Canonical label for a GACC commodity, collapsing verified renames.

    Unknown labels pass through untouched — the map is an allow-list, so a
    future rename we haven't checked still gets the safe default (a fresh
    series) rather than a guessed merge."""
    return _GACC_COMMODITY_LABEL_ALIASES.get(label.strip().casefold(), label)


def _gacc_commodity_history(flow: str) -> dict[tuple[str, bool], dict[date, dict]]:
    """{(commodity_label, is_aggregate): {period: row}} for canonical-CNY
    section-5/6 pages.

    The key carries the aggregate flag because a starred aggregate and a leaf
    can share a label after star-stripping: 2021-era import pages titled the
    machinery-&-electrical aggregate "Machine tools*" (GACC's early English
    for 机电产品) while an indented leaf "Machine tools" (Set) sat inside it.
    Keyed by label alone the two series overwrite each other and the mixed
    YoY is garbage — caught in the wild by the published-pct cross-check,
    which is exactly the failure mode it exists for.

    Each row merges the commodity's observations at that period:
      'monthly'  — {value, quantity, obs_id} (absent on Jan-Feb combined)
      'ytd'      — {value, quantity, obs_id} ('cumulative_jan_feb' rows land
                    here too, flagged 'is_jan_feb_combined': the cumulative IS
                    the YTD through February)
      'source_row' — the page row verbatim (prior-year cumulatives, published
                    YoY pcts, is_aggregate, quantity_unit)
      'unit'     — the release's Unit annotation (for EUR conversion)

    Labels are era-consistent but drift across years; callers must never join
    the same label across eras (see the family comment — the differencing
    design exists precisely so they don't have to)."""
    section = 5 if flow == "export" else 6
    with _conn() as conn, conn.cursor() as cur:
        # DISTINCT ON: latest version_seen per (release, commodity, kind) —
        # same versioned-re-scrape dedup rationale as
        # _gacc_aggregate_per_period_totals.
        cur.execute(
            """
            SELECT period, period_kind, commodity_label, value_amount,
                   quantity, source_row, unit, obs_id FROM (
                SELECT DISTINCT ON (o.release_id, o.commodity_label,
                                    (o.source_row->>'is_aggregate'),
                                    o.period_kind)
                       r.period, o.period_kind, o.commodity_label,
                       o.value_amount, o.quantity, o.source_row,
                       r.unit, o.id AS obs_id
                  FROM observations o
                  JOIN releases r ON r.id = o.release_id
                 WHERE r.source = 'gacc'
                   AND r.section_number = %s
                   AND r.currency = 'CNY'
                   AND o.flow = %s
                   AND o.commodity_label IS NOT NULL
              ORDER BY o.release_id, o.commodity_label,
                       (o.source_row->>'is_aggregate'), o.period_kind,
                       o.version_seen DESC
            ) latest
            ORDER BY commodity_label, period
            """,
            (section, flow),
        )
        rows = cur.fetchall()

    hist: dict[tuple[str, bool], dict[date, dict]] = {}
    for period, kind, label, value, quantity, source_row, unit, obs_id in rows:
        is_aggregate = bool((source_row or {}).get("is_aggregate"))
        canonical = _canonical_gacc_commodity_label(label)
        slot = hist.setdefault((canonical, is_aggregate), {}).setdefault(
            period, {"unit": unit})
        entry = {
            "value": float(value) if value is not None else None,
            "quantity": float(quantity) if quantity is not None else None,
            "obs_id": obs_id,
        }
        slot_kind = "ytd" if kind == "cumulative_jan_feb" else kind
        if kind == "cumulative_jan_feb":
            entry["is_jan_feb_combined"] = True
        existing = slot.get(slot_kind)
        if existing is not None and canonical != label:
            # Both the old and new label are live for this period (GACC runs
            # them in parallel through a rename). The alias entry asserts
            # they're the same line, so they MUST agree — if they don't, the
            # alias is wrong and merging would fabricate a series. Keep the
            # row already held, drop the alias's, and say so loudly rather
            # than letting a bad merge reach a finding.
            if (existing.get("value") != entry.get("value")
                    or existing.get("quantity") != entry.get("quantity")):
                log.error(
                    "GACC commodity alias conflict at %s (%s): %r and %r "
                    "disagree (%s/%s vs %s/%s) — the alias is not a pure "
                    "rename; leaving the existing series untouched",
                    period, flow, label, canonical, existing.get("value"),
                    existing.get("quantity"), entry.get("value"),
                    entry.get("quantity"))
            continue
        slot[slot_kind] = entry
        slot["source_row"] = source_row or {}
    return hist


def _prior_cum(row: dict | None, field: str) -> float | None:
    """Prior-year cumulative value/quantity from a page row's source_row,
    tolerating both the regular ('prior_year_ytd_*') and Jan-Feb combined
    ('prior_year_cumulative_*') field namings."""
    if row is None:
        return None
    src = row.get("source_row") or {}
    v = src.get(f"prior_year_ytd_{field}")
    if v is None:
        v = src.get(f"prior_year_cumulative_{field}")
    return float(v) if v is not None else None


def detect_gacc_commodity_yoy(
    flow: str = "export",
    yoy_threshold_pct: float = 0.0,
) -> dict[str, int]:
    """For each (commodity, anchor period) on GACC's section-5/6 headline
    catalogue, emit a finding carrying single-month + cumulative-YTD YoY in
    native CNY (value) and units (quantity), with EUR display levels.
    Subkind 'gacc_commodity_yoy[_import]'.

    Editorial use: the "China's car exports rose 71% to 1.06mn in June"
    register — GACC's own sector cut, world-total scope (no partner
    dimension), on the GACC-only page between "Since the last read" and
    the region/country sections.

    Anchors are regular monthly pages only; Jan-Feb combined anchors are
    skipped in v1 (matching the build note). The three starred catalogue
    aggregates emit findings too — flagged is_aggregate so page selection
    excludes them (their membership is not adjacency; never summed).

    `yoy_threshold_pct`: minimum |single-month value YoY| to emit
    (0.0 = emit one per anchor; anchors whose single-month operator is
    unavailable are always emitted — the YTD operator still carries news)."""
    if flow not in ("export", "import"):
        raise ValueError(f"flow must be 'export' or 'import'; got {flow!r}")
    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_jan_feb_anchor": 0,
        "skipped_no_values": 0,
        "skipped_below_threshold": 0,
        "skipped_crosscheck_divergent": 0,
    }

    hist = _gacc_commodity_history(flow)
    if not hist:
        return counts

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (GACC_COMMODITY_TREND_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        # FX rates are per-period, shared across all ~30 commodities — cache
        # them once here rather than hitting the DB per (commodity, anchor).
        fx_cache: dict[tuple[str, date], Any] = {}

        def _fx(ccy: str, p: date):
            k = (ccy, p)
            if k not in fx_cache:
                fx_cache[k] = lookups.lookup_fx(ccy, "EUR", p)
            return fx_cache[k]

        for (label, is_aggregate), by_period in hist.items():
            periods_sorted = sorted(by_period.keys())

            # Full monthly EUR series, built ONCE per commodity and shared by
            # every anchor's finding (the aggregate family's convention).
            # Era-local by construction: one label = one era's series; a
            # renamed commodity starts a fresh series rather than silently
            # splicing regimes.
            eur_series = []
            for p in periods_sorted:
                pm = by_period[p].get("monthly")
                if pm is None or pm["value"] is None:
                    continue
                pscale, pccy = parse_unit_scale(by_period[p].get("unit"))
                if pscale is None:
                    continue
                pfx = _fx(pccy or "CNY", p)
                if pfx is None:
                    continue
                eur_series.append(
                    {"period": p.isoformat(),
                     "value_eur": pm["value"] * pscale * pfx.rate}
                )

            for t in periods_sorted:
                row = by_period[t]
                ytd = row.get("ytd")
                monthly = row.get("monthly")
                if ytd is not None and ytd.get("is_jan_feb_combined"):
                    counts["skipped_jan_feb_anchor"] += 1
                    continue
                if monthly is None and ytd is None:
                    counts["skipped_no_values"] += 1
                    continue

                src = row.get("source_row") or {}
                unit = row.get("unit")
                scale, currency = parse_unit_scale(unit)
                quantity_unit = src.get("quantity_unit")

                # ----- Single-month YoY (native CNY + quantity) -----
                # Prior-year same-month = prior-YTD(t) − prior-YTD(t−1mo),
                # both columns from current-era pages (label-safe,
                # revision-consistent — see family comment). January anchors
                # need no differencing: prior-YTD(Jan) IS prior January.
                sm_block: dict | None = None
                prev_row = by_period.get(_months_back(t, 1))
                pc_val_t, pc_qty_t = _prior_cum(row, "value"), _prior_cum(row, "quantity")
                if t.month == 1:
                    prior_sm_val, prior_sm_qty = pc_val_t, pc_qty_t
                    derivation = "prior_ytd_january_direct"
                else:
                    pc_val_prev = _prior_cum(prev_row, "value")
                    pc_qty_prev = _prior_cum(prev_row, "quantity")
                    prior_sm_val = (
                        pc_val_t - pc_val_prev
                        if pc_val_t is not None and pc_val_prev is not None else None
                    )
                    prior_sm_qty = (
                        pc_qty_t - pc_qty_prev
                        if pc_qty_t is not None and pc_qty_prev is not None else None
                    )
                    derivation = "prior_ytd_adjacent_page_difference"
                m_val = monthly["value"] if monthly else None
                m_qty = monthly["quantity"] if monthly else None
                sm_val_yoy = (
                    (m_val - prior_sm_val) / abs(prior_sm_val)
                    if m_val is not None and prior_sm_val not in (None, 0) else None
                )
                sm_qty_yoy = (
                    (m_qty - prior_sm_qty) / abs(prior_sm_qty)
                    if m_qty is not None and prior_sm_qty not in (None, 0) else None
                )
                if sm_val_yoy is not None or sm_qty_yoy is not None:
                    sm_block = {
                        "current_value_cny": m_val,
                        "prior_value_cny": prior_sm_val,
                        "value_yoy_pct": sm_val_yoy,
                        "current_quantity": m_qty,
                        "prior_quantity": prior_sm_qty,
                        "quantity_yoy_pct": sm_qty_yoy,
                        "quantity_unit": quantity_unit,
                        "current_period": t.isoformat(),
                        "prior_derivation": derivation,
                    }

                # ----- Cumulative YTD YoY (same-page pair) -----
                # Both sides printed on THIS page (current 1-N vs prior-year
                # 1-N), i.e. GACC's own comparison basis — which is why the
                # published pct is a hard cross-check, not a soft caveat.
                ytd_block: dict | None = None
                published_val_pct = src.get("published_yoy_value_pct")
                published_qty_pct = src.get("published_yoy_quantity_pct")
                y_val = ytd["value"] if ytd else None
                y_qty = ytd["quantity"] if ytd else None
                ytd_val_yoy = (
                    (y_val - pc_val_t) / abs(pc_val_t)
                    if y_val is not None and pc_val_t not in (None, 0) else None
                )
                ytd_qty_yoy = (
                    (y_qty - pc_qty_t) / abs(pc_qty_t)
                    if y_qty is not None and pc_qty_t not in (None, 0) else None
                )
                if ytd_val_yoy is not None and published_val_pct is not None:
                    divergence_pp = abs(ytd_val_yoy * 100 - float(published_val_pct))
                    tolerance_pp = _gacc_commodity_crosscheck_tolerance_pp(
                        y_val, pc_val_t)
                    if divergence_pp > tolerance_pp:
                        log.warning(
                            "GACC commodity %r at %s: recomputed YTD YoY "
                            "%.2f%% diverges from published %s%% by %.2fpp "
                            "(tolerance %.2fpp) — NOT emitting (misread "
                            "column / scale shift?)",
                            label, t.isoformat(), ytd_val_yoy * 100,
                            published_val_pct, divergence_pp, tolerance_pp,
                        )
                        counts["skipped_crosscheck_divergent"] += 1
                        continue
                if ytd_val_yoy is not None or ytd_qty_yoy is not None:
                    ytd_block = {
                        "current_value_cny": y_val,
                        "prior_value_cny": pc_val_t,
                        "value_yoy_pct": ytd_val_yoy,
                        "current_quantity": y_qty,
                        "prior_quantity": pc_qty_t,
                        "quantity_yoy_pct": ytd_qty_yoy,
                        "quantity_unit": quantity_unit,
                        "months_in_ytd": t.month,
                        "published_yoy_value_pct": published_val_pct,
                        "published_yoy_quantity_pct": published_qty_pct,
                        "crosscheck": (
                            "agreed" if (ytd_val_yoy is not None
                                         and published_val_pct is not None)
                            else "unavailable"
                        ),
                    }

                if sm_block is None and ytd_block is None:
                    counts["skipped_no_values"] += 1
                    continue
                if (yoy_threshold_pct > 0.0 and sm_val_yoy is not None
                        and abs(sm_val_yoy) < yoy_threshold_pct):
                    counts["skipped_below_threshold"] += 1
                    continue

                # ----- EUR display levels (anchor-month rate) -----
                eur_month = eur_ytd = None
                if scale is not None:
                    fx = _fx(currency or "CNY", t)
                    if fx is not None:
                        if m_val is not None:
                            eur_month = m_val * scale * fx.rate
                        if y_val is not None:
                            eur_ytd = y_val * scale * fx.rate

                low_base = (
                    eur_month is not None and eur_month < LOW_BASE_THRESHOLD_EUR
                )
                obs_ids = [e["obs_id"] for e in (monthly, ytd) if e]
                if prev_row is not None and t.month != 1:
                    # The differenced prior rides on the previous page's row.
                    for k in ("monthly", "ytd"):
                        if prev_row.get(k):
                            obs_ids.append(prev_row[k]["obs_id"])

                action = _insert_gacc_commodity_yoy_finding(
                    analysis_run_id, label, t, flow=flow,
                    sm_block=sm_block, ytd_block=ytd_block,
                    eur_month=eur_month, eur_ytd=eur_ytd,
                    is_aggregate=is_aggregate, low_base=low_base,
                    quantity_unit=quantity_unit,
                    monthly_series=eur_series, obs_ids=obs_ids,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("GACC commodity YoY analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _insert_gacc_commodity_yoy_finding(
    analysis_run_id: int,
    label: str,
    anchor_period: date,
    *,
    flow: str,
    sm_block: dict | None,
    ytd_block: dict | None,
    eur_month: float | None,
    eur_ytd: float | None,
    is_aggregate: bool,
    low_base: bool,
    quantity_unit: str | None,
    monthly_series: list[dict],
    obs_ids: list[int],
) -> findings_io.EmitAction:
    flow_label = "China exports of" if flow == "export" else "China imports of"
    flow_subkind_suffix = "" if flow == "export" else "_import"
    anchor_str = anchor_period.strftime("%Y-%m")

    sm_val_yoy = sm_block.get("value_yoy_pct") if sm_block else None
    sm_qty_yoy = sm_block.get("quantity_yoy_pct") if sm_block else None
    headline_pct = (
        f"{sm_val_yoy*100:+.1f}% YoY" if sm_val_yoy is not None
        else (f"YTD {ytd_block['value_yoy_pct']*100:+.1f}% YoY"
              if ytd_block and ytd_block.get("value_yoy_pct") is not None
              else "n/a")
    )
    title = (
        f"GACC commodity ({flow_label} {label}): {anchor_str} {headline_pct}"
        + (f", {sm_qty_yoy*100:+.1f}% by volume" if sm_qty_yoy is not None else "")
    )

    body_lines = [
        f"GACC headline commodity: {label}"
        + (" [catalogue aggregate — never sum with member rows]" if is_aggregate else ""),
        f"Direction: {flow_label} {label} (world total — no partner dimension)",
        "",
        "Value YoY is computed in native CNY (GACC's own comparison basis); "
        "EUR figures are display levels converted at the anchor month's rate.",
    ]
    if sm_block is not None:
        body_lines += ["", f"Single month ({anchor_str}):"]
        if sm_block["value_yoy_pct"] is not None:
            body_lines.append(
                f"  Value:    CNY {sm_block['current_value_cny']:,.1f} (100M) "
                f"({sm_block['value_yoy_pct']*100:+.1f}% YoY vs derived prior "
                f"{sm_block['prior_value_cny']:,.1f})"
            )
        if sm_block["quantity_yoy_pct"] is not None:
            body_lines.append(
                f"  Quantity: {sm_block['current_quantity']:,.1f} {quantity_unit or ''} "
                f"({sm_block['quantity_yoy_pct']*100:+.1f}% YoY vs derived prior "
                f"{sm_block['prior_quantity']:,.1f})"
            )
        body_lines.append(
            "  Prior-year month derived as the difference of prior-year "
            "cumulative columns on this page and last month's page "
            "(GACC's revised basis; typically ~0.3% from the originally-"
            "published month)."
        )
    if ytd_block is not None:
        body_lines += ["", f"Year-to-date (1-{anchor_period.month}):"]
        if ytd_block["value_yoy_pct"] is not None:
            body_lines.append(
                f"  Value:    CNY {ytd_block['current_value_cny']:,.1f} (100M) "
                f"({ytd_block['value_yoy_pct']*100:+.1f}% YoY)"
            )
        if ytd_block.get("published_yoy_value_pct") is not None:
            body_lines.append(
                f"  GACC's published YoY: {ytd_block['published_yoy_value_pct']}% "
                f"(cross-check {ytd_block['crosscheck']})"
            )
    if eur_month is not None:
        body_lines += ["", f"EUR display level: €{eur_month/1e9:,.2f}B in {anchor_str}"]

    caveat_codes = ["cny_denominated"]
    if is_aggregate:
        caveat_codes.append("catalogue_aggregate")
    if low_base:
        caveat_codes.append("low_base_effect")

    detail = {
        "method": "gacc_commodity_yoy_v1",
        "method_query": {
            "source": "observations (source=gacc, sections 5/6, canonical CNY)",
            "flow": flow,
            "commodity_label": label,
            "sm_prior_derivation": (
                sm_block.get("prior_derivation") if sm_block else None
            ),
        },
        "commodity": {
            "label": label,
            "is_aggregate": is_aggregate,
            "quantity_unit": quantity_unit,
        },
        "windows": {
            "current_end": anchor_period.isoformat(),
        },
        "totals": {
            "single_month": sm_block,
            "ytd_cumulative": ytd_block,
            "eur_month": eur_month,
            "eur_ytd": eur_ytd,
        },
        "monthly_series": monthly_series,
        "caveat_codes": caveat_codes,
    }
    score = abs(sm_val_yoy) if sm_val_yoy is not None else 0.0
    subkind = f"gacc_commodity_yoy{flow_subkind_suffix}"

    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_gacc_commodity_yoy(
                label, is_aggregate, anchor_str),
            value_fields={
                "method": detail["method"],
                "sm_value_yoy_pct": (
                    round(sm_val_yoy, 6) if sm_val_yoy is not None else None
                ),
                "sm_quantity_yoy_pct": (
                    round(sm_qty_yoy, 6) if sm_qty_yoy is not None else None
                ),
                "ytd_value_yoy_pct": (
                    round(ytd_block["value_yoy_pct"], 6)
                    if ytd_block and ytd_block.get("value_yoy_pct") is not None
                    else None
                ),
                "eur_month": round(eur_month, 2) if eur_month is not None else None,
                "is_aggregate": is_aggregate,
            },
            observation_ids=sorted(set(obs_ids)),
            score=score,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


# =============================================================================
# EU–China trade balance: the all-goods bilateral deficit, framed per day.
# =============================================================================
# Added 2026-06-17 after a journalist (Lisa O'Carroll) flagged that the tool
# never surfaced the single biggest Eurostat story of the cycle: the EU's
# goods-trade deficit with China running at roughly €1bn a DAY. Every other
# family measures ONE flow at a time and reports year-on-year *change*; the
# deficit is a *level* — imports minus exports — and a standing level that
# barely moves year to year falls through every change-threshold we have.
#
# This analyser closes that gap. It reads the all-goods Eurostat totals (the
# `000TOTAL` aggregate rows — NOT a SUM over CN8 detail, which would double-
# count detail+aggregate) for EU-27 reporters and emits, per anchor period,
# the EU↔China deficit in three registers: latest single month, rolling 12
# months (+ its YoY), and year-to-date (+ its YoY) — each with a €/day
# rendering, the register the press actually quotes.
#
# Two partner scopes are emitted side by side:
#   - cn_hk_mo (subkind `trade_balance`): our editorial standard, treating
#     Hong Kong + Macao as Chinese trade — consistent with every other
#     family in the pack.
#   - cn_only (subkind `trade_balance_cn_only`): the slice Eurostat uses in
#     its own published EU–China headline, so a reporter can reconcile our
#     figure against the press number. The Apr-2026 €31.9bn single-month
#     deficit (≈€1.06bn/day) reconstructs exactly from this scope.

TRADE_BALANCE_SOURCE_URL = "analysis://trade_balance/v1"

# subkind -> partner ISO-2 codes summed on the China side.
# Partner axis (China-side envelope): partner_token -> ISO-2 codes summed.
TRADE_BALANCE_PARTNER_SCOPES: dict[str, tuple[str, ...]] = {
    "cn_hk_mo": EUROSTAT_PARTNERS,    # CN+HK+MO (editorial standard)
    "cn_only": ("CN",),               # matches the published EU–China / UK–China headline
}
_TRADE_BALANCE_PARTNER_SUFFIX: dict[str, str] = {
    "cn_hk_mo": "",                   # bare subkind (backward-compat with the EU-27 family)
    "cn_only": "_cn_only",
}
# Reporter axis (which bloc's books): reporter_scope -> source(s).
# - eu27          : Eurostat 000TOTAL, EU-27 reporters (GB excluded at all
#                   times for cross-period comparability — pre-Brexit GB rows
#                   live in the DB but never count toward EU-27).
# - uk            : HMRC OTS, summed over CN8 detail (no 000TOTAL row exists
#                   on the HMRC side; see _hmrc_allgoods_totals).
# - eu27_plus_uk  : the two summed per period — a `cross_source_sum` figure
#                   (two agencies, different revision cycles / suppression
#                   rules), so it carries that caveat and is never presented
#                   as a single-source number.
TRADE_BALANCE_REPORTER_SCOPES: tuple[str, ...] = ("eu27", "uk", "eu27_plus_uk")
_TRADE_BALANCE_REPORTER_SUFFIX: dict[str, str] = {
    "eu27": "",                       # bare subkind (backward-compat)
    "uk": "_uk",
    "eu27_plus_uk": "_combined",
}
_TRADE_BALANCE_REPORTER_LABEL: dict[str, str] = {
    "eu27": "EU-27",
    "uk": "UK",
    "eu27_plus_uk": "EU-27 + UK",
}


def _trade_balance_subkind(reporter_scope: str, partner_token: str) -> str:
    """Compose the subkind from the two scope axes. Bare `trade_balance` is
    eu27 × cn_hk_mo (unchanged from the original EU-27-only family, so those
    findings don't churn). Reporter suffix precedes partner suffix, e.g.
    `trade_balance_uk_cn_only`, mirroring the hs_group_yoy suffix order."""
    return (
        f"trade_balance"
        f"{_TRADE_BALANCE_REPORTER_SUFFIX[reporter_scope]}"
        f"{_TRADE_BALANCE_PARTNER_SUFFIX[partner_token]}"
    )


def _eurostat_bloc_allgoods_totals(
    flow: str, partners: tuple[str, ...],
) -> dict[date, tuple[float, list[int]]]:
    """All-goods EU-27 Eurostat totals per period for one flow and partner
    set, read from the `000TOTAL` aggregate rows. Returns
    {period: (value_eur, [observation_ids])}.

    Why 000TOTAL and not a SUM over detail: the bulk file ships, per
    (reporter, partner, flow, period), one `product_nc='000TOTAL'` row that
    already sums every CN8 detail row for that slice (see
    EUROSTAT_AGGREGATE_PRODUCT_NC). Summing the detail rows AND the
    aggregate row double-counts; 000TOTAL alone is the canonical all-goods
    figure. (This is exactly the trap the mirror_gap Eurostat sum fell
    into — its totals are ~2x — so this family is deliberately built the
    other way.)

    EU-27 = every Eurostat reporter except GB. Eurostat values are native
    EUR, so no FX step is needed (contrast the GACC families)."""
    if flow not in ("import", "export"):
        raise ValueError(f"flow must be 'import' or 'export'; got {flow!r}")
    out: dict[date, tuple[float, list[int]]] = {}
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.period,
                   COALESCE(SUM(o.value_amount), 0) AS total_eur,
                   COALESCE(ARRAY_AGG(o.id ORDER BY o.id), '{}') AS obs_ids
              FROM observations o
              JOIN releases r ON r.id = o.release_id
             WHERE r.source = 'eurostat'
               AND o.flow = %s
               AND o.hs_code = %s
               AND o.partner_country = ANY(%s)
               AND o.reporter_country <> ALL(%s)
          GROUP BY r.period
            """,
            (flow, EUROSTAT_AGGREGATE_PRODUCT_NC, list(partners),
             list(EU27_EXCLUDE_REPORTERS)),
        )
        for period, total, ids in cur.fetchall():
            out[period] = (float(total), list(ids))
    return out


def _hmrc_allgoods_totals(
    flow: str, partners: tuple[str, ...],
) -> dict[date, tuple[float, list[int]]]:
    """All-goods UK (HMRC OTS) totals per period for one flow and partner
    set. Returns {period: (value_eur, [observation_ids])}.

    Unlike Eurostat, HMRC ships NO `000TOTAL` aggregate row — the data is
    pure CN8 detail — so the all-goods total is a genuine SUM over the
    monthly detail rows (no double-count risk; the opposite of the Eurostat
    case). HMRC values are stored EUR-converted at ingest (value_currency =
    'EUR'), so they add directly to the Eurostat side with no FX step.

    Caveat carried by callers: OTS suppresses some commodity values for
    disclosure control, so a sum of the published CN8 detail can modestly
    *undercount* HMRC's own published UK–China headline. The gap is
    typically small; it is flagged in the finding body for the uk and
    eu27_plus_uk scopes rather than silently absorbed."""
    if flow not in ("import", "export"):
        raise ValueError(f"flow must be 'import' or 'export'; got {flow!r}")
    out: dict[date, tuple[float, list[int]]] = {}
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.period,
                   COALESCE(SUM(o.value_amount), 0) AS total_eur,
                   COALESCE(ARRAY_AGG(o.id ORDER BY o.id), '{}') AS obs_ids
              FROM observations o
              JOIN releases r ON r.id = o.release_id
             WHERE r.source = 'hmrc'
               AND o.flow = %s
               AND o.period_kind = 'monthly'
               AND o.partner_country = ANY(%s)
          GROUP BY r.period
            """,
            (flow, list(partners)),
        )
        for period, total, ids in cur.fetchall():
            out[period] = (float(total), list(ids))
    return out


def _reporter_allgoods_totals(
    reporter_scope: str, flow: str, partners: tuple[str, ...],
) -> dict[date, tuple[float, list[int]]]:
    """All-goods totals per period for a reporter scope. eu27 reads Eurostat
    000TOTAL; uk reads the HMRC CN8 sum; eu27_plus_uk sums the two per
    period — restricted to periods present on BOTH sides so a combined
    figure is never half-sourced."""
    if reporter_scope == "eu27":
        return _eurostat_bloc_allgoods_totals(flow, partners)
    if reporter_scope == "uk":
        return _hmrc_allgoods_totals(flow, partners)
    if reporter_scope == "eu27_plus_uk":
        eu = _eurostat_bloc_allgoods_totals(flow, partners)
        uk = _hmrc_allgoods_totals(flow, partners)
        return {
            p: (eu[p][0] + uk[p][0], eu[p][1] + uk[p][1])
            for p in (set(eu) & set(uk))
        }
    raise ValueError(f"unknown reporter_scope: {reporter_scope!r}")


def _days_in_month_window(start: date, end: date) -> int:
    """Calendar-day span of a contiguous month window [start, end], both
    first-of-month dates. Used to turn a period total into a €/day figure."""
    last_day = calendar.monthrange(end.year, end.month)[1]
    return (date(end.year, end.month, last_day) - start).days + 1


def _allgoods_window(
    totals: dict[date, tuple[float, list[int]]], start: date, end: date,
) -> tuple[float, list[int], int]:
    """Sum the contiguous monthly window [start, end] from a per-period
    totals map. Returns (sum_eur, obs_ids, n_months_present)."""
    total = 0.0
    ids: list[int] = []
    n = 0
    m = start
    while m <= end:
        if m in totals:
            total += totals[m][0]
            ids.extend(totals[m][1])
            n += 1
        m = _months_back(m, -1)
    return total, ids, n


def detect_eu_china_trade_balance() -> dict[str, int]:
    """Emit the Europe ↔ China all-goods trade deficit (imports minus
    exports) per anchor period, across reporter scopes (EU-27 via Eurostat,
    UK via HMRC, EU-27 + UK combined) × partner scopes (CN+HK+MO and
    CN-only).

    One finding per (reporter_scope, partner_scope, anchor_period) where the
    anchor month
    has both an import and an export all-goods total AND the trailing
    12-month current window is complete (12 of 12 months present on both
    flows). The rolling-12mo YoY, the year-to-date YoY, and the
    single-month figure are all carried on the same finding; any that can't
    be computed for lack of history are stored as null rather than
    suppressing the finding.

    Returns counts: emitted, inserted_new, confirmed_existing, superseded,
    skipped_no_data, skipped_incomplete_window.
    """
    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_no_data": 0,
        "skipped_incomplete_window": 0,
    }

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (TRADE_BALANCE_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for reporter_scope in TRADE_BALANCE_REPORTER_SCOPES:
          for partner_token, partners in TRADE_BALANCE_PARTNER_SCOPES.items():
            subkind = _trade_balance_subkind(reporter_scope, partner_token)
            imports = _reporter_allgoods_totals(reporter_scope, "import", partners)
            exports = _reporter_allgoods_totals(reporter_scope, "export", partners)
            anchors = sorted(set(imports) & set(exports))
            if not anchors:
                counts["skipped_no_data"] += 1
                continue

            # Monthly deficit series (both flows present), for the detail blob.
            monthly_series = [
                {"period": m.isoformat(),
                 "deficit_eur": imports[m][0] - exports[m][0]}
                for m in anchors
            ]

            for t in anchors:
                # ----- Rolling 12 months: current window must be complete. -----
                cur_start, cur_end = _months_back(t, 11), t
                imp_cur, imp_cur_ids, n_imp_cur = _allgoods_window(imports, cur_start, cur_end)
                exp_cur, exp_cur_ids, n_exp_cur = _allgoods_window(exports, cur_start, cur_end)
                if n_imp_cur < 12 or n_exp_cur < 12:
                    counts["skipped_incomplete_window"] += 1
                    continue
                deficit_12 = imp_cur - exp_cur
                days_12 = _days_in_month_window(cur_start, cur_end)

                # Rolling YoY of the deficit (prior window also complete).
                pri_start, pri_end = _months_back(t, 23), _months_back(t, 12)
                imp_pri, _, n_imp_pri = _allgoods_window(imports, pri_start, pri_end)
                exp_pri, _, n_exp_pri = _allgoods_window(exports, pri_start, pri_end)
                rolling_block: dict | None = None
                if n_imp_pri == 12 and n_exp_pri == 12:
                    deficit_12_prior = imp_pri - exp_pri
                    yoy = (
                        (deficit_12 - deficit_12_prior) / abs(deficit_12_prior)
                        if deficit_12_prior != 0 else None
                    )
                    rolling_block = {
                        "prior_deficit_eur": deficit_12_prior,
                        "delta_eur": deficit_12 - deficit_12_prior,
                        "yoy_pct": yoy,
                        "prior_window_start": pri_start.isoformat(),
                        "prior_window_end": pri_end.isoformat(),
                    }

                # ----- Single month -----
                imp_sm, exp_sm = imports[t][0], exports[t][0]
                deficit_sm = imp_sm - exp_sm
                days_sm = calendar.monthrange(t.year, t.month)[1]
                t_minus_12 = date(t.year - 1, t.month, 1)
                sm_yoy = None
                if t_minus_12 in imports and t_minus_12 in exports:
                    deficit_sm_prior = imports[t_minus_12][0] - exports[t_minus_12][0]
                    sm_yoy = (
                        (deficit_sm - deficit_sm_prior) / abs(deficit_sm_prior)
                        if deficit_sm_prior != 0 else None
                    )

                # ----- Year-to-date (Jan..anchor vs same range prior year) -----
                ytd_start, ytd_start_prior = date(t.year, 1, 1), date(t.year - 1, 1, 1)
                ytd_end_prior = date(t.year - 1, t.month, 1)
                imp_ytd, imp_ytd_ids, n_imp_ytd = _allgoods_window(imports, ytd_start, t)
                exp_ytd, exp_ytd_ids, n_exp_ytd = _allgoods_window(exports, ytd_start, t)
                ytd_block: dict | None = None
                if n_imp_ytd == t.month and n_exp_ytd == t.month:
                    deficit_ytd = imp_ytd - exp_ytd
                    imp_ytd_pri, _, n_imp_ytd_pri = _allgoods_window(imports, ytd_start_prior, ytd_end_prior)
                    exp_ytd_pri, _, n_exp_ytd_pri = _allgoods_window(exports, ytd_start_prior, ytd_end_prior)
                    ytd_yoy = None
                    deficit_ytd_prior = None
                    if n_imp_ytd_pri == t.month and n_exp_ytd_pri == t.month:
                        deficit_ytd_prior = imp_ytd_pri - exp_ytd_pri
                        ytd_yoy = (
                            (deficit_ytd - deficit_ytd_prior) / abs(deficit_ytd_prior)
                            if deficit_ytd_prior != 0 else None
                        )
                    ytd_block = {
                        "current_deficit_eur": deficit_ytd,
                        "prior_deficit_eur": deficit_ytd_prior,
                        "yoy_pct": ytd_yoy,
                        "months_in_ytd": t.month,
                        "import_eur": imp_ytd,
                        "export_eur": exp_ytd,
                    }

                obs_ids = sorted(set(imp_cur_ids + exp_cur_ids + imp_ytd_ids + exp_ytd_ids))
                action = _insert_trade_balance_finding(
                    analysis_run_id, subkind, reporter_scope, partner_token,
                    partners, t,
                    cur_start, cur_end,
                    imp_cur=imp_cur, exp_cur=exp_cur, deficit_12=deficit_12, days_12=days_12,
                    rolling_block=rolling_block,
                    deficit_sm=deficit_sm, imp_sm=imp_sm, exp_sm=exp_sm,
                    days_sm=days_sm, sm_yoy=sm_yoy,
                    ytd_block=ytd_block,
                    monthly_series=monthly_series, obs_ids=obs_ids,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("EU–China trade-balance analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _insert_trade_balance_finding(
    analysis_run_id: int,
    subkind: str,
    reporter_scope: str,
    partner_token: str,
    partners: tuple[str, ...],
    anchor_period: date,
    cur_start: date,
    cur_end: date,
    *,
    imp_cur: float, exp_cur: float, deficit_12: float, days_12: int,
    rolling_block: dict | None,
    deficit_sm: float, imp_sm: float, exp_sm: float, days_sm: int,
    sm_yoy: float | None,
    ytd_block: dict | None,
    monthly_series: list[dict],
    obs_ids: list[int],
) -> findings_io.EmitAction:
    reporter_label = _TRADE_BALANCE_REPORTER_LABEL[reporter_scope]
    partner_label = "CN+HK+MO" if partner_token == "cn_hk_mo" else "CN only"
    per_day_12 = deficit_12 / days_12
    per_day_sm = deficit_sm / days_sm
    # A positive figure is a deficit (imports > exports); negative is a
    # surplus. Word it for whichever holds so the prose can't lie.
    word_12 = "deficit" if deficit_12 >= 0 else "surplus"

    # Source/basis sentence varies by reporter scope.
    if reporter_scope == "eu27":
        basis = (
            "Eurostat all-goods 000TOTAL. Eurostat values imports CIF and "
            "exports FOB, which widens the deficit relative to a like-for-like "
            "basis — but it is the basis on which Eurostat publishes its own "
            "EU–China headline."
        )
    elif reporter_scope == "uk":
        basis = (
            "HMRC OTS, summed over CN8 detail (no 000TOTAL row on the HMRC "
            "side). OTS suppresses some commodity values for disclosure "
            "control, so this can modestly undercount HMRC's published "
            "UK–China headline. Quote the 12-month figure: the UK single "
            "month is lumpy (aircraft, gold, machinery)."
        )
    else:  # eu27_plus_uk
        basis = (
            "Eurostat (EU-27, 000TOTAL) + HMRC (UK, CN8 sum), summed per "
            "month. A cross-source figure: two statistical agencies with "
            "different revision cycles and suppression rules, so treat it as "
            "a close approximation, not a single-source number "
            "(`cross_source_sum`)."
        )

    title = (
        f"{reporter_label} trade {word_12} with China ({partner_label}), 12mo to "
        f"{cur_end.strftime('%Y-%m')}: €{abs(deficit_12)/1e9:,.1f}B "
        f"(€{abs(per_day_12)/1e6:,.0f}M/day)"
    )

    body_lines = [
        f"{reporter_label} all-goods trade balance with China, partner scope: "
        f"{partner_label}.",
        f"Balance = {reporter_label} imports from China − {reporter_label} "
        f"exports to China; a positive figure is a deficit. {basis}",
        "",
        f"Rolling 12 months to {cur_end.strftime('%Y-%m')}:",
        f"  Imports: €{imp_cur:,.0f}   Exports: €{exp_cur:,.0f}",
        f"  {word_12.capitalize()}: €{abs(deficit_12):,.0f} "
        f"(≈ €{abs(per_day_12):,.0f}/day over {days_12} days)",
    ]
    if rolling_block and rolling_block["yoy_pct"] is not None:
        body_lines.append(
            f"  YoY: {rolling_block['yoy_pct']*100:+.1f}% vs "
            f"€{abs(rolling_block['prior_deficit_eur']):,.0f} the prior 12 months"
        )
    word_sm = "deficit" if deficit_sm >= 0 else "surplus"
    body_lines += [
        "",
        f"Latest single month ({anchor_period.strftime('%Y-%m')}):",
        f"  Imports: €{imp_sm:,.0f}   Exports: €{exp_sm:,.0f}",
        f"  {word_sm.capitalize()}: €{abs(deficit_sm):,.0f} "
        f"(≈ €{abs(per_day_sm):,.0f}/day over {days_sm} days)",
    ]
    if sm_yoy is not None:
        body_lines.append(f"  YoY (same month a year earlier): {sm_yoy*100:+.1f}%")
    if ytd_block is not None:
        word_ytd = "deficit" if ytd_block["current_deficit_eur"] >= 0 else "surplus"
        line = (
            f"Year-to-date (Jan–{anchor_period.strftime('%b %Y')}, "
            f"{ytd_block['months_in_ytd']} months): {word_ytd} "
            f"€{abs(ytd_block['current_deficit_eur']):,.0f}"
        )
        if ytd_block["yoy_pct"] is not None:
            line += f" ({ytd_block['yoy_pct']*100:+.1f}% YoY)"
        body_lines += ["", line]
    if partner_token == "cn_only":
        body_lines += [
            "",
            "Scope note: CN-only is the slice that matches the published "
            f"{reporter_label}–China deficit, so this figure can be reconciled "
            "directly against the press number. Our editorial-standard figure "
            "(CN+HK+MO) is in the paired finding without the `_cn_only` suffix.",
        ]

    caveat_codes: list[str] = []
    if reporter_scope == "eu27_plus_uk":
        caveat_codes.append("cross_source_sum")
    if reporter_scope in ("uk", "eu27_plus_uk"):
        caveat_codes.append("hmrc_detail_sum_suppression")

    if reporter_scope == "eu27":
        source_desc = "observations (source=eurostat, hs_code=000TOTAL)"
    elif reporter_scope == "uk":
        source_desc = "observations (source=hmrc, CN8 detail summed)"
    else:
        source_desc = (
            "observations (source=eurostat 000TOTAL + source=hmrc CN8 sum)"
        )

    detail = {
        "method": "eu_china_trade_balance_v1_000total",
        "method_query": {
            "source": source_desc,
            "reporter_scope": reporter_scope,
            "reporters_excluded": (
                list(EU27_EXCLUDE_REPORTERS)
                if reporter_scope in ("eu27", "eu27_plus_uk") else []
            ),
            "partner_scope": partner_token,
            "partners": list(partners),
            "balance_sign": "imports_minus_exports (positive = deficit)",
        },
        "caveat_codes": caveat_codes,
        "windows": {
            "anchor_period": anchor_period.isoformat(),
            "rolling_current_start": cur_start.isoformat(),
            "rolling_current_end": cur_end.isoformat(),
        },
        "totals": {
            "rolling_12mo": {
                "import_eur": imp_cur,
                "export_eur": exp_cur,
                "deficit_eur": deficit_12,
                "deficit_per_day_eur": per_day_12,
                "window_days": days_12,
                "yoy_pct": rolling_block["yoy_pct"] if rolling_block else None,
                "prior_deficit_eur": rolling_block["prior_deficit_eur"] if rolling_block else None,
            },
            "single_month": {
                "import_eur": imp_sm,
                "export_eur": exp_sm,
                "deficit_eur": deficit_sm,
                "deficit_per_day_eur": per_day_sm,
                "month_days": days_sm,
                "yoy_pct": sm_yoy,
            },
            "ytd": ytd_block,
        },
        "monthly_deficit_series": monthly_series,
    }
    score = abs(rolling_block["yoy_pct"]) if (rolling_block and rolling_block["yoy_pct"] is not None) else 0.0

    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_trade_balance(
                reporter_scope, partner_token,
                cur_end.strftime("%Y-%m"),
            ),
            value_fields={
                "method": detail["method"],
                "deficit_12mo_eur": round(deficit_12, 2),
                "import_12mo_eur": round(imp_cur, 2),
                "export_12mo_eur": round(exp_cur, 2),
                "rolling_yoy_pct": (
                    round(rolling_block["yoy_pct"], 6)
                    if rolling_block and rolling_block["yoy_pct"] is not None else None
                ),
                "deficit_single_month_eur": round(deficit_sm, 2),
                "ytd_deficit_eur": (
                    round(ytd_block["current_deficit_eur"], 2) if ytd_block else None
                ),
            },
            observation_ids=obs_ids,
            score=score,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


# =============================================================================
# China's share of EU all-goods trade — the dependency headline (donut + trend).
# =============================================================================
# "What share of the EU's trade with the world is with China?" — the all-goods
# generalisation of partner_share (which is per-HS-group). Numerator: EU-27
# imports/exports from CN+HK+MO, all-goods 000TOTAL (the same figure the
# trade_balance family reads). Denominator: EU-27 extra-EU all-goods 000TOTAL,
# from eurostat_world_aggregates (intra-EU excluded at aggregation time, so it
# is "share of trade with the world outside the EU" — the register the press
# uses). One finding per (flow, anchor); each carries the rolling-12mo share
# (donut) plus the full share_series back to the start anchor (trend line).
#
# START ANCHOR 2019-01: the stored CN+HK+MO 000TOTAL numerator is contaminated
# by the pre-v2 duplicate rows for 2017–2018 (~1.8x inflated), so a share off it
# for those years would read far too high. 2019+ is verified clean. Extending
# the trend to 2017 waits on a clean v2 re-ingest of 2017–2018 (roadmap).
CHINA_SHARE_SOURCE_URL = "analysis://china_all_goods_share/v1"
CHINA_SHARE_METHOD = "china_all_goods_share_v1_000total"
CHINA_SHARE_MIN_ANCHOR = date(2019, 1, 1)
# flow_label -> (subkind, flow_int)
CHINA_SHARE_FLOWS: dict[str, tuple[str, int]] = {
    "import": ("china_all_goods_share", 1),
    "export": ("china_all_goods_share_export", 2),
}


def _world_extra_eu_allgoods_totals(
    flow: str,
) -> dict[date, tuple[float, list[int]]]:
    """Extra-EU all-goods totals per period — the denominator for China's share
    of EU trade — read from `eurostat_world_aggregates` 000TOTAL rows. EU-27
    reporters only (GB excluded); the aggregates already exclude intra-EU
    partners, so the sum is extra-EU (trade with the world outside the EU).
    Returns {period: (value_eur, [])} — the empty id list keeps the shape
    compatible with `_allgoods_window` (world aggregates aren't observations)."""
    flow_int = {"import": 1, "export": 2}[flow]
    out: dict[date, tuple[float, list[int]]] = {}
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT period, COALESCE(SUM(value_eur), 0) AS total_eur
              FROM eurostat_world_aggregates
             WHERE flow = %s
               AND product_nc = %s
               AND reporter <> ALL(%s)
          GROUP BY period
            """,
            (flow_int, EUROSTAT_AGGREGATE_PRODUCT_NC, list(EU27_EXCLUDE_REPORTERS)),
        )
        for period, total in cur.fetchall():
            out[period] = (float(total), [])
    return out


def detect_china_all_goods_share() -> dict[str, int]:
    """Emit China's share of EU-27 extra-EU all-goods trade, per anchor period
    and flow, for the rolling 12 months to the anchor.

    One finding per (flow, anchor) from 2019-01 onward where a complete 12-month
    window exists on BOTH the CN+HK+MO numerator and the extra-EU denominator.
    Each finding carries the latest rolling-12mo share (the donut) and the full
    share_series back to the first anchor (the dependency trend line), plus a
    CN-only comparator (the slice the press cites).

    Returns counts: emitted, inserted_new, confirmed_existing, superseded,
    skipped_no_data, skipped_incomplete_window.
    """
    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_no_data": 0,
        "skipped_incomplete_window": 0,
    }
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (CHINA_SHARE_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for flow_label, (subkind, _flow_int) in CHINA_SHARE_FLOWS.items():
            num_env = _eurostat_bloc_allgoods_totals(flow_label, EUROSTAT_PARTNERS)  # CN+HK+MO
            num_cn = _eurostat_bloc_allgoods_totals(flow_label, ("CN",))             # CN-only
            den = _world_extra_eu_allgoods_totals(flow_label)                        # extra-EU
            anchors = sorted(a for a in (set(num_env) & set(den)) if a >= CHINA_SHARE_MIN_ANCHOR)
            if not anchors:
                counts["skipped_no_data"] += 1
                continue

            # Per-anchor rolling-12mo share, where both numerator and denominator
            # windows are complete (12 of 12 months present) and the denominator
            # is positive.
            by_anchor: dict[date, dict] = {}
            for t in anchors:
                cs, ce = _months_back(t, 11), t
                ne, ne_ids, n_ne = _allgoods_window(num_env, cs, ce)
                nc, _, n_nc = _allgoods_window(num_cn, cs, ce)
                dv, _, n_dv = _allgoods_window(den, cs, ce)
                if n_ne < 12 or n_dv < 12 or dv <= 0:
                    counts["skipped_incomplete_window"] += 1
                    continue
                by_anchor[t] = {
                    "share": ne / dv,
                    "share_cn_only": (nc / dv) if n_nc == 12 else None,
                    "numerator_eur": ne,
                    "numerator_cn_only_eur": nc if n_nc == 12 else None,
                    "denominator_eur": dv,
                    "obs_ids": ne_ids,
                }

            ordered = sorted(by_anchor)
            for t in ordered:
                # Each finding's series runs from the first anchor up to its own
                # anchor — the historical view "as of" that period.
                series = [
                    {
                        "period": a.isoformat(),
                        "share": round(by_anchor[a]["share"], 6),
                        "share_cn_only": (
                            round(by_anchor[a]["share_cn_only"], 6)
                            if by_anchor[a]["share_cn_only"] is not None else None
                        ),
                    }
                    for a in ordered if a <= t
                ]
                action = _insert_china_share_finding(
                    analysis_run_id, subkind, flow_label, t, by_anchor[t], series,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("China all-goods share analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _insert_china_share_finding(
    analysis_run_id: int,
    subkind: str,
    flow_label: str,
    anchor_period: date,
    block: dict,
    series: list[dict],
) -> findings_io.EmitAction:
    cs, ce = _months_back(anchor_period, 11), anchor_period
    share = block["share"]
    share_cn = block["share_cn_only"]
    flow_word = "imports from" if flow_label == "import" else "exports to"
    cn_note = (
        f" (CN-only {share_cn*100:.1f}%)" if share_cn is not None else ""
    )
    title = (
        f"China is {share*100:.1f}% of EU-27 extra-EU all-goods {flow_label}s, "
        f"12mo to {ce.strftime('%Y-%m')}{cn_note}"
    )
    body_lines = [
        f"China's (CN+HK+MO) share of EU-27 {flow_word} the world outside the EU, "
        f"all goods, rolling 12 months to {ce.strftime('%Y-%m')}.",
        "",
        f"  Share (CN+HK+MO):  {share*100:.2f}%",
    ]
    if share_cn is not None:
        body_lines.append(f"  Share (CN only):   {share_cn*100:.2f}%")
    body_lines += [
        f"  EU-27 {flow_label}s from CN+HK+MO:  €{block['numerator_eur']:,.0f}",
        f"  EU-27 extra-EU {flow_label}s (all partners outside the EU):  "
        f"€{block['denominator_eur']:,.0f}",
        "",
        "Denominator is extra-EU only (intra-EU trade excluded), so this is "
        "China's share of the EU's trade with the wider world — the register "
        "the press uses, not 'share of EU consumption'. All-goods 000TOTAL "
        "basis; Eurostat values imports CIF and exports FOB.",
    ]
    detail = {
        "method": CHINA_SHARE_METHOD,
        "method_query": {
            "numerator": "eurostat_raw_rows 000TOTAL, partner in (CN,HK,MO), EU-27 reporters",
            "denominator": "eurostat_world_aggregates 000TOTAL (extra-EU), EU-27 reporters",
            "reporters_excluded": list(EU27_EXCLUDE_REPORTERS),
            "flow": flow_label,
        },
        "caveat_codes": ["cif_fob"],
        "windows": {
            "anchor_period": anchor_period.isoformat(),
            "rolling_current_start": cs.isoformat(),
            "rolling_current_end": ce.isoformat(),
        },
        "rolling_12mo": {
            "share": share,
            "share_cn_only": share_cn,
            "numerator_eur": block["numerator_eur"],
            "numerator_cn_only_eur": block["numerator_cn_only_eur"],
            "denominator_eur": block["denominator_eur"],
        },
        "share_series": series,
    }
    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_china_all_goods_share(ce.strftime("%Y-%m")),
            value_fields={
                "method": CHINA_SHARE_METHOD,
                "share": round(share, 6),
                "share_cn_only": round(share_cn, 6) if share_cn is not None else None,
                "numerator_eur": round(block["numerator_eur"], 2),
                "denominator_eur": round(block["denominator_eur"], 2),
            },
            observation_ids=block["obs_ids"],
            score=share,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action


# =============================================================================
# Partner share: China's share of EU-27 extra-EU imports/exports by value + kg.
# =============================================================================
# The 2026-05-12 Soapbox A1 re-test surfaced a structural metric gap: every
# claim of the form "China supplied X% of EU imports of Y" was unverifiable
# from our DB because `eurostat.py` filters at ingest to CN+HK+MO partners —
# we had the numerator but no denominator.
#
# The fix landed alongside this analyser: `eurostat_world_aggregates` stores
# the pre-summed extra-EU totals per (period, reporter, product_nc, flow)
# for the HS prefixes our hs_groups track. (Extra-EU = sum across all
# Eurostat partner codes minus the 27 EU-27 partner codes, so the
# denominator represents "imports from outside the EU" — the Soapbox
# editorial register. Including intra-EU would conflate "share of EU
# consumption" with "share of non-EU imports".)
#
# This analyser divides the CN+HK+MO partner sum (read from
# `eurostat_raw_rows`) into the extra-EU sum (read from
# `eurostat_world_aggregates`) and emits the share per (hs_group,
# anchor_period, flow). Both share-by-value and share-by-kg surface
# alongside, plus the gap between them — Soapbox's distinctive
# "bigger in tonnes than euros" analytical move.

PARTNER_SHARE_SOURCE_URL = "analysis://partner_share/v1"
# Editorial label set for the partner numerator. Same envelope as the
# YoY analysers — see EUROSTAT_PARTNERS — but stored on the finding for
# transparency.
PARTNER_SHARE_PARTNERS: tuple[str, ...] = EUROSTAT_PARTNERS


def _hs_group_world_per_period_totals(
    patterns: list[str], flow: int,
) -> list[tuple[date, float, float]]:
    """World (all-partner) per-period totals for the given HS prefix set,
    pulled from `eurostat_world_aggregates`. Returns
    (period, total_value_eur, total_quantity_kg) per period, EU-27
    reporters only (excludes pre-Brexit GB).

    The aggregates table mirrors the partner-filtered `eurostat_raw_rows`
    schema-shape so summing across periods uses the same window logic
    the hs_group_yoy analyser already implements."""
    like_clause, like_params = _hs_pattern_or_clause(patterns)
    sql = f"""
        SELECT period,
               COALESCE(SUM(value_eur), 0) AS total_eur,
               COALESCE(SUM(quantity_kg), 0) AS total_kg
          FROM eurostat_world_aggregates
         WHERE flow = %s
           AND {like_clause}
           AND reporter <> ALL(%s)
      GROUP BY period
      ORDER BY period
    """
    params = (flow, *like_params, list(EU27_EXCLUDE_REPORTERS))
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return [(r[0], float(r[1] or 0), float(r[2] or 0)) for r in cur.fetchall()]


def _hs_group_cn_partner_per_period_totals(
    patterns: list[str], flow: int,
) -> list[tuple[date, float, float]]:
    """CN+HK+MO partner per-period totals from `eurostat_raw_rows`, EU-27
    reporters only. Parallel to `_hs_group_world_per_period_totals` but
    reads the partner-filtered raw rows we've stored since the project
    started. Returns (period, value_eur, quantity_kg)."""
    like_clause, like_params = _hs_pattern_or_clause(patterns)
    sql = f"""
        SELECT period,
               COALESCE(SUM(value_eur), 0) AS total_eur,
               COALESCE(SUM(quantity_kg), 0) AS total_kg
          FROM eurostat_raw_rows
         WHERE flow = %s
           AND partner = ANY(%s)
           AND {like_clause}
           AND reporter <> ALL(%s)
      GROUP BY period
      ORDER BY period
    """
    params = (flow, list(EUROSTAT_PARTNERS), *like_params, list(EU27_EXCLUDE_REPORTERS))
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return [(r[0], float(r[1] or 0), float(r[2] or 0)) for r in cur.fetchall()]


def detect_partner_share(
    group_names: list[str] | None = None,
    flow: int = 1,
) -> dict[str, int]:
    """For each (hs_group, anchor_period) where 12 months of both CN-side
    partner data AND extra-EU aggregate data exist, emit one finding
    under subkind 'partner_share[_export]' with China's share of EU-27
    extra-EU imports by value AND by quantity_kg, plus the gap between
    them.

    Editorially this unlocks the Soapbox A1 analytical register —
    "China supplied 88% of EU import quantity but only 52% of value" —
    as a finding rather than an ad-hoc raw-row query. The qty-vs-value
    gap is the project's primary "bigger in tonnes than euros" signal.
    Denominator is *extra-EU only* (intra-EU trade excluded — see
    eurostat.EU27_PARTNER_CODES) so the share matches the Soapbox
    framing of "share of imports from outside the EU".

    `flow`: 1 = imports (CN→EU, the editorial default), 2 = exports.
    `group_names`: subset of hs_groups by name. Default: all groups
        with at least 12 months of overlapping CN-side and world data.

    Coverage limitation: only EU-27 scope (Eurostat-side). UK and
    combined scopes need an HMRC-side world aggregate which doesn't
    yet exist — HMRC ingest currently stores GB+CN/HK/MO only.
    """
    if flow not in (1, 2):
        raise ValueError(f"flow must be 1 (import) or 2 (export); got {flow}")
    counts = {
        "emitted": 0,
        "inserted_new": 0, "confirmed_existing": 0, "superseded": 0,
        "skipped_insufficient_history": 0,
        "skipped_zero_denominator": 0,
        "skipped_no_world_data": 0,
    }

    groups = _list_hs_groups(group_names)
    if not groups:
        return counts

    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO scrape_runs (source_url, status) VALUES (%s, 'running') RETURNING id",
            (PARTNER_SHARE_SOURCE_URL,),
        )
        analysis_run_id = cur.fetchone()[0]

    try:
        for group in groups:
            cn_series = _hs_group_cn_partner_per_period_totals(
                group.hs_patterns, flow=flow,
            )
            world_series = _hs_group_world_per_period_totals(
                group.hs_patterns, flow=flow,
            )
            if not world_series:
                counts["skipped_no_world_data"] += 1
                continue
            cn_eur = {p: e for p, e, _ in cn_series}
            cn_kg = {p: k for p, _, k in cn_series}
            world_eur = {p: e for p, e, _ in world_series}
            world_kg = {p: k for p, _, k in world_series}

            # Anchor on the intersection of CN-side and world periods that
            # both have ≥12 months of contiguous history (for a 12mo rolling
            # share). Same pattern as hs_group_yoy.
            world_periods = sorted(world_eur.keys())
            for t in world_periods:
                start_curr = _months_back(t, 11)
                end_curr = t
                want = []
                p = start_curr
                while p <= end_curr:
                    want.append(p)
                    p = _months_back(p, -1)
                # Strict tolerance: every month of the 12mo window must be
                # present in BOTH the world aggregates AND the CN-side rows.
                # If any month is missing from either side, the share would
                # be biased by the gap.
                missing_world = [p for p in want if p not in world_eur]
                missing_cn = [p for p in want if p not in cn_eur]
                if missing_world or missing_cn:
                    counts["skipped_insufficient_history"] += 1
                    continue

                world_12mo_eur = sum(world_eur[p] for p in want)
                world_12mo_kg = sum(world_kg[p] for p in want)
                cn_12mo_eur = sum(cn_eur[p] for p in want)
                cn_12mo_kg = sum(cn_kg[p] for p in want)
                if world_12mo_eur == 0 or world_12mo_kg == 0:
                    counts["skipped_zero_denominator"] += 1
                    continue

                share_value = cn_12mo_eur / world_12mo_eur
                share_kg = cn_12mo_kg / world_12mo_kg if world_12mo_kg else None
                # Soapbox's signature analytical move: the gap. Positive
                # means China's quantity share exceeds its value share —
                # consistent with downward unit-price pressure ("bigger
                # in tonnes than in euros").
                qty_minus_value_pp = (
                    (share_kg - share_value) * 100
                    if share_kg is not None else None
                )

                action = _insert_partner_share_finding(
                    analysis_run_id, group, t, start_curr, end_curr,
                    cn_12mo_eur, world_12mo_eur, share_value,
                    cn_12mo_kg, world_12mo_kg, share_kg,
                    qty_minus_value_pp, flow=flow,
                )
                _tally(counts, action)

        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='success', ended_at=now() WHERE id=%s",
                (analysis_run_id,),
            )
    except Exception as e:
        log.exception("partner_share analysis failed")
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE scrape_runs SET status='failed', error_message=%s, ended_at=now() WHERE id=%s",
                (str(e), analysis_run_id),
            )
        raise
    return counts


def _insert_partner_share_finding(
    analysis_run_id: int,
    group: _HsGroup,
    anchor_period: date,
    start_curr: date,
    end_curr: date,
    cn_12mo_eur: float,
    world_12mo_eur: float,
    share_value: float,
    cn_12mo_kg: float,
    world_12mo_kg: float,
    share_kg: float | None,
    qty_minus_value_pp: float | None,
    flow: int = 1,
) -> findings_io.EmitAction:
    flow_subkind_suffix = "" if flow == 1 else "_export"
    flow_label = "Imports (CN→EU-27)" if flow == 1 else "Exports (EU-27→CN)"
    direction_phrase = (
        "China's share of EU-27 extra-EU imports"
        if flow == 1
        else "China's share of EU-27 extra-EU exports"
    )

    title = (
        f"{direction_phrase} of {group.name} "
        f"(12mo to {end_curr.strftime('%Y-%m')}): "
        f"{share_value*100:.1f}% by value"
        + (f" / {share_kg*100:.1f}% by tonnes" if share_kg is not None else "")
    )

    body_lines = [
        f"HS group: {group.name}",
        f"Flow: {flow_label}",
        f"Window: 12 months ending {end_curr.strftime('%Y-%m')}",
        "",
        f"China side (CN+HK+MO):  €{cn_12mo_eur/1e6:,.1f}M, "
        f"{cn_12mo_kg/1e3:,.1f}k tonnes",
        f"Extra-EU partner total: €{world_12mo_eur/1e6:,.1f}M, "
        f"{world_12mo_kg/1e3:,.1f}k tonnes "
        "(all partners except the 27 EU-27 ISO codes)",
        "",
        f"Share by value: {share_value*100:.2f}%",
    ]
    if share_kg is not None:
        body_lines.append(f"Share by quantity (kg): {share_kg*100:.2f}%")
    if qty_minus_value_pp is not None:
        body_lines.append(
            f"Gap (qty − value): {qty_minus_value_pp:+.2f} percentage points"
        )
        if qty_minus_value_pp > 0:
            body_lines.append(
                "Positive gap: China's tonnage share exceeds its value "
                "share — consistent with downward unit-price pressure "
                "(\"bigger in tonnes than in euros\" — Soapbox A1 framing)."
            )

    body_lines += [
        "",
        ("Numerator: SUM(value_eur), SUM(quantity_kg) from eurostat_raw_rows "
         "where partner ∈ {CN, HK, MO}, EU-27 reporters only. Denominator: "
         "SUM(value_eur), SUM(quantity_kg) from eurostat_world_aggregates "
         "(extra-EU partner totals pre-summed at ingest — intra-EU trade "
         "excluded so the share matches Soapbox's editorial register: "
         "\"China supplied X% of EU imports from outside the EU\"). "
         "Both are 12-month sums across the same window so the share is "
         "directly interpretable."),
    ]

    detail = {
        "method": "partner_share_v1_eurostat_world_aggregates",
        "method_query": {
            "source_numerator": "eurostat_raw_rows (partner ∈ {CN, HK, MO})",
            "source_denominator": "eurostat_world_aggregates (all 246 partners)",
            "flow": flow,
            "partners_summed_numerator": list(PARTNER_SHARE_PARTNERS),
            "reporter_scope": "eu_27_excl_gb",
            "rolling_window_months": 12,
            "hs_patterns": group.hs_patterns,
        },
        "group": {
            "id": group.id, "name": group.name,
            "description": group.description,
            "hs_patterns": group.hs_patterns,
        },
        "windows": {
            "current_start": start_curr.isoformat(),
            "current_end": end_curr.isoformat(),
        },
        "totals": {
            "cn_12mo_eur": cn_12mo_eur,
            "world_12mo_eur": world_12mo_eur,
            "cn_12mo_kg": cn_12mo_kg,
            "world_12mo_kg": world_12mo_kg,
            "share_value": share_value,
            "share_kg": share_kg,
            "qty_minus_value_pp": qty_minus_value_pp,
        },
        # Universal caveats for the partner_share family render once in the
        # methodology footer (see anomalies.UNIVERSAL_CAVEATS_BY_SUBKIND_FAMILY
        # — partner_share entry added alongside this analyser). Per-finding
        # caveats stay empty unless a conditional fires.
        "caveat_codes": [],
    }
    score = abs(qty_minus_value_pp or 0) + share_value * 100  # rank by gap+share
    subkind = f"partner_share{flow_subkind_suffix}"
    current_end_yyyymm = end_curr.strftime("%Y-%m")

    with _conn() as conn, conn.cursor() as cur:
        _, action = findings_io.emit_finding(
            cur,
            scrape_run_id=analysis_run_id,
            kind="anomaly",
            subkind=subkind,
            natural_key=findings_io.nk_partner_share(group.id, current_end_yyyymm),
            value_fields={
                "method": detail["method"],
                "share_value": round(share_value, 6),
                "share_kg": round(share_kg, 6) if share_kg is not None else None,
                "qty_minus_value_pp": (
                    round(qty_minus_value_pp, 4)
                    if qty_minus_value_pp is not None else None
                ),
            },
            hs_group_ids=[group.id],
            score=score,
            title=title,
            body="\n".join(body_lines),
            detail=detail,
        )
    return action
