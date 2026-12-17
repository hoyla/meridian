"""Rendering-agnostic content model for a Meridian report — the spine.

This is the single source of truth a report is built into, and the format
the published snapshot is serialised to. Renderers (markdown for LLMs, the
HTML web portal, a docx fallback) each consume *this* — none of them is
canonical. Design decisions recorded in
`dev_notes/2026-06-20-web-portal-and-content-schema-design.md`.

Governing rule: the model carries **data + semantics, never
presentation**. A `HeadlineItem` holds `direction`/`pct`/`value` as
fields; whether that becomes a sentence, a card, or a chart row is a
renderer’s call. The two deliberate exceptions are *editorial prose*
fields (`prose`) — the hedge wording is editorial substance, authored
once, not formatting (Fork A, ratified 2026-06-20) — and chart `series`,
which is data the renderer turns into PNG / inline SVG / interactive.

Four invariants:
1. Every leaf carries `Provenance` (finding ids, source, as_of) —
   defensibility lives in the model, not bolted on per renderer.
2. Data, not presentation (above).
3. `LLMSlot` is a first-class node with `status` + `grounded_in`, so the
   deterministic-vs-model trust boundary and the interpret-not-introduce
   constraint are in the data — no renderer can blur them.
4. Charts carry `series`, not images — kills the image-by-URL coupling at
   the model level.

`Facets` (sector/theme/partner/commodity) make findings *queryable* along
reporter-relevant axes that cut across the HS tree — what lets a web
portal hold a long tail of categories and still be navigable ("everything
steel" spans chapters, flows, partners). Added 2026-06-20.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from typing import Any, Literal, Optional

Variant = Literal["eurostat", "gacc", "hmrc"]
ChartType = Literal[
    "bignumber", "bignumber_delta", "sparkline", "donut", "line", "bar"
]

SCHEMA_VERSION = "0.5.0"  # 0.5.0: + Report.brief / .preview and GaccPage.brief / .ranked / .preview
                          #        (the release in five lines, fixed places and rarity ranking, the
                          #        release preview; all read from comparative_facts findings).
                          #        GaccPage.currency_basis gains `cards_basis`; Indicator.delta may
                          #        carry `label`; since_last rows may carry `fixed` and `money_display`.
                          #        Every new field is optional: None keeps a page in its previous form.
                          # 0.4.2: headline items are per commodity — optional `counterpart` + `net` metrics, 2 provenance ids
                          #        (implied average value per unit, CNY; not a price)
                          # 0.4.0: GaccPage.europe → .by_country (all partners, grouped);
                          # region charts move to the world section; the Full
                          # briefing no longer carries a floating GACC section
                          # (2026-07-15 single-period-surfaces ruling)
# 0.2.0: + Report.gacc_page (the GACC-only tab) + Report.source_vintages


@dataclass
class Facets:
    """Reporter-relevant axes a finding can be navigated/searched along,
    orthogonal to its place in the section tree."""
    sector: list[str] = field(default_factory=list)    # SITC division (structural spine)
    theme: list[str] = field(default_factory=list)     # editorial labels (overlay)
    partner: list[str] = field(default_factory=list)
    commodity: list[str] = field(default_factory=list)
    end_use: list[str] = field(default_factory=list)   # BEC: capital/intermediate/consumption


@dataclass
class Provenance:
    """Every leaf carries this. Defensibility is in the data model."""
    finding_ids: list[int] = field(default_factory=list)
    source: str = ""  # eurostat | gacc | hmrc | cross_source
    as_of: Optional[date] = None
    caveat: Optional[str] = None  # provisional / low_base / double-count etc.


@dataclass
class SeriesPoint:
    period: date
    value: float


@dataclass
class ChartData:
    """The chart’s SERIES — not a rendered image. Renderers pick the
    encoding (PNG for docx, inline SVG for HTML, interactive for the
    portal)."""
    chart_type: ChartType
    series: list[SeriesPoint] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class Indicator:
    """A vital sign — always shown, change or not (amended Q3). Carries
    figure + provenance + (optional) sparkline series; the glyph never
    travels without its number and source."""
    key: str
    label: str
    value: float
    unit: str
    formatted: str
    # Short ALL-CAPS card title (the consolidated KPI design). The long `label`
    # becomes the description line beneath the figure. Falls back to `label`.
    kicker: Optional[str] = None
    chart: ChartType = "bignumber"
    # {value, direction, formatted, label?}. `label` names the rate's basis
    # (currency, printed or computed) and renders beside it: a card that
    # shows two growth rates must label both (0.5.0).
    delta: Optional[dict] = None
    # A muted sub-line under the figure: scope disclosure / comparator (e.g. the
    # CN+HK+MO envelope note + the China-only counterpart). Optional.
    note: Optional[str] = None
    # 'How this is calculated' rollover (a no-JS title tooltip on a small ⓘ by
    # the kicker). Only set where the figure isn't self-explanatory (the mover).
    tooltip: Optional[str] = None
    chart_data: Optional[ChartData] = None
    provenance: Provenance = field(default_factory=Provenance)


@dataclass
class HeadlineItem:
    """A restated quotable finding (Q2: restate-the-few). Holds both the
    structured metrics AND the publishable `prose` (Fork A)."""
    subject: dict  # {scope, flow, group_name, counterpart_flow?}
    metrics: dict  # {direction, pct, value, volume?, counterpart?, net?} — the
    # last two only when both flows of the commodity qualified; provenance
    # then lists both findings, lead flow first
    stability: dict  # {badge, hedge_phrase}
    prose: str  # the publishable, hedge-graded sentence
    drill_down: Optional[str] = None  # ref id → Section / Finding
    provenance: Provenance = field(default_factory=Provenance)
    facets: Facets = field(default_factory=Facets)
    take: Optional["LLMSlot"] = None  # the per-finding LLM take (leading questions)


@dataclass
class LLMSlot:
    """First-class node; a placeholder until the LLM design lands. The
    trust boundary and interpret-not-introduce constraint live here."""
    slot_type: Literal["specific", "general"]
    grounded_in: list[int] = field(default_factory=list)  # finding ids
    status: Literal["placeholder", "generated"] = "placeholder"
    content: Optional[str] = None  # prose form (the general slot / future)
    questions: list[dict] = field(default_factory=list)  # v1 specific take: [{q, axis}]


@dataclass
class Headline:
    """The per-release entry surface (Q1 variant-shaped)."""
    variant: Variant
    lead_title: str
    note: str
    items: list[HeadlineItem] = field(default_factory=list)
    llm_slots: list[LLMSlot] = field(default_factory=list)


@dataclass
class Shift:
    group_name: str
    subkind: str
    window_end: Optional[date] = None
    old_yoy: Optional[float] = None
    new_yoy: Optional[float] = None
    direction_flipped: bool = False


@dataclass
class WhatChanged:
    """The delta register (Q3: 'what changed?')."""
    regime: str  # first_export | method_bump | no_change | movement
    summary: str  # the 'since the last pack' digest prose
    significant: list[Shift] = field(default_factory=list)
    new_count: int = 0
    # The per-type breakdown of new findings (the Findings-doc Tier-1 "N new —
    # <type>" list) is bookkeeping, not substance, so it lives in the Sources &
    # coverage section's metrics, not here. `new_count` (the headline total) stays.
    # Historic-window corrections, collapsed (2026-07-05): a backfill can
    # materially re-state hundreds of OLD-window findings in one supersede
    # pass; those are preserved revisions but not this cycle's news, so they
    # render as one counted line, never as line items. `significant` holds
    # recent-window shifts only.
    restated_count: int = 0
    restated_range: Optional[str] = None  # e.g. "Jul 2019 – Dec 2025"


@dataclass
class Finding:
    """Leaf node of the content tree. Every leaf carries provenance +
    facets."""
    finding_id: int
    subkind: str
    title: str
    metrics: dict = field(default_factory=dict)
    prose: Optional[str] = None
    chart_data: Optional[ChartData] = None
    provenance: Provenance = field(default_factory=Provenance)
    facets: Facets = field(default_factory=Facets)


@dataclass
class Section:
    """Recursive content tree — the source of navigable granularity.
    `sections` are sub-sections; `findings` are leaves. A node may carry
    either or both. `metrics` lets a node be an aggregate *summary* (e.g. a
    SITC-division node carrying its value share / coverage) rather than a
    collection of findings."""
    id: str
    title: str
    kind: str  # state_of_play | sector_detail | structural | glossary | data
    intro: Optional[str] = None
    # `about` is the longer "More about this section" explanatory copy (light
    # markdown), collapsed by default in the portal. `intro` is the one-line
    # kicker shown always; `about` is the optional deeper context a reader can
    # expand — the explanatory matter ported from the long Findings preamble.
    about: Optional[str] = None
    sections: list["Section"] = field(default_factory=list)
    findings: list[Finding] = field(default_factory=list)
    facets: Facets = field(default_factory=Facets)
    metrics: dict = field(default_factory=dict)
    # An aggregate/summary node (one carrying `metrics` rather than per-leaf
    # `findings`) computes its numbers live, so it has no child finding to
    # inherit provenance from — it carries its own (source + as_of + method),
    # keeping invariant 1 true for aggregates too. Leaf-bearing sections leave
    # this empty; their findings carry the provenance.
    provenance: Provenance = field(default_factory=Provenance)


@dataclass
class GaccPage:
    """The GACC-only update page — the second release track's tab
    (dev_notes/2026-07-05-gacc-update-page-design.md).

    `data_period` is the GACC reference month, one month AHEAD of
    `ReportMeta.data_period` (Eurostat freshness) by construction — the two
    tracks supersede independently, and this page is rebuilt by whichever
    track's cycle runs (the content derives from live findings either way).
    Everything on it is GACC-side: China-perspective, mainland customs
    territory only (no CN+HK+MO envelope — HK/MO appear as *partners*)."""
    data_period: Optional[date]
    tab_label: str  # period-explicit, e.g. "GACC-only (May 2026)"
    # {published, confirmation_due, source_url, source_url_zh} — the
    # identity header: when China published, when Europe's harmonised
    # figures for the same month are due, and links to both language
    # versions of the release. (The epistemic caveats moved into
    # `understanding` 2026-07-05 — one About-this-page disclosure, not two
    # overlapping about-boxes.)
    identity: dict = field(default_factory=dict)
    # The context strip (doubles as this page's KPI row): China's exports to
    # EU · US · ASEAN · World, single-month YoY face — the "general surge or
    # EU-specific re-routing?" instrument.
    strip: list[Indicator] = field(default_factory=list)
    # Second KPI row (Luke, 2026-07-14): two key exports + two key imports
    # from the commodity catalogue — sharpest big-line movers (≥€1bn month),
    # CNY-basis face. The tables below show the complete catalogue; these
    # cards are the only place commodity selection still exists.
    commodity_strip: list[Indicator] = field(default_factory=list)
    # Partner-agnostic standout: the sharpest single-month move anywhere in
    # the release (world Total excluded — that's the wire headline).
    standout: Optional[HeadlineItem] = None
    # "By country" — every named GACC partner, both flows, grouped Europe
    # first (EU bloc + member states + UK), then rest of the world; biggest
    # first within each group. Consolidates the old Europe-up-close section
    # with the Full briefing's former China-by-country section (2026-07-15
    # ruling: each surface single-period; the briefing carries no floating
    # GACC content).
    by_country: Optional[Section] = None
    # Blocs + world total + HK entrepôt line, with the annual per-region
    # trend charts on metrics["region_charts"] (the region tier's visual).
    world: Optional[Section] = None
    # {prev_period, basis_note, rows: [{label, flow, prev_yoy, cur_yoy,
    #  delta, basis}]} — the within-track delta vs the previous GACC month.
    since_last: dict = field(default_factory=dict)
    # "What's moving — GACC's headline commodities": the section-5/6
    # commodity catalogue movers (China↔world, no partner dimension),
    # positioned between since-last and Europe-up-close (Luke, 2026-07-14).
    # kind="gacc_commodities"; metrics.rows carry the selected movers with
    # native-CNY YoY, quantity YoY, EUR display levels, and any
    # code-computed milestone / run-rate facts.
    # See dev_notes/2026-07-14-gacc-commodity-highlights.md.
    commodities: Optional[Section] = None
    # The page's WHOLE epistemic framing (early-read status, direction
    # mapping, mainland scope, no-product-detail, FX convention, the
    # conditional Jan–Feb note) — rendered as the single collapsed "About
    # this page" disclosure under the KPI strip.
    understanding: Optional[str] = None
    # The page's LLM layer (V1, design doc § LLM layer). Both slots are built
    # on the llm_framing verify-or-reject contract and abstain to None:
    # `synthesis` = the release-synthesis lead-scaffold —
    #   {summary, citations: [finding ids], hypotheses: [{id, label,
    #    rationale, steps: [...]}]} — summary + rationales fact-verified,
    #   hypothesis ids catalog-validated, corroboration steps deterministic.
    # `questions` = the page-level questions-take (interrogative, per the
    #   takes safety contract) with an `answerable` tag per question naming
    #   where the answer lives (our sections / drawers / external sources).
    # `commodity_take` = the commodity block's causal/contextual scaffold
    #   (2026-07-14, +1 paid call/month): same {summary, citations,
    #   hypotheses} shape and verify-or-reject contract as `synthesis`, over
    #   the FULL sections-5/6 fact set (input set == displayed set, so every
    #   citable number has a drawer). The commodity-shaped catalog subset —
    #   export controls, domestic-demand pivot, energy transition — carries
    #   the causal vocabulary.
    synthesis: Optional[dict] = None
    commodity_take: Optional[dict] = None
    questions: Optional[LLMSlot] = None
    # {eur_pct, usd_pct, cny_pct, period} — the SAME month's China-to-world
    # export YoY computed on all three bases, for the currency-basis note
    # under the KPI band (Luke, 2026-08-07). Every percentage we publish is
    # EUR-denominated, but the wires quote GACC's USD tables and GACC's own
    # headline is CNY, so the same true fact has three different-looking
    # right answers. Computed per build from the anchor month's own figures
    # — never hardcoded, or the note would rot the month after it shipped.
    # None when any basis is unavailable (the note then omits itself rather
    # than showing a partial comparison, which would mislead more than no
    # note at all).
    # From 0.5.0 the dict may carry `cards_basis: "published"`: the cards
    # then lead with GACC's published dollar figures and the note states the
    # conversion path instead of "all percentages are in euros"
    # (release_brief.gacc_conversion_note).
    currency_basis: Optional[dict] = None
    # --- 0.5.0: read from comparative_facts findings (release_brief) -------
    # All three are None until the world export line has facts for the
    # month; the page then keeps its previous form (euro-basis cards, the
    # single standout, the unranked since-last table).
    # The release in five lines: {title, kicker, lines: [{key, label, text,
    # basis, finding_ids}], notes: [{key, label, text, finding_ids}],
    # wording: [{say, not, why}], caution}. Computed sentences with no model
    # in the path; each line cites its findings. `notes` (absent or empty on
    # the GACC page) carries what the lines must be read with: comparisons
    # held back, the month being a first figure set against revised ones, or
    # how far the cards stand from the source's revised series.
    brief: Optional[dict] = None
    # What stands out: {fixed: [...world, EU, UK, US rows...], unusual:
    # {rows, qualified, shown, rest, rest_unlisted, split, rule, null},
    # drivers: {...exports split...}, drivers_import: {...}, combined_note}.
    # Fixed places always appear; other lines are ranked by rarity above a
    # value floor (`rows` in full, `rest` in a fold, `split` saying how the
    # qualifying lines divide by direction); drivers are ranked by money.
    ranked: Optional[dict] = None
    # Before the next release: {period, period_label, shape, expected,
    # lines: [{label, latest, thresholds}], distortions, caution}.
    # Thresholds, not forecasts. A source whose comparisons are held back has
    # `lines: []` and a `note` saying why (with `finding_ids`).
    preview: Optional[dict] = None


@dataclass
class ReportMeta:
    data_period: Optional[date]
    variant: Variant
    snapshot_id: str
    generated_at: Optional[datetime] = None
    scope: Optional[str] = None
    schema_version: str = SCHEMA_VERSION


@dataclass
class Report:
    """The whole report, rendering-agnostic. `key_indicators` is a
    top-level register (Fork B), distinct from the `sections` tree."""
    meta: ReportMeta
    key_indicators: list[Indicator] = field(default_factory=list)
    headline: Optional[Headline] = None
    what_changed: Optional[WhatChanged] = None
    sections: list[Section] = field(default_factory=list)
    # Per-finding provenance drawers (iteration 3 — the self-verifying portal),
    # keyed by str(finding_id). Baked in at build time for the Quotability-gated
    # set (KPIs + headline movers + the GACC page's strip and standout) so the
    # static portal can show "where this number came from" — source-URL trail,
    # arithmetic, caveats, replay-SQL — with no database access. See
    # provenance_payload.build_payloads_for.
    provenance_payloads: dict[str, dict] = field(default_factory=dict)
    # The GACC-only tab (None until GACC findings exist). Both cycles rebuild
    # it — the content is deterministic over live findings, so a main-track
    # rebuild carries the GACC tab forward and vice versa; only the LLM takes
    # need the reuse-graft.
    gacc_page: Optional[GaccPage] = None
    # Per-source data vintage for the Briefing tab's identity strip —
    # {'eurostat': ISO-month, 'hmrc': ISO-month, 'gacc': ISO-month} (values
    # None when a source has no data). The masthead no longer claims a single
    # "Data to X": with two tracks the claim descends to the tab where it is
    # true (design doc § masthead).
    source_vintages: dict = field(default_factory=dict)
    # 0.5.0: the Full briefing's month in five lines and its release preview
    # (same shapes as GaccPage.brief / .preview), from the comparative_facts
    # findings for Eurostat's and HMRC's China-only lines. None until those
    # findings exist; the tab then opens with its cards as before.
    brief: Optional[dict] = None
    preview: Optional[dict] = None


# --------------------------------------------------------------------------
# Serialisation — the published-snapshot format the portal reads.
# --------------------------------------------------------------------------

def _json_default(o: Any) -> Any:
    if isinstance(o, (date, datetime)):
        return o.isoformat()
    raise TypeError(f"not JSON-serialisable: {type(o)}")


def to_dict(report: Report) -> dict:
    """Plain-dict form (dates → ISO strings) for JSON or templating."""
    return json.loads(to_json(report))


def to_json(report: Report, *, indent: int | None = 2) -> str:
    return json.dumps(asdict(report), default=_json_default, indent=indent)
