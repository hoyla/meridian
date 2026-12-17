"""Top-level orchestrator for the briefing-pack package.

`render()` assembles the findings.md document by calling each section module
in document order. `render_leads()` builds the leads.md companion. `export()`
writes both to disk (plus the data.xlsx via sheets_export) and records the
brief_runs audit row.

The periodic-run pipeline (periodic.py) uses `latest_eurostat_period()` and
`latest_recorded_data_period()` for idempotency checks: if the latest
Eurostat data we hold is no newer than the data_period stamped on the most
recent periodic-run output, there is nothing new to publish."""

from __future__ import annotations

import logging
import re
import shutil
from datetime import date, datetime
from pathlib import Path

import psycopg2.extras

import db
from briefing_pack._helpers import (
    DEFAULT_TOP_N,
    GACC_UPDATE_TRIGGER,
    _Section,
    _compute_predictability_per_group,
    _compute_top_movers,
    _MARKDOWN_SUBFOLDER,
    _conn,
    _in_this_export_folder_md,
    _reading_the_numbers_md,
    _slugify_heading,
    _slugify_scope,
    _why_this_export_paragraph,
)
from briefing_pack.sections.about_findings import _section_about_findings
from briefing_pack.sections.detail_opener import _section_detail_opener
from briefing_pack.sections.diff import (
    _compute_diff,
    _section_diff_since_last_brief,
)
from briefing_pack.sections.front_page import _section_front_page
from briefing_pack.sections.headline import _section_headline
from briefing_pack.sections.hs_yoy_movers import _section_hs_yoy_movers
from briefing_pack.sections.llm_narratives import (
    _section_llm_narratives,
    _section_top_leads,
)
from briefing_pack.sections.low_base import _section_low_base
from briefing_pack.sections.methodology_footer import _section_methodology_footer
from briefing_pack.sections.mirror_gaps import _section_mirror_gaps
from briefing_pack.sections.partner_share import _section_partner_share
from briefing_pack.sections.reader_guide import _section_reader_guide
from briefing_pack.sections.sources_appendix import _section_sources_appendix
from briefing_pack.sections.state_of_play import _section_state_of_play
from briefing_pack.sections.trade_balance import _section_trade_balance
from briefing_pack.sections.state_of_play_aggregates import (
    _section_state_of_play_aggregates,
)
from briefing_pack.sections.state_of_play_bilaterals import (
    _section_state_of_play_bilaterals,
)
from briefing_pack.sections.trajectories import _section_trajectories
from briefing_pack.render_groups import render_groups

log = logging.getLogger(__name__)


# Templates dir — files dropped here are copied verbatim into every
# export folder. Lives next to render.py inside `briefing_pack/` so
# it's discoverable alongside the package's section modules; this
# module sits at `briefing_pack/render.py`, so the dir resolves to
# `__file__/../templates/`.
_TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"
# The README in the templates dir is documentation for the dir itself,
# not template content. Skip it. Any other filename is treated as a
# template — including hidden files, non-Markdown, anything the user
# drops in.
_TEMPLATES_README = "README.md"


def _copy_export_templates(dest_dir: Path) -> list[str]:
    """Copy every file in `templates/` (except its own README.md) into
    `dest_dir`, preserving filenames. Idempotent and tolerant: if the
    templates directory is missing or empty, this is a no-op.

    Returns the list of filenames copied (for logging / caller's record).
    Does not recurse into subdirectories — templates are flat by design.
    """
    if not _TEMPLATES_DIR.is_dir():
        return []
    copied: list[str] = []
    for entry in sorted(_TEMPLATES_DIR.iterdir()):
        if not entry.is_file():
            continue
        if entry.name == _TEMPLATES_README:
            continue
        shutil.copy2(entry, dest_dir / entry.name)
        copied.append(entry.name)
    return copied


def latest_eurostat_period() -> date | None:
    """Return the most recent Eurostat release period in the DB, or None
    if no Eurostat data is ingested. Used by the periodic-run orchestrator
    to decide whether a new findings export is warranted and to stamp the
    new brief_runs row with the data freshness it reflects."""
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(period) FROM releases WHERE source = 'eurostat'"
        )
        row = cur.fetchone()
        return row[0] if row else None


def latest_gacc_period() -> date | None:
    """Return the most recent GACC release period in the DB, or None if no
    GACC data is ingested. The GACC-track analogue of
    `latest_eurostat_period()`: the gacc-update orchestrator compares it
    against `latest_recorded_data_period(trigger='gacc_update')` to decide
    whether a new GACC reference month has arrived. Period-based, not
    release-based: GACC publishes the same period twice (CNY then USD), and
    the page must fire once per month, not twice (design doc § brief_runs
    mechanics).

    A month held only as headline totals (section 1, parsed since
    2026-12-16) has not arrived: the page is built from the by-country
    table, so a headline page stored first must not fire the new-period
    path (db.month_arrival_predicate). It does take the quiet-refresh path,
    through `latest_gacc_release_seen_at`, which reads every section."""
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(period) FROM releases WHERE source = 'gacc' AND "
            + db.month_arrival_predicate()
        )
        row = cur.fetchone()
        return row[0] if row else None


def latest_gacc_release_seen_at() -> datetime | None:
    """When did the most recent GACC release row (any period, any currency)
    first land in the DB? Compared against
    `latest_gacc_update_run_at()` to detect the dual-currency second
    release for an already-published period — the quiet-refresh case: same
    reference month, fresher release, page rebuilt without a new-period
    event."""
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(first_seen_at) FROM releases WHERE source = 'gacc'"
        )
        row = cur.fetchone()
        return row[0] if row else None


def latest_gacc_renderable_period() -> date | None:
    """The GACC month the page would actually RENDER, not the newest month
    ingested. None when no GACC page can be built at all.

    These two diverge whenever a reference month is ingested but is not yet
    renderable, and the difference matters because the track's published
    marker must record what readers were shown. On 2026-09-08 GACC put out
    section 4 in USD only; the by-country analyser pins to CNY releases
    (USD duplicates the same transactions), so 2026-08 sat in `releases`
    while the page still rendered 2026-07. Recording max(releases.period)
    marked August published, which would have suppressed the new-period
    path — and with it the fresh LLM takes — on the real August drop.

    Mirrors `report_builder._gacc_latest_period`, which is what actually
    anchors the page; `test_renderable_period_matches_the_page_anchor`
    pins the two together so they cannot drift apart.
    """
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT max((detail->'windows'->>'current_end')::date)
                 FROM findings
                WHERE subkind = 'gacc_aggregate_yoy'
                  AND superseded_at IS NULL"""
        )
        row = cur.fetchone()
        return row[0] if row else None


def latest_gacc_update_run_at() -> datetime | None:
    """generated_at of the most recent gacc_update brief_runs row, or None
    if the GACC track has never run. The refresh-detection baseline."""
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(generated_at) FROM brief_runs WHERE trigger = %s",
            (GACC_UPDATE_TRIGGER,),
        )
        row = cur.fetchone()
        return row[0] if row else None


def record_gacc_update_run(
    data_period: date | None,
    output_path: str | None = None,
    notes: str | None = None,
) -> None:
    """Record a GACC-track run in brief_runs (trigger='gacc_update').

    `data_period` is the GACC reference month the page RENDERED — not the
    newest month ingested, and NOT Eurostat freshness;
    the two tracks' data_period conventions differ by a month, which is
    why every baseline read is trigger-scoped. `output_path` is the GACC
    page snapshot dir once the page build exists (PR 2 of the design doc);
    None until then — the row still marks "GACC track processed this
    period" for idempotency and audit. `notes` marks refresh rows
    (dual-currency second release) apart from new-period rows.

    `data_period` may be None when the cycle rendered no GACC page at all
    (snapshot failure, or no by-country anchor yet). The row is still
    written for audit, but a NULL period leaves the published marker where
    it was, so the next cycle retries instead of silently skipping the
    month — `latest_recorded_data_period` reads MAX over non-NULL rows."""
    _record_brief_run(
        out_path=output_path,
        top_n=None,
        data_period=data_period,
        trigger=GACC_UPDATE_TRIGGER,
        notes=notes,
    )


def latest_recorded_data_period(trigger: str) -> date | None:
    """Return the data_period of the most recently-recorded brief_runs row
    for the given trigger ('manual', 'periodic_run', or 'gacc_update').
    Returns None if there are no recorded rows with a populated data_period.
    Used by the orchestrators for idempotency: if the latest source data is
    no fresher than the most recent recorded run of the same track, there
    is nothing new to publish.

    `trigger` is deliberately REQUIRED. brief_runs now holds two tracks
    whose data_period conventions differ by a month (main = Eurostat
    freshness; gacc_update = GACC reference month, one month ahead), so an
    unfiltered MAX(data_period) is meaningless — it would let a GACC-track
    row convince the main track it had already published a month it hasn't
    (dev_notes/2026-07-05-gacc-update-page-design.md § brief_runs
    mechanics)."""
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(data_period) FROM brief_runs "
            "WHERE data_period IS NOT NULL AND trigger = %s",
            (trigger,),
        )
        row = cur.fetchone()
        return row[0] if row else None


def _record_brief_run(
    out_path: str | None,
    top_n: int | None,
    data_period: date | None = None,
    trigger: str = "manual",
    notes: str | None = None,
) -> None:
    """Insert a row into brief_runs after a successful findings export.
    Called by export() — render() doesn't write since callers may render
    for non-archival purposes (preview, test).

    `data_period` stamps the export with the freshness of the underlying
    data — Eurostat's latest period on the main track, the GACC reference
    month on the gacc_update track (one month ahead by construction; that
    is why every baseline read is trigger-scoped). `trigger` names the
    track: 'manual'/'periodic_run' (main) or 'gacc_update'.
    """
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO brief_runs (output_path, top_n, data_period, trigger, notes) "
            "VALUES (%s, %s, %s, %s, %s)",
            (out_path, top_n, data_period, trigger, notes),
        )


def render(
    top_n: int = DEFAULT_TOP_N,
    companion_filename: str | None = None,
    scope_label: str | None = None,
    groups_filename: str | None = None,
    diff_baseline_brief_run_id: int | None = None,
    reissue_note: str | None = None,
    diff_baseline_before_period: date | None = None,
) -> str:
    """Render the full briefing pack as a single Markdown string.

    `diff_baseline_before_period` anchors Tier 1 on the latest main-track
    brief_runs row for a strictly earlier data_period (see `_compute_diff`).
    Pass it whenever the render happens AFTER this cycle's own row was
    recorded — e.g. the portal snapshot re-rendering an existing bundle's
    findings — or the default most-recent-row baseline self-cites and Tier 1
    reports "nothing material". export() leaves it unset: it renders before
    recording its row, so most-recent is the previous briefing.

    `companion_filename` (when provided): the basename of the paired
    leads document. The headline paragraph cites it directly so a reader
    can find the LLM-scaffolded leads alongside. Set automatically by
    `export()`; pass None for ad-hoc renders that have no paired file.

    `groups_filename` (when provided): the basename of the paired
    HS-group reference doc. Cited in the headline's "In this export
    folder" block alongside the leads file. Set automatically by
    `export()`; pass None for ad-hoc renders.

    `scope_label` (when provided): a human-readable scope description
    surfaced in the headline so a brief shared standalone still
    announces what slice of the data it covers (None = full brief).
    """
    sections: list[_Section] = []
    release_ids: set[int] = set()
    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        # ----- Front matter: title, reader's guide, scope/caveat setup -----
        # The corrected-re-issue banner is rendered inside the headline,
        # immediately under the title — see _section_headline(reissue_note=).
        sections.append(_section_headline(
            cur, companion_filename=companion_filename,
            groups_filename=groups_filename, scope_label=scope_label,
            reissue_note=reissue_note,
        ))
        sections.append(_section_reader_guide())

        # Phase: per-group YoY-predictability badges. Computed once and
        # passed into the state-of-play section and each per-scope mover
        # section. Empty dict on a fresh DB with no T-6 history; the
        # section renderer falls back to no badge in that case.
        predictability = _compute_predictability_per_group(cur)

        # ----- Front page: "If you read only this page" -----
        # Publishable hedged sentences for the cycle's most quotable
        # shifts (the composite-ranked top movers: ≥10pp, ≥€100M, not
        # low-base, badge ≠ 🔴) plus a "Since the last pack" digest
        # built from the same diff data Tier 1 renders — the two
        # surfaces can't disagree about what kind of cycle this is.
        # Dropped entirely on a fresh DB with nothing to say.
        top_movers = _compute_top_movers(cur, predictability=predictability)
        diff_data = _compute_diff(
            cur,
            baseline_brief_run_id=diff_baseline_brief_run_id,
            baseline_before_period=diff_baseline_before_period,
        )
        # Reader-facing group labels (db.group_display_names), shared by the
        # front-page movers/digest and the Tier 1 diff so every surface that
        # cites a group shows — and links to — the same display string.
        disp = db.group_display_names(cur)
        sections.append(_section_front_page(top_movers, diff_data, disp))

        # ----- Standing picture: the EU–China goods-trade deficit. -----
        # A level, not a change, so it never surfaces in the change-driven
        # tiers — but it's usually the most quotable single number in the
        # pack (the "~€1bn a day" figure). Sits right under the front page.
        sections.append(_section_trade_balance(cur))

        # ----- Tier 1: what's new this cycle (the diff) -----
        # Excludes narrative_hs_group findings — those live in the companion
        # leads file, not the brief. The function emits its own `## Tier 1`
        # heading + the `---` separator above it. Empty case (first-ever brief
        # or nothing material changed) still emits the heading with a
        # baseline-explainer paragraph.
        sections.append(_section_diff_since_last_brief(diff_data, disp))

        # ----- Tier 2: current state of play (compact summary) -----
        # Per-HS-group block first (the EU-CN deep-dive view), then the
        # bilateral block (EU + single-country GACC partners, the Soapbox
        # editorial register), then the non-EU partner-aggregate block
        # (ASEAN / RCEP / Belt&Road / Africa / Latin America / world Total).
        # A reader scanning Tier 2 sees per-group detail → bilateral
        # bloc-and-country → multi-country aggregates, narrowing scope
        # rather than widening.
        sections.append(_section_state_of_play(cur, predictability))
        sections.append(_section_state_of_play_bilaterals(cur))
        sections.append(_section_state_of_play_aggregates(cur))

        # ----- Tier 3: full per-finding detail by HS group -----
        # The opener emits the `## Tier 3` heading + `---`. The detail
        # sections below all use `###` headings so they sit under the
        # Tier 3 parent. Per-scope blocks (Phase 6.1e): each scope renders
        # its own YoY top-movers + trajectory sections so EU-27 / UK /
        # combined views are distinct sub-blocks. Scopes with no findings
        # return empty markdown and are dropped by the join filter.
        sections.append(_section_detail_opener())
        for scope in ("eu_27", "uk", "eu_27_plus_uk"):
            for flow in (1, 2):
                sec = _section_hs_yoy_movers(
                    cur, flow=flow, top_n=top_n, comparison_scope=scope,
                    predictability=predictability,
                )
                sections.append(sec)
                release_ids |= sec.release_ids
            sec = _section_trajectories(cur, comparison_scope=scope)
            sections.append(sec)
            release_ids |= sec.release_ids

        sec = _section_mirror_gaps(cur)
        sections.append(sec)
        release_ids |= sec.release_ids

        # Partner-share snapshot: China's share of EU-27 imports by value
        # + tonnes per HS group, sitting alongside the YoY movers in
        # Tier 3. Empty when partner_share findings haven't been emitted
        # (the world-aggregates denominator must exist for the analyser
        # to compute the share — see anomalies.detect_partner_share).
        for share_flow in (1, 2):
            sec = _section_partner_share(cur, flow=share_flow)
            sections.append(sec)
            release_ids |= sec.release_ids

        sec = _section_low_base(cur)
        sections.append(sec)
        release_ids |= sec.release_ids

        # ----- Endmatter: methodology footer, source citations, endnote.
        # Universal caveats live here (not at the top) so a journalist
        # scanning the document hits findings first; the methodology block
        # is reference material they consult on demand, not the lead.
        sections.append(_section_methodology_footer(cur))
        sections.append(_section_sources_appendix(cur, release_ids))
        sections.append(_section_about_findings())

    return "\n".join(s.markdown for s in sections if s.markdown).rstrip() + "\n"


def render_leads(
    companion_filename: str | None = None,
    scope_label: str | None = None,
) -> str:
    """Render the LLM lead-scaffold companion document. Standalone — does
    not depend on the brief — but cross-references finding IDs that the
    brief also surfaces. Lives in its own document so a downstream LLM
    tool (NotebookLM, etc.) can choose to consume the deterministic
    brief, the leads, both, or neither, without one being baked into the
    other.

    `companion_filename` (when provided): the basename of the paired
    brief document, cited near the top so a reader can find the
    deterministic context. Set automatically by `export()`; pass None
    for ad-hoc renders.

    `scope_label` (when provided): a human-readable scope description
    surfaced in the header so a leads doc shared standalone still
    announces what slice of the data it covers.
    """
    lines: list[str] = []
    lines.append("# China–EU/UK trade — investigation leads")
    lines.append(
        f"*Generated {datetime.now().strftime('%Y-%m-%d %H:%M')} from "
        "active `narrative_hs_group` findings.*"
    )
    if scope_label:
        lines.append(f"*Scope: **{scope_label}**.*")
    lines.append("")
    lines.append(
        "Each lead below is an LLM-scaffolded starting position for one HS "
        "group: a one-sentence anomaly summary, 2–3 hypotheses picked from "
        "a curated catalog of standard causes for China-EU/UK trade "
        "movements, and concrete corroboration steps to test them. The LLM "
        "does NOT compute, draft prose, or invent hypotheses outside the "
        "catalog. Every number cited is verified against the underlying "
        "findings before storage; failures are silently rejected rather "
        "than published. Use the leads as starting positions for "
        "investigation; verify against the deterministic findings or the "
        "underlying database."
    )
    lines.append("")

    # "Why this export" framing: name the source release that triggered
    # the new cycle, or — when it's a rerun against the same snapshot —
    # say so explicitly. Leads is the doc we tell journalists to read
    # first, so the trigger needs to surface here too, not just in the
    # findings doc's Tier 1. Empty string on a first-ever export.
    with _conn() as conn, conn.cursor(
        cursor_factory=psycopg2.extras.DictCursor
    ) as cur:
        why_paragraph = _why_this_export_paragraph(cur)
    if why_paragraph:
        lines.append(why_paragraph)
        lines.append("")

    lines.append(_in_this_export_folder_md(current="03_Leads"))
    lines.append("")
    # Same "Reading the numbers" key as the findings doc — leads quote
    # the same figures, so the same conventions apply.
    lines.append(_reading_the_numbers_md())
    lines.append(
        "Each lead ends with a **Provenance** block: the per-finding-"
        "variable caveats that fired on the underlying findings (clickable "
        "to the methodology table), the underlying finding IDs, and a "
        "trace token for the lead itself. Within the prose, caveat codes "
        "link to the methodology caveats reference and jargon terms "
        "(`mirror gap`, `transshipment`, `CN+HK+MO`, etc.) link to the "
        "[glossary](https://github.com/hoyla/meridian/blob/main/docs/glossary.md) "
        "on first occurrence per lead. Family-universal caveats (CIF/FOB, "
        "CN8 revisions, multi-partner sum, etc.) apply to every finding "
        "by construction and are described once in the **02_Findings** "
        "methodology footer rather than repeated here."
    )
    lines.append("")

    with _conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        # Top-5 leads: composite-ranked across hs_group_yoy* (eu_27,
        # both flows), then intersected with HS groups that have an
        # active narrative_hs_group finding. Sits above the full per-
        # group leads body so a journalist opening leads.md sees a
        # ~5-line digest before the long list.
        predictability = _compute_predictability_per_group(cur)
        top_movers = _compute_top_movers(cur, predictability=predictability)
        top_leads_section = _section_top_leads(cur, top_movers)
        if top_leads_section.markdown:
            lines.append(top_leads_section.markdown)
            lines.append("")

        section = _section_llm_narratives(cur)

    if not section.markdown:
        lines.append(
            "_No active `narrative_hs_group` findings — run "
            "`scrape.py --analyse llm-framing` to generate leads._"
        )
        lines.append("")
    else:
        # _section_llm_narratives starts with its own "## Investigation
        # leads" header + intro paragraph; strip those (we provide the
        # framing here) and prepend a dedicated section heading so the
        # full per-group block is visually delimited from any top-level
        # digest sections (e.g. "Top N leads to investigate") above it.
        body = section.markdown
        marker = "### "
        idx = body.find(marker)
        if idx > 0:
            body = body[idx:]
        lines.append("## Full lead detail by HS group")
        lines.append("")
        lines.append(body)

    # Endnote on what `finding/N` citations mean — same text as the brief's
    # endnote so a journalist coming to either doc gets the same orientation.
    lines.append("")
    lines.append(_section_about_findings().markdown)

    return "\n".join(lines).rstrip() + "\n"


def export(
    out_dir: str | None = None,
    scope_label: str | None = None,
    top_n: int = DEFAULT_TOP_N,
    out_path: str | None = None,
    leads_path: str | None = None,
    spreadsheet: bool | None = None,
    trigger: str = "manual",
    record: bool = True,
    with_provenance: bool = False,
    docx: bool = False,
    diff_baseline_brief_run_id: int | None = None,
    reissue_note: str | None = None,
) -> tuple[str, str]:
    """Write the findings document AND the companion leads file to disk.
    Returns (findings_path, leads_path).

    Default behaviour: create `./exports/YYYY-MM-DD-HHMM[-slug]/` and
    write `findings.md` + `leads.md` inside it. Pairs are self-evident
    from the folder; consumers find the pair by convention.

    `scope_label` (optional, human-readable): when set, slugified into a
    folder suffix (e.g. "EV batteries (Li-ion)" → `-ev-batteries-li-ion`)
    AND surfaced inside both docs' headers so a brief shared standalone
    still announces its scope. Note: the scope_label is currently
    metadata only; the brief/leads still render the full finding set.
    Scoped *filtering* (only emit findings for one HS group, only one
    comparison scope) is a separate future change — having the naming
    convention in place now means scoped exports can land cleanly.

    `out_dir` (optional): override the default folder path.

    `out_path` / `leads_path` (legacy escape hatch): explicit per-file
    paths, both required if either is given. Skips folder creation.
    Use the folder approach by default — these are kept only for
    callers (e.g. tests) that want explicit control.

    `spreadsheet`: also write `data.xlsx` into the export folder so
    all three artefacts (findings / leads / spreadsheet) share a
    single DB snapshot. A data journalist opens data.xlsx; an editorial
    journalist opens findings.md; everyone is working from the same
    point in time. Default depends on mode: folder mode → True
    (spreadsheet is part of the user-facing bundle); legacy explicit-
    paths mode → False (callers using explicit paths are typically
    tests / preview / programmatic use that don't need the bundle).
    Pass explicitly to override either default.

    Records the brief run in `brief_runs` so the next brief can compute
    "what changed since" (Phase 6.8). render() is called for the
    markdown but doesn't record — record only on disk-writing exports
    so test/preview renders don't pollute the run log.

    `record=False` produces the bundle without inserting a `brief_runs`
    row — useful for test / preview / on-demand exports that should not
    advance any cycle and should not appear in the "Tier 1 — what's new
    since the previous export" baseline. The bundle itself is still
    written normally; only the audit row is skipped.

    `docx=True` also writes a parallel `02_Findings.docx` to the same
    folder — the Lisa-facing surface that carries charts (see
    `briefing_pack/docx.py`). The .md remains canonical (NotebookLM
    feed); the .docx is additive. Default off pending Lisa's review of
    the first cycles; will be promoted to default-on once stable.
    """
    if out_path is not None or leads_path is not None:
        # Legacy explicit-paths mode. Both must be given.
        if out_path is None or leads_path is None:
            raise ValueError(
                "If using explicit out_path / leads_path, pass both."
            )
        p = Path(out_path)
        lp = Path(leads_path)
        if spreadsheet is None:
            spreadsheet = False  # legacy callers opt in if they want it
    else:
        if out_dir is None:
            ts = datetime.now().strftime("%Y-%m-%d-%H%M")
            slug = f"-{_slugify_scope(scope_label)}" if scope_label else ""
            out_dir = f"./exports/{ts}{slug}"
        d = Path(out_dir)
        # File names carry numeric prefixes so that most file viewers
        # (Drive, Finder, the GitHub web UI) list them in the order
        # we'd like a journalist to read them: orientation → findings
        # (deterministic; opens with the front page) → leads (the
        # LLM-scaffolded tip-sheet) → data (the spreadsheet) → groups
        # (the reference glossary). Renumbered 2026-06-11 — Findings
        # ahead of Leads — when the front page became the entry point.
        # The `01_Read_Me_First.md` template is copied in by
        # `_copy_export_templates()` and slots in first.
        # When docx is generated, the bundle layout mirrors the Drive
        # upload: the human-facing documents (.docx / .xlsx — Google
        # Docs/Sheet once uploaded) sit at the top, and the plain markdown
        # + spreadsheet copies for LLM use live in a subfolder
        # (drive_export.py mirrors this exact shape to Drive). Without docx
        # there are no Google Docs to separate from, so the markdown stays
        # flat at the top — the original quick-pack layout.
        md_dir = (d / _MARKDOWN_SUBFOLDER) if docx else d
        p = md_dir / "02_Findings.md"
        lp = md_dir / "03_Leads.md"
        if spreadsheet is None:
            spreadsheet = True  # bundle is the default user-facing mode

    # Each render gets the OTHER doc's basename as its companion citation.
    brief_basename = p.name
    leads_basename = lp.name
    groups_basename = "05_Groups.md" if out_path is None else None

    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(render(
        top_n=top_n, companion_filename=leads_basename,
        groups_filename=groups_basename, scope_label=scope_label,
        diff_baseline_brief_run_id=diff_baseline_brief_run_id,
        reissue_note=reissue_note,
    ))
    log.info("Wrote briefing pack to %s", p)

    lp.parent.mkdir(parents=True, exist_ok=True)
    lp.write_text(render_leads(
        companion_filename=brief_basename, scope_label=scope_label,
    ))
    log.info("Wrote investigation leads to %s", lp)

    # Sister reference doc: the HS-group glossary. Same folder, same DB
    # snapshot — read this once to orient before clicking into specific
    # findings. Lives outside the legacy explicit-paths mode (tests /
    # programmatic callers using out_path/leads_path don't expect a
    # third file).
    if out_path is None:
        groups_path = p.parent / "05_Groups.md"
        groups_path.write_text(render_groups(
            companion_filename=brief_basename,
            leads_filename=leads_basename,
        ))
        log.info("Wrote HS group reference to %s", groups_path)

    if spreadsheet:
        # Lazy import — sheets_export imports from this module, so a
        # top-level import would create a cycle. The sheet always lives
        # next to the brief in the same folder; filename `04_Data.xlsx`.
        # When docx=True, also writes a "Charts" tab with the top-N
        # movers' monthly series + native LineCharts — spreadsheet
        # counterpart to the docx chart cards.
        import sheets_export
        # The xlsx sits at the top of the bundle (it becomes a Google Sheet
        # on upload). In the Drive-mirroring layout (docx=True) it is also
        # duplicated into the markdown subfolder so that folder is
        # self-contained. Legacy explicit-paths mode keeps it beside the brief.
        xlsx_top = d if out_path is None else p.parent
        xlsx_path = xlsx_top / "04_Data.xlsx"
        sheets_export.XlsxWriter().write(
            sheets_export.assemble_sheets(), str(xlsx_path),
            charts=docx, charts_top_n=top_n,
            cover=sheets_export.build_cover_meta(
                generated_at=datetime.now()),
        )
        log.info("Wrote spreadsheet to %s", xlsx_path)
        if out_path is None and md_dir != xlsx_top:
            shutil.copy2(xlsx_path, md_dir / "04_Data.xlsx")
            log.info("Copied spreadsheet into %s/", _MARKDOWN_SUBFOLDER)

    if docx and out_path is None:
        # Parallel Lisa-facing surface. Sits next to 02_Findings.md
        # using the same numeric prefix — same conceptual document,
        # different format. python-docx + mistune are soft dependencies;
        # import lazily so callers that don't pass docx=True don't need
        # them installed.
        from briefing_pack.docx import (
            render_findings_docx, render_groups_docx,
            render_leads_docx, render_readme_docx,
        )
        # The styled .docx are the top-level, human-facing surface; `d` is
        # the bundle root (the .md sit in the markdown subfolder beneath it).
        render_findings_docx(
            d / "02_Findings.docx", top_n=top_n, scope_label=scope_label,
            companion_filename=leads_basename,
            groups_filename=groups_basename,
        )
        render_leads_docx(
            d / "03_Leads.docx", scope_label=scope_label,
            companion_filename=brief_basename,
        )
        render_groups_docx(
            d / "05_Groups.docx",
            companion_filename=brief_basename, leads_filename=leads_basename,
        )
        readme_src = _TEMPLATES_DIR / "01_Read_Me_First.md"
        if readme_src.exists():
            render_readme_docx(d / "01_Read_Me_First.docx", readme_src)
        log.info(
            "Wrote house-styled docx: findings, leads, groups"
            "%s", ", read-me" if readme_src.exists() else "",
        )

    # Copy any per-export templates (e.g. an `01_Read_Me_First.md` intro)
    # into the bundle folder so a recipient who only receives the
    # export — not the repo — gets the orientation file alongside the
    # generated artefacts. Filenames are preserved verbatim (the leading
    # `01_` is a deliberate sort-first trick most file viewers honour).
    # Done last so any template-only-mode caller (legacy explicit-paths)
    # still gets templates if they pass a folder path.
    if out_path is None:
        copied = _copy_export_templates(p.parent)
        for fname in copied:
            log.info("Copied template %s to %s", fname, p.parent / fname)

    # Record AFTER all rendering: every artefact in the bundle (.md,
    # .docx, leads, xlsx) calls the Tier 1 diff comparator, which reads
    # `SELECT MAX(generated_at) FROM brief_runs`. Inserting the brief_runs
    # row before all renders finish would cause the later renders (notably
    # .docx) to see the just-inserted row as their own predecessor and
    # compare against themselves. Recording last keeps every artefact
    # in this bundle pointing at the same prior cycle.
    if record:
        _record_brief_run(
            out_path=str(p),
            top_n=top_n,
            data_period=latest_eurostat_period(),
            trigger=trigger,
        )
    else:
        log.info(
            "Skipping brief_runs insert (record=False) — this export is "
            "unsequenced and will not appear in the cycle history."
        )

    # Provenance bundling is opt-in (--with-provenance on the CLI).
    # When on, bundle only the editorially-fresh subset — Tier 1
    # changes, top-5 movers, and the leads.md picks — typically
    # ~40-60 files per export rather than ~2,000. The long tail of
    # state-of-play findings stays on-demand via
    # `python scrape.py --finding-provenance N`.
    if with_provenance:
        _emit_provenance_bundle(p, lp)

    return str(p), str(lp)


_FINDING_TOKEN_RE = re.compile(r"\bfinding/(\d+)\b")


def _editorially_fresh_finding_ids(
    brief_text: str, leads_text: str,
) -> set[int]:
    """Extract finding IDs from the editorially-fresh sections of the
    brief and leads — Tier 1, Top-N movers, and the Top-N leads block —
    rather than every finding cited anywhere. Most cycles, the long
    tail of Tier 2 / Tier 3 findings repeats from the previous export;
    bundling those every time is mostly redundant weight.

    Section boundaries are pinned to the headings the section modules
    emit (see briefing_pack/sections/{diff,front_page,llm_narratives}.py).
    A section that doesn't appear (e.g. method-bump-suppressed Tier 1)
    contributes nothing — fine, no spurious bundling."""
    ids: set[int] = set()
    # Front page in brief: "## If you read only this page" → next "## " or "---"
    m = re.search(
        r"^## If you read only this page\b(.*?)(?=^## |^---\s*$)",
        brief_text, re.DOTALL | re.MULTILINE,
    )
    if m:
        ids.update(int(x) for x in _FINDING_TOKEN_RE.findall(m.group(1)))
    # Tier 1 in brief: "## Tier 1 —" → "## Tier 2 —" or end of doc
    m = re.search(
        r"^## Tier 1 —.*?(?=^## Tier 2 —|\Z)",
        brief_text, re.DOTALL | re.MULTILINE,
    )
    if m:
        ids.update(int(x) for x in _FINDING_TOKEN_RE.findall(m.group(0)))
    # Top-N leads in leads.md: "## Top N leads to investigate" → next "## "
    m = re.search(
        r"^## Top \d+ leads to investigate\b(.*?)(?=^## )",
        leads_text, re.DOTALL | re.MULTILINE,
    )
    if m:
        ids.update(int(x) for x in _FINDING_TOKEN_RE.findall(m.group(1)))
    return ids


def _emit_provenance_bundle(brief_path: Path, leads_path: Path) -> None:
    """Generate provenance for the editorially-fresh subset of findings
    cited in the brief, and copy each one into `<export>/provenance/`.
    Idempotent at the generator layer (skips finding-N.md files that
    already exist at the canonical `provenance/` path)."""
    import provenance  # lazy: avoids a circular import at module load

    brief_text = brief_path.read_text() if brief_path.exists() else ""
    leads_text = leads_path.read_text() if leads_path.exists() else ""
    finding_ids = _editorially_fresh_finding_ids(brief_text, leads_text)

    if not finding_ids:
        log.info(
            "Provenance: no finding/N tokens in the editorially-fresh "
            "sections (Tier 1 / Top movers / Top leads); nothing to bundle"
        )
        return

    bundle_dir = brief_path.parent / "provenance"
    written = 0
    skipped = 0
    for fid in sorted(finding_ids):
        try:
            src = provenance.generate_for_finding(fid, supported_only=True)
            if src is None:
                skipped += 1
                continue
            bundle_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, bundle_dir / src.name)
            written += 1
        except Exception:
            log.exception("Provenance: failed to bundle finding/%d; skipping", fid)
    log.info(
        "Provenance: bundled %d editorially-fresh finding files into %s "
        "(skipped %d with no detailed renderer yet — request on-demand "
        "via `python scrape.py --finding-provenance N`)",
        written, bundle_dir, skipped,
    )
