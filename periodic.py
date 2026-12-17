"""Periodic-run orchestration — the deployment-agnostic pipeline that
wraps ingest → analyse → render into a single idempotent CLI invocation.

Design philosophy (see dev_notes/2026-05-11-periodic-runs-design.md for
the full discussion):

- This module knows nothing about *where* it runs (Claude Code routine,
  GHA cron, manual invocation, hosted cron) or *how* the output is
  delivered (manual email, Slack, S3, etc.). It writes a findings-export
  bundle to a folder; the surrounding scheduler/delivery layer is the
  caller's problem.
- Idempotency is the load-bearing property. If the latest Eurostat data
  in the DB is no fresher than what the most recent periodic-run cycle
  already published, the function exits cleanly without re-running. The
  caller can detect this via the return value.
- On-demand renders (trigger='manual') and cycle renders
  (trigger='periodic_run') are tracked separately. Only the latter advance
  the subscriber-facing sequence. A new user pulling an on-demand bundle
  does NOT alter the cycle for everyone else.

This module is the only place that orchestrates the multi-step pipeline.
Each individual analyser remains independently invocable via scrape.py
(--analyse <kind>) for ad-hoc work.
"""
from __future__ import annotations

import dataclasses
import logging
import time
from datetime import date
from typing import Any

import anomalies
import briefing_pack
import comparative_facts
import fx
import llm_framing
import portal_publish  # cheap — its GCS deps are lazy-imported inside functions

from briefing_pack._helpers import (
    _bundle_root,
    _new_data_phrase_since_last_brief,
)

log = logging.getLogger(__name__)


@dataclasses.dataclass
class PeriodicRunResult:
    """Return value of run_periodic(). Contains everything a scheduler
    layer needs to decide what to do next: whether anything ran, what
    period it covers, where the output landed."""

    action_taken: bool
    """True if a new findings export was generated; False if the call
    was a no-op because nothing fresher was available."""

    reason: str
    """Human-readable explanation of action_taken — printable to stdout
    so a routine wrapper can log it. Examples: 'data_period 2026-02 '
    'already published in periodic-run cycle 47'; 'new export written'."""

    data_period: date | None
    """The Eurostat period this run reflects (latest period in the DB at
    the time of the run). None if no Eurostat data is ingested yet."""

    findings_path: str | None
    """Absolute path to the new findings.md if action_taken, else None."""

    leads_path: str | None
    """Absolute path to the new leads.md if action_taken, else None."""

    analyser_counts: dict[str, Any] = dataclasses.field(default_factory=dict)
    """Per-analyser-step result dicts, keyed by step name. Useful for
    surfacing in routine logs without re-reading the export bundle."""

    bundle_dir: str | None = None
    """Top-level export-folder path when action_taken (the dir to hand to
    `--upload-to-drive`), else None."""

    new_data: str | None = None
    """One-line phrase naming the source releases (GACC / Eurostat / HMRC)
    first seen since the previous cycle, e.g. 'GACC March 2026
    (preliminary); Eurostat March 2026'. Empty string when nothing new has
    arrived (a forced rerun). None when not computed."""

    portal_dir: str | None = None
    """Path to the 04_Portal/ snapshot folder (report.json + index.html) when
    written, else None. Additive and best-effort: a portal failure leaves this
    None but the findings/docx bundle still ships."""

    next_releases: list[tuple[str, date]] = dataclasses.field(default_factory=list)
    """Forecast of the next upcoming source releases — (source, scheduled-date)
    pairs sorted soonest-first — rendered as the 'Next changes expected:' line
    in summary(). Empty when no source has both a calendar and prior data."""

    warnings: list[str] = dataclasses.field(default_factory=list)
    """Stale-input warnings a human must see before publishing — rendered as
    'WARNING:' lines in summary() so the Routine relays them. Today: the
    share denominator (eurostat_world_aggregates) lagging the Eurostat data
    period. Empty when every input is current."""

    def summary(self) -> str:
        """Human-readable per-run report for the scheduled Routine to
        surface. When a briefing was generated it includes which sources
        brought new data and the exact manual command to publish it to
        Drive — we deliberately do NOT auto-upload (the shared folder is
        journalist-facing and the format is still under review). The closing
        'Next changes expected:' line forecasts the next upcoming source
        releases and is appended on both the action and no-op paths (it is most
        useful precisely when nothing landed this cycle)."""
        if not self.action_taken:
            lines = [f"Periodic run: no new briefing this cycle — {self.reason}"]
        else:
            lines = [
                f"Periodic run: new briefing generated for data period "
                f"{self.data_period}."
            ]
            if self.new_data:
                lines.append(f"  New source data since the last cycle: {self.new_data}.")
            elif self.new_data == "":
                lines.append(
                    "  No new source releases since the last cycle "
                    "(forced rerun against the same data)."
                )
            if self.bundle_dir:
                lines.append(f"  Bundle written to: {self.bundle_dir}")
                if self.portal_dir:
                    lines.append(f"  Portal snapshot: {self.portal_dir}")
                lines.append("  To publish it to Google Drive, run:")
                lines.append(
                    f"    python scrape.py --upload-to-drive {self.bundle_dir}"
                )
            for w in self.warnings:
                lines.append(f"  WARNING: {w}")
        next_line = _format_next_releases(self.next_releases)
        if next_line:
            lines.append(next_line)
        return "\n".join(lines)


def share_denominator_warning(latest_data: date | None) -> str | None:
    """A one-line warning when `eurostat_world_aggregates` — the denominator
    for partner_share and the China all-goods share — does not reach the
    Eurostat data period, else None.

    The share analysers degrade silently on a stale denominator: they simply
    re-confirm their last complete window, so every China-share figure in the
    release sits a month (or four) behind the rest of the page with nothing
    in the logs. That happened twice in 2026. `scrape.py --periodic-run`
    refreshes the table first; this is the independent check that the refresh
    actually landed, and the only signal on paths that skip it."""
    if latest_data is None:
        return None
    import db
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT MAX(period) FROM eurostat_world_aggregates")
        row = cur.fetchone()
    latest_world = row[0] if row else None
    if latest_world is not None and latest_world >= latest_data:
        return None
    have = latest_world.strftime("%Y-%m") if latest_world else "no data"
    return (
        f"share denominator is STALE — eurostat_world_aggregates reaches {have} "
        f"but Eurostat data is at {latest_data:%Y-%m}; China-share figures "
        f"(partner_share, the all-goods share donut) are behind the rest of "
        f"this release. Before publishing, run: python scrape.py "
        f"--eurostat-world-aggregates-period {latest_data:%Y-%m}, then "
        f"--analyse partner-share (--flow 1 and --flow 2) and "
        f"--analyse china-all-goods-share."
    )


# Display names for the "Next changes expected:" forecast line — the source
# keys (eurostat/hmrc/gacc) rendered as the journalist sees them.
_SOURCE_DISPLAY = {"eurostat": "Eurostat", "hmrc": "HMRC", "gacc": "GACC"}


def _format_next_releases(forecast: list[tuple[str, date]]) -> str | None:
    """Render the forecast as the 'Next changes expected:' line, or None when
    the forecast is empty. e.g.
    'Next changes expected: GACC (due July 8); HMRC (due July 16)'."""
    if not forecast:
        return None
    parts = [
        f"{_SOURCE_DISPLAY.get(src, src)} (due {due:%B} {due.day})"
        for src, due in forecast
    ]
    return "Next changes expected: " + "; ".join(parts)


def _next_releases_forecast(limit: int | None = 2) -> list[tuple[str, date]]:
    """Forecast the next `limit` upcoming source releases for the run summary.

    Reads MAX(period) per source from the releases table and hands it to the
    pure `release_calendar.next_release_forecast`. Best-effort: any DB hiccup
    yields an empty forecast (the summary simply omits the line) rather than
    sinking the run."""
    import release_calendar
    try:
        import db
        with db.transaction() as conn, conn.cursor() as cur:
            cur.execute("SELECT source, MAX(period) FROM releases WHERE "
                        + db.month_arrival_predicate() + " GROUP BY source")
            latest_by_source = {src: mx for src, mx in cur.fetchall()}
    except Exception:
        log.exception("periodic-run: failed to compute next-release forecast")
        return []
    return release_calendar.next_release_forecast(latest_by_source, limit=limit)


def write_portal_snapshot(
    bundle_dir: str, data_period, *, generate_takes: bool,
    generate_gacc_takes: bool = False,
    write_workbook: bool = False,
    reuse_takes: bool = False, portal_bucket: str | None = None,
    prior_report: dict | None = None, publishing: bool = False,
) -> str | None:
    """Write the portal snapshot into `<bundle_dir>/04_Portal/`: report.json
    (the canonical published snapshot the web portal serves) + index.html (a
    rendered preview). Best-effort — returns the dir on success, None on any
    failure, so a portal problem never disturbs the findings/docx bundle.
    Eurostat-triggered cycle → the eurostat variant. `generate_takes` runs the
    per-finding LLM takes (needs a backend); default off.

    Read-only: it builds from existing findings and writes two files — it
    records NO brief_runs row. That's load-bearing for the standalone
    `--portal-snapshot` caller, which must refresh the portal on demand
    without advancing the subscriber cycle or moving the 'since last brief'
    baseline.

    `write_workbook=True` also builds `<bundle_dir>/04_Data.xlsx` (the workbook
    the Tables-tab "Download Excel" button links to) so a standalone snapshot
    publish actually has it; periodic-run leaves it False because export()
    already wrote that file beside the bundle.

    `reuse_takes=True` (opt-in, and only when NOT generating fresh takes) carries
    the PREVIOUS LLM takes forward instead of leaving them empty — for amending
    an existing release without re-paying the API. It reads the live snapshot
    (`prior_report` if injected, else `portal_bucket`'s latest/report.json) and
    grafts takes whose data_period + finding id still match (see
    `portal_takes_reuse`).

    `publishing=True` says this snapshot is about to go live (not a
    `--portal-no-publish` preview). It makes the prior-snapshot read STRICT: a
    genuine read error (GCS/auth/parse — not "no prior yet") raises
    `portal_publish.PriorSnapshotUnreadable` instead of falling back to empty
    takes, so we refuse to publish a takes-less portal while reporting success.
    With `publishing=False` (preview, or the periodic-run path) reuse stays
    best-effort: any failure leaves empty takes and never sinks the snapshot.
    The graft itself is always best-effort either way.

    `generate_gacc_takes=True` additionally generates the GACC page's LLM
    slots (synthesis + questions — the gacc-update cycle's new-period path).
    When NOT generating them, the GACC slots are carried forward from the
    prior snapshot whenever one is readable — independent of `reuse_takes`,
    because the two tracks advance a month apart: a mid-month main rebuild
    must not wipe the GACC page's takes just because the MAIN takes are
    being regenerated (the graft is gated on the GACC page's own
    data_period; see portal_takes_reuse.graft_gacc_slots)."""
    try:
        from pathlib import Path
        import report_model
        from report_builder import build_report
        from report_render_html import render_html
        report = build_report(
            source_trigger="eurostat", data_period=data_period,
            generate_takes=generate_takes,
            generate_gacc_takes=generate_gacc_takes,
        )
        # Sticky takes: carry prior LLM content onto LLM-less slots. The main
        # takes graft is opt-in (reuse_takes, and only when not freshly
        # generated); the GACC-slot graft runs whenever a prior is readable
        # and the slots weren't freshly generated (its own period gate makes
        # a stale carry impossible).
        want_main_graft = reuse_takes and not generate_takes
        want_gacc_graft = not generate_gacc_takes
        prior = prior_report
        if prior is None and (want_main_graft or want_gacc_graft):
            # Read the prior snapshot STRICTLY only for the publishing
            # reuse-takes path: a genuine read error must not be read as "no
            # prior" and silently empty the MAIN takes on a publish.
            # PriorSnapshotUnreadable propagates (caught below + re-raised
            # past the best-effort wrapper) so the publish is refused, not
            # faked. The gacc-graft-only read stays best-effort.
            prior = portal_publish.read_latest_report(
                portal_bucket, required=(publishing and want_main_graft))
        if want_main_graft:
            import portal_takes_reuse
            if prior is None:
                log.warning(
                    "portal snapshot: --portal-reuse-takes set but no prior "
                    "snapshot available (need --portal-bucket / PORTAL_BUCKET "
                    "with a readable latest/report.json); takes will be empty"
                )
            else:
                # The graft itself stays best-effort — a shape mismatch in the
                # prior blob shouldn't sink the snapshot.
                try:
                    n = portal_takes_reuse.graft_prior_takes(report, prior)
                    log.info("portal snapshot: grafted %d prior take(s) "
                             "(reuse — no LLM spend)", n)
                except Exception:
                    log.exception("portal snapshot: take graft failed; "
                                  "continuing with empty takes")
        if want_gacc_graft and prior is not None:
            import portal_takes_reuse
            try:
                n = portal_takes_reuse.graft_gacc_slots(report, prior)
                if n:
                    log.info("portal snapshot: grafted %d gacc-page slot(s) "
                             "(reuse — no LLM spend)", n)
            except Exception:
                log.exception("portal snapshot: gacc-slot graft failed; "
                              "continuing with empty gacc slots")
        pdir = Path(bundle_dir) / "04_Portal"
        pdir.mkdir(parents=True, exist_ok=True)
        (pdir / "report.json").write_text(report_model.to_json(report))
        (pdir / "index.html").write_text(render_html(report))
        if write_workbook:
            # The Tables tab's "Download Excel workbook" button links to
            # /data.xlsx, which publish_snapshot serves from
            # `<bundle_dir>/04_Data.xlsx`. A standalone --portal-snapshot has no
            # briefing-pack run to produce that workbook, so build it here —
            # otherwise the download 404s. Isolated + best-effort: a workbook
            # failure logs but never sinks the publish (report.json + index.html
            # are already written; the button would just 404 as before).
            try:
                import sheets_export
                xlsx_path = Path(bundle_dir) / "04_Data.xlsx"
                sheets_export.XlsxWriter().write(
                    sheets_export.assemble_sheets(), str(xlsx_path),
                    cover=sheets_export.build_cover_meta(
                        generated_at=report.meta.generated_at,
                        snapshot_id=report.meta.snapshot_id),
                )
                log.info("portal snapshot: wrote workbook to %s", xlsx_path)
                # The companion Findings briefing (2026-07-15, Luke's call:
                # findings only, no leads on the portal) — rendered at the
                # same build moment as the workbook so "the same findings"
                # stays literally true. Deterministic (no LLM calls at
                # render time); same best-effort posture as the workbook.
                # Anchor Tier 1 on data_period, as build_report does for
                # what_changed (#158): bundle_dir may be an existing
                # periodic-run bundle whose own brief_runs row is already
                # the most recent, and a default baseline would overwrite
                # its correct diff with "nothing material" (2026-09-15).
                try:
                    from briefing_pack.render import render as render_findings
                    md_path = Path(bundle_dir) / "02_Findings.md"
                    md_path.write_text(
                        render_findings(
                            diff_baseline_before_period=data_period),
                        encoding="utf-8")
                    log.info("portal snapshot: wrote findings briefing to %s",
                             md_path)
                except Exception:
                    log.exception(
                        "portal snapshot: findings render failed; the portal "
                        "/findings.md download will 404 until the next "
                        "successful build")
            except Exception:
                log.exception(
                    "portal snapshot: workbook build failed; portal published "
                    "without the Tables-tab download"
                )
        log.info("periodic-run: wrote portal snapshot to %s", pdir)
        return str(pdir)
    except portal_publish.PriorSnapshotUnreadable:
        # Deliberate fail-loud: a publish asked to carry prior takes forward but
        # the prior snapshot couldn't be read. Refuse rather than ship empty
        # takes while reporting success. The caller surfaces it actionably.
        raise
    except Exception:
        log.exception(
            "periodic-run: portal snapshot failed; continuing "
            "(findings bundle shipped)"
        )
        return None


def _run_analyser_logged(
    key: str, subkind: str, fn, *,
    scope: str | None = None, flow_label: int | str | None = None,
    **kwargs,
) -> dict[str, Any]:
    """Invoke an analyser, time it, and persist a findings_emit_log row.
    `flow_label` is the value to record in findings_emit_log.flow (the
    analyser's own flow kwarg is in **kwargs, which may be int or str).
    Best-effort: log failures don't escalate. Shared by both orchestrators
    (main periodic cycle and the GACC-track update)."""
    log.info("periodic-run: running %s", key)
    t_start = time.monotonic()
    result = fn(**kwargs)
    duration_ms = int((time.monotonic() - t_start) * 1000)
    try:
        import findings_emit_log
        # Coerce flow_label: schema column is INT, but the gacc-aggregate
        # analysers take flow='export'/'import'. Map those to 2/1 for
        # storage so the column stays numeric-comparable.
        flow_int: int | None
        if flow_label is None:
            flow_int = None
        elif isinstance(flow_label, int):
            flow_int = flow_label
        else:
            flow_int = 2 if flow_label == "export" else 1
        findings_emit_log.log_run(
            scrape_run_id=None,
            analyser_method=subkind,
            subkind=subkind,
            comparison_scope=scope,
            flow=flow_int,
            counts=dict(result) if isinstance(result, dict) else {"raw": str(result)},
            duration_ms=duration_ms,
        )
    except Exception:
        log.exception("Failed to write findings_emit_log row for %s", key)
    return result


def run_periodic(
    *,
    force: bool = False,
    out_dir: str | None = None,
    top_n: int = briefing_pack.DEFAULT_TOP_N,
    llm_model: str | None = None,
    skip_llm: bool = False,
    docx: bool = False,  # docx→Drive is legacy (see Step 3 comment); .md + .xlsx + portal snapshot are the live surfaces
    generate_takes: bool = False,
) -> PeriodicRunResult:
    """Run the full periodic cycle end-to-end.

    Sequence:
      1. Idempotency check — return no-op if the latest Eurostat period
         is no newer than what the previous periodic-run cycle published.
         `force=True` skips this and always runs.
      2. Re-run every active analyser kind across all scope/flow combos.
         Each analyser is independently idempotent at the per-finding
         level: rows that haven't changed are confirmed, rows that have
         shifted produce supersede chains. No double-publishes.
      3. Re-run llm-framing for any HS group whose underlying YoY findings
         have shifted (or for all groups on first pass). `skip_llm=True`
         omits this step; useful for fast iterations or when Ollama is
         unavailable.
      4. Generate the bundled findings export (findings.md + leads.md +
         data.xlsx) with trigger='periodic_run' so the row in brief_runs
         is recognised as part of the global subscriber cycle.
      5. Write the portal snapshot (04_Portal/report.json + index.html) into
         the same bundle — additive and best-effort. `generate_takes=True`
         also runs the per-finding LLM takes (needs an LLM backend); off by
         default.

    The function is deliberately non-fetching: it works against whatever
    Eurostat/HMRC/GACC data is already in the DB. Trigger the fetch
    upstream (e.g. via `python scrape.py --eurostat-period YYYY-MM` in
    the same routine, before this call) — keeping fetch and pipeline as
    separate concerns means a network failure during fetch doesn't leave
    the analyser pipeline in an in-flight state.

    A crash anywhere mid-cycle still writes a periodic_run_log row
    (action_taken=False, the exception in `error`) before propagating,
    so `--periodic-history` and the Chat notifier can distinguish
    "the cycle broke" from "the cycle never ran".
    """
    started_monotonic = time.monotonic()
    try:
        return _run_periodic_cycle(
            started_monotonic,
            force=force, out_dir=out_dir, top_n=top_n, llm_model=llm_model,
            skip_llm=skip_llm, docx=docx, generate_takes=generate_takes,
        )
    except Exception as exc:
        try:
            import periodic_run_log
            periodic_run_log.log_run(
                action_taken=False,
                reason=f"cycle crashed: {type(exc).__name__}",
                data_period=None,
                findings_path=None,
                analyser_counts=None,
                duration_ms=int((time.monotonic() - started_monotonic) * 1000),
                forced=force,
                skip_llm=skip_llm,
                error=str(exc) or type(exc).__name__,
            )
        except Exception:
            log.exception("Failed to write periodic_run_log row for crashed cycle")
        raise


def _run_periodic_cycle(
    started_monotonic: float,
    *,
    force: bool,
    out_dir: str | None,
    top_n: int,
    llm_model: str | None,
    skip_llm: bool,
    docx: bool,
    generate_takes: bool,
) -> PeriodicRunResult:
    """Body of run_periodic — see its docstring."""

    def _persist_log(result: "PeriodicRunResult", error: str | None = None) -> None:
        """Best-effort persistence to periodic_run_log. A failure here
        never escalates — the caller's PeriodicRunResult is the source
        of truth for the cycle's outcome."""
        try:
            import periodic_run_log
            periodic_run_log.log_run(
                action_taken=result.action_taken,
                reason=result.reason,
                data_period=result.data_period,
                findings_path=result.findings_path,
                analyser_counts=result.analyser_counts or None,
                duration_ms=int((time.monotonic() - started_monotonic) * 1000),
                forced=force,
                skip_llm=skip_llm,
                error=error,
            )
        except Exception:
            log.exception("Failed to write periodic_run_log row")

    # Forecast the next upcoming source releases once, up front — attached to
    # every PeriodicRunResult below so the 'Next changes expected:' line shows
    # on the action and no-op paths alike. limit=None → every calendar source
    # (so a co-due source is never silently dropped).
    next_releases = _next_releases_forecast(limit=None)

    latest_data = briefing_pack.latest_eurostat_period()
    latest_published = briefing_pack.latest_recorded_data_period(
        trigger="periodic_run"
    )

    log.info(
        "periodic-run: latest_eurostat=%s latest_published_periodic=%s force=%s",
        latest_data, latest_published, force,
    )

    if latest_data is None:
        result = PeriodicRunResult(
            action_taken=False,
            reason="no Eurostat data ingested yet; ingest a period first",
            data_period=None,
            findings_path=None,
            leads_path=None,
            next_releases=next_releases,
        )
        _persist_log(result)
        return result

    if not force and latest_published is not None and latest_published >= latest_data:
        result = PeriodicRunResult(
            action_taken=False,
            reason=(
                f"data_period {latest_data} already published by a previous "
                f"periodic-run cycle (latest_published={latest_published}); "
                f"pass --force to re-run anyway"
            ),
            data_period=latest_data,
            findings_path=None,
            leads_path=None,
            next_releases=next_releases,
        )
        _persist_log(result)
        return result

    # Top up FX before anything converts. The rates table has no other
    # refresh: it was filled by a one-off manual --fetch-fx in May 2026 and
    # went stale for four months, converting GACC and HMRC data at April's
    # rate and putting published EUR year-on-year figures ~4 points out.
    # Idempotent and best-effort — see fx.ensure_recent_rates.
    counts_fx = fx.ensure_recent_rates()

    # --- Step 2: run all analyser kinds across all scope/flow combos. ---
    counts: dict[str, Any] = {"fx_refresh": counts_fx}
    _run_analyser = _run_analyser_logged

    counts["mirror_trade"] = _run_analyser(
        "mirror_trade", "mirror_gap", anomalies.detect_mirror_trade_gaps,
    )
    counts["mirror_gap_trends"] = _run_analyser(
        "mirror_gap_trends", "mirror_gap_zscore", anomalies.detect_mirror_gap_trends,
    )

    for scope in ("eu_27", "uk", "eu_27_plus_uk"):
        for flow in (1, 2):
            key = f"hs_group_yoy_{scope}_flow{flow}"
            counts[key] = _run_analyser(
                key, "hs_group_yoy", anomalies.detect_hs_group_yoy,
                scope=scope, flow_label=flow,
                flow=flow, comparison_scope=scope,
            )
            traj_key = f"hs_group_trajectory_{scope}_flow{flow}"
            counts[traj_key] = _run_analyser(
                traj_key, "hs_group_trajectory",
                anomalies.detect_hs_group_trajectories,
                scope=scope, flow_label=flow,
                flow=flow, comparison_scope=scope,
            )

    # Biggest single-product (CN8) mover within the watched HS prefixes — the
    # finer-grained companion to the hs_group_yoy movers (roadmap "Biggest mover
    # KPI", Option A). Imports only (flow=1) in v1; reads eurostat_raw_rows, so
    # it's a no-op cost on cycles without fresh Eurostat detail.
    counts["cn8_biggest_mover"] = _run_analyser(
        "cn8_biggest_mover", "cn8_yoy_mover", anomalies.detect_cn8_biggest_mover,
        flow_label=1, flow=1,
    )

    for flow_str in ("export", "import"):
        key = f"gacc_aggregate_yoy_{flow_str}"
        counts[key] = _run_analyser(
            key, "gacc_aggregate_yoy", anomalies.detect_gacc_aggregate_yoy,
            flow_label=flow_str,
            flow=flow_str,
        )

    for flow_str in ("export", "import"):
        key = f"gacc_bilateral_aggregate_yoy_{flow_str}"
        counts[key] = _run_analyser(
            key, "gacc_bilateral_aggregate_yoy",
            anomalies.detect_gacc_bilateral_aggregate_yoy,
            flow_label=flow_str,
            flow=flow_str,
        )

    # GACC headline-commodity YoY (sections 5/6, China↔world, no partner
    # dimension) — the GACC-only page's commodity-highlights block. Native-
    # CNY YoY cross-checked against GACC's published pct; the June-drop
    # walk ingests sections 4+5+6 together, so this regenerates in the same
    # cycle. See dev_notes/2026-07-14-gacc-commodity-highlights.md.
    for flow_str in ("export", "import"):
        key = f"gacc_commodity_yoy_{flow_str}"
        counts[key] = _run_analyser(
            key, "gacc_commodity_yoy", anomalies.detect_gacc_commodity_yoy,
            flow_label=flow_str,
            flow=flow_str,
        )

    # EU–China trade balance (the all-goods bilateral deficit, framed per
    # day). No flow axis — the balance IS imports minus exports — so it
    # runs once and emits both partner scopes (CN+HK+MO and CN-only)
    # internally. Eurostat-only today; cheap (reads the 000TOTAL aggregate
    # rows, not the CN8 detail).
    counts["trade_balance"] = _run_analyser(
        "trade_balance", "trade_balance",
        anomalies.detect_eu_china_trade_balance,
    )

    # Partner-share runs ONLY if the eurostat_world_aggregates table has
    # data for the latest 12 months — otherwise the analyser skips with
    # `skipped_no_world_data`. The periodic step is light when there's
    # no fresh denominator, heavy when there is.
    for flow_int_ in (1, 2):
        key = f"partner_share_flow{flow_int_}"
        counts[key] = _run_analyser(
            key, "partner_share", anomalies.detect_partner_share,
            flow_label=flow_int_,
            flow=flow_int_,
        )

    # China's share of EU all-goods trade — the dependency donut + trend.
    # All-goods generalisation of partner_share; same denominator dependency
    # (eurostat_world_aggregates 000TOTAL), so it sits alongside it and is a
    # light no-op when the denominator isn't fresh.
    counts["china_all_goods_share"] = _run_analyser(
        "china_all_goods_share", "china_all_goods_share",
        anomalies.detect_china_all_goods_share,
    )

    # Comparative facts: records, streaks, counts above a round number,
    # two-year change and the running total against the record year, for
    # every monthly line held (GACC by partner, Eurostat, HMRC), each in the
    # currency its source publishes. Runs last among the deterministic
    # analysers and reads observations only, so it depends on none of them.
    counts["comparative_facts"] = _run_analyser(
        "comparative_facts", comparative_facts.SUBKIND,
        comparative_facts.detect_comparative_facts,
    )

    if not skip_llm:
        log.info("periodic-run: running llm-framing")
        t_start_llm = time.monotonic()
        try:
            counts["llm_framing"] = llm_framing.detect_llm_framings(
                model=llm_model,
            )
        except Exception as exc:
            # LLM step failures shouldn't kill the cycle — the
            # deterministic findings document is what subscribers depend
            # on; leads.md is best-effort. Log and continue.
            log.warning(
                "periodic-run: llm-framing failed (%s); continuing without "
                "fresh leads", exc,
            )
            counts["llm_framing"] = {"error": str(exc)}
        try:
            import findings_emit_log
            llm_counts = counts["llm_framing"]
            findings_emit_log.log_run(
                scrape_run_id=None,
                analyser_method="llm_topline_v2_lead_scaffold",
                subkind="narrative_hs_group",
                counts=llm_counts if isinstance(llm_counts, dict) else {"raw": str(llm_counts)},
                duration_ms=int((time.monotonic() - t_start_llm) * 1000),
            )
        except Exception:
            log.exception("Failed to write findings_emit_log row for llm_framing")
    else:
        counts["llm_framing"] = {"skipped": True}

    # --- Step 3: write the findings-export bundle. ---
    # The live Lisa-facing surface is the web portal (snapshot written in
    # Step 5), NOT the .docx → Google Drive bundle, which is legacy: the
    # docx→Drive pipeline predates the portal and is unlikely to be used again
    # (Luke, 2026-06). So `docx` defaults to False — the cycle emits the .md
    # (deterministic findings/leads) and .xlsx (data) surfaces plus the portal
    # snapshot, and skips the per-cycle .docx render. Pass docx=True (or run
    # `--briefing-pack --docx` by hand) for a one-off .docx bundle if ever
    # needed; the rendering code is retained, just not run every cycle.
    # Which sources brought new data this cycle, for the run summary.
    # Compute BEFORE export() records this run's brief_runs row, so the
    # latest row is still the previous cycle. None (not "") on failure, so
    # the summary stays silent rather than falsely reporting a forced rerun.
    try:
        new_data_phrase = _new_data_phrase_since_last_brief()
    except Exception:
        log.exception("periodic-run: failed to compute new-data phrase")
        new_data_phrase = None

    log.info("periodic-run: writing findings export")
    findings_path, leads_path = briefing_pack.export(
        out_dir=out_dir,
        top_n=top_n,
        trigger="periodic_run",
        docx=docx,
    )

    # The top-level export folder is what `--upload-to-drive` takes.
    bundle_dir = str(_bundle_root(findings_path))

    # --- Step 5: portal snapshot into the same bundle (additive, best-effort). ---
    log.info("periodic-run: building portal snapshot (takes=%s)", generate_takes)
    portal_dir = write_portal_snapshot(
        bundle_dir, latest_data, generate_takes=generate_takes,
    )

    warnings: list[str] = []
    try:
        w = share_denominator_warning(latest_data)
    except Exception:  # a failed check must not sink a written export
        log.exception("periodic-run: share-denominator staleness check failed")
        w = None
    if w:
        log.warning("periodic-run: %s", w)
        warnings.append(w)
    try:
        w = europe_comparisons_warning(latest_data)
    except Exception:  # same: a failed check must not sink a written export
        log.exception("periodic-run: EU-27 comparisons check failed")
        w = None
    if w:
        log.warning("periodic-run: %s", w)
        warnings.append(w)

    result = PeriodicRunResult(
        action_taken=True,
        reason=f"new export written for data_period {latest_data}",
        data_period=latest_data,
        findings_path=findings_path,
        leads_path=leads_path,
        analyser_counts=counts,
        bundle_dir=bundle_dir,
        new_data=new_data_phrase,
        portal_dir=portal_dir,
        next_releases=next_releases,
        warnings=warnings,
    )
    _persist_log(result)
    return result


# ---------------------------------------------------------------------------
# Eurostat's current series: refresh the EU-27 headline lines
# ---------------------------------------------------------------------------
# The main cycle fires once per Eurostat month, the moment the monthly file
# is ingested. Eurostat's data service can carry that month a little later
# (on 16 December 2026 the file was ingested at 09:34 UK time and the data
# service's update stamp read 11:00 CET, 10:00 UK time), and it goes on
# revising earlier months after that. So the EU-27 headline lines, which
# rest on Eurostat's current series (eurostat_current.py), can need
# recomputing when nothing else on the page has moved. This is the quiet
# refresh for that case, modelled on the GACC track's second-release
# refresh: re-run one analyser family and rebuild the portal snapshot. It
# records no brief_runs row and does not advance the subscriber cycle.


@dataclasses.dataclass
class EuropeRefreshResult:
    """Return value of refresh_europe_comparisons()."""

    action_taken: bool
    """True when the EU-27 findings changed (a new version of at least one)."""

    reason: str
    data_period: date | None = None
    analyser_counts: dict[str, Any] = dataclasses.field(default_factory=dict)

    needs_snapshot: bool = False
    """True when findings changed for a month the main track has already
    published and no snapshot holding them has been built yet: the snapshot
    on the portal still shows the old lines."""

    bundle_dir: str | None = None
    portal_dir: str | None = None
    snapshot_attempted: bool = False

    snapshot_covered_by: str | None = None
    """The bundle of another step of the same run (the GACC track's) that was
    built after these findings changed and so already holds them."""

    def summary(self) -> str:
        if not self.action_taken:
            return f"Eurostat current series: no refresh — {self.reason}"
        lines = [f"Eurostat current series: EU-27 headline lines recomputed "
                 f"for {self.data_period} — {self.reason}"]
        if self.portal_dir:
            lines.append(f"  Portal snapshot: {self.portal_dir}")
            lines.append("  To publish it, run:")
            lines.append(f"    python scrape.py --upload-to-portal {self.bundle_dir}")
        elif self.snapshot_covered_by:
            lines.append("  The GACC update's snapshot from this run holds the "
                         f"recomputed lines: {self.snapshot_covered_by}")
        elif self.snapshot_attempted:
            lines.append("  Portal snapshot FAILED — see logs. Rebuild it with "
                         "`python scrape.py --portal-snapshot`.")
        elif self.needs_snapshot:
            lines.append("  No portal snapshot built yet. Build one with "
                         "`python scrape.py --portal-snapshot`.")
        return "\n".join(lines)


def _europe_facts_state(latest_data: date) -> tuple[Any, Any]:
    """(the latest version held of Eurostat's current series or None, when
    the live EU-27 comparative-facts findings for `latest_data` were last
    computed or None)."""
    import db
    import eurostat_current
    with db.transaction() as conn, conn.cursor() as cur:
        meta = eurostat_current.latest_vintage(cur)
        cur.execute(
            """
            SELECT max(last_confirmed_at)
              FROM findings
             WHERE superseded_at IS NULL
               AND subkind = %s
               AND detail->'series'->>'family' = 'eurostat'
               AND detail->'windows'->>'anchor_period' = %s
            """,
            (comparative_facts.SUBKIND, latest_data.isoformat()),
        )
        row = cur.fetchone()
    return meta, (row[0] if row else None)


def europe_comparisons_warning(latest_data: date | None) -> str | None:
    """A one-line warning when the Full briefing's EU-27 lines are giving the
    month's figures WITHOUT comparisons, else None.

    That is the safe state, not a fault in the page: a year-on-year rate
    needs both months on one footing, and the stored months have drifted
    from Eurostat's revised figures by several per cent
    (comparative_facts.EUROSTAT_DRIFT_MEASURED). But a human should know
    before publishing that the lines are thinner than usual, and why. The
    three causes: the tables are not there (migration not applied), no
    version of Eurostat's current series has been read (the fetch is
    failing), or the version held stops short of the month just ingested
    (usual on a release morning: the monthly file lands before the data
    service is updated)."""
    if latest_data is None:
        return None
    import db
    import eurostat_current
    with db.transaction() as conn, conn.cursor() as cur:
        if not eurostat_current.tables_present(cur):
            return (
                "EU-27 comparisons are HELD BACK — the tables for Eurostat's "
                f"current series are missing. Apply {eurostat_current.MIGRATION}, "
                "then run: python scrape.py --eurostat-current-totals"
            )
        meta = eurostat_current.latest_vintage(cur)
    if meta is None:
        return (
            "EU-27 comparisons are HELD BACK — Eurostat's current series has "
            "not been read. The Full briefing gives the month's EU-27 figures "
            "without rates, records or running totals. Run: python scrape.py "
            "--eurostat-current-totals"
        )
    if meta.last_period < latest_data:
        return (
            f"EU-27 comparisons for {latest_data:%Y-%m} are HELD BACK — "
            f"Eurostat's current series, as read at "
            f"{meta.fetched_at.astimezone():%Y-%m-%d %H:%M %Z}, "
            f"reaches {meta.last_period:%Y-%m}. The Full briefing gives the "
            "month's EU-27 figures without rates, records or running totals "
            "until the series includes the month; each --periodic-run asks "
            "again and rebuilds the snapshot when it does."
        )
    return None


def refresh_europe_comparisons(
    *, force: bool = False, out_dir: str | None = None, rebuild: bool = True,
) -> EuropeRefreshResult:
    """Recompute the EU-27 comparative facts when a version of Eurostat's
    current series has been read since they were last computed, and rebuild
    the portal snapshot if any of them changed.

    Idempotent: the test is the latest version's fetch time against the live
    findings' last confirmation, so a second call after a refresh is a no-op
    costing two queries. A re-read that changes no figure the findings rest
    on confirms them and rebuilds nothing. `force=True` recomputes and
    rebuilds regardless.

    The snapshot is rebuilt only when the main track has already published
    this Eurostat month; before that, the cycle about to run builds it.
    `rebuild=False` recomputes the findings and leaves the snapshot to the
    caller (result.needs_snapshot says whether one is owed): --periodic-run
    uses it so that a run which also rebuilds the snapshot on the GACC track
    builds one snapshot, not two. Finish with snapshot_europe_refresh()."""
    latest_data = briefing_pack.latest_eurostat_period()
    if latest_data is None:
        return EuropeRefreshResult(False, "no Eurostat data ingested yet")
    meta, last_computed = _europe_facts_state(latest_data)
    if meta is None:
        return EuropeRefreshResult(
            False, "no version of Eurostat's current series is held "
                   "(comparisons stay held back)", data_period=latest_data)
    if not force and last_computed is not None and last_computed >= meta.fetched_at:
        return EuropeRefreshResult(
            False, f"the EU-27 lines already rest on the latest version held "
                   f"(version {meta.id})", data_period=latest_data)

    counts = _run_analyser_logged(
        "comparative_facts_eurostat", comparative_facts.SUBKIND,
        comparative_facts.detect_comparative_facts,
        families=("eurostat",),
    )
    changed = int(counts.get("inserted_new", 0)) + int(counts.get("superseded", 0))
    reaches = (f"version {meta.id} of Eurostat's series, published "
               f"{meta.as_of_date():%Y-%m-%d}, reaches {meta.last_period:%Y-%m}")
    if not changed and not force:
        return EuropeRefreshResult(
            False, f"{reaches}; no figure the EU-27 lines rest on changed",
            data_period=latest_data, analyser_counts=counts)

    published = briefing_pack.latest_recorded_data_period(trigger="periodic_run")
    if published is None or published < latest_data:
        return EuropeRefreshResult(
            True, f"{reaches}; {changed} finding(s) updated. No snapshot "
                  f"rebuilt: this month's first export is still to come",
            data_period=latest_data, analyser_counts=counts)

    held_back = "" if meta.last_period >= latest_data else (
        f" Comparisons for {latest_data:%Y-%m} stay held back until the "
        "series includes it.")
    result = EuropeRefreshResult(
        True, f"{reaches}; {changed} finding(s) updated.{held_back}",
        data_period=latest_data, analyser_counts=counts, needs_snapshot=True)
    return snapshot_europe_refresh(result, out_dir=out_dir) if rebuild else result


def snapshot_europe_refresh(
    result: EuropeRefreshResult, *, out_dir: str | None = None,
) -> EuropeRefreshResult:
    """Build the portal snapshot a refresh owes (result.needs_snapshot) and
    return the result with its paths filled in. A no-op for a result that
    owes none. Best-effort, as every snapshot step is: a failure is reported
    in the summary and the findings stay updated."""
    if not result.needs_snapshot or result.data_period is None:
        return result
    import os
    from datetime import datetime as _dt
    from pathlib import Path as _Path
    bundle_dir = str(
        _Path(out_dir or "exports") / f"{_dt.now():%Y-%m-%d-%H%M}-eurostat-current"
    )
    bucket = os.environ.get("PORTAL_BUCKET")
    # No LLM spend: the takes on both tabs are carried forward (the data
    # they describe has not moved).
    portal_dir = write_portal_snapshot(
        bundle_dir, result.data_period,
        generate_takes=False, generate_gacc_takes=False,
        write_workbook=True, reuse_takes=bool(bucket), portal_bucket=bucket,
        publishing=False,
    )
    return dataclasses.replace(
        result, needs_snapshot=portal_dir is None,
        bundle_dir=bundle_dir if portal_dir else None, portal_dir=portal_dir,
        snapshot_attempted=True)


# ---------------------------------------------------------------------------
# GACC-track update cycle
# ---------------------------------------------------------------------------
# The second release track (dev_notes/2026-07-05-gacc-update-page-design.md):
# GACC publishes ~8-10 days after the reference month — one month AHEAD of
# the Eurostat/HMRC pair that lands days later — so the GACC-only update page
# runs on its own cycle, superseding within-track only. This orchestrator is
# the GACC analogue of run_periodic(): idempotent on the GACC reference
# month, with a quiet-refresh path for the dual-currency second release.


@dataclasses.dataclass
class GaccUpdateResult:
    """Return value of run_gacc_update() — the GACC-track analogue of
    PeriodicRunResult, slimmer because the track has no findings bundle."""

    action_taken: bool
    """True if the GACC track processed a new period (or refreshed an
    already-published one); False on a clean no-op."""

    reason: str
    """Human-readable explanation, printable by the routine wrapper."""

    data_period: date | None
    """The GACC reference month this run reflects (latest GACC period in
    the DB). None if no GACC data is ingested. NB: one month ahead of the
    main track's Eurostat-freshness data_period by construction."""

    refresh: bool = False
    """True when this run was the quiet-refresh path: the period was
    already published but a further GACC release for it arrived (the
    dual-currency second release) — analysers re-ran and the page was
    rebuilt, but journalist-facing notification should stay silent."""

    analyser_counts: dict[str, Any] = dataclasses.field(default_factory=dict)
    """Per-analyser-step result dicts, keyed by step name."""

    bundle_dir: str | None = None
    """The snapshot bundle folder (hand to `--upload-to-portal`), else None."""

    portal_dir: str | None = None
    """Path to the rebuilt 04_Portal/ snapshot (report.json + index.html —
    the whole portal incl. the refreshed GACC-only tab), or None when the
    snapshot step failed (the run still records; publish from a later
    rebuild)."""

    def summary(self) -> str:
        """Per-run report for the scheduling layer, mirroring
        PeriodicRunResult.summary()'s shape (incl. the manual publish
        command — we deliberately do NOT auto-publish; going live stays a
        human action)."""
        if not self.action_taken:
            return f"GACC update: no action this cycle — {self.reason}"
        if self.refresh:
            lines = [
                f"GACC update: refreshed period {self.data_period} "
                "(further GACC release for an already-published month; "
                "no new-period event)."
            ]
        else:
            lines = [
                f"GACC update: new GACC period {self.data_period} processed "
                "— portal snapshot rebuilt with the GACC-only tab at "
                f"{self.data_period:%b %Y}."
            ]
        if self.portal_dir:
            lines.append(f"  Portal snapshot: {self.portal_dir}")
            lines.append("  To publish it, run:")
            lines.append(
                f"    python scrape.py --upload-to-portal {self.bundle_dir}")
        elif self.action_taken:
            lines.append("  Portal snapshot FAILED — see logs; the run is "
                         "recorded and a later rebuild can publish.")
        return "\n".join(lines)


def run_gacc_update(
    *, force: bool = False, out_dir: str | None = None,
    skip_llm: bool = False,
) -> GaccUpdateResult:
    """Run the GACC-track update cycle end-to-end.

    Sequence:
      1. Idempotency check — no-op unless the latest GACC period in the DB
         is newer than what the gacc_update track last recorded
         (`latest_recorded_data_period(trigger='gacc_update')`). Fires on a
         new *period*, not a new *release*: GACC publishes each month twice
         (CNY then USD), and the page must not fire twice a month.
      2. Quiet-refresh detection — same period but a GACC release row
         arrived after the last gacc_update run (the dual-currency second
         release): re-run the GACC analysers and rebuild the snapshot, so
         the page picks up any superseded values, without a new-period
         event.
      3. Re-run the GACC analyser families (aggregate + bilateral +
         commodity, both flows). Idempotent at the per-finding level, same
         as the main cycle.
      4. Rebuild the portal snapshot (the ONE report — the Full-briefing
         tab's deterministic content is unchanged by construction since no
         Eurostat/HMRC data moved; its LLM takes are carried forward via
         the reuse-graft when a portal bucket is configured). On the
         NEW-PERIOD path (and --force) this also generates the GACC page's
         own LLM slots — synthesis + questions, ~2 paid calls a month —
         unless `skip_llm`; the quiet-refresh path re-grafts the existing
         slots instead (same GACC month, no fresh spend). Best-effort: a
         snapshot failure never sinks the run.
      5. Record the run in brief_runs (trigger='gacc_update',
         data_period=GACC reference month, output_path=the snapshot dir).

    Deliberately non-fetching, like run_periodic(): works against whatever
    GACC data the routine's probe step already ingested. Publishing to the
    live bucket stays a human action (`--upload-to-portal`), same as the
    main cycle.

    A crash anywhere still writes a periodic_run_log row (track='gacc',
    the exception in `error`) before propagating — the F4 contract, so
    `--periodic-history` can distinguish "the gacc cycle broke" from
    "it never ran".
    """
    started_monotonic = time.monotonic()
    try:
        return _run_gacc_update_cycle(
            started_monotonic, force=force, out_dir=out_dir,
            skip_llm=skip_llm)
    except Exception as exc:
        try:
            import periodic_run_log
            periodic_run_log.log_run(
                action_taken=False,
                reason=f"gacc-update cycle crashed: {type(exc).__name__}",
                data_period=None,
                findings_path=None,
                analyser_counts=None,
                duration_ms=int((time.monotonic() - started_monotonic) * 1000),
                forced=force,
                skip_llm=False,
                error=str(exc) or type(exc).__name__,
                track="gacc",
            )
        except Exception:
            log.exception(
                "Failed to write periodic_run_log row for crashed gacc-update cycle"
            )
        raise


def _run_gacc_update_cycle(
    started_monotonic: float, *, force: bool, out_dir: str | None = None,
    skip_llm: bool = False,
) -> GaccUpdateResult:
    """Body of run_gacc_update — see its docstring."""

    def _persist_log(result: GaccUpdateResult, error: str | None = None) -> None:
        """Best-effort persistence to periodic_run_log (track='gacc')."""
        try:
            import periodic_run_log
            periodic_run_log.log_run(
                action_taken=result.action_taken,
                reason=result.reason,
                data_period=result.data_period,
                findings_path=None,
                analyser_counts=result.analyser_counts or None,
                duration_ms=int((time.monotonic() - started_monotonic) * 1000),
                forced=force,
                skip_llm=False,
                error=error,
                track="gacc",
            )
        except Exception:
            log.exception("Failed to write periodic_run_log row (gacc track)")

    latest_gacc = briefing_pack.latest_gacc_period()
    published = briefing_pack.latest_recorded_data_period(
        trigger=briefing_pack.GACC_UPDATE_TRIGGER
    )

    log.info(
        "gacc-update: latest_gacc=%s latest_published_gacc=%s force=%s",
        latest_gacc, published, force,
    )

    if latest_gacc is None:
        result = GaccUpdateResult(
            action_taken=False,
            reason="no GACC data ingested yet; ingest a release first",
            data_period=None,
        )
        _persist_log(result)
        return result

    new_period = published is None or latest_gacc > published
    refresh = False
    if not new_period and not force:
        # Same period — but did a further GACC release for it arrive since
        # the last gacc_update run? (CNY lands first, USD days later; the
        # analysers' supersede chains may shift when the second release's
        # rows land, so the page should quietly rebuild.)
        last_run_at = briefing_pack.latest_gacc_update_run_at()
        last_release_at = briefing_pack.latest_gacc_release_seen_at()
        if (
            last_run_at is not None
            and last_release_at is not None
            and last_release_at > last_run_at
        ):
            refresh = True
        else:
            result = GaccUpdateResult(
                action_taken=False,
                reason=(
                    f"GACC period {latest_gacc} already published on the "
                    f"gacc_update track and no further GACC release has "
                    f"arrived since; pass --force to re-run anyway"
                ),
                data_period=latest_gacc,
            )
            _persist_log(result)
            return result

    # Top up FX before anything converts. The rates table has no other
    # refresh: it was filled by a one-off manual --fetch-fx in May 2026 and
    # went stale for four months, converting GACC and HMRC data at April's
    # rate and putting published EUR year-on-year figures ~4 points out.
    # Idempotent and best-effort — see fx.ensure_recent_rates.
    counts_fx = fx.ensure_recent_rates()

    # --- Re-run the GACC analyser families (idempotent per-finding). ---
    counts: dict[str, Any] = {"fx_refresh": counts_fx}
    for flow_str in ("export", "import"):
        key = f"gacc_aggregate_yoy_{flow_str}"
        counts[key] = _run_analyser_logged(
            key, "gacc_aggregate_yoy", anomalies.detect_gacc_aggregate_yoy,
            flow_label=flow_str, flow=flow_str,
        )
        bkey = f"gacc_bilateral_aggregate_yoy_{flow_str}"
        counts[bkey] = _run_analyser_logged(
            bkey, "gacc_bilateral_aggregate_yoy",
            anomalies.detect_gacc_bilateral_aggregate_yoy,
            flow_label=flow_str, flow=flow_str,
        )
        ckey = f"gacc_commodity_yoy_{flow_str}"
        counts[ckey] = _run_analyser_logged(
            ckey, "gacc_commodity_yoy", anomalies.detect_gacc_commodity_yoy,
            flow_label=flow_str, flow=flow_str,
        )
    # Comparative facts for the GACC lines only (nothing else moved on this
    # track). The count key deliberately does NOT start with "gacc_": the
    # reporter email sums inserted_new over keys with that prefix to say how
    # many year-on-year findings a release produced, and these are a
    # different kind of finding.
    counts["comparative_facts"] = _run_analyser_logged(
        "comparative_facts", comparative_facts.SUBKIND,
        comparative_facts.detect_comparative_facts,
        families=("gacc",),
    )

    # --- Rebuild the portal snapshot (the whole one-blob report: the GACC
    # tab reflects the fresh period; the Full-briefing tab's deterministic
    # content is unchanged by construction — no Eurostat/HMRC data moved —
    # and its LLM takes are carried forward via the reuse-graft when a
    # bucket is configured. Best-effort: a snapshot failure never sinks
    # the run; the brief_runs row then records output_path=NULL.)
    import os
    from datetime import datetime as _dt
    from pathlib import Path as _Path
    bundle_dir = str(
        _Path(out_dir or "exports") / f"{_dt.now():%Y-%m-%d-%H%M}-gacc-update"
    )
    bucket = os.environ.get("PORTAL_BUCKET")
    # The page's own LLM slots (synthesis + questions) generate on the
    # NEW-PERIOD path only (~2 paid calls a month) — a quiet refresh keeps
    # the existing slots via the gacc graft (same GACC month, no fresh
    # spend), and skip_llm turns generation off entirely.
    # What the page will actually RENDER, read after the analysers have run
    # (a newly-ingested release only moves the anchor once its findings
    # exist). The published marker and the take-generation gate both key off
    # this, never off max(releases.period): on 2026-09-08 GACC published
    # section 4 in USD only, so August was ingested while the page still
    # rendered July. Recording the ingested month then marked August
    # published, which would have suppressed fresh takes on the real drop.
    renderable = briefing_pack.latest_gacc_renderable_period()
    # When no GACC month renders at all (no anchor findings yet — a fresh
    # deployment, not a partial release), fall back to the ingested month so
    # the track keeps its documented fire-once-per-period contract instead of
    # re-firing forever. That state has no published page for the marker to
    # describe. The defect this guards against is the other case: a page that
    # DID render, just for an older month than the one ingested.
    recorded_period = renderable if renderable is not None else latest_gacc
    page_advances = published is None or recorded_period > published
    if renderable is not None and latest_gacc > renderable:
        log.warning(
            "gacc-update: ingested %s but the page renders %s — the "
            "by-country anchor has not advanced (GACC section 4 CNY is the "
            "usual missing piece; the USD release alone does not move it). "
            "Recording the rendered month, so the next cycle still treats "
            "the newer month as new.",
            latest_gacc, renderable,
        )

    portal_dir = write_portal_snapshot(
        bundle_dir,
        briefing_pack.latest_eurostat_period(),
        generate_takes=False,
        generate_gacc_takes=(page_advances or force) and not skip_llm,
        write_workbook=True,  # publish-ready: /data.xlsx must resolve
        reuse_takes=bool(bucket),
        portal_bucket=bucket,
        publishing=False,  # publishing stays a human action (--upload-to-portal)
    )

    if refresh:
        notes = (
            "refresh: further GACC release for an already-published period "
            "(dual-currency second release)"
        )
        reason = f"refreshed already-published GACC period {latest_gacc}"
    elif not new_period:  # force-rerun of an already-published period
        notes = "forced rerun"
        reason = f"forced re-run for GACC period {latest_gacc}"
    else:
        notes = None
        reason = f"new GACC period {latest_gacc} recorded"

    # Say plainly when the page lags the ingest, on both the run log row and
    # the returned reason. This is the signal that was missing on
    # 2026-09-08: the cycle reported "new GACC period 2026-08-01 recorded"
    # while publishing July, and nothing contradicted it.
    if renderable is not None and latest_gacc > renderable:
        lag = (
            f"page still renders {renderable} (ingested {latest_gacc}; "
            f"by-country anchor has not advanced)"
        )
        notes = f"{notes}; {lag}" if notes else lag
        reason = f"{reason} — but {lag}"

    briefing_pack.record_gacc_update_run(
        data_period=recorded_period, output_path=portal_dir, notes=notes,
    )

    result = GaccUpdateResult(
        action_taken=True,
        reason=reason,
        data_period=latest_gacc,
        refresh=refresh,
        analyser_counts=counts,
        bundle_dir=bundle_dir if portal_dir else None,
        portal_dir=portal_dir,
    )
    _persist_log(result)
    return result
