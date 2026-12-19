"""Keeping the EU-27 headline lines on Eurostat's current series.

Three layers, each against a live Postgres with the real months of 16
December 2026 (fixtures/eurostat_current_totals.PROVENANCE.md):

* `scrape.ensure_eurostat_current_totals` reads the series when a read is due;
* `periodic.refresh_europe_comparisons` recomputes the EU-27 findings when a
  version has been read since they were computed, and rebuilds the portal
  snapshot only if a finding changed;
* `scrape.py --periodic-run` strings the two together around the main cycle
  and the GACC track, and says in its report when comparisons are held back.

The portal snapshot itself is stubbed (it is a full report build, covered by
test_portal.py); the network is served from fixtures.
"""

from __future__ import annotations

import sys
from datetime import date

import psycopg2
import pytest

import api_client
from tests import comext_fixture as cx
import comparative_facts as cf
import eurostat_current as ec
import periodic
import scrape

OCT = date(2026, 10, 1)
SEP = date(2026, 9, 1)
URL = ec.series_url()
IMPORTS = "eurostat:eu27:cn_only:import"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def cycle(clean_db, test_db_url, monkeypatch, tmp_path):
    """A clean database, the snapshot build stubbed and its calls recorded."""
    monkeypatch.delenv("PORTAL_BUCKET", raising=False)
    calls: list[dict] = []

    def snapshot(bundle_dir, data_period, **kwargs):
        calls.append({"bundle_dir": bundle_dir, "data_period": data_period, **kwargs})
        return str(tmp_path / "04_Portal")

    monkeypatch.setattr(periodic, "write_portal_snapshot", snapshot)
    conn = psycopg2.connect(test_db_url)
    yield {"url": test_db_url, "conn": conn, "snapshots": calls, "tmp": tmp_path}
    conn.close()


def _body(*, upto=None, rows=None, stamp=cx.STAMP) -> bytes:
    return cx.response(cx.china(rows or cx.current_rows(), upto=upto), updated=stamp,
                       listed_to=date(2026, 12, 1))


def _store(**kw) -> dict:
    out = ec.store(URL, _body(**kw))
    assert out["status"] == "stored", out
    return out


class _Response:
    status_code, content_type = 200, "application/json"

    def __init__(self, content):
        self.content = content


def _serve(monkeypatch, body=None, error=None) -> list:
    """Serve one response (or one failure) for the Comext request."""
    asked: list = []

    def fetch(url, timeout=None, **kw):
        asked.append(url)
        if error is not None:
            raise error
        return _Response(body)

    monkeypatch.setattr(api_client, "fetch", fetch)
    return asked


def _publish(conn, period: date, trigger: str = "periodic_run") -> None:
    """The main track has published `period` (a brief_runs row)."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO brief_runs (output_path, top_n, data_period, trigger) "
            "VALUES ('/tmp/seed/findings.md', 10, %s, %s)", (period, trigger))
    conn.commit()


def _count(conn, table, where="TRUE", args=()):
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {table} WHERE {where}", args)
        return cur.fetchone()[0]


def _live_state(conn, key=IMPORTS, anchor=OCT):
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute(
            """SELECT title, detail->'vintage'->>'comparisons'
                 FROM findings
                WHERE subkind = 'comparative_facts' AND superseded_at IS NULL
                  AND detail->'series'->>'key' = %s
                  AND detail->'windows'->>'anchor_period' = %s""",
            (key, anchor.isoformat()))
        return cur.fetchone()


def _age_requests(conn, *, minutes):
    with conn.cursor() as cur:
        cur.execute("UPDATE scrape_runs SET started_at = now() - %s * interval '1 minute' "
                    "WHERE source_url = %s", (minutes, URL))
        cur.execute("UPDATE eurostat_series_vintages "
                    "SET fetched_at = now() - %s * interval '1 minute'", (minutes,))
    conn.commit()


def _release_morning(cycle) -> None:
    """October's monthly file is ingested, Eurostat's service still ends at
    September, and the main cycle has run and published: the EU-27 lines for
    October went out with their comparisons held back."""
    cx.seed_stored_months(cycle["conn"])
    _store(upto=SEP)
    cf.detect_comparative_facts(families=("eurostat",))
    _publish(cycle["conn"], OCT)
    assert _live_state(cycle["conn"]) == (
        "EU-27 imports from China, October 2026: €58.5bn (comparisons withheld)",
        "withheld")


# ---------------------------------------------------------------------------
# The read, when due
# ---------------------------------------------------------------------------


def test_a_first_read_is_made_and_stored(cycle, monkeypatch):
    cx.seed_stored_months(cycle["conn"])
    asked = _serve(monkeypatch, _body())
    out = scrape.ensure_eurostat_current_totals()
    assert asked == [URL]
    assert out["status"] == "stored" and out["reason"] == "no version held yet"
    assert _count(cycle["conn"], "eurostat_series_vintages") == 1


def test_no_request_is_made_when_a_read_is_not_due(cycle, monkeypatch):
    cx.seed_stored_months(cycle["conn"])
    _store()
    asked = _serve(monkeypatch, _body())
    assert scrape.ensure_eurostat_current_totals() == {
        "status": "not_due", "reason": "read within the last 20 hours"}
    assert asked == []
    # --force (the manual command) reads now, whatever the schedule says.
    forced = scrape.ensure_eurostat_current_totals(force=True)
    assert asked == [URL]
    assert forced["status"] == "unchanged" and forced["reason"] == "forced"


def test_a_series_short_of_the_ingested_month_is_asked_for_again(cycle, monkeypatch):
    cx.seed_stored_months(cycle["conn"])
    _store(upto=SEP)
    asked = _serve(monkeypatch, _body())            # the service now has October
    _age_requests(cycle["conn"], minutes=10)
    assert scrape.ensure_eurostat_current_totals()["status"] == "not_due"
    _age_requests(cycle["conn"], minutes=45)
    out = scrape.ensure_eurostat_current_totals()
    assert asked == [URL] and out["status"] == "stored"
    assert out["reason"] == "the version held reaches 2026-09, short of the ingested 2026-10"
    assert out["last_period"] == "2026-10-01"


def test_without_the_tables_the_read_is_skipped_and_names_the_migration(
        cycle, monkeypatch, caplog):
    monkeypatch.setattr(ec, "tables_present", lambda cur: False)
    asked = _serve(monkeypatch, _body())
    out = scrape.ensure_eurostat_current_totals()
    assert out == {"status": "no_tables", "migration": ec.MIGRATION,
                   "reason": "tables missing"}
    assert asked == []
    assert ec.MIGRATION in caplog.text


def test_a_failed_read_is_a_line_for_the_run_report_not_an_exception(cycle, monkeypatch):
    cx.seed_stored_months(cycle["conn"])
    _serve(monkeypatch, error=ConnectionError("HTTP 503"))
    assert scrape._eurostat_current_step("test") == (
        "Eurostat current series: read FAILED — HTTP 503. The EU-27 lines keep "
        "the last version read.")
    assert _count(cycle["conn"], "scrape_runs", "status = 'failed' AND source_url = %s",
                  (URL,)) == 1
    # A good read says nothing: the report stays as short as it was.
    _age_requests(cycle["conn"], minutes=60)
    _serve(monkeypatch, _body())
    assert scrape._eurostat_current_step("test") is None


# ---------------------------------------------------------------------------
# The quiet refresh
# ---------------------------------------------------------------------------


def test_nothing_to_do_without_data_or_without_a_version(cycle):
    assert periodic.refresh_europe_comparisons().reason == "no Eurostat data ingested yet"
    cx.seed_stored_months(cycle["conn"])
    result = periodic.refresh_europe_comparisons()
    assert result.action_taken is False and result.data_period == OCT
    assert result.reason == ("no version of Eurostat's current series is held "
                             "(comparisons stay held back)")
    assert _count(cycle["conn"], "findings") == 0 and cycle["snapshots"] == []


def test_when_the_series_catches_up_the_lines_are_recomputed_and_the_snapshot_rebuilt(cycle):
    _release_morning(cycle)
    # Nothing has been read since the lines were computed: two queries, no work.
    idle = periodic.refresh_europe_comparisons()
    assert idle.action_taken is False
    assert idle.reason.startswith("the EU-27 lines already rest on the latest version held")
    assert cycle["snapshots"] == []
    before = (_count(cycle["conn"], "brief_runs"), _count(cycle["conn"], "periodic_run_log"))

    version = _store()                              # Eurostat's service now has October
    result = periodic.refresh_europe_comparisons(out_dir=str(cycle["tmp"]))
    assert result.action_taken is True and result.data_period == OCT
    assert result.reason == (
        f"version {version['vintage_id']} of Eurostat's series, published 2026-12-16, "
        "reaches 2026-10; 6 finding(s) updated.")
    # October's six lines move from withheld to shown; September's six were
    # already on Eurostat's figures and are confirmed.
    assert result.analyser_counts["superseded"] == 6
    assert result.analyser_counts["confirmed_existing"] == 6
    title, state = _live_state(cycle["conn"])
    assert state == "ok"
    assert title.startswith(
        "EU-27 imports from China, October 2026: €58.5bn, up 14.8% on a year earlier")
    # One snapshot: no LLM spend, the workbook rebuilt, nothing published.
    (snap,) = cycle["snapshots"]
    assert snap["data_period"] == OCT
    assert snap["bundle_dir"].startswith(str(cycle["tmp"]))
    assert snap["bundle_dir"].endswith("-eurostat-current")
    assert (snap["generate_takes"], snap["generate_gacc_takes"]) == (False, False)
    assert (snap["write_workbook"], snap["publishing"]) == (True, False)
    assert (snap["reuse_takes"], snap["portal_bucket"]) == (False, None)
    assert result.bundle_dir == snap["bundle_dir"] and result.portal_dir
    assert result.needs_snapshot is False
    summary = result.summary()
    assert summary.startswith(
        "Eurostat current series: EU-27 headline lines recomputed for 2026-10-01 — ")
    assert f"    python scrape.py --upload-to-portal {snap['bundle_dir']}" in summary
    # It is not a release: no brief_runs row, no periodic_run_log row, so the
    # subscriber cycle and the Chat notifier see nothing new.
    assert (_count(cycle["conn"], "brief_runs"),
            _count(cycle["conn"], "periodic_run_log")) == before
    # The analyser run is on the record.
    assert _count(cycle["conn"], "findings_emit_log", "subkind = 'comparative_facts'") == 1

    # And again: a no-op.
    again = periodic.refresh_europe_comparisons(out_dir=str(cycle["tmp"]))
    assert again.action_taken is False and len(cycle["snapshots"]) == 1
    assert again.summary() == (
        "Eurostat current series: no refresh — the EU-27 lines already rest on the "
        f"latest version held (version {version['vintage_id']})")


def test_the_takes_are_carried_forward_when_a_portal_bucket_is_configured(cycle, monkeypatch):
    _release_morning(cycle)
    _store()
    monkeypatch.setenv("PORTAL_BUCKET", "example-bucket")
    periodic.refresh_europe_comparisons()
    (snap,) = cycle["snapshots"]
    assert (snap["reuse_takes"], snap["portal_bucket"]) == (True, "example-bucket")
    assert snap["bundle_dir"].startswith("exports/")


def test_a_republished_series_with_the_same_figures_rebuilds_nothing(cycle):
    _release_morning(cycle)
    _store()
    periodic.refresh_europe_comparisons()
    assert len(cycle["snapshots"]) == 1
    _store(stamp="2026-12-18T11:00:00+0100")        # same figures, new stamp
    result = periodic.refresh_europe_comparisons()
    assert result.action_taken is False
    assert result.reason.endswith("no figure the EU-27 lines rest on changed")
    assert len(cycle["snapshots"]) == 1
    # The confirmation is the watermark: the next call does not recompute.
    assert periodic.refresh_europe_comparisons().reason.startswith(
        "the EU-27 lines already rest on the latest version held")


def test_a_revision_to_an_earlier_month_rebuilds_the_snapshot(cycle):
    _release_morning(cycle)
    _store()
    periodic.refresh_europe_comparisons()
    rows = dict(cx.current_rows())
    rows[date(2026, 3, 1)] = (int(rows[date(2026, 3, 1)][0] * 1.01), rows[date(2026, 3, 1)][1])
    _store(rows=rows, stamp="2027-01-15T11:00:00+0100")
    result = periodic.refresh_europe_comparisons()
    assert result.action_taken is True and len(cycle["snapshots"]) == 2
    # Imports and the balance, both partner scopes, at September and October.
    assert result.analyser_counts["superseded"] == 8
    assert "published 2027-01-15" in result.reason


def test_before_the_months_first_export_the_refresh_leaves_the_snapshot_to_the_cycle(cycle):
    cx.seed_stored_months(cycle["conn"])
    _store(upto=SEP)
    cf.detect_comparative_facts(families=("eurostat",))
    _publish(cycle["conn"], SEP)                    # October not yet published
    _store()
    result = periodic.refresh_europe_comparisons()
    assert result.action_taken is True and result.needs_snapshot is False
    assert result.reason.endswith("No snapshot rebuilt: this month's first export "
                                  "is still to come")
    assert cycle["snapshots"] == []
    # A GACC-track row for a later month does not count as the main track publishing.
    _publish(cycle["conn"], date(2026, 11, 1), trigger="gacc_update")
    rows = dict(cx.current_rows())
    rows[date(2026, 3, 1)] = (rows[date(2026, 3, 1)][0] + 10_000_000, rows[date(2026, 3, 1)][1])
    _store(rows=rows, stamp="2026-12-19T11:00:00+0100")
    assert periodic.refresh_europe_comparisons().needs_snapshot is False
    assert cycle["snapshots"] == []


def test_a_series_still_short_of_the_month_says_comparisons_stay_held_back(cycle):
    """A revision arrives while the service still ends at September."""
    _release_morning(cycle)
    rows = dict(cx.current_rows())
    rows[date(2026, 3, 1)] = (int(rows[date(2026, 3, 1)][0] * 1.01), rows[date(2026, 3, 1)][1])
    _store(rows=rows, upto=SEP, stamp="2026-12-16T15:00:00+0100")
    result = periodic.refresh_europe_comparisons()
    assert result.action_taken is True
    assert result.reason.endswith(
        "Comparisons for 2026-10 stay held back until the series includes it.")
    assert _live_state(cycle["conn"])[1] == "withheld"


def test_the_findings_and_the_snapshot_can_be_done_in_two_steps(cycle):
    _release_morning(cycle)
    _store()
    result = periodic.refresh_europe_comparisons(rebuild=False)
    assert result.action_taken and result.needs_snapshot and cycle["snapshots"] == []
    assert "No portal snapshot built yet" in result.summary()
    done = periodic.snapshot_europe_refresh(result, out_dir=str(cycle["tmp"]))
    assert len(cycle["snapshots"]) == 1
    assert done.needs_snapshot is False and done.portal_dir and done.snapshot_attempted
    # Nothing owed, nothing built.
    assert periodic.snapshot_europe_refresh(done) is done
    idle = periodic.refresh_europe_comparisons(rebuild=False)
    assert periodic.snapshot_europe_refresh(idle) is idle and len(cycle["snapshots"]) == 1


def test_a_failed_snapshot_is_reported_and_the_findings_stay_updated(cycle, monkeypatch):
    _release_morning(cycle)
    _store()
    monkeypatch.setattr(periodic, "write_portal_snapshot", lambda *a, **k: None)
    result = periodic.refresh_europe_comparisons()
    assert result.action_taken and result.snapshot_attempted and result.portal_dir is None
    assert result.needs_snapshot is True and result.bundle_dir is None
    assert "Portal snapshot FAILED" in result.summary()
    assert "python scrape.py --portal-snapshot" in result.summary()
    assert _live_state(cycle["conn"])[1] == "ok"


def test_force_recomputes_and_rebuilds_whatever_changed(cycle):
    _release_morning(cycle)
    _store()
    periodic.refresh_europe_comparisons()
    forced = periodic.refresh_europe_comparisons(force=True)
    assert forced.action_taken is True and len(cycle["snapshots"]) == 2
    assert forced.reason.endswith("0 finding(s) updated.")


# ---------------------------------------------------------------------------
# The run-report warning
# ---------------------------------------------------------------------------


def test_no_warning_when_the_series_reaches_the_month(cycle):
    cx.seed_stored_months(cycle["conn"])
    _store()
    assert periodic.europe_comparisons_warning(OCT) is None
    assert periodic.europe_comparisons_warning(None) is None


def test_the_warning_names_each_reason_comparisons_are_held_back(cycle, monkeypatch):
    cx.seed_stored_months(cycle["conn"])
    never = periodic.europe_comparisons_warning(OCT)
    assert never.startswith("EU-27 comparisons are HELD BACK — Eurostat's current "
                            "series has not been read.")
    assert never.endswith("Run: python scrape.py --eurostat-current-totals")
    _store(upto=SEP)
    short = periodic.europe_comparisons_warning(OCT)
    assert short.startswith("EU-27 comparisons for 2026-10 are HELD BACK — Eurostat's "
                            "current series, as read at ")
    assert "reaches 2026-09" in short and "without rates, records or running totals" in short
    monkeypatch.setattr(ec, "tables_present", lambda cur: False)
    missing = periodic.europe_comparisons_warning(OCT)
    assert ec.MIGRATION in missing and "tables for Eurostat's current series are missing" in missing


# ---------------------------------------------------------------------------
# scrape.py --periodic-run
# ---------------------------------------------------------------------------


class _Main:
    """Stand-ins for the two cycles `--periodic-run` chains."""

    def __init__(self, monkeypatch, *, acted=False, gacc_bundle=None, warnings=()):
        self.order: list[str] = []
        outer = self

        def run_periodic(**kw):
            outer.order.append("main")
            if acted:
                return periodic.PeriodicRunResult(
                    action_taken=True, reason="new export written", data_period=OCT,
                    findings_path="/tmp/x/01_findings.md", leads_path=None,
                    bundle_dir="/tmp/x", warnings=list(warnings))
            return periodic.PeriodicRunResult(
                action_taken=False, reason="data_period 2026-10-01 already published",
                data_period=OCT, findings_path=None, leads_path=None)

        def run_gacc_update(**kw):
            outer.order.append("gacc")
            if gacc_bundle:
                return periodic.GaccUpdateResult(
                    action_taken=True, reason="new GACC period",
                    data_period=date(2026, 11, 1), bundle_dir=gacc_bundle,
                    portal_dir=f"{gacc_bundle}/04_Portal")
            return periodic.GaccUpdateResult(
                action_taken=False, reason="GACC period already published",
                data_period=date(2026, 11, 1))

        monkeypatch.setattr(periodic, "run_periodic", run_periodic)
        monkeypatch.setattr(periodic, "run_gacc_update", run_gacc_update)
        monkeypatch.setattr(scrape, "ensure_world_aggregates_current",
                            lambda: {"filled": [], "status": "current"})
        monkeypatch.setattr(sys, "argv", ["scrape.py", "--periodic-run"])


def _run(capsys) -> list[str]:
    capsys.readouterr()
    scrape.main()
    return capsys.readouterr().out.split("\n")


def test_periodic_run_refreshes_the_lines_when_the_series_has_caught_up(
        cycle, monkeypatch, capsys):
    _release_morning(cycle)
    _age_requests(cycle["conn"], minutes=45)
    asked = _serve(monkeypatch, _body())            # the service now has October
    main = _Main(monkeypatch)
    out = _run(capsys)
    assert asked == [URL] and main.order == ["main", "gacc"]
    assert _live_state(cycle["conn"])[1] == "ok"
    (snap,) = cycle["snapshots"]
    assert out[0] == ("Periodic run: no new briefing this cycle — data_period "
                      "2026-10-01 already published")
    assert out[1].startswith(
        "Eurostat current series: EU-27 headline lines recomputed for 2026-10-01 — ")
    assert out[2].startswith("  Portal snapshot: ")
    assert out[3] == "  To publish it, run:"
    assert out[4] == f"    python scrape.py --upload-to-portal {snap['bundle_dir']}"
    assert out[5] == "GACC update: no action this cycle — GACC period already published"
    # The findings path stays alone on the final line (empty on a no-op), for
    # a wrapper that captures it.
    assert out[6:] == ["", ""]
    assert not any("HELD BACK" in line for line in out)


def test_a_quiet_day_prints_exactly_what_it_printed_before(cycle, monkeypatch, capsys):
    cx.seed_stored_months(cycle["conn"])
    _store()
    cf.detect_comparative_facts(families=("eurostat",))
    _publish(cycle["conn"], OCT)
    asked = _serve(monkeypatch, _body())
    _Main(monkeypatch)
    out = _run(capsys)
    assert asked == []                              # read within the last 20 hours
    assert out == [
        "Periodic run: no new briefing this cycle — data_period 2026-10-01 already published",
        "GACC update: no action this cycle — GACC period already published",
        "", ""]
    assert cycle["snapshots"] == []


def test_one_run_builds_one_snapshot_when_the_gacc_track_rebuilds_it_too(
        cycle, monkeypatch, capsys):
    _release_morning(cycle)
    _age_requests(cycle["conn"], minutes=45)
    _serve(monkeypatch, _body())
    _Main(monkeypatch, gacc_bundle="exports/2026-12-17-0810-gacc-update")
    out = _run(capsys)
    assert _live_state(cycle["conn"])[1] == "ok"
    # The GACC track's snapshot was built after the EU-27 findings changed
    # and is the whole one-blob report, so no second one is built.
    assert cycle["snapshots"] == []
    text = "\n".join(out)
    assert ("  The GACC update's snapshot from this run holds the recomputed lines: "
            "exports/2026-12-17-0810-gacc-update") in text
    assert text.count("--upload-to-portal") == 1


def test_a_held_back_month_is_said_on_every_run_until_the_series_catches_up(
        cycle, monkeypatch, capsys):
    _release_morning(cycle)
    _age_requests(cycle["conn"], minutes=45)
    asked = _serve(monkeypatch, _body(upto=SEP))    # the service still ends at September
    _Main(monkeypatch)
    out = _run(capsys)
    assert asked == [URL]
    assert out[0].startswith("Periodic run: no new briefing this cycle")
    assert out[1].startswith("WARNING: EU-27 comparisons for 2026-10 are HELD BACK — ")
    assert out[2].startswith("GACC update: ")
    assert cycle["snapshots"] == [] and _live_state(cycle["conn"])[1] == "withheld"


def test_a_cycle_that_writes_an_export_recomputes_everything_itself(
        cycle, monkeypatch, capsys):
    cx.seed_stored_months(cycle["conn"])
    _serve(monkeypatch, _body())

    def not_called(**kw):
        raise AssertionError("the quiet refresh ran after a full cycle")

    monkeypatch.setattr(periodic, "refresh_europe_comparisons", not_called)
    main = _Main(monkeypatch, acted=True)
    out = _run(capsys)
    assert main.order == ["main", "gacc"]
    assert _count(cycle["conn"], "eurostat_series_vintages") == 1   # read before the cycle
    assert out[0] == "Periodic run: new briefing generated for data period 2026-10-01."
    assert out[-2] == "/tmp/x/01_findings.md"


def test_a_failed_read_and_a_failed_refresh_are_reported_and_sink_nothing(
        cycle, monkeypatch, capsys):
    _release_morning(cycle)
    _age_requests(cycle["conn"], minutes=45)
    _serve(monkeypatch, error=ConnectionError("HTTP 503"))

    def boom(**kw):
        raise RuntimeError("analyser crashed")

    monkeypatch.setattr(periodic, "refresh_europe_comparisons", boom)
    main = _Main(monkeypatch)
    out = _run(capsys)
    assert main.order == ["main", "gacc"]
    assert out[1] == ("Eurostat current series: read FAILED — HTTP 503. The EU-27 "
                      "lines keep the last version read.")
    assert out[2] == "Eurostat current series: refresh FAILED — analyser crashed"
    assert out[3].startswith("WARNING: EU-27 comparisons for 2026-10 are HELD BACK")
    assert out[4].startswith("GACC update: ")
    assert out[5:] == ["", ""]


def test_a_database_without_the_unit_migration_is_said_on_every_run(
        cycle, monkeypatch, capsys):
    """Between the merge and the migration, production cannot store GACC's
    dollar headline table. The run report says so, with the file to apply,
    after the GACC line and before the final path line that wrappers read."""
    import db
    cx.seed_stored_months(cycle["conn"])
    _serve(monkeypatch, _body())
    _Main(monkeypatch)
    out = _run(capsys)
    assert not any("headline totals in dollars" in line for line in out)

    monkeypatch.setattr(db, "gacc_section1_usd_unit_accepted", lambda: False)
    _Main(monkeypatch)
    out = _run(capsys)
    at = next(n for n, line in enumerate(out) if line.startswith("GACC update: "))
    assert out[at + 1] == (
        "WARNING: GACC's headline totals in dollars cannot be stored by this "
        f"database yet. Apply {db.GACC_SECTION1_UNIT_MIGRATION} before the next "
        "GACC release.")
    assert out[at + 2:] == ["", ""]


def test_the_main_cycle_carries_the_warning_when_it_writes_an_export():
    result = periodic.PeriodicRunResult(
        action_taken=True, reason="new export written", data_period=OCT,
        findings_path="/tmp/x/01_findings.md", leads_path=None, bundle_dir="/tmp/x",
        warnings=["EU-27 comparisons for 2026-10 are HELD BACK — test"])
    assert "  WARNING: EU-27 comparisons for 2026-10 are HELD BACK — test" in result.summary()


# ---------------------------------------------------------------------------
# scrape.py --eurostat-current-totals
# ---------------------------------------------------------------------------


def test_the_dry_run_compares_and_writes_nothing(cycle, monkeypatch):
    cx.seed_stored_months(cycle["conn"])
    _serve(monkeypatch, _body())
    tables = ("scrape_runs", "source_snapshots", "eurostat_series_vintages",
              "eurostat_series_vintage_rows", "findings", "findings_emit_log")
    before = [_count(cycle["conn"], t) for t in tables]
    text = scrape.eurostat_current_totals(dry_run=True)
    assert [_count(cycle["conn"], t) for t in tables] == before
    lines = text.split("\n")
    assert lines[0].startswith(
        "Eurostat current totals (dry run, nothing written): 2019-01 to 2026-10, "
        "188 values, Eurostat's update stamp 2026-12-16 11:00 CET, sha256 ")
    assert lines[1] == "  Months listed with no value yet: 2026-11, 2026-12"
    assert ("    2025: 12 month(s), 12 differ; +3.04% to +4.54% by month, "
            "+3.63% on the year's total") in lines
    assert "    2022: 12 month(s), all equal" in lines
    assert cycle["snapshots"] == []


def test_the_dry_run_needs_no_migration(cycle, monkeypatch):
    cx.seed_stored_months(cycle["conn"])
    _serve(monkeypatch, _body())
    monkeypatch.setattr(ec, "tables_present", lambda cur: False)
    assert "dry run, nothing written" in scrape.eurostat_current_totals(dry_run=True)
    assert scrape.eurostat_current_totals() == (
        "Eurostat current totals: not read — the tables are missing. Apply "
        f"{ec.MIGRATION} and run this again (--dry-run reads and compares without them).")


def test_the_command_stores_describes_compares_and_refreshes(cycle, monkeypatch):
    _release_morning(cycle)
    _serve(monkeypatch, _body())
    text = scrape.eurostat_current_totals(out_dir=str(cycle["tmp"]))
    lines = text.split("\n")
    assert lines[0].startswith("Eurostat current totals: new version ")
    assert lines[0].endswith("stored (188 values).")
    assert "  Now reaches 2026-10 (the version before reached 2026-09)." in lines
    assert any(l.startswith("  EU-27 imports, China alone: Eurostat's current figure")
               for l in lines)
    assert any(l.startswith("Eurostat current series: EU-27 headline lines recomputed "
                            "for 2026-10-01") for l in lines)
    assert len(cycle["snapshots"]) == 1 and _live_state(cycle["conn"])[1] == "ok"
    # Run again: the response is already held, nothing is recomputed or rebuilt.
    again = scrape.eurostat_current_totals(out_dir=str(cycle["tmp"])).split("\n")
    assert again[0].endswith("already held. Nothing added.")
    assert again[-1].startswith("Eurostat current series: no refresh — ")
    assert len(cycle["snapshots"]) == 1
    assert _count(cycle["conn"], "eurostat_series_vintages") == 2


def test_the_command_reports_a_failed_read_and_what_is_still_held(cycle, monkeypatch):
    _release_morning(cycle)
    _serve(monkeypatch, error=ConnectionError("HTTP 503"))
    lines = scrape.eurostat_current_totals().split("\n")
    assert lines[0] == "Eurostat current totals: read FAILED — HTTP 503"
    assert lines[-1].startswith("WARNING: EU-27 comparisons for 2026-10 are HELD BACK")
    assert cycle["snapshots"] == []


def test_the_flag_is_wired_to_the_command(cycle, monkeypatch, capsys):
    cx.seed_stored_months(cycle["conn"])
    _serve(monkeypatch, _body())
    monkeypatch.setattr(sys, "argv", ["scrape.py", "--eurostat-current-totals", "--dry-run"])
    capsys.readouterr()
    scrape.main()
    assert "dry run, nothing written" in capsys.readouterr().out
    assert _count(cycle["conn"], "eurostat_series_vintages") == 0
