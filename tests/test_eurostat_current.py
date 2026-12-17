"""Eurostat's current headline series: the reader, the store, the schedule.

The reader is tested on a response the Comext data service really returned
(16 December 2026) and on responses built to the same shape. The store is
tested against a live Postgres: every distinct response is one version,
nothing is ever updated or deleted, and a response already held adds
nothing. No test touches the network.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import psycopg2
import pytest

from tests import comext_fixture as cx
import eurostat_current as ec

URL = ec.series_url()
OCT = date(2026, 10, 1)


# ---------------------------------------------------------------------------
# The request
# ---------------------------------------------------------------------------


def test_the_request_asks_for_totals_only_for_three_partners_from_2019():
    assert URL == (
        "https://ec.europa.eu/eurostat/api/comext/dissemination/statistics/1.0/"
        "data/ds-045409?format=JSON&freq=M&reporter=EU27_2020&partner=CN"
        "&partner=HK&partner=MO&product=TOTAL&flow=1&flow=2"
        "&indicators=VALUE_IN_EUROS&sinceTimePeriod=2019-01")
    # No end month: the response runs to the latest month Eurostat has.
    assert "untilTimePeriod" not in URL


# ---------------------------------------------------------------------------
# The reader, on the real response
# ---------------------------------------------------------------------------


@pytest.fixture
def short_ok(monkeypatch):
    """The real response lists six months; let the reader accept it."""
    monkeypatch.setattr(ec, "MIN_MONTHS", 4)


def test_reads_the_real_response(short_ok):
    v = ec.parse(cx.REAL.read_bytes())
    assert v.source_updated_at == datetime(
        2026, 12, 16, 11, 0, tzinfo=timezone(timedelta(hours=1)))
    assert (v.first_period, v.last_period) == (date(2026, 7, 1), OCT)
    assert len(v.cells) == 24                      # 3 partners x 2 flows x 4 months
    assert v.value("CN", "import", OCT) == Decimal("58504514971")
    assert v.value("CN", "export", OCT) == Decimal("16300468573")
    assert v.value("HK", "import", date(2026, 7, 1)) == Decimal("523174250")
    assert v.value("MO", "export", OCT) == Decimal("64896586")


def test_months_listed_without_a_value_are_absent_not_zero(short_ok):
    v = ec.parse(cx.REAL.read_bytes())
    # The service listed November and December 2026 before publishing them.
    assert v.empty_periods == [date(2026, 11, 1), date(2026, 12, 1)]
    assert v.value("CN", "import", date(2026, 11, 1)) is None
    assert all(c.period <= OCT for c in v.cells)


def test_the_real_response_is_too_short_for_the_production_minimum():
    with pytest.raises(ec.VintageParseError, match="4 months, fewer than 24"):
        ec.parse(cx.REAL.read_bytes())


def test_the_transcribed_series_equals_the_real_response_where_they_overlap(short_ok):
    """The check fixtures/eurostat_current_totals.PROVENANCE.md promises."""
    v = ec.parse(cx.REAL.read_bytes())
    rows = cx.current_rows()
    for month in cx.months(date(2026, 7, 1), OCT):
        assert v.value("CN", "import", month) == rows[month][0]
        assert v.value("CN", "export", month) == rows[month][1]


def test_values_as_a_list_read_the_same_as_sparse_values():
    series = cx.china(cx.current_rows())
    sparse = ec.parse(cx.response(series, listed_to=date(2026, 12, 1)))
    listed = ec.parse(cx.response(series, listed_to=date(2026, 12, 1), as_list=True))
    assert sparse.cells == listed.cells and len(sparse.cells) == 188
    assert listed.empty_periods == [date(2026, 11, 1), date(2026, 12, 1)]


def test_what_a_version_covers_is_the_latest_month_with_both_china_flows():
    series = cx.china(cx.current_rows())
    del series[("CN", "export")][OCT]              # imports published, exports not yet
    v = ec.parse(cx.response(series))
    assert v.last_period == date(2026, 9, 1)
    assert v.value("CN", "import", OCT) is not None


def test_an_update_stamp_is_read_with_or_without_a_colon_in_the_offset():
    want = datetime(2026, 12, 16, 11, 0, tzinfo=timezone(timedelta(hours=1)))
    assert ec._parse_stamp("2026-12-16T11:00:00+0100") == want
    assert ec._parse_stamp("2026-12-16T11:00:00+01:00") == want
    assert ec._parse_stamp("yesterday") is None and ec._parse_stamp(None) is None
    # No stamp at all is not a reason to refuse the figures.
    assert ec.parse(cx.response(cx.china(cx.current_rows()), updated=None)
                    ).source_updated_at is None


# ---------------------------------------------------------------------------
# The reader refuses a response that is not the series asked for
# ---------------------------------------------------------------------------


def _index(doc, dim):
    return doc["dimension"][dim]["category"]["index"]


def _swap_only(dim, code):
    def change(doc):
        doc["dimension"][dim]["category"]["index"] = {code: 0}
    return change


def _wrong_class(doc):
    doc["class"] = "collection"


def _reordered(doc):
    doc["id"] = ["freq", "partner", "reporter", "product", "flow", "indicators", "time"]


def _extra_partner(doc):
    _index(doc, "partner")["TW"] = 3
    doc["size"][2] = 4


def _wrong_flows(doc):
    doc["dimension"]["flow"]["category"]["index"] = {"1": 0, "3": 1}


def _size_mismatch(doc):
    doc["size"][2] = 2


def _bad_period(doc):
    idx = _index(doc, "time")
    idx["2026-13"] = idx.pop("2026-12")


def _negative(doc):
    doc["value"]["0"] = -5


def _text_value(doc):
    doc["value"]["0"] = "55660514426"


def _true_value(doc):
    doc["value"]["0"] = True


def _index_outside(doc):
    doc["value"]["999"] = 1


def _text_index(doc):
    doc["value"]["first"] = 1


def _no_values(doc):
    del doc["value"]


@pytest.mark.parametrize("change, why", [
    (_wrong_class, "not a JSON-stat dataset"),
    (_reordered, "unexpected dimensions"),
    (_extra_partner, r"unrequested partners \['TW'\]"),
    (_swap_only("reporter", "DE"), "'reporter' should hold only 'EU27_2020'"),
    (_swap_only("product", "85"), "'product' should hold only 'TOTAL'"),
    (_swap_only("indicators", "QUANTITY_IN_100KG"),
     "'indicators' should hold only 'VALUE_IN_EUROS'"),
    (_swap_only("freq", "A"), "'freq' should hold only 'M'"),
    (_wrong_flows, "unexpected flows"),
    (_size_mismatch, "'partner' does not match its size"),
    (_bad_period, "unexpected period '2026-13'"),
    (_negative, "negative value for CN 1 2026-07"),
    (_text_value, "non-numeric value for CN 1 2026-07"),
    (_true_value, "non-numeric value for CN 1 2026-07"),
    (_index_outside, "outside the dimensions"),
    (_text_index, "non-numeric value index"),
    (_no_values, "no values"),
])
def test_refuses(short_ok, change, why):
    doc = json.loads(cx.REAL.read_text())
    change(doc)
    with pytest.raises(ec.VintageParseError, match=why):
        ec.parse(json.dumps(doc).encode())


def test_refuses_a_series_with_a_month_missing_inside_it():
    series = cx.china(cx.current_rows())
    del series[("CN", "import")][date(2024, 8, 1)]
    del series[("CN", "import")][date(2024, 9, 1)]
    with pytest.raises(
            ec.VintageParseError,
            match=r"China imports: month\(s\) missing inside the series: 2024-08, 2024-09"):
        ec.parse(cx.response(series))


@pytest.mark.parametrize("body", [b"<html>Service unavailable</html>", b"\xff\xfe", b"[]"])
def test_refuses_what_is_not_a_dataset(body):
    with pytest.raises(ec.VintageParseError):
        ec.parse(body)


# ---------------------------------------------------------------------------
# The store
# ---------------------------------------------------------------------------


def _body(rows=None, **kw) -> bytes:
    return cx.response(cx.china(rows or cx.current_rows()), **kw)


def _count(url, table, where="TRUE", args=()):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {table} WHERE {where}", args)
        return cur.fetchone()[0]


def _one(url, sql, args=()):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchone()


def test_a_response_is_kept_as_bytes_and_as_one_version(clean_db, test_db_url):
    body = _body(listed_to=date(2026, 12, 1))
    out = ec.store(URL, body, content_type="application/json")
    assert out["status"] == "stored" and out["rows"] == 188
    assert out["first_period"] == "2019-01-01" and out["last_period"] == "2026-10-01"
    sha = hashlib.sha256(body).hexdigest()
    (series_set, dataset, source_url, held_sha, stamp, first, last, n_rows,
     snapshot_id, run_id) = _one(
        test_db_url,
        """SELECT series_set, dataset, source_url, content_sha256, source_updated_at,
                  first_period, last_period, n_rows, snapshot_id, scrape_run_id
             FROM eurostat_series_vintages WHERE id = %s""", (out["vintage_id"],))
    assert (series_set, dataset, source_url) == (ec.SERIES_SET, "DS-045409", URL)
    assert held_sha == sha == out["sha256"]
    assert stamp == datetime(2026, 12, 16, 10, 0, tzinfo=timezone.utc)
    assert (first, last, n_rows) == (date(2019, 1, 1), OCT, 188)
    # The raw response, byte for byte, is the snapshot the version points at.
    content, snap_sha, snap_url = _one(
        test_db_url,
        "SELECT content_bytes, content_sha256, url FROM source_snapshots WHERE id = %s",
        (snapshot_id,))
    assert bytes(content) == body and snap_sha == sha and snap_url == URL
    assert _one(test_db_url, "SELECT status, source_url FROM scrape_runs WHERE id = %s",
                (run_id,)) == ("success", URL)
    # Each cell, to the euro.
    assert _one(
        test_db_url,
        """SELECT value_eur, reporter, product FROM eurostat_series_vintage_rows
            WHERE vintage_id = %s AND partner = 'CN' AND flow = 'import' AND period = %s""",
        (out["vintage_id"], date(2025, 10, 1))) == (Decimal("50940776574"), "EU27_2020", "TOTAL")


def test_the_same_response_again_adds_nothing(clean_db, test_db_url):
    body = _body()
    first = ec.store(URL, body)
    again = ec.store(URL, body)
    assert again == {"status": "unchanged", "vintage_id": first["vintage_id"],
                     "sha256": first["sha256"]}
    assert _count(test_db_url, "eurostat_series_vintages") == 1
    assert _count(test_db_url, "eurostat_series_vintage_rows") == 188
    assert _count(test_db_url, "source_snapshots") == 1
    # The second read is on the record all the same.
    assert _count(test_db_url, "scrape_runs", "status = 'no_change'") == 1


def test_a_revised_response_adds_a_version_and_leaves_the_earlier_one_as_it_was(
        clean_db, test_db_url):
    # An earlier state of the series, stood in for by the months as first stored.
    v1 = ec.store(URL, _body(cx.stored_rows(), updated="2026-11-17T11:00:00+0100"))
    before = _one(test_db_url,
                  "SELECT sum(value_eur), count(*), max(id) FROM eurostat_series_vintage_rows")
    v2 = ec.store(URL, _body(cx.current_rows()))
    assert v2["status"] == "stored" and v2["vintage_id"] != v1["vintage_id"]
    assert _count(test_db_url, "eurostat_series_vintages") == 2
    assert _one(
        test_db_url,
        "SELECT sum(value_eur), count(*), max(id) FROM eurostat_series_vintage_rows "
        "WHERE vintage_id = %s", (v1["vintage_id"],)) == before
    old, new = (_one(
        test_db_url,
        """SELECT value_eur FROM eurostat_series_vintage_rows
            WHERE vintage_id = %s AND partner = 'CN' AND flow = 'import' AND period = %s""",
        (vid, date(2025, 10, 1)))[0] for vid in (v1["vintage_id"], v2["vintage_id"]))
    assert (old, new) == (Decimal("49077976992"), Decimal("50940776574"))


def test_a_new_stamp_on_unchanged_figures_is_a_new_version(clean_db, test_db_url):
    """The bytes differ, so it is kept: that Eurostat republished is a fact
    worth holding. The findings do not churn (see the analyser tests)."""
    ec.store(URL, _body())
    later = ec.store(URL, _body(updated="2026-12-18T11:00:00+0100"))
    assert later["status"] == "stored"
    assert _count(test_db_url, "eurostat_series_vintages") == 2


@pytest.mark.parametrize("body, why", [
    (b"<html>Service unavailable</html>", "not JSON"),
    (cx.response(cx.china(cx.current_rows(), upto=date(2019, 6, 1))),
     "6 months, fewer than 24"),
])
def test_a_refused_response_is_logged_and_its_bytes_kept(clean_db, test_db_url, body, why):
    out = ec.store(URL, body, http_status=200)
    assert out["status"] == "failed" and why in out["error"]
    assert _count(test_db_url, "eurostat_series_vintages") == 0
    assert _count(test_db_url, "eurostat_series_vintage_rows") == 0
    status, error = _one(test_db_url, "SELECT status, error_message FROM scrape_runs")
    assert status == "failed" and why in error
    # Kept for inspection: what did the service send?
    assert bytes(_one(test_db_url, "SELECT content_bytes FROM source_snapshots")[0]) == body


def test_two_runs_storing_one_response_collide_on_the_constraint(
        clean_db, test_db_url, monkeypatch):
    body = _body()
    first = ec.store(URL, body)
    real = ec._existing_vintage
    seen = []

    def blind_once(cur, sha):
        # The other run had not committed when this one looked.
        seen.append(sha)
        return None if len(seen) == 1 else real(cur, sha)

    monkeypatch.setattr(ec, "_existing_vintage", blind_once)
    out = ec.store(URL, body)
    assert out == {"status": "unchanged", "vintage_id": first["vintage_id"],
                   "sha256": first["sha256"]}
    assert _count(test_db_url, "eurostat_series_vintages") == 1
    assert _count(test_db_url, "eurostat_series_vintage_rows") == 188
    assert _count(test_db_url, "scrape_runs", "status = 'running'") == 0


def test_the_tables_cannot_be_updated_into_two_versions_of_one_response(
        clean_db, test_db_url):
    out = ec.store(URL, _body())
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg2.errors.UniqueViolation):
            cur.execute(
                """INSERT INTO eurostat_series_vintages
                          (series_set, dataset, source_url, scrape_run_id, snapshot_id,
                           content_sha256, first_period, last_period, n_rows)
                   SELECT series_set, dataset, source_url, scrape_run_id, snapshot_id,
                          content_sha256, first_period, last_period, n_rows
                     FROM eurostat_series_vintages WHERE id = %s""", (out["vintage_id"],))


def test_without_the_tables_nothing_is_attempted(clean_db, test_db_url, monkeypatch):
    monkeypatch.setattr(ec, "tables_present", lambda cur: False)
    assert ec.store(URL, _body()) == {"status": "no_tables", "migration": ec.MIGRATION}
    assert ec.fetch_and_store() == {"status": "no_tables", "migration": ec.MIGRATION}
    assert _count(test_db_url, "scrape_runs") == 0
    assert _count(test_db_url, "source_snapshots") == 0
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        assert ec.latest_vintage(cur) is None
        assert ec.due(cur, OCT) == (False, f"tables missing (apply {ec.MIGRATION})")


def test_the_migration_and_the_schema_create_the_same_tables():
    """schema.sql is what CI loads; the migration is what a live database
    gets. The two definitions are kept word for word (the migration alone
    says IF NOT EXISTS, so that applying it twice is harmless)."""
    from pathlib import Path
    root = Path(ec.__file__).parent
    schema = (root / "schema.sql").read_text()
    migration = (root / ec.MIGRATION).read_text().replace("IF NOT EXISTS ", "")
    for statement in ("CREATE TABLE eurostat_series_vintages (",
                      "CREATE TABLE eurostat_series_vintage_rows (",
                      "CREATE INDEX idx_eurostat_series_vintages_fetched",
                      "CREATE INDEX idx_eurostat_series_vintage_rows_cell"):
        body = migration[migration.index(statement):]
        body = body[:body.index(";") + 1]
        assert body in schema, statement


# ---------------------------------------------------------------------------
# Fetching
# ---------------------------------------------------------------------------


class _Response:
    def __init__(self, content, status_code=200, content_type="application/json"):
        self.content, self.status_code, self.content_type = content, status_code, content_type


def _serve(monkeypatch, body=None, error=None):
    import api_client
    calls = []

    def fetch(url, timeout=None, **kw):
        calls.append(url)
        if error is not None:
            raise error
        return _Response(body)

    monkeypatch.setattr(api_client, "fetch", fetch)
    return calls


def test_fetch_and_store_keeps_what_the_service_returns(clean_db, test_db_url, monkeypatch):
    calls = _serve(monkeypatch, _body())
    out = ec.fetch_and_store()
    assert calls == [URL] and out["status"] == "stored"
    assert ec.fetch_and_store()["status"] == "unchanged"
    assert _count(test_db_url, "eurostat_series_vintages") == 1


def test_a_failed_fetch_is_logged_and_returned_not_raised(clean_db, test_db_url, monkeypatch):
    _serve(monkeypatch, error=ConnectionError("proxy refused ec.europa.eu"))
    out = ec.fetch_and_store()
    assert out == {"status": "failed", "error": "proxy refused ec.europa.eu"}
    assert _one(test_db_url, "SELECT status, error_message, source_url FROM scrape_runs") == (
        "failed", "proxy refused ec.europa.eu", URL)
    assert _count(test_db_url, "eurostat_series_vintages") == 0


def test_a_dry_read_writes_nothing(clean_db, test_db_url, monkeypatch):
    body = _body(listed_to=date(2026, 12, 1))
    _serve(monkeypatch, body)
    parsed, sha = ec.fetch_and_parse()
    assert parsed.last_period == OCT and sha == hashlib.sha256(body).hexdigest()
    for table in ("scrape_runs", "source_snapshots", "eurostat_series_vintages",
                  "eurostat_series_vintage_rows"):
        assert _count(test_db_url, table) == 0, table


# ---------------------------------------------------------------------------
# Reading versions back
# ---------------------------------------------------------------------------


def _wide_series() -> dict:
    series = cx.china(cx.current_rows())
    all_months = cx.months(date(2019, 1, 1), OCT)
    series[("HK", "import")] = {m: 1_000_000_000 for m in all_months}
    series[("HK", "export")] = {m: 2_000_000_000 for m in all_months}
    series[("MO", "import")] = {m: 5_000_000 for m in all_months[-12:]}
    # Hong Kong has November; China does not yet.
    series[("HK", "import")][date(2026, 11, 1)] = 1_000_000_000
    return series


def test_totals_sum_the_partners_asked_for_and_wait_for_china(clean_db, test_db_url):
    out = ec.store(URL, cx.response(_wide_series()))
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        meta = ec.latest_vintage(cur)
        china = ec.totals(cur, meta.id, "import", ("CN",))
        wide = ec.totals(cur, meta.id, "import", ("CN", "HK", "MO"))
        hk = ec.totals(cur, meta.id, "import", ("HK",))
        exports = ec.totals(cur, meta.id, "export", ("CN", "HK", "MO"))
    assert meta.id == out["vintage_id"] and meta.last_period == OCT
    assert china[OCT][0] == 58504514971 and len(china[OCT][1]) == 1
    # China + Hong Kong + Macao; Macao is added where it has a figure.
    assert wide[OCT][0] == 58504514971 + 1_000_000_000 + 5_000_000
    assert len(wide[OCT][1]) == 3
    assert wide[date(2019, 1, 1)][0] == 33707398897 + 1_000_000_000
    assert exports[OCT][0] == 16300468573 + 2_000_000_000
    # A month China has no figure for is not a month of "China, Hong Kong
    # and Macao", whatever Hong Kong has.
    assert date(2026, 11, 1) not in wide and date(2026, 11, 1) in hk
    # The row ids are the citation: they resolve to this version's cells.
    assert _count(test_db_url, "eurostat_series_vintage_rows",
                  "id = ANY(%s) AND vintage_id = %s AND period = %s",
                  (wide[OCT][1], meta.id, OCT)) == 3


def test_the_latest_version_is_the_one_read_last(clean_db, test_db_url):
    v1 = ec.store(URL, _body(cx.stored_rows()))
    v2 = ec.store(URL, _body(cx.current_rows()))
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("UPDATE eurostat_series_vintages SET fetched_at = now() - interval '1 day' "
                    "WHERE id = %s", (v1["vintage_id"],))
        conn.commit()
        latest = ec.latest_vintage(cur)
        assert latest.id == v2["vintage_id"]
        assert ec.previous_vintage(cur, latest.id).id == v1["vintage_id"]
        assert ec.previous_vintage(cur, v1["vintage_id"]) is None
        d = latest.as_dict()
    assert d["vintage_id"] == v2["vintage_id"] and d["dataset"] == "DS-045409"
    assert d["as_of"] == "2026-12-16" and d["covers_to"] == "2026-10-01"
    assert d["first_period"] == "2019-01-01" and d["source_url"] == URL
    assert d["content_sha256"] == v2["sha256"] and d["snapshot_id"]


def test_what_changed_between_two_versions(clean_db, test_db_url):
    v1 = ec.store(URL, _body(cx.stored_rows(), updated="2026-11-17T11:00:00+0100"))
    v2 = ec.store(URL, _body(cx.current_rows()))
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("UPDATE eurostat_series_vintages SET fetched_at = now() - interval '1 day' "
                    "WHERE id = %s", (v1["vintage_id"],))
        revs = ec.revisions_between(cur, v1["vintage_id"], v2["vintage_id"])
        lines = ec.describe_vintage(cur, v2["vintage_id"])
        first = ec.describe_vintage(cur, v1["vintage_id"])
        missing = ec.describe_vintage(cur, 999)
    oct25 = next(r for r in revs if r["period"] == "2025-10-01" and r["flow"] == "import")
    assert (oct25["older"], oct25["newer"]) == (49077976992.0, 50940776574.0)
    assert oct25["pct"] == pytest.approx(0.0380, abs=5e-5)
    # The stamp reads as Eurostat shows it, in its own time zone, although
    # the database hands it back in UTC.
    assert lines[0] == (f"Eurostat current totals, version {v2['vintage_id']}: 2019-01 to "
                        "2026-10, Eurostat's update stamp 2026-12-16 11:00 CET.")
    imports = next(l for l in lines if l.lstrip().startswith("imports"))
    assert "the largest is 2026-05 (+5.99%)" in imports
    assert first[1] == "  First version held: nothing to compare with."
    assert missing == ["version 999: not found"]


def test_identical_figures_under_a_new_stamp_describe_as_no_change(clean_db, test_db_url):
    v1 = ec.store(URL, _body())
    v2 = ec.store(URL, _body(updated="2026-12-18T11:00:00+0100"))
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("UPDATE eurostat_series_vintages SET fetched_at = now() - interval '1 day' "
                    "WHERE id = %s", (v1["vintage_id"],))
        lines = ec.describe_vintage(cur, v2["vintage_id"])
    assert lines[1] == (f"  No month of trade with China differs from version "
                        f"{v1['vintage_id']}.")


def test_a_stamp_is_worded_in_eurostats_time_zone():
    assert ec.stamp_words(datetime(2026, 7, 15, 9, 0, tzinfo=timezone.utc)) == (
        "2026-07-15 11:00 CEST")
    assert ec.stamp_words(None) == "none given"
    assert ec.stamp_words(datetime(2026, 7, 15, 9, 0)) == "2026-07-15 09:00"


def test_the_as_of_day_is_read_in_eurostats_time_zone():
    kw = dict(id=1, snapshot_id=1, source_url=URL, content_sha256="x",
              first_period=date(2019, 1, 1), last_period=OCT)
    # 00:30 in Luxembourg on the 16th, read back from the database in UTC.
    stamp = datetime(2026, 12, 15, 23, 30, tzinfo=timezone.utc)
    fetched = datetime(2026, 12, 17, 9, 0, tzinfo=timezone.utc)
    assert ec.VintageMeta(source_updated_at=stamp, fetched_at=fetched, **kw
                          ).as_of_date() == date(2026, 12, 16)
    # No stamp from Eurostat: the day it was read.
    assert ec.VintageMeta(source_updated_at=None, fetched_at=fetched, **kw
                          ).as_of_date() == date(2026, 12, 17)


# ---------------------------------------------------------------------------
# When a run reads the series again
# ---------------------------------------------------------------------------


def _age(url, *, minutes):
    """Pretend the last request (and the version it stored) is this old."""
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("UPDATE scrape_runs SET started_at = now() - %s * interval '1 minute'",
                    (minutes,))
        cur.execute("UPDATE eurostat_series_vintages "
                    "SET fetched_at = now() - %s * interval '1 minute'", (minutes,))


def _due(url, latest_stored):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        return ec.due(cur, latest_stored)


def test_a_read_is_due_when_no_version_is_held(clean_db, test_db_url):
    assert _due(test_db_url, OCT) == (True, "no version held yet")


def test_once_a_day_is_enough_while_the_series_reaches_the_ingested_month(
        clean_db, test_db_url):
    ec.store(URL, _body())
    _age(test_db_url, minutes=60)
    assert _due(test_db_url, OCT) == (False, "read within the last 20 hours")
    _age(test_db_url, minutes=21 * 60)
    assert _due(test_db_url, OCT) == (True, "last read more than 20 hours ago")


def test_a_series_short_of_the_ingested_month_is_asked_for_again_after_a_wait(
        clean_db, test_db_url):
    # A release morning: November's monthly file is in, the service has October.
    ec.store(URL, _body())
    nov = date(2026, 11, 1)
    _age(test_db_url, minutes=5)
    due, why = _due(test_db_url, nov)
    assert due is False and why == "asked 5 minutes ago and still short of 2026-11"
    _age(test_db_url, minutes=31)
    assert _due(test_db_url, nov) == (
        True, "the version held reaches 2026-10, short of the ingested 2026-11")


def test_a_failed_request_counts_as_asking(clean_db, test_db_url, monkeypatch):
    """A service that is down is not hammered: the wait runs from the last
    request, whatever came back."""
    ec.store(URL, _body())
    _age(test_db_url, minutes=24 * 60)
    _serve(monkeypatch, error=TimeoutError("timed out"))
    assert ec.fetch_and_store()["status"] == "failed"
    assert _due(test_db_url, OCT) == (False, "read within the last 20 hours")
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        assert ec.last_attempt_at(cur) > ec.latest_vintage(cur).fetched_at


# ---------------------------------------------------------------------------
# The current series against the months as first stored
# ---------------------------------------------------------------------------


def _flows(rows):
    return ({m: float(v[0]) for m, v in rows.items()},
            {m: float(v[1]) for m, v in rows.items()})


def test_drift_by_year_reproduces_the_measurement_of_16_december_2026():
    cur_imp, cur_exp = _flows(cx.current_rows())
    sto_imp, sto_exp = _flows(cx.stored_rows())
    imports = {r["year"]: r for r in ec.drift_by_year(cur_imp, sto_imp)}
    # 2019 to 2022: nothing has moved (a one-euro rounding gap is not a revision).
    assert [imports[y]["differing"] for y in (2019, 2020, 2021, 2022)] == [0, 0, 0, 0]
    assert imports[2023]["min_pct"] == pytest.approx(0.0032, abs=5e-5)
    assert imports[2023]["max_pct"] == pytest.approx(0.0095, abs=5e-5)
    assert imports[2024]["total_pct"] == pytest.approx(0.0112, abs=5e-5)
    assert imports[2025]["months"] == 12 and imports[2025]["differing"] == 12
    assert imports[2025]["min_pct"] == pytest.approx(0.0304, abs=5e-5)
    assert imports[2025]["max_pct"] == pytest.approx(0.0454, abs=5e-5)
    assert imports[2025]["total_pct"] == pytest.approx(0.0363, abs=5e-5)
    assert imports[2026]["months"] == 10 and imports[2026]["differing"] == 9
    assert imports[2026]["max_pct"] == pytest.approx(0.0599, abs=5e-5)
    exports = {r["year"]: r for r in ec.drift_by_year(cur_exp, sto_exp)}
    assert max(abs(exports[y][k]) for y in exports for k in ("min_pct", "max_pct")) \
        == pytest.approx(0.0145, abs=5e-5)         # August 2026
    assert abs(exports[2025]["total_pct"]) < 0.0001


def test_drift_lines_read_plainly():
    cur_imp, _ = _flows(cx.current_rows())
    sto_imp, _ = _flows(cx.stored_rows())
    lines = ec.format_drift("import", ec.drift_by_year(cur_imp, sto_imp))
    assert lines[0] == ("  EU-27 imports, China alone: Eurostat's current figure "
                        "against the month as Meridian stored it")
    assert lines[1] == "    2019: 12 month(s), all equal"
    assert lines[7] == ("    2025: 12 month(s), 12 differ; +3.04% to +4.54% by month, "
                        "+3.63% on the year's total")
    assert lines[8] == ("    2026: 10 month(s), 9 differ; 0.00% to +5.99% by month, "
                        "+2.93% on the year's total")
    assert ec.format_drift("export", [])[1] == "    no month is held in both"


def test_only_months_both_hold_are_compared():
    current = {date(2026, 9, 1): 110.0, OCT: 100.0, date(2026, 11, 1): 90.0}
    stored = {date(2026, 8, 1): 50.0, date(2026, 9, 1): 100.0, OCT: 100.0}
    (row,) = ec.drift_by_year(current, stored)
    assert row == {"year": 2026, "months": 2, "differing": 1, "min_pct": 0.0,
                   "max_pct": pytest.approx(0.10), "total_pct": pytest.approx(0.05)}
