"""Tests for the drop-day harvest path: the bookmarklet payload →
`gacc_cn.ingest_harvest` (2026-12-09, option A of
dev_notes/2026-12-09-gacc-chinese-access-options-review.md).

The xls fixture is the real June 2026 CN Express by-country CNY table used
elsewhere in the suite; ids and article URLs are shaped like real ones.
"""
from __future__ import annotations

import hashlib
import shutil
import subprocess
from datetime import date
from pathlib import Path
from urllib.parse import unquote

import psycopg2
import pytest

import api_client
import gacc_cn

FIXTURES = Path(__file__).parent / "fixtures"
JUN_CNY_XLS = (FIXTURES / "release_cn_section4_by_country_jun2026_cny.xls").read_bytes()

ARTICLE_URL = "http://tjs.customs.gov.cn/tjs/2026-07/14/article_2026071409284366427.html"
ATTACHMENT_ID = "2026071409284388537"
S4_CNY_JUN = "（4）2026年6月进出口商品主要国别（地区）总值表（人民币值）"
S4_USD_JUN = "（4）2026年6月进出口商品主要国别（地区）总值表（美元值）"


def _payload(*articles: dict) -> dict:
    return {"kind": gacc_cn.HARVEST_PAYLOAD_KIND, "version": 1,
            "page_url": gacc_cn.CN_EXPRESS_INDEX_URL,
            "harvested_at": "2026-12-08T07:01:00Z", "articles": list(articles)}


def _fetch_xls(fetched: list[str], content: bytes = JUN_CNY_XLS):
    def _fetch(url, **kwargs):
        fetched.append(url)
        return api_client.FetchResult(
            url=url, status_code=200, content_type="application/vnd.ms-excel",
            content=content, sha256=hashlib.sha256(content).hexdigest())
    return _fetch


def test_harvest_ingests_the_table_its_title_names(clean_db, test_db_url):
    fetched: list[str] = []
    results = gacc_cn.ingest_harvest(
        _payload({"url": ARTICLE_URL, "title": S4_CNY_JUN,
                  "attachment_id": ATTACHMENT_ID}),
        fetch=_fetch_xls(fetched))
    assert [r.status for r in results] == ["ingested"]
    assert fetched == [gacc_cn.attachment_url_from_id(ATTACHMENT_ID)]
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT source_url FROM releases WHERE source='gacc' "
                    "AND section_number=4 AND currency='CNY' AND period=%s",
                    (date(2026, 6, 1),))
        assert cur.fetchone()[0] == ARTICLE_URL

    # Re-running the same payload is a no-op: the DB dedup stops it before
    # any fetch (principle 5).
    fetched.clear()
    again = gacc_cn.ingest_harvest(
        _payload({"url": ARTICLE_URL, "title": S4_CNY_JUN,
                  "attachment_id": ATTACHMENT_ID}),
        fetch=_fetch_xls(fetched))
    assert [r.status for r in again] == ["already_held"]
    assert fetched == []


def test_harvest_refuses_an_id_paired_with_the_wrong_article(clean_db, test_db_url):
    # The title says USD, the bytes are the CNY table: recording this article
    # as the provenance of that xls would be wrong, so nothing is written.
    results = gacc_cn.ingest_harvest(
        _payload({"url": ARTICLE_URL, "title": S4_USD_JUN,
                  "attachment_id": ATTACHMENT_ID}),
        fetch=_fetch_xls([]))
    assert results[0].status == "failed"
    assert "mismatch" in results[0].detail
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM releases")
        assert cur.fetchone()[0] == 0


def test_harvest_skips_tables_meridian_does_not_ingest(clean_db):
    fetched: list[str] = []
    results = gacc_cn.ingest_harvest(
        _payload(
            {"url": ARTICLE_URL, "title": "（1）2026年6月进出口商品总值表",
             "attachment_id": ATTACHMENT_ID},
            {"url": "http://example.com/x.html", "title": S4_CNY_JUN,
             "attachment_id": ATTACHMENT_ID},
            {"url": ARTICLE_URL,
             "title": "（5）2026年1至2月进出口商品主要国别（地区）总值表（人民币值）",
             "attachment_id": ATTACHMENT_ID}),
        fetch=_fetch_xls(fetched))
    assert [r.status for r in results] == ["skipped"] * 3
    assert fetched == []


def test_harvest_reports_a_missing_id_and_carries_on(clean_db):
    fetched: list[str] = []
    results = gacc_cn.ingest_harvest(
        _payload(
            {"url": ARTICLE_URL, "title": S4_USD_JUN, "attachment_id": None,
             "error": "no id within 45s"},
            {"url": ARTICLE_URL, "title": S4_CNY_JUN,
             "attachment_id": ATTACHMENT_ID}),
        fetch=_fetch_xls(fetched))
    assert [r.status for r in results] == ["failed", "ingested"]
    assert results[0].detail == "no id within 45s"


def test_harvest_dry_run_writes_nothing(clean_db, test_db_url):
    results = gacc_cn.ingest_harvest(
        _payload({"url": ARTICLE_URL, "title": S4_CNY_JUN,
                  "attachment_id": ATTACHMENT_ID}),
        dry_run=True, fetch=_fetch_xls([]))
    assert [r.status for r in results] == ["dry_run"]
    with psycopg2.connect(test_db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM releases")
        assert cur.fetchone()[0] == 0


def test_harvest_rejects_something_that_is_not_a_payload():
    with pytest.raises(ValueError):
        gacc_cn.ingest_harvest({"articles": []})


def test_format_harvest_results_summarises_by_status():
    out = gacc_cn.format_harvest_results([
        gacc_cn.HarvestItemResult(url="u", title="t1", attachment_id="1",
                                  status="ingested", detail="release id 7"),
        gacc_cn.HarvestItemResult(url="u", title="t2", attachment_id=None,
                                  status="failed", detail="no id")])
    assert "1 failed, 1 ingested" in out


def test_bookmarklet_url_is_the_script_verbatim():
    url = gacc_cn.bookmarklet_url()
    assert url.startswith("javascript:")
    source = Path(gacc_cn.BOOKMARKLET_PATH).read_text(encoding="utf-8")
    assert unquote(url[len("javascript:"):]) == source
    # The payload kind the script emits must be the one Python accepts.
    assert gacc_cn.HARVEST_PAYLOAD_KIND in source


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_bookmarklet_script_parses():
    subprocess.run(["node", "--check", gacc_cn.BOOKMARKLET_PATH], check=True)
