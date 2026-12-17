"""Shared test fixtures.

We use a live Postgres test database (no mocking) — same approach as fuel-finder.
Set GACC_TEST_DATABASE_URL in the environment to point at a throwaway DB.
"""

import os

import psycopg2
import pytest


@pytest.fixture(scope="session")
def test_db_url() -> str:
    url = os.environ.get("GACC_TEST_DATABASE_URL")
    if not url:
        pytest.skip("GACC_TEST_DATABASE_URL not set; skipping DB-backed tests")
    return url


def _truncate_all(conn) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            "TRUNCATE TABLE findings_emit_log, llm_rejection_log, "
            "periodic_run_log, findings, observations, source_snapshots, "
            "eurostat_raw_rows, eurostat_world_aggregates, hmrc_raw_rows, "
            "brief_runs, scrape_runs, routine_check_log, releases, "
            "notification_sends, eurostat_series_vintage_rows, "
            "eurostat_series_vintages "
            "RESTART IDENTITY CASCADE"
        )


@pytest.fixture
def db_conn(test_db_url):
    """A fresh connection to the test DB, truncated before yielding."""
    conn = psycopg2.connect(test_db_url)
    _truncate_all(conn)
    yield conn
    conn.close()


@pytest.fixture
def clean_db(test_db_url, monkeypatch):
    """For tests that call db.py functions (which read DATABASE_URL at runtime)."""
    monkeypatch.setenv("DATABASE_URL", test_db_url)
    conn = psycopg2.connect(test_db_url)
    _truncate_all(conn)
    conn.close()
    yield


@pytest.fixture(autouse=True)
def _no_live_comext_read(monkeypatch):
    """No test reads Eurostat's Comext data service.

    The read of Eurostat's current series (eurostat_current.py) is wired
    into both export cycles, so a test of those could reach the network
    without meaning to. A test that exercises the read serves a response by
    patching `api_client.fetch` itself, which replaces this guard.
    `pytest.fail` is used because it is not an `Exception`: the read's own
    error handling logs and swallows those."""
    import api_client

    real = api_client.fetch

    def guarded(url, *args, **kwargs):
        if "ec.europa.eu/eurostat/api/comext" in str(url):
            pytest.fail("a test tried to read Eurostat's Comext data service; "
                        "patch api_client.fetch to serve a response")
        return real(url, *args, **kwargs)

    monkeypatch.setattr(api_client, "fetch", guarded)
