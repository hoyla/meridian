"""Read-only inventory of a Meridian database.

Prints what the database holds that the release pages depend on: releases by
source and section, GACC publication dates that look wrong, findings by
subkind, the GACC unit constraint as installed, exchange rates, scrape runs
by status, stored pages with no parser, GACC observations by shape, and the
latest China-EU mirror gaps.

It runs SELECT statements only, on a connection opened read-only, and
changes nothing. Each statement is stopped by Postgres after
STATEMENT_TIMEOUT and reported as FAILED, and each table is printed as soon
as it is read, so a slow statement can neither run on unnoticed nor hide
which one it is. (The first version of query 11 had neither guard: on the
production database on 2026-12-16 it ran for 25 minutes on one core, because
its correlated subquery was evaluated per row of `observations`, and had to
be cancelled by hand.) Run it through scripts/readonly_dry_run.sh, or
directly:

    DATABASE_URL=... python scripts/readonly_inventory.py
"""
import os

import psycopg2

STATEMENT_TIMEOUT = "60s"

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.set_session(readonly=True, autocommit=True)
cur = conn.cursor()
# A session setting, not a write: allowed on a read-only connection.
cur.execute("SET statement_timeout = %s", (STATEMENT_TIMEOUT,))


def show(title, sql):
    print(f"\n-- {title}", flush=True)
    try:
        cur.execute(sql)
    except Exception as e:  # report and carry on with the next query
        print(f"FAILED: {type(e).__name__}: {str(e).strip().splitlines()[0]}", flush=True)
        return
    print(" | ".join(d[0] for d in cur.description))
    rows = cur.fetchall()
    for row in rows:
        print(" | ".join("" if v is None else str(v) for v in row))
    print(f"({len(rows)} rows)", flush=True)


show("1. session is read-only", "SHOW transaction_read_only")
show("1b. statement timeout in force", "SHOW statement_timeout")

show("2. releases held, by source",
     """SELECT source, count(*) AS releases, min(period) AS first_period,
               max(period) AS last_period
          FROM releases GROUP BY 1 ORDER BY 1""")

show("3. GACC releases by section, currency, kind and unit",
     """SELECT section_number, currency, release_kind, unit, count(*) AS releases,
               min(period) AS first_period, max(period) AS last_period
          FROM releases WHERE source = 'gacc'
         GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4""")

show("4. GACC stored publication dates, by year of the period",
     """SELECT extract(year FROM period)::int AS year, count(*) AS releases,
               count(*) FILTER (WHERE publication_date IS NULL) AS no_date,
               count(*) FILTER (WHERE publication_date < period + interval '1 month')
                   AS before_month_end,
               count(*) FILTER (WHERE publication_date > period + interval '120 days')
                   AS over_120_days_late
          FROM releases WHERE source = 'gacc'
         GROUP BY 1 ORDER BY 1""")

show("5. GACC stored publication dates that look wrong (first 20)",
     """SELECT id, section_number, currency, period, publication_date,
               left(coalesce(title, ''), 70) AS title
          FROM releases
         WHERE source = 'gacc'
           AND (publication_date < period + interval '1 month'
                OR publication_date > period + interval '120 days')
         ORDER BY period, section_number, currency LIMIT 20""")

show("6. findings by kind and subkind",
     """SELECT kind, subkind,
               count(*) FILTER (WHERE superseded_at IS NULL) AS live,
               count(*) AS all_versions
          FROM findings GROUP BY 1, 2 ORDER BY 1, 2""")

show("7. the GACC unit constraint as installed",
     """SELECT pg_get_constraintdef(oid) AS definition
          FROM pg_constraint WHERE conname = 'releases_gacc_unit_consistent'""")

show("8. exchange rates held",
     """SELECT currency_from, currency_to, rate_source, count(*) AS rates,
               min(rate_date) AS first_date, max(rate_date) AS last_date
          FROM fx_rates GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""")

show("9. GACC scrape runs by status",
     """SELECT status, count(*) AS runs, count(DISTINCT source_url) AS urls,
               min(started_at)::date AS first_run, max(started_at)::date AS last_run
          FROM scrape_runs WHERE source_url LIKE '%customs.gov.cn%'
         GROUP BY 1 ORDER BY 1""")

show("10. GACC pages with a stored snapshot but no parser, by year fetched",
     """SELECT extract(year FROM s.fetched_at)::int AS fetched_year,
               count(DISTINCT s.url) AS urls, count(*) AS snapshots
          FROM source_snapshots s JOIN scrape_runs r ON r.id = s.scrape_run_id
         WHERE r.status = 'no_parser' AND s.url LIKE '%customs.gov.cn%'
         GROUP BY 1 ORDER BY 1""")

# The GACC releases are picked first (a few hundred rows) and their
# observations reached through idx_obs_release, so the statement never walks
# the Eurostat and HMRC rows that make up most of `observations`. Rows of
# every stored version are counted: picking the latest version per cell needs
# a per-row lookup, which is what made the first version of this query run
# away.
show("11. GACC observation rows (all stored versions) by section, currency, period kind and flow",
     """WITH g AS MATERIALIZED (
            SELECT id, section_number, currency, period
              FROM releases WHERE source = 'gacc')
        SELECT g.section_number, g.currency, o.period_kind, o.flow,
               count(*) AS observation_rows, count(DISTINCT g.period) AS periods,
               min(g.period) AS first_period, max(g.period) AS last_period,
               max(o.version_seen) AS highest_version
          FROM g JOIN observations o ON o.release_id = g.id
         GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4""")

show("12. China-EU mirror gap, live findings, latest 14 months",
     """SELECT detail->'fx'->>'rate_date' AS month,
               round((detail->'gacc'->>'value_eur_converted')::numeric / 1e9, 2)
                   AS gacc_exports_eur_bn,
               round((detail->'eurostat'->>'total_eur')::numeric / 1e9, 2)
                   AS eurostat_imports_eur_bn,
               round((detail->>'gap_pct')::numeric * 100, 1) AS gap_pct_of_larger,
               id AS finding_id
          FROM findings
         WHERE superseded_at IS NULL AND subkind = 'mirror_gap'
           AND detail->'aggregate'->>'kind' = 'eu_bloc'
         ORDER BY detail->'fx'->>'rate_date' DESC LIMIT 14""")

show("13. GACC by-country months where one currency's release is missing or holds under half the other's rows",
     """WITH g AS MATERIALIZED (
            SELECT id, currency, period FROM releases
             WHERE source = 'gacc' AND section_number = 4),
        n AS (
            SELECT g.period, g.currency, count(DISTINCT g.id) AS releases,
                   count(o.id) AS observation_rows
              FROM g LEFT JOIN observations o ON o.release_id = g.id
             GROUP BY 1, 2),
        m AS (
            SELECT period,
                   coalesce(max(releases) FILTER (WHERE currency = 'USD'), 0) AS usd_releases,
                   coalesce(max(observation_rows) FILTER (WHERE currency = 'USD'), 0) AS usd_rows,
                   coalesce(max(releases) FILTER (WHERE currency = 'CNY'), 0) AS cny_releases,
                   coalesce(max(observation_rows) FILTER (WHERE currency = 'CNY'), 0) AS cny_rows
              FROM n GROUP BY 1)
        SELECT * FROM m
         WHERE usd_releases <> cny_releases
            OR usd_rows * 2 < cny_rows OR cny_rows * 2 < usd_rows
         ORDER BY period LIMIT 40""")

show("14. every GACC release held for a month where one currency's by-country table is missing",
     """WITH s4 AS (
            SELECT period,
                   count(*) FILTER (WHERE currency = 'USD') AS usd,
                   count(*) FILTER (WHERE currency = 'CNY') AS cny
              FROM releases WHERE source = 'gacc' AND section_number = 4
             GROUP BY 1)
        SELECT r.period, r.section_number, r.currency, r.release_kind, r.unit,
               r.publication_date, r.id, r.source_url
          FROM releases r JOIN s4 ON s4.period = r.period
         WHERE r.source = 'gacc' AND (s4.usd = 0 OR s4.cny = 0)
         ORDER BY r.period, r.section_number, r.currency LIMIT 60""")

show("15. GACC scrape runs refused for a currency and unit that disagree (latest 10)",
     """SELECT id, started_at::date AS run_date, status, source_url,
               left(coalesce(error_message, ''), 160) AS error
          FROM scrape_runs
         WHERE source_url LIKE '%customs.gov.cn%'
           AND status = 'failed'
           AND (error_message ILIKE '%unit%' OR error_message ILIKE '%currency%')
         ORDER BY started_at DESC LIMIT 10""")

conn.close()
