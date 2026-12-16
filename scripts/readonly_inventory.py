"""Read-only inventory of a Meridian database.

Prints what the database holds that the release pages depend on: releases by
source and section, GACC publication dates that look wrong, findings by
subkind, the GACC unit constraint as installed, exchange rates, scrape runs
by status, stored pages with no parser, GACC observations by shape, and the
latest China-EU mirror gaps.

It runs SELECT statements only, on a connection opened read-only, and
changes nothing. Run it through scripts/readonly_dry_run.sh, or directly:

    DATABASE_URL=... python scripts/readonly_inventory.py
"""
import os

import psycopg2

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.set_session(readonly=True, autocommit=True)
cur = conn.cursor()


def show(title, sql):
    print(f"\n-- {title}")
    try:
        cur.execute(sql)
    except Exception as e:  # report and carry on with the next query
        print(f"FAILED: {type(e).__name__}: {str(e).strip().splitlines()[0]}")
        return
    print(" | ".join(d[0] for d in cur.description))
    rows = cur.fetchall()
    for row in rows:
        print(" | ".join("" if v is None else str(v) for v in row))
    print(f"({len(rows)} rows)")


show("1. session is read-only", "SHOW transaction_read_only")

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

show("11. GACC observations by section, currency, period kind and flow",
     """SELECT rel.section_number, rel.currency, o.period_kind, o.flow,
               count(*) AS observations, count(DISTINCT rel.period) AS periods,
               min(rel.period) AS first_period, max(rel.period) AS last_period
          FROM observations o JOIN releases rel ON rel.id = o.release_id
         WHERE rel.source = 'gacc' AND o.version_seen = (
               SELECT max(o2.version_seen) FROM observations o2
                WHERE o2.release_id = o.release_id)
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

conn.close()
