-- 2026-12-16b: register the caveat codes carried by comparative_facts findings
-- so the Method tab and the per-finding provenance can explain them.
-- Data only, idempotent (ON CONFLICT DO NOTHING). Apply by hand:
--
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
--     -f migrations/2026-12-16b-comparative-facts-caveats.sql
--
-- Background: dev_notes/2026-12-16-comparative-facts-and-published-figures.md

INSERT INTO caveats (code, summary, detail, applies_to) VALUES
  ('first_print',
   'Compared on first-release figures; later revisions by the source are not applied',
   'Comparative facts (the highest since, runs of rises, running totals against a record year) are computed on each month as Meridian first stored it. GACC''s preliminary figures and Eurostat''s and HMRC''s first releases are all revised afterwards, and Meridian reads each month once. A record or a rate on first-release figures can therefore differ a little from the same claim on the source''s current series. Editorial implication: word a record as ''on first-release figures'' or check the source''s current series before printing it; where the source prints its own growth rate, that printed rate is shown beside the computed one and is the figure to quote.',
   ARRAY['comparative_facts']),
  ('gacc_eu_series_starts_2020_03',
   'GACC''s EU series is read from March 2020, the first month without the UK',
   'GACC states: ''From February 1, 2020, the EU trade value does not include UK data, with adjustment made in year-on-year data thereof.'' Its 2019 EU rows include the UK, and the combined January-February 2020 figure straddles the change. The comparative-facts series for the EU therefore starts in March 2020 and full-year totals start in 2021. Editorial implication: ''the highest in data held'' for China''s trade with the EU means since March 2020, not since 2019.',
   ARRAY['comparative_facts']),
  ('uk_single_month_lumpy',
   'A single UK month can be moved by one-off shipments',
   'HMRC''s monthly UK-China totals are small enough for a single consignment of gold, aircraft or machinery to move them. In 2026 UK exports to China and imports from China both roughly trebled for two months on that basis. Editorial implication: check the commodity detail before reading a monthly high, low or broken run on a UK line as a change in the trend, and prefer the 12-month figure for the level.',
   ARRAY['comparative_facts'])
ON CONFLICT (code) DO NOTHING;
