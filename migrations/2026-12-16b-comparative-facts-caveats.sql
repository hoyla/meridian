-- 2026-12-16b: register the caveat codes carried by comparative_facts findings
-- so the Method tab and the per-finding provenance can explain them.
-- Data only, idempotent (ON CONFLICT DO NOTHING). Apply by hand:
--
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
--     -f migrations/2026-12-16b-comparative-facts-caveats.sql
--
-- Three of the codes say what footing a line's months are on:
--   first_print              GACC: each month from its own first release page
--   first_stored             Eurostat and HMRC months stored once and never re-read
--   eurostat_current_series  Eurostat's whole series as it publishes it on a named date
-- and comparisons_withheld marks a finding whose month is not on the same
-- footing as the months it would be compared with.
--
-- Background: dev_notes/2026-12-16-comparative-facts-and-published-figures.md

INSERT INTO caveats (code, summary, detail, applies_to) VALUES
  ('first_print',
   'Compared on GACC''s first-release figures; its later revisions are not applied',
   'Comparative facts on GACC lines (the highest since, runs of rises, running totals against a record year) compare each month as GACC first published it, read from that month''s own release page. GACC revises earlier months afterwards, and the growth rates it prints compare with its revised year-earlier figure. In the month checked the two differ by a tenth of a percentage point (November 2026 exports: 30.1% computed from first releases, 30.2% printed). Editorial implication: where GACC prints a growth rate, that printed rate is shown and is the figure to quote; a record on first-release figures is worded ''in first-release data held'', and a narrow one says so.',
   ARRAY['comparative_facts']),
  ('first_stored',
   'Compared on months as Meridian first stored them; the source has revised since',
   'Each month of this series was stored once, when Meridian first read it, and has not been read again, while the source goes on revising earlier months. For Eurostat the drift is measured and large: on 16 December 2026 its current figures for EU-27 imports from China stood 3% to 6% above the stored ones for 2025 and for January to July 2026, so comparisons on stored Eurostat months are withheld from the pages. For HMRC the drift has not been measured; the one printed rate checked matched (UK imports from China, October 2026, up 11%). Editorial implication: treat a rate, record or running total on first-stored months as Meridian''s arithmetic and not the source''s figure, and take the rate for publication from the source''s own release.',
   ARRAY['comparative_facts']),
  ('eurostat_current_series',
   'Computed on Eurostat''s current series, with earlier months as Eurostat has revised them',
   'These comparisons use the whole monthly series as Eurostat published it on the date named with the figure, read from its Comext data service and kept as a dated version. Earlier months are as Eurostat has revised them, which is the basis of the growth rates in Eurostat''s own release. The latest month is a first estimate set against revised months, and Eurostat''s first figures for imports from China have later been raised by several per cent: its release of 13 February 2026 gave December 2025 as 45.2bn euros, up 10.2%, and its series as published on 16 December 2026 gives 47.4bn, up 13.8%. A later version of the series can therefore change a rate, a record or a running total; each version read is kept, and each finding records how far Eurostat has moved the twelve months before its month. Editorial implication: give the date with the figure (''on Eurostat''s figures as published on ...''), call the latest month''s figure provisional, and do not treat a first rate as settled.',
   ARRAY['comparative_facts']),
  ('comparisons_withheld',
   'Only the month''s own figure is given; comparisons are withheld',
   'The finding holds the month''s figure, but its rate, records, runs and running totals are shown on no page, because the earlier months they would be compared with are not on the same footing as the month itself: either Eurostat''s current series has not been read, or it had not yet been updated with this month when the finding was computed. The comparisons computed on the stored months are kept in the finding for audit and marked as withheld. Editorial implication: take year-on-year rates from Eurostat''s release until the current series has been read.',
   ARRAY['comparative_facts']),
  ('gacc_eu_series_starts_2020_03',
   'GACC''s EU series is read from March 2020, the first month published on its own after the UK left it',
   'GACC states: ''From February 1, 2020, the EU trade value does not include UK data, with adjustment made in year-on-year data thereof.'' Its 2019 EU rows include the UK, and the combined January-February 2020 figure straddles the change. The comparative-facts series for the EU therefore starts in March 2020 and full-year totals start in 2021. Editorial implication: ''the highest in data held'' for China''s trade with the EU means since March 2020, not since 2019.',
   ARRAY['comparative_facts']),
  ('uk_single_month_lumpy',
   'A single UK month can be moved by one-off shipments',
   'HMRC''s monthly UK-China totals are small enough for a single consignment of gold, aircraft or machinery to move them. In 2026 UK exports to China and imports from China both roughly trebled for two months on that basis. Editorial implication: check the commodity detail before reading a monthly high, low or broken run on a UK line as a change in the trend, and prefer the 12-month figure for the level.',
   ARRAY['comparative_facts'])
ON CONFLICT (code) DO NOTHING;
