# Eurostat current-totals fixtures: provenance

Three files. Together they let the tests reproduce, with no network and no
database, the difference between Eurostat's current figures and the months as
Meridian first stored them. The measurement and what follows from it are in
`dev_notes/2026-12-16-comparative-facts-and-published-figures.md`.

## `eurostat_comext_eu27_cn_hk_mo_totals_since_2026_07.json`

A real response from Eurostat's Comext data service (JSON-stat 2.0), dataset
DS-045409, read on 2026-12-16. Eurostat's own update stamp on it is
`2026-12-16T11:00:00+0100`.

- Request: the one `eurostat_current.series_url()` builds, except that it
  starts at July 2026 instead of January 2019, to keep the fixture small:
  `https://ec.europa.eu/eurostat/api/comext/dissemination/statistics/1.0/data/ds-045409?format=JSON&freq=M&reporter=EU27_2020&partner=CN&partner=HK&partner=MO&product=TOTAL&flow=1&flow=2&indicators=VALUE_IN_EUROS&sinceTimePeriod=2026-07`
- Read through a web-extraction connector, because the machine the work was
  done on cannot reach `ec.europa.eu` directly. The file is the JSON as that
  connector returned it. It was not fetched by `api_client`, so it is not
  guaranteed byte-identical to what Eurostat's server sends: key order and
  whitespace may differ. The parser tests do not depend on either.
- What it shows that shaped the parser: `value` is sparse (a cell with no
  figure is absent, not zero); the time dimension lists November and December
  2026 with no values (`extension.positions-with-no-data.time` is `[4, 5]`);
  repeated `partner` and `flow` parameters return all the values asked for in
  one response.

Six months is fewer than `eurostat_current.MIN_MONTHS`, so tests that parse
this file pass a lower minimum or extend it; the production minimum is tested
separately.

## `eu27_cn_only_monthly_current_2026-12-16.json`

EU-27 imports from and exports to China alone, monthly, January 2019 to
October 2026, as Eurostat published them on 2026-12-16 (the same update
stamp). 94 months.

- Read from the same data service on 2026-12-16 in two requests, both for
  partner `CN` only: `sinceTimePeriod=2019-01&untilTimePeriod=2024-12` and
  `sinceTimePeriod=2025-01&untilTimePeriod=2026-10`. The two URLs are in the
  file's `read_from`.
- Transcribed from the two responses into `[period, import_eur, export_eur]`
  rows. It is a transcription, not a raw response. Its July to October 2026
  values equal the raw response above, cell for cell, which is the check on
  the transcription that a test repeats.

## `eu27_cn_only_monthly_2019_2026.json`

The same 94 months as Meridian first stored them: the sum of Eurostat's
all-goods rows (product `000TOTAL`) over the EU-27 reporters, each month read
once from that month's bulk file.

- Extracted from sheet `trade_balance` of `04_Data.xlsx` in the export bundle
  `2026-12-16-0934` (subkind `trade_balance_cn_only`, `monthly_series`).
- Rounded to the euro in the workbook, so a month Eurostat has not revised
  can differ from the current figure by one euro (February 2019 imports:
  28,334,195,682 here, 28,334,195,681 current).

## What the pair shows

Current against stored, by month, for imports: 2019 to 2022 equal; 2023 +0.32%
to +0.95%; 2024 +0.94% to +1.42%; 2025 +3.04% to +4.54%; January to September
2026 +0.62% to +5.99%; October 2026 equal (the month had just been
published). On each year's total: 2023 +0.57%, 2024 +1.12%, 2025 +3.63%,
January to October 2026 +2.93%. Exports differ by less than 0.5% in every
month to the end of 2025 and by -0.31% to +1.45% in 2026 (the widest is
August 2026). `python scrape.py --eurostat-current-totals --dry-run` prints
the same table from a live database.

For October 2026 the stored months give imports up 19.2% on a year earlier.
The current series gives 14.8%, which is the rate in Eurostat's release of
2026-12-16 (euro indicators release `6-16122026-ap`, China row: imports 58.5,
+14.8%; exports 16.3, -2.7%; balance -42.2).

The cause of the upward revisions is not established. Eurostat's release
says only that the figures are provisional.
