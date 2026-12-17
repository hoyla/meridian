# Comparative facts and published figures

*Written 2026-12-16 and 2026-12-17, with the work it describes. It records
what was built for the six "Now" items of the review of 15 December 2026
("Meridian: improving story-finding and presentation for reporters"), what
was measured along the way, which earlier rulings it reverses, and what is
left open. Code comments that say "see the dev note" mean this file.*

## The six items and where each landed

| # | Review item | Where it is |
|---|---|---|
| 1 | Comparative facts for every series held | `comparative_facts.py`; findings of subkind `comparative_facts` |
| 2 | Published figure first on the GACC page | `parse.py` (section 1), `release_brief.gacc_card_face`, `report_builder._gacc_apply_published` |
| 3 | The release in five lines at the top of both tabs | `release_brief.gacc_brief`, `release_brief.europe_brief` |
| 4 | Ranking by money and rarity, with fixed places | `release_brief.gacc_fixed`, `gacc_unusual`, `gacc_drivers`, `gacc_since_last`; rules printed by `method_guides()` |
| 5 | Release preview | `release_brief.build_preview`, `gacc_preview`, `europe_preview` |
| 6 | Coverage ledger | `reference/coverage_ledger/`, `scripts/coverage_ledger.py`, [`docs/coverage-ledger.md`](../docs/coverage-ledger.md) |

Two things were found that the review did not anticipate, and both changed
the design: Eurostat's revisions (section 6) and the question of when a GACC
month has "arrived" once its headline page is stored (section 3).

## 1. Rulings this work reverses

Both are in [`2026-07-05-gacc-update-page-design.md`](2026-07-05-gacc-update-page-design.md).

1. **"Change-shaped: growth rates carry the page; levels appear as facts
   within findings, never as headline faces" and "Levels de-emphasised
   page-wide."** Superseded for the cards and the five lines. Each card on
   the GACC page leads with the level GACC published, in dollars, with its
   rate beside it. Reason: the review compared the page with wire coverage of
   the November 2026 release, and every wire story led with a dollar level
   that the page did not show.
2. **Values shown as euro equivalents first** ("values EUR-equivalent at
   per-period rates, so growth rates won't exactly match GACC's published
   CNY/USD figures"). Superseded: the published currency comes first and the
   euro conversion second, each rate labelled with its basis, and a note
   states the conversion path. Reason: a reporter converting the wire's
   dollar figure could not reproduce the card, and a record in euros can come
   from the exchange rate alone.

What stands from that note: the China-perspective framing, the scope ruling
("China" is the mainland customs territory on the GACC page), the two-track
supersession, and **no per-day face on the GACC page**. Nothing in this work
adds one.

The single-period ruling of 15 July 2026 also stands. The Full briefing's
five lines are read at the briefing's own month; where HMRC's latest month
differs, the UK block of the preview names its own month.

The register in `docs/editorial-sources.md` is unchanged.

One further choice was left to the desk by the review: whether the Full
briefing leads with the single month. It does, by a switch,
`report_render_html._BRIEFING_LEAD_WITH_MONTH = True`. Set to `False` the
12-month cards come first and the five lines sit directly below them.

## 2. GACC's headline table (section 1)

GACC's release table 1, "China's Total Export & Import Values", had been
fetched and stored since the scraper began and never read: section 1 had no
parser, so each page ended as `no_parser`. It is the only place GACC prints
its own month-on-month and year-on-year rates for the world totals, and its
dollar edition is the figure wire services lead with.

**Looked at before writing the parser** (principle 6): the pages for June
2019, January-February 2020, July 2022, January-February 2024, December 2024,
December 2025, and April, June and November 2026.

**Shapes read.**
- The regular page: six columns (month, cumulative, month-on-month %,
  year-on-year % for the month, year-on-year % for the cumulative period).
- The combined January-February page: three columns (the two-month figure
  and its year-on-year rate). The two months are never split.
- January-February 2023 closes every table row with a zero-width empty cell.
  Trailing empty cells beyond the expected width are dropped, and the count
  is kept in the stored row. Found by the production check (section 7).

**What is stored.** One observation per row (total, export, import, balance)
per period kind (`monthly` and `ytd`, or `cumulative_jan_feb`), with no
partner and no commodity, so no existing analyser or page query picks the
rows up. The by-country table's own "Total" row holds the same quantity in
another unit, and the aggregate analysers select `partner_country = 'Total'`
with no section filter, so a second "Total" here would have been summed into
theirs. GACC's printed rates are kept in `source_row` beside the value.
Nothing is derived at parse time.

**The parser refuses rather than guesses.** An unrecognised header order, a
row of the wrong width, a non-numeric value, a missing unit row, or two
tables on the page that disagree all yield no observations. The header check
matters because the three printed rates are adjacent bare numbers: had GACC
reordered them, nothing in the data rows would show it.

**Floor check** (`parse.section1_floor_check`). The table obeys two
identities, so the check is arithmetic: exports + imports = total and
exports - imports = balance, each within 0.2 of the printed unit (every
figure is printed to one decimal: November 2026 gives 4,297.3 + 3,121.9 =
7,419.2 against a printed 7,419.1), and cumulative >= month for the gross
flows.

**Units.** Section 1 prints dollars in "USD 100 Million", not the "USD1
Million" of sections 4 to 6. The two scales differ by a factor of 100, so the
currency-unit rule is section-aware in `db.py`, `schema.sql` and
`migrations/2026-12-16-gacc-section1-unit-pair.sql`. The migration changes
one CHECK constraint and touches no rows.

**Before that migration is applied** nothing is stored wrongly, and three
places say what is missing. A dollar headline page met on a live walk is
refused at insert: the run is recorded `failed` with a message that names
the migration (`db.GaccSection1UnitNotMigrated`), and the page is retried at
each walk. Yuan headline pages are stored. The replay holds dollar headline
pages back (below). And `--periodic-run` prints a `WARNING:` line naming the
migration on every run until it is applied
(`scrape._gacc_headline_unit_warning`; `db.gacc_section1_usd_unit_accepted`
reads the constraint's definition from the catalogue, so the check is a read).

**Section 4.** GACC's printed cumulative year-on-year rates by partner are
kept in `source_row` from this change on. Stored rows are never rewritten, so
that history starts with the first release ingested after it.

**Replay.** `python scrape.py --gacc-replay-snapshots` re-parses stored
pages whose latest terminal state is `no_parser`, with no request to GACC. It
parses every page first and persists in order of section, currency, period,
publication date, first fetch and URL, so that a later-published second page
for a release is applied last and holds the highest `version_seen`. (The
order was URL order, which is UUID order and says nothing about recency.) It
prints an inventory by section and currency: months held, gaps inside the
span, pages that need a look. `--dry-run` prints the same and writes nothing.
A page that parses but fails the floor is counted and not persisted, and its
terminal state is left alone.

On a database whose unit constraint does not yet accept section 1's dollar
unit, the replay holds the dollar headline pages back. They are counted under
`needs_migration` and the inventory carries one `NOT STORED` line with their
span of months and the migration to apply. No run is started for them and
their terminal state is left alone, so the same command stores them once the
migration is in. A dry run reports the same, so it is seen before anything
is written. Without the hold each page would have failed at insert with a
stack trace and a `failed` run: about ninety of them, a page for each release
from January 2019 to November 2026. Found on 2026-12-17 by running the branch
against a database built from `main`'s schema (section 9), not from a failure.

**Publication dates.** Pages published up to early 2020 print the date as
MM/DD/YYYY. The parser tried YYYY/MM/DD and then DD/MM/YYYY, so those pages
got a wrong date when the day was 12 or less (07/12/2019, the June 2019
release of 12 July, was stored as 7 December) and none otherwise (01/14/2020
has no month 14). Evidence, each a date printed on a real page: 01/14/2020,
07/23/2019, 03/15/2019, 07/12/2019, 06/10/2019, 03/07/2020, 03/08/2018. The
parser now reads month-first. **Not done:** `releases.publication_date` rows
already stored for 2018 to early 2020 are untouched. Correcting them is an
update to stored rows and needs its own decision (store the corrected date
beside the original, as a new column, not over it).

**A refused headline page on a live walk** is recorded `failed` and retried
at each walk, and each walk reports a held-back release, as for the
by-country table. That is the intended contract. If GACC changes the table's
layout it will be noisy until the parser is updated.

## 3. When a GACC month has arrived

Storing headline pages creates `releases` rows for them, and eight places
read the newest month in `releases` as the sign that a month has arrived.
Had a headline page been stored a few minutes before the by-country table:

- the release-day poller (`release_calendar.poll_plan`) would have taken the
  month as arrived and gone quiet, leaving the by-country table to the next
  Routine fire;
- the reporter email, sent once per GACC month, would have gone out with the
  headline links alone;
- the GACC track would have run its new-period path against a page that
  still rendered the month before;
- the by-country table, when it came, would have been logged against the
  following month.

This was found by reading the callers on 2026-12-17, after the parser was
written, and not from a failure. No stored month shows whether GACC staggers
the two tables within a day; the fix does not depend on the answer.

**Rule** (`db.month_arrival_predicate`): for GACC, a month has arrived when a
table other than the headline totals is held. That is what "newest month"
meant while sections 4, 5 and 6 were the only ones parsed. It is applied in
the poller and probe (`scrape._latest_release_period`), the GACC track's
trigger (`briefing_pack.latest_gacc_period`), the reporter email, the
source-status table (latest month and gaps: a headline page must not fill a
gap in the by-country series), the run summary's forecast, the Briefing tab's
per-source vintage, the workbook cover, and the mirror-gap staleness check.

**A headline page is still new data.** A walk that stores one reports
`new_data`; where it is the only table held for the newest month the log
line says so ("for 2026-12 only the headline totals table is held so far: the
by-country table is still to come"). The GACC track's quiet-refresh test
(`latest_gacc_release_seen_at`) reads every section, so the page is rebuilt
with the headline figures whichever table arrives first. After the one-off
replay the next GACC cycle therefore runs one quiet refresh.

**Left as they were**, because they describe what is held: the release
counts and period ranges in the findings pack and on the Sources tab. They
include headline pages.

**Open.** The rule keeps the old behaviour, and the old behaviour has the
same weakness for the commodity tables: sections 5 or 6 arriving before
section 4 also count as arrival. A stricter rule would key on the table the
page anchors on (section 4, yuan). And a headline page arriving alone is the
moment the wires file; a headline-only early page would be a new product
decision, not a patch.

## 4. Comparative facts

A level or a rate is not a story until it is compared with something.
`comparative_facts.py` computes the comparisons for every monthly line held
and stores each set as a finding, so a "record" on a page cites the rows it
was computed from (the review's first guard: a figure computed at render time
would carry no citation).

**Lines.** Every GACC partner (exports, imports, balance) in the dollars and
yuan GACC published; the world line, enriched and cross-checked by the
headline table; EU-27 trade with China from Eurostat in euros; UK trade with
China from HMRC in sterling.

**One finding per line per month.** Natural key `(line key, YYYY-MM)`. The
detail holds, per currency: the level, the changes (on a year earlier, on the
previous month, over two years, 12 months against the 12 before, the
cumulative figure), the facts, and the window. Kinds of fact: `extreme` and
`rate_extreme` (highest or lowest since), `same_month_extreme` (the lowest
October), `streak` (a run, or a run broken), `count_above` (the Nth month
above a round number), `running_total` (the year so far against the record
year, and what the remaining months must add), `two_year` (a base effect).
Each finding also carries `next_release`: the thresholds the next figure
would have to pass.

**Value signature.** Besides the level, the rate and a digest of the claims,
it includes `inputs_digest`, a digest of every figure the finding can rest
on up to its month. A digest of the claims alone would leave a finding live
after an earlier month was revised without changing any claim's wording.
With the inputs in the signature a changed input makes a new version, and a
re-read that changes nothing confirms the existing one.

**Guards**, each with a test:

- *The window is stated in every claim.* GACC series start in January 2019;
  Eurostat and HMRC series are read from January 2019 (the roadmap records
  duplicate Eurostat rows for 2017 and 2018). A record on a window shorter
  than 36 months is neither worded as a record nor promoted.
- *The published currency first.* No record is claimed in euros. Euros appear
  on GACC lines as labelled context, with both conversion paths (through the
  yuan table and through the dollar table, at ECB monthly averages) where
  they differ.
- *Printed and computed rates side by side.* A comparison of rates uses one
  basis throughout: the source's printed rates only when every month in the
  window has one, otherwise rates computed from the stored figures.
- *A combined January-February figure is never split.* In an all-months
  comparison it is compared as its two-month mean, which can prove that a
  later month did not beat it (the larger of two numbers is at least their
  mean) and never that it did. Where the two months together are no higher
  than the month in question, no month inside can be higher, so the block
  does not qualify a "highest since" (for flows; no such bound exists for
  lows). Where the mean does not settle a comparison, the block is listed as
  not comparable month by month.
- *GACC's EU series starts in March 2020.* GACC states that from 1 February
  2020 its EU figures exclude the UK; the combined January-February 2020
  figure straddles the change. Full-year totals start in 2021.
- *Disagreement withholds.* Where GACC's headline and by-country tables
  disagree about a month beyond rounding, that currency is withheld for the
  month. The drawer prints both figures.
- *Footing.* Every finding says what its months are (section 6).
- *Ties.* A month equal to the previous high or low is "equal to the
  highest ... (matching June 2023)", its rarity is measured to the most
  recent month at that level, and a level reached a few months earlier is not
  stored as rare.
- *Narrow margins.* A record that beats the previous one by under 0.5% is
  worded as narrow and prints both figures at the first precision that tells
  them apart. Production, November 2026: China's surplus with the EU read
  "$34.8bn, the largest ...; the previous high was a surplus of $34.8bn". For
  EU-27 lines the margin is 1.5% (section 6).
- *Months not held are named.* A run cut short by a comparison that cannot
  be made is a floor ("at least the sixth in a row"). June 2025 is not held
  in dollars in production, so every dollar line's run restarted in July
  2026.
- *Wording is a rank or a date*, never a z-score.

**Older spellings.** Five 2019 partner spellings found unattached in
production are read as older spellings of their lines (the UK, Germany,
Vietnam, Brazil, South Africa): `GACC_LABEL_HISTORY`.

**Caveat codes** added by `migrations/2026-12-16b-comparative-facts-caveats.sql`
(data only, idempotent): `first_print`, `first_stored`,
`eurostat_current_series`, `comparisons_withheld`,
`gacc_eu_series_starts_2020_03`, `uk_single_month_lumpy`. `caveat_codes` is
an unenforced array, so findings store without the migration; the Method tab
cannot explain the codes until it is applied.

## 5. Calibration

The thresholds are storage and promotion rules, not statistical tests.
`python scrape.py --analyse comparative-facts --facts-dry-run --facts-anchors
12` counts what they produce and writes nothing; `python scrape.py
--brief-dry-run` adds two tables (how long the unusual list would be under
other value floors and spans; every GACC partner held and how the rules treat
it).

| Constant | Value | Evidence |
|---|---|---|
| `MIN_STORE_SPAN_MONTHS` | 12 | An extreme is stored once it is the highest or lowest for a year. |
| `NOTABLE_SPAN_MONTHS` | 24 | Eligible for the top of a page. |
| `MIN_WINDOW_FOR_RECORD_MONTHS` | 36 | Guards a false record from a short window. |
| `NOTABLE_STREAK_PERIODS`, `NOTABLE_BREAK_AFTER` | 6 | Three was tried first. On the Eurostat and HMRC series of the bundle of 16 December 2026 it made a run notable on most lines in most months: 70 of 205 notable facts over twelve releases. |
| `RUNNING_TOTAL_NOTABLE_SHARE` | 0.9 | Of the record year. |
| `RUNNING_TOTAL_PACE_MONTHS_LEFT` | 3 | The on-pace test fired from January ("17% of the record; the remaining 10 months need more than ..."), which reads as a forecast. It applies only with three months or fewer left. |
| `NARROW_RECORD_MARGIN` | 0.005 | The $34.8bn case above. |
| `NARROW_RECORD_MARGIN_REVISED_SERIES` | 0.015 | Measured on 16 December 2026, about two months after Eurostat first published August 2026: it had moved that month by 1.4% (imports) and 1.5% (exports). |
| `VALUE_FLOOR_EUR_12M` | €10bn | Carried over from the previous standout rule. |
| `UNUSUAL_CAP`, `UNUSUAL_REST_CAP` | 6, 12 | Production, 24 months to November 2026: between 0 and 27 partner lines qualified in a month, and 13 or more in most months of 2026. |
| `DRIVERS_AGAINST_MIN_SHARE` | 0.02 | Production, November 2026: "exports to Australia fell by $142m" beside a $99.4bn rise. |

**What the production counts mean for the unusual list.** In a strong month
most partners set highs, so a list of six rarest lines is a sample of many
and says little about any one. The response was to say so on the page
instead of tuning the floor: the list states how many lines qualified and
how they divide between up and down, keeps its last place for the rarest
line that moved against the others, and folds the rest. Whether a higher
floor or a longer span would serve the desk better is an editorial question
the sensitivity table is there to inform. It has not been decided, and the
floor and span have not been changed on GACC evidence.

## 6. Eurostat's revisions

### What was measured

Meridian reads each Eurostat month once, from that month's bulk file, and
never reads it again. Eurostat goes on revising. On 2026-12-16 Eurostat's
current monthly series for EU-27 trade with China (Comext data service,
dataset DS-045409, reporter EU27_2020, partner CN, product TOTAL, flows 1 and
2, VALUE_IN_EUROS; update stamp `2026-12-16T11:00:00+0100`) was compared with
what Meridian had stored (the sum of `000TOTAL` rows over the EU-27
reporters). The stored total equals Eurostat's to the euro wherever Eurostat
has not revised, which confirms that the two are the same quantity.

Current against stored, by month:

| Year | Imports from China | Exports to China |
|---|---|---|
| 2019 to 2022 | equal | equal (one month of 2020 +0.33%) |
| 2023 | +0.32% to +0.95% | -0.20% to -0.02% |
| 2024 | +0.94% to +1.42% | within 0.01% |
| 2025 | +3.04% to +4.54% | -0.38% to +0.47% |
| January to July 2026 | +3.17% to +5.99% | -0.31% to +1.01% |
| August 2026 | +1.38% | +1.45% |
| September 2026 | +0.62% | +0.86% |
| October 2026 | equal (first published that day) | equal |

On each year's import total: 2023 +0.57%, 2024 +1.12%, 2025 +3.63%, January
to October 2026 +2.93%. The EU-27 deficit with China for 2025 is €360.0bn on
the stored months and €380.3bn on the current series.

The two series are in `tests/fixtures/` with their provenance
(`eurostat_current_totals.PROVENANCE.md`), and `python scrape.py
--eurostat-current-totals --dry-run` prints the same comparison from a live
database.

### What it did to the page

For October 2026 the stored months gave imports up **19.2%** on a year
earlier, with a false "highest since September 2022". Eurostat's release of
16 December 2026 (euro indicators release `6-16122026-ap`; China row:
imports 58.5, +14.8%; exports 16.3, -2.7%; balance -42.2) prints **14.8%**.
Fed the current series, the comparative-facts engine reproduces Eurostat's
printed rates exactly: imports +14.8% (after +12.1% in September), exports
-2.7%, a deficit of €42.2bn, up 23.5%; January to October a deficit of
€367.8bn, 92% of the record year's €397.8bn (2022); 12 months of imports
€627.6bn, up 9.8%.

The page published on 16 December 2026, built before this work, gives
12-month imports from China alone as €608.96bn. Eurostat's current series
gives €627.6bn, 3.1% more.

**The cause is not established.** Eurostat's release says the figures are
provisional; its "Information on data" page says data are revised as member
states deliver. No documented cause was found for upward revisions of 3% to
6% to imports for 2025 and 2026. Do not assert one.

**Timing.** `dev_notes/history.md` (Phase 5.4 and 5.5) records that Eurostat
months from January 2017 to February 2026 were ingested in the clean-state
rebuild, whose archived migrations directory is dated 2026-05-09. On that
record the stored months to February 2026 are as read in May 2026, and
months from March 2026 are first reads. (The stored December 2025, €45.30bn,
fits: it sits between the €45.2bn Eurostat first printed in February 2026
and its current €47.35bn.) The same file (2026-06-22) records two
member-state months that were missing at first read and added later: a
stored month can also change when a late file is back-filled.

### The first-figure problem

Computing on the current series reproduces Eurostat's release. It also
inherits what Eurostat's release does: it sets a first figure for the latest
month against months that have since been revised.

Year-on-year change in imports from China, on three bases:

| Month | first / first | current / current | first figure / current year-earlier |
|---|---|---|---|
| January 2026 | +1.2% | +2.3% | -1.8% |
| February 2026 | +3.7% | +3.5% | +0.3% |
| March 2026 | +4.3% | +5.1% | +1.1% |
| April 2026 | +7.9% | +8.3% | +4.4% |
| May 2026 | +5.9% | +7.8% | +1.8% |
| June 2026 | +14.9% | +15.5% | +10.8% |
| July 2026 | +10.2% | +9.6% | +6.2% |
| August 2026 | +22.4% | +19.6% | +17.9% |
| September 2026 | +15.8% | +12.1% | +11.4% |
| October 2026 | +19.2% | +14.8% | +14.8% |

("First" is the figure as Meridian stored it; for January and February 2026
that is the figure as read in May 2026.) For months old enough to have been
revised, the first column is close to the second: a first figure compared
with a first figure gave about the rate that Eurostat's revised series gives
a year on. The third column, a first figure against a revised year-earlier
month, runs 3 to 6 points lower. For the three latest months the first
column is too high, because the year-earlier months in it are stale and the
latest months have not yet been revised.

Checked against Eurostat's own pages:

- Its release of 13 February 2026 (`6-13022026-bp`, read from a copy stored
  on 2026-10-04) gives the China row for December 2025 as "China 18.4 11.5%
  45.2 10.2% -26.8 -24.5": imports €45.2bn, up 10.2%. The series as published
  on 16 December 2026 gives €47.35bn, up 13.8%.
- Its release of 13 November 2026 printed September 2026 imports up 12.2%
  and a deficit of €41.7bn; the current series gives 12.1% and €42.0bn.

So for 2025 and 2026 a release-day rate for imports from China has
understated what Eurostat's own series shows months later. Whether October
2026's 14.8% will be revised up in the same way is not known, and the page
does not predict it. It says what was measured.

### What the code does

**Footing.** Every comparative-facts finding carries `detail.vintage`:

| Footing | Lines | Comparisons |
|---|---|---|
| `first_release` | GACC | shown. Each month is read from its own release page; GACC's later revisions are not applied. |
| `source_current` | EU-27, when Eurostat's current series has been read and reaches the month | shown, with the as-of date |
| `source_current`, month not reached | EU-27, on a release morning before the data service is updated | **withheld**: the month's figure only |
| `first_stored`, withheld | EU-27, when no version of the current series has been read | **withheld** |
| `first_stored` | UK (HMRC) | shown, marked as first stored; the drift has not been measured |

"Withheld" means no page shows a rate, a record, a run, a running total or a
threshold from the finding. They stay in the finding, marked, for audit. One
gate applies it (`release_brief.Fact.__init__`), so no sentence builder can
leak one. A withheld finding's drawer lists only the anchor month's source.

**The current series** (`eurostat_current.py`,
`migrations/2026-12-16c-eurostat-series-vintages.sql`). One request to the
Comext data service returns the whole monthly series for EU-27 trade with
China, Hong Kong and Macao (all goods, from January 2019). Every distinct
response is kept as a version: the raw bytes in `source_snapshots`, the
parsed cells in `eurostat_series_vintage_rows` under one
`eurostat_series_vintages` row with Eurostat's update stamp, the fetch time
and the content hash. Append-only; one version per content hash; a response
already held adds nothing. The stored monthly observations are untouched. A
response is refused unless China's lines carry at least 24 months for both
flows. Months the data service lists beyond the latest ingested monthly file
are ignored: the briefing's month is set by the file.

**Citations.** A finding on the current series cites that version's rows
(`detail.vintage.row_ids`) and, as `observation_ids`, the stored observations
behind the month and the month a year earlier, so the comparison with what
Meridian first stored can be drilled into.

**What the finding records about revisions.**
`detail.vintage.first_stored` holds, for the month, the month a year earlier
and the 12-month total, the stored and current figures; and under
`twelve_before`, for each of the twelve months before the anchor, how far
Eurostat has moved it. `first_stored_digest` (the stored figures for the 24
months to the anchor) is in the value signature, so a late file that changes
a stored month makes a new version of the finding.

**What the page says.** Under the Full briefing's five lines, a "First
figure" note. For October 2026 it reads:

> October 2026 is Eurostat's first figure for the month, and the rates above
> set it against months Eurostat has since revised, as its own release does.
> For the 12 months before (October 2025 to September 2026), Eurostat's
> current import figures stand 0.6% to 6.0% above what Meridian stored when
> it first read each month; its export figures stand between 0.3% below and
> 1.5% above. If October 2026's imports are raised in the same way, the rise
> on a year earlier will come out larger than 14.8%.

Beside the rate, where the stored months would have given a different one,
the page gives both and says which months moved. A second note above the
12-month cards gives both totals where they differ by 0.5% or more.

**When the series is read** (`eurostat_current.due`): no version held, read;
the version held stops short of the latest ingested month, read unless asked
within 30 minutes; otherwise read only when the last request is more than 20
hours old. A failed request counts as asking.

**Run hooks.** `--periodic-run` and the poller's export cycle make the
guarded read before the analysers. After a no-op main cycle,
`periodic.refresh_europe_comparisons` recomputes the EU-27 lines if a version
has been read since they were last computed, and rebuilds the portal snapshot
only if a finding changed and the month has already been published. A run
that also rebuilds the snapshot on the GACC track builds one snapshot, not
two. The run report carries a `WARNING:` line while comparisons are held
back, with the cause: the migration is not applied, no version has been
read, or the version held stops short of the month. On 16 December 2026 the
monthly file was ingested at 09:34 UK time and the data service's update
stamp read 11:00 CET, so the held-back state is normal for a release morning
and clears at the next run.

**By hand.** `python scrape.py --eurostat-current-totals` reads at once,
says what changed against the version before and against the stored months,
recomputes and rebuilds. With `--dry-run` it reads and compares and writes
nothing, and needs no migration. With `--force` it recomputes and rebuilds
even if nothing changed.

### What is still on first-stored months

The Full briefing's 12-month cards, its product groups, its tables and the
workbook. The drivers line says which months it is built on. Only the two
headline flows for China, Hong Kong and Macao are refreshed. **Not
measured:** whether product-level series (CN8, the watched groups) have
drifted in the same way, and whether HMRC's months have (two attempts to
read uktradeinfo aggregates on 2026-12-16 timed out; one printed rate
checked earlier matched).

The review ranked re-reading Eurostat months as "Next" (item 12). On this
evidence it should have been "Now": it decided whether item 3's lines for
the Full briefing could be published at all.

## 7. The read-only production check

Approved on 2026-12-16 for read-only queries against the production
database, from a temporary fresh clone, writing nothing to the database or
the production checkout.

`scripts/readonly_dry_run.sh` runs a branch's dry runs against the database
of another checkout. It reads only `DATABASE_URL` from that checkout's
`.env`, opens every connection with `default_transaction_read_only=on`,
refuses to start unless Postgres confirms the setting, and never prints the
URL. Three runs were made, at commits `c128ff4`, `9e35164` and `fff80dc`.

It found six faults on real figures, each fixed with a test in `9e35164`:
the January-February 2023 page shape; the narrow record; the run that should
be a floor; months not held named once per page; the five 2019 spellings;
and "what the remaining months added a year earlier" in place of "against X
in December" (for GACC it is a difference of two published cumulatives, not
the month's own first figure).

**One incident.** Query 11 of `scripts/readonly_inventory.py` ran for 25
minutes on one core and was cancelled by hand with `pg_cancel_backend`: its
correlated subquery was evaluated per row of `observations`. It was
rewritten to start from the GACC releases. Every inventory statement has a
60-second timeout, every runner connection a 10-minute one, and the runner
refuses to start without it.

Writing the tests afterwards (`fff80dc`) exposed seven more faults: a tie
worded as a new record; "100% of the record" beside "December needs more
than X to pass it" (it reads "just under 100%"); a flat two years as "a 0.0%
rise"; a fixed row dropping out of "since the last read" when GACC's printed
rate was held for one of the two months (it falls back to the computed pair,
still one basis per row); the Hong Kong swing still offered to the
machine-drafted leads; internal labels in the drawer; and a month label in
short form.

## 8. The pages

**GACC page, two reading orders.** The published order is used once the
month's world export line has comparative-facts findings; until then the page
renders as before. Order: the release in five lines; cards that lead with
GACC's published figure; the conversion-path note; fixed places for the
world, EU, UK and US; the unusual list; the partners behind the change in
exports, ranked by money over a cast that does not overlap (the EU and ASEAN
as blocs, with what GACC does not name as the rest of the world); the
release preview; "since the last read", with the fixed rows always present
and other swings ranked by the money they represent. The machine-drafted
leads are kept, folded, below the computed blocks. The older sections still
on the euro basis say so under their headings.

**A rate GACC prints that is not held.** GACC prints a monthly growth rate
for its world totals and for nothing else: its by-country table prints
cumulative rates only, and its headline table prints "-" in the balance row's
rate cells (the pages for June 2019, January-February 2020 and November
2026). The published order starts as soon as the world export line has
findings, which is before the replay has stored any headline page, and on a
release morning the by-country table can be read before the headline table.
In both states the world rates are computed from the by-country table's
Total row. The note under the Total line, the note under the fixed-places
table and the About copy then said that a computed rate meant GACC printed
none, which is false for the world totals. Seen on 2026-12-17 on a page
rendered from a database in that state. `release_brief.headline_rate_not_held`
marks the case, and from 2026-12-17 the notes say that GACC prints the rate,
that Meridian does not hold it for the month, and that the printed rate may
differ. Where one flow's printed rate is held and the other's is not, the
note names each. The balance line's change on a year earlier had no label;
it is labelled as computed, because GACC prints none.

**Left out of the ranked lists:** Hong Kong and Macao (entrepôt rows; they
keep their rows in By country, and an entrepôt swing is not fed to the
machine-drafted leads), and the RCEP and Belt and Road blocs, which contain
most other partners.

**Full briefing.** The month in five lines for China alone (the scope of
Eurostat's monthly headline and HMRC's country total), the first-figure and
cards notes, and a release preview. The cards and sector tables keep the
China, Hong Kong and Macao envelope, and say so. On this tab the drivers are
the watched product groups with the largest change in euros over 12 months;
those groups overlap and do not cover all trade.

**Preview.** Thresholds, not forecasts: for each fixed line, the record-year
threshold, the nearest threshold above and below the latest figure, the level
that separates a rise from a fall, and a base effect of 10% or more. Known
distortions are listed beside them: the date of Lunar New Year against the
year before (`release_calendar.LUNAR_NEW_YEAR`, entered for 2019 to 2030;
extend before 2031), the combined January-February release, the first
full-year totals in December, one-off shipments in UK months, and first
figures being revised.

**Drawers.** Every claim in these blocks is read from a finding and cites
it. One provenance drawer is baked per finding per tab panel; later
citations link to it.

**Method tab.** `release_brief.method_guides()` generates the rules from the
constants that apply them, so the copy cannot drift from the code.

**Fixed in passing:** the About copy's mirror sentence had the direction
wrong for the exports the page leads with; the identity header picks its
release row by a total order, so a rebuild always links the same page; the
legacy standout rule could choose Hong Kong or Macao; `tests/test_anomalies.py`
restored a constraint from a hardcoded copy of its old definition, which
reverted the test database for every later test; and on the portal a link
from one glossary term to another matched no element, so the click fell
through to the tab router and showed the Briefing tab (seen in a browser on
2026-12-17 with links already on main; `report_render_html._gloss_relink`
re-points them, and a test now fails on a mistyped anchor in
`docs/glossary.md`).

## 9. Commands

```
# Dry runs. Each opens read connections only and stores nothing.
python scrape.py --gacc-replay-snapshots --dry-run
python scrape.py --eurostat-current-totals --dry-run
python scrape.py --analyse comparative-facts --facts-dry-run --facts-anchors 12
python scrape.py --brief-dry-run [--brief-period YYYY-MM] [--brief-months N]
```

**To deploy**, in this order, each by hand as the project's migrations are:

1. `psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/2026-12-16-gacc-section1-unit-pair.sql`
   (before the first run that ingests a headline page in dollars)
2. `... -f migrations/2026-12-16b-comparative-facts-caveats.sql`
3. `... -f migrations/2026-12-16c-eurostat-series-vintages.sql`
4. `python scrape.py --gacc-replay-snapshots --dry-run`, read the inventory,
   then without `--dry-run`.
5. `python scrape.py --eurostat-current-totals --dry-run`, then without.
   The second recomputes the EU-27 lines and builds a snapshot.
6. Optional, to see the GACC page in its published order before the next
   release: `python scrape.py --gacc-update-run --force`.

**Merging before the migrations are applied is safe, and was run that
way.** On 2026-12-17 the branch was run against a database built from
`main`'s `schema.sql`, with none of the three migrations applied, seeded
with synthetic GACC, Eurostat and HMRC months from January 2019. The
scheduled command, `python scrape.py --periodic-run --skip-llm`, was run
twice with no headline rows held (production as it stood), and twice more
with yuan headline rows stored and the dollar ones refused (the state after
a GACC release met before the first migration). Every run exited 0 with
nothing logged above a warning. Each second run was a no-op: no new
briefing, no GACC action, and the 66 comparative-facts findings held before
it all still live afterwards, none superseded. The snapshot each first run
built was opened in a browser: every tab rendered with no script error. In
that state:

- a headline page in dollars is refused, recorded `failed` with the
  migration named, and retried at each walk; yuan headline pages are stored;
- the replay holds the dollar headline pages back and names the migration;
- the run report names each missing migration on every run: one `WARNING:`
  line for the unit constraint, one for the current-series tables;
- the new caveat codes are on the findings and go unexplained on the Method
  tab, because the `caveats` table has no rows for them yet;
- the EU-27 lines give the month's figures without comparisons;
- the GACC page is built in the published order from the by-country table,
  with the world rates computed and labelled as described in section 8.

The scheduled analysers need no backfill: each line's facts are computed
from the stored observations, for its two most recent months.

## 10. Tests

New files: `test_gacc_section1_parser.py` (54), `test_comparative_facts_engine.py`
(75), `test_comparative_facts_analyser.py` (29), `test_comparative_facts_drawer.py`
(27), `test_release_brief.py` (93), `test_published_render.py` (85),
`test_published_pages.py` (21), `test_eurostat_current.py` (54),
`test_europe_refresh.py` (30), `test_coverage_ledger.py` (40).

Six of the parser file's tests cover the state before the unit migration.
Four run against the constraint as it stands on `main`, swapped in for the
test and restored afterwards from the definition read out of the catalogue:
the run report names the migration while it is missing, the replay holds
dollar pages, a live dollar page's failure names the migration, and a yuan
page is stored. Two check the other side: the schema's own constraint accepts
the headline unit, and the migration file leaves the same rule as
`schema.sql`.

The parser fixtures are the article block of each real page as read on
2026-12-16. Each file says so and says that it is not a byte copy of GACC's
response. No test reaches the network: a guard in `tests/conftest.py` fails
any test that requests the Comext URL without serving a response.

## 11. Open, in rough order of value

1. **Re-read Eurostat months properly** (the review's item 12). Product
   groups, cards and tables still use first-stored months. Measure the drift
   at product level first.
2. **Measure HMRC's drift.** The UK lines are marked "as first stored, drift
   not measured". That needs a machine that can reach uktradeinfo.
3. **Find the cause of the 2025 and 2026 import revisions.** Ask Eurostat,
   or check member states' revision notes. Until then the page reports the
   size and offers no reason.
4. **Surface revisions as findings.** Successive versions of the current
   series are kept; `eurostat_current.revisions_between` compares two. A
   revision that changes a published rate is itself a story class in the
   review's table.
5. **Enter Eurostat's next release date.** Its release of 16 December 2026
   prints "Next release: 15 January 2027"; `release_calendar` holds an
   estimate. Entering it changes three existing tests and narrows the
   poller's window, so it was left for a separate change.
6. **Tell the Chat space when held-back comparisons are restored**, and
   re-read from the poller's tick. Left because the notifier was being
   changed in separate work on 2026-12-17.
7. **A stricter arrival rule, and a headline-only early page** (section 3).
8. **The corrected publication dates** for 2018 to early 2020 (section 2).
9. **Extend the Eurostat window before 2019**, once the duplicate 2017 and
   2018 rows are resolved, so that "the highest in data held" covers more.
10. **Parse Eurostat's release table**, so that its printed rates sit beside
    the computed ones as GACC's do.
11. **Re-score the coverage ledger** against the first page built with this
    work (GACC's full-year release, expected about 13 January 2027).
12. **Feed the comparative facts to the machine-drafted leads.** The
    synthesis fact set does not include them, so a lead can still be drafted
    without the record or run that the computed blocks above it state. The
    roadmap had this as a residual of the GACC-only page ("Streak/rank
    facts"); the facts now exist as findings to feed it.
