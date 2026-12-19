# Coverage ledger — provenance

How the rows in this directory were gathered. One section per batch, dated.
How to keep the ledger is in [`docs/coverage-ledger.md`](../../docs/coverage-ledger.md).

## What the files are

- `facts.csv`: facts as news organisations and statistical offices published
  them, one row per fact per story.
- `scores.csv`: each fact scored against a Meridian page, on a date, against
  a named build. A fact can have several rows; the latest is its score.
- `devices.csv`, `classes.csv`: the vocabularies the facts are filed under.

All four are append-only. `python scripts/coverage_ledger.py check` validates
them; `tests/test_coverage_ledger.py` runs that check in CI.

## Batch 1: 15 to 17 December 2026 (41 facts, 40 scores)

Gathered by Claude, for the review "Meridian: improving story-finding and
presentation for reporters" (15 December 2026) and for the start of this
ledger (17 December 2026).

### Where the facts came from

- **The review's two tables** ("What the releases contained" and "How news
  organisations framed the releases"): 30 facts, read on 15 December 2026
  (`read_on`). Each page was opened then, except the Guardian's.
- **Eurostat's release of 16 December 2026** (October 2026 data): 2 facts,
  read on 16 December 2026.
- **Eurostat's third-quarter news item of 26 November 2026**: one further
  fact (the "record high difference"), read on 16 December 2026.
- **Re-reads on 17 December 2026**: Brussels Signal's piece of 2 December 2026
  (4 facts) and AP's story on GACC's September 2026 release (3 facts).
- **One revised figure**: Eurostat's first figure for December 2025 against
  its current one (1 fact; see below).

### How each source was read (`how_read`)

- `official_release`: Eurostat's and HMRC's own pages.
- `full_text`: the story on its publisher's site (Finimize, Soapbox, Brussels
  Signal).
- `republication`: agency copy on another outlet's site, named in `via`. AP
  was read on the Atlanta Journal-Constitution's and KSAT's sites, Reuters on
  SupplyChainBrain's, AFP on Hürriyet Daily News's, CNN on KEYT's, Bloomberg
  on Bloomberg Law's, dpa on bluewin's. A republication can be cut or
  re-headed, so a fact found there is the outlet's as republished.
- `search_excerpt`: the Guardian's pages could not be opened by the tools
  used, so its five facts were read as excerpts returned by a search. They
  have not been checked against the full stories. Someone with the pages open
  should confirm them and add a row for anything that differs.

Two limits apply to the rows read on 17 December 2026. The Brussels Signal
page and the AP page on KSAT were read through a fetch tool that returns a
summary of the page, not its text; the Brussels Signal copy had been stored
on 16 December 2026. Their `note` says so. The figures are specific enough to
check by opening the page.

### Dates

- `release_published` is the statistical office's date where it was read
  from the release. It is empty where it was not recorded.
- `story_date` is to the month ("2026-12") where the day was not recorded
  when the page was read. The AP, Reuters, AFP and Finimize stories on GACC's
  November 2026 release are in that state.
- CNN's story carries 7 December 2026 in its address, which is US time.
  GACC published on 8 December 2026.

### The revised figure (`eurostat-2025-12-eurostat-01`)

- First figure: the China row of Eurostat's euro indicators release of
  13 February 2026, as it stood in a copy of the page stored on
  4 October 2026: `China 18.4 11.5% 45.2 10.2% -26.8 -24.5` (exports and
  growth, imports and growth, balance for December 2025 and December 2024).
- Current figure: Eurostat's Comext data service, dataset DS-045409,
  reporter EU27_2020, partner CN, product TOTAL, monthly values in euros,
  update stamp 2026-12-16 11:00 CET. December 2025 imports 47,352,051,127;
  December 2024 imports 41,599,139,052; so 13.8%. The response is kept as a
  test fixture: `tests/fixtures/eu27_cn_only_monthly_current_2026-12-16.json`
  (its provenance is in `tests/fixtures/eurostat_current_totals.PROVENANCE.md`).

### What the scores were checked against (`scored_against`)

- `exports/2026-12-09-0821-gacc-update`: the portal bundle built on
  9 December 2026 at 08:22, read from the operator's checkout, with the
  repository at commit `a8b56fd`. Scored on 15 December 2026 for the review.
  Rows whose `note` says "scored for the device" record the review's finding
  for that device as a whole (for example: no line on any page carries a
  record marker); the single sentence was not looked for on the page of its
  own month.
- `exports/2026-12-16-portal-release`: the portal page published on
  16 December 2026 at 10:25 (`04_Portal/index.html`, report schema 0.4.2),
  read from the operator's checkout on 17 December 2026. The page's text was
  searched for each figure or phrase the score names. Not found on it:
  "€58.5", "€42.2bn", "€16.3B", "record high", "highest", "third-largest",
  "350,000", "Barometer". Found: the first card's "€1.07bn/day" with
  "China-only: €1.13bn/day", and "UK imports from China +10.0% · €36.29B".

Both builds predate the six "Now" items of the review (the opening lines,
comparative facts and published-basis figures). No fact has yet been scored
against a page built with them.

### What was looked for and not found

- **News reports of Eurostat's release of 16 December 2026.** Web searches on
  16 and 17 December 2026 found none. The release's own figures are logged
  from Eurostat's page.
- **The hybrid quota of 350,000 a year in AP copy.** The review attributed it
  to AP. Neither AP page re-read on 17 December 2026 carries it; Brussels
  Signal's piece does, and the fact is logged from there.

### Not scored

- AP's three facts on GACC's September 2026 release
  (`gacc-2026-09-ap-01` to `-03`): the page built for that release was not
  read. They are logged because they show which devices wire copy uses.
