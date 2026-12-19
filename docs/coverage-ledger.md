# The coverage ledger

After each data release, the ledger logs the facts that news organisations
and the statistical offices published, and scores each one against the
Meridian page a reporter could see at the time. It answers one question:
**for each kind of story on this beat, does Meridian put the fact in front of
a reporter?**

It was recommended by the review of 15 December 2026 ("Meridian: improving
story-finding and presentation for reporters", item 6) and started on
17 December 2026. The review named its main risk: a ledger read row by row
becomes a list of misses to patch. It is therefore reviewed **by class of
story**, and the summary the script prints is grouped that way.

The files are in [`reference/coverage_ledger/`](../reference/coverage_ledger/).
How each batch of rows was gathered is in its
[`PROVENANCE.md`](../reference/coverage_ledger/PROVENANCE.md).

## The four files

| File | One row is | Changes by |
|---|---|---|
| `facts.csv` | a fact, as one story or release published it | adding rows |
| `scores.csv` | one scoring of a fact: a date, a build, a verdict | adding rows |
| `devices.csv` | a framing device coverage uses | adding rows |
| `classes.csv` | a class of story on the beat | adding rows |

Nothing in them is edited or deleted once committed. What was published is
kept as it was read. What Meridian made of it is a separate row, and a later
judgement is a further row, so the history of both stays visible.

## When to add to it

- **After each release** (GACC, Eurostat, HMRC), within a few days: log the
  facts the release itself leads with and the facts in two or three reports
  of it, and score them against the page published for that release.
- **After a deployment that changes what the pages say**: score the open
  facts again against the first page built with the change. This is how the
  ledger shows whether a change covered the class it was meant to cover.

A release nobody reported is still logged from the statistical office's page,
with a note that no report was found and on which dates it was looked for.

## Logging a fact (`facts.csv`)

One row per fact per story. A sentence carrying two facts ("up 30.2%, after
35.2% in October") is two rows, because Meridian can have one and not the
other.

| Column | What goes in it |
|---|---|
| `fact_id` | `<source>-<period>-<outlet>-<nn>`, for example `gacc-2026-11-ap-01`. Never reused. |
| `release_source` | Whose data the fact rests on: `gacc`, `eurostat`, `hmrc`, or `other` (anything Meridian does not read, such as car registrations or a commissioner's statement). |
| `release_period` | The reference period: `2026-11`, `2026-Q3` or `2026`. |
| `release_published` | The date the statistical office published, where known. |
| `outlet` | Who reported the fact. For an agency story, the agency. |
| `via` | The site it was read on, where that is not the outlet's own. |
| `story_date` | The story's date. To the month (`2026-12`) if the day is not known. Empty if not known. |
| `story_url` | The page that was read. |
| `how_read` | What was actually read: `official_release`, `full_text`, `republication` (agency copy on another site) or `search_excerpt` (excerpts from a search, not the page). |
| `read_on` | The date it was read. |
| `device` | The framing device, a code from `devices.csv`. |
| `story_class` | The class of story, a code from `classes.csv`. |
| `fact_as_published` | The fact in our words, with its figure, period and comparison as the outlet gave them. A quotation is at most 15 words. |
| `note` | Anything a later reader needs: a second outlet with the same figure, a doubt about the reading. |

Log the fact as published, including a fact Meridian already shows and a
fact it could never show. The log is not a list of misses; what it is worth
depends on its being a fair sample of what coverage contains.

## Scoring a fact (`scores.csv`)

Score against **the page a reporter could have opened**, which means a
published bundle, and name it in `scored_against` (the bundle's directory,
and the commit where known). Say how the page was checked.

| Score | Means |
|---|---|
| `yes` | The fact is stated on a page, on the same basis (currency, window, partner scope), within rounding. The reader works nothing out. |
| `partly` | The same quantity is there on another basis, or the page holds the inputs and not the fact. |
| `no` | The fact is on no page. |
| `not_scored` | It could not be checked against that build. |

`gap` says why the score is not a plain `yes`:

| Gap | Means |
|---|---|
| `basis` | Another currency, window or partner scope. |
| `placement` | On the page, but low, folded or in a table. A `yes` can carry this. |
| `not_computed` | The data is held and nothing computes the fact. |
| `not_held` | The data is not held. |
| `not_in_bundle` | That build did not cover the period. |

`where_on_meridian` says where the fact is, or what the page has in its
place, specifically enough to check ("EU card: +31.6% for the month, in
euros"). `scorer` names who judged it.

To score a fact again, add a row. The latest row by date is the fact's
current score; earlier rows are its history.

## Checking and committing

```
python scripts/coverage_ledger.py check               # well formed?
python scripts/coverage_ledger.py check --base main   # and nothing committed was changed?
```

`check` names each problem with its file and line. `--base` compares with
the files as committed at a git ref and fails if a committed row was edited,
removed or moved. The test suite runs the first form on every build
(`tests/test_coverage_ledger.py`).

Add a paragraph to `PROVENANCE.md` for each batch: who gathered it, on which
dates, how each source was read, what the scores were checked against, and
what was looked for and not found.

## Reviewing it by class

```
python scripts/coverage_ledger.py summary
```

prints the latest score of every fact, counted by class of story and by
device, then the facts behind each class. Read it at a fixed interval (after
every third release is enough to see a pattern) and ask of each class:

1. Is the class covered: are its facts mostly `yes`?
2. If not, is one gap behind most of the misses (`basis`, `not_computed`,
   `not_held`)? That gap is the thing to fix, for the class.
3. Did a change meant to cover the class move its scores? Compare the
   scoring dates.

A decision goes in `dev_notes/roadmap.md` as a change to how a class of story
is served. A single missed sentence is not a work item.

Three things the ledger cannot say, to keep in mind at the review:

- **Whether coverage was right.** A reported fact can be wrong, or right on a
  basis that will be revised (see the entry for December 2025, which Eurostat
  first gave as up 10.2% and now gives as up 13.8%).
- **What Meridian had that nobody reported.** The review of 15 December 2026
  found two such facts by hand. They are leads, and the ledger does not
  collect them.
- **Whether a reporter could use what was there.** A `yes` is a statement
  about the page. Watching a reporter work through a release is the test of
  that.

## Changing the vocabularies

The devices and classes began as the twelve devices and fourteen classes of
the review, which called them its own grouping and expected a ledger to
refine them. To add one, append a row to `devices.csv` or `classes.csv` with
the date and, in `note`, the reason. Three devices and one class were added
when the ledger was started, and each row says why. A code is not renamed or
removed: facts already filed under it keep it.

## What the first batch shows

As of 17 December 2026 the ledger holds 41 facts from 19 stories and
releases. Their latest scores: 1 yes, 10 partly, 27 no, 3 not scored.

- All 8 facts in the class "record or streak in a headline figure" score
  `no`.
- Of the 19 facts in the release story itself, none scores `yes`: 4 are
  `partly` (the figure is there on another basis: in euros where the wires
  give dollars, or over 12 months where the release gives a quarter), 12 are
  `no` and 3 are not scored.
- The commonest gap is `not_computed` (21 facts): the data was held and no
  code stated the fact.

Every one of these scores is against a page built before the review's six
"Now" items (the opening lines, comparative facts and published-basis
figures). The first page built with them will be the one for GACC's
full-year release, expected about 13 January 2027. Scoring the open facts
against that page is the first real test of those items.
