# GACC drop-day harvest: calendar alert + bookmarklet (2026-12-09)

**Status: shipped, not yet exercised on a live drop.** Option A of
[`2026-12-09-gacc-chinese-access-options-review.md`](2026-12-09-gacc-chinese-access-options-review.md),
chosen by Luke on 2026-12-09 after the November 2026 preliminary (GACC,
2026-12-08) reached the portal a day after most outlets had reported it.
Builds on the Tier 1 harvest in
[`2026-08-19-gacc-cn-harvest-assist.md`](2026-08-19-gacc-cn-harvest-assist.md).

## What changed

1. **Drop day alerts even when the Chinese site is unreadable.** New probe
   signal `cn_release_due`: the CN probe is blind (WAF challenge or
   unavailable), GACC's official schedule says the candidate month is `due`,
   and the DB still lacks it after both walks. The calendar stands in for the
   index we can't read. Precedence: `cn_published_awaiting_bytes` >
   `cn_release_due` > `cn_challenged`.
2. **`cn_challenged` no longer pings.** From the operator's machine it is the
   steady state, so its one-per-spell alert fired once in August 2026 and then
   never again. That is the most likely reason the November drop day was
   silent (not yet confirmed against `routine_check_log`; query in the review
   note, §6). It is still logged (`routine_log.QUIET_SIGNALS`).
3. **The manual step is one bookmark click.**
   `scripts/gacc_cn_harvest_bookmarklet.js` runs in the person's own Chrome on
   the 统计快讯 index, opens each table article in an off-screen frame, reads the
   19-digit attachment id off the rendered WPS viewer, and shows a JSON payload
   with a Copy button. `gacc_cn.py harvest-ingest` takes that payload, applies
   the same title classifier and DB dedup as the unattended walk, fetches each
   xls (WAF-free), **checks the parsed table is the one its article title
   names**, and hands the bytes to the unchanged ingest contract.

The alert fires once per spell, at the first scheduled run on the scheduled
date. How early that is depends on the run schedule (being reworked
separately); GACC usually posts ~09:30–10:30 Beijing (01:30–02:30 UK).

## One-time setup

```bash
.venv/bin/python gacc_cn.py bookmarklet      # prints a javascript: URL
```

In Chrome: Bookmarks → Add page… (or right-click the bookmarks bar → Add
page…), name it "Meridian GACC harvest", paste the printed URL as the
address. Re-do this whenever the script file changes.

Also, once: open `http://tjs.customs.gov.cn/tjs/sjgb/tjkx/index.html` and get
past Chrome's "this site doesn't support a secure connection" warning
(Continue to site). On 2026-12-09 Luke's Chrome showed an error page for
every customs.gov.cn address, probably this warning.

## Drop-day runbook (~2 minutes)

1. Chat alert "action needed: Chinese customs figures to fetch by hand", or
   it is a scheduled date in the portal calendar.
2. Open the index above in your own Chrome (not an automated or embedded
   browser: those fail the challenge). Wait for the list to show.
3. Click the bookmark. It lists each table and its id (a few seconds each).
   Press **Copy**.
4. In the meridian folder:
   ```bash
   pbpaste | .venv/bin/python gacc_cn.py harvest-ingest - --dry-run   # optional rehearsal
   pbpaste | .venv/bin/python gacc_cn.py harvest-ingest -
   ```
   Expect six `ingested` (§4/5/6 × CNY/USD) and some `skipped` (tables
   Meridian doesn't ingest). Re-running is a no-op (`already_held`).
5. The next scheduled run picks up the new release as usual (GACC-update
   track, portal). The English release later re-verifies the same rows.

If the index shows no tables for the month yet, the release isn't up: try
again later.

**If the frame route fails** (ids show ✗): open each ✗ article in its own tab,
wait for the table to render, click the bookmark there. Each click adds that
article to a list kept in the browser; copy the list from the last one. Clear
it afterwards with the button. Last resort, unchanged: read the id by hand and
use `gacc_cn.py bridge --attachment-id <id> --article-url <url>`.

## Not verified yet

The bookmarklet has not been run against a live GACC page: Chrome could not
load the site from this session on 2026-12-09. The open question is whether
the WAF admits article loads inside a script-created frame the way it admits
top-level navigation (the article-page mode is the fallback if not). Test it
on the next drop, or on the current index any time before then: ✓ ids in
the overlay prove the frame route, and `harvest-ingest` will report those
months as `already_held`.
