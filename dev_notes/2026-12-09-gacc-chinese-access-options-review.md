# Reaching GACC's Chinese-language releases first: options review (2026-12-09)

**Status: review, no build.** Requested by Luke on 2026-12-09 after the
November 2026 preliminary (published by GACC on 2026-12-08, its scheduled
date under 公告2025年第240号) reached the portal on the morning of 2026-12-09,
by which point most interested outlets had run stories the previous day.

Scope: how Meridian can get the Chinese-language Statistics Express (统计快讯)
tables on drop day. Check frequency is handled separately.

Prior work this builds on (read these for the evidence; not repeated here):

- `dev_notes/2026-07-14-gacc-chinese-source-investigation.md` — CN and EN
  values identical; CN leads by hours to ~1 day; release calendar.
- `dev_notes/2026-08-07-gacc-cn-discovery-wiring.md` — tjs discovery, WAF is
  vantage-point dependent, the attachment-id route.
- `dev_notes/2026-08-19-gacc-cn-harvest-assist.md` — WAF spike resolved;
  Tier 1 browser-assisted harvest shipped; Tier 2 (unattended) not built.

## 1. Why the tool did not get the Chinese figures on 2026-12-08

The Chinese route is not technically closed. It was proven end to end in
July and August 2026 (June and July 2026 ingested from CN ahead of English).
It failed on 2026-12-08 for operational reasons, which matters for the
recommendation:

1. **Only a human-driven real Chrome can read the Chinese pages.** All
   `www.customs.gov.cn` and `tjs.customs.gov.cn` HTML sits behind a 瑞数
   (Ruishu) JS-challenge WAF. curl/httpx get 412; the in-app/headless
   browser is hard-rejected (400); commercial scraping-API browsers failed;
   Wayback captures are challenge shells. Real Chrome passes, including when
   driven by Claude in Chrome. The 19-digit attachment id arrives only
   through WPS-viewer API calls carrying a per-request signed token, so it
   cannot be replayed from code. The `.xls` bytes themselves are **not**
   WAF-gated once the id is known.
2. **The Tier 1 harvest needs someone to start it.** The runbook in the
   2026-08-19 note is a ~5-minute Claude-in-Chrome session plus two CLI
   commands. Nothing starts it on drop day.
3. **The alert that should prompt it is probably silent.** (Inference from
   code; confirm with the query in §6.) From Luke's machine the CN probe is
   normally `challenged` (blind). `notify._newly_blocked` alerts once per
   *spell* of a signal, and a blind probe can never escalate to
   `cn_published_awaiting_bytes`, because that state requires reading the
   index. So if the probe has been `cn_challenged` continuously since
   August, the one alert fired months ago and drop day looked like every
   other day.
4. **The harvest has human gates even when started.** Chrome's
   HTTPS-First interstitial on the HTTP-only GACC hosts, and the browser
   picker. On 2026-12-09 at ~10:50 UK, navigating Luke's connected Chrome to
   the tjs Express index, the www home page and the English preliminary
   index each ended on a Chrome error page that could not be read or
   screenshotted by the extension; consistent with that interstitial, but
   not confirmed. **So this review could not re-inspect the live Chinese
   pages on 2026-12-09**; it relies on the July/August observations, which
   are dated and provenanced in the notes above. The first spike in §5
   re-checks them.

Timing context for the editorial value: the CN Express goes up at
~09:30–10:30 Beijing (01:30–02:30 UK), on a date GACC publishes in advance
(the 2026 schedule is held in the repo and the portal calendar). Wire
services and Chinese state media report the headline figures within the
hour. The English translation followed 14–18 hours later in June and July
2026. A Meridian ingest at 07:00 UK on drop day would therefore be several
hours behind the wires on headline totals but ahead of them on the
partner-by-country and commodity tables, and a day ahead of Meridian's
English-only path.

## 2. Options

Each option is scored on: drop-day lead gained, reliability, effort,
provenance (principle 7), and ethical/legal comfort for a news organisation.

### A. Calendar-driven drop-day prompt + one-click human harvest (recommended now)

- Fire an alert on every scheduled CN preliminary date (from the stored
  GACC calendar), independent of probe state: "CN preliminary scheduled
  today; month M not in DB; harvest now". Re-fire if still missing at,
  say, 07:00 and 10:00 UK. Removes the silent-spell flaw in §1.3.
- Replace the 5-minute Claude session with a **bookmarklet (or tiny
  unpacked Chrome extension) run on the tjs index in Luke's own Chrome**:
  it loads each classified article in a same-origin hidden iframe, waits
  for the WPS viewer, reads the id from `iframe.contentDocument.title`, and
  shows the `gacc_cn.py bridge` command to copy (or posts the ids to a
  localhost endpoint). Same classifier rules as `discover_express_articles`;
  the bridge step keeps all existing snapshot/provenance/floor checks.
- Lead: from whenever the human acts (breakfast) — most of the ~14–18 h.
- Reliability: high while the page structure holds; a human is in the loop
  to notice breakage. Weak point: someone has to be available on ~12
  mornings a year; nominate a backup person.
- Effort: small (alert change + bookmarklet + test against a live drop).
- Ethics: a person opening a public page in their normal browser. No
  circumvention question at all.
- Unknown: whether script-driven same-origin iframe loads pass the WAF the
  way top-level navigation does. Ruishu instruments in-page XHR/fetch, which
  usually helps here, but it must be tested on a live page.

### B. Unattended real Chrome on an always-on machine (Tier 2; recommended next, as a spike)

- A dedicated always-on Mac (or Luke's, if always on) runs a **headed, real
  Chrome with a persistent profile**, HTTPS-First exception set for the GACC
  hosts, driven on the calendar (e.g. every 10 minutes from 01:00 UK on drop
  day until ingested) either by Claude in Chrome pinned via
  `select_browser`, or by Playwright/Puppeteer attaching over CDP to a
  normally launched Chrome.
- Lead: near-full (minutes after GACC posts).
- Reliability: medium. Untested whether CDP attachment passes Ruishu
  (headless and the embedded browser do not); WAF updates can break it
  without warning; needs the drop-day alert from A as a fallback anyway.
- Effort: medium (machine, profile, scheduler, monitoring).
- Ethics: still a real browser running the site's own challenge at a
  rate of a few dozen requests per release month. Comfortable, provided it
  stays low-rate and makes no attempt to disguise itself beyond being an
  ordinary browser.

### C. A different network vantage point (spike only)

On 2026-08-07 a plain GET to tjs succeeded from one vantage point and failed
from Luke's machine hours later, so WAF strictness may depend on source IP
or timing. A small cloud VM in Hong Kong or mainland China could be tested.
- Lead: full, if it works. Reliability: unknown and likely unstable; the
  August success was never reproduced. Effort: small to test.
- Not a foundation to build on unless repeated tests across several drops
  show it holds.

### D. Licensed data vendors (LSEG/Refinitiv, Bloomberg, CEIC, Wind)

Vendors carry GACC partner and commodity series on drop day, often within
minutes.
- Lead: full. Reliability: high.
- Provenance: secondary; every figure needs a vendor series id and
  retrieval timestamp, then the GACC primary source once available (the
  existing EN/CN supersession model supports this). Licence terms may limit
  storage or publication of the raw series.
- Effort: depends entirely on what the Guardian already licenses. **Worth a
  question to the business desk** before anything else in this list costs
  money.

### E. Headline-only trigger from text sources

Xinhua, China News Service and the State Council Information Office publish
GACC's headline totals (and often EU/US/ASEAN figures) in prose within the
hour, usually on hosts without this WAF.
- Gives a reliable "it's out" signal and headline numbers for the alert, not
  the tables Meridian analyses. Prose parsing is brittle; treat as a trigger
  and a cross-check only, never as a data source of record.
- Effort: small. Useful as the trigger for A/B if the calendar is ever
  missing (January–February, before GACC publishes the year's schedule).

### F. Rejected

- **Anti-bot bypass services, CAPTCHA solvers, rotating residential
  proxies.** Failed in August anyway; more importantly, deliberately
  defeating a government site's bot defences is hard to defend if reported,
  for a newsroom whose story would be about that government. Data being
  public does not change how the method would read.
- **Reverse-engineering the Ruishu token.** Fragile, adversarial, same
  defensibility problem.
- **Wayback or third-party caches.** Captures are challenge shells.
- **Waiting for the Monthly Bulletin (18th) or Online Query (20th).** Later
  than English, a different (verified) vintage.
- **Asking GACC for a feed.** Not harmful to try (a press-office email), but
  no reason to expect a timely answer; do not plan around it.

## 3. Recommendation

1. **Now:** Option A. Make drop day itself the alert, driven by the stored
   GACC calendar and independent of the probe's WAF state, and cut the human
   step to one click in an ordinary Chrome window. Nominate who does it on
   each scheduled date, with a backup. This alone would have put the
   November tables in the portal on the morning of 2026-12-08.
2. **In parallel, cheaply:** ask the business desk which of the vendors in D
   the Guardian already licenses; and run the C vantage-point test once on
   the next drop.
3. **Next:** spike Option B on the next drop day (CDP attach to a real
   Chrome). Build it only if it passes on two consecutive drops; keep A's
   alert as the fallback whatever happens.

The English site stays the verification layer: every CN-sourced figure is
re-verified when the English release lands (`gacc_cn.py verify`; June 2026
re-verified 620/620 exact), so nothing here weakens defensibility.

## 4. Alerts to reporters

Whatever notification channel is built for new results (an email to the
principal reporters is being looked at separately), the CN route should feed
it at two points: the drop-day "scheduled today, harvest now" prompt goes to
whoever does the harvest; the "new results ingested" message goes to
reporters, and should say which site the figures came from (CN preliminary,
awaiting English verification) so nobody mistakes the vintage.

## 4a. What each option keeps intact

All options feed the unchanged `gacc_cn.py bridge` ingest: raw `.xls`
snapshot with SHA-256 and source URL, append-only release rows, shared
natural key with the English pass, floor checks. Option D is the only one
that would introduce a non-GACC source of record, and would need its own
provenance fields.

## 5. Next drop and what to test on it

Per GACC's 2026 schedule, the December 2026 preliminary is due in January
2027; the 2027 schedule is normally published January–March, so check the
2026 announcement and the empirical fallback in `release_calendar.py` for
the exact date. On that morning:

1. Re-check live: tjs index and one article render in real Chrome; ids still
   in the WPS iframe title; attachDir `.xls` still plain-fetchable.
2. Test the bookmarklet approach (A) on the live index.
3. Optionally test B (CDP attach) and C (HK/CN VM) against the same pages.

## 6. To confirm §1.3 (run against the local DB)

```sql
SELECT checked_at, result, signal, candidate_period, left(notes, 120)
FROM routine_check_log
WHERE source = 'gacc' AND checked_at >= '2026-12-01'
ORDER BY checked_at;
```

If every row since August carries `cn_challenged`, the drop-day alert has
not fired since the first blind run.
