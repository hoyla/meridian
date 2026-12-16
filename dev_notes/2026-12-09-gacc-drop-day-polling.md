# GACC drop-day polling

> **2026-12-16 addendum — now all three sources.** The poller shipped
> GACC-only, but nothing about the problem was GACC-specific: Eurostat's
> October 2026 month was due on 16 Dec and the only things watching it were
> the 08:10 and 12:10 Routine fires, so a release after 12:10 would have
> waited ~20 hours. Every probe is cheap (Eurostat a HEAD request, HMRC one
> OData query that returns zero rows until the month is out), so the same
> cadence now applies per source — see "All sources" at the end. Command:
> `--source-poll` (`--gacc-poll` remains as the GACC-only form); launchd
> label `com.meridian.source-poll`.

*Written 2026-12-09, after the November 2026 GACC figures (published
8 Dec 2026, on the official schedule) were picked up by other outlets the
same day while Meridian's GACC update went out on 9 Dec.*

## The problem

The only thing that checked GACC was the daily Claude Code Routine
(`~/.claude/scheduled-tasks/meridian-daily-periodic-run/SKILL.md`, two fires
a day, ~08:10 UK the first). A release landing after a fire waited for the
next one: up to half a day, on the one day of the month when hours matter.

Running the whole Routine more often would fix the timing but each fire is
a full Claude session (tokens, and the Eurostat/HMRC/portal steps that have
no reason to run every few minutes), and it would spend those fires on the
~27 days a month when GACC can't publish.

## What shipped

A calendar-driven fast poller that runs **outside** Claude, beside the
Routine, which is unchanged.

- **`release_calendar.gacc_poll_plan(now, latest_period)`** (pure). Keys on
  the expected publication date of the next candidate month (the same
  calendar the overdue alert uses: the hand-entered official schedule where
  we have it, the formula otherwise), read in **Beijing** time:

  | Mode | When (Beijing dates) | Cadence |
  |---|---|---|
  | `quiet` | before the window opens | no check (Routine only) |
  | `drop_window` | day before expected date (3 days before if the date is a formula estimate) → day after | every 10 min |
  | `late` | after the window, until the month lands, max 30 days | hourly |
  | `quiet` | > 30 days late | the overdue alert owns it |

  The moment the month is ingested (from either site) the candidate advances
  and the poller goes quiet until next month's window.

- **`scrape.py --gacc-poll`** — one tick. In `quiet`, or if any GACC check
  (poller or Routine) happened within the interval, it exits without a
  request or a `routine_check_log` row. Otherwise:
  1. fast GACC probe: the live English index page only
     (`preliminary.html`, plus the candidate's year archive when December's
     figures are being awaited in January; a missing archive is tolerated)
     and the CN Express index, instead of the full nine-page archive walk;
     writes the usual `routine_check_log` row, with `fast poll (live index
     only)` in `notes` so the audit trail says which walk it was;
  2. on `new_data`: the GACC update track (`periodic.run_gacc_update`, as
     `--gacc-update-run`; builds the publish-ready bundle, **does not
     upload** to the portal);
  3. after any real check: `notify.notify_new_data()` (idempotent,
     transition-based), so a new month, a held-back release or the CN
     `published_awaiting_bytes` signal reaches the Chat Space within minutes.
  `--force` ignores the cadence; `--skip-llm` passes through to step 2.

- **Walk lock.** Every GACC walk now takes a Postgres advisory lock. The
  Routine's `--probe-source gacc` waits for it; the poller skips the tick
  if it's held (no row written). Stops a poller tick and a Routine fire both
  seeing the same new release URL as unprocessed and ingesting it twice.

- **launchd agent** (`scripts/launchd/`): `install_gacc_poll.sh` writes
  `~/Library/LaunchAgents/com.meridian.gacc-poll.plist` from the template
  with this checkout's path and loads it; `--remove` uninstalls. Fires every
  300 s (the 10-minute cadence is enforced by the gate, so the worst-case
  latency is ~15 min); launchd never overlaps two runs of one job and runs a
  tick missed during sleep once on wake. Logs to `logs/gacc-poll.log`
  (git-ignored).

## Load on GACC

A quiet tick makes no request. A drop-window check makes two (English live
index, CN Express index) plus the release pages for a genuinely new month.
With an official date: ~3 Beijing days × 144 checks ≈ 430 checks, ~860
small HTML requests a month, against ~600 a month for the Routine's
twice-daily ten-request walk (nine English index pages plus CN). Late mode adds 48 requests a day while a month
is overdue.

## What this does not fix

- **The Chinese site's WAF.** The CN tables land ~09:30–10:30 Beijing
  (01:30–02:30 UTC) and the English pages hours to a day later. The poller
  probes the CN Express index every check, but a plain HTTP fetch is usually
  served the JS challenge (`cn_challenged`), so in practice the poller's
  gain is catching the **English** release within minutes rather than at the
  next Routine fire, plus prompt `published_awaiting_bytes` / challenged
  alerts. Getting at the Chinese figures unattended is a separate piece of
  work (see `2026-08-19-gacc-cn-harvest-assist.md` § Tier 2).
- **Next year's calendar.** GACC publishes year N's schedule in
  January–March of year N, so early-2027 months run on the formula estimate
  (hence the wider 3-day lead). When the 2027 公告 appears, enter its 快讯
  dates in `_GACC.exact` and the windows tighten automatically.
- **Publishing.** The poller builds the bundle and pings; uploading to the
  portal stays a human step, as before.
- **The Mac must be awake** with Postgres running, as for the Routine.

## Install

```bash
cd /Users/hoyla/Code/hoyla_github/meridian   # or wherever the checkout lives
scripts/launchd/install_gacc_poll.sh
python scrape.py --gacc-poll                   # one manual tick: should print "gacc-poll: quiet — candidate 2026-12, expected 2027-01-13 (estimated) …"
tail -f logs/gacc-poll.log
```

## All sources (2026-12-16)

`release_calendar.poll_plan(source, now, latest)` is the general form of
`gacc_poll_plan` (which remains as a wrapper). One policy for every source —
the same lead / trail / 10-minute / hourly / 30-day numbers as above — read in
the publisher's own time zone, because the scheduled dates are local dates:

| Source | Time zone | Publishes | Probe cost per check |
|---|---|---|---|
| Eurostat | Brussels | 11:00 CET on the G.3 calendar date | HEAD on the bulk file (the 7z is only downloaded once it exists) |
| HMRC | London | 09:30 UK on the uktradeinfo date | one OData query (zero rows until published) |
| GACC | Beijing | CN ~09:30–10:30, EN hours to a day later | live EN index + CN Express index |

`scrape.py --source-poll [SOURCE …]` (default: all) gates each source
independently against its own last `routine_check_log` row, then runs the
follow-ups once per tick:

- **Eurostat new data → the export cycle** (`--periodic-run`'s path: world
  aggregates top-up, then `periodic.run_periodic`; lead framing runs as it
  does from the Routine; **no takes, nothing published**). The bundle is
  ready within minutes of the bulk file landing instead of at the next
  Routine fire.
- **GACC new data → the GACC update track**, as before.
- **HMRC new data → nothing extra**: it feeds the next export cycle, as it
  does from the Routine.
- **Any real check → `notify_new_data()`** once (not once per source), and
  after a GACC check the reporter email (GACC-only by design).

**Locks.** Each source's probe now takes its own advisory lock (GACC's key is
unchanged), with the same wait (Routine) / try (poller) split. A fourth
`periodic` lock serialises the export cycle: the Routine's `--periodic-run`
waits for a poller-started cycle and then no-ops on the already-published
period, so two briefings can't be built for one month.

**What the Routine sees.** When the poller has already ingested a month and
built the bundle, the next Routine fire reads it as a no-op ("data_period …
already published"). The Chat Space alert, which carries the bundle, is the
signal that it happened.

**Migration.** The old `scripts/launchd/gacc_poll.sh` is now a shim that
runs `source_poll.sh`, so an agent installed under the old label polls all
three sources as soon as the checkout has this change. Re-run
`scripts/launchd/install_source_poll.sh` to move to the new label (it boots
out and removes `com.meridian.gacc-poll`); logs move to
`logs/source-poll.log`.
