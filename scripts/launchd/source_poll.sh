#!/bin/bash
# One tick of the release-day fast poller (Eurostat, HMRC, GACC). Fired every
# 5 minutes by launchd (com.meridian.source-poll.plist); the cadence logic
# lives in release_calendar.poll_plan, so most ticks exit in well under a
# second without a network request. See
# dev_notes/2026-12-09-gacc-drop-day-polling.md.
set -euo pipefail
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO"
mkdir -p logs
exec >>"logs/source-poll.log" 2>&1
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="
exec "$REPO/.venv/bin/python" scrape.py --source-poll
