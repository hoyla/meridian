#!/bin/bash
# Install (or reinstall) the release-day fast poller (Eurostat, HMRC, GACC) as
# a per-user launchd agent.
#   scripts/launchd/install_source_poll.sh            # install / update
#   scripts/launchd/install_source_poll.sh --remove   # uninstall
# Re-running is safe: it unloads any existing copy before loading the new one,
# and retires the GACC-only agent (com.meridian.gacc-poll) it replaces.
set -euo pipefail
LABEL=com.meridian.source-poll
LEGACY=com.meridian.gacc-poll
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
DEST="$HOME/Library/LaunchAgents/$LABEL.plist"
DOMAIN="gui/$(id -u)"

launchctl bootout "$DOMAIN/$LABEL" 2>/dev/null || true
launchctl bootout "$DOMAIN/$LEGACY" 2>/dev/null || true
rm -f "$HOME/Library/LaunchAgents/$LEGACY.plist"
if [[ "${1:-}" == "--remove" ]]; then
    rm -f "$DEST"
    echo "Removed $LABEL"
    exit 0
fi

[[ -x "$REPO/.venv/bin/python" ]] || { echo "No venv at $REPO/.venv" >&2; exit 1; }
mkdir -p "$HOME/Library/LaunchAgents" "$REPO/logs"
sed "s|__REPO__|$REPO|g" "$REPO/scripts/launchd/$LABEL.plist.template" > "$DEST"
launchctl bootstrap "$DOMAIN" "$DEST"
echo "Installed $LABEL → $DEST (repo: $REPO)"
echo "Tail the log: tail -f $REPO/logs/source-poll.log"
