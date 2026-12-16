#!/bin/bash
# Legacy entry point: agents installed before 2026-12-16 as
# com.meridian.gacc-poll run this file. It now runs the all-source poller, so
# an existing install picks up Eurostat and HMRC without reinstalling. Re-run
# scripts/launchd/install_source_poll.sh to move to the new label and retire
# this shim.
exec "$(dirname "$0")/source_poll.sh"
