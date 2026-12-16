#!/usr/bin/env bash
# Run Meridian's dry runs against a database with writes refused.
#
#   scripts/readonly_dry_run.sh /path/to/the/checkout/that/owns/the/database [months]
#
# The code that runs is THIS checkout's: normally a temporary fresh clone of
# a branch under review. The database, and the Python environment, are those
# of the checkout named in the first argument: its .env is read for
# DATABASE_URL only, and its .venv supplies the interpreter. Nothing is
# written to that checkout, and nothing is written to the database:
#
#   * every connection is opened with default_transaction_read_only=on, so
#     Postgres itself refuses any write, and the script stops before running
#     anything if it cannot confirm that setting is in force;
#   * each command is a dry run that computes in memory and prints;
#   * no bytecode is written (PYTHONDONTWRITEBYTECODE).
#
# Output goes to stdout: one section per command, with the command's stderr
# shown only when it fails. The database URL is never printed.
set -uo pipefail

if [ $# -lt 1 ]; then
    echo "usage: $0 /path/to/the/checkout/that/owns/the/database [months]" >&2
    exit 2
fi
OWNER="$(cd "$1" && pwd)"
MONTHS="${2:-24}"
HERE="$(cd "$(dirname "$0")/.." && pwd)"
PY="$OWNER/.venv/bin/python"
if [ ! -x "$PY" ]; then
    echo "no interpreter at $PY" >&2
    exit 2
fi
if [ "$HERE" = "$OWNER" ]; then
    echo "note: running the owning checkout's own code (no separate clone)"
fi
cd "$HERE"
export PYTHONDONTWRITEBYTECODE=1

DATABASE_URL="$("$PY" -c "
import sys
from dotenv import dotenv_values
print(dotenv_values(sys.argv[1]).get('DATABASE_URL') or '')
" "$OWNER/.env")"
if [ -z "$DATABASE_URL" ]; then
    echo "DATABASE_URL not found in $OWNER/.env" >&2
    exit 2
fi
export DATABASE_URL
export PGOPTIONS='-c default_transaction_read_only=on'

GUARD="$("$PY" -c "
import os, psycopg2
conn = psycopg2.connect(os.environ['DATABASE_URL'])
cur = conn.cursor()
cur.execute('SHOW transaction_read_only')
print(cur.fetchone()[0])
" 2>&1)"
echo "read-only guard: $GUARD"
if [ "$GUARD" != "on" ]; then
    echo "The connection is not read-only, so nothing was run." >&2
    exit 3
fi
echo "code: $(git -C "$HERE" log --oneline -1 2>/dev/null || echo 'not a git checkout')"
echo "months: $MONTHS"

ERR="$(mktemp)"
trap 'rm -f "$ERR"' EXIT
# run_cmd MODE TITLE COMMAND...   prints the command's stdout.
# MODE "all" prints everything; MODE "first" prints only as far as the
# "Fixed places" heading, for a month where only the opening lines are wanted.
run_cmd() {
    local mode="$1"
    local title="$2"
    shift 2
    echo
    echo "################ $title"
    local code
    if [ "$mode" = "first" ]; then
        "$@" 2>"$ERR" | sed -n '1,/^Fixed places/p'
        code=${PIPESTATUS[0]}
    else
        "$@" 2>"$ERR"
        code=$?
    fi
    if [ "$code" -ne 0 ]; then
        echo "---- exit $code; last lines of stderr:"
        tail -n 25 "$ERR"
    fi
    if grep -qi "read-only transaction" "$ERR"; then
        echo "---- a write was attempted and refused:"
        grep -i "read-only transaction" "$ERR" | head -n 5
    fi
}

run_cmd all "comparative facts, dry run" \
    "$PY" scrape.py --analyse comparative-facts --facts-dry-run --facts-anchors "$MONTHS"
run_cmd all "release brief, latest month" \
    "$PY" scrape.py --brief-dry-run --brief-months "$MONTHS"
run_cmd first "release brief, January and February 2025 together (a combined release)" \
    "$PY" scrape.py --brief-dry-run --brief-period 2025-02 --brief-months 1
run_cmd first "release brief, February 2026 (year-earlier month inside a combined release)" \
    "$PY" scrape.py --brief-dry-run --brief-period 2026-02 --brief-months 1
run_cmd all "GACC snapshot replay, dry run" \
    "$PY" scrape.py --gacc-replay-snapshots --dry-run
run_cmd all "inventory" \
    "$PY" scripts/readonly_inventory.py
echo
echo "################ done"
