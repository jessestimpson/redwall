#!/usr/bin/env bash
# Checks one client history of a simulated run with Porcupine.
#   usage: check_history.sh <history.json> [time limit, for example 600s]
#          check_history.sh --build
# The history is written by dst/redwall_dst_history.erl. The script prints
# "ok", "ILLEGAL" or "unknown", and the number of operations checked. If
# the history is not strictly serializable, the script writes a visualization next
# to the history, with the extension .html. The script prints "unknown" if
# the check does not finish within the time limit. The default is 60s.
#
# The script builds the checker in _build/porcupine on first use. With
# --build the script only builds the checker. The script needs Go.
set -euo pipefail
if [ "${1:-}" != --build ]; then
  FILE="$(cd "$(dirname "${1:?usage: check_history.sh <history.json>}")" && pwd)/$(basename "$1")"
fi
cd "$(dirname "$0")/.."
BIN="$PWD/_build/porcupine/porcupine"
if [ ! -x "$BIN" ] || [ dst/porcupine/main.go -nt "$BIN" ]; then
  mkdir -p "$(dirname "$BIN")"
  (cd dst/porcupine && go build -o "$BIN" .)
fi
[ "$1" != --build ] || exit 0
"$BIN" -timeout "${2:-60s}" "$FILE" || {
  STATUS=$?
  [ "$STATUS" -eq 1 ] && "$BIN" -html "${FILE%.json}.html" "$FILE" >/dev/null || true
  exit "$STATUS"
}
