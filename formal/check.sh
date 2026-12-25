#!/usr/bin/env bash
# Runs TLC on one model config.
#   usage: check.sh <ConfigBasenameWithout.cfg> [pass|fail]
# With `fail`, the script requires TLC to find a violation of an invariant
# or of a temporal property. Use `fail` for the configs with a planted bug
# and for the reachability configs.
# The TLC jar is $TLA2TOOLS_JAR if it is set, and the jar in formal/vendor
# otherwise.
set -euo pipefail
cd "$(dirname "$0")"

CFG="${1:?usage: check.sh <config-basename> [pass|fail]}"
EXPECT="${2:-pass}"
JAR="${TLA2TOOLS_JAR:-vendor/tla2tools-v1.8.0.jar}"
# A config whose name starts with "Resolver" belongs to MCResolver.tla, a
# config whose name starts with "Watch" belongs to MCWatch.tla, and a
# config whose name starts with "Session" belongs to MCSession.tla. A config
# whose name starts with "Owned" belongs to MCOwned.tla.
case "$CFG" in
  Resolver*) MODULE=MCResolver.tla ;;
  Watch*) MODULE=MCWatch.tla ;;
  Session*) MODULE=MCSession.tla ;;
  Owned*) MODULE=MCOwned.tla ;;
  *) MODULE=MCRecovery.tla ;;
esac
OUT="$(mktemp)"
META="$(mktemp -d)"
trap 'rm -rf "$OUT" "$META"' EXIT

set +e
# -deadlock disables deadlock checking. A bounded model has no enabled action
# after every epoch and every LSN is used. That state is not an error.
java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC \
  -workers auto -deadlock -noGenerateSpecTE -metadir "$META" \
  -config "${CFG}.cfg" "$MODULE" 2>&1 | tee "$OUT"
STATUS=${PIPESTATUS[0]}
set -e

if [ "$EXPECT" = "pass" ]; then
  exit "$STATUS"
fi
if [ "$STATUS" -ne 0 ] && grep -Eq "Invariant .* is violated|Temporal propert.* violated" "$OUT"; then
  echo "OK: expected violation was found"
  exit 0
fi
echo "ERROR: expected a violation, but TLC exited $STATUS without one"
exit 1
