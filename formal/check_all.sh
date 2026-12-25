#!/usr/bin/env bash
# Runs a set of model configs. See README.md for each config.
#   usage: check_all.sh [resolver|watch|session|owned|recovery|quick|long|all]
# README.md states which set a change needs.
set -euo pipefail
cd "$(dirname "$0")"

QUICK_PASS="RecoverySafe RecoveryReads RecoveryStorage ResolverSafe ResolverSafeThreeEpochs ResolverSmallestGap WatchSafe SessionSafe SessionRestart SessionTwoWorkers SessionDrift SessionKeys SessionZombie SessionClose SessionCloseRestart SessionCloseKeys OwnedSafe OwnedBatch OwnedCleanup OwnedNoCompare"
# Planted bugs: each config must produce a counterexample.
QUICK_FAIL="RecoveryAckReplicasOnly RecoveryFewReplies RecoveryNoCas RecoveryNoReport RecoveryFewConfirms RecoveryNoRollback RecoveryNoInFlightLimit ResolverNoCheck ResolverNoBatchCheck ResolverNoGap WatchNoVerify WatchNoTrigger WatchNoRecheck SessionNoFence SessionAnswerWhileEnding SessionLeaseFromAnswer SessionShortGrace SessionNoCheck SessionNoClear SessionCloseHeld SessionCloseAnswer SessionCloseEarly OwnedNoEndRecord OwnedNoCheck OwnedKeepRow OwnedClearRecord OwnedClearForeign OwnedNoCleanup"
# Reachability: each config must reach the state that the invariant of the
# config says is never reached.
QUICK_REACH="RecoveryReachThirdEpoch RecoveryReachDiscard RecoveryReachCopy RecoveryReachRollback RecoveryReachReadSecondEpoch RecoveryReachStoreSecondEpoch ResolverReachConflict ResolverReachTooOldInEpoch ResolverReachTooOldAcrossEpochs ResolverReachCommitSecondEpoch ResolverReachTwoInBatch ResolverReachConflictInBatch WatchReachReady WatchReachResend WatchReachRollbackAnswer WatchReachReadyAfterTimeout SessionReachEnd SessionReachSuperseded SessionReachTakeover SessionReachSwitch SessionReachLostCommit SessionReachAbort SessionReachHeldWithDrift SessionReachEndWithDrift SessionReachLateCommit SessionReachStaleRead SessionReachClosed SessionReachClosedTakeover OwnedReachTake OwnedReachLateSet OwnedReachCleanConflict OwnedReachTwoCleanups OwnedReachSecondBatch OwnedReachRecordAgain"
LONG_PASS="RecoverySafeThreeEpochs RecoveryStorageThreeEpochs"

run() { # expectation configs...
  local expect="$1"; shift
  for cfg in "$@"; do
    echo "=== $cfg ($expect)"
    ./check.sh "$cfg" "$expect" | grep -E "No error has been found|Invariant .* is violated|Temporal propert.* violated|distinct states found, |Finished in|^OK:|^ERROR"
  done
}

# The configs whose name starts with the model name.
only() { # model configs...
  local model="$1"; shift
  for cfg in "$@"; do
    case "$cfg" in "$model"*) echo "$cfg" ;; esac
  done
}

case "${1:-quick}" in
  quick) run pass $QUICK_PASS; run fail $QUICK_FAIL $QUICK_REACH ;;
  resolver) run pass $(only Resolver $QUICK_PASS); run fail $(only Resolver $QUICK_FAIL $QUICK_REACH) ;;
  watch) run pass $(only Watch $QUICK_PASS); run fail $(only Watch $QUICK_FAIL $QUICK_REACH) ;;
  session) run pass $(only Session $QUICK_PASS); run fail $(only Session $QUICK_FAIL $QUICK_REACH) ;;
  owned) run pass $(only Owned $QUICK_PASS); run fail $(only Owned $QUICK_FAIL $QUICK_REACH) ;;
  recovery) run pass $(only Recovery $QUICK_PASS); run fail $(only Recovery $QUICK_FAIL $QUICK_REACH) ;;
  long) run pass $LONG_PASS ;;
  all) run pass $QUICK_PASS $LONG_PASS; run fail $QUICK_FAIL $QUICK_REACH ;;
  *) echo "usage: check_all.sh [resolver|watch|session|owned|recovery|quick|long|all]" >&2; exit 2 ;;
esac
