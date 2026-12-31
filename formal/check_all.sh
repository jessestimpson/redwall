#!/usr/bin/env bash
# Runs a set of model configs. See README.md for each config.
#   usage: check_all.sh [resolver|watch|session|owned|recovery|all]
# README.md states which set a change needs.
set -euo pipefail
cd "$(dirname "$0")"

PASS="RecoverySafe RecoveryReads RecoveryFourEpochs RecoveryChange RecoveryChangeThreeEpochs RecoveryChangeReads ResolverSafe ResolverSmallestGap WatchSafe SessionSafe SessionRestart SessionTwoWorkers SessionDrift SessionZombie SessionClose SessionCloseRestart SessionCloseZombie OwnedSafe OwnedBatch OwnedCleanup OwnedNoCompare"
# Planted bugs: each config must produce a counterexample.
FAIL="RecoveryAckEarly RecoveryNoCas RecoveryNoReport RecoveryFewConfirms RecoveryNoRollback RecoveryNoInFlightLimit RecoveryNoRecordCopy RecoveryChangeNoCas RecoveryChangeEarlyRemove RecoveryChangeMissingRecords RecoveryChangeLateAdd RecoveryChangeReadsLateAdd RecoveryChangeUnknownAbort RecoveryChangeRepeatedWrite ResolverNoCheck ResolverNoBatchCheck ResolverNoGap WatchNoVerify WatchNoTrigger WatchNoRecheck SessionNoFence SessionAnswerWhileEnding SessionLeaseFromAnswer SessionShortGrace SessionCloseHeld SessionCloseAnswer SessionCloseEarly OwnedNoEndRecord OwnedNoCheck OwnedKeepRow OwnedClearRecord OwnedClearForeign OwnedNoCleanup"
# Reachability: each config must reach the state that the invariant of the
# config says is never reached.
REACH="RecoveryReachThirdEpoch RecoveryReachDiscard RecoveryReachKeep RecoveryReachRollback RecoveryReachNewMember RecoveryReachLateJoin RecoveryReachReadSecondEpoch RecoveryReachFollowSecondEpoch RecoveryReachReplace RecoveryReachRecoverFromAdded RecoveryReachWriteRefused RecoveryReachUnknownWrite ResolverReachConflict ResolverReachTooOldInEpoch ResolverReachTooOldAcrossEpochs ResolverReachCommitSecondEpoch ResolverReachTwoInBatch ResolverReachConflictInBatch WatchReachReady WatchReachResend WatchReachRollbackAnswer WatchReachReadyAfterTimeout SessionReachEnd SessionReachSuperseded SessionReachTakeover SessionReachSwitch SessionReachLostCommit SessionReachHeldWithDrift SessionReachEndWithDrift SessionReachLateCommit SessionReachStaleRead SessionReachClosed SessionReachClosedTakeover OwnedReachTake OwnedReachLateSet OwnedReachCleanConflict OwnedReachTwoCleanups OwnedReachSecondBatch OwnedReachRecordAgain"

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

case "${1:-all}" in
  all) run pass $PASS; run fail $FAIL $REACH ;;
  resolver) run pass $(only Resolver $PASS); run fail $(only Resolver $FAIL $REACH) ;;
  watch) run pass $(only Watch $PASS); run fail $(only Watch $FAIL $REACH) ;;
  session) run pass $(only Session $PASS); run fail $(only Session $FAIL $REACH) ;;
  owned) run pass $(only Owned $PASS); run fail $(only Owned $FAIL $REACH) ;;
  recovery) run pass $(only Recovery $PASS); run fail $(only Recovery $FAIL $REACH) ;;
  *) echo "usage: check_all.sh [resolver|watch|session|owned|recovery|all]" >&2; exit 2 ;;
esac
