#!/bin/sh
# Runs the simulation workloads of dst/redwall_dst_sweep.erl on a range of
# seeds.
#
# Usage: dst/sweep.sh -s FIRST [-n SEEDS] [-m MINUTES] [-w WORKLOAD]
#                     [-j JOBS] [-o DIR]
#
#   -s FIRST     The first seed.
#   -n SEEDS     The number of seeds. The default is 1. Each workload runs
#                each seed.
#   -m MINUTES   No run starts after this time. The default is 60.
#   -w WORKLOAD  The name of one workload. The default is every workload
#                without a planted defect. An unknown name prints the names.
#   -j JOBS      The number of nodes that run at the same time. The default
#                is the number of processors minus 2, and at least 1.
#   -o DIR       The directory of the results. The default is
#                _build/sweep. The script deletes earlier results in DIR.
#
# To repeat one run:
#
#   dst/sweep.sh -w WORKLOAD -s SEED
#
# An Erlang node runs at most 5 seeds of each workload. The simulation
# depends on the order of pids, and the pids of a node start again at the
# lowest value after about one million processes.
#
# An Erlang node runs the workloads of one suite only. The suites of the
# applications in layers/ change the module `supervisor' of Erlang/OTP in
# their node.
#
# A run is unreliable if the real clock decided a part of the schedule. The
# sweep discards an unreliable run without a violated invariant if a second
# run of the seed passes.
#
# If a node crashes, DIR/crash-SUITE-SEED.dump has its crash dump. SEED is
# the first seed of the node.
#
# A defect of Erlang/OTP 28 can stop a node with the message `no next heap size
# found' and a size near 2^64. `binary_to_term/1' can corrupt the heap size of
# its process. docs/verification.md, "Nightly sweep", describes two defects
# that have this effect. The script runs the seeds of such a node one more
# time. The sweep does not complete if the second node stops too.
#
# DIR/failures.jsonl has one JSON object for each failure. DIR/summary.json
# has the numbers of runs, failures and discarded runs, and in `otp_crashes'
# the number of nodes that ran again. The exit status is:
#
#   0  no run failed
#   1  at least one run failed
#   2  the sweep did not complete, for example because a node stopped
set -e
cd "$(dirname "$0")/.."
batch=5

# The script calls itself with `--worker' for each node that runs at the
# same time. A worker runs every JOBS-th batch of seeds.
if [ "$1" = "--worker" ]; then
    index=$2
    disk=$SWEEP_DIR/disk/$index
    mkdir -p "$disk"

    # Runs the batch of seeds in an Erlang node, and sets `status'.
    run_node() {
        status=0
        # shellcheck disable=SC2086
        ERL_CRASH_DUMP=$SWEEP_DIR/crash-$select-$first.dump REDWALL_DST_DISK_DIR=$disk \
            erl +S 1 -noshell $SWEEP_PATHS \
            -eval 'redwall_dst_sweep:main().' \
            -extra "$SWEEP_DIR" "$select" "$first" "$count" "$SWEEP_DEADLINE" \
            >"$log" 2>&1 || status=$?
        return "$status"
    }

    # Whether the node stopped with the defect of Erlang/OTP that the header
    # describes. The size in the message is a negative number, which the
    # emulator prints without a sign. A node that recorded a failure does not
    # run again, because its failures would be in the results two times.
    otp_crash() {
        grep -q '^no next heap size found: 1844674407[0-9]*, offset' "$log" &&
            [ ! -s "$SWEEP_DIR/failures-$select-$first.jsonl" ]
    }

    while :; do
        offset=$((index * batch))
        [ "$offset" -lt "$SWEEP_SEEDS" ] || break
        [ "$(date +%s)" -lt "$SWEEP_DEADLINE" ] || break
        count=$((SWEEP_SEEDS - offset))
        [ "$count" -le "$batch" ] || count=$batch
        first=$((SWEEP_FIRST + offset))
        for select in $SWEEP_SELECT; do
            log=$SWEEP_DIR/log-$select-$first
            if ! run_node && otp_crash; then
                echo "The node of $select for the seeds from $first on stopped with a defect of Erlang/OTP. The seeds run again."
                echo "$select $first" >>"$SWEEP_DIR/otp-crashes"
                rm -f "$SWEEP_DIR/crash-$select-$first.dump"
                run_node || true
            fi
            if [ "$status" -ne 0 ]; then
                echo "The node of $select for the seeds from $first on stopped:"
                head -c 4000 "$log"
                echo "$select $first" >>"$SWEEP_DIR/broken"
                exit 0
            fi
            grep -E '^(FAILED|DISCARDED) ' "$log" || rm "$log"
        done
        index=$((index + SWEEP_JOBS))
    done
    exit 0
fi

first=
seeds=1
minutes=60
workload=all
dir=_build/sweep
jobs=$(($( (getconf _NPROCESSORS_ONLN || echo 3) 2>/dev/null) - 2))
[ "$jobs" -ge 1 ] || jobs=1
while getopts s:n:m:w:j:o: option; do
    case $option in
        s) first=$OPTARG ;;
        n) seeds=$OPTARG ;;
        m) minutes=$OPTARG ;;
        w) workload=$OPTARG ;;
        j) jobs=$OPTARG ;;
        o) dir=$OPTARG ;;
        *) exit 2 ;;
    esac
done
for number in "$first" "$seeds" "$minutes" "$jobs"; do
    case $number in
        '' | *[!0-9]*)
            echo "-s, -n, -m and -j need a number. -s is required." >&2
            exit 2
            ;;
    esac
done
case $workload in
    all) select="redwall_dst_tests etx_dst_tests redwall_registry_dst_tests" ;;
    '' | *[!a-z0-9_]*)
        echo "The name of a workload has lower-case letters, digits and _ only." >&2
        exit 2
        ;;
    *) select=$workload ;;
esac

mkdir -p "$dir"
dir=$(cd "$dir" && pwd)
rm -rf "${dir:?}"/failures* "$dir"/runs-* "$dir"/log-* "$dir"/crash-* "$dir"/broken "$dir"/otp-crashes "$dir"/summary.json "${dir:?}"/lib "${dir:?}"/disk

# The nodes load a copy of the compiled code, as in dst/run.sh. The scripts
# use the same lock, so that they do not compile at the same time.
compile_lock=_build/dst-compile.lock
until mkdir "$compile_lock" 2>/dev/null; do
    holder=$(cat "$compile_lock/pid" 2>/dev/null || true)
    if [ -n "$holder" ] && ! kill -0 "$holder" 2>/dev/null; then
        rm -rf "$compile_lock"
    else
        sleep 1
    fi
done
echo $$ >"$compile_lock/pid"
trap 'rm -rf "$compile_lock"' EXIT
trap 'exit 130' INT TERM
rebar3 as dst,test compile >"$dir/compile.log" 2>&1 || {
    cat "$dir/compile.log" >&2
    exit 2
}
build=_build/dst+test
paths=
for source in lib/redwall/ebin lib/redwall/dst lib/redwall/test lib/redwall_peace/ebin \
    lib/redwall_registry/ebin lib/redwall_registry/dst lib/etx/ebin lib/etx/dst \
    lib/eta/ebin lib/peace/ebin; do
    # A checkout in _checkouts/ replaces the dependency of the same name.
    from=$build/$source
    [ ! -d "$build/checkouts/${source#lib/}" ] || from=$build/checkouts/${source#lib/}
    mkdir -p "$dir/$(dirname "$source")"
    cp -R "$from" "$dir/$source"
    paths="$paths -pa $dir/$source"
done
rm -rf "$compile_lock"
trap - EXIT

SWEEP_DIR=$dir SWEEP_FIRST=$first SWEEP_SEEDS=$seeds SWEEP_SELECT=$select
SWEEP_JOBS=$jobs SWEEP_PATHS=$paths SWEEP_DEADLINE=$(($(date +%s) + minutes * 60))
export SWEEP_DIR SWEEP_FIRST SWEEP_SEEDS SWEEP_SELECT SWEEP_JOBS SWEEP_PATHS SWEEP_DEADLINE

start=$(date +%s)
index=0
while [ "$index" -lt "$jobs" ]; do
    "$0" --worker "$index" &
    index=$((index + 1))
done
wait

find "$dir" -maxdepth 1 -name 'failures-*.jsonl' -exec cat {} + >"$dir/failures.jsonl"
runs=$(find "$dir" -maxdepth 1 -name 'runs-*' -exec awk '{ n += $1 } END { print n + 0 }' {} + | awk '{ n += $1 } END { print n + 0 }')
failures=$(wc -l <"$dir/failures.jsonl" | tr -d ' ')
# The logs of the nodes without a failure or a discarded run are deleted.
discarded=$(find "$dir" -maxdepth 1 -name 'log-*' -exec cat {} + | grep -c '^DISCARDED ' || true)
otp_crashes=$(cat "$dir/otp-crashes" 2>/dev/null | wc -l | tr -d ' ')
broken=false
[ ! -e "$dir/broken" ] || broken=true
[ "$runs" -gt 0 ] || broken=true
printf '{"first":%d,"runs":%d,"failures":%d,"discarded":%d,"otp_crashes":%d,"broken":%s}\n' \
    "$first" "$runs" "$failures" "$discarded" "$otp_crashes" "$broken" >"$dir/summary.json"
echo "$runs runs, $failures failures, $discarded discarded, $otp_crashes nodes run again, $(($(date +%s) - start)) s. Results in $dir."
[ "$broken" = false ] || exit 2
[ "$failures" -eq 0 ] || exit 1
