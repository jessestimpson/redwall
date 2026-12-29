#!/bin/sh
# Runs the suites with simulated runs. Each test runs in an Erlang node of
# its own, and several nodes run at the same time.
#
# Usage: dst/run.sh [-j JOBS] [-s SUITE] [-q] [-p PART/PARTS] [TEST...]
#
#   -j JOBS   The number of nodes that run at the same time. The default is
#             the number of processors minus 2, and at least 1.
#   -s SUITE  The suite. The default is `dst'.
#               dst        The simulation, redwall_dst_tests.
#               porcupine  The check of strict serializability,
#                          redwall_dst_porcupine_tests. Needs Go.
#               trace      The trace validation, redwall_dst_trace_tests and
#                          redwall_dst_session_trace_tests. Needs Java.
#               registry   The simulation of layers/redwall_registry,
#                          redwall_registry_dst_tests.
#               etx        The simulation of layers/etx, etx_dst_tests.
#   -q        The quick form of the suite `dst'. A test runs about 1 seed
#             in 10, and does not assert the limits of its statistics. The
#             script leaves out the tests with a planted defect.
#   -p PART/PARTS
#             Runs one part of the tests, for example 2/4. The script sorts
#             the names of the tests, and test number I is in part
#             (I - 1) modulo PARTS, plus 1. Each test is in exactly one
#             part. The option cannot be used with TEST.
#   TEST      The name of a test, for example faults_1_test_. The default
#             is every test of the suite. If two modules of the suite have
#             the test, the script runs both. MODULE:TEST names one of them.
#
# Each node has one scheduler thread. The output of each test is in
# _build/SUITE-logs/TEST.log, and in _build/quick-logs with -q. For the
# suite `trace' the name of the file starts with the name of the module.
# The exit status is 0 if every test passed.
#
# The script compiles the code and copies the result to
# _build/SUITE-logs/lib. The nodes load the copy. A change of the source, or
# another suite that compiles at the same time, has no effect on the tests
# that run. The script stops if the same suite runs already.
#
# The tests that took longest in the previous run start first. The times of
# the previous run are in _build/SUITE-logs/times. A run with TEST or with -p
# does not change that file.
#
# After the tests of the suites `dst' and `etx', the script prints the sums of the
# statistics of the shards of the runs without faults and of the runs with
# faults. With -p, the sums are the sums of the tests of the part.
set -e
cd "$(dirname "$0")/.."

if [ "$1" = "--one" ]; then
    # The script calls itself with `--one LOGS MODULE:TEST'.
    logs=$2
    module=${3%%:*}
    test=${3#*:}
    name=$test
    case $module in
    *trace_tests) name=$module.$test ;;
    esac
    paths=
    for dir in "$PWD/$logs"/lib/redwall/ebin "$PWD/$logs"/lib/redwall/dst "$PWD/$logs"/lib/redwall/test "$PWD/$logs"/lib/eta/ebin "$PWD/$logs"/lib/peace/ebin "$PWD/$logs"/lib/redwall_peace/ebin "$PWD/$logs"/lib/redwall_registry/ebin "$PWD/$logs"/lib/redwall_registry/dst "$PWD/$logs"/lib/etx/ebin "$PWD/$logs"/lib/etx/dst; do
        paths="$paths -pa $dir"
    done
    # The directory of the simulated disk of the test. The tests run at
    # the same time, so each test has a directory of its own.
    disk=$PWD/$logs/disk/$name
    mkdir -p "$disk"
    start=$(date +%s)
    status=ok
    # shellcheck disable=SC2086
    REDWALL_DST_DISK_DIR=$disk REDWALL_DST_STATS_DIR=$PWD/$logs erl +S 1 -noshell $paths -eval "
        case eunit:test({generator, $module, $test}, [verbose]) of
            ok -> halt(0);
            _ -> halt(1)
        end." >"$logs/$name.log" 2>&1 || status=FAILED
    seconds=$(($(date +%s) - start))
    echo "$seconds $module:$test" >>"$logs/times.new"
    printf '%-7s %5d s  %s\n' "$status" "$seconds" "$name"
    [ "$status" = ok ]
    exit
fi

usage() {
    sed -n '/^# Usage/,/^# Each node/p' "$0" | sed '$d; s/^# \{0,1\}//' >&2
    exit 2
}

jobs=$(($( (getconf _NPROCESSORS_ONLN || echo 3) 2>/dev/null) - 2))
[ "$jobs" -ge 1 ] || jobs=1
suite=dst
quick=
part=
while getopts j:s:qp: option; do
    case $option in
    j) jobs=$OPTARG ;;
    s) suite=$OPTARG ;;
    q) quick=1 ;;
    p) part=$OPTARG ;;
    *) usage ;;
    esac
done
shift $((OPTIND - 1))
if [ -n "$part" ]; then
    [ $# -eq 0 ] || usage
    printf '%s\n' "$part" | grep -Eqx '[1-9][0-9]*/[1-9][0-9]*' || usage
    parts=${part#*/}
    part=${part%/*}
    [ "$part" -le "$parts" ] || usage
fi
case $suite in
dst) modules=redwall_dst_tests ;;
porcupine) modules=redwall_dst_porcupine_tests ;;
trace) modules=redwall_dst_trace_tests,redwall_dst_session_trace_tests ;;
registry) modules=redwall_registry_dst_tests ;;
etx) modules=etx_dst_tests ;;
*) usage ;;
esac
logs=_build/$suite-logs
if [ -n "$quick" ]; then
    [ "$suite" = dst ] || usage
    logs=_build/quick-logs
    export REDWALL_DST_QUICK=1
fi
mkdir -p "$logs"

# A lock is a directory with the process id of the script that holds it. A
# lock of a process that has ended is removed.
try_lock() {
    if ! mkdir "$1" 2>/dev/null; then
        holder=$(cat "$1/pid" 2>/dev/null || true)
        if [ -z "$holder" ] || kill -0 "$holder" 2>/dev/null; then
            return 1
        fi
        rm -rf "$1"
        mkdir "$1" 2>/dev/null || return 1
    fi
    echo $$ >"$1/pid"
}
compile_lock=_build/dst-compile.lock
held=
# shellcheck disable=SC2086
trap 'rm -rf $held' EXIT
trap 'exit 130' INT TERM
if ! try_lock "$logs/lock"; then
    echo "The suite runs already. See $logs/lock/pid." >&2
    exit 2
fi
held=$logs/lock

# Two suites do not compile at the same time.
until try_lock "$compile_lock"; do sleep 1; done
held="$logs/lock $compile_lock"
rebar3 as dst,test compile >"$logs/compile.log" 2>&1 || {
    cat "$logs/compile.log" >&2
    exit 1
}
build=_build/dst+test
rm -rf "${logs:?}/lib"
mkdir -p "$logs/lib/redwall" "$logs/lib/redwall_peace" "$logs/lib/redwall_registry" "$logs/lib/etx" "$logs/lib/eta" "$logs/lib/peace"
cp -R "$build/lib/redwall/ebin" "$build/lib/redwall/dst" "$build/lib/redwall/test" "$logs/lib/redwall"
cp -R "$build/lib/redwall_peace/ebin" "$logs/lib/redwall_peace"
cp -R "$build/lib/redwall_registry/ebin" "$build/lib/redwall_registry/dst" "$logs/lib/redwall_registry"
cp -R "$build/lib/etx/ebin" "$build/lib/etx/dst" "$logs/lib/etx"
for dep in eta peace; do
    if [ -d "$build/checkouts/$dep" ]; then
        cp -R "$build/checkouts/$dep/ebin" "$logs/lib/$dep"
    else
        cp -R "$build/lib/$dep/ebin" "$logs/lib/$dep"
    fi
done
rm -rf "$compile_lock"
held=$logs/lock
[ "$suite" != porcupine ] || dst/check_history.sh --build

rm -f "$logs"/*.stats "$logs"/*.log
: >"$logs/times.new"

# The names of the tests as MODULE:TEST.
all=$(erl -noshell -pa "$logs/lib/redwall/dst" -pa "$logs/lib/redwall_registry/dst" -pa "$logs/lib/etx/dst" -eval "
    [io:format(\"~s:~s~n\", [M, F]) || M <- [$modules], {F, 0} <- M:module_info(exports), lists:suffix(\"_test_\", atom_to_list(F))],
    halt().")
if [ $# -gt 0 ]; then
    tests=
    for name in "$@"; do
        found=$(printf '%s\n' "$all" | awk -v n="$name" '{ split($0, p, ":") } $0 == n || p[2] == n')
        if [ -z "$found" ]; then
            echo "The suite $suite has no test $name." >&2
            exit 2
        fi
        tests="$tests$found
"
    done
    tests=$(printf '%s' "$tests")
elif [ -n "$quick" ]; then
    tests=$(printf '%s\n' "$all" | grep -v '_is_found_test_$')
else
    tests=$all
fi
if [ -n "$part" ]; then
    tests=$(printf '%s\n' "$tests" | LC_ALL=C sort | awk -v part="$part" -v parts="$parts" '(NR - 1) % parts == part - 1')
    if [ -z "$tests" ]; then
        echo "Part $part of $parts has no test." >&2
        exit 2
    fi
fi

# The tests with a time from the previous run come first, longest first. A
# test without a time comes before them.
touch "$logs/times"
ordered=$(printf '%s\n' "$tests" | while read -r name; do
    seconds=$(awk -v n="$name" '$2 == n { print $1 }' "$logs/times")
    echo "${seconds:-999999} $name"
done | sort -rn | awk '{ print $2 }')

count=$(printf '%s\n' "$ordered" | wc -l | tr -d ' ')
echo "$count tests, $jobs at the same time, output in $logs"
start=$(date +%s)
result=0
printf '%s\n' "$ordered" | xargs -P "$jobs" -n 1 "$0" --one "$logs" || result=1
if [ $# -eq 0 ] && [ -z "$part" ]; then
    mv "$logs/times.new" "$logs/times"
fi
seconds=$(($(date +%s) - start))

# The sums of the statistics of the shards. A key that is not an atom is
# the reason of a failed recovery, and is left out.
{ [ "$suite" != dst ] && [ "$suite" != etx ]; } || [ -n "$quick" ] || erl -noshell -eval '
    [Dir] = init:get_plain_arguments(),
    Terms = [T || F <- filelib:wildcard(filename:join(Dir, "*.stats")), {ok, [T]} <- [file:consult(F)]],
    lists:foreach(
        fun(Kind) ->
            Maps = [M || {K, M} <- Terms, K =:= Kind],
            Sum = lists:foldl(
                fun(M, Acc) -> maps:merge_with(fun(_, A, B) -> A + B end, Acc, M) end, #{}, Maps),
            Atoms = lists:sort([{K, V} || {K, V} <- maps:to_list(Sum), is_atom(K)]),
            Maps =:= [] orelse io:format("~s, ~b shards: ~0p~n", [Kind, length(Maps), Atoms])
        end,
        [calm, faults, disconnects, controller_calm, controller_faults, controller_partitions,
         peace_calm, peace_faults, peace_controller_faults, peace_controller_partitions,
         pop_calm, pop_faults, pop_storage_kills, three_workers,
         sessions_calm, sessions_cuts, sessions_faults, sessions_partitions,
         closes_calm, closes_cuts, closes_faults,
         owned_cuts, owned_faults,
         rolling, full_restart]),
    halt().' -- "$logs"

if [ "$result" -eq 0 ]; then
    echo "All $count tests passed in $seconds s."
else
    echo "At least one test failed. Time: $seconds s."
fi
exit "$result"
