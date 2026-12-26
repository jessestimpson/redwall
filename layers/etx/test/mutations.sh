#!/bin/sh
# Shows that the test behind the method `GEN' of layers/etx/VERIFIED.md can
# fail. Each mutation changes one place of layers/etx/src/etx.erl, in a copy
# of the file. etx_tests:model_test_/0 must pass without the mutation and
# must fail with it.
#
# Usage: layers/etx/test/mutations.sh
#
# The copy is in _build/etx-mutations. The exit status is 0 if the test
# rejects every mutation. It is 1 if the test does not reject a mutation,
# and 2 if the test fails without a mutation, or if a mutation does not
# apply or does not compile.
set -e
cd "$(dirname "$0")/../../.."
work=$PWD/_build/etx-mutations
rm -rf "$work"
mkdir -p "$work/mutant"

if ! rebar3 as layers,test compile >"$work/output.log" 2>&1; then
    cat "$work/output.log"
    exit 2
fi
# A copy of the build, so that another build has no effect on the tests.
for app in _build/layers+test/lib/* _build/layers+test/checkouts/*; do
    for part in ebin include test; do
        [ -d "$app/$part" ] || continue
        mkdir -p "$work/lib/$(basename "$app")"
        cp -RL "$app/$part" "$work/lib/$(basename "$app")/"
    done
done
paths=
for dir in "$work"/lib/*/ebin "$work"/lib/etx/test; do
    paths="$paths -pa $dir"
done

# The modules in the directory `mutant' replace the modules of the build.
run_test() {
    # shellcheck disable=SC2086
    erl -noshell -config config/test $paths -pa "$work/mutant" -eval "
        case eunit:test({generator, fun etx_tests:model_test_/0}, []) of ok -> halt(0); _ -> halt(1) end." \
        >"$work/output.log" 2>&1
}

if ! run_test; then
    cat "$work/output.log"
    echo "BROKEN   the test fails without a mutation"
    exit 2
fi

# mutate NAME OLD NEW: OLD must occur exactly once in etx.erl. The test must
# fail with a comparison of a result with the result of ets. The comparison
# can be of a later function than NAME.
mutate() {
    rm -rf "$work/mutant"
    mkdir "$work/mutant"
    file=$work/mutant/etx.erl
    cp layers/etx/src/etx.erl "$file"
    if ! OLD=$2 NEW=$3 perl -0pi -e \
        '$n = s/\Q$ENV{OLD}\E/$ENV{NEW}/g; END { exit($n == 1 ? 0 : 1) }' "$file"; then
        echo "BROKEN   $1: the mutation does not match one place of etx.erl"
        exit 2
    fi
    if ! ERL_LIBS=$work/lib erlc +debug_info -o "$work/mutant" "$file" >"$work/output.log" 2>&1; then
        cat "$work/output.log"
        echo "BROKEN   $1: the mutation does not compile"
        exit 2
    fi
    if run_test; then
        echo "SURVIVED $1: $2"
        survived=$((survived + 1))
    elif called=$(tr -d ' \n' <"$work/output.log" | grep -o 'comment,{[0-9]*,[a-z0-9_]*'); then
        echo "rejected $1: call $(echo "$called" | head -1 | sed 's/comment,{//; s/,/, /')"
    else
        cat "$work/output.log"
        echo "BROKEN   no comparison is in the report of the failure"
        exit 2
    fi
    count=$((count + 1))
}

count=0
survived=0

# insert_new/2 replaces an object.
mutate insert_new \
    'read_row(Tx, RowKey) =:= [] andalso has_no_row(Tx, Rest).' \
    'has_no_row(Tx, Rest).'

# delete_object/2 does not compare the object.
mutate delete_object \
    '_ = read_row(Tx, RowKey) =:= [Object] andalso redwall:clear(Tx, RowKey),' \
    '_ = redwall:clear(Tx, RowKey),'

# take/2 does not delete the object.
mutate take \
    'ok = redwall:clear(Tx, RowKey),
            [Object]' \
    '[Object]'

# next/2 returns the key of the argument.
mutate next \
    "key_match_spec([{'>', '\$1', {const, Key}}])" \
    "key_match_spec([{'>=', '\$1', {const, Key}}])"

# last/1 returns the first key.
mutate last \
    'redwall:get_range(Tx, Begin, End, [{reverse, true}, {limit, 1}])' \
    'redwall:get_range(Tx, Begin, End, [{limit, 1}])'

# select_delete/2 deletes no object.
mutate select_delete \
    'lists:foreach(fun(Key) -> ok = redwall:clear(Tx, row_key(Table, Key)) end, Keys),' \
    ''

echo "$count mutations, $survived not rejected."
[ "$survived" -eq 0 ]
