#!/bin/sh
# Shows that the tests behind the method `GEN' of VERIFIED.md can fail. Each
# mutation changes one place of a source file, in a copy of the repository.
# The named test must pass without the mutation and must fail with it.
#
# Usage: test/mutations.sh
#
# The copy is in _build/mutations. The exit status is 0 if the tests reject
# every mutation. It is 1 if a test does not reject a mutation, and 2 if a
# test fails without a mutation, or if a mutation does not apply or does not
# compile.
set -e
cd "$(dirname "$0")/.."
copy=$PWD/_build/mutations
rm -rf "$copy"
mkdir -p "$copy"
cp -R src include test config rebar.config "$copy/"
cd "$copy"

if ! rebar3 as test compile >output.log 2>&1; then
    cat output.log
    exit 2
fi
ebin=$copy/_build/test/lib/redwall/ebin

# run_test TEST: TEST is a term that eunit:test/1 accepts. The modules in the
# directory `mutant' replace the modules of the build.
run_test() {
    erl -noshell -config config/test -pa "$ebin" "$copy/_build/test/lib/redwall/test" "$copy/mutant" -eval "
        case eunit:test($1, []) of ok -> halt(0); _ -> halt(1) end." >output.log 2>&1
}

resolver() {
    echo "fun redwall_resolver_tests:$1/0"
}
backlog='{generator, fun redwall_resolver_tests:random_backlog_test_/0}'
batcher='fun redwall_version_batcher_tests:random_test/0'
client='{generator, fun redwall_tests:client_test_/0}'
atomic='fun redwall_atomic_tests:binary_random_test/0'
template='fun redwall_atomic_tests:template_random_test/0'

mkdir mutant
for test in "$(resolver random_test)" "$(resolver random_window_test)" "$backlog" "$(resolver random_batch_test)" "$batcher" "$client" "$atomic" "$template"; do
    if ! run_test "$test"; then
        cat output.log
        echo "BROKEN   $test fails without a mutation"
        exit 2
    fi
done

# mutate TEST NAME FILE OLD NEW: OLD must occur exactly once in FILE. The
# function NAME must be in the report of the failure, because TEST can have
# several functions.
mutate() {
    rm -rf mutant
    mkdir mutant
    file=mutant/$(basename "$3")
    cp "$3" "$file"
    if ! OLD=$4 NEW=$5 perl -0pi -e \
        '$n = s/\Q$ENV{OLD}\E/$ENV{NEW}/g; END { exit($n == 1 ? 0 : 1) }' "$file"; then
        echo "BROKEN   $2: the mutation does not match one place of $3"
        exit 2
    fi
    if ! erlc +debug_info -I include -I src -pa "$ebin" -o mutant "$file" >output.log 2>&1; then
        cat output.log
        echo "BROKEN   $2: the mutation of $3 does not compile"
        exit 2
    fi
    if run_test "$1"; then
        echo "SURVIVED $2: $4"
        survived=$((survived + 1))
    elif grep -q "$2/" output.log; then
        echo "rejected $2"
    else
        cat output.log
        echo "BROKEN   $2 is not in the report of the failure"
        exit 2
    fi
    count=$((count + 1))
}

count=0
survived=0

# T3. A read range does not find a written key after its first key.
mutate "$(resolver random_test)" random_test src/redwall_resolver.erl \
    'has_key_after(ets:next_lookup(Keys, Begin), End, ReadVersion, Keys) orelse
        has_range_write_after' \
    'has_range_write_after'

# T3. The MVCC window is one version too short.
mutate "$(resolver random_window_test)" random_window_test src/redwall_resolver.erl \
    'max(Oldest, Version - Window).' \
    'max(Oldest, Version - Window + 1).'

# T3. The removal of an old version of a key also removes a later version.
mutate "$backlog" random_backlog src/redwall_resolver.erl \
    'ets:lookup_element(Keys, Key, 2, 0) =:= Version andalso' \
    'ets:lookup_element(Keys, Key, 2, 0) >= Version andalso'

# T3. The rows of `key_versions' have only the keys of the last admitted
# transaction of a batch.
mutate "$(resolver random_batch_test)" random_batch_test src/redwall_resolver.erl \
    'lists:reverse(maps:get(writes, Transaction), Written)' \
    'lists:reverse(maps:get(writes, Transaction), [])'

# C1. A select includes the end of the range.
mutate "$client" select_random src/redwall_storage_ets.erl \
    'select_batch({Key, [Row]}, End, Read = #read{data = Data}, Left, Rows) when Key < End ->' \
    'select_batch({Key, [Row]}, End, Read = #read{data = Data}, Left, Rows) when Key =< End ->'

# C2. A read in the reverse order does not have the first key of the range.
mutate "$client" range_options_random src/redwall_storage_ets.erl \
    'Key >= From.' \
    'Key > From.'

# C2. A key selector with an offset below 1 counts one key too few.
mutate "$client" range_options_random src/redwall_tx.erl \
    'Count = 1 - Offset,' \
    'Count = max(1, -Offset),'

# X2. The answer to a request for a read version also goes to the transactions
# that asked after the request.
mutate "$batcher" random_test src/redwall_version_batcher.erl \
    'case Late of' \
    'case not Late of'

# X4. A range read returns a stored key that the transaction has cleared.
mutate "$client" range_options_random src/redwall_tx.erl \
    '<- Rows, not is_in_ranges(Key, Cleared)],' \
    '<- Rows, Cleared =/= none],'

# C4. A range read returns a write that the transaction made after the start
# of the read.
mutate "$client" futures_random src/redwall_tx.erl \
    'Merged = merged_rows(Table, View, {incl, Begin}' \
    'Merged = merged_rows(Table, view(Table, Begin, End), {incl, Begin}'

# The atomic operations on binaries. The value is not truncated to the size of
# the argument.
mutate "$atomic" binary_random_test src/redwall_atomic.erl \
    'binary:decode_unsigned(first_bytes(Value, Size), little)' \
    'binary:decode_unsigned(Value, little)'

# Versionstamps. The lowest key of a template has the index 1.
mutate "$template" template_random_test src/redwall_versionstamp.erl \
    '{complete(Template, {Version, 0}),' \
    '{complete(Template, {Version, 1}),'

# A range read applies the atomic operations of the transaction in the reverse
# order.
mutate "$client" atomic_random src/redwall_tx.erl \
    'lists:foldr(fun apply_to_row/2, Stored, Operations)' \
    'lists:foldl(fun apply_to_row/2, Stored, Operations)'

# A range read with a limit does not raise 1036 for an unreadable key before
# its last key.
mutate "$client" atomic_random src/redwall_tx.erl \
    'ok = check_readable(View, bounds_to_last(Last, PartBounds, Reverse)),' \
    'true = is_tuple(bounds_to_last(Last, PartBounds, Reverse)),'

# The keys that a versionstamped key can become do not include the keys that the
# transaction wrote before.
mutate "$client" atomic_random src/redwall_tx.erl \
    '| [{{w, Same}, unreadable} || Same <- Written]' \
    '| [{{w, Same}, unreadable} || Same <- Written, Same =:= none]'

# The StorageServer adds no version for an atomic operation that clears the key.
mutate "$client" atomic_random src/redwall_storage_ets.erl \
    'not_found -> clear_key(Key, LSN, Row, Store, Changes)' \
    'not_found -> Changes'

echo "$count mutations, $survived not rejected."
[ "$survived" -eq 0 ]
