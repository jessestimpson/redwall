%% @private
%% @doc The transaction of the client of redwall.
%%
%% A transaction is an ETS table of type `ordered_set'. {@link redwall} has
%% the documentation of each operation, and this module performs the
%% operation on the table. Only this module writes to the table.
%%
%% The table has these rows:
%%
%% <ul>
%% <li>`{db, Servers}': the options of the database.</li>
%% <li>`{state, open | committed | cancelled}'.</li>
%% <li>`{seq, N}': the last number for the order of the mutations and of
%%   the ranges.</li>
%% <li>`{backoff, Ms}': the backoff of the next `on_error/2'.</li>
%% <li>`{idempotency, auto}' and `{idempotency_id, Id}': the option for an
%%   idempotency id, and the id.</li>
%% <li>`{read_version, Version}': the read version, from the first read
%%   on.</li>
%% <li>`{{r, Key}}' and `{{rr, N}, Begin, End}': the read conflict keys and
%%   the read conflict ranges.</li>
%% <li>`{{w, Key}, {set, Value} | clear}': the last write of each key, for
%%   the reads of the same transaction.</li>
%% <li>`{{cr, N}, Begin, End}': the cleared key ranges.</li>
%% <li>`{{m, N}, Mutation}': the mutations in their order.</li>
%% <li>`{{watch, Reference}, Key, Value, Pid}': a watch that waits for the
%%   commit, and `{has_watches, true}'.</li>
%% <li>`{{storage_handle, Storage}, Handle}': the handle of a StorageServer
%%   on the node of the caller, from the first read on.</li>
%% <li>`{committed, CommitVersion, Index}': the commit version, and the
%%   index of the transaction in its batch.</li>
%% </ul>
-module(redwall_tx).

-include("redwall_eta.hrl").

-export([create/1, delete/1, set_option/2, read_latest/2]).
-export([get/2, get_range/4, get_key/2, select/5, get_mapped_range/5]).
-export([set/3, clear/2, clear_range/3]).
-export([watch/3, has_watches/1]).
-export([commit/1, reset/1, cancel/1, on_error/2]).
-export([get_read_version/1, set_read_version/2, get_committed_version/1, get_versionstamp/1]).
-export([add_read_conflict_key/2, add_read_conflict_range/3, is_read_only/1]).

-type transaction() :: redwall:transaction().
-type snapshot() :: redwall:snapshot().
-type key() :: redwall:key().
-type value() :: redwall:value().
-type version() :: redwall_cstate:version().

-define(TIMEOUT_MS, 5000).
%% DEFAULT_BACKOFF, DEFAULT_MAX_BACKOFF and FUTURE_VERSION_RETRY_DELAY of
%% `fdbclient/ClientKnobs.cpp', in milliseconds.
-define(BACKOFF_MS, 10).
-define(MAX_BACKOFF_MS, 1000).
-define(FUTURE_VERSION_RETRY_DELAY_MS, 10).

-define(TRANSACTION_TOO_OLD, 1007).
-define(FUTURE_VERSION, 1009).
-define(NOT_COMMITTED, 1020).
-define(COMMIT_UNKNOWN_RESULT, 1021).
-define(COMMIT_UNKNOWN_RESULT_FATAL, 1022).
-define(TRANSACTION_CANCELLED, 1025).
-define(PROCESS_BEHIND, 1037).
-define(GET_MAPPED_RANGE_READS_YOUR_WRITES, 2039).
-define(UNSUPPORTED_OPERATION, 2108).

-spec create(redwall:database()) -> transaction().
create({redwall_database, Servers}) ->
    Table = ets:new(redwall_transaction, [ordered_set, public]),
    Backoff = maps:get(retry_delay_ms, Servers, ?BACKOFF_MS),
    true = ets:insert(Table, [{db, Servers}, {state, open}, {seq, 0}, {backoff, Backoff}]),
    _ =
        maps:get(automatic_idempotency, Servers, false) andalso
            ets:insert(Table, {idempotency, auto}),
    {redwall_transaction, Table}.

%% @doc Deletes the table of the transaction. The future of each watch of
%% the transaction that waits for the commit gets the error 1025.
-spec delete(transaction()) -> true.
delete({redwall_transaction, Table}) ->
    ok = fail_watches(Table, ?TRANSACTION_CANCELLED),
    ets:delete(Table).

-spec set_option(transaction(), automatic_idempotency) -> ok.
set_option(Tx, automatic_idempotency) ->
    Table = open_table(Tx),
    true = ets:insert(Table, {idempotency, auto}),
    ok.

%% @doc Returns a read version, and the value of the key at that read
%% version, from a transaction of its own. The result is `error' if the
%% read raises an error of FoundationDB.
-spec read_latest(map(), key()) -> {ok, version(), {ok, value()} | not_found} | error.
read_latest(Servers, Key) ->
    Table = ets:new(redwall_transaction, [ordered_set, public]),
    true = ets:insert(Table, [{db, Servers}, {state, open}, {seq, 0}]),
    try
        Version = read_version(Table),
        case read_from_storage(Table, {key, Key}) of
            {ok, Value, _Written} ->
                {ok, Version, {ok, Value}};
            not_found ->
                {ok, Version, not_found}
        end
    catch
        error:{redwall_error, _Code} ->
            error
    after
        ets:delete(Table)
    end.

-spec get(transaction() | snapshot(), key()) -> value() | not_found.
get(TxOrSnapshot, Key) ->
    {Table, AddsConflict} = open_table_for_read(TxOrSnapshot),
    case read_own(Table, Key, AddsConflict) of
        {ok, Value} ->
            Value;
        not_found ->
            not_found
    end.

%% The value of the key as the transaction reads it: `{ok, Value}' or
%% `not_found'. The value is the write of this transaction, or the value
%% at the read version. With `AddsConflict', a read from a StorageServer
%% adds a read conflict key.
read_own(Table, Key, AddsConflict) ->
    ok = check_key(Table, Key),
    case ets:lookup(Table, {w, Key}) of
        [{_, {set, Value}}] ->
            {ok, Value};
        [{_, clear}] ->
            not_found;
        [] ->
            read_unwritten(Table, Key, AddsConflict)
    end.

read_unwritten(Table, Key, AddsConflict) ->
    case is_cleared(Table, Key) of
        true ->
            not_found;
        false ->
            read_stored(Table, Key, AddsConflict)
    end.

read_stored(Table, Key, AddsConflict) ->
    Result =
        case read_from_storage(Table, {key, Key}) of
            {ok, Value, _Written} ->
                {ok, Value};
            not_found ->
                not_found
        end,
    _ = AddsConflict andalso ets:insert(Table, {{r, Key}}),
    Result.

-spec get_range(
    transaction() | snapshot(),
    key() | redwall_key:selector(),
    key() | redwall_key:selector(),
    [{atom(), term()}]
) -> [{key(), value()}].
get_range(TxOrSnapshot, BeginOrSelector, EndOrSelector, Options) ->
    {Table, IsTransaction} = open_table_for_read(TxOrSnapshot),
    AddsConflict = IsTransaction andalso proplists:get_value(snapshot, Options, false) =/= true,
    Begin = range_bound(Table, BeginOrSelector, AddsConflict),
    End = range_bound(Table, EndOrSelector, AddsConflict),
    ok = check_bounds(Table, Begin, End),
    Limit = limit_option(Options),
    Reverse = not lists:member(proplists:get_value(reverse, Options, false), [false, 0]),
    Rows = merged_rows(Table, {incl, Begin}, {excl, End}, Reverse, Limit),
    _ = AddsConflict andalso add_range_conflict(Table, {Begin, End}, Rows, Reverse, Limit),
    Rows.

%% A bound of `get_range/4': a key, or the key of a key selector in a
%% database with the kind `list' or `binary'.
range_bound(Table, Bound, AddsConflict) ->
    case key_kind(Table) =/= any andalso redwall_key:is_selector(Bound) of
        true ->
            resolve_selector(Table, Bound, AddsConflict);
        false ->
            Bound
    end.

%% With a limit that the result reaches, the read conflict range ends at
%% the last key of the result, as in FoundationDB.
add_range_conflict(Table, {Begin, End}, Rows, Reverse, Limit) ->
    case length(Rows) =:= Limit of
        true ->
            {Last, _Value} = lists:last(Rows),
            add_limited_range_conflict(Table, {Begin, End}, Last, Reverse);
        false ->
            true = ets:insert(Table, {{rr, next_seq(Table)}, Begin, End})
    end.

add_limited_range_conflict(Table, {Begin, _End}, Last, false) ->
    true = ets:insert(Table, [{{rr, next_seq(Table)}, Begin, Last}, {{r, Last}}]);
add_limited_range_conflict(Table, {_Begin, End}, Last, true) ->
    true = ets:insert(Table, {{rr, next_seq(Table)}, Last, End}).

-spec get_key(transaction() | snapshot(), redwall_key:selector()) -> key().
get_key(TxOrSnapshot, Selector) ->
    {Table, AddsConflict} = open_table_for_read(TxOrSnapshot),
    resolve_selector(Table, Selector, AddsConflict).

resolve_selector(Table, Selector, AddsConflict) ->
    {Lowest, Highest} = redwall_key:space(key_kind(Table)),
    {Key, OrEqual, Offset} = redwall_key:selector(Selector),
    ok = check_bounds(Table, Key, Key),
    case Offset >= 1 of
        true ->
            key_above(Table, {Key, OrEqual, Offset}, Highest, AddsConflict);
        false ->
            key_below(Table, {Key, OrEqual, Offset}, Lowest, AddsConflict)
    end.

%% The key number `Offset' above `Key', or at or above `Key' without
%% `OrEqual'.
key_above(Table, {Key, OrEqual, Offset}, Highest, AddsConflict) ->
    Rows = merged_rows(Table, bound_above(Key, OrEqual), {excl, Highest}, false, Offset),
    case length(Rows) =:= Offset of
        true ->
            {Found, _Value} = lists:last(Rows),
            _ =
                AddsConflict andalso
                    ets:insert(Table, [{{rr, next_seq(Table)}, Key, Found}, {{r, Found}}]),
            Found;
        false ->
            _ = AddsConflict andalso ets:insert(Table, {{rr, next_seq(Table)}, Key, Highest}),
            Highest
    end.

bound_above(Key, true) ->
    {excl, Key};
bound_above(Key, false) ->
    {incl, Key}.

%% The key number `1 - Offset' below `Key', or at or below `Key' with
%% `OrEqual', counted from `Key' down.
key_below(Table, {Key, OrEqual, Offset}, Lowest, AddsConflict) ->
    Count = 1 - Offset,
    Rows = merged_rows(Table, {incl, Lowest}, bound_below(Key, OrEqual), true, Count),
    Found =
        case length(Rows) =:= Count of
            true ->
                {Last, _Value} = lists:last(Rows),
                Last;
            false ->
                Lowest
        end,
    _ = AddsConflict andalso add_conflict_below(Table, Found, Key, OrEqual),
    Found.

bound_below(Key, true) ->
    {incl, Key};
bound_below(Key, false) ->
    {excl, Key}.

add_conflict_below(Table, Found, Key, true) ->
    ets:insert(Table, [{{rr, next_seq(Table)}, Found, Key}, {{r, Key}}]);
add_conflict_below(Table, Found, Key, false) ->
    ets:insert(Table, [{{rr, next_seq(Table)}, Found, Key}]).

%% The keys between the bounds `Lower' and `Upper' with their values, as
%% this transaction reads them: the stored keys at the read version that
%% the transaction has not written and not cleared, and the keys that the
%% transaction has set. The result is in the order of the keys, or in the
%% reverse order with `Reverse', and has at most `Limit' keys.
%%
%% The StorageServer applies the limit and the order if the transaction
%% has changed no key between the bounds.
merged_rows(_Table, {_, Low}, {_, High}, _Reverse, _Limit) when Low > High ->
    [];
merged_rows(Table, Lower, Upper, Reverse, infinity) ->
    {ok, Rows} = read_from_storage(Table, {scan, Lower, Upper, #{}}),
    Merged = merge_by_key(own_sets(Table, Lower, Upper), unchanged_rows(Table, Rows)),
    in_read_order(Merged, Reverse);
merged_rows(Table, Lower, Upper, Reverse, Limit) ->
    case has_change_between(Table, Lower, Upper) of
        false ->
            Scan = {scan, Lower, Upper, #{limit => Limit, reverse => Reverse}},
            {ok, Rows} = read_from_storage(Table, Scan),
            [{Key, Value} || {Key, Value, _Written} <- Rows];
        true ->
            merged_parts(Table, {Lower, Upper}, Reverse, Limit, [])
    end.

%% The transaction has written or cleared a key between the keys of the
%% bounds, or one of the two keys.
has_change_between(Table, {_, Low}, {_, High}) ->
    WriteGuards = [{'>=', '$1', {const, Low}}, {'=<', '$1', {const, High}}],
    ClearGuards = [{'=<', '$1', {const, High}}, {'<', {const, Low}, '$2'}],
    ets:select_count(Table, [{{{w, '$1'}, '_'}, WriteGuards, [true]}]) > 0 orelse
        ets:select_count(Table, [{{{cr, '_'}, '$1', '$2'}, ClearGuards, [true]}]) > 0.

%% Reads the stored keys in parts, in the order of the read, and merges
%% each part with the sets of the transaction between the bounds of the
%% part, until the result has `Left' keys or the range has no more stored
%% key. A stored key can be a key that the transaction cleared, so a part
%% can give fewer keys than the part has.
merged_parts(_Table, none, _Reverse, _Left, Merged) ->
    Merged;
merged_parts(Table, {Lower, Upper}, Reverse, Left, Merged) ->
    Size = max(2 * Left, 16),
    Scan = {scan, Lower, Upper, #{limit => Size, reverse => Reverse}},
    {ok, Rows} = read_from_storage(Table, Scan),
    {{PartLower, PartUpper}, Rest} = part_and_rest(Rows, Size, {Lower, Upper}, Reverse),
    OwnRows = own_sets(Table, PartLower, PartUpper),
    StoredRows = unchanged_rows(Table, sort_by_key(Rows)),
    Part = in_read_order(merge_by_key(OwnRows, StoredRows), Reverse),
    case length(Part) >= Left of
        true ->
            Merged ++ lists:sublist(Part, Left);
        false ->
            merged_parts(Table, Rest, Reverse, Left - length(Part), Merged ++ Part)
    end.

%% The bounds that a part covers, and the bounds of the rest. The rest is
%% `none' after a part with fewer rows than the size of a part.
part_and_rest(Rows, Size, Bounds, _Reverse) when length(Rows) < Size ->
    {Bounds, none};
part_and_rest(Rows, _Size, {Lower, Upper}, false) ->
    {Last, _Value, _Written} = lists:last(Rows),
    {{Lower, {incl, Last}}, {{excl, Last}, Upper}};
part_and_rest(Rows, _Size, {Lower, Upper}, true) ->
    {Last, _Value, _Written} = lists:last(Rows),
    {{{incl, Last}, Upper}, {Lower, {excl, Last}}}.

sort_by_key(Rows) ->
    lists:keysort(1, Rows).

%% The stored rows that the transaction has not written and not cleared.
unchanged_rows(Table, Rows) ->
    [
        {Key, Value}
     || {Key, Value, _Written} <- Rows,
        not ets:member(Table, {w, Key}),
        not is_cleared(Table, Key)
    ].

%% The keys that the transaction has set between the bounds, in the order
%% of the keys.
own_sets(Table, Lower, Upper) ->
    Guards = [lower_guard(Lower), upper_guard(Upper)],
    ets:select(Table, [{{{w, '$1'}, {set, '$2'}}, Guards, [{{'$1', '$2'}}]}]).

lower_guard({incl, Key}) ->
    {'>=', '$1', {const, Key}};
lower_guard({excl, Key}) ->
    {'>', '$1', {const, Key}}.

upper_guard({incl, Key}) ->
    {'=<', '$1', {const, Key}};
upper_guard({excl, Key}) ->
    {'<', '$1', {const, Key}}.

merge_by_key(OwnRows, StoredRows) ->
    lists:ukeymerge(1, OwnRows, StoredRows).

in_read_order(Rows, true) ->
    lists:reverse(Rows);
in_read_order(Rows, false) ->
    Rows.

%% The StorageServer applies the limit only if the transaction has changed
%% no key of the range. Otherwise a stored result can be a key that the
%% transaction cleared, and the limit is applied after the merge.
-spec select(
    transaction() | snapshot(), key(), key(), ets:match_spec(), [{limit, pos_integer()}]
) -> [term()].
select(TxOrSnapshot, Begin, End, MatchSpec, Options) ->
    {Table, AddsConflict} = open_table_for_read(TxOrSnapshot),
    ok = check_bounds(Table, Begin, End),
    Limit = proplists:get_value(limit, Options, infinity),
    OwnRows = own_sets(Table, {incl, Begin}, {excl, End}),
    OwnResults = redwall_storage:select_rows(OwnRows, MatchSpec),
    StorageLimit = select_storage_limit(has_change_in_range(Table, Begin, End), Limit),
    {ok, Rows} = read_from_storage(Table, {select, Begin, End, MatchSpec, StorageLimit}),
    StoredResults = [
        Row
     || Row = {Key, _Result} <- Rows,
        not ets:member(Table, {w, Key}),
        not is_cleared(Table, Key)
    ],
    _ = AddsConflict andalso ets:insert(Table, {{rr, next_seq(Table)}, Begin, End}),
    Results = [Result || {_Key, Result} <- merge_by_key(OwnResults, StoredResults)],
    case Limit of
        infinity ->
            Results;
        _ ->
            lists:sublist(Results, Limit)
    end.

select_storage_limit(true, _Limit) ->
    infinity;
select_storage_limit(false, Limit) ->
    Limit.

-spec get_mapped_range(transaction(), key(), key(), redwall:mapper(), [
    {limit, non_neg_integer()} | {atom(), term()}
]) -> [redwall:mapped_kv()].
get_mapped_range(Tx, Begin, End, Mapper, Options) ->
    Table = open_table(Tx),
    ok = check_bounds(Table, Begin, End),
    Limit = limit_option(Options),
    _ =
        proplists:get_value(snapshot, Options, false) =:= true andalso
            error({redwall_error, ?UNSUPPORTED_OPERATION}),
    _ =
        lists:member(proplists:get_value(reverse, Options, false), [false, 0]) orelse
            error({unsupported, reverse}),
    Packed = packed_mapper(Mapper),
    case read_from_storage(Table, {mapped, Begin, End, {tuple, Packed}, Limit}) of
        {ok, Rows} ->
            Covered = covered_range(Begin, End, Rows, Limit),
            Ranges = [Covered | [Range || {_Row, Range, _Found} <- Rows]],
            ok = check_ranges_unchanged(Table, Ranges),
            true = ets:insert(Table, [conflict_row(Table, Range) || Range <- Ranges]),
            Rows;
        {error, {mapper, Reason}} ->
            error({redwall_error, redwall_mapper:code(Reason)})
    end.

packed_mapper({term, _Term}) ->
    error({unsupported, term_mapper});
packed_mapper(Mapper) when is_tuple(Mapper) ->
    redwall_tuple:pack(Mapper);
packed_mapper(Mapper) when is_binary(Mapper) ->
    Mapper;
packed_mapper(_Other) ->
    error(badarg).

%% The range that the result covers. With a limit that the result reaches,
%% the range ends after the last key, if that key is a binary.
covered_range(Begin, End, Rows, Limit) when length(Rows) =:= Limit ->
    case lists:last(Rows) of
        {{Last, _Value}, _Range, _Found} when is_binary(Last) ->
            {Begin, <<Last/binary, 0>>};
        _ ->
            {Begin, End}
    end;
covered_range(Begin, End, _Rows, _Limit) ->
    {Begin, End}.

%% `get_mapped_range/5' does not return the writes of the transaction, as
%% in FoundationDB.
check_ranges_unchanged(_Table, []) ->
    ok;
check_ranges_unchanged(Table, [{Begin, End} | Rest]) ->
    case has_change_in_range(Table, Begin, End) of
        true ->
            error({redwall_error, ?GET_MAPPED_RANGE_READS_YOUR_WRITES});
        false ->
            check_ranges_unchanged(Table, Rest)
    end.

%% The row of the transaction for a read conflict: a key for a range of
%% one key, and a range otherwise.
conflict_row(_Table, {Key, <<After/binary>>}) when is_binary(Key), After =:= <<Key/binary, 0>> ->
    {{r, Key}};
conflict_row(Table, {Begin, End}) ->
    {{rr, next_seq(Table)}, Begin, End}.

-spec set(transaction(), key(), value()) -> ok.
set(Tx, Key, Value) ->
    Table = open_table(Tx),
    ok = check_key(Table, Key),
    Mutation = {{m, next_seq(Table)}, {set, Key, Value}},
    true = ets:insert(Table, [{{w, Key}, {set, Value}}, Mutation]),
    fire_watches_of_key(Table, Key, {ok, Value}).

-spec clear(transaction(), key()) -> ok.
clear(Tx, Key) ->
    Table = open_table(Tx),
    ok = check_key(Table, Key),
    true = ets:insert(Table, [{{w, Key}, clear}, {{m, next_seq(Table)}, {clear, Key}}]),
    fire_watches_of_key(Table, Key, not_found).

%% A watch of the transaction on `Key' with a value other than `New' is
%% ready.
fire_watches_of_key(Table, Key, New) ->
    Guards = [{'==', '$2', {const, Key}}, {'=/=', '$3', {const, New}}],
    Watches = ets:select(Table, [{{{watch, '$1'}, '$2', '$3', '$4'}, Guards, [{{'$1', '$4'}}]}]),
    fire_watches(Watches, Table).

%% The cleared range replaces the earlier writes of the keys of the range.
-spec clear_range(transaction(), key(), key()) -> ok.
clear_range(Tx, Begin, End) ->
    Table = open_table(Tx),
    ok = check_bounds(Table, Begin, End),
    Guards = [{'>=', '$1', {const, Begin}}, {'<', '$1', {const, End}}],
    _ = ets:select_delete(Table, [{{{w, '$1'}, '_'}, Guards, [true]}]),
    Seq = next_seq(Table),
    true = ets:insert(Table, [{{cr, Seq}, Begin, End}, {{m, Seq}, {clear_range, Begin, End}}]),
    fire_watches_in_range(Table, Begin, End).

%% A watch of the transaction on a key of the range with a value is ready.
fire_watches_in_range(Table, Begin, End) ->
    Guards = [{'>=', '$2', {const, Begin}}, {'<', '$2', {const, End}}, {'=/=', '$3', not_found}],
    Watches = ets:select(Table, [{{{watch, '$1'}, '$2', '$3', '$4'}, Guards, [{{'$1', '$4'}}]}]),
    fire_watches(Watches, Table).

-spec watch(transaction(), key(), [{to, pid()}]) -> redwall:future().
watch(Tx, Key, Options) ->
    Table = open_table(Tx),
    Receiver = proplists:get_value(to, Options, self()),
    true = is_pid(Receiver) orelse error(badarg),
    Value = read_own(Table, Key, true),
    [{db, Servers}] = ets:lookup(Table, db),
    Future = redwall_watch:create(Receiver, ets:info(Table, owner), Servers, Key, Value),
    {redwall_future, MsgRef, {Pid, _Status, _Count}} = Future,
    true = ets:insert(Table, [{{watch, MsgRef}, Key, Value, Pid}, {has_watches, true}]),
    Future.

-spec has_watches(transaction() | snapshot()) -> boolean().
has_watches({redwall_snapshot, Tx}) ->
    has_watches(Tx);
has_watches({redwall_transaction, Table}) ->
    ets:member(Table, has_watches).

-spec commit(transaction()) -> ok.
commit(Tx) ->
    Table = open_table(Tx),
    try commit_mutations(Table) of
        ok ->
            follow_watches(Table)
    catch
        error:{redwall_error, Code} ->
            ok = fail_watches(Table, Code),
            error({redwall_error, Code})
    end.

commit_mutations(Table) ->
    case ets:select(Table, [{{{m, '_'}, '$1'}, [], ['$1']}]) of
        [] ->
            true = ets:insert(Table, [{state, committed}, {committed, -1, 0}]),
            ok;
        Mutations ->
            commit_to_proxy(Table, Mutations, idempotency_id(Table))
    end.

%% The idempotency id of the transaction, or `none'. A transaction with
%% the option gets its id at the first commit.
idempotency_id(Table) ->
    Option = ets:lookup(Table, idempotency),
    idempotency_id(Table, Option, ets:lookup(Table, idempotency_id)).

idempotency_id(_Table, [], _Kept) ->
    none;
idempotency_id(_Table, [{idempotency, auto}], [{idempotency_id, Id}]) ->
    Id;
idempotency_id(Table, [{idempotency, auto}], []) ->
    Id = redwall_idempotency:new(),
    true = ets:insert(Table, {idempotency_id, Id}),
    Id.

commit_to_proxy(Table, Mutations, Id) ->
    Transaction = proxy_transaction(Table, Mutations, Id),
    case redwall_epoch:commit_with_index(proxy(Table), Transaction, ?TIMEOUT_MS) of
        {ok, CommitVersion, Index} ->
            record_commit(Table, Id, CommitVersion, Index);
        {error, not_committed} ->
            error({redwall_error, ?NOT_COMMITTED});
        {error, transaction_too_old} ->
            error({redwall_error, ?TRANSACTION_TOO_OLD});
        {error, process_behind} ->
            error({redwall_error, ?PROCESS_BEHIND});
        {error, commit_unknown_result} ->
            commit_without_answer(Table, Id)
    end.

%% A transaction with an idempotency id writes the record of the id, and
%% has the lock key of the id as a read conflict key. The Proxy removes old
%% records of idempotency ids only in an epoch with a transaction that has
%% `idempotent'.
proxy_transaction(Table, Mutations, Id) ->
    #{
        read_version => commit_read_version(Table, Id),
        reads => ets:select(Table, [{{{r, '$1'}}, [], ['$1']}]) ++ idempotency_reads(Id),
        read_ranges => ets:select(Table, [{{{rr, '_'}, '$1', '$2'}, [], [{{'$1', '$2'}}]}]),
        mutations => Mutations ++ idempotency_mutations(Id),
        idempotent => Id =/= none
    }.

%% A transaction without a read has no read version. With an idempotency
%% id it has a read conflict key, so it needs one.
commit_read_version(Table, Id) ->
    case ets:lookup(Table, read_version) of
        [{_, Version}] ->
            Version;
        [] when Id =/= none ->
            read_version(Table);
        [] ->
            0
    end.

idempotency_reads(none) ->
    [];
idempotency_reads(Id) ->
    [redwall_idempotency:lock_key(Id)].

idempotency_mutations(none) ->
    [];
idempotency_mutations(Id) ->
    [{set_versionstamp, redwall_idempotency:key(Id)}].

record_commit(Table, Id, CommitVersion, Index) ->
    true = ets:insert(Table, [{state, committed}, {committed, CommitVersion, Index}]),
    expire_idempotency_record(Table, Id).

%% The record of the id is not needed after the commit. The message can be
%% lost. The Proxy then removes the record by its age.
expire_idempotency_record(_Table, none) ->
    ok;
expire_idempotency_record(Table, Id) ->
    try
        _ = redwall_epoch:expire(proxy(Table), [redwall_idempotency:key(Id)]),
        ok
    catch
        error:_ ->
            ok
    end.

%% A transaction with an idempotency id that is not committed cannot
%% commit later. FoundationDB raises 1007 for it too.
commit_without_answer(_Table, none) ->
    error({redwall_error, ?COMMIT_UNKNOWN_RESULT});
commit_without_answer(Table, Id) ->
    [{db, Servers}] = ets:lookup(Table, db),
    case determine_result(Servers, Id, maps:get(retry_delay_ms, Servers, ?BACKOFF_MS)) of
        {committed, CommitVersion, Index} ->
            record_commit(Table, Id, CommitVersion, Index);
        not_committed ->
            error({redwall_error, ?TRANSACTION_TOO_OLD})
    end.

%% Determines the result of a commit without an answer. See "Idempotency"
%% in the documentation of `redwall'. The function tries again after an
%% error, with the backoff of the database, until it has an answer.
%%
%% The keys of an idempotency id are keys of redwall itself, which are
%% tuples. The two transactions therefore have the kind `any'.
%%
%% After the commit of the clear of the lock key, the transaction with the
%% id cannot commit. The read version of the read of the record is at or
%% above that commit.
determine_result(Servers, Id, Backoff) ->
    Db = {redwall_database, Servers#{automatic_idempotency => false, keys => any}},
    Lock = {redwall_transaction, LockTable} = create(Db),
    Read = {redwall_transaction, ReadTable} = create(Db),
    try
        ok = clear(Lock, redwall_idempotency:lock_key(Id)),
        ok = commit(Lock),
        Snapshot = {redwall_snapshot, Read},
        ExpiredKey = redwall_idempotency:expired_key(),
        {get(Snapshot, ExpiredKey), get(Snapshot, redwall_idempotency:key(Id))}
    of
        {_Expired, {CommitVersion, Index}} ->
            {committed, CommitVersion, Index};
        {Expired, not_found} when is_integer(Expired) ->
            result_without_record(Id, Expired);
        {not_found, not_found} ->
            not_committed
    catch
        error:{redwall_error, _Code} ->
            timer:sleep(round(Backoff)),
            MaxBackoff = maps:get(max_retry_delay_ms, Servers, ?MAX_BACKOFF_MS),
            determine_result(Servers, Id, min(MaxBackoff, Backoff * 2))
    after
        ets:delete(LockTable),
        ets:delete(ReadTable)
    end.

%% The Proxy has removed the records of the ids that are older than
%% `Expired'. The result of a commit with such an id cannot be determined.
result_without_record(Id, Expired) ->
    case redwall_idempotency:time(Id) < Expired of
        true ->
            error({redwall_error, ?COMMIT_UNKNOWN_RESULT_FATAL});
        false ->
            not_committed
    end.

follow_watches(Table) ->
    case ets:member(Table, has_watches) of
        true ->
            Version = watch_version(Table),
            follow_each_watch(waiting_watches(Table), Table, Version);
        false ->
            ok
    end.

%% The version of a watch is the commit version, or the read version for a
%% transaction without a mutation.
watch_version(Table) ->
    case ets:lookup(Table, committed) of
        [{committed, -1, _Index}] ->
            read_version(Table);
        [{committed, CommitVersion, _Index}] ->
            CommitVersion
    end.

follow_each_watch([], _Table, _Version) ->
    ok;
follow_each_watch([{{watch, MsgRef}, _Key, _Value, Pid} | Rest], Table, Version) ->
    ok = redwall_watch:follow(Pid, MsgRef, Version),
    true = ets:delete(Table, {watch, MsgRef}),
    follow_each_watch(Rest, Table, Version).

%% The transaction keeps the option for an idempotency id.
-spec reset(transaction()) -> ok.
reset({redwall_transaction, Table}) ->
    ok = fail_watches(Table, ?TRANSACTION_CANCELLED),
    [{db, Servers}] = ets:lookup(Table, db),
    [{backoff, Backoff}] = ets:lookup(Table, backoff),
    Kept = ets:lookup(Table, idempotency) ++ kept_idempotency_id(Table),
    true = ets:delete_all_objects(Table),
    true = ets:insert(Table, [{db, Servers}, {state, open}, {seq, 0}, {backoff, Backoff} | Kept]),
    ok.

%% The transaction keeps the idempotency id unless the transaction is
%% committed. The next commit of a committed transaction is the commit of
%% another transaction.
kept_idempotency_id(Table) ->
    case ets:lookup(Table, state) of
        [{state, committed}] ->
            [];
        _ ->
            ets:lookup(Table, idempotency_id)
    end.

-spec cancel(transaction()) -> ok.
cancel({redwall_transaction, Table}) ->
    true = ets:insert(Table, {state, cancelled}),
    fail_watches(Table, ?TRANSACTION_CANCELLED).

-spec on_error(transaction(), integer() | {redwall_error, integer()}) -> ok.
on_error(Tx, {redwall_error, Code}) ->
    on_error(Tx, Code);
on_error({redwall_transaction, _} = Tx, ?NOT_COMMITTED) ->
    reset_and_back_off(Tx);
on_error({redwall_transaction, _} = Tx, ?COMMIT_UNKNOWN_RESULT) ->
    reset_and_back_off(Tx);
on_error({redwall_transaction, _} = Tx, ?PROCESS_BEHIND) ->
    reset_and_back_off(Tx);
on_error(Tx, ?TRANSACTION_TOO_OLD) ->
    reset_and_wait_for_version(Tx);
on_error(Tx, ?FUTURE_VERSION) ->
    reset_and_wait_for_version(Tx);
on_error(_Tx, Code) ->
    error({redwall_error, Code}).

reset_and_back_off({redwall_transaction, Table} = Tx) ->
    [{backoff, Backoff}] = ets:lookup(Table, backoff),
    [{db, Servers}] = ets:lookup(Table, db),
    MaxBackoff = maps:get(max_retry_delay_ms, Servers, ?MAX_BACKOFF_MS),
    true = ets:insert(Table, {backoff, min(MaxBackoff, Backoff * 2)}),
    ok = reset(Tx),
    timer:sleep(round(Backoff * rand:uniform())).

reset_and_wait_for_version(Tx) ->
    ok = reset(Tx),
    timer:sleep(?FUTURE_VERSION_RETRY_DELAY_MS).

-spec get_read_version(transaction() | snapshot()) -> version().
get_read_version(TxOrSnapshot) ->
    {Table, _AddsConflict} = open_table_for_read(TxOrSnapshot),
    read_version(Table).

-spec set_read_version(transaction(), version()) -> ok.
set_read_version(Tx, Version) ->
    Table = open_table(Tx),
    true = ets:insert(Table, {read_version, Version}),
    ok.

-spec get_committed_version(transaction()) -> version() | -1.
get_committed_version({redwall_transaction, Table}) ->
    [{committed, CommitVersion, _Index}] = ets:lookup(Table, committed),
    CommitVersion.

-spec get_versionstamp(transaction()) -> binary().
get_versionstamp({redwall_transaction, Table}) ->
    [{committed, CommitVersion, Index}] = ets:lookup(Table, committed),
    true = CommitVersion >= 0,
    <<CommitVersion:64, Index:16>>.

-spec add_read_conflict_key(transaction(), key()) -> ok.
add_read_conflict_key(Tx, Key) ->
    Table = open_table(Tx),
    ok = check_key(Table, Key),
    true = ets:insert(Table, {{r, Key}}),
    ok.

-spec add_read_conflict_range(transaction(), key(), key()) -> ok.
add_read_conflict_range(Tx, Begin, End) ->
    Table = open_table(Tx),
    ok = check_bounds(Table, Begin, End),
    true = ets:insert(Table, {{rr, next_seq(Table)}, Begin, End}),
    ok.

-spec is_read_only(transaction()) -> boolean().
is_read_only({redwall_transaction, Table}) ->
    ets:select_count(Table, [{{{m, '_'}, '_'}, [], [true]}]) =:= 0.

%% Reads from a StorageServer at the read version of the transaction. See
%% "StorageServers" in the documentation of `redwall'.
%%
%% A read by message tries the StorageServers of this node first. Such a
%% StorageServer is behind the read version by the time of one record in
%% most cases, and a wait for it is shorter than a message to another node.
read_from_storage(Table, Query) ->
    Version = read_version(Table),
    Storages = storages_in_read_order(Table, Version),
    case read_direct(Table, Storages, Query, Version) of
        {ok, Result} ->
            Result;
        too_old ->
            error({redwall_error, ?TRANSACTION_TOO_OLD});
        none ->
            {Here, Others} = lists:partition(fun is_on_this_node/1, Storages),
            Timeout = ?TIMEOUT_MS div length(Storages),
            read_by_message(Here ++ Others, Query, Version, Timeout, ?PROCESS_BEHIND)
    end.

%% The StorageServers of the database, in the order of this read version.
storages_in_read_order(Table, Version) ->
    [{db, #{storage := Storage}}] = ets:lookup(Table, db),
    case named_storages(Storage) of
        undefined ->
            error({redwall_error, ?PROCESS_BEHIND});
        [] ->
            error({redwall_error, ?PROCESS_BEHIND});
        [_ | _] = Storages ->
            {Before, From} = lists:split(erlang:phash2(Version, length(Storages)), Storages),
            From ++ Before;
        One ->
            [One]
    end.

named_storages(Storage) when is_function(Storage, 0) ->
    Storage();
named_storages(Storage) ->
    Storage.

%% Reads the table of each StorageServer on this node in this process,
%% until one of them has applied the read version.
read_direct(Table, Storages, Query, Version) ->
    [{db, Servers}] = ets:lookup(Table, db),
    case maps:get(direct, Servers, true) of
        true ->
            Here = [Storage || Storage <- Storages, is_on_this_node(Storage)],
            read_direct_each(Table, Here, Query, Version);
        false ->
            none
    end.

read_direct_each(_Table, [], _Query, _Version) ->
    none;
read_direct_each(Table, [Storage | Storages], Query, Version) ->
    Answer =
        case storage_handle(Table, Storage) of
            none ->
                gone;
            Handle ->
                read_handle(Handle, Query, Version)
        end,
    case Answer of
        {ok, Result} ->
            {ok, Result};
        too_old ->
            too_old;
        _BehindOrGone ->
            read_direct_each(Table, Storages, Query, Version)
    end.

%% The transaction keeps the handle of a StorageServer from the first read
%% on.
storage_handle(Table, Storage) ->
    case ets:lookup(Table, {storage_handle, Storage}) of
        [{_, Kept}] ->
            Kept;
        [] ->
            new_storage_handle(Table, Storage)
    end.

new_storage_handle(Table, Storage) ->
    case redwall_storage:handle(Storage) of
        {ok, Handle} ->
            true = ets:insert(Table, {{storage_handle, Storage}, Handle}),
            Handle;
        {error, _Reason} ->
            none
    end.

read_handle(Handle, Query, Version) ->
    Feature = required_feature(Query),
    case Feature =:= none orelse lists:member(Feature, maps:get(features, Handle, [])) of
        true ->
            redwall_storage:read_direct(Handle, Query, Version);
        false ->
            error({unsupported, Feature})
    end.

%% The feature that the handle of a StorageServer needs for a direct read.
required_feature({key, _Key}) ->
    none;
required_feature({scan, _Lower, _Upper, _Options}) ->
    scan;
required_feature({select, _Begin, _End, _MatchSpec, _Limit}) ->
    select;
required_feature({mapped, _Begin, _End, _Mapper, _Limit}) ->
    mapped_range.

is_on_this_node(Storage) when is_pid(Storage) ->
    node(Storage) =:= node();
is_on_this_node(Storage) when is_atom(Storage) ->
    true;
is_on_this_node({Name, Node}) when is_atom(Name), is_atom(Node) ->
    Node =:= node();
is_on_this_node(_Other) ->
    false.

%% Sends the read to each StorageServer in the order, until one of them
%% answers. `Code' is the error for the case that none answers.
read_by_message([], _Query, _Version, _Timeout, Code) ->
    error({redwall_error, Code});
read_by_message([Storage | Storages], Query, Version, Timeout, Code) ->
    case send_query(Storage, Query, Version, Timeout) of
        {error, transaction_too_old} ->
            error({redwall_error, ?TRANSACTION_TOO_OLD});
        {error, badarg} ->
            error(badarg);
        {error, {mapper, Reason}} ->
            {error, {mapper, Reason}};
        {error, {timeout, _}} ->
            read_by_message(Storages, Query, Version, Timeout, ?FUTURE_VERSION);
        {error, _Reason} ->
            read_by_message(Storages, Query, Version, Timeout, Code);
        Result ->
            Result
    end.

send_query(Storage, {key, Key}, Version, Timeout) ->
    redwall_storage:read_with_version(Storage, Key, Version, Timeout);
send_query(Storage, Scan = {scan, _Lower, _Upper, _Options}, Version, Timeout) ->
    redwall_storage:scan(Storage, Scan, Version, Timeout);
send_query(Storage, Select = {select, _Begin, _End, _MatchSpec, _Limit}, Version, Timeout) ->
    redwall_storage:select(Storage, Select, Version, Timeout);
send_query(Storage, Mapped = {mapped, _Begin, _End, _Mapper, _Limit}, Version, Timeout) ->
    redwall_storage:mapped_range(Storage, Mapped, Version, Timeout).

%% The read version of the transaction. The first call asks the Proxy.
read_version(Table) ->
    case ets:lookup(Table, read_version) of
        [{_, Version}] ->
            Version;
        [] ->
            new_read_version(Table)
    end.

new_read_version(Table) ->
    case redwall_epoch:read_version(proxy(Table), ?TIMEOUT_MS) of
        {ok, Version} ->
            true = ets:insert(Table, {read_version, Version}),
            Version;
        {error, _Reason} ->
            error({redwall_error, ?PROCESS_BEHIND})
    end.

%% The Proxy of the database of the transaction.
proxy(Table) ->
    [{db, #{proxy := Proxy}}] = ets:lookup(Table, db),
    case is_function(Proxy, 0) of
        true ->
            running_proxy(Proxy());
        false ->
            Proxy
    end.

running_proxy(undefined) ->
    error({redwall_error, ?PROCESS_BEHIND});
running_proxy(Process) ->
    Process.

open_table({redwall_transaction, Table}) ->
    ok = check_open(Table),
    Table.

%% The table of the transaction, and whether a read adds a read conflict.
open_table_for_read({redwall_transaction, Table}) ->
    ok = check_open(Table),
    {Table, true};
open_table_for_read({redwall_snapshot, {redwall_transaction, Table}}) ->
    ok = check_open(Table),
    {Table, false}.

check_open(Table) ->
    case ets:lookup(Table, state) of
        [{state, cancelled}] ->
            error({redwall_error, ?TRANSACTION_CANCELLED});
        [{state, _OpenOrCommitted}] ->
            ok
    end.

%% Raises `badarg' if the key is not a key of the kind of the database.
%% See `redwall_key'.
check_key(Table, Key) ->
    redwall_key:check(key_kind(Table), Key).

check_bounds(Table, Begin, End) ->
    Kind = key_kind(Table),
    ok = redwall_key:check_bound(Kind, Begin),
    redwall_key:check_bound(Kind, End).

key_kind(Table) ->
    [{db, Servers}] = ets:lookup(Table, db),
    maps:get(keys, Servers, any).

%% The transaction has written or cleared a key of the range.
has_change_in_range(Table, Begin, End) ->
    WriteGuards = [{'>=', '$1', {const, Begin}}, {'<', '$1', {const, End}}],
    ClearGuards = [{'<', '$1', {const, End}}, {'<', {const, Begin}, '$2'}],
    ets:select_count(Table, [{{{w, '$1'}, '_'}, WriteGuards, [true]}]) > 0 orelse
        ets:select_count(Table, [{{{cr, '_'}, '$1', '$2'}, ClearGuards, [true]}]) > 0.

%% The key is in a key range that the transaction cleared, and the
%% transaction has not written the key after that.
is_cleared(Table, Key) ->
    Guards = [{'=<', '$1', {const, Key}}, {'<', {const, Key}, '$2'}],
    ets:select_count(Table, [{{{cr, '_'}, '$1', '$2'}, Guards, [true]}]) > 0.

limit_option(Options) ->
    case proplists:get_value(limit, Options, 0) of
        0 ->
            infinity;
        Limit when is_integer(Limit), Limit > 0 ->
            Limit;
        _ ->
            error(badarg)
    end.

%% The next number for the order of the mutations and of the ranges.
next_seq(Table) ->
    ets:update_counter(Table, seq, 1).

%% The watches of the transaction that wait for the commit.
waiting_watches(Table) ->
    ets:match_object(Table, {{watch, '_'}, '_', '_', '_'}).

%% The futures of the watches of the transaction get the error `Code'.
fail_watches(Table, Code) ->
    fail_each_watch(waiting_watches(Table), Table, Code).

fail_each_watch([], _Table, _Code) ->
    ok;
fail_each_watch([{{watch, MsgRef}, _Key, _Value, Pid} | Rest], Table, Code) ->
    ok = redwall_watch:fail(Pid, MsgRef, Code),
    true = ets:delete(Table, {watch, MsgRef}),
    fail_each_watch(Rest, Table, Code).

fire_watches([], _Table) ->
    ok;
fire_watches([{MsgRef, Pid} | Rest], Table) ->
    ok = redwall_watch:fire(Pid, MsgRef),
    true = ets:delete(Table, {watch, MsgRef}),
    fire_watches(Rest, Table).
