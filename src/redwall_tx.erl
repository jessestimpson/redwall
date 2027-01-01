%% @private
%% @doc The transaction of the client of redwall.
%%
%% A transaction is an ETS table of type `ordered_set'. {@link redwall} has
%% the documentation of each operation, and this module performs the
%% operation on the table. Only this module and {@link redwall_future}
%% write to the table.
%%
%% The functions of this module that read, commit or handle an error build
%% an operation of {@link redwall_future}, and return its result or its
%% future.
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
%% <li>`{{w, Key}, Change}': the change of each written key, for the reads of
%%   the same transaction. `Change' is `{set, Value}', `clear', `{atomic,
%%   Operations}' for atomic operations on a value that the transaction does
%%   not know, or `unreadable' for a value with a versionstamp.</li>
%% <li>`{{cr, N}, Begin, End}': the cleared key ranges.</li>
%% <li>`{{vs, N}, Low, High}': the lowest and the highest key that a
%%   versionstamped key of the transaction can become.</li>
%% <li>`{tx_id, N}': the last result of `get_next_tx_id/1'.</li>
%% <li>`{{m, N}, Mutation}': the mutations in their order.</li>
%% <li>`{{watch, Reference}, Key, Value, Pid}': a watch that waits for the
%%   commit, and `{has_watches, true}'. `Value' is `{pending, Future}'
%%   until the read of the key has its result.</li>
%% <li>`{{future, N}, _, _, _}' and `{{version_request, Pid}, _, _}': see
%%   {@link redwall_future}.</li>
%% <li>`{committed, CommitVersion, Index}': the commit version, and the
%%   index of the transaction in its batch.</li>
%% </ul>
-module(redwall_tx).

-include("redwall_eta.hrl").

-export([create/1, delete/1, set_option/2, read_latest/2]).
-export([get/2, get_range/4, get_key/2, select/5]).
-export([set/3, clear/2, clear_range/3, atomic_op/4]).
-export([set_versionstamped_key/3, set_versionstamped_value/3, set_versionstamped_key_value/3, get_next_tx_id/1]).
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

%% The changes of a transaction at the start of a range read. The read
%% returns these changes, and not a later change of the transaction.
-record(view, {
    %% The keys that the transaction has written, in the order of the keys.
    changes :: [{redwall:key(), change()}],
    %% The keys of `changes'.
    written :: gb_sets:set(redwall:key()),
    cleared :: [{redwall:key(), redwall:key()}],
    %% The key ranges that the transaction cannot read, with both keys. See
    %% "Reads after a versionstamped write" in `redwall'.
    unreadable :: [{redwall:key(), redwall:key()}]
}).

%% The change of a written key. The atomic operations are in the reverse
%% order.
-type change() ::
    {set, redwall:value()}
    | clear
    | {atomic, [{redwall:key(), redwall_atomic:op(), redwall_atomic:param()}]}
    | unreadable.

%% The first backoff and the highest backoff, in milliseconds. See "Profiles"
%% in `redwall'.
-define(BACKOFF_MS, 1).
-define(MAX_BACKOFF_MS, 100).
%% FUTURE_VERSION_RETRY_DELAY of `fdbclient/ClientKnobs.cpp', in
%% milliseconds.
-define(FUTURE_VERSION_RETRY_DELAY_MS, 10).

-define(TRANSACTION_TOO_OLD, 1007).
-define(FUTURE_VERSION, 1009).
-define(NOT_COMMITTED, 1020).
-define(COMMIT_UNKNOWN_RESULT, 1021).
-define(COMMIT_UNKNOWN_RESULT_FATAL, 1022).
-define(TRANSACTION_CANCELLED, 1025).
-define(ACCESSED_UNREADABLE, 1036).
-define(PROCESS_BEHIND, 1037).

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
    ok = redwall_future:abandon(Table),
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
    try redwall_future:run(Table, read_from_storage(Table, {key, Key})) of
        {ok, Value, _Written} ->
            {ok, ets:lookup_element(Table, read_version, 2), {ok, Value}};
        not_found ->
            {ok, ets:lookup_element(Table, read_version, 2), not_found}
    catch
        error:{redwall_error, _Code} ->
            error
    after
        ets:delete(Table)
    end.

-spec get(transaction() | snapshot(), key()) -> value() | not_found | redwall:future().
get(TxOrSnapshot, Key) ->
    {Table, AddsConflict} = open_table_for_read(TxOrSnapshot),
    Read = redwall_future:then(read_own(Table, Key, AddsConflict), fun
        ({ok, Value}) -> {done, Value};
        (not_found) -> {done, not_found}
    end),
    redwall_future:start(Table, Read).

%% The value of the key as the transaction reads it: an operation with the
%% result `{ok, Value}' or `not_found'. The value is the write of this
%% transaction, or the value at the read version. With `AddsConflict', a
%% read from a StorageServer adds a read conflict key at its start.
read_own(Table, Key, AddsConflict) ->
    ok = check_key(Table, Key),
    case change_of_key(Table, Key) of
        {set, Value} ->
            {done, {ok, Value}};
        clear ->
            {done, not_found};
        unreadable ->
            error({redwall_error, ?ACCESSED_UNREADABLE});
        {atomic, Operations} ->
            redwall_future:then(read_stored(Table, Key, AddsConflict), fun(Stored) ->
                {done, apply_operations(Operations, Stored)}
            end);
        none ->
            read_stored(Table, Key, AddsConflict)
    end.

%% The change of the key in this transaction, or `none'.
-spec change_of_key(ets:tid(), key()) -> change() | none.
change_of_key(Table, Key) ->
    case ets:lookup(Table, {w, Key}) of
        [{_, Change}] ->
            Change;
        [] ->
            change_of_unwritten(Table, Key)
    end.

change_of_unwritten(Table, Key) ->
    case {is_in_versionstamped_range(Table, Key), is_cleared(Table, Key)} of
        {true, _} -> unreadable;
        {false, true} -> clear;
        {false, false} -> none
    end.

%% The value of a key after the atomic operations of the transaction.
apply_operations(Operations, Stored) ->
    lists:foldr(
        fun({_Key, Op, Param}, Existing) -> redwall_atomic:apply(Op, Existing, Param) end,
        Stored,
        Operations
    ).

read_stored(Table, Key, AddsConflict) ->
    Read = read_from_storage(Table, {key, Key}),
    _ = AddsConflict andalso ets:insert(Table, {{r, Key}}),
    redwall_future:then(Read, fun
        ({ok, Value, _Written}) -> {done, {ok, Value}};
        (not_found) -> {done, not_found}
    end).

%% Returns the result of a range read. With the option `{wait, false}', the
%% result can be a future.
finish(Table, Operation, Options) ->
    case proplists:get_value(wait, Options, true) of
        true ->
            redwall_future:run(Table, Operation);
        false ->
            redwall_future:start(Table, Operation);
        _ ->
            error(badarg)
    end.

-spec get_range(
    transaction() | snapshot(),
    key() | redwall_key:selector(),
    key() | redwall_key:selector(),
    [{atom(), term()}]
) -> [{key(), value()}] | redwall:future().
get_range(TxOrSnapshot, BeginOrSelector, EndOrSelector, Options) ->
    {Table, IsTransaction} = open_table_for_read(TxOrSnapshot),
    AddsConflict = IsTransaction andalso proplists:get_value(snapshot, Options, false) =/= true,
    Limit = limit_option(Options),
    Reverse = not lists:member(proplists:get_value(reverse, Options, false), [false, 0]),
    View = view_of_bounds(Table, BeginOrSelector, EndOrSelector),
    Read = redwall_future:then(range_bound(Table, BeginOrSelector, AddsConflict), fun(Begin) ->
        redwall_future:then(range_bound(Table, EndOrSelector, AddsConflict), fun(End) ->
            read_range(Table, View, {Begin, End}, AddsConflict, Reverse, Limit)
        end)
    end),
    finish(Table, Read, Options).

read_range(Table, View, {Begin, End}, AddsConflict, Reverse, Limit) ->
    ok = check_bounds(Table, Begin, End),
    Merged = merged_rows(Table, View, {incl, Begin}, {excl, End}, Reverse, Limit),
    redwall_future:then(Merged, fun(Rows) ->
        _ = AddsConflict andalso add_range_conflict(Table, {Begin, End}, Rows, Reverse, Limit),
        {done, Rows}
    end).

%% A bound of `get_range/4': a key, or the key of a key selector in a
%% database with the kind `list' or `binary'.
range_bound(Table, Bound, AddsConflict) ->
    case key_kind(Table) =/= any andalso redwall_key:is_selector(Bound) of
        true ->
            resolve_selector(Table, Bound, AddsConflict);
        false ->
            {done, Bound}
    end.

%% The changes for a range read. The key of a key selector is not known at
%% the start of the read, so a read with a key selector has every change.
view_of_bounds(Table, Begin, End) ->
    Kind = key_kind(Table),
    case Kind =/= any andalso (redwall_key:is_selector(Begin) orelse redwall_key:is_selector(End)) of
        true ->
            view_of_space(Table);
        false ->
            view(Table, Begin, End)
    end.

view_of_space(Table) ->
    {Lowest, Highest} = redwall_key:space(key_kind(Table)),
    view(Table, Lowest, Highest).

%% The changes of the transaction from the key `Low' to the key `High'.
view(Table, Low, High) ->
    WriteGuards = [{'>=', '$1', {const, Low}}, {'=<', '$1', {const, High}}],
    ClearGuards = [{'=<', '$1', {const, High}}, {'<', {const, Low}, '$2'}],
    StampGuards = [{'=<', '$1', {const, High}}, {'>=', '$2', {const, Low}}],
    Changes = ets:select(Table, [{{{w, '$1'}, '$2'}, WriteGuards, [{{'$1', '$2'}}]}]),
    Versionstamped = ets:select(Table, [{{{vs, '_'}, '$1', '$2'}, StampGuards, [{{'$1', '$2'}}]}]),
    #view{
        changes = Changes,
        written = gb_sets:from_ordset([Key || {Key, _Change} <- Changes]),
        cleared = ets:select(Table, [{{{cr, '_'}, '$1', '$2'}, ClearGuards, [{{'$1', '$2'}}]}]),
        unreadable = [{Key, Key} || {Key, unreadable} <- Changes] ++ Versionstamped
    }.

%% Raises 1036 if the range between the bounds has an unreadable key.
check_readable(#view{unreadable = Unreadable}, {Lower, Upper}) ->
    case not is_empty(Lower, Upper) andalso lists:any(fun({Low, High}) -> is_above(High, Lower) andalso is_below(Low, Upper) end, Unreadable) of
        true -> error({redwall_error, ?ACCESSED_UNREADABLE});
        false -> ok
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

-spec get_key(transaction() | snapshot(), redwall_key:selector()) -> key() | redwall:future().
get_key(TxOrSnapshot, Selector) ->
    {Table, AddsConflict} = open_table_for_read(TxOrSnapshot),
    redwall_future:start(Table, resolve_selector(Table, Selector, AddsConflict)).

%% An operation with the key of the key selector as its result.
resolve_selector(Table, Selector, AddsConflict) ->
    {Lowest, Highest} = redwall_key:space(key_kind(Table)),
    {Key, OrEqual, Offset} = redwall_key:selector(Selector),
    ok = check_bounds(Table, Key, Key),
    View = view_of_space(Table),
    case Offset >= 1 of
        true ->
            key_above(Table, View, {Key, OrEqual, Offset}, Highest, AddsConflict);
        false ->
            key_below(Table, View, {Key, OrEqual, Offset}, Lowest, AddsConflict)
    end.

%% The key number `Offset' above `Key', or at or above `Key' without
%% `OrEqual'.
key_above(Table, View, {Key, OrEqual, Offset}, Highest, AddsConflict) ->
    Read = merged_rows(Table, View, bound_above(Key, OrEqual), {excl, Highest}, false, Offset),
    redwall_future:then(Read, fun
        (Rows) when length(Rows) =:= Offset ->
            {Found, _Value} = lists:last(Rows),
            _ =
                AddsConflict andalso
                    ets:insert(Table, [{{rr, next_seq(Table)}, Key, Found}, {{r, Found}}]),
            {done, Found};
        (_Rows) ->
            _ = AddsConflict andalso ets:insert(Table, {{rr, next_seq(Table)}, Key, Highest}),
            {done, Highest}
    end).

bound_above(Key, true) ->
    {excl, Key};
bound_above(Key, false) ->
    {incl, Key}.

%% The key number `1 - Offset' below `Key', or at or below `Key' with
%% `OrEqual', counted from `Key' down.
key_below(Table, View, {Key, OrEqual, Offset}, Lowest, AddsConflict) ->
    Count = 1 - Offset,
    Read = merged_rows(Table, View, {incl, Lowest}, bound_below(Key, OrEqual), true, Count),
    redwall_future:then(Read, fun(Rows) ->
        Found =
            case length(Rows) =:= Count of
                true ->
                    {Last, _Value} = lists:last(Rows),
                    Last;
                false ->
                    Lowest
            end,
        _ = AddsConflict andalso add_conflict_below(Table, Found, Key, OrEqual),
        {done, Found}
    end).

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
%% the transaction has not written and not cleared, and the keys with a
%% value that the transaction has written. `View' has the changes of the
%% transaction. The operation raises 1036 if the read needs an unreadable
%% key. A read with a limit does not need the keys after its last key. The
%% result of the operation is in the order of the keys, or in the reverse
%% order with `Reverse', and has at most `Limit' keys.
%%
%% The StorageServer applies the limit and the order if the transaction
%% has changed no key between the bounds.
merged_rows(_Table, _View, {_, Low}, {_, High}, _Reverse, _Limit) when Low > High ->
    {done, []};
merged_rows(Table, View, Lower, Upper, Reverse, infinity) ->
    ok = check_readable(View, {Lower, Upper}),
    Read = read_from_storage(Table, {scan, Lower, Upper, #{}}),
    redwall_future:then(Read, fun({ok, Rows}) ->
        {done, in_read_order(with_changes(View, {Lower, Upper}, Rows), Reverse)}
    end);
merged_rows(Table, View, Lower, Upper, Reverse, Limit) ->
    case has_change_between(View, Lower, Upper) of
        false ->
            Scan = {scan, Lower, Upper, #{limit => Limit, reverse => Reverse}},
            redwall_future:then(read_from_storage(Table, Scan), fun({ok, Rows}) ->
                {done, [{Key, Value} || {Key, Value, _Written} <- Rows]}
            end);
        true ->
            merged_parts(Table, View, {Lower, Upper}, Reverse, Limit, [])
    end.

%% The transaction has written or cleared a key between the keys of the
%% bounds, or one of the two keys. A versionstamped key can also be
%% there.
has_change_between(#view{written = Written, cleared = Cleared, unreadable = Unreadable}, {_, Low}, {_, High}) ->
    has_written_between(gb_sets:next(gb_sets:iterator_from(Low, Written)), High) orelse
        lists:any(fun({First, Last}) -> First =< High andalso Low =< Last end, Unreadable) orelse
        lists:any(fun({Begin, End}) -> Begin =< High andalso Low < End end, Cleared).

has_written_between(none, _High) ->
    false;
has_written_between({Key, _Iterator}, High) ->
    Key =< High.

%% Reads the stored keys in parts, in the order of the read, and merges
%% each part with the changes of the transaction between the bounds of the
%% part, until the result has `Left' keys or the range has no more stored
%% key. A stored key can be a key that the transaction cleared, so a part
%% can give fewer keys than the part has.
merged_parts(_Table, _View, none, _Reverse, _Left, Merged) ->
    {done, Merged};
merged_parts(Table, View, {Lower, Upper}, Reverse, Left, Merged) ->
    Size = max(2 * Left, 16),
    Scan = {scan, Lower, Upper, #{limit => Size, reverse => Reverse}},
    redwall_future:then(read_from_storage(Table, Scan), fun({ok, Rows}) ->
        {PartBounds, Rest} = part_and_rest(Rows, Size, {Lower, Upper}, Reverse),
        Part = in_read_order(with_changes(View, PartBounds, sort_by_key(Rows)), Reverse),
        case length(Part) >= Left of
            true ->
                Last = lists:sublist(Part, Left),
                ok = check_readable(View, bounds_to_last(Last, PartBounds, Reverse)),
                {done, Merged ++ Last};
            false ->
                ok = check_readable(View, PartBounds),
                merged_parts(Table, View, Rest, Reverse, Left - length(Part), Merged ++ Part)
        end
    end).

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

%% No key is between the bounds.
is_empty({incl, Low}, {incl, High}) ->
    Low > High;
is_empty({_, Low}, {_, High}) ->
    Low >= High.

%% The bounds from the start of a read to its last row.
bounds_to_last(Rows, {Lower, Upper}, Reverse) ->
    {Last, _Value} = lists:last(Rows),
    case Reverse of
        false -> {Lower, {incl, Last}};
        true -> {{incl, Last}, Upper}
    end.

sort_by_key(Rows) ->
    lists:keysort(1, Rows).

%% The rows between the bounds after the changes of the transaction. `Rows'
%% has the stored rows in the order of the keys. A key that is unreadable
%% gives no row, and the caller calls `check_readable/2'.
with_changes(View = #view{cleared = Cleared}, Bounds, Rows) ->
    Stored = [{Key, Value} || {Key, Value, _Written} <- Rows, not is_in_ranges(Key, Cleared)],
    merge_changes(changes_between(View, Bounds), Stored).

merge_changes([], Stored) ->
    Stored;
merge_changes([{Key, Change} | Changes], [Row = {Other, _Value} | Stored]) when Other < Key ->
    [Row | merge_changes([{Key, Change} | Changes], Stored)];
merge_changes([{Key, Change} | Changes], [Row = {Same, _Value} | Stored]) when Same == Key ->
    changed_row(Key, Change, Row) ++ merge_changes(Changes, Stored);
merge_changes([{Key, Change} | Changes], Stored) ->
    changed_row(Key, Change, none) ++ merge_changes(Changes, Stored).

%% The row of a key after its change, as a list with at most one row. An
%% atomic operation that does not change the value does not change the
%% stored form of the key either, for example `1' and `1.0'.
changed_row(Key, {set, Value}, _Stored) ->
    [{Key, Value}];
changed_row(_Key, {atomic, Operations}, Stored) ->
    case lists:foldr(fun apply_to_row/2, Stored, Operations) of
        none -> [];
        Row -> [Row]
    end;
changed_row(_Key, _ClearOrUnreadable, _Stored) ->
    [].

apply_to_row({Key, Op, Param}, Row) ->
    Existing =
        case Row of
            none -> not_found;
            {_Key, Value} -> {ok, Value}
        end,
    case redwall_atomic:apply(Op, Existing, Param) of
        Existing -> Row;
        not_found -> none;
        {ok, New} -> {Key, New}
    end.

is_changed(#view{written = Written, cleared = Cleared}, Key) ->
    gb_sets:is_element(Key, Written) orelse is_in_ranges(Key, Cleared).

is_in_ranges(Key, Ranges) ->
    lists:any(fun({Begin, End}) -> Begin =< Key andalso Key < End end, Ranges).

%% The changes of the keys between the bounds, in the order of the keys.
changes_between(#view{changes = Changes}, {Lower, Upper}) ->
    [Change || Change = {Key, _} <- Changes, is_above(Key, Lower), is_below(Key, Upper)].

is_above(Key, {incl, Bound}) ->
    Key >= Bound;
is_above(Key, {excl, Bound}) ->
    Key > Bound.

is_below(Key, {incl, Bound}) ->
    Key =< Bound;
is_below(Key, {excl, Bound}) ->
    Key < Bound.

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
) -> [term()] | redwall:future().
select(TxOrSnapshot, Begin, End, MatchSpec, Options) ->
    {Table, AddsConflict} = open_table_for_read(TxOrSnapshot),
    ok = check_bounds(Table, Begin, End),
    Limit = proplists:get_value(limit, Options, infinity),
    View = view(Table, Begin, End),
    Bounds = {{incl, Begin}, {excl, End}},
    ok = check_readable(View, Bounds),
    StorageLimit = select_storage_limit(has_change_in_range(Table, Begin, End), Limit),
    OwnRows = read_changed_rows(Table, changes_between(View, Bounds), []),
    Read = redwall_future:then(OwnRows, fun(Own) ->
        OwnResults = redwall_storage:select_rows(Own, MatchSpec),
        Stored = read_from_storage(Table, {select, Begin, End, MatchSpec, StorageLimit}),
        redwall_future:then(Stored, fun({ok, Rows}) ->
            StoredResults = [Row || Row = {Key, _Result} <- Rows, not is_changed(View, Key)],
            _ = AddsConflict andalso ets:insert(Table, {{rr, next_seq(Table)}, Begin, End}),
            Results = [Result || {_Key, Result} <- merge_by_key(OwnResults, StoredResults)],
            {done, limited(Results, Limit)}
        end)
    end),
    finish(Table, Read, Options).

%% An operation with the rows of the changed keys. The operation reads the
%% stored value of each key with atomic operations, because the
%% StorageServer evaluates the match spec on the stored values only.
read_changed_rows(_Table, [], Rows) ->
    {done, lists:reverse(Rows)};
read_changed_rows(Table, [{Key, Change = {atomic, _Operations}} | Changes], Rows) ->
    redwall_future:then(read_from_storage(Table, {key, Key}), fun(Found) ->
        Stored =
            case Found of
                {ok, Value, _Written} -> {Key, Value};
                not_found -> none
            end,
        read_changed_rows(Table, Changes, changed_row(Key, Change, Stored) ++ Rows)
    end);
read_changed_rows(Table, [{Key, Change} | Changes], Rows) ->
    read_changed_rows(Table, Changes, changed_row(Key, Change, none) ++ Rows).

limited(Results, infinity) ->
    Results;
limited(Results, Limit) ->
    lists:sublist(Results, Limit).

select_storage_limit(true, _Limit) ->
    infinity;
select_storage_limit(false, Limit) ->
    Limit.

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

%% @doc Adds an atomic operation. The transaction computes the value at
%% once if it knows the value before the operation. Otherwise a read of the key
%% reads the stored value and applies the operations.
-spec atomic_op(transaction(), key(), redwall_atomic:param(), redwall_atomic:op()) -> ok.
atomic_op(Tx, Key, Param, Op) ->
    Table = open_table(Tx),
    ok = check_key(Table, Key),
    ok = redwall_atomic:check(Op, Param),
    Before = change_of_key(Table, Key),
    Written =
        case atomic_change(Before, Key, Op, Param) of
            Before -> [];
            Change -> [{{w, Key}, Change}]
        end,
    true = ets:insert(Table, [{{m, next_seq(Table)}, {atomic, Key, Op, Param}} | Written]),
    change_watches(Table, [{'==', '$2', {const, Key}}], fun(Value) -> redwall_atomic:apply(Op, Value, Param) end).

atomic_change({set, Value}, _Key, Op, Param) ->
    change_to(redwall_atomic:apply(Op, {ok, Value}, Param));
atomic_change(clear, _Key, Op, Param) ->
    change_to(redwall_atomic:apply(Op, not_found, Param));
atomic_change({atomic, Operations}, Key, Op, Param) ->
    {atomic, [{Key, Op, Param} | Operations]};
atomic_change(unreadable, _Key, _Op, _Param) ->
    unreadable;
atomic_change(none, Key, Op, Param) ->
    {atomic, [{Key, Op, Param}]}.

change_to({ok, Value}) ->
    {set, Value};
change_to(not_found) ->
    clear.

-spec set_versionstamped_key(transaction(), key(), value()) -> ok.
set_versionstamped_key(Tx, Key, Value) ->
    set_stamped_key(Tx, Key, {none, Value}).

-spec set_versionstamped_key_value(transaction(), key(), value()) -> ok.
set_versionstamped_key_value(Tx, Key, Value) ->
    set_stamped_key(Tx, Key, redwall_versionstamp:template(Value)).

%% The key is not known before the commit. The transaction cannot read a key
%% that the versionstamped key can become. The commit version is above the read
%% version.
set_stamped_key(Tx, Key, ValueTemplate) ->
    Table = open_table(Tx),
    KeyTemplate = redwall_versionstamp:template(Key),
    {Low, High} = redwall_versionstamp:bounds(KeyTemplate, lowest_commit_version(Table)),
    ok = check_key(Table, Low),
    Guards = [{'>=', '$1', {const, Low}}, {'=<', '$1', {const, High}}],
    Written = ets:select(Table, [{{{w, '$1'}, '_'}, Guards, ['$1']}]),
    Seq = next_seq(Table),
    true = ets:insert(Table, [
        {{vs, Seq}, Low, High},
        {{m, Seq}, {set_versionstamped, KeyTemplate, ValueTemplate}}
        | [{{w, Same}, unreadable} || Same <- Written]
    ]),
    ok.

lowest_commit_version(Table) ->
    case ets:lookup(Table, read_version) of
        [{_, Version}] -> Version + 1;
        [] -> 0
    end.

%% No stored value has the versionstamp of this transaction, so each watch of
%% the transaction on the key is ready.
-spec set_versionstamped_value(transaction(), key(), value()) -> ok.
set_versionstamped_value(Tx, Key, Value) ->
    Table = open_table(Tx),
    ok = check_key(Table, Key),
    Mutation = {set_versionstamped, {none, Key}, redwall_versionstamp:template(Value)},
    true = ets:insert(Table, [{{w, Key}, unreadable}, {{m, next_seq(Table)}, Mutation}]),
    change_watches(Table, [{'==', '$2', {const, Key}}], fun(_Value) -> unreadable end).

-spec get_next_tx_id(transaction()) -> 0..65535.
get_next_tx_id(Tx) ->
    Table = open_table(Tx),
    case ets:update_counter(Table, tx_id, 1, {tx_id, -1}) of
        Id when Id =< 16#ffff -> Id;
        _ -> error(badarg)
    end.

%% A watch of the transaction on `Key' with a value other than `New' is
%% ready.
fire_watches_of_key(Table, Key, New) ->
    Guards = [{'==', '$2', {const, Key}}, {'=/=', '$3', {const, New}}],
    change_watches(Table, Guards, fun(_Value) -> New end).

%% The transaction has given the keys of the selected watches another value.
%% `Change' returns the new value for the value of the watch.
%% A watch whose value is not known is also selected. The function then waits
%% for the value, because the watch is ready only if the value differs.
change_watches(Table, Guards, Change) ->
    Row = {{watch, '$1'}, '$2', '$3', '$4'},
    Watches = ets:select(Table, [{Row, Guards, [{{'$1', '$3', '$4'}}]}]),
    fire_watches([{MsgRef, Pid} || {MsgRef, Value, Pid} <- Watches, is_changed_by(Change, known_value(Value))], Table).

is_changed_by(Change, Value) ->
    Change(Value) =/= Value.

known_value({pending, Future}) ->
    redwall_future:wait(Future, infinity);
known_value(Value) ->
    Value.

%% The cleared range replaces the earlier writes of the keys of the range. The
%% keys of a versionstamped key stay unreadable if the cleared range does not
%% have all of them.
-spec clear_range(transaction(), key(), key()) -> ok.
clear_range(Tx, Begin, End) ->
    Table = open_table(Tx),
    ok = check_bounds(Table, Begin, End),
    Guards = [{'>=', '$1', {const, Begin}}, {'<', '$1', {const, End}}],
    _ = ets:select_delete(Table, [{{{w, '$1'}, '_'}, Guards, [true]}]),
    StampGuards = [{'>=', '$1', {const, Begin}}, {'<', '$2', {const, End}}],
    _ = ets:select_delete(Table, [{{{vs, '_'}, '$1', '$2'}, StampGuards, [true]}]),
    Seq = next_seq(Table),
    true = ets:insert(Table, [{{cr, Seq}, Begin, End}, {{m, Seq}, {clear_range, Begin, End}}]),
    fire_watches_in_range(Table, Begin, End).

%% A watch of the transaction on a key of the range with a value is ready.
fire_watches_in_range(Table, Begin, End) ->
    Guards = [{'>=', '$2', {const, Begin}}, {'<', '$2', {const, End}}, {'=/=', '$3', not_found}],
    change_watches(Table, Guards, fun(_Value) -> not_found end).

%% The function does not wait for the value of the key. `commit/1' waits for
%% it, and a later change of the key in the transaction waits for it too,
%% because these operations need the value.
-spec watch(transaction(), key(), [{to, pid()}]) -> redwall:future().
watch(Tx, Key, Options) ->
    Table = open_table(Tx),
    Receiver = proplists:get_value(to, Options, self()),
    true = is_pid(Receiver) orelse error(badarg),
    Read = read_own(Table, Key, true),
    [{db, Servers}] = ets:lookup(Table, db),
    Future = redwall_watch:create(Receiver, ets:info(Table, owner), Servers, Key),
    {redwall_future, MsgRef, {Pid, _Status, _Count}} = Future,
    Value =
        case Read of
            {done, Known} ->
                Known;
            _ ->
                Settled = redwall_future:then(Read, fun(Found) ->
                    _ = ets:update_element(Table, {watch, MsgRef}, {3, Found}),
                    {done, Found}
                end),
                {pending, redwall_future:start(Table, Settled)}
        end,
    true = ets:insert(Table, [{{watch, MsgRef}, Key, Value, Pid}, {has_watches, true}]),
    Future.

%% Waits for the value of each watch of the transaction.
settle_watches(Table) ->
    lists:foreach(fun({_, _Key, Value, _Pid}) -> known_value(Value) end, waiting_watches(Table)).

-spec has_watches(transaction() | snapshot()) -> boolean().
has_watches({redwall_snapshot, Tx}) ->
    has_watches(Tx);
has_watches({redwall_transaction, Table}) ->
    ets:member(Table, has_watches).

-spec commit(transaction()) -> ok | redwall:future().
commit(Tx) ->
    Table = open_table(Tx),
    Commit = redwall_future:attempt(
        fun() ->
            ok = settle_watches(Table),
            commit_mutations(Table)
        end,
        fun(Reason) -> commit_failed(Table, Reason) end
    ),
    Followed = redwall_future:then(Commit, fun(ok) -> {done, follow_watches(Table)} end),
    redwall_future:start(Table, Followed).

commit_failed(Table, {redwall_error, Code}) ->
    fail_watches(Table, Code);
commit_failed(_Table, _Reason) ->
    ok.

commit_mutations(Table) ->
    case ets:select(Table, [{{{m, '_'}, '$1'}, [], ['$1']}]) of
        [] ->
            true = ets:insert(Table, [{state, committed}, {committed, -1, 0}]),
            {done, ok};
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
    redwall_future:then(commit_read_version(Table, Id), fun(ReadVersion) ->
        Transaction = proxy_transaction(Table, ReadVersion, Mutations, Id),
        Request = redwall_epoch:commit_request(proxy(Table), Transaction),
        redwall_future:request(Request, ?TIMEOUT_MS, fun(Answer) ->
            commit_answered(Table, Id, Answer)
        end)
    end).

commit_answered(Table, Id, {reply, {ok, CommitVersion, Index}}) ->
    {done, record_commit(Table, Id, CommitVersion, Index)};
commit_answered(_Table, _Id, {reply, {error, not_committed}}) ->
    error({redwall_error, ?NOT_COMMITTED});
commit_answered(_Table, _Id, {reply, {error, transaction_too_old}}) ->
    error({redwall_error, ?TRANSACTION_TOO_OLD});
commit_answered(Table, Id, _UnknownResult) ->
    {done, commit_without_answer(Table, Id)}.

%% A transaction with an idempotency id writes the record of the id, and
%% has the lock key of the id as a read conflict key. The Proxy removes old
%% records of idempotency ids only in an epoch with a transaction that has
%% `idempotent'.
proxy_transaction(Table, ReadVersion, Mutations, Id) ->
    #{
        read_version => ReadVersion,
        reads => ets:select(Table, [{{{r, '$1'}}, [], ['$1']}]) ++ idempotency_reads(Id),
        read_ranges => ets:select(Table, [{{{rr, '_'}, '$1', '$2'}, [], [{{'$1', '$2'}}]}]),
        mutations => Mutations ++ idempotency_mutations(Id),
        idempotent => Id =/= none
    }.

%% A transaction without a read conflict and without an idempotency id needs
%% no read version. A read that has not received the read version has added
%% its read conflict, so the commit waits for the read version too.
commit_read_version(Table, Id) ->
    case ets:lookup(Table, read_version) of
        [{_, Version}] ->
            {done, Version};
        [] ->
            case Id =/= none orelse has_read_conflict(Table) of
                true -> read_version(Table);
                false -> {done, 0}
            end
    end.

has_read_conflict(Table) ->
    ets:select_count(Table, [{{{r, '_'}}, [], [true]}, {{{rr, '_'}, '_', '_'}, [], [true]}]) > 0.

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
    Lock = create(Db),
    Read = create(Db),
    try
        ok = clear(Lock, redwall_idempotency:lock_key(Id)),
        ok = redwall:wait(commit(Lock)),
        Snapshot = {redwall_snapshot, Read},
        Expired0 = get(Snapshot, redwall_idempotency:expired_key()),
        Record = get(Snapshot, redwall_idempotency:key(Id)),
        {redwall:wait(Expired0), redwall:wait(Record)}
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
        delete(Lock),
        delete(Read)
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
            redwall_future:run(Table, read_version(Table));
        [{committed, CommitVersion, _Index}] ->
            CommitVersion
    end.

follow_each_watch([], _Table, _Version) ->
    ok;
follow_each_watch([{{watch, MsgRef}, _Key, Value, Pid} | Rest], Table, Version) ->
    ok = redwall_watch:follow(Pid, MsgRef, Value, Version),
    true = ets:delete(Table, {watch, MsgRef}),
    follow_each_watch(Rest, Table, Version).

%% The transaction keeps the option for an idempotency id.
-spec reset(transaction()) -> ok.
reset({redwall_transaction, Table}) ->
    ok = redwall_future:abandon(Table),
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
    ok = redwall_future:abandon(Table),
    true = ets:match_delete(Table, {{future, '_'}, '_', '_', '_'}),
    fail_watches(Table, ?TRANSACTION_CANCELLED).

-spec on_error(transaction(), integer() | {redwall_error, integer()}) -> ok | redwall:future().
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
    redwall_future:start(Table, redwall_future:sleep(round(Backoff * rand:uniform()))).

reset_and_wait_for_version({redwall_transaction, Table} = Tx) ->
    ok = reset(Tx),
    redwall_future:start(Table, redwall_future:sleep(?FUTURE_VERSION_RETRY_DELAY_MS)).

-spec get_read_version(transaction() | snapshot()) -> version() | redwall:future().
get_read_version(TxOrSnapshot) ->
    {Table, _AddsConflict} = open_table_for_read(TxOrSnapshot),
    redwall_future:start(Table, read_version(Table)).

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

%% Reads from a StorageServer at the read version of the transaction. The
%% operation has the result of the query. See "StorageServers" in the
%% documentation of `redwall'.
%%
%% A read by message tries the StorageServers of this node first. Such a
%% StorageServer is behind the read version by the time of one record in
%% most cases, and a wait for it is shorter than a message to another node.
read_from_storage(Table, Query) ->
    redwall_future:then(read_version(Table), fun(Version) ->
        read_at_version(Table, Query, Version)
    end).

read_at_version(Table, Query, Version) ->
    Storages = storages_in_read_order(Table, Version),
    case read_direct(Table, Storages, Query, Version) of
        {ok, Result} ->
            {done, Result};
        too_old ->
            error({redwall_error, ?TRANSACTION_TOO_OLD});
        none ->
            {Here, Others} = lists:partition(fun is_on_this_node/1, Storages),
            Timeout = ?TIMEOUT_MS div length(Storages),
            read_by_message(Here ++ Others, [], Query, Version, Timeout, ?PROCESS_BEHIND)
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
            read_direct_each(Here, Query, Version);
        false ->
            none
    end.

read_direct_each([], _Query, _Version) ->
    none;
read_direct_each([Storage | Storages], Query, Version) ->
    case read_kept(redwall_storage:kept_handle(Storage), Query, Version) of
        {ok, Result} ->
            {ok, Result};
        too_old ->
            too_old;
        gone ->
            ok = redwall_storage:forget_handle(Storage),
            read_direct_each(Storages, Query, Version);
        _BehindOrNoHandle ->
            read_direct_each(Storages, Query, Version)
    end.

read_kept({ok, Handle}, Query, Version) ->
    read_handle(Handle, Query, Version);
read_kept({error, _Reason}, _Query, _Version) ->
    no_handle.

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
    select.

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
%%
%% A StorageServer that is behind answers at once. `Behind' has these StorageServers.
%% The read waits for them only if no other StorageServer has answered it.
read_by_message([], [], _Query, _Version, _Timeout, Code) ->
    error({redwall_error, Code});
read_by_message([], Behind, Query, Version, Timeout, Code) ->
    wait_by_message(lists:reverse(Behind), Query, Version, Timeout, Code);
read_by_message([Storage | Storages], Behind, Query, Version, Timeout, Code) ->
    Request = redwall_storage:request_unless_behind(Storage, Query, Version),
    redwall_future:request(Request, Timeout, fun
        ({reply, {error, behind}}) ->
            read_by_message(Storages, [Storage | Behind], Query, Version, Timeout, Code);
        (Answer) ->
            read_answer(Answer, Code, fun(Next) -> read_by_message(Storages, Behind, Query, Version, Timeout, Next) end)
    end).

%% Sends the read to each StorageServer that is behind, and waits for the version.
wait_by_message([], _Query, _Version, _Timeout, Code) ->
    error({redwall_error, Code});
wait_by_message([Storage | Storages], Query, Version, Timeout, Code) ->
    Request = redwall_storage:request(Storage, Query, Version),
    redwall_future:request(Request, Timeout, fun(Answer) ->
        read_answer(Answer, Code, fun(Next) -> wait_by_message(Storages, Query, Version, Timeout, Next) end)
    end).

%% The result of a read from the answer of one StorageServer. `Continue' sends the read
%% to the next StorageServer, and has the error for the case that none answers.
read_answer(Answer, Code, Continue) ->
    case Answer of
        {reply, {error, transaction_too_old}} ->
            error({redwall_error, ?TRANSACTION_TOO_OLD});
        {reply, {error, badarg}} ->
            error(badarg);
        {reply, {error, _Reason}} ->
            Continue(Code);
        {reply, Result} ->
            {done, Result};
        timeout ->
            Continue(?FUTURE_VERSION);
        {error, _Reason} ->
            Continue(Code)
    end.

%% The read version of the transaction. The first operation asks the Proxy,
%% through the read version batcher of the node if the database has one.
read_version(Table) ->
    redwall_future:read_version(Table, fun() ->
        case ets:lookup(Table, db) of
            [{db, #{version_batcher := Batcher}}] ->
                redwall_version_batcher:request(Batcher, proxy(Table));
            _ ->
                redwall_epoch:read_version_request(proxy(Table))
        end
    end).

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

%% A versionstamped key of the transaction can become the key.
is_in_versionstamped_range(Table, Key) ->
    Guards = [{'=<', '$1', {const, Key}}, {'=<', {const, Key}, '$2'}],
    ets:select_count(Table, [{{{vs, '_'}, '$1', '$2'}, Guards, [true]}]) > 0.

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
