%% @doc The storage engine `ets': the data of a StorageServer in ETS
%% tables in memory. See {@link redwall_storage_engine} for the interface.
%%
%% The data is lost when the StorageServer stops (`durability/0' is
%% `memory').
%%
%% == Tables ==
%%
%% FoundationDB has an ordered keyspace. The engine keeps the keys in
%% their order, so that a read or a clear of a key range examines only
%% the keys of the range. The order of the keys is the order of Erlang
%% terms.
%%
%% <ul>
%% <li>The data is an ETS table of type `ordered_set' with one row for each
%%   key: `{Key, Version, Change}', the newest version of the key.
%%   `Change' is `{set, Value}', or `clear' for a version without a
%%   value. The table is `protected', so another process can read it.</li>
%% <li>A second ETS table of type `ordered_set' has one row
%%   `{{Key, -Version}, Change}' for each older version of a key. The
%%   rows of a key are in the order from the highest version to the
%%   lowest one, so the first row at or after `{Key, -V}' is the last
%%   version of the key at or below `V'. A read or a write of a key
%%   therefore does not depend on the number of versions of the key.</li>
%% <li>A third ETS table of type `ordered_set' has the changes of each
%%   transaction above the oldest version. A row is `{{Version, Number},
%%   Changes}'. `Number' rises with each row. `Changes' has one element
%%   `{Key, Older, IsClear}' for each version that the transaction added:
%%   `Older' is the version that it replaced, or `none'. A row has at most
%%   100 changes, so a transaction with more changes has several rows.
%%   With this table, a rollback examines only the versions that it
%%   removes, and a rise of the oldest version removes an older version
%%   without a search for it.</li>
%% </ul>
%%
%% The process that calls `new/1' owns the tables. Two benchmarks compared
%% layouts of the tables. See "The store of the StorageServer" in
%% `docs/storage-server.md'.
%%
%% == Removal of older versions ==
%%
%% A rise of the oldest version (`advance/2') removes the older versions
%% that no read at or above the oldest version returns, and removes the
%% rows of their changes. One call has a limit: 1,000 changes, plus 2 for
%% each change since the call before. The limit can be exceeded by the 99
%% other changes of one row. The versions that wait for their removal
%% become fewer with each call, because a call removes more changes than
%% the writes before it added.
%%
%% Without the limit, the first record after a time without commits removes
%% every version of the MVCC window in one step. The StorageServer applies
%% no record and answers no message in that time.
%%
%% A version that waits for its removal changes no result. A read at or
%% above the oldest version returns the last version at or below its read
%% version, and the StorageServer rejects a read below the oldest version.
%%
%% == Equal keys ==
%%
%% The tables compare two keys with `=='. See "Equal keys" in
%% {@link redwall_storage}.
-module(redwall_storage_ets).

-behaviour(redwall_storage_engine).

-include("redwall_eta.hrl").

%% In a simulation with the option `preempt', a process can yield before each
%% call of `ets' in this module. Another process reads the tables `data' and
%% `history' while the StorageServer writes them, so the order of the calls
%% of one function is part of the behaviour. See "Preemption points" in
%% `eta_transform'. The attribute has no effect in another build.
-eta_preempt([ets]).

-export([
    durability/0,
    features/0,
    new/1,
    view/1,
    clear/1,
    write/3,
    rollback/2,
    advance/2,
    read/3,
    page/4,
    load/2,
    versions/1
]).

%% The number of rows that a select reads before it runs the match spec
%% on them.
-define(SELECT_BATCH, 100).

%% The highest number of changes in one row of the table of the changes.
-define(CHANGES_IN_ROW, 100).

%% The number of changes that a call of `advance/2' removes, in addition to
%% 2 for each change since the call before. The option `remove_changes' of
%% `new/1' has another value.
-define(REMOVE_CHANGES, 1000).

%% The two counters of a store: the number of the last row of the table of
%% the changes, and the number of changes since the last call of
%% `advance/2'.
-define(LAST_ROW, 1).
-define(ADDED, 2).

%% A version that a transaction added: its key, the version that it
%% replaced, and whether it is a clear.
-type change() :: {Key :: term(), Older :: non_neg_integer() | none, IsClear :: boolean()}.

-record(store, {
    %% The table of the data, the table of the older versions, and the
    %% table of the changes above the oldest version.
    data :: ets:tid(),
    history :: ets:tid(),
    %% `undefined' in a view. See `view/1'.
    changes :: ets:tid() | undefined,
    %% `false' with the planted defect `history_first => false'. See
    %% `put_version/5'.
    history_first = true :: boolean(),
    %% `undefined' in a view.
    counters :: counters:counters_ref() | undefined,
    remove_changes = ?REMOVE_CHANGES :: pos_integer()
}).

%% The two tables that a read uses, and the read version.
-record(read, {
    data :: ets:tid(),
    history :: ets:tid(),
    version :: non_neg_integer()
}).

-spec durability() -> memory.
durability() ->
    memory.

-spec features() -> [select | mapped_range | scan].
features() ->
    [select, mapped_range, scan].

-spec new(map()) -> #store{}.
new(Options) ->
    Readable = [ordered_set, protected, {read_concurrency, true}],
    #store{
        data = ets:new(redwall_storage_data, Readable),
        history = ets:new(redwall_storage_history, Readable),
        changes = ets:new(redwall_storage_changes, [ordered_set, private]),
        history_first = maps:get(history_first, Options, true),
        counters = counters:new(2, []),
        remove_changes = maps:get(remove_changes, Options, ?REMOVE_CHANGES)
    }.

%% @doc The store without the table of the changes and without the
%% counters. The table is private, and only a write, a rollback and a rise
%% of the oldest version use it.
-spec view(#store{}) -> #store{}.
view(Store) ->
    Store#store{changes = undefined, counters = undefined}.

-spec clear(#store{}) -> ok.
clear(#store{data = Data, history = History, changes = Changes}) ->
    true = ets:delete_all_objects(Data),
    true = ets:delete_all_objects(History),
    true = ets:delete_all_objects(Changes),
    ok.

%% @doc Applies the mutations of one transaction at the version `LSN', in
%% their order.
-spec write(#store{}, non_neg_integer(), [tuple()]) -> ok.
write(Store, LSN, Mutations) when is_list(Mutations) ->
    add_changes(write_mutations(Mutations, LSN, Store, []), LSN, Store);
write(_Store, _LSN, _NoTransaction) ->
    ok.

%% The functions below add the changes of the mutations to `Changes'.
-spec write_mutations([tuple()], non_neg_integer(), #store{}, [change()]) -> [change()].
write_mutations([], _LSN, _Store, Changes) ->
    Changes;
write_mutations([Mutation | Rest], LSN, Store, Changes) ->
    write_mutations(Rest, LSN, Store, write_mutation(Mutation, LSN, Store, Changes)).

%% A clear of a range reads the rows of the range before the first change.
write_mutation({set, Key, Value}, LSN, Store = #store{data = Data}, Changes) ->
    [put_version(Key, LSN, {set, Value}, ets:lookup(Data, Key), Store) | Changes];
write_mutation({clear, Key}, LSN, Store = #store{data = Data}, Changes) ->
    clear_key(Key, LSN, ets:lookup(Data, Key), Store, Changes);
write_mutation({clear_range, Begin, End}, LSN, Store = #store{data = Data}, Changes) ->
    clear_rows(rows(Begin, End, Data), LSN, Store, Changes);
write_mutation(_Other, _LSN, _Store, Changes) ->
    Changes.

clear_rows([], _LSN, _Store, Changes) ->
    Changes;
clear_rows([Row = {Key, _Version, _Change} | Rest], LSN, Store, Changes) ->
    clear_rows(Rest, LSN, Store, clear_key(Key, LSN, [Row], Store, Changes)).

%% A clear of a key without a value adds no version.
clear_key(Key, LSN, Row = [{_Stored, _Version, {set, _Value}}], Store, Changes) ->
    [put_version(Key, LSN, clear, Row, Store) | Changes];
clear_key(_Key, _LSN, _NoRowOrNoValue, _Store, Changes) ->
    Changes.

%% Adds the rows of the changes of one transaction.
-spec add_changes([change()], non_neg_integer(), #store{}) -> ok.
add_changes([], _LSN, _Store) ->
    ok;
add_changes(Changes, LSN, Store = #store{changes = Table, counters = Counters}) ->
    {InRow, Rest} = first_changes(?CHANGES_IN_ROW, Changes, []),
    ok = counters:add(Counters, ?LAST_ROW, 1),
    ok = counters:add(Counters, ?ADDED, length(InRow)),
    true = ets:insert(Table, {{LSN, counters:get(Counters, ?LAST_ROW)}, InRow}),
    add_changes(Rest, LSN, Store).

first_changes(Left, [Change | Rest], First) when Left > 0 ->
    first_changes(Left - 1, Rest, [Change | First]);
first_changes(_Left, Rest, First) ->
    {First, Rest}.

%% Adds the version `LSN' of `Key'. `Change' is `{set, Value}' or `clear'.
%% `Row' is the result of the lookup of the key. If a mutation of the same
%% record changed the key before, the new change replaces that one.
%% Otherwise the version of the row moves to the table of the older
%% versions. That table gets its row first, so a direct read finds the
%% version in one of the two tables.
%%
%% With the planted defect `history_first => false' the row of the key
%% changes first. A direct read at a version below `LSN' between the two
%% writes finds the new version in the row of the key and no older version
%% in the other table. Only a simulation with the option `preempt' of eta
%% has a read between the two writes.
-spec put_version(term(), non_neg_integer(), term(), [tuple()], #store{}) -> change().
put_version(Key, LSN, Change, Row, Store) ->
    Older = older_version(Key, LSN, Row),
    ok = replace_row({Key, LSN, Change}, Older, Store),
    {Key, replaced(Older), Change =:= clear}.

replaced([{{_Key, Negative}, _Change}]) ->
    -Negative;
replaced([]) ->
    none.

older_version(Key, LSN, [{_Stored, Version, Earlier}]) when Version < LSN ->
    [{{Key, -Version}, Earlier}];
older_version(_Key, _LSN, _SameRecordOrNoRow) ->
    [].

replace_row(Row, Older, #store{data = Data, history = History, history_first = true}) ->
    true = ets:insert(History, Older),
    true = ets:insert(Data, Row),
    ok;
replace_row(Row, Older, #store{data = Data, history = History, history_first = false}) ->
    true = ets:insert(Data, Row),
    true = ets:insert(History, Older),
    ok.

-spec rollback(#store{}, non_neg_integer()) -> ok.
rollback(Store = #store{changes = Changes}, End) ->
    remove_above(End, ets:last(Changes), Store).

%% Removes the versions above `End', from the highest version down. The
%% oldest version is at or below `End', so the table of the changes has
%% each of them. The highest version of a key is in the row of the
%% key. After its removal, the next version of the key moves from the
%% table of the older versions to the row of the key.
remove_above(End, Row = {Version, _Number}, Store = #store{changes = Table}) when Version > End ->
    Previous = ets:prev(Table, Row),
    [{Row, Changes}] = ets:take(Table, Row),
    lists:foreach(fun({Key, _Older, _IsClear}) -> ok = remove_version(Key, Version, Store) end, Changes),
    remove_above(End, Previous, Store);
remove_above(_End, _RowAtOrBelowEndOrNoRow, _Store) ->
    ok.

remove_version(Key, Version, Store = #store{data = Data}) ->
    case ets:lookup(Data, Key) of
        [{_Stored, Newest, _Change}] when Newest =:= Version ->
            restore_older_version(Key, Version, Store);
        _ ->
            ok
    end.

%% The row of the key changes before the older version leaves its table,
%% so a direct read finds the version in one of the two.
restore_older_version(Key, Version, #store{data = Data, history = History}) ->
    case ets:next_lookup(History, {Key, -Version}) of
        {Older = {Same, Negative}, [{_Id, Change}]} when Same == Key ->
            true = ets:insert(Data, {Key, -Negative, Change}),
            true = ets:delete(History, Older),
            ok;
        _NoOlderVersionOfTheKey ->
            true = ets:delete(Data, Key),
            ok
    end.

%% @doc Removes older versions, up to a limit. See "Removal of older
%% versions".
-spec advance(#store{}, non_neg_integer()) -> ok.
advance(Store = #store{changes = Table, counters = Counters, remove_changes = Limit}, Oldest) ->
    Added = counters:get(Counters, ?ADDED),
    ok = counters:put(Counters, ?ADDED, 0),
    remove_old(Oldest, ets:first(Table), Limit + 2 * Added, Store).

%% Handles the changes at or below `Oldest', from the lowest version up,
%% until `Left' of them are handled. No read at or above `Oldest' returns
%% the version that a change replaced. The changes before it have removed
%% the versions of the key below that one. The last version of a key at or
%% below `Oldest' stays in the data without a change, until a later version
%% of the key is at or below a later oldest version.
remove_old(Oldest, Row = {Version, _Number}, Left, Store) when Version =< Oldest, Left > 0 ->
    #store{changes = Table} = Store,
    Next = ets:next(Table, Row),
    [{Row, Changes}] = ets:take(Table, Row),
    ok = remove_replaced(Changes, Version, Store),
    remove_old(Oldest, Next, Left - length(Changes), Store);
remove_old(_Oldest, _RowAboveOldestOrNoRow, _Left, _Store) ->
    ok.

remove_replaced([], _Version, _Store) ->
    ok;
remove_replaced([{Key, Older, IsClear} | Rest], Version, Store = #store{history = History}) ->
    ok = delete_older(Older, Key, History),
    ok = remove_clear(IsClear, Key, Version, Store),
    remove_replaced(Rest, Version, Store).

delete_older(none, _Key, _History) ->
    ok;
delete_older(Older, Key, History) ->
    true = ets:delete(History, {Key, -Older}),
    ok.

%% `Version' is the last version of the key at or below the oldest
%% version, or a later change removes it. If it is a clear,
%% the key has no value at `Version', and the row is not needed.
remove_clear(false, _Key, _Version, _Store) ->
    ok;
remove_clear(true, Key, Version, #store{data = Data, history = History}) ->
    case ets:lookup(Data, Key) of
        [{_Stored, Newest, clear}] when Newest =:= Version ->
            true = ets:delete(Data, Key),
            ok;
        [{_Stored, Newest, _Change}] when Newest > Version ->
            remove_older_clear(ets:lookup(History, {Key, -Version}), History);
        _ ->
            ok
    end.

remove_older_clear([{Older, clear}], History) ->
    true = ets:delete(History, Older),
    ok;
remove_older_clear(_NoRowOrSet, _History) ->
    ok.

-spec read(#store{}, redwall_storage:query(), non_neg_integer()) -> term().
read(#store{data = Data, history = History}, Query, Version) ->
    lookup(Query, #read{data = Data, history = History, version = Version}).

lookup({key, Key}, Read = #read{data = Data}) ->
    case ets:lookup(Data, Key) of
        [Row] ->
            visible(Row, Read);
        [] ->
            not_found
    end;
lookup({range, Begin, End}, Read = #read{data = Data}) ->
    {ok, lists:reverse(visible_rows(rows(Begin, End, Data), Read, []))};
lookup({scan, From, To, Options}, Read = #read{data = Data}) ->
    Limit = maps:get(limit, Options, infinity),
    case maps:get(reverse, Options, false) of
        false ->
            First = first_at_bound(From, Data),
            {ok, lists:reverse(scan_rows(First, next_lookup, To, Read, Limit, []))};
        true ->
            Last = last_at_bound(To, Data),
            {ok, lists:reverse(scan_rows(Last, prev_lookup, From, Read, Limit, []))}
    end;
lookup({select, Begin, End, MatchSpec, Limit}, Read = #read{data = Data}) ->
    Compiled = ets:match_spec_compile(redwall_storage_engine:with_key(MatchSpec)),
    {ok, select_results(first_from(Begin, Data), End, Read, Compiled, Limit)};
lookup({mapped, Begin, End, Mapper, Limit}, Read = #read{data = Data}) ->
    case redwall_mapper:compile(Mapper) of
        {ok, Compiled} ->
            mapped_result(mapped_rows(first_from(Begin, Data), End, Read, Compiled, Limit, []));
        {error, Reason} ->
            {error, {mapper, Reason}}
    end.

visible_rows([], _Read, Found) ->
    Found;
visible_rows([Row = {Key, _Newest, _Change} | Rest], Read, Found) ->
    case visible(Row, Read) of
        {ok, Value, Written} ->
            visible_rows(Rest, Read, [{Key, Value, Written} | Found]);
        not_found ->
            visible_rows(Rest, Read, Found)
    end.

%% The key of the row can be equal to the key of the bound and not
%% identical. The result of a scan has the stored key.
first_at_bound({incl, Key}, Data) ->
    case ets:lookup(Data, Key) of
        [Row = {Stored, _Version, _Change}] ->
            {Stored, [Row]};
        [] ->
            ets:next_lookup(Data, Key)
    end;
first_at_bound({excl, Key}, Data) ->
    ets:next_lookup(Data, Key).

last_at_bound({incl, Key}, Data) ->
    case ets:lookup(Data, Key) of
        [Row = {Stored, _Version, _Change}] ->
            {Stored, [Row]};
        [] ->
            ets:prev_lookup(Data, Key)
    end;
last_at_bound({excl, Key}, Data) ->
    ets:prev_lookup(Data, Key).

%% Reads the rows from `{Key, [Row]}' on with the function `Step' of
%% `ets', which is `next_lookup' or `prev_lookup', until the bound `Stop'
%% or until the result has `Left' keys with a value at the read version.
%% The result has the last key first.
scan_rows({Key, [Row]}, Step, Stop, Read = #read{data = Data}, Left, Found) when Left =/= 0 ->
    case is_within_bound(Key, Step, Stop) of
        true ->
            Next = ets:Step(Data, Key),
            case visible(Row, Read) of
                {ok, Value, Written} ->
                    StillLeft = one_less(Left),
                    scan_rows(Next, Step, Stop, Read, StillLeft, [{Key, Value, Written} | Found]);
                not_found ->
                    scan_rows(Next, Step, Stop, Read, Left, Found)
            end;
        false ->
            Found
    end;
scan_rows(_EndOfTableOrNoneLeft, _Step, _Stop, _Read, _Left, Found) ->
    Found.

%% Whether the key is on the side of the bound that the scan comes from.
is_within_bound(Key, next_lookup, {excl, To}) ->
    Key < To;
is_within_bound(Key, next_lookup, {incl, To}) ->
    Key =< To;
is_within_bound(Key, prev_lookup, {excl, From}) ->
    Key > From;
is_within_bound(Key, prev_lookup, {incl, From}) ->
    Key >= From.

%% Reads the rows of the range in the order of the keys, and runs the
%% match spec on batches of `{Key, Value}' with the value of each key at
%% the read version. The function reads only the rows of the range, and
%% stops when it has `Left' results.
select_results(Entry, End, Read, Compiled, Left) ->
    case select_batch(Entry, End, Read, ?SELECT_BATCH, []) of
        {full, Rows, Next} ->
            Results = ets:match_spec_run(Rows, Compiled),
            case left_after(Results, Left) of
                0 ->
                    up_to_limit(Results, Left);
                StillLeft ->
                    Results ++ select_results(Next, End, Read, Compiled, StillLeft)
            end;
        {last, Rows} ->
            up_to_limit(ets:match_spec_run(Rows, Compiled), Left)
    end.

%% Reads `Left' rows of the range, or the rows up to the end of the
%% range. The result has `{Key, Value}' for each key with a value at the
%% read version, in the order of the keys. `{full, Rows, Next}' also has
%% the row after the batch.
select_batch({Key, [Row]}, End, Read = #read{data = Data}, Left, Rows) when Key < End ->
    Batch =
        case visible(Row, Read) of
            {ok, Value, _Written} ->
                [{Key, Value} | Rows];
            not_found ->
                Rows
        end,
    Next = ets:next_lookup(Data, Key),
    case Left of
        1 ->
            {full, lists:reverse(Batch), Next};
        _ ->
            select_batch(Next, End, Read, Left - 1, Batch)
    end;
select_batch(_RowAtOrAfterEndOrEndOfTable, _End, _Read, _Left, Rows) ->
    {last, lists:reverse(Rows)}.

left_after(_Results, infinity) ->
    infinity;
left_after(Results, Left) ->
    max(Left - length(Results), 0).

up_to_limit(Results, infinity) ->
    Results;
up_to_limit(Results, Left) ->
    lists:sublist(Results, Left).

mapped_result({error, Reason}) ->
    {error, Reason};
mapped_result(Found) ->
    {ok, lists:reverse(Found)}.

%% Reads the rows of the range in the order of the keys, and performs the
%% second read for each row that has a value at the read version. `Left'
%% is the number of rows that the result can still take. The result has
%% the last row first.
mapped_rows({Key, [Row]}, End, Read = #read{data = Data}, Compiled, Left, Found) when
    Key < End, Left =/= 0
->
    Next = ets:next_lookup(Data, Key),
    case mapped_row(Key, Row, Read, Compiled) of
        {ok, MappedRow} ->
            mapped_rows(Next, End, Read, Compiled, one_less(Left), [MappedRow | Found]);
        not_found ->
            mapped_rows(Next, End, Read, Compiled, Left, Found);
        {error, Reason} ->
            {error, {mapper, Reason}}
    end;
mapped_rows(_RowAtOrAfterEndOrEndOfTableOrNoneLeft, _End, _Read, _Compiled, _Left, Found) ->
    Found.

mapped_row(Key, Row, Read, Compiled) ->
    case visible(Row, Read) of
        {ok, Value, _Written} ->
            second_read(Key, Value, Read, Compiled);
        not_found ->
            not_found
    end.

second_read(Key, Value, Read, Compiled) ->
    maybe
        {ok, Mapped} ?= redwall_mapper:key(Compiled, Key, Value),
        Mode = redwall_mapper:mode(Compiled),
        Range = redwall_mapper:range(Mode, Mapped),
        {ok, {{Key, Value}, Range, rows_of_second_read(Mode, Range, Read)}}
    end.

rows_of_second_read(point, {Key, _After}, Read) ->
    case lookup({key, Key}, Read) of
        {ok, Value, _Written} ->
            [{Key, Value}];
        not_found ->
            []
    end;
rows_of_second_read(range, {Begin, End}, Read) ->
    {ok, Rows} = lookup({range, Begin, End}, Read),
    [{Key, Value} || {Key, Value, _Written} <- Rows].

%% @doc One page of a copy: up to `Limit' keys after `Next' with their
%% values at `Version', as `{Key, Written, Value}'. `Written' is the
%% version of the write. The result also has `{next, LastKey}', or `done'
%% after the last key. The result is `{error, gone}' if the StorageServer
%% has stopped.
-spec page(#store{}, first | {after_key, term()}, pos_integer(), non_neg_integer()) ->
    {ok, [redwall_storage_engine:row()], done | {next, term()}} | {error, gone}.
page(#store{data = Data, history = History}, Next, Limit, Version) ->
    First = first_of_page(Next, Data),
    try
        copy_rows(First, Limit, #read{data = Data, history = History, version = Version}, [], none)
    catch
        error:badarg ->
            {error, gone}
    end.

first_of_page(first, Data) ->
    ets:first_lookup(Data);
first_of_page({after_key, Key}, Data) ->
    ets:next_lookup(Data, Key).

copy_rows('$end_of_table', _Left, _Read, Rows, _Last) ->
    {ok, lists:reverse(Rows), done};
copy_rows(_Entry, 0, _Read, Rows, Last) ->
    {ok, lists:reverse(Rows), {next, Last}};
copy_rows({Key, [Row]}, Left, Read = #read{data = Data}, Rows, _Last) ->
    Copied =
        case visible(Row, Read) of
            {ok, Value, Written} ->
                [{Key, Written, Value} | Rows];
            not_found ->
                Rows
        end,
    copy_rows(ets:next_lookup(Data, Key), Left - 1, Read, Copied, Key).

-spec load(#store{}, [redwall_storage_engine:row()]) -> ok.
load(#store{data = Data}, Rows) ->
    true = ets:insert(Data, [{Key, Written, {set, Value}} || {Key, Written, Value} <- Rows]),
    ok.

%% @doc Every version of every key: a map from the key to the list of
%% `{Version, Change}' with the highest version first. `Change' is
%% `{set, Value}' or `clear'. The function reads every row.
%%
%% The key of the map is the key of the row of the table of the data,
%% which is the key of the last write. A row of the table of the older
%% versions has the key of the write that moved the version to that
%% table. That key can be equal to the key of the map and not identical.
%% The function compares the two keys with `=='.
-spec versions(#store{}) -> #{term() => [{non_neg_integer(), {set, term()} | clear}]}.
versions(#store{data = Data, history = History}) ->
    Rows = lists:sort(ets:tab2list(Data)),
    Older = lists:sort(ets:tab2list(History)),
    maps:from_list(with_older_versions(Rows, Older, [])).

%% The two lists are in the order of the keys. The older versions of one
%% key are in the order of their versions, the highest first. An older
%% version of a key without a row in the table of the data is not in the
%% result.
with_older_versions([], _Older, Versions) ->
    Versions;
with_older_versions([{Key, Version, Change} | Rows], Older, Versions) ->
    FromKey = lists:dropwhile(fun({{Other, _Negative}, _Change}) -> Other < Key end, Older),
    {OfKey, Later} = lists:splitwith(fun({{Other, _}, _}) -> Other == Key end, FromKey),
    OlderVersions = [{-Negative, Earlier} || {{_Other, Negative}, Earlier} <- OfKey],
    with_older_versions(Rows, Later, [{Key, [{Version, Change} | OlderVersions]} | Versions]).

%% The rows of the keys `K' with `Begin =< K' and `K < End', in the order
%% of the keys. The function reads only these rows and the row after
%% them.
rows(Begin, End, Data) ->
    rows_until(first_from(Begin, Data), End, Data).

rows_until({Key, [Row]}, End, Data) when Key < End ->
    [Row | rows_until(ets:next_lookup(Data, Key), End, Data)];
rows_until(_RowAtOrAfterEndOrEndOfTable, _End, _Data) ->
    [].

%% The row of the key `Begin', or the first row after it.
first_from(Begin, Data) ->
    case ets:lookup(Data, Begin) of
        [Row] ->
            {Begin, [Row]};
        [] ->
            ets:next_lookup(Data, Begin)
    end.

one_less(infinity) ->
    infinity;
one_less(Left) ->
    Left - 1.

%% The value of the last version of the key at or below the read version.
%% `Row' is the row of the key, which has the newest version. An older
%% version is in the table of the older versions, with the key
%% `{Key, -Version}', so the first row at or after `{Key, -Version}' is the
%% last version at or below `Version'.
%%
%% A direct read runs in another process while the StorageServer changes
%% the tables. A rollback moves a version from the table of the older
%% versions to the row of the key. The read therefore reads the row of the
%% key again after the table of the older versions, and starts again if
%% the row has changed.
visible({_Key, Written, Change}, #read{version = Version}) when Written =< Version ->
    value_of_change(Written, Change);
visible(Row = {Key, _Newest, _Change}, Read = #read{data = Data}) ->
    Older = older_visible(Key, Read),
    case ets:lookup(Data, Key) of
        [Unchanged] when Unchanged =:= Row ->
            Older;
        [Changed] ->
            visible(Changed, Read);
        [] ->
            not_found
    end.

older_visible(Key, #read{history = History, version = Version}) ->
    case ets:lookup(History, {Key, -Version}) of
        [{_, Change}] ->
            value_of_change(Version, Change);
        [] ->
            next_older_visible(ets:next_lookup(History, {Key, -Version}), Key)
    end.

next_older_visible({{Same, Negative}, [{_, Change}]}, Key) when Same == Key ->
    value_of_change(-Negative, Change);
next_older_visible(_NoVersionAtOrBelow, _Key) ->
    not_found.

value_of_change(Written, {set, Value}) ->
    {ok, Value, Written};
value_of_change(_Written, clear) ->
    not_found.
