%% @doc Erlang Term Transactions: tables with the interface of `ets' on
%% redwall.
%%
%% A table of etx has the functions of an ETS table of the type
%% `ordered_set'. The table is in a cluster of redwall, so every node of
%% the cluster has the same table, and each function is a transaction with
%% strict serializability. `open/2' takes the place of `ets:new/2'.
%%
%% == Example ==
%%
%% ```
%% %% sys.config: {etx, [{clusters, #{default => #{}}}]}
%% {ok, _} = application:ensure_all_started(etx),
%% T = etx:open(accounts),
%% true = etx:insert(T, [{alice, 10}, {bob, 5}]),
%% [{alice, 10}] = etx:lookup(T, alice),
%% 11 = etx:update_counter(T, alice, 1),
%% %% Several functions in one transaction.
%% ok = etx:transaction(T, fun(Tx) ->
%%     [{alice, A}] = etx:lookup(Tx, alice),
%%     [{bob, B}] = etx:lookup(Tx, bob),
%%     true = etx:insert(Tx, [{alice, A - 3}, {bob, B + 3}]),
%%     ok
%% end).
%% '''
%%
%% == Tables ==
%%
%% <ul>
%% <li>`open/2' creates the table if the cluster does not have it, and
%%   returns a handle. A second `open/2' with the same name, on any node,
%%   returns a handle of the same table. A table has no owner process, and
%%   stays until `delete/1'.</li>
%% <li>The handle is a term. A process can send it to a process of
%%   another node of the cluster.</li>
%% <li>An object is a tuple, and its key is the element `keypos'. A table
%%   has one object for each key. The keys are in the order of the Erlang
%%   terms.</li>
%% <li>A table is in one cluster. The option `{cluster, Name}' of `open/2'
%%   names it. The default is the cluster `default', or the only cluster
%%   of the node.</li>
%% </ul>
%%
%% == Transactions ==
%%
%% <ul>
%% <li>A function with a handle of `open/2' is one transaction. For
%%   example, `update_counter/3' reads and writes in one transaction, so
%%   two callers do not lose an update.</li>
%% <li>`transaction/2' runs a function with a handle that is bound to one
%%   transaction. Every function with that handle is a part of the
%%   transaction. With a list of handles of one cluster, the function
%%   receives a list of bound handles.</li>
%% <li>A transaction that has a conflict with another transaction runs
%%   again, so the function of `transaction/2' must give the same result
%%   when it runs several times. A transaction also runs again while the
%%   cluster has no epoch.</li>
%% <li>A read of a transaction returns the writes of the same
%%   transaction.</li>
%% <li>A transaction must end within 5 seconds, the MVCC window of
%%   redwall.</li>
%% </ul>
%%
%% == Keys in redwall ==
%%
%% The key of an object in redwall is the list `[etx, Name, Key]'. A key
%% of redwall is an Erlang term, so the key of an object is not encoded.
%% The keys of the objects of a table are the lists with the prefix
%% `[etx, Name]', which are one key range (`redwall_key:range/1'). The
%% options of a table are the value of the key `[etx_table, Name]'. The
%% database of a cluster has the option `keys => list' of redwall.
%%
%% == Differences from ets ==
%%
%% <ul>
%% <li>The types `bag' and `duplicate_bag' are not supported. `set' gives
%%   a table with ordered keys.</li>
%% <li>`open/2' does not fail for a table that exists. It raises `badarg'
%%   if the option `keypos' is not the `keypos' of the table.</li>
%% <li>The options of ets for access, heir, concurrency and compression
%%   are ignored.</li>
%% <li>`info/2' with `size' counts the objects in the StorageServer.</li>
%% <li>A `select/3' with a limit and its `select/1' are several
%%   transactions if the handle is not bound to a transaction. They do not
%%   read one state of the table.</li>
%% <li>`update_counter' has the forms with an increment, with
%%   `{Pos, Incr}', with `{Pos, Incr, Threshold, SetValue}', and with a
%%   list of them.</li>
%% <li>These functions of ets are missing: `rename/2', `give_away/3',
%%   `setopts/2', `safe_fixtable/2', `slot/2', `fun2ms/1', `file2tab',
%%   `tab2file', `select_reverse', `select_replace', `first_lookup',
%%   `next_lookup', `whereis/1' and the functions for `dets'.</li>
%% </ul>
-module(etx).

-include_lib("redwall/include/redwall_eta.hrl").

-export([open/1, open/2, delete/1, info/1, info/2, clusters/0, transaction/2, status/0, status/1]).
-export([insert/2, insert_new/2, lookup/2, lookup_element/3, lookup_element/4, member/2, take/2]).
-export([delete/2, delete_object/2, delete_all_objects/1]).
-export([first/1, next/2, last/1, prev/2]).
-export([select/1, select/2, select/3, select_count/2, select_delete/2]).
-export([match/2, match_object/2, match_delete/2]).
-export([tab2list/1, foldl/3, foldr/3]).
-export([update_counter/3, update_counter/4, update_element/3]).

-export_type([table/0, continuation/0]).

-record(etx, {
    cluster :: etx_cluster:name(),
    name :: term(),
    keypos :: pos_integer(),
    %% The transaction of a handle of `transaction/2'.
    tx = none :: none | redwall:transaction()
}).

%% The key of the object of a row of redwall in a match spec: the third
%% element of the key of the row, which is the list `[etx, Name, Key]'.
-define(ROW_KEY, {hd, {tl, {tl, {element, 1, '$_'}}}}).

-opaque table() :: #etx{}.

-opaque continuation() :: {etx_continuation, table(), ets:match_spec(), pos_integer(), term()}.

-type option() ::
    {cluster, etx_cluster:name()} | {keypos, pos_integer()} | set | ordered_set | term().

%% The objects that a select reads: every object, or the objects after a
%% key.
-type select_start() :: none | {after_key, term()}.

%% An update of `update_counter/3': an increment of the element after the
%% key, `{Pos, Incr}', `{Pos, Incr, Threshold, SetValue}', or a list of
%% tuples.
-type counter_update() :: integer() | tuple() | [tuple()].

%% @equiv open(Name, [])
-spec open(term()) -> table().
open(Name) ->
    open(Name, []).

%% @doc Returns a handle of the table `Name', and creates the table if the
%% cluster does not have it. See "Tables" in the module documentation.
-spec open(term(), [option()]) -> table().
open(Name, Options) when is_list(Options) ->
    ok = check_table_type(Options),
    Cluster = proplists:get_value(cluster, Options, default_cluster()),
    RequestedKeyPos = requested_keypos(Options),
    KeyPos = redwall:transactional(etx_cluster:db(Cluster), fun(Tx) ->
        open_table(Tx, Name, RequestedKeyPos)
    end),
    #etx{cluster = Cluster, name = Name, keypos = KeyPos}.

check_table_type(Options) ->
    case lists:member(bag, Options) orelse lists:member(duplicate_bag, Options) of
        true ->
            error(badarg);
        false ->
            ok
    end.

%% The cluster `default', or the only cluster of this node.
default_cluster() ->
    Names = etx_cluster:names(),
    case lists:member(default, Names) of
        true ->
            default;
        false ->
            only_cluster(Names)
    end.

only_cluster([Name]) ->
    Name;
only_cluster(_Names) ->
    error(badarg).

requested_keypos(Options) ->
    case proplists:get_value(keypos, Options, undefined) of
        undefined ->
            undefined;
        KeyPos when is_integer(KeyPos), KeyPos > 0 ->
            KeyPos;
        _NoKeyPos ->
            error(badarg)
    end.

open_table(Tx, Name, RequestedKeyPos) ->
    case redwall:wait(redwall:get(Tx, table_key(Name))) of
        not_found ->
            KeyPos = keypos_of_new_table(RequestedKeyPos),
            ok = redwall:set(Tx, table_key(Name), #{keypos => KeyPos}),
            KeyPos;
        #{keypos := StoredKeyPos} ->
            keypos_of_stored_table(StoredKeyPos, RequestedKeyPos)
    end.

keypos_of_new_table(undefined) ->
    1;
keypos_of_new_table(RequestedKeyPos) ->
    RequestedKeyPos.

keypos_of_stored_table(StoredKeyPos, undefined) ->
    StoredKeyPos;
keypos_of_stored_table(StoredKeyPos, RequestedKeyPos) when RequestedKeyPos =:= StoredKeyPos ->
    StoredKeyPos;
keypos_of_stored_table(_StoredKeyPos, _RequestedKeyPos) ->
    error(badarg).

%% @doc Deletes the table with its objects.
-spec delete(table()) -> true.
delete(Table = #etx{name = Name}) ->
    in_transaction(Table, fun(Tx) ->
        true = clear_objects(Tx, Table),
        ok = redwall:clear(Tx, table_key(Name)),
        true
    end).

%% @doc Returns the names of the clusters that this node runs.
-spec clusters() -> [etx_cluster:name()].
clusters() ->
    etx_cluster:names().

%% @equiv status(default)
-spec status() -> redwall_status:status().
status() ->
    status(default_cluster()).

%% @doc Returns the health of a cluster, and its fault tolerance in Erlang
%% nodes. The result is the result of `redwall_status:status/1'.
%%
%% <ul>
%% <li>`healthy': the cluster has an epoch, and every coordinator, every
%%   LogServer of the epoch and every StorageServer runs and is
%%   current.</li>
%% <li>`fault_tolerance': `max_node_failures_without_losing_data' and
%%   `max_node_failures_without_losing_availability' are the numbers of
%%   nodes that can stop at the same time. `safe_to_stop' has the nodes
%%   whose stop alone leaves the cluster available.</li>
%% <li>`nodes': the processes of each node.</li>
%% <li>`problems': the reasons for which the cluster is not healthy.</li>
%% </ul>
%%
%% To restart the nodes of a cluster one after another, stop a node only
%% if it is in `safe_to_stop', and wait until `healthy' is `true' before
%% the next node.
-spec status(etx_cluster:name()) -> redwall_status:status().
status(Cluster) ->
    etx_cluster:status(Cluster).

-spec info(table()) -> [{atom(), term()}].
info(Table) ->
    [{Item, info(Table, Item)} || Item <- [name, cluster, type, keypos, size]].

-spec info(table(), name | cluster | type | keypos | size) -> term().
info(#etx{name = Name}, name) ->
    Name;
info(#etx{cluster = Cluster}, cluster) ->
    Cluster;
info(#etx{}, type) ->
    ordered_set;
info(#etx{keypos = KeyPos}, keypos) ->
    KeyPos;
info(Table = #etx{}, size) ->
    select_count(Table, [{'_', [], [true]}]);
info(#etx{}, _Item) ->
    error(badarg).

%% @doc Runs `Fun' in one transaction. `Fun' receives a handle that is
%% bound to the transaction, or a list of such handles for a list of
%% handles. The result is the result of `Fun'. See "Transactions" in the
%% module documentation.
-spec transaction(table() | [table()], fun((table() | [table()]) -> Result)) -> Result.
transaction(Table = #etx{}, Fun) when is_function(Fun, 1) ->
    in_transaction(Table, fun(Tx) -> Fun(Table#etx{tx = Tx}) end);
transaction(Tables = [First = #etx{cluster = Cluster} | _Rest], Fun) when is_function(Fun, 1) ->
    ok = check_tables_of_cluster(Tables, Cluster),
    in_transaction(First, fun(Tx) -> Fun([Table#etx{tx = Tx} || Table <- Tables]) end).

check_tables_of_cluster([], _Cluster) ->
    ok;
check_tables_of_cluster([#etx{cluster = TableCluster} | Rest], Cluster) when
    TableCluster =:= Cluster
->
    check_tables_of_cluster(Rest, Cluster);
check_tables_of_cluster([_NoTable | _Rest], _Cluster) ->
    error(badarg).

-spec insert(table(), tuple() | [tuple()]) -> true.
insert(Table, Object) when is_tuple(Object) ->
    insert(Table, [Object]);
insert(Table, Objects) when is_list(Objects) ->
    Rows = rows_of_objects(Table, Objects),
    in_transaction(Table, fun(Tx) -> set_rows(Tx, Rows) end);
insert(_Table, _NoObject) ->
    error(badarg).

%% @doc Inserts the objects if the table has none of their keys.
-spec insert_new(table(), tuple() | [tuple()]) -> boolean().
insert_new(Table, Object) when is_tuple(Object) ->
    insert_new(Table, [Object]);
insert_new(Table, Objects) when is_list(Objects) ->
    Rows = rows_of_objects(Table, Objects),
    in_transaction(Table, fun(Tx) -> set_new_rows(Tx, Rows) end);
insert_new(_Table, _NoObject) ->
    error(badarg).

set_new_rows(Tx, Rows) ->
    case has_no_row(Tx, Rows) of
        true ->
            set_rows(Tx, Rows);
        false ->
            false
    end.

has_no_row(_Tx, []) ->
    true;
has_no_row(Tx, [{RowKey, _Object} | Rest]) ->
    read_row(Tx, RowKey) =:= [] andalso has_no_row(Tx, Rest).

-spec lookup(table(), term()) -> [tuple()].
lookup(Table, Key) ->
    in_transaction(Table, fun(Tx) -> read_row(Tx, row_key(Table, Key)) end).

-spec lookup_element(table(), term(), pos_integer()) -> term().
lookup_element(Table, Key, Pos) ->
    case lookup(Table, Key) of
        [Object] when is_integer(Pos), Pos > 0, Pos =< tuple_size(Object) ->
            element(Pos, Object);
        _ ->
            error(badarg)
    end.

-spec lookup_element(table(), term(), pos_integer(), term()) -> term().
lookup_element(Table, Key, Pos, Default) ->
    case lookup(Table, Key) of
        [Object] when is_integer(Pos), Pos > 0, Pos =< tuple_size(Object) ->
            element(Pos, Object);
        [_Object] ->
            error(badarg);
        [] ->
            Default
    end.

-spec member(table(), term()) -> boolean().
member(Table, Key) ->
    lookup(Table, Key) =/= [].

%% @doc Returns the object of the key, and deletes it.
-spec take(table(), term()) -> [tuple()].
take(Table, Key) ->
    in_transaction(Table, fun(Tx) -> take_row(Tx, row_key(Table, Key)) end).

take_row(Tx, RowKey) ->
    case read_row(Tx, RowKey) of
        [] ->
            [];
        [Object] ->
            ok = redwall:clear(Tx, RowKey),
            [Object]
    end.

-spec delete(table(), term()) -> true.
delete(Table, Key) ->
    in_transaction(Table, fun(Tx) ->
        ok = redwall:clear(Tx, row_key(Table, Key)),
        true
    end).

-spec delete_object(table(), tuple()) -> true.
delete_object(Table, Object) when is_tuple(Object) ->
    RowKey = row_key(Table, object_key(Table, Object)),
    in_transaction(Table, fun(Tx) ->
        _ = read_row(Tx, RowKey) =:= [Object] andalso redwall:clear(Tx, RowKey),
        true
    end);
delete_object(_Table, _NoObject) ->
    error(badarg).

-spec delete_all_objects(table()) -> true.
delete_all_objects(Table) ->
    in_transaction(Table, fun(Tx) -> clear_objects(Tx, Table) end).

-spec first(table()) -> term() | '$end_of_table'.
first(Table) ->
    {Begin, End} = row_key_range(Table),
    in_transaction(Table, fun(Tx) ->
        first_key(redwall:select(Tx, Begin, End, key_match_spec([]), [{limit, 1}]))
    end).

-spec next(table(), term()) -> term() | '$end_of_table'.
next(Table, Key) ->
    {_Begin, End} = row_key_range(Table),
    Spec = key_match_spec([{'>', '$1', {const, Key}}]),
    in_transaction(Table, fun(Tx) ->
        first_key(redwall:select(Tx, row_key(Table, Key), End, Spec, [{limit, 1}]))
    end).

%% @doc Returns the last key. The function reads one key in the reverse
%% order (`redwall:get_range/4' with `reverse' and a limit of 1).
-spec last(table()) -> term() | '$end_of_table'.
last(Table) ->
    {Begin, End} = row_key_range(Table),
    in_transaction(Table, fun(Tx) ->
        last_key(redwall:get_range(Tx, Begin, End, [{reverse, true}, {limit, 1}]))
    end).

%% @doc Returns the key before `Key'. The function reads one key in the
%% reverse order.
-spec prev(table(), term()) -> term() | '$end_of_table'.
prev(Table, Key) ->
    {Begin, _End} = row_key_range(Table),
    in_transaction(Table, fun(Tx) ->
        last_key(redwall:get_range(Tx, Begin, row_key(Table, Key), [{reverse, true}, {limit, 1}]))
    end).

last_key([{[etx, _Name, Key], _Object}]) ->
    Key;
last_key([]) ->
    '$end_of_table'.

first_key([Key | _Rest]) ->
    Key;
first_key([]) ->
    '$end_of_table'.

key_match_spec(Guards) ->
    [{{['_', '_', '$1'], '_'}, Guards, ['$1']}].

%% @doc Returns the results of a match spec on the objects of the table,
%% in the order of the keys. The StorageServer of redwall evaluates the
%% match spec, so an object that does not match does not leave the
%% StorageServer. A match spec whose patterns all have a key without a
%% variable reads only those keys.
-spec select(table(), ets:match_spec()) -> [term()].
select(Table, Spec) ->
    [Result || {_Key, Result} <- select_rows(Table, Spec, infinity, none)].

%% @doc Returns the first `Limit' results and a continuation, or
%% `` '$end_of_table' ''.
-spec select(table(), ets:match_spec(), pos_integer()) ->
    {[term()], continuation()} | '$end_of_table'.
select(Table, Spec, Limit) when is_integer(Limit), Limit > 0 ->
    select_chunk(Table, Spec, Limit, none).

%% @doc Returns the next results of a `select/3'.
-spec select(continuation() | '$end_of_table') -> {[term()], continuation()} | '$end_of_table'.
select('$end_of_table') ->
    '$end_of_table';
select({etx_continuation, Table, Spec, Limit, LastKey}) ->
    select_chunk(Table, Spec, Limit, {after_key, LastKey}).

select_chunk(Table, Spec, Limit, Start) ->
    case select_rows(Table, Spec, Limit, Start) of
        [] ->
            '$end_of_table';
        Rows ->
            {LastKey, _Result} = lists:last(Rows),
            Results = [Result || {_Key, Result} <- Rows],
            {Results, {etx_continuation, Table, Spec, Limit, LastKey}}
    end.

%% @doc Returns the number of objects for which the match spec returns
%% `true'.
-spec select_count(table(), ets:match_spec()) -> non_neg_integer().
select_count(Table, Spec) ->
    count_true_results(select_rows(Table, Spec, infinity, none), 0).

count_true_results([], Count) ->
    Count;
count_true_results([{_Key, true} | Rest], Count) ->
    count_true_results(Rest, Count + 1);
count_true_results([_Row | Rest], Count) ->
    count_true_results(Rest, Count).

%% @doc Deletes the objects for which the match spec returns `true', and
%% returns their number.
-spec select_delete(table(), ets:match_spec()) -> non_neg_integer().
select_delete(Table, Spec) ->
    in_transaction(Table, fun(Tx) -> delete_selected(Tx, Table, Spec) end).

delete_selected(Tx, Table, Spec) ->
    Keys = [Key || {Key, true} <- select_rows(Table#etx{tx = Tx}, Spec, infinity, none)],
    lists:foreach(fun(Key) -> ok = redwall:clear(Tx, row_key(Table, Key)) end, Keys),
    length(Keys).

-spec match(table(), ets:match_pattern()) -> [[term()]].
match(Table, Pattern) ->
    select(Table, [{Pattern, [], ['$$']}]).

-spec match_object(table(), ets:match_pattern()) -> [tuple()].
match_object(Table, Pattern) ->
    select(Table, [{Pattern, [], ['$_']}]).

-spec match_delete(table(), ets:match_pattern()) -> true.
match_delete(Table, Pattern) ->
    _ = select_delete(Table, [{Pattern, [], [true]}]),
    true.

-spec tab2list(table()) -> [tuple()].
tab2list(Table) ->
    {Begin, End} = row_key_range(Table),
    in_transaction(Table, fun(Tx) ->
        [Object || {_RowKey, Object} <- redwall:get_range(Tx, Begin, End)]
    end).

%% @doc Calls `Fun' for each object in the order of the keys. The function
%% reads the objects in one transaction, and calls `Fun' after it.
-spec foldl(fun((tuple(), Acc) -> Acc), Acc, table()) -> Acc.
foldl(Fun, Acc, Table) ->
    lists:foldl(Fun, Acc, tab2list(Table)).

-spec foldr(fun((tuple(), Acc) -> Acc), Acc, table()) -> Acc.
foldr(Fun, Acc, Table) ->
    lists:foldr(Fun, Acc, tab2list(Table)).

%% @doc Adds to an element of the object of the key, and returns the new
%% value. The function raises `badarg' if the table does not have the
%% key.
-spec update_counter(table(), term(), counter_update()) -> integer() | [integer()].
update_counter(Table, Key, Update) ->
    update_counter_with_default(Table, Key, Update, none).

%% @doc `update_counter/3' with the object `Default' for a key that the
%% table does not have.
-spec update_counter(table(), term(), counter_update(), tuple()) -> integer() | [integer()].
update_counter(Table, Key, Update, Default) when is_tuple(Default) ->
    update_counter_with_default(Table, Key, Update, {default, Default}).

update_counter_with_default(Table = #etx{keypos = KeyPos}, Key, Update, Default) ->
    Operations = counter_operations(Update, KeyPos),
    RowKey = row_key(Table, Key),
    in_transaction(Table, fun(Tx) ->
        Object = counter_object(read_row(Tx, RowKey), KeyPos, Key, Default),
        {Counted, Values} = count_operations(Operations, KeyPos, Object, []),
        ok = redwall:set(Tx, RowKey, Counted),
        counter_result(Update, Values)
    end).

%% A `case' and not function clauses: an update of another type raises
%% `{case_clause, Update}'.
counter_operations(Update, KeyPos) ->
    case Update of
        Increment when is_integer(Increment) ->
            [{KeyPos + 1, Increment}];
        Operation when is_tuple(Operation) ->
            [Operation];
        Operations when is_list(Operations) ->
            Operations
    end.

counter_object([Object], _KeyPos, _Key, _Default) ->
    Object;
counter_object([], KeyPos, Key, {default, Default}) ->
    setelement(KeyPos, Default, Key);
counter_object([], _KeyPos, _Key, none) ->
    error(badarg).

count_operations([], _KeyPos, Object, Values) ->
    {Object, lists:reverse(Values)};
count_operations([Operation | Rest], KeyPos, Object, Values) ->
    {Pos, Value} = counted_value(Operation, Object, KeyPos),
    count_operations(Rest, KeyPos, setelement(Pos, Object, Value), [Value | Values]).

counted_value({Pos, Increment}, Object, KeyPos) when
    is_integer(Pos),
    is_integer(Increment),
    Pos > 0,
    Pos =< tuple_size(Object),
    Pos =/= KeyPos
->
    case element(Pos, Object) of
        Counter when is_integer(Counter) ->
            {Pos, Counter + Increment};
        _NoCounter ->
            error(badarg)
    end;
counted_value({Pos, Increment, Threshold, SetValue}, Object, KeyPos) when
    is_integer(Threshold), is_integer(SetValue)
->
    {Pos, Value} = counted_value({Pos, Increment}, Object, KeyPos),
    case is_past_threshold(Value, Increment, Threshold) of
        true ->
            {Pos, SetValue};
        false ->
            {Pos, Value}
    end;
counted_value(_Operation, _Object, _KeyPos) ->
    error(badarg).

is_past_threshold(Value, Increment, Threshold) when Increment >= 0 ->
    Value > Threshold;
is_past_threshold(Value, _Increment, Threshold) ->
    Value < Threshold.

counter_result(Update, Values) when is_list(Update) ->
    Values;
counter_result(_Update, [Value]) ->
    Value.

%% @doc Sets elements of the object of the key. The result is `false' if
%% the table does not have the key.
-spec update_element(table(), term(), {pos_integer(), term()} | [{pos_integer(), term()}]) ->
    boolean().
update_element(Table, Key, Update = {_Pos, _Value}) ->
    update_element(Table, Key, [Update]);
update_element(Table = #etx{keypos = KeyPos}, Key, Updates) when is_list(Updates) ->
    RowKey = row_key(Table, Key),
    in_transaction(Table, fun(Tx) -> update_row(Tx, RowKey, Updates, KeyPos) end).

update_row(Tx, RowKey, Updates, KeyPos) ->
    case read_row(Tx, RowKey) of
        [] ->
            false;
        [Object] ->
            ok = redwall:set(Tx, RowKey, set_elements(Updates, KeyPos, Object)),
            true
    end.

set_elements([], _KeyPos, Object) ->
    Object;
set_elements([{Pos, Value} | Rest], KeyPos, Object) when
    is_integer(Pos), Pos > 0, Pos =< tuple_size(Object), Pos =/= KeyPos
->
    set_elements(Rest, KeyPos, setelement(Pos, Object, Value));
set_elements([_NoUpdate | _Rest], _KeyPos, _Object) ->
    error(badarg).

%% Returns the results of a match spec as `{Key, Result}', in the order of
%% the keys.
-spec select_rows(table(), ets:match_spec(), pos_integer() | infinity, select_start()) ->
    [{term(), term()}].
select_rows(Table, Spec, Limit, Start) ->
    case bound_keys(Table, Spec) of
        {ok, Keys} ->
            select_rows_of_keys(Table, Spec, Limit, Start, Keys);
        scan ->
            select_rows_by_scan(Table, Spec, Limit, Start)
    end.

%% Returns the keys of the patterns, if the key of every pattern has no
%% variable.
bound_keys(#etx{keypos = KeyPos}, Spec = [_Clause | _Rest]) ->
    bound_keys_of_clauses(Spec, KeyPos, []);
bound_keys(_Table, _Spec) ->
    scan.

bound_keys_of_clauses([], _KeyPos, Keys) ->
    {ok, Keys};
bound_keys_of_clauses([{Head, _Guards, _Body} | Rest], KeyPos, Keys) when
    is_tuple(Head), tuple_size(Head) >= KeyPos
->
    Key = element(KeyPos, Head),
    case is_ground(Key) of
        true ->
            bound_keys_of_clauses(Rest, KeyPos, [Key | Keys]);
        false ->
            scan
    end;
bound_keys_of_clauses([_Clause | _Rest], _KeyPos, _Keys) ->
    scan.

is_ground('_') ->
    false;
is_ground(Atom) when is_atom(Atom) ->
    not is_match_variable(Atom);
is_ground(Tuple) when is_tuple(Tuple) ->
    is_ground(tuple_to_list(Tuple));
is_ground([Head | Tail]) ->
    is_ground(Head) andalso is_ground(Tail);
is_ground(Map) when is_map(Map) ->
    is_ground(maps:to_list(Map));
is_ground(_Other) ->
    true.

is_match_variable(Atom) ->
    case atom_to_list(Atom) of
        [$$ | Digits = [_Digit | _Rest]] ->
            has_only_digits(Digits);
        _ ->
            false
    end.

has_only_digits([]) ->
    true;
has_only_digits([Char | Rest]) ->
    Char >= $0 andalso Char =< $9 andalso has_only_digits(Rest).

%% The match spec runs in this process, on the objects of the keys.
select_rows_of_keys(Table, Spec, Limit, Start, Keys) ->
    Compiled = ets:match_spec_compile(row_match_spec(Spec)),
    WantedKeys = keys_after(lists:usort(Keys), Start),
    Rows = in_transaction(Table, fun(Tx) -> read_rows(Tx, Table, WantedKeys, []) end),
    limit_results(ets:match_spec_run(Rows, Compiled), Limit).

keys_after(Keys, none) ->
    Keys;
keys_after(Keys, {after_key, LastKey}) ->
    [Key || Key <- Keys, Key > LastKey].

read_rows(_Tx, _Table, [], Rows) ->
    lists:reverse(Rows);
read_rows(Tx, Table, [Key | Rest], Rows) ->
    RowKey = row_key(Table, Key),
    case read_row(Tx, RowKey) of
        [] ->
            read_rows(Tx, Table, Rest, Rows);
        [Object] ->
            read_rows(Tx, Table, Rest, [{RowKey, Object} | Rows])
    end.

limit_results(Results, infinity) ->
    Results;
limit_results(Results, Limit) ->
    lists:sublist(Results, Limit).

select_rows_by_scan(Table, Spec, Limit, none) ->
    {Begin, End} = row_key_range(Table),
    RowSpec = row_match_spec(Spec),
    Options = select_options(Limit),
    in_transaction(Table, fun(Tx) -> redwall:select(Tx, Begin, End, RowSpec, Options) end);
select_rows_by_scan(Table, Spec, Limit, {after_key, LastKey}) ->
    {_Begin, End} = row_key_range(Table),
    Begin = row_key(Table, LastKey),
    RowSpec = rows_after_key(LastKey, row_match_spec(Spec)),
    Options = select_options(Limit),
    in_transaction(Table, fun(Tx) -> redwall:select(Tx, Begin, End, RowSpec, Options) end).

select_options(infinity) ->
    [];
select_options(Limit) ->
    [{limit, Limit}].

rows_after_key(Key, RowSpec) ->
    [{Head, [{'>', ?ROW_KEY, {const, Key}} | Guards], Body} || {Head, Guards, Body} <- RowSpec].

%% The match spec of the caller is for objects. A row of redwall is
%% `{[etx, Name, Key], Object}'. The result of the match spec for rows is
%% `{Key, Result}'.
row_match_spec(Spec) when is_list(Spec) ->
    ok = check_clauses(Spec),
    [row_clause(Clause) || Clause <- Spec];
row_match_spec(_NoList) ->
    error(badarg).

check_clauses([]) ->
    ok;
check_clauses([{_Head, _Guards, [_Expression | _Expressions]} | Rest]) ->
    check_clauses(Rest);
check_clauses([_NoClause | _Rest]) ->
    error(badarg).

row_clause({Head, Guards, Body}) when is_list(Guards) ->
    RowGuards = [object_of_row(Guard) || Guard <- Guards],
    Expressions = [object_of_row(Expression) || Expression <- lists:droplast(Body)],
    Result = {{?ROW_KEY, object_of_row(lists:last(Body))}},
    {{'_', Head}, RowGuards, Expressions ++ [Result]};
row_clause(_Clause) ->
    error(badarg).

%% Replaces `` '$_' '' with the second element of the row, which is the
%% object. A constant is not changed.
object_of_row('$_') ->
    {element, 2, '$_'};
object_of_row({const, Term}) ->
    {const, Term};
object_of_row(Tuple) when is_tuple(Tuple) ->
    list_to_tuple([object_of_row(Element) || Element <- tuple_to_list(Tuple)]);
object_of_row([Head | Tail]) ->
    [object_of_row(Head) | object_of_row(Tail)];
object_of_row(Map) when is_map(Map) ->
    maps:map(fun(_Key, Value) -> object_of_row(Value) end, Map);
object_of_row(Other) ->
    Other.

%% Runs `Fun' in the transaction of the handle, or in a new transaction.
in_transaction(#etx{tx = none, cluster = Cluster}, Fun) ->
    redwall:transactional(etx_cluster:db(Cluster), Fun);
in_transaction(#etx{tx = Tx}, Fun) ->
    Fun(Tx);
in_transaction(_NoTable, _Fun) ->
    error(badarg).

table_key(Name) ->
    [etx_table, Name].

row_key(#etx{name = Name}, Key) ->
    [etx, Name, Key].

row_key_range(#etx{name = Name}) ->
    redwall_key:range([etx, Name]).

object_key(#etx{keypos = KeyPos}, Object) when is_tuple(Object), tuple_size(Object) >= KeyPos ->
    element(KeyPos, Object);
object_key(_Table, _Object) ->
    error(badarg).

rows_of_objects(Table, Objects) ->
    [{row_key(Table, object_key(Table, Object)), Object} || Object <- Objects].

set_rows(Tx, Rows) ->
    lists:foreach(fun({RowKey, Object}) -> ok = redwall:set(Tx, RowKey, Object) end, Rows),
    true.

read_row(Tx, RowKey) ->
    case redwall:wait(redwall:get(Tx, RowKey)) of
        not_found ->
            [];
        Object ->
            [Object]
    end.

clear_objects(Tx, Table) ->
    {Begin, End} = row_key_range(Table),
    ok = redwall:clear_range(Tx, Begin, End),
    true.
