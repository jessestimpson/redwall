%% @doc The coordinated state of redwall in a FoundationDB database.
%%
%% This module is a backend of the coordinated state
%% (`redwall_cstate_backend'). FoundationDB stores the election of the
%% ClusterController, the log system of each epoch and the version limit. No
%% commit of a transaction of redwall waits for FoundationDB. Commits continue for
%% a limited time while FoundationDB does not run: see "Version limit" in
%% `redwall_sequencer'.
%%
%% == Example ==
%%
%% On each node of the cluster:
%%
%% ```
%% {ok, _} = application:ensure_all_started(redwall_erlfdb),
%% {ok, _} = redwall:start_cluster(main, #{
%%     coordinators => redwall_erlfdb:coordinators(<<"main">>),
%%     coordinator => #{cluster_file => "/etc/foundationdb/fdb.cluster"},
%%     worker => #{candidate => #{min_workers => 2}},
%%     storage => #{}
%% }).
%% '''
%%
%% The key `coordinator' has the options of the node (`options()'). Without
%% the key, or without `cluster_file', the node uses the default cluster
%% file of the FoundationDB client. redwall does not send the options to
%% another node.
%%
%% == Data ==
%%
%% Each cluster has one key, which `key/1' returns: the tuple
%% `{<<"redwall_coordinated_state">>, Cluster}' in the tuple layer, where
%% `Cluster' is the argument of `coordinators/1'. Two clusters with one name
%% in one database are the same cluster. The value is the coordinated state
%% in the external term format.
%%
%% == Reads and proposals ==
%%
%% A read is one transaction. A proposal is one transaction that reads the
%% key, computes the new state with `redwall_cstate:transition/2', and sets
%% the key. The transactions of FoundationDB have strict serializability.
%%
%% `erlfdb:transactional/2' runs a transaction again after a conflict, and
%% after a commit with an unknown result. It has no time limit. This module
%% sets the option `timeout' of each transaction, and returns an error at
%% the time limit of the call. FoundationDB can still commit the
%% transaction after that.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>A value of FoundationDB has at most 100,000 bytes, so a proposal of a
%%   larger coordinated state returns an error. The size grows with the
%%   number of the StorageServers.</li>
%% <li>Only trusted clients write the key. The module decodes the state with
%%   `binary_to_term/1'.</li>
%% <li>Nodes with two versions of redwall apply the values with two
%%   versions of `redwall_cstate:transition/2'. A change of that function
%%   needs a stop of the cluster.</li>
%% <li>`redwall_status:status/1' reports 0 coordinators, and does not
%%   examine the fault tolerance of FoundationDB.</li>
%% </ul>
-module(redwall_erlfdb).

-behaviour(redwall_cstate_backend).

-export([coordinators/1, key/1]).
%% The callbacks of `redwall_cstate_backend'.
-export([read/2, propose/3]).
-export([start_cluster/3, stop_cluster/2, cluster_arg/2]).

-export_type([options/0, arg/0]).

%% The error `transaction_timed_out' of FoundationDB.
-define(TRANSACTION_TIMED_OUT, 1031).

-type options() :: #{cluster_file => file:filename_all()}.

%% The argument of the backend: the name of the cluster in the database, or,
%% for the processes of a cluster, the key of the `persistent_term' with the
%% database of the node, and the name of the cluster in the database.
-type arg() :: binary() | {TermKey :: term(), binary()}.

%% @doc The value of the key `coordinators' of `redwall:start_cluster/2'.
%% `Cluster' is the name of the cluster in the database, and is equal on
%% every node.
-spec coordinators(binary()) -> redwall_cstate:servers().
coordinators(Cluster) when is_binary(Cluster) ->
    {backend, ?MODULE, Cluster}.

%% @doc The key of the cluster `Cluster' in FoundationDB.
-spec key(binary()) -> binary().
key(Cluster) when is_binary(Cluster) ->
    erlfdb_tuple:pack({<<"redwall_coordinated_state">>, Cluster}).

%% @private
%% Opens the database, and writes it to a `persistent_term' of the node. A
%% database belongs to its node, so the term is not sent to another node.
%% The function does not wait for FoundationDB.
-spec start_cluster(redwall_cluster:name(), redwall_cluster:config(), arg()) -> [supervisor:child_spec()].
start_cluster(Name, Config, Cluster) when is_binary(Cluster) ->
    Options = maps:get(coordinator, Config, #{}),
    case maps:keys(maps:remove(cluster_file, Options)) of
        [] -> ok;
        Unknown -> error({unknown_options, Unknown})
    end,
    ClusterFile = unicode:characters_to_binary(maps:get(cluster_file, Options, <<>>)),
    ok = persistent_term:put(term_key(Name), erlfdb:open(ClusterFile)),
    [].

%% @private
-spec stop_cluster(redwall_cluster:name(), arg()) -> ok.
stop_cluster(Name, _Cluster) ->
    _ = persistent_term:erase(term_key(Name)),
    ok.

%% @private
-spec cluster_arg(redwall_cluster:name(), arg()) -> arg().
cluster_arg(Name, Cluster) when is_binary(Cluster) ->
    {term_key(Name), Cluster}.

term_key(Name) ->
    {?MODULE, Name}.

%% @doc Reads the coordinated state in one transaction.
-spec read(arg(), timeout()) -> {ok, redwall_cstate:state()} | {error, term()}.
read(Arg, Timeout) ->
    transaction(Arg, fun(Tx, Key) -> get_state(Tx, Key) end, Timeout).

%% @doc Applies `Value' to the coordinated state in one transaction. The
%% function can apply a value and return an error, and can apply a value
%% more than once. See `redwall_cstate_backend'.
-spec propose(arg(), redwall_cstate:value(), timeout()) -> redwall_cstate:reply() | {error, term()}.
propose(Arg, Value, Timeout) ->
    Apply = fun(Tx, Key) ->
        State = get_state(Tx, Key),
        case redwall_cstate:transition(Value, State) of
            {State, Reply} ->
                Reply;
            {NewState, Reply} ->
                ok = erlfdb:set(Tx, Key, term_to_binary(NewState)),
                Reply
        end
    end,
    case transaction(Arg, Apply, Timeout) of
        {ok, Reply} -> Reply;
        {error, Reason} -> {error, Reason}
    end.

get_state(Tx, Key) ->
    case erlfdb:wait(erlfdb:get(Tx, Key)) of
        not_found -> redwall_cstate:initial();
        State -> binary_to_term(State)
    end.

%% Runs `Fun' in a transaction, in a helper process. The messages of the
%% futures go to the helper process.
%%
%% The caller waits for at most `Timeout'. The option `timeout' of the
%% transaction ends the transaction and the helper process at about the
%% same time. The caller does not stop the helper process: the client of
%% FoundationDB keeps the memory of a request that has no answer after the
%% end of the process that waits for it.
transaction({TermKey, Cluster}, Fun, Timeout) ->
    case persistent_term:get(TermKey, undefined) of
        undefined ->
            {error, {no_database, TermKey}};
        Db ->
            Key = key(Cluster),
            Deadline = deadline(Timeout),
            {Pid, Monitor} = spawn_monitor(fun() -> exit({?MODULE, run(Db, Key, Fun, Deadline)}) end),
            receive
                {'DOWN', Monitor, process, Pid, {?MODULE, Result}} -> Result;
                {'DOWN', Monitor, process, Pid, Reason} -> {error, Reason}
            after Timeout ->
                demonitor(Monitor, [flush]),
                {error, timeout}
            end
    end.

%% `erlfdb:transactional/2' calls the function again for each attempt, so
%% each attempt has the time that is left.
run(Db, Key, Fun, Deadline) ->
    Attempt = fun(Tx) ->
        ok = limit(Tx, Deadline),
        Fun(Tx, Key)
    end,
    try
        {ok, erlfdb:transactional(Db, Attempt)}
    catch
        error:{erlfdb_error, ?TRANSACTION_TIMED_OUT} -> {error, timeout};
        error:{erlfdb_error, Code} -> {error, {erlfdb_error, Code, erlfdb:get_error_string(Code)}};
        Class:Reason -> {error, {Class, Reason}}
    end.

%% The value 0 of the option means no time limit.
limit(_Tx, infinity) ->
    ok;
limit(Tx, Deadline) ->
    erlfdb:set_option(Tx, timeout, max(1, Deadline - erlang:monotonic_time(millisecond))).

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.
