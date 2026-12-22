%% @doc The coordinated state.
%%
%% In FoundationDB, the Coordinators store the coordinated state: the
%% configuration of the transaction system. A Sequencer reads and locks the
%% coordinated state at the start of a recovery, and writes the new log
%% system to the coordinated state at the end. See section 2.4.4 of Zhou et
%% al., "FoundationDB: A Distributed Unbundled Transactional Key Value
%% Store", SIGMOD 2021, and `design/recovery-internals.md' in the
%% FoundationDB repository.
%%
%% In redwall, a peace cluster stores the coordinated state. This module is
%% the `peace_machine' of that cluster, and the client for that machine.
%% FoundationDB uses Active Disk Paxos on the Coordinators. redwall uses
%% the replicated log of peace. This is the only use of consensus in
%% redwall: no commit of a transaction goes through peace.
%%
%% == State ==
%%
%% <ul>
%% <li>`count' is the recovery count. A Sequencer that locks the
%%   coordinated state raises the count by 1. The new count is the epoch of
%%   that Sequencer.</li>
%% <li>`owner' identifies the Sequencer that raised the count last.</li>
%% <li>`current' is the log system of the epoch that accepts commits, or
%%   `undefined' before the first epoch.</li>
%% <li>`old' holds the log systems of the epochs that have ended, newest
%%   first. Each has `end_version', the Recovery Version that ended the
%%   epoch. StorageServers read the records up to that version from these
%%   LogServers.</li>
%% <li>`controller' is `{Term, Pid}': the number of elections of a
%%   ClusterController, and the process that won the last election. See
%%   {@link redwall_cluster_controller}.</li>
%% <li>`coordinators' is `{Change, Servers}': the number of changes of the
%%   list of the coordinators, and the list. The list is `[]' and the
%%   number is 0 until `redwall_coordinator:form/1' writes the list. See
%%   "Servers" below.</li>
%% </ul>
%%
%% == Values ==
%%
%% <ul>
%% <li>`{lock, Count, Owner}' raises the recovery count from `Count' to
%%   `Count + 1'. The reply is `{ok, Epoch, State}'. If the count is not
%%   `Count', the reply is `{error, {count, Actual}}' and the state does not
%%   change.</li>
%% <li>`{write, Epoch, Owner, LogSystem, EndVersion}' makes `LogSystem' the
%%   current log system of `Epoch', and moves the previous current log
%%   system to `old' with `EndVersion'. The reply is `ok'. If the count is
%%   not `Epoch', or `Owner' is not the owner, the reply is
%%   `{error, {count, Actual}}' and the state does not change.</li>
%% <li>`{elect, Term, Pid}' makes `Pid' the ClusterController and raises
%%   the term from `Term' to `Term + 1'. The reply is `{ok, Term + 1}'. If
%%   the term is not `Term', the reply is `{error, {term, Actual, Current}}'
%%   and the state does not change. This value does not change the
%%   recovery count. FoundationDB does not store the ClusterController in
%%   the coordinated state. This part is not in the paper.</li>
%% <li>`{coordinators, Change, Servers}' makes `Servers' the list of the
%%   coordinators and raises the number of changes from `Change' to
%%   `Change + 1'. The reply is `{ok, Change + 1}'. If the number is not
%%   `Change', the reply is `{error, {change, Actual, Current}}' and the
%%   state does not change. `redwall_coordinator' proposes this value.</li>
%% </ul>
%%
%% The values `lock' and `write' are compare-and-set operations on the recovery count. Two
%% Sequencers that recover at the same time cannot both write: the second
%% lock raises the count, and the write of the first Sequencer then fails.
%% `formal/Recovery.tla' models these two operations as `LockCState' and
%% `WriteCState'. The config `RecoveryNoCas' shows that a write without the
%% comparison lets two epochs acknowledge the same version.
%%
%% Each value can be proposed again after a timeout. A value that is
%% applied a second time for the same owner gives the same reply. The
%% second application does not change the state, with one exception: the
%% value `reset' raises `generation' again and changes nothing else.
%%
%% == Servers ==
%%
%% Each function of the client takes the servers of the coordinated state
%% (`servers()') in one of four forms:
%%
%% <ul>
%% <li>A server of peace, or a list of servers of peace.</li>
%% <li>`{persistent_term, Key}': the key of a `persistent_term' on the
%%   node of the caller. The term is `{Change, Servers}'. The function
%%   reads the list of servers from the term at each call.</li>
%% <li>`{local, Server}': a `redwall_cstate_local' process, for the
%%   simulation and the unit tests.</li>
%% <li>`{backend, Module, Arg}': a module with the behaviour
%%   `redwall_cstate_backend', which keeps the coordinated state in
%%   another system. `{local, Server}' is equal to
%%   `{backend, redwall_cstate_local, Server}'.</li>
%% </ul>
%%
%% With `{persistent_term, Key}', a read of the coordinated state compares
%% the value `coordinators' of the state with the term. If the state has a
%% higher number of changes, the read writes the list of the state to the
%% term. Every process of the node then uses the new list at its next
%% call. A worker reads the coordinated state every `poll_ms', so every
%% node with a worker learns a change of the coordinators within that
%% time. See "Change of the coordinators" in `redwall_coordinator'.
%%
%% A write of a `persistent_term' starts a global garbage collection. A
%% read writes the term only when the number of changes is higher, so the
%% term is written once for each change. Two processes that learn two
%% changes at the same time can write the lower one last. The next read
%% of the coordinated state then writes the higher one.
%%
%% The application keeps the servers of each cluster under the key of
%% `redwall_cluster:servers/1'. See "Start" in `docs/cluster.md'.
-module(redwall_cstate).

-behaviour(peace_machine).

-include("redwall_eta.hrl").

-export([machine/0]).
-export([read/1, read/2, lock/3, lock/4, write/5, write/6, elect/3, elect/4]).
-export([storage/4, forget_storage/3, reset/4, coordinators/4]).
-export([put_servers/2, server_list/1, learn/2]).
-export([init/1, apply/3]).
-export([initial/0, transition/2]).

-export_type([state/0, value/0, reply/0, log_system/0, old_log_system/0, epoch/0, version/0, owner/0]).

%% A value that a client proposes, and the reply of its application. See
%% "Values". A backend (`redwall_cstate_backend') does not interpret
%% them.
-type value() :: tuple().
-type reply() :: term().

-type epoch() :: pos_integer().
-type version() :: non_neg_integer().
%% A term that identifies one Sequencer, for example a reference.
-type owner() :: term().

%% The LogServers of one epoch. `logs' holds one entry `{Id, Pid}' for
%% each LogServer: the identifier (`redwall_log:id()') and the process
%% that the recovery started. A process that reads the coordinated state
%% has the process of each LogServer. `logs' and `replication' are not
%% interpreted by this module.
-type log_system() :: #{
    epoch := epoch(),
    logs := [term()],
    replication := pos_integer(),
    %% Where the LogServers of the epoch keep their records
    %% (`redwall_log:durability/0'). A log system without the key has
    %% LogServers that keep their records in memory.
    durability => memory | disk
}.

-type old_log_system() :: #{
    epoch := epoch(),
    logs := [term()],
    replication := pos_integer(),
    end_version := version()
}.

-type state() :: #{
    count := non_neg_integer(),
    owner := owner() | undefined,
    current := log_system() | undefined,
    old := [old_log_system()],
    %% The term and the process of the ClusterController. The term is the
    %% number of elections.
    controller := {non_neg_integer(), pid() | undefined},
    %% The StorageServer of each node of the cluster with one. The
    %% ClusterController records a StorageServer that a worker reports.
    %% A StorageServer that has stopped stays, until a StorageServer of
    %% its node takes its place or `forget_storage/3' removes the node.
    storages := #{node() => pid()},
    %% The number of resets of the database. A reset removes every log
    %% system, after the loss of the LogServers of an epoch. A
    %% StorageServer removes its data when this number changes.
    generation := non_neg_integer(),
    %% The number of changes of the list of the coordinators, and the
    %% list. See "Servers".
    coordinators := coordinators()
}.

-type coordinators() :: {Change :: non_neg_integer(), [peace:server_id()]}.

%% The servers of the coordinated state. See "Servers".
-type servers() ::
    peace:server_id()
    | [peace:server_id()]
    | {persistent_term, term()}
    | {local, gen_server:server_ref()}
    | {backend, module(), term()}.

-export_type([servers/0, coordinators/0]).



-define(TIMEOUT_MS, 5000).

%% @doc The machine argument for `peace:start_cluster/3'.
-spec machine() -> peace_machine:machine().
machine() ->
    {module, ?MODULE, []}.

%% @equiv read(Servers, 5000)
-spec read(servers()) -> {ok, state()} | {error, term()}.
read(Servers) ->
    read(Servers, ?TIMEOUT_MS).

%% @doc Reads the coordinated state. The read is linearizable.
-spec read(servers(), timeout()) -> {ok, state()} | {error, term()}.
read({local, Server}, Timeout) ->
    redwall_cstate_local:read(Server, Timeout);
read({backend, Module, Arg}, Timeout) ->
    Module:read(Arg, Timeout);
read(Servers = {persistent_term, _Key}, Timeout) ->
    case read(server_list(Servers), Timeout) of
        {ok, State = #{coordinators := Coordinators}} ->
            ok = learn(Servers, Coordinators),
            {ok, State};
        Other ->
            Other
    end;
read(Servers, Timeout) ->
    case peace:consistent_query(Servers, fun(State) -> State end, Timeout) of
        {ok, State, _Leader} ->
            {ok, State};
        {timeout, Server} ->
            {error, {timeout, Server}};
        {error, Reason} ->
            {error, Reason}
    end.

%% @equiv lock(Servers, Count, Owner, 5000)
-spec lock(servers(), non_neg_integer(), owner()) ->
    {ok, epoch(), state()} | {error, {count, non_neg_integer()}} | {error, term()}.
lock(Servers, Count, Owner) ->
    lock(Servers, Count, Owner, ?TIMEOUT_MS).

%% @doc Raises the recovery count from `Count' to `Count + 1'. `Count' is
%% the count that the caller read. The result `{ok, Epoch, State}' gives the
%% epoch of the caller and the coordinated state that the caller recovers.
-spec lock(servers(), non_neg_integer(), owner(), timeout()) ->
    {ok, epoch(), state()} | {error, {count, non_neg_integer()}} | {error, term()}.
lock(Servers, Count, Owner, Timeout) ->
    propose(Servers, {lock, Count, Owner}, Timeout).

%% @equiv write(Servers, Epoch, Owner, LogSystem, EndVersion, 5000)
-spec write(servers(), epoch(), owner(), log_system(), version() | undefined) ->
    ok | {error, {count, non_neg_integer()}} | {error, term()}.
write(Servers, Epoch, Owner, LogSystem, EndVersion) ->
    write(Servers, Epoch, Owner, LogSystem, EndVersion, ?TIMEOUT_MS).

%% @doc Writes the log system of `Epoch' as the current log system.
%% `EndVersion' is the Recovery Version that ends the previous epoch. It is
%% `undefined' if there is no previous epoch.
-spec write(servers(), epoch(), owner(), log_system(), version() | undefined, timeout()) ->
    ok | {error, {count, non_neg_integer()}} | {error, term()}.
write(Servers, Epoch, Owner, LogSystem, EndVersion, Timeout) ->
    propose(Servers, {write, Epoch, Owner, LogSystem, EndVersion}, Timeout).

%% @equiv elect(Servers, Term, Pid, 5000)
-spec elect(servers(), non_neg_integer(), pid()) ->
    {ok, pos_integer()}
    | {error, {term, non_neg_integer(), pid() | undefined}}
    | {error, term()}.
elect(Servers, Term, Pid) ->
    elect(Servers, Term, Pid, ?TIMEOUT_MS).

%% @doc Makes the process `Pid' the ClusterController. `Term' is the term
%% that the caller read. The result `{ok, Term + 1}' gives the term of the
%% new ClusterController. The result `{error, {term, Actual, Current}}'
%% means that another election has changed the term.
-spec elect(servers(), non_neg_integer(), pid(), timeout()) ->
    {ok, pos_integer()}
    | {error, {term, non_neg_integer(), pid() | undefined}}
    | {error, term()}.
elect(Servers, Term, Pid, Timeout) ->
    propose(Servers, {elect, Term, Pid}, Timeout).

%% @doc Removes every log system from the coordinated state, and raises
%% the generation. The caller is the Sequencer with the lock of the epoch
%% `Epoch'. See "Reset" in {@link redwall_recovery}.
-spec reset(servers(), epoch(), owner(), timeout()) -> ok | {error, term()}.
reset(Servers, Epoch, Owner, Timeout) ->
    propose(Servers, {reset, Epoch, Owner}, Timeout).

%% @doc Records `Pid' as the StorageServer of the node `Node'. A second
%% call for the node replaces the first.
-spec storage(servers(), node(), pid(), timeout()) -> ok | {error, term()}.
storage(Servers, Node, Pid, Timeout) ->
    propose(Servers, {storage, Node, Pid}, Timeout).

%% @doc Removes the StorageServer of the node `Node' from the list of the
%% StorageServers of the cluster, for a node that does not start again.
-spec forget_storage(servers(), node(), timeout()) -> ok | {error, term()}.
forget_storage(Servers, Node, Timeout) ->
    propose(Servers, {forget_storage, Node}, Timeout).

%% @doc Makes `Coordinators' the list of the coordinators, and raises the
%% number of changes from `Change' to `Change + 1'. The function does not
%% change the members of the peace cluster: `redwall_coordinator:change/3'
%% does both. The result `{error, {change, Actual, Current}}' means that
%% the number is not `Change'. The result `{error, {backend, Module}}'
%% means that `Servers' is a backend: the list of the coordinators is a
%% list of servers of peace.
-spec coordinators(servers(), non_neg_integer(), [peace:server_id()], timeout()) ->
    {ok, pos_integer()}
    | {error, {change, non_neg_integer(), [peace:server_id()]}}
    | {error, term()}.
coordinators({backend, Module, _Arg}, _Change, _Coordinators, _Timeout) ->
    {error, {backend, Module}};
coordinators(Servers, Change, Coordinators, Timeout) ->
    propose(Servers, {coordinators, Change, Coordinators}, Timeout).

%% @doc Writes the list `Coordinators' to the `persistent_term' `Key',
%% with 0 changes. A later read of the coordinated state replaces it with
%% the list of the state. The function does not write a term that is
%% equal to the present one.
-spec put_servers(term(), [peace:server_id()]) -> ok.
put_servers(Key, Coordinators) when is_list(Coordinators) ->
    put_if_changed(Key, {0, Coordinators}).

%% @doc The list of the servers of peace that `Servers' names. A
%% `persistent_term' that does not exist raises `badarg'.
-spec server_list(servers()) ->
    [peace:server_id()] | {local, gen_server:server_ref()} | {backend, module(), term()}.
server_list({persistent_term, Key}) ->
    {_Change, Coordinators} = persistent_term:get(Key),
    Coordinators;
server_list(Local = {local, _Server}) ->
    Local;
server_list(Backend = {backend, _Module, _Arg}) ->
    Backend;
server_list(Servers) when is_list(Servers) ->
    Servers;
server_list(Server) ->
    [Server].

%% @doc Writes the list of the coordinators of the coordinated state to
%% the `persistent_term' of `Servers', if the coordinated state has a
%% higher number of changes than the term. For other servers the function
%% does nothing.
-spec learn(servers(), coordinators()) -> ok.
learn({persistent_term, Key}, Coordinators = {Change, [_ | _]}) ->
    case persistent_term:get(Key, {0, []}) of
        {Known, _} when Known < Change ->
            put_if_changed(Key, Coordinators);
        _ ->
            ok
    end;
learn(_Servers, _Coordinators) ->
    ok.

put_if_changed(Key, Term) ->
    case persistent_term:get(Key, undefined) of
        Term ->
            ok;
        _ ->
            persistent_term:put(Key, Term)
    end.

propose({local, Server}, Value, Timeout) ->
    redwall_cstate_local:propose(Server, Value, Timeout);
propose({backend, Module, Arg}, Value, Timeout) ->
    Module:propose(Arg, Value, Timeout);
propose(Servers = {persistent_term, _Key}, Value, Timeout) ->
    propose(server_list(Servers), Value, Timeout);
propose(Servers, Value, Timeout) ->
    case peace:propose(Servers, Value, Timeout) of
        {ok, Reply, _Leader} ->
            Reply;
        {timeout, Server} ->
            {error, {timeout, Server}};
        {error, Reason} ->
            {error, Reason}
    end.

%% @doc The first coordinated state, for a backend
%% (`redwall_cstate_backend').
-spec initial() -> state().
initial() ->
    init([]).

%% @doc Applies the value `Value' to the coordinated state `State', for a
%% backend. The result is the new state and the reply to the client that
%% proposed the value. A value that is not valid leaves the state
%% unchanged, with the reply `{error, badarg}'.
-spec transition(value(), state()) -> {state(), reply()}.
transition(Value, State) ->
    %% `apply/3' does not read the metadata of peace.
    ?MODULE:apply(#{index => 1}, Value, State).

%% @private
-spec init(term()) -> state().
init(_Args) ->
    #{
        count => 0,
        owner => undefined,
        current => undefined,
        old => [],
        controller => {0, undefined},
        storages => #{},
        generation => 0,
        coordinators => {0, []}
    }.

%% @private
%% A client proposes a value again after a timeout, so peace can apply a
%% value twice. For `lock' and `elect', the second clause of the value
%% answers the second application.
-spec apply(peace_machine:meta(), term(), state()) -> {state(), term()}.
apply(_Meta, {lock, Count, Owner}, State = #{count := Actual}) when Actual =:= Count ->
    Locked = State#{count := Count + 1, owner := Owner},
    {Locked, {ok, Count + 1, Locked}};
apply(_Meta, {lock, Count, Owner}, State = #{count := Actual, owner := Current})
        when Actual =:= Count + 1, Current =:= Owner ->
    {State, {ok, Actual, State}};
apply(_Meta, {lock, _Count, _Owner}, State = #{count := Actual}) ->
    {State, {error, {count, Actual}}};
apply(
    _Meta,
    {write, Epoch, Owner, LogSystem, EndVersion},
    State = #{count := Actual, owner := Current}
) when Actual =:= Epoch, Current =:= Owner ->
    write_log_system(Epoch, LogSystem, EndVersion, State);
apply(_Meta, {write, _Epoch, _Owner, _LogSystem, _EndVersion}, State = #{count := Actual}) ->
    {State, {error, {count, Actual}}};
apply(_Meta, {elect, Term, Pid}, State = #{controller := {Actual, _Previous}})
        when Actual =:= Term, is_pid(Pid) ->
    {State#{controller := {Term + 1, Pid}}, {ok, Term + 1}};
apply(_Meta, {elect, Term, Pid}, State = #{controller := {Actual, Current}})
        when Actual =:= Term + 1, Current =:= Pid ->
    {State, {ok, Actual}};
apply(_Meta, {elect, _Term, _Pid}, State = #{controller := {Actual, Current}}) ->
    {State, {error, {term, Actual, Current}}};
apply(
    _Meta,
    {reset, Epoch, Owner},
    State = #{count := Actual, owner := Current, generation := Generation}
) when Actual =:= Epoch, Current =:= Owner ->
    {State#{current := undefined, old := [], generation := Generation + 1}, ok};
apply(_Meta, {reset, _Epoch, _Owner}, State = #{count := Actual}) ->
    {State, {error, {count, Actual}}};
apply(_Meta, {storage, Node, Pid}, State = #{storages := Storages})
        when is_atom(Node), is_pid(Pid) ->
    {State#{storages := Storages#{Node => Pid}}, ok};
apply(_Meta, {forget_storage, Node}, State = #{storages := Storages}) ->
    {State#{storages := maps:remove(Node, Storages)}, ok};
apply(_Meta, {coordinators, Change, Servers}, State = #{coordinators := {Actual, _Current}})
        when Actual =:= Change, is_list(Servers), Servers =/= [] ->
    {State#{coordinators := {Change + 1, Servers}}, {ok, Change + 1}};
apply(_Meta, {coordinators, Change, Servers}, State = #{coordinators := {Actual, Current}})
        when Actual =:= Change + 1, Current =:= Servers ->
    {State, {ok, Actual}};
apply(_Meta, {coordinators, _Change, Servers}, State = #{coordinators := {Actual, Current}})
        when is_list(Servers), Servers =/= [] ->
    {State, {error, {change, Actual, Current}}};
apply(_Meta, _Other, State) ->
    {State, {error, badarg}}.

%% Makes `LogSystem' the current log system. The Sequencer of the epoch
%% `Epoch' has the lock. The reply is `{error, badarg}' if `LogSystem' is
%% not a log system of `Epoch', or `EndVersion' does not fit the previous
%% log system.
write_log_system(Epoch, LogSystem = #{epoch := LogEpoch}, EndVersion, State)
        when LogEpoch =:= Epoch ->
    replace_current(LogSystem, EndVersion, State);
write_log_system(_Epoch, _LogSystem, _EndVersion, State) ->
    {State, {error, badarg}}.

%% The first clause answers the second application of a write.
replace_current(LogSystem, _EndVersion, State = #{current := Current})
        when Current =:= LogSystem ->
    {State, ok};
replace_current(LogSystem, undefined, State = #{current := undefined}) ->
    {State#{current := LogSystem}, ok};
replace_current(
    LogSystem = #{epoch := Epoch},
    EndVersion,
    State = #{current := Previous = #{epoch := Ended}, old := Old}
) when Ended < Epoch, is_integer(EndVersion), EndVersion >= 0 ->
    {State#{current := LogSystem, old := [Previous#{end_version => EndVersion} | Old]}, ok};
replace_current(_LogSystem, _EndVersion, State) ->
    {State, {error, badarg}}.
