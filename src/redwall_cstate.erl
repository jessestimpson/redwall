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
%% In redwall, a backend stores the coordinated state
%% (`redwall_cstate_backend'). This module has the rules of the
%% coordinated state (`initial/0' and `transition/2'), which every backend
%% applies, and the client (`read/2', `lock/4', `write/7',
%% `raise_version_limit/4' and `elect/4').
%% FoundationDB uses Active Disk Paxos on the Coordinators. The
%% applications in the directory `coordinators/' use the replicated log of
%% a consensus library, for example `redwall_peace'. This is the only use
%% of consensus in redwall: no commit of a transaction goes through the
%% backend. The process of an epoch raises the version limit through the
%% backend, so commits continue for a limited time without the backend.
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
%%   epoch. A StorageServer that was in an ended epoch compares its version
%%   with the end version.</li>
%% <li>`version_limit' is above every version that the process of an epoch has
%%   assigned. See "Version limit" in {@link redwall_sequencer}.</li>
%% <li>`reset_version' is the version limit at the last reset of the database, or
%%   0 without a reset.</li>
%% <li>`controller' is `{Term, Pid}': the number of elections of a
%%   ClusterController, and the process that won the last election. See
%%   {@link redwall_cluster_controller}.</li>
%% <li>`coordinators' is `{Change, Servers}': the number of changes of the
%%   list of the coordinators, and the list. A backend can use this value
%%   to give a new list to every node. The list is `[]' and the number is
%%   0 with a backend that does not write the list. `redwall_peace' writes
%%   the list.</li>
%% </ul>
%%
%% == Values ==
%%
%% <ul>
%% <li>`{lock, Count, Owner}' raises the recovery count from `Count' to
%%   `Count + 1'. The reply is `{ok, Epoch, State}'. If the count is not
%%   `Count', the reply is `{error, {count, Actual}}' and the state does not
%%   change.</li>
%% <li>`{write, Epoch, Owner, LogSystem, EndVersion, Limit}' makes `LogSystem' the
%%   current log system of `Epoch', and moves the previous current log
%%   system to `old' with `EndVersion'. It raises the version limit to `Limit' if
%%   the version limit is lower. The reply is `ok'. If the count is
%%   not `Epoch', or `Owner' is not the owner, the reply is
%%   `{error, {count, Actual}}' and the state does not change.</li>
%% <li>`{version_limit, Epoch, Limit}' raises the version limit to `Limit' if the
%%   version limit is lower. The reply is `ok'. If `Epoch' is not the epoch of the
%%   current log system, the reply is `{error, {epoch, Current}}' and the state
%%   does not change. FoundationDB has no such value.</li>
%% <li>`{reset, Epoch, Owner}' removes every log system, raises `generation' by 1
%%   and sets `reset_version' to the version limit. The reply is `{ok, Generation,
%%   ResetVersion}'. The conditions are the conditions of `write'.</li>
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
%%   state does not change. `redwall_peace' proposes this value.</li>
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
%% second application does not change the state.
%%
%% == Servers ==
%%
%% Each function of the client takes the servers of the coordinated state
%% (`servers()') in one of two forms:
%%
%% <ul>
%% <li>`{backend, Module, Arg}': a module with the behaviour
%%   `redwall_cstate_backend', which keeps the coordinated state in
%%   another system, and the argument of its callbacks. For example,
%%   `redwall_peace:coordinators/1' returns this form.</li>
%% <li>`{local, Server}': a `redwall_cstate_local' process, for the
%%   simulation and the unit tests. `{local, Server}' is equal to
%%   `{backend, redwall_cstate_local, Server}'.</li>
%% </ul>
-module(redwall_cstate).

-include("redwall_eta.hrl").

-export([read/1, read/2, lock/3, lock/4, write/5, write/7, raise_version_limit/4, elect/3, elect/4]).
-export([storage/4, forget_storage/3, reset/4]).
-export([coordinator_list/1]).
-export([initial/0, transition/2, reset_version/1]).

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

%% The members of one epoch: the processes of the StorageServers that receive
%% each record from the Proxy. This module does not interpret `members'. A log
%% system of an earlier version of redwall has the key `logs' and no key
%% `members'. See "Epochs of an earlier version" in {@link redwall_recovery}.
-type log_system() :: #{
    epoch := epoch(),
    members := [pid()]
}.

-type old_log_system() :: #{
    epoch := epoch(),
    members := [pid()],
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
    %% system, after the loss of the members of an epoch. A
    %% StorageServer removes its data when this number changes.
    generation := non_neg_integer(),
    %% See "State". A coordinated state that an earlier version of redwall
    %% stored does not have the two keys.
    version_limit => version(),
    reset_version => version(),
    %% The number of changes of the list of the coordinators, and the
    %% list. See "Servers".
    coordinators := coordinators()
}.

-type coordinators() :: {Change :: non_neg_integer(), [coordinator()]}.

%% A coordinator: a process of the backend, with its registered name and
%% its node.
-type coordinator() :: {atom(), node()}.

%% The servers of the coordinated state. See "Servers".
-type servers() ::
    {local, gen_server:server_ref()}
    | {backend, module(), term()}.

-export_type([servers/0, coordinators/0, coordinator/0]).

-define(TIMEOUT_MS, 5000).

%% @equiv read(Servers, 5000)
-spec read(servers()) -> {ok, state()} | {error, term()}.
read(Servers) ->
    read(Servers, ?TIMEOUT_MS).

%% @doc Reads the coordinated state. The read is linearizable.
-spec read(servers(), timeout()) -> {ok, state()} | {error, term()}.
read({local, Server}, Timeout) ->
    redwall_cstate_local:read(Server, Timeout);
read({backend, Module, Arg}, Timeout) ->
    Module:read(Arg, Timeout).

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

%% @equiv write(Servers, Epoch, Owner, LogSystem, EndVersion, 0, 5000)
-spec write(servers(), epoch(), owner(), log_system(), version() | undefined) ->
    ok | {error, {count, non_neg_integer()}} | {error, term()}.
write(Servers, Epoch, Owner, LogSystem, EndVersion) ->
    write(Servers, Epoch, Owner, LogSystem, EndVersion, 0, ?TIMEOUT_MS).

%% @doc Writes the log system of `Epoch' as the current log system.
%% `EndVersion' is the Recovery Version that ends the previous epoch. It is
%% `undefined' if there is no previous epoch. The process of the epoch assigns
%% only versions below `Limit'.
-spec write(servers(), epoch(), owner(), log_system(), version() | undefined, version(), timeout()) ->
    ok | {error, {count, non_neg_integer()}} | {error, term()}.
write(Servers, Epoch, Owner, LogSystem, EndVersion, Limit, Timeout) ->
    propose(Servers, {write, Epoch, Owner, LogSystem, EndVersion, Limit}, Timeout).

%% @doc Raises the version limit to `Limit'. The caller is the process of the
%% current epoch `Epoch'. It assigns a version at or above the earlier limit only
%% after the result `ok'.
-spec raise_version_limit(servers(), epoch(), version(), timeout()) ->
    ok | {error, {epoch, epoch() | undefined}} | {error, term()}.
raise_version_limit(Servers, Epoch, Limit, Timeout) ->
    propose(Servers, {version_limit, Epoch, Limit}, Timeout).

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
%% `Epoch'. The result has the new generation and the version limit at the reset.
%% See "Reset" in {@link redwall_recovery}.
-spec reset(servers(), epoch(), owner(), timeout()) ->
    {ok, non_neg_integer(), version()} | {error, term()}.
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

%% @doc The coordinators that `Servers' names. The result is `[]' for a
%% `redwall_cstate_local' process, and for a backend without the callback
%% `coordinator_list/1'.
-spec coordinator_list(servers()) -> [coordinator()].
coordinator_list({local, _Server}) ->
    [];
coordinator_list({backend, Module, Arg}) ->
    case redwall_cstate_backend:has_callback(Module, coordinator_list, 1) of
        true -> Module:coordinator_list(Arg);
        false -> []
    end.

propose({local, Server}, Value, Timeout) ->
    redwall_cstate_local:propose(Server, Value, Timeout);
propose({backend, Module, Arg}, Value, Timeout) ->
    Module:propose(Arg, Value, Timeout).

%% @doc The first coordinated state, for a backend
%% (`redwall_cstate_backend').
-spec initial() -> state().
initial() ->
    #{
        count => 0,
        owner => undefined,
        current => undefined,
        old => [],
        controller => {0, undefined},
        storages => #{},
        generation => 0,
        version_limit => 0,
        reset_version => 0,
        coordinators => {0, []}
    }.

%% @doc Applies the value `Value' to the coordinated state `State', for a
%% backend. The result is the new state and the reply to the client that
%% proposed the value. A value that is not valid leaves the state
%% unchanged, with the reply `{error, badarg}'.
%%
%% A client proposes a value again after a timeout, so a backend can apply
%% a value twice. For `lock' and `elect', the second clause of the value
%% answers the second application.
-spec transition(value(), state()) -> {state(), reply()}.
transition({lock, Count, Owner}, State = #{count := Actual}) when Actual =:= Count ->
    Locked = State#{count := Count + 1, owner := Owner},
    {Locked, {ok, Count + 1, Locked}};
transition({lock, Count, Owner}, State = #{count := Actual, owner := Current})
        when Actual =:= Count + 1, Current =:= Owner ->
    {State, {ok, Actual, State}};
transition({lock, _Count, _Owner}, State = #{count := Actual}) ->
    {State, {error, {count, Actual}}};
transition(
    {write, Epoch, Owner, LogSystem, EndVersion, Limit},
    State = #{count := Actual, owner := Current}
) when Actual =:= Epoch, Current =:= Owner, is_integer(Limit) ->
    case write_log_system(Epoch, LogSystem, EndVersion, State) of
        {Written, ok} -> {with_version_limit(Limit, Written), ok};
        Refused -> Refused
    end;
transition({write, _Epoch, _Owner, _LogSystem, _EndVersion, _Limit}, State = #{count := Actual}) ->
    {State, {error, {count, Actual}}};
transition({version_limit, Epoch, Limit}, State = #{current := #{epoch := Current}})
        when Current =:= Epoch, is_integer(Limit) ->
    {with_version_limit(Limit, State), ok};
transition({version_limit, _Epoch, _Limit}, State = #{current := undefined}) ->
    {State, {error, {epoch, undefined}}};
transition({version_limit, _Epoch, _Limit}, State = #{current := #{epoch := Current}}) ->
    {State, {error, {epoch, Current}}};
transition({elect, Term, Pid}, State = #{controller := {Actual, _Previous}})
        when Actual =:= Term, is_pid(Pid) ->
    {State#{controller := {Term + 1, Pid}}, {ok, Term + 1}};
transition({elect, Term, Pid}, State = #{controller := {Actual, Current}})
        when Actual =:= Term + 1, Current =:= Pid ->
    {State, {ok, Actual}};
transition({elect, _Term, _Pid}, State = #{controller := {Actual, Current}}) ->
    {State, {error, {term, Actual, Current}}};
%% The first clause answers the second application of a reset. A Sequencer
%% proposes a reset only if the coordinated state has a log system.
transition(
    {reset, Epoch, Owner},
    State = #{count := Actual, owner := Current, current := undefined, generation := Generation}
) when Actual =:= Epoch, Current =:= Owner ->
    {State, {ok, Generation, reset_version(State)}};
transition(
    {reset, Epoch, Owner},
    State = #{count := Actual, owner := Current, generation := Generation}
) when Actual =:= Epoch, Current =:= Owner ->
    ResetVersion = maps:get(version_limit, State, 0),
    Reset = State#{
        current := undefined,
        old := [],
        generation := Generation + 1,
        reset_version => ResetVersion
    },
    {Reset, {ok, Generation + 1, ResetVersion}};
transition({reset, _Epoch, _Owner}, State = #{count := Actual}) ->
    {State, {error, {count, Actual}}};
transition({storage, Node, Pid}, State = #{storages := Storages})
        when is_atom(Node), is_pid(Pid) ->
    {State#{storages := Storages#{Node => Pid}}, ok};
transition({forget_storage, Node}, State = #{storages := Storages}) ->
    {State#{storages := maps:remove(Node, Storages)}, ok};
transition({coordinators, Change, Servers}, State = #{coordinators := {Actual, _Current}})
        when Actual =:= Change, is_list(Servers), Servers =/= [] ->
    {State#{coordinators := {Change + 1, Servers}}, {ok, Change + 1}};
transition({coordinators, Change, Servers}, State = #{coordinators := {Actual, Current}})
        when Actual =:= Change + 1, Current =:= Servers ->
    {State, {ok, Actual}};
transition({coordinators, _Change, Servers}, State = #{coordinators := {Actual, Current}})
        when is_list(Servers), Servers =/= [] ->
    {State, {error, {change, Actual, Current}}};
transition(_Other, State) ->
    {State, {error, badarg}}.

with_version_limit(Limit, State) ->
    State#{version_limit => max(Limit, maps:get(version_limit, State, 0))}.

%% @doc The version limit at the last reset of the database, or 0.
-spec reset_version(state()) -> version().
reset_version(State) ->
    maps:get(reset_version, State, 0).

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
