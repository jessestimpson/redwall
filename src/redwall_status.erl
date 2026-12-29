%% @doc The health of a cluster, and its fault tolerance in Erlang nodes.
%%
%% `status/1' reads the state of the processes of a cluster, and computes
%% how many nodes can stop. FoundationDB reports the same two numbers in
%% the `fault_tolerance' section of its status
%% (`max_zone_failures_without_losing_data' and
%% `max_zone_failures_without_losing_availability',
%% `fdbserver/Status.actor.cpp'). The unit of redwall is the Erlang node.
%%
%% == What the function reads ==
%%
%% <ol>
%% <li>Each coordinator: whether its process runs on its node.</li>
%% <li>The coordinated state: the LogServers of the current epoch and the
%%   ClusterController.</li>
%% <li>Each LogServer of the current epoch: whether its process runs.</li>
%% <li>The ClusterController: the nodes of the registered workers, and the
%%   epoch that it has given to the workers.</li>
%% <li>The process of that epoch: whether the lag of a StorageServer limits
%%   the commits.</li>
%% <li>Each StorageServer of the option `storages': its version, and
%%   whether it copies from another StorageServer.</li>
%% </ol>
%%
%% The function asks the processes one after another, so the result is not
%% the state of one moment. A call to a node that does not answer takes up
%% to `timeout' (default 1,000 ms).
%%
%% == Rules ==
%%
%% A StorageServer is current if it runs, does not copy, and has a version
%% within 5,000,000 versions of the highest version of a StorageServer,
%% which is 5 seconds.
%%
%% The cluster keeps its data after the stop of a set of nodes if both
%% conditions hold:
%%
%% <ul>
%% <li>A LogServer of the current epoch runs on another node. Every
%%   LogServer has every record, and keeps its records in memory.</li>
%% <li>A current StorageServer is on another node. A record of an earlier
%%   epoch can be on a StorageServer only.</li>
%% </ul>
%%
%% The cluster stays available after the stop of a set of nodes if it
%% keeps its data and these conditions hold:
%%
%% <ul>
%% <li>A majority of the coordinators runs on the other nodes. A
%%   coordinated state without coordinators, which is a backend without
%%   the callback `coordinator_list/1' (`redwall_cstate_backend') or a
%%   `redwall_cstate_local' process, does not have this condition. The
%%   `majority' of the result is then 0.</li>
%% <li>At least `min_workers' registered workers are on the other nodes,
%%   so that a ClusterController can recruit the next epoch.</li>
%% </ul>
%%
%% `max_node_failures_without_losing_data' is the highest number `F' such
%% that the cluster keeps its data after the stop of any `F' nodes.
%% `max_node_failures_without_losing_availability' is the same for the
%% second rule. `safe_to_stop' has the nodes with a process of the cluster
%% whose stop alone leaves the cluster available.
%%
%% The problem `{copies, Copies, Allowed}' means that the registered workers
%% allow LogServers on more nodes than the epoch has. The
%% ClusterController then recruits a new epoch after `widen_ms' (see
%% "Widening" in `redwall_cluster_controller').
%%
%% `healthy' is `true' if the cluster has an epoch that its
%% ClusterController has given to the workers, every coordinator, every
%% LogServer of the epoch and every StorageServer runs, every
%% StorageServer is current, the epoch has the copies that the registered
%% workers allow, and no StorageServer limits the commits. The
%% problem `{commit_rate_limited, Node}' has the node of the StorageServer
%% that gives the rate. See `docs/commit-rate.md'.
%%
%% == Use ==
%%
%% An operator who restarts the nodes of a cluster one after another stops
%% a node only if it is in `safe_to_stop', and waits until `healthy' is
%% `true' before the next node. A second stop before that can end two
%% LogServers of one epoch, and the cluster then cannot start an epoch.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>The StorageServers are the StorageServers of the coordinated
%%   state: each StorageServer that has registered with the worker of its
%%   node. A StorageServer of a node that does not start again stays in
%%   the result as a StorageServer that does not run, until
%%   `redwall_cstate:forget_storage/3' removes the node.</li>
%% <li>The function assumes that every node with a registered worker has a
%%   candidate for the ClusterController.</li>
%% <li>The function does not examine the fault tolerance of a backend
%%   without the callback `coordinator_list/1'. If the system of that
%%   backend runs on a node of the cluster,
%%   `safe_to_stop' can have that node although its stop ends the
%%   coordinated state. The same holds for the node of a
%%   `redwall_cstate_local' process.</li>
%% <li>The rules are for the stop of nodes. A partition is not a part of
%%   the result.</li>
%% <li>The numbers are for stops at the same time. After the stop of one
%%   node, the cluster starts a new epoch, and the numbers change.</li>
%% <li>With more than 12 nodes, the function examines sets of up to 3
%%   nodes.</li>
%% </ul>
-module(redwall_status).

-include("redwall_eta.hrl").

-export([status/1]).
-export([registered/1, running/1]).

-export_type([options/0, status/0]).

%% `coordinators' are the servers of the coordinated state
%% (`redwall_cstate:servers()'). The default is the servers of the cluster
%% `cluster' of the application, `redwall_cluster:servers(Cluster)'.
%% Without `cluster', the cluster is `redwall_cluster:default()'. When the
%% coordinated state has a list of the coordinators, the function
%% examines the coordinators of that list.
%%
%% `min_workers' is the number of workers that a ClusterController needs
%% to recruit. Without the option, the value is the `min_workers' of the
%% candidate in the configuration of the cluster on this node
%% (`redwall_cluster:config/1'). The value is 1 if that configuration has
%% no candidate or no `min_workers', and with the option `coordinators'.
-type options() :: #{
    cluster => redwall_cluster:name(),
    coordinators => redwall_cstate:servers(),
    storages => [gen_server:server_ref()],
    min_workers => pos_integer(),
    timeout => pos_integer()
}.

-type engine() :: redwall_storage_engine:engine().

-type status() :: #{
    healthy := boolean(),
    %% The storage engine of the StorageServers that answer: its name,
    %% `undefined' if none answers, or `{differ, Names}'. See
    %% `redwall_storage_engine'. `storage_durability' is `memory' if a
    %% StorageServer that stops loses its data, and `disk' otherwise.
    storage_engine := engine() | undefined | {differ, [engine()]},
    storage_durability := memory | disk | undefined,
    epoch := redwall_cstate:epoch() | undefined,
    %% The number of resets of the database after the loss of LogServers,
    %% or `undefined' if the coordinated state does not answer. See
    %% "Reset" in `redwall_recovery'.
    generation := non_neg_integer() | undefined,
    controller := node() | undefined,
    %% `majority' is 0 if the coordinated state has no coordinators.
    coordinators := #{
        total := non_neg_integer(), up := non_neg_integer(), majority := non_neg_integer()
    },
    logs := #{total := non_neg_integer(), up := non_neg_integer()},
    workers := #{registered := non_neg_integer(), min := pos_integer()},
    storages := #{
        total := non_neg_integer(), up := non_neg_integer(), current := non_neg_integer()
    },
    nodes := #{node() => map()},
    fault_tolerance := #{
        max_node_failures_without_losing_data := non_neg_integer(),
        max_node_failures_without_losing_availability := non_neg_integer(),
        safe_to_stop := [node()]
    },
    problems := [term()]
}.

%% The answer of a StorageServer, or `down' if the StorageServer does not
%% answer. `current' is in the map after `mark_current_storages/1'.
-type storage_info() :: map() | down.

%% What `status/1' read from the processes of the cluster. `cstate' is the
%% coordinated state, or `unavailable'. `coordinators' and `logs' have the
%% node of each process, and whether the process runs. `controller' is the
%% node of the ClusterController, `workers' are the nodes of the registered
%% workers, and `given_epoch' is the epoch that the ClusterController has
%% given to the workers.
-record(view, {
    cstate :: map() | unavailable,
    coordinators :: [{node(), boolean()}],
    majority :: non_neg_integer(),
    epoch :: redwall_cstate:epoch() | undefined,
    logs :: [{node(), boolean()}],
    controller :: node() | undefined,
    workers :: [node()],
    given_epoch :: redwall_cstate:epoch() | undefined,
    %% The number of workers with a LogServer of the epoch, and the number
    %% that the registered workers allow, from the ClusterController.
    copies :: {pos_integer() | undefined, non_neg_integer()},
    %% The node of the StorageServer that limits the commits.
    limited_by :: node() | undefined,
    min_workers :: pos_integer(),
    storages :: [{node(), storage_info()}]
}).

%% The versions of 5 seconds: the MVCC window.
-define(CURRENT_LAG, 5000000).
-define(TIMEOUT_MS, 1000).

%% @doc Returns the health of the cluster. See the module documentation.
-spec status(options()) -> status().
status(Options) ->
    View = read_cluster(Options),
    #view{coordinators = CoordinatorsUp, logs = Logs} = View,
    #view{workers = Workers, storages = Storages} = View,
    Nodes = nodes_of_view(View),
    Engines = storage_engines(Storages),
    Problems = problems(View) ++ [{storage_engines_differ, Engines} || length(Engines) > 1],
    #{
        healthy => Problems =:= [],
        storage_engine => storage_engine(Engines),
        storage_durability => storage_durability(Storages),
        epoch => View#view.epoch,
        generation => generation(View#view.cstate),
        controller => View#view.controller,
        coordinators => #{
            total => length(CoordinatorsUp),
            up => count_running(CoordinatorsUp, 0),
            majority => View#view.majority
        },
        logs => #{total => length(Logs), up => count_running(Logs, 0)},
        workers => #{registered => length(Workers), min => View#view.min_workers},
        storages => #{
            total => length(Storages),
            up => count_answering(Storages, 0),
            current => count_current(Storages, 0)
        },
        nodes => maps:from_list([{Node, node_view(Node, View)} || Node <- Nodes]),
        fault_tolerance => fault_tolerance(Nodes, View),
        problems => Problems
    }.

%% Asks the processes of the cluster, one after another. Without the option
%% `storages', the StorageServers are the StorageServers of the coordinated
%% state.
-spec read_cluster(options()) -> #view{}.
read_cluster(Options) ->
    Servers = servers(Options),
    Timeout = maps:get(timeout, Options, ?TIMEOUT_MS),
    CState = read_cstate(Servers, Timeout),
    Coordinators = coordinator_list(Servers, CState),
    CoordinatorsUp = [
        {Node, is_registered_on(Node, Name, Timeout)}
     || {Name, Node} <- Coordinators
    ],
    {Epoch, Logs} = read_log_system(CState, Timeout),
    {Controller, Workers, GivenEpoch, Proxies, Copies} = read_controller(CState),
    Asked = maps:get(storages, Options, recorded_storages(CState)),
    Storages = [{node_of(Storage), read_storage(Storage)} || Storage <- Asked],
    #view{
        cstate = CState,
        coordinators = CoordinatorsUp,
        majority = majority(Coordinators),
        epoch = Epoch,
        logs = Logs,
        controller = Controller,
        workers = Workers,
        given_epoch = GivenEpoch,
        copies = Copies,
        limited_by = limited_by(Proxies, Timeout),
        min_workers = min_workers(Options),
        storages = mark_current_storages(Storages)
    }.

%% Whether a process with the registered name runs on the node. The result
%% is `false' if the node does not answer.
is_registered_on(Node, Name, _Timeout) when Node =:= node() ->
    registered(Name);
is_registered_on(Node, Name, Timeout) ->
    try
        erpc:call(Node, ?MODULE, registered, [Name], Timeout) =:= true
    catch
        _:_ ->
            false
    end.

%% @private
%% A process with the registered name runs on this node.
registered(Name) ->
    is_pid(whereis(Name)).

%% The option `min_workers', or else the `min_workers' of the candidate in
%% the configuration of the cluster on this node, or else 1.
min_workers(#{min_workers := MinWorkers}) ->
    MinWorkers;
min_workers(#{coordinators := _Servers}) ->
    1;
min_workers(#{cluster := Cluster}) ->
    cluster_min_workers(Cluster);
min_workers(#{}) ->
    cluster_min_workers(redwall_cluster:default()).

cluster_min_workers(Cluster) ->
    case redwall_cluster:config(Cluster) of
        {ok, #{worker := #{candidate := #{min_workers := MinWorkers}}}} -> MinWorkers;
        _Config -> 1
    end.

servers(#{coordinators := Servers}) ->
    Servers;
servers(#{cluster := Cluster}) ->
    redwall_cluster:servers(Cluster);
servers(#{}) ->
    redwall_cluster:servers(redwall_cluster:default()).

%% The coordinators of the list of the coordinated state, or the
%% coordinators that the backend names if the coordinated state has no
%% list. A `redwall_cstate_local' process and a backend without the
%% callback `coordinator_list/1' have no coordinators.
coordinator_list(_Servers, #{coordinators := {Change, Coordinators}}) when Change > 0 ->
    Coordinators;
coordinator_list(Servers, _CState) ->
    redwall_cstate:coordinator_list(Servers).

%% The number of coordinators that must run. Without coordinators the
%% number is 0, so that the coordinators do not limit the availability.
majority([]) ->
    0;
majority(Coordinators) ->
    length(Coordinators) div 2 + 1.

read_cstate(Coordinators, Timeout) ->
    case redwall_cstate:read(Coordinators, Timeout) of
        {ok, CState} ->
            CState;
        {error, _Reason} ->
            unavailable
    end.

%% The current epoch and its LogServers.
read_log_system(#{current := #{epoch := Epoch, logs := LogSystem}}, Timeout) ->
    Logs = [{node(Pid), is_running(Pid, Timeout)} || {_Id, Pid} <- LogSystem],
    {Epoch, Logs};
read_log_system(_NoCurrentEpoch, _Timeout) ->
    {undefined, []}.

%% Whether the process runs. The result is `false' if the node of the
%% process does not answer.
is_running(Pid, Timeout) ->
    is_running_on(node(Pid), Pid, Timeout).

is_running_on(Node, Pid, _Timeout) when Node =:= node() ->
    running(Pid);
is_running_on(Node, Pid, Timeout) ->
    try
        erpc:call(Node, ?MODULE, running, [Pid], Timeout) =:= true
    catch
        _:_ ->
            false
    end.

%% @private
%% The process runs on this node.
running(Pid) ->
    is_process_alive(Pid).

%% The node of the StorageServer that limits the commits, or `undefined'.
limited_by([], _Timeout) ->
    undefined;
limited_by([Proxy | _], Timeout) ->
    try gen_server:call(Proxy, info, Timeout) of
        #{rate := #{slowest := Storage}} when is_pid(Storage) -> node(Storage);
        _NoLimit -> undefined
    catch
        exit:_ -> undefined
    end.

%% The node of the ClusterController, the nodes of the registered workers,
%% the epoch that the ClusterController has given to the workers, the
%% processes of that epoch, and the copies of its records. A
%% ClusterController of an earlier version does not give the copies.
read_controller(#{controller := {_Term, Pid}}) when is_pid(Pid) ->
    try redwall_cluster_controller:info(Pid) of
        #{role := leader, workers := Workers, db_info := #{epoch := GivenEpoch, proxies := Proxies}} = Info ->
            Copies = {maps:get(copies, Info, undefined), maps:get(allowed_copies, Info, 0)},
            {node(Pid), Workers, GivenEpoch, Proxies, Copies};
        #{role := leader, workers := Workers} ->
            {node(Pid), Workers, undefined, [], {undefined, 0}};
        _Candidate ->
            {undefined, [], undefined, [], {undefined, 0}}
    catch
        exit:_ ->
            {undefined, [], undefined, [], {undefined, 0}}
    end;
read_controller(_NoController) ->
    {undefined, [], undefined, [], {undefined, 0}}.

%% The StorageServers of the coordinated state, in the order of the nodes.
recorded_storages(#{storages := Recorded}) ->
    [Storage || {_Node, Storage} <- lists:sort(maps:to_list(Recorded))];
recorded_storages(_NoStorages) ->
    [].

node_of(Pid) when is_pid(Pid) ->
    node(Pid);
node_of({Name, Node}) when is_atom(Name), is_atom(Node) ->
    Node;
node_of(Name) when is_atom(Name) ->
    node().

%% The version of a StorageServer, whether the StorageServer copies, and
%% its storage engine, or `down'.
-spec read_storage(gen_server:server_ref()) -> storage_info().
read_storage(Storage) ->
    try redwall_storage:info(Storage) of
        Info ->
            maps:with([version, copying, engine, durability], Info)
    catch
        exit:_ ->
            down
    end.

%% A StorageServer is current if it runs, does not copy, and has a version
%% within `?CURRENT_LAG' versions of the highest version of a
%% StorageServer.
mark_current_storages(Storages) ->
    Highest = highest_version(Storages, 0),
    [{Node, mark_current(Info, Highest)} || {Node, Info} <- Storages].

highest_version([], Highest) ->
    Highest;
highest_version([{_Node, #{version := Version}} | Rest], Highest) ->
    highest_version(Rest, max(Version, Highest));
highest_version([_NoVersion | Rest], Highest) ->
    highest_version(Rest, Highest).

mark_current(Info = #{version := Version, copying := false}, Highest) when
    Version > 0, Version >= Highest - ?CURRENT_LAG
->
    Info#{current => true};
mark_current(Info = #{}, _Highest) ->
    Info#{current => false};
mark_current(down, _Highest) ->
    down.

%% The nodes of the processes that `read_cluster/1' asked.
nodes_of_view(#view{coordinators = Coordinators, logs = Logs, workers = Workers} = View) ->
    lists:usort(
        [Node || {Node, _Up} <- Coordinators] ++
            [Node || {Node, _Up} <- Logs] ++
            Workers ++
            [Node || {Node, _Info} <- View#view.storages]
    ).

%% The names of the storage engines of the StorageServers that answer.
storage_engines(Storages) ->
    lists:usort([
        redwall_storage_engine:name(Engine)
     || {_Node, #{engine := Engine}} <- Storages
    ]).

storage_engine([]) ->
    undefined;
storage_engine([Engine]) ->
    Engine;
storage_engine(Engines) ->
    {differ, Engines}.

%% Whether the data of the storage engine is there after a stop of a
%% StorageServer: `memory' or `disk'.
storage_durability(Storages) ->
    case lists:usort([Durability || {_Node, #{durability := Durability}} <- Storages]) of
        [Durability] ->
            Durability;
        _NoneOrSeveral ->
            undefined
    end.

%% The number of resets of the database.
generation(#{generation := Generation}) ->
    Generation;
generation(_NoGeneration) ->
    undefined.

count_running([], Count) ->
    Count;
count_running([{_Node, true} | Rest], Count) ->
    count_running(Rest, Count + 1);
count_running([_Stopped | Rest], Count) ->
    count_running(Rest, Count).

count_answering([], Count) ->
    Count;
count_answering([{_Node, #{}} | Rest], Count) ->
    count_answering(Rest, Count + 1);
count_answering([_Down | Rest], Count) ->
    count_answering(Rest, Count).

count_current([], Count) ->
    Count;
count_current([{_Node, #{current := true}} | Rest], Count) ->
    count_current(Rest, Count + 1);
count_current([_NotCurrent | Rest], Count) ->
    count_current(Rest, Count).

%% The reasons for which the cluster is not healthy.
problems(View = #view{cstate = CState, controller = Controller, epoch = Epoch}) ->
    #view{workers = Workers, min_workers = MinWorkers, storages = Storages} = View,
    [coordinated_state_unavailable || CState =:= unavailable] ++
        [{coordinator_down, Node} || {Node, false} <- View#view.coordinators] ++
        [no_epoch || Epoch =:= undefined, CState =/= unavailable] ++
        [no_cluster_controller || Controller =:= undefined, CState =/= unavailable] ++
        [
            {epoch_not_recruited, Epoch}
         || Controller =/= undefined, Epoch =/= undefined, View#view.given_epoch =/= Epoch
        ] ++
        [{log_down, Node} || {Node, false} <- View#view.logs] ++
        [
            {copies, Copies, Allowed}
         || {Copies, Allowed} <- [View#view.copies], is_integer(Copies), Allowed > Copies
        ] ++
        [
            {workers, length(Workers), MinWorkers}
         || Controller =/= undefined, length(Workers) < MinWorkers
        ] ++
        [{storage_down, Node} || {Node, down} <- Storages] ++
        [{storage_copying, Node} || {Node, #{copying := true}} <- Storages] ++
        [{storage_behind, Node} || {Node, #{copying := false, current := false}} <- Storages] ++
        [{commit_rate_limited, Limiting} || Limiting <- [View#view.limited_by], Limiting =/= undefined].

%% The processes of one node.
node_view(Node, View) ->
    #{
        coordinator => coordinator_on(Node, View#view.coordinators),
        worker => lists:member(Node, View#view.workers),
        logs => count_running_on(Node, View#view.logs, 0),
        storage => storage_on(Node, View#view.storages)
    }.

count_running_on(_Node, [], Count) ->
    Count;
count_running_on(Node, [{LogNode, true} | Rest], Count) when LogNode =:= Node ->
    count_running_on(Node, Rest, Count + 1);
count_running_on(Node, [_OtherNodeOrStopped | Rest], Count) ->
    count_running_on(Node, Rest, Count).

coordinator_on(Node, Coordinators) ->
    case lists:keyfind(Node, 1, Coordinators) of
        {Node, true} ->
            up;
        {Node, false} ->
            down;
        false ->
            none
    end.

storage_on(Node, Storages) ->
    case lists:keyfind(Node, 1, Storages) of
        {Node, Info = #{}} ->
            maps:with([version, copying, current], Info);
        {Node, down} ->
            down;
        false ->
            none
    end.

%% `max_node_failures_without_losing_data' is the highest number of nodes
%% such that the cluster keeps its data after the stop of any set of that
%% number of nodes. `max_node_failures_without_losing_availability' is the
%% same for the availability. `safe_to_stop' has the nodes with a process
%% of the cluster whose stop alone leaves the cluster available.
fault_tolerance(Nodes, View) ->
    #{
        max_node_failures_without_losing_data =>
            max_failures(Nodes, fun(Stopped) -> keeps_data(Stopped, View) end),
        max_node_failures_without_losing_availability =>
            max_failures(Nodes, fun(Stopped) -> available(Stopped, View) end),
        safe_to_stop => [Node || Node <- Nodes, runs(Node, View), available([Node], View)]
    }.

%% The highest number such that `Holds' is true for every set of that
%% number of nodes. With more than 12 nodes, the function examines sets of
%% up to 3 nodes.
max_failures(Nodes, Holds) when length(Nodes) > 12 ->
    max_failures(0, 3, Nodes, Holds);
max_failures(Nodes, Holds) ->
    max_failures(0, length(Nodes), Nodes, Holds).

max_failures(Failures, Limit, _Nodes, _Holds) when Failures > Limit ->
    Limit;
max_failures(Failures, Limit, Nodes, Holds) ->
    case lists:all(Holds, subsets(Failures, Nodes)) of
        true ->
            max_failures(Failures + 1, Limit, Nodes, Holds);
        false ->
            max(0, Failures - 1)
    end.

%% The sets of `Size' elements of the list.
subsets(0, _List) ->
    [[]];
subsets(_Size, []) ->
    [];
subsets(Size, [Head | Tail]) ->
    [[Head | Subset] || Subset <- subsets(Size - 1, Tail)] ++ subsets(Size, Tail).

%% The cluster keeps its data after the stop of the nodes `Stopped'.
keeps_data(Stopped, #view{epoch = Epoch, logs = Logs, storages = Storages}) ->
    Epoch =/= undefined andalso
        count_running_outside(Logs, Stopped, 0) > 0 andalso
        has_current_storage(Storages, Stopped).

%% Whether a current StorageServer is on a node that is not in `Stopped'.
has_current_storage([], _Stopped) ->
    false;
has_current_storage([{Node, #{current := true}} | Rest], Stopped) ->
    not lists:member(Node, Stopped) orelse has_current_storage(Rest, Stopped);
has_current_storage([_NotCurrent | Rest], Stopped) ->
    has_current_storage(Rest, Stopped).

%% The cluster stays available after the stop of the nodes `Stopped'.
available(Stopped, View = #view{coordinators = Coordinators, workers = Workers}) ->
    keeps_data(Stopped, View) andalso
        count_running_outside(Coordinators, Stopped, 0) >= View#view.majority andalso
        length(Workers -- Stopped) >= View#view.min_workers.

%% The number of processes that run on a node that is not in `Stopped'.
count_running_outside([], _Stopped, Count) ->
    Count;
count_running_outside([{Node, true} | Rest], Stopped, Count) ->
    case lists:member(Node, Stopped) of
        true ->
            count_running_outside(Rest, Stopped, Count);
        false ->
            count_running_outside(Rest, Stopped, Count + 1)
    end;
count_running_outside([_NotRunning | Rest], Stopped, Count) ->
    count_running_outside(Rest, Stopped, Count).

%% A process of the cluster runs on the node.
runs(Node, #view{coordinators = Coordinators, logs = Logs, workers = Workers} = View) ->
    lists:member({Node, true}, Coordinators) orelse
        lists:member({Node, true}, Logs) orelse
        lists:member(Node, Workers) orelse
        has_storage_on(Node, View#view.storages).

%% Whether a StorageServer that answers is on the node.
has_storage_on(_Node, []) ->
    false;
has_storage_on(Node, [{StorageNode, Info} | Rest]) ->
    (StorageNode =:= Node andalso is_map(Info)) orelse has_storage_on(Node, Rest).
