%% @doc The processes of one cluster on this node.
%%
%% The etx application starts one supervisor of this module for each
%% cluster of its environment. A cluster is a cluster of redwall: the
%% transaction system of FoundationDB. The default for the role of the
%% coordinators is peace (`redwall_peace').
%%
%% == Processes ==
%%
%% The supervisor starts these children, in this order:
%%
%% <ol>
%% <li>The processes of the backend, if the option `coordinators' is
%%   another backend than `redwall_peace' (`redwall_cstate_backend',
%%   `start_cluster/3'). The next two children then do not start.</li>
%% <li>The coordinator of this node (`redwall_peace'), if the
%%   option `coordinators' names this node. A coordinator keeps the
%%   coordinated state in the directory `dir'.</li>
%% <li>A process that forms the peace cluster of the coordinators
%%   (`redwall_peace:form/1'), if this node has a coordinator. The
%%   process tries again every 100 ms until every coordinator has the
%%   configuration, starts an election, and ends.</li>
%% <li>The worker of this node (`redwall_worker'), with a candidate for
%%   the ClusterController. The ClusterController starts the LogServers
%%   and the process of each epoch on the workers.</li>
%% <li>The StorageServer of this node (`redwall_storage'). Each node has
%%   every key in ETS tables in memory, so a read does not leave the
%%   node. A StorageServer that starts without data copies the data from
%%   the StorageServer of another node with a coordinator, if one of
%%   them has data.</li>
%% </ol>
%%
%% == Options of a cluster ==
%%
%% <ul>
%% <li>`coordinators': the servers of the peace cluster, a list of
%%   `{Name, Node}'. Every node of the cluster has the same list. The
%%   default is one coordinator on this node, so the default is a cluster
%%   of one node. The value `{backend, Module, Arg}' keeps the
%%   coordinated state in another system (`redwall_cstate_backend'), for
%%   example `redwall_postgres:coordinators(<<"etx">>)'. The application of
%%   the backend is not a dependency of etx, and must start before
%%   etx.</li>
%% <li>`coordinator': the options of the backend for this node, for example
%%   the connection of `redwall_postgres'. It is not allowed with
%%   peace.</li>
%% <li>`min_workers': the number of nodes with a worker that an epoch needs
%%   to start. The default is 1 with coordinators on one node, and 2 with
%%   coordinators on several nodes. The default is also 2 with another
%%   backend, because the configuration does not have the number of nodes.
%%   A cluster of one node with another backend needs the value 1.</li>
%% <li>`dir': the directory of the coordinator of this node. The default
%%   is a directory with the names of the cluster and of the node, below
%%   the cache directory of the user for `etx'.</li>
%% <li>`fresh': the supervisor deletes the data of the coordinator of this
%%   node before the start: the directory with the name of the server
%%   below `dir', and nothing else. The default is `false'. The option is
%%   for a cluster that starts as a new cluster. It is not allowed with
%%   another backend, where the data is the data of every node.</li>
%% <li>`reset_after_log_loss': whether the cluster starts again without
%%   data after the loss of the LogServers of an epoch, for example after
%%   the stop of every node (`redwall_recovery', "Reset"). Without the
%%   option, redwall decides: it resets the database, because its
%%   LogServers keep their records in memory. With `false', such a
%%   cluster has no epoch, and a function of {@link etx} waits.</li>
%% <li>`logs': the number of LogServers of an epoch. The default is 3.
%%   Each LogServer has every record. In a cluster of several nodes, each LogServer of an epoch is on a
%%   node of its own, so an epoch has at most one LogServer for each node
%%   that runs. An epoch starts when 2 nodes run. In a cluster of one
%%   node, every LogServer is on that node.</li>
%% <li>`widen_ms': the time in milliseconds from the start of a node that
%%   allows more LogServers until the start of an epoch with a LogServer on
%%   that node. The default of redwall is 1,000. With `infinity', the
%%   cluster does not start an epoch for that purpose.</li>
%% <li>`automatic_idempotency': each transaction has an idempotency id of
%%   redwall, so a transaction whose commit has no answer is not applied
%%   a second time. The default is `true'. With `false', a function of
%%   {@link etx} that writes can be applied two times.</li>
%% <li>`storage_copy': a StorageServer that starts without data copies
%%   the data from the StorageServer of another node. The default is
%%   `true'. With `false', it reads every record from the LogServers,
%%   which is not possible after the stops of two different nodes.</li>
%% <li>`storage': `false' starts no StorageServer on this node. The
%%   functions of {@link etx} on this node then read from the
%%   StorageServers of the other nodes by message.</li>
%% </ul>
%%
%% == Limitations ==
%%
%% <ul>
%% <li>A LogServer and a StorageServer of redwall keep their data in
%%   memory. The data of a table does not survive the stop of every node
%%   of its cluster.</li>
%% <li>After the stop of every node, a cluster starts again without its
%%   tables. The coordinators keep the coordinated state on disk, so the
%%   nodes form the same cluster again, and the recovery resets the
%%   database, because no LogServer of the last epoch runs. The same
%%   happens when every LogServer of one epoch is lost while other nodes
%%   run: the cluster continues without its tables.</li>
%% <li>A coordinator of peace whose directory is lost while the other coordinators
%%   run does not become a member of the cluster again.</li>
%% </ul>
-module(etx_cluster).

-include_lib("redwall/include/redwall_eta.hrl").

-behaviour(supervisor).

-export([start_link/2, stopped/2, db/1, names/0, options/2, status/1]).
-export([init/1]).
-export([start_former/2, form/2, start_storage/2, proxy/1, storage/1, storages/1]).

-export_type([name/0, options/0]).

-type name() :: atom().

-type options() :: #{
    coordinators => [peace:server_id()] | {backend, module(), term()},
    coordinator => term(),
    min_workers => pos_integer(),
    dir => file:name_all(),
    fresh => boolean(),
    reset_after_log_loss => boolean(),
    logs => pos_integer(),
    widen_ms => timeout(),
    automatic_idempotency => boolean(),
    storage_copy => boolean(),
    storage => boolean()
}.

-define(FORM_RETRY_MS, 100).

-spec start_link(name(), options()) -> {ok, pid()} | {error, term()}.
start_link(Name, Options) when is_atom(Name), is_map(Options) ->
    supervisor:start_link(?MODULE, {Name, Options}).

%% @private
%% Calls the optional callback `stop_cluster/2' of the backend, after the
%% processes of the cluster have stopped.
-spec stopped(name(), options()) -> ok.
stopped(Name, Options) ->
    case options(Name, Options) of
        #{coordinators := {backend, Module, Arg}} ->
            case redwall_cstate_backend:has_callback(Module, stop_cluster, 2) of
                true -> Module:stop_cluster(backend_name(Name), Arg);
                false -> ok
            end;
        #{} ->
            ok
    end.

%% @doc Returns the database of redwall for a cluster of this node. The
%% call raises `badarg' if this node does not run the cluster.
-spec db(name()) -> redwall:database().
db(Name) ->
    registered({cluster, Name}).

%% @doc Returns the health of a cluster of this node, and its fault
%% tolerance in Erlang nodes (`redwall_status:status/1'). The call raises
%% `badarg' if this node does not run the cluster.
-spec status(name()) -> redwall_status:status().
status(Name) ->
    redwall_status:status(registered({status, Name})).

%% @doc Returns the names of the clusters that this node runs.
-spec names() -> [name()].
names() ->
    try
        lists:sort([Name || [Name] <- ets:match(etx_registry, {{cluster, '$1'}, '_'})])
    catch
        error:badarg ->
            []
    end.

%% @doc Returns the options of a cluster with the defaults.
-spec options(name(), options()) -> options().
options(Name, Options) ->
    Default = [{process_name(Name, coordinator), node()}],
    Coordinators = coordinators(maps:get(coordinators, Options, Default)),
    NodeDir = lists:concat([Name, "@", node()]),
    Defaults = #{
        min_workers => min_workers(Coordinators),
        dir => filename:join(filename:basedir(user_cache, "etx"), NodeDir),
        fresh => false,
        logs => 3,
        automatic_idempotency => true,
        storage_copy => true,
        storage => true
    },
    maps:merge(Defaults, Options#{coordinators => Coordinators}).

%% `redwall_peace:coordinators(List)' and `List' are the same configuration.
coordinators({backend, redwall_peace, Coordinators}) ->
    coordinators(Coordinators);
coordinators(Backend = {backend, Module, _Arg}) when is_atom(Module) ->
    Backend;
coordinators(Coordinators = [_ | _]) ->
    Coordinators;
coordinators(Coordinators) ->
    error({badarg, {coordinators, Coordinators}}).

%% @private
init({Name, RequestedOptions}) ->
    ConfiguredOptions = #{coordinators := Configured} = options(Name, RequestedOptions),
    Coordinators = servers(Name, Configured),
    Options = ConfiguredOptions#{coordinators := Coordinators},
    StatusOptions = maps:with([coordinators, min_workers], Options),
    true = ets:insert(etx_registry, {{status, Name}, StatusOptions}),
    Children =
        coordinated_state_children(Name, Configured, Options) ++
            [worker_child(Name, Options)] ++
            storage_children(Name, Options),
    true = ets:insert(etx_registry, {{cluster, Name}, open_database(Name, Options)}),
    {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, Children}}.

%% The coordinated state for the processes of redwall
%% (`redwall_cstate:servers()').
servers(Name, {backend, Module, Arg}) ->
    case redwall_cstate_backend:has_callback(Module, cluster_arg, 2) of
        true -> {backend, Module, Module:cluster_arg(backend_name(Name), Arg)};
        false -> {backend, Module, Arg}
    end;
servers(_Name, Coordinators) ->
    redwall_peace:coordinators(Coordinators).

%% The processes that keep the coordinated state on this node.
coordinated_state_children(_Name, {backend, _Module, _Arg}, #{fresh := true}) ->
    error({option_not_allowed_with_backend, fresh});
coordinated_state_children(Name, Backend = {backend, Module, Arg}, Options) ->
    Config = (maps:with([coordinator], Options))#{coordinators => Backend},
    case redwall_cstate_backend:has_callback(Module, start_cluster, 3) of
        true ->
            Module:start_cluster(backend_name(Name), Config, Arg);
        false when is_map_key(coordinator, Options) ->
            error({badarg, {coordinator, Backend}});
        false ->
            []
    end;
coordinated_state_children(_Name, Coordinators, #{coordinator := _}) ->
    error({badarg, {coordinator, Coordinators}});
coordinated_state_children(_Name, Coordinators, Options) ->
    LocalCoordinators = [Id || Id = {_Server, Node} <- Coordinators, Node =:= node()],
    ok = delete_fresh_coordinators(LocalCoordinators, Options),
    coordinator_children(LocalCoordinators, Options) ++
        former_children(LocalCoordinators, Coordinators).

%% The write-ahead log of peace keeps the files of a server in the
%% directory `Name@Node' below `dir'. Only that directory is deleted.
delete_fresh_coordinators(LocalCoordinators, #{fresh := true, dir := Dir}) ->
    lists:foreach(
        fun({Server, Node}) ->
            ok = delete_coordinator_dir(filename:join(Dir, lists:concat([Server, "@", Node])))
        end,
        LocalCoordinators
    );
delete_fresh_coordinators(_LocalCoordinators, #{fresh := false}) ->
    ok.

delete_coordinator_dir(Dir) ->
    case file:del_dir_r(Dir) of
        ok ->
            ok;
        {error, enoent} ->
            ok
    end.

%% A cluster of several nodes starts an epoch only with the workers of 2
%% nodes. With one worker, every LogServer of the epoch would be on one
%% node, and the stop of that node would end the cluster.
min_workers({backend, _Module, _Arg}) ->
    2;
min_workers(Coordinators) ->
    CoordinatorNodes = lists:usort([Node || {_Server, Node} <- Coordinators]),
    min(2, length(CoordinatorNodes)).

coordinator_children(LocalCoordinators, #{dir := Dir}) ->
    [
        #{
            id => {coordinator, Id},
            start => {redwall_peace, start_link, [#{id => Id, dir => Dir}]}
        }
     || Id <- LocalCoordinators
    ].

former_children([], _Coordinators) ->
    [];
former_children([Id | _Rest], Coordinators) ->
    [#{id => former, start => {?MODULE, start_former, [Id, Coordinators]}, restart => transient}].

%% The option `proxy' of the candidate has an option of the process of an
%% epoch, for its recovery.
worker_child(Name, Options = #{coordinators := Coordinators}) ->
    Candidate = (maps:with([logs, min_workers, widen_ms], Options))#{
        proxy => maps:with([reset_after_log_loss], Options)
    },
    WorkerOptions = #{
        name => process_name(Name, worker),
        coordinators => Coordinators,
        candidate => Candidate
    },
    #{id => worker, start => {redwall_worker, start_link, [WorkerOptions]}}.

storage_children(Name, Options) ->
    StorageOptions = storage_options(Name, Options),
    case maps:get(storage, Options) of
        true ->
            [#{id => storage, start => {?MODULE, start_storage, [Name, StorageOptions]}}];
        false ->
            []
    end.

%% The StorageServer registers with the worker of the node, so the
%% ClusterController has it in the list of the StorageServers of the
%% cluster. A StorageServer that starts without data copies the data
%% from another StorageServer of that list, if one of them has data.
%% `committed_at_epoch_end => false' and `follow_at_pev => false' plant
%% defects of the StorageServer for the simulation. `poll_ms' is the interval at which
%% the StorageServer asks for records. A high value is another planted
%% defect.
storage_options(Name, Options = #{coordinators := Coordinators}) ->
    StorageOptions = maps:merge(
        #{coordinators => Coordinators, worker => process_name(Name, worker)},
        maps:with([committed_at_epoch_end, follow_at_pev, poll_ms], Options)
    ),
    case maps:get(storage_copy, Options) of
        true ->
            StorageOptions;
        false ->
            StorageOptions#{peers => []}
    end.

%% The keys of etx are lists. See "Keys in redwall" in `etx'.
open_database(Name, Options) ->
    redwall:open(#{
        proxy => fun() -> ?MODULE:proxy(Name) end,
        storage => fun() -> ?MODULE:storages(Name) end,
        automatic_idempotency => maps:get(automatic_idempotency, Options),
        keys => list,
        profile => ets
    }).

%% @private
%% Starts the process that forms the peace cluster.
start_former(Id, Coordinators) ->
    proc_lib:start_link(?MODULE, form, [Id, Coordinators]).

%% @private
%% Forms the peace cluster of the coordinators, and starts an election on
%% the coordinator `Id' of this node, so that the cluster has a leader
%% without the wait for an election timeout. Every node with a coordinator
%% runs this function. Each call stores the same configuration.
form(Id, Coordinators) ->
    ok = proc_lib:init_ack({ok, self()}),
    form_until_formed(Id, Coordinators).

form_until_formed(Id, Coordinators) ->
    case redwall_peace:form(Coordinators, 1000) of
        ok ->
            ok = peace:trigger_election(Id);
        {error, _Reason} ->
            ok = timer:sleep(?FORM_RETRY_MS),
            form_until_formed(Id, Coordinators)
    end.

%% @private
%% Starts the StorageServer of a cluster, and records it in the registry.
start_storage(Name, Options) ->
    case redwall_storage:start_link(Options) of
        {ok, Pid} ->
            true = ets:insert(etx_registry, {{storage, Name}, Pid}),
            {ok, Pid};
        Error ->
            Error
    end.

%% @private
%% The process of the current epoch, from the information of the
%% ClusterController that the worker of this node has.
proxy(Name) ->
    case redwall_worker:db_info(process_name(Name, worker)) of
        #{proxies := [Process | _Rest]} ->
            Process;
        _ ->
            undefined
    end.

%% @private
%% The StorageServer of the cluster on this node. A node without a
%% StorageServer has the StorageServers of the other nodes, from the
%% information of the ClusterController that the worker of this node has,
%% and reads from them by message.
storage(Name) ->
    case ets:lookup(etx_registry, {storage, Name}) of
        [{_Key, Pid}] ->
            Pid;
        [] ->
            redwall_worker:storages(process_name(Name, worker))
    end.

%% @private
%% The StorageServers of a database: the StorageServer of this node, and
%% after it the StorageServers of the other nodes. A read uses the ETS
%% tables of the StorageServer of this node. When that StorageServer has
%% not applied the read version, for example after its start, the read
%% goes to the StorageServers by message.
storages(Name) ->
    Reported = reported_storages(Name),
    case ets:lookup(etx_registry, {storage, Name}) of
        [{_Key, Pid}] ->
            [Pid | Reported -- [Pid]];
        [] ->
            storages_of_other_nodes(Reported)
    end.

reported_storages(Name) ->
    case redwall_worker:storages(process_name(Name, worker)) of
        undefined ->
            [];
        Storages ->
            Storages
    end.

storages_of_other_nodes([]) ->
    undefined;
storages_of_other_nodes(Storages) ->
    Storages.

%% Returns the value that `init/1' or `start_storage/2' stored in the
%% registry. The call raises `badarg' if the registry does not have the
%% key, or if the etx application does not run.
registered(Key) ->
    try ets:lookup(etx_registry, Key) of
        [{_Key, Value}] ->
            Value;
        [] ->
            error(badarg)
    catch
        error:badarg ->
            error(badarg)
    end.

%% The name of the cluster for a backend. A cluster that
%% `redwall:start_cluster/2' starts on this node can have the name `Name'.
backend_name(Name) ->
    list_to_atom(lists:concat([etx_, Name])).

process_name(Name, Role) ->
    list_to_atom(lists:concat([etx_, Name, "_", Role])).
