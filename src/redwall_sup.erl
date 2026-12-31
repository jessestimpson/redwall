%% @private
%% The supervisors of the redwall application.
%%
%% The top supervisor starts without a child. `start_cluster/2' adds one
%% child for a cluster: a supervisor of this module for that cluster.
%% `stop_cluster/1' stops the child and removes it. The child
%% specification holds the configuration of the cluster, and
%% `cluster_config/1' reads it. See `redwall_cluster' and "Start" in
%% `docs/cluster.md'.
%%
%% The supervisor of a cluster has the coordinator, the worker and the
%% StorageServer of the cluster on this node, if the configuration of the
%% cluster has the keys `coordinator', `worker' and `storage'.
%%
%% A cluster with a worker on this node also has a read version batcher
%% (`redwall_version_batcher'), with the options of the key
%% `version_batcher'. With `version_batcher => false', it has none.
%%
%% A cluster with a worker and a StorageServer on this node also has the process
%% `redwall_leave', which removes the StorageServer from its epoch at a planned stop.
%% The key `leave_timeout_ms' is its time limit. With 0, the cluster has no such
%% process.
%%
%% The key `sessions' gives the worker the option `session' and the
%% candidate of the worker the option `sessions'. See `redwall_session'.
%%
%% The key `coordinators' names the coordinated state of the cluster
%% (`redwall_cstate:servers()'). The worker and the StorageServer get
%% `redwall_cluster:servers/1' as their option `coordinators'. A backend
%% with the callback `start_cluster/3' gives the child specifications of
%% its processes on the node, for example of a coordinator. See
%% `redwall_cstate_backend'.
-module(redwall_sup).

-behaviour(supervisor).

-export([start_link/0, start_cluster/2, stop_cluster/1, clusters/0, cluster_config/1]).
-export([init/1]).

%% The default of `leave_timeout_ms'.
-define(LEAVE_TIMEOUT_MS, 1000).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, top).

%% Starts the processes of the cluster `Name' on this node. The call raises
%% `{badarg, {cluster, Name}}' if `Name' is not an atom or `Config' is not
%% a map.
start_cluster(Name, Config) ->
    supervisor:start_child(?MODULE, cluster_child(Name, Config)).

%% Stops the processes of the cluster `Name' on this node, and calls the
%% callback `stop_cluster/2' of the backend.
stop_cluster(Name) ->
    case cluster_config(Name) of
        {ok, Config} ->
            ok = supervisor:terminate_child(?MODULE, {cluster, Name}),
            ok = supervisor:delete_child(?MODULE, {cluster, Name}),
            stop_backend(Name, Config);
        undefined ->
            {error, not_found}
    end.

stop_backend(Name, #{coordinators := {backend, Module, Arg}}) ->
    case redwall_cstate_backend:has_callback(Module, stop_cluster, 2) of
        true -> Module:stop_cluster(Name, Arg);
        false -> ok
    end;
stop_backend(_Name, _Config) ->
    ok.

%% The names of the clusters that run on this node, in order.
clusters() ->
    lists:sort([Name || {{cluster, Name}, _Pid, supervisor, _Modules} <- supervisor:which_children(?MODULE)]).

%% The configuration of the cluster `Name', from its child specification.
cluster_config(Name) ->
    case supervisor:get_childspec(?MODULE, {cluster, Name}) of
        {ok, #{start := {supervisor, start_link, [?MODULE, {cluster, Name, Config}]}}} ->
            {ok, Config};
        {error, not_found} ->
            undefined
    end.

init(top) ->
    {ok, {#{strategy => one_for_one}, []}};
%% The processes of the backend are the first children, because the worker
%% and the StorageServer of the node read the coordinated state.
init({cluster, Name, Config}) ->
    Backend = backend_children(Name, Config),
    Servers = servers(Name, Config),
    Batcher = version_batcher_children(Name, Config),
    Worker = worker_children(Name, Config, Servers),
    Storage = storage_children(Name, Config, Servers),
    Leave = leave_children(Name, Config),
    {ok, {#{strategy => one_for_one}, Backend ++ Batcher ++ Worker ++ Storage ++ Leave}}.

cluster_child(Name, Config) when is_atom(Name), is_map(Config) ->
    ok = check_coordinators(Name, Config),
    #{
        id => {cluster, Name},
        start => {supervisor, start_link, [?MODULE, {cluster, Name, Config}]},
        type => supervisor
    };
cluster_child(Name, _Config) ->
    error({badarg, {cluster, Name}}).

%% Raises an exception for a value of `coordinators' that is not of the
%% type `redwall_cstate:servers()', and for the key `coordinator' without a
%% backend that starts coordinators.
check_coordinators(_Name, #{coordinators := Servers = {backend, Module, _Arg}} = Config) when is_atom(Module) ->
    case is_map_key(coordinator, Config) andalso not redwall_cstate_backend:has_callback(Module, start_cluster, 3) of
        true -> error({badarg, {coordinator, Servers}});
        false -> ok
    end;
check_coordinators(_Name, #{coordinators := Servers = {local, _Server}, coordinator := _Options}) ->
    error({badarg, {coordinator, Servers}});
check_coordinators(_Name, #{coordinators := {local, _Server}}) ->
    ok;
check_coordinators(_Name, #{coordinators := Servers}) ->
    error({badarg, {coordinators, Servers}});
check_coordinators(Name, #{coordinator := _Options}) ->
    error({missing_option, {Name, coordinators}});
check_coordinators(_Name, _Config) ->
    ok.

backend_children(Name, Config = #{coordinators := {backend, Module, Arg}}) ->
    case redwall_cstate_backend:has_callback(Module, start_cluster, 3) of
        true -> Module:start_cluster(Name, Config, Arg);
        false -> []
    end;
backend_children(_Name, _Config) ->
    [].

servers(Name, #{coordinators := Servers}) ->
    {ok, redwall_cluster:servers(Name, Servers)};
servers(_Name, #{}) ->
    undefined.

%% A database of the cluster needs the worker of this node, so a node without
%% a worker needs no read version batcher.
version_batcher_children(_Name, #{version_batcher := false}) ->
    [];
version_batcher_children(Name, Config = #{worker := _}) ->
    Options = (maps:get(version_batcher, Config, #{}))#{name => redwall_cluster:version_batcher(Name)},
    [#{id => redwall_version_batcher, start => {redwall_version_batcher, start_link, [Options]}}];
version_batcher_children(_Name, #{}) ->
    [].

worker_children(Name, Config = #{worker := Options}, Servers) ->
    WithSessions = with_sessions(Options, Config),
    WorkerOptions = (with_servers(Name, WithSessions, Servers))#{name => redwall_cluster:worker(Name)},
    [#{id => redwall_worker, start => {redwall_worker, start_link, [WorkerOptions]}}];
worker_children(_Name, #{}, _Servers) ->
    [].

%% The key `sessions' turns the sessions on for the worker and for the
%% candidate of the node. See `redwall_session'. The call raises
%% `{badarg, {sessions, Sessions}}' for a value that is not valid.
with_sessions(Options, #{sessions := Sessions}) ->
    Checked = redwall_session:options(Sessions),
    case Options of
        #{candidate := Candidate} ->
            Options#{session => Checked, candidate => Candidate#{sessions => Checked}};
        _ ->
            Options#{session => Checked}
    end;
with_sessions(Options, #{}) ->
    Options.

%% `storage_engine' is the storage engine of the cluster. See
%% `redwall_storage_engine'. The StorageServer registers with the worker of
%% the cluster on this node, so that the ClusterController has it in the
%% list of the StorageServers of the cluster.
storage_children(Name, Config = #{storage := Options}, Servers) ->
    Engine = maps:get(storage_engine, Config, ets),
    StorageOptions0 = maps:merge(#{engine => Engine}, with_servers(Name, Options, Servers)),
    StorageOptions = StorageOptions0#{name => redwall_cluster:storage(Name)},
    WithWorker = storage_worker(StorageOptions, Name, Config),
    [#{id => redwall_storage, start => {redwall_storage, start_link, [WithWorker]}}];
storage_children(_Name, #{}, _Servers) ->
    [].

%% The process that makes the StorageServer leave its epoch at a planned stop. It is
%% the last child, so the supervisor stops it first.
leave_children(Name, Config = #{worker := _, storage := _}) ->
    case maps:get(leave_timeout_ms, Config, ?LEAVE_TIMEOUT_MS) of
        0 ->
            [];
        TimeoutMs ->
            Options = #{
                worker => redwall_cluster:worker(Name),
                storage => redwall_cluster:storage(Name),
                timeout_ms => TimeoutMs
            },
            [#{
                id => redwall_leave,
                start => {redwall_leave, start_link, [Options]},
                shutdown => TimeoutMs + 1000
            }]
    end;
leave_children(_Name, _Config) ->
    [].

storage_worker(Options, Name, #{worker := _}) when not is_map_key(worker, Options) ->
    Options#{worker => redwall_cluster:worker(Name)};
storage_worker(Options, _Name, _Config) ->
    Options.

with_servers(_Name, Options, {ok, Servers}) ->
    Options#{coordinators => Servers};
with_servers(Name, Options, undefined) when not is_map_key(coordinators, Options) ->
    error({missing_option, {Name, coordinators}});
with_servers(_Name, Options, undefined) ->
    Options.
