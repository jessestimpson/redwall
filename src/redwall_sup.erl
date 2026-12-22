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
%% The key `sessions' gives the worker the option `session' and the
%% candidate of the worker the option `sessions'. See `redwall_session'.
%%
%% The key `coordinators' names the coordinated state of the cluster. The
%% worker and the StorageServer get it as their option `coordinators'. A
%% list of servers of peace is written to the `persistent_term' of
%% `redwall_cluster:servers/1', with the coordinator of the cluster on this
%% node first, and the worker and the StorageServer get that term. A read of the coordinated state then replaces the list after
%% a change of the coordinators. Another value, for example
%% `{local, Server}', is given to them unchanged.
-module(redwall_sup).

-behaviour(supervisor).

-export([start_link/0, start_cluster/2, stop_cluster/1, clusters/0, cluster_config/1]).
-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, top).

%% Starts the processes of the cluster `Name' on this node. The call raises
%% `{badarg, {cluster, Name}}' if `Name' is not an atom or `Config' is not
%% a map.
start_cluster(Name, Config) ->
    supervisor:start_child(?MODULE, cluster_child(Name, Config)).

%% Stops the processes of the cluster `Name' on this node, and erases the
%% `persistent_term' of its coordinators.
stop_cluster(Name) ->
    case supervisor:terminate_child(?MODULE, {cluster, Name}) of
        ok ->
            ok = supervisor:delete_child(?MODULE, {cluster, Name}),
            _ = persistent_term:erase(redwall_cluster:term_key(Name)),
            ok;
        {error, not_found} ->
            {error, not_found}
    end.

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
%% The coordinator is the first child, because the worker and the
%% StorageServer of the node read the coordinated state.
init({cluster, Name, Config}) ->
    Servers = servers(Name, Config),
    Coordinator = coordinator_children(Config),
    Worker = worker_children(Name, Config, Servers),
    Storage = storage_children(Name, Config, Servers),
    {ok, {#{strategy => one_for_one}, Coordinator ++ Worker ++ Storage}}.

%% A coordinator is a server of peace. A backend of the coordinated state
%% (`redwall_cstate_backend') has none.
cluster_child(_Name, #{coordinator := _Options, coordinators := Backend = {backend, _Module, _Arg}}) ->
    error({badarg, {coordinator, Backend}});
cluster_child(Name, Config) when is_atom(Name), is_map(Config) ->
    #{
        id => {cluster, Name},
        start => {supervisor, start_link, [?MODULE, {cluster, Name, Config}]},
        type => supervisor
    };
cluster_child(Name, _Config) ->
    error({badarg, {cluster, Name}}).

coordinator_children(#{coordinator := Options}) ->
    [#{id => redwall_coordinator, start => {redwall_coordinator, start_link, [Options]}}];
coordinator_children(#{}) ->
    [].

%% The servers of the coordinated state, from the key `coordinators'. The
%% coordinator of the cluster on this node is the first server of the
%% list, also when the key `coordinators' does not have it. See "Servers of
%% the coordinated state" in `docs/cluster.md'.
servers(Name, Config = #{coordinators := Coordinators}) when is_list(Coordinators) ->
    Key = redwall_cluster:term_key(Name),
    ok = redwall_cstate:put_servers(Key, with_local(Config, Coordinators)),
    {ok, {persistent_term, Key}};
servers(_Name, #{coordinators := Servers}) ->
    {ok, Servers};
servers(_Name, #{}) ->
    undefined.

with_local(#{coordinator := #{id := Id}}, Coordinators) ->
    [Id | lists:delete(Id, Coordinators)];
with_local(_Config, Coordinators) ->
    Coordinators.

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
