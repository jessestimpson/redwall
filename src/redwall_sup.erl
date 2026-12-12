%% @private
%% The supervisor of the redwall application. Its children are the
%% coordinator, the worker and the StorageServer of this node, if the
%% application environment has the options `coordinator', `worker' and
%% `storage'. See "Start" in `docs/cluster.md'.
-module(redwall_sup).

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

%% The coordinator is the first child, because the worker and the
%% StorageServer of the node read the coordinated state.
init([]) ->
    Coordinator = coordinator_children(),
    Worker = worker_children(),
    Storage = storage_children(worker_name()),
    {ok, {#{strategy => one_for_one}, Coordinator ++ Worker ++ Storage}}.

coordinator_children() ->
    case application:get_env(redwall, coordinator) of
        {ok, Options} ->
            Start = {redwall_coordinator, start_link, [Options]},
            [#{id => redwall_coordinator, start => Start}];
        undefined ->
            []
    end.

worker_children() ->
    case application:get_env(redwall, worker) of
        {ok, Options} ->
            [#{id => redwall_worker, start => {redwall_worker, start_link, [Options]}}];
        undefined ->
            []
    end.

worker_name() ->
    case application:get_env(redwall, worker) of
        {ok, Options} ->
            {ok, maps:get(name, Options, redwall_worker)};
        undefined ->
            undefined
    end.

%% `storage_engine' is the storage engine of the cluster. See
%% `redwall_storage_engine'.
storage_children(WorkerName) ->
    case application:get_env(redwall, storage) of
        {ok, Options} ->
            Engine = application:get_env(redwall, storage_engine, ets),
            StorageOptions = storage_options(maps:merge(#{engine => Engine}, Options), WorkerName),
            [#{id => redwall_storage, start => {redwall_storage, start_link, [StorageOptions]}}];
        undefined ->
            []
    end.

%% The StorageServer registers with the worker of the node, so that the
%% ClusterController has it in the list of the StorageServers of the
%% cluster.
storage_options(Options, {ok, WorkerName}) when not is_map_key(worker, Options) ->
    Options#{worker => WorkerName};
storage_options(Options, _WorkerName) ->
    Options.
