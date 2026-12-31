%% @doc The clusters of the redwall application on this node.
%%
%% A node can run the processes of several clusters. Each cluster has its
%% own coordinated state, coordinators, ClusterController, epochs,
%% epochs and StorageServers, and its own storage engine. Two clusters
%% share no process and no data.
%%
%% `redwall:start_cluster/2' starts the processes of a cluster on this
%% node with a configuration, and `redwall:stop_cluster/1' stops them. The
%% application reads no application environment. See "Start" in
%% `docs/cluster.md'.
%%
%% == Names ==
%%
%% The processes of a cluster on a node have names that this module derives
%% from the name of the cluster:
%%
%% <table>
%% <tr><th>Item</th><th>Name for the cluster `Name'</th></tr>
%% <tr><td>Worker, and its ETS table</td><td>`redwall_worker_Name' (`worker/1')</td></tr>
%% <tr><td>StorageServer</td><td>`redwall_storage_Name' (`storage/1')</td></tr>
%% <tr><td>Read version batcher</td><td>`redwall_version_batcher_Name' (`version_batcher/1')</td></tr>
%% </table>
%%
%% The coordinator of a cluster on a node has the name that its backend
%% gives it. Two clusters need coordinators with other names.
-module(redwall_cluster).

-export([names/0, default/0, config/1]).
-export([worker/1, storage/1, version_batcher/1, servers/1, servers/2]).

-export_type([name/0, config/0]).

-type name() :: atom().

%% The configuration of one cluster on this node. Each key is optional.
%% `coordinators' is required if `coordinator', `worker' or `storage' is
%% present. `coordinator' has the options of the coordinator on this node,
%% or of the connection of this node, for a backend with the callback
%% `start_cluster/3', for example `redwall_peace:options()' or
%% `redwall_postgres:options()'.
-type config() :: #{
    coordinators => redwall_cstate:servers(),
    coordinator => map(),
    worker => map(),
    storage => map(),
    storage_engine => redwall_storage_engine:engine(),
    %% The options of the read version batcher, for example
    %% `#{depth => 1}'. With `false', the node has no such process. See
    %% `redwall_version_batcher'.
    version_batcher => redwall_version_batcher:options() | false,
    %% The time limit in milliseconds for the removal of the StorageServer of this
    %% node from its epoch at a planned stop. The default is 1000. With 0, the node
    %% stops without the removal. See `redwall_leave'.
    leave_timeout_ms => non_neg_integer(),
    %% The sessions of the workers. See `redwall_session'.
    sessions => redwall_session:options()
}.

%% @doc The names of the clusters that run on this node. The result is
%% `[]' if the redwall application does not run.
-spec names() -> [name()].
names() ->
    try
        redwall_sup:clusters()
    catch
        exit:{noproc, _} -> []
    end.

%% @doc The name of the one cluster that runs on this node. The function
%% raises `no_cluster' if no cluster runs, and `{several_clusters, Names}'
%% if more than one runs.
-spec default() -> name().
default() ->
    case names() of
        [Name] -> Name;
        [] -> error(no_cluster);
        Names -> error({several_clusters, Names})
    end.

%% @doc The configuration with which `redwall:start_cluster/2' started the
%% cluster `Name' on this node, or `undefined' if the cluster does not run.
-spec config(name()) -> {ok, config()} | undefined.
config(Name) ->
    try
        redwall_sup:cluster_config(Name)
    catch
        exit:{noproc, _} -> undefined
    end.

%% @doc The registered name of the worker of the cluster `Name' on this
%% node.
-spec worker(name()) -> atom().
worker(Name) when is_atom(Name) ->
    list_to_atom("redwall_worker_" ++ atom_to_list(Name)).

%% @doc The registered name of the StorageServer of the cluster `Name' on
%% this node.
-spec storage(name()) -> atom().
storage(Name) when is_atom(Name) ->
    list_to_atom("redwall_storage_" ++ atom_to_list(Name)).

%% @doc The registered name of the read version batcher of the cluster
%% `Name' on this node.
-spec version_batcher(name()) -> atom().
version_batcher(Name) when is_atom(Name) ->
    list_to_atom("redwall_version_batcher_" ++ atom_to_list(Name)).

%% @doc The servers of the coordinated state of the cluster `Name' on
%% this node: the value that the worker and the StorageServer of the
%% cluster get as their option `coordinators'. The function raises
%% `{no_cluster, Name}' if the cluster does not run on this node, and
%% `{missing_option, {Name, coordinators}}' if its configuration has no key
%% `coordinators'.
-spec servers(name()) -> redwall_cstate:servers().
servers(Name) when is_atom(Name) ->
    case config(Name) of
        {ok, #{coordinators := Servers}} -> servers(Name, Servers);
        {ok, _Config} -> error({missing_option, {Name, coordinators}});
        undefined -> error({no_cluster, Name})
    end.

%% @private
%% The servers that the processes of the cluster `Name' use for the value
%% `Servers' of the key `coordinators'. See the callback `cluster_arg/2' of
%% `redwall_cstate_backend'.
-spec servers(name(), redwall_cstate:servers()) -> redwall_cstate:servers().
servers(Name, Servers = {backend, Module, Arg}) ->
    case redwall_cstate_backend:has_callback(Module, cluster_arg, 2) of
        true -> {backend, Module, Module:cluster_arg(Name, Arg)};
        false -> Servers
    end;
servers(_Name, Servers = {local, _Server}) ->
    Servers.
