%% @doc The clusters of the redwall application on this node.
%%
%% A node can run the processes of several clusters. Each cluster has its
%% own coordinated state, coordinators, ClusterController, epochs,
%% LogServers and StorageServers, and its own storage engine. Two clusters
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
%% <tr><td>Servers of the coordinated state</td><td>`{persistent_term, {redwall, coordinators, Name}}' (`servers/1', `term_key/1')</td></tr>
%% </table>
%%
%% The coordinator of a cluster on a node has the `id' of its
%% configuration. Two clusters need two ids.
-module(redwall_cluster).

-export([names/0, default/0, config/1]).
-export([worker/1, storage/1, servers/1, term_key/1]).

-export_type([name/0, config/0]).

-type name() :: atom().

%% The configuration of one cluster on this node. Each key is optional.
%% `coordinators' is required if `worker' or `storage' is present.
-type config() :: #{
    coordinators => [peace:server_id()] | redwall_cstate:servers(),
    coordinator => redwall_coordinator:options(),
    worker => map(),
    storage => map(),
    storage_engine => redwall_storage_engine:engine(),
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

%% @doc The servers of the coordinated state of the cluster `Name': the
%% value that the worker and the StorageServer of the cluster get as their
%% option `coordinators'. For a list in the key `coordinators' of the
%% configuration, this is the `persistent_term' with the key `term_key/1',
%% which `redwall:start_cluster/2' writes from the list. The `id' of the
%% key `coordinator' is the first server of that list. Another value of the key,
%% for example `{local, Server}' or `{backend, Module, Arg}', is returned unchanged. See "Servers" in
%% `redwall_cstate'.
-spec servers(name()) -> redwall_cstate:servers().
servers(Name) when is_atom(Name) ->
    case config(Name) of
        {ok, #{coordinators := Servers}} when not is_list(Servers) ->
            Servers;
        _ ->
            {persistent_term, term_key(Name)}
    end.

%% @doc The key of the `persistent_term' with the list of the
%% coordinators of the cluster `Name' on this node.
-spec term_key(name()) -> term().
term_key(Name) when is_atom(Name) ->
    {redwall, coordinators, Name}.
