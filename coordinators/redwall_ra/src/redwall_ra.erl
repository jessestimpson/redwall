%% @doc The coordinated state of redwall in a ra cluster.
%%
%% This module is a backend of the coordinated state
%% (`redwall_cstate_backend'). A ra cluster takes the place of the peace
%% cluster. A coordinator is a server of ra, with the coordinated state in
%% the directory of the option `dir'.
%%
%% == Example ==
%%
%% On each node with a coordinator:
%%
%% ```
%% ok = redwall_ra:start(#{dir => "/var/lib/redwall/ra"}).
%% '''
%%
%% Once, on one node, when `start/1' has returned on every node:
%%
%% ```
%% Servers = [{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}],
%% ok = redwall_ra:form(Servers).
%% '''
%%
%% On each node of the cluster:
%%
%% ```
%% {ok, _} = redwall:start_cluster(main, #{
%%     coordinators => redwall_ra:coordinators(Servers),
%%     worker => #{candidate => #{}},
%%     storage => #{}
%% }).
%% '''
%%
%% == Start and stop ==
%%
%% `start/1' starts the ra system `redwall_ra', which has its own
%% directory and its own write-ahead log. Another ra system of the node is
%% not changed. `start/1' also starts each coordinator that the directory
%% contains, so `form/1' is not repeated after a restart of a node.
%%
%% The coordinators of several clusters of redwall on one node share the
%% ra system. Each cluster needs coordinators with other names.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>The module does not change the members of the ra cluster. After a
%%   change with `ra:add_member/2' or `ra:remove_member/2', the operator
%%   changes the key `coordinators' of each node.</li>
%% <li>The key `coordinator' of the configuration of a cluster is not
%%   allowed. `start/1' starts the coordinators.</li>
%% <li>Every coordinator must run the same version of
%%   `redwall_cstate:transition/2'. The machine has one version, so a
%%   change of that function needs a stop of every coordinator.</li>
%% </ul>
-module(redwall_ra).

-behaviour(redwall_cstate_backend).

-export([start/1, stop/0, form/1, form/2, coordinators/1]).
-export([read/2, propose/3, coordinator_list/1]).
%% Called with `erpc' by `form/2'.
-export([registered/1]).

-export_type([options/0]).

-define(SYSTEM, redwall_ra).
-define(FORM_TIMEOUT_MS, 10000).

%% `dir' is the directory of the ra system on this node. The directory is
%% created if it does not exist.
-type options() :: #{dir := file:filename()}.

%% @doc Starts the ra system of the coordinators on this node, and each
%% coordinator that the directory contains. A second call with the same
%% directory returns `ok'.
-spec start(options()) -> ok | {error, term()}.
start(#{dir := Dir0}) ->
    Dir = filename:absname(Dir0),
    {ok, _} = application:ensure_all_started(ra),
    case ra_system:fetch(?SYSTEM) of
        #{data_dir := Dir} -> ok;
        #{data_dir := Other} -> {error, {already_started, Other}};
        undefined -> start_system(Dir)
    end;
start(_Options) ->
    {error, {missing_option, dir}}.

start_system(Dir) ->
    case filelib:ensure_path(Dir) of
        ok ->
            Config = (ra_system:default_config())#{
                name := ?SYSTEM,
                names => ra_system:derive_names(?SYSTEM),
                data_dir := Dir,
                wal_data_dir := Dir,
                server_recovery_strategy => registered
            },
            case ra_system:start(Config) of
                {ok, _Pid} ->
                    ok;
                {error, Reason} ->
                    %% ra stores the configuration before it starts the
                    %% system. The stop removes the configuration.
                    _ = ra_system:stop(?SYSTEM),
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, {dir, Dir, Reason}}
    end.

%% @doc Stops the ra system and the coordinators of this node. The
%% directory keeps the coordinated state.
-spec stop() -> ok | {error, term()}.
stop() ->
    ra_system:stop(?SYSTEM).

%% @equiv form(Servers, 10000)
-spec form([ra:server_id()]) -> ok | {error, term()}.
form(Servers) ->
    form(Servers, ?FORM_TIMEOUT_MS).

%% @doc Forms the ra cluster of the coordinators `Servers'. The function
%% is called once for a cluster, on one node, after `start/1' on the node
%% of every server.
%%
%% The function starts no coordinator, and returns an error, in these
%% cases:
%%
%% <ul>
%% <li>`{error, {not_ready, Nodes}}': a node does not answer, or `start/1'
%%   was not called on it.</li>
%% <li>`{error, {already_formed, Servers}}': the directory of a node
%%   contains one of the servers. A second cluster with an empty
%%   coordinated state would lose the state of the first cluster.</li>
%% </ul>
%%
%% `{error, {not_started, Servers}}' means that the cluster has formed
%% with a majority of the servers, and the named servers did not start.
%%
%% The check and the start are not one atomic step. Two calls at the same
%% time are not supported.
-spec form([ra:server_id()], pos_integer()) -> ok | {error, term()}.
form(Servers = [_ | _], Timeout) ->
    Nodes = lists:usort([Node || {_Name, Node} <- Servers]),
    Found = lists:zip(Nodes, erpc:multicall(Nodes, ?MODULE, registered, [Servers], Timeout)),
    case [Node || {Node, Result} <- Found, element(1, Result) =/= ok] of
        [] ->
            case lists:append([Present || {_Node, {ok, Present}} <- Found]) of
                [] -> start_cluster(Servers, Timeout);
                Present -> {error, {already_formed, Present}}
            end;
        NotReady ->
            {error, {not_ready, NotReady}}
    end.

start_cluster(Servers, Timeout) ->
    Configs = [server_config(Server, Servers) || Server <- Servers],
    case ra:start_cluster(?SYSTEM, Configs, Timeout) of
        {ok, _Started, []} -> ok;
        {ok, _Started, NotStarted} -> {error, {not_started, NotStarted}};
        {error, Reason} -> {error, Reason}
    end.

server_config(Server, Servers) ->
    UId = ra:new_uid(atom_to_binary(?SYSTEM)),
    #{
        id => Server,
        uid => UId,
        cluster_name => ?SYSTEM,
        log_init_args => #{uid => UId},
        initial_members => Servers,
        machine => {module, redwall_ra_machine, #{}}
    }.

%% @private
%% The servers of `Servers' that the directory of this node contains. The
%% function raises an exception if the ra system does not run.
-spec registered([ra:server_id()]) -> [ra:server_id()].
registered(Servers) ->
    [
        Server
     || Server = {Name, Node} <- Servers,
        Node =:= node(),
        ra_directory:uid_of(?SYSTEM, Name) =/= undefined
    ].

%% @doc The value of the key `coordinators' of `redwall:start_cluster/2'.
-spec coordinators([ra:server_id()]) -> redwall_cstate:servers().
coordinators(Servers = [_ | _]) ->
    {backend, ?MODULE, Servers}.

%% @doc Reads the coordinated state with a consistent query of ra.
-spec read([ra:server_id()], timeout()) -> {ok, redwall_cstate:state()} | {error, term()}.
read(Servers, Timeout) ->
    Query = {redwall_ra_machine, state, []},
    case call(Servers, fun(Server, Limit) -> ra:consistent_query(Server, Query, Limit) end, Timeout) of
        {ok, State} -> {ok, State};
        {error, Reason} -> {error, Reason}
    end.

%% @doc Applies `Value' with a command of ra. The function can apply a
%% value and return an error, and can apply a value more than once. See
%% `redwall_cstate_backend'.
-spec propose([ra:server_id()], redwall_cstate:value(), timeout()) -> redwall_cstate:reply() | {error, term()}.
propose(Servers, Value, Timeout) ->
    case call(Servers, fun(Server, Limit) -> ra:process_command(Server, Value, Limit) end, Timeout) of
        {ok, Reply} -> Reply;
        {error, Reason} -> {error, Reason}
    end.

%% @private
%% The coordinators for `redwall_status:status/1'.
-spec coordinator_list([ra:server_id()]) -> [ra:server_id()].
coordinator_list(Servers) ->
    Servers.

%% Calls one server after another until a server answers. A server that is
%% not the leader names the leader, and ra then calls the leader. The
%% server of this node is the first.
%%
%% ra accepts a list of servers, and then uses the whole time limit for
%% each server. This function divides the time that is left by the number
%% of servers that are left, so a server that does not answer leaves time
%% for the next one.
call(Servers, Fun, Timeout) ->
    {Local, Remote} = lists:partition(fun({_Name, Node}) -> Node =:= node() end, Servers),
    call(Local ++ Remote, Fun, deadline(Timeout), []).

call([], _Fun, _Deadline, Errors) ->
    {error, {no_answer, lists:reverse(Errors)}};
call(Servers = [Server | Rest], Fun, Deadline, Errors) ->
    case Fun(Server, share(Deadline, length(Servers))) of
        {ok, Reply, _Leader} -> {ok, Reply};
        {error, Reason} -> call(Rest, Fun, Deadline, [{Server, Reason} | Errors]);
        {timeout, _Server} -> call(Rest, Fun, Deadline, [{Server, timeout} | Errors])
    end.

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

share(infinity, _Count) -> infinity;
share(Deadline, Count) -> max(0, Deadline - erlang:monotonic_time(millisecond)) div Count.
