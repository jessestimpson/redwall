%% @doc The coordinated state of redwall in a peace cluster.
%%
%% This module is a backend of the coordinated state
%% (`redwall_cstate_backend'). A coordinator is one server of the peace
%% cluster that holds the coordinated state (`redwall_cstate').
%%
%% == Example ==
%%
%% On each node with a coordinator, with the `id' of that coordinator:
%%
%% ```
%% {ok, _} = application:ensure_all_started(redwall_peace),
%% Coordinators = [{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}],
%% {ok, _} = redwall:start_cluster(main, #{
%%     coordinators => redwall_peace:coordinators(Coordinators),
%%     coordinator => #{id => {c1, 'a@host'}, dir => "/var/lib/redwall/coordinator"},
%%     worker => #{candidate => #{}},
%%     storage => #{}
%% }).
%% '''
%%
%% Once, on one node, when every coordinator runs:
%%
%% ```
%% ok = redwall_peace:form(Coordinators).
%% '''
%%
%% == Coordinators ==
%%
%% The coordinated state names the members of every epoch that a
%% recovery can still need, and the ClusterController. A cluster that
%% loses it cannot recover. A coordinator of this module therefore keeps
%% its data on a disk, in the write-ahead log of peace
%% (`peace_storage_wal'), and the option `dir' is required. A coordinator
%% that starts again reads its data from the directory and is the same
%% member of the peace cluster as before.
%%
%% FoundationDB has the same rule: a coordinator keeps the coordinated
%% state on a disk (`fdbserver/Coordination.actor.cpp', `OnDemandStore').
%%
%% == Options ==
%%
%% <ul>
%% <li>`id' (required): the server of peace, `{Name, Node}'. `Node' is the
%%   node of the caller.</li>
%% <li>`dir' (required): the directory of the data. The coordinator keeps
%%   its files in a directory below `dir' that has the name of the
%%   server, so several coordinators of one computer can have one
%%   `dir'.</li>
%% <li>`wal': further arguments of `peace_storage_wal', for example
%%   `checkpoint_chunk_bytes'.</li>
%% <li>Another option of `peace:start_server/1', for example
%%   `election_timeout_ms'. The default of `election_timeout_ms' is 300
%%   in this module, and 1,000 in peace. An election starts between one
%%   and two times this time after the last message of the leader. The
%%   leader sends a message every fifth part of the time.</li>
%% </ul>
%%
%% The options `storage' and `machine' are not allowed. `config/1' returns
%% `{error, {missing_option, dir}}' without `dir', and `{error,
%% {option_not_allowed, Key}}' for the two options.
%%
%% == Order of the coordinators ==
%%
%% `read/2' and `propose/3' send a request first to the coordinator of this
%% node, then to the coordinators of connected nodes, and then to the other
%% coordinators. A connection to a frozen node blocks for `net_setuptime'
%% (7 s), and a coordinator that is not connected is therefore the last one.
%%
%% == Start of a cluster ==
%%
%% <ol>
%% <li>Start each coordinator: the key `coordinator' of the configuration of
%%   `redwall:start_cluster/2' (see "Start" in `docs/cluster.md'), or
%%   `start_link/1'.</li>
%% <li>Call `form/1' once with every coordinator. peace stores the
%%   configuration of the cluster on the disk of each coordinator, and
%%   `form/1' writes the list of the coordinators to the coordinated
%%   state.</li>
%% </ol>
%%
%% A coordinator that starts again needs no second step.
%%
%% == Servers ==
%%
%% The argument of the backend is a list of servers of peace, or
%% `{persistent_term, Key}': the key of a `persistent_term' on the node of
%% the caller. The term is `{Change, Servers}'. Each call reads the list of
%% servers from the term.
%%
%% `coordinators/1' returns a value with a list.
%% `redwall:start_cluster/2' writes that list to the term with the key
%% `term_key(Name)', with the coordinator of the node first, and the
%% processes of the cluster use the term. `redwall:stop_cluster/1' erases
%% the term. `redwall_cluster:servers(Name)' returns the value with the
%% term.
%%
%% With `{persistent_term, Key}', a read of the coordinated state compares
%% the value `coordinators' of the state with the term. If the state has a
%% higher number of changes, the read writes the list of the state to the
%% term. Every process of the node then uses the new list at its next
%% call. A worker reads the coordinated state every `poll_ms', so every
%% node with a worker learns a change of the coordinators within that
%% time.
%%
%% A write of a `persistent_term' starts a global garbage collection. A
%% read writes the term only when the number of changes is higher, so the
%% term is written once for each change. Two processes that learn two
%% changes at the same time can write the lower one last. The next read
%% of the coordinated state then writes the higher one.
%%
%% == Change of the coordinators ==
%%
%% `change/2' replaces the list of the coordinators with another list. The
%% new coordinators must run. The function performs these steps:
%%
%% <ol>
%% <li>Read the list of the coordinators from the coordinated state.</li>
%% <li>Refuse a new list that has no coordinator of the present list,
%%   with `{error, no_common_coordinator}'. See below.</li>
%% <li>Change the members of the peace cluster to the new list, with
%%   `peace:change_members/4' and majority quorums.</li>
%% <li>Write the new list to the coordinated state, with the value
%%   `coordinators' of `redwall_cstate'.</li>
%% <li>Wait until every coordinator of the new list has applied the new
%%   configuration of the peace cluster. See below.</li>
%% </ol>
%%
%% Each process names the coordinators with the `persistent_term' of its
%% node (see "Servers"). A read of the coordinated state writes the new
%% list to the term. A worker reads the coordinated
%% state every `poll_ms', so every node with a worker uses the new list
%% after that time.
%%
%% Until a node learns the new list, its processes call the coordinators
%% of the present list. A coordinator that is in both lists remains a
%% member of the peace cluster, so these calls still reach the leader.
%% peace passes over a server on a node that it cannot connect to. For
%% that reason the new list must have a coordinator of the present
%% list. To replace every coordinator, call `change/2' several times, and
%% wait between two calls until every node has learned the list.
%%
%% A removed coordinator can be stopped after every node has learned the
%% new list. Remove it from the configuration with which its node starts
%% the cluster.
%%
%% The result `{error, no_list}' means that the coordinated state has no
%% list of the coordinators: `form/1' has not written it.
%%
%% A step can fail. `change/2' can then be called again with the same
%% list: peace accepts a change to the members that the cluster already
%% has, and the coordinated state accepts the value a second time.
%%
%% == Application of the configuration ==
%%
%% peace answers a change of the members when the leader has decided the
%% final configuration. Another server can still have the joint
%% configuration. A candidate that has not applied the final
%% configuration needs a quorum of the old configuration. If the leader
%% then loses its data, and the old configuration has lost a second
%% member, no candidate can win an election. The simulation found this
%% case for two replacements in a row (seed 11 of the runs with changes of
%% the coordinators).
%%
%% `change/2' and `replace/2' therefore return `ok' only after every
%% coordinator of the list has applied the configuration:
%%
%% <ol>
%% <li>The functions read the commit index of the leader that answered,
%%   with `peace:overview/1'. That index is at least the index of the
%%   final configuration.</li>
%% <li>The functions wait until `peace:overview/1' of every coordinator of
%%   the list reports a commit index of at least that index.</li>
%% </ol>
%%
%% A coordinator that does not run blocks the wait. The result is then
%% `{error, {not_applied, Coordinators}}', which names the coordinators
%% that have not applied the configuration. Call the function again with
%% the same arguments when they run.
%%
%% Do not change or replace a coordinator again, and do not stop a removed
%% coordinator, before the function has returned `ok'.
%%
%% == Replacement of a coordinator ==
%%
%% A coordinator whose directory is lost is a new server at the same
%% address. It does not become a member of the cluster by its start.
%% `replace/2' puts it in the place of the earlier server, with
%% `peace:replace_member/3'. The list of the coordinators does not
%% change. `replace/2' then waits until every coordinator of the list has
%% applied the configuration, as `change/2' does.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>A node learns the new list only from a read of the coordinated
%%   state. A node that does not run the cluster during a change starts it
%%   with the list of its configuration. The coordinator of the node, if
%%   it has one, is the first server of that list. A node without a
%%   coordinator reaches the cluster after its start only if its list has
%%   a member, or a server that names the leader.</li>
%% <li>The configuration with which a node starts the cluster does not
%%   change. On a node without a coordinator, keep a coordinator that
%%   stays a member in the configuration after a change.</li>
%% <li>`peace:overview/1' has a time limit of 5 s that the caller cannot
%%   set. A call of `change/3' or `replace/3' can therefore last up to 5 s
%%   longer than its `Timeout'.</li>
%% <li>peace documents `peace:overview/1' as a function for people and
%%   for tests. The wait depends on its key `commit_index'.</li>
%% </ul>
-module(redwall_peace).

-behaviour(redwall_cstate_backend).

-include_lib("redwall/include/redwall_eta.hrl").

-export([coordinators/1]).
-export([start_link/1, config/1, form/1, form/2]).
-export([change/2, change/3, replace/2, replace/3]).
-export([machine/0, term_key/1, put_servers/2, learn/2]).
%% The callbacks of `redwall_cstate_backend'.
-export([read/2, propose/3]).
-export([start_cluster/3, stop_cluster/2, cluster_arg/2, coordinator_list/1]).

-export_type([options/0, arg/0]).

%% A recovery and an election of a ClusterController wait for a leader of the
%% coordinators. A commit does not wait for the coordinators, so an election
%% without a failure delays no commit.
-define(ELECTION_TIMEOUT_MS, 300).

%% The argument of the backend. See "Servers".
-type arg() :: [peace:server_id()] | {persistent_term, term()}.

-type options() :: #{
    id := peace:server_id(),
    dir := file:name_all(),
    wal => map(),
    atom() => term()
}.

%% @doc The value of the key `coordinators' of `redwall:start_cluster/2',
%% and the servers for the functions of `redwall_cstate'.
-spec coordinators([peace:server_id()]) -> redwall_cstate:servers().
coordinators(Coordinators = [_ | _]) ->
    {backend, ?MODULE, Coordinators}.

%% @doc The machine argument for `peace:start_cluster/3'.
-spec machine() -> peace_machine:machine().
machine() ->
    {module, redwall_peace_machine, []}.

%% @doc Starts the coordinator, linked to the caller.
-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    maybe
        {ok, Config} ?= config(Options),
        peace_server:start_link(Config)
    end.

%% @doc Returns the configuration of the peace server of a coordinator.
-spec config(options()) -> {ok, peace:server_config()} | {error, term()}.
config(Options = #{id := {Name, Node}}) when is_atom(Name), is_atom(Node) ->
    config_of_server(Options);
config(_Options) ->
    {error, {missing_option, id}}.

config_of_server(#{storage := _}) ->
    {error, {option_not_allowed, storage}};
config_of_server(#{machine := _}) ->
    {error, {option_not_allowed, machine}};
config_of_server(Options = #{dir := Dir}) when is_list(Dir), Dir =/= [] ->
    {ok, config_with_dir(Dir, Options)};
config_of_server(Options = #{dir := Dir}) when is_binary(Dir), Dir =/= <<>> ->
    {ok, config_with_dir(Dir, Options)};
config_of_server(_Options) ->
    {error, {missing_option, dir}}.

config_with_dir(Dir, Options) ->
    Wal = maps:get(wal, Options, #{}),
    Defaults = #{election_timeout_ms => ?ELECTION_TIMEOUT_MS},
    Server = maps:merge(Defaults, maps:without([dir, wal], Options)),
    Server#{
        machine => machine(),
        storage => {peace_storage_wal, Wal#{dir => Dir}}
    }.

%% @equiv form(Coordinators, 5000)
-spec form([peace:server_id()]) -> ok | {error, term()}.
form(Coordinators) ->
    form(Coordinators, 5000).

%% @doc Forms the peace cluster of the coordinators, with majority
%% quorums, and writes the list of the coordinators to the coordinated
%% state. Every coordinator must run. The function returns `ok' when every
%% coordinator has stored the configuration and the coordinated state has
%% the list. It can be called again after an error.
%%
%% When the coordinator of this node, or else the first coordinator of the
%% list, knows no leader, the function asks that coordinator to campaign
%% at once with `peace:trigger_election/1'. The function then does not
%% wait for an election timeout before it writes the list.
-spec form([peace:server_id()], timeout()) -> ok | {error, term()}.
form(Coordinators, Timeout) ->
    Deadline = deadline(Timeout),
    case peace:form_cluster(Coordinators, majority, Timeout) of
        {ok, _Formed, []} ->
            ok = start_election(Coordinators),
            write_list(Coordinators, 0, Coordinators, Deadline);
        {ok, _Formed, NotFormed} ->
            {error, {not_formed, NotFormed}};
        {error, Reason} ->
            {error, Reason}
    end.

%% @equiv change(Servers, Coordinators, 5000)
-spec change(redwall_cstate:servers(), [peace:server_id()]) -> ok | {error, term()}.
change(Servers, Coordinators) ->
    change(Servers, Coordinators, 5000).

%% @doc Makes `Coordinators' the coordinators of the cluster of `Servers'.
%% See "Change of the coordinators". The result is `ok' when the peace
%% cluster has the new members and the coordinated state has the new
%% list. `Servers' is for example `redwall_cluster:servers(Name)'. If
%% `Servers' has a `persistent_term', the function also writes the new list
%% to the term of this node.
-spec change(redwall_cstate:servers(), [peace:server_id()], timeout()) -> ok | {error, term()}.
change(_Servers, [], _Timeout) ->
    {error, no_coordinators};
change(Servers, Coordinators, Timeout) when is_list(Coordinators) ->
    Deadline = deadline(Timeout),
    maybe
        {ok, #{coordinators := {Change, Present}}} ?= redwall_cstate:read(Servers, Timeout),
        ok ?= check_common(Present, Coordinators),
        {ok, Leader} ?= change_members(Present, Coordinators, remaining(Deadline)),
        {ok, Changes} ?= write_new_list(Present, Change, Coordinators, Deadline),
        ok ?= learn(Servers, {Changes, Coordinators}),
        await_applied(Coordinators, Leader, Deadline)
    end.

%% @equiv replace(Servers, Coordinator, 5000)
-spec replace(redwall_cstate:servers(), peace:server_id()) -> ok | {error, term()}.
replace(Servers, Coordinator) ->
    replace(Servers, Coordinator, 5000).

%% @doc Puts the coordinator that runs at the address `Coordinator' in the
%% place of the member of the peace cluster with that address. See
%% "Replacement of a coordinator".
-spec replace(redwall_cstate:servers(), peace:server_id(), timeout()) -> ok | {error, term()}.
replace(Servers, Coordinator, Timeout) ->
    Deadline = deadline(Timeout),
    List = redwall_cstate:coordinator_list(Servers),
    maybe
        {ok, Leader} ?= replace_member(List, Coordinator, Timeout),
        await_applied(List, Leader, Deadline)
    end.

replace_member(List, Coordinator, Timeout) ->
    case peace:replace_member(List, Coordinator, Timeout) of
        {ok, ok, Leader} ->
            {ok, Leader};
        {ok, Other, _Leader} ->
            {error, Other};
        {timeout, Server} ->
            {error, {timeout, Server}};
        {error, Reason} ->
            {error, Reason}
    end.

%% Writes the list to the coordinated state, unless the coordinated state
%% already has it. The result is the number of changes of the list.
write_new_list(Coordinators, Change, Coordinators, _Deadline) ->
    {ok, Change};
write_new_list(_Present, Change, Coordinators, Deadline) ->
    case write_list(Coordinators, Change, Coordinators, Deadline) of
        ok -> {ok, Change + 1};
        Error -> Error
    end.

%% Waits until every server of `Servers' has a commit index of at least
%% the commit index of `Leader'. `Leader' is the server that answered the
%% change or the replacement, so its commit index is at least the index of
%% the final configuration. A server applies a configuration when the
%% entry of the configuration is at or below its commit index. See
%% "Change of the coordinators".
await_applied(Servers, Leader, Deadline) ->
    case peace:overview(Leader) of
        #{commit_index := Index} -> await_index(Servers, Index, Deadline);
        {timeout, Server} -> {error, {timeout, Server}};
        {error, Reason} -> {error, Reason}
    end.

await_index(Servers, Index, Deadline) ->
    case [Server || Server <- Servers, not has_index(Server, Index)] of
        [] ->
            ok;
        Behind ->
            case remaining(Deadline) > 50 of
                true ->
                    timer:sleep(50),
                    await_index(Servers, Index, Deadline);
                false ->
                    {error, {not_applied, Behind}}
            end
    end.

has_index(Server, Index) ->
    case peace:overview(Server) of
        #{commit_index := Committed} -> Committed >= Index;
        _ -> false
    end.

check_common([], _Coordinators) ->
    {error, no_list};
check_common(Present, Coordinators) ->
    case [Coordinator || Coordinator <- Coordinators, lists:member(Coordinator, Present)] of
        [] -> {error, no_common_coordinator};
        _Common -> ok
    end.

change_members(Present, Coordinators, Timeout) ->
    case peace:change_members(Present, Coordinators, majority, Timeout) of
        {ok, ok, Leader} ->
            {ok, Leader};
        {ok, Other, _Leader} ->
            {error, Other};
        {timeout, Server} ->
            {error, {timeout, Server}};
        {error, Reason} ->
            {error, Reason}
    end.

%% Writes the list to the coordinated state. A cluster that has just been
%% formed or changed can have no leader yet, so the function proposes the
%% value again until the deadline. A reply with the number of changes
%% `Change + 1' and the same list is the reply to an earlier proposal.
write_list(Servers, Change, Coordinators, Deadline) ->
    case propose(Servers, {coordinators, Change, Coordinators}, remaining(Deadline)) of
        {ok, _Changes} ->
            ok;
        {error, {change, Actual, Coordinators}} when Actual =:= Change + 1 ->
            ok;
        {error, Reason} when Reason =:= no_leader; Reason =:= leadership_lost ->
            retry_write_list(Servers, Change, Coordinators, Deadline, Reason);
        {error, {timeout, _Server} = Reason} ->
            retry_write_list(Servers, Change, Coordinators, Deadline, Reason);
        {error, Reason} ->
            {error, Reason}
    end.

retry_write_list(Servers, Change, Coordinators, Deadline, Reason) ->
    case remaining(Deadline) > 50 of
        true ->
            timer:sleep(50),
            write_list(Servers, Change, Coordinators, Deadline);
        false ->
            {error, Reason}
    end.

%% A new peace cluster has no leader until the election timer of a server
%% expires, after between `election_timeout_ms' and twice that time. The
%% function asks one coordinator to campaign at once: the coordinator of
%% this node if the list has one, or else the first of the list. A
%% campaign that peace starts this way has no pre-vote, so it can depose a
%% leader. The function therefore starts it only when the coordinator
%% knows no leader, as after the first `form/1'.
start_election(Coordinators) ->
    Server =
        case lists:keyfind(node(), 2, Coordinators) of
            false -> hd(Coordinators);
            Local -> Local
        end,
    case peace:overview(Server) of
        #{leader := undefined} -> peace:trigger_election(Server);
        _Overview -> ok
    end.

deadline(infinity) ->
    infinity;
deadline(Timeout) ->
    erlang:monotonic_time(millisecond) + Timeout.

remaining(infinity) ->
    infinity;
remaining(Deadline) ->
    max(0, Deadline - erlang:monotonic_time(millisecond)).

%% ---------------------------------------------------------------------------
%% The list of the coordinators of a node
%% ---------------------------------------------------------------------------

%% @doc The key of the `persistent_term' with the list of the coordinators
%% of the cluster `Name' on this node.
-spec term_key(redwall_cluster:name()) -> term().
term_key(Name) when is_atom(Name) ->
    {redwall, coordinators, Name}.

%% @doc Writes the list `Coordinators' to the `persistent_term' `Key',
%% with 0 changes. A later read of the coordinated state replaces it with
%% the list of the state. The function does not write a term that is
%% equal to the present one.
-spec put_servers(term(), [peace:server_id()]) -> ok.
put_servers(Key, Coordinators) when is_list(Coordinators) ->
    put_if_changed(Key, {0, Coordinators}).

%% @doc Writes the list of the coordinators of the coordinated state to
%% the `persistent_term' of `Servers', if the coordinated state has a
%% higher number of changes than the term. For other servers the function
%% does nothing.
-spec learn(redwall_cstate:servers(), redwall_cstate:coordinators()) -> ok.
learn({backend, ?MODULE, {persistent_term, Key}}, Coordinators = {Change, [_ | _]}) ->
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

%% ---------------------------------------------------------------------------
%% The callbacks of redwall_cstate_backend
%% ---------------------------------------------------------------------------

%% @doc Reads the coordinated state with a consistent query of peace.
-spec read(arg(), timeout()) -> {ok, redwall_cstate:state()} | {error, term()}.
read(Arg, Timeout) ->
    case peace:consistent_query(reachable_first(coordinator_list(Arg)), fun(State) -> State end, Timeout) of
        {ok, State = #{coordinators := Coordinators}, _Leader} ->
            ok = learn({backend, ?MODULE, Arg}, Coordinators),
            {ok, State};
        {timeout, Server} ->
            {error, {timeout, Server}};
        {error, Reason} ->
            {error, Reason}
    end.

%% @doc Applies `Value' with a proposal to the peace cluster.
-spec propose(arg(), redwall_cstate:value(), timeout()) -> redwall_cstate:reply() | {error, term()}.
propose(Arg, Value, Timeout) ->
    case peace:propose(reachable_first(coordinator_list(Arg)), Value, Timeout) of
        {ok, Reply, _Leader} ->
            Reply;
        {timeout, Server} ->
            {error, {timeout, Server}};
        {error, Reason} ->
            {error, Reason}
    end.

%% The servers of this node, then the servers of the connected nodes, then
%% the other servers. Each group keeps the order of the list.
%%
%% peace sends a request to the servers in the order of the list. Before a
%% request to a node without a connection, peace connects to the node. The
%% attempt can last for `net_setuptime' (7 s), and the time limit of the
%% request does not apply to it. A node that is frozen, or that a network
%% drops the packets of, causes this wait.
reachable_first(Coordinators) ->
    Connected = nodes(),
    {Local, Remote} = lists:partition(fun({_Name, Node}) -> Node =:= node() end, Coordinators),
    {Near, Far} = lists:partition(
        fun({_Name, Node}) -> lists:member(Node, Connected) end, Remote
    ),
    Local ++ Near ++ Far.

%% @private
%% Writes the list of the configuration to the `persistent_term' of the
%% cluster, and returns the child specification of the coordinator of this
%% node. The `id' of the coordinator is the first server of the list, also
%% when the list of the configuration does not have it.
-spec start_cluster(redwall_cluster:name(), redwall_cluster:config(), arg()) -> [supervisor:child_spec()].
start_cluster(Name, #{coordinator := Options}, Coordinators) when is_list(Coordinators) ->
    ok = put_servers(term_key(Name), with_local(Options, Coordinators)),
    [#{id => ?MODULE, start => {?MODULE, start_link, [Options]}}];
start_cluster(Name, _Config, Coordinators) when is_list(Coordinators) ->
    ok = put_servers(term_key(Name), Coordinators),
    [].

with_local(#{id := Id}, Coordinators) ->
    [Id | lists:delete(Id, Coordinators)];
with_local(_Options, Coordinators) ->
    Coordinators.

%% @private
-spec stop_cluster(redwall_cluster:name(), arg()) -> ok.
stop_cluster(Name, _Arg) ->
    _ = persistent_term:erase(term_key(Name)),
    ok.

%% @private
-spec cluster_arg(redwall_cluster:name(), arg()) -> arg().
cluster_arg(Name, _Arg) ->
    {persistent_term, term_key(Name)}.

%% @doc The list of the servers of peace that the argument names. A
%% `persistent_term' that does not exist raises `badarg'.
-spec coordinator_list(arg()) -> [peace:server_id()].
coordinator_list({persistent_term, Key}) ->
    {_Change, Coordinators} = persistent_term:get(Key),
    Coordinators;
coordinator_list(Coordinators) when is_list(Coordinators) ->
    Coordinators.
