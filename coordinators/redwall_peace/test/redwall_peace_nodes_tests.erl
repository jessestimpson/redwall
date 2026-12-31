-module(redwall_peace_nodes_tests).

-include_lib("eunit/include/eunit.hrl").

%% The tests of a cluster of three Erlang nodes on this computer. Each node
%% has a coordinator, a worker with a candidate for the ClusterController,
%% and a StorageServer.

-export([set_key/2, get_key/1]).

-define(CLUSTER, main).

%% A cluster of three nodes keeps its data when a second node stops
%% before the recovery from the stop of the first node.
%%
%%   1. The first epoch has 2 members, because `min_workers' is 2. The
%%      ClusterController widens the epoch to 3 members.
%%   2. The node B stops, and the node C stops directly after it. The
%%      coordinators have no majority, and the cluster has no epoch.
%%   3. B starts again without data. The StorageServer of A has every
%%      record, so the recovery needs no answer of C. C does not start
%%      again.
second_stop_before_recovery_test_() ->
    {timeout, 120, fun second_stop_before_recovery/0}.

second_stop_before_recovery() ->
    ok = distribute(),
    Tag = os:getpid() ++ "_" ++ integer_to_list(erlang:unique_integer([positive])),
    Base = filename:join([filename:basedir(user_cache, "redwall_test"), "peace_nodes", Tag]),
    [A, B, C] = Names = [list_to_atom(lists:concat(["redwall_", X, "_", Tag])) || X <- [a, b, c]],
    [_, Host] = string:split(atom_to_list(node()), "@"),
    Ids = [{redwall_nodes_coordinator, list_to_atom(lists:concat([Name, "@", Host]))} || Name <- Names],
    Start = fun(Name) -> start(Name, Ids, filename:join(Base, Name)) end,
    PeerA = Start(A),
    PeerB = Start(B),
    PeerC = Start(C),
    try
        ok = peer:call(PeerA, redwall_peace, form, [Ids], 30000),
        ok = await(fun() -> is_complete(PeerA) end, 600),
        ok = peer:call(PeerA, ?MODULE, set_key, [key, value], 10000),
        ok = peer:stop(PeerB),
        ok = peer:stop(PeerC),
        PeerB2 = Start(B),
        try
            ?assertEqual(value, peer:call(PeerA, ?MODULE, get_key, [key], 60000)),
            ?assertEqual(value, peer:call(PeerB2, ?MODULE, get_key, [key], 60000)),
            ok = peer:call(PeerB2, ?MODULE, set_key, [key, later], 60000),
            ?assertEqual(later, peer:call(PeerA, ?MODULE, get_key, [key], 60000)),
            ?assertMatch(#{generation := 0, members := #{total := Total}} when Total >= 1, status(PeerA))
        after
            peer:stop(PeerB2)
        end
    after
        [catch peer:stop(Peer) || Peer <- [PeerA, PeerB, PeerC]],
        _ = file:del_dir_r(Base),
        _ = net_kernel:stop()
    end.

%% A coordinator on a frozen node, at the head of the list, does not delay an
%% operation on the coordinated state. A connection to a frozen node blocks
%% for `net_setuptime' (7 s), so an operation that starts with the head of the
%% list takes more than 7 s.
frozen_coordinator_test_() ->
    {timeout, 60, fun frozen_coordinator/0}.

frozen_coordinator() ->
    ok = distribute(),
    Tag = os:getpid() ++ "_" ++ integer_to_list(erlang:unique_integer([positive])),
    Dir = filename:join([filename:basedir(user_cache, "redwall_test"), "peace_nodes", Tag]),
    Id = {redwall_frozen_coordinator, node()},
    {ok, Coordinator} = redwall_peace:start_link(#{id => Id, dir => Dir}),
    {ok, Peer, Node} = peer:start(#{name => peer:random_name(), connection => standard_io}),
    OsPid = peer:call(Peer, os, getpid, []),
    try
        ok = redwall_peace:form([Id]),
        _ = os:cmd("kill -STOP " ++ OsPid),
        _ = erlang:disconnect_node(Node),
        Servers = redwall_peace:coordinators([{redwall_frozen_coordinator, Node}, Id]),
        {ReadUs, Read} = timer:tc(fun() -> redwall_cstate:read(Servers, 1000) end),
        ?assertMatch({ok, _}, Read),
        {ElectUs, Elected} = timer:tc(fun() -> redwall_cstate:elect(Servers, 0, self(), 1000) end),
        ?assertEqual({ok, 1}, Elected),
        ?assert(ReadUs + ElectUs < 2000000)
    after
        _ = os:cmd("kill -KILL " ++ OsPid),
        catch peer:stop(Peer),
        unlink(Coordinator),
        exit(Coordinator, kill),
        _ = file:del_dir_r(Dir),
        _ = net_kernel:stop()
    end.

%% Every node runs, and each node has a member.
is_complete(Peer) ->
    case status(Peer) of
        #{healthy := true, workers := #{registered := 3}, storages := #{current := 3}, members := #{total := 3}} = Status ->
            #{fault_tolerance := #{max_node_failures_without_losing_data := Failures}} = Status,
            Failures =:= 2;
        _Incomplete ->
            false
    end.

status(Peer) ->
    peer:call(Peer, redwall_status, status, [#{cluster => ?CLUSTER, timeout => 300}], 30000).

%% @private
set_key(Key, Value) ->
    redwall:transactional(redwall:open(#{cluster => ?CLUSTER}), fun(Tx) -> redwall:set(Tx, Key, Value) end).

%% @private
get_key(Key) ->
    redwall:transactional(redwall:open(#{cluster => ?CLUSTER}), fun(Tx) -> redwall:wait(redwall:get(Tx, Key)) end).

start(Name, Ids, Dir) ->
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    {ok, Peer, Node} = peer:start(#{name => Name, connection => standard_io, args => Args}),
    Config = #{
        coordinators => redwall_peace:coordinators(Ids),
        coordinator => #{id => lists:keyfind(Node, 2, Ids), dir => Dir},
        worker => #{candidate => #{min_workers => 2}},
        storage => #{}
    },
    {ok, _} = peer:call(Peer, application, ensure_all_started, [[peace, redwall, redwall_peace]]),
    {ok, _} = peer:call(Peer, redwall, start_cluster, [?CLUSTER, Config], 30000),
    Peer.

await(_Fun, 0) ->
    error(timeout);
await(Fun, Tries) ->
    case Fun() of
        true ->
            ok;
        false ->
            timer:sleep(50),
            await(Fun, Tries - 1)
    end.

%% Starts Erlang distribution on the node of the test.
distribute() ->
    _ = os:cmd("epmd -daemon"),
    Name = list_to_atom("redwall_test_" ++ os:getpid()),
    case net_kernel:start(Name, #{name_domain => shortnames}) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok
    end.
