-module(redwall_nodes_tests).

-include_lib("eunit/include/eunit.hrl").

%% The registered name of the worker of the tests.
-define(WORKER, redwall_worker_test).

%% The test uses two Erlang nodes on this computer: the node of the test
%% and a second node that the test starts with `peer'. The test starts
%% Erlang distribution with a short name, which needs `epmd'.
%%
%% The node of the test has the process of the coordinated state, the Sequencer, the
%% members, the Proxy and one StorageServer. The second node has a
%% second StorageServer.
two_nodes_test_() ->
    {timeout, 60, fun two_nodes/0}.

two_nodes() ->
    ok = distribute(),
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Servers = {local, CState},
    Options = redwall_test_members:options(Servers),
    {ok, Proxy} = redwall_epoch:start(Options),
    {ok, First} = redwall_storage:start(#{coordinators => Servers, poll_ms => 5}),
    %% The test controls the second node through its standard input and
    %% output. The processes of the two nodes use Erlang distribution.
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    {ok, Peer, Node} = peer:start_link(#{name => peer:random_name(), connection => standard_io, args => Args}),
    true = net_kernel:connect_node(Node),
    try
        {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall]),
        %% The StorageServer of the second node finds the members of
        %% the first node in the coordinated state.
        {ok, Second} = peer:call(Peer, redwall_storage, start, [#{coordinators => Servers, poll_ms => 5}]),
        ?assertEqual(Node, node(Second)),
        Both = redwall:open(#{proxy => Proxy, storage => [First, Second]}),
        Remote = redwall:open(#{proxy => Proxy, storage => Second}),
        Read = fun(Tx) -> {redwall:wait(redwall:get(Tx, a)), redwall:get_range(Tx, a, z)} end,
        lists:foreach(
            fun(N) ->
                ok = redwall:transactional(Both, fun(Tx) -> redwall:set(Tx, a, N) end),
                ?assertEqual({N, [{a, N}]}, redwall:transactional(Both, Read)),
                %% A read by message from the StorageServer of the second
                %% node.
                ?assertEqual({N, [{a, N}]}, redwall:transactional(Remote, Read)),
                %% A client on the second node reads the ETS table of the
                %% StorageServer of that node.
                ?assertEqual({N, [{a, N}]}, peer:call(Peer, redwall, transactional, [Remote, Read]))
            end,
            lists:seq(1, 6)
        ),
        %% A client on the second node commits through the Proxy of the
        %% first node.
        ok = peer:call(Peer, redwall, transactional, [Remote, fun(Tx) -> redwall:set(Tx, b, 1) end]),
        ?assertEqual({6, [{a, 6}, {b, 1}]}, redwall:transactional(Both, Read)),
        %% After the stop of the StorageServer of the first node, the reads
        %% go to the second node.
        ok = redwall_storage:stop(First),
        ok = redwall:transactional(Both, fun(Tx) -> redwall:set(Tx, a, 7) end),
        ?assertEqual({7, [{a, 7}, {b, 1}]}, redwall:transactional(Both, Read)),
        %% After the stop of the second node, no StorageServer is alive.
        ok = peer:stop(Peer),
        ?assertError({redwall_error, 1037}, redwall:wait(redwall:get(redwall:create_transaction(Both), a)))
    after
        catch peer:stop(Peer),
        ok = application:stop(redwall),
        ok = redwall_cstate_local:stop(CState),
        _ = net_kernel:stop()
    end.

%% A StorageServer on the second node follows an epoch whose members do not
%% answer. The connection to the node of the members ends after more than two
%% tenth intervals without an answer, so every request fails. The
%% StorageServer sends the requests again after the nodes are connected again.
lost_connection_test_() ->
    {timeout, 60, fun lost_connection/0}.

lost_connection() ->
    ok = distribute(),
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Servers = {local, CState},
    Options = redwall_test_members:options(Servers),
    {ok, Proxy} = redwall_epoch:start(Options#{push_timeout_ms => 10000}),
    {ok, 2} = redwall_epoch:commit(Proxy, #{writes => [{x, 1}]}),
    {ok, Version} = redwall_epoch:read_version(Proxy),
    Members = member_pids(Servers),
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    {ok, Peer, Node} = peer:start_link(#{name => peer:random_name(), connection => standard_io, args => Args}),
    true = net_kernel:connect_node(Node),
    try
        {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall]),
        [ok = sys:suspend(Member) || Member <- Members],
        {ok, Storage} = peer:call(Peer, redwall_storage, start, [#{coordinators => Servers, poll_ms => 5}]),
        ok = timer:sleep(500),
        ?assertMatch(#{version := 0, behind_log := 0}, redwall_storage:info(Storage)),
        true = erlang:disconnect_node(Node),
        [ok = sys:resume(Member) || Member <- Members],
        true = net_kernel:connect_node(Node),
        ok = await(fun() -> maps:get(version, redwall_storage:info(Storage)) =:= Version end, 300),
        ?assertEqual({ok, 1}, redwall_storage:read(Storage, x, Version))
    after
        catch peer:stop(Peer),
        ok = application:stop(redwall),
        ok = redwall_cstate_local:stop(CState),
        _ = net_kernel:stop()
    end.

%% The node of the test has the process of the coordinated state, a worker of the class
%% `stateless' and a candidate for the ClusterController. The second node
%% has a worker of the class `storage' and a second candidate. Each node has
%% a StorageServer.
controller_test_() ->
    {timeout, 60, fun controller/0}.

controller() ->
    ok = distribute(),
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Servers = {local, CState},
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    {ok, Peer, Node} = peer:start_link(#{name => peer:random_name(), connection => standard_io, args => Args}),
    true = net_kernel:connect_node(Node),
    Options = #{coordinators => Servers, poll_ms => 50, retry_ms => 20, min_workers => 2, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}},
    {ok, Worker} = redwall_worker:start(#{name => ?WORKER, coordinators => Servers, class => stateless, poll_ms => 50}),
    {ok, Storage} = redwall_storage:start(#{coordinators => Servers, poll_ms => 5, worker => ?WORKER}),
    {ok, A} = redwall_cluster_controller:start(Options),
    try
        {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall]),
        {ok, _} = peer:call(Peer, redwall_worker, start, [#{name => ?WORKER, coordinators => Servers, class => storage, poll_ms => 50}]),
        StartStorage = fun() -> peer:call(Peer, redwall_storage, start, [#{coordinators => Servers, poll_ms => 5, worker => ?WORKER}]) end,
        {ok, Second} = StartStorage(),
        %% The candidate of the first node is the leader. It recruits
        %% with the workers of both nodes. The process of the epoch is on
        %% the first node. The leader has 2 workers, so the epoch
        %% has 2 members, each on a node of its own.
        ok = await(fun() -> epoch(redwall_worker:db_info(?WORKER)) =:= 1 end, 300),
        ?assertMatch(#{role := leader, term := 1, workers := [_, _]}, redwall_cluster_controller:info(A)),
        #{proxies := [Proxy1]} = redwall_worker:db_info(?WORKER),
        ?assertEqual(node(), node(Proxy1)),
        ?assertEqual(lists:sort([Second, Storage]), lists:sort(member_pids(Servers))),
        %% The worker of the second node has the same information.
        ok = await(fun() -> peer:call(Peer, redwall_worker, db_info, [?WORKER]) =:= redwall_worker:db_info(?WORKER) end, 100),
        Db = redwall:open(#{proxy => fun() -> hd(maps:get(proxies, redwall_worker:db_info(?WORKER))) end, storage => Storage}),
        ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
        %% A candidate on the second node watches the leader.
        {ok, B} = peer:call(Peer, redwall_cluster_controller, start, [Options]),
        ok = await(fun() -> maps:with([role, term, workers, db_info], peer:call(Peer, redwall_cluster_controller, info, [B])) =:= #{role => candidate, term => 1, workers => [], db_info => undefined} end, 100),
        %% The leader stops. The candidate of the second node wins the
        %% election of term 2. Both workers register with it, and it
        %% recruits the epoch 2.
        exit(A, kill),
        ok = await(fun() -> epoch(redwall_worker:db_info(?WORKER)) =:= 2 end, 300),
        ?assertMatch(#{role := leader, term := 2, workers := [_, _]}, peer:call(Peer, redwall_cluster_controller, info, [B])),
        ?assertMatch(#{term := 2, controller := {2, B}}, maps:merge(redwall_worker:db_info(?WORKER), redwall_worker:info(?WORKER))),
        ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, b, 2) end),
        ?assertEqual({1, 2}, redwall:transactional(Db, fun(Tx) -> {redwall:wait(redwall:get(Tx, a)), redwall:wait(redwall:get(Tx, b))} end)),
        %% The member of the second node stops, and a new StorageServer
        %% starts there. The leader recruits the epoch 3.
        exit(Second, kill),
        {ok, Third} = StartStorage(),
        ok = await(fun() -> epoch(redwall_worker:db_info(?WORKER)) =:= 3 end, 300),
        ?assertEqual(lists:sort([Third, Storage]), lists:sort(member_pids(Servers))),
        ?assertEqual({1, 2}, redwall:transactional(Db, fun(Tx) -> {redwall:wait(redwall:get(Tx, a)), redwall:wait(redwall:get(Tx, b))} end)),
        %% The second node stops, with the leader and a member. A
        %% new candidate on the first node wins the election of term 3.
        %% It has one worker and needs two, so it does not recruit.
        {ok, C} = redwall_cluster_controller:start(Options),
        ok = await(fun() -> maps:get(term, redwall_cluster_controller:info(C)) =:= 2 end, 100),
        ?assertMatch(#{role := candidate, term := 2}, redwall_cluster_controller:info(C)),
        ok = peer:stop(Peer),
        ok = await(fun() -> maps:get(role, redwall_cluster_controller:info(C)) =:= leader end, 300),
        ok = await(fun() -> maps:get(workers, redwall_cluster_controller:info(C)) =:= [node()] end, 300),
        ?assertMatch(#{term := 3, db_info := #{epoch := undefined}}, redwall_cluster_controller:info(C)),
        ok = await(fun() -> maps:remove(storages, redwall_worker:db_info(?WORKER)) =:= #{term => 3, epoch => undefined, proxies => []} end, 100),
        exit(C, kill),
        ok = redwall_storage:stop(Storage)
    after
        catch peer:stop(Peer),
        exit(A, kill),
        exit(Worker, kill),
        ok = application:stop(redwall),
        ok = redwall_cstate_local:stop(CState),
        _ = net_kernel:stop()
    end.

%% The processes of the members of the current epoch, from the
%% coordinated state.
member_pids(Servers) ->
    {ok, #{current := #{members := Members}}} = redwall_cstate:read(Servers),
    Members.

epoch(#{epoch := Epoch, proxies := [_]}) -> Epoch;
epoch(_Info) -> undefined.

%% Three nodes have a worker, a candidate and a StorageServer. One node, which has
%% neither the ClusterController nor the process of the epoch, stops the application
%% while a client commits. The epoch continues, and every commit succeeds at the
%% first attempt. The node then starts again and is a member of the same epoch.
planned_stop_test_() ->
    {timeout, 60, fun planned_stop/0}.

planned_stop() ->
    ok = distribute(),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Backend = {backend, redwall_cstate_local, CState},
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    Peers = [
        begin
            {ok, Peer, Node} = peer:start_link(#{name => peer:random_name(), connection => standard_io, args => Args}),
            true = net_kernel:connect_node(Node),
            {Node, Peer}
        end
     || _ <- [1, 2, 3]
    ],
    Candidate = #{min_workers => 2, widen_ms => 50, poll_ms => 50, retry_ms => 20, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}},
    Config = #{coordinators => Backend, worker => #{poll_ms => 50, candidate => Candidate}, storage => #{poll_ms => 5}},
    Start = fun(Peer) ->
        {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall]),
        {ok, _} = peer:call(Peer, redwall, start_cluster, [main, Config])
    end,
    try
        [Start(Peer) || {_Node, Peer} <- Peers],
        ok = await(fun() -> length(member_nodes(Backend)) =:= 3 end, 500),
        {ok, #{current := #{epoch := Epoch}, controller := {_, Leader}}} = redwall_cstate:read(Backend),
        #{db_info := #{proxies := [Proxy]}} = redwall_cluster_controller:info(Leader),
        [{Node, Peer} | _] = [P || P = {N, _} <- Peers, N =/= node(Leader), N =/= node(Proxy)],
        {Writer, Monitor} = spawn_monitor(fun() -> commit_until_stop(Proxy, 0) end),
        ok = peer:call(Peer, application, stop, [redwall]),
        ?assertEqual(lists:sort([N || {N, _} <- Peers, N =/= Node]), member_nodes(Backend)),
        timer:sleep(300),
        Start(Peer),
        ok = await(fun() -> length(member_nodes(Backend)) =:= 3 end, 500),
        Writer ! stop,
        receive
            {'DOWN', Monitor, process, _, Reason} -> ?assertMatch({commits, N} when N > 0, Reason)
        after 5000 -> error(no_answer)
        end,
        ?assertMatch({ok, #{count := Epoch, current := #{epoch := Epoch}}}, redwall_cstate:read(Backend))
    after
        [catch peer:stop(Peer) || {_Node, Peer} <- Peers],
        ok = redwall_cstate_local:stop(CState),
        _ = net_kernel:stop()
    end.

commit_until_stop(Proxy, Count) ->
    receive
        stop -> exit({commits, Count})
    after 0 ->
        {ok, _} = redwall_epoch:commit(Proxy, #{mutations => [{set, a, Count}]}),
        commit_until_stop(Proxy, Count + 1)
    end.

member_nodes(Servers) ->
    case redwall_cstate:read(Servers) of
        {ok, #{current := #{members := Members}}} -> lists:sort([node(Pid) || Pid <- Members]);
        _NoEpoch -> []
    end.

await(_Fun, 0) ->
    error(timeout);
await(Fun, Tries) ->
    case Fun() of
        true ->
            ok;
        false ->
            timer:sleep(20),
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
