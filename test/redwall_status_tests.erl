-module(redwall_status_tests).

-include_lib("eunit/include/eunit.hrl").

%% The registered name of the worker of the tests.
-define(WORKER, redwall_worker_test).

%% The tests of `redwall_status:status/1'. The first test uses one Erlang
%% node. The second test uses two Erlang nodes on this computer, as
%% `redwall_nodes_tests' does, for the fault tolerance in nodes. The third
%% test uses four Erlang nodes, for the fault tolerance without
%% coordinators.

%% ---------------------------------------------------------------------------
%% One node
%% ---------------------------------------------------------------------------

%% One node has the coordinators, the worker, the ClusterController and
%% the StorageServer.
one_node_test_() ->
    {timeout, 60, fun one_node/0}.

one_node() ->
    {ok, _} = application:ensure_all_started(redwall),
    Ids = ids(redwall_status_a),
    Node = node(),
    %% No coordinator runs.
    None = redwall_status:status(#{coordinators => Ids, timeout => 200}),
    ?assertMatch(
        #{
            healthy := false,
            epoch := undefined,
            generation := undefined,
            controller := undefined,
            storage_engine := undefined,
            storage_durability := undefined,
            coordinators := #{total := 3, up := 0, majority := 2},
            logs := #{total := 0, up := 0, replication := 0},
            storages := #{total := 0, up := 0, current := 0},
            fault_tolerance := #{max_node_failures_without_losing_data := 0, max_node_failures_without_losing_availability := 0, safe_to_stop := []}
        },
        None
    ),
    ?assertEqual([coordinated_state_unavailable, {coordinator_down, Node}, {coordinator_down, Node}, {coordinator_down, Node}], maps:get(problems, None)),
    %% The coordinators run. The cluster has no ClusterController and no
    %% epoch.
    {ok, Ids, []} = peace:start_cluster(Ids, redwall_cstate:machine(), #{election_timeout_ms => 100, storage => {peace_storage_mem, #{}}}),
    ok = await_read(Ids, 50),
    Formed = redwall_status:status(#{coordinators => Ids}),
    ?assertMatch(#{healthy := false, epoch := undefined, generation := 0, controller := undefined, coordinators := #{up := 3}}, Formed),
    ?assertEqual([no_epoch, no_cluster_controller], maps:get(problems, Formed)),
    {ok, Worker} = redwall_worker:start(#{name => ?WORKER, coordinators => Ids, poll_ms => 20}),
    {ok, Controller} = redwall_cluster_controller:start(#{coordinators => Ids, poll_ms => 20, retry_ms => 10, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}}),
    {ok, Storage} = redwall_storage:start(#{coordinators => Ids, poll_ms => 5}),
    try
        ok = await(fun() -> epoch(redwall_worker:db_info(?WORKER)) =:= 1 end, 300),
        Options = #{coordinators => Ids, storages => [Storage]},
        Db = redwall:open(#{proxy => fun() -> hd(maps:get(proxies, redwall_worker:db_info(?WORKER))) end, storage => Storage}),
        ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
        ?assertEqual(1, redwall:transactional(Db, fun(Tx) -> redwall:get(Tx, a) end)),
        %% The cluster is healthy. One worker has the 3 LogServers of the
        %% epoch. Every process is on one node, so no node can stop.
        Healthy = redwall_status:status(Options),
        ?assertMatch(
            #{
                healthy := true,
                problems := [],
                epoch := 1,
                generation := 0,
                controller := Node,
                storage_engine := ets,
                storage_durability := memory,
                coordinators := #{total := 3, up := 3, majority := 2},
                logs := #{total := 3, up := 3, replication := 2},
                workers := #{registered := 1, min := 1},
                storages := #{total := 1, up := 1, current := 1},
                fault_tolerance := #{max_node_failures_without_losing_data := 0, max_node_failures_without_losing_availability := 0, safe_to_stop := []}
            },
            Healthy
        ),
        ?assertMatch(#{Node := #{coordinator := up, worker := true, logs := 3, storage := #{current := true, copying := false}}}, maps:get(nodes, Healthy)),
        ?assertEqual([Node], maps:keys(maps:get(nodes, Healthy))),
        %% The lag of the StorageServer limits the commits. The test sends
        %% the samples of the StorageServer to the process of the epoch:
        %% 1,000 mutations in 100 ms, and a queue of 5,000.
        Proxy = hd(maps:get(proxies, redwall_worker:db_info(?WORKER))),
        Sets = fun(Count) -> #{mutations => lists:duplicate(Count, {set, b, 0})} end,
        {ok, First} = redwall_epoch:commit(Proxy, Sets(1000)),
        {ok, _} = redwall_epoch:commit(Proxy, Sets(5000)),
        Now = erlang:monotonic_time(microsecond),
        Sample = fun(Version, Time) -> gen_server:cast(Proxy, {sample, Storage, {ok, #{version => Version}}, Time}) end,
        ok = Sample(First - 1, Now),
        timer:sleep(100),
        ok = Sample(First, Now + 100000),
        ?assertMatch(#{healthy := false, problems := [{commit_rate_limited, Node}]}, redwall_status:status(Options)),
        %% The limit ends 1 s after the last sample.
        ok = await(fun() -> maps:get(healthy, redwall_status:status(Options)) end, 100),
        %% Without the option `storages', the StorageServers are the
        %% StorageServers of the coordinated state, which has none.
        ?assertMatch(#{healthy := true, storages := #{total := 0}, storage_engine := undefined}, redwall_status:status(#{coordinators => Ids})),
        %% The option `min_workers' is the number of workers that a
        %% ClusterController needs.
        ?assertMatch(#{healthy := false, problems := [{workers, 1, 2}], workers := #{registered := 1, min := 2}}, redwall_status:status(Options#{min_workers => 2})),
        %% A StorageServer stops.
        ok = redwall_storage:stop(Storage),
        ?assertMatch(
            #{healthy := false, problems := [{storage_down, Node}], storages := #{total := 1, up := 0, current := 0}, storage_engine := undefined},
            redwall_status:status(Options)
        ),
        ?assertMatch(#{Node := #{storage := down}}, maps:get(nodes, redwall_status:status(Options))),
        %% A coordinator stops. The other two are a majority.
        ok = peace:stop_server(hd(Ids)),
        %% The stopped coordinator can be the leader of the peace cluster.
        %% The coordinated state then has no answer until the other two
        %% have a leader.
        ok = await(fun() -> maps:get(epoch, redwall_status:status(#{coordinators => Ids})) =:= 1 end, 100),
        Degraded = redwall_status:status(#{coordinators => Ids}),
        ?assertMatch(#{coordinators := #{total := 3, up := 2, majority := 2}}, Degraded),
        ?assert(lists:member({coordinator_down, Node}, maps:get(problems, Degraded))),
        %% The ClusterController stops.
        exit(Controller, kill),
        ok = await(fun() -> not is_process_alive(Controller) end, 100),
        Without = redwall_status:status(#{coordinators => Ids}),
        ?assertMatch(#{healthy := false, controller := undefined, epoch := 1}, Without),
        ?assert(lists:member(no_cluster_controller, maps:get(problems, Without)))
    after
        exit(Controller, kill),
        exit(Worker, kill),
        catch redwall_storage:stop(Storage),
        ok = application:stop(redwall),
        ok = application:stop(peace)
    end.

%% ---------------------------------------------------------------------------
%% Two nodes
%% ---------------------------------------------------------------------------

%% The node of the test has the coordinators, a worker of the class
%% `stateless', the ClusterController and a StorageServer. The second node
%% has a worker of the class `log' and a StorageServer. The epoch has 2
%% LogServers, each on a node of its own.
two_nodes_test_() ->
    {timeout, 60, fun two_nodes/0}.

two_nodes() ->
    ok = distribute(),
    {ok, _} = application:ensure_all_started(redwall),
    Ids = ids(redwall_status_b),
    {ok, Ids, []} = peace:start_cluster(Ids, redwall_cstate:machine(), #{election_timeout_ms => 100, storage => {peace_storage_mem, #{}}}),
    ok = await_read(Ids, 50),
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    {ok, Peer, Second} = peer:start_link(#{name => peer:random_name(), connection => standard_io, args => Args}),
    true = net_kernel:connect_node(Second),
    First = node(),
    {ok, Worker} = redwall_worker:start(#{name => ?WORKER, coordinators => Ids, class => stateless, poll_ms => 50}),
    {ok, Controller} = redwall_cluster_controller:start(#{coordinators => Ids, poll_ms => 50, retry_ms => 20, min_workers => 2, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}}),
    try
        {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall]),
        {ok, _} = peer:call(Peer, redwall_worker, start, [#{name => ?WORKER, coordinators => Ids, class => log, poll_ms => 50}]),
        ok = await(fun() -> epoch(redwall_worker:db_info(?WORKER)) =:= 1 end, 300),
        {ok, Storage1} = redwall_storage:start(#{coordinators => Ids, poll_ms => 5}),
        {ok, Storage2} = peer:call(Peer, redwall_storage, start, [#{coordinators => Ids, poll_ms => 5}]),
        Db = redwall:open(#{proxy => fun() -> hd(maps:get(proxies, redwall_worker:db_info(?WORKER))) end, storage => [Storage1, Storage2]}),
        ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
        Options = #{coordinators => Ids, storages => [Storage1, Storage2], min_workers => 2},
        ok = await(fun() -> maps:get(healthy, redwall_status:status(Options)) end, 100),
        Status = redwall_status:status(Options),
        ?assertMatch(
            #{
                epoch := 1,
                controller := First,
                logs := #{total := 2, up := 2},
                workers := #{registered := 2, min := 2},
                storages := #{total := 2, up := 2, current := 2},
                storage_engine := ets
            },
            Status
        ),
        ?assertEqual(lists:sort([First, Second]), lists:sort(maps:keys(maps:get(nodes, Status)))),
        ?assertMatch(#{First := #{coordinator := up, worker := true, logs := 1}, Second := #{coordinator := none, worker := true, logs := 1}}, maps:get(nodes, Status)),
        #{logs := #{replication := Replication}, fault_tolerance := Tolerance} = Status,
        %% One node can stop without a loss of data if each record is on
        %% the 2 LogServers. The StorageServer of the other node is
        %% current.
        Data =
            case Replication of
                2 -> 1;
                1 -> 0
            end,
        ?assertEqual(Data, maps:get(max_node_failures_without_losing_data, Tolerance)),
        %% With `min_workers' of 2, the stop of either node leaves 1
        %% worker, so no node can stop.
        ?assertEqual(0, maps:get(max_node_failures_without_losing_availability, Tolerance)),
        ?assertEqual([], maps:get(safe_to_stop, Tolerance)),
        %% With `min_workers' of 1, the second node can stop if no data is
        %% lost. The first node has every coordinator, so it cannot stop.
        #{fault_tolerance := Relaxed} = redwall_status:status(Options#{min_workers => 1}),
        ?assertEqual(0, maps:get(max_node_failures_without_losing_availability, Relaxed)),
        ?assertEqual([Second || Data =:= 1], maps:get(safe_to_stop, Relaxed)),
        %% The StorageServer of the second node stops. The stop of the
        %% first node then loses data.
        ok = peer:call(Peer, redwall_storage, stop, [Storage2]),
        Down = redwall_status:status(Options#{min_workers => 1}),
        ?assertMatch(#{healthy := false, problems := [{storage_down, Second}], storages := #{total := 2, up := 1, current := 1}}, Down),
        ?assertMatch(#{fault_tolerance := #{max_node_failures_without_losing_data := 0}}, Down),
        %% The second node stops. Its LogServer and its worker are gone.
        ok = peer:stop(Peer),
        Stopped = redwall_status:status(#{coordinators => Ids, storages => [Storage1], timeout => 300}),
        ?assertMatch(#{healthy := false, logs := #{total := 2, up := 1}}, Stopped),
        ?assert(lists:member({log_down, Second}, maps:get(problems, Stopped))),
        ok = redwall_storage:stop(Storage1)
    after
        catch peer:stop(Peer),
        exit(Controller, kill),
        exit(Worker, kill),
        ok = application:stop(redwall),
        ok = application:stop(peace),
        _ = net_kernel:stop()
    end.

%% ---------------------------------------------------------------------------
%% Three nodes with a backend
%% ---------------------------------------------------------------------------

%% The node of the test has only the process of the coordinated state,
%% which is a backend. Each of the three other nodes has a worker with a
%% candidate for the ClusterController, and a StorageServer. The first
%% epoch has 2 LogServers if it starts before the third worker registers,
%% and 3 otherwise. Each LogServer is on a node of its own.
backend_nodes_test_() ->
    {timeout, 60, fun backend_nodes/0}.

backend_nodes() ->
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
    Nodes = lists:sort([Node || {Node, _Peer} <- Peers]),
    Candidate = #{min_workers => 2, poll_ms => 50, retry_ms => 20, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}},
    Config = #{coordinators => Backend, worker => #{poll_ms => 50, candidate => Candidate}, storage => #{poll_ms => 5}},
    try
        [
            begin
                {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall]),
                {ok, _} = peer:call(Peer, redwall, start_cluster, [main, Config])
            end
         || {_Node, Peer} <- Peers
        ],
        Options = #{coordinators => Backend, min_workers => 2, timeout => 300},
        Complete = fun() ->
            case redwall_status:status(Options) of
                #{healthy := true, workers := #{registered := 3}, storages := #{current := 3}} -> true;
                _Incomplete -> false
            end
        end,
        ok = await(Complete, 500),
        %% Each record is on 2 LogServers. The stop of any one node leaves
        %% a LogServer with each record, 2 workers and 2 StorageServers.
        %% The stop of 2 nodes can lose data.
        #{fault_tolerance := Tolerance} = Status = redwall_status:status(Options),
        ?assertMatch(#{coordinators := #{total := 0, up := 0, majority := 0}, logs := #{replication := 2}}, Status),
        ?assertEqual(#{max_node_failures_without_losing_data => 1, max_node_failures_without_losing_availability => 1, safe_to_stop => Nodes}, Tolerance),
        %% The result is the same for `{local, Server}'.
        ?assertMatch(#{coordinators := #{majority := 0}, fault_tolerance := Tolerance}, redwall_status:status(Options#{coordinators => {local, CState}})),
        %% With `min_workers' of 3, no node can stop.
        ?assertMatch(#{fault_tolerance := #{max_node_failures_without_losing_availability := 0, safe_to_stop := []}}, redwall_status:status(Options#{min_workers => 3})),
        %% The node of the ClusterController stops. The other two nodes
        %% start the next epoch, so the cluster is available. No other
        %% node can stop, because 1 worker is less than `min_workers'.
        #{controller := Controller, epoch := Epoch} = Status,
        ok = peer:stop(proplists:get_value(Controller, Peers)),
        Recovered = fun() ->
            #{epoch := Next, controller := Leader, problems := Problems} = redwall_status:status(Options),
            Next > Epoch andalso Leader =/= undefined andalso Problems =:= [{storage_down, Controller}]
        end,
        ok = await(Recovered, 500),
        ?assertMatch(
            #{workers := #{registered := 2}, fault_tolerance := #{max_node_failures_without_losing_availability := 0, safe_to_stop := []}},
            redwall_status:status(Options)
        )
    after
        [catch peer:stop(Peer) || {_Node, Peer} <- Peers],
        ok = redwall_cstate_local:stop(CState),
        _ = net_kernel:stop()
    end.

%% ---------------------------------------------------------------------------
%% Helpers
%% ---------------------------------------------------------------------------

ids(Prefix) ->
    Tag = erlang:unique_integer([positive]),
    [{list_to_atom(lists:concat([Prefix, Tag, "_", N])), node()} || N <- [1, 2, 3]].

epoch(#{epoch := Epoch, proxies := [_]}) -> Epoch;
epoch(_Info) -> undefined.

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

await_read(_Ids, 0) ->
    error(no_leader);
await_read(Ids, N) ->
    case redwall_cstate:read(Ids, 1000) of
        {ok, _State} ->
            ok;
        _ ->
            timer:sleep(100),
            await_read(Ids, N - 1)
    end.

%% Starts Erlang distribution on the node of the test.
distribute() ->
    _ = os:cmd("epmd -daemon"),
    Name = list_to_atom("redwall_test_" ++ os:getpid()),
    case net_kernel:start(Name, #{name_domain => shortnames}) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok
    end.
