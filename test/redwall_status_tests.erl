-module(redwall_status_tests).

-include_lib("eunit/include/eunit.hrl").

%% The test of `redwall_status:status/1' without coordinators, on four
%% Erlang nodes on this computer. The tests with coordinators are in
%% `redwall_peace_status_tests'.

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
                #{healthy := true, workers := #{registered := 3}, storages := #{current := 3}, logs := #{up := 3}} -> true;
                _Incomplete -> false
            end
        end,
        ok = await(Complete, 500),
        %% The leader has widened the epoch to 3 LogServers. The stop of
        %% any one node leaves 2 workers. The stop of any 2 nodes leaves a
        %% LogServer with each record and a StorageServer.
        #{fault_tolerance := Tolerance} = Status = redwall_status:status(Options),
        ?assertMatch(#{coordinators := #{total := 0, up := 0, majority := 0}, logs := #{total := 3, up := 3}}, Status),
        ?assertEqual(#{max_node_failures_without_losing_data => 2, max_node_failures_without_losing_availability => 1, safe_to_stop => Nodes}, Tolerance),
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

distribute() ->
    _ = os:cmd("epmd -daemon"),
    Name = list_to_atom("redwall_test_" ++ os:getpid()),
    case net_kernel:start(Name, #{name_domain => shortnames}) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok
    end.
