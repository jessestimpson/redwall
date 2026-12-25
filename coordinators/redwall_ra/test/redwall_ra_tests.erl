-module(redwall_ra_tests).

-include_lib("eunit/include/eunit.hrl").

-define(SYSTEM, redwall_ra).

logs(Epoch) ->
    #{epoch => Epoch, logs => [{log, Epoch, N} || N <- [1, 2, 3]], replication => 2}.

%% ---------------------------------------------------------------------------
%% The machine
%% ---------------------------------------------------------------------------

%% The machine gives the state and the reply of
%% `redwall_cstate:transition/2', and releases the log up to the command.
machine_test() ->
    S0 = redwall_ra_machine:init(#{}),
    ?assertEqual(redwall_cstate:initial(), S0),
    lists:foldl(
        fun(Value, State) ->
            {Next, Reply} = redwall_cstate:transition(Value, State),
            ?assertEqual(
                {Next, Reply, [{release_cursor, 7, Next}]},
                redwall_ra_machine:apply(#{index => 7}, Value, State)
            ),
            Next
        end,
        S0,
        [{lock, 0, a}, {write, 1, a, logs(1), undefined}, {lock, 0, b}, {elect, 0, self()}, unknown]
    ).

%% ---------------------------------------------------------------------------
%% Three coordinators on one node
%% ---------------------------------------------------------------------------

one_node_test_() ->
    {foreach, fun setup/0, fun cleanup/1, [
        with(fun values/1),
        with(fun restart/1),
        with(fun form_again/1),
        with(fun silent_coordinator/1),
        with(fun race/1),
        with(fun snapshot/1)
    ]}.

with(Fun) ->
    fun(Context) -> {timeout, 60, fun() -> Fun(Context) end} end.

setup() ->
    Dir = temp_dir(),
    ok = redwall_ra:start(#{dir => Dir}),
    Tag = erlang:unique_integer([positive]),
    Servers = [{list_to_atom(lists:concat([redwall_ra_t, Tag, "_", N])), node()} || N <- [1, 2, 3]],
    ok = redwall_ra:form(Servers),
    #{dir => Dir, servers => Servers}.

cleanup(#{dir := Dir}) ->
    _ = redwall_ra:stop(),
    ok = application:stop(ra),
    ok = file:del_dir_r(Dir).

%% The functions of `redwall_cstate' give the replies of the coordinated
%% state, and a second application of a value gives the same reply.
values(#{servers := Servers}) ->
    C = redwall_ra:coordinators(Servers),
    ?assertEqual({ok, redwall_cstate:initial()}, redwall_cstate:read(C)),
    {ok, 1, Locked} = redwall_cstate:lock(C, 0, a),
    ?assertEqual({ok, 1, Locked}, redwall_cstate:lock(C, 0, a)),
    ?assertEqual({error, {count, 1}}, redwall_cstate:lock(C, 0, b)),
    ok = redwall_cstate:write(C, 1, a, logs(1), undefined),
    {ok, 2, _} = redwall_cstate:lock(C, 1, b),
    ?assertEqual({error, {count, 2}}, redwall_cstate:write(C, 1, a, logs(1), 3)),
    {ok, 1} = redwall_cstate:elect(C, 0, self()),
    ok = redwall_cstate:storage(C, node(), self(), 1000),
    ?assertMatch(
        {ok, #{count := 2, owner := b, current := #{epoch := 1}, controller := {1, Pid}}} when Pid =:= self(),
        redwall_cstate:read(C)
    ),
    ?assertEqual(Servers, redwall_cstate:coordinator_list(C)).

%% The coordinated state stays after the stop of every coordinator, and
%% `start/1' starts the coordinators again.
restart(#{servers := Servers, dir := Dir}) ->
    C = redwall_ra:coordinators(Servers),
    {ok, 1, _} = redwall_cstate:lock(C, 0, a),
    ok = redwall_cstate:write(C, 1, a, logs(1), undefined),
    ?assertEqual(ok, redwall_ra:start(#{dir => Dir})),
    ?assertMatch({error, {already_started, _}}, redwall_ra:start(#{dir => Dir ++ "_other"})),
    ok = redwall_ra:stop(),
    ?assertMatch({error, {no_answer, [_, _, _]}}, redwall_cstate:read(C, 500)),
    ?assertMatch({error, {not_ready, [_]}}, redwall_ra:form(Servers)),
    ok = redwall_ra:start(#{dir => Dir}),
    ok = await(fun() -> element(1, redwall_cstate:read(C, 1000)) =:= ok end, 100),
    {ok, State} = redwall_cstate:read(C),
    ?assertEqual(logs(1), maps:get(current, State)),
    ?assertEqual(1, maps:get(count, State)).

%% `form/1' does not form a second cluster with a coordinator that exists,
%% also when the majority of the list is new. The first cluster keeps its
%% state.
form_again(#{servers := Servers = [First | _]}) ->
    C = redwall_ra:coordinators(Servers),
    {ok, 1, _} = redwall_cstate:lock(C, 0, a),
    ?assertEqual({error, {already_formed, Servers}}, redwall_ra:form(Servers)),
    New = [{redwall_ra_new_1, node()}, {redwall_ra_new_2, node()}],
    ?assertEqual({error, {already_formed, [First]}}, redwall_ra:form([First | New])),
    ?assertEqual([], redwall_ra:registered(New)),
    ?assertMatch({ok, #{count := 1}}, redwall_cstate:read(C)).

%% A coordinator that runs and does not answer. A call with this
%% coordinator first in the list returns the reply of another one within
%% the time limit. With two such coordinators, there is no majority, and
%% the call returns an error within about the time limit.
silent_coordinator(#{servers := Servers}) ->
    {ok, _, Leader} = ra:members(hd(Servers)),
    [Silent, Other] = lists:delete(Leader, Servers),
    C = redwall_ra:coordinators([Silent, Leader, Other]),
    ok = sys:suspend(Silent),
    {Time, Result} = timer:tc(fun() -> redwall_cstate:lock(C, 0, a, 1500) end, millisecond),
    ?assertMatch({ok, 1, _}, Result),
    ?assert(Time < 1500, Time),
    ok = sys:suspend(Other),
    {LostTime, Lost} = timer:tc(fun() -> redwall_cstate:read(C, 1500) end, millisecond),
    ?assertMatch({error, {no_answer, _}}, Lost),
    ?assert(LostTime < 2500, LostTime),
    ok = sys:resume(Silent),
    ok = sys:resume(Other),
    ok = await(fun() -> element(1, redwall_cstate:read(C, 1000)) =:= ok end, 100),
    ?assertMatch({ok, #{count := 1}}, redwall_cstate:read(C)).

%% 8 processes lock the coordinated state at the same time, while the
%% leader of ra stops and starts 5 times. Each process names the
%% coordinators in another order. No two locks get the same epoch. A read
%% after a lock, or after another read of the same process, does not
%% return a lower count.
race(#{servers := Servers = [S1, S2, S3]}) ->
    Orders = [[S1, S2, S3], [S2, S3, S1], [S3, S1, S2]],
    Stop = atomics:new(1, []),
    Workers = [
        spawn_monitor(fun() ->
            Order = lists:nth(N rem 3 + 1, Orders),
            exit({epochs, lock_loop(redwall_ra:coordinators(Order), Stop, 0, [])})
        end)
     || N <- lists:seq(1, 8)
    ],
    lists:foreach(
        fun(_) ->
            timer:sleep(200),
            {ok, _, Leader} = ra:members(Servers),
            ok = ra:stop_server(?SYSTEM, Leader),
            timer:sleep(200),
            ok = ra:restart_server(?SYSTEM, Leader)
        end,
        lists:seq(1, 5)
    ),
    ok = atomics:put(Stop, 1, 1),
    Epochs = lists:append([
        receive
            {'DOWN', Ref, process, Pid, Reason} ->
                {epochs, Won} = Reason,
                Won
        end
     || {Pid, Ref} <- Workers
    ]),
    ?assert(length(Epochs) > 100, length(Epochs)),
    ?assertEqual(length(Epochs), length(lists:usort(Epochs))).

lock_loop(C, Stop, Seen, Won) ->
    case atomics:get(Stop, 1) of
        1 ->
            Won;
        0 ->
            case redwall_cstate:read(C, 1000) of
                {ok, #{count := Count}} when Count < Seen ->
                    exit({stale_read, Count, Seen});
                {ok, #{count := Count}} ->
                    case redwall_cstate:lock(C, Count, make_ref(), 1000) of
                        {ok, Epoch, _State} -> lock_loop(C, Stop, Epoch, [Epoch | Won]);
                        {error, _Reason} -> lock_loop(C, Stop, Count, Won)
                    end;
                {error, _Reason} ->
                    lock_loop(C, Stop, Seen, Won)
            end
    end.

%% After 5,000 values, each coordinator has a snapshot of the coordinated
%% state. The state is equal after a restart from the snapshot.
snapshot(#{servers := Servers, dir := Dir}) ->
    C = redwall_ra:coordinators(Servers),
    {ok, 1, _} = redwall_cstate:lock(C, 0, a),
    {ok, _, Leader} = ra:members(hd(Servers)),
    Self = self(),
    [ok = ra:pipeline_command(Leader, {storage, node(), Self}, N, normal) || N <- lists:seq(1, 5000)],
    ok = redwall_cstate:storage(C, last@node, Self, 30000),
    {ok, State} = redwall_cstate:read(C),
    HasSnapshot = fun(Server) -> maps:get(snapshot_index, ra:key_metrics(Server), 0) > 0 end,
    ok = await(fun() -> lists:all(HasSnapshot, Servers) end, 200),
    ok = redwall_ra:stop(),
    ok = redwall_ra:start(#{dir => Dir}),
    ok = await(fun() -> redwall_cstate:read(C, 1000) =:= {ok, State} end, 100).

%% ---------------------------------------------------------------------------
%% Three nodes
%% ---------------------------------------------------------------------------

%% A cluster of redwall on three Erlang nodes on this computer, with a
%% coordinator on each node. The node of the leader of ra stops. The other
%% two nodes elect a leader, a commit succeeds, and the data stays.
nodes_test_() ->
    {timeout, 120, fun three_nodes/0}.

three_nodes() ->
    ok = distribute(),
    Dir = temp_dir(),
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    Peers = [
        begin
            {ok, Peer, Node} = peer:start_link(#{name => peer:random_name(), connection => standard_io, args => Args}),
            true = net_kernel:connect_node(Node),
            {Node, Peer}
        end
     || _ <- [1, 2, 3]
    ],
    Servers = [{redwall_ra_c, Node} || {Node, _Peer} <- Peers],
    C = redwall_ra:coordinators(Servers),
    Candidate = #{min_workers => 2, poll_ms => 50, retry_ms => 20, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}},
    Config = #{coordinators => C, worker => #{poll_ms => 50, candidate => Candidate}, storage => #{poll_ms => 5}},
    try
        [First | Others] = Peers,
        Start = fun({Node, Peer}) ->
            ok = peer:call(Peer, redwall_ra, start, [#{dir => filename:join(Dir, Node)}])
        end,
        Start(First),
        %% Two nodes have no ra system.
        ?assertEqual({error, {not_ready, lists:sort([Node || {Node, _} <- Others])}}, redwall_ra:form(Servers)),
        lists:foreach(Start, Others),
        ok = redwall_ra:form(Servers),
        [
            begin
                {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall]),
                {ok, _} = peer:call(Peer, redwall, start_cluster, [main, Config])
            end
         || {_Node, Peer} <- Peers
        ],
        Options = #{coordinators => C, min_workers => 2, timeout => 1000},
        Complete = fun() ->
            case redwall_status:status(Options) of
                #{healthy := true, workers := #{registered := 3}, storages := #{current := 3}} -> true;
                _Incomplete -> false
            end
        end,
        ok = await(Complete, 300),
        %% Each node has a coordinator, so one node can stop, and the stop
        %% of two nodes leaves no majority.
        ?assertMatch(
            #{coordinators := #{total := 3, up := 3, majority := 2}, fault_tolerance := #{max_node_failures_without_losing_availability := 1}},
            redwall_status:status(Options)
        ),
        {ok, _, {_, LeaderNode}} = ra:members(Servers),
        {value, {LeaderNode, LeaderPeer}, Rest = [{_, Peer1}, {_, Peer2}]} = lists:keytake(LeaderNode, 1, Peers),
        ok = set(Peer1, a, 1),
        {ok, #{count := Before}} = redwall_cstate:read(C),
        ok = peer:stop(LeaderPeer),
        ok = await(fun() -> element(1, redwall_cstate:read(C, 1000)) =:= ok end, 100),
        Degraded = redwall_status:status(Options),
        ?assertMatch(#{coordinators := #{total := 3, up := 2, majority := 2}, fault_tolerance := #{safe_to_stop := []}}, Degraded),
        ?assert(lists:member({coordinator_down, LeaderNode}, maps:get(problems, Degraded))),
        {ok, _, {_, NewLeaderNode}} = ra:members([{redwall_ra_c, Node} || {Node, _} <- Rest]),
        ?assert(lists:keymember(NewLeaderNode, 1, Rest)),
        ok = await(fun() -> set(Peer2, b, 2) =:= ok end, 100),
        ?assertEqual({1, 2}, peer:call(Peer1, redwall, transactional, [peer:call(Peer1, redwall, open, []), fun(Tx) -> {redwall:wait(redwall:get(Tx, a)), redwall:wait(redwall:get(Tx, b))} end])),
        %% The stop of a node with a LogServer ends the epoch, so the
        %% coordinated state has changed on the two nodes.
        {ok, #{count := After}} = redwall_cstate:read(C),
        ?assert(After > Before, {Before, After})
    after
        [catch peer:stop(Peer) || {_Node, Peer} <- Peers],
        _ = net_kernel:stop(),
        _ = file:del_dir_r(Dir)
    end.

%% Writes a key on the node of `Peer', and returns an error if the
%% transaction fails.
set(Peer, Key, Value) ->
    try
        Db = peer:call(Peer, redwall, open, []),
        peer:call(Peer, redwall, transactional, [Db, fun(Tx) -> redwall:set(Tx, Key, Value) end])
    catch
        Class:Reason -> {error, {Class, Reason}}
    end.

%% ---------------------------------------------------------------------------
%% Helpers
%% ---------------------------------------------------------------------------

temp_dir() ->
    {ok, Cwd} = file:get_cwd(),
    Dir = filename:join([Cwd, "_build", "redwall_ra_tests", os:getpid(), integer_to_list(erlang:unique_integer([positive]))]),
    ok = filelib:ensure_path(Dir),
    Dir.

distribute() ->
    _ = os:cmd("epmd -daemon"),
    Name = list_to_atom("redwall_ra_test_" ++ os:getpid()),
    case net_kernel:start(Name, #{name_domain => shortnames}) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok
    end.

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
