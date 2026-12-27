-module(redwall_postgres_tests).

-include_lib("eunit/include/eunit.hrl").

-define(USER_NAME, "redwall_test").
-define(PASSWORD, "a password of the tests").

%% The tests start a PostgreSQL server and a standby server of it, in a
%% directory below `_build', on two free ports of this computer. The tests
%% stop and start these servers, and use no other server. The environment
%% variable `PG_BIN' names the directory of the programs of PostgreSQL, if
%% the tests do not find it.
postgres_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Pg) ->
        [
            {atom_to_list(Name), {timeout, 120, fun() -> Test(Pg) end}}
         || {Name, Test} <- [
                {first_use, fun first_use/1},
                {values, fun values/1},
                {race, fun race/1},
                {isolation, fun isolation/1},
                {schema, fun schema/1},
                {options, fun options/1},
                {errors, fun errors/1},
                {blocked_statement, fun blocked_statement/1},
                {silent_server, fun silent_server/1},
                {crash, fun crash/1},
                {fsync, fun fsync/1},
                {standby, fun standby/1},
                {failover, fun failover/1},
                {one_node, fun one_node/1},
                {new_node_name, fun new_node_name/1},
                {three_nodes, fun three_nodes/1}
            ]
        ]
    end}.

logs(Epoch) ->
    #{epoch => Epoch, logs => [{log, Epoch, N} || N <- [1, 2, 3]], replication => 2}.

%% ---------------------------------------------------------------------------
%% The backend
%% ---------------------------------------------------------------------------

%% 8 connections use a database without the table at the same time. One
%% lock succeeds. A role without the privilege to create the table gets
%% the error of PostgreSQL.
first_use(Pg) ->
    with_connections(Pg, 8, fun(Connections) ->
        Results = parallel([fun() -> redwall_cstate:lock(servers(C, <<"first">>), 0, C) end || C <- Connections]),
        ?assertMatch([{ok, 1, _}], [Result || Result = {ok, _, _} <- Results]),
        ?assertEqual(7, length([Result || Result = {error, {count, 1}} <- Results]), Results)
    end),
    with_connections(Pg#{database := "template1"}, 1, fun([C]) ->
        {ok, _, _} = sql(C, "CREATE ROLE reader LOGIN PASSWORD 'reader'"),
        %% Each role has this privilege in PostgreSQL 14 and earlier.
        {ok, _, _} = sql(C, "REVOKE CREATE ON SCHEMA public FROM PUBLIC"),
        with_connections(Pg#{database := "template1", username := "reader", password := "reader"}, 1, fun([Reader]) ->
            ?assertMatch({error, {postgres, insufficient_privilege, _}}, redwall_cstate:read(servers(Reader, <<"first">>)))
        end)
    end).

%% The functions of `redwall_cstate' give the replies of the coordinated
%% state, a second application of a value gives the same reply, and a value
%% that does not change the state does not change the row.
values(Pg) ->
    with_connections(Pg, 1, fun([Connection]) ->
        C = servers(Connection, <<"values">>),
        ?assertEqual({ok, redwall_cstate:initial()}, redwall_cstate:read(C)),
        {ok, 1, Locked} = redwall_cstate:lock(C, 0, a),
        ?assertEqual({ok, 1, Locked}, redwall_cstate:lock(C, 0, a)),
        ?assertEqual({error, {count, 1}}, redwall_cstate:lock(C, 0, b)),
        ?assertEqual(1, version(Connection, <<"values">>)),
        ok = redwall_cstate:write(C, 1, a, logs(1), undefined),
        {ok, 2, _} = redwall_cstate:lock(C, 1, b),
        ?assertEqual({error, {count, 2}}, redwall_cstate:write(C, 1, a, logs(1), 3)),
        {ok, 1} = redwall_cstate:elect(C, 0, self()),
        ok = redwall_cstate:storage(C, node(), self(), 1000),
        ?assertEqual(5, version(Connection, <<"values">>)),
        ?assertMatch(
            {ok, #{count := 2, owner := b, current := #{epoch := 1}, controller := {1, Pid}}} when Pid =:= self(),
            redwall_cstate:read(C)
        ),
        %% Another cluster in the same table has a state of its own.
        ?assertEqual({ok, redwall_cstate:initial()}, redwall_cstate:read(servers(Connection, <<"other">>))),
        ?assertEqual([], redwall_cstate:coordinator_list(C))
    end).

version(Connection, Cluster) ->
    {ok, _, [{Version}]} = redwall_postgres_connection:query(
        Connection, "SELECT version FROM redwall_coordinated_state WHERE cluster = $1", [Cluster], infinity
    ),
    Version.

%% 8 processes, each with a connection of its own, lock the coordinated
%% state at the same time. No two locks get the same epoch, and no process
%% reads a count lower than a count that it has seen.
race(Pg) ->
    with_connections(Pg, 8, fun(Connections) ->
        Won = lists:append(parallel([fun() -> lock_loop(servers(C, <<"race">>), 100, 0, []) end || C <- Connections])),
        {ok, #{count := Count}} = redwall_cstate:read(servers(hd(Connections), <<"race">>)),
        ?assert(Count >= 100, Count),
        ?assertEqual(lists:seq(1, Count), lists:sort(Won))
    end).

lock_loop(_C, 0, _Seen, Won) ->
    Won;
lock_loop(C, Tries, Seen, Won) ->
    {ok, #{count := Count}} = redwall_cstate:read(C),
    ?assert(Count >= Seen, {Count, Seen}),
    case redwall_cstate:lock(C, Count, make_ref()) of
        {ok, Epoch, _State} -> lock_loop(C, Tries - 1, Epoch, [Epoch | Won]);
        {error, {count, Actual}} -> lock_loop(C, Tries - 1, Actual, Won)
    end.

%% As `race', with roles that have another default isolation level. No lock
%% returns the error `serialization_failure'.
isolation(Pg) ->
    lists:foreach(
        fun({Role, Level}) ->
            with_connections(Pg, 1, fun([C]) ->
                {ok, _, _} = sql(C, ["CREATE ROLE ", Role, " SUPERUSER LOGIN PASSWORD '", ?PASSWORD, "'"]),
                {ok, _, _} = sql(C, ["ALTER ROLE ", Role, " SET default_transaction_isolation = '", Level, "'"])
            end),
            with_connections(Pg#{username := Role}, 8, fun(Connections) ->
                Name = list_to_binary(Role),
                Won = lists:append(parallel([fun() -> lock_loop(servers(C, Name), 50, 0, []) end || C <- Connections])),
                {ok, #{count := Count}} = redwall_cstate:read(servers(hd(Connections), Name)),
                ?assertEqual(lists:seq(1, Count), lists:sort(Won))
            end)
        end,
        [{"repeatable_read", "repeatable read"}, {"serializable", "serializable"}]
    ).

%% Two roles, each with a schema of its own name, use one table. A cluster
%% with the option `schema' uses a table of that schema.
schema(Pg) ->
    with_connections(Pg, 1, fun([C]) ->
        [
            begin
                {ok, _, _} = sql(C, ["CREATE ROLE ", Role, " SUPERUSER LOGIN PASSWORD '", ?PASSWORD, "'"]),
                {ok, _, _} = sql(C, ["CREATE SCHEMA ", Role])
            end
         || Role <- ["node_a", "node_b"]
        ],
        {ok, _, _} = sql(C, "CREATE SCHEMA \"a \"\"quoted\"\" name\"")
    end),
    with_connections(Pg#{username := "node_a", database := "template1"}, 1, fun([A]) ->
        with_connections(Pg#{username := "node_b", database := "template1"}, 1, fun([B]) ->
            {ok, _, _} = sql(A, "DROP TABLE IF EXISTS public.redwall_coordinated_state"),
            {ok, _, _} = sql(A, "CREATE SCHEMA node_a"),
            ?assertMatch({ok, 1, _}, redwall_cstate:lock(servers(A, <<"schema">>), 0, a)),
            ?assertEqual({error, {count, 1}}, redwall_cstate:lock(servers(B, <<"schema">>), 0, b))
        end)
    end),
    with_connections(Pg, 1, fun([C]) ->
        {backend, redwall_postgres, Key} = redwall_postgres:coordinators(<<"schema">>, #{schema => <<"a \"quoted\" name">>}),
        ?assertMatch({ok, 1, _}, redwall_cstate:lock(servers(C, Key), 0, a)),
        ?assertMatch({ok, #{count := 1}}, redwall_cstate:read(servers(C, Key))),
        ?assertMatch({ok, #{count := 0}}, redwall_cstate:read(servers(C, <<"schema">>))),
        ?assertMatch({error, {postgres, invalid_schema_name, _}}, redwall_cstate:read(servers(C, {<<"missing">>, <<"schema">>})))
    end).

%% ---------------------------------------------------------------------------
%% Errors of the connection
%% ---------------------------------------------------------------------------

options(Pg) ->
    {ok, _} = application:ensure_all_started([redwall, redwall_postgres]),
    Coordinators = redwall_postgres:coordinators(<<"options">>),
    Start = fun(Config) -> redwall:start_cluster(options, Config#{coordinators => Coordinators}) end,
    Failed = fun(Config) ->
        {error, Reason} = Start(Config),
        lists:flatten(io_lib:format("~0p", [Reason]))
    end,
    Options = connection_options(Pg),
    ?assertNotEqual(nomatch, string:find(Failed(#{}), "{missing_option,coordinator}")),
    ?assertNotEqual(nomatch, string:find(Failed(#{coordinator => maps:remove(database, Options)}), "{missing_option,database}")),
    ?assertNotEqual(nomatch, string:find(Failed(#{coordinator => Options#{pool => 1}}), "{unknown_options,[pool]}")),
    {ok, _} = Start(#{coordinator => Options}),
    try
        Servers = redwall_cluster:servers(options),
        ?assertEqual({backend, redwall_postgres, {redwall_postgres_options, <<"options">>}}, Servers),
        ?assertMatch({ok, #{count := 0}}, redwall_cstate:read(Servers)),
        %% The state of the process does not have the password as text.
        State = lists:flatten(io_lib:format("~0p", [sys:get_state(redwall_postgres_options)])),
        ?assertEqual(nomatch, string:find(State, ?PASSWORD))
    after
        ok = redwall:stop_cluster(options)
    end,
    ?assertEqual(undefined, whereis(redwall_postgres_options)),
    ok = application:stop(redwall).

%% A wrong password, and a process that does not run.
errors(Pg) ->
    with_connections(Pg#{password := "wrong"}, 1, fun([C]) ->
        ?assertEqual({error, invalid_password}, redwall_cstate:read(servers(C, <<"errors">>))),
        ?assert(is_process_alive(whereis(C)))
    end),
    ?assertEqual({error, noproc}, redwall_cstate:read(servers(no_connection, <<"errors">>))).

%% Another transaction holds a lock on the row. A read succeeds. A proposal
%% returns an error at its time limit, and the next call uses a new
%% connection. PostgreSQL performs the statement of the proposal after the
%% end of the lock or not at all.
blocked_statement(Pg) ->
    with_connections(Pg, 2, fun([Connection, Other]) ->
        C = servers(Connection, <<"blocked">>),
        {ok, 1, _} = redwall_cstate:lock(C, 0, a),
        {ok, _, _} = sql(Other, "BEGIN"),
        {ok, _, [_]} = sql(Other, "SELECT 1 FROM redwall_coordinated_state WHERE cluster = 'blocked' FOR UPDATE"),
        {Time, Result} = timer:tc(fun() -> redwall_cstate:lock(C, 1, b, 500) end, millisecond),
        ?assertEqual({error, timeout}, Result),
        ?assert(Time >= 450 andalso Time < 1500, Time),
        ?assertMatch({ok, #{count := 1}}, redwall_cstate:read(C, 1000)),
        {ok, _, _} = sql(Other, "COMMIT"),
        ?assertMatch({ok, 2, _}, redwall_cstate:lock(C, 1, b))
    end).

%% A server that accepts a connection and sends nothing. Four calls at the
%% same time return an error within about the time limit.
silent_server(Pg) ->
    {ok, Listen} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    with_connections(Pg#{port := Port}, 1, fun([Connection]) ->
        C = servers(Connection, <<"silent">>),
        {Time, Results} = timer:tc(fun() -> parallel([fun() -> redwall_cstate:read(C, 500) end || _ <- lists:seq(1, 4)]) end, millisecond),
        ?assertEqual(lists:duplicate(4, {error, timeout}), Results),
        ?assert(Time < 1500, Time)
    end),
    ok = gen_tcp:close(Listen).

%% The server stops without a checkpoint. A read and a proposal return an
%% error. After the start, the acknowledged state is present, although the
%% configuration of the server has `synchronous_commit' off.
crash(Pg) ->
    with_connections(Pg, 1, fun([Connection]) ->
        C = servers(Connection, <<"crash">>),
        {ok, 1, _} = redwall_cstate:lock(C, 0, a),
        ok = redwall_cstate:write(C, 1, a, logs(1), undefined),
        {ok, State} = redwall_cstate:read(C),
        ok = pg_ctl(Pg, primary, "stop -m immediate"),
        try
            _ = redwall_cstate:read(C, 1000),
            ?assertEqual({error, econnrefused}, redwall_cstate:read(C, 1000)),
            ?assertEqual({error, econnrefused}, redwall_cstate:lock(C, 1, b, 1000))
        after
            ok = pg_ctl(Pg, primary, "start")
        end,
        ?assertEqual({ok, State}, redwall_cstate:read(C)),
        ?assertMatch({ok, 2, _}, redwall_cstate:lock(C, 1, b))
    end).

%% A server with `fsync' off can lose an acknowledged commit.
fsync(Pg) ->
    with_connections(Pg, 1, fun([Connection]) ->
        C = servers(Connection, <<"fsync">>),
        Set = fun(Sql) ->
            {ok, _, _} = sql(Connection, Sql),
            {ok, _, _} = sql(Connection, "SELECT pg_reload_conf()")
        end,
        Set("ALTER SYSTEM SET fsync = off"),
        try
            ok = await(fun() -> redwall_cstate:read(C) =:= {error, fsync_off} end, 100),
            ?assertEqual({error, fsync_off}, redwall_cstate:lock(C, 0, a))
        after
            Set("ALTER SYSTEM RESET fsync")
        end,
        ok = await(fun() -> redwall_cstate:read(C) =:= {ok, redwall_cstate:initial()} end, 100)
    end).

standby(Pg = #{standby_port := Port}) ->
    with_connections(Pg#{port := Port}, 1, fun([Connection]) ->
        C = servers(Connection, <<"standby">>),
        ?assertEqual({error, not_primary}, redwall_cstate:read(C)),
        ?assertEqual({error, not_primary}, redwall_cstate:lock(C, 0, a))
    end).

%% A primary server with a synchronous standby server. The wait of a proposal
%% for the standby server ends early in three ways: a cancel, the end of the
%% server process, and a crash of the primary server. The primary server then
%% has a change that the standby server does not have. No read and no
%% proposal returns that change until the standby server has it. After a
%% failover, the new primary server has every state that redwall got, and the
%% earlier primary server returns no state.
failover(Pg0) ->
    Pg = Pg0#{port := free_port(), standby_port := free_port()},
    ok = start_pair(Pg, sync_primary, sync_standby),
    try
        %% The setting `client_min_messages' of a server can hide a warning.
        Settings = "synchronous_standby_names = '*'\nclient_min_messages = error\n",
        ok = file:write_file(filename:join(data_dir(Pg, sync_primary), "postgresql.conf"), Settings, [append]),
        ok = pg_ctl(Pg, sync_primary, "reload"),
        with_connections(Pg, 3, fun(Connections = [Connection, _, Admin]) ->
            C = servers(Connection, <<"failover">>),
            ok = await_synchronous(Admin),
            {ok, 1, _} = redwall_cstate:lock(C, 0, {owner, 0}),

            Canceled = interrupted_lock(Pg, Connections, 1, fun(Backend) -> {ok, _, _} = sql(Admin, ["SELECT pg_cancel_backend(", Backend, ")"]) end),
            ?assertEqual({error, not_replicated}, Canceled),
            ok = pg_ctl(Pg, sync_standby, "start"),
            ok = await_synchronous(Admin),
            ?assertMatch({ok, #{count := 2}}, redwall_cstate:read(C)),
            ?assertMatch({ok, 2, _}, redwall_cstate:lock(C, 1, {owner, 1})),

            Terminated = interrupted_lock(Pg, Connections, 2, fun(Backend) -> {ok, _, _} = sql(Admin, ["SELECT pg_terminate_backend(", Backend, ")"]) end),
            ?assertMatch({error, _}, Terminated),
            ok = pg_ctl(Pg, sync_standby, "start"),
            ok = await_synchronous(Admin),
            ?assertMatch({ok, 3, _}, redwall_cstate:lock(C, 2, {owner, 2})),

            Crashed = interrupted_lock(Pg, Connections, 3, fun(_Backend) ->
                ok = pg_ctl(Pg, sync_primary, "stop -m immediate"),
                ok = pg_ctl(Pg, sync_primary, "start")
            end),
            ?assertMatch({error, _}, Crashed),

            %% The standby server starts without a connection to the primary
            %% server, and becomes the primary server.
            ok = file:write_file(filename:join(data_dir(Pg, sync_standby), "postgresql.auto.conf"), "primary_conninfo = ''\n", [append]),
            ok = pg_ctl(Pg, sync_standby, "start"),
            ok = pg_ctl(Pg, sync_standby, "promote"),
            with_connections(Pg#{port := maps:get(standby_port, Pg)}, 1, fun([New]) ->
                N = servers(New, <<"failover">>),
                ?assertMatch({ok, #{count := 3, owner := {owner, 2}}}, redwall_cstate:read(N)),
                ?assertMatch({ok, 4, _}, redwall_cstate:lock(N, 3, new))
            end),
            ?assertEqual({error, timeout}, redwall_cstate:read(C, 500))
        end)
    after
        _ = pg_ctl(Pg, sync_standby, "stop -m immediate"),
        _ = pg_ctl(Pg, sync_primary, "stop -m immediate")
    end.

%% Locks the coordinated state from the count `Count'. The standby server
%% stops between the read and the `UPDATE' of the proposal, and `Interrupt'
%% ends the wait of the `UPDATE'. Returns the result of the lock. The standby
%% server is stopped at the end.
interrupted_lock(Pg, [Connection, Other, Admin], Count, Interrupt) ->
    C = servers(Connection, <<"failover">>),
    Lock = fun(Servers, Timeout) -> redwall_cstate:lock(Servers, Count, {owner, Count}, Timeout) end,
    {ok, _, _} = sql(Admin, "BEGIN"),
    {ok, _, [_]} = sql(Admin, "SELECT 1 FROM redwall_coordinated_state WHERE cluster = 'failover' FOR UPDATE"),
    {_Pid, Monitor} = spawn_monitor(fun() -> exit({result, Lock(servers(Other, <<"failover">>), infinity)}) end),
    %% In a transaction, `pg_stat_activity' does not change after its first read.
    ok = await(fun() -> length(backends(Connection, "wait_event_type = 'Lock'")) =:= 1 end, 200),
    ok = pg_ctl(Pg, sync_standby, "stop -m fast"),
    {ok, _, _} = sql(Admin, "ROLLBACK"),
    ok = await(fun() -> length(backends(Admin, "wait_event = 'SyncRep'")) =:= 1 end, 200),
    [Backend] = backends(Admin, "wait_event = 'SyncRep'"),
    _ = Interrupt(integer_to_list(Backend)),
    Result =
        receive
            {'DOWN', Monitor, process, _, {result, Answer}} -> Answer
        after 10000 -> error(no_result)
        end,
    %% The connection to a server that has started again fails once.
    _ = sql(Admin, "SELECT 1"),
    _ = redwall_cstate:read(C, 500),
    {ok, _, [{Stored}]} = sql(Admin, "SELECT state FROM redwall_coordinated_state WHERE cluster = 'failover'"),
    ?assertMatch(#{count := Locked} when Locked =:= Count + 1, binary_to_term(Stored)),
    [?assertEqual({error, timeout}, redwall_cstate:read(C, 200)) || _ <- lists:seq(1, 5)],
    ?assertEqual({error, timeout}, Lock(C, 200)),
    %% The calls that ended at their time limit leave no server process.
    ok = await(fun() -> backends(Admin, "wait_event = 'SyncRep'") =:= [] end, 200),
    Result.

backends(Connection, Condition) ->
    {ok, _, Rows} = sql(Connection, ["SELECT pid FROM pg_stat_activity WHERE application_name = 'redwall' AND ", Condition]),
    [Pid || {Pid} <- Rows].

await_synchronous(Connection) ->
    await(fun() -> [{<<"sync">>}] =:= element(3, sql(Connection, "SELECT sync_state FROM pg_stat_replication")) end, 200).

%% ---------------------------------------------------------------------------
%% Clusters of redwall
%% ---------------------------------------------------------------------------

%% A cluster starts while PostgreSQL does not run, and reaches an epoch
%% after the start of PostgreSQL. After the stop of its only Erlang node,
%% a node with the same name starts the cluster in a later epoch without
%% the data.
one_node(Pg) ->
    ok = distribute(),
    Config = cluster_config(Pg, <<"one_node">>, 1),
    Name = peer:random_name(),
    ok = pg_ctl(Pg, primary, "stop -m immediate"),
    try
        First = start_node(Name, Config),
        timer:sleep(500),
        ?assertMatch(#{healthy := false, epoch := undefined}, status(First)),
        ok = pg_ctl(Pg, primary, "start"),
        ok = await(fun() -> maps:get(healthy, status(First)) end, 200),
        ok = set(First, a, 1),
        #{epoch := Epoch, generation := 0} = status(First),
        ok = peer:stop(First),
        Second = start_node(Name, Config),
        ok = await(fun() -> maps:get(healthy, status(Second)) end, 200),
        #{epoch := New, generation := 1} = status(Second),
        ?assert(New > Epoch),
        ?assertEqual(not_found, get(Second, a)),
        ok = peer:stop(Second)
    after
        _ = pg_ctl(Pg, primary, "start"),
        _ = net_kernel:stop()
    end.

%% The only Erlang node stops, and a node with another name starts the
%% cluster. The new node cannot know that the LogServers of the old node
%% are lost, so the cluster has no new epoch. After the stop of the
%% cluster and the removal of its row, the cluster starts as a new one.
new_node_name(Pg) ->
    ok = distribute(),
    Config = cluster_config(Pg, <<"new_node_name">>, 1),
    try
        First = start_node(peer:random_name(), Config),
        ok = await(fun() -> maps:get(healthy, status(First)) end, 200),
        ok = set(First, a, 1),
        ok = peer:stop(First),
        Second = start_node(peer:random_name(), Config),
        timer:sleep(3000),
        #{healthy := false, generation := 0, problems := Problems} = status(Second),
        ?assert(lists:keymember(epoch_not_recruited, 1, Problems), Problems),
        ok = peer:call(Second, redwall, stop_cluster, [main]),
        with_connections(Pg, 1, fun([Connection]) ->
            {ok, 1} = sql(Connection, "DELETE FROM redwall_coordinated_state WHERE cluster = 'new_node_name'")
        end),
        {ok, _} = peer:call(Second, redwall, start_cluster, [main, Config]),
        ok = await(fun() -> maps:get(healthy, status(Second)) end, 200),
        ?assertEqual(not_found, get(Second, a)),
        ok = peer:stop(Second)
    after
        _ = net_kernel:stop()
    end.

%% A cluster on three Erlang nodes on this computer. Commits succeed while
%% PostgreSQL does not run. The node of the ClusterController then stops.
%% The other two nodes start an epoch after the start of PostgreSQL, and
%% have the data.
three_nodes(Pg) ->
    ok = distribute(),
    Config = cluster_config(Pg, <<"three_nodes">>, 2),
    Peers = [
        begin
            Peer = start_node(peer:random_name(), Config),
            {peer:call(Peer, erlang, node, []), Peer}
        end
     || _ <- [1, 2, 3]
    ],
    try
        [{_, Peer1} | _] = Peers,
        ok = await(
            fun() ->
                case status(Peer1) of
                    #{healthy := true, workers := #{registered := 3}, storages := #{current := 3}} -> true;
                    _Incomplete -> false
                end
            end,
            300
        ),
        #{controller := Controller, epoch := Epoch, coordinators := Coordinators, fault_tolerance := Tolerance} = status(Peer1),
        ?assertMatch(#{total := 0, up := 0, majority := 0}, Coordinators),
        ?assertEqual(lists:sort([Node || {Node, _} <- Peers]), lists:sort(maps:get(safe_to_stop, Tolerance))),
        ok = pg_ctl(Pg, primary, "stop -m immediate"),
        [ok = set(Peer, {Node, N}, N) || {Node, Peer} <- Peers, N <- lists:seq(1, 20)],
        ?assertMatch(#{healthy := false}, status(Peer1)),
        {value, {Controller, ControllerPeer}, [{_, Rest1}, {_, Rest2}]} = lists:keytake(Controller, 1, Peers),
        ok = peer:stop(ControllerPeer),
        timer:sleep(1000),
        ?assertMatch({error, _}, set(Rest1, late, 1)),
        ok = pg_ctl(Pg, primary, "start"),
        ok = await(fun() -> set(Rest2, late, 2) =:= ok end, 200),
        Expected = [N || {_, _} <- Peers, N <- lists:seq(1, 20)],
        Values = peer:call(Rest1, redwall, transactional, [
            peer:call(Rest1, redwall, open, []),
            fun(Tx) -> [redwall:wait(redwall:get(Tx, {Node, N})) || {Node, _} <- Peers, N <- lists:seq(1, 20)] end
        ]),
        ?assertEqual(Expected, Values),
        #{epoch := New, generation := 0} = status(Rest1),
        ?assert(New > Epoch)
    after
        [catch peer:stop(Peer) || {_Node, Peer} <- Peers],
        _ = pg_ctl(Pg, primary, "start"),
        _ = net_kernel:stop()
    end.

%% Starts an Erlang node with the cluster `main'.
start_node(Name, Config) ->
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    {ok, Peer, Node} = peer:start_link(#{name => Name, connection => standard_io, args => Args}),
    true = net_kernel:connect_node(Node),
    {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall_postgres]),
    {ok, _} = peer:call(Peer, redwall, start_cluster, [main, Config]),
    Peer.

status(Peer) ->
    peer:call(Peer, redwall_status, status, [#{cluster => main}], 20000).

get(Peer, Key) ->
    peer:call(Peer, redwall, transactional, [peer:call(Peer, redwall, open, []), fun(Tx) -> redwall:wait(redwall:get(Tx, Key)) end]).

cluster_config(Pg, Name, MinWorkers) ->
    Candidate = #{min_workers => MinWorkers, poll_ms => 50, retry_ms => 20, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}},
    #{
        coordinators => redwall_postgres:coordinators(Name),
        coordinator => connection_options(Pg),
        worker => #{poll_ms => 50, candidate => Candidate},
        storage => #{poll_ms => 5}
    }.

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
%% PostgreSQL
%% ---------------------------------------------------------------------------

setup() ->
    {ok, _} = application:ensure_all_started(epgsql),
    Bin = pg_bin(),
    {ok, Cwd} = file:get_cwd(),
    Dir = filename:join([Cwd, "_build", "redwall_postgres_tests", os:getpid()]),
    ok = filelib:ensure_path(Dir),
    PasswordFile = filename:join(Dir, "password"),
    ok = file:write_file(PasswordFile, ?PASSWORD),
    Pg = #{bin => Bin, dir => Dir, port => free_port(), standby_port => free_port(), username => ?USER_NAME, password => ?PASSWORD, database => "postgres"},
    ok = start_pair(Pg, primary, standby),
    Pg.

%% Starts a primary server and a standby server of it, on the ports of `Pg'.
start_pair(Pg = #{port := Port, standby_port := StandbyPort, dir := Dir}, PrimaryName, StandbyName) ->
    Primary = data_dir(Pg, PrimaryName),
    Standby = data_dir(Pg, StandbyName),
    PasswordFile = filename:join(Dir, "password"),
    ok = command(Pg, ["initdb -D '", Primary, "' -U ", ?USER_NAME, " -A scram-sha-256 --pwfile='", PasswordFile, "' --no-sync"]),
    %% `synchronous_commit' is off, and the delay of the WAL writer is the
    %% highest one, so that a commit is lost in a crash if redwall does not
    %% set `synchronous_commit'.
    ok = file:write_file(
        filename:join(Primary, "postgresql.conf"),
        [
            "port = ", integer_to_list(Port), "\n",
            "listen_addresses = '127.0.0.1'\n"
            "unix_socket_directories = ''\n"
            "synchronous_commit = off\n"
            "wal_writer_delay = 10000ms\n"
        ],
        [append]
    ),
    ok = pg_ctl(Pg, PrimaryName, "start"),
    ok = command(Pg, ["pg_basebackup -h 127.0.0.1 -p ", integer_to_list(Port), " -U ", ?USER_NAME, " -D '", Standby, "' -R -c fast"]),
    ok = file:write_file(filename:join(Standby, "postgresql.conf"), ["port = ", integer_to_list(StandbyPort), "\n"], [append]),
    pg_ctl(Pg, StandbyName, "start").

cleanup(Pg = #{dir := Dir}) ->
    _ = pg_ctl(Pg, standby, "stop -m immediate"),
    _ = pg_ctl(Pg, primary, "stop -m immediate"),
    ok = file:del_dir_r(Dir).

data_dir(#{dir := Dir}, Server) ->
    filename:join(Dir, Server).

pg_ctl(Pg, Server, Command) ->
    Data = data_dir(Pg, Server),
    command(Pg, ["pg_ctl -w -D '", Data, "' -l '", Data, ".log' ", Command]).

%% PostgreSQL does not start on macOS without a locale.
command(#{bin := Bin, dir := Dir}, Command) ->
    Log = filename:join(Dir, "commands.log"),
    Line = ["LC_ALL=C PGPASSWORD='", ?PASSWORD, "' '", Bin, "'/", Command, " >'", Log, "' 2>&1; echo $?"],
    case string:trim(os:cmd(lists:flatten(Line))) of
        "0" ->
            ok;
        Status ->
            {ok, Output} = file:read_file(Log),
            {error, {lists:flatten(Command), Status, Output}}
    end.

%% The first directory that has the programs of a server. The directory of
%% `pg_config' can have only the programs of a client.
pg_bin() ->
    Named = [Dir || Dir <- [os:getenv("PG_BIN")], is_list(Dir)],
    Config = [string:trim(os:cmd("pg_config --bindir 2>/dev/null"))],
    Installed = lists:append([
        lists:reverse(filelib:wildcard(Pattern))
     || Pattern <- ["/usr/lib/postgresql/*/bin", "/usr/pgsql-*/bin", "/opt/homebrew/opt/postgresql*/bin", "/usr/local/opt/postgresql*/bin"]
    ]),
    HasServer = fun(Dir) ->
        lists:all(fun(Program) -> filelib:is_regular(filename:join(Dir, Program)) end, ["postgres", "initdb", "pg_ctl", "pg_basebackup"])
    end,
    case lists:filter(HasServer, Named ++ Config ++ Installed) of
        [Dir | _] -> Dir;
        [] -> error({no_postgresql_server, "Set PG_BIN to the directory of the programs of a PostgreSQL server"})
    end.

free_port() ->
    {ok, Listen} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Port.

%% ---------------------------------------------------------------------------
%% Helpers
%% ---------------------------------------------------------------------------

connection_options(#{port := Port, username := User, password := Password, database := Database}) ->
    #{host => "127.0.0.1", port => Port, username => User, password => Password, database => Database}.

servers(Connection, Cluster) ->
    {backend, redwall_postgres, {Connection, Cluster}}.

with_connections(Pg, Count, Fun) ->
    Names = [list_to_atom(lists:concat([redwall_postgres_test_, erlang:unique_integer([positive])])) || _ <- lists:seq(1, Count)],
    Pids = [
        begin
            {ok, Pid} = redwall_postgres_connection:start_link(Name, connection_options(Pg)),
            Pid
        end
     || Name <- Names
    ],
    try
        Fun(Names)
    after
        [ok = gen_server:stop(Pid) || Pid <- Pids]
    end.

sql(Connection, Sql) ->
    redwall_postgres_connection:query(Connection, Sql, [], infinity).

parallel(Funs) ->
    Workers = [spawn_monitor(fun() -> exit({result, Fun()}) end) || Fun <- Funs],
    [
        receive
            {'DOWN', Ref, process, Pid, Reason} ->
                {result, Result} = Reason,
                Result
        end
     || {Pid, Ref} <- Workers
    ].

distribute() ->
    _ = os:cmd("epmd -daemon"),
    Name = list_to_atom("redwall_postgres_test_" ++ os:getpid()),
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
