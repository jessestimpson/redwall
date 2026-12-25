-module(redwall_erlfdb_tests).

-include_lib("eunit/include/eunit.hrl").

%% The tests start a FoundationDB server with a cluster file of its own, in
%% a directory below `_build', on a free port of this computer. The tests
%% stop and start this server. No test opens the default cluster file. The
%% environment variables `FDBSERVER' and `FDBCLI' name the programs, if the
%% tests do not find them.
erlfdb_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Fdb) ->
        [
            {atom_to_list(Name), {timeout, 120, fun() -> Test(Fdb) end}}
         || {Name, Test} <- [
                {values, fun values/1},
                {race, fun race/1},
                {options, fun options_test/1},
                {too_large, fun too_large/1},
                {silent_server, fun silent_server/1},
                {crash, fun crash/1},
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

%% The functions of `redwall_cstate' give the replies of the coordinated
%% state, a second application of a value gives the same reply, and a value
%% that does not change the state does not write the key.
values(Fdb) ->
    with_databases(Fdb, 1, fun([Database]) ->
        C = servers(Database, <<"values">>),
        ?assertEqual({ok, redwall_cstate:initial()}, redwall_cstate:read(C)),
        ?assertEqual(not_found, stored(Database, <<"values">>)),
        {ok, 1, Locked} = redwall_cstate:lock(C, 0, a),
        ?assertEqual({ok, 1, Locked}, redwall_cstate:lock(C, 0, a)),
        ?assertEqual({error, {count, 1}}, redwall_cstate:lock(C, 0, b)),
        ok = redwall_cstate:write(C, 1, a, logs(1), undefined),
        {ok, 2, _} = redwall_cstate:lock(C, 1, b),
        ?assertEqual({error, {count, 2}}, redwall_cstate:write(C, 1, a, logs(1), 3)),
        {ok, 1} = redwall_cstate:elect(C, 0, self()),
        ok = redwall_cstate:storage(C, node(), self(), 1000),
        {ok, State} = redwall_cstate:read(C),
        ?assertMatch(
            #{count := 2, owner := b, current := #{epoch := 1}, controller := {1, Pid}} when Pid =:= self(),
            State
        ),
        ?assertEqual(State, binary_to_term(stored(Database, <<"values">>))),
        %% Another cluster in the same database has a state of its own.
        ?assertEqual({ok, redwall_cstate:initial()}, redwall_cstate:read(servers(Database, <<"other">>))),
        ?assertEqual([], redwall_cstate:coordinator_list(C)),
        %% No message of a future stays in the mailbox of the caller.
        ?assertEqual({messages, []}, process_info(self(), messages))
    end).

stored(Database, Cluster) ->
    erlfdb:get(persistent_term:get(Database), redwall_erlfdb:key(Cluster)).

%% 8 processes, each with a database handle of its own, lock the
%% coordinated state at the same time. Each epoch has one lock, and no
%% process reads a count lower than a count that it has seen.
race(Fdb) ->
    with_databases(Fdb, 8, fun(Databases) ->
        Won = lists:append(parallel([fun() -> lock_loop(servers(D, <<"race">>), 100, 0, []) end || D <- Databases])),
        {ok, #{count := Count}} = redwall_cstate:read(servers(hd(Databases), <<"race">>)),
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

%% ---------------------------------------------------------------------------
%% Errors
%% ---------------------------------------------------------------------------

options_test(Fdb) ->
    {ok, _} = application:ensure_all_started([redwall, redwall_erlfdb]),
    Coordinators = redwall_erlfdb:coordinators(<<"options">>),
    Start = fun(Options) -> redwall:start_cluster(options, #{coordinators => Coordinators, coordinator => Options}) end,
    {error, Reason} = Start((options(Fdb))#{host => "127.0.0.1"}),
    ?assertNotEqual(nomatch, string:find(lists:flatten(io_lib:format("~0p", [Reason])), "{unknown_options,[host]}")),
    {ok, _} = Start(options(Fdb)),
    Servers = redwall_cluster:servers(options),
    ?assertEqual({backend, redwall_erlfdb, {{redwall_erlfdb, options}, <<"options">>}}, Servers),
    ?assertMatch({ok, #{count := 0}}, redwall_cstate:read(Servers)),
    ok = redwall:stop_cluster(options),
    ?assertEqual({error, {no_database, {redwall_erlfdb, options}}}, redwall_cstate:read(Servers)),
    ok = application:stop(redwall).

%% A coordinated state above the limit of a value returns the error of
%% FoundationDB, and the state does not change.
too_large(Fdb) ->
    with_databases(Fdb, 1, fun([Database]) ->
        C = servers(Database, <<"too_large">>),
        {ok, 1, _} = redwall_cstate:lock(C, 0, a),
        {ok, State} = redwall_cstate:read(C),
        Large = (logs(1))#{large => binary:copy(<<0>>, 200000)},
        ?assertMatch({error, {erlfdb_error, 2103, _}}, redwall_cstate:write(C, 1, a, Large, undefined)),
        ?assertEqual({ok, State}, redwall_cstate:read(C))
    end).

%% The server runs and does not answer. Four calls at the same time return
%% an error within about the time limit, and leave no process that waits
%% for the server. The next calls succeed when the server answers again.
silent_server(Fdb) ->
    with_databases(Fdb, 1, fun([Database]) ->
        C = servers(Database, <<"silent">>),
        {ok, 1, _} = redwall_cstate:lock(C, 0, a),
        ok = signal(Fdb, "STOP"),
        try
            Calls = [fun() -> redwall_cstate:read(C, 500) end, fun() -> redwall_cstate:lock(C, 1, b, 500) end],
            Before = processes(),
            {Time, Results} = timer:tc(fun() -> parallel(Calls ++ Calls) end, millisecond),
            ?assertEqual(lists:duplicate(4, {error, timeout}), Results),
            ?assert(Time >= 450 andalso Time < 1500, Time),
            ok = await(fun() -> processes() -- Before =:= [] end, 40)
        after
            ok = signal(Fdb, "CONT")
        end,
        ?assertMatch({ok, 2, _}, redwall_cstate:lock(C, 1, b, 30000))
    end).

%% The process of the server ends without a shutdown. After the start, the
%% acknowledged state is present.
crash(Fdb) ->
    with_databases(Fdb, 1, fun([Database]) ->
        C = servers(Database, <<"crash">>),
        {ok, 1, _} = redwall_cstate:lock(C, 0, a),
        ok = redwall_cstate:write(C, 1, a, logs(1), undefined),
        {ok, State} = redwall_cstate:read(C),
        ok = stop_server(Fdb),
        try
            ?assertEqual({error, timeout}, redwall_cstate:read(C, 1000)),
            ?assertEqual({error, timeout}, redwall_cstate:lock(C, 1, b, 1000))
        after
            ok = start_server(Fdb)
        end,
        ?assertEqual({ok, State}, redwall_cstate:read(C, 30000)),
        ?assertMatch({ok, 2, _}, redwall_cstate:lock(C, 1, b))
    end).

%% ---------------------------------------------------------------------------
%% Clusters of redwall
%% ---------------------------------------------------------------------------

%% A cluster starts while FoundationDB does not run, and reaches an epoch
%% after the start of FoundationDB. After the stop of its only Erlang node,
%% a node with the same name starts the cluster in a later epoch without
%% the data.
one_node(Fdb) ->
    ok = distribute(),
    Config = cluster_config(Fdb, <<"one_node">>, 1),
    Name = peer:random_name(),
    ok = stop_server(Fdb),
    try
        First = start_node(Name, Config),
        timer:sleep(500),
        ?assertMatch(#{healthy := false, epoch := undefined}, status(First)),
        ok = start_server(Fdb),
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
        _ = start_server(Fdb),
        _ = net_kernel:stop()
    end.

%% The only Erlang node stops, and a node with another name starts the
%% cluster. The new node cannot know that the LogServers of the old node
%% are lost, so the cluster has no new epoch. After the stop of the
%% cluster and the removal of its key, the cluster starts as a new one.
new_node_name(Fdb) ->
    ok = distribute(),
    Config = cluster_config(Fdb, <<"new_node_name">>, 1),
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
        ok = with_databases(Fdb, 1, fun([Database]) ->
            erlfdb:clear(persistent_term:get(Database), redwall_erlfdb:key(<<"new_node_name">>))
        end),
        {ok, _} = peer:call(Second, redwall, start_cluster, [main, Config]),
        ok = await(fun() -> maps:get(healthy, status(Second)) end, 200),
        ?assertEqual(not_found, get(Second, a)),
        ok = peer:stop(Second)
    after
        _ = net_kernel:stop()
    end.

%% A cluster on three Erlang nodes on this computer. Commits succeed while
%% FoundationDB does not run. The node of the ClusterController then stops.
%% The other two nodes start an epoch after the start of FoundationDB, and
%% have the data.
three_nodes(Fdb) ->
    ok = distribute(),
    Config = cluster_config(Fdb, <<"three_nodes">>, 2),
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
        ok = stop_server(Fdb),
        [ok = set(Peer, {Node, N}, N) || {Node, Peer} <- Peers, N <- lists:seq(1, 20)],
        ?assertMatch(#{healthy := false}, status(Peer1)),
        {value, {Controller, ControllerPeer}, [{_, Rest1}, {_, Rest2}]} = lists:keytake(Controller, 1, Peers),
        ok = peer:stop(ControllerPeer),
        timer:sleep(1000),
        ?assertMatch({error, _}, set(Rest1, late, 1)),
        ok = start_server(Fdb),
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
        _ = start_server(Fdb),
        _ = net_kernel:stop()
    end.

%% Starts an Erlang node with the cluster `main'.
start_node(Name, Config) ->
    Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-kernel", "logger_level", "none", "-pa" | [Path || Path <- code:get_path(), filelib:is_dir(Path)]],
    {ok, Peer, Node} = peer:start_link(#{name => Name, connection => standard_io, args => Args}),
    true = net_kernel:connect_node(Node),
    {ok, _} = peer:call(Peer, application, ensure_all_started, [redwall_erlfdb]),
    {ok, _} = peer:call(Peer, redwall, start_cluster, [main, Config]),
    Peer.

status(Peer) ->
    peer:call(Peer, redwall_status, status, [#{cluster => main}], 20000).

get(Peer, Key) ->
    peer:call(Peer, redwall, transactional, [peer:call(Peer, redwall, open, []), fun(Tx) -> redwall:wait(redwall:get(Tx, Key)) end]).

cluster_config(Fdb, Name, MinWorkers) ->
    Candidate = #{min_workers => MinWorkers, poll_ms => 50, retry_ms => 20, proxy => #{lock_timeout_ms => 200, versions_per_second => 0}},
    #{
        coordinators => redwall_erlfdb:coordinators(Name),
        coordinator => options(Fdb),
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
%% FoundationDB
%% ---------------------------------------------------------------------------

setup() ->
    {ok, Cwd} = file:get_cwd(),
    Dir = filename:join([Cwd, "_build", "redwall_erlfdb_tests", os:getpid()]),
    ok = filelib:ensure_path(Dir),
    Address = "127.0.0.1:" ++ integer_to_list(free_port()),
    ClusterFile = filename:join(Dir, "fdb.cluster"),
    ok = file:write_file(ClusterFile, ["redwall:test@", Address, "\n"]),
    Self = self(),
    Server = spawn(fun() -> server(#{}, monitor(process, Self)) end),
    Fdb = #{dir => Dir, address => Address, cluster_file => ClusterFile, server => Server},
    ok = start_server(Fdb),
    Output = os:cmd(lists:concat(["'", program("FDBCLI", "fdbcli", ["/usr/bin", "/usr/local/bin"]), "' -C '", ClusterFile, "' --timeout 30 --exec 'configure new single ssd'"])),
    ?assertNotEqual(nomatch, string:find(Output, "Database created"), Output),
    {ok, _} = application:ensure_all_started(erlfdb),
    Fdb.

cleanup(Fdb = #{dir := Dir}) ->
    ok = stop_server(Fdb),
    ok = file:del_dir_r(Dir).

start_server(Fdb) ->
    call(Fdb, {start, Fdb}).

%% Ends the process of the server with the signal KILL.
stop_server(Fdb) ->
    call(Fdb, stop).

signal(Fdb, Signal) ->
    call(Fdb, {signal, Signal}).

call(#{server := Server}, Request) ->
    Ref = monitor(process, Server),
    Server ! {Ref, self(), Request},
    receive
        {Ref, Reply} ->
            demonitor(Ref, [flush]),
            Reply;
        {'DOWN', Ref, process, Server, Reason} ->
            {error, Reason}
    after 10000 -> {error, timeout}
    end.

%% The process that owns the port of the server. The shell ends the server
%% at a line on its input, and at the end of the input. The server thus
%% ends also when the Erlang node of the tests ends.
server(State, Monitor) ->
    receive
        {Ref, From, {start, _Fdb}} when is_map_key(port, State) ->
            From ! {Ref, ok},
            server(State, Monitor);
        {Ref, From, {start, #{dir := Dir, address := Address, cluster_file := ClusterFile}}} ->
            Script = "exec 2>/dev/null; \"$@\" >/dev/null 2>&1 </dev/null & echo $!; read _; kill -9 $!; wait",
            Args = ["-c", Script, "sh", program("FDBSERVER", "fdbserver", ["/usr/sbin", "/usr/local/libexec"]), "-p", Address, "-C", ClusterFile, "-d", Dir, "-L", Dir],
            Port = open_port({spawn_executable, "/bin/sh"}, [{args, Args}, {line, 100}, exit_status]),
            receive
                {Port, {data, {eol, Pid}}} -> From ! {Ref, ok}, server(#{port => Port, pid => Pid}, Monitor)
            end;
        {Ref, From, stop} when is_map_key(port, State) ->
            #{port := Port} = State,
            true = port_command(Port, "\n"),
            receive
                {Port, {exit_status, _}} -> From ! {Ref, ok}, server(#{}, Monitor)
            end;
        {Ref, From, stop} ->
            From ! {Ref, ok},
            server(State, Monitor);
        {Ref, From, {signal, Signal}} ->
            #{pid := Pid} = State,
            [] = os:cmd(lists:concat(["kill -", Signal, " ", Pid])),
            From ! {Ref, ok},
            server(State, Monitor);
        {'DOWN', Monitor, process, _, _} ->
            ok
    end.

program(Variable, Name, Dirs) ->
    Named = [Path || Path <- [os:getenv(Variable), os:find_executable(Name)], is_list(Path)],
    case lists:filter(fun filelib:is_regular/1, Named ++ [filename:join(Dir, Name) || Dir <- Dirs]) of
        [Path | _] -> Path;
        [] -> error({program_not_found, Name, "Set " ++ Variable ++ " to the path of the program"})
    end.

free_port() ->
    {ok, Listen} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Port.

%% ---------------------------------------------------------------------------
%% Helpers
%% ---------------------------------------------------------------------------

options(#{cluster_file := ClusterFile}) ->
    #{cluster_file => ClusterFile}.

servers(Database, Cluster) ->
    {backend, redwall_erlfdb, {Database, Cluster}}.

%% Calls `Fun' with the keys of `Count' terms, each with a database.
with_databases(#{cluster_file := ClusterFile}, Count, Fun) ->
    Keys = [{?MODULE, erlang:unique_integer()} || _ <- lists:seq(1, Count)],
    [ok = persistent_term:put(Key, erlfdb:open(list_to_binary(ClusterFile))) || Key <- Keys],
    try
        Fun(Keys)
    after
        [persistent_term:erase(Key) || Key <- Keys]
    end.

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
    Name = list_to_atom("redwall_erlfdb_test_" ++ os:getpid()),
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
