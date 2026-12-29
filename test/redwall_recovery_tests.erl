-module(redwall_recovery_tests).

-include_lib("eunit/include/eunit.hrl").

%% Each test has a new `redwall_cstate_local' process as the coordinated
%% state.
recovery_test_() ->
    {foreach, fun setup/0, fun cleanup/1, [
        fun(Servers) -> {timeout, 30, fun() -> first_recovery(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> second_recovery(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> one_log_left(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> no_log_left(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> partial_replication(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> two_recoveries_at_once(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> sequencer(Servers) end} end
    ]}.

setup() ->
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Servers = {local, CState},
    Servers.

%% Stops the application and the coordinated state of the test.
cleanup({local, CState}) ->
    ok = application:stop(redwall),
    ok = redwall_cstate_local:stop(CState).

options(Servers) ->
    %% `versions_per_second => 0' makes each commit version the previous
    %% one plus 1.
    #{coordinators => Servers, logs => 3, lock_timeout_ms => 200, versions_per_second => 0}.

%% Pushes the record `LSN' of epoch `Epoch' to `Logs'.
push(Epoch, Logs, Prev, LSN, KCV) ->
    [{ok, LSN} = redwall_log:push(redwall_log:ref(Log), Epoch, Prev, LSN, KCV, {Epoch, LSN}) || Log <- Logs],
    ok.

first_recovery(Servers) ->
    {ok, Result} = redwall_recovery:recover(options(Servers)),
    #{epoch := 1, log_system := LogSystem, recovery_version := 0, previous_epoch_end_version := 0} = Result,
    #{epoch := 1, logs := Logs} = LogSystem,
    ?assertEqual(3, length(Logs)),
    [?assertMatch(#{epoch := 1, dv := 0, kcv := 0, stopped_by := undefined}, redwall_log:info(redwall_log:ref(L))) || L <- Logs],
    ?assertMatch({ok, #{count := 1, current := LogSystem, old := []}}, redwall_cstate:read(Servers)).

%% Epoch 1 has acknowledged the LSNs 1 and 2. LSN 3 is on every LogServer
%% and is not acknowledged. LSN 4 is on two LogServers. The recovery keeps
%% the LSNs up to 3, and copies the LSNs 2 and 3.
second_recovery(Servers) ->
    {ok, #{log_system := Old = #{logs := [L1, L2, L3]}}} = redwall_recovery:recover(options(Servers)),
    ok = push(1, [L1, L2, L3], 0, 1, 0),
    ok = push(1, [L1, L2, L3], 1, 2, 1),
    ok = push(1, [L1, L2, L3], 2, 3, 1),
    ok = push(1, [L1, L2], 3, 4, 1),
    {ok, Result} = redwall_recovery:recover(options(Servers)),
    #{epoch := 2, log_system := New, recovery_version := 3, previous_epoch_end_version := 1} = Result,
    #{epoch := 2, logs := NewLogs} = New,
    [
        begin
            ?assertMatch(#{epoch := 2, dv := 3, kcv := 1, stopped_by := undefined}, redwall_log:info(redwall_log:ref(L))),
            ?assertEqual({ok, [{2, 0, {1, 2}}, {3, 2, {1, 3}}]}, redwall_log:peek(redwall_log:ref(L), 0, infinity))
        end
     || L <- NewLogs
    ],
    [?assertMatch(#{stopped_by := 2}, redwall_log:info(redwall_log:ref(L))) || L <- [L1, L2, L3]],
    ?assertEqual({error, stopped}, redwall_log:push(redwall_log:ref(L3), 1, 3, 4, 1, x)),
    ?assertEqual(
        {ok, #{count => 2, owner => maps:get(owner, element(2, redwall_cstate:read(Servers))), current => New, old => [Old#{end_version => 3}], controller => {0, undefined}, storages => #{}, generation => 0, coordinators => {0, []}}},
        redwall_cstate:read(Servers)
    ),
    %% The new epoch accepts the LSN after the Recovery Version.
    ok = push(2, NewLogs, 3, 4, 1).

%% One LogServer of the 3 runs. The recovery keeps every record.
one_log_left(Servers) ->
    {ok, #{log_system := #{logs := Logs = [L1, L2, _L3]}}} = redwall_recovery:recover(options(Servers)),
    ok = push(1, Logs, 0, 1, 0),
    ok = push(1, Logs, 1, 2, 1),
    ok = redwall_log:stop(redwall_log:ref(L1)),
    ok = redwall_log:stop(redwall_log:ref(L2)),
    {ok, Result} = redwall_recovery:recover(options(Servers)),
    #{epoch := 2, log_system := #{logs := [N1 | _]}, recovery_version := 2, previous_epoch_end_version := 1} = Result,
    ?assertEqual({ok, [{2, 0, {1, 2}}]}, redwall_log:peek(redwall_log:ref(N1), 0, infinity)).

%% No LogServer runs. With the option `reset_after_log_loss => false', the
%% recovery fails. The failed recovery has raised the recovery count.
%% Without the option, the recovery resets the database, because the
%% LogServers keep their records in memory.
no_log_left(Servers) ->
    {ok, #{log_system := Old = #{logs := Logs, durability := memory}}} = redwall_recovery:recover(options(Servers)),
    [ok = redwall_log:stop(redwall_log:ref(L)) || L <- Logs],
    ?assertEqual({error, no_replies}, redwall_recovery:recover((options(Servers))#{reset_after_log_loss => false})),
    ?assertMatch({ok, #{count := 2, generation := 0, current := Old, old := []}}, redwall_cstate:read(Servers)),
    ?assertMatch({ok, #{reset := true, epoch := 3, recovery_version := 0}}, redwall_recovery:recover(options(Servers))),
    ?assertMatch({ok, #{generation := 1, current := #{epoch := 3}, old := []}}, redwall_cstate:read(Servers)).

%% An earlier version of redwall started the epoch 1, and sent the body of
%% a record to 2 of the 3 LogServers. The recovery fails while a LogServer
%% of the epoch runs, and resets the database after the loss of all of
%% them.
partial_replication(Servers) ->
    Logs = [{N, element(2, redwall_log:start(#{epoch => 1}))} || N <- [1, 2, 3]],
    {ok, 1, _} = redwall_cstate:lock(Servers, 0, earlier),
    ok = redwall_cstate:write(Servers, 1, earlier, #{epoch => 1, logs => Logs, replication => 2, durability => memory}, undefined),
    ?assertEqual({error, {partial_replication, 1}}, redwall_recovery:recover(options(Servers))),
    [ok = redwall_log:stop(redwall_log:ref(L)) || L <- Logs],
    ?assertMatch({ok, #{reset := true}}, redwall_recovery:recover(options(Servers))).

%% Sequencer A locks the coordinated state and the old LogServers. Before
%% A writes the coordinated state, Sequencer B performs a whole recovery.
%% A does not write, and stops the LogServers that it recruited.
two_recoveries_at_once(Servers) ->
    {ok, #{log_system := #{logs := OldLogs}}} = redwall_recovery:recover(options(Servers)),
    ok = push(1, OldLogs, 0, 1, 0),
    Self = self(),
    Recruit = fun(LogOptions) ->
        {ok, Log} = redwall_log:start(LogOptions),
        Self ! {recruited, Log},
        case get(b_done) of
            undefined ->
                put(b_done, true),
                {ok, B} = redwall_recovery:recover(options(Servers)),
                Self ! {b, B};
            true ->
                ok
        end,
        {ok, Log}
    end,
    ?assertEqual({error, {count, 3}}, redwall_recovery:recover((options(Servers))#{recruit => Recruit})),
    erase(b_done),
    B =
        receive
            {b, Result} -> Result
        after 0 -> error(no_recovery_b)
        end,
    #{epoch := 3, log_system := New, recovery_version := 1, previous_epoch_end_version := 0} = B,
    ?assertMatch({ok, #{count := 3, current := New}}, redwall_cstate:read(Servers)),
    [?assertMatch(#{stopped_by := 3}, redwall_log:info(redwall_log:ref(L))) || L <- OldLogs],
    Recruited = (fun Collect() ->
        receive
            {recruited, Log} -> [Log | Collect()]
        after 0 -> []
        end
    end)(),
    ?assertEqual(3, length(Recruited)),
    [?assertNot(is_process_alive(L)) || L <- Recruited].

%% The processes of two epochs, one after the other. Each process commits
%% the recovery transaction of its epoch, and assigns the LSNs above it.
sequencer(Servers) ->
    {ok, P1} = redwall_epoch:start_link(options(Servers)),
    %% The recovery transaction of epoch 1 has the LSN 1.
    {ok, #{epoch := 1, log_system := #{logs := Logs}, recovery_transaction_version := 1}} = redwall_epoch:recovered(P1),
    [?assertMatch(#{dv := 1, kcv := 0}, redwall_log:info(redwall_log:ref(L))) || L <- Logs],
    [?assertEqual({ok, [{1, 0, recovery_transaction}]}, redwall_log:peek(redwall_log:ref(L), 0, infinity)) || L <- Logs],
    ?assertEqual({ok, 1}, redwall_epoch:read_version(P1)),
    ?assertEqual({ok, 2}, redwall_epoch:commit(P1, a)),
    ?assertEqual({ok, 3}, redwall_epoch:commit(P1, b)),
    {ok, P2} = redwall_epoch:start_link(options(Servers)),
    %% The recovery transaction of epoch 2 has the LSN 1003: the Recovery
    %% Version plus the versions in flight.
    ?assertMatch({ok, #{epoch := 2, recovery_version := 3, recovery_transaction_version := 1003}}, redwall_epoch:recovered(P2)),
    ?assertEqual({ok, 1003}, redwall_epoch:read_version(P2)),
    ?assertEqual({ok, 1004}, redwall_epoch:commit(P2, c)),
    %% The LogServers of the ended epoch store no record.
    ?assertEqual({error, stopped}, redwall_log:push(redwall_log:ref(hd(Logs)), 1, 3, 4, 0, x)),
    %% A process whose recovery fails stops.
    process_flag(trap_exit, true),
    {ok, P3} = redwall_epoch:start_link((options(Servers))#{recruit => fun(_) -> {error, none} end}),
    receive
        {'EXIT', P3, Reason} -> ?assertEqual({shutdown, {recovery, {recruit, none}}}, Reason)
    after 5000 -> error(process_did_not_stop)
    end,
    process_flag(trap_exit, false),
    unlink(P1),
    unlink(P2),
    exit(P1, kill),
    exit(P2, kill).

%% The rules of the Sequencer for the versions.
versions_test() ->
    Options = #{versions_per_second => 0},
    %% The first version of an epoch is 1, or the Recovery Version plus the
    %% versions in flight, or plus `epoch_gap'.
    ?assertEqual(1, redwall_sequencer:first_version(0, Options)),
    ?assertEqual(1007, redwall_sequencer:first_version(7, Options)),
    ?assertEqual(100000007, redwall_sequencer:first_version(7, #{})),
    ?assertEqual(8, redwall_sequencer:first_version(7, #{epoch_gap => 1})),
    %% Without a clock, each version is the previous one plus 1.
    ?assertEqual({ok, 11}, redwall_sequencer:next_version(10, 0, 5000000, 10, Options)),
    %% No version is 1,000 or more above the read version.
    ?assertEqual({ok, 1009}, redwall_sequencer:next_version(1008, 0, 0, 10, Options)),
    ?assertEqual({error, versions_in_flight}, redwall_sequencer:next_version(1009, 0, 0, 10, Options)),
    %% With the clock, a version adds the versions of the time since the
    %% last version: at least 1, and at most the versions of 5 seconds.
    ?assertEqual({ok, 11}, redwall_sequencer:next_version(10, 1000, 1000, 10, #{})),
    ?assertEqual({ok, 20010}, redwall_sequencer:next_version(10, 1000, 21000, 10, #{})),
    ?assertEqual({ok, 5000010}, redwall_sequencer:next_version(10, 0, 60000000, 10, #{})).

%% The coordinated state applies the write of the new log system, and the
%% answer does not arrive. The recovery does not stop the new LogServers,
%% because the coordinated state names them. The next recovery locks them
%% and succeeds.
write_without_answer_test_() ->
    {timeout, 30, fun() ->
        {ok, CState} = redwall_cstate_local:start(#{}),
        Stub = spawn(fun() -> forward(CState) end),
        Options = #{logs => 3, lock_timeout_ms => 200, cstate_timeout_ms => 100},
        try
            ?assertMatch({error, {write_unknown, {timeout, _}}}, redwall_recovery:recover(Options#{coordinators => {local, Stub}})),
            {ok, #{count := 1, current := #{epoch := 1, logs := Logs}}} = redwall_cstate:read({local, CState}),
            ?assertEqual(3, length([Log || Log <- Logs, redwall_log:ref(Log) =/= undefined])),
            ?assertMatch(
                {ok, #{epoch := 2, recovery_version := 0}},
                redwall_recovery:recover(Options#{coordinators => {local, CState}})
            ),
            [?assertMatch(#{stopped_by := 2}, redwall_log:info(redwall_log:ref(Log))) || Log <- Logs],
            %% A refused write stops the new LogServers. The recovery
            %% below locks the count 2, and another recovery raises the
            %% count before its write.
            Started = ets:new(started, [public, bag]),
            Recruit = fun(LogOptions) ->
                {ok, Pid} = redwall_log:start(LogOptions),
                _ =
                    case ets:insert_new(Started, {raised, true}) of
                        true -> {ok, 4, _} = redwall_cstate:lock({local, CState}, 3, other);
                        false -> ok
                    end,
                true = ets:insert(Started, {log, Pid}),
                {ok, Pid}
            end,
            ?assertEqual({error, {count, 4}}, redwall_recovery:recover(Options#{coordinators => {local, CState}, recruit => Recruit})),
            ?assertEqual([false, false, false], [is_process_alive(Pid) || {log, Pid} <- ets:lookup(Started, log)])
        after
            exit(Stub, kill),
            exit(CState, kill)
        end
    end}.

%% Sends each request to the coordinated state `CState' and returns its
%% answer, except for a write of a log system: the coordinated state
%% applies the write, and the caller gets no answer.
forward(CState) ->
    receive
        {'$gen_call', From, Request} ->
            Reply = gen_server:call(CState, Request),
            case Request of
                {propose, {write, _, _, _, _}} -> ok;
                _ -> gen_server:reply(From, Reply)
            end,
            forward(CState)
    end.
