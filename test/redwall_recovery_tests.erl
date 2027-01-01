-module(redwall_recovery_tests).

-include_lib("eunit/include/eunit.hrl").

%% Each test has a new `redwall_cstate_local' process as the coordinated
%% state.
recovery_test_() ->
    {foreach, fun setup/0, fun cleanup/1, [
        fun(Servers) -> {timeout, 30, fun() -> first_recovery(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> second_recovery(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> one_member_left(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> no_member_left(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> earlier_version(Servers) end} end,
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
    redwall_test_members:options(Servers).

info(Member) ->
    redwall_storage:info(Member).

%% Pushes the record `LSN' of epoch `Epoch' to `Members'.
push(Epoch, Members, Prev, LSN, KCV) ->
    [{ok, LSN} = redwall_storage_log:push(Member, Epoch, Prev, LSN, KCV, {Epoch, LSN}) || Member <- Members],
    ok.

first_recovery(Servers) ->
    {ok, Result} = redwall_recovery:recover(options(Servers)),
    #{epoch := 1, log_system := LogSystem = #{epoch := 1, members := Members}, recovery_version := 0} = Result,
    ?assertEqual(lists:sort(redwall_test_members:members(Servers)), lists:sort(Members)),
    [?assertMatch(#{joined := 1, version := 0, kcv := 0}, info(M)) || M <- Members],
    ?assertMatch({ok, #{count := 1, current := LogSystem, old := []}}, redwall_cstate:read(Servers)).

%% Epoch 1 has acknowledged the LSNs 1 and 2. LSN 3 is on every member and is
%% not acknowledged. LSN 4 is on two members. The recovery keeps the LSNs up to
%% 3. A StorageServer that was not a member and has the LSN 1 replaces a member
%% that stopped, and receives the LSNs 2 and 3.
second_recovery(Servers) ->
    Options = options(Servers),
    {ok, #{log_system := Old = #{members := Members = [M1, M2, M3]}}} = redwall_recovery:recover(Options),
    ok = push(1, Members, 0, 1, 0),
    [New] = redwall_test_members:start(Servers, 1),
    ok = await_version(New, 1, 200),
    ok = sys:suspend(New),
    ok = push(1, Members, 1, 2, 1),
    ok = push(1, Members, 2, 3, 1),
    ok = push(1, [M1, M2], 3, 4, 1),
    ok = redwall_storage:stop(M1),
    Self = self(),
    Recovery = spawn_link(fun() -> Self ! {self(), redwall_recovery:recover(Options#{candidates => [New], lock_timeout_ms => 1000})} end),
    ok = sys:resume(New),
    Result =
        receive
            {Recovery, Answer} -> Answer
        after 5000 -> error(no_result)
        end,
    {ok, #{epoch := 2, log_system := LogSystem = #{epoch := 2, members := NewMembers}, recovery_version := 3}} = Result,
    ?assertEqual(lists:sort([M2, M3, New]), lists:sort(NewMembers)),
    Records = [{1, 0, {1, 1}}, {2, 1, {1, 2}}, {3, 2, {1, 3}}],
    [
        begin
            ?assertMatch(#{joined := 2, version := 3}, info(M)),
            {ok, All} = redwall_storage_log:peek(M, 0, infinity),
            ?assertEqual(Records, All)
        end
     || M <- NewMembers
    ],
    ?assertMatch(#{rollbacks := 1}, info(M2)),
    ?assertEqual({error, stopped}, redwall_storage_log:push(M3, 1, 3, 4, 1, x)),
    ?assertMatch({ok, #{count := 2, current := LogSystem, generation := 0}}, redwall_cstate:read(Servers)),
    {ok, #{old := Ended}} = redwall_cstate:read(Servers),
    ?assertEqual([Old#{end_version => 3}], Ended),
    %% The new epoch accepts the LSN after the Recovery Version.
    ok = push(2, NewMembers, 3, 4, 1).

await_version(Storage, _Version, 0) ->
    error({version, info(Storage)});
await_version(Storage, Version, N) ->
    case info(Storage) of
        #{version := Version} ->
            ok;
        _ ->
            timer:sleep(10),
            await_version(Storage, Version, N - 1)
    end.

%% One member of the 3 runs. The recovery keeps every record.
one_member_left(Servers) ->
    Options = options(Servers),
    {ok, #{log_system := #{members := Members = [M1, M2, M3]}}} = redwall_recovery:recover(Options),
    ok = push(1, Members, 0, 1, 0),
    ok = push(1, Members, 1, 2, 1),
    ok = redwall_storage:stop(M1),
    ok = redwall_storage:stop(M2),
    {ok, #{epoch := 2, log_system := #{members := [M3]}, recovery_version := 2}} = redwall_recovery:recover(Options),
    ?assertEqual({ok, [{2, 1, {1, 2}}]}, redwall_storage_log:peek(M3, 1, infinity)).

%% No member runs. With the option `reset_after_log_loss => false', the
%% recovery fails. The failed recovery has raised the recovery count. Without
%% the option, the recovery resets the database, because the members keep
%% their records in memory.
no_member_left(Servers) ->
    Options = options(Servers),
    {ok, #{log_system := Old = #{members := Members}}} = redwall_recovery:recover(Options),
    [ok = redwall_storage:stop(M) || M <- Members],
    New = Options#{candidates => redwall_test_members:start(Servers, 1)},
    ?assertEqual({error, no_replies}, redwall_recovery:recover(New#{reset_after_log_loss => false})),
    ?assertMatch({ok, #{count := 2, generation := 0, current := Old, old := []}}, redwall_cstate:read(Servers)),
    ?assertMatch({ok, #{reset := true, epoch := 3, recovery_version := 0}}, redwall_recovery:recover(New)),
    ?assertMatch({ok, #{generation := 1, current := #{epoch := 3}, old := []}}, redwall_cstate:read(Servers)).

%% An earlier version of redwall started the epoch 1 with LogServers. The
%% recovery fails while a LogServer of the epoch runs, and resets the database
%% after the loss of all of them.
earlier_version(Servers) ->
    Logs = [{N, spawn(fun Loop() -> receive {'$gen_call', _, _} -> Loop() end end)} || N <- [1, 2, 3]],
    {ok, 1, _} = redwall_cstate:lock(Servers, 0, earlier),
    ok = redwall_cstate:write(Servers, 1, earlier, #{epoch => 1, logs => Logs, durability => memory}, undefined),
    ?assertEqual({error, no_replies}, redwall_recovery:recover(options(Servers))),
    [exit(Pid, kill) || {_Id, Pid} <- Logs],
    ?assertMatch({ok, #{reset := true}}, redwall_recovery:recover(options(Servers))).

%% Sequencer A locks the coordinated state and the member of the epoch 1.
%% Before A writes the coordinated state, Sequencer B performs a whole
%% recovery. A does not write.
two_recoveries_at_once(Servers) ->
    [M1] = redwall_test_members:start(Servers, 1),
    Options = (options(Servers))#{candidates => [M1]},
    {ok, #{log_system := #{members := [M1]}}} = redwall_recovery:recover(Options),
    ok = push(1, [M1], 0, 1, 0),
    Self = self(),
    %% This candidate of A runs the recovery of B before its answer.
    Candidate = spawn_link(fun() ->
        receive
            {'$gen_call', From, {join, #{epoch := 2}}} ->
                Self ! {b, redwall_recovery:recover(Options)},
                gen_server:reply(From, ok)
        end
    end),
    ?assertEqual({error, {count, 3}}, redwall_recovery:recover(Options#{candidates => [Candidate], lock_timeout_ms => 5000})),
    {ok, #{epoch := 3, log_system := New, recovery_version := 1}} =
        receive
            {b, B} -> B
        after 0 -> error(no_recovery_b)
        end,
    ?assertMatch({ok, #{count := 3, current := New}}, redwall_cstate:read(Servers)),
    ?assertMatch(#{joined := 3, version := 1}, info(M1)).

%% The processes of two epochs, one after the other. Each process commits
%% the recovery transaction of its epoch, and assigns the LSNs above it.
sequencer(Servers) ->
    Options = options(Servers),
    {ok, P1} = redwall_epoch:start_link(Options),
    %% The recovery transaction of epoch 1 has the LSN 1.
    {ok, #{epoch := 1, log_system := #{members := Members}, recovery_transaction_version := 1}} = redwall_epoch:recovered(P1),
    [?assertMatch(#{version := 1, kcv := 0}, info(M)) || M <- Members],
    [?assertEqual({ok, [{1, 0, recovery_transaction}]}, redwall_storage_log:peek(M, 0, infinity)) || M <- Members],
    ?assertEqual({ok, 1}, redwall_epoch:read_version(P1)),
    ?assertEqual({ok, 2}, redwall_epoch:commit(P1, a)),
    ?assertEqual({ok, 3}, redwall_epoch:commit(P1, b)),
    {ok, P2} = redwall_epoch:start_link(Options),
    %% The recovery transaction of epoch 2 has the LSN 1003: the Recovery
    %% Version plus the versions in flight.
    ?assertMatch({ok, #{epoch := 2, recovery_version := 3, recovery_transaction_version := 1003}}, redwall_epoch:recovered(P2)),
    ?assertEqual({ok, 1003}, redwall_epoch:read_version(P2)),
    ?assertEqual({ok, 1004}, redwall_epoch:commit(P2, c)),
    %% The members store no record of the ended epoch.
    ?assertEqual({error, stopped}, redwall_storage_log:push(hd(Members), 1, 3, 4, 0, x)),
    %% A process whose recovery fails stops.
    process_flag(trap_exit, true),
    [exit(M, kill) || M <- Members],
    {ok, P3} = redwall_epoch:start_link(Options#{reset_after_log_loss => false}),
    receive
        {'EXIT', P3, Reason} -> ?assertEqual({shutdown, {recovery, no_replies}}, Reason)
    after 5000 -> error(process_did_not_stop)
    end,
    unlink(P1),
    unlink(P2),
    exit(P1, kill),
    exit(P2, kill),
    process_flag(trap_exit, false).

%% The rules of the Sequencer for the versions.
versions_test() ->
    Options = #{versions_per_second => 0},
    %% The first version of an epoch is 1, or the Recovery Version plus the
    %% versions in flight, or plus `epoch_gap'.
    ?assertEqual(1, redwall_sequencer:first_version(0, 0, Options)),
    ?assertEqual(1007, redwall_sequencer:first_version(7, 0, Options)),
    ?assertEqual(100000007, redwall_sequencer:first_version(7, 0, #{})),
    ?assertEqual(8, redwall_sequencer:first_version(7, 0, #{epoch_gap => 1})),
    %% The first version after a reset is above every version of the generation
    %% before. A later epoch continues from the Recovery Version.
    Start = redwall_sequencer:generation_start(1),
    ?assertEqual(1 bsl 50, Start),
    ?assertEqual(Start + 1, redwall_sequencer:first_version(0, 1, Options)),
    ?assertEqual(Start + 1007, redwall_sequencer:first_version(Start + 7, 1, Options)),
    ?assertEqual([0, 0, 1, 1, 2], [redwall_sequencer:generation(V) || V <- [1, Start, Start + 1, 2 * Start, 2 * Start + 1]]),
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
%% answer does not arrive. The next recovery locks the members and succeeds.
write_without_answer_test_() ->
    {timeout, 30, fun() ->
        {ok, CState} = redwall_cstate_local:start(#{}),
        Servers = {local, CState},
        Stub = spawn(fun() -> forward(CState) end),
        Options = (options(Servers))#{cstate_timeout_ms => 100},
        try
            ?assertMatch({error, {write_unknown, {timeout, _}}}, redwall_recovery:recover(Options#{coordinators => {local, Stub}})),
            {ok, #{count := 1, current := #{epoch := 1, members := Members}}} = redwall_cstate:read(Servers),
            ?assertEqual(3, length(Members)),
            ?assertMatch({ok, #{epoch := 2, recovery_version := 0}}, redwall_recovery:recover(Options)),
            [?assertMatch(#{joined := 2}, info(M)) || M <- Members]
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
