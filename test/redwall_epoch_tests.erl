-module(redwall_epoch_tests).

-include_lib("eunit/include/eunit.hrl").

%% Each test has a new `redwall_cstate_local' process as the coordinated
%% state, with
%% 3 members.
epoch_test_() ->
    {foreach, fun setup/0, fun cleanup/1, [
        fun(Servers) -> {timeout, 30, fun() -> commit(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> commits_at_once(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> batches(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> conflict_in_batch(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> recovery_keeps_commits(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> log_down(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> log_silent(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> transactions(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> versions(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> read_version_of_ended_epoch(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> read_version_with_log_down(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> read_version_with_log_suspended(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> idle_batches(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> shared_read_versions(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> add_member(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> add_silent_member(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> add_member_behind(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> remove_member(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> member_write_without_answer(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> member_change_superseded(Servers) end} end
    ]}.

setup() ->
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Servers = {local, CState},
    Servers.

cleanup({local, CState}) ->
    ok = application:stop(redwall),
    ok = redwall_cstate_local:stop(CState).

%% Starts the process of a new epoch. The result has the process twice,
%% because the tests were written for a Sequencer process and a Proxy
%% process.
epoch(Servers) ->
    epoch(Servers, #{}).

epoch(Servers, Options) ->
    Base = redwall_test_members:options(Servers),
    {ok, Proxy} = redwall_epoch:start(maps:merge(Base, Options)),
    {ok, #{log_system := #{members := Logs}}} = redwall_epoch:recovered(Proxy),
    {Proxy, Proxy, Logs}.

info(Log) ->
    redwall_storage:info(Log).

%% The bodies of the records on the member `Log', as `{LSN, Body}'. A
%% batch gives `{LSN, Entry}' for each entry.
bodies(Log) ->
    {ok, Records} = redwall_storage_log:peek(Log, 0, infinity),
    lists:append([
        case Body of
            {batch, Entries} -> [{LSN, Entry} || Entry <- Entries];
            _ -> [{LSN, Body}]
        end
     || {LSN, _Prev, Body} <- Records
    ]).

%% Returns the reason of the stop of a process. `Monitor' is a monitor that
%% the test started before the stop.
await_down(Monitor) ->
    receive
        {'DOWN', Monitor, process, _Pid, Reason} -> Reason
    after 5000 -> error(still_alive)
    end.

commit(Servers) ->
    {_Sequencer, Proxy, Logs} = epoch(Servers),
    %% The recovery transaction has the LSN 1.
    ?assertEqual({ok, 2}, redwall_epoch:commit(Proxy, a)),
    ?assertEqual({ok, 3}, redwall_epoch:commit(Proxy, b)),
    ?assertEqual({ok, 4}, redwall_epoch:commit(Proxy, c)),
    ?assertEqual(#{epoch => 1, kcv => 4, waiting => 0}, maps:without([stats, members], redwall_epoch:info(Proxy))),
    %% Every member has every LSN. The record 4 carried the KCV 3.
    [?assertMatch(#{version := 4, kcv := 3}, info(L)) || L <- Logs],
    [?assertEqual([{1, recovery_transaction}, {2, a}, {3, b}, {4, c}], bodies(L)) || L <- Logs].

%% Sends one commit from each of `N' clients at the same time. Returns the
%% answers in the order of the clients.
commit_at_once(Proxy, Transactions) ->
    Self = self(),
    Clients = [spawn_link(fun() -> Self ! {self(), redwall_epoch:commit_with_index(Proxy, T, 5000)} end) || T <- Transactions],
    [
        receive
            {Client, Answer} -> Answer
        after 5000 -> error(no_answer)
        end
     || Client <- Clients
    ].

%% 50 clients commit at the same time. Each client gets its own pair of an
%% LSN and an index. The indexes of each LSN start at 0 and have no gap.
commits_at_once(Servers) ->
    {_Sequencer, Proxy, Logs} = epoch(Servers),
    Answers = commit_at_once(Proxy, lists:seq(1, 50)),
    Pairs = lists:sort([{LSN, Index} || {ok, LSN, Index} <- Answers]),
    ?assertEqual(50, length(lists:usort(Pairs))),
    LSNs = lists:usort([LSN || {LSN, _Index} <- Pairs]),
    Last = lists:last(LSNs),
    ?assertEqual(lists:seq(2, Last), LSNs),
    [
        ?assertEqual(lists:seq(0, length(Indexes) - 1), Indexes)
     || LSN <- LSNs, Indexes <- [[Index || {L, Index} <- Pairs, L =:= LSN]]
    ],
    ?assertMatch(#{kcv := Last, waiting := 0}, redwall_epoch:info(Proxy)),
    [?assertMatch(#{version := Last}, info(L)) || L <- Logs].

%% A Proxy with a batch time of 300 ms and at most 20 transactions in a
%% batch. 50 commits at the same time give two batches of 20 transactions
%% and, after the batch time, one batch of 10 transactions.
batches(Servers) ->
    {_Sequencer, Proxy, Logs} = epoch(Servers, #{batch_ms => 300, batch_idle => false, batch_max => 20}),
    Answers = commit_at_once(Proxy, [#{writes => [{N, N}]} || N <- lists:seq(1, 50)]),
    Pairs = lists:sort([{LSN, Index} || {ok, LSN, Index} <- Answers]),
    Expected = [{2, I} || I <- lists:seq(0, 19)] ++ [{3, I} || I <- lists:seq(0, 19)] ++ [{4, I} || I <- lists:seq(0, 9)],
    ?assertEqual(Expected, Pairs),
    [?assertMatch(#{version := 4}, info(L)) || L <- Logs],
    %% A record has the writes of its batch in the order of the indexes.
    Records = lists:usort(lists:append([element(2, redwall_storage_log:peek(L, 1, infinity)) || L <- Logs])),
    lists:foreach(
        fun({LSN, _Prev, {batch, Entries}}) ->
            ?assertEqual(
                [N || {{L, _Index}, {ok, _, _}, N} <- lists:sort(lists:zip3(order(Answers), Answers, lists:seq(1, 50))), L =:= LSN],
                [N || [{set, N, N}] <- Entries]
            )
        end,
        [Record || Record = {_LSN, _Prev, _} <- Records]
    ),
    %% One commit is a batch of one transaction after the batch time.
    Start = erlang:monotonic_time(millisecond),
    ?assertEqual({ok, 5, 0}, redwall_epoch:commit_with_index(Proxy, #{writes => [{a, 1}]}, 5000)),
    ?assert(erlang:monotonic_time(millisecond) - Start >= 300).

%% A Proxy with the default options for a batch, and a batch time of
%% 2,000 ms. A transaction that arrives at an idle Proxy does not wait for
%% the batch time. 200 commits at the same time form batches while an
%% earlier batch is in progress, and none of them waits for the batch
%% time.
idle_batches(Servers) ->
    {_Sequencer, Proxy, Logs} = epoch(Servers, #{batch_ms => 2000}),
    Start = erlang:monotonic_time(millisecond),
    ?assertEqual({ok, 2, 0}, redwall_epoch:commit_with_index(Proxy, #{writes => [{a, 1}]}, 5000)),
    ?assertEqual({ok, 3, 0}, redwall_epoch:commit_with_index(Proxy, #{writes => [{a, 2}]}, 5000)),
    Answers = commit_at_once(Proxy, [#{writes => [{N, N}]} || N <- lists:seq(1, 200)]),
    ?assert(erlang:monotonic_time(millisecond) - Start < 1000),
    Pairs = lists:sort([{LSN, Index} || {ok, LSN, Index} <- Answers]),
    ?assertEqual(200, length(lists:usort(Pairs))),
    LSNs = lists:usort([LSN || {LSN, _Index} <- Pairs]),
    %% The indexes of each LSN start at 0 and have no gap.
    lists:foreach(
        fun(LSN) ->
            Indexes = [Index || {L, Index} <- Pairs, L =:= LSN],
            ?assertEqual(lists:seq(0, length(Indexes) - 1), Indexes)
        end,
        LSNs
    ),
    %% One batch is in progress at a time, so the LSNs have no gap.
    ?assertEqual(lists:seq(4, 3 + length(LSNs)), LSNs),
    #{stats := #{batches := Batches, transactions := 202}} = redwall_epoch:info(Proxy),
    ?assertEqual(2 + length(LSNs), Batches),
    Last = lists:last(LSNs),
    [?assertMatch(#{version := Last}, info(L)) || L <- Logs].

%% 300 clients ask for a read version at the same time. The Proxy answers
%% each of them, and the requests that arrive during a confirmation share
%% the next confirmation. A Proxy with `read_version_share => false' has
%% one confirmation for each request.
shared_read_versions(Servers) ->
    {_Sequencer, Proxy, _Logs} = epoch(Servers),
    {ok, 2} = redwall_epoch:commit(Proxy, #{writes => [{a, 1}]}),
    Ask = fun(P) ->
        Self = self(),
        Clients = [spawn_link(fun() -> Self ! {self(), redwall_epoch:read_version(P)} end) || _ <- lists:seq(1, 300)],
        [
            receive
                {Client, Answer} -> Answer
            after 5000 -> error(no_answer)
            end
         || Client <- Clients
        ]
    end,
    ?assertEqual([{ok, 2}], lists:usort(Ask(Proxy))),
    #{stats := #{read_versions := 300, read_rounds := Rounds}} = redwall_epoch:info(Proxy),
    ?assert(Rounds < 300, Rounds),
    %% A read version after a commit is at or above the commit version.
    {ok, 3} = redwall_epoch:commit(Proxy, #{writes => [{a, 2}]}),
    ?assertEqual({ok, 3}, redwall_epoch:read_version(Proxy)),
    %% The process of a second epoch. Its first version is the Recovery
    %% Version 3 plus 1,000.
    {_, Single, _} = epoch(Servers, #{read_version_share => false}),
    ?assertEqual([{ok, 1003}], lists:usort(Ask(Single))),
    ?assertMatch(#{stats := #{read_versions := 300, read_rounds := 300}}, redwall_epoch:info(Single)).

order(Answers) ->
    [{LSN, Index} || {ok, LSN, Index} <- Answers].

%% Two transactions of one batch read and write one key. The Resolver admits
%% the first one. The second one has a conflict with the first one. The third
%% one writes the key and does not read it, and has no conflict.
%%
%% The order of the batch is the order of the arrival. One process sends the
%% 3 requests, so the order of the arrival is the order of the list. With one
%% process for each request, the third transaction can arrive first, and then
%% the other two have a conflict with it. The batch closes at the third
%% transaction, and the batch time of 5 s does not end before that.
conflict_in_batch(Servers) ->
    {_Sequencer, Proxy, Logs} = epoch(Servers, #{batch_ms => 5000, batch_idle => false, batch_max => 3}),
    {ok, 1} = redwall_epoch:read_version(Proxy),
    Requests = [
        redwall_epoch:commit_request(Proxy, T)
     || T <- [
            #{read_version => 1, reads => [x], writes => [{x, a}]},
            #{read_version => 1, reads => [x], writes => [{x, b}]},
            #{read_version => 1, reads => [y], writes => [{x, c}]}
        ]
    ],
    Answers = [gen_server:receive_response(R, 10000) || R <- Requests],
    ?assertEqual([{reply, {ok, 2, 0}}, {reply, {error, not_committed}}, {reply, {ok, 2, 2}}], Answers),
    [?assertMatch(#{version := 2}, info(L)) || L <- Logs],
    %% The record has 3 entries, and one of them has no transaction.
    Entries = lists:usort([Entry || L <- Logs, {2, Entry} <- bodies(L)]),
    ?assertEqual(3, length(Entries)),
    ?assert(lists:member(no_transaction, Entries)).

%% A recovery keeps every record that the Proxy acknowledged. The Proxy of
%% the ended epoch stops at its next commit.
recovery_keeps_commits(Servers) ->
    {_S1, P1, Logs1} = epoch(Servers),
    [{ok, N} = redwall_epoch:commit(P1, {one, N}) || N <- [2, 3, 4]],
    {S2, P2, Logs2} = epoch(Servers),
    ?assertMatch(
        {ok, #{epoch := 2, recovery_version := 4, recovery_transaction_version := 1004}},
        redwall_epoch:recovered(S2)
    ),
    %% The members of epoch 1 are the members of epoch 2, and have every
    %% record. The record 1004 is the recovery transaction of epoch 2.
    ?assertEqual(lists:sort(Logs1), lists:sort(Logs2)),
    [?assertEqual([{1, recovery_transaction}, {2, {one, 2}}, {3, {one, 3}}, {4, {one, 4}}, {1004, recovery_transaction}], bodies(L)) || L <- Logs2],
    [?assertMatch(#{version := 1004}, info(L)) || L <- Logs2],
    Monitor = erlang:monitor(process, P1),
    ?assertEqual({error, commit_unknown_result}, redwall_epoch:commit(P1, {one, 5})),
    ?assertEqual({shutdown, {member, 5, stopped}}, await_down(Monitor)),
    ?assertEqual({ok, 1005}, redwall_epoch:commit(P2, {two, 1005})),
    ?assertEqual(#{epoch => 2, kcv => 1005, waiting => 0}, maps:without([stats, members], redwall_epoch:info(P2))).

%% One member is not alive. The Proxy cannot acknowledge a commit.
log_down(Servers) ->
    {_Sequencer, Proxy, [L1 | _]} = epoch(Servers),
    {ok, 2} = redwall_epoch:commit(Proxy, a),
    ok = redwall_storage:stop(L1),
    Monitor = erlang:monitor(process, Proxy),
    ?assertEqual({error, commit_unknown_result}, redwall_epoch:commit(Proxy, b)),
    ?assertEqual({shutdown, {member, 3, noproc}}, await_down(Monitor)),
    ?assertEqual({error, commit_unknown_result}, redwall_epoch:commit(Proxy, c)).

%% One member runs and does not answer. The Proxy stops when the
%% record has waited `push_timeout_ms', and does not wait for the time
%% limit of the client.
log_silent(Servers) ->
    {_Sequencer, Proxy, [L1 | _]} = epoch(Servers, #{push_timeout_ms => 100}),
    {ok, 2} = redwall_epoch:commit(Proxy, a),
    Log = L1,
    ok = sys:suspend(Log),
    Monitor = erlang:monitor(process, Proxy),
    try
        {Micros, Result} = timer:tc(redwall_epoch, commit, [Proxy, b, 5000]),
        ?assertEqual({error, commit_unknown_result}, Result),
        ?assert(Micros < 2000000),
        ?assertEqual({shutdown, {member, 3, push_timeout}}, await_down(Monitor))
    after
        ok = sys:resume(Log)
    end.

%% Transactions with read keys. The Resolver rejects a transaction that
%% read a key below a later write.
transactions(Servers) ->
    {_Sequencer, Proxy, Logs} = epoch(Servers),
    %% The first read version of an epoch is the LSN of the recovery
    %% transaction.
    {ok, 1} = redwall_epoch:read_version(Proxy),
    {ok, 2} = redwall_epoch:commit(Proxy, #{read_version => 1, reads => [x], writes => [{x, 1}]}),
    %% The read version follows the commit.
    {ok, 2} = redwall_epoch:read_version(Proxy),
    {ok, 3} = redwall_epoch:commit(Proxy, #{read_version => 2, reads => [x], writes => [{x, 2}]}),
    {ok, 3} = redwall_epoch:read_version(Proxy),
    %% This transaction read `x' at version 2, below the write at version 3.
    ?assertEqual(
        {error, not_committed},
        redwall_epoch:commit(Proxy, #{read_version => 2, reads => [x], writes => [{x, 3}, {y, 3}]})
    ),
    %% The rejected transaction has the LSN 4. The next commit follows it.
    {ok, 5} = redwall_epoch:commit(Proxy, #{read_version => 3, reads => [x, y], writes => [{y, 4}]}),
    %% A read range. The write of `y' at the LSN 5 is above the read
    %% version 4.
    ?assertEqual(
        {error, not_committed},
        redwall_epoch:commit(Proxy, #{read_version => 4, read_ranges => [{a, z}], writes => [{w, 5}]})
    ),
    {ok, 7} = redwall_epoch:commit(Proxy, #{read_version => 5, read_ranges => [{a, z}], writes => [{w, 5}]}),
    ?assertEqual(#{epoch => 1, kcv => 7, waiting => 0}, maps:without([stats, members], redwall_epoch:info(Proxy))),
    [?assertMatch(#{version := 7}, info(L)) || L <- Logs],
    %% The records 4 and 6 have no transaction. Each member has every
    %% body.
    Expected = [
        {1, recovery_transaction},
        {2, [{set, x, 1}]},
        {3, [{set, x, 2}]},
        {4, no_transaction},
        {5, [{set, y, 4}]},
        {6, no_transaction},
        {7, [{set, w, 5}]}
    ],
    [?assertEqual(Expected, bodies(L)) || L <- Logs].

%% The commit versions follow the clock, and a new epoch starts above the
%% MVCC window. A transaction with a read version of the first epoch is too
%% old in the second epoch.
versions(Servers) ->
    Options = #{versions_per_second => 1000000},
    {_S1, P1, _} = epoch(Servers, Options),
    {ok, V1} = redwall_epoch:commit(P1, #{writes => [{x, 1}]}),
    timer:sleep(20),
    {ok, V2} = redwall_epoch:commit(P1, #{read_version => V1, reads => [x], writes => [{x, 2}]}),
    %% 20 ms are 20,000 versions.
    ?assert(V2 >= V1 + 15000, {V1, V2}),
    ?assert(V2 < V1 + 1000000, {V1, V2}),
    {ok, V2} = redwall_epoch:read_version(P1),
    {S2, P2, _} = epoch(Servers, Options),
    {ok, #{recovery_version := V2, recovery_transaction_version := First}} = redwall_epoch:recovered(S2),
    ?assertEqual(V2 + 100000000, First),
    ?assertEqual({ok, First}, redwall_epoch:read_version(P2)),
    %% This transaction read `x' at `V1' and did not see the write at
    %% `V2'. The Resolver of the second epoch has no record of that write.
    ?assertEqual(
        {error, transaction_too_old},
        redwall_epoch:commit(P2, #{read_version => V1, reads => [x], writes => [{x, 3}]})
    ),
    {ok, V4} = redwall_epoch:commit(P2, #{read_version => First, reads => [x], writes => [{x, 4}]}),
    ?assert(V4 > First, {V4, First}).

%% The process of an ended epoch gives no read version, and stops.
read_version_of_ended_epoch(Servers) ->
    {_S1, P1, _} = epoch(Servers),
    {ok, 2} = redwall_epoch:commit(P1, a),
    {ok, 2} = redwall_epoch:read_version(P1),
    {_S2, P2, _} = epoch(Servers),
    {ok, 1003} = redwall_epoch:commit(P2, b),
    Monitor = erlang:monitor(process, P1),
    ?assertMatch({error, _}, redwall_epoch:read_version(P1)),
    ?assertEqual({shutdown, {member, read_version, stopped}}, await_down(Monitor)),
    ?assertEqual({ok, 1003}, redwall_epoch:read_version(P2)).

%% The Proxy gives a read version only if every member confirms the
%% epoch. It stops when a member does not run.
read_version_with_log_down(Servers) ->
    {_Sequencer, Proxy, [L1 | _]} = epoch(Servers),
    {ok, 2} = redwall_epoch:commit(Proxy, a),
    ok = redwall_storage:stop(L1),
    Monitor = erlang:monitor(process, Proxy),
    ?assertMatch({error, _}, redwall_epoch:read_version(Proxy)),
    ?assertEqual({shutdown, {member, read_version, noproc}}, await_down(Monitor)).

%% A member runs and does not answer. The Proxy stops after
%% `push_timeout_ms'.
read_version_with_log_suspended(Servers) ->
    {_Sequencer, Proxy, [L1 | _]} = epoch(Servers, #{push_timeout_ms => 100}),
    {ok, 2} = redwall_epoch:commit(Proxy, a),
    ok = sys:suspend(L1),
    Monitor = erlang:monitor(process, Proxy),
    ?assertMatch({error, _}, redwall_epoch:read_version(Proxy)),
    ?assertEqual({shutdown, {member, read_version, confirm_timeout}}, await_down(Monitor)),
    ok = sys:resume(L1).

%% ---------------------------------------------------------------------------
%% Changes of the members
%% ---------------------------------------------------------------------------

%% Starts `Count' processes that commit without a pause until `stop_writers/1'.
start_writers(Proxy, Count) ->
    [spawn_monitor(fun() -> write(Proxy, []) end) || _ <- lists:seq(1, Count)].

write(Proxy, Acks) ->
    receive
        stop -> exit({acks, Acks})
    after 0 ->
        {ok, LSN} = redwall_epoch:commit(Proxy, #{writes => [{self(), length(Acks)}]}),
        write(Proxy, [LSN | Acks])
    end.

%% The LSNs that the writers have an acknowledgement for.
stop_writers(Writers) ->
    _ = [Pid ! stop || {Pid, _Monitor} <- Writers],
    lists:usort(
        lists:append([
            begin
                {acks, Acks} = await_down(Monitor),
                Acks
            end
         || {_Pid, Monitor} <- Writers
        ])
    ).

members(Servers) ->
    {ok, #{current := #{members := Members}}} = redwall_cstate:read(Servers),
    Members.

lsns(Log) ->
    [LSN || {LSN, _Body} <- bodies(Log)].

await(_Fun, 0) ->
    error(timeout);
await(Fun, Tries) ->
    case Fun() of
        true ->
            ok;
        false ->
            timer:sleep(5),
            await(Fun, Tries - 1)
    end.

%% A follower becomes a member while 4 clients commit. The next recovery has the
%% answer of the added member only, and keeps every acknowledged record.
add_member(Servers) ->
    [A, B, C] = redwall_test_members:members(Servers),
    {_, Proxy, [A]} = epoch(Servers, #{candidates => [A]}),
    ok = await(fun() -> maps:get(version, info(B)) >= 1 end, 1000),
    Writers = start_writers(Proxy, 4),
    timer:sleep(20),
    ?assertEqual({ok, [A, B]}, redwall_epoch:add_member(Proxy, B, 5000)),
    ?assertEqual({ok, [A, B]}, redwall_epoch:add_member(Proxy, B, 5000)),
    ?assertEqual([A, B], members(Servers)),
    ?assertMatch(#{members := [A, B], epoch := 1}, redwall_epoch:info(Proxy)),
    timer:sleep(20),
    Acks = stop_writers(Writers),
    ?assertEqual([], Acks -- lsns(B)),
    %% The added StorageServer reads the coordinated state, and is a member.
    ok = await(fun() -> maps:get(member, info(B)) end, 1000),
    exit(A, kill),
    {_, _, Members} = epoch(Servers, #{candidates => [B, C]}),
    ?assert(lists:member(B, Members)),
    ?assertEqual([], Acks -- lsns(B)).

%% The process abandons the addition of a StorageServer that does not answer. A
%% commit continues, and the epoch does not end.
add_silent_member(Servers) ->
    [A, B, _C] = redwall_test_members:members(Servers),
    {_, Proxy, [A]} = epoch(Servers, #{candidates => [A]}),
    ok = await(fun() -> maps:get(version, info(B)) >= 1 end, 1000),
    ok = sys:suspend(B),
    ?assertMatch({error, {not_added, timeout}}, redwall_epoch:add_member(Proxy, B, 5000)),
    ?assertMatch({ok, _}, redwall_epoch:commit(Proxy, a)),
    ok = sys:resume(B),
    ?assertEqual({ok, [A, B]}, redwall_epoch:add_member(Proxy, B, 5000)),
    ?assertMatch({ok, _}, redwall_epoch:commit(Proxy, b)),
    ?assertEqual([], lsns(A) -- lsns(B)),
    %% A StorageServer that does not run.
    {ok, D} = redwall_storage:start(#{coordinators => Servers}),
    exit(D, kill),
    ?assertMatch({error, {not_added, _}}, redwall_epoch:add_member(Proxy, D, 5000)),
    ?assertMatch({ok, _}, redwall_epoch:commit(Proxy, c)).

%% A StorageServer joins the epoch without the last records. The member does not answer
%% it, so it does not receive them, and the process abandons the addition. The epoch
%% continues.
add_member_behind(Servers) ->
    [A, B, _C] = redwall_test_members:members(Servers),
    {_, Proxy, [A]} = epoch(Servers, #{candidates => [A]}),
    ok = await(fun() -> maps:get(version, info(B)) >= 1 end, 1000),
    ok = sys:suspend(B),
    [{ok, _} = redwall_epoch:commit(Proxy, N) || N <- [1, 2, 3]],
    ok = sys:suspend(A),
    ok = sys:resume(B),
    ?assertMatch({error, {not_added, timeout}}, redwall_epoch:add_member(Proxy, B, 5000)),
    ?assertMatch(#{members := [A]}, redwall_epoch:info(Proxy)),
    ok = sys:resume(A),
    ?assertEqual([A], members(Servers)),
    ?assertMatch({ok, _}, redwall_epoch:commit(Proxy, 4)),
    ?assertEqual({ok, [A, B]}, redwall_epoch:add_member(Proxy, B, 5000)),
    ?assertEqual([], lsns(A) -- lsns(B)).

%% A member leaves while 4 clients commit, and then stops. Every commit succeeds.
%% A follower that read the records from the removed member continues.
remove_member(Servers) ->
    [A, B, C] = redwall_test_members:members(Servers),
    {_, Proxy, [A, B]} = epoch(Servers, #{candidates => [A, B]}),
    Writers = start_writers(Proxy, 4),
    timer:sleep(20),
    ?assertEqual({ok, [B]}, redwall_epoch:remove_member(Proxy, A, 5000)),
    ?assertEqual({ok, [B]}, redwall_epoch:remove_member(Proxy, A, 5000)),
    ?assertEqual([B], members(Servers)),
    exit(A, kill),
    ?assertEqual({error, last_member}, redwall_epoch:remove_member(Proxy, B, 5000)),
    timer:sleep(20),
    Acks = stop_writers(Writers),
    ?assertEqual([], Acks -- lsns(B)),
    Last = lists:last(Acks),
    ok = await(fun() -> maps:get(version, info(C)) >= Last end, 1000),
    ?assertMatch(#{members := [B], epoch := 1}, redwall_epoch:info(Proxy)).

%% The coordinated state does not answer. The process repeats the write, and
%% commits need the members of both sets in that time.
member_write_without_answer(Servers = {local, CState}) ->
    [A, B, _C] = redwall_test_members:members(Servers),
    {_, Proxy, [A, B]} = epoch(Servers, #{candidates => [A, B], cstate_timeout_ms => 50}),
    ok = sys:suspend(CState),
    Self = self(),
    _ = spawn_link(fun() -> Self ! {removed, redwall_epoch:remove_member(Proxy, A, 5000)} end),
    timer:sleep(200),
    ?assertMatch({ok, _}, redwall_epoch:commit(Proxy, a)),
    ?assertEqual(lsns(A), lsns(B)),
    ?assertMatch(#{members := [A, B]}, redwall_epoch:info(Proxy)),
    ?assertEqual({error, busy}, redwall_epoch:remove_member(Proxy, B, 5000)),
    ok = sys:resume(CState),
    receive
        {removed, Result} -> ?assertEqual({ok, [B]}, Result)
    after 5000 -> error(no_answer)
    end,
    ?assertEqual([B], members(Servers)).

%% Another Sequencer has locked the coordinated state. The process changes no
%% member, and continues to wait for the members of both sets.
member_change_superseded(Servers) ->
    [A, B, _C] = redwall_test_members:members(Servers),
    {_, Proxy, [A, B]} = epoch(Servers, #{candidates => [A, B]}),
    {ok, 2, _} = redwall_cstate:lock(Servers, 1, other),
    ?assertEqual({error, superseded}, redwall_epoch:remove_member(Proxy, A, 5000)),
    ?assertEqual({error, superseded}, redwall_epoch:remove_member(Proxy, B, 5000)),
    ?assertEqual([A, B], members(Servers)),
    ?assertMatch(#{members := [A, B]}, redwall_epoch:info(Proxy)).
