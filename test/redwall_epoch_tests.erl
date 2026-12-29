-module(redwall_epoch_tests).

-include_lib("eunit/include/eunit.hrl").

%% Each test has a new `redwall_cstate_local' process as the coordinated
%% state, with
%% 3 LogServers and a replication degree of 2.
epoch_test_() ->
    {foreach, fun setup/0, fun cleanup/1, [
        fun(Servers) -> {timeout, 30, fun() -> commit(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> commits_at_once(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> storage_lag(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> delayed_commits(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> delayed_batches(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> delayed_at_stop(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> planted_rate_defects(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> batches(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> conflict_in_batch(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> recovery_keeps_commits(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> log_down(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> log_silent(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> transactions(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> versions(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> read_version_of_ended_epoch(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> read_version_with_log_down(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> idle_batches(Servers) end} end,
        fun(Servers) -> {timeout, 30, fun() -> shared_read_versions(Servers) end} end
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
    Base = #{coordinators => Servers, logs => 3, replication => 2, lock_timeout_ms => 200, versions_per_second => 0},
    {ok, Proxy} = redwall_epoch:start(maps:merge(Base, Options)),
    {ok, #{log_system := #{logs := Logs}}} = redwall_epoch:recovered(Proxy),
    {Proxy, Proxy, Logs}.

info(Log) ->
    redwall_log:info(redwall_log:ref(Log)).

%% The bodies of the records on the LogServer `Log', as `{LSN, Body}'. A
%% batch gives `{LSN, Entry}' for each entry.
bodies(Log) ->
    {ok, Records} = redwall_log:peek(redwall_log:ref(Log), 0, infinity),
    lists:append([
        case Body of
            {batch, Entries} -> [{LSN, Entry} || Entry <- Entries];
            _ -> [{LSN, Body}]
        end
     || {LSN, _Prev, {body, Body}} <- Records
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
    ?assertEqual(#{epoch => 1, kcv => 4, waiting => 0}, maps:remove(stats, redwall_epoch:info(Proxy))),
    %% Every LogServer has every LSN. The record 4 carried the KCV 3.
    [?assertMatch(#{dv := 4, kcv := 3}, info(L)) || L <- Logs],
    %% Each body is on 2 of the 3 LogServers.
    All = lists:append([bodies(L) || L <- Logs]),
    [
        ?assertEqual(2, length([x || {LSN, B} <- All, LSN =:= N, B =:= Body]))
     || {N, Body} <- [{1, recovery_transaction}, {2, a}, {3, b}, {4, c}]
    ],
    ?assertEqual(8, length(All)).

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
    [?assertMatch(#{dv := Last}, info(L)) || L <- Logs].

%% A Proxy with a batch time of 300 ms and at most 20 transactions in a
%% batch. 50 commits at the same time give two batches of 20 transactions
%% and, after the batch time, one batch of 10 transactions.
batches(Servers) ->
    {_Sequencer, Proxy, Logs} = epoch(Servers, #{batch_ms => 300, batch_idle => false, batch_max => 20}),
    Answers = commit_at_once(Proxy, [#{writes => [{N, N}]} || N <- lists:seq(1, 50)]),
    Pairs = lists:sort([{LSN, Index} || {ok, LSN, Index} <- Answers]),
    Expected = [{2, I} || I <- lists:seq(0, 19)] ++ [{3, I} || I <- lists:seq(0, 19)] ++ [{4, I} || I <- lists:seq(0, 9)],
    ?assertEqual(Expected, Pairs),
    [?assertMatch(#{dv := 4}, info(L)) || L <- Logs],
    %% A record has the writes of its batch in the order of the indexes.
    Records = lists:usort(lists:append([element(2, redwall_log:peek(redwall_log:ref(L), 1, infinity)) || L <- Logs])),
    lists:foreach(
        fun({LSN, _Prev, {body, {batch, Entries}}}) ->
            ?assertEqual(
                [N || {{L, _Index}, {ok, _, _}, N} <- lists:sort(lists:zip3(order(Answers), Answers, lists:seq(1, 50))), L =:= LSN],
                [N || [{set, N, N}] <- Entries]
            )
        end,
        [Record || Record = {_LSN, _Prev, {body, _}} <- Records]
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
    [?assertMatch(#{dv := Last}, info(L)) || L <- Logs].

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
    [?assertMatch(#{dv := 2}, info(L)) || L <- Logs],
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
        {ok, #{epoch := 2, recovery_version := 4, previous_epoch_end_version := 3, recovery_transaction_version := 1004}},
        redwall_epoch:recovered(S2)
    ),
    [?assertMatch(#{stopped_by := 2}, info(L)) || L <- Logs1],
    %% The recovery copied the record 4, which is above the PEV. The record
    %% 1004 is the recovery transaction of epoch 2.
    [?assertEqual([{4, {one, 4}}], [R || R = {LSN, _} <- bodies(L), LSN < 1004]) || L <- Logs2],
    [?assertMatch(#{dv := 1004}, info(L)) || L <- Logs2],
    Monitor = erlang:monitor(process, P1),
    ?assertEqual({error, commit_unknown_result}, redwall_epoch:commit(P1, {one, 5})),
    ?assertEqual({shutdown, {log, 5, stopped}}, await_down(Monitor)),
    ?assertEqual({ok, 1005}, redwall_epoch:commit(P2, {two, 1005})),
    ?assertEqual(#{epoch => 2, kcv => 1005, waiting => 0}, maps:remove(stats, redwall_epoch:info(P2))).

%% One LogServer is not alive. The Proxy cannot acknowledge a commit.
log_down(Servers) ->
    {_Sequencer, Proxy, [L1 | _]} = epoch(Servers),
    {ok, 2} = redwall_epoch:commit(Proxy, a),
    ok = redwall_log:stop(redwall_log:ref(L1)),
    Monitor = erlang:monitor(process, Proxy),
    ?assertEqual({error, commit_unknown_result}, redwall_epoch:commit(Proxy, b)),
    ?assertEqual({shutdown, {log, 3, noproc}}, await_down(Monitor)),
    ?assertEqual({error, commit_unknown_result}, redwall_epoch:commit(Proxy, c)).

%% One LogServer runs and does not answer. The Proxy stops when the
%% record has waited `push_timeout_ms', and does not wait for the time
%% limit of the client.
log_silent(Servers) ->
    {_Sequencer, Proxy, [L1 | _]} = epoch(Servers, #{push_timeout_ms => 100}),
    {ok, 2} = redwall_epoch:commit(Proxy, a),
    Log = redwall_log:ref(L1),
    ok = sys:suspend(Log),
    Monitor = erlang:monitor(process, Proxy),
    try
        {Micros, Result} = timer:tc(redwall_epoch, commit, [Proxy, b, 5000]),
        ?assertEqual({error, commit_unknown_result}, Result),
        ?assert(Micros < 2000000),
        ?assertEqual({shutdown, {log, 3, push_timeout}}, await_down(Monitor))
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
    ?assertEqual(#{epoch => 1, kcv => 7, waiting => 0}, maps:remove(stats, redwall_epoch:info(Proxy))),
    [?assertMatch(#{dv := 7}, info(L)) || L <- Logs],
    %% The records 4 and 6 have no transaction. Each body is on 2
    %% LogServers.
    All = lists:sort(lists:append([bodies(L) || L <- Logs])),
    ?assertEqual(
        [
            {1, recovery_transaction},
            {1, recovery_transaction},
            {2, [{set, x, 1}]},
            {2, [{set, x, 1}]},
            {3, [{set, x, 2}]},
            {3, [{set, x, 2}]},
            {4, no_transaction},
            {4, no_transaction},
            {5, [{set, y, 4}]},
            {5, [{set, y, 4}]},
            {6, no_transaction},
            {6, no_transaction},
            {7, [{set, w, 5}]},
            {7, [{set, w, 5}]}
        ],
        All
    ).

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
    ?assertEqual({shutdown, {log, read_version, stopped}}, await_down(Monitor)),
    ?assertEqual({ok, 1003}, redwall_epoch:read_version(P2)).

%% With 3 LogServers and a replication degree of 2, the Proxy gives a read
%% version when 1 LogServer does not run, and stops when 2 do not run.
read_version_with_log_down(Servers) ->
    {_Sequencer, Proxy, [L1, L2 | _]} = epoch(Servers),
    {ok, 2} = redwall_epoch:commit(Proxy, a),
    ok = redwall_log:stop(redwall_log:ref(L1)),
    ?assertEqual({ok, 2}, redwall_epoch:read_version(Proxy)),
    ok = redwall_log:stop(redwall_log:ref(L2)),
    Monitor = erlang:monitor(process, Proxy),
    ?assertMatch({error, _}, redwall_epoch:read_version(Proxy)),
    ?assertEqual({shutdown, {log, read_version, noproc}}, await_down(Monitor)).

%% The process measures the lag of the StorageServers of its list. It has
%% no measurement without a list, starts another sampler after a failure of
%% the sampler, and the sampler stops with it.
storage_lag(Servers) ->
    List = ets:new(storages, [public]),
    true = ets:insert(List, {storages, undefined}),
    Storages = fun() -> ets:lookup_element(List, storages, 2) end,
    {Proxy, _, _} = epoch(Servers, #{storages => Storages, rate_sample_ms => 5}),
    ?assertMatch(#{rate := #{rate := infinity, storages := None}} when map_size(None) =:= 0, redwall_epoch:info(Proxy)),
    {ok, Storage} = redwall_storage:start(#{coordinators => Servers, poll_ms => 5}),
    true = ets:insert(List, {storages, [Storage]}),
    {ok, LSN} = redwall_epoch:commit(Proxy, #{writes => [{a, 1}]}),
    Applied = fun(Version) ->
        fun() ->
            case redwall_epoch:info(Proxy) of
                #{rate := #{storages := #{Storage := #{state := counted, version := Version, queue := 0, age_ms := 0}}}} -> true;
                _ -> false
            end
        end
    end,
    ok = await_true(Applied(LSN), 200),
    [Sampler] = samplers(Proxy),
    exit(Sampler, kill),
    {ok, LSN2} = redwall_epoch:commit(Proxy, #{writes => [{a, 2}]}),
    ok = await_true(Applied(LSN2), 200),
    [Next] = samplers(Proxy),
    ?assertNotEqual(Sampler, Next),
    %% A StorageServer that does not answer keeps its version, and its
    %% queue is not empty after a commit.
    ok = sys:suspend(Storage),
    {ok, _} = redwall_epoch:commit(Proxy, #{writes => [{a, 3}]}),
    timer:sleep(50),
    ?assertMatch(#{rate := #{storages := #{Storage := #{version := LSN2, sample_age_ms := Age}}}} when Age >= 20, redwall_epoch:info(Proxy)),
    ok = sys:resume(Storage),
    true = ets:insert(List, {storages, []}),
    ok = await_true(fun() -> maps:get(storages, maps:get(rate, redwall_epoch:info(Proxy))) =:= #{} end, 200),
    ok = redwall_epoch:stop(Proxy),
    ok = await_true(fun() -> not is_process_alive(Next) end, 200),
    exit(Storage, kill).

%% The samplers that the process of the epoch monitors.
samplers(Proxy) ->
    {monitors, Monitors} = process_info(Proxy, monitors),
    [Pid || {process, Pid} <- Monitors, is_pid(Pid), {ok, {redwall_sampler, init, 1}} <- [initial_call(Pid)]].

initial_call(Pid) ->
    case process_info(Pid, dictionary) of
        {dictionary, Dictionary} -> {ok, proplists:get_value('$initial_call', Dictionary)};
        undefined -> stopped
    end.

await_true(_Condition, 0) ->
    {error, timeout};
await_true(Condition, N) ->
    case Condition() of
        true ->
            ok;
        false ->
            timer:sleep(10),
            await_true(Condition, N - 1)
    end.

%% Starts an epoch whose rate is limited to `Rate' mutations per second.
%% The test sends the samples of a StorageServer that does not exist: it
%% applied `10 * Rate * Ms / 1000' mutations in `Ms' milliseconds, and
%% its lag is above the target, so the factor is 0.1. The limit lasts 1 s
%% after the last sample.
limited(Servers, Rate, Options) ->
    {Proxy, _, Logs} = epoch(Servers, maps:merge(#{storages => [], rate_sample_ms => 60000}, Options)),
    {ok, #{recovery_transaction_version := First}} = redwall_epoch:recovered(Proxy),
    timer:sleep(20),
    Storage = spawn(fun() -> ok end),
    Sample = fun(Version, Time) ->
        gen_server:cast(Proxy, {sample, Storage, {ok, #{generation => 0, stored => Version, version => Version}}, Time})
    end,
    Sets = fun(Count) -> #{mutations => lists:duplicate(Count, {set, big, 0})} end,
    {ok, One} = redwall_epoch:commit(Proxy, Sets(Rate)),
    {ok, _} = redwall_epoch:commit(Proxy, Sets(4 * Rate)),
    Now = erlang:monotonic_time(microsecond),
    Sample(First, Now),
    timer:sleep(100),
    Sample(One, Now + 100000),
    #{rate := #{rate := Rate, slowest := Storage}} = redwall_epoch:info(Proxy),
    {Proxy, Logs}.

%% The rate is 5,000 mutations per second, and the highest wait is 100 ms.
%% Of 12 transactions with 100 mutations each, the Proxy rejects the ones
%% behind more than 500 waiting mutations. The others commit in the order
%% of their arrival, and the last one waits for about 100 ms.
delayed_commits(Servers) ->
    {Proxy, Logs} = limited(Servers, 5000, #{rate_max_wait_ms => 100}),
    Start = erlang:monotonic_time(millisecond),
    Requests = [gen_server:send_request(Proxy, {commit, #{writes => [{{N, K}, N} || K <- lists:seq(1, 100)]}}) || N <- lists:seq(1, 12)],
    #{rate := #{delayed := Delayed, rejected := Rejected}} = redwall_epoch:info(Proxy),
    ?assert(Delayed >= 5, Delayed),
    ?assert(Rejected >= 3, Rejected),
    Answers = [Answer || Request <- Requests, {reply, Answer} <- [gen_server:receive_response(Request, 5000)]],
    Took = erlang:monotonic_time(millisecond) - Start,
    ?assertEqual(12, length(Answers)),
    ?assert(Took >= 60 andalso Took < 400, Took),
    {Committed, Behind} = lists:splitwith(fun(Answer) -> element(1, Answer) =:= ok end, Answers),
    ?assertEqual(lists:duplicate(Rejected, {error, process_behind}), Behind),
    ?assertEqual(lists:sort(Committed), Committed),
    %% A rejected transaction is not in the log.
    InLog = lists:usort([N || Log <- Logs, {_LSN, [{set, {N, _}, _} | _]} <- bodies(Log)]),
    ?assertEqual(lists:seq(1, length(Committed)), InLog),
    #{stats := Stats, rate := Rate} = redwall_epoch:info(Proxy),
    ?assertMatch(#{delayed := 0}, Rate),
    ?assertMatch(#{delay_max_us := Longest} when Longest >= 60000, Stats),
    %% The limit ends 1 s after the last sample.
    ok = await_true(fun() -> maps:get(rate, maps:get(rate, redwall_epoch:info(Proxy))) =:= infinity end, 200),
    ?assertMatch({ok, _}, redwall_epoch:commit(Proxy, #{writes => [{z, 1}]})),
    ok = redwall_epoch:stop(Proxy).

%% The limit ends while transactions wait. The Proxy then commits them in
%% batches of at most `batch_max' transactions, in their order.
delayed_batches(Servers) ->
    {Proxy, _Logs} = limited(Servers, 1000, #{batch_max => 4, rate_max_wait_ms => 5000}),
    Large = gen_server:send_request(Proxy, {commit, #{mutations => lists:duplicate(4000, {set, big, 1})}}),
    Requests = [gen_server:send_request(Proxy, {commit, #{writes => [{N, N}]}}) || N <- lists:seq(1, 50)],
    #{rate := #{delayed := Delayed}} = redwall_epoch:info(Proxy),
    ?assert(Delayed >= 50, Delayed),
    ?assertMatch({reply, {ok, _, _}}, gen_server:receive_response(Large, 5000)),
    Pairs = [{LSN, Index} || Request <- Requests, {reply, {ok, LSN, Index}} <- [gen_server:receive_response(Request, 5000)]],
    ?assertEqual(50, length(Pairs)),
    ?assertEqual(lists:sort(Pairs), Pairs),
    ?assertEqual(3, lists:max([Index || {_LSN, Index} <- Pairs])),
    ok = redwall_epoch:stop(Proxy).

%% The process stops after the stop of a LogServer that did not answer the
%% record of a batch. The transactions that wait for the limit are not
%% committed.
delayed_at_stop(Servers) ->
    {Proxy, Logs} = limited(Servers, 1000, #{rate_max_wait_ms => 5000}),
    Monitor = monitor(process, Proxy),
    ok = sys:suspend(redwall_log:ref(hd(Logs))),
    Request = gen_server:send_request(Proxy, {commit, #{mutations => lists:duplicate(900, {set, a, 1})}}),
    Waiting = [gen_server:send_request(Proxy, {commit, #{writes => [{N, N}]}}) || N <- [1, 2]],
    ?assertMatch(#{waiting := 1, rate := #{delayed := 2}}, redwall_epoch:info(Proxy)),
    exit(redwall_log:ref(hd(Logs)), kill),
    _ = await_down(Monitor),
    ?assertEqual({reply, {error, commit_unknown_result}}, gen_server:receive_response(Request, 5000)),
    [?assertEqual({reply, {error, process_behind}}, gen_server:receive_response(R, 5000)) || R <- Waiting].

%% The planted defects of the simulation have the stated effect.
planted_rate_defects(Servers) ->
    {Commits, Logs} = limited(Servers, 1000, #{rate_max_wait_ms => 100, rate_defect => commit}),
    [First, Second] = [gen_server:send_request(Commits, {commit, #{writes => [{{N, K}, N} || K <- lists:seq(1, 150)]}}) || N <- [1, 2]],
    _ = gen_server:receive_response(First, 5000),
    ?assertEqual({reply, {error, process_behind}}, gen_server:receive_response(Second, 5000)),
    ok = await_true(fun() -> [x || Log <- Logs, {_, [{set, {2, _}, _} | _]} <- bodies(Log)] =/= [] end, 200),
    ok = redwall_epoch:stop(Commits),
    {Loses, _} = limited(Servers, 1000, #{rate_defect => lose}),
    Lost = [gen_server:send_request(Loses, {commit, #{writes => [{N, N}]}}) || N <- lists:seq(1, 20)],
    ?assert(lists:member(timeout, [gen_server:receive_response(R, 300) || R <- Lost])),
    ok = redwall_epoch:stop(Loses).
