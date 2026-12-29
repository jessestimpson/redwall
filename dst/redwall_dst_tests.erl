%% This module is the simulation suite. `make dst' runs each test in a node
%% of its own (`dst/run.sh'), and `make dst-serial' runs the tests in one
%% node. `make quick' runs about 1 seed in 10 of the tests without a
%% planted defect. A node must have one scheduler thread (`+S 1'), as the suite of
%% peace does.
-module(redwall_dst_tests).

-include_lib("eunit/include/eunit.hrl").

-export([opts/2, calm/1, happy_path/1, conflict/2, run/1, peace/1, rate/2]).
-export([mixed_controller/1, mixed_pop/1, mixed_peace/1]).
-export([watch_clear_live/2, watch_clear_faults/2, watch_late/2, watch_late_pop/2]).
-export([preempt_controller/2, preempt_pop/2, disconnects/2]).
-export([owned/2, owned_cuts/2]).
-export([sessions/2, sessions_calm/1, sessions_cuts/2, sessions_partitions/2, closes/3]).
-export([three_workers/2]).
-export([controller_partitions/2, pop/2, watch_live/2, watch_faults/2, mixed_calm/1, mixed/2]).
-export([batcher_calm/2, batcher_faults/2]).
-export([coordinator_changes/2, rate_calm/2, second_cluster/2, peace_second_cluster/1]).

%% The limit for one test, in seconds.
-define(TIMEOUT, 600).

%% Asserts a limit of a statistic of a sweep. The limits are for all the
%% seeds of the sweep, so the quick form of the suite does not assert them.
-define(assertCount(Condition, Comment), (quick() orelse ?assert(Condition, Comment))).

opts(Seed, Config) ->
    #{
        seed => Seed,
        config => Config,
        max_ops => 80,
        max_steps => 100000,
        settle_steps => 2000,
        %% `op_p' is the probability that a step injects an operation. A
        %% commit takes several steps and, with delayed messages, several
        %% advances of the clock. With a higher value, a new recovery ends
        %% an epoch before its commits are acknowledged. The start of a
        %% node takes steps.
        op_p => 0.015,
        %% When no process is runnable, the run lets time pass more often
        %% than not, so that delayed messages arrive and time-outs fire.
        quiet_p => 0.8,
        %% The real time that one step may take. The default of eta is
        %% 1000 ms. The coordinators of a peace cluster write real files,
        %% and a file operation can block for longer than 1 s on a busy
        %% computer. eta then ends the step, and the audit rejects the run.
        %% A step also has a limit of 100,000 events, which does not depend
        %% on the real time.
        step_timeout => 30000,
        preload => [redwall, redwall_peace, peace],
        net => #{policy => #{drop_p => 0.0, delay_p => 0.2, max_delay => 5}}
    }.

%% The options for a run without kills, partitions and disconnects.
calm(Seed) ->
    (opts(Seed, #{faults => false}))#{net => true}.

%% The options for a small run to read on a page of `eta_explore': a recovery
%% and 3 transactions, without faults. Operations start only when no process
%% can run, and the clock advances first in 9 cases of 10, so a transaction
%% usually commits before the next operation starts. With seed 7, the 3
%% transactions commit, and the run has 306 trace entries.
happy_path(Seed) ->
    Opts = calm(Seed),
    Opts#{
        config => (maps:get(config, Opts))#{workload => happy_path},
        max_ops => 4,
        op_p => 0.0,
        quiet_p => 0.9,
        settle_steps => 150
    }.

%% The options for a run with 2 conflicting transactions, to read on a page
%% of `eta_explore': a recovery, then 2 clients that start at the same time.
%% Each client reads key 1 and writes key 1. `Mode' is `correct' or a
%% planted defect, such as `no_check'.
conflict(Seed, Mode) ->
    Opts = calm(Seed),
    Opts#{
        config => (maps:get(config, Opts))#{workload => conflict, mode => Mode},
        max_ops => 2,
        op_p => 0.0,
        quiet_p => 0.9,
        settle_steps => 150
    }.

run(Opts) ->
    eta_run:run(redwall_dst, Opts).

%% A seed determines a run. The same seed produces the same trace every
%% time, and the recorded trace can be replayed.
determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        lists:foreach(
            fun(Seed) ->
                Opts = opts(Seed, #{}),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(
                    1,
                    length(lists:usort([maps:get(trace, R) || R <- Results])),
                    {seed, Seed, [eta_run:summary(R) || R <- Results]}
                ),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual(
                    {maps:get(outcome, First), 0},
                    {maps:get(outcome, Replayed), maps:get(skipped, Replayed)},
                    {seed, Seed}
                )
            end,
            seeds(1, 20)
        )
    end}.

%% The same checks for the runs with ClusterControllers: without faults,
%% with kills and partitions, and with cuts between the nodes of the
%% ClusterControllers.
controller_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Kinds = [
            fun(Seed) -> (opts(Seed, #{faults => false, controller => true, last_op => 80}))#{net => true, settle_steps => 20000} end,
            fun(Seed) -> (opts(Seed, #{controller => true, last_op => 80}))#{settle_steps => 20000} end,
            fun(Seed) -> controller_partitions(Seed, correct) end,
            fun(Seed) -> second_cluster(Seed, correct) end
        ],
        lists:foreach(
            fun({Kind, Seed}) ->
                Opts = Kind(Seed),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [{Kind, Seed} || Kind <- Kinds, Seed <- seeds(1, 6)]
        )
    end}.

%% The runs without faults and the runs with faults are divided into
%% shards, so that `dst/run.sh' runs the shards in several nodes at the
%% same time. A shard has its own seeds and its own statistics. Each limit
%% of a shard is below the share of the shard in the sum over all shards.

%% Runs without kills. Clients receive answers. 200 seeds in 4 shards.
calm_1_test_() -> calm_shard(1).
calm_2_test_() -> calm_shard(2).
calm_3_test_() -> calm_shard(3).
calm_4_test_() -> calm_shard(4).

calm_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 50), fun calm/1),
        Stats = redwall_dst:stats(),
        ?debugFmt("calm ~p: ~p", [Shard, Stats]),
        ok = write_stats({calm, Shard}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 1000, Stats),
        ?assertCount(maps:get(recoveries, Stats, 0) > 25, Stats),
        ?assertCount(maps:get(batched, Stats, 0) > 60, Stats),
        ?assertCount(maps:get(range_acks, Stats, 0) > 100, Stats)
    end}.

%% Runs with kills of LogServers, Sequencers, Proxies, Resolvers and the
%% StorageServer. 500 seeds in 5 shards.
faults_1_test_() -> faults_shard(1).
faults_2_test_() -> faults_shard(2).
faults_3_test_() -> faults_shard(3).
faults_4_test_() -> faults_shard(4).
faults_5_test_() -> faults_shard(5).

faults_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 100), fun(Seed) -> opts(Seed, #{}) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("faults ~p: ~p", [Shard, Stats]),
        ok = write_stats({faults, Shard}, Stats),
        %% A transaction has 3 steps with messages: the read version, the
        %% reads and the commit. With faults, about 1 transaction in 12 is
        %% acknowledged.
        ?assertCount(maps:get(acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(kills_log, Stats, 0) > 15, Stats),
        ?assertCount(maps:get(kills_sequencer, Stats, 0) > 15, Stats),
        ?assertCount(maps:get(kills_proxy, Stats, 0) > 15, Stats),
        ?assertCount(maps:get(kills_resolver, Stats, 0) > 15, Stats),
        %% The harness killed StorageServers, and clients read from a
        %% StorageServer that started after a kill.
        ?assertCount(maps:get(kills_storage, Stats, 0) > 15, Stats),
        ?assertCount(maps:get(reads_after_restart, Stats, 0) > 100, Stats),
        %% Runs had several StorageServers, clients read while one of
        %% them was not alive, and clients read by message only.
        ?assertCount(maps:get(storages, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(reads_with_one_down, Stats, 0) > 3, Stats),
        ?assertCount(maps:get(reads_by_message, Stats, 0) > 100, Stats),
        %% Clients read values, and the StorageServer removed writes that a
        %% recovery discarded.
        ?assertCount(maps:get(reads, Stats, 0) > 750, Stats),
        %% Clients read key ranges, and transactions with a read range were
        %% acknowledged.
        ?assertCount(maps:get(range_reads, Stats, 0) > 300, Stats),
        ?assertCount(maps:get(range_acks, Stats, 0) > 20, Stats),
        %% Acknowledged transactions cleared keys.
        ?assertCount(maps:get(clears, Stats, 0) > 15, Stats),
        %% Acknowledged transactions had their LSN together with another
        %% acknowledged transaction.
        ?assertCount(maps:get(batched, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 2, Stats),
        %% Reads were below the MVCC window of the StorageServer. With the
        %% direct reads of the client library, a shard has 2 to 15 of
        %% them.
        ?assertCount(maps:get(read_too_old, Stats, 0) > 0, Stats),
        ?assertCount(maps:get(partitions, Stats, 0) > 15, Stats),
        %% Connections ended, and some of them had a message in flight.
        ?assertCount(maps:get(disconnects, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(disconnects_with_loss, Stats, 0) > 3, Stats),
        %% The Resolver rejected transactions for a conflict, and for a
        %% read version of an earlier epoch.
        ?assertCount(maps:get(not_committed, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(too_old, Stats, 0) > 2, Stats),
        %% A Proxy of an ended epoch refused a read version.
        ?assertCount(maps:get(no_read_version, Stats, 0) > 15, Stats),
        ?assertCount(maps:get(runs_with_three_epochs, Stats, 0) > 15, Stats)
    end}.

%% Runs in which ClusterControllers recruit the Sequencers. A run has 8
%% worker nodes: 4 of the class `stateless', of which 3 have a candidate
%% for the ClusterController, and 4 of the class `log'. A `recover'
%% operation asks the ClusterController for a recovery.
%%
%% Runs without kills. 50 seeds.
controller_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 50), fun(Seed) -> (opts(Seed, #{faults => false, controller => true, last_op => 80}))#{net => true, settle_steps => 20000} end),
        Stats = redwall_dst:stats(),
        ?debugFmt("controller calm: ~p", [Stats]),
        ok = write_stats({controller_calm, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 1000, Stats),
        ?assertCount(maps:get(recoveries, Stats, 0) > 200, Stats),
        %% Each run has one election.
        ?assertCount(maps:get(leaders, Stats, 0) =:= 50, Stats),
        %% A recovery fails when a Sequencer of an abandoned attempt still
        %% runs and raises the recovery count.
        ?assertCount(maps:get(recoveries_failed, Stats, 0) < 5, Stats)
    end}.

%% Runs with kills of worker nodes, partitions, disconnects and delayed
%% messages. A kill stops every role on the node, and a ClusterController
%% if the node has one. 200 seeds in 2 shards.
controller_faults_1_test_() -> controller_faults_shard(1).
controller_faults_2_test_() -> controller_faults_shard(2).

controller_faults_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 100), fun(Seed) -> (opts(Seed, #{controller => true, last_op => 80}))#{settle_steps => 20000} end),
        Stats = redwall_dst:stats(),
        ?debugFmt("controller faults ~p: ~p", [Shard, Stats]),
        ok = write_stats({controller_faults, Shard}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(recoveries, Stats, 0) > 300, Stats),
        %% The harness killed worker nodes with each role and with the
        %% leader, and another candidate won an election.
        ?assertCount(maps:get(kills_log, Stats, 0) > 30, Stats),
        %% The harness killed the second LogServer of an epoch.
        ?assertCount(maps:get(epochs_with_two_killed_logs, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(kills_sequencer, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(kills_proxy, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(kills_resolver, Stats, 0) > 8, Stats),
        ?assertCount(maps:get(kills_controller, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(leaders, Stats, 0) > 120, Stats),
        %% A ClusterController started a recovery after the failure of a
        %% role.
        ?assertCount(maps:get(role_failures, Stats, 0) > 80, Stats),
        ?assertCount(maps:get(partitions, Stats, 0) > 15, Stats),
        %% Connections ended, and some of them had a message in flight.
        ?assertCount(maps:get(disconnects, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(disconnects_with_loss, Stats, 0) > 3, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 20, Stats)
    end}.

%% Runs with kills, in which each cut is between two nodes with a
%% ClusterController process. A candidate then proposes itself while the
%% leader runs, and two processes are the leader for a time. 100 seeds.
controller_partitions_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> controller_partitions(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("controller partitions: ~p", [Stats]),
        ok = write_stats({controller_partitions, 1}, Stats),
        ?assertCount(maps:get(partitions, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(runs_with_two_leaders, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(recoveries, Stats, 0) > 300, Stats)
    end}.

controller_partitions(Seed, Mode) ->
    (opts(Seed, #{controller => true, last_op => 80, partitions => controllers, mode => Mode}))#{settle_steps => 20000}.

%% The runs with three worker nodes and a `min_workers' of 1. The leader
%% widens an epoch when a worker registers that allows LogServers on more
%% nodes. The check `log_copies' of the end of a run requires that the
%% epoch has as many copies as the workers allow. 100 seeds.
three_workers_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> three_workers(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("three workers: ~p", [Stats]),
        ok = write_stats({three_workers, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(kills_worker, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(widenings, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(epochs_with_two_killed_logs, Stats, 0) > 5, Stats)
    end}.

three_workers(Seed, Mode) ->
    (opts(Seed, #{controller => true, workers => three, last_op => 80, mode => Mode}))#{settle_steps => 20000}.

%% A planted defect: the leader does not widen an epoch. A run then ends
%% with an epoch that has fewer copies than the workers allow
%% (`log_copies').
no_widening_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> three_workers(Seed, no_widening) end),
        ?debugFmt("no_widening: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := log_copies}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(three_workers(Seed, correct))), {seed, Seed})
    end}.

%% Seeds outside the suite in which the Proxy of an epoch stops after the
%% recruiter has received the result of the recovery, and the `'DOWN''
%% message of the Proxy reaches the leader before the message `recovered'.
%% Before the leader checked the monitor of the Proxy in `recovered/3',
%% these runs ended with a dead Proxy and failed the check `epoch'.
recovered_proxy_down_test_() ->
    Runs = [
        {controller_faults, 1802},
        {controller_partitions, 1802},
        {pop_faults, 1091}
    ],
    {timeout, ?TIMEOUT, fun() ->
        sweep(Runs, fun
            ({controller_faults, Seed}) -> (opts(Seed, #{controller => true, last_op => 80}))#{settle_steps => 20000};
            ({controller_partitions, Seed}) -> controller_partitions(Seed, correct);
            ({pop_faults, Seed}) -> pop(Seed, correct)
        end)
    end}.

%% Runs with ClusterControllers in which the LogServers discard the
%% records that every StorageServer has stored (the pop). A run with 2 or
%% 3 StorageServers has pops.
%%
%% Runs without kills. 30 seeds.
pop_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 30), fun(Seed) -> (opts(Seed, #{faults => false, controller => true, pop => true, last_op => 80}))#{net => true, settle_steps => 20000} end),
        Stats = redwall_dst:stats(),
        ?debugFmt("pop calm: ~p", [Stats]),
        ok = write_stats({pop_calm, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 500, Stats),
        %% LogServers have discarded records.
        ?assertCount(maps:get(popped_logs, Stats, 0) > 100, Stats)
    end}.

%% Runs with kills of worker nodes and of StorageServers, partitions,
%% disconnects and delayed messages. 100 seeds.
pop_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> pop(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("pop faults: ~p", [Stats]),
        ok = write_stats({pop_faults, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(popped_logs, Stats, 0) > 50, Stats),
        %% The harness killed StorageServers, and a new StorageServer
        %% copied the data from another one.
        ?assertCount(maps:get(kills_storage, Stats, 0) > 5, Stats),
        ?assertCount(maps:get(storage_copies, Stats, 0) > 5, Stats)
    end}.

pop(Seed, Mode) ->
    (opts(Seed, #{controller => true, pop => true, last_op => 80, mode => Mode}))#{settle_steps => 20000}.

%% The same seed gives the same trace, the trace replays, and the audit
%% of eta reports nothing, for the runs with the pop: with faults, and
%% with kills of StorageServers only. 6 seeds each, 3 runs for each seed.
pop_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Kinds = [
            fun(Seed) -> pop(Seed, correct) end,
            fun(Seed) -> (opts(Seed, #{faults => storage, controller => true, pop => true, last_op => 80}))#{net => true, settle_steps => 20000} end
        ],
        lists:foreach(
            fun({Kind, Seed}) ->
                Opts = Kind(Seed),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [{Kind, Seed} || Kind <- Kinds, Seed <- seeds(1, 6)]
        )
    end}.

%% Runs in which the only fault is the kill of a StorageServer. The
%% LogServers of every epoch run, so a StorageServer that reads the log
%% from the start receives the answer that a LogServer has discarded the
%% records, and copies from another StorageServer. 60 seeds.
pop_storage_kills_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 60), fun(Seed) -> (opts(Seed, #{faults => storage, controller => true, pop => true, last_op => 80}))#{net => true, settle_steps => 20000} end),
        Stats = redwall_dst:stats(),
        ?debugFmt("pop storage kills: ~p", [Stats]),
        ok = write_stats({pop_storage_kills, 1}, Stats),
        ?assertCount(maps:get(popped_logs, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(kills_storage, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(storage_copies, Stats, 0) > 20, Stats),
        %% A StorageServer received the answer that a LogServer has
        %% discarded records above its version.
        ?assertCount(maps:get(storage_popped, Stats, 0) > 5, Stats)
    end}.

%% A planted defect: the pop version is the highest version of a
%% StorageServer, and a LogServer discards the records without the limit
%% of its Known Committed Version. A recovery then finds no LogServer
%% with a record that it must copy. The recovery fails with
%% `missing_record', and the run ends without an epoch (`epoch'). Other
%% consequences are a new LogServer without an acknowledged record
%% (`copied'), and a rollback that leaves every StorageServer below the
%% popped version (`popped_stored').
pop_no_limit_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> pop(Seed, pop_no_limit) end),
        ?debugFmt("pop_no_limit: seed ~p, ~p", [Seed, Violation]),
        ?assert(lists:member(maps:get(property, Violation), [epoch, copied, popped_stored]), Violation),
        ?assertEqual(ok, maps:get(outcome, run(pop(Seed, correct))), {seed, Seed})
    end}.

%% The runs with watches. See "Runs with watches" in `redwall_dst'.
%%
%% Runs without faults, in which a StorageServer and a request of a watch
%% have no time limit. A future is then ready only after the answer of a
%% StorageServer that the value differs. At the end of a run, the future
%% of every watch with a later acknowledged set of its key is ready
%% (`watch_fires'). 60 seeds.
watch_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 60), fun(Seed) -> watch_live(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("watch calm: ~p", [Stats]),
        ok = write_stats({watch_calm, 1}, Stats),
        ?assertCount(maps:get(watches, Stats, 0) > 300, Stats),
        ?assertCount(maps:get(watches_ready, Stats, 0) > 200, Stats),
        ?assertCount(maps:get(watch_rereads, Stats, 0) > 200, Stats),
        ?assertEqual(0, maps:get(storage_watches_timed_out, Stats, 0), Stats)
    end}.

watch_live(Seed, Mode) ->
    (opts(Seed, #{faults => false, watches => live, mode => Mode}))#{net => true, settle_steps => 20000}.

%% Runs with kills, partitions, disconnects and delayed messages. A
%% StorageServer answers `timed_out' after 300 ms. 150 seeds.
watch_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 150), fun(Seed) -> watch_faults(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("watch faults: ~p", [Stats]),
        ok = write_stats({watch_faults, 1}, Stats),
        ?assertCount(maps:get(watches, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(watches_ready, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(watch_commit_errors, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(storage_watches_timed_out, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 5, Stats)
    end}.

watch_faults(Seed, Mode) ->
    opts(Seed, #{watches => true, mode => Mode}).

%% The same seed gives the same trace, the trace replays, and the audit
%% of eta reports nothing, for the two kinds of runs with watches. 6 seeds
%% each, 3 runs for each seed.
watch_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Kinds = [fun(Seed) -> watch_live(Seed, correct) end, fun(Seed) -> watch_faults(Seed, correct) end],
        lists:foreach(
            fun({Kind, Seed}) ->
                Opts = Kind(Seed),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [{Kind, Seed} || Kind <- Kinds, Seed <- seeds(1, 6)]
        )
    end}.

%% A planted defect: a StorageServer does not read the key of a watch
%% when it applies a record. The future of a watch is then not ready
%% after a later set of its key.
watch_no_trigger_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 60), fun(Seed) -> watch_live(Seed, watch_no_trigger) end),
        ?debugFmt("watch_no_trigger: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := watch_fires}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(watch_live(Seed, correct))), {seed, Seed})
    end}.

%% A planted defect: the client does not read the key after the answer
%% of a StorageServer. A StorageServer answers for a record that a
%% recovery discards, and the read after the ready future returns the
%% value of the watch.
watch_no_verify_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> watch_faults(Seed, watch_no_verify) end),
        ?debugFmt("watch_no_verify: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := watch_change}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(watch_faults(Seed, correct))), {seed, Seed})
    end}.

%% The runs with clears of the keys of the watches. See "Runs with
%% clears of the keys of the watches" in `redwall_dst'. 1 client in 3 with
%% a watch clears the key, so the value of a key changes back to no
%% value. The harness decides `watch_change' from the records of the
%% LogServers, and `watch_fires' from the values of the StorageServers.
%%
%% Runs without faults, in which a StorageServer and a request of a watch
%% have no time limit. 50 seeds.
watch_clear_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 50), fun(Seed) -> watch_clear_live(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("watch clear calm: ~p", [Stats]),
        ok = write_stats({watch_clear_calm, 1}, Stats),
        ?assertCount(maps:get(watches, Stats, 0) > 500, Stats),
        %% Watches of each kind of transaction became ready.
        ?assertCount(maps:get(watches_ready_set, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(watches_ready_read, Stats, 0) > 130, Stats),
        ?assertCount(maps:get(watches_ready_clear, Stats, 0) > 110, Stats),
        ?assertCount(maps:get(watch_rereads, Stats, 0) > 400, Stats),
        %% The value of a key changed back.
        ?assertCount(maps:get(watch_keys_changed_back, Stats, 0) > 40, Stats),
        ?assertEqual(0, maps:get(storage_watches_timed_out, Stats, 0), Stats)
    end}.

watch_clear_live(Seed, Mode) ->
    (opts(Seed, #{faults => false, watches => live, watch_clears => true, mode => Mode}))#{net => true, settle_steps => 20000}.

%% Runs with kills, partitions, disconnects and delayed messages. A
%% StorageServer answers `timed_out' after 300 ms. 140 seeds.
watch_clear_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 140), fun(Seed) -> watch_clear_faults(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("watch clear faults: ~p", [Stats]),
        ok = write_stats({watch_clear_faults, 1}, Stats),
        ?assertCount(maps:get(watches, Stats, 0) > 400, Stats),
        ?assertCount(maps:get(watches_ready_set, Stats, 0) > 60, Stats),
        ?assertCount(maps:get(watches_ready_read, Stats, 0) > 60, Stats),
        ?assertCount(maps:get(watches_ready_clear, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(watch_keys_changed_back, Stats, 0) > 30, Stats),
        %% The read after a ready future returned the value of the watch,
        %% and the records of the LogServers had a change of the key.
        ?assertCount(maps:get(watches_changed_back, Stats, 0) > 2, Stats),
        ?assertCount(maps:get(storage_watches_timed_out, Stats, 0) > 1000, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 50, Stats)
    end}.

watch_clear_faults(Seed, Mode) ->
    opts(Seed, #{watches => true, watch_clears => true, mode => Mode}).

%% The runs with late watches. See "Runs with late watches" in
%% `redwall_dst'. A run has ClusterControllers, watches with clears, and
%% kills, partitions, disconnects and delayed messages. After the last
%% operation the harness stops the faults, and starts 4 late watches and 2
%% late changes of the keys of the watches. At the end of a run, the late
%% clients have committed (`late_commit'), and the futures of the late
%% watches are ready (`watch_fires'). 50 seeds.
watch_late_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 50), fun(Seed) -> watch_late(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("watch late faults: ~p", [Stats]),
        ok = write_stats({watch_late_faults, 1}, Stats),
        ok = late_stats(50, Stats),
        ?assertCount(maps:get(kills_worker, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 30, Stats)
    end}.

watch_late(Seed, Mode) ->
    (opts(Seed, #{controller => true, last_op => 80, watches => true, watch_clears => true, late_watches => true, mode => Mode}))#{settle_steps => 20000}.

%% The same runs with the pop: the LogServers discard records. The
%% harness keeps the changes of the keys of the watches from the records
%% of the LogServers at each check. 50 seeds.
watch_late_pop_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 50), fun(Seed) -> watch_late_pop(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("watch late pop: ~p", [Stats]),
        ok = write_stats({watch_late_pop, 1}, Stats),
        ok = late_stats(50, Stats),
        ?assertCount(maps:get(popped_logs, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(kills_storage, Stats, 0) > 3, Stats)
    end}.

watch_late_pop(Seed, Mode) ->
    (opts(Seed, #{controller => true, pop => true, last_op => 80, watches => true, watch_clears => true, late_watches => true, mode => Mode}))#{settle_steps => 20000}.

%% The statistics of `Runs' runs with late watches. They show that the
%% check of the late watches had watches to check.
late_stats(Runs, Stats) ->
    %% Each run had 4 late watches and 2 late changes with a committed
    %% transaction.
    ?assertCount(maps:get(late_watches, Stats, 0) =:= 4 * Runs, Stats),
    ?assertCount(maps:get(late_changes, Stats, 0) =:= 2 * Runs, Stats),
    %% Each late change has a commit version above the version of every
    %% late watch of its key.
    ?assertCount(maps:get(late_changes_above, Stats, 0) =:= 2 * Runs, Stats),
    %% The futures of the late watches became ready. A late watch can
    %% stay not ready when a client from the time of the faults clears
    %% the key after the late change.
    ?assertCount(maps:get(late_watches_ready, Stats, 0) >= 4 * Runs - Runs div 10, Stats),
    %% The run also had watches from the time of the faults, of each kind
    %% of transaction.
    ?assertCount(maps:get(watches_ready_set, Stats, 0) > Runs, Stats),
    ?assertCount(maps:get(watches_ready_read, Stats, 0) > Runs, Stats),
    ?assertCount(maps:get(watches_ready_clear, Stats, 0) > Runs, Stats),
    ?assertCount(maps:get(watch_keys_changed_back, Stats, 0) > Runs div 3, Stats),
    ok.

%% The same seed gives the same trace, the trace replays, and the audit
%% of eta reports nothing, for the 4 kinds of runs with clears of the keys
%% of the watches: without faults, with faults, with late watches, and
%% with late watches and the pop. 2 seeds each, 3 runs for each seed.
watch_clear_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Kinds = [
            fun(Seed) -> watch_clear_live(Seed, correct) end,
            fun(Seed) -> watch_clear_faults(Seed, correct) end,
            fun(Seed) -> watch_late(Seed, correct) end,
            fun(Seed) -> watch_late_pop(Seed, correct) end
        ],
        lists:foreach(
            fun({Kind, Seed}) ->
                Opts = Kind(Seed),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [{Kind, Seed} || Kind <- Kinds, Seed <- seeds(1, 2)]
        )
    end}.

%% The planted defect `watch_no_trigger' in a run with clears and without
%% faults. A StorageServer that runs then has another value of the key
%% than the value of a watch whose future is not ready.
watch_clear_no_trigger_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 60), fun(Seed) -> watch_clear_live(Seed, watch_no_trigger) end),
        ?debugFmt("watch_no_trigger with clears: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := watch_fires, stored := _}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(watch_clear_live(Seed, correct))), {seed, Seed})
    end}.

%% The planted defect `watch_no_verify' in a run with clears and with
%% faults. A future is ready after the answer of a StorageServer for a
%% record that is not committed. The read after the ready future returns
%% the value of the watch, and no record at or below the read version
%% gives the key another value.
watch_clear_no_verify_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> watch_clear_faults(Seed, watch_no_verify) end),
        ?debugFmt("watch_no_verify with clears: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := watch_change, read_version := _}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(watch_clear_faults(Seed, correct))), {seed, Seed})
    end}.

%% The planted defect `watch_no_trigger' in a run with late watches, and
%% in a run with late watches and the pop. The check of the late watches
%% finds a late watch whose future is not ready.
watch_late_no_trigger_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        lists:foreach(
            fun({Name, Kind}) ->
                {Seed, Violation} = first_violation(lists:seq(1, 60), fun(Seed) -> Kind(Seed, watch_no_trigger) end),
                ?debugFmt("watch_no_trigger with late watches, ~p: seed ~p, ~p", [Name, Seed, Violation]),
                ?assertMatch(#{property := watch_fires, watch := #{late := true}}, Violation),
                ?assertEqual(ok, maps:get(outcome, run(Kind(Seed, correct))), {seed, Seed})
            end,
            [{controllers, fun watch_late/2}, {pop, fun watch_late_pop/2}]
        )
    end}.

%% The runs with mixed keys. See "Runs with mixed keys" in `redwall_dst'.
%% The 4 keys of the workload are a number, an atom, a tuple and a binary.
%% The number key has the forms `1' and `1.0', which are equal and not
%% identical.
%%
%% Runs without faults. 40 seeds.
mixed_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 40), fun(Seed) -> mixed_calm(Seed) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("mixed calm: ~p", [Stats]),
        ok = write_stats({mixed_calm, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 1000, Stats),
        ?assertCount(maps:get(range_acks, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(clears, Stats, 0) > 50, Stats),
        %% The Resolver rejected transactions for a conflict.
        ?assertCount(maps:get(not_committed, Stats, 0) > 100, Stats),
        %% Transactions read the number key with `get/2' in each of its
        %% two forms, and acknowledged transactions set it in each form.
        ?assertCount(maps:get(integer_key_reads, Stats, 0) > 200, Stats),
        ?assertCount(maps:get(float_key_reads, Stats, 0) > 200, Stats),
        ?assertCount(maps:get(integer_key_writes, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(float_key_writes, Stats, 0) > 100, Stats),
        %% Range reads returned a key in another form than the form of
        %% the client.
        ?assertCount(maps:get(other_form_rows, Stats, 0) > 100, Stats)
    end}.

mixed_calm(Seed) ->
    (opts(Seed, #{faults => false, keys => mixed}))#{net => true}.

%% Runs with kills, partitions, disconnects and delayed messages. 70 seeds.
mixed_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 70), fun(Seed) -> mixed(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("mixed faults: ~p", [Stats]),
        ok = write_stats({mixed_faults, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(not_committed, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(kills_storage, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 2, Stats),
        ?assertCount(maps:get(integer_key_reads, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(float_key_reads, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(integer_key_writes, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(float_key_writes, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(other_form_rows, Stats, 0) > 50, Stats)
    end}.

mixed(Seed, Mode) ->
    opts(Seed, #{keys => mixed, mode => Mode}).

%% The options for a run with mixed keys, ClusterControllers and faults.
mixed_controller(Seed) ->
    (opts(Seed, #{keys => mixed, controller => true, last_op => 80}))#{settle_steps => 20000}.

%% The options for a run with mixed keys, the pop and kills of
%% StorageServers.
mixed_pop(Seed) ->
    (opts(Seed, #{keys => mixed, faults => storage, controller => true, pop => true, last_op => 80}))#{net => true, settle_steps => 20000}.

%% The options for a run with mixed keys, a peace cluster and faults.
mixed_peace(Seed) ->
    peace(opts(Seed, #{keys => mixed})).

%% Mixed keys in runs with ClusterControllers and faults. 40 seeds.
mixed_controller_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 40), fun mixed_controller/1),
        Stats = redwall_dst:stats(),
        ?debugFmt("mixed controller faults: ~p", [Stats]),
        ok = write_stats({mixed_controller_faults, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 80, Stats),
        ?assertCount(maps:get(kills_worker, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(leaders, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(integer_key_writes, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(float_key_writes, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(other_form_rows, Stats, 0) > 20, Stats)
    end}.

%% Mixed keys in runs with the pop and kills of StorageServers. 30 seeds.
mixed_pop_storage_kills_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 30), fun mixed_pop/1),
        Stats = redwall_dst:stats(),
        ?debugFmt("mixed pop storage kills: ~p", [Stats]),
        ok = write_stats({mixed_pop_storage_kills, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 400, Stats),
        ?assertCount(maps:get(popped_logs, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(kills_storage, Stats, 0) > 40, Stats),
        %% A StorageServer copied rows with mixed keys from a peer.
        ?assertCount(maps:get(storage_copies, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(storage_popped, Stats, 0) > 3, Stats),
        ?assertCount(maps:get(integer_key_writes, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(float_key_writes, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(other_form_rows, Stats, 0) > 100, Stats)
    end}.

%% Mixed keys in runs with a peace cluster and faults. 30 seeds.
mixed_peace_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 30), fun mixed_peace/1),
        Stats = redwall_dst:stats(),
        ?debugFmt("mixed peace faults: ~p", [Stats]),
        ok = write_stats({mixed_peace_faults, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 70, Stats),
        ?assertCount(maps:get(kills_coordinator, Stats, 0) > 10, Stats),
        ?assertCount(maps:get(integer_key_writes, Stats, 0) > 15, Stats),
        ?assertCount(maps:get(float_key_writes, Stats, 0) > 15, Stats),
        ?assertCount(maps:get(other_form_rows, Stats, 0) > 20, Stats)
    end}.

%% The same seed gives the same trace, the trace replays, and the audit
%% of eta reports nothing, for the two kinds of runs with mixed keys. 6
%% seeds each, 3 runs for each seed.
mixed_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Kinds = [fun(Seed) -> mixed_calm(Seed) end, fun(Seed) -> mixed(Seed, correct) end],
        lists:foreach(
            fun({Kind, Seed}) ->
                Opts = Kind(Seed),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [{Kind, Seed} || Kind <- Kinds, Seed <- seeds(1, 6)]
        )
    end}.

%% A planted defect: the Resolver does not treat two keys that are equal
%% and not identical as one key. A transaction that read one form of a key
%% is acknowledged after a write of the other form of the key. The same
%% seed passes without the defect.
no_equal_keys_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> mixed(Seed, no_equal_keys) end),
        ?debugFmt("no_equal_keys: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := no_conflict}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(mixed(Seed, correct))), {seed, Seed})
    end}.

%% A planted defect: the coordinated state accepts the proposal of a
%% candidate with any term. Two candidates are the leader of one term.
no_elect_cas_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> controller_partitions(Seed, no_elect_cas) end),
        ?debugFmt("no_elect_cas: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := one_leader}, Violation)
    end}.

%% A planted defect: a ClusterController does not recruit after the
%% failure of a role. A run ends without an epoch whose Sequencer and
%% Proxy run.
no_monitor_roles_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> controller_partitions(Seed, no_monitor_roles) end),
        ?debugFmt("no_monitor_roles: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := epoch}, Violation)
    end}.

%% A planted defect: a ClusterController stays the leader when the
%% coordinated state has another term. A run ends with two leaders.
no_step_down_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> controller_partitions(Seed, no_step_down) end),
        ?debugFmt("no_step_down: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := stale_leader}, Violation)
    end}.

%% The seeds of the shard `Shard', with `Size' seeds in each shard.
%% ---------------------------------------------------------------------------
%% Runs with a peace cluster as the coordinated state
%% ---------------------------------------------------------------------------

%% The options of a run with a peace cluster of 3 servers as the
%% coordinated state. The servers of peace send heartbeats, so a run has
%% more steps for each unit of the virtual clock. A step therefore injects
%% an operation with a lower probability, so that the 80 operations have
%% about as much time of the virtual clock as in the other runs.
peace(Opts = #{config := Config}) ->
    Opts#{config := Config#{cstate => peace}, op_p => 0.004, max_steps => 400000, disk => true}.

%% Runs without faults. 50 seeds.
peace_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 50), fun(Seed) -> peace(calm(Seed)) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("peace calm: ~p", [Stats]),
        ok = write_stats({peace_calm, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 500, Stats),
        ?assertCount(maps:get(recoveries, Stats, 0) > 100, Stats)
    end}.

%% Runs with the kills and the partitions of the other runs with faults,
%% and with kills of the coordinators, which start again from their disk. 200 seeds in 2
%% shards.
peace_faults_1_test_() -> peace_faults_shard(1).
peace_faults_2_test_() -> peace_faults_shard(2).

peace_faults_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 100), fun(Seed) -> peace(opts(Seed, #{})) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("peace faults ~p: ~p", [Shard, Stats]),
        ok = write_stats({peace_faults, Shard}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 200, Stats),
        ?assertCount(maps:get(recoveries, Stats, 0) > 300, Stats),
        %% The harness killed coordinators, also every coordinator at one
        %% time, and started them again with their data.
        ?assertCount(maps:get(kills_coordinator, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(restarts_coordinator, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(kills_of_every_coordinator, Stats, 0) > 5, Stats),
        ?assertCount(maps:get(partitions, Stats, 0) > 25, Stats)
    end}.

%% Runs with ClusterControllers, with kills of worker nodes and of
%% coordinators, and with partitions. 100 seeds.
peace_controller_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> peace((opts(Seed, #{controller => true, last_op => 80}))#{settle_steps => 20000}) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("peace controller faults: ~p", [Stats]),
        ok = write_stats({peace_controller_faults, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(leaders, Stats, 0) > 100, Stats),
        ?assertCount(maps:get(kills_coordinator, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(kills_of_every_coordinator, Stats, 0) > 8, Stats)
    end}.

%% Runs with ClusterControllers and with cuts between the nodes of the
%% ClusterControllers only. 100 seeds.
peace_controller_partitions_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> peace(controller_partitions(Seed, correct)) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("peace controller partitions: ~p", [Stats]),
        ok = write_stats({peace_controller_partitions, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(leaders, Stats, 0) > 100, Stats)
    end}.

%% The same seed gives the same trace, the audit of eta reports nothing,
%% and the trace replays, for the runs with a peace cluster.
peace_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Kinds = [
            fun(Seed) -> peace(opts(Seed, #{})) end,
            fun(Seed) -> peace((opts(Seed, #{controller => true, last_op => 80}))#{settle_steps => 20000}) end,
            fun(Seed) -> coordinator_changes(Seed, correct) end
        ],
        lists:foreach(
            fun({Kind, Seed}) ->
                Opts = Kind(Seed),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [{Kind, Seed} || Kind <- Kinds, Seed <- seeds(1, 6)]
        )
    end}.

%% The planted defect `no_cas' in the machine of the peace cluster.
peace_no_cas_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> peace(opts(Seed, #{mode => no_cas})) end),
        ?debugFmt("peace no_cas: seed ~p, ~p", [Seed, Violation]),
        %% Two Sequencers of one epoch each write records. Two
        %% StorageServers that follow different records then differ, which
        %% is one more consequence of the defect.
        ?assert(lists:member(maps:get(property, Violation), [durable, unique_versions, read_version_order, kcv_below_dv, replicas_agree]), Violation),
        ?assertEqual(ok, maps:get(outcome, run(peace(opts(Seed, #{})))), {seed, Seed})
    end}.

%% The planted defect `no_elect_cas' in the machine of the peace cluster.
peace_no_elect_cas_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> peace(controller_partitions(Seed, no_elect_cas)) end),
        ?debugFmt("peace no_elect_cas: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := one_leader}, Violation)
    end}.

%% A planted defect: a coordinator never syncs its files, so a kill of
%% its node loses data that the peace cluster has decided. peace does not
%% let a server that lost its data act as the member that it was, so the
%% defect costs the availability of the coordinated state: a run ends
%% without an epoch or without a leader. The same seed passes without the
%% defect.
peace_unsynced_coordinators_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Opts = fun(Seed, Mode) -> peace((opts(Seed, #{controller => true, last_op => 80, mode => Mode}))#{settle_steps => 20000}) end,
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> Opts(Seed, unsynced_coordinators) end),
        ?debugFmt("peace unsynced_coordinators: seed ~p, ~p", [Seed, Violation]),
        ?assert(lists:member(maps:get(property, Violation), [epoch, leader, coordinators_agree]), Violation),
        ?assertEqual(ok, maps:get(outcome, run(Opts(Seed, correct))), {seed, Seed})
    end}.

%% The options of a run with ClusterControllers, a peace cluster and
%% changes of the coordinators. See "Runs with changes of the
%% coordinators" in `redwall_dst'.
coordinator_changes(Seed, Mode) ->
    peace((opts(Seed, #{controller => true, last_op => 80, coordinator_changes => true, mode => Mode}))#{settle_steps => 20000}).

%% Runs with changes and replacements of the coordinators, with the
%% faults of the runs with ClusterControllers and kills of the
%% coordinators. 100 seeds.
peace_coordinator_changes_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> coordinator_changes(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("peace coordinator changes: ~p", [Stats]),
        ok = write_stats({peace_coordinator_changes, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(coordinator_changes, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(coordinator_replacements, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(kills_coordinator, Stats, 0) > 50, Stats)
    end}.

%% The planted defect `no_list_write': a change of the members of the
%% peace cluster does not write the list to the coordinated state.
no_list_write_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> coordinator_changes(Seed, no_list_write) end),
        ?debugFmt("no_list_write: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := coordinator_list}, Violation)
    end}.

%% The planted defect `fixed_coordinators': the workers use the first
%% list of the coordinators, and never learn a change.
fixed_coordinators_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> coordinator_changes(Seed, fixed_coordinators) end),
        ?debugFmt("fixed_coordinators: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := coordinators_learned}, Violation)
    end}.

%% The planted defect `no_apply_wait': a replacement ends when the leader
%% has decided the final configuration, and does not wait until every
%% coordinator has applied it. A later replacement can then leave the
%% peace cluster without a quorum for a candidate, and the run ends
%% without an epoch or without a leader. A ClusterController of an older
%% term then cannot read the term of the coordinated state, and stays a
%% leader (`stale_leader'). The same seed passes without the defect.
%%
%% Few seeds find the defect. Since every LogServer stores every record
%% (2026-12-29), 2 of the seeds 1 to 900 find it: 91 with
%% `coordinator_change_done' and 544 with `epoch'. The test starts at the
%% seed 81.
no_apply_wait_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(81, 180), fun(Seed) -> coordinator_changes(Seed, no_apply_wait) end),
        ?debugFmt("no_apply_wait: seed ~p, ~p", [Seed, Violation]),
        ?assert(lists:member(maps:get(property, Violation), [epoch, leader, stale_leader, coordinator_change_done]), Violation),
        ?assertEqual(ok, maps:get(outcome, run(coordinator_changes(Seed, correct))), {seed, Seed})
    end}.

%% Runs with a limit of the commit rate. See "Runs with a limit of the
%% commit rate" in `redwall_dst'. A run has more operations than the other
%% runs, and an operation starts more often, so that transactions wait at
%% the Proxy.
rate(Seed, Config) ->
    (opts(Seed, Config#{rate => true}))#{max_ops => 160, op_p => 0.03, settle_steps => 6000}.

rate_calm(Seed, Mode) ->
    (rate(Seed, #{faults => false, mode => Mode}))#{net => true}.

%% Without kills, partitions and disconnects. 60 seeds.
rate_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 60), fun(Seed) -> rate_calm(Seed, correct) end),
        rate_stats(rate_calm)
    end}.

%% With kills, partitions, disconnects and delayed messages. 100 seeds.
rate_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> rate(Seed, #{}) end),
        rate_stats(rate_faults)
    end}.

rate_stats(Name) ->
    Stats = redwall_dst:stats(),
    ?debugFmt("~p: ~p", [Name, Stats]),
    ok = write_stats({Name, 1}, Stats),
    %% Transactions waited for the limit, and Proxies rejected some.
    ?assertCount(maps:get(acks, Stats, 0) > 50, Stats),
    ?assertCount(maps:get(delayed, Stats, 0) > 25, Stats),
    ?assertCount(maps:get(process_behind, Stats, 0) > 10, Stats).

%% The same seed gives the same trace, and the trace replays.
rate_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        lists:foreach(
            fun(Seed) ->
                Opts = rate(Seed, #{}),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            seeds(1, 6)
        )
    end}.

%% The planted defect `rate_commit': the Proxy commits a transaction after
%% it has answered `process_behind'.
rate_commit_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> rate_calm(Seed, rate_commit) end),
        ?debugFmt("rate_commit: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := rejected_not_in_log}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(rate_calm(Seed, correct))), {seed, Seed})
    end}.

%% The planted defect `rate_lose': the Proxy loses a transaction that
%% waits for the limit.
rate_lose_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> rate_calm(Seed, rate_lose) end),
        ?debugFmt("rate_lose: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := commit_answered}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(rate_calm(Seed, correct))), {seed, Seed})
    end}.

%% Runs in which the clients of a node share a read version batcher. See
%% "Runs with a read version batcher" in `redwall_dst'.
batcher(Seed, Config) ->
    (opts(Seed, Config#{version_batcher => true}))#{max_ops => 160, op_p => 0.05}.

batcher_calm(Seed, Mode) ->
    (batcher(Seed, #{faults => false, mode => Mode}))#{net => true}.

batcher_faults(Seed, Mode) ->
    (batcher(Seed, #{mode => Mode}))#{op_p => 0.02}.

%% Without kills, partitions and disconnects. 60 seeds.
batcher_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 60), fun(Seed) -> batcher_calm(Seed, correct) end),
        batcher_stats(batcher_calm, 1000)
    end}.

%% With kills, partitions, disconnects and delayed messages. 100 seeds.
batcher_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> batcher_faults(Seed, correct) end),
        Stats = batcher_stats(batcher_faults, 500),
        ?assertCount(maps:get(killed_batchers, Stats, 0) > 20, Stats)
    end}.

batcher_stats(Name, Acks) ->
    Stats = redwall_dst:stats(),
    ?debugFmt("~p: ~p", [Name, Stats]),
    ok = write_stats({Name, 1}, Stats),
    ?assertCount(maps:get(acks, Stats, 0) > Acks, Stats),
    %% Transactions shared requests.
    ?assertCount(maps:get(batched_read_versions, Stats, 0) > maps:get(batched_requests, Stats, 0) + 100, Stats),
    Stats.

%% The same seed gives the same trace, and the trace replays.
batcher_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        lists:foreach(
            fun(Seed) ->
                Opts = batcher_faults(Seed, correct),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            seeds(1, 6)
        )
    end}.

%% The planted defect `late_read_version': the read version batcher gives
%% the answer to a request also to the clients that asked after the request.
late_read_version_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> batcher_calm(Seed, late_read_version) end),
        ?debugFmt("late_read_version: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := read_version_order}, Violation),
        ?assertEqual(ok, maps:get(outcome, run(batcher_calm(Seed, correct))), {seed, Seed})
    end}.

%% The options of a run with ClusterControllers and a second cluster on
%% the worker nodes. See "Runs with two clusters" in `redwall_dst'.
second_cluster(Seed, Mode) ->
    (opts(Seed, #{controller => true, last_op => 80, second_cluster => true, mode => Mode}))#{settle_steps => 20000}.

%% Runs with two clusters, with the faults of the runs with
%% ClusterControllers. A kill of a worker node stops the roles of both
%% clusters on the node. 100 seeds.
second_cluster_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> second_cluster(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("second cluster: ~p", [Stats]),
        ok = write_stats({second_cluster, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(b_acks, Stats, 0) > 300, Stats),
        ?assertCount(maps:get(kills_worker, Stats, 0) > 100, Stats)
    end}.

%% Runs with two clusters, a peace cluster as the coordinated state of the
%% first cluster, and changes of its coordinators. 50 seeds.
peace_second_cluster_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 50), fun peace_second_cluster/1),
        Stats = redwall_dst:stats(),
        ?debugFmt("peace second cluster: ~p", [Stats]),
        ok = write_stats({peace_second_cluster, 1}, Stats),
        ?assertCount(maps:get(b_acks, Stats, 0) > 150, Stats),
        ?assertCount(maps:get(coordinator_changes, Stats, 0) + maps:get(coordinator_replacements, Stats, 0) > 30, Stats)
    end}.

peace_second_cluster(Seed) ->
    peace((second_cluster(Seed, correct))#{config := #{controller => true, last_op => 80, second_cluster => true, coordinator_changes => true}}).

%% The planted defect `wrong_cluster': the clients of the second cluster
%% open the database of the first cluster.
wrong_cluster_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 100), fun(Seed) -> second_cluster(Seed, wrong_cluster) end),
        ?debugFmt("wrong_cluster: seed ~p, ~p", [Seed, Violation]),
        ?assert(lists:member(maps:get(property, Violation), [isolation, read_value, b_serial, b_counter]), Violation)
    end}.

shard_seeds(Shard, Size) ->
    seeds((Shard - 1) * Size + 1, Shard * Size).

%% The seeds of a test without a planted defect. In the quick form of the
%% suite, `dst/run.sh -q', about 1 seed in 10, and at least 1.
seeds(From, To) ->
    case quick() of
        true -> lists:seq(From, From + (To - From) div 10);
        false -> lists:seq(From, To)
    end.

quick() -> os:getenv("REDWALL_DST_QUICK") =/= false.

%% Runs with sessions: each worker holds a session, clients write keys of
%% sessions, and audits read the sessions and their keys. See "Runs with
%% sessions" in `redwall_dst'. The runs have ClusterControllers and the
%% pop. `Mode' is `correct' or a planted defect.
sessions(Seed, Mode) ->
    (opts(Seed, #{controller => true, pop => true, sessions => true, last_op => 80, mode => Mode}))#{settle_steps => 30000}.

%% The same runs, in which the only fault is the cut of a worker node
%% from the nodes with a ClusterController process. The network loses
%% and delays no other message.
sessions_cuts(Seed, Mode) ->
    (opts(Seed, #{faults => sessions, controller => true, pop => true, sessions => true, last_op => 80, mode => Mode}))#{net => true, op_p => 0.005, max_steps => 300000, settle_steps => 30000}.

sessions_calm(Seed) ->
    (opts(Seed, #{faults => false, controller => true, pop => true, sessions => true, last_op => 80}))#{net => true, settle_steps => 30000}.

%% The same runs, in which each cut is between two nodes with a
%% ClusterController process.
sessions_partitions(Seed, Mode) ->
    (opts(Seed, #{controller => true, pop => true, sessions => true, last_op => 80, partitions => controllers, mode => Mode}))#{settle_steps => 30000}.

%% Runs with owned keys. See "Runs with owned keys" in `redwall_dst'. The
%% runs have more operations than the other runs with sessions, so that a
%% session has several owned keys at its end.
owned(Seed, Mode) ->
    owned_keys(sessions(Seed, Mode)).

owned_cuts(Seed, Mode) ->
    (owned_keys(sessions_cuts(Seed, Mode)))#{op_p := 0.01}.

owned_keys(Opts = #{config := Config}) ->
    Opts#{max_ops := 160, config := Config#{owned => true, last_op => 160}}.

%% Runs with sessions in which clients also end the session of a worker
%% (`redwall_session:close/2').
closes(calm, Seed, _Mode) -> closing(sessions_calm(Seed));
closes(cuts, Seed, Mode) -> closing(sessions_cuts(Seed, Mode));
closes(faults, Seed, Mode) -> closing(sessions(Seed, Mode)).

closing(Opts = #{config := Config}) ->
    Opts#{config := Config#{closes => true}}.

%% Runs without faults in which clients end sessions. 30 seeds.
closes_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 30), fun(Seed) -> closes(calm, Seed, correct) end),
        Stats = session_stats(closes_calm),
        %% Each call returned `ok', and at least 90% of the calls returned
        %% before `grace_ms'. A call takes longer when a recovery at the
        %% start of the run loses the result of the transaction of the
        %% leader, because the leader then runs the transaction again.
        ?assertEqual(0, maps:get(session_closes_failed, Stats, 0), Stats),
        ?assertCount(10 * maps:get(session_closes_fast, Stats, 0) >= 9 * maps:get(session_closes_ok, Stats), Stats),
        ?assertCount(maps:get(session_closes_fast, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(session_closes_checked, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(sessions_ended, Stats, 0) > 40, Stats)
    end}.

%% The same runs with the cut of a worker node from the
%% ClusterControllers. 100 seeds in 2 shards.
closes_cuts_1_test_() -> closes_shard(cuts, 1).
closes_cuts_2_test_() -> closes_shard(cuts, 2).

%% The same runs with every fault. 100 seeds in 2 shards.
closes_faults_1_test_() -> closes_shard(faults, 1).
closes_faults_2_test_() -> closes_shard(faults, 2).

closes_shard(Faults, Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 50), fun(Seed) -> closes(Faults, Seed, correct) end),
        Stats = session_stats({list_to_atom("closes_" ++ atom_to_list(Faults)), Shard}),
        ?assertCount(maps:get(session_closes_ok, Stats, 0) > 80, Stats),
        ?assertCount(maps:get(session_closes_checked, Stats, 0) > 10, Stats)
    end}.

%% A planted defect: a worker that ends its session keeps its lease
%% (`session_lease').
session_close_held_is_found_test_() ->
    session_defect(session_close_held, fun(Seed, Mode) -> closes(cuts, Seed, Mode) end, session_lease).

%% A planted defect: a worker that ends its session accepts an answer with
%% a session (`session_lease').
session_close_answer_is_found_test_() ->
    session_defect(session_close_answer, fun(Seed, Mode) -> closes(cuts, Seed, Mode) end, session_lease).

%% A planted defect: a leader answers a request for the end of a session at
%% the start of its transaction (`session_closed').
session_close_early_is_found_test_() ->
    session_defect(session_close_early, fun(Seed, Mode) -> closes(cuts, Seed, Mode) end, session_closed).

%% Runs with sessions, without faults. No session ends in these runs.
%% 30 seeds.
sessions_calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 30), fun sessions_calm/1),
        Stats = session_stats(sessions_calm),
        ?assertEqual(0, maps:get(sessions_ended, Stats, 0), Stats),
        %% Each of the 8 workers of a run has one session.
        ?assertCount(maps:get(sessions_opened, Stats, 0) =:= 240, Stats),
        ?assertCount(maps:get(session_audits, Stats, 0) > 100, Stats)
    end}.

%% Runs with sessions in which the only fault is the cut of a worker node
%% from the ClusterControllers. The lease of a worker that is cut off
%% ends, and the leader ends the session of the worker. 100 seeds in 2
%% shards.
sessions_cuts_1_test_() -> sessions_cuts_shard(1).
sessions_cuts_2_test_() -> sessions_cuts_shard(2).

sessions_cuts_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 50), fun(Seed) -> sessions_cuts(Seed, correct) end),
        Stats = session_stats({sessions_cuts, Shard}),
        ?assertCount(maps:get(session_cuts, Stats, 0) > 200, Stats),
        ?assertCount(maps:get(sessions_ended, Stats, 0) > 25, Stats)
    end}.

%% Runs with sessions and with every fault: kills of worker nodes and of
%% StorageServers, partitions, cuts of worker nodes, disconnects and delayed
%% messages. 100 seeds in 2 shards.
sessions_faults_1_test_() -> sessions_faults_shard(1).
sessions_faults_2_test_() -> sessions_faults_shard(2).

sessions_faults_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 50), fun(Seed) -> sessions(Seed, correct) end),
        Stats = session_stats({sessions_faults, Shard}),
        ?assertCount(maps:get(kills_worker, Stats, 0) > 80, Stats),
        ?assertCount(maps:get(sessions_ended, Stats, 0) > 15, Stats)
    end}.

%% Runs with sessions and kills, in which each partition is between two
%% nodes with a ClusterController process. Two processes are the leader
%% for a time. 50 seeds.
sessions_partitions_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 50), fun(Seed) -> sessions_partitions(Seed, correct) end),
        Stats = session_stats(sessions_partitions),
        ?assertCount(maps:get(runs_with_two_leaders, Stats, 0) > 3, Stats),
        ?assertCount(maps:get(sessions_ended, Stats, 0) > 15, Stats)
    end}.

%% The same seed gives the same trace, the trace replays, and the audit
%% of eta reports nothing, for the runs with sessions: with cuts of
%% worker nodes, with every fault, with owned keys, and with ends of sessions by
%% `redwall_session:close/2'. 4 seeds each, 3 runs for each
%% seed.
sessions_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Kinds = [fun(Seed) -> sessions_cuts(Seed, correct) end, fun(Seed) -> sessions(Seed, correct) end, fun(Seed) -> owned_cuts(Seed, correct) end, fun(Seed) -> closes(faults, Seed, correct) end],
        lists:foreach(
            fun({Kind, Seed}) ->
                Opts = Kind(Seed),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [{Kind, Seed} || Kind <- Kinds, Seed <- seeds(1, 4)]
        )
    end}.

%% A planted defect: the lease of a worker lasts 3000 ms, and the leader
%% ends a session after 500 ms without a registration. A worker that is
%% cut off from the leader then has a lease that lasts, for a session
%% that has ended (`session_lease').
session_long_lease_is_found_test_() ->
    session_defect(session_long_lease, fun sessions_cuts/2, session_lease).

%% A planted defect: the transaction of a ClusterController does not
%% compare the term of the database with its term, and a leader does not
%% step down. The leader of an earlier term then ends a session that the
%% leader of the term renews (`session_lease').
session_no_fence_is_found_test_() ->
    session_defect(session_no_fence, fun sessions_partitions/2, session_lease).

%% A planted defect: a leader ends no session. At the end of a run, the
%% session of a killed worker is open (`session_final').
session_no_end_is_found_test_() ->
    session_defect(session_no_end, fun sessions/2, session_final).

%% Runs with owned keys, in which the faults are the cut of a worker node
%% from the ClusterControllers and the kill of a leader during a cleanup.
%% 100 seeds in 2 shards.
owned_cuts_1_test_() -> owned_cuts_shard(1).
owned_cuts_2_test_() -> owned_cuts_shard(2).

owned_cuts_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 50), fun(Seed) -> owned_cuts(Seed, correct) end),
        Stats = session_stats({owned_cuts, Shard}),
        ?assertCount(maps:get(session_owned_acked, Stats, 0) > 600, Stats),
        %% The cleanup of a session had several transactions, two leaders
        %% performed the cleanup of one session, and a client took a key
        %% of an ended session before the cleanup cleared it.
        ?assertCount(maps:get(session_owned_cleanup_rows, Stats, 0) > 40, Stats),
        ?assertCount(maps:get(session_owned_cleanups_partial, Stats, 0) > 30, Stats),
        ?assertCount(maps:get(session_owned_cleanups_two_leaders, Stats, 0) > 1, Stats),
        ?assertCount(maps:get(session_owned_takes, Stats, 0) > 1, Stats),
        ?assertCount(maps:get(session_owned_ended, Stats, 0) > 10, Stats)
    end}.

%% Runs with owned keys and with every fault. 50 seeds in 2 shards.
owned_faults_1_test_() -> owned_faults_shard(1).
owned_faults_2_test_() -> owned_faults_shard(2).

owned_faults_shard(Shard) ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(shard_seeds(Shard, 25), fun(Seed) -> owned(Seed, correct) end),
        Stats = session_stats({owned_faults, Shard}),
        ?assertCount(maps:get(kills_worker, Stats, 0) > 50, Stats),
        ?assertCount(maps:get(session_owned_acked, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(session_owned_cleanups, Stats, 0) > 15, Stats)
    end}.

%% A planted defect: the end of a session writes no end record. No leader
%% then clears the owned keys of the session (`owned_abandoned').
owned_no_end_record_is_found_test_() ->
    session_defect(owned_no_end_record, fun owned_cuts/2, owned_abandoned).

%% A planted defect: a client sets an owned key without the read of the key
%% of the session. The set can then commit after the cleanup of the
%% session (`owned_abandoned').
owned_no_check_is_found_test_() ->
    session_defect(owned_no_check, fun owned_cuts/2, owned_abandoned).

%% A planted defect: a client that takes a key of another session keeps
%% the ownership row of that session (`owned_rows').
owned_keep_row_is_found_test_() ->
    session_defect(owned_keep_row, fun owned_cuts/2, owned_rows).

%% A planted defect: each transaction of the cleanup clears the end
%% record. A leader that stops before the last transaction leaves the
%% other keys of the session (`owned_abandoned').
owned_clear_record_is_found_test_() ->
    session_defect(owned_clear_record, fun owned_cuts/2, owned_abandoned).

%% A planted defect: a client keeps the ownership row of the earlier owner,
%% and the cleanup does not compare the owner of a key. The cleanup then
%% clears a key of an open session (`owned_kept').
owned_clear_foreign_is_found_test_() ->
    session_defect(owned_clear_foreign, fun owned_cuts/2, owned_kept).

%% A planted defect: a leader performs no cleanup. At the end of a run, an
%% end record remains (`owned_final').
owned_no_cleanup_is_found_test_() ->
    session_defect(owned_no_cleanup, fun owned_cuts/2, owned_final).

%% Finds the first seed of 1 to 100 whose run with the planted defect
%% `Mode' ends with a violation of `Property', and checks that the run of
%% that seed without the defect passes. A run that ends with a violation
%% of another property does not count.
session_defect(Mode, OptsFun, Property) ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation, Others} = first_property(lists:seq(1, 100), fun(Seed) -> OptsFun(Seed, Mode) end, Property, []),
        ?debugFmt("~p: seed ~p, ~p, other violations ~p", [Mode, Seed, Violation, Others]),
        ?assertEqual(ok, maps:get(outcome, run(OptsFun(Seed, correct))), {seed, Seed})
    end}.

first_property([], _OptsFun, _Property, Others) ->
    error({no_seed_found_the_planted_defect, lists:reverse(Others)});
first_property([Seed | Seeds], OptsFun, Property, Others) ->
    case run(OptsFun(Seed)) of
        #{outcome := {violation, Violation = #{property := Property}}} -> {Seed, Violation, lists:reverse(Others)};
        #{outcome := {violation, #{property := Other}}} -> first_property(Seeds, OptsFun, Property, [{Seed, Other} | Others]);
        #{outcome := ok} -> first_property(Seeds, OptsFun, Property, Others);
        Result -> error({seed, Seed, eta_run:summary(Result)})
    end.

%% Prints and writes the statistics of the runs of a test with sessions,
%% and returns them.
session_stats(Name) ->
    Stats = redwall_dst:stats(),
    Kind =
        case Name of
            {_, _} -> Name;
            _ -> {Name, 1}
        end,
    ?debugFmt("~p: ~p", [Name, lists:sort([{K, V} || {K, V} <- maps:to_list(Stats), is_atom(K), lists:prefix("session", atom_to_list(K)) orelse lists:member(K, [runs, kills_worker, runs_with_two_leaders, leaders, recoveries, acks])])]),
    ok = write_stats(Kind, Stats),
    Stats.

%% Writes the statistics of a shard to the directory that the environment
%% variable REDWALL_DST_STATS_DIR names. `dst/run.sh' sets the variable and
%% prints the sums.
write_stats({Kind, Shard}, Stats) ->
    case os:getenv("REDWALL_DST_STATS_DIR") of
        false ->
            ok;
        Dir ->
            File = filename:join(Dir, lists:concat([Kind, "_", Shard, ".stats"])),
            file:write_file(File, io_lib:format("~p.~n", [{Kind, Stats}]))
    end.

%% The planted defect of `RecoveryAckEarly': a Proxy answers after 2 of the
%% 3 LogServers.
ack_early_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => ack_early}) end),
        ?debugFmt("ack_early: seed ~p, ~p", [Seed, Violation]),
        %% Delayed messages let a LogServer answer a lock before it
        %% receives a record that the Proxy sent earlier. The run then
        %% reaches the violation of `durable' that TLC finds.
        ?assert(lists:member(maps:get(property, Violation), [durable, kcv_below_dv, body_available]), Violation),
        Found = lists:usort([
            maps:get(property, V)
         || Seed1 <- lists:seq(1, 120),
            {violation, V} <- [maps:get(outcome, run(opts(Seed1, #{mode => ack_early})))]
        ]),
        ?debugFmt("ack_early: invariants violated in 120 seeds: ~p", [Found]),
        ?assert(lists:member(durable, Found), Found)
    end}.

%% A planted defect of the harness: a recovery copies no record to the new
%% LogServers.
no_copy_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_copy}) end),
        ?debugFmt("no_copy: seed ~p, ~p", [Seed, Violation]),
        %% `copied' is the direct violation. `no_loss' is the violation of a
        %% later recovery, which needs a record that the new LogServers did
        %% not receive.
        ?assert(lists:member(maps:get(property, Violation), [copied, no_loss]), Violation)
    end}.

%% Runs with many writes, in which the only fault is the disconnect of two
%% nodes. A Proxy can send a record on a new connection before it handles the
%% end of the connection that lost the previous record.
disconnects(Seed, Mode) ->
    (opts(Seed, #{faults => disconnects, last_op => 160, mode => Mode}))#{max_ops => 160, op_p => 0.1}.

%% 100 seeds.
disconnects_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        sweep(seeds(1, 100), fun(Seed) -> disconnects(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("disconnects: ~p", [Stats]),
        ok = write_stats({disconnects, 1}, Stats),
        ?assertCount(maps:get(acks, Stats, 0) > 1000, Stats),
        ?assertCount(maps:get(disconnects, Stats, 0) > 800, Stats),
        ?assertCount(maps:get(disconnects_with_loss, Stats, 0) > 80, Stats)
    end}.

%% A planted defect: a LogServer stores a record whose previous record has
%% not arrived. Two records of one Proxy are on the way at the same time
%% only when the Proxy has more than one batch in progress.
no_push_order_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> disconnects(Seed, no_push_order) end),
        ?debugFmt("no_push_order: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := chain}, Violation)
    end}.

%% A planted defect: a StorageServer that copies from another
%% StorageServer stores no row of the copy. A client then reads a key from
%% it that an earlier transaction wrote. Two other invariants can find the
%% defect at an earlier seed. `replicas_agree': a clear of a key adds no
%% version to a StorageServer without the row of the key. `own_writes': two
%% reads at one read version go to different StorageServers, and only one of
%% them has the row.
no_copy_rows_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() -> no_copy_rows_is_found(lists:seq(1, 300)) end}.

no_copy_rows_is_found(Seeds) ->
    {Seed, Violation = #{property := Property}} = first_violation(Seeds, fun(Seed) -> opts(Seed, #{mode => no_copy_rows}) end),
    ?debugFmt("no_copy_rows: seed ~p, ~p", [Seed, Violation]),
    case Property of
        read_value -> ok;
        Other when Other =:= replicas_agree; Other =:= own_writes ->
            no_copy_rows_is_found([Later || Later <- Seeds, Later > Seed])
    end.

%% The workload `conflict': 2 clients read and write key 1 at the same time.
%% Without a defect the run passes, so the Resolver rejects one of the 2
%% transactions. With the planted defect `no_check' both transactions commit,
%% and `no_conflict' fails. The run with the defect fails at every seed, so
%% the 2 transactions overlap at every seed.
conflict_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        lists:foreach(
            fun(Seed) ->
                ?assertMatch(#{outcome := ok}, run(conflict(Seed, correct))),
                ?assertMatch(#{outcome := {violation, #{property := no_conflict}}}, run(conflict(Seed, no_check)))
            end,
            lists:seq(1, 20)
        )
    end}.

%% A planted defect: the Resolver admits every transaction.
no_check_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_check}) end),
        ?debugFmt("no_check: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := no_conflict}, Violation)
    end}.

%% A planted defect: the Resolver does not check the read ranges of a
%% transaction. The reader of the violation read the key in a range.
no_range_check_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_range_check}) end),
        ?debugFmt("no_range_check: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := no_conflict}, Violation)
    end}.

%% A planted defect: the Resolver does not check a transaction against the
%% earlier transactions of its batch. The two transactions of the violation
%% have one commit version.
no_batch_check_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_batch_check}) end),
        ?debugFmt("no_batch_check: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := no_conflict}, Violation),
        #{reader := #{version := Version, index := Index}, writer := #{version := Written, index := WriterIndex}} = Violation,
        ?assertEqual(Version, Written),
        ?assert(WriterIndex < Index, Violation)
    end}.

%% A planted defect: the first commit version of an epoch is the Recovery
%% Version plus 1. The Resolver of the new epoch has no history, and admits
%% a transaction that read a key below a write of the previous epoch.
no_gap_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_gap}) end),
        ?debugFmt("no_gap: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := no_conflict}, Violation),
        #{reader := #{epoch := ReaderEpoch}, writer := #{epoch := WriterEpoch}} = Violation,
        ?assert(ReaderEpoch > WriterEpoch, Violation)
    end}.

%% A planted defect: a Proxy does not report a committed LSN to the
%% Sequencer, so a read version does not follow the commits.
no_report_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_report}) end),
        ?debugFmt("no_report: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := read_version_order}, Violation)
    end}.

%% A planted defect: a Proxy gives a read version without the confirmation
%% that its epoch is live. The Proxy of an ended epoch then gives a read
%% version below a commit of a later epoch.
no_confirm_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_confirm}) end),
        ?debugFmt("no_confirm: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := read_version_order}, Violation),
        #{reader := #{reader_epoch := ReaderEpoch}, acknowledged := #{epoch := Epoch}} = Violation,
        ?assert(ReaderEpoch < Epoch, Violation)
    end}.

%% A planted defect: the StorageServer keeps the writes above the end
%% version of an epoch.
no_rollback_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_rollback}) end),
        ?debugFmt("no_rollback: seed ~p, ~p", [Seed, Violation]),
        ?assert(lists:member(maps:get(property, Violation), [storage_rollback, read_value]), Violation)
    end}.

%% A planted defect: the Resolver does not record the write ranges of a
%% transaction. The writer of the violation cleared the key.
no_write_range_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_write_range}) end),
        ?debugFmt("no_write_range: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := no_conflict, writer := #{clears := [_ | _]}}, Violation)
    end}.

%% A planted defect: the StorageServer does not apply a clear. A read
%% returns a value for a key that a later acknowledged transaction cleared.
no_clear_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_clear}) end),
        ?debugFmt("no_clear: seed ~p, ~p", [Seed, Violation]),
        ?assertMatch(#{property := read_value, reason := {missed, _}}, Violation)
    end}.

%% A planted defect: the StorageServer answers a read below its oldest
%% version, after it has removed older versions.
no_window_check_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_window_check}) end),
        ?debugFmt("no_window_check: seed ~p, ~p", [Seed, Violation]),
        %% A read returns no value for a key that has one, or a select
        %% and a read of the same range differ, or a read of a transaction with its own writes and a read of the
        %% stored rows differ,
        %% because the two read at two times and the StorageServer removes
        %% versions in between.
        ?assert(lists:member(maps:get(property, Violation), [read_value, select_agrees, own_writes]), Violation)
    end}.

%% A planted defect: the StorageServer answers a read at a version that it
%% has not applied. The read does not return a write at or below the read
%% version.
no_wait_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_wait}) end),
        ?debugFmt("no_wait: seed ~p, ~p", [Seed, Violation]),
        %% The StorageServer applies records between two reads of one
        %% transaction, so two reads at one read version can also differ.
        %% The invariants that compare two reads then find the defect.
        ?assert(
            lists:member(maps:get(property, Violation), [read_value, own_writes, range_options_agree, select_agrees]),
            Violation
        ),
        ?assertEqual(ok, maps:get(outcome, run(opts(Seed, #{}))), {seed, Seed})
    end}.

%% A planted defect: the second StorageServer of a run does not apply a
%% clear. Two StorageServers then have different writes for a key. A read
%% from the second StorageServer can find the defect first, as a violation
%% of `read_value'. The test continues with the next seed until the
%% comparison of the StorageServers finds the defect.
one_no_clear_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        OptsFun = fun(Seed) -> (calm(Seed))#{config => #{mode => one_no_clear, faults => false}} end,
        Find = fun Find(Seeds) ->
            {Seed, Violation} = first_violation(Seeds, OptsFun),
            case Violation of
                #{property := replicas_agree} ->
                    {Seed, Violation};
                #{property := read_value} ->
                    Find([Later || Later <- Seeds, Later > Seed])
            end
        end,
        {Seed, Violation} = Find(lists:seq(1, 300)),
        ?debugFmt("one_no_clear: seed ~p, ~p", [Seed, Violation]),
        #{first := First, second := Second} = Violation,
        %% The second StorageServer lacks a clear that the first one has.
        ?assert(lists:any(fun({_Version, Change}) -> Change =:= clear end, First -- Second), Violation)
    end}.

%% The planted defect of `RecoveryNoCas': the coordinated state accepts the
%% write of a Sequencer whose epoch is not the recovery count.
no_cas_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> opts(Seed, #{mode => no_cas}) end),
        ?debugFmt("no_cas: seed ~p, ~p", [Seed, Violation]),
        %% Two Sequencers of one epoch each give read versions. `read_version_order'
        %% is a third consequence of the defect.
        %% The record of one of the two Sequencers is also on no LogServer
        %% that the coordinated state names, which `body_available' finds.
        %% Two StorageServers that follow different records then differ,
        %% which `replicas_agree' finds.
        ?assert(lists:member(maps:get(property, Violation), [durable, unique_versions, read_version_order, kcv_below_dv, body_available, replicas_agree]), Violation),
        ?assertEqual(ok, maps:get(outcome, run(opts(Seed, #{}))), {seed, Seed})
    end}.

%% Runs with preemption points.
%%
%% A step of eta runs a process until the process waits in a `receive'.
%% A callback of a StorageServer and a direct read of a client are
%% therefore one step each. On the BEAM, a direct read can run between two
%% ETS calls of the StorageServer, and the StorageServer between two ETS
%% calls of a direct read.
%%
%% `redwall_storage_ets' declares its calls of `ets' as preemption points,
%% and `redwall_storage' its calls of `atomics' (`-eta_preempt'). With the
%% option `preempt' of `eta_run', the seed decides at each of these calls
%% whether the process yields. These runs use the probability 0.3.
%%
%% The harness reads the tables of a StorageServer between steps
%% (`storage_rollback' and `replicas_agree'). It does not perform these
%% two checks while a StorageServer waits at a preemption point, because
%% the tables then have a part of a change. See `storage_rollback/3' of
%% `redwall_dst'.
preempt_controller(Seed, Mode) ->
    (opts(Seed, #{controller => true, last_op => 80, mode => Mode}))#{settle_steps => 20000, preempt => 0.3}.

preempt_pop(Seed, Mode) ->
    (opts(Seed, #{faults => storage, controller => true, pop => true, last_op => 80, mode => Mode}))#{net => true, settle_steps => 20000, preempt => 0.3}.

%% The runs of `controller_faults' with preemption points. 80 seeds.
preempt_controller_faults_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        {Points, Preemptions} = preempt_sweep(seeds(1, 80), fun(Seed) -> preempt_controller(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("preempt controller faults: ~p points, ~p preemptions, ~p", [Points, Preemptions, Stats]),
        ok = write_stats({preempt_controller_faults, 1}, Stats#{preempt_points => Points, preemptions => Preemptions}),
        ?assertCount(Preemptions > 20000, {Points, Preemptions}),
        %% Clients read the tables of a StorageServer in their own process.
        ?assertCount(maps:get(reads_on_storage_node, Stats, 0) > 300, Stats),
        ?assertCount(maps:get(rollbacks, Stats, 0) > 5, Stats),
        %% The harness performed the checks of the tables, and skipped them
        %% while a StorageServer waited at a preemption point.
        ?assertCount(maps:get(storage_checks, Stats, 0) > 1000, Stats),
        ?assertCount(maps:get(storage_checks_skipped, Stats, 0) > 1000, Stats)
    end}.

%% The runs of `pop_storage_kills' with preemption points: a StorageServer
%% removes old versions, and a StorageServer copies from another one. 80
%% seeds.
preempt_pop_storage_kills_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ok = redwall_dst:reset_stats(),
        {Points, Preemptions} = preempt_sweep(seeds(1, 80), fun(Seed) -> preempt_pop(Seed, correct) end),
        Stats = redwall_dst:stats(),
        ?debugFmt("preempt pop storage kills: ~p points, ~p preemptions, ~p", [Points, Preemptions, Stats]),
        ok = write_stats({preempt_pop_storage_kills, 1}, Stats#{preempt_points => Points, preemptions => Preemptions}),
        ?assertCount(Preemptions > 50000, {Points, Preemptions}),
        ?assertCount(maps:get(reads_on_storage_node, Stats, 0) > 500, Stats),
        ?assertCount(maps:get(storage_copies, Stats, 0) > 20, Stats),
        ?assertCount(maps:get(storage_checks, Stats, 0) > 1000, Stats),
        ?assertCount(maps:get(storage_checks_skipped, Stats, 0) > 1000, Stats)
    end}.

%% A seed determines a run with preemption points, and the trace replays.
preempt_determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        lists:foreach(
            fun(Seed) ->
                Opts = preempt_controller(Seed, correct),
                [First | _] = Results = [run(Opts) || _ <- lists:seq(1, 3)],
                ?assertEqual(1, length(lists:usort([maps:get(trace, R) || R <- Results])), {seed, Seed, [eta_run:summary(R) || R <- Results]}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                ?assert(maps:get(preemptions, maps:get(sched, First)) > 0, {seed, Seed}),
                Replayed = eta_run:replay(redwall_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            [1, 2, 3]
        )
    end}.

%% A planted defect: the storage engine changes the row of a key before it
%% stores the older version of the key. A direct read at a lower version
%% between the two writes misses the older version. The run without the
%% option `preempt' for the seed that finds the defect passes, because a
%% write of the StorageServer is then one step.
row_before_history_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> preempt_pop(Seed, row_before_history) end),
        ?debugFmt("row_before_history: seed ~p, ~p", [Seed, Violation]),
        ?assert(lists:member(maps:get(property, Violation), [read_value, own_writes, select_agrees, range_options_agree]), Violation),
        Without = run(maps:remove(preempt, preempt_pop(Seed, row_before_history))),
        ?assertEqual(ok, maps:get(outcome, Without), {seed, Seed, eta_run:summary(Without)}),
        %% Without the option, no run of the first 60 seeds finds the defect.
        sweep(seeds(1, 60), fun(S) -> maps:remove(preempt, preempt_pop(S, row_before_history)) end)
    end}.

%% A planted defect: a StorageServer publishes the version of a record
%% before it writes the rows of the record. A direct read between the two
%% misses the rows. A client finds the defect because it keeps the handle
%% of the StorageServer (`redwall_storage:kept_handle/1'). A message for
%% the handle in each transaction waits for the end of the callback that
%% applies the record.
version_before_rows_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        {Seed, Violation} = first_violation(lists:seq(1, 300), fun(Seed) -> preempt_pop(Seed, version_before_rows) end),
        ?debugFmt("version_before_rows: seed ~p, ~p", [Seed, Violation]),
        ?assert(lists:member(maps:get(property, Violation), [read_value, own_writes, select_agrees, range_options_agree]), Violation),
        Without = run(maps:remove(preempt, preempt_pop(Seed, version_before_rows))),
        ?assertEqual(ok, maps:get(outcome, Without), {seed, Seed, eta_run:summary(Without)}),
        %% Without the option, no run of the first 60 seeds finds the defect.
        sweep(seeds(1, 60), fun(S) -> maps:remove(preempt, preempt_pop(S, version_before_rows)) end)
    end}.

%% Runs each seed, asserts the outcome and the audit, and returns the
%% number of preemption points and of preemptions of the runs.
preempt_sweep(Seeds, OptsFun) ->
    lists:foldl(
        fun(Seed, {Points, Preemptions}) ->
            Result = #{sched := Sched} = run(OptsFun(Seed)),
            ?assertEqual(ok, maps:get(outcome, Result), {seed, Seed, eta_run:summary(Result)}),
            ?assertEqual(ok, eta_run:audit(Result), {seed, Seed, eta_run:summary(Result)}),
            {Points + maps:get(preempt_points, Sched), Preemptions + maps:get(preemptions, Sched)}
        end,
        {0, 0},
        Seeds
    ).

sweep(Seeds, OptsFun) ->
    lists:foreach(
        fun(Seed) ->
            Result = run(OptsFun(Seed)),
            ?assertEqual(ok, maps:get(outcome, Result), {seed, Seed, eta_run:summary(Result)}),
            ?assertEqual(ok, eta_run:audit(Result), {seed, Seed, eta_run:summary(Result)})
        end,
        Seeds
    ).

first_violation([], _OptsFun) ->
    error(no_seed_found_the_planted_defect);
first_violation([Seed | Seeds], OptsFun) ->
    case run(OptsFun(Seed)) of
        #{outcome := {violation, Violation}} -> {Seed, Violation};
        #{outcome := ok} -> first_violation(Seeds, OptsFun);
        Result -> error({seed, Seed, eta_run:summary(Result)})
    end.
