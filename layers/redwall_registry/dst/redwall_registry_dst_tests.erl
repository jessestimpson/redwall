%% The simulation suite of redwall_registry. See `redwall_registry_dst' for
%% the harness. Run the suite with `make registry-dst'.
-module(redwall_registry_dst_tests).

-include_lib("eunit/include/eunit.hrl").

-export([run/1, opts/2]).

%% The limit for one test, in seconds.
-define(TIMEOUT, 900).

opts(Seed, Config) ->
    redwall_registry_dst:opts(Seed, Config).

%% `supervisor' and `redwall_sup' do not include the header of eta. The
%% function applies the parse transform of eta to them in memory, so that a
%% child of a supervisor starts under the scheduler of eta and on the
%% simulated node of its parent.
run(Opts) ->
    ok = instrument(supervisor),
    ok = instrument(redwall_sup),
    eta_run:run(redwall_registry_dst, Opts).

%% Rewrites a module in memory with the parse transform of eta, once in a
%% node. The function follows `Eta.Beam.instrument/1' of eta, which is a
%% module for Elixir.
instrument(Module) ->
    case persistent_term:get({?MODULE, instrumented, Module}, false) of
        true ->
            ok;
        false ->
            {Module, Beam, File} = code:get_object_code(Module),
            {ok, {Module, [{debug_info, {debug_info_v1, Backend, Data}}]}} = beam_lib:chunks(Beam, [debug_info]),
            {ok, Forms} = Backend:debug_info(erlang_v1, Module, Data, []),
            {ok, Module, Rewritten, _Warnings} = compile:forms(eta_transform:parse_transform(Forms, []), [debug_info, return_errors, return_warnings]),
            %% The directory of stdlib is sticky, which refuses a load.
            _ = code:unstick_mod(Module),
            _ = code:purge(Module),
            {module, Module} = code:load_binary(Module, File, Rewritten),
            ok = eta_sched:instrumented([Module]),
            persistent_term:put({?MODULE, instrumented, Module}, true)
    end.

sweep(Name, Seeds, Config) ->
    ok = redwall_registry_dst:reset_stats(),
    lists:foreach(
        fun(Seed) ->
            Result = run(opts(Seed, Config)),
            ?assertEqual(ok, maps:get(outcome, Result), {seed, Seed, eta_run:summary(Result)}),
            ?assertEqual(ok, eta_run:audit(Result), {seed, Seed, eta_run:summary(Result)})
        end,
        Seeds
    ),
    Stats = redwall_registry_dst:stats(),
    ?debugFmt("~s: ~0p", [Name, Stats]),
    Stats.

%% The properties that the runs of the seeds violate.
properties_violated(Seeds, Config) ->
    lists:usort([
        maps:get(property, Violation)
     || Seed <- Seeds,
        #{outcome := {violation, Violation}} <- [run(opts(Seed, Config))]
    ]).

%% The same seed gives the same trace, the audit of eta reports nothing,
%% and the trace replays.
determinism_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        lists:foreach(
            fun(Seed) ->
                Opts = opts(Seed, #{}),
                [First, Second] = [run(Opts) || _ <- [1, 2]],
                ?assertEqual(maps:get(trace, First), maps:get(trace, Second), {seed, Seed}),
                ?assertEqual(ok, eta_run:audit(First), {seed, Seed, eta_run:summary(First)}),
                Replayed = eta_run:replay(redwall_registry_dst, maps:get(trace, First), Opts),
                ?assertEqual({maps:get(outcome, First), 0}, {maps:get(outcome, Replayed), maps:get(skipped, Replayed)}, {seed, Seed})
            end,
            lists:seq(1, 5)
        )
    end}.

%% Runs without faults. 20 seeds.
calm_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Stats = sweep("calm", lists:seq(1, 20), #{faults => false}),
        ?assert(maps:get(registered, Stats, 0) > 120, Stats),
        ?assert(maps:get(refused, Stats, 0) > 80, Stats),
        ?assert(maps:get(stops, Stats, 0) > 120, Stats)
    end}.

%% Runs with kills of one node, restarts and partitions. 40 seeds in 2
%% shards.
faults_1_test_() -> faults_shard(1, lists:seq(1, 20)).
faults_2_test_() -> faults_shard(2, lists:seq(21, 40)).

faults_shard(Shard, Seeds) ->
    {timeout, ?TIMEOUT, fun() ->
        Stats = sweep(io_lib:format("faults ~b", [Shard]), Seeds, #{}),
        ?assert(maps:get(registered, Stats, 0) > 80, Stats),
        ?assert(maps:get(kills, Stats, 0) >= 20, Stats),
        ?assert(maps:get(restarts, Stats, 0) >= 20, Stats),
        ?assert(maps:get(partitions, Stats, 0) >= 20, Stats)
    end}.

%% Runs that end with the killed node stopped. 20 seeds.
node_stays_down_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Stats = sweep("node stays down", lists:seq(1, 20), #{restart_at_end => false}),
        ?assert(maps:get(registered, Stats, 0) > 80, Stats),
        ?assert(maps:get(kills, Stats, 0) >= 20, Stats)
    end}.

%% Runs in which a partition prevents the formation of the coordinators until
%% the last operation. The victim then runs at the end of the run. Before
%% 2026-12-26 the harness stopped the victim for the rest of the run, the
%% coordinators could not form their cluster, and such a run violated
%% `final'. A change of the processes of a cluster changes the seeds that
%% reach this state. The seeds are from a search on 2026-12-31.
not_formed_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Stats = sweep("not formed", [1, 35], #{restart_at_end => false}),
        ?assertEqual(2, maps:get(not_formed, Stats, 0), Stats)
    end}.

%% Runs in which the current epoch has its only member on the victim after the
%% last operation. The victim then runs at the end of the run. Before
%% 2026-12-30 the harness stopped the victim for the rest of the run, and such
%% a run violated `final'. The nightly sweep of 2026-12-30 found the defect. The
%% seeds are from a search of the seeds 1 to 2,000 on 2026-12-31. A change of the processes of a cluster changes the seeds that reach
%% this state.
only_member_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Stats = sweep("only member", [33, 323, 387, 445, 635], #{restart_at_end => false}),
        ?assertEqual(5, maps:get(only_member, Stats, 0), Stats)
    end}.

%% Runs in which redwall resets the database: the only member of the epoch was on
%% the victim, and the victim starts again. The seeds are from a search of the
%% seeds 1 to 8,000 on 2027-01-01, in which 34 runs had a reset. These seeds pass
%% also with versions that start again at 1 after a reset. They do not show that
%% the invariants can find that defect. A change of the processes of a cluster
%% changes the seeds that reach this state.
reset_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Stats = sweep("reset", [323, 387, 758, 1166, 1217, 1344, 1381, 1521], #{}),
        ?assertEqual(8, maps:get(resets, Stats, 0), Stats)
    end}.

%% Runs in which the lease of a node with registered processes ends. With
%% the kill in `redwall_registry_lease' turned off by hand on 2026-12-31,
%% each of these seeds violated `unique' or `final', and no other seed from 1
%% to 600 did. A change of the processes of a cluster changes these seeds.
lease_ends_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        sweep("lease ends", [51, 70, 75, 128, 138, 144, 148, 166, 207, 252, 255, 269, 356, 405, 421, 422, 430, 444, 445, 487, 501, 546, 565], #{})
    end}.

%% Runs with faults and kills of `redwall_registry_monitor' and
%% `redwall_registry_lease'. 40 seeds in 2 shards.
crashes_1_test_() -> crashes_shard(1, lists:seq(1, 20)).
crashes_2_test_() -> crashes_shard(2, lists:seq(21, 40)).

crashes_shard(Shard, Seeds) ->
    {timeout, ?TIMEOUT, fun() ->
        Stats = sweep(io_lib:format("crashes ~b", [Shard]), Seeds, #{crashes => true}),
        ?assert(maps:get(registered, Stats, 0) > 40, Stats),
        ?assert(maps:get(crashes, Stats, 0) >= 80, Stats)
    end}.

%% A planted defect: a registration reads and writes in two transactions.
split_register_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        Properties = properties_violated(lists:seq(1, 20), #{mode => split_register, faults => false, stops => false}),
        ?debugFmt("split_register: ~0p", [Properties]),
        ?assert(lists:member(unique, Properties), Properties)
    end}.

%% A planted defect: a registration without the monitor. A run that
%% violates `final' uses every settle step, so the test has 5 seeds.
unmonitored_is_found_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        ?assertEqual([final], properties_violated(lists:seq(1, 5), #{mode => unmonitored, faults => false}))
    end}.
