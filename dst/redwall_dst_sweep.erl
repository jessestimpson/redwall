%% This module runs the simulation workloads on a range of seeds.
%% `dst/sweep.sh' starts it. The nightly workflow of GitHub Actions runs
%% `dst/sweep.sh' with seeds that no earlier night used.
%%
%% The sweep differs from the suites `redwall_dst_tests', `etx_dst_tests'
%% and `redwall_registry_dst_tests' in these points:
%%   - A failure does not stop the sweep. The sweep records the failure and
%%     continues with the next run.
%%   - The sweep checks each run. The suites also check totals over all runs
%%     of a test, for example the number of kills.
%%   - The sweep does not run the planted defects by default.
%%   - The sweep discards an unreliable run if a second run of the seed
%%     passes. See `judge/2'.
%%
%% `workloads/0' repeats the configurations of the suites. A new workload
%% of a suite is added to `workloads/0' by hand.
%%
%% The module follows `peace_dst_sweep' of peace.
-module(redwall_dst_sweep).

-export([main/0, workloads/0, planted/0]).

%% The limit for one run, in milliseconds.
-define(RUN_TIMEOUT, 600000).

%% The number of characters of a violation that a failure record holds.
-define(DETAIL_CHARS, 3000).

%% Each workload is `{Name, Suite, Options}'. `Suite' is the module whose
%% function `run/1' performs a run. `Options' is a fun from a seed to the
%% options of a run.
workloads() ->
    core() ++ etx() ++ registry().

%% The workloads of `redwall_dst_tests'.
core() ->
    T = redwall_dst_tests,
    [
        {Name, T, Options}
     || {Name, Options} <- [
            {calm, fun T:calm/1},
            {faults, fun(Seed) -> T:opts(Seed, #{}) end},
            {disconnects, correct(fun T:disconnects/2)},
            {controller_calm, fun(Seed) -> (controller(Seed, #{faults => false}))#{net => true} end},
            {controller_faults, fun(Seed) -> controller(Seed, #{}) end},
            {three_workers, correct(fun T:three_workers/2)},
            {controller_partitions, correct(fun T:controller_partitions/2)},
            {pop_calm, fun(Seed) -> (controller(Seed, #{faults => false, pop => true}))#{net => true} end},
            {pop_faults, correct(fun T:pop/2)},
            {pop_storage_kills, fun(Seed) -> (controller(Seed, #{faults => storage, pop => true}))#{net => true} end},
            {watch_calm, correct(fun T:watch_live/2)},
            {watch_faults, correct(fun T:watch_faults/2)},
            {watch_clear_calm, correct(fun T:watch_clear_live/2)},
            {watch_clear_faults, correct(fun T:watch_clear_faults/2)},
            {watch_late, correct(fun T:watch_late/2)},
            {watch_late_pop, correct(fun T:watch_late_pop/2)},
            {mixed_calm, fun T:mixed_calm/1},
            {mixed_faults, correct(fun T:mixed/2)},
            {mixed_controller_faults, fun T:mixed_controller/1},
            {mixed_pop_storage_kills, fun T:mixed_pop/1},
            {mixed_peace_faults, fun T:mixed_peace/1},
            {peace_calm, fun(Seed) -> T:peace(T:calm(Seed)) end},
            {peace_faults, fun(Seed) -> T:peace(T:opts(Seed, #{})) end},
            {peace_controller_faults, fun(Seed) -> T:peace(controller(Seed, #{})) end},
            {peace_controller_partitions, fun(Seed) -> T:peace(T:controller_partitions(Seed, correct)) end},
            {peace_coordinator_changes, correct(fun T:coordinator_changes/2)},
            {rate_calm, correct(fun T:rate_calm/2)},
            {rate_faults, fun(Seed) -> T:rate(Seed, #{}) end},
            {batcher_calm, correct(fun T:batcher_calm/2)},
            {batcher_faults, correct(fun T:batcher_faults/2)},
            {second_cluster, correct(fun T:second_cluster/2)},
            {peace_second_cluster, fun T:peace_second_cluster/1},
            {preempt_controller_faults, correct(fun T:preempt_controller/2)},
            {preempt_pop_storage_kills, correct(fun T:preempt_pop/2)},
            {sessions_calm, fun T:sessions_calm/1},
            {sessions_cuts, correct(fun T:sessions_cuts/2)},
            {sessions_faults, correct(fun T:sessions/2)},
            {sessions_partitions, correct(fun T:sessions_partitions/2)},
            {closes_calm, fun(Seed) -> T:closes(calm, Seed, correct) end},
            {closes_cuts, fun(Seed) -> T:closes(cuts, Seed, correct) end},
            {closes_faults, fun(Seed) -> T:closes(faults, Seed, correct) end},
            {owned_cuts, correct(fun T:owned_cuts/2)},
            {owned_faults, correct(fun T:owned/2)}
        ]
    ].

%% The workloads of `etx_dst_tests'.
etx() ->
    T = etx_dst_tests,
    [
        {etx_calm, T, fun T:calm/1},
        {etx_faults, T, fun(Seed) -> T:opts(Seed, #{}) end},
        {etx_rolling, T, fun(Seed) -> T:rolling(Seed, #{}) end},
        {etx_alone, T, fun(Seed) -> T:alone(Seed, #{}) end},
        {etx_idle, T, fun T:idle/1},
        {etx_alone_idle, T, fun T:alone_idle/1},
        {etx_full_restart, T, fun(Seed) -> T:opts(Seed, #{restart_at => 30}) end}
    ].

%% The workloads of `redwall_registry_dst_tests'.
registry() ->
    T = redwall_registry_dst_tests,
    [
        {Name, T, fun(Seed) -> T:opts(Seed, Config) end}
     || {Name, Config} <- [
            {registry_calm, #{faults => false}},
            {registry_faults, #{}},
            {registry_node_stays_down, #{restart_at_end => false}},
            {registry_crashes, #{crashes => true}}
        ]
    ].

%% Workloads with a planted defect. A sweep runs one of them only when the
%% workload is named. They show that the sweep and the report can fail.
planted() ->
    [
        {planted_no_check, redwall_dst_tests, fun(Seed) -> redwall_dst_tests:opts(Seed, #{mode => no_check}) end},
        {planted_no_cleanup, redwall_dst_tests, fun(Seed) -> redwall_dst_tests:owned_cuts(Seed, owned_no_cleanup) end}
    ].

correct(Options) ->
    fun(Seed) -> Options(Seed, correct) end.

controller(Seed, Config) ->
    (redwall_dst_tests:opts(Seed, Config#{controller => true, last_op => 80}))#{settle_steps => 20000}.

%% Runs `Count' seeds from `First' on. The arguments follow `-extra':
%%   Dir       the directory of the results
%%   Select    the name of a workload, or the module of a suite for every
%%             workload of the suite
%%   First     the first seed
%%   Count     the number of seeds
%%   Deadline  no run starts after this time, in seconds of Unix time
%%
%% Writes one JSON object for each failure to
%% `Dir/failures-Select-First.jsonl' and the number of runs to
%% `Dir/runs-Select-First'. Prints one line that starts with `DISCARDED' for
%% each discarded run. The exit status is 0 if the results are complete,
%% whether or not a run failed.
main() ->
    [Dir, Select, First0, Count, Deadline0] = init:get_plain_arguments(),
    First = list_to_integer(First0),
    Deadline = list_to_integer(Deadline0),
    Workloads = select(Select),
    Failures = filename:join(Dir, "failures-" ++ Select ++ "-" ++ First0 ++ ".jsonl"),
    RunsFile = filename:join(Dir, "runs-" ++ Select ++ "-" ++ First0),
    Watchdog = spawn_link(fun() -> watchdog(Failures, RunsFile) end),
    Runs = [
        {Workload, Seed}
     || Seed <- lists:seq(First, First + list_to_integer(Count) - 1), Workload <- Workloads
    ],
    Done = run_all(Runs, Deadline, Watchdog, Failures, 0),
    Watchdog ! stop,
    ok = file:write_file(RunsFile, integer_to_list(Done)),
    halt(0).

select(Select) ->
    All = workloads() ++ planted(),
    case [W || W = {_, Suite, _} <- workloads(), atom_to_list(Suite) =:= Select] of
        [] ->
            case [W || W = {Name, _, _} <- All, atom_to_list(Name) =:= Select] of
                [Workload] ->
                    [Workload];
                [] ->
                    io:format("There is no workload ~s. The workloads are:~n", [Select]),
                    [io:format("  ~s~n", [Name]) || {Name, _, _} <- All],
                    halt(2)
            end;
        Workloads ->
            Workloads
    end.

run_all([], _Deadline, _Watchdog, _Failures, Done) ->
    Done;
run_all([{Workload = {Name, _, _}, Seed} | Runs], Deadline, Watchdog, Failures, Done) ->
    case erlang:system_time(second) >= Deadline of
        true ->
            Done;
        false ->
            Watchdog ! {run, Name, Seed, Done},
            case run(Workload, Seed) of
                ok ->
                    run_all(Runs, Deadline, Watchdog, Failures, Done + 1);
                First = {failed, _, _, _} ->
                    %% The run is repeated in the same node. A seed
                    %% determines a run, so a second result that differs
                    %% shows a fault of the simulation.
                    Watchdog ! {run, Name, Seed, Done},
                    Second = run(Workload, Seed),
                    case judge(First, Second) of
                        {discard, Detail} ->
                            io:format("DISCARDED ~s seed ~b: ~0tp~n", [Name, Seed, Detail]);
                        {report, Kind, Check, Detail, Reproduced} ->
                            ok = record(Failures, Name, Seed, Kind, Check, Detail, Reproduced)
                    end,
                    case Second of
                        {exception, Detail2} ->
                            ok = record(Failures, Name, Seed, harness, exception, Detail2, false),
                            Done + 1;
                        _ ->
                            run_all(Runs, Deadline, Watchdog, Failures, Done + 1)
                    end;
                {exception, Detail} ->
                    %% An exception can leave processes behind, so this node
                    %% runs no further seed.
                    ok = record(Failures, Name, Seed, harness, exception, Detail, false),
                    Done + 1
            end
    end.

%% Decides what the sweep does with a failed run, from the results of the run
%% and of a second run of the same seed.
%%
%% The check `suspect_run' means that no invariant was violated, but that the
%% real clock decided a part of the schedule, for example because the machine
%% stopped the node for a time. Such a run is discarded if the second run
%% passes. If the second run has another failure, the sweep reports the
%% failure of the second run.
judge({failed, _, suspect_run, Detail}, ok) ->
    {discard, Detail};
judge({failed, _, suspect_run, _}, {failed, Kind, Check, Detail}) when Check =/= suspect_run ->
    {report, Kind, Check, Detail, false};
judge({failed, Kind, Check, Detail}, {failed, Kind, Check, _}) ->
    {report, Kind, Check, Detail, true};
judge({failed, Kind, Check, Detail}, _) ->
    {report, Kind, Check, Detail, false}.

%% The kind of a failure is one of:
%%   safety       an invariant was violated
%%   convergence  a check of the end of a run, which must hold within the
%%                settle steps, did not hold
%%   harness      the run ended without a result that can be used
run({_Name, Suite, Options}, Seed) ->
    try
        Result = Suite:run(Options(Seed)),
        case {maps:get(outcome, Result), eta_run:audit(Result)} of
            {ok, ok} -> ok;
            {ok, Suspect} -> {failed, harness, suspect_run, Suspect};
            {{violation, V = #{property := P}}, _} -> {failed, kind(P), P, V};
            {{error, Reason}, _} -> {failed, harness, label(Reason), Reason}
        end
    catch
        Class:Reason1:Stack -> {exception, {Class, Reason1, Stack}}
    end.

kind(Property) ->
    case lists:member(Property, final_checks()) of
        true -> convergence;
        false -> safety
    end.

%% The properties of the harnesses that hold only at the end of a run, after
%% the faults have stopped.
final_checks() ->
    [
        %% redwall_dst
        leader, stale_leader, epoch, worker_db_info, log_copies, watch_fires, late_commit,
        commit_answered, session_final, owned_final, coordinator_change_done,
        coordinator_members, coordinator_list, coordinators_learned, b_live,
        %% etx_dst, and `final' also of redwall_registry_dst
        idle_convergence, final
    ].

label(Reason) when is_atom(Reason) -> Reason;
label(Reason) when is_tuple(Reason), is_atom(element(1, Reason)) -> element(1, Reason);
label(_) -> error.

record(File, Name, Seed, Kind, Check, Detail, Reproduced) ->
    Text = unicode:characters_to_binary(string:slice(io_lib:format("~tp", [Detail]), 0, ?DETAIL_CHARS)),
    io:format("FAILED ~s seed ~b: ~s ~s~n", [Name, Seed, Kind, Check]),
    Line = json:encode(#{
        workload => Name,
        seed => Seed,
        kind => Kind,
        check => Check,
        reproduced => Reproduced,
        detail => Text
    }),
    file:write_file(File, [Line, $\n], [append]).

%% Ends the node when a run takes longer than `?RUN_TIMEOUT', and records
%% the run as a failure.
watchdog(Failures, RunsFile) ->
    receive
        {run, Name, Seed, Done} -> watch(Failures, RunsFile, Name, Seed, Done);
        stop -> ok
    end.

watch(Failures, RunsFile, Name, Seed, Done) ->
    receive
        {run, Name1, Seed1, Done1} -> watch(Failures, RunsFile, Name1, Seed1, Done1);
        stop -> ok
    after ?RUN_TIMEOUT ->
        ok = record(Failures, Name, Seed, harness, run_timeout, {limit_ms, ?RUN_TIMEOUT}, false),
        ok = file:write_file(RunsFile, integer_to_list(Done + 1)),
        halt(0)
    end.
