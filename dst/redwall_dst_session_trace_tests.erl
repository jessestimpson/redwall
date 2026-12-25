%% This suite validates simulated runs with sessions against
%% `formal/Session.tla' with TLC. `make trace' runs the suite. The suite
%% needs Java.
%%
%% See `redwall_dst_session_trace' for the method and its limitations, and
%% `formal/TraceSession.tla' for the trace spec.
-module(redwall_dst_session_trace_tests).

-include_lib("eunit/include/eunit.hrl").

-export([check/2]).

-define(TIMEOUT, 1800).

%% The times of the sessions in the simulation. See `redwall_dst_client'.
-define(TIMES, #{timeout_ms => 200, grace_ms => 500}).

%% Runs the simulation with the options `Opts', writes the trace of the
%% run to `_build/traces/Name' and runs TLC on the trace. Returns
%% `{accepted | rejected | empty | error, Outcome, Counts, Output}'.
%% `Outcome' is the verdict of the invariants of the simulation. `Counts'
%% has the number of actions of each kind.
check(Name, Opts = #{config := Config}) ->
    Result = redwall_dst_tests:run(Opts#{config := Config#{session_trace => true}}),
    Outcome = maps:get(outcome, Result),
    case redwall_dst_session_trace:actions(redwall_dst_session_trace:events(), ?TIMES) of
        empty ->
            {empty, Outcome, #{}, ""};
        Trace ->
            Dir = filename:join(["_build", "traces", Name]),
            ok = redwall_dst_session_trace:write(Dir, Trace),
            Output = os:cmd("formal/check_trace.sh " ++ Dir ++ " TraceSession 2>&1"),
            Verdict =
                case Output of
                    "accepted" ++ _ -> accepted;
                    "REJECTED" ++ _ -> rejected;
                    _ -> error
                end,
            {Verdict, Outcome, redwall_dst_session_trace:counts(Trace), Output}
    end.

%% TLC must accept the trace of every run, and the invariants must hold.
%% Returns the sum of the counts of the actions.
sweep(Prefix, Seeds, OptsFun) ->
    lists:foldl(
        fun(Seed, Sum) ->
            {Verdict, Outcome, Counts, Output} = check(Prefix ++ "-" ++ integer_to_list(Seed), OptsFun(Seed)),
            ?assertEqual({accepted, ok}, {Verdict, Outcome}, {seed, Seed, Output}),
            maps:merge_with(fun(_Action, A, B) -> A + B end, Sum, Counts)
        end,
        #{},
        Seeds
    ).

%% Returns the first seed whose trace TLC rejects, with the verdict of the
%% invariants for that seed and the output of the check.
first_rejected(_Prefix, [], _OptsFun) ->
    error(no_seed_produced_a_trace_that_tlc_rejects);
first_rejected(Prefix, [Seed | Seeds], OptsFun) ->
    case check(Prefix ++ "-" ++ integer_to_list(Seed), OptsFun(Seed)) of
        {rejected, Outcome, _Counts, Output} -> {Seed, Outcome, Output};
        {error, _Outcome, _Counts, Output} -> error({tlc_failed, Seed, Output});
        _ -> first_rejected(Prefix, Seeds, OptsFun)
    end.

%% Runs without faults.
session_calm_test_() ->
    {timeout, ?TIMEOUT, fun() -> report(sweep("session-calm", lists:seq(1, 30), fun redwall_dst_tests:sessions_calm/1)) end}.

%% Cuts of a worker node from the nodes with a ClusterController process.
%% 100 seeds in 4 shards, because `dst/run.sh' runs several tests at the
%% same time.
session_cuts_1_test_() -> session_cuts_shard(1, 25).
session_cuts_2_test_() -> session_cuts_shard(26, 50).
session_cuts_3_test_() -> session_cuts_shard(51, 75).
session_cuts_4_test_() -> session_cuts_shard(76, 100).

session_cuts_shard(From, To) ->
    {timeout, ?TIMEOUT, fun() ->
        report(sweep("session-cuts", lists:seq(From, To), fun(Seed) -> redwall_dst_tests:sessions_cuts(Seed, correct) end))
    end}.

%% Kills, partitions, and lost and delayed messages. 100 seeds in 2 shards.
session_faults_1_test_() -> session_faults_shard(1, 50).
session_faults_2_test_() -> session_faults_shard(51, 100).

session_faults_shard(From, To) ->
    {timeout, ?TIMEOUT, fun() ->
        report(sweep("session-faults", lists:seq(From, To), fun(Seed) -> redwall_dst_tests:sessions(Seed, correct) end))
    end}.

%% Partitions between the nodes with a ClusterController process.
session_partitions_test_() ->
    {timeout, ?TIMEOUT, fun() ->
        report(sweep("session-partitions", lists:seq(1, 50), fun(Seed) -> redwall_dst_tests:sessions_partitions(Seed, correct) end))
    end}.

%% Runs in which clients end the session of a worker: 50 seeds with cuts of
%% a worker node, and 50 seeds with every fault.
session_closes_cuts_test_() -> session_closes(cuts).
session_closes_faults_test_() -> session_closes(faults).

session_closes(Faults) ->
    {timeout, ?TIMEOUT, fun() ->
        Prefix = "session-closes-" ++ atom_to_list(Faults),
        Counts = sweep(Prefix, lists:seq(1, 50), fun(Seed) -> redwall_dst_tests:closes(Faults, Seed, correct) end),
        ?assert(maps:get("ReceiveClosed", Counts, 0) > 40, Counts),
        report(Counts)
    end}.

%% The following tests show that TLC can reject a trace. Each test plants
%% a defect and searches for a seed whose trace TLC rejects.

%% The lease of a worker lasts 3000 ms. The model gives the lease the
%% `Timeout' of 200 ms.
long_lease_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-long-lease", session_long_lease, fun redwall_dst_tests:sessions_cuts/2, "\"Receive\"") end}.

%% The transaction of a client does not read the key of the session. The
%% model allows the commit of a client only for an open session.
no_check_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-no-check", session_no_check, fun redwall_dst_tests:sessions_cuts/2, "\"TxnBegin\"") end}.

%% The end of a session does not clear the key range of the session.
no_clear_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-no-clear", session_no_clear, fun redwall_dst_tests:sessions_cuts/2, "dbKeys") end}.

%% The end of a session clears the key range of every session.
clear_all_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-clear-all", session_clear_all, fun redwall_dst_tests:sessions_cuts/2, "dbKeys") end}.

%% The transaction of a ClusterController does not compare the term of
%% the database with its term, and a leader does not step down.
no_fence_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-no-fence", session_no_fence, fun redwall_dst_tests:sessions_partitions/2, "\"JobCommit\"") end}.

%% A worker that ends its session keeps its lease.
close_held_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-close-held", session_close_held, fun(S, M) -> redwall_dst_tests:closes(cuts, S, M) end, "\"Close\"") end}.

%% A worker that ends its session accepts an answer with a session.
close_answer_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-close-answer", session_close_answer, fun(S, M) -> redwall_dst_tests:closes(cuts, S, M) end, "\"Receive\"") end}.

%% A leader answers a request for the end of a session at the start of its
%% transaction.
close_early_is_rejected_test_() ->
    {timeout, ?TIMEOUT, fun() -> rejected("session-close-early", session_close_early, fun(S, M) -> redwall_dst_tests:closes(cuts, S, M) end, "\"ReceiveClosed\"") end}.

%% TLC rejects a trace with the planted defect `Mode', at an action whose
%% description contains `Action'. TLC accepts the trace of the same seed
%% without the defect.
rejected(Prefix, Mode, OptsFun, Action) ->
    {Seed, Outcome, Output} = first_rejected(Prefix, lists:seq(1, 100), fun(S) -> OptsFun(S, Mode) end),
    ?debugFmt("~s: seed ~b, invariants ~0p, ~s", [Prefix, Seed, verdict(Outcome), string:trim(Output)]),
    ?assertNotEqual(nomatch, string:find(Output, Action), Output),
    ?assertMatch({accepted, ok, _, _}, check(Prefix ++ "-fixed", OptsFun(Seed, correct))).

verdict(ok) -> ok;
verdict(Outcome) -> element(1, Outcome).

%% Prints the number of actions of each kind in the sweep.
report(Counts) ->
    ?debugFmt("actions: ~0p", [Counts]).
