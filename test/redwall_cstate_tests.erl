-module(redwall_cstate_tests).

-include_lib("eunit/include/eunit.hrl").

-define(META, #{index => 1}).

logs(Epoch) ->
    #{epoch => Epoch, logs => [{log, Epoch, N} || N <- [1, 2, 3]], replication => 2}.

apply_all(Values) ->
    lists:foldl(
        fun(Value, {State, _Reply}) -> redwall_cstate:apply(?META, Value, State) end,
        {redwall_cstate:init([]), undefined},
        Values
    ).

%% The first Sequencer locks the empty coordinated state and writes the log
%% system of epoch 1.
first_epoch_test() ->
    S0 = redwall_cstate:init([]),
    ?assertEqual(#{count => 0, owner => undefined, current => undefined, old => [], controller => {0, undefined}, storages => #{}, generation => 0, coordinators => {0, []}}, S0),
    {S1, {ok, 1, S1}} = redwall_cstate:apply(?META, {lock, 0, a}, S0),
    {S2, ok} = redwall_cstate:apply(?META, {write, 1, a, logs(1), undefined}, S1),
    ?assertEqual(#{count => 1, owner => a, current => logs(1), old => [], controller => {0, undefined}, storages => #{}, generation => 0, coordinators => {0, []}}, S2).

%% A recovery ends the previous epoch at the Recovery Version.
recovery_test() ->
    {S, ok} = apply_all([
        {lock, 0, a},
        {write, 1, a, logs(1), undefined},
        {lock, 1, b},
        {write, 2, b, logs(2), 7}
    ]),
    ?assertEqual(
        #{count => 2, owner => b, current => logs(2), old => [(logs(1))#{end_version => 7}], controller => {0, undefined}, storages => #{}, generation => 0, coordinators => {0, []}},
        S
    ).

%% Two Sequencers read the count 1. The second lock fails.
lock_is_compare_and_set_test() ->
    {S, {ok, 2, _}} = apply_all([{lock, 0, a}, {write, 1, a, logs(1), undefined}, {lock, 1, b}]),
    ?assertEqual({S, {error, {count, 2}}}, redwall_cstate:apply(?META, {lock, 1, c}, S)).

%% Sequencer b locks. Sequencer c locks after it. The write of b fails, and
%% the write of c succeeds. This is the race of the config `RecoveryNoCas'.
write_is_compare_and_set_test() ->
    {S, {ok, 3, _}} = apply_all([
        {lock, 0, a},
        {write, 1, a, logs(1), undefined},
        {lock, 1, b},
        {lock, 2, c}
    ]),
    ?assertEqual({S, {error, {count, 3}}}, redwall_cstate:apply(?META, {write, 2, b, logs(2), 7}, S)),
    {S1, ok} = redwall_cstate:apply(?META, {write, 3, c, logs(3), 5}, S),
    ?assertEqual([(logs(1))#{end_version => 5}], maps:get(old, S1)),
    ?assertEqual(logs(3), maps:get(current, S1)).

%% A Sequencer cannot write an epoch that another Sequencer owns.
write_needs_the_owner_test() ->
    {S, {ok, 2, _}} = apply_all([{lock, 0, a}, {write, 1, a, logs(1), undefined}, {lock, 1, b}]),
    ?assertEqual({S, {error, {count, 2}}}, redwall_cstate:apply(?META, {write, 2, x, logs(2), 7}, S)).

%% A value that is proposed again after a timeout is applied twice. The
%% second application gives the same reply and does not change the state.
values_are_idempotent_test() ->
    {S1, R1 = {ok, 1, _}} = apply_all([{lock, 0, a}]),
    ?assertEqual({S1, R1}, redwall_cstate:apply(?META, {lock, 0, a}, S1)),
    {S2, ok} = apply_all([{lock, 0, a}, {write, 1, a, logs(1), undefined}, {lock, 1, b}, {write, 2, b, logs(2), 7}]),
    ?assertEqual({S2, ok}, redwall_cstate:apply(?META, {write, 2, b, logs(2), 7}, S2)).

%% The second application of every value, in a state with a log system, a
%% ClusterController, a StorageServer and a list of the coordinators. The
%% values `lock', `write', `elect', `storage', `forget_storage' and
%% `coordinators' give the same reply and do not change the state. The value `reset' gives the same reply and raises the
%% generation again, and changes nothing else.
second_application_test() ->
    Controller = self(),
    Values = [
        {lock, 0, a},
        {write, 1, a, logs(1), undefined},
        {elect, 0, Controller},
        {storage, node(), Controller},
        {coordinators, 0, [{c1, node()}]},
        {lock, 1, b},
        {write, 2, b, logs(2), 7}
    ],
    lists:foldl(
        fun(Value, State0) ->
            {State, Reply} = redwall_cstate:apply(?META, Value, State0),
            ?assertEqual({State, Reply}, redwall_cstate:apply(?META, Value, State), Value),
            State
        end,
        redwall_cstate:init([]),
        Values ++ [{forget_storage, node()}]
    ),
    {S, ok} = apply_all(Values),
    {S1 = #{generation := 1, current := undefined, old := []}, ok} = redwall_cstate:apply(?META, {reset, 2, b}, S),
    ?assertEqual({S1#{generation := 2}, ok}, redwall_cstate:apply(?META, {reset, 2, b}, S1)).

%% A write must carry its own epoch, and the end version of a previous epoch
%% if there is one.
bad_writes_test() ->
    {S1, _} = apply_all([{lock, 0, a}]),
    ?assertEqual({S1, {error, badarg}}, redwall_cstate:apply(?META, {write, 1, a, logs(2), undefined}, S1)),
    ?assertEqual({S1, {error, badarg}}, redwall_cstate:apply(?META, {write, 1, a, logs(1), 3}, S1)),
    {S2, _} = apply_all([{lock, 0, a}, {write, 1, a, logs(1), undefined}, {lock, 1, b}]),
    ?assertEqual({S2, {error, badarg}}, redwall_cstate:apply(?META, {write, 2, b, logs(2), undefined}, S2)),
    ?assertEqual({S2, {error, badarg}}, redwall_cstate:apply(?META, unknown, S2)).

%% The machine on a peace cluster of three servers on one node. Two
%% Sequencers recover at the same time, and one of them writes.
cluster_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(peace),
            Tag = erlang:unique_integer([positive]),
            [{list_to_atom(lists:concat([redwall_t, Tag, "_", N])), node()} || N <- [1, 2, 3]]
        end,
        fun(_Ids) -> ok = application:stop(peace) end,
        fun(Ids) ->
            {timeout, 30, fun() ->
                Opts = #{election_timeout_ms => 100, storage => {peace_storage_mem, #{}}},
                {ok, Ids, []} = peace:start_cluster(Ids, redwall_cstate:machine(), Opts),
                {ok, #{count := 0}} = await_read(Ids, 50),
                {ok, 1, _} = redwall_cstate:lock(Ids, 0, a),
                ok = redwall_cstate:write(Ids, 1, a, logs(1), undefined),
                %% Sequencers b and c both read the count 1.
                {ok, #{count := 1, current := Current}} = redwall_cstate:read(Ids),
                ?assertEqual(logs(1), Current),
                {ok, 2, _} = redwall_cstate:lock(Ids, 1, b),
                ?assertEqual({error, {count, 2}}, redwall_cstate:lock(Ids, 1, c)),
                %% Sequencer c reads again and locks. Sequencer b then
                %% cannot write.
                {ok, 3, _} = redwall_cstate:lock(Ids, 2, c),
                ?assertEqual({error, {count, 3}}, redwall_cstate:write(Ids, 2, b, logs(2), 7)),
                ok = redwall_cstate:write(Ids, 3, c, logs(3), 5),
                ?assertEqual(
                    {ok, #{count => 3, owner => c, current => logs(3), old => [(logs(1))#{end_version => 5}], controller => {0, undefined}, storages => #{}, generation => 0, coordinators => {0, []}}},
                    redwall_cstate:read(Ids)
                )
            end}
        end}.

%% Reads until the cluster has a leader.
await_read(_Ids, 0) ->
    {error, no_leader};
await_read(Ids, N) ->
    case redwall_cstate:read(Ids, 1000) of
        {ok, State} ->
            {ok, State};
        _ ->
            timer:sleep(100),
            await_read(Ids, N - 1)
    end.

%% Two candidates read the term 0. The second election fails. An election
%% does not change the recovery count.
elect_is_compare_and_set_test() ->
    A = self(),
    B = spawn(fun() -> ok end),
    S0 = redwall_cstate:init([]),
    {S1, {ok, 1}} = redwall_cstate:apply(?META, {elect, 0, A}, S0),
    ?assertMatch(#{controller := {1, A}, count := 0}, S1),
    ?assertEqual({S1, {error, {term, 1, A}}}, redwall_cstate:apply(?META, {elect, 0, B}, S1)),
    %% The same value, applied a second time.
    ?assertEqual({S1, {ok, 1}}, redwall_cstate:apply(?META, {elect, 0, A}, S1)),
    {S2, {ok, 2}} = redwall_cstate:apply(?META, {elect, 1, B}, S1),
    ?assertMatch(#{controller := {2, B}}, S2).

%% The value `coordinators' is a compare-and-set on the number of changes,
%% and does not change the recovery count.
coordinators_is_compare_and_set_test() ->
    Old = [{c1, n1}, {c2, n2}, {c3, n3}],
    New = [{c2, n2}, {c3, n3}, {c4, n4}],
    S0 = redwall_cstate:init([]),
    ?assertMatch(#{coordinators := {0, []}}, S0),
    {S1, {ok, 1}} = redwall_cstate:apply(?META, {coordinators, 0, Old}, S0),
    ?assertMatch(#{coordinators := {1, Old}, count := 0}, S1),
    %% A second proposal with the same number and another list.
    ?assertEqual({S1, {error, {change, 1, Old}}}, redwall_cstate:apply(?META, {coordinators, 0, New}, S1)),
    ?assertEqual({S1, {error, {change, 1, Old}}}, redwall_cstate:apply(?META, {coordinators, 2, New}, S1)),
    {S2, {ok, 2}} = redwall_cstate:apply(?META, {coordinators, 1, New}, S1),
    ?assertMatch(#{coordinators := {2, New}}, S2),
    %% An empty list is not a list of coordinators.
    ?assertEqual({S2, {error, badarg}}, redwall_cstate:apply(?META, {coordinators, 2, []}, S2)).

%% The functions of `redwall_cstate' with a backend
%% (`redwall_cstate_backend'): `{backend, Module, Arg}' calls `read/2' and
%% `propose/3' of `Module'. The test uses `redwall_cstate_test_backend',
%% which has no process, and `redwall_cstate_local'.
backend_test() ->
    Tab = redwall_cstate_test_backend:new(),
    Servers = {backend, redwall_cstate_test_backend, Tab},
    try
        ?assertEqual({ok, redwall_cstate:initial()}, redwall_cstate:read(Servers)),
        {ok, 1, _} = redwall_cstate:lock(Servers, 0, a),
        ok = redwall_cstate:write(Servers, 1, a, logs(1), undefined),
        ?assertEqual({error, {count, 1}}, redwall_cstate:lock(Servers, 0, b)),
        {ok, 1} = redwall_cstate:elect(Servers, 0, self()),
        ?assertEqual({error, {term, 1, self()}}, redwall_cstate:elect(Servers, 0, spawn(fun() -> ok end))),
        ok = redwall_cstate:storage(Servers, node(), self(), 1000),
        {ok, State} = redwall_cstate:read(Servers, 1000),
        ?assertMatch(#{count := 1, owner := a, current := #{epoch := 1}, controller := {1, _}}, State),
        ?assertEqual(#{node() => self()}, maps:get(storages, State)),
        ?assertEqual(4, redwall_cstate_test_backend:version(Tab)),
        %% A second application gives the same reply and does not write.
        ?assertMatch({ok, 1, _}, redwall_cstate:lock(Servers, 0, a)),
        ?assertEqual({ok, 1}, redwall_cstate:elect(Servers, 0, self())),
        ?assertEqual(4, redwall_cstate_test_backend:version(Tab)),
        %% The list of the coordinators is a list of servers of peace.
        ?assertEqual({error, {backend, redwall_cstate_test_backend}}, redwall_cstate:coordinators(Servers, 0, [{c1, n1}], 1000)),
        ?assertMatch({ok, #{coordinators := {0, []}}}, redwall_cstate:read(Servers)),
        ?assertEqual(Servers, redwall_cstate:server_list(Servers))
    after
        redwall_cstate_test_backend:delete(Tab)
    end,
    %% The backend returns an error after the loss of its table.
    ?assertEqual({error, noproc}, redwall_cstate:read(Servers)),
    ?assertEqual({error, noproc}, redwall_cstate:lock(Servers, 1, b)),
    %% `redwall_cstate_local' is a backend.
    {ok, Local} = redwall_cstate_local:start(#{}),
    try
        {ok, 1, _} = redwall_cstate:lock({backend, redwall_cstate_local, Local}, 0, a),
        ?assertMatch({ok, #{count := 1, owner := a}}, redwall_cstate:read({local, Local}))
    after
        redwall_cstate_local:stop(Local)
    end.

%% `transition/2' is `apply/3' without the metadata of peace.
transition_test() ->
    S0 = redwall_cstate:initial(),
    ?assertEqual(redwall_cstate:init([]), S0),
    ?assertEqual(redwall_cstate:apply(?META, {lock, 0, a}, S0), redwall_cstate:transition({lock, 0, a}, S0)),
    ?assertEqual({S0, {error, badarg}}, redwall_cstate:transition(unknown, S0)).

%% A read through a `persistent_term' writes a list of the coordinated state
%% with a higher number of changes to the term, and no other list.
learn_test() ->
    Key = {?MODULE, erlang:unique_integer()},
    Servers = {persistent_term, Key},
    Old = [{c1, n1}],
    New = [{c2, n2}],
    ok = redwall_cstate:put_servers(Key, Old),
    ?assertEqual(Old, redwall_cstate:server_list(Servers)),
    ok = redwall_cstate:learn(Servers, {0, New}),
    ?assertEqual({0, Old}, persistent_term:get(Key)),
    ok = redwall_cstate:learn(Servers, {2, New}),
    ?assertEqual({2, New}, persistent_term:get(Key)),
    ok = redwall_cstate:learn(Servers, {1, Old}),
    ?assertEqual({2, New}, persistent_term:get(Key)),
    %% The empty list of a coordinated state that has no list.
    ok = redwall_cstate:learn(Servers, {3, []}),
    ?assertEqual({2, New}, persistent_term:get(Key)),
    true = persistent_term:erase(Key).
