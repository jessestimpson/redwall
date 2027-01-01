-module(redwall_cstate_tests).

-include_lib("eunit/include/eunit.hrl").

log_system(Epoch) ->
    #{epoch => Epoch, members => [{member, Epoch, N} || N <- [1, 2, 3]]}.

apply_all(Values) ->
    lists:foldl(
        fun(Value, {State, _Reply}) -> redwall_cstate:transition(Value, State) end,
        {redwall_cstate:initial(), undefined},
        Values
    ).

%% The first Sequencer locks the empty coordinated state and writes the log
%% system of epoch 1.
first_epoch_test() ->
    S0 = redwall_cstate:initial(),
    ?assertEqual(#{count => 0, owner => undefined, current => undefined, old => [], controller => {0, undefined}, storages => #{}, generation => 0, version_limit => 0, reset_version => 0, coordinators => {0, []}}, S0),
    {S1, {ok, 1, S1}} = redwall_cstate:transition({lock, 0, a}, S0),
    {S2, ok} = redwall_cstate:transition({write, 1, a, log_system(1), undefined, 0}, S1),
    ?assertEqual(#{count => 1, owner => a, current => log_system(1), old => [], controller => {0, undefined}, storages => #{}, generation => 0, version_limit => 0, reset_version => 0, coordinators => {0, []}}, S2).

%% A recovery ends the previous epoch at the Recovery Version.
recovery_test() ->
    {S, ok} = apply_all([
        {lock, 0, a},
        {write, 1, a, log_system(1), undefined, 0},
        {lock, 1, b},
        {write, 2, b, log_system(2), 7, 0}
    ]),
    ?assertEqual(
        #{count => 2, owner => b, current => log_system(2), old => [(log_system(1))#{end_version => 7}], controller => {0, undefined}, storages => #{}, generation => 0, version_limit => 0, reset_version => 0, coordinators => {0, []}},
        S
    ).

%% Two Sequencers read the count 1. The second lock fails.
lock_is_compare_and_set_test() ->
    {S, {ok, 2, _}} = apply_all([{lock, 0, a}, {write, 1, a, log_system(1), undefined, 0}, {lock, 1, b}]),
    ?assertEqual({S, {error, {count, 2}}}, redwall_cstate:transition({lock, 1, c}, S)).

%% Sequencer b locks. Sequencer c locks after it. The write of b fails, and
%% the write of c succeeds. This is the race of the config `RecoveryNoCas'.
write_is_compare_and_set_test() ->
    {S, {ok, 3, _}} = apply_all([
        {lock, 0, a},
        {write, 1, a, log_system(1), undefined, 0},
        {lock, 1, b},
        {lock, 2, c}
    ]),
    ?assertEqual({S, {error, {count, 3}}}, redwall_cstate:transition({write, 2, b, log_system(2), 7, 0}, S)),
    {S1, ok} = redwall_cstate:transition({write, 3, c, log_system(3), 5, 0}, S),
    ?assertEqual([(log_system(1))#{end_version => 5}], maps:get(old, S1)),
    ?assertEqual(log_system(3), maps:get(current, S1)).

%% A Sequencer cannot write an epoch that another Sequencer owns.
write_needs_the_owner_test() ->
    {S, {ok, 2, _}} = apply_all([{lock, 0, a}, {write, 1, a, log_system(1), undefined, 0}, {lock, 1, b}]),
    ?assertEqual({S, {error, {count, 2}}}, redwall_cstate:transition({write, 2, x, log_system(2), 7, 0}, S)).

%% A value that is proposed again after a timeout is applied twice. The
%% second application gives the same reply and does not change the state.
values_are_idempotent_test() ->
    {S1, R1 = {ok, 1, _}} = apply_all([{lock, 0, a}]),
    ?assertEqual({S1, R1}, redwall_cstate:transition({lock, 0, a}, S1)),
    {S2, ok} = apply_all([{lock, 0, a}, {write, 1, a, log_system(1), undefined, 0}, {lock, 1, b}, {write, 2, b, log_system(2), 7, 0}]),
    ?assertEqual({S2, ok}, redwall_cstate:transition({write, 2, b, log_system(2), 7, 0}, S2)).

%% The second application of every value, in a state with a log system, a
%% ClusterController, a StorageServer and a list of the coordinators. The
%% values `lock', `write', `elect', `storage', `forget_storage',
%% `coordinators', `version_limit' and `reset' give the same reply and do not
%% change the state.
second_application_test() ->
    Controller = self(),
    Values = [
        {lock, 0, a},
        {write, 1, a, log_system(1), undefined, 0},
        {elect, 0, Controller},
        {storage, node(), Controller},
        {coordinators, 0, [{c1, node()}]},
        {lock, 1, b},
        {write, 2, b, log_system(2), 7, 50},
        {version_limit, 2, 90}
    ],
    lists:foldl(
        fun(Value, State0) ->
            {State, Reply} = redwall_cstate:transition(Value, State0),
            ?assertEqual({State, Reply}, redwall_cstate:transition(Value, State), Value),
            State
        end,
        redwall_cstate:initial(),
        Values ++ [{forget_storage, node()}]
    ),
    {S, ok} = apply_all(Values),
    {S1 = #{generation := 1, current := undefined, old := [], reset_version := 90}, Reply = {ok, 1, 90}} =
        redwall_cstate:transition({reset, 2, b}, S),
    ?assertEqual({S1, Reply}, redwall_cstate:transition({reset, 2, b}, S1)).

%% The version limit does not fall. Only the process of the current epoch raises
%% it, and not after a reset.
version_limit_test() ->
    Limit = fun(#{version_limit := L, reset_version := R}) -> {L, R} end,
    {S1, ok} = apply_all([{lock, 0, a}, {write, 1, a, log_system(1), undefined, 100}]),
    ?assertEqual({100, 0}, Limit(S1)),
    {S2, ok} = redwall_cstate:transition({version_limit, 1, 200}, S1),
    ?assertEqual({S2, ok}, redwall_cstate:transition({version_limit, 1, 150}, S2)),
    ?assertEqual({S2, {error, {epoch, 1}}}, redwall_cstate:transition({version_limit, 2, 300}, S2)),
    {S3, {ok, 2, _}} = redwall_cstate:transition({lock, 1, b}, S2),
    %% A write that the coordinated state refuses does not raise the limit.
    ?assertEqual({S3, {error, badarg}}, redwall_cstate:transition({write, 2, b, log_system(3), 7, 300}, S3)),
    {S4, {ok, 1, 200}} = redwall_cstate:transition({reset, 2, b}, S3),
    ?assertEqual({200, 200}, Limit(S4)),
    ?assertEqual({S4, {error, {epoch, undefined}}}, redwall_cstate:transition({version_limit, 1, 300}, S4)),
    {S5, ok} = redwall_cstate:transition({write, 2, b, log_system(2), undefined, 400}, S4),
    ?assertEqual({400, 200}, Limit(S5)).

%% A write must carry its own epoch, and the end version of a previous epoch
%% if there is one.
bad_writes_test() ->
    {S1, _} = apply_all([{lock, 0, a}]),
    ?assertEqual({S1, {error, badarg}}, redwall_cstate:transition({write, 1, a, log_system(2), undefined, 0}, S1)),
    ?assertEqual({S1, {error, badarg}}, redwall_cstate:transition({write, 1, a, log_system(1), 3, 0}, S1)),
    {S2, _} = apply_all([{lock, 0, a}, {write, 1, a, log_system(1), undefined, 0}, {lock, 1, b}]),
    ?assertEqual({S2, {error, badarg}}, redwall_cstate:transition({write, 2, b, log_system(2), undefined, 0}, S2)),
    ?assertEqual({S2, {error, badarg}}, redwall_cstate:transition(unknown, S2)).

%% Two candidates read the term 0. The second election fails. An election
%% does not change the recovery count.
elect_is_compare_and_set_test() ->
    A = self(),
    B = spawn(fun() -> ok end),
    S0 = redwall_cstate:initial(),
    {S1, {ok, 1}} = redwall_cstate:transition({elect, 0, A}, S0),
    ?assertMatch(#{controller := {1, A}, count := 0}, S1),
    ?assertEqual({S1, {error, {term, 1, A}}}, redwall_cstate:transition({elect, 0, B}, S1)),
    %% The same value, applied a second time.
    ?assertEqual({S1, {ok, 1}}, redwall_cstate:transition({elect, 0, A}, S1)),
    {S2, {ok, 2}} = redwall_cstate:transition({elect, 1, B}, S1),
    ?assertMatch(#{controller := {2, B}}, S2).

%% The value `coordinators' is a compare-and-set on the number of changes,
%% and does not change the recovery count.
coordinators_is_compare_and_set_test() ->
    Old = [{c1, n1}, {c2, n2}, {c3, n3}],
    New = [{c2, n2}, {c3, n3}, {c4, n4}],
    S0 = redwall_cstate:initial(),
    ?assertMatch(#{coordinators := {0, []}}, S0),
    {S1, {ok, 1}} = redwall_cstate:transition({coordinators, 0, Old}, S0),
    ?assertMatch(#{coordinators := {1, Old}, count := 0}, S1),
    %% A second proposal with the same number and another list.
    ?assertEqual({S1, {error, {change, 1, Old}}}, redwall_cstate:transition({coordinators, 0, New}, S1)),
    ?assertEqual({S1, {error, {change, 1, Old}}}, redwall_cstate:transition({coordinators, 2, New}, S1)),
    {S2, {ok, 2}} = redwall_cstate:transition({coordinators, 1, New}, S1),
    ?assertMatch(#{coordinators := {2, New}}, S2),
    %% An empty list is not a list of coordinators.
    ?assertEqual({S2, {error, badarg}}, redwall_cstate:transition({coordinators, 2, []}, S2)).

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
        ok = redwall_cstate:write(Servers, 1, a, log_system(1), undefined),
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
        %% The backend does not have the callback `coordinator_list/1'.
        ?assertEqual([], redwall_cstate:coordinator_list(Servers)),
        ?assertMatch({ok, #{coordinators := {0, []}}}, redwall_cstate:read(Servers))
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
