-module(redwall_session_tests).

-include_lib("eunit/include/eunit.hrl").

%% The registered name of the worker of the tests.
-define(WORKER, redwall_worker_session_test).
%% The tag of the events of the tests.
-define(TAG, session_test).
-define(SESSIONS, #{timeout_ms => 300, grace_ms => 600}).

options_test() ->
    ?assertEqual(#{timeout_ms => 5000, grace_ms => 10000}, redwall_session:options(#{})),
    ?assertEqual(#{timeout_ms => 10, grace_ms => 11}, redwall_session:options(#{timeout_ms => 10, grace_ms => 11})),
    ?assertError({badarg, {sessions, _}}, redwall_session:options(#{timeout_ms => 10, grace_ms => 10})),
    ?assertError({badarg, {sessions, _}}, redwall_session:options(#{timeout_ms => 0})),
    ?assertError({badarg, {sessions, _}}, redwall_session:options(true)).

%% ---------------------------------------------------------------------------
%% The keys of a session, a change of the ClusterController, and the stop
%% of a worker
%% ---------------------------------------------------------------------------

session_keys_test_() ->
    {timeout, 60, fun bound_keys/0}.

bound_keys() ->
    with_cluster(fun(Coordinators, A, Db) ->
        Id = await_held(),
        ?assertEqual({1, 1}, Id),
        ?assertEqual({ok, {held, Id}}, redwall_worker:subscribe(?WORKER, self(), ?TAG)),
        ?assertMatch([{Id, _Node}], redwall_cluster_controller:sessions(A)),
        %% Two keys of the session, one of them with `check/2' and
        %% `redwall:set/3', and one key outside the key range of the
        %% session.
        ok = redwall:transactional(Db, fun(Tx) ->
            ok = redwall_session:set(Tx, Id, [name, a], 1),
            ok = redwall_session:check(Tx, Id),
            ok = redwall:set(Tx, redwall_session:key(Id, [pid, b]), 2),
            redwall:set(Tx, [other], 3)
        end),
        ?assertEqual([{[name, a], 1}, {[pid, b], 2}], session_rows(Db, Id, [])),
        ?assertEqual([{[name, a], 1}], session_rows(Db, Id, [name])),
        ?assertEqual([], session_rows(Db, {7, 7}, [])),
        %% A session that is not open takes no key.
        ?assertError(
            {session_ended, {7, 7}},
            redwall:transactional(Db, fun(Tx) -> redwall_session:set(Tx, {7, 7}, [name, c], 1) end)
        ),
        %% The worker registers, so the session stays open for longer
        %% than `grace_ms'.
        timer:sleep(800),
        ?assertEqual({held, Id}, redwall_worker:session(?WORKER)),
        %% The leader stops. The next leader reads the session from the
        %% database, and the session stays open.
        {ok, B} = redwall_cluster_controller:start(controller_options(Coordinators)),
        ok = await(fun() -> maps:get(term, redwall_cluster_controller:info(B)) =:= 1 end, 100),
        exit(A, kill),
        try
            ok = await(fun() -> redwall_cluster_controller:sessions(B) =/= undefined end, 400),
            ?assertMatch(#{role := leader, term := 2}, redwall_cluster_controller:info(B)),
            ?assertMatch([{Id, _}], redwall_cluster_controller:sessions(B)),
            timer:sleep(800),
            ?assertEqual({held, Id}, redwall_worker:session(?WORKER)),
            ?assertEqual([1, 2, 3], values(Db, Id)),
            ?assertEqual([], events()),
            %% The worker stops. The leader ends the session after
            %% `grace_ms', and clears the key range of the session.
            exit(whereis(?WORKER), kill),
            ok = await(fun() -> redwall_cluster_controller:sessions(B) =:= [] end, 400),
            %% The cluster has no worker, so the test reads through the
            %% last Proxy.
            ?assertEqual([not_found, not_found, 3], values(Db, Id)),
            ?assertEqual([], session_rows(Db, Id, [])),
            ?assertError(
                {session_ended, Id},
                redwall:transactional(Db, fun(Tx) -> redwall_session:set(Tx, Id, [name, c], 1) end)
            ),
            %% A new worker receives a new session.
            {ok, _} = redwall_worker:start(worker_options(Coordinators)),
            ?assertEqual({2, 1}, await_held()),
            %% A ClusterController of a lower term changes nothing after
            %% a transaction of a higher term.
            ?assertMatch(
                {ok, #{before := [{{2, 1}, _}], open := [{{2, 1}, _}, {{9, 1}, n}]}},
                redwall_session:manage(Db, 9, #{ends => [], creates => [{{9, 1}, n}]})
            ),
            ?assertEqual(superseded, redwall_session:manage(Db, 2, #{ends => [{9, 1}], creates => []})),
            ?assertEqual([{{2, 1}, node()}, {{9, 1}, n}], redwall:transactional(Db, fun redwall_session:sessions/1)),
            ?assertMatch(
                {ok, #{open := [{{2, 1}, _}]}},
                redwall_session:manage(Db, 9, #{ends => [{9, 1}], creates => []})
            )
        after
            exit(B, kill)
        end
    end).

%% ---------------------------------------------------------------------------
%% The events of a session
%% ---------------------------------------------------------------------------

events_test_() ->
    {timeout, 60, fun session_events/0}.

session_events() ->
    with_cluster(fun(Coordinators, A, Db) ->
        Id1 = await_held(),
        {ok, {held, Id1}} = redwall_worker:subscribe(?WORKER, self(), ?TAG),
        ok = set(Db, Id1),
        %% The cluster has no ClusterController. The lease ends, and the
        %% session stays open.
        exit(A, kill),
        ?assertEqual({lost, Id1}, next_event()),
        ?assertEqual({lost, Id1}, redwall_worker:session(?WORKER)),
        %% A new ClusterController answers the registration of the
        %% session, and the lease lasts again.
        {ok, B} = redwall_cluster_controller:start(controller_options(Coordinators)),
        try
            ?assertEqual({held, Id1}, next_event()),
            ?assertEqual(1, get(Db, Id1)),
            %% The worker does not run for longer than `grace_ms'. The
            %% leader ends the session. The worker then reports the end
            %% of the lease, the end of the session, and a new session.
            Worker = whereis(?WORKER),
            ok = sys:suspend(Worker),
            ok = await(fun() -> redwall_cluster_controller:sessions(B) =:= [] end, 400),
            ?assertEqual(not_found, get(Db, Id1)),
            ?assertEqual({lost, Id1}, redwall_worker:session(?WORKER)),
            ok = sys:resume(Worker),
            ?assertEqual({lost, Id1}, next_event()),
            ?assertEqual({ended, Id1}, next_event()),
            {held, Id2} = next_event(),
            ?assertNotEqual(Id1, Id2),
            %% Every LogServer stops, and the recovery resets the
            %% database. The session is not in the database, and the
            %% worker receives a new one.
            ok = set(Db, Id2),
            {ok, #{current := #{logs := Logs}}} = redwall_cstate:read(Coordinators),
            [exit(Pid, kill) || {_LogId, Pid} <- Logs],
            ?assertEqual({ended, Id2}, next_event()),
            {held, Id3} = next_event(),
            %% A read shortly after a reset can use a StorageServer that
            %% has not applied the reset, so the test tries the write
            %% until the read returns the session.
            ok = await(
                fun() ->
                    try
                        ok =:= set(Db, Id3)
                    catch
                        error:{session_ended, Id3} -> false
                    end
                end,
                400
            ),
            %% A process without a subscription receives no event.
            ok = redwall_worker:unsubscribe(?WORKER, self()),
            ok = sys:suspend(Worker),
            ok = await(fun() -> redwall_cluster_controller:sessions(B) =:= [] end, 400),
            ok = sys:resume(Worker),
            ok = await(fun() -> not lists:member(redwall_worker:session(?WORKER), [{held, Id3}, {lost, Id3}]) end, 400),
            ?assertEqual([], events())
        after
            exit(B, kill)
        end
    end).

%% ---------------------------------------------------------------------------
%% The key `sessions' of the configuration of a cluster
%% ---------------------------------------------------------------------------

configuration_test_() ->
    {timeout, 60, fun configuration/0}.

configuration() ->
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Candidate = maps:remove(coordinators, controller_options({local, CState})),
    Config = #{
        coordinators => {local, CState},
        worker => #{poll_ms => 20, candidate => maps:remove(sessions, Candidate)},
        storage => #{poll_ms => 5},
        sessions => ?SESSIONS
    },
    try
        ?assertMatch({error, _}, redwall:start_cluster(session_cluster, Config#{sessions => #{grace_ms => 1}})),
        {ok, _} = redwall:start_cluster(session_cluster, Config),
        ?assertEqual(none, redwall_session:state(no_cluster)),
        ok = await(fun() -> redwall_session:state(session_cluster) =/= none end, 400),
        {ok, {held, Id}} = redwall_session:subscribe(session_cluster),
        Db = redwall:open(#{cluster => session_cluster, keys => binary}),
        %% A key of a session is a key of a database of every kind.
        ok = set(Db, Id),
        ?assertEqual([{[name, a], 1}], session_rows(Db, Id, [])),
        ok = redwall_session:unsubscribe(session_cluster)
    after
        ok = application:stop(redwall),
        exit(CState, kill)
    end.

%% ---------------------------------------------------------------------------
%% Helpers
%% ---------------------------------------------------------------------------

%% Runs `Fun' with a worker with a session, one ClusterController, a
%% StorageServer and a database with list keys. The coordinated state is a
%% `redwall_cstate_local' process.
with_cluster(Fun) ->
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    Coordinators = {local, CState},
    {ok, _} = redwall_worker:start(worker_options(Coordinators)),
    {ok, A} = redwall_cluster_controller:start(controller_options(Coordinators)),
    %% The StorageServer registers with the worker, so that the
    %% ClusterController reads the sessions from it.
    {ok, Storage} = redwall_storage:start(#{coordinators => Coordinators, poll_ms => 5, worker => ?WORKER}),
    Table = ets:new(last_proxy, [public]),
    Db = redwall:open(#{proxy => fun() -> proxy(Table) end, storage => Storage, keys => list}),
    try
        Fun(Coordinators, A, Db)
    after
        exit(A, kill),
        catch redwall_storage:stop(Storage),
        catch exit(whereis(?WORKER), kill),
        ok = application:stop(redwall),
        exit(CState, kill),
        _ = events()
    end.

worker_options(Coordinators) ->
    #{name => ?WORKER, coordinators => Coordinators, poll_ms => 20, session => ?SESSIONS}.

controller_options(Coordinators) ->
    #{
        coordinators => Coordinators,
        poll_ms => 20,
        retry_ms => 10,
        proxy => #{lock_timeout_ms => 100, versions_per_second => 0},
        sessions => ?SESSIONS
    }.

%% The Proxy of the epoch, from the worker. While the node has no worker,
%% the function returns the Proxy that it returned last.
proxy(Table) ->
    case redwall_worker:db_info(?WORKER) of
        #{proxies := [Proxy | _]} ->
            true = ets:insert(Table, {proxy, Proxy}),
            Proxy;
        _ ->
            case ets:lookup(Table, proxy) of
                [{proxy, Proxy}] -> Proxy;
                [] -> undefined
            end
    end.

%% Sets the key of the session `Id' with the suffix `[name, a]' to 1.
set(Db, Id) ->
    redwall:transactional(Db, fun(Tx) -> redwall_session:set(Tx, Id, [name, a], 1) end).

get(Db, Id) ->
    redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, redwall_session:key(Id, [name, a]))) end).

%% The values of the two keys of the session `Id' and of the key outside
%% its key range.
values(Db, Id) ->
    redwall:transactional(Db, fun(Tx) ->
        [redwall:wait(redwall:get(Tx, Key)) || Key <- [redwall_session:key(Id, [name, a]), redwall_session:key(Id, [pid, b]), [other]]]
    end).

%% The rows of the session `Id' whose suffix starts with `Prefix', each
%% with its suffix.
session_rows(Db, Id, Prefix) ->
    {Begin, End} = redwall_session:range(Id, Prefix),
    redwall:transactional(Db, fun(Tx) ->
        [{Suffix, Value} || {{'$redwall', session_key, [_Id | Suffix]}, Value} <- redwall:get_range(Tx, Begin, End)]
    end).

%% Waits until the lease of the worker lasts, and returns the session.
await_held() ->
    ok = await(
        fun() ->
            case redwall_worker:session(?WORKER) of
                {held, _Id} -> true;
                _ -> false
            end
        end,
        400
    ),
    {held, Id} = redwall_worker:session(?WORKER),
    Id.

next_event() ->
    receive
        {redwall_session, ?TAG, Event} -> Event
    after 5000 -> error(no_event)
    end.

%% The events in the mailbox of the test.
events() ->
    receive
        {redwall_session, _Tag, Event} -> [Event | events()]
    after 0 -> []
    end.

await(_Fun, 0) ->
    error(timeout);
await(Fun, Tries) ->
    case Fun() of
        true ->
            ok;
        false ->
            timer:sleep(10),
            await(Fun, Tries - 1)
    end.
