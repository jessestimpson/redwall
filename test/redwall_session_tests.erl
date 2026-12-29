-module(redwall_session_tests).

-include_lib("eunit/include/eunit.hrl").

%% The ETS table with the StorageServer of the test.
-define(STORAGE, redwall_session_tests_storage).
%% The registered name of the worker of the tests.
-define(WORKER, redwall_worker_session_test).
%% The tag of the events of the tests.
-define(TAG, session_test).
-define(SESSIONS, #{timeout_ms => 300, grace_ms => 600, cleanup_batch => 2}).

options_test() ->
    ?assertEqual(#{timeout_ms => 5000, grace_ms => 10000, cleanup_batch => 100}, redwall_session:options(#{})),
    ?assertEqual(
        #{timeout_ms => 10, grace_ms => 11, cleanup_batch => 1},
        redwall_session:options(#{timeout_ms => 10, grace_ms => 11, cleanup_batch => 1})
    ),
    ?assertError({badarg, {sessions, _}}, redwall_session:options(#{cleanup_batch => 0})),
    ?assertError({badarg, {sessions, _}}, redwall_session:options(#{timeout_ms => 10, grace_ms => 10})),
    ?assertError({badarg, {sessions, _}}, redwall_session:options(#{timeout_ms => 0})),
    ?assertError({badarg, {sessions, _}}, redwall_session:options(true)).

%% ---------------------------------------------------------------------------
%% The keys of an open session, a change of the ClusterController, and the stop
%% of a worker
%% ---------------------------------------------------------------------------

open_session_test_() ->
    {timeout, 60, fun open_session/0}.

open_session() ->
    with_cluster(fun(Coordinators, A, Db) ->
        Id = await_held(),
        ?assertEqual({1, 1}, Id),
        ?assertEqual({ok, {held, Id}}, redwall_worker:subscribe(?WORKER, self(), ?TAG)),
        ?assertMatch([{Id, _Node}], redwall_cluster_controller:sessions(A)),
        %% Two owned keys of the session, and one other key.
        ok = redwall:transactional(Db, fun(Tx) ->
            ok = redwall_session:set_owned(Tx, Id, [name, a], 1),
            ok = redwall_session:set_owned(Tx, Id, [pid, b], 2),
            redwall:set(Tx, [other], 3)
        end),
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
            ?assertEqual([{Id, 1}, {Id, 2}, 3], values(Db)),
            ?assertEqual([], events()),
            %% The worker stops. The leader ends the session after
            %% `grace_ms', and clears the owned keys of the session.
            exit(whereis(?WORKER), kill),
            ok = await(fun() -> redwall_cluster_controller:sessions(B) =:= [] end, 400),
            %% The cluster has no worker, so the test reads through the
            %% last Proxy.
            ok = await(fun() -> values(Db) =:= [not_found, not_found, 3] end, 400),
            ?assertError({session_ended, Id}, set(Db, Id)),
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
%% The end of a session by its worker
%% ---------------------------------------------------------------------------

close_test_() ->
    {timeout, 60, fun close/0}.

close() ->
    with_cluster(fun(_Coordinators, A, Db) ->
        Id = await_held(),
        {ok, {held, Id}} = redwall_worker:subscribe(?WORKER, self(), ?TAG),
        ok = set(Db, Id),
        %% The leader does not answer while its process is suspended. The
        %% lease has ended.
        ok = sys:suspend(A),
        ?assertEqual({error, timeout}, redwall_worker:close(?WORKER, 50)),
        ?assertEqual({lost, Id}, redwall_worker:session(?WORKER)),
        ?assertEqual({lost, Id}, next_event()),
        ok = sys:resume(A),
        Start = erlang:monotonic_time(millisecond),
        ?assertEqual(ok, redwall_worker:close(?WORKER, 5000)),
        %% The session has ended before `grace_ms', which is 600.
        ?assert(erlang:monotonic_time(millisecond) - Start < 500),
        ?assertEqual({ended, Id}, next_event()),
        ?assertEqual([], redwall_cluster_controller:sessions(A)),
        ?assertError({session_ended, Id}, set(Db, Id)),
        ok = await(fun() -> owner_and_value(Db) =:= not_found end, 400),
        %% The worker registers and receives no new session.
        timer:sleep(300),
        ?assertEqual(ok, redwall_worker:close(?WORKER, 1000)),
        ?assertEqual({lost, Id}, redwall_worker:session(?WORKER)),
        ?assertEqual([], redwall_cluster_controller:sessions(A)),
        ?assertEqual([], events())
    end).

%% ---------------------------------------------------------------------------
%% Owned keys
%% ---------------------------------------------------------------------------

owned_keys_test_() ->
    {timeout, 60, fun owned_keys/0}.

owned_keys() ->
    with_cluster(fun(_Coordinators, A, Db) ->
        Id = await_held(),
        Run = fun(Fun) -> redwall:transactional(Db, Fun) end,
        Get = fun(Key) -> Run(fun(Tx) -> redwall_session:get_owned(Tx, Key) end) end,
        Keys = [[name, N] || N <- lists:seq(1, 5)],
        ok = Run(fun(Tx) -> [ok = redwall_session:set_owned(Tx, Id, Key, {value, Key}) || Key <- Keys], ok end),
        ?assertEqual({Id, {value, [name, 1]}}, Get([name, 1])),
        ?assertEqual(Keys, Run(fun(Tx) -> redwall_session:owned(Tx, Id) end)),
        ?assertEqual({true, false}, Run(fun(Tx) -> {redwall_session:is_open(Tx, Id), redwall_session:is_open(Tx, {7, 7})} end)),
        %% A key that is absent, and a key that is not an owned key.
        ok = Run(fun(Tx) -> redwall:set(Tx, [plain], 1) end),
        ?assertEqual([not_found, not_found], [Get([absent]), Get([plain])]),
        %% A session that is not open sets no key, and a session clears no
        %% key of another session.
        ?assertError({session_ended, {7, 7}}, Run(fun(Tx) -> redwall_session:set_owned(Tx, {7, 7}, [name, 1], x) end)),
        ok = Run(fun(Tx) -> redwall_session:clear_owned(Tx, {7, 7}, [name, 1]) end),
        ?assertEqual({Id, {value, [name, 1]}}, Get([name, 1])),
        ok = Run(fun(Tx) -> redwall_session:clear_owned(Tx, Id, [name, 1]) end),
        ?assertEqual(not_found, Get([name, 1])),
        ?assertEqual(tl(Keys), Run(fun(Tx) -> redwall_session:owned(Tx, Id) end)),
        %% A write without the functions of the module replaces an owned
        %% key. The cleanup leaves the key in place.
        ok = Run(fun(Tx) -> redwall:set(Tx, [name, 2], other) end),
        %% The worker stops. The leader ends the session, and clears the 4
        %% ownership rows with 3 transactions and the end record.
        exit(whereis(?WORKER), kill),
        ok = await(fun() -> redwall_cluster_controller:sessions(A) =:= [] end, 400),
        ok = await(fun() -> Run(fun(Tx) -> {redwall_session:owned(Tx, Id), redwall_session:ended(Tx)} end) =:= {[], []} end, 400),
        {Begin, End} = redwall_key:range([name]),
        ?assertEqual([{[name, 2], other}], Run(fun(Tx) -> redwall:get_range(Tx, Begin, End) end)),
        %% The transactions of a ClusterController of the term 9. The
        %% leader of the term 1 then manages no session.
        Old = {9, 1},
        New = {9, 2},
        {ok, #{ended := []}} = redwall_session:manage(Db, 9, #{ends => [], creates => [{Old, n}, {New, n}]}),
        ok = Run(fun(Tx) -> [ok = redwall_session:set_owned(Tx, Old, Key, old) || Key <- Keys], ok end),
        {ok, #{ended := [Old]}} = redwall_session:manage(Db, 9, #{ends => [Old], creates => []}),
        {ok, #{ended := [Old]}} = redwall_session:manage(Db, 9, #{ends => [], creates => []}),
        %% Before the cleanup, a reader has the value of the ended session,
        %% and another session can take the key.
        ?assertEqual({Old, old}, Get([name, 1])),
        ?assertNot(Run(fun(Tx) -> redwall_session:is_open(Tx, Old) end)),
        ok = Run(fun(Tx) -> redwall_session:set_owned(Tx, New, [name, 1], new) end),
        ?assertEqual({ok, #{rows => 2, complete => false}}, redwall_session:clean(Db, Old, #{batch => 2})),
        ?assertEqual([{New, new}, not_found, not_found, {Old, old}, {Old, old}], [Get(Key) || Key <- Keys]),
        ?assertEqual({ok, #{rows => 2, complete => false}}, redwall_session:clean(Db, Old, #{batch => 2})),
        ?assertEqual([Old], Run(fun redwall_session:ended/1)),
        ?assertEqual({ok, #{rows => 0, complete => true}}, redwall_session:clean(Db, Old, #{batch => 2})),
        ?assertEqual([], Run(fun redwall_session:ended/1)),
        ?assertEqual([{New, new}, not_found, not_found, not_found, not_found], [Get(Key) || Key <- Keys]),
        ?assertEqual([[name, 1]], Run(fun(Tx) -> redwall_session:owned(Tx, New) end))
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
            ?assertEqual({Id1, 1}, owner_and_value(Db)),
            %% The worker does not run for longer than `grace_ms'. The
            %% leader ends the session. The worker then reports the end
            %% of the lease, the end of the session, and a new session.
            Worker = whereis(?WORKER),
            ok = sys:suspend(Worker),
            ok = await(fun() -> redwall_cluster_controller:sessions(B) =:= [] end, 400),
            ok = await(fun() -> owner_and_value(Db) =:= not_found end, 400),
            ?assertEqual({lost, Id1}, redwall_worker:session(?WORKER)),
            ok = sys:resume(Worker),
            ?assertEqual({lost, Id1}, next_event()),
            ?assertEqual({ended, Id1}, next_event()),
            {held, Id2} = next_event(),
            ?assertNotEqual(Id1, Id2),
            %% Every member stops, and the recovery resets the
            %% database. The session is not in the database, and the
            %% worker receives a new one.
            ok = set(Db, Id2),
            {ok, #{current := #{members := Members}}} = redwall_cstate:read(Coordinators),
            [exit(Pid, kill) || Pid <- Members],
            _ = start_storage(Coordinators),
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
        %% The rows of a session are keys of a database of every kind.
        ok = redwall:transactional(Db, fun(Tx) -> redwall_session:set_owned(Tx, Id, <<"a">>, 1) end),
        ?assertEqual([<<"a">>], redwall:transactional(Db, fun(Tx) -> redwall_session:owned(Tx, Id) end)),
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
    ?STORAGE = ets:new(?STORAGE, [public, named_table]),
    %% The StorageServer registers with the worker, so that the
    %% ClusterController reads the sessions from it.
    _ = start_storage(Coordinators),
    Table = ets:new(last_proxy, [public]),
    Db = redwall:open(#{proxy => fun() -> proxy(Table) end, storage => fun() -> ets:lookup_element(?STORAGE, storage, 2) end, keys => list}),
    try
        Fun(Coordinators, A, Db)
    after
        exit(A, kill),
        catch redwall_storage:stop(ets:lookup_element(?STORAGE, storage, 2)),
        true = ets:delete(?STORAGE),
        catch exit(whereis(?WORKER), kill),
        ok = application:stop(redwall),
        exit(CState, kill),
        _ = events()
    end.

%% Starts the StorageServer of the node, which the database then uses.
start_storage(Coordinators) ->
    {ok, Storage} = redwall_storage:start(#{coordinators => Coordinators, poll_ms => 5, worker => ?WORKER}),
    true = ets:insert(?STORAGE, {storage, Storage}).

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

%% Sets the owned key `[name, a]' to 1 for the session `Id'.
set(Db, Id) ->
    redwall:transactional(Db, fun(Tx) -> redwall_session:set_owned(Tx, Id, [name, a], 1) end).

owner_and_value(Db) ->
    redwall:transactional(Db, fun(Tx) -> redwall_session:get_owned(Tx, [name, a]) end).

%% The two owned keys with their owners, and the value of the other key.
values(Db) ->
    redwall:transactional(Db, fun(Tx) ->
        [redwall_session:get_owned(Tx, [name, a]), redwall_session:get_owned(Tx, [pid, b]), redwall:wait(redwall:get(Tx, [other]))]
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
