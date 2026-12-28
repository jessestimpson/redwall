-module(redwall_version_batcher_tests).

-include_lib("eunit/include/eunit.hrl").

%% The test process is the Proxy in most tests of this module. It receives
%% the requests of the batcher, and answers them when the test needs an
%% answer.

%% Random schedules of transactions, commits and answers. The Proxy gives
%% the lowest read version that the rule of a read version permits: the
%% highest version that was acknowledged when the request arrived. The test
%% checks that each transaction gets one answer, that the answer is at or
%% above the highest version acknowledged before the transaction asked, and
%% that at most `depth' requests are in progress.
random_test() ->
    lists:foreach(
        fun(Seed) ->
            Rand = rand:seed_s(exsss, {Seed, 1, 1}),
            Depth = 1 + Seed rem 4,
            {ok, Batcher} = redwall_version_batcher:start(#{depth => Depth}),
            Asked = steps(60, Batcher, Rand, #{seed => Seed, depth => Depth, version => 0, asked => [], requests => []}),
            ?assert(Asked > 0, {seed, Seed}),
            ok = gen_server:stop(Batcher)
        end,
        lists:seq(1, 200)
    ).

steps(0, Batcher, _Rand, State) ->
    finish(Batcher, State, 0);
steps(N, Batcher, Rand0, State = #{version := Version, asked := Asked, requests := Requests}) ->
    {Roll, Rand1} = rand:uniform_s(10, Rand0),
    {R, Rand} = rand:uniform_s(3, Rand1),
    Next =
        if
            Roll =< 5 ->
                New = [{ask(Batcher), Version} || _ <- lists:seq(1, R)],
                State#{asked := New ++ Asked};
            Roll =< 7 ->
                State#{version := Version + R};
            Requests =:= [] ->
                State;
            true ->
                {From, Answer} = Request = lists:nth(1 + R rem length(Requests), Requests),
                gen_server:reply(From, {ok, Answer}),
                State#{requests := lists:delete(Request, Requests)}
        end,
    steps(N - 1, Batcher, Rand, collect(Batcher, Next)).

%% Answers every request until every transaction has its answer.
finish(_Batcher, #{asked := [], requests := []}, Rounds) ->
    Rounds + 1;
finish(Batcher, State = #{seed := Seed, requests := Requests}, Rounds) ->
    ?assert(Rounds < 1000, {seed, Seed}),
    [gen_server:reply(From, {ok, Answer}) || {From, Answer} <- Requests],
    finish(Batcher, collect(Batcher, State#{requests := []}), Rounds + 1).

%% Waits until the batcher has processed every message, then receives its
%% requests and its answers.
collect(Batcher, State = #{seed := Seed, depth := Depth, version := Version, asked := Asked, requests := Requests}) ->
    ok = settle(Batcher),
    Arrived = [{From, Version} || From <- requests()],
    All = Requests ++ Arrived,
    ?assert(length(All) =< Depth, {seed, Seed, All}),
    Waiting = lists:filter(
        fun({Id, Floor}) ->
            case gen_server:wait_response(Id, 0) of
                timeout ->
                    true;
                {reply, {ok, ReadVersion}} ->
                    ?assert(ReadVersion >= Floor, {seed, Seed, ReadVersion, Floor}),
                    false
            end
        end,
        Asked
    ),
    %% A transaction waits only while a request is in progress.
    ?assert(Waiting =:= [] orelse All =/= [], {seed, Seed}),
    State#{asked := Waiting, requests := All}.

%% The batcher sends itself the message `flush' while it processes a
%% request, so the second call returns after `flush'.
settle(Batcher) ->
    #{} = redwall_version_batcher:info(Batcher),
    #{} = redwall_version_batcher:info(Batcher),
    ok.

requests() ->
    receive
        {'$gen_call', From, read_version} -> [From | requests()]
    after 0 -> []
    end.

ask(Batcher) ->
    redwall_version_batcher:request(Batcher, self()).

answer(Id) ->
    gen_server:receive_response(Id, 5000).

%% The transactions that wait while `depth' requests are in progress share
%% the next request.
share_test() ->
    {ok, Batcher} = redwall_version_batcher:start(#{depth => 1}),
    First = ask(Batcher),
    ok = settle(Batcher),
    [From1] = requests(),
    Others = [ask(Batcher) || _ <- lists:seq(1, 10)],
    ok = settle(Batcher),
    ?assertEqual([], requests()),
    gen_server:reply(From1, {ok, 1}),
    ?assertEqual({reply, {ok, 1}}, answer(First)),
    ok = settle(Batcher),
    [From2] = requests(),
    gen_server:reply(From2, {ok, 2}),
    ?assertEqual(lists:duplicate(10, {reply, {ok, 2}}), [answer(Id) || Id <- Others]),
    ?assertEqual(#{requests => 2, read_versions => 11}, redwall_version_batcher:info(Batcher)),
    ok = gen_server:stop(Batcher).

%% An error of the Proxy goes to every transaction of the request.
error_test() ->
    {ok, Batcher} = redwall_version_batcher:start(#{}),
    Id = ask(Batcher),
    ok = settle(Batcher),
    [From] = requests(),
    gen_server:reply(From, {error, stopped}),
    ?assertEqual({reply, {error, stopped}}, answer(Id)),
    ok = gen_server:stop(Batcher).

%% When a Proxy stops, its transactions get an error, and the transactions of
%% another Proxy do not.
proxy_down_test() ->
    {ok, Batcher} = redwall_version_batcher:start(#{depth => 1}),
    Ended = spawn(fun() -> receive stop -> ok end end),
    Sent = redwall_version_batcher:request(Batcher, Ended),
    ok = settle(Batcher),
    Queued = redwall_version_batcher:request(Batcher, Ended),
    Other = ask(Batcher),
    ok = settle(Batcher),
    Ended ! stop,
    ?assertMatch({reply, {error, _}}, answer(Sent)),
    ?assertMatch({reply, {error, _}}, answer(Queued)),
    [From] = requests(),
    gen_server:reply(From, {ok, 7}),
    ?assertEqual({reply, {ok, 7}}, answer(Other)),
    %% The process keeps nothing about a Proxy without a transaction.
    State = sys:get_state(Batcher),
    ?assert(lists:member(#{}, tuple_to_list(State))),
    ok = gen_server:stop(Batcher).

%% Without a batcher, the request goes to the Proxy. A process cannot send
%% a request to itself, so this test has another process as the Proxy.
not_running_test() ->
    Proxy = spawn(fun() -> proxy(3) end),
    ?assertEqual({reply, {ok, 3}}, answer(redwall_version_batcher:request(redwall_version_batcher_does_not_run, Proxy))),
    {ok, Batcher} = redwall_version_batcher:start(#{}),
    ok = gen_server:stop(Batcher),
    ?assertEqual({reply, {ok, 3}}, answer(redwall_version_batcher:request(Batcher, Proxy))),
    exit(Proxy, kill).

proxy(Version) ->
    [gen_server:reply(From, {ok, Version}) || From <- requests()],
    timer:sleep(1),
    proxy(Version).

%% When the batcher stops, a transaction that waits gets an error.
stopped_test() ->
    {ok, Batcher} = redwall_version_batcher:start(#{}),
    Id = ask(Batcher),
    ok = settle(Batcher),
    [_From] = requests(),
    exit(Batcher, kill),
    ?assertMatch({error, {killed, _}}, answer(Id)).

options_test() ->
    ?assertError({badarg, {depth, 0}}, redwall_version_batcher:start(#{depth => 0})).

%% A cluster starts the process, and its databases use it. The transactions
%% go on after a stop of the process, and with `version_batcher => false'.
cluster_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(redwall),
        {ok, CState} = redwall_cstate_local:start(#{}),
        {ok, CState2} = redwall_cstate_local:start(#{}),
        Config = #{
            coordinators => {local, CState},
            worker => #{poll_ms => 20, candidate => #{poll_ms => 20, retry_ms => 20}},
            storage => #{poll_ms => 5}
        },
        try
            {ok, _} = redwall:start_cluster(batched, Config),
            Name = redwall_cluster:version_batcher(batched),
            Db = redwall:open(#{cluster => batched}),
            ok = increments(Db, 5),
            #{requests := Requests, read_versions := ReadVersions} = redwall_version_batcher:info(Name),
            ?assert(ReadVersions >= 5),
            ?assert(Requests =< ReadVersions),
            exit(whereis(Name), kill),
            ok = increments(Db, 5),
            ok = redwall:stop_cluster(batched),
            {ok, _} = redwall:start_cluster(unbatched, Config#{coordinators := {local, CState2}, version_batcher => false}),
            ?assertEqual(undefined, whereis(redwall_cluster:version_batcher(unbatched))),
            ok = increments(redwall:open(#{cluster => unbatched}), 5)
        after
            application:stop(redwall),
            redwall_cstate_local:stop(CState),
            redwall_cstate_local:stop(CState2)
        end
    end}.

increments(Db, Count) ->
    lists:foreach(
        fun(_) ->
            redwall:transactional(Db, fun(Tx) ->
                N = case redwall:wait(redwall:get(Tx, n)) of
                    not_found -> 0;
                    Value -> Value
                end,
                redwall:set(Tx, n, N + 1)
            end)
        end,
        lists:seq(1, Count)
    ).
