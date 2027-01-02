-module(redwall_peace_tests).

-include_lib("eunit/include/eunit.hrl").

%% An empty directory for the data of the coordinators of one test.
%%
%% `erlang:unique_integer/1' starts from the same values in every Erlang
%% node, so a later run of the tests gets the name of a directory of an
%% earlier run. The directory then holds the coordinated state of the
%% earlier run. The coordinators start with a recovery count above 0, and
%% the first `redwall_cstate:lock/4' of the test fails with
%% `{error, {count, Count}}' on every attempt. The function therefore
%% deletes a directory of an earlier run.
dir() ->
    Dir = filename:join([filename:basedir(user_cache, "redwall_test"), "coordinator", integer_to_list(erlang:unique_integer([positive]))]),
    _ = file:del_dir_r(Dir),
    ok = filelib:ensure_dir(filename:join(Dir, "file")),
    Dir.

ids() ->
    ids(3).

ids(Count) ->
    Tag = erlang:unique_integer([positive]),
    [{list_to_atom(lists:concat([redwall_coordinator_test_, Tag, "_", N])), node()} || N <- lists:seq(1, Count)].

%% The servers of the coordinated state with the coordinators `Ids'.
c(Ids) ->
    redwall_peace:coordinators(Ids).

logs(Epoch) ->
    #{epoch => Epoch, members => [{member, Epoch, N} || N <- [1, 2, 3]]}.

%% Starts a coordinator without a link to the test process.
start(Id, Dir) ->
    start(Id, Dir, 100).

start(Id, Dir, ElectionMs) ->
    start_with(fun() -> redwall_peace:start_link(#{id => Id, dir => Dir, election_timeout_ms => ElectionMs}) end).

start_with(StartLink) ->
    Parent = self(),
    Starter = spawn(fun() ->
        Parent ! {self(), StartLink()},
        receive
            stop -> ok
        end
    end),
    receive
        {Starter, {ok, Pid}} -> {Starter, Pid};
        {Starter, Error} -> error(Error)
    after 5000 -> error(timeout)
    end.

%% Stops a coordinator as a kill of its node does: without a call to the
%% server.
kill({Starter, Pid}) ->
    Ref = monitor(process, Pid),
    exit(Starter, kill),
    receive
        {'DOWN', Ref, process, Pid, _Reason} -> ok
    after 5000 -> error(timeout)
    end.

await(_Fun, 0) ->
    error(timeout);
await(Fun, Attempts) ->
    case Fun() of
        {ok, Result} ->
            Result;
        _ ->
            timer:sleep(50),
            await(Fun, Attempts - 1)
    end.

%% The option `dir' is required, and the options `storage' and `machine'
%% are not allowed.
config_test() ->
    Id = {c1, node()},
    ?assertEqual({error, {missing_option, dir}}, redwall_peace:config(#{id => Id})),
    ?assertEqual({error, {missing_option, dir}}, redwall_peace:config(#{id => Id, dir => ""})),
    ?assertEqual({error, {missing_option, dir}}, redwall_peace:config(#{id => Id, dir => undefined})),
    ?assertEqual({error, {missing_option, id}}, redwall_peace:config(#{dir => "/tmp/x"})),
    ?assertEqual({error, {option_not_allowed, storage}}, redwall_peace:config(#{id => Id, dir => "/tmp/x", storage => {peace_storage_mem, #{}}})),
    ?assertEqual({error, {option_not_allowed, machine}}, redwall_peace:config(#{id => Id, dir => "/tmp/x", machine => {module, m, []}})),
    ?assertEqual({error, {missing_option, dir}}, redwall_peace:start_link(#{id => Id})),
    ?assertEqual(
        {ok, #{
            id => Id,
            election_timeout_ms => 100,
            machine => redwall_peace:machine(),
            storage => {peace_storage_wal, #{dir => "/tmp/x", checkpoint_sync_bytes => 64}}
        }},
        redwall_peace:config(#{id => Id, dir => "/tmp/x", election_timeout_ms => 100, wal => #{checkpoint_sync_bytes => 64}})
    ).

%% `form/1' does not wait for an election timeout. The coordinators have
%% an election timeout of 60 s, longer than the 5 s time limit of
%% `form/1', so the call returns `ok' only if it starts an election.
form_election_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(peace),
        Dir = dir(),
        Ids = ids(),
        Coordinators = [start(Id, Dir, 60000) || Id <- Ids],
        try
            {Micros, Result} = timer:tc(redwall_peace, form, [Ids]),
            ?assertEqual(ok, Result),
            ?assert(Micros < 5000000),
            ?assertMatch({ok, #{coordinators := {1, Ids}}}, redwall_cstate:read(c(Ids), 1000))
        after
            [kill(Coordinator) || Coordinator <- Coordinators]
        end
    end}.

%% The coordinated state is on the disk: it is the same after the stop of
%% one coordinator and after the stop of every coordinator.
restart_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(peace),
        Dir = dir(),
        Ids = [Id1, Id2, Id3] = ids(),
        [C1, C2, C3] = [start(Id, Dir) || Id <- Ids],
        ok = redwall_peace:form(Ids),
        %% A second call stores nothing new.
        ok = redwall_peace:form(Ids),
        {ok, 1, _} = await(fun() ->
            case redwall_cstate:lock(c(Ids), 0, self(), 1000) of
                {ok, 1, State} -> {ok, {ok, 1, State}};
                Other -> Other
            end
        end, 100),
        %% One coordinator stops and starts again. The other two decide a
        %% value in between.
        ok = kill(C1),
        %% The stopped coordinator can be the leader. The call is then
        %% repeated until the other two have a leader.
        {ok, 2, _} = await(fun() ->
            case redwall_cstate:lock(c(Ids), 1, self(), 1000) of
                {ok, 2, State1} -> {ok, {ok, 2, State1}};
                Other1 -> Other1
            end
        end, 100),
        C1b = start(Id1, Dir),
        %% The other two stop. The coordinator that started again and one
        %% of them are a majority, so the first one has learned the value.
        ok = kill(C2),
        ok = kill(C3),
        C2b = start(Id2, Dir),
        #{count := 2} = await(fun() -> redwall_cstate:read(c([Id1, Id2]), 1000) end, 100),
        %% Every coordinator stops and starts again.
        ok = kill(C1b),
        ok = kill(C2b),
        Again = [start(Id, Dir) || Id <- Ids],
        State = await(fun() -> redwall_cstate:read(c(Ids), 1000) end, 100),
        ?assertMatch(#{count := 2, owner := Owner} when Owner =:= self(), State),
        {ok, 3, _} = await(fun() ->
            case redwall_cstate:lock(c(Ids), 2, self(), 1000) of
                {ok, 3, State3} -> {ok, {ok, 3, State3}};
                Other3 -> Other3
            end
        end, 100),
        %% A coordinator with an empty directory is not a member of the
        %% cluster.
        [ok = kill(C) || C <- Again],
        Lost = start(Id3, dir()),
        ?assertMatch({error, _}, redwall_cstate:read(c([Id3]), 500)),
        ok = kill(Lost)
    end}.

%% `redwall:start_cluster/2' starts the coordinator of the node from the
%% configuration of the cluster. The supervisor starts it again after a
%% failure, and the coordinator keeps its data over a stop of the cluster
%% and a stop of the application.
application_test_() ->
    {timeout, 60, fun() ->
        Dir = dir(),
        Id = {redwall_coordinator_app_test, node()},
        Config = #{coordinator => #{id => Id, dir => Dir, election_timeout_ms => 100}, coordinators => c([Id])},
        Servers = {backend, redwall_peace, {persistent_term, redwall_peace:term_key(main)}},
        try
            {ok, _} = application:ensure_all_started([peace, redwall, redwall_peace]),
            {ok, _} = redwall:start_cluster(main, Config),
            ?assertEqual(Servers, redwall_cluster:servers(main)),
            %% The backend writes the list of the configuration to the
            %% term.
            ?assertEqual([Id], redwall_cstate:coordinator_list(Servers)),
            ok = redwall_peace:form([Id]),
            #{coordinators := {1, [Id]}} = await(fun() -> redwall_cstate:read(Servers, 1000) end, 100),
            {ok, 1, _} = await(fun() ->
                case redwall_cstate:lock(c([Id]), 0, self(), 1000) of
                    {ok, 1, State} -> {ok, {ok, 1, State}};
                    Other -> Other
                end
            end, 100),
            Pid = whereis(redwall_coordinator_app_test),
            [{{cluster, main}, ClusterSup, supervisor, _}] = supervisor:which_children(redwall_sup),
            ?assert(lists:keymember(redwall_peace, 1, supervisor:which_children(ClusterSup))),
            exit(Pid, kill),
            #{count := 1} = await(fun() -> redwall_cstate:read(c([Id]), 1000) end, 100),
            ?assertNotEqual(Pid, whereis(redwall_coordinator_app_test)),
            %% The cluster stops and starts again. The coordinator reads
            %% its data from the directory.
            ok = redwall:stop_cluster(main),
            ?assertEqual(undefined, whereis(redwall_coordinator_app_test)),
            ?assertError(badarg, redwall_cstate:coordinator_list(Servers)),
            {ok, _} = redwall:start_cluster(main, Config),
            #{count := 1} = await(fun() -> redwall_cstate:read(c([Id]), 1000) end, 100),
            %% The application stops and starts again.
            ok = application:stop(redwall),
            ?assertEqual(undefined, whereis(redwall_coordinator_app_test)),
            {ok, _} = application:ensure_all_started([peace, redwall, redwall_peace]),
            {ok, _} = redwall:start_cluster(main, Config),
            #{count := 1} = await(fun() -> redwall_cstate:read(c([Id]), 1000) end, 100)
        after
            _ = application:stop(redwall)
        end
    end}.

%% The list of the configuration starts with a coordinator on a node that
%% does not run, and does not have the coordinator of this node.
%% `start_cluster/2' puts the coordinator of this node first, and the
%% reads of the coordinated state succeed. The first read replaces the
%% list with the list of the coordinated state. peace passes over a server
%% on a node that it cannot connect to, so a read through a list with that
%% server first also succeeds.
local_coordinator_test_() ->
    {timeout, 60, fun() ->
        Dir = dir(),
        Id = {redwall_coordinator_local_test, node()},
        Down = {c1, 'down@nohost'},
        Config = #{coordinator => #{id => Id, dir => Dir, election_timeout_ms => 100}, coordinators => c([Down])},
        Servers = {backend, redwall_peace, {persistent_term, redwall_peace:term_key(main)}},
        try
            {ok, _} = application:ensure_all_started([peace, redwall, redwall_peace]),
            {ok, _} = redwall:start_cluster(main, Config),
            ?assertEqual([Id, Down], redwall_cstate:coordinator_list(Servers)),
            ok = redwall_peace:form([Id]),
            #{coordinators := {1, [Id]}} = await(fun() -> redwall_cstate:read(Servers, 1000) end, 100),
            ?assertEqual([Id], redwall_cstate:coordinator_list(Servers)),
            ?assertMatch({ok, #{coordinators := {1, [Id]}}}, redwall_cstate:read(c([Down, Id]), 1000)),
            ?assertEqual({error, nodedown}, redwall_cstate:read(c([Down]), 1000))
        after
            _ = application:stop(redwall)
        end
    end}.

%% A change of the coordinators from c1, c2 and c3 to c2, c3 and c4. The
%% `persistent_term' of the caller has the new list after the change, and
%% the term of another process learns it with its next read. A process
%% that still names the old list reaches the cluster through c2 and c3,
%% while c1 runs and after c1 stops. A coordinator that has lost its
%% directory becomes a member again with `replace/2'.
change_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(peace),
        Dir = dir(),
        Ids = [Id1, Id2, Id3, Id4] = ids(4),
        Old = [Id1, Id2, Id3],
        New = [Id2, Id3, Id4],
        [C1, C2, C3] = [start(Id, Dir) || Id <- Old],
        ok = redwall_peace:form(Old),
        ?assertMatch(#{coordinators := {1, Old}}, await(fun() -> redwall_cstate:read(c(Old), 1000) end, 100)),
        Key = {?MODULE, erlang:unique_integer()},
        Servers = {backend, redwall_peace, {persistent_term, Key}},
        ok = redwall_peace:put_servers(Key, Old),
        _ = await(fun() -> redwall_cstate:read(Servers, 1000) end, 100),
        ?assertEqual({1, Old}, persistent_term:get(Key)),
        %% A list without a coordinator of the present list.
        ?assertEqual({error, no_common_coordinator}, redwall_peace:change(Servers, [Id4])),
        ?assertEqual({error, no_coordinators}, redwall_peace:change(Servers, [])),
        C4 = start(Id4, Dir),
        ok = redwall_peace:change(Servers, New),
        ?assertEqual({2, New}, persistent_term:get(Key)),
        ?assertMatch({ok, [_, _, _], _}, peace:members(Id2)),
        {ok, Members, _} = peace:members(Id2),
        ?assertEqual(lists:sort(New), lists:sort(Members)),
        %% The same call again changes nothing.
        ok = redwall_peace:change(Servers, New),
        ?assertEqual({2, New}, persistent_term:get(Key)),
        %% Another process with the old list in its term.
        OtherKey = {?MODULE, erlang:unique_integer()},
        Other = {backend, redwall_peace, {persistent_term, OtherKey}},
        ok = redwall_peace:put_servers(OtherKey, Old),
        #{coordinators := {2, New}} = await(fun() -> redwall_cstate:read(Other, 1000) end, 100),
        ?assertEqual(New, redwall_cstate:coordinator_list(Other)),
        %% A process with the old list, while c1 runs and after c1 stops.
        #{coordinators := {2, New}} = await(fun() -> redwall_cstate:read(c(Old), 1000) end, 100),
        ok = kill(C1),
        #{coordinators := {2, New}} = await(fun() -> redwall_cstate:read(c(Old), 1000) end, 100),
        {ok, 1, _} = await(fun() ->
            case redwall_cstate:lock(Servers, 0, self(), 1000) of
                {ok, 1, State} -> {ok, {ok, 1, State}};
                Locked -> Locked
            end
        end, 100),
        %% c4 loses its directory. A majority of c2, c3 and c4 runs, so the
        %% cluster decides values, and c4 is not a member until `replace/2'.
        ok = kill(C4),
        Lost = start(Id4, dir()),
        ?assertMatch({error, _}, redwall_cstate:read(c([Id4]), 500)),
        ok = await(fun() ->
            case redwall_peace:replace(Servers, Id4, 1000) of
                ok -> {ok, ok};
                Error -> Error
            end
        end, 100),
        #{count := 1} = await(fun() -> redwall_cstate:read(c([Id4]), 1000) end, 100),
        %% The status examines the coordinators of the list of the
        %% coordinated state.
        ?assertMatch(
            #{coordinators := #{total := 3, up := 3}},
            redwall_status:status(#{coordinators => Servers, timeout => 500})
        ),
        %% A change that stopped after the change of the members of peace
        %% and before the write of the list is made again. The second
        %% change also removes a coordinator without adding one.
        Smaller = [Id2, Id3],
        {ok, ok, _} = peace:change_members(New, Smaller, majority),
        ?assertMatch(#{coordinators := {2, New}}, await(fun() -> redwall_cstate:read(c(Smaller), 1000) end, 100)),
        ok = redwall_peace:change(Servers, Smaller),
        ?assertEqual({3, Smaller}, persistent_term:get(Key)),
        ?assertMatch(#{coordinators := {3, Smaller}}, await(fun() -> redwall_cstate:read(Servers, 1000) end, 100)),
        [ok = kill(C) || C <- [C2, C3, Lost]],
        true = persistent_term:erase(Key),
        true = persistent_term:erase(OtherKey),
        _ = Ids
    end}.

%% A loss of power directly after a replacement or a change, and then the loss
%% of the disk of another coordinator before an election. The coordinators use
%% `redwall_peace_test_storage', which loses the data that was not synced. The
%% configuration must be durable when `replace/3' and `change/3' return `ok'.
%% Otherwise the coordinators start again with the joint configuration, the
%% earlier configuration has 1 of its 3 members, and the cluster has no leader.
%% See "Durability of the configuration" in `redwall_peace'.
power_loss_after_replace_test_() ->
    power_loss(fun(Servers, Table, [Id1, Id2, Id3, _Id4], Running) ->
        ok = kill(maps:get(Id2, Running)),
        true = ets:delete(Table, Id2),
        Started = Running#{Id2 := start_stored(Id2, Table)},
        ok = await_ok(fun() -> redwall_peace:replace(Servers, Id2, 2000) end),
        {[Id1, Id2, Id3], Id3, Started}
    end).

power_loss_after_change_test_() ->
    power_loss(fun(Servers, Table, [Id1, Id2, Id3, Id4], Running) ->
        Started = Running#{Id4 => start_stored(Id4, Table)},
        ok = redwall_peace:change(Servers, [Id1, Id3, Id4], 2000),
        ok = kill(maps:get(Id2, Started)),
        {[Id1, Id3, Id4], Id3, maps:remove(Id2, Started)}
    end).

%% `Operation' returns the coordinators after the operation, the coordinator
%% that loses its disk, and the processes that run.
power_loss(Operation) ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(peace),
        Table = ets:new(disks, [public]),
        Ids = [Id1, Id2, Id3, _Id4] = ids(4),
        First = [Id1, Id2, Id3],
        Running = #{Id => start_stored(Id, Table) || Id <- First},
        ok = redwall_peace:form(First),
        _ = await(fun() -> redwall_cstate:read(c(First), 1000) end, 100),
        {Members, Lost, Started} = Operation(c(First), Table, Ids, Running),
        %% The servers stop without a later write.
        [ok = kill(Server) || Server <- maps:values(Started)],
        true = ets:delete(Table, Lost),
        Again = [start_stored(Id, Table) || Id <- Members],
        ok = await_ok(fun() -> redwall_peace:replace(c(Members), Lost, 1000) end),
        ?assertMatch(#{coordinators := {_, [_, _, _]}}, await(fun() -> redwall_cstate:read(c(Members), 1000) end, 100)),
        [ok = kill(Server) || Server <- Again]
    end}.

await_ok(Fun) ->
    await(
        fun() ->
            case Fun() of
                ok -> {ok, ok};
                Error -> Error
            end
        end,
        100
    ).

start_stored(Id, Table) ->
    {ok, Config} = redwall_peace:config(#{id => Id, dir => "unused", election_timeout_ms => 100}),
    start_with(fun() -> peace_server:start_link(Config#{storage := {redwall_peace_test_storage, {Table, Id}}}) end).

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
                C = c(Ids),
                Opts = #{election_timeout_ms => 100, storage => {peace_storage_mem, #{}}},
                {ok, Ids, []} = peace:start_cluster(Ids, redwall_peace:machine(), Opts),
                {ok, #{count := 0}} = await_read(C, 50),
                {ok, 1, _} = redwall_cstate:lock(C, 0, a),
                ok = redwall_cstate:write(C, 1, a, logs(1), undefined),
                %% Sequencers b and c both read the count 1.
                {ok, #{count := 1, current := Current}} = redwall_cstate:read(C),
                ?assertEqual(logs(1), Current),
                {ok, 2, _} = redwall_cstate:lock(C, 1, b),
                ?assertEqual({error, {count, 2}}, redwall_cstate:lock(C, 1, c)),
                %% Sequencer c reads again and locks. Sequencer b then
                %% cannot write.
                {ok, 3, _} = redwall_cstate:lock(C, 2, c),
                ?assertEqual({error, {count, 3}}, redwall_cstate:write(C, 2, b, logs(2), 7)),
                ok = redwall_cstate:write(C, 3, c, logs(3), 5),
                ?assertEqual(
                    {ok, #{count => 3, owner => c, current => logs(3), old => [(logs(1))#{end_version => 5}], controller => {0, undefined}, storages => #{}, generation => 0, version_limit => 0, reset_version => 0, coordinators => {0, []}}},
                    redwall_cstate:read(C)
                )
            end}
        end}.

%% Reads until the cluster has a leader.
await_read(_Ids, 0) ->
    {error, no_leader};
await_read(C, N) ->
    case redwall_cstate:read(C, 1000) of
        {ok, State} ->
            {ok, State};
        _ ->
            timer:sleep(100),
            await_read(C, N - 1)
    end.

%% A read through a `persistent_term' writes a list of the coordinated state
%% with a higher number of changes to the term, and no other list.
learn_test() ->
    Key = {?MODULE, erlang:unique_integer()},
    Servers = {backend, redwall_peace, {persistent_term, Key}},
    Old = [{c1, n1}],
    New = [{c2, n2}],
    ok = redwall_peace:put_servers(Key, Old),
    ?assertEqual(Old, redwall_cstate:coordinator_list(Servers)),
    ok = redwall_peace:learn(Servers, {0, New}),
    ?assertEqual({0, Old}, persistent_term:get(Key)),
    ok = redwall_peace:learn(Servers, {2, New}),
    ?assertEqual({2, New}, persistent_term:get(Key)),
    ok = redwall_peace:learn(Servers, {1, Old}),
    ?assertEqual({2, New}, persistent_term:get(Key)),
    %% The empty list of a coordinated state that has no list.
    ok = redwall_peace:learn(Servers, {3, []}),
    ?assertEqual({2, New}, persistent_term:get(Key)),
    true = persistent_term:erase(Key).

%% Two candidates for the ClusterController elect a leader with the peace
%% cluster. The leader stops, and the other candidate starts epoch 2.
controller_test_() ->
    {timeout, 60, fun controller/0}.

controller() ->
    {ok, _} = application:ensure_all_started([peace, redwall, redwall_peace]),
    Tag = erlang:unique_integer([positive]),
    Ids = [{list_to_atom(lists:concat([redwall_cc, Tag, "_", N])), node()} || N <- [1, 2, 3]],
    {ok, Ids, []} = peace:start_cluster(Ids, redwall_peace:machine(), #{election_timeout_ms => 100, storage => {peace_storage_mem, #{}}}),
    C = c(Ids),
    Options = #{coordinators => C, poll_ms => 50, retry_ms => 10, proxy => #{lock_timeout_ms => 100, versions_per_second => 0}},
    process_flag(trap_exit, true),
    {ok, Worker} = redwall_worker:start_link(#{name => redwall_worker_test, coordinators => C, poll_ms => 50}),
    {ok, Storage} = redwall_storage:start(#{coordinators => C, worker => redwall_worker_test, poll_ms => 5}),
    {ok, A} = redwall_cluster_controller:start_link(Options),
    {ok, B} = redwall_cluster_controller:start_link(Options),
    try
        #{epoch := 1} = await_epoch(redwall_worker_test, 1),
        {ok, #{controller := {1, Leader}}} = redwall_cstate:read(C),
        ?assert(lists:member(Leader, [A, B])),
        [Other] = [A, B] -- [Leader],
        ?assertMatch(#{role := leader}, redwall_cluster_controller:info(Leader)),
        ?assertMatch(#{role := candidate}, redwall_cluster_controller:info(Other)),
        Db = redwall:open(#{proxy => fun() -> hd(maps:get(proxies, redwall_worker:db_info(redwall_worker_test))) end, storage => Storage}),
        ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
        %% The leader stops. The other candidate recruits the epoch 2.
        exit(Leader, kill),
        #{term := 2, epoch := 2} = await_epoch(redwall_worker_test, 2),
        ?assertEqual(1, redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, a)) end)),
        ok = redwall_storage:stop(Storage)
    after
        [unlink(Pid) || Pid <- [A, B, Worker]],
        exit(A, kill),
        exit(B, kill),
        exit(Worker, kill),
        process_flag(trap_exit, false),
        ok = application:stop(redwall),
        ok = application:stop(peace)
    end.

await_epoch(Worker, Epoch) ->
    await(
        fun() ->
            case redwall_worker:db_info(Worker) of
                #{epoch := Epoch, proxies := [_]} = Info -> {ok, Info};
                _ -> waiting
            end
        end,
        100
    ).
