-module(redwall_tests).

-include_lib("eunit/include/eunit.hrl").

%% Each test has a new `redwall_cstate_local' process as the coordinated
%% state, with
%% one epoch, 3 members, one Proxy and one
%% StorageServer.
client_test_() ->
    {foreach, fun setup/0, fun cleanup/1, [
        fun(Db) -> {timeout, 30, fun() -> basics(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> own_writes(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> conflict(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> range_conflict(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> snapshot(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> retry(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> error_tag(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> two_processes(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> lifecycle(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> too_old(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> replicas(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> replica_behind(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> kept_handles(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> select(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> select_random(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> idempotency(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> keys(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> range_options(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> range_options_random(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> key_selectors(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> range_option_conflicts(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> equal_keys(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> watches(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> watch_in_transaction(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> after_reset(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> watch_futures(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> futures(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> futures_after_the_end(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> futures_next_storage(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> futures_of_a_watch(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> futures_random(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> atomic_operations(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> atomic_conflicts(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> versionstamps(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> versionstamps_in_a_batch(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> unreadable(Db) end} end,
        fun(Db) -> {timeout, 30, fun() -> watches_of_atomic_operations(Db) end} end,
        fun(Db) -> {timeout, 60, fun() -> atomic_random(Db) end} end
    ]}.

setup() ->
    {ok, _} = application:ensure_all_started(redwall),
    {ok, CState} = redwall_cstate_local:start(#{}),
    true = register(redwall_tests_cstate, CState),
    Servers = {local, CState},
    Options = redwall_test_members:options(Servers),
    {ok, Proxy} = redwall_epoch:start(Options),
    {ok, Storage} = redwall_storage:start(#{coordinators => Servers, poll_ms => 5, mvcc_window => 20}),
    redwall:open(#{proxy => Proxy, storage => Storage}).

cleanup(_Db) ->
    ok = application:stop(redwall),
    ok = redwall_cstate_local:stop(redwall_tests_cstate).

%% `select/4' evaluates a match spec on a key range. The result is the
%% result of `ets:match_spec_run/2' on the result of `get_range/3', for a
%% read from the ETS tables and for a read by message.
select(Db = {redwall_database, Servers}) ->
    Message = {redwall_database, Servers#{direct => false}},
    ok = redwall:transactional(Db, fun(Tx) ->
        lists:foreach(
            fun(I) ->
                Status =
                    case I rem 10 of
                        0 -> active;
                        _ -> idle
                    end,
                ok = redwall:set(Tx, {user, I}, #{status => Status, n => I, blob => binary:copy(<<0>>, 100)})
            end,
            lists:seq(1, 300)
        ),
        redwall:set(Tx, {zone, 1}, #{status => active, n => 0})
    end),
    Active = [{{{user, '$1'}, #{status => active, n => '$2'}}, [{'>', '$1', 100}], [{{'$1', '$2'}}]}],
    Specs = [
        Active,
        %% The whole row, and the variables of the head.
        [{{{user, '$1'}, #{status => active}}, [{'<', '$1', 40}], ['$_']}],
        [{{{user, '$1'}, #{n => '$2'}}, [{'=:=', {'rem', '$2', 50}, 0}], ['$$']}],
        %% Two clauses.
        [{{{user, 7}, '_'}, [], [seven]}, {{'$1', #{status => active}}, [], ['$1']}],
        %% No row matches.
        [{{'_', #{status => deleted}}, [], [true]}]
    ],
    Compare = fun(D, Begin, End) ->
        redwall:transactional(D, fun(Tx) ->
            Rows = redwall:get_range(Tx, Begin, End),
            lists:foreach(
                fun(Spec) ->
                    Expected = ets:match_spec_run(Rows, ets:match_spec_compile(Spec)),
                    ?assertEqual(Expected, redwall:select(Tx, Begin, End, Spec), Spec),
                    ?assertEqual(lists:sublist(Expected, 3), redwall:select(Tx, Begin, End, Spec, [{limit, 3}]), Spec)
                end,
                Specs
            ),
            length(Rows)
        end)
    end,
    [?assertEqual(Count, Compare(D, Begin, End)) || D <- [Db, Message], {Begin, End, Count} <- [{{user, 0}, {user, 999}, 300}, {{user, 50}, {user, 150}, 100}, {a, z, 0}, {{user, 0}, {zone, 9}, 301}]],
    ?assertEqual([{I, I} || I <- lists:seq(110, 300, 10)], redwall:transactional(Db, fun(Tx) -> redwall:select(Tx, {user, 0}, {user, 999}, Active) end)),
    %% The function sees the sets and the clears of its transaction.
    lists:foreach(
        fun(D) ->
            {Limited, All} = redwall:transactional(D, fun(Tx) ->
                ok = redwall:set(Tx, {user, 105}, #{status => active, n => 105}),
                ok = redwall:clear(Tx, {user, 120}),
                ok = redwall:clear_range(Tx, {user, 125}, {user, 145}),
                ok = redwall:set(Tx, {user, 130}, #{status => idle, n => 130}),
                {redwall:select(Tx, {user, 0}, {user, 999}, Active, [{limit, 2}]), redwall:select(Tx, {user, 0}, {user, 999}, Active)}
            end),
            ?assertEqual([{105, 105}, {110, 110}], Limited),
            ?assertEqual([{105, 105}, {110, 110}, {150, 150}], lists:sublist(All, 3))
        end,
        [Db, Message]
    ),
    ok = redwall:transactional(Db, fun(Tx) ->
        ok = redwall:clear(Tx, {user, 105}),
        ok = redwall:set(Tx, {user, 120}, #{status => active, n => 120}),
        lists:foreach(fun(I) -> redwall:set(Tx, {user, I}, #{status => active, n => I}) end, [130, 140])
    end),
    %% A write of another transaction to a key of the range that does not
    %% match is a conflict.
    Tx1 = redwall:create_transaction(Db),
    ?assertEqual(20, length(redwall:select(Tx1, {user, 0}, {user, 999}, Active))),
    ok = redwall:set(Tx1, other, 1),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, {user, 101}, #{status => idle, n => 101}) end),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx1))),
    %% A select of a snapshot gives no conflict.
    Tx2 = redwall:create_transaction(Db),
    ?assertEqual(20, length(redwall:select(redwall:snapshot(Tx2), {user, 0}, {user, 999}, Active))),
    ok = redwall:set(Tx2, other, 2),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, {user, 102}, #{status => idle, n => 102}) end),
    ok = redwall:wait(redwall:commit(Tx2)),
    %% A term that is not a match spec.
    Tx3 = redwall:create_transaction(Db),
    ?assertError(badarg, redwall:select(Tx3, a, z, [{no_spec}])),
    ?assertError(badarg, redwall:select(Tx3, a, z, no_list)).

%% 400 random transactions set and clear some of 30 keys. After each one,
%% `select/4' at the newest version and at an older version of the MVCC
%% window gives the result of `ets:match_spec_run/2' on `get_range/3', for
%% a read from the ETS tables and for a read by message.
select_random(Db = {redwall_database, Servers}) ->
    Message = {redwall_database, Servers#{direct => false}},
    Specs = [
        [{{'$1', '$2'}, [{'>', '$2', 500}], [{{'$1', '$2'}}]}],
        [{{'$1', '$2'}, [{'=:=', {'rem', '$1', 3}, 0}], ['$2']}],
        [{'_', [], ['$_']}]
    ],
    Check = fun(D, ReadVersion) ->
        Tx = redwall:create_transaction(D),
        _ = is_integer(ReadVersion) andalso redwall:set_read_version(Tx, ReadVersion),
        try
            Rows = redwall:get_range(Tx, 5, 25),
            [?assertEqual(ets:match_spec_run(Rows, ets:match_spec_compile(Spec)), redwall:select(Tx, 5, 25, Spec)) || Spec <- Specs],
            ok
        catch
            %% The older version left the MVCC window.
            error:{redwall_error, 1007} -> too_old
        end
    end,
    Rand0 = rand:seed_s(exsss, {7, 8, 9}),
    {_, Checks} = lists:foldl(
        fun(_N, {Rand1, Count}) ->
            {[Kind, K1, K2, Value, Back], Rand2} = lists:mapfoldl(fun(Max, R) -> rand:uniform_s(Max, R) end, Rand1, [10, 30, 30, 1000, 15]),
            ok = redwall:transactional(Db, fun(Tx) ->
                case Kind of
                    1 -> redwall:clear(Tx, K1);
                    2 -> redwall:clear_range(Tx, min(K1, K2), max(K1, K2));
                    _ -> redwall:set(Tx, K1, Value)
                end
            end),
            Newest = redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get_read_version(Tx)) end),
            Results = [Check(D, V) || D <- [Db, Message], V <- [newest, max(1, Newest - Back)]],
            {Rand2, Count + length([ok || ok <- Results])}
        end,
        {Rand0, 0},
        lists:seq(1, 400)
    ),
    %% Most checks are inside the MVCC window.
    ?assert(Checks > 1000, Checks).

%% Sets, reads, a range read, clears and the versions of a transaction.
basics(Db) ->
    ok = redwall:transactional(Db, fun(Tx) ->
        ?assertEqual(not_found, redwall:wait(redwall:get(Tx, a))),
        ok = redwall:set(Tx, a, 1),
        ok = redwall:set(Tx, b, 2),
        redwall:set(Tx, c, 3)
    end),
    ?assertEqual(
        {1, [{a, 1}, {b, 2}, {c, 3}], [{b, 2}]},
        redwall:transactional(Db, fun(Tx) ->
            {redwall:wait(redwall:get(Tx, a)), redwall:get_range(Tx, a, z), redwall:get_range(Tx, b, c)}
        end)
    ),
    ok = redwall:transactional(Db, fun(Tx) ->
        ok = redwall:clear(Tx, a),
        redwall:clear_range(Tx, c, z)
    end),
    ?assertEqual([{b, 2}], redwall:transactional(Db, fun(Tx) -> redwall:get_range(Tx, a, z) end)),
    %% A transaction without `transactional/2'. The recovery transaction has
    %% the LSN 1, and the two commits above have the LSNs 2 and 3.
    Tx = redwall:create_transaction(Db),
    ?assert(redwall:is_read_only(Tx)),
    ?assertEqual(3, redwall:wait(redwall:get_read_version(Tx))),
    ok = redwall:set(Tx, d, 4),
    ?assertNot(redwall:is_read_only(Tx)),
    ok = redwall:wait(redwall:commit(Tx)),
    ?assertEqual(4, redwall:get_committed_version(Tx)),
    ?assertEqual(<<4:64, 0:16>>, redwall:get_versionstamp(Tx)),
    %% A transaction without a mutation sends no commit.
    Tx2 = redwall:create_transaction(Db),
    ?assertEqual(4, redwall:wait(redwall:get(Tx2, d))),
    ok = redwall:wait(redwall:commit(Tx2)),
    ?assertEqual(-1, redwall:get_committed_version(Tx2)).

%% A read returns the writes of the same transaction, and a range read
%% merges them with the stored keys.
own_writes(Db) ->
    ok = redwall:transactional(Db, fun(Tx) -> [redwall:set(Tx, K, stored) || K <- [a, b, c, d, e]], ok end),
    redwall:transactional(Db, fun(Tx) ->
        ok = redwall:set(Tx, b, mine),
        ok = redwall:clear(Tx, c),
        ok = redwall:set(Tx, bb, new),
        ?assertEqual(mine, redwall:wait(redwall:get(Tx, b))),
        ?assertEqual(not_found, redwall:wait(redwall:get(Tx, c))),
        ?assertEqual(new, redwall:wait(redwall:get(Tx, bb))),
        ?assertEqual([{a, stored}, {b, mine}, {bb, new}, {d, stored}, {e, stored}], redwall:get_range(Tx, a, z)),
        %% A clear of a range, and a set of a key of the range after it.
        ok = redwall:clear_range(Tx, b, e),
        ?assertEqual(not_found, redwall:wait(redwall:get(Tx, b))),
        ?assertEqual(not_found, redwall:wait(redwall:get(Tx, d))),
        ok = redwall:set(Tx, d, again),
        ?assertEqual(again, redwall:wait(redwall:get(Tx, d))),
        ?assertEqual([{a, stored}, {d, again}, {e, stored}], redwall:get_range(Tx, a, z))
    end),
    ?assertEqual(
        [{a, stored}, {d, again}, {e, stored}],
        redwall:transactional(Db, fun(Tx) -> redwall:get_range(Tx, a, z) end)
    ).

%% Two transactions read and write one key. The second commit has a
%% conflict, with the error code 1020 of FoundationDB.
conflict(Db) ->
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, x, 0) end),
    Tx1 = redwall:create_transaction(Db),
    Tx2 = redwall:create_transaction(Db),
    0 = redwall:wait(redwall:get(Tx1, x)),
    0 = redwall:wait(redwall:get(Tx2, x)),
    ok = redwall:set(Tx1, x, 1),
    ok = redwall:set(Tx2, x, 2),
    ok = redwall:wait(redwall:commit(Tx1)),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx2))),
    %% A transaction that wrote without a read has no conflict.
    Tx3 = redwall:create_transaction(Db),
    Tx4 = redwall:create_transaction(Db),
    ok = redwall:set(Tx3, x, 3),
    ok = redwall:set(Tx4, x, 4),
    ok = redwall:wait(redwall:commit(Tx3)),
    ok = redwall:wait(redwall:commit(Tx4)),
    ?assertEqual(4, redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, x)) end)).

%% A transaction reads a range without the key `m'. Another transaction
%% writes `m'. The first transaction has a conflict.
range_conflict(Db) ->
    Tx1 = redwall:create_transaction(Db),
    ?assertEqual([], redwall:get_range(Tx1, a, z)),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, m, 1) end),
    ok = redwall:set(Tx1, other, 1),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx1))),
    %% A clear of a range is a conflict for a reader of a key of the range.
    Tx2 = redwall:create_transaction(Db),
    1 = redwall:wait(redwall:get(Tx2, m)),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:clear_range(Tx, a, z) end),
    ok = redwall:set(Tx2, other, 2),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx2))),
    %% A read conflict key that the transaction adds without a read.
    Tx3 = redwall:create_transaction(Db),
    _ = redwall:wait(redwall:get_read_version(Tx3)),
    ok = redwall:add_read_conflict_key(Tx3, k),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, k, 1) end),
    ok = redwall:set(Tx3, other, 3),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx3))).

%% A read of a snapshot adds no read conflict key.
snapshot(Db) ->
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, x, 0) end),
    Tx1 = redwall:create_transaction(Db),
    Snapshot = redwall:snapshot(Tx1),
    ?assertEqual(0, redwall:wait(redwall:get(Snapshot, x))),
    ?assertEqual([{x, 0}], redwall:get_range(Snapshot, a, z)),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, x, 1) end),
    ok = redwall:set(Tx1, y, 1),
    ok = redwall:wait(redwall:commit(Tx1)),
    %% The snapshot has the writes of its transaction.
    Tx2 = redwall:create_transaction(Db),
    ok = redwall:set(Tx2, x, mine),
    ?assertEqual(mine, redwall:wait(redwall:get(redwall:snapshot(Tx2), x))).

%% `transactional/2' runs the function again after an error with the tag
%% `redwall_error' and a code that `on_error/2' accepts. An error with the
%% tag of erlfdb is an error of the application, and leaves
%% `transactional/2'.
error_tag(Db) ->
    Count = counters:new(1, []),
    RaiseOnce = fun(Error) ->
        fun(_Tx) ->
            ok = counters:add(Count, 1, 1),
            counters:get(Count, 1) =:= 1 andalso error(Error),
            done
        end
    end,
    ?assertEqual(done, redwall:transactional(Db, RaiseOnce({redwall_error, 1020}))),
    ?assertEqual(2, counters:get(Count, 1)),
    ok = counters:put(Count, 1, 0),
    ?assertError({erlfdb_error, 1020}, redwall:transactional(Db, RaiseOnce({erlfdb_error, 1020}))),
    ?assertEqual(1, counters:get(Count, 1)).

%% `transactional/2' runs the function again after a conflict. 20 processes
%% add 1 to one key 10 times each.
retry(Db) ->
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, counter, 0) end),
    Self = self(),
    Pids = [
        spawn_link(fun() ->
            Attempts = lists:sum([
                begin
                    Count = counters:new(1, []),
                    ok = redwall:transactional(Db, fun(Tx) ->
                        counters:add(Count, 1, 1),
                        redwall:set(Tx, counter, redwall:wait(redwall:get(Tx, counter)) + 1)
                    end),
                    counters:get(Count, 1)
                end
             || _ <- lists:seq(1, 10)
            ]),
            Self ! {self(), Attempts}
        end)
     || _ <- lists:seq(1, 20)
    ],
    Attempts = lists:sum([
        receive
            {Pid, N} -> N
        after 25000 -> error(no_answer)
        end
     || Pid <- Pids
    ]),
    ?assertEqual(200, redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, counter)) end)),
    %% At least one transaction had a conflict and ran again.
    ?assert(Attempts > 200, Attempts).

%% A second process uses the transaction of the first process.
two_processes(Db) ->
    Tx = redwall:create_transaction(Db),
    ok = redwall:set(Tx, a, 1),
    Self = self(),
    Pid = spawn_link(fun() ->
        ok = redwall:set(Tx, b, 2),
        Self ! {self(), redwall:wait(redwall:get(Tx, a))}
    end),
    receive
        {Pid, Value} -> ?assertEqual(1, Value)
    after 5000 -> error(no_answer)
    end,
    ?assertEqual(2, redwall:wait(redwall:get(Tx, b))),
    ok = redwall:wait(redwall:commit(Tx)),
    ?assertEqual([{a, 1}, {b, 2}], redwall:transactional(Db, fun(T) -> redwall:get_range(T, a, z) end)).

%% The future is not ready after 100 ms.
pending(Future = {redwall_future, MsgRef, _Watch}) ->
    receive
        {MsgRef, ready} -> error({ready, redwall:get_error(Future)})
    after 100 -> ?assertNot(redwall:is_ready(Future))
    end.

%% The future of a watch becomes ready when another transaction changes
%% the value of the key, with direct reads and with reads by message.
watches(Db = {redwall_database, Servers}) ->
    lists:foreach(
        fun(Database) ->
            ok = redwall:transactional(Database, fun(Tx) -> redwall:clear_range(Tx, a, z) end),
            %% A watch of a transaction that set the key.
            Set = redwall:set_and_watch(Database, a, 1),
            %% A watch of a transaction without a mutation, on a key with a
            %% value and on a key without one.
            Read = redwall:transactional(Database, fun(Tx) -> redwall:watch(Tx, a) end),
            {not_found, Missing} = redwall:get_and_watch(Database, b),
            %% A watch through a snapshot, and a watch on a database.
            Snapshot = redwall:transactional(Database, fun(Tx) -> redwall:watch(redwall:snapshot(Tx), a) end),
            OnDb = redwall:watch(Database, a),
            Futures = [Set, Read, Missing, Snapshot, OnDb],
            [ok = pending(Future) || Future <- Futures],
            %% A set of the key to its value changes nothing.
            ok = redwall:transactional(Database, fun(Tx) -> redwall:set(Tx, a, 1) end),
            [ok = pending(Future) || Future <- Futures],
            ok = redwall:transactional(Database, fun(Tx) -> redwall:set(Tx, a, 2) end),
            ?assertEqual([ok, ok, ok, ok], redwall:wait_for_all([Set, Read, Snapshot, OnDb], [{timeout, 5000}])),
            ?assertEqual(2, redwall:transactional(Database, fun(Tx) -> redwall:wait(redwall:get(Tx, a)) end)),
            ok = pending(Missing),
            ok = redwall:transactional(Database, fun(Tx) -> redwall:set(Tx, b, 1) end),
            ?assertEqual(ok, redwall:wait(Missing, [{timeout, 5000}])),
            %% A clear, and a clear of a key range.
            Cleared = redwall:transactional(Database, fun(Tx) -> redwall:watch(Tx, a) end),
            InRange = redwall:transactional(Database, fun(Tx) -> redwall:watch(Tx, b) end),
            ok = redwall:transactional(Database, fun(Tx) -> redwall:clear(Tx, a) end),
            ?assertEqual(ok, redwall:wait(Cleared, [{timeout, 5000}])),
            ok = pending(InRange),
            ok = redwall:transactional(Database, fun(Tx) -> redwall:clear_range(Tx, a, c) end),
            ?assertEqual(ok, redwall:wait(InRange, [{timeout, 5000}])),
            %% A watch after a clear in the same transaction.
            Empty = redwall:clear_and_watch(Database, a),
            ok = pending(Empty),
            ok = redwall:transactional(Database, fun(Tx) -> redwall:set(Tx, a, 3) end),
            ?assertEqual(ok, redwall:wait(Empty, [{timeout, 5000}])),
            %% The value changed between the read version of the watch and
            %% its commit: the watch is ready at once after the commit.
            Tx1 = redwall:create_transaction(Database),
            Late = redwall:watch(Tx1, a),
            ok = redwall:transactional(Database, fun(Tx) -> redwall:set(Tx, a, 4) end),
            ok = redwall:wait(redwall:commit(Tx1)),
            ?assertEqual(ok, redwall:wait(Late, [{timeout, 5000}]))
        end,
        [Db, {redwall_database, Servers#{direct => false}}]
    ).

%% A database before and after a reset. The future of a watch is ready after the
%% reset, also if the key has no value before and after it. A transaction that
%% started before the reset does not read the empty database.
after_reset({redwall_database, Servers = #{proxy := Proxy1}}) ->
    Current = ets:new(current, [public]),
    true = ets:insert(Current, {proxy, Proxy1}),
    Db = {redwall_database, Servers#{proxy := fun() -> ets:lookup_element(Current, proxy, 2) end}},
    Set = fun(Key, Value) -> redwall:transactional(Db, fun(T) -> redwall:set(T, Key, Value) end) end,
    Get = fun(Key) -> redwall:transactional(Db, fun(T) -> redwall:wait(redwall:get(T, Key)) end) end,
    ok = Set(a, 1),
    Watch = redwall:watch(Db, missing),
    Tx = redwall:create_transaction(Db),
    ?assertEqual(1, redwall:wait(redwall:get(Tx, a))),
    ?assertNot(redwall:is_ready(Watch)),
    %% Every member of the epoch stops.
    {ok, #{log_system := #{members := Members}}} = redwall_epoch:recovered(Proxy1),
    [exit(Pid, kill) || Pid <- [Proxy1 | Members]],
    CState = {local, whereis(redwall_tests_cstate)},
    Options = redwall_test_members:options(CState),
    {ok, Proxy2} = redwall_epoch:start(Options#{candidates => redwall_test_members:start(CState, 3)}),
    {ok, #{reset := true, generation := 1}} = redwall_epoch:recovered(Proxy2),
    true = ets:insert(Current, {proxy, Proxy2}),
    ?assertEqual(not_found, Get(a)),
    ok = redwall:wait(Watch, [{timeout, 5000}]),
    ?assertError({redwall_error, 1007}, redwall:wait(redwall:get(Tx, b))),
    %% A watch of the time after the reset is ready after a change only.
    Later = redwall:watch(Db, missing),
    timer:sleep(100),
    ?assertNot(redwall:is_ready(Later)),
    ok = Set(missing, 1),
    ok = redwall:wait(Later, [{timeout, 5000}]),
    exit(Proxy2, kill).

%% The watches of a transaction before its commit.
watch_in_transaction(Db = {redwall_database, Servers}) ->
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
    %% A set or a clear of the key in the transaction with another value
    %% makes the future ready before the commit. A set to the value of the
    %% watch does not.
    Tx = redwall:create_transaction(Db),
    ?assertNot(redwall:has_watches(Tx)),
    [Same, Other, Clear, Range, Outside] = [redwall:watch(Tx, a) || _ <- lists:seq(1, 5)],
    ?assert(redwall:has_watches(Tx)),
    ?assert(redwall:has_watches(redwall:snapshot(Tx))),
    ok = redwall:set(Tx, a, 1),
    [ok = pending(Future) || Future <- [Same, Other, Clear, Range, Outside]],
    ok = redwall:set(Tx, a, 2),
    ?assertEqual([ok, ok, ok, ok, ok], redwall:wait_for_all([Same, Other, Clear, Range, Outside], [{timeout, 5000}])),
    %% A watch on a write of the transaction has the value of the write.
    Written = redwall:watch(Tx, a),
    ok = redwall:set(Tx, a, 2),
    ok = redwall:clear_range(Tx, b, z),
    ok = pending(Written),
    ok = redwall:clear_range(Tx, a, b),
    ?assertEqual(ok, redwall:wait(Written, [{timeout, 5000}])),
    Gone = redwall:watch(Tx, a),
    ok = redwall:clear(Tx, a),
    ok = pending(Gone),
    ok = redwall:set(Tx, a, 5),
    ?assertEqual(ok, redwall:wait(Gone, [{timeout, 5000}])),
    %% A reset gives the error 1025 to a watch that waits for the commit,
    %% and so does a cancel of the transaction.
    Reset = redwall:watch(Tx, a),
    ok = redwall:reset(Tx),
    ?assertNot(redwall:has_watches(Tx)),
    ?assertError({redwall_error, 1025}, redwall:wait(Reset, [{timeout, 5000}])),
    ?assertEqual({redwall_error, 1025}, redwall:get_error(Reset)),
    Cancelled = redwall:watch(Tx, a),
    ok = redwall:cancel(Tx),
    ?assertError({redwall_error, 1025}, redwall:wait(Cancelled, [{timeout, 5000}])),
    %% A failed commit gives its error to the watch, and
    %% `transactional/2' runs the function again.
    Conflict = redwall:create_transaction(Db),
    Failed = redwall:watch(Conflict, a),
    ok = redwall:set(Conflict, b, 1),
    ok = redwall:transactional(Db, fun(T) -> redwall:set(T, a, 6) end),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Conflict))),
    ?assertError({redwall_error, 1020}, redwall:wait(Failed, [{timeout, 5000}])),
    Counter = counters:new(1, []),
    Again = redwall:transactional(Db, fun(T) ->
        Future = redwall:watch(T, a),
        ok = redwall:set(T, b, 2),
        case counters:get(Counter, 1) of
            0 ->
                ok = counters:add(Counter, 1, 1),
                ok = redwall:transactional(Db, fun(T2) -> redwall:set(T2, a, 7) end),
                put_first(Future);
            _ ->
                ok
        end,
        Future
    end),
    ?assertError({redwall_error, 1020}, redwall:wait(take_first(), [{timeout, 5000}])),
    ok = pending(Again),
    %% An exception of the function ends the watch with the error 1025.
    Self = self(),
    ?assertError(
        my_error,
        redwall:transactional(Db, fun(T) ->
            Self ! {future, redwall:watch(T, a)},
            error(my_error)
        end)
    ),
    Abandoned =
        receive
            {future, Future} -> Future
        end,
    ?assertError({redwall_error, 1025}, redwall:wait(Abandoned, [{timeout, 5000}])),
    %% The process that created a transaction ends before the commit.
    {Owner, Monitor} = spawn_monitor(fun() ->
        T = redwall:create_transaction(Db),
        Self ! {future, redwall:watch(T, a, [{to, Self}])}
    end),
    receive
        {'DOWN', Monitor, process, Owner, _} -> ok
    end,
    Orphan =
        receive
            {future, Future2} -> Future2
        end,
    ?assertError({redwall_error, 1025}, redwall:wait(Orphan, [{timeout, 5000}])),
    %% A database with at most 2 watches.
    Small = redwall:open(Servers#{max_watches => 2}),
    First = redwall:watch(Small, a),
    Second = redwall:watch(Small, a),
    ?assertError({redwall_error, 1032}, redwall:watch(Small, a)),
    ok = redwall:cancel(Second),
    Third = redwall:watch(Small, a),
    ?assertError({redwall_error, 1032}, redwall:watch(Small, a)),
    ok = redwall:transactional(Db, fun(T) -> redwall:set(T, a, 8) end),
    ?assertEqual([ok, ok], redwall:wait_for_all([First, Third], [{timeout, 5000}])),
    %% The two ready futures do not count.
    ok = redwall:cancel(redwall:watch(Small, a)),
    ok = redwall:cancel(redwall:watch(Small, a)).

%% One message carries the future of the first attempt out of the
%% function of `transactional/2'.
put_first(Future) ->
    self() ! {first_attempt, Future},
    ok.

take_first() ->
    receive
        {first_attempt, Future} -> Future
    after 0 -> error(no_first_attempt)
    end.

%% The functions for the future of a watch.
watch_futures(Db) ->
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
    %% A cancelled future receives no message and has the error 1101.
    Cancelled = {redwall_future, MsgRef, {Watcher, _Status, _Count}} = redwall:watch(Db, a),
    Monitor = monitor(process, Watcher),
    ?assertEqual({redwall_error, 2015}, redwall:get_error(Cancelled)),
    ok = redwall:cancel(Cancelled, [{flush, true}]),
    receive
        {'DOWN', Monitor, process, Watcher, _} -> ok
    after 5000 -> error(watcher_alive)
    end,
    ?assert(redwall:is_ready(Cancelled)),
    ?assertError({redwall_error, 1101}, redwall:wait(Cancelled)),
    %% The option `to' names the process that receives the message.
    Self = self(),
    Receiver = spawn_link(fun() ->
        receive
            {Ref, ready} -> Self ! {received, Ref}
        end
    end),
    {redwall_future, ToRef, _} = To = redwall:watch(Db, a, [{to, Receiver}]),
    %% `wait_for_any/2' returns a future that is ready.
    Other = redwall:watch(Db, b),
    Mine = redwall:watch(Db, a),
    ?assertError({timeout, _}, redwall:wait_for_any([Other, Mine], [{timeout, 100}])),
    ?assertError({timeout, _}, redwall:wait(Mine, [{timeout, 100}])),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 2) end),
    ?assertEqual(Mine, redwall:wait_for_any([Other, Mine], [{timeout, 5000}])),
    ?assertEqual(Mine, redwall:wait_for_any([Other, Mine])),
    ?assertEqual(ok, redwall:get(Mine)),
    ?assertEqual(ok, redwall:get_error(Mine)),
    ?assertEqual(ok, redwall:block_until_ready(Mine)),
    receive
        {received, ToRef} -> ?assertEqual(ok, redwall:get(To))
    after 5000 -> error(no_message)
    end,
    receive
        {MsgRef, ready} -> error(cancelled_future_ready)
    after 0 -> ok
    end,
    %% A value that is not a future.
    ?assertEqual(value, redwall:wait(value)),
    ?assertEqual(value, redwall:get(value)),
    ?assert(redwall:is_ready(value)),
    ?assertEqual([ok, value], redwall:wait_for_all([Mine, value])),
    %% A watch ends when the process that receives its message ends.
    {Pid, PidMonitor} = spawn_monitor(fun() ->
        Self ! {future, redwall:watch(Db, b)},
        receive
            stop -> ok
        end
    end),
    {redwall_future, _, {Ending, _, _}} =
        Ended =
        receive
            {future, Future} -> Future
        end,
    EndingMonitor = monitor(process, Ending),
    Pid ! stop,
    receive
        {'DOWN', PidMonitor, process, Pid, _} -> ok
    end,
    receive
        {'DOWN', EndingMonitor, process, Ending, _} -> ok
    after 5000 -> error(watcher_alive)
    end,
    ?assertEqual({redwall_error, 1101}, redwall:get_error(Ended)),
    ok = redwall:cancel(Other).

%% Reset, cancel and the errors that `on_error/2' does not accept.
lifecycle(Db) ->
    Tx = redwall:create_transaction(Db),
    ok = redwall:set(Tx, a, 1),
    ok = redwall:reset(Tx),
    ?assert(redwall:is_read_only(Tx)),
    ?assertEqual(not_found, redwall:wait(redwall:get(Tx, a))),
    ok = redwall:cancel(Tx),
    ?assertError({redwall_error, 1025}, redwall:wait(redwall:get(Tx, a))),
    ?assertError({redwall_error, 1025}, redwall:set(Tx, a, 1)),
    %% `on_error/2' raises a code that is not a reason to run again.
    ?assertError({redwall_error, 1025}, redwall:wait(redwall:on_error(Tx, 1025))),
    ?assertError({redwall_error, 2004}, redwall:wait(redwall:on_error(Tx, {redwall_error, 2004}))),
    %% `on_error/2' resets the transaction for a conflict.
    Tx2 = redwall:create_transaction(Db),
    ok = redwall:set(Tx2, a, 1),
    ok = redwall:wait(redwall:on_error(Tx2, 1020)),
    ?assert(redwall:is_read_only(Tx2)),
    %% An exception of the function that is not an error of redwall leaves
    %% `transactional/2', and the transaction is not committed.
    ?assertError(
        my_error,
        redwall:transactional(Db, fun(T) ->
            redwall:set(T, a, 1),
            error(my_error)
        end)
    ),
    ?assertEqual(not_found, redwall:transactional(Db, fun(T) -> redwall:wait(redwall:get(T, a)) end)).

%% The StorageServer has an MVCC window of 20 versions. A transaction with
%% an old read version has the error 1007 for a read, and `transactional/2'
%% runs the function again with a new read version.
too_old(Db = {redwall_database, #{storage := Storage}}) ->
    Tx = redwall:create_transaction(Db),
    Old = redwall:wait(redwall:get_read_version(Tx)),
    [ok = redwall:transactional(Db, fun(T) -> redwall:set(T, x, N) end) || N <- lists:seq(1, 40)],
    %% A read at a new read version returns when the StorageServer has
    %% applied the 40 records.
    ?assertEqual(40, redwall:transactional(Db, fun(T) -> redwall:wait(redwall:get(T, x)) end)),
    %% The StorageServer publishes the version of a record before it raises
    %% its oldest version, in one callback. A direct read between the two
    %% at the old read version returns the value of that version. The
    %% answer to `info/1' comes after the callback.
    _ = redwall_storage:info(Storage),
    ?assertError({redwall_error, 1007}, redwall:wait(redwall:get(Tx, x))),
    ?assertError({redwall_error, 1007}, redwall:get_range(Tx, a, z)),
    Count = counters:new(1, []),
    ?assertEqual(
        40,
        redwall:transactional(Db, fun(T) ->
            counters:add(Count, 1, 1),
            _ = counters:get(Count, 1) =:= 1 andalso redwall:set_read_version(T, Old),
            redwall:wait(redwall:get(T, x))
        end)
    ),
    ?assertEqual(2, counters:get(Count, 1)).

%% Three StorageServers. A read has the same result with direct reads and
%% with reads by message. The reads continue after the stop of two of the
%% three StorageServers, and fail with 1037 after the stop of the third.
replicas({redwall_database, Servers = #{storage := First}}) ->
    Options = #{coordinators => coordinators(First), poll_ms => 5, mvcc_window => 20},
    {ok, Second} = redwall_storage:start(Options),
    {ok, Third} = redwall_storage:start(Options),
    Direct = redwall:open(Servers#{storage := [First, Second, Third]}),
    Message = redwall:open(Servers#{storage := fun() -> [First, Second, Third] end, direct => false}),
    Read = fun(Db) -> redwall:transactional(Db, fun(Tx) -> {redwall:wait(redwall:get(Tx, a)), redwall:get_range(Tx, a, z)} end) end,
    %% Several transactions, so that the reads start at each of the three.
    lists:foreach(
        fun(N) ->
            ok = redwall:transactional(Direct, fun(Tx) -> redwall:set(Tx, a, N) end),
            ?assertEqual({N, [{a, N}]}, Read(Direct)),
            ?assertEqual({N, [{a, N}]}, Read(Message))
        end,
        lists:seq(1, 6)
    ),
    ok = redwall_storage:stop(First),
    ok = redwall_storage:stop(Third),
    lists:foreach(
        fun(N) ->
            ok = redwall:transactional(Direct, fun(Tx) -> redwall:set(Tx, a, N) end),
            ?assertEqual({N, [{a, N}]}, Read(Direct)),
            ?assertEqual({N, [{a, N}]}, Read(Message))
        end,
        lists:seq(7, 12)
    ),
    ok = redwall_storage:stop(Second),
    Tx = redwall:create_transaction(Direct),
    ?assertError({redwall_error, 1037}, redwall:wait(redwall:get(Tx, a))),
    ?assertError({redwall_error, 1037}, redwall:wait(redwall:get(redwall:create_transaction(Message), a))),
    %% A database without a StorageServer.
    None = redwall:open(Servers#{storage := fun() -> [] end}),
    ?assertError({redwall_error, 1037}, redwall:wait(redwall:get(redwall:create_transaction(None), a))).

%% A second StorageServer that does not apply records: its coordinated
%% state has no epoch. A read does not wait for it when the first
%% StorageServer has the read version. With the second StorageServer
%% alone, the read has the error 1009 after 5 seconds.
replica_behind({redwall_database, Servers = #{storage := First}}) ->
    {ok, Empty} = redwall_cstate_local:start(#{}),
    {ok, Behind} = redwall_storage:start(#{coordinators => {local, Empty}, poll_ms => 5}),
    Db = redwall:open(Servers#{storage := [First, Behind]}),
    Message = redwall:open(Servers#{storage := [Behind, First], direct => false}),
    lists:foreach(
        fun(N) ->
            ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, N) end),
            ?assertEqual(N, redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, a)) end))
        end,
        lists:seq(1, 4)
    ),
    %% By message, each read has the result of the first StorageServer without a
    %% wait for the StorageServer that is behind. The read versions differ, so
    %% reads start at each of the two.
    lists:foreach(
        fun(N) ->
            ok = redwall:transactional(Message, fun(Tx) -> redwall:set(Tx, a, N) end),
            {Time, Value} = timer:tc(fun() -> redwall:transactional(Message, fun(Tx) -> redwall:wait(redwall:get(Tx, a)) end) end),
            ?assertEqual(N, Value),
            ?assert(Time < 1000000)
        end,
        lists:seq(5, 16)
    ),
    Alone = redwall:open(Servers#{storage := Behind}),
    Tx = redwall:create_transaction(Alone),
    ok = redwall:set_read_version(Tx, redwall:transactional(Db, fun(T) -> redwall:wait(redwall:get_read_version(T)) end)),
    ?assertError({redwall_error, 1009}, redwall:wait(redwall:get(Tx, a))).

%% The node keeps the handle of a StorageServer for every transaction. A
%% transaction reads from a StorageServer that does not answer a message.
%% After a kill, the reads use the StorageServer that replaces it, under
%% another pid and under the same registered name. The handles of the
%% StorageServers that have stopped are removed.
kept_handles({redwall_database, Servers = #{storage := First}}) ->
    Name = redwall_tests_kept_handles,
    Options = #{coordinators => coordinators(First), poll_ms => 5, mvcc_window => 20, name => Name},
    Key = {redwall_storage, handles},
    Kept = fun() -> maps:keys(persistent_term:get(Key, #{})) end,
    Kill = fun(Pid) ->
        Monitor = monitor(process, Pid),
        true = exit(Pid, kill),
        receive
            {'DOWN', Monitor, process, Pid, _} -> ok
        end
    end,
    Read = fun(Db) -> redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, a)) end) end,
    ByName = redwall:open(Servers#{storage := Name}),
    lists:foreach(
        fun(N) ->
            {ok, Storage} = redwall_storage:start(Options),
            ByPid = redwall:open(Servers#{storage := Storage}),
            ok = redwall:transactional(ByPid, fun(Tx) -> redwall:set(Tx, a, N) end),
            %% The read of the new handle removes the handle of the
            %% StorageServer of the previous round.
            ?assertEqual(N, Read(ByName)),
            {ok, _} = redwall_storage:kept_handle(Storage),
            ?assert(lists:member(Storage, Kept())),
            ?assertEqual([], [Pid || Pid <- Kept(), not is_process_alive(Pid)]),
            Version = redwall:transactional(ByPid, fun(Tx) -> redwall:wait(redwall:get_read_version(Tx)) end),
            ok = await_version(Storage, Version),
            ok = sys:suspend(Storage),
            lists:foreach(
                fun(Db) ->
                    Tx = redwall:create_transaction(Db),
                    ok = redwall:set_read_version(Tx, Version),
                    ?assertEqual(N, redwall:wait(redwall:get(Tx, a)))
                end,
                [ByName, ByPid]
            ),
            ok = Kill(Storage),
            Tx = redwall:create_transaction(ByPid),
            ok = redwall:set_read_version(Tx, Version),
            ?assertError({redwall_error, 1037}, redwall:wait(redwall:get(Tx, a))),
            ?assertNot(lists:member(Storage, Kept())),
            %% An even round writes the handle again, as if no client had
            %% read after the kill. The next round then removes it.
            case N rem 2 of
                0 -> ok = persistent_term:put(Key, (persistent_term:get(Key))#{Storage => #{}});
                1 -> ok
            end
        end,
        lists:seq(1, 6)
    ).

await_version(Storage, Version) ->
    case redwall_storage:info(Storage) of
        #{version := Applied} when Applied >= Version ->
            ok;
        _ ->
            timer:sleep(1),
            await_version(Storage, Version)
    end.

%% The coordinators of a StorageServer.
coordinators(Storage) ->
    element(2, sys:get_state(Storage)).

%% The options `retry_delay_ms' and `max_retry_delay_ms' of `open/1' set
%% the first backoff and the highest backoff of `on_error/2'. The test
%% needs no cluster, because `on_error/2' sends no message.
retry_delay_test() ->
    Elapsed = fun(Options, Errors) ->
        Db = redwall:open(Options#{proxy => self(), storage => self()}),
        Tx = redwall:create_transaction(Db),
        Start = erlang:monotonic_time(millisecond),
        [ok = redwall:wait(redwall:on_error(Tx, 1020)) || _ <- lists:seq(1, Errors)],
        erlang:monotonic_time(millisecond) - Start
    end,
    %% Without a backoff, 50 errors take no wait.
    ?assert(Elapsed(#{retry_delay_ms => 0}, 50) < 50),
    %% The backoff starts at 1 ms and stays at or below 2 ms. With the
    %% default of 100 ms for the highest backoff, 30 errors wait for more
    %% than 1 s.
    ?assert(Elapsed(#{retry_delay_ms => 1, max_retry_delay_ms => 2}, 30) < 150),
    %% The default of the first backoff is 1 ms. 10 errors have backoffs of
    %% 1 ms to 100 ms, 327 ms in total, and the client waits for a random part of each.
    Default = Elapsed(#{}, 10),
    ?assert(Default > 20, Default).

%% A profile is a set of client options. `open/1' takes the options of the
%% profile, and an option of `open/1' replaces the option of the profile.
profile_test() ->
    ?assertEqual(#{direct => true, retry_delay_ms => 1, max_retry_delay_ms => 100}, redwall:profile(default)),
    Servers = #{proxy => self(), storage => self()},
    %% A database also has the counter of its watches.
    Open = fun(Map) ->
        {redwall_database, Opened = #{watch_count := _}} = redwall:open(Map),
        maps:remove(watch_count, Opened)
    end,
    ?assertEqual(maps:merge(redwall:profile(default), Servers), Open(Servers)),
    ?assertEqual(maps:merge(redwall:profile(default), Servers), Open(Servers#{profile => default})),
    Options = Open(Servers#{profile => default, retry_delay_ms => 3, direct => false}),
    ?assertEqual(#{proxy => self(), storage => self(), direct => false, retry_delay_ms => 3, max_retry_delay_ms => 100}, Options),
    ?assertError(function_clause, redwall:open(Servers#{profile => unknown})),
    %% With the profile `default', 30 errors wait for at most 100 ms each, and
    %% for a random part of it.
    Tx = redwall:create_transaction(redwall:open(Servers)),
    Start = erlang:monotonic_time(millisecond),
    [ok = redwall:wait(redwall:on_error(Tx, 1020)) || _ <- lists:seq(1, 30)],
    ?assert(erlang:monotonic_time(millisecond) - Start < 3100).

%% A process in the place of the Proxy for a test. It sends each request
%% to the Proxy `Real'. `Plan' is a function of the number of the commit:
%%
%% <ul>
%% <li>`forward': the client receives the answer of the Proxy.</li>
%% <li>`commit_and_stop': the Proxy commits the transaction, and this
%%   process stops without an answer. The client has an unknown
%%   result for a committed transaction.</li>
%% <li>`stop': this process stops before it sends the commit. The client
%%   has an unknown result for a transaction that is not committed.</li>
%% </ul>
relay(Real, Counter, Plan) ->
    receive
        {'$gen_call', From, {commit, Transaction}} ->
            case Plan(ets:update_counter(Counter, commits, 1, {commits, 0})) of
                forward ->
                    gen_server:reply(From, gen_server:call(Real, {commit, Transaction})),
                    relay(Real, Counter, Plan);
                commit_and_stop ->
                    {ok, _LSN, _Index} = gen_server:call(Real, {commit, Transaction}),
                    exit(stopped);
                stop ->
                    exit(stopped)
            end;
        {'$gen_call', From, Request} ->
            gen_server:reply(From, gen_server:call(Real, Request)),
            relay(Real, Counter, Plan);
        {'$gen_cast', Message} ->
            gen_server:cast(Real, Message),
            relay(Real, Counter, Plan)
    end.

%% A database whose Proxy is a `relay/3' process. A new process takes the
%% place of a stopped one.
relayed({redwall_database, Servers = #{proxy := Real}}, Counter, Plan, Options) ->
    Proxy = fun() ->
        case ets:lookup(Counter, relay) of
            [{relay, Pid}] when is_pid(Pid) ->
                case is_process_alive(Pid) of
                    true ->
                        Pid;
                    false ->
                        New = spawn(fun() -> relay(Real, Counter, Plan) end),
                        true = ets:insert(Counter, {relay, New}),
                        New
                end;
            [] ->
                New = spawn(fun() -> relay(Real, Counter, Plan) end),
                true = ets:insert(Counter, {relay, New}),
                New
        end
    end,
    redwall:open(maps:merge(Servers#{proxy => Proxy, retry_delay_ms => 1, max_retry_delay_ms => 5}, Options)).

%% A transaction with an idempotency id is applied once when its commit
%% has no answer. Without the id, `transactional/2' applies a committed
%% transaction a second time.
idempotency(Db = {redwall_database, #{proxy := Real}}) ->
    Counter = ets:new(counter, [public]),
    %% 2 commits in 7 are committed without an answer, and 1 commit in 7
    %% is not sent. The commits that determine a result are counted too.
    Plan = fun(N) ->
        case N rem 7 of
            1 -> commit_and_stop;
            4 -> commit_and_stop;
            5 -> stop;
            _ -> forward
        end
    end,
    Increment = fun(D, Key) ->
        redwall:transactional(D, fun(Tx) ->
            Value =
                case redwall:wait(redwall:get(Tx, Key)) of
                    not_found -> 0;
                    Found -> Found
                end,
            ok = redwall:set(Tx, Key, Value + 1),
            Value + 1
        end)
    end,
    Read = fun(Key) -> redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, Key)) end) end,
    %% Without an id, a committed transaction runs again.
    Plain = relayed(Db, Counter, Plan, #{}),
    _ = [Increment(Plain, plain) || _ <- lists:seq(1, 100)],
    ?assert(Read(plain) > 110, Read(plain)),
    %% With an id for every transaction of the database.
    Safe = relayed(Db, Counter, Plan, #{automatic_idempotency => true}),
    Results = [Increment(Safe, safe) || _ <- lists:seq(1, 200)],
    ?assertEqual(lists:seq(1, 200), Results),
    ?assertEqual(200, Read(safe)),
    %% With the option of a transaction.
    lists:foreach(
        fun(N) ->
            Tx = redwall:create_transaction(Plain),
            ok = redwall:set_option(Tx, automatic_idempotency),
            Retry = fun Attempt() ->
                try
                    Value =
                        case redwall:wait(redwall:get(Tx, option)) of
                            not_found -> 0;
                            Found -> Found
                        end,
                    ok = redwall:set(Tx, option, Value + 1),
                    ok = redwall:wait(redwall:commit(Tx))
                catch
                    error:{redwall_error, Code} ->
                        ok = redwall:wait(redwall:on_error(Tx, Code)),
                        Attempt()
                end
            end,
            ok = Retry(),
            %% The commit version of a transaction whose commit had no
            %% answer is the commit version of its record.
            ?assert(redwall:get_committed_version(Tx) > 0),
            ?assertEqual(N, Read(option))
        end,
        lists:seq(1, 50)
    ),
    %% A transaction without a read gets a read version at its commit.
    %% The versions of the test are below the MVCC window of the Resolver,
    %% so the test only checks the write.
    ok = redwall:transactional(Safe, fun(Tx) -> redwall:set(Tx, blind, 1) end),
    ?assertEqual(1, Read(blind)),
    %% The Proxy clears the records of the ids with its batches.
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, flush, 1) end),
    Records = redwall:transactional(Db, fun(Tx) ->
        redwall:get_range(Tx, redwall_idempotency:key({0, 0}), redwall_idempotency:key({1 bsl 62, 0}))
    end),
    ?assert(length(Records) < 5, Records),
    %% The mutation `set_versionstamp' sets a key to the commit version
    %% and the index of its transaction.
    {ok, LSN, Index} = redwall_epoch:commit_with_index(Real, #{mutations => [{set_versionstamp, stamp}, {set, other, 1}]}, 5000),
    ?assertEqual({LSN, Index}, Read(stamp)),
    %% The records below the time of the key `idmp_expired' can be
    %% removed. A commit without an answer and without a record then has
    %% a result that cannot be determined.
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, redwall_idempotency:expired_key(), 1 bsl 60) end),
    Stop = relayed(Db, ets:new(counter, [public]), fun(1) -> stop; (_) -> forward end, #{automatic_idempotency => true}),
    ?assertError({redwall_error, 1022}, Increment(Stop, fatal)),
    ?assertEqual(not_found, Read(fatal)),
    %% A commit without an answer and with a record is committed.
    Committed = relayed(Db, ets:new(counter, [public]), fun(1) -> commit_and_stop; (_) -> forward end, #{automatic_idempotency => true}),
    ?assertEqual(1, Increment(Committed, old_record)),
    ?assertEqual(1, Read(old_record)).

%% The key range of a prefix, for a list and for a binary.
key_range_test() ->
    ?assertEqual({[a], [a | <<>>]}, redwall_key:range([a])),
    ?assertEqual({[a, 1], [a, 1 | <<>>]}, redwall_key:range([a, 1])),
    ?assertEqual({[], <<>>}, redwall_key:range([])),
    ?assertEqual({<<"ab">>, <<"ac">>}, redwall_key:range(<<"ab">>)),
    ?assertEqual({<<1, 255, 255>>, <<2>>}, redwall_key:range(<<1, 255, 255>>)),
    ?assertError(badarg, redwall_key:range(<<255, 255>>)),
    ?assertError(badarg, redwall_key:range(<<>>)),
    ?assertError(badarg, redwall_key:range({a})),
    ?assertError(badarg, redwall_key:range([a | b])),
    %% The lists with a prefix are the lists of its range, for elements
    %% of every type.
    Elements = [-1, 0, 2.5, a, zz, {t, 1}, #{m => 1}, [], [n], "s", <<>>, <<"b">>, <<255, 255>>],
    Keys = [[P] || P <- Elements] ++ [[P, E] || P <- Elements, E <- Elements] ++ [[P, E, x] || P <- [a, {t, 1}], E <- Elements],
    lists:foreach(
        fun(Prefix) ->
            {Begin, End} = redwall_key:range(Prefix),
            ?assertEqual(
                lists:sort([Key || Key <- Keys, lists:prefix(Prefix, Key)]),
                lists:sort([Key || Key <- Keys, Key >= Begin, Key < End]),
                Prefix
            )
        end,
        [[]] ++ [[P] || P <- Elements] ++ [[a, E] || E <- Elements]
    ),
    %% A tuple, which is the form of a key of redwall itself, is below
    %% every list and every binary.
    ?assert(redwall_idempotency:key({1 bsl 62, 0}) < []),
    ?assert(redwall_idempotency:key({1 bsl 62, 0}) < <<>>).

%% The keys of a database with the option `keys', and the functions for a
%% prefix.
keys(Db = {redwall_database, Servers}) ->
    Lists = redwall:open(Servers#{keys => list, automatic_idempotency => true}),
    Binaries = redwall:open(Servers#{keys => binary}),
    ?assertError(badarg, redwall:open(Servers#{keys => tuple})),
    ok = redwall:transactional(Lists, fun(Tx) ->
        [ok = redwall:set(Tx, Key, Key) || Key <- [[users], [users, 1], [users, 1, name], [users, 2], [users, 10], [userz], [orders, 7], []]],
        ok
    end),
    ok = redwall:transactional(Binaries, fun(Tx) ->
        [ok = redwall:set(Tx, Key, Key) || Key <- [<<"a">>, <<"ab">>, <<"ab", 0>>, <<"ab", 255>>, <<"ac">>, <<"b">>]],
        ok
    end),
    %% A key of the test database without the option is any term.
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, {tuple, key}, 1) end),
    Keys = fun(D, Prefix) -> [Key || {Key, _Value} <- redwall:transactional(D, fun(Tx) -> redwall:get_range_startswith(Tx, Prefix) end)] end,
    ?assertEqual([[users], [users, 1], [users, 1, name], [users, 2], [users, 10]], Keys(Lists, [users])),
    ?assertEqual([[users, 1], [users, 1, name]], Keys(Lists, [users, 1])),
    ?assertEqual([[orders, 7]], Keys(Lists, [orders])),
    ?assertEqual([], Keys(Lists, [none])),
    %% Every list. The keys of the idempotency ids are tuples, which are
    %% not in the range.
    ?assertEqual([[], [orders, 7], [users], [users, 1], [users, 1, name], [users, 2], [users, 10], [userz]], Keys(Lists, [])),
    ?assertEqual([<<"ab">>, <<"ab", 0>>, <<"ab", 255>>], Keys(Binaries, <<"ab">>)),
    ?assertEqual([<<"a">>, <<"ab">>, <<"ab", 0>>, <<"ab", 255>>, <<"ac">>], Keys(Binaries, <<"a">>)),
    %% A clear of a prefix, and a read of the writes of the transaction.
    ?assertEqual(
        [[users], [users, 2], [users, 3], [users, 10]],
        redwall:transactional(Lists, fun(Tx) ->
            ok = redwall:clear_range_startswith(Tx, [users, 1]),
            ok = redwall:set(Tx, [users, 3], new),
            [Key || {Key, _} <- redwall:get_range_startswith(Tx, [users])]
        end)
    ),
    ?assertEqual([[users], [users, 2], [users, 3], [users, 10]], Keys(Lists, [users])),
    ok = redwall:transactional(Binaries, fun(Tx) -> redwall:clear_range_startswith(Tx, <<"ab">>) end),
    ?assertEqual([<<"a">>, <<"ac">>], Keys(Binaries, <<"a">>)),
    %% A function with a key of another kind raises `badarg'.
    Tx1 = redwall:create_transaction(Lists),
    Tx2 = redwall:create_transaction(Binaries),
    [
        begin
            ?assertError(badarg, redwall:set(Tx, Bad, 1)),
            ?assertError(badarg, redwall:wait(redwall:get(Tx, Bad))),
            ?assertError(badarg, redwall:clear(Tx, Bad)),
            ?assertError(badarg, redwall:get_range(Tx, Bad, Good)),
            ?assertError(badarg, redwall:get_range(Tx, Good, Bad)),
            ?assertError(badarg, redwall:clear_range(Tx, Bad, Good)),
            ?assertError(badarg, redwall:select(Tx, Bad, Good, [{'_', [], ['$_']}])),
            ?assertError(badarg, redwall:add_read_conflict_key(Tx, Bad)),
            ?assertError(badarg, redwall:add_read_conflict_range(Tx, Good, Bad))
        end
     || {Tx, Good, Bads} <- [{Tx1, [a], [{a}, a, 1, <<"a">>, #{}]}, {Tx2, <<"a">>, [{a}, a, 1, [a], #{}]}], Bad <- Bads
    ],
    ?assertError(badarg, redwall:set(Tx1, [improper | list], 1)),
    ?assertEqual(true, redwall:is_read_only(Tx1)).

%% Two keys that are equal and not identical are one key, as in an ETS
%% table of the type `ordered_set': an integer and a float with the same
%% value, also as a part of a key.
equal_keys(Db) ->
    Run = fun(Fun) -> redwall:transactional(Db, Fun) end,
    lists:foreach(
        fun({Int, Float}) ->
            ok = Run(fun(Tx) -> redwall:set(Tx, Int, int) end),
            ?assertEqual(int, Run(fun(Tx) -> redwall:wait(redwall:get(Tx, Float)) end)),
            %% A write of the one replaces the other, and a read returns
            %% the key of the last write.
            ok = Run(fun(Tx) -> redwall:set(Tx, Float, float) end),
            ?assertEqual(float, Run(fun(Tx) -> redwall:wait(redwall:get(Tx, Int)) end)),
            ?assertEqual([{Float, float}], Run(fun(Tx) -> redwall:get_range(Tx, Int, [Int, after_it]) end)),
            ?assert(element(1, hd(Run(fun(Tx) -> redwall:get_range(Tx, Int, [Int, after_it]) end))) =:= Float),
            %% In one transaction.
            ?assertEqual(
                {int, [{Int, int}]},
                Run(fun(Tx) ->
                    ok = redwall:set(Tx, Int, int),
                    {redwall:wait(redwall:get(Tx, Float)), redwall:get_range(Tx, Float, [Float, after_it])}
                end)
            ),
            %% A read of the one conflicts with a write of the other.
            Tx1 = redwall:create_transaction(Db),
            ?assertEqual(int, redwall:wait(redwall:get(Tx1, Int))),
            ok = redwall:set(Tx1, other, 1),
            ok = Run(fun(Tx) -> redwall:set(Tx, Float, float) end),
            ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx1))),
            %% A read of the one conflicts with a clear of the other, and
            %% a clear of the one clears the other.
            Tx2 = redwall:create_transaction(Db),
            ?assertEqual(float, redwall:wait(redwall:get(Tx2, Float))),
            ok = redwall:set(Tx2, other, 2),
            ok = Run(fun(Tx) -> redwall:clear(Tx, Int) end),
            ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx2))),
            ?assertEqual(not_found, Run(fun(Tx) -> redwall:wait(redwall:get(Tx, Float)) end)),
            %% Several versions of the key in the MVCC window, with both
            %% terms.
            lists:foreach(
                fun(N) ->
                    Key = lists:nth(N rem 2 + 1, [Int, Float]),
                    ok = Run(fun(Tx) -> redwall:set(Tx, Key, N) end),
                    ?assertEqual(N, Run(fun(Tx) -> redwall:wait(redwall:get(Tx, Int)) end))
                end,
                lists:seq(1, 40)
            ),
            ok = Run(fun(Tx) -> redwall:clear_range(Tx, Float, [Float, after_it]) end),
            ?assertEqual(not_found, Run(fun(Tx) -> redwall:wait(redwall:get(Tx, Int)) end))
        end,
        [{[n, 1], [n, 1.0]}, {[n, {t, 2}], [n, {t, 2.0}]}, {[n, [3, x]], [n, [3.0, x]]}]
    ),
    %% The process of the epoch has not stopped.
    ?assertEqual(not_found, Run(fun(Tx) -> redwall:wait(redwall:get(Tx, [n, 1])) end)).

%% `get_range/4' with the options `limit' and `reverse', for a read from
%% the ETS tables and for a read by message.
range_options(Db = {redwall_database, Servers}) ->
    Message = {redwall_database, Servers#{direct => false}},
    ok = redwall:transactional(Db, fun(Tx) -> [redwall:set(Tx, [k, I], I) || I <- lists:seq(1, 9)], ok end),
    Read = fun(D, Begin, End, Options) -> redwall:transactional(D, fun(Tx) -> redwall:get_range(Tx, Begin, End, Options) end) end,
    lists:foreach(
        fun(D) ->
            ?assertEqual([{[k, I], I} || I <- lists:seq(2, 6)], Read(D, [k, 2], [k, 7], [])),
            ?assertEqual([{[k, 2], 2}, {[k, 3], 3}], Read(D, [k, 2], [k, 7], [{limit, 2}])),
            ?assertEqual([{[k, I], I} || I <- [6, 5, 4, 3, 2]], Read(D, [k, 2], [k, 7], [{reverse, true}])),
            ?assertEqual([{[k, 6], 6}, {[k, 5], 5}], Read(D, [k, 2], [k, 7], [{reverse, true}, {limit, 2}])),
            %% An integer other than 0 is `true', and a limit of 0 is no
            %% limit, as in erlfdb.
            ?assertEqual([{[k, 6], 6}], Read(D, [k, 2], [k, 7], [{reverse, 1}, {limit, 1}])),
            ?assertEqual([{[k, 2], 2}], Read(D, [k, 2], [k, 7], [{reverse, 0}, {limit, 1}])),
            ?assertEqual(5, length(Read(D, [k, 2], [k, 7], [{limit, 0}]))),
            %% A limit above the number of keys, an empty range, and the
            %% options of erlfdb that redwall ignores.
            ?assertEqual(5, length(Read(D, [k, 2], [k, 7], [{limit, 100}, {streaming_mode, want_all}, {target_bytes, 10}]))),
            ?assertEqual([], Read(D, [k, 7], [k, 2], [{limit, 3}])),
            ?assertEqual([], Read(D, [x], [y], [{reverse, true}])),
            ?assertError(badarg, Read(D, [k, 2], [k, 7], [{limit, -1}]))
        end,
        [Db, Message]
    ),
    %% The sets and the clears of the transaction, with a limit. The
    %% transaction clears the keys 3 to 6 and sets the keys 4 and 10.
    lists:foreach(
        fun(D) ->
            {Forward, Backward, All} = redwall:transactional(D, fun(Tx) ->
                ok = redwall:clear_range(Tx, [k, 3], [k, 7]),
                ok = redwall:set(Tx, [k, 4], own),
                ok = redwall:set(Tx, [k, 10], own),
                Result = {
                    redwall:get_range(Tx, [k, 1], [k, 99], [{limit, 4}]),
                    redwall:get_range(Tx, [k, 1], [k, 99], [{limit, 4}, {reverse, true}]),
                    redwall:get_range(Tx, [k, 1], [k, 99], [{reverse, true}])
                },
                ok = redwall:reset(Tx),
                Result
            end),
            Expected = [{[k, 1], 1}, {[k, 2], 2}, {[k, 4], own}, {[k, 7], 7}, {[k, 8], 8}, {[k, 9], 9}, {[k, 10], own}],
            ?assertEqual(lists:sublist(Expected, 4), Forward),
            ?assertEqual(lists:sublist(lists:reverse(Expected), 4), Backward),
            ?assertEqual(lists:reverse(Expected), All)
        end,
        [Db, Message]
    ).

%% Random ranges, limits, orders and key selectors, in transactions with
%% random sets and clears of their own. The expected result is from a
%% model of the keys.
range_options_random({redwall_database, Servers}) ->
    Db = redwall:open(Servers#{keys => list}),
    Message = redwall:open(Servers#{keys => list, direct => false}),
    rand:seed(exsss, {1, 2, 3}),
    Key = fun() -> [k, rand:uniform(60)] end,
    lists:foreach(
        fun(Round) ->
            D =
                case Round rem 2 of
                    0 -> Db;
                    1 -> Message
                end,
            %% The stored keys of the round.
            Stored = maps:from_list([{[k, I], Round} || I <- lists:seq(1, 60), rand:uniform(3) =< 2]),
            ok = redwall:transactional(D, fun(Tx) ->
                ok = redwall:clear_range(Tx, [], <<>>),
                maps:foreach(fun(K, V) -> ok = redwall:set(Tx, K, V) end, Stored)
            end),
            redwall:transactional(D, fun(Tx) ->
                %% The sets and the clears of the transaction, in 2 rounds
                %% of 3. The model has the keys that the transaction
                %% reads.
                Model = lists:foldl(
                    fun(_, Acc) ->
                        case rand:uniform(3) of
                            1 ->
                                K = Key(),
                                ok = redwall:set(Tx, K, own),
                                Acc#{K => own};
                            2 ->
                                K = Key(),
                                ok = redwall:clear(Tx, K),
                                maps:remove(K, Acc);
                            3 ->
                                [A, B] = lists:sort([Key(), Key()]),
                                ok = redwall:clear_range(Tx, A, B),
                                maps:filter(fun(K, _) -> K < A orelse K >= B end, Acc)
                        end
                    end,
                    Stored,
                    lists:seq(1, (Round rem 3) * 4)
                ),
                Sorted = lists:sort(maps:to_list(Model)),
                ?assertEqual(Sorted, redwall:get_range(Tx, [], <<>>)),
                lists:foreach(
                    fun(_) ->
                        [Begin, End] = lists:sort([Key(), Key()]),
                        Limit = rand:uniform(12) - 1,
                        Reverse = rand:uniform(2) =:= 1,
                        InRange = [Row || Row = {K, _} <- Sorted, K >= Begin, K < End],
                        Ordered =
                            case Reverse of
                                true -> lists:reverse(InRange);
                                false -> InRange
                            end,
                        Expected =
                            case Limit of
                                0 -> Ordered;
                                _ -> lists:sublist(Ordered, Limit)
                            end,
                        ?assertEqual(Expected, redwall:get_range(Tx, Begin, End, [{limit, Limit}, {reverse, Reverse}]), {Round, Begin, End, Limit, Reverse}),
                        %% A key selector. The key at the offset 0 is the
                        %% last key below the key of the selector, or at
                        %% or below it with `OrEqual'.
                        Selected = Key(),
                        OrEqual = rand:uniform(2) =:= 1,
                        Offset = rand:uniform(9) - 5,
                        Keys = [K || {K, _} <- Sorted],
                        Below = length([K || K <- Keys, K < Selected orelse (OrEqual andalso K == Selected)]),
                        Found =
                            case Below + Offset of
                                Index when Index < 1 -> [];
                                Index when Index > length(Keys) -> <<>>;
                                Index -> lists:nth(Index, Keys)
                            end,
                        ?assertEqual(Found, redwall:wait(redwall:get_key(Tx, {Selected, OrEqual, Offset})), {Round, Selected, OrEqual, Offset, Keys})
                    end,
                    lists:seq(1, 20)
                ),
                ok = redwall:reset(Tx)
            end)
        end,
        lists:seq(1, 60)
    ).

%% `get_key/2' and key selectors as the bounds of `get_range/4'.
key_selectors({redwall_database, Servers}) ->
    Lists = redwall:open(Servers#{keys => list}),
    Binaries = redwall:open(Servers#{keys => binary}),
    Any = redwall:open(Servers),
    ok = redwall:transactional(Lists, fun(Tx) -> [redwall:set(Tx, [users, I], I) || I <- [10, 20, 30]], ok end),
    ok = redwall:transactional(Binaries, fun(Tx) -> [redwall:set(Tx, <<"b", I>>, I) || I <- [1, 2, 3]], ok end),
    Get = fun(D, Selector) -> redwall:transactional(D, fun(Tx) -> redwall:wait(redwall:get_key(Tx, Selector)) end) end,
    %% The four selectors of erlfdb.
    ?assertEqual([users, 10], Get(Lists, redwall_key:last_less_than([users, 20]))),
    ?assertEqual([users, 20], Get(Lists, redwall_key:last_less_or_equal([users, 20]))),
    ?assertEqual([users, 30], Get(Lists, redwall_key:first_greater_than([users, 20]))),
    ?assertEqual([users, 20], Get(Lists, redwall_key:first_greater_or_equal([users, 20]))),
    ?assertEqual([users, 20], Get(Lists, redwall_key:first_greater_or_equal([users, 15]))),
    ?assertEqual([users, 10], Get(Lists, redwall_key:last_less_or_equal([users, 15]))),
    %% An offset, and the form of FoundationDB with `OrEqual'.
    ?assertEqual([users, 30], Get(Lists, {[users, 10], gteq, 2})),
    ?assertEqual([users, 10], Get(Lists, {[users, 30], lteq, -2})),
    ?assertEqual([users, 20], Get(Lists, {[users, 20], true, 0})),
    ?assertEqual([users, 10], Get(Lists, {[users, 20], false, 0})),
    ?assertEqual([users, 30], Get(Lists, {[users, 20], 1, 1})),
    %% The last key with a prefix.
    {_Begin, End} = redwall_key:range([users]),
    ?assertEqual([users, 30], Get(Lists, redwall_key:last_less_than(End))),
    %% A selector before the first key and after the last key gives the
    %% bounds of the kind.
    ?assertEqual([], Get(Lists, redwall_key:last_less_than([users, 10]))),
    ?assertEqual(<<>>, Get(Lists, redwall_key:first_greater_than([users, 30]))),
    ?assertEqual(<<>>, Get(Lists, {[users, 10], gteq, 5})),
    ?assertEqual(<<>>, Get(Binaries, redwall_key:last_less_than(<<"b", 1>>))),
    ?assertEqual(<<255>>, Get(Binaries, redwall_key:first_greater_than(<<"b", 3>>))),
    ?assertEqual(<<"b", 2>>, Get(Binaries, redwall_key:first_greater_than(<<"b", 1>>))),
    %% The sets and the clears of the transaction.
    ?assertEqual(
        {[users, 25], [users, 10]},
        redwall:transactional(Lists, fun(Tx) ->
            ok = redwall:set(Tx, [users, 25], own),
            ok = redwall:clear(Tx, [users, 20]),
            Result = {redwall:wait(redwall:get_key(Tx, redwall_key:first_greater_than([users, 10]))), redwall:wait(redwall:get_key(Tx, redwall_key:last_less_than([users, 25])))},
            ok = redwall:reset(Tx),
            Result
        end)
    ),
    %% A snapshot.
    ?assertEqual([users, 30], redwall:transactional(Lists, fun(Tx) -> redwall:wait(redwall:get_key(redwall:snapshot(Tx), {[users, 20], gt})) end)),
    %% Key selectors as the bounds of a range.
    Range = fun(D, Begin, Finish, Options) -> redwall:transactional(D, fun(Tx) -> redwall:get_range(Tx, Begin, Finish, Options) end) end,
    ?assertEqual([{[users, 20], 20}, {[users, 30], 30}], Range(Lists, {[users, 10], gt}, {[users, 30], gt}, [])),
    ?assertEqual([{[users, 10], 10}], Range(Lists, {[users, 10], gteq}, {[users, 20], gteq}, [])),
    ?assertEqual([{[users, 30], 30}], Range(Lists, {[users, 0], gteq}, {End, gteq}, [{reverse, true}, {limit, 1}])),
    ?assertEqual([{<<"b", 2>>, 2}], Range(Binaries, {<<"b", 1>>, gt}, {<<"b", 3>>, gteq}, [])),
    %% A database with the kind `any' has no key selectors: a tuple is a
    %% key.
    ?assertError({unsupported, key_selector}, Get(Any, {[users, 20], gt})),
    ?assertEqual([], Range(Any, {a, gt}, {b, gt}, [])),
    ?assertError(badarg, Get(Lists, {[users, 20], above})),
    ?assertError(badarg, Get(Lists, {users, gt})).

%% The read conflict range of a read with a limit ends at the last key of
%% the result, and a key selector has a read conflict range between its
%% key and the result.
range_option_conflicts({redwall_database, Servers}) ->
    Db = redwall:open(Servers#{keys => list}),
    ok = redwall:transactional(Db, fun(Tx) -> [redwall:set(Tx, [k, I], I) || I <- [10, 20, 30, 40]], ok end),
    Set = fun(Key) -> redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, Key, other) end) end,
    %% The result of the commit of a transaction that reads with `Read',
    %% after another transaction has set `Key'.
    Outcome = fun(Read, Key) ->
        Tx = redwall:create_transaction(Db),
        _ = Read(Tx),
        ok = Set(Key),
        ok = redwall:set(Tx, [a], 1),
        Result =
            try redwall:wait(redwall:commit(Tx)) of
                ok -> committed
            catch
                error:{redwall_error, 1020} -> conflict
            end,
        %% The keys of the database are the 4 keys again.
        ok = redwall:transactional(Db, fun(Restore) ->
            case Key of
                [k, I] when I =:= 10; I =:= 20; I =:= 30; I =:= 40 -> redwall:set(Restore, Key, I);
                _ -> redwall:clear(Restore, Key)
            end
        end),
        Result
    end,
    Forward = fun(Tx) -> [{[k, 10], _}, {[k, 20], _}] = redwall:get_range(Tx, [k, 0], [k, 99], [{limit, 2}]) end,
    ?assertEqual(committed, Outcome(Forward, [k, 25])),
    ?assertEqual(conflict, Outcome(Forward, [k, 20])),
    ?assertEqual(conflict, Outcome(Forward, [k, 15])),
    ?assertEqual(conflict, Outcome(Forward, [k, 5])),
    Backward = fun(Tx) -> [{[k, 40], _}, {[k, 30], _}] = redwall:get_range(Tx, [k, 0], [k, 99], [{limit, 2}, {reverse, true}]) end,
    ?assertEqual(committed, Outcome(Backward, [k, 25])),
    ?assertEqual(conflict, Outcome(Backward, [k, 30])),
    ?assertEqual(conflict, Outcome(Backward, [k, 50])),
    %% A limit that the result does not reach: the whole range.
    Whole = fun(Tx) -> 4 = length(redwall:get_range(Tx, [k, 0], [k, 99], [{limit, 9}])) end,
    ?assertEqual(conflict, Outcome(Whole, [k, 60])),
    %% The option `snapshot': no conflict.
    Snapshot = fun(Tx) -> 4 = length(redwall:get_range(Tx, [k, 0], [k, 99], [{snapshot, true}])) end,
    ?assertEqual(committed, Outcome(Snapshot, [k, 61])),
    %% A key selector: the keys between the key of the selector and the
    %% result, with both.
    After = fun(Tx) -> [k, 30] = redwall:wait(redwall:get_key(Tx, {[k, 20], gt})) end,
    ?assertEqual(conflict, Outcome(After, [k, 22])),
    ?assertEqual(conflict, Outcome(After, [k, 30])),
    ?assertEqual(committed, Outcome(After, [k, 35])),
    ?assertEqual(committed, Outcome(After, [k, 12])),
    Before = fun(Tx) -> [k, 10] = redwall:wait(redwall:get_key(Tx, {[k, 15], lt})) end,
    ?assertEqual(conflict, Outcome(Before, [k, 13])),
    ?assertEqual(conflict, Outcome(Before, [k, 10])),
    ?assertEqual(committed, Outcome(Before, [k, 16])),
    %% A selector after the last key: the keys up to the bound of the kind.
    Beyond = fun(Tx) -> <<>> = redwall:wait(redwall:get_key(Tx, {[k, 99], gt})) end,
    ?assertEqual(conflict, Outcome(Beyond, [z])),
    %% A snapshot has no read conflict range.
    Quiet = fun(Tx) -> _ = redwall:wait(redwall:get_key(redwall:snapshot(Tx), {[k, 0], gt})) end,
    ?assertEqual(committed, Outcome(Quiet, [k, 1])).

%% Several operations wait at the same time.
futures(Db = {redwall_database, Servers = #{storage := Storage, proxy := Proxy}}) ->
    Message = {redwall_database, Servers#{direct => false}},
    ok = redwall:transactional(Db, fun(Tx) -> lists:foreach(fun(N) -> redwall:set(Tx, N, {value, N}) end, lists:seq(1, 5)) end),
    Tx = redwall:create_transaction(Message),
    %% The operations before the read version use one request to the Proxy.
    ok = sys:suspend(Proxy),
    Version = redwall:get_read_version(Tx),
    First = [redwall:get(Tx, N) || N <- [1, 2, 9]],
    Range = redwall:get_range(Tx, 1, 4, [{wait, false}]),
    ?assertEqual({message_queue_len, 1}, process_info(Proxy, message_queue_len)),
    ?assertEqual([false, false, false, false, false], [redwall:is_ready(F) || F <- [Version, Range | First]]),
    ?assertEqual({redwall_error, 2015}, redwall:get_error(hd(First))),
    ?assertError({redwall_error, 2015}, redwall:get(hd(First))),
    ?assertError({timeout, _}, redwall:wait(hd(First), [{timeout, 10}])),
    ?assertError({timeout, _}, redwall:wait_for_any(First, [{timeout, 10}])),
    %% Another process cannot wait for the future.
    Self = self(),
    Other = spawn_link(fun() -> Self ! {self(), catch redwall:wait(hd(First))} end),
    receive
        {Other, Result} -> ?assertMatch({'EXIT', {{not_owner, Self}, _}}, Result)
    end,
    %% The reads are sent together after the read version arrives.
    ok = sys:suspend(Storage),
    ok = sys:resume(Proxy),
    ?assert(is_integer(redwall:wait(Version))),
    %% The queue can also have a message of the timer of the StorageServer
    %% or an answer of a member, so the test counts the requests only.
    {messages, Queue} = process_info(Storage, messages),
    ?assertEqual(4, length([Request || {'$gen_call', _From, Request} <- Queue]), Queue),
    Second = redwall:get(Tx, 5),
    ok = redwall:set(Tx, 5, mine),
    ?assertEqual(mine, redwall:get(Tx, 5)),
    ok = sys:resume(Storage),
    ?assertEqual({value, 5}, redwall:wait(Second)),
    Ready = redwall:wait_for_any(First),
    ?assert(lists:member(Ready, First)),
    ok = redwall:block_until_ready(Range),
    ?assertEqual([{N, {value, N}} || N <- [1, 2, 3]], redwall:get(Range)),
    ?assertEqual([{value, 1}, {value, 2}, not_found], redwall:wait_for_all(First)),
    %% A future gives its result again.
    ?assertEqual({value, 1}, redwall:wait(hd(First))),
    ?assertEqual(ok, redwall:get_error(hd(First))),
    %% `commit/1' and `on_error/2'.
    ok = sys:suspend(Proxy),
    Commit = redwall:commit(Tx),
    ?assertNot(redwall:is_ready(Commit)),
    ok = sys:resume(Proxy),
    ok = redwall:wait(Commit),
    ?assertEqual(mine, redwall:transactional(Db, fun(T) -> redwall:wait(redwall:get(T, 5)) end)),
    BackOff = redwall:on_error(Tx, 1007),
    ?assertNot(redwall:is_ready(BackOff)),
    ?assertEqual(ok, redwall:wait(BackOff)),
    %% The commit has the read conflict of a read that did not wait.
    Tx2 = redwall:create_transaction(Message),
    ok = redwall:set(Tx2, other, 1),
    _ = redwall:get(Tx2, 1),
    _ = redwall:wait(redwall:get_read_version(Tx2)),
    ok = redwall:transactional(Db, fun(T) -> redwall:set(T, 1, changed) end),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Tx2))),
    ok = redwall:reset(Tx2).

%% A future after the end of its transaction, and a cancelled future. No
%% answer stays in the mailbox.
futures_after_the_end({redwall_database, Servers = #{storage := Storage, proxy := Proxy}}) ->
    Db = {redwall_database, Servers#{direct => false}},
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
    {message_queue_len, Before} = process_info(self(), message_queue_len),
    Ends = [fun redwall:reset/1, fun redwall:cancel/1, fun redwall_tx:delete/1],
    lists:foreach(
        fun({Slow, End}) ->
            Tx = redwall:create_transaction(Db),
            _ = Slow =:= Storage andalso redwall:wait(redwall:get_read_version(Tx)),
            ok = sys:suspend(Slow),
            Futures = [redwall:get(Tx, a), redwall:get_range(Tx, a, z, [{wait, false}])],
            _ = End(Tx),
            ok = sys:resume(Slow),
            %% The process has answered when it answers this call.
            _ = sys:get_state(Slow),
            ?assertEqual({message_queue_len, Before}, process_info(self(), message_queue_len)),
            [?assertError({redwall_error, 1025}, redwall:wait(F)) || F <- Futures],
            [?assertEqual({redwall_error, 1025}, redwall:get_error(F)) || F <- Futures],
            [?assert(redwall:is_ready(F)) || F <- Futures]
        end,
        [{Slow, End} || Slow <- [Proxy, Storage], End <- Ends]
    ),
    ?assertError({redwall_error, 1025}, redwall:wait(redwall:transactional(Db, fun(Tx) -> redwall:get(Tx, a) end))),
    Tx1 = redwall:create_transaction(Db),
    _ = redwall:wait(redwall:get_read_version(Tx1)),
    ok = sys:suspend(Storage),
    Cancelled = redwall:get(Tx1, a),
    ok = redwall:cancel(Cancelled),
    ok = sys:resume(Storage),
    ?assertError({redwall_error, 1101}, redwall:wait(Cancelled)),
    ?assertEqual(1, redwall:wait(redwall:get(Tx1, a))),
    ?assertEqual({message_queue_len, Before}, process_info(self(), message_queue_len)).

%% A StorageServer stops after the client has sent a read to it.
futures_next_storage({redwall_database, Servers = #{storage := First}}) ->
    Coordinators = {local, whereis(redwall_tests_cstate)},
    {ok, Second} = redwall_storage:start(#{coordinators => Coordinators, poll_ms => 5}),
    ok = redwall:transactional({redwall_database, Servers}, fun(Tx) -> redwall:set(Tx, a, 1) end),
    Storages = fun() ->
        case is_process_alive(First) of
            true -> [First, Second];
            false -> [Second]
        end
    end,
    Tx = redwall:create_transaction({redwall_database, Servers#{storage => Storages, direct => false}}),
    _ = redwall:wait(redwall:get_read_version(Tx)),
    %% One of the two StorageServers receives the reads.
    ok = sys:suspend(First),
    ok = sys:suspend(Second),
    Futures = [redwall:get(Tx, a), redwall:get(Tx, b), redwall:get_range(Tx, a, z, [{wait, false}])],
    Length = fun(Pid) -> element(2, process_info(Pid, message_queue_len)) end,
    {Asked, Next} =
        case Length(First) >= 3 of
            true -> {First, Second};
            false -> {Second, First}
        end,
    true = exit(Asked, kill),
    ok = sys:resume(Next),
    ?assertEqual([1, not_found, [{a, 1}]], redwall:wait_for_all(Futures)).

%% `watch/2' does not wait for the value of the key.
futures_of_a_watch(Db = {redwall_database, Servers = #{storage := Storage}}) ->
    Message = {redwall_database, Servers#{direct => false}},
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, a, 1) end),
    Tx = redwall:create_transaction(Message),
    _ = redwall:wait(redwall:get_read_version(Tx)),
    ok = sys:suspend(Storage),
    [Same, Changed, Kept] = [redwall:watch(Tx, Key) || Key <- [a, b, c]],
    Read = redwall:get(Tx, a),
    ok = sys:resume(Storage),
    %% The list has a future of a read and a future of a watch.
    ?assertEqual(Read, redwall:wait_for_any([Same, Read])),
    ok = redwall:set(Tx, a, 1),
    ok = redwall:set(Tx, b, 1),
    ok = redwall:wait(Changed, [{timeout, 5000}]),
    ?assertNot(redwall:is_ready(Same)),
    ok = redwall:wait(redwall:commit(Tx)),
    ?assertNot(redwall:is_ready(Same)),
    ok = redwall:transactional(Db, fun(T) -> redwall:set(T, c, 1) end),
    ?assertEqual(Kept, redwall:wait_for_any([Same, Kept], [{timeout, 5000}])),
    ok = redwall:cancel(Same, [{flush, true}]).

%% Each atomic operation, in the transaction and after the commit.
atomic_operations(Db) ->
    Cases = [
        {fun redwall:add/3, 5, 3, 8},
        {fun redwall:bit_and/3, 6, 3, 2},
        {fun redwall:bit_or/3, 6, 3, 7},
        {fun redwall:bit_xor/3, 6, 3, 5},
        {fun redwall:min/3, 6, 3, 3},
        {fun redwall:max/3, 6, 3, 6},
        {fun redwall:byte_min/3, <<"b">>, <<"ab">>, <<"ab">>},
        {fun redwall:byte_max/3, <<"b">>, <<"ab">>, <<"b">>},
        {fun(Tx, Key, Param) -> redwall:atomic_op(Tx, Key, Param, append_if_fits) end, <<"b">>, <<"ab">>, <<"bab">>},
        {fun(Tx, Key, Param) -> redwall:atomic_op(Tx, Key, Param, compare_and_clear) end, {a, 1}, {a, 1}, not_found}
    ],
    lists:foreach(
        fun({Op, Before, Param, After}) ->
            ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, k, Before) end),
            redwall:transactional(Db, fun(Tx) ->
                ok = Op(Tx, k, Param),
                ?assertEqual(After, redwall:wait(redwall:get(Tx, k)))
            end),
            ?assertEqual(After, redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, k)) end))
        end,
        Cases
    ),
    %% An operation after a set, after a clear and after another operation.
    redwall:transactional(Db, fun(Tx) ->
        ok = redwall:set(Tx, a, 1),
        ok = redwall:add(Tx, a, 1),
        ok = redwall:clear(Tx, b),
        ok = redwall:add(Tx, b, 5),
        ok = redwall:add(Tx, c, 7),
        ok = redwall:add(Tx, c, 7),
        ?assertEqual([{a, 2}, {b, 5}, {c, 14}], redwall:get_range(Tx, a, d))
    end),
    ?assertEqual([{a, 2}, {b, 5}, {c, 14}], redwall:transactional(Db, fun(Tx) -> redwall:get_range(Tx, a, d) end)),
    Tx = redwall:create_transaction(Db),
    ?assertError(badarg, redwall:add(Tx, k, 1.5)),
    ?assertError(badarg, redwall:byte_min(Tx, k, 1)),
    ?assertError(badarg, redwall:atomic_op(Tx, k, 1, unknown)),
    ?assert(redwall:is_read_only(Tx)).

%% Two transactions with an operation on one key commit. A transaction that
%% reads the key conflicts with an operation. A read after an operation of the
%% same transaction adds a conflict, and a read of a snapshot does not.
atomic_conflicts(Db) ->
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, k, 0) end),
    Open = fun(Fun) ->
        Tx = redwall:create_transaction(Db),
        _ = redwall:wait(redwall:get_read_version(Tx)),
        ok = redwall:add(Tx, k, 1),
        _ = Fun(Tx),
        Tx
    end,
    Blind = [Open(fun(_) -> ok end) || _ <- [1, 2, 3]],
    Snapshot = Open(fun(Tx) -> 1 = redwall:wait(redwall:get(redwall:snapshot(Tx), k)) end),
    Reader = Open(fun(Tx) -> 1 = redwall:wait(redwall:get(Tx, k)) end),
    [ok = redwall:wait(redwall:commit(Tx)) || Tx <- Blind ++ [Snapshot]],
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Reader))),
    ?assertEqual(4, redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, k)) end)).

%% The versionstamp of a key and of a value is the versionstamp of the
%% transaction.
versionstamps({redwall_database, Servers}) ->
    Db = redwall:open(Servers#{keys => list}),
    Stamp = redwall_versionstamp:incomplete(),
    Tx = redwall:create_transaction(Db),
    ok = redwall:set_versionstamped_key(Tx, [a, Stamp], v),
    ok = redwall:set_versionstamped_value(Tx, [b], {v, Stamp}),
    ok = redwall:set_versionstamped_key_value(Tx, [c, Stamp], {v, Stamp}),
    [ok = redwall:set_versionstamped_key(Tx, [d, redwall_versionstamp:incomplete(redwall:get_next_tx_id(Tx))], I) || I <- [x, y]],
    ok = redwall:set_versionstamped_key_value(Tx, [e, <<"k">>, Stamp], <<"v", 0:80, 1:32/little>>),
    ok = redwall:wait(redwall:commit(Tx)),
    <<Version:64, Index:16>> = redwall:get_versionstamp(Tx),
    ?assertEqual(Version, redwall:get_committed_version(Tx)),
    Complete = {versionstamp, Version, Index},
    ?assertEqual(
        [
            {[a, Complete], v},
            {[b], {v, Complete}},
            {[c, Complete], {v, Complete}},
            {[d, {versionstamp, Version, Index, 0}], x},
            {[d, {versionstamp, Version, Index, 1}], y},
            {[e, <<"k">>, Complete], <<"v", Version:64, Index:16>>}
        ],
        redwall:transactional(Db, fun(T) -> redwall:get_range(T, [], <<>>) end)
    ),
    %% A key and a value in the format of FoundationDB, and the operations of
    %% `atomic_op/4'.
    Binaries = redwall:open(Servers#{keys => binary}),
    Tx2 = redwall:create_transaction(Binaries),
    ok = redwall:atomic_op(Tx2, <<"k", 0:80, 1:32/little>>, v, set_versionstamped_key),
    ok = redwall:atomic_op(Tx2, <<"z">>, <<0:80, 0:32>>, set_versionstamped_value),
    ?assertError(badarg, redwall:set_versionstamped_key(Tx2, [Stamp], v)),
    ?assertError(badarg, redwall:set_versionstamped_key(Tx2, <<"k">>, v)),
    ?assertError(badarg, redwall:set_versionstamped_value(Tx2, <<"k">>, v)),
    ?assertError(badarg, redwall:set_versionstamped_key_value(Tx2, <<"k", 0:80, 1:32/little>>, v)),
    ok = redwall:wait(redwall:commit(Tx2)),
    Second = redwall:get_versionstamp(Tx2),
    ?assertEqual(
        [{<<"k", Second/binary>>, v}, {<<"z">>, Second}],
        redwall:transactional(Binaries, fun(T) -> redwall:get_range(T, <<>>, <<255>>) end)
    ),
    %% A write of a versionstamped key conflicts with a read of its range.
    Reader = redwall:create_transaction(Db),
    _ = redwall:get_range_startswith(Reader, [a]),
    ok = redwall:set(Reader, [r], 1),
    ok = redwall:transactional(Db, fun(T) -> redwall:set_versionstamped_key(T, [a, Stamp], w) end),
    ?assertError({redwall_error, 1020}, redwall:wait(redwall:commit(Reader))).

%% 200 processes commit at the same time, so a batch has several
%% transactions. Each key and value have the versionstamp that
%% `get_versionstamp/1' returns.
versionstamps_in_a_batch(Db) ->
    Stamp = redwall_versionstamp:incomplete(),
    Self = self(),
    Pids = [
        spawn_link(fun() ->
            receive
                go -> ok
            end,
            Tx = redwall:create_transaction(Db),
            ok = redwall:set_versionstamped_key_value(Tx, [log, Stamp], {I, Stamp}),
            ok = redwall:wait(redwall:commit(Tx)),
            <<Version:64, Index:16>> = redwall:get_versionstamp(Tx),
            Self ! {self(), {[log, {versionstamp, Version, Index}], {I, {versionstamp, Version, Index}}}}
        end)
     || I <- lists:seq(1, 200)
    ],
    [Pid ! go || Pid <- Pids],
    Rows = [
        receive
            {Pid, Row} -> Row
        end
     || Pid <- Pids
    ],
    ?assertEqual(200, length(lists:usort([Key || {Key, _} <- Rows]))),
    ?assertEqual(lists:sort(Rows), redwall:transactional(Db, fun(Tx) -> redwall:get_range(Tx, [log], [log | <<>>]) end)),
    ?assert(lists:any(fun({[log, {versionstamp, _, Index}], _}) -> Index > 0 end, Rows)).

%% The reads that raise 1036 after a versionstamped write.
unreadable({redwall_database, Servers}) ->
    Db = redwall:open(Servers#{keys => list}),
    ok = redwall:transactional(Db, fun(T) -> [redwall:set(T, [I], I) || I <- [1, 2, 3, 4]], ok end),
    Stamp = redwall_versionstamp:incomplete(),
    Tx = redwall:create_transaction(Db),
    Version = redwall:wait(redwall:get_read_version(Tx)),
    ok = redwall:set_versionstamped_value(Tx, [3], Stamp),
    Get = fun(Key) -> redwall:wait(redwall:get(Tx, Key)) end,
    ?assertError({redwall_error, 1036}, Get([3])),
    ?assertError({redwall_error, 1036}, redwall:wait(redwall:get(redwall:snapshot(Tx), [3]))),
    ?assertError({redwall_error, 1036}, redwall:get_range(Tx, [], <<>>)),
    ?assertError({redwall_error, 1036}, redwall:select(Tx, [], <<>>, [{{'$1', '_'}, [], ['$1']}])),
    ?assertError({redwall_error, 1036}, redwall:watch(Tx, [3])),
    ?assertEqual([{[1], 1}, {[2], 2}], redwall:get_range(Tx, [], <<>>, [{limit, 2}])),
    ?assertError({redwall_error, 1036}, redwall:get_range(Tx, [], <<>>, [{limit, 3}])),
    ?assertEqual([{[4], 4}], redwall:get_range(Tx, [], <<>>, [{limit, 1}, {reverse, true}])),
    ok = redwall:add(Tx, [3], 1),
    ?assertError({redwall_error, 1036}, Get([3])),
    ok = redwall:clear(Tx, [3]),
    ?assertEqual(not_found, Get([3])),
    %% The keys that a versionstamped key can become.
    ok = redwall:set_versionstamped_key(Tx, [2, Stamp], v),
    ?assertEqual(not_found, Get([2, {versionstamp, Version, 0}])),
    ?assertError({redwall_error, 1036}, Get([2, {versionstamp, Version + 1, 0}])),
    ?assertError({redwall_error, 1036}, redwall:get_range(Tx, [2], [3])),
    ?assertEqual([{[3], 3}], redwall:transactional(Db, fun(T) -> redwall:get_range(T, [3], [4]) end)),
    ok = redwall:clear_range(Tx, [2], [3]),
    ?assertEqual([], redwall:get_range(Tx, [2], [3])),
    ?assertError({redwall_error, 1036}, redwall:on_error(Tx, 1036)).

%% A watch of the transaction is ready after an operation that changes its
%% value, and a watch of another transaction is ready after the commit.
watches_of_atomic_operations(Db) ->
    ok = redwall:transactional(Db, fun(Tx) -> [redwall:set(Tx, K, 1) || K <- [a, b, c]], ok end),
    Other = redwall:transactional(Db, fun(Tx) -> redwall:watch(Tx, a) end),
    Tx = redwall:create_transaction(Db),
    [Same, Changed, Stamped] = [redwall:watch(Tx, K) || K <- [a, b, c]],
    ok = redwall:max(Tx, a, 1),
    ok = redwall:add(Tx, b, 1),
    ok = redwall:set_versionstamped_value(Tx, c, redwall_versionstamp:incomplete()),
    ok = redwall:wait(Changed, [{timeout, 5000}]),
    ok = redwall:wait(Stamped, [{timeout, 5000}]),
    ?assertNot(redwall:is_ready(Same)),
    ok = redwall:wait(redwall:commit(Tx)),
    ?assertError({timeout, _}, redwall:wait(Other, [{timeout, 200}])),
    ok = redwall:transactional(Db, fun(T) -> redwall:add(T, a, 1) end),
    ok = redwall:wait(Other, [{timeout, 5000}]),
    ok = redwall:wait(Same, [{timeout, 5000}]).

%% 1,000 random transactions with sets, clears, atomic operations and
%% versionstamped writes. Each read must give the result of the read on a model
%% of the keys, or raise 1036 if the model has an unreadable key that the read
%% needs. After the commit, the keys must be the result of the mutations with
%% the versionstamp of the transaction.
%%
%% The model is `{Rows, Unreadable}'. `Rows' has the readable keys, and
%% `Unreadable' has pairs of a lowest and a highest key.
atomic_random({redwall_database, Servers}) ->
    Db = {redwall_database, Servers#{keys => list}},
    Message = {redwall_database, Servers#{keys => list, direct => false}},
    _ = rand:seed(exsss, {10, 11, 12}),
    Raised = lists:sum([atomic_round(lists:nth(Round rem 2 + 1, [Db, Message]), Round) || Round <- lists:seq(1, 1000)]),
    %% The reads have both results.
    ?assert(Raised > 1000 andalso Raised < 6000, Raised).

atomic_round(Db, Round) ->
    Stored = maps:from_list([{atomic_key(), atomic_value()} || _ <- lists:seq(1, 10)]),
    ok = redwall:transactional(Db, fun(Tx) ->
        ok = redwall:clear_range(Tx, [], <<>>),
        maps:foreach(fun(Key, Value) -> redwall:set(Tx, Key, Value) end, Stored)
    end),
    Tx = redwall:create_transaction(Db),
    %% In half of the rounds, the first changes come before the read version.
    Blind = atomic_changes(Tx, rand:uniform(4) - 1, 0, {{Stored, []}, []}, Round rem 4 < 2),
    Low = redwall:wait(redwall:get_read_version(Tx)) + 1,
    {{_Model, Mutations}, Raised} = lists:foldl(
        fun(_, {State = {Model, _}, Count}) ->
            case rand:uniform(2) of
                1 -> {atomic_changes(Tx, 1, Low, State, true), Count};
                2 -> {State, Count + atomic_read(Tx, Model, Round)}
            end
        end,
        {Blind, 0},
        lists:seq(1, 16)
    ),
    case Mutations of
        [] ->
            ok;
        _ ->
            ok = redwall:wait(redwall:commit(Tx)),
            <<Version:64, Index:16>> = redwall:get_versionstamp(Tx),
            Final = lists:foldr(fun(Mutation, Rows) -> atomic_apply(Mutation, {Version, Index}, Rows) end, Stored, Mutations),
            ?assertEqual(
                lists:sort(maps:to_list(Final)),
                redwall:transactional(Db, fun(T) -> redwall:get_range(T, [], <<>>) end),
                {Round, Mutations}
            )
    end,
    true = redwall_tx:delete(Tx),
    Raised.

%% A versionstamped key is `[k, I, Versionstamp]'. The keys with the versions 1
%% and 1 bsl 60 are below and above the read version.
atomic_key() ->
    I = rand:uniform(6),
    lists:nth(rand:uniform(4), [[k, I], [k, I], [k, I, {versionstamp, 1, 0}], [k, I, {versionstamp, 1 bsl 60, 0}]]).

atomic_value() ->
    case rand:uniform(2) of
        1 -> rand:uniform(8);
        2 -> <<(rand:uniform(8)):8, (rand:uniform(3)):8>>
    end.

atomic_changes(_Tx, _Count, _Low, State, false) ->
    State;
atomic_changes(Tx, Count, Low, State, true) ->
    lists:foldl(
        fun(_, {Model, Mutations}) ->
            Mutation = atomic_mutation(),
            ok = atomic_perform(Tx, Mutation),
            {atomic_model(Mutation, Low, Model), [Mutation | Mutations]}
        end,
        State,
        lists:seq(1, Count)
    ).

atomic_mutation() ->
    Stamp = redwall_versionstamp:incomplete(),
    StampedKey = [k, rand:uniform(6), Stamp],
    case rand:uniform(12) of
        N when N =< 2 ->
            {set, atomic_key(), atomic_value()};
        3 ->
            {clear, atomic_key()};
        4 ->
            [Begin, End] = lists:sort([atomic_key(), atomic_key()]),
            {clear_range, Begin, End};
        5 ->
            {stamped_value, atomic_key(), {v, Stamp}};
        6 ->
            {stamped_key, StampedKey, rand:uniform(9)};
        7 ->
            {stamped_both, StampedKey, {v, Stamp}};
        8 ->
            {atomic, atomic_key(), compare_and_clear, atomic_value()};
        9 ->
            {atomic, atomic_key(), append_if_fits, <<"x">>};
        _ ->
            Op = lists:nth(rand:uniform(6), [add, bit_and, bit_or, bit_xor, min, max]),
            {atomic, atomic_key(), Op, atomic_value()}
    end.

atomic_perform(Tx, {set, Key, Value}) -> redwall:set(Tx, Key, Value);
atomic_perform(Tx, {clear, Key}) -> redwall:clear(Tx, Key);
atomic_perform(Tx, {clear_range, Begin, End}) -> redwall:clear_range(Tx, Begin, End);
atomic_perform(Tx, {atomic, Key, Op, Param}) -> redwall:atomic_op(Tx, Key, Param, Op);
atomic_perform(Tx, {stamped_value, Key, Value}) -> redwall:set_versionstamped_value(Tx, Key, Value);
atomic_perform(Tx, {stamped_key, Key, Value}) -> redwall:set_versionstamped_key(Tx, Key, Value);
atomic_perform(Tx, {stamped_both, Key, Value}) -> redwall:set_versionstamped_key_value(Tx, Key, Value).

%% The keys after the mutation of a committed transaction.
atomic_apply({set, Key, Value}, _Stamp, Rows) ->
    Rows#{Key => Value};
atomic_apply({clear, Key}, _Stamp, Rows) ->
    maps:remove(Key, Rows);
atomic_apply({clear_range, Begin, End}, _Stamp, Rows) ->
    maps:filter(fun(Key, _) -> Key < Begin orelse Key >= End end, Rows);
atomic_apply({atomic, Key, Op, Param}, _Stamp, Rows) ->
    Existing =
        case Rows of
            #{Key := Value} -> {ok, Value};
            _ -> not_found
        end,
    case redwall_atomic:apply(Op, Existing, Param) of
        {ok, New} -> Rows#{Key => New};
        not_found -> maps:remove(Key, Rows)
    end;
atomic_apply({stamped_value, Key, {v, _}}, {Version, Index}, Rows) ->
    Rows#{Key => {v, {versionstamp, Version, Index}}};
atomic_apply({stamped_key, [k, I, _], Value}, {Version, Index}, Rows) ->
    Rows#{[k, I, {versionstamp, Version, Index}] => Value};
atomic_apply({stamped_both, [k, I, _], {v, _}}, {Version, Index}, Rows) ->
    Rows#{[k, I, {versionstamp, Version, Index}] => {v, {versionstamp, Version, Index}}}.

%% The keys as the transaction reads them after the mutation. A set or a clear
%% of a key in a range of `Unreadable' makes only that key readable. The model
%% keeps such a key in `Rows', as `cleared' without a value.
atomic_model({stamped_value, Key, _}, _Low, {Rows, Unreadable}) ->
    {maps:remove(Key, Rows), [{Key, Key} | Unreadable]};
atomic_model({Stamped, [k, I, _], _}, Low, {Rows, Unreadable}) when Stamped =:= stamped_key; Stamped =:= stamped_both ->
    First = [k, I, {versionstamp, Low, 0}],
    Last = [k, I, {versionstamp, 16#ffffffffffffffff, 16#ffff}],
    {maps:filter(fun(Key, _) -> Key < First orelse Key > Last end, Rows), [{First, Last} | Unreadable]};
atomic_model({clear_range, Begin, End}, _Low, {Rows, Unreadable}) ->
    Left = [Range || Range = {First, Last} <- Unreadable, First < Begin orelse Last >= End],
    {maps:filter(fun(Key, _) -> Key < Begin orelse Key >= End end, Rows), Left};
atomic_model({set, Key, Value}, _Low, {Rows, Unreadable}) ->
    {Rows#{Key => Value}, Unreadable -- [{Key, Key} || _ <- Unreadable]};
atomic_model({clear, Key}, _Low, {Rows, Unreadable}) ->
    {Rows#{Key => cleared}, Unreadable -- [{Key, Key} || _ <- Unreadable]};
atomic_model(Mutation = {atomic, Key, _, _}, _Low, Model = {Rows, Unreadable}) ->
    case atomic_get(Key, Model) of
        unreadable ->
            Model;
        not_found ->
            New = atomic_apply(Mutation, none, maps:remove(Key, Rows)),
            {maps:merge(#{Key => cleared}, New), Unreadable};
        _ ->
            New = atomic_apply(Mutation, none, Rows),
            {maps:merge(#{Key => cleared}, New), Unreadable}
    end.

atomic_get(Key, {Rows, Unreadable}) ->
    case Rows of
        #{Key := cleared} ->
            not_found;
        #{Key := Value} ->
            Value;
        _ ->
            case lists:any(fun({First, Last}) -> First =< Key andalso Key =< Last end, Unreadable) of
                true -> unreadable;
                false -> not_found
            end
    end.

%% Performs a read. Returns 1 if the read raises 1036, and 0 otherwise.
atomic_read(Tx, Model = {Rows, _Unreadable}, Round) ->
    [First, Second] = atomic_bounds(),
    Limit = rand:uniform(4),
    Reverse = rand:uniform(2) =:= 1,
    Readable = [Row || Row = {_, Value} <- lists:sort(maps:to_list(Rows)), Value =/= cleared],
    InRange = [Row || Row = {Key, _} <- Readable, First =< Key, Key < Second],
    Ordered =
        case Reverse of
            true -> lists:reverse(InRange);
            false -> InRange
        end,
    {Read, Expected, Fun} =
        case rand:uniform(5) of
            1 ->
                {{get, First}, atomic_get(First, Model), fun() -> redwall:wait(redwall:get(Tx, First)) end};
            2 ->
                {{get_range, First, Second}, atomic_covered(InRange, First, Second, Model), fun() -> redwall:get_range(Tx, First, Second) end};
            3 ->
                Found = lists:sublist(Ordered, Limit),
                {Begin, End} =
                    case {length(Found) =:= Limit, Reverse} of
                        {false, _} -> {First, Second};
                        {true, false} -> {First, element(1, lists:last(Found))};
                        {true, true} -> {element(1, lists:last(Found)), Second}
                    end,
                Options = [{limit, Limit}, {reverse, Reverse}],
                {{get_range, First, Second, Options}, atomic_covered(Found, Begin, End, Model), fun() -> redwall:get_range(Tx, First, Second, Options) end};
            4 ->
                {Key, _} = hd([Row || Row = {K, _} <- Readable, K >= First] ++ [{<<>>, none}]),
                {{get_key, First}, atomic_covered(Key, First, Key, Model), fun() -> redwall:wait(redwall:get_key(Tx, redwall_key:first_greater_or_equal(First))) end};
            5 ->
                Spec = [{{'$1', '$2'}, [{is_integer, '$2'}], ['$_']}],
                Results = lists:sublist([Row || Row = {_, Value} <- InRange, is_integer(Value)], Limit),
                {{select, First, Second, Limit}, atomic_covered(Results, First, Second, Model), fun() -> redwall:select(Tx, First, Second, Spec, [{limit, Limit}]) end}
        end,
    Result =
        try
            Fun()
        catch
            error:{redwall_error, 1036} -> unreadable
        end,
    ?assertEqual(Expected, Result, {Round, Read, Model}),
    case Expected of
        unreadable -> 1;
        _ -> 0
    end.

%% Two keys in their order.
atomic_bounds() ->
    case lists:sort([atomic_key(), atomic_key()]) of
        [Same, Same] -> atomic_bounds();
        Bounds -> Bounds
    end.

%% `Result', or `unreadable' if a range of the model has a key from `Begin' to
%% `End'. No key of the test is the first key of the range of a versionstamped
%% key.
atomic_covered(Result, Begin, End, {_Rows, Unreadable}) ->
    case lists:any(fun({First, Last}) -> First < End andalso Begin =< Last end, Unreadable) of
        true -> unreadable;
        false -> Result
    end.

%% Random transactions that start reads, and write between the starts of the
%% reads. The transaction then waits for the reads in a random order. Each
%% result must be the result of the read on a model of the keys at the start
%% of the read. The transactions use reads from the ETS tables and reads by
%% message.
futures_random({redwall_database, Servers}) ->
    Db = {redwall_database, Servers#{keys => list}},
    Message = {redwall_database, Servers#{keys => list, direct => false}},
    _ = rand:seed(exsss, {7, 8, 9}),
    lists:foreach(
        fun(Round) ->
            Stored = maps:from_list([{[k, rand:uniform(20)], {stored, Round, N}} || N <- lists:seq(1, 12)]),
            ok = redwall:transactional(Db, fun(Tx) ->
                ok = redwall:clear_range(Tx, [], <<>>),
                maps:foreach(fun(Key, Value) -> redwall:set(Tx, Key, Value) end, Stored)
            end),
            Database = lists:nth(Round rem 3 + 1, [Db, Message, Message]),
            Tx = redwall:create_transaction(Database),
            {Reads, _Model} = lists:foldl(
                fun(_, {Reads, Model}) ->
                    case rand:uniform(3) of
                        1 -> {Reads, random_change(Tx, Model)};
                        _ -> {[random_read(Tx, Model) | Reads], Model}
                    end
                end,
                {[], Stored},
                lists:seq(1, 12)
            ),
            ok = wait_in_random_order(Reads, Round),
            %% The first wait has stored each result.
            [?assertEqual(Expected, redwall:wait(Future), {Round, Read}) || {Read, Expected, Future} <- Reads],
            true = redwall_tx:delete(Tx)
        end,
        lists:seq(1, 600)
    ).

random_change(Tx, Model) ->
    Key = [k, rand:uniform(20)],
    case rand:uniform(4) of
        4 ->
            Param = rand:uniform(1000),
            ok = redwall:add(Tx, Key, Param),
            case Model of
                #{Key := Value} when is_integer(Value) -> Model#{Key => Value + Param};
                #{Key := _Unchanged} -> Model;
                _ -> Model#{Key => Param}
            end;
        1 ->
            Value = {own, rand:uniform(1000)},
            ok = redwall:set(Tx, Key, Value),
            Model#{Key => Value};
        2 ->
            ok = redwall:clear(Tx, Key),
            maps:remove(Key, Model);
        3 ->
            End = [k, rand:uniform(21)],
            ok = redwall:clear_range(Tx, Key, End),
            maps:filter(fun(K, _) -> K < Key orelse K >= End end, Model)
    end.

%% Starts a read, and returns the read, the expected result and the result
%% or the future.
random_read(Tx, Model) ->
    [First, Second] = lists:sort([[k, rand:uniform(21)], [k, rand:uniform(21)]]),
    Limit = rand:uniform(6),
    Reverse = rand:uniform(2) =:= 1,
    Rows = lists:sort(maps:to_list(Model)),
    InRange = fun(Begin, End) ->
        Found = [Row || Row = {Key, _} <- Rows, Begin =< Key, Key < End],
        case Reverse of
            true -> lists:reverse(Found);
            false -> Found
        end
    end,
    Above = fun(Key) -> hd([K || {K, _} <- Rows, K > Key] ++ [<<>>]) end,
    Options = [{wait, false}, {reverse, Reverse}],
    case rand:uniform(6) of
        1 ->
            {{get, First}, maps:get(First, Model, not_found), redwall:get(Tx, First)};
        2 ->
            {{get_range, First, Second, Reverse}, InRange(First, Second), redwall:get_range(Tx, First, Second, Options)};
        3 ->
            Expected = lists:sublist(InRange(First, Second), Limit),
            {{get_range, First, Second, Reverse, Limit}, Expected, redwall:get_range(Tx, First, Second, [{limit, Limit} | Options])};
        4 ->
            {{get_key, First}, Above(First), redwall:get_key(Tx, redwall_key:first_greater_than(First))};
        5 ->
            Selector = redwall_key:first_greater_than(First),
            {{get_range, Selector, <<>>, Reverse}, InRange(Above(First), <<>>), redwall:get_range(Tx, Selector, <<>>, Options)};
        6 ->
            Spec = [{{'$1', {own, '$2'}}, [], ['$1']}],
            Expected = lists:sublist([Key || {Key, {own, _}} <- Rows, First =< Key, Key < Second], Limit),
            {{select, First, Second, Limit}, Expected, redwall:select(Tx, First, Second, Spec, [{limit, Limit}, {wait, false}])}
    end.

wait_in_random_order([], _Round) ->
    ok;
wait_in_random_order(Reads, Round) ->
    {Read, Expected, Future} =
        case rand:uniform(3) of
            1 ->
                Ready = redwall:wait_for_any([F || {_, _, F} <- Reads]),
                lists:keyfind(Ready, 3, Reads);
            2 ->
                Any = lists:nth(rand:uniform(length(Reads)), Reads),
                _ = redwall:is_ready(element(3, Any)),
                Any;
            3 ->
                lists:nth(rand:uniform(length(Reads)), Reads)
        end,
    ?assertEqual(Expected, redwall:wait(Future), {Round, Read}),
    wait_in_random_order(lists:delete({Read, Expected, Future}, Reads), Round).
