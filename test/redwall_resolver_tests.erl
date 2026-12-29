-module(redwall_resolver_tests).

-include_lib("eunit/include/eunit.hrl").

txn(ReadVersion, Reads, Writes) ->
    #{read_version => ReadVersion, reads => Reads, writes => Writes}.

%% Algorithm 1 of the paper.
algorithm_test() ->
    H0 = redwall_resolver:new(infinity),
    {committed, H1} = redwall_resolver:check(txn(0, [a], [a, b]), 10, H0),
    %% A read of `a' at version 5 is below the write at version 10.
    {conflict, H2} = redwall_resolver:check(txn(5, [a], [c]), 11, H1),
    %% A transaction with a conflict records no write.
    {committed, H3} = redwall_resolver:check(txn(5, [c], []), 12, H2),
    %% A read at the version of the write, or above it, has no conflict.
    {committed, H4} = redwall_resolver:check(txn(10, [a, b], [a]), 13, H3),
    {conflict, H5} = redwall_resolver:check(txn(12, [x, a], []), 14, H4),
    %% A transaction without read keys has no conflict.
    {committed, _} = redwall_resolver:check(txn(0, [], [a]), 15, H5).

txn(ReadVersion, Reads, ReadRanges, Writes, WriteRanges) ->
    (txn(ReadVersion, Reads, Writes))#{read_ranges => ReadRanges, write_ranges => WriteRanges}.

%% Read ranges. The range `{Begin, End}' has `Begin' and does not have
%% `End'.
read_range_test() ->
    H0 = redwall_resolver:new(infinity),
    {committed, H1} = redwall_resolver:check(txn(0, [], [c]), 10, H0),
    {conflict, H2} = redwall_resolver:check(txn(5, [], [{a, d}], [x], []), 11, H1),
    {conflict, H3} = redwall_resolver:check(txn(5, [], [{c, d}], [], []), 12, H2),
    %% `c' is the end of the range, and is not in the range.
    {committed, H4} = redwall_resolver:check(txn(5, [], [{a, c}], [], []), 13, H3),
    {committed, H5} = redwall_resolver:check(txn(5, [], [{d, z}], [], []), 14, H4),
    %% A range without a key has no conflict.
    {committed, H6} = redwall_resolver:check(txn(5, [], [{d, a}, {c, c}], [], []), 15, H5),
    %% A read version at the version of the write has no conflict.
    {committed, H7} = redwall_resolver:check(txn(10, [], [{a, z}], [], []), 16, H6),
    %% The transaction with a conflict at version 11 recorded no write.
    {committed, _} = redwall_resolver:check(txn(5, [x], []), 17, H7).

%% A transaction reads a range that has no value for the key `b'. A write
%% of `b' by another transaction is a conflict.
absent_key_test() ->
    H0 = redwall_resolver:new(infinity),
    {committed, H1} = redwall_resolver:check(txn(0, [], [b]), 10, H0),
    {conflict, _} = redwall_resolver:check(txn(9, [], [{a, c}], [d], []), 11, H1).

%% Write ranges. A later write of a part of a range keeps the version of
%% the other parts.
write_range_test() ->
    H0 = redwall_resolver:new(infinity),
    {committed, H1} = redwall_resolver:check(txn(0, [], [], [], [{b, f}]), 10, H0),
    {committed, H2} = redwall_resolver:check(txn(0, [], [d]), 20, H1),
    {committed, H3} = redwall_resolver:check(txn(0, [], [], [], [{e, h}]), 30, H2),
    %% The versions are: 10 from `b' to `d', 20 for `d', 10 between `d' and
    %% `e', 30 from `e' to `h', and 0 for the other keys.
    lists:foreach(
        fun({Key, Version}) ->
            ?assertMatch({committed, _}, redwall_resolver:check(txn(Version, [Key], []), 31, H3), Key),
            [?assertMatch({conflict, _}, redwall_resolver:check(txn(Version - 1, [Key], []), 31, H3), Key) || Version > 0]
        end,
        [{a, 0}, {b, 10}, {c, 10}, {d, 20}, {da, 10}, {e, 30}, {g, 30}, {h, 0}, {z, 0}]
    ),
    %% A read range has a conflict with the highest version in the range.
    {committed, _} = redwall_resolver:check(txn(30, [], [{a, z}], [], []), 31, H3),
    {conflict, _} = redwall_resolver:check(txn(29, [], [{a, z}], [], []), 31, H3),
    {committed, _} = redwall_resolver:check(txn(20, [], [{a, e}], [], []), 31, H3),
    {conflict, _} = redwall_resolver:check(txn(19, [], [{c, e}], [], []), 31, H3),
    {committed, _} = redwall_resolver:check(txn(0, [], [{h, z}, {a, b}], [], []), 31, H3).

%% The check with ranges gives the result of a check that keeps one version
%% for each key, for 3000 random transactions over 6 keys.
random_test() ->
    Keys = [1, 2, 3, 4, 5, 6],
    Rand0 = rand:seed_s(exsss, {1, 2, 3}),
    lists:foldl(
        fun(Version, {Rand1, History, Model}) ->
            {[RV, K1, K2, K3, K4, K5, K6], Rand2} = lists:mapfoldl(fun(N, R) -> rand:uniform_s(N, R) end, Rand1, [12, 7, 7, 7, 7, 6, 6]),
            ReadVersion = max(0, Version - RV),
            Txn = txn(ReadVersion, [K5], [{min(K1, K2), max(K1, K2)}], [K6], [{min(K3, K4), max(K3, K4)}]),
            Read = [K5 | [K || K <- Keys, K >= min(K1, K2), K < max(K1, K2)]],
            Written = [K6 | [K || K <- Keys, K >= min(K3, K4), K < max(K3, K4)]],
            Expected =
                case lists:any(fun(K) -> maps:get(K, Model, 0) > ReadVersion end, Read) of
                    true -> conflict;
                    false -> committed
                end,
            {Result, History1} = redwall_resolver:check(Txn, Version, History),
            ?assertEqual(Expected, Result, {Version, Txn, Model}),
            Model1 =
                case Result of
                    committed -> lists:foldl(fun(K, M) -> M#{K => Version} end, Model, Written);
                    conflict -> Model
                end,
            {Rand2, History1, Model1}
        end,
        {Rand0, redwall_resolver:new(infinity), #{}},
        lists:seq(1, 3000)
    ),
    ok.

%% The MVCC window removes the versions of ranges.
window_range_test() ->
    H0 = redwall_resolver:new(100),
    {committed, H1} = redwall_resolver:check(txn(0, [], [], [], [{a, m}]), 50, H0),
    {committed, H2} = redwall_resolver:check(txn(0, [], [f]), 120, H1),
    %% The oldest version is 200 - 100 = 100. The write of the range at
    %% version 50 is removed, and the write of `f' at version 120 is kept.
    {committed, H3} = redwall_resolver:check(txn(0, [], [z]), 200, H2),
    {conflict, H4} = redwall_resolver:check(txn(110, [], [{a, m}], [], []), 201, H3),
    {committed, H5} = redwall_resolver:check(txn(120, [], [{a, m}], [], []), 202, H4),
    {committed, H6} = redwall_resolver:check(txn(119, [], [{a, f}, {g, m}], [], []), 203, H5),
    {too_old, _} = redwall_resolver:check(txn(99, [], [{a, b}], [], []), 204, H6).

%% The MVCC window, with the rule of FoundationDB.
window_test() ->
    H0 = redwall_resolver:new(100),
    {committed, H1} = redwall_resolver:check(txn(0, [], [a]), 50, H0),
    %% The oldest version is 150 - 100 = 50. A read version of 49 is too
    %% old. A read version of 50 is not.
    {too_old, H2} = redwall_resolver:check(txn(49, [b], []), 150, H1),
    {committed, H3} = redwall_resolver:check(txn(50, [a], []), 150, H2),
    %% A transaction without read keys is never too old.
    {committed, H4} = redwall_resolver:check(txn(0, [], [b]), 152, H3),
    %% The write of `a' at version 50 leaves the window at version 152. A
    %% read version below the window is too old, so the lost entry cannot
    %% hide a conflict.
    {too_old, H5} = redwall_resolver:check(txn(40, [a], []), 153, H4),
    {committed, _} = redwall_resolver:check(txn(60, [a], []), 154, H5).

%% The Resolver of a new epoch has no history. The first commit version of
%% the epoch is more than the window above the last version of the previous
%% epoch, so a read version of the previous epoch is too old.
new_epoch_test() ->
    Window = 5000000,
    LastEpochEnd = 123,
    First = LastEpochEnd + 100000000,
    H0 = redwall_resolver:new(Window),
    {too_old, H1} = redwall_resolver:check(txn(LastEpochEnd, [a], [a]), First, H0),
    {committed, _} = redwall_resolver:check(txn(First, [a], [a]), First + 1, H1).

%% The transactions of a batch have one commit version. A transaction has a
%% conflict with an earlier transaction of the batch that was admitted.
batch_test() ->
    H0 = redwall_resolver:new(infinity),
    {[committed, conflict, committed, conflict, committed], H1} = redwall_resolver:check_batch(
        [
            txn(5, [a], [a]),
            %% The first transaction wrote `a'.
            txn(5, [a], [b]),
            %% The second transaction was not admitted, so its write of `b'
            %% gives no conflict.
            txn(5, [b], [c]),
            txn(5, [], [{b, d}], [d], []),
            %% A transaction without read keys has no conflict.
            txn(5, [], [a, c])
        ],
        10,
        H0
    ),
    %% After the batch, `a' and `c' have the version 10, and `b' and `d'
    %% have no version.
    {[committed, committed, conflict, conflict], _} = redwall_resolver:check_batch(
        [txn(9, [b], []), txn(9, [d], []), txn(9, [a], []), txn(9, [c], [])],
        11,
        H1
    ).

%% `resolve/4' checks a batch as `check_batch/3' does. Each flag plants one
%% defect.
resolve_test() ->
    New = fun() ->
        {committed, History} = redwall_resolver:check(txn(0, [], [], [a], [{m, p}]), 10, redwall_resolver:new(infinity)),
        History
    end,
    Batch = [
        %% A read of `a' below the write at 10.
        txn(5, [a], [b]),
        %% A read of a range with `n' below the clear of the range at 10.
        txn(5, [], [{n, o}], [c], []),
        %% A read of `d', which the next transaction of the batch reads
        %% after this one wrote it.
        txn(10, [d], [d]),
        txn(10, [d], [e]),
        %% A clear of a range, and a read of a key of the range in a later
        %% batch.
        txn(10, [], [], [], [{x, z}])
    ],
    Later = [txn(10, [y], [])],
    Run = fun(Flags) ->
        {First, H1} = redwall_resolver:resolve(Batch, 11, New(), Flags),
        {Second, _} = redwall_resolver:resolve(Later, 12, H1, Flags),
        {First, Second}
    end,
    ?assertEqual({[conflict, conflict, committed, conflict, committed], [conflict]}, Run(#{})),
    ?assertEqual({[committed, committed, committed, committed, committed], [committed]}, Run(#{check => false})),
    ?assertEqual({[conflict, committed, committed, conflict, committed], [conflict]}, Run(#{check_ranges => false})),
    ?assertEqual({[conflict, conflict, committed, committed, committed], [conflict]}, Run(#{check_batch => false})),
    ?assertEqual({[conflict, conflict, committed, conflict, committed], [committed]}, Run(#{check_write_ranges => false})),
    %% The keys of the batch are atoms, so the flag `equal_keys' changes
    %% no result.
    ?assertEqual({[conflict, conflict, committed, conflict, committed], [conflict]}, Run(#{equal_keys => false})).

%% The flag `equal_keys => false' of `resolve/4' plants a defect: a read of
%% the key `1.0' has no conflict with a write of the key `1'. Without the
%% flag, the read has a conflict.
resolve_equal_keys_test() ->
    Run = fun(Flags) ->
        {[committed], H1} = redwall_resolver:resolve([txn(0, [], [1])], 10, redwall_resolver:new(infinity), Flags),
        {Results, _} = redwall_resolver:resolve([txn(5, [1.0], []), txn(5, [1], []), txn(5, [], [{0.5, 2}], [], [])], 11, H1, Flags),
        Results
    end,
    ?assertEqual([conflict, conflict, conflict], Run(#{})),
    ?assertEqual([committed, conflict, conflict], Run(#{equal_keys => false})).

rows(History, Table) ->
    ets:tab2list(maps:get(Table, History)).

%% The Resolver removes the versions of written ranges below the oldest
%% version. A removed version becomes 0, and a bound with the version 0
%% after a bound with the version 0, or after no bound, is removed.
expire_range_test() ->
    Empty = txn(0, [], []),
    H0 = redwall_resolver:new(80),
    {committed, H1} = redwall_resolver:check(txn(0, [], [], [], [{b, f}]), 10, H0),
    {committed, H2} = redwall_resolver:check(txn(0, [], [], [], [{d, e}]), 20, H1),
    ?assertEqual([{{b, 0}, 10}, {{d, 0}, 20}, {{e, 0}, 10}, {{f, 0}, 0}], rows(H2, last_commit)),
    ?assertEqual([{{10, {b, 0}}}, {{10, {e, 0}}}, {{20, {d, 0}}}], rows(H2, versions)),
    %% The oldest version is 15. The bound `b' has no bound before it and
    %% is removed. The bound `e' ends the version 20, so it stays with the
    %% version 0, and the bound `f' after it is removed.
    {committed, H3} = redwall_resolver:check(Empty, 95, H2),
    ?assertEqual([{{d, 0}, 20}, {{e, 0}, 0}], rows(H3, last_commit)),
    ?assertEqual([{{20, {d, 0}}}], rows(H3, versions)),
    ?assertMatch({committed, _}, redwall_resolver:check(txn(16, [b, c, e], []), 96, H3)),
    ?assertMatch({conflict, _}, redwall_resolver:check(txn(19, [d], []), 96, H3)),
    ?assertMatch({committed, _}, redwall_resolver:check(txn(20, [d], []), 96, H3)),
    ?assertMatch({too_old, _}, redwall_resolver:check(txn(15, [d], []), 96, H3)),
    %% The oldest version is 21. Both tables are empty.
    {committed, H4} = redwall_resolver:check(Empty, 101, H3),
    ?assertEqual([], rows(H4, last_commit)),
    ?assertEqual([], rows(H4, versions)),
    %% A range that is written after the tables were empty gives a
    %% conflict.
    {committed, H5} = redwall_resolver:check(txn(0, [], [], [], [{b, f}]), 102, H4),
    ?assertMatch({conflict, _}, redwall_resolver:check(txn(101, [c], []), 103, H5)).

%% The Resolver removes a written key when its last write is below the
%% oldest version. The removal of an earlier write keeps the key.
expire_key_test() ->
    Empty = txn(0, [], []),
    H0 = redwall_resolver:new(80),
    {committed, H1} = redwall_resolver:check(txn(0, [], [a, b]), 10, H0),
    {committed, H2} = redwall_resolver:check(txn(0, [], [b, c]), 20, H1),
    ?assertEqual([{a, 10}, {b, 20}, {c, 20}], rows(H2, keys)),
    {committed, H3} = redwall_resolver:check(Empty, 95, H2),
    ?assertEqual([{b, 20}, {c, 20}], rows(H3, keys)),
    ?assertMatch([{{20, _}, _}], rows(H3, key_versions)),
    ?assertMatch({conflict, _}, redwall_resolver:check(txn(19, [b], []), 96, H3)),
    {committed, H4} = redwall_resolver:check(Empty, 101, H3),
    ?assertEqual([], rows(H4, keys)),
    ?assertEqual([], rows(H4, key_versions)).

%% The tables agree: `versions' has one row for each bound with a version
%% above 0, and `key_versions' has the last write of each key.
assert_tables(History) ->
    ?assertEqual(
        lists:sort([{{V, Bound}} || {Bound, V} <- rows(History, last_commit), V > 0]),
        rows(History, versions)
    ),
    Writes = [{Key, V} || {{V, _Number}, Written} <- rows(History, key_versions), Key <- Written],
    Last = lists:foldl(fun({Key, V}, Acc) -> Acc#{Key => V} end, #{}, Writes),
    ?assertEqual(lists:sort(maps:to_list(Last)), rows(History, keys)).

%% The versions above 0 of the written keys, of their queue and of the
%% bounds.
versions(History) ->
    [V || {_Key, V} <- rows(History, keys)] ++
        [V || {{V, _Number}, _Keys} <- rows(History, key_versions)] ++
        [V || {_Bound, V} <- rows(History, last_commit), V > 0].

%% `random_test/0' with an MVCC window of 8 versions. The model keeps the
%% last version of each key and removes nothing. The tables of the
%% Resolver stay small and agree.
random_window_test() ->
    Keys = [1, 2, 3, 4, 5, 6],
    Window = 8,
    Rand0 = rand:seed_s(exsss, {4, 5, 6}),
    {_, _, _, Counts} = lists:foldl(
        fun(Version, {Rand1, History, Model, Seen}) ->
            {[RV, K1, K2, K3, K4, K5, K6], Rand2} = lists:mapfoldl(fun(N, R) -> rand:uniform_s(N, R) end, Rand1, [12, 7, 7, 7, 7, 6, 6]),
            ReadVersion = max(0, Version - RV),
            Txn = txn(ReadVersion, [K5], [{min(K1, K2), max(K1, K2)}], [K6], [{min(K3, K4), max(K3, K4)}]),
            Read = [K5 | [K || K <- Keys, K >= min(K1, K2), K < max(K1, K2)]],
            Written = [K6 | [K || K <- Keys, K >= min(K3, K4), K < max(K3, K4)]],
            Expected =
                case {ReadVersion < Version - Window, lists:any(fun(K) -> maps:get(K, Model, 0) > ReadVersion end, Read)} of
                    {true, _} -> too_old;
                    {false, true} -> conflict;
                    {false, false} -> committed
                end,
            {Result, History1} = redwall_resolver:check(Txn, Version, History),
            ?assertEqual(Expected, Result, {Version, Txn, Model}),
            ?assert(length(rows(History1, last_commit)) =< 7),
            ?assert(length(rows(History1, keys)) =< 6),
            assert_tables(History1),
            %% No version is below the oldest version.
            ?assertEqual([], [V || V <- versions(History1), V < Version - Window]),
            Model1 =
                case Result of
                    committed -> lists:foldl(fun(K, M) -> M#{K => Version} end, Model, Written);
                    _ -> Model
                end,
            {Rand2, History1, Model1, Seen#{Result => maps:get(Result, Seen, 0) + 1}}
        end,
        {Rand0, redwall_resolver:new(Window), #{}, #{}},
        lists:seq(1, 5000)
    ),
    %% The run has each result.
    [?assert(maps:get(Result, Counts, 0) > 500, Counts) || Result <- [committed, conflict, too_old]].

%% `random_window_test/0' with 1 to 8 transactions in each batch, for 2,000
%% batches. The model checks the transactions of a batch in their order,
%% and records the writes of an admitted transaction before it checks the
%% next one.
random_batch_test() ->
    Keys = [1, 2, 3, 4, 5, 6],
    Window = 8,
    Between = fun(A, B) -> [K || K <- Keys, K >= min(A, B), K < max(A, B)] end,
    Check = fun({Txn, Read, Written}, {Version, Model, Seen}) ->
        #{read_version := ReadVersion} = Txn,
        Expected =
            case {ReadVersion < Version - Window, lists:any(fun(K) -> maps:get(K, Model, 0) > ReadVersion end, Read)} of
                {true, _} -> too_old;
                {false, true} -> conflict;
                {false, false} -> committed
            end,
        Model1 =
            case Expected of
                committed -> lists:foldl(fun(K, M) -> M#{K => Version} end, Model, Written);
                _ -> Model
            end,
        {Expected, {Version, Model1, Seen#{Expected => maps:get(Expected, Seen, 0) + 1}}}
    end,
    Transaction = fun(Version, Rand) ->
        {[RV, K1, K2, K3, K4, K5, K6, K7], Rand1} = lists:mapfoldl(fun(N, R) -> rand:uniform_s(N, R) end, Rand, [12, 7, 7, 7, 7, 6, 6, 6]),
        Txn = txn(max(0, Version - RV), [K5], [{min(K1, K2), max(K1, K2)}], [K6, K7], [{min(K3, K4), max(K3, K4)}]),
        {{Txn, [K5 | Between(K1, K2)], [K6, K7 | Between(K3, K4)]}, Rand1}
    end,
    {_, _, _, Counts} = lists:foldl(
        fun(Version, {Rand0, History, Model, Seen}) ->
            {Size, Rand1} = rand:uniform_s(8, Rand0),
            {Batch, Rand2} = lists:mapfoldl(fun(_, R) -> Transaction(Version, R) end, Rand1, lists:seq(1, Size)),
            {Expected, {_, Model1, Seen1}} = lists:mapfoldl(Check, {Version, Model, Seen}, Batch),
            {Results, History1} = redwall_resolver:check_batch([Txn || {Txn, _, _} <- Batch], Version, History),
            ?assertEqual(Expected, Results, {Version, Batch, Model}),
            assert_tables(History1),
            ?assertEqual([], [V || V <- versions(History1), V < Version - Window]),
            {Rand2, History1, Model1, Seen1}
        end,
        {rand:seed_s(exsss, {10, 11, 12}), redwall_resolver:new(Window), #{}, #{}},
        lists:seq(1, 2000)
    ),
    %% The run has each result.
    [?assert(maps:get(Result, Counts, 0) > 500, Counts) || Result <- [committed, conflict, too_old]].

%% The Resolver removes at most 100 old entries when the oldest version
%% rises, and at most 4 for each write. The old entries that stay give no
%% conflict.
expire_limit_test() ->
    Empty = txn(0, [], []),
    Size = fun(History, Table) -> ets:info(maps:get(Table, History), size) end,
    H0 = redwall_resolver:new(80),
    %% Each transaction writes one key and one range.
    Writes = [txn(0, [], [], [K], [{{r, K}, {r, K, 1}}]) || K <- lists:seq(1, 500)],
    {_, H1} = redwall_resolver:check_batch(Writes, 10, H0),
    ?assertEqual({500, 500}, {Size(H1, keys), Size(H1, versions)}),
    {committed, H2} = redwall_resolver:check(Empty, 1000, H1),
    ?assertEqual({400, 500}, {Size(H2, keys), Size(H2, versions)}),
    %% The oldest version does not rise in the same batch.
    {committed, H3} = redwall_resolver:check(Empty, 1000, H2),
    ?assertEqual({400, 500}, {Size(H3, keys), Size(H3, versions)}),
    %% 2 keys and 1 range are 3 writes, which remove 12 entries. The 500
    %% old keys are in 5 rows of 100 keys, and the Resolver removes a whole
    %% row.
    {committed, H4} = redwall_resolver:check(txn(0, [], [], [a, b], [{c, d}]), 1000, H3),
    ?assertEqual({302, 501}, {Size(H4, keys), Size(H4, versions)}),
    %% One old key still has the version 10.
    [Old | _] = [Key || {Key, 10} <- rows(H4, keys)],
    {committed, H5} = redwall_resolver:check(txn(920, [Old], [{1, 501}, {{r, 0}, {r, 501}}], [], []), 1000, H4),
    {too_old, H6} = redwall_resolver:check(txn(919, [Old], []), 1000, H5),
    {conflict, H7} = redwall_resolver:check(txn(999, [a], []), 1000, H6),
    {conflict, H8} = redwall_resolver:check(txn(999, [c], []), 1000, H7),
    %% The limit counts the keys and the ranges together: the 300 old keys,
    %% and then the 500 old ranges.
    Later = fun(Version, History) -> element(2, redwall_resolver:check(Empty, Version, History)) end,
    H9 = lists:foldl(Later, H8, lists:seq(1001, 1003)),
    ?assertEqual({2, 501}, {Size(H9, keys), Size(H9, versions)}),
    H10 = lists:foldl(Later, H9, lists:seq(1004, 1008)),
    ?assertEqual({2, 1}, {Size(H10, keys), Size(H10, versions)}).

%% The keys of the transactions of one batch share the rows of
%% `key_versions'. A transaction that the Resolver did not admit has no key
%% in a row.
index_of_batch_test() ->
    H0 = redwall_resolver:new(80),
    Writes = [txn(0, [], [K]) || K <- lists:seq(1, 250)],
    {Results, H1} = redwall_resolver:check_batch(Writes ++ [txn(5, [1], [rejected])], 10, H0),
    ?assertEqual(lists:duplicate(250, committed) ++ [conflict], Results),
    ?assertEqual([50, 100, 100], lists:sort([length(Keys) || {_Row, Keys} <- rows(H1, key_versions)])),
    assert_tables(H1),
    %% Two transactions of a batch write one key. The removal of the batch
    %% removes the key.
    {_, H2} = redwall_resolver:check_batch([txn(0, [], [x]), txn(0, [], [x])], 20, H1),
    assert_tables(H2),
    {_, H3} = redwall_resolver:check_batch([txn(0, [], [])], 1000, H2),
    {_, H4} = redwall_resolver:check_batch([txn(0, [], [])], 1001, H3),
    {_, H5} = redwall_resolver:check_batch([txn(0, [], [])], 1002, H4),
    ?assertEqual({[], []}, {rows(H5, keys), rows(H5, key_versions)}).

%% The keys of one large transaction are in rows of 100 keys, which the
%% Resolver removes one at a time.
expire_large_transaction_test() ->
    H0 = redwall_resolver:new(80),
    {committed, H1} = redwall_resolver:check(txn(0, [], lists:seq(1, 1050)), 10, H0),
    ?assertEqual(11, length(rows(H1, key_versions))),
    ?assertEqual(1050, length(rows(H1, keys))),
    {committed, H2} = redwall_resolver:check(txn(0, [], []), 1000, H1),
    ?assertEqual(950, length(rows(H2, keys))),
    assert_tables(H2).

%% `random_window_test/0' while old entries wait for their removal, for 50
%% histories with 40 transactions each. Each history starts with 5,000
%% keys and 1,248 ranges between the keys of the model, all below the
%% window. The test took 1.9 s on a computer with 10 cores, and more than
%% the default limit of 5 s of EUnit in one run of GitHub Actions.
random_backlog_test_() ->
    {timeout, 60, fun random_backlog/0}.

random_backlog() ->
    Keys = [1, 2, 3, 4, 5, 6],
    Window = 8,
    Old = [{K, N} || K <- Keys, N <- lists:seq(1, 833)],
    OldKeys = [K + N / 1000 || {K, N} <- Old] ++ Keys,
    OldRanges = [{K + N / 1000, K + (N + 0.5) / 1000} || {K, N} <- Old, N rem 4 =:= 0],
    Step = fun(Version, {Rand1, History, Model, Seen}) ->
        {[RV, K1, K2, K3, K4, K5, K6], Rand2} = lists:mapfoldl(fun(N, R) -> rand:uniform_s(N, R) end, Rand1, [12, 7, 7, 7, 7, 6, 6]),
        ReadVersion = Version - RV,
        %% A short write range keeps most of the old entries.
        WriteRange = {min(K3, K4), min(K3, K4) + 0.01},
        Txn = txn(ReadVersion, [K5], [{min(K1, K2), max(K1, K2)}], [K6], [WriteRange]),
        Read = [K5 | [K || K <- Keys, K >= min(K1, K2), K < max(K1, K2)]],
        Written = [K6 | [K || K <- Keys, K =:= min(K3, K4)]],
        Expected =
            case {ReadVersion < Version - Window, lists:any(fun(K) -> maps:get(K, Model, 0) > ReadVersion end, Read)} of
                {true, _} -> too_old;
                {false, true} -> conflict;
                {false, false} -> committed
            end,
        {Result, History1} = redwall_resolver:check(Txn, Version, History),
        ?assertEqual(Expected, Result, {Version, Txn, Model}),
        assert_tables(History1),
        Waits = lists:any(fun(V) -> V < Version - Window end, versions(History1)),
        Model1 =
            case Result of
                committed -> lists:foldl(fun(K, M) -> M#{K => Version} end, Model, Written);
                _ -> Model
            end,
        {Rand2, History1, Model1, maps:update_with({Waits, Result}, fun(C) -> C + 1 end, 1, Seen)}
    end,
    {_, Counts} = lists:foldl(
        fun(_Round, {Rand, Seen}) ->
            {committed, H} = redwall_resolver:check(txn(0, [], [], OldKeys, OldRanges), 1, redwall_resolver:new(Window)),
            {Rand1, H1, _, Seen1} = lists:foldl(Step, {Rand, H, #{}, Seen}, lists:seq(100, 139)),
            [true = ets:delete(maps:get(Table, H1)) || Table <- [keys, key_versions, last_commit, versions]],
            {Rand1, Seen1}
        end,
        {rand:seed_s(exsss, {7, 8, 9}), #{}},
        lists:seq(1, 50)
    ),
    %% Each result occurs while old entries wait.
    [?assert(maps:get({true, Result}, Counts, 0) > 100, Counts) || Result <- [committed, conflict, too_old]].
