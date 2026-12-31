%% The atomic operations and the templates of versionstamps, without a
%% database.
-module(redwall_atomic_tests).

-include_lib("eunit/include/eunit.hrl").

%% The arguments that each operation accepts.
check_test() ->
    Numeric = [add, bit_and, bit_or, bit_xor, min, max],
    Bytes = [byte_min, byte_max, append_if_fits],
    [?assertEqual(ok, redwall_atomic:check(Op, Param)) || Op <- Numeric, Param <- [1, -1, <<1>>, <<>>]],
    [?assertError(badarg, redwall_atomic:check(Op, Param)) || Op <- Numeric, Param <- [1.0, a, <<1:3>>, [1]]],
    [?assertEqual(ok, redwall_atomic:check(Op, <<"a">>)) || Op <- Bytes],
    [?assertError(badarg, redwall_atomic:check(Op, Param)) || Op <- Bytes, Param <- [1, a, <<1:3>>, "a"]],
    ?assertEqual(ok, redwall_atomic:check(compare_and_clear, {any, term})),
    ?assertError(badarg, redwall_atomic:check(other, 1)).

%% Values that the documentation of FoundationDB and redwall name.
examples_test() ->
    Apply = fun redwall_atomic:apply/3,
    ?assertEqual({ok, <<2:64/little>>}, Apply(add, {ok, <<1:64/little>>}, <<1:64/little>>)),
    %% An add of -1 in two's complement.
    ?assertEqual({ok, <<4:64/little>>}, Apply(add, {ok, <<5:64/little>>}, <<-1:64/little>>)),
    ?assertEqual({ok, <<0>>}, Apply(add, {ok, <<255>>}, <<1>>)),
    %% The result has the size of the argument.
    ?assertEqual({ok, <<2>>}, Apply(add, {ok, <<1, 7, 7>>}, <<1>>)),
    ?assertEqual({ok, <<2, 1, 0>>}, Apply(add, {ok, <<255, 0>>}, <<3, 0, 0>>)),
    ?assertEqual({ok, 1 bsl 70 + 1}, Apply(add, {ok, 1 bsl 70}, 1)),
    ?assertEqual({ok, -3}, Apply(add, {ok, 0}, -3)),
    [?assertEqual({ok, P}, Apply(Op, not_found, P)) || Op <- [add, bit_and, bit_or, bit_xor, min, max], P <- [6, <<6>>]],
    [?assertEqual({ok, <<"p">>}, Apply(Op, not_found, <<"p">>)) || Op <- [byte_min, byte_max, append_if_fits]],
    %% A value of another type does not change.
    [
        ?assertEqual({ok, Value}, Apply(Op, {ok, Value}, Param))
     || Op <- [add, bit_and, bit_or, bit_xor, min, max],
        {Value, Param} <- [{<<9>>, 1}, {9, <<1>>}, {a, 1}, {1.5, 1}]
    ],
    [?assertEqual({ok, 9}, Apply(Op, {ok, 9}, <<"p">>)) || Op <- [byte_min, byte_max, append_if_fits]],
    ?assertEqual(not_found, Apply(compare_and_clear, {ok, {a, 1}}, {a, 1})),
    ?assertEqual({ok, {a, 1.0}}, Apply(compare_and_clear, {ok, {a, 1.0}}, {a, 1})),
    ?assertEqual(not_found, Apply(compare_and_clear, not_found, a)),
    Large = binary:copy(<<"a">>, 99999),
    ?assertEqual({ok, <<Large/binary, "b">>}, Apply(append_if_fits, {ok, Large}, <<"b">>)),
    ?assertEqual({ok, Large}, Apply(append_if_fits, {ok, Large}, <<"bc">>)).

%% 60,000 random operations on binaries give the result of a model, which
%% computes byte by byte as `fdbclient/Atomic.h' does.
binary_random_test() ->
    _ = rand:seed(exsss, {1, 2, 3}),
    Ops = [add, bit_and, bit_or, bit_xor, min, max, byte_min, byte_max, append_if_fits, compare_and_clear],
    lists:foreach(
        fun(N) ->
            Op = lists:nth(N rem length(Ops) + 1, Ops),
            Existing =
                case rand:uniform(8) of
                    1 -> not_found;
                    _ -> {ok, random_binary()}
                end,
            Param =
                case {rand:uniform(4), Existing} of
                    {1, {ok, Same}} -> Same;
                    _ -> random_binary()
                end,
            ?assertEqual(model(Op, Existing, Param), redwall_atomic:apply(Op, Existing, Param), {Op, Existing, Param})
        end,
        lists:seq(1, 60000)
    ).

%% Many bytes are 0 or 255, so that an add has a carry and two values have
%% equal high bytes.
random_binary() ->
    list_to_binary([lists:nth(rand:uniform(4), [0, 255, 1, rand:uniform(256) - 1]) || _ <- lists:seq(2, rand:uniform(6))]).

model(compare_and_clear, {ok, Param}, Param) -> not_found;
model(compare_and_clear, Existing, _Param) -> Existing;
model(_Op, not_found, Param) -> {ok, Param};
model(append_if_fits, {ok, Value}, Param) -> {ok, list_to_binary([Value, Param])};
model(byte_min, {ok, Value}, Param) -> {ok, hd(lists:sort([Value, Param]))};
model(byte_max, {ok, Value}, Param) -> {ok, lists:last(lists:sort([Value, Param]))};
model(Op, {ok, Value}, Param) ->
    Bytes = binary_to_list(Param),
    Padded = lists:sublist(binary_to_list(Value) ++ lists:duplicate(length(Bytes), 0), length(Bytes)),
    {ok, list_to_binary(model_bytes(Op, Padded, Bytes))}.

model_bytes(add, As, Bs) -> model_add(As, Bs, 0);
model_bytes(bit_and, As, Bs) -> lists:zipwith(fun(A, B) -> A band B end, As, Bs);
model_bytes(bit_or, As, Bs) -> lists:zipwith(fun(A, B) -> A bor B end, As, Bs);
model_bytes(bit_xor, As, Bs) -> lists:zipwith(fun(A, B) -> A bxor B end, As, Bs);
%% The last byte is the highest one.
model_bytes(min, As, Bs) -> lists:reverse(min(lists:reverse(As), lists:reverse(Bs)));
model_bytes(max, As, Bs) -> lists:reverse(max(lists:reverse(As), lists:reverse(Bs))).

model_add([], [], _Carry) -> [];
model_add([A | As], [B | Bs], Carry) -> [(A + B + Carry) rem 256 | model_add(As, Bs, (A + B + Carry) div 256)].

%% The two forms of a template.
template_test() ->
    Incomplete = redwall_versionstamp:incomplete(),
    ?assertEqual({versionstamp, 16#ffffffffffffffff, 16#ffff}, Incomplete),
    Complete = fun(Term) -> redwall_versionstamp:complete(redwall_versionstamp:template(Term), {258, 3}) end,
    Stamp = {versionstamp, 258, 3},
    ?assertEqual(Stamp, Complete(Incomplete)),
    ?assertEqual({versionstamp, 258, 3, 7}, Complete(redwall_versionstamp:incomplete(7))),
    ?assertEqual([log, Stamp, x], Complete([log, Incomplete, x])),
    ?assertEqual([a | {b, Stamp}], Complete([a | {b, Incomplete}])),
    ?assertEqual(#{Incomplete => [1, {Stamp}]}, Complete(#{Incomplete => [1, {Incomplete}]})),
    %% The binary form: the offset is in the last 4 bytes.
    ?assertEqual(<<"ab", 258:64, 3:16, "c">>, Complete(<<"ab", 0:80, "c", 2:32/little>>)),
    ?assertEqual(<<258:64, 3:16>>, Complete(<<0:80, 0:32>>)),
    Rejected = [
        a,
        <<>>,
        [log],
        [Incomplete, Incomplete],
        {versionstamp, 1, 2},
        <<0:80>>,
        <<0:80, 1:32/little>>,
        <<0:80, 16#ffffffff:32>>,
        #{Incomplete => 1},
        [<<0:80, 0:32>>]
    ],
    [?assertError(badarg, redwall_versionstamp:template(Term), Term) || Term <- Rejected].

%% 5,000 random terms with one incomplete versionstamp. The completed term is
%% the term that a function on the whole term gives, and it is between the
%% bounds of the template.
template_random_test() ->
    _ = rand:seed(exsss, {4, 5, 6}),
    lists:foreach(
        fun(_) ->
            Incomplete = lists:nth(rand:uniform(2), [redwall_versionstamp:incomplete(), redwall_versionstamp:incomplete(x)]),
            Term = random_term(rand:uniform(5) - 1, Incomplete),
            Stamp = {Version, _} = {rand:uniform(1000), rand:uniform(1000) - 1},
            Template = redwall_versionstamp:template(Term),
            Completed = redwall_versionstamp:complete(Template, Stamp),
            ?assertEqual(replace(Term, Stamp), Completed),
            {Low, High} = redwall_versionstamp:bounds(Template, Version),
            ?assert(Low =< Completed andalso Completed =< High, {Low, Completed, High}),
            {Above, _} = redwall_versionstamp:bounds(Template, Version + 1),
            ?assert(Completed < Above, {Completed, Above})
        end,
        lists:seq(1, 5000)
    ).

random_term(0, Incomplete) ->
    Incomplete;
random_term(Depth, Incomplete) ->
    Before = random_plain(),
    After = random_plain(),
    Inner = random_term(Depth - 1, Incomplete),
    case rand:uniform(5) of
        1 -> Before ++ [Inner | After];
        2 -> list_to_tuple(Before ++ [Inner | After]);
        3 -> (Before ++ [first]) ++ Inner;
        4 -> #{rand:uniform(9) => Inner, a => Before};
        5 -> {Inner}
    end.

random_plain() ->
    [lists:nth(rand:uniform(4), [a, <<"b">>, {versionstamp, 5, 6}, rand:uniform(9)]) || _ <- lists:seq(2, rand:uniform(4))].

replace({versionstamp, 16#ffffffffffffffff, 16#ffff}, {Version, Index}) -> {versionstamp, Version, Index};
replace({versionstamp, 16#ffffffffffffffff, 16#ffff, Order}, {Version, Index}) -> {versionstamp, Version, Index, Order};
replace(Tuple, Stamp) when is_tuple(Tuple) -> list_to_tuple(replace(tuple_to_list(Tuple), Stamp));
replace([Head | Tail], Stamp) -> [replace(Head, Stamp) | replace(Tail, Stamp)];
replace(Map, Stamp) when is_map(Map) -> #{Key => replace(Value, Stamp) || Key := Value <- Map};
replace(Term, _Stamp) -> Term.
