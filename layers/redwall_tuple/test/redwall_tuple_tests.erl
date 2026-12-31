-module(redwall_tuple_tests).

-include_lib("eunit/include/eunit.hrl").

%% `redwall_versionstamp' puts a versionstamp in the result of `pack_vs/1,2'.
%% The result is the encoding of the tuple with the versionstamp.
pack_vs_with_redwall_test() ->
    Incomplete = redwall_versionstamp:incomplete(3),
    Complete = fun(Packed) -> redwall_versionstamp:complete(redwall_versionstamp:template(Packed), {258, 7}) end,
    ?assertEqual(
        redwall_tuple:pack({<<"log">>, {versionstamp, 258, 7, 3}, 17}),
        Complete(redwall_tuple:pack_vs({<<"log">>, Incomplete, 17}))
    ),
    ?assertEqual(
        redwall_tuple:pack({{versionstamp, 258, 7, 3}}, <<"prefix">>),
        Complete(redwall_tuple:pack_vs({Incomplete}, <<"prefix">>))
    ).

tuple_error_tag_test() ->
    Incomplete = {versionstamp, 16#ffffffffffffffff, 16#ffff, 0},
    ?assertError({redwall_tuple_error, missing_incomplete_versionstamp}, redwall_tuple:pack_vs({1})),
    ?assertError(
        {redwall_tuple_error, multiple_incomplete_versionstamps},
        redwall_tuple:pack_vs({Incomplete, Incomplete})
    ),
    ?assertError({redwall_tuple_error, invalid_unpack_prefix}, redwall_tuple:unpack(<<"b">>, <<"a">>)).
