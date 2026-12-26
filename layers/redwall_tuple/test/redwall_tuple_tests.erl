-module(redwall_tuple_tests).

-include_lib("eunit/include/eunit.hrl").

tuple_error_tag_test() ->
    Incomplete = {versionstamp, 16#ffffffffffffffff, 16#ffff, 0},
    ?assertError({redwall_tuple_error, missing_incomplete_versionstamp}, redwall_tuple:pack_vs({1})),
    ?assertError(
        {redwall_tuple_error, multiple_incomplete_versionstamps},
        redwall_tuple:pack_vs({Incomplete, Incomplete})
    ),
    ?assertError({redwall_tuple_error, invalid_unpack_prefix}, redwall_tuple:unpack(<<"b">>, <<"a">>)).
