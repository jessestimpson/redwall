%% The tuple layer of FoundationDB: the encoding of an Erlang tuple as a
%% binary key, so that the order of the binaries is the order of the tuples
%% (`design/tuple.md' of FoundationDB).
%%
%% This module is derived from `erlfdb_tuple.erl' of erlfdb 1.2.3
%% (https://github.com/foundationdb-beam/erlfdb). The module names are
%% changed from `erlfdb_' to `redwall_', and the functions are rewritten in
%% the style of redwall. The encoding, the exported functions and the
%% reasons of the errors are the ones of erlfdb, so that redwall can replace
%% erlfdb in an application. The tag of an error is `redwall_tuple_error'.
%% The tag of erlfdb is `erlfdb_tuple_error'. The licence of the source
%% follows.

% Licensed under the Apache License, Version 2.0 (the "License"); you may not
% use this file except in compliance with the License. You may obtain a copy of
% the License at
%
%   http://www.apache.org/licenses/LICENSE-2.0
%
% Unless required by applicable law or agreed to in writing, software
% distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
% WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
% License for the specific language governing permissions and limitations under
% the License.

-module(redwall_tuple).

-define(DOCATTRS, ?OTP_RELEASE >= 27).

-if(?DOCATTRS).
-moduledoc """
[Tuple Layer](https://github.com/apple/foundationdb/blob/main/design/tuple.md)

[Data Modeling with Tuples][data-modeling]

[data-modeling]: https://apple.github.io/foundationdb/data-modeling.html#data-modeling-tuples
""".
-endif.

-export([
    pack/1,
    pack/2,
    pack_vs/1,
    pack_vs/2,
    unpack/1,
    unpack/2,
    range/1,
    range/2,
    compare/2
]).

-export_type([elem/0, versionstamp/0]).

-include("redwall_tuple.hrl").

-type float_tag() :: denormalized | infinite | nan.

-type versionstamp() ::
    {versionstamp, Id :: non_neg_integer(), Batch :: non_neg_integer()}
    | {versionstamp, Id :: non_neg_integer(), Batch :: non_neg_integer(),
        TxOrder :: non_neg_integer()}.

-type elem() ::
    null
    | boolean()
    | binary()
    | {utf8, binary()}
    | integer()
    | float()
    | {float, float()}
    | {float, float_tag(), <<_:32>>}
    | {double, float_tag(), <<_:64>>}
    | {uuid, <<_:128>>}
    | {id64, integer()}
    | versionstamp()
    | tuple().

-type order() :: -1 | 0 | 1.

%% The first 80 bits of a versionstamp that the database has not yet set.
-define(INCOMPLETE_VERSION, 16#FFFFFFFFFFFFFFFFFFFF).

-if(?DOCATTRS).
-doc """
Encodes the tuple into a binary.

## Supported Erlang types

- `t:binary/0`: Encodes as binary blob.
- `t:integer/0`: Encodes as variable-length integer.
- `t:float/0`: Encodes as 64-bit floating point (double).
- `t:tuple/0`: Encodes as nested tuple.

## Special types

- `null`: Encodes as NULL char (`16#0`)  instead of as an atom.
- `t:boolean/0`: Encodes as a boolean instead of as an atom.
- `{utf8, Bin :: binary()}`: Encodes `Bin` as UTF-8 string.
- `{float, float()}`: Advanced floating point encoding. See `m:redwall_float`.
- `{float, _, float()}`: Advanced floating point encoding. See `m:redwall_float`.
- `{double, _, float()}`: Advanced floating point encoding. See `m:redwall_float`.
- `{uuid, binary()}`: Encodes a binary of size == 16 as a UUID type.
- `{id64, integer()}`: Encodes a fixed-length 64-bit integer.
- `{versionstamp, Id :: integer(), Batch :: integer()}`: Versionstamp encoding.
  For unset versionstamps use `pack_vs/1`.
- `{versionstamp, Id :: integer(), Batch :: integer(), Tx}`: Versionstamp encoding.
  For unset versionstamps use `pack_vs/1`.

## Unsupported Erlang types

- `t:atom/0`
- `t:list/0`
- `t:reference/0`
- `t:pid/0`
- `t:function/0`
- `t:map/0`

## Examples

```erlang
1> redwall_tuple:pack({}).
<<>>
```

```erlang
1> redwall_tuple:pack({<<"hello">>, 42}).
<<1,104,101,108,108,111,0,21,42>>
```
""".
-endif.
-spec pack(tuple()) -> binary().
pack(Tuple) when is_tuple(Tuple) ->
    pack(Tuple, <<>>).

-if(?DOCATTRS).
-doc """
Encodes the prefix and tuple into a binary.

## Examples

```erlang
1> redwall_tuple:pack({}, <<"foo">>).
<<"foo">>
```

```erlang
1> redwall_tuple:pack({<<"foo">>}, <<>>).
<<1,102,111,111,0>>
```

```erlang
1> redwall_tuple:pack({<<"hello">>, 42}, <<"foo">>).
<<102,111,111,1,104,101,108,108,111,0,21,42>>
```
""".
-endif.
-spec pack(tuple(), binary()) -> binary().
pack(Tuple, Prefix) ->
    iolist_to_binary([Prefix | encode_elements(Tuple, 0)]).

-if(?DOCATTRS).
-doc """
With versionstamps, encodes the tuple into a binary.

## Special types
- `{versionstamp, Id, Batch}`: Versionstamp encoding
- `{versionstamp, Id, Batch, Tx}`: Versionstamp encoding
""".
-endif.
-spec pack_vs(tuple()) -> binary().
pack_vs(Tuple) ->
    pack_vs(Tuple, <<>>).

-if(?DOCATTRS).
-doc """
With versionstamps, encodes the prefix and tuple into a binary.
""".
-endif.
-spec pack_vs(tuple(), binary()) -> binary().
pack_vs(Tuple, Prefix) ->
    Encoded = encode_elements(Tuple, 0),
    case incomplete_versionstamp_positions(Encoded, 0, []) of
        {_Size, [PositionInTuple]} ->
            Position = PositionInTuple + size(Prefix),
            iolist_to_binary([Prefix, Encoded, <<Position:32/unsigned-little>>]);
        {_Size, []} ->
            erlang:error({redwall_tuple_error, missing_incomplete_versionstamp});
        {_Size, [_Position, _OtherPosition | _Positions]} ->
            erlang:error({redwall_tuple_error, multiple_incomplete_versionstamps})
    end.

%% Returns the size of the encoded elements, and the position of each
%% incomplete versionstamp in them. The position of a versionstamp is the
%% position of the byte after its type code.
-spec incomplete_versionstamp_positions(iolist(), non_neg_integer(), [non_neg_integer()]) ->
    {non_neg_integer(), [non_neg_integer()]}.
incomplete_versionstamp_positions([], Size, Positions) ->
    {Size, Positions};
incomplete_versionstamp_positions(
    [<<?VERSIONSTAMP>>, <<?INCOMPLETE_VERSION:80>> | Rest], Size, Positions
) ->
    incomplete_versionstamp_positions(Rest, Size + 11, [Size + 1 | Positions]);
incomplete_versionstamp_positions(
    [<<?VERSIONSTAMP_TX_ORDER>>, <<?INCOMPLETE_VERSION:80, _TxOrder:16>> | Rest], Size, Positions
) ->
    incomplete_versionstamp_positions(Rest, Size + 13, [Size + 1 | Positions]);
incomplete_versionstamp_positions([Nested | Rest], Size, Positions) when is_list(Nested) ->
    {SizeWithNested, PositionsWithNested} =
        incomplete_versionstamp_positions(Nested, Size, Positions),
    incomplete_versionstamp_positions(Rest, SizeWithNested, PositionsWithNested);
incomplete_versionstamp_positions([Bin | Rest], Size, Positions) when is_binary(Bin) ->
    incomplete_versionstamp_positions(Rest, Size + size(Bin), Positions).

-spec encode_elements(tuple(), non_neg_integer()) -> [iodata()].
encode_elements(Tuple, Depth) ->
    [encode_element(Element, Depth) || Element <- tuple_to_list(Tuple)].

%% `Depth' is the number of tuples around the tuple of the element. A null
%% in a nested tuple has the byte `?ESCAPE' after it, because the byte
%% `?NULL' alone ends a nested tuple.
-spec encode_element(elem(), non_neg_integer()) -> iodata().
encode_element(null, 0) ->
    <<?NULL>>;
encode_element(null, Depth) when Depth > 0 ->
    <<?NULL, ?ESCAPE>>;
encode_element(false, _Depth) ->
    <<?FALSE>>;
encode_element(true, _Depth) ->
    <<?TRUE>>;
encode_element({utf8, Bin}, _Depth) when is_binary(Bin) ->
    [<<?STRING>>, escape_nulls(Bin), <<?NULL>>];
encode_element({float, Float} = Tagged, _Depth) when is_float(Float) ->
    [<<?FLOAT>>, encode_float(Tagged)];
encode_element({float, _Tag, _Bits} = Tagged, _Depth) ->
    [<<?FLOAT>>, encode_float(Tagged)];
encode_element({double, _Tag, _Bits} = Tagged, _Depth) ->
    [<<?DOUBLE>>, encode_float(Tagged)];
encode_element({uuid, <<_:16/binary>> = Uuid}, _Depth) ->
    [<<?UUID>>, Uuid];
encode_element({id64, Int}, _Depth) ->
    [<<?IDENTIFIER>>, <<Int:64/big>>];
encode_element({versionstamp, Id, Batch}, _Depth) ->
    [<<?VERSIONSTAMP>>, <<Id:64/big, Batch:16/big>>];
encode_element({versionstamp, Id, Batch, TxOrder}, _Depth) ->
    [<<?VERSIONSTAMP_TX_ORDER>>, <<Id:64/big, Batch:16/big, TxOrder:16/big>>];
encode_element(Bin, _Depth) when is_binary(Bin) ->
    [<<?BYTES>>, escape_nulls(Bin), <<?NULL>>];
encode_element(Int, _Depth) when is_integer(Int), Int < 0 ->
    encode_negative_integer(Int);
encode_element(0, _Depth) ->
    <<?INT_ZERO>>;
encode_element(Int, _Depth) when is_integer(Int), Int > 0 ->
    encode_positive_integer(Int);
encode_element(Double, _Depth) when is_float(Double) ->
    [<<?DOUBLE>>, encode_float(Double)];
encode_element(Tuple, Depth) when is_tuple(Tuple) ->
    [<<?NESTED>>, encode_elements(Tuple, Depth + 1), <<?NULL>>];
encode_element(BadTerm, _Depth) ->
    erlang:error({invalid_tuple_term, BadTerm}).

-spec escape_nulls(binary()) -> binary().
escape_nulls(Bin) ->
    binary:replace(Bin, <<?NULL>>, <<?NULL, ?ESCAPE>>, [global]).

%% The sign bit of a positive float is set, and every bit of a negative
%% float is inverted. The encodings are then in the order of the floats.
-spec encode_float(elem()) -> binary().
encode_float(Float) ->
    case redwall_float:encode(Float) of
        <<0:1, WithoutSign:7, Rest/binary>> ->
            <<1:1, WithoutSign:7, Rest/binary>>;
        <<1:1, _:7, _/binary>> = Negative ->
            invert_bits(Negative)
    end.

%% The bytes of the absolute value are inverted. The encodings are then in
%% the order of the negative integers.
-spec encode_negative_integer(neg_integer()) -> iodata().
encode_negative_integer(Int) ->
    Inverted = invert_bits(binary:encode_unsigned(-Int)),
    case size(Inverted) of
        Size when Size =< 8 ->
            [<<(?INT_ZERO - Size)>>, Inverted];
        Size when Size =< 255 ->
            [<<?NEGATIVE_INT_LONG, (Size bxor 16#FF)>>, Inverted]
    end.

-spec encode_positive_integer(pos_integer()) -> iodata().
encode_positive_integer(Int) ->
    Bytes = binary:encode_unsigned(Int),
    case size(Bytes) of
        Size when Size =< 8 ->
            [<<(?INT_ZERO + Size)>>, Bytes];
        Size when Size =< 255 ->
            [<<?POSITIVE_INT_LONG, Size>>, Bytes]
    end.

-if(?DOCATTRS).
-doc """
Decodes the binary into a tuple.

## Examples

```erlang
1> redwall_tuple:unpack(redwall_tuple:pack({})).
{}
```

```erlang
1> redwall_tuple:unpack(redwall_tuple:pack({<<"hello">>, 42})).
{<<"hello">>,42}
```
""".
-endif.
-spec unpack(binary()) -> tuple().
unpack(Binary) ->
    unpack(Binary, <<>>).

-if(?DOCATTRS).
-doc """
Decodes the binary into a prefix and tuple.

## Examples

```erlang
1> redwall_tuple:unpack(redwall_tuple:pack({}, <<"foo">>), <<"foo">>).
{}
```

```erlang
1> redwall_tuple:unpack(redwall_tuple:pack({<<"hello">>, 42}, <<"foo">>), <<"foo">>).
{<<"hello">>,42}
```
""".
-endif.
-spec unpack(binary(), binary()) -> tuple().
unpack(Binary, Prefix) ->
    PrefixSize = size(Prefix),
    case Binary of
        <<Prefix:PrefixSize/binary, Packed/binary>> ->
            {Elements, <<>>} = decode_elements(Packed, 0),
            list_to_tuple(Elements);
        _ ->
            erlang:error({redwall_tuple_error, invalid_unpack_prefix})
    end.

%% Returns the elements up to the end of the tuple, and the binary after
%% the tuple. The tuple at the depth 0 ends at the end of the binary. A
%% nested tuple ends at a byte `?NULL' that the byte `?ESCAPE' does not
%% follow.
-spec decode_elements(binary(), non_neg_integer()) -> {[elem()], binary()}.
decode_elements(<<>>, 0) ->
    {[], <<>>};
decode_elements(<<?NULL, ?ESCAPE, Rest/binary>>, Depth) when Depth > 0 ->
    {Elements, Tail} = decode_elements(Rest, Depth),
    {[null | Elements], Tail};
decode_elements(<<?NULL, Rest/binary>>, Depth) when Depth > 0 ->
    {[], Rest};
decode_elements(<<?NESTED, Rest/binary>>, Depth) ->
    {NestedElements, AfterNested} = decode_elements(Rest, Depth + 1),
    {Elements, Tail} = decode_elements(AfterNested, Depth),
    {[list_to_tuple(NestedElements) | Elements], Tail};
decode_elements(Packed, Depth) ->
    {Element, Rest} = decode_element(Packed),
    {Elements, Tail} = decode_elements(Rest, Depth),
    {[Element | Elements], Tail}.

%% Returns the first element, which is not a nested tuple, and the binary
%% after the element.
-spec decode_element(binary()) -> {elem(), binary()}.
decode_element(<<?NULL, Rest/binary>>) ->
    {null, Rest};
decode_element(<<?BYTES, Rest/binary>>) ->
    decode_null_terminated(Rest, 0, []);
decode_element(<<?STRING, Rest/binary>>) ->
    {Bin, Tail} = decode_null_terminated(Rest, 0, []),
    {{utf8, Bin}, Tail};
decode_element(<<Code, _/binary>> = Packed) when
    Code >= ?NEGATIVE_INT_LONG, Code =< ?POSITIVE_INT_LONG
->
    decode_integer(Packed);
decode_element(<<?FLOAT, Bits:4/binary, Rest/binary>>) ->
    {decode_float(Bits), Rest};
decode_element(<<?DOUBLE, Bits:8/binary, Rest/binary>>) ->
    {decode_float(Bits), Rest};
decode_element(<<?FALSE, Rest/binary>>) ->
    {false, Rest};
decode_element(<<?TRUE, Rest/binary>>) ->
    {true, Rest};
decode_element(<<?UUID, Uuid:16/binary, Rest/binary>>) ->
    {{uuid, Uuid}, Rest};
decode_element(<<?IDENTIFIER, Id:64/big, Rest/binary>>) ->
    {{id64, Id}, Rest};
decode_element(<<?VERSIONSTAMP, Id:64/big, Batch:16/big, Rest/binary>>) ->
    {{versionstamp, Id, Batch}, Rest};
decode_element(<<?VERSIONSTAMP_TX_ORDER, Id:64/big, Batch:16/big, TxOrder:16/big, Rest/binary>>) ->
    {{versionstamp, Id, Batch, TxOrder}, Rest}.

%% Returns the bytes up to the byte `?NULL' that ends them, without the
%% byte `?ESCAPE' after each other byte `?NULL', and the binary after the
%% end. `Start' is the position of the first byte that is not yet
%% examined, and `Unescaped' has the bytes before it.
-spec decode_null_terminated(binary(), non_neg_integer(), iolist()) -> {binary(), binary()}.
decode_null_terminated(Packed, Start, Unescaped) ->
    case binary:match(Packed, <<?NULL>>, [{scope, {Start, byte_size(Packed) - Start}}]) of
        nomatch ->
            erlang:error({invalid_null_termination, Packed});
        {NullAt, _Length} ->
            Part = binary:part(Packed, Start, NullAt - Start),
            case Packed of
                <<_:NullAt/binary, ?NULL, ?ESCAPE, _/binary>> ->
                    decode_null_terminated(Packed, NullAt + 2, [Unescaped, Part, <<?NULL>>]);
                <<_:NullAt/binary, ?NULL, Rest/binary>> ->
                    {iolist_to_binary([Unescaped, Part]), Rest}
            end
    end.

-spec decode_integer(binary()) -> {integer(), binary()}.
decode_integer(<<?NEGATIVE_INT_LONG, InvertedSize, Rest/binary>>) ->
    decode_negative_integer(Rest, InvertedSize bxor 16#FF);
decode_integer(<<Code, Rest/binary>>) when Code > ?NEGATIVE_INT_LONG, Code < ?INT_ZERO ->
    decode_negative_integer(Rest, ?INT_ZERO - Code);
decode_integer(<<?INT_ZERO, Rest/binary>>) ->
    {0, Rest};
decode_integer(<<Code, Rest/binary>>) when Code > ?INT_ZERO, Code < ?POSITIVE_INT_LONG ->
    decode_positive_integer(Rest, Code - ?INT_ZERO);
decode_integer(<<?POSITIVE_INT_LONG, Size, Rest/binary>>) ->
    decode_positive_integer(Rest, Size).

-spec decode_negative_integer(binary(), non_neg_integer()) -> {integer(), binary()}.
decode_negative_integer(Packed, Size) ->
    case Packed of
        <<Inverted:Size/integer-unit:8, Rest/binary>> ->
            {Inverted - (1 bsl (Size * 8)) + 1, Rest};
        _ ->
            erlang:error({invalid_negative_int, Size, Packed})
    end.

-spec decode_positive_integer(binary(), non_neg_integer()) -> {integer(), binary()}.
decode_positive_integer(Packed, Size) ->
    case Packed of
        <<Int:Size/integer-unit:8, Rest/binary>> ->
            {Int, Rest};
        _ ->
            erlang:error({invalid_positive_int, Size, Packed})
    end.

-spec decode_float(binary()) ->
    float() | {float, float()} | {float, float_tag(), <<_:32>>} | {double, float_tag(), <<_:64>>}.
decode_float(<<0:1, _:7, _/binary>> = Negative) ->
    redwall_float:decode(invert_bits(Negative));
decode_float(<<FirstByte, Rest/binary>>) ->
    redwall_float:decode(<<(FirstByte bxor 16#80), Rest/binary>>).

-if(?DOCATTRS).
-doc """
Returns a `{StartKey, EndKey}` pair of binaries that includes all possible sub-tuples.
""".
-endif.
-spec range(tuple()) -> {binary(), binary()}.
range(Tuple) ->
    range(Tuple, <<>>).

-if(?DOCATTRS).
-doc """
With prefix, returns a `{StartKey, EndKey}` pair of binaries that includes all possible sub-tuples.
""".
-endif.
-spec range(tuple(), binary()) -> {binary(), binary()}.
range(Tuple, Prefix) ->
    Base = pack(Tuple, Prefix),
    {<<Base/binary, 16#00>>, <<Base/binary, 16#FF>>}.

-if(?DOCATTRS).
-doc """
Compares 2 Erlang tuples with the ordering defined by the tuple layer.

## Return

- `0` if both tuples compare as equal.
- `-1` if the left tuple is less than the right tuple.
- `1` if the left tuple is greater than the right tuple.

## Examples

The ordering isn't equivalent to the Erlang term ordering:

```erlang
1> lists:sort(fun(A, B) -> redwall_tuple:compare(A, B) =< 0 end, [{1}, {null}]).
[{null},{1}]
2> lists:sort([{1}, {null}]).
[{1},{null}]
```
""".
-endif.
-spec compare(tuple(), tuple()) -> order().
compare(TupleA, TupleB) when is_tuple(TupleA), is_tuple(TupleB) ->
    compare_elements(tuple_to_list(TupleA), tuple_to_list(TupleB)).

-spec compare_elements([elem()], [elem()]) -> order().
compare_elements([], []) ->
    0;
compare_elements([], [_ | _]) ->
    -1;
compare_elements([_ | _], []) ->
    1;
compare_elements([ElementA | RestA], [ElementB | RestB]) ->
    case compare_element(ElementA, ElementB) of
        0 ->
            compare_elements(RestA, RestB);
        Order ->
            Order
    end.

-spec compare_element(elem(), elem()) -> order().
compare_element(ElementA, ElementB) ->
    CodeA = type_code(ElementA),
    CodeB = type_code(ElementB),
    case compare_terms(CodeA, CodeB) of
        0 ->
            compare_same_type(CodeA, ElementA, ElementB);
        Order ->
            Order
    end.

-spec type_code(elem()) -> byte().
type_code(null) ->
    ?NULL;
type_code(<<_/binary>>) ->
    ?BYTES;
type_code({utf8, <<_/binary>>}) ->
    ?STRING;
type_code(Int) when is_integer(Int) ->
    ?INT_ZERO;
type_code({float, Float}) when is_float(Float) ->
    ?FLOAT;
type_code({float, _Tag, Bits}) when is_binary(Bits) ->
    ?FLOAT;
type_code(Double) when is_float(Double) ->
    ?DOUBLE;
type_code({double, _Tag, Bits}) when is_binary(Bits) ->
    ?DOUBLE;
type_code(false) ->
    ?FALSE;
type_code(true) ->
    ?TRUE;
type_code({uuid, <<_:16/binary>>}) ->
    ?UUID;
type_code({id64, _Id}) ->
    ?IDENTIFIER;
type_code({versionstamp, _Id, _Batch}) ->
    ?VERSIONSTAMP;
type_code({versionstamp, _Id, _Batch, _TxOrder}) ->
    ?VERSIONSTAMP_TX_ORDER;
type_code(Tuple) when is_tuple(Tuple) ->
    ?NESTED;
type_code(Bad) ->
    erlang:error({invalid_tuple_element, Bad}).

%% Two floats are in the order of their encodings. Two elements of another
%% type that is not a nested tuple are in the order of the Erlang terms.
-spec compare_same_type(byte(), elem(), elem()) -> order().
compare_same_type(?NULL, _NullA, _NullB) ->
    0;
compare_same_type(?FLOAT, FloatA, FloatB) ->
    compare_terms(pack({FloatA}), pack({FloatB}));
compare_same_type(?DOUBLE, DoubleA, DoubleB) ->
    compare_terms(pack({DoubleA}), pack({DoubleB}));
compare_same_type(?NESTED, TupleA, TupleB) ->
    compare(TupleA, TupleB);
compare_same_type(_Code, ElementA, ElementB) ->
    compare_terms(ElementA, ElementB).

-spec compare_terms(term(), term()) -> order().
compare_terms(TermA, TermB) when TermA < TermB ->
    -1;
compare_terms(TermA, TermB) when TermA > TermB ->
    1;
compare_terms(_TermA, _TermB) ->
    0.

-spec invert_bits(binary()) -> binary().
invert_bits(Bin) ->
    <<<<(Byte bxor 16#FF)>> || <<Byte>> <= Bin>>.

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").

fdb_vectors_test() ->
    % These are all from the tuple layer spec:
    %     https://github.com/apple/foundationdb/blob/master/design/tuple.md
    Cases = [
        {
            {null},
            <<0>>
        },
        {
            {<<"foo", 16#00, "bar">>},
            <<16#01, "foo", 16#00, 16#FF, "bar", 16#00>>
        },
        {
            {{utf8, unicode:characters_to_binary(["F", 16#D4, "O", 16#00, "bar"])}},
            <<16#02, "F", 16#C3, 16#94, "O", 16#00, 16#FF, "bar", 16#00>>
        },
        {
            {{<<"foo", 16#00, "bar">>, null, {}}},
            <<16#05, 16#01, "foo", 16#00, 16#FF, "bar", 16#00, 16#00, 16#FF, 16#05, 16#00, 16#00>>
        },
        {
            {-5551212},
            <<16#11, 16#AB, 16#4B, 16#93>>
        },
        {
            {{float, -42.0}},
            <<16#20, 16#3D, 16#D7, 16#FF, 16#FF>>
        }
    ],
    lists:foreach(
        fun({Test, Expect}) ->
            ?assertEqual(Expect, pack(Test)),
            ?assertEqual(Test, unpack(pack(Test)))
        end,
        Cases
    ).

bindingstester_discoveries_test() ->
    Pairs = [
        {<<33, 134, 55, 204, 184, 171, 21, 15, 128>>, {1.048903115625475e-278}}
    ],
    lists:foreach(
        fun({Packed, Unpacked}) ->
            ?assertEqual(Packed, pack(Unpacked)),
            ?assertEqual(Unpacked, unpack(Packed))
        end,
        Pairs
    ),

    PackUnpackCases = [
        {-87469399449579948399912777925908893746277401541675257432930}
    ],
    lists:foreach(
        fun(Test) ->
            ?assertEqual(Test, unpack(pack(Test)))
        end,
        PackUnpackCases
    ),

    UnpackPackCases = [
        <<33, 134, 55, 204, 184, 171, 21, 15, 128>>
    ],
    lists:foreach(
        fun(Test) ->
            ?assertEqual(Test, pack(unpack(Test)))
        end,
        UnpackPackCases
    ).

-endif.
