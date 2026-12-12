%% @doc The mapper of a mapped range read.
%%
%% A mapped range read (`redwall:get_mapped_range/5') reads a key range,
%% and performs a second read for each row of the range. The mapper
%% describes how the key of the second read is built from the key and the
%% value of the row. This module evaluates a mapper. The StorageServer
%% calls it for each row (see "Mapped range" in {@link redwall_storage}).
%%
%% == Kinds of mapper ==
%%
%% <ul>
%% <li>`{tuple, Binary}': the mapper of FoundationDB. `Binary' is a tuple
%%   of the tuple layer. This module follows `preprocessMappedKey' and
%%   `constructMappedKey' of `fdbserver/storageserver.actor.cpp' of
%%   FoundationDB 7.3.62.</li>
%% <li>`{term, Term}': reserved for a mapper that is an Erlang term.
%%   redwall defines no such mapper yet, and `compile/1' returns
%%   `{error, unsupported_mapper}' for it. FoundationDB has no such
%%   mapper. This part is not in the paper.</li>
%% </ul>
%%
%% == The mapper of FoundationDB ==
%%
%% The mapper is a packed tuple. The mapped key is a packed tuple with one
%% element for each element of the mapper, in the order of the mapper:
%%
%% <ul>
%% <li>`{K[i]}': element `i' of the key of the row. The key of the row
%%   must be a packed tuple. The first element has the index 0.</li>
%% <li>`{V[i]}': element `i' of the value of the row. The value of the row
%%   must be a packed tuple.</li>
%% <li>`{...}': adds no element. It is allowed only as the last element.
%%   With it, the second read is a read of every key that starts with the
%%   mapped key. Without it, the second read is a read of the mapped
%%   key.</li>
%% <li>A string with `{{' or `}}': the string with each `{{' replaced by
%%   `{' and each `}}' replaced by `}'. The result is a byte string, also
%%   when the element of the mapper is a Unicode string.</li>
%% <li>Another element, of any type: the element itself.</li>
%% </ul>
%%
%% The three forms with braces are recognised in a byte string and in a
%% Unicode string. An element of the key or of the value is copied with
%% its encoding, so it can have any type of the tuple layer.
%%
%% The index is read as `std::stoi' reads it: white space, an optional
%% sign, and digits. Characters after the digits are ignored, so `{K[1x]}'
%% has the index 1. `{K[]}' has 5 characters and is a literal, as in
%% FoundationDB.
%%
%% == Errors ==
%%
%% <ul>
%% <li>`mapper_not_tuple' (2043): the mapper is not a packed tuple.</li>
%% <li>`mapper_bad_range_descriptor' (2032): `{...}' is not the last
%%   element, or `{...}' is the only element.</li>
%% <li>`mapper_bad_index' (2030): the index is not a number, or the key or
%%   the value has no element with that index.</li>
%% <li>`key_not_tuple' (2041) and `value_not_tuple' (2042): the mapper
%%   uses the key or the value of a row, and it is not a packed
%%   tuple.</li>
%% </ul>
%%
%% `compile/1' returns the first two errors. `key/3' returns the other
%% errors for a row, so a range without rows gives no such error, as in
%% FoundationDB.
%%
%% == Differences from FoundationDB ==
%%
%% <ul>
%% <li>A mapper with `{...}' as the only element gives
%%   `mapper_bad_range_descriptor'. The StorageServer of FoundationDB
%%   fails an assertion for it (`strinc' of an empty key).</li>
%% <li>This module accepts every type code of the tuple layer
%%   specification (`design/tuple.md'). `Tuple::unpack' of FoundationDB
%%   7.3.62 accepts a part of them.</li>
%% </ul>
-module(redwall_mapper).

-export([compile/1, key/3, mode/1, range/2, code/1]).
-export([elements/1]).
-export_type([mapper/0, compiled/0, reason/0]).

-include("redwall_tuple.hrl").

-type mapper() :: {tuple, binary()} | {term, term()}.

%% `point': the second read is a read of the mapped key. `range': the
%% second read is a read of the keys that start with the mapped key.
-type mode() :: point | range.

-type index() :: non_neg_integer() | bad.
-type part() :: {literal, binary()} | {key, index()} | {value, index()}.

-opaque compiled() :: {mode(), [part()]}.

-type reason() ::
    mapper_not_tuple
    | mapper_bad_range_descriptor
    | mapper_bad_index
    | key_not_tuple
    | value_not_tuple
    | unsupported_mapper.

%% The key or the value of a row. `key/3' splits a packed tuple into its
%% elements at the first part of the mapper that uses the tuple.
-type row_term() :: {not_split, term()} | {elements, [binary()]}.

%% The largest `int' of `std::stoi'.
-define(LARGEST_INDEX, 16#7FFFFFFF).

%% @doc Examines the mapper once for a read.
-spec compile(mapper() | term()) -> {ok, compiled()} | {error, reason()}.
compile({tuple, Mapper}) when is_binary(Mapper) ->
    case elements(Mapper) of
        {ok, Elements} ->
            compile_elements(Elements, []);
        error ->
            {error, mapper_not_tuple}
    end;
compile({term, _Term}) ->
    {error, unsupported_mapper};
compile(_Other) ->
    {error, mapper_not_tuple}.

-spec compile_elements([binary()], [part()]) -> {ok, compiled()} | {error, reason()}.
compile_elements([], Parts) ->
    {ok, {point, lists:reverse(Parts)}};
compile_elements([<<?BYTES, _/binary>> = Raw | Elements], Parts) ->
    compile_string(Raw, Elements, Parts);
compile_elements([<<?STRING, _/binary>> = Raw | Elements], Parts) ->
    compile_string(Raw, Elements, Parts);
compile_elements([Raw | Elements], Parts) ->
    compile_elements(Elements, [{literal, Raw} | Parts]).

%% A string with `{{' or `}}' is a literal, also when the string without
%% them has the form of a placeholder.
compile_string(Raw, Elements, Parts) ->
    String = string_content(Raw),
    case has_escaped_brace(String) of
        true ->
            Literal = {literal, packed_bytes(unescape_braces(String))},
            compile_elements(Elements, [Literal | Parts]);
        false ->
            compile_placeholder(placeholder(String), Raw, Elements, Parts)
    end.

%% The content of a packed byte string or Unicode string.
string_content(<<_Code, Rest/binary>>) ->
    Escaped = binary:part(Rest, 0, byte_size(Rest) - 1),
    binary:replace(Escaped, <<?NULL, ?ESCAPE>>, <<?NULL>>, [global]).

has_escaped_brace(String) ->
    binary:match(String, [<<"{{">>, <<"}}">>]) =/= nomatch.

unescape_braces(String) ->
    OpenUnescaped = binary:replace(String, <<"{{">>, <<"{">>, [global]),
    binary:replace(OpenUnescaped, <<"}}">>, <<"}">>, [global]).

packed_bytes(String) ->
    Escaped = binary:replace(String, <<?NULL>>, <<?NULL, ?ESCAPE>>, [global]),
    <<?BYTES, Escaped/binary, ?NULL>>.

%% `singleKeyOrValue' and `rangeQuery' of FoundationDB.
placeholder(<<"{...}">>) ->
    range;
placeholder(<<"{K[", IndexAndEnd/binary>>) ->
    indexed_placeholder(key, IndexAndEnd);
placeholder(<<"{V[", IndexAndEnd/binary>>) ->
    indexed_placeholder(value, IndexAndEnd);
placeholder(_String) ->
    literal.

indexed_placeholder(Source, IndexAndEnd) when byte_size(IndexAndEnd) > 2 ->
    IndexSize = byte_size(IndexAndEnd) - 2,
    case IndexAndEnd of
        <<Index:IndexSize/binary, "]}">> ->
            {Source, parse_index(Index)};
        _ ->
            literal
    end;
indexed_placeholder(_Source, _TooShort) ->
    literal.

%% The index as `std::stoi' reads it. An index below 0 is `bad'.
parse_index(<<" ", Rest/binary>>) ->
    parse_index(Rest);
parse_index(<<Space, Rest/binary>>) when Space >= $\t, Space =< $\r ->
    parse_index(Rest);
parse_index(<<"+", Rest/binary>>) ->
    parse_digits(Rest);
parse_index(<<"-", Rest/binary>>) ->
    case parse_digits(Rest) of
        0 ->
            0;
        _NegativeOrBad ->
            bad
    end;
parse_index(Rest) ->
    parse_digits(Rest).

parse_digits(<<Digit, Rest/binary>>) when Digit >= $0, Digit =< $9 ->
    parse_more_digits(Rest, Digit - $0);
parse_digits(_NoDigit) ->
    bad.

%% `std::stoi' fails for a number above the largest `int'.
parse_more_digits(<<Digit, Rest/binary>>, Number) when
    Digit >= $0, Digit =< $9, Number * 10 + Digit - $0 =< ?LARGEST_INDEX
->
    parse_more_digits(Rest, Number * 10 + Digit - $0);
parse_more_digits(<<Digit, _Rest/binary>>, _Number) when Digit >= $0, Digit =< $9 ->
    bad;
parse_more_digits(_NoDigit, Number) ->
    Number.

%% The range descriptor `{...}' is allowed only as the last element, and
%% not as the only element.
compile_placeholder(range, _Raw, [], [_ | _] = Parts) ->
    {ok, {range, lists:reverse(Parts)}};
compile_placeholder(range, _Raw, _Elements, _Parts) ->
    {error, mapper_bad_range_descriptor};
compile_placeholder(literal, Raw, Elements, Parts) ->
    compile_elements(Elements, [{literal, Raw} | Parts]);
compile_placeholder(Part, _Raw, Elements, Parts) ->
    compile_elements(Elements, [Part | Parts]).

-spec mode(compiled()) -> mode().
mode({Mode, _Parts}) ->
    Mode.

%% @doc Returns the mapped key of a row.
-spec key(compiled(), Key :: term(), Value :: term()) -> {ok, binary()} | {error, reason()}.
key({_Mode, Parts}, Key, Value) ->
    mapped_key(Parts, {not_split, Key}, {not_split, Value}, []).

-spec mapped_key([part()], row_term(), row_term(), [binary()]) ->
    {ok, binary()} | {error, reason()}.
mapped_key([], _Key, _Value, Encoded) ->
    {ok, iolist_to_binary(lists:reverse(Encoded))};
mapped_key([{literal, Raw} | Parts], Key, Value, Encoded) ->
    mapped_key(Parts, Key, Value, [Raw | Encoded]);
mapped_key([{_Source, bad} | _Parts], _Key, _Value, _Encoded) ->
    {error, mapper_bad_index};
mapped_key([{key, Index} | Parts], Key, Value, Encoded) ->
    case element_of_row_term(Index, Key) of
        {ok, Raw, Elements} ->
            mapped_key(Parts, {elements, Elements}, Value, [Raw | Encoded]);
        not_tuple ->
            {error, key_not_tuple};
        bad_index ->
            {error, mapper_bad_index}
    end;
mapped_key([{value, Index} | Parts], Key, Value, Encoded) ->
    case element_of_row_term(Index, Value) of
        {ok, Raw, Elements} ->
            mapped_key(Parts, Key, {elements, Elements}, [Raw | Encoded]);
        not_tuple ->
            {error, value_not_tuple};
        bad_index ->
            {error, mapper_bad_index}
    end.

-spec element_of_row_term(non_neg_integer(), row_term()) ->
    {ok, binary(), [binary()]} | not_tuple | bad_index.
element_of_row_term(Index, {elements, Elements}) ->
    element_at_index(Index, Elements);
element_of_row_term(Index, {not_split, Packed}) when is_binary(Packed) ->
    case elements(Packed) of
        {ok, Elements} ->
            element_at_index(Index, Elements);
        error ->
            not_tuple
    end;
element_of_row_term(_Index, {not_split, _NoBinary}) ->
    not_tuple.

element_at_index(Index, Elements) when Index < length(Elements) ->
    {ok, lists:nth(Index + 1, Elements), Elements};
element_at_index(_Index, _Elements) ->
    bad_index.

%% @doc Returns the key range `{Begin, End}' of the second read: the keys
%% `K' with `Begin =< K' and `K < End'. For `point' the range has the
%% mapped key only. For `range' the range has every key that starts with
%% the mapped key (`prefixRange' of FoundationDB).
-spec range(mode(), binary()) -> {binary(), binary()}.
range(point, Mapped) ->
    {Mapped, <<Mapped/binary, 0>>};
range(range, Mapped) ->
    redwall_key:range(Mapped).

%% @doc Returns the error code of FoundationDB for a reason
%% (`flow/include/flow/error_definitions.h'). The code 2108 is
%% `unsupported_operation'.
-spec code(reason()) -> pos_integer().
code(mapper_bad_index) ->
    2030;
code(mapper_bad_range_descriptor) ->
    2032;
code(key_not_tuple) ->
    2041;
code(value_not_tuple) ->
    2042;
code(mapper_not_tuple) ->
    2043;
code(unsupported_mapper) ->
    2108.

%% @doc Splits a packed tuple into its elements. Each element keeps its
%% encoding (`Tuple::subTupleRawString' of FoundationDB). The result is
%% `error' if the binary is not a packed tuple.
-spec elements(binary()) -> {ok, [binary()]} | error.
elements(Packed) ->
    elements(Packed, []).

elements(<<>>, Elements) ->
    {ok, lists:reverse(Elements)};
elements(Packed, Elements) ->
    case element_size(Packed) of
        Size when is_integer(Size), Size =< byte_size(Packed) ->
            <<Raw:Size/binary, Rest/binary>> = Packed,
            elements(Rest, [Raw | Elements]);
        _ErrorOrTooShort ->
            error
    end.

%% The number of bytes of the first element. The sizes are from
%% `design/tuple.md' of FoundationDB.
-spec element_size(binary()) -> pos_integer() | error.
element_size(<<?NULL, _/binary>>) ->
    1;
element_size(<<?BYTES, Rest/binary>>) ->
    string_size(Rest, 1);
element_size(<<?STRING, Rest/binary>>) ->
    string_size(Rest, 1);
element_size(<<?NESTED, Rest/binary>>) ->
    nested_size(Rest, 1);
element_size(<<?NEGATIVE_INT_LONG, InvertedLength, _/binary>>) ->
    2 + (InvertedLength bxor 16#FF);
element_size(<<?POSITIVE_INT_LONG, Length, _/binary>>) ->
    2 + Length;
element_size(<<Code, _/binary>>) when Code > ?NEGATIVE_INT_LONG, Code < ?POSITIVE_INT_LONG ->
    1 + abs(Code - ?INT_ZERO);
element_size(<<?FLOAT, _/binary>>) ->
    5;
element_size(<<?DOUBLE, _/binary>>) ->
    9;
element_size(<<?FALSE, _/binary>>) ->
    1;
element_size(<<?TRUE, _/binary>>) ->
    1;
element_size(<<?UUID, _/binary>>) ->
    17;
element_size(<<?IDENTIFIER, _/binary>>) ->
    9;
element_size(<<?VERSIONSTAMP, _/binary>>) ->
    11;
element_size(<<?VERSIONSTAMP_TX_ORDER, _/binary>>) ->
    13;
element_size(_Other) ->
    error.

%% A string ends at a 0 byte that is not followed by 0xFF. `Size' is the
%% number of bytes of the element before `Packed'.
string_size(<<?NULL, ?ESCAPE, Rest/binary>>, Size) ->
    string_size(Rest, Size + 2);
string_size(<<?NULL, _/binary>>, Size) ->
    Size + 1;
string_size(<<_, Rest/binary>>, Size) ->
    string_size(Rest, Size + 1);
string_size(<<>>, _Size) ->
    error.

%% A nested tuple ends at a 0 byte that is not followed by 0xFF. A null
%% in a nested tuple is the two bytes 0 and 0xFF.
nested_size(<<?NULL, ?ESCAPE, Rest/binary>>, Size) ->
    nested_size(Rest, Size + 2);
nested_size(<<?NULL, _/binary>>, Size) ->
    Size + 1;
nested_size(<<>>, _Size) ->
    error;
nested_size(Packed, Size) ->
    case element_size(Packed) of
        ElementSize when is_integer(ElementSize), ElementSize =< byte_size(Packed) ->
            <<_:ElementSize/binary, Rest/binary>> = Packed,
            nested_size(Rest, Size + ElementSize);
        _ErrorOrTooShort ->
            error
    end.
