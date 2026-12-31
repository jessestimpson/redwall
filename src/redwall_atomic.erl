%% @doc The atomic operations.
%%
%% An atomic operation changes the value of a key without a read of the key
%% by the client. The transaction has the mutation `{atomic, Key, Op, Param}'.
%% Each StorageServer computes the new value from the value that the key has
%% when the StorageServer applies the mutation. The transaction gets no read
%% conflict key, so two transactions with an atomic operation on one key do not
%% conflict with each other.
%%
%% The result of `apply/3' depends only on its arguments. Each StorageServer
%% applies the mutations in the same order, so each StorageServer computes the
%% same value. The client uses the same function for the reads of a transaction
%% that has performed an atomic operation.
%%
%% == Operations ==
%%
%% `Param' is an integer or a binary for `add', `bit_and', `bit_or', `bit_xor',
%% `min' and `max'. These operations store `Param' if the key has no value.
%%
%% <ul>
%% <li>With an integer, the value is an integer, and the operation is the
%%   operation on Erlang integers. The value has no limit of size.</li>
%% <li>With a binary, the value is a binary, and the operation is the operation
%%   of FoundationDB 7.3 (`fdbclient/Atomic.h'). The two binaries are unsigned
%%   integers in little-endian order. The value is first truncated to the size
%%   of `Param', or extended with zeros. The result has the size of `Param'. An
%%   `add' that overflows wraps.</li>
%% </ul>
%%
%% The other operations:
%%
%% <ul>
%% <li>`byte_min' and `byte_max': the lower and the higher of two binaries in
%%   the order of the bytes. The operation stores `Param' if the key has no
%%   value.</li>
%% <li>`append_if_fits': the value followed by `Param', both binaries. The value
%%   does not change if the result has more than 100,000 bytes, which is the
%%   limit of FoundationDB for a value. The operation stores `Param' if the key
%%   has no value.</li>
%% <li>`compare_and_clear': clears the key if its value is identical (`=:=') to
%%   `Param', which is any term.</li>
%% </ul>
%%
%% == Value of another type ==
%%
%% An operation does not change a value of another type than the operation
%% needs, for example the value `<<1>>' with an `add' of the integer 1. The
%% StorageServer applies the operation after the commit, so the client gets no
%% error.
-module(redwall_atomic).

-include("redwall_eta.hrl").

-compile({no_auto_import, [apply/3]}).

-export([check/2, apply/3]).
-export_type([op/0, param/0]).

-type op() ::
    add
    | bit_and
    | bit_or
    | bit_xor
    | min
    | max
    | byte_min
    | byte_max
    | append_if_fits
    | compare_and_clear.
-type param() :: integer() | binary() | term().

%% VALUE_SIZE_LIMIT of `fdbclient/ClientKnobs.cpp', in bytes.
-define(VALUE_SIZE_LIMIT, 100000).

-define(IS_NUMERIC(Op),
    (Op =:= add orelse Op =:= bit_and orelse Op =:= bit_or orelse Op =:= bit_xor orelse
        Op =:= min orelse Op =:= max)
).

%% @doc Raises `badarg' if `Op' is not an operation or does not accept `Param'.
-spec check(op(), param()) -> ok.
check(Op, Param) when ?IS_NUMERIC(Op), is_integer(Param) ->
    ok;
check(Op, Param) when ?IS_NUMERIC(Op), is_binary(Param) ->
    ok;
check(Op, Param) when
    (Op =:= byte_min orelse Op =:= byte_max orelse Op =:= append_if_fits), is_binary(Param)
->
    ok;
check(compare_and_clear, _Param) ->
    ok;
check(_Op, _Param) ->
    error(badarg).

%% @doc Returns the value of a key after the operation. The second argument is
%% the value before the operation.
-spec apply(op(), {ok, term()} | not_found, param()) -> {ok, term()} | not_found.
apply(compare_and_clear, {ok, Param}, Param) ->
    not_found;
apply(compare_and_clear, Existing, _Param) ->
    Existing;
apply(_Op, not_found, Param) ->
    {ok, Param};
apply(Op, {ok, Value}, Param) when ?IS_NUMERIC(Op), is_integer(Value), is_integer(Param) ->
    {ok, integer(Op, Value, Param)};
apply(Op, {ok, Value}, Param) when ?IS_NUMERIC(Op), is_binary(Value), is_binary(Param) ->
    Size = byte_size(Param),
    Existing = binary:decode_unsigned(first_bytes(Value, Size), little),
    Result = integer(Op, Existing, binary:decode_unsigned(Param, little)),
    {ok, <<Result:Size/little-unit:8>>};
apply(byte_min, {ok, Value}, Param) when is_binary(Value) ->
    {ok, min(Value, Param)};
apply(byte_max, {ok, Value}, Param) when is_binary(Value) ->
    {ok, max(Value, Param)};
apply(append_if_fits, {ok, Value}, Param) when
    is_binary(Value), byte_size(Value) + byte_size(Param) =< ?VALUE_SIZE_LIMIT
->
    {ok, <<Value/binary, Param/binary>>};
apply(_Op, Existing, _Param) ->
    Existing.

first_bytes(Value, Size) ->
    binary:part(Value, 0, min(Size, byte_size(Value))).

integer(add, A, B) -> A + B;
integer(bit_and, A, B) -> A band B;
integer(bit_or, A, B) -> A bor B;
integer(bit_xor, A, B) -> A bxor B;
integer(min, A, B) -> min(A, B);
integer(max, A, B) -> max(A, B).
