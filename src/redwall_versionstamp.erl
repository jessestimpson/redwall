%% @doc Versionstamps in keys and values.
%%
%% The versionstamp of a transaction is its commit version and the index of the
%% transaction in its batch. Two committed transactions have two versionstamps,
%% and the versionstamps are in the order of the commits. The client does not
%% know the versionstamp before the commit, so it sends a template: a key or a
%% value with an incomplete versionstamp. The process of the epoch puts the
%% versionstamp in the template before the conflict check.
%%
%% A template has one of two forms:
%%
%% <ul>
%% <li>A term with one incomplete versionstamp: `{versionstamp,
%%   16#ffffffffffffffff, 16#ffff}' or `{versionstamp, 16#ffffffffffffffff,
%%   16#ffff, Order}'. These are the terms of the tuple layer. `incomplete/0' and
%%   `incomplete/1' return them. The incomplete versionstamp can be the term
%%   itself, or be at any depth in a list, in a tuple or in a value of a map. It
%%   cannot be in a key of a map. The committed term has the commit version and
%%   the index in the place of the two numbers.</li>
%% <li>A binary in the format of FoundationDB: its last 4 bytes are an offset in
%%   little-endian order, and the database replaces the 10 bytes at that offset.
%%   `redwall_tuple:pack_vs/1,2' returns such a binary. The committed binary does
%%   not have the last 4 bytes. It has the commit version in 8 bytes and the index
%%   in 2 bytes, both in big-endian order.</li>
%% </ul>
%%
%% A binary inside another term is not a template.
-module(redwall_versionstamp).

-include("redwall_eta.hrl").

-export([incomplete/0, incomplete/1, template/1, complete/2, bounds/2]).
-export_type([versionstamp/0, stamp/0, template/0]).

-define(MAX_VERSION, 16#ffffffffffffffff).
-define(MAX_INDEX, 16#ffff).

-type versionstamp() ::
    {versionstamp, Version :: non_neg_integer(), Index :: non_neg_integer()}
    | {versionstamp, Version :: non_neg_integer(), Index :: non_neg_integer(), Order :: term()}.
%% The commit version, and the index of the transaction in its batch.
-type stamp() :: {non_neg_integer(), non_neg_integer()}.

%% The place of the versionstamp: an offset in a binary, or the steps from the
%% term to the incomplete versionstamp. The process of the epoch then does not
%% search the term.
-type step() :: {element, pos_integer()} | {nth, non_neg_integer()} | {tail, pos_integer()} | {value, term()}.
-type place() :: {offset, non_neg_integer()} | {path, [step()]}.
%% `{none, Term}' is a term without a versionstamp.
-type template() :: {place() | none, term()}.

%% @doc Returns the incomplete versionstamp.
-spec incomplete() -> versionstamp().
incomplete() ->
    {versionstamp, ?MAX_VERSION, ?MAX_INDEX}.

%% @doc Returns the incomplete versionstamp with `Order' as its last element. A
%% transaction with several versionstamped keys gives each key another `Order',
%% for example the result of `redwall:get_next_tx_id/1'.
-spec incomplete(Order :: term()) -> versionstamp().
incomplete(Order) ->
    {versionstamp, ?MAX_VERSION, ?MAX_INDEX, Order}.

%% @doc Returns the template of a key or of a value. The call raises `badarg' if
%% the term does not have exactly one incomplete versionstamp, or if the offset
%% of the binary is not in the binary.
-spec template(term()) -> template().
template(Bin) when is_binary(Bin), byte_size(Bin) >= 14 ->
    Size = byte_size(Bin) - 4,
    <<Template:Size/binary, Offset:32/little>> = Bin,
    _ = Offset + 10 =< Size orelse error(badarg),
    {{offset, Offset}, Template};
template(Term) ->
    case paths(Term) of
        [Path] -> {{path, Path}, Term};
        _NoneOrSeveral -> error(badarg)
    end.

%% The path to each incomplete versionstamp of the term.
paths({versionstamp, ?MAX_VERSION, ?MAX_INDEX}) ->
    [[]];
paths({versionstamp, ?MAX_VERSION, ?MAX_INDEX, _Order}) ->
    [[]];
paths(Tuple) when is_tuple(Tuple) ->
    [[{element, I} | Path] || {I, Element} <- lists:enumerate(tuple_to_list(Tuple)), Path <- paths(Element)];
paths(List) when is_list(List) ->
    list_paths(List, 0, []);
paths(Map) when is_map(Map) ->
    [[{value, Key} | Path] || {Key, Value} <- maps:to_list(Map), Path <- paths(Value)];
paths(_Other) ->
    [].

%% `N' is the number of elements before the rest of the list.
list_paths([], _N, Found) ->
    Found;
list_paths([Head | Tail], N, Found) ->
    list_paths(Tail, N + 1, [[{nth, N} | Path] || Path <- paths(Head)] ++ Found);
list_paths(ImproperTail, N, Found) ->
    [[{tail, N} | Path] || Path <- paths(ImproperTail)] ++ Found.

%% @doc Returns the term of the template with the versionstamp.
-spec complete(template(), stamp()) -> term().
complete({none, Term}, _Stamp) ->
    Term;
complete({{offset, Offset}, Bin}, {Version, Index}) ->
    <<Before:Offset/binary, _:10/binary, After/binary>> = Bin,
    <<Before/binary, Version:64, Index:16, After/binary>>;
complete({{path, Path}, Term}, Stamp) ->
    complete_at(Path, Term, Stamp).

complete_at([], Versionstamp, {Version, Index}) ->
    setelement(3, setelement(2, Versionstamp, Version), Index);
complete_at([{element, I} | Path], Tuple, Stamp) ->
    setelement(I, Tuple, complete_at(Path, element(I, Tuple), Stamp));
complete_at([{nth, N} | Path], List, Stamp) ->
    {Before, [Element | After]} = split(N, List, []),
    lists:reverse(Before, [complete_at(Path, Element, Stamp) | After]);
complete_at([{tail, N} | Path], List, Stamp) ->
    {Before, Tail} = split(N, List, []),
    lists:reverse(Before, complete_at(Path, Tail, Stamp));
complete_at([{value, Key} | Path], Map, Stamp) ->
    #{Key := Value} = Map,
    Map#{Key := complete_at(Path, Value, Stamp)}.

%% `lists:split/2' for a list that can be improper. The first part is in the
%% reverse order.
split(0, Rest, Before) ->
    {Before, Rest};
split(N, [Head | Tail], Before) ->
    split(N - 1, Tail, [Head | Before]).

%% @doc Returns the lowest and the highest key that the template can give for a
%% commit version at or above `Version'.
-spec bounds(template(), non_neg_integer()) -> {term(), term()}.
bounds(Template, Version) ->
    {complete(Template, {Version, 0}), complete(Template, {?MAX_VERSION, ?MAX_INDEX})}.
