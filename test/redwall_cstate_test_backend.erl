%% A backend of the coordinated state for the unit tests
%% (`redwall_cstate_backend'). The backend keeps the coordinated state as
%% a binary in one row of an ETS table, with a version. `propose/3' reads
%% the row, applies the value, and replaces the row only if the row still
%% has the version that it read. The backend has no process.
%%
%% The table is lost when its owner stops, so the backend is not for use
%% outside a test.
-module(redwall_cstate_test_backend).

-behaviour(redwall_cstate_backend).

-export([new/0, delete/1, version/1]).
-export([read/2, propose/3]).

%% Creates the table, with the first coordinated state. The caller is the
%% owner of the table.
-spec new() -> ets:table().
new() ->
    Tab = ets:new(?MODULE, [public, set]),
    true = ets:insert(Tab, {cstate, 0, term_to_binary(redwall_cstate:initial())}),
    Tab.

-spec delete(ets:table()) -> ok.
delete(Tab) ->
    true = ets:delete(Tab),
    ok.

%% The number of values that changed the coordinated state.
-spec version(ets:table()) -> non_neg_integer().
version(Tab) ->
    [{cstate, Version, _Binary}] = ets:lookup(Tab, cstate),
    Version.

-spec read(ets:table(), timeout()) -> {ok, redwall_cstate:state()} | {error, term()}.
read(Tab, _Timeout) ->
    try ets:lookup(Tab, cstate) of
        [{cstate, _Version, Binary}] -> {ok, binary_to_term(Binary)}
    catch
        error:badarg -> {error, noproc}
    end.

-spec propose(ets:table(), redwall_cstate:value(), timeout()) -> redwall_cstate:reply() | {error, term()}.
propose(Tab, Value, Timeout) ->
    try ets:lookup(Tab, cstate) of
        [Row = {cstate, Version, Binary}] ->
            State = binary_to_term(Binary),
            case redwall_cstate:transition(Value, State) of
                {State, Reply} ->
                    Reply;
                {Changed, Reply} ->
                    %% The compare-and-set of the row.
                    New = {cstate, Version + 1, term_to_binary(Changed)},
                    case ets:select_replace(Tab, [{Row, [], [{const, New}]}]) of
                        1 -> Reply;
                        0 -> propose(Tab, Value, Timeout)
                    end
            end
    catch
        error:badarg -> {error, noproc}
    end.
