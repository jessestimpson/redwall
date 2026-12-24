%% @doc The `peace_machine' of the coordinated state.
%%
%% The state of the machine is the coordinated state of redwall
%% (`redwall_cstate:state()'). `redwall_cstate:transition/2' applies each
%% value.
-module(redwall_peace_machine).

-behaviour(peace_machine).

-export([init/1, apply/3]).

-spec init(term()) -> redwall_cstate:state().
init(_Args) ->
    redwall_cstate:initial().

-spec apply(peace_machine:meta(), redwall_cstate:value(), redwall_cstate:state()) ->
    {redwall_cstate:state(), redwall_cstate:reply()}.
apply(_Meta, Value, State) ->
    redwall_cstate:transition(Value, State).
