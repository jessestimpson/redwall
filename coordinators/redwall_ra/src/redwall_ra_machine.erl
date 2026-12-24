%% @doc The `ra_machine' of the coordinated state.
%%
%% The state of the machine is the coordinated state of redwall
%% (`redwall_cstate:state()'), and a command is a value of
%% `redwall_cstate'. `redwall_cstate:transition/2' applies a command, so
%% the module has no rules of its own.
%%
%% Every command returns the effect `release_cursor' with the new state.
%% ra writes a snapshot of that state and removes the entries of the log
%% before the snapshot, at most once in 4,096 entries by default. The log
%% of a coordinator is therefore bounded.
-module(redwall_ra_machine).

-behaviour(ra_machine).

-export([init/1, apply/3]).
-export([state/1]).

-spec init(map()) -> redwall_cstate:state().
init(_Args) ->
    redwall_cstate:initial().

-spec apply(ra_machine:command_meta_data(), redwall_cstate:value(), redwall_cstate:state()) ->
    {redwall_cstate:state(), redwall_cstate:reply(), ra_machine:effects()}.
apply(#{index := Index}, Value, State) ->
    {Next, Reply} = redwall_cstate:transition(Value, State),
    {Next, Reply, [{release_cursor, Index, Next}]}.

%% @doc The query of `redwall_ra:read/2'. ra calls the function on the
%% node of the leader.
-spec state(redwall_cstate:state()) -> redwall_cstate:state().
state(State) ->
    State.
