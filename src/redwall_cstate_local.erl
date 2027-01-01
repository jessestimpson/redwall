%% @doc The coordinated state in one process, without a consensus system.
%%
%% This module is for tests and for the simulation. The process applies the
%% values of {@link redwall_cstate} to a state, one at a time. This is the
%% register with atomic operations of `formal/Recovery.tla'.
%%
%% The functions of `redwall_cstate' accept `{local, Server}' as the servers
%% of the coordinated state, where `Server' is this process. The module has the behaviour `redwall_cstate_backend', so
%% `{backend, redwall_cstate_local, Server}' selects the same process.
%%
%% The coordinated state of this process is lost when the process stops.
%%
%% == Options ==
%%
%% `cas => false' plants a defect for the simulation: the process accepts a
%% write from a Sequencer whose epoch is not the recovery count. The config
%% `RecoveryNoCas' of the model has the same defect.
%%
%% `elect_cas => false' plants a second defect: the process accepts the
%% proposal of a candidate for the ClusterController with any term. Two
%% candidates can then be the leader of one term.
-module(redwall_cstate_local).

-behaviour(gen_server).
-behaviour(redwall_cstate_backend).

-include("redwall_eta.hrl").
-eta_observe(all).

-export([start/1, start_link/1, stop/1]).
-export([read/2, propose/3]).
-export([init/1, handle_call/3, handle_cast/2]).

-type options() :: #{cas => boolean(), elect_cas => boolean()}.

%% The coordinated state, and the values of the options `cas' and
%% `elect_cas'. The simulation reads this state.
-type state() :: {redwall_cstate:state(), {Cas :: boolean(), ElectCas :: boolean()}}.

-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options) ->
    gen_server:start(?MODULE, Options, []).

-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    gen_server:start_link(?MODULE, Options, []).

-spec stop(gen_server:server_ref()) -> ok.
stop(Server) ->
    gen_server:stop(Server).

%% @private
-spec read(gen_server:server_ref(), timeout()) ->
    {ok, redwall_cstate:state()} | {error, term()}.
read(Server, Timeout) ->
    call(Server, read, Timeout).

%% @private
-spec propose(gen_server:server_ref(), term(), timeout()) -> term().
propose(Server, Value, Timeout) ->
    call(Server, {propose, Value}, Timeout).

call(Server, Request, Timeout) ->
    try
        gen_server:call(Server, Request, Timeout)
    catch
        exit:{timeout, _Call} ->
            {error, {timeout, Server}};
        exit:Reason ->
            {error, Reason}
    end.

%% @private
-spec init(options()) -> {ok, state()}.
init(Options) ->
    Cas = {maps:get(cas, Options, true), maps:get(elect_cas, Options, true)},
    {ok, {redwall_cstate:initial(), Cas}}.

%% @private
handle_call(read, _From, State = {CState, _Cas}) ->
    {reply, {ok, CState}, State};
handle_call({propose, Value}, _From, {CState, Cas}) ->
    {Applied, Reply} = redwall_cstate:transition(Value, without_cas(Value, CState, Cas)),
    {reply, Reply, {Applied, Cas}}.

%% @private
handle_cast(_Message, State) ->
    {noreply, State}.

%% The planted defects. With `cas => false', the coordinated state has the
%% count and the owner of any write, so the write of any Sequencer is
%% accepted. With `elect_cas => false', the coordinated state has the term
%% of any proposal, so the proposal of any candidate is accepted.
without_cas({write, Epoch, Owner, _LogSystem, _EndVersion, _Limit}, CState, {false, _ElectCas}) ->
    CState#{count := Epoch, owner := Owner};
without_cas({elect, Term, _Pid}, CState, {_Cas, false}) ->
    CState#{controller := {Term, undefined}};
without_cas(_Value, CState, _Cas) ->
    CState.
