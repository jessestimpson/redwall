%% @doc The behaviour of a backend of the coordinated state.
%%
%% redwall keeps the coordinated state in a peace cluster by default. A
%% backend is a module that keeps the coordinated state in another
%% system. redwall has one backend, {@link redwall_cstate_local}, for the
%% tests and the simulation. Another application can define a backend.
%% redwall does not depend on the system of a backend.
%%
%% The functions of {@link redwall_cstate} accept `{backend, Module, Arg}'
%% in the place of the servers of a peace cluster. `Module' implements
%% this behaviour, and `Arg' is the first argument of each callback. The
%% key `coordinators' of the configuration of a cluster takes the same
%% value. See "Backend of the coordinated state" in `docs/cluster.md'.
%%
%% == Example ==
%%
%% ```
%% {ok, Pid} = redwall_cstate_local:start_link(#{}),
%% {ok, _} = redwall:start_cluster(main, #{
%%     coordinators => {backend, redwall_cstate_local, Pid},
%%     worker => #{candidate => #{}},
%%     storage => #{}
%% }).
%% '''
%%
%% == Requirements ==
%%
%% The backend stores one value of the type `redwall_cstate:state()'. The
%% first value is `redwall_cstate:initial()'.
%%
%% <ol>
%% <li>`read/2' is linearizable. The result is a state that the backend
%%   had at a time between the call and the return, and no later read
%%   returns an earlier state.</li>
%% <li>`propose/3' replaces the state `State' with the first element of
%%   `redwall_cstate:transition(Value, State)' in one atomic step, and
%%   returns the second element. No other change of the state takes place
%%   between the read and the write of that step.</li>
%% <li>A state that `propose/3' or `read/2' has returned is not lost.</li>
%% <li>The backend does not interpret a value or a state. A value and a
%%   state contain process identifiers, so the backend stores them as
%%   Erlang terms, for example with `term_to_binary/1'.</li>
%% <li>A callback returns within about `Timeout' milliseconds. A callback
%%   does not raise an exception for a failure of its system.</li>
%% </ol>
%%
%% `propose/3' can apply a value and return `{error, Reason}', for
%% example after a timeout. redwall proposes the value again. Each value
%% of `redwall_cstate' gives the same reply at a second application for
%% the same owner. See "Values" in `redwall_cstate'.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>`redwall_cstate:coordinators/4' and `redwall_coordinator' do not
%%   work with a backend. The list of the coordinators is a list of
%%   servers of peace.</li>
%% <li>`redwall_status:status/1' reports no coordinators for a
%%   backend, and does not examine the fault tolerance of the system of
%%   the backend.</li>
%% <li>The checks of redwall do not cover a backend of another
%%   application. See `VERIFIED.md'.</li>
%% </ul>
-module(redwall_cstate_backend).

%% Reads the coordinated state.
-callback read(Arg :: term(), Timeout :: timeout()) ->
    {ok, redwall_cstate:state()} | {error, term()}.

%% Applies `Value' to the coordinated state, and returns the reply of
%% `redwall_cstate:transition/2'.
-callback propose(Arg :: term(), Value :: redwall_cstate:value(), Timeout :: timeout()) ->
    redwall_cstate:reply() | {error, term()}.
