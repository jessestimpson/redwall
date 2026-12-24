%% @doc The behaviour of a backend of the coordinated state.
%%
%% A backend is a module that keeps the coordinated state in a system
%% outside redwall. The application redwall has no dependency on such a
%% system. It has one backend, {@link redwall_cstate_local}, for the tests
%% and the simulation. The directory `coordinators/' of the repository has
%% one application for each supported system:
%%
%% <ul>
%% <li>`redwall_erlfdb': a FoundationDB database.</li>
%% <li>`redwall_peace': a peace cluster.</li>
%% <li>`redwall_postgres': a PostgreSQL database.</li>
%% <li>`redwall_ra': a ra cluster.</li>
%% </ul>
%%
%% Another application can define a backend.
%%
%% The functions of {@link redwall_cstate} accept `{backend, Module, Arg}'
%% as the servers of the coordinated state. `Module' implements this behaviour, and `Arg' is the first argument of each callback. The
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
%% == Coordinators ==
%%
%% Four optional callbacks connect a backend to a cluster of
%% `redwall:start_cluster/2'. A backend whose system is a set of processes
%% on Erlang nodes has coordinators. Another backend can use the callbacks
%% for its connection, as `redwall_postgres' does:
%%
%% <ul>
%% <li>`start_cluster/3' is called when the supervisor of a cluster starts
%%   on a node. The result has the child specifications of the processes
%%   that the backend needs on the node. The supervisor starts them before
%%   the worker and the StorageServer. The key `coordinator' of the
%%   configuration needs this callback.</li>
%% <li>`stop_cluster/2' is called after `redwall:stop_cluster/1' has stopped
%%   the processes of the cluster.</li>
%% <li>`cluster_arg/2' returns the argument that the processes of the
%%   cluster use in the place of the argument of the configuration. The
%%   argument has the same meaning on every node.</li>
%% <li>`coordinator_list/1' returns the registered name and the node of
%%   each coordinator. `redwall_status:status/1' examines whether they run,
%%   and needs a majority of them. A backend whose system needs another
%%   quorum does not implement this callback.</li>
%% </ul>
%%
%% == Limitations ==
%%
%% <ul>
%% <li>Without `coordinator_list/1', `redwall_status:status/1' reports no
%%   coordinators, and does not examine the fault tolerance of the system
%%   of the backend.</li>
%% <li>The simulation, the trace validation and the Porcupine runs cover
%%   `redwall_peace' and `redwall_cstate_local'. Unit tests cover
%%   `redwall_erlfdb', `redwall_postgres' and `redwall_ra'. No check covers a backend of another application. See
%%   `VERIFIED.md'.</li>
%% </ul>
-module(redwall_cstate_backend).

-export([has_callback/3]).

%% Reads the coordinated state.
-callback read(Arg :: term(), Timeout :: timeout()) ->
    {ok, redwall_cstate:state()} | {error, term()}.

%% Applies `Value' to the coordinated state, and returns the reply of
%% `redwall_cstate:transition/2'.
-callback propose(Arg :: term(), Value :: redwall_cstate:value(), Timeout :: timeout()) ->
    redwall_cstate:reply() | {error, term()}.

%% The child specifications of the processes of the backend for the cluster
%% `Name' on this node. `Config' is the configuration of the cluster.
-callback start_cluster(Name :: redwall_cluster:name(), Config :: redwall_cluster:config(), Arg :: term()) ->
    [supervisor:child_spec()].

-callback stop_cluster(Name :: redwall_cluster:name(), Arg :: term()) -> ok.

-callback cluster_arg(Name :: redwall_cluster:name(), Arg :: term()) -> term().

-callback coordinator_list(Arg :: term()) -> [redwall_cstate:coordinator()].

-optional_callbacks([start_cluster/3, stop_cluster/2, cluster_arg/2, coordinator_list/1]).

%% @private
%% Whether the backend `Module' has the optional callback.
-spec has_callback(module(), atom(), arity()) -> boolean().
has_callback(Module, Function, Arity) ->
    _ = code:ensure_loaded(Module),
    erlang:function_exported(Module, Function, Arity).
