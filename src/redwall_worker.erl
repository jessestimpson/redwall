%% @doc The worker.
%%
%% An Erlang node that can run roles of the transaction system has one
%% worker process for each cluster. The worker registers with the
%% ClusterController, and starts a role on its node when the ClusterController or a Sequencer
%% asks for one. In FoundationDB, each `fdbserver' process is a worker
%% (`fdbserver/worker.actor.cpp'). The paper does not describe the worker.
%%
%% == Registration ==
%%
%% <ol>
%% <li>The worker reads the coordinated state, which has the term and the
%%   process of the ClusterController
%%   (see {@link redwall_cluster_controller}).</li>
%% <li>The worker monitors the ClusterController and sends a registration
%%   with its own process, its node, its class and the term.</li>
%% <li>The ClusterController answers with the information about the
%%   database (see `db_info/1').</li>
%% <li>The worker reads the coordinated state again every `poll_ms'
%%   (default 1000 ms), and at once when the ClusterController stops or
%%   the connection to its node ends. While no ClusterController has
%%   answered, the worker reads after 10 ms, and doubles the time with
%%   each read up to `poll_ms'. A worker therefore registers within some
%%   10 ms of the election of a ClusterController.</li>
%% <li>The worker sends a registration after each read at the interval,
%%   also when the ClusterController has answered. The ClusterController
%%   answers each registration with the information about the database.
%%   A worker that missed a message therefore receives the information
%%   within `poll_ms'.</li>
%% </ol>
%%
%% A separate process performs each read of the coordinated state, with a
%% limit of `cstate_timeout_ms' (default 1000 ms). The worker answers a
%% request for a role in that time.
%%
%% == Candidate ==
%%
%% With the option `candidate', the worker starts a candidate for the
%% ClusterController on its node ({@link redwall_cluster_controller}),
%% with the options of the map and the coordinators of the worker. The two
%% processes are linked: when one of them stops, the other one stops too.
%% A node then has one process to start and to supervise. In FoundationDB,
%% the ClusterController also runs in a worker.
%%
%% == Roles ==
%%
%% `start_role/3' starts the process of an epoch ({@link redwall_epoch}) on
%% the node of the worker. The worker does not link to the role and does not
%% monitor it. The ClusterController monitors the roles of an epoch.
%%
%% The worker does not start the StorageServer of its node. The StorageServer
%% registers with the worker (`register_storage/3'), and the worker reports
%% it to the ClusterController. The report has the epoch in which the
%% StorageServer has caught up with the members.
%%
%% == Information about the database ==
%%
%% The ClusterController sends the information about the database to each
%% registered worker when the information changes. The worker keeps it in
%% an ETS table, and `db_info/1' reads the table without a message. The
%% information is a map:
%%
%% <ul>
%% <li>`term': the term of the ClusterController that sent it.</li>
%% <li>`epoch': the epoch that accepts commits, or `undefined'.</li>
%% <li>`proxies': the process of the epoch, in a list. A client sends its
%%   commits and its requests for a read version to it.</li>
%% </ul>
%%
%% In FoundationDB this information is `ServerDBInfo', and the part for
%% clients is `ClientDBInfo'.
%%
%% == Session ==
%%
%% With the option `session', the worker holds a session with the
%% ClusterController. See {@link redwall_session}.
%%
%% <ol>
%% <li>The worker records the time of its clock at the start of each read
%%   of the coordinated state.</li>
%% <li>Each registration has the identifier of the session of the worker,
%%   or `undefined', and the start time of the last read that returned
%%   the ClusterController of the registration.</li>
%% <li>The ClusterController answers with a message `session', which has
%%   an identifier and the start time of the registration. The lease of
%%   the session ends `timeout_ms' after that start time.</li>
%% <li>An answer with another identifier means that the earlier session
%%   has ended.</li>
%% </ol>
%%
%% `close/2' ends the session of the worker:
%%
%% <ol>
%% <li>The worker ends its lease. From then on it ignores each answer with
%%   a session.</li>
%% <li>Each registration of the worker has the key `close' with the
%%   identifier of the session, in the place of the key `session'. The
%%   worker sends a registration at once, and then at each poll. A new
%%   ClusterController therefore also receives the request.</li>
%% <li>The ClusterController answers with the message `session_closed'
%%   after a transaction. The registrations of the worker then have
%%   neither of the two keys, and the worker holds no session until it
%%   starts again.</li>
%% </ol>
%%
%% The worker keeps the identifier and the end of the lease in its ETS
%% table, and `session/1' reads the table without a message.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>The worker reads the coordinated state at an interval. A worker of
%%   FoundationDB waits for a change with a request that the coordinator
%%   answers late.</li>
%% <li>The StorageServers do not read the information about the database.
%%   They read the members of the epoch from the coordinated state.</li>
%% <li>A worker has one of three classes and no locality. See
%%   {@link redwall_cluster_controller}.</li>
%% </ul>
-module(redwall_worker).

-behaviour(gen_server).

-include("redwall_eta.hrl").
-eta_observe({state, [controller, registered, db_info, session_id, lease_end, closing]}).

-export([start/1, start_link/1, stop/1]).
-export([start_role/3, db_info/1, info/1]).
-export([register_storage/3, storages/1]).
-export([session/1, subscribe/3, unsubscribe/2, close/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-export_type([options/0, role/0, class/0, db_info/0]).

%% A `member' is a StorageServer. The worker does not start it.
-type role() :: proxy | member.

%% The ClusterController selects the worker for the process of an epoch in this
%% order of the classes: `stateless', `unset', `storage'. The default is
%% `unset'. FoundationDB has these and further process
%% classes.
-type class() :: storage | stateless | unset.

%% `roles' replaces the function that starts a role. The default starts
%% the role with `start/1' of its module. A test uses the option to record
%% the roles.
-type options() :: #{
    coordinators := redwall_cstate:servers(),
    %% The registered name of the worker and the name of its ETS table.
    %% The application names the worker of the cluster `Cluster' with
    %% `redwall_cluster:worker(Cluster)'.
    name := atom(),
    class => class(),
    %% Further options of a candidate for the ClusterController on this
    %% node. Without the option, the node has no candidate.
    candidate => map(),
    %% The worker holds a session. The map has `timeout_ms', the time of
    %% the lease (`redwall_session:options/1').
    session => redwall_session:options(),
    roles => fun((role(), map()) -> {ok, pid()} | {error, term()}),
    poll_ms => pos_integer(),
    cstate_timeout_ms => pos_integer()
}.

-type db_info() :: #{
    term := non_neg_integer(),
    epoch := redwall_cstate:epoch() | undefined,
    proxies := [pid()],
    %% The StorageServers of the cluster: each StorageServer that has
    %% registered with the worker of its node (`register_storage/3'),
    %% for the workers that have registered with the ClusterController.
    storages := [pid()]
}.

%% The term and the process of a ClusterController.
-type controller() :: {non_neg_integer(), pid() | undefined}.

-type info() :: #{
    controller := controller(),
    registered := boolean(),
    candidate := pid() | undefined
}.

%% The time limit for the start of a role. The worker starts the process and
%% does not wait for its recovery, so an answer needs one round trip. A
%% worker on a frozen node stays registered until its connection ends, and
%% the leader can select it. The leader then selects another worker after
%% this time.
-define(ROLE_TIMEOUT_MS, 500).
%% The first time between two polls while no ClusterController has
%% answered. The time doubles with each poll, up to `poll_ms'.
-define(FAST_MS, 10).

-record(state, {
    options :: options(),
    %% The candidate for the ClusterController that the worker started.
    candidate :: pid() | undefined,
    %% The ClusterController that the worker read last, and the monitor of
    %% its process.
    controller = {0, undefined} :: controller(),
    controller_monitor :: reference() | undefined,
    %% Whether the ClusterController of the term has answered.
    registered = false :: boolean(),
    %% The monitor of the process that reads the coordinated state, and
    %% whether the worker sends a registration after the read also to the
    %% ClusterController that it knows.
    cstate_reader :: reference() | undefined,
    register_again = false :: boolean(),
    %% The timer of the next poll, and the time until the next poll while
    %% no ClusterController has answered.
    poll_timer :: reference() | undefined,
    fast_ms = ?FAST_MS :: pos_integer(),
    %% A copy of the information in the ETS table.
    db_info :: db_info() | undefined,
    %% The StorageServer of this node and its monitor.
    storage :: pid() | undefined,
    storage_monitor :: reference() | undefined,
    %% The epoch in which the StorageServer has caught up as a follower.
    caught_up :: redwall_cstate:epoch() | undefined,
    %% The start time of the read of the coordinated state in progress,
    %% and the start time of the last read that returned `controller'.
    read_started :: integer() | undefined,
    lease_start :: integer() | undefined,
    %% The session: its identifier, whether the lease lasts, the end of
    %% the lease and the timer of that end.
    session_id :: redwall_session:id() | undefined,
    held = false :: boolean(),
    lease_end :: integer() | undefined,
    lease_timer :: reference() | undefined,
    %% Whether the worker ends its session (`close/2'), with the callers
    %% that wait for the end.
    closing :: undefined | {closing, [gen_server:from()]} | closed,
    %% The subscribers of the events of the session, each with the tag of
    %% its messages and its monitor.
    subscribers = #{} :: #{pid() => {term(), reference()}}
}).

%% @doc Starts a worker with the name of the option `name' on this node,
%% without a link to the caller.
-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options = #{name := Name}) when is_atom(Name) ->
    gen_server:start({local, Name}, ?MODULE, Options, []).

%% @doc Starts a worker with the name of the option `name' on this node.
-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options = #{name := Name}) when is_atom(Name) ->
    gen_server:start_link({local, Name}, ?MODULE, Options, []).

%% @doc Stops the worker with the name `Name' of this node. The roles of
%% the node continue.
-spec stop(atom()) -> ok.
stop(Name) ->
    gen_server:stop(Name).

%% @doc Starts a role on the node of the worker `Worker'. The result is
%% `{error, Reason}' if the worker does not answer in 5 seconds.
-spec start_role(pid(), role(), map()) -> {ok, pid()} | {error, term()}.
start_role(Worker, Role, Options) ->
    try
        gen_server:call(Worker, {start_role, Role, Options}, ?ROLE_TIMEOUT_MS)
    catch
        exit:{Reason, {gen_server, call, _}} ->
            {error, {worker, Reason}};
        exit:Reason ->
            {error, {worker, Reason}}
    end.

%% @doc Returns the information about the database that the worker with
%% the name `Name' of this node received last, or `undefined'. The
%% function sends no message.
-spec db_info(atom()) -> db_info() | undefined.
db_info(Name) ->
    try ets:lookup(Name, db_info) of
        [{db_info, Info}] ->
            Info;
        [] ->
            undefined
    catch
        error:badarg ->
            undefined
    end.

%% @doc Tells the worker with the name `Name' of this node that `Storage'
%% is the StorageServer of the node. The worker reports it to the
%% ClusterController, which gives the StorageServers of the cluster to
%% every worker in the information about the database. The call sends one
%% message, and does nothing if the node has no such worker. A
%% StorageServer calls it at its start, when it has caught up with the
%% members of an epoch, and at each interval of its poll, because a worker can
%% start after the StorageServer. `CaughtUp' is the epoch in which the
%% StorageServer has caught up as a follower, or `undefined'.
-spec register_storage(atom(), pid(), redwall_cstate:epoch() | undefined) -> ok.
register_storage(Name, Storage, CaughtUp) when is_atom(Name), is_pid(Storage) ->
    gen_server:cast(Name, {storage, Storage, CaughtUp}).

%% @doc Returns the StorageServers of the cluster that the worker with the
%% name `Name' of this node knows, or `undefined' if the ClusterController
%% has not answered the worker. The function sends no message.
-spec storages(atom()) -> [pid()] | undefined.
storages(Name) ->
    case db_info(Name) of
        #{storages := Storages} ->
            Storages;
        _NoStorages ->
            undefined
    end.

%% @doc Returns the state of the session of the worker with the name
%% `Name' of this node: `none', `{held, Id}' while the lease lasts, or
%% `{lost, Id}' after the end of the lease. The function compares the end
%% of the lease with the clock, and sends no message.
-spec session(atom()) -> redwall_session:state().
session(Name) ->
    try ets:lookup(Name, session) of
        [{session, Id, LeaseEnd}] ->
            session_state(Id, LeaseEnd);
        [] ->
            none
    catch
        error:badarg ->
            none
    end.

session_state(Id, LeaseEnd) ->
    case erlang:monotonic_time(millisecond) < LeaseEnd of
        true -> {held, Id};
        false -> {lost, Id}
    end.

%% @doc Subscribes the process `Pid' to the events of the session of the
%% worker with the name `Name' of this node, and returns the state of the
%% session. The process receives `{redwall_session, Tag, Event}' for each
%% later change (`redwall_session:event()').
-spec subscribe(atom(), pid(), term()) -> {ok, redwall_session:state()}.
subscribe(Name, Pid, Tag) when is_pid(Pid) ->
    gen_server:call(Name, {subscribe, Pid, Tag}).

-spec unsubscribe(atom(), pid()) -> ok.
unsubscribe(Name, Pid) when is_pid(Pid) ->
    gen_server:call(Name, {unsubscribe, Pid}).

%% @doc Ends the session of the worker with the name `Name' of this node.
%% See `redwall_session:close/2'.
-spec close(atom(), timeout()) -> ok | {error, timeout}.
close(Name, Timeout) ->
    try
        gen_server:call(Name, close, Timeout)
    catch
        exit:{timeout, _Call} ->
            {error, timeout}
    end.

%% @doc Returns the term and the process of the ClusterController that the
%% worker with the name `Name' of this node knows, whether that
%% ClusterController has answered the registration, and the candidate that
%% the worker started.
-spec info(atom()) -> info().
info(Name) ->
    gen_server:call(Name, info).

%% @private
%% The worker traps exits. The worker handles the stop of the candidate,
%% and stops the candidate in `terminate/2'.
init(Options = #{name := Name, coordinators := _Coordinators}) ->
    Name = ets:new(Name, [named_table, protected, {read_concurrency, true}]),
    process_flag(trap_exit, true),
    Candidate = start_candidate(Options),
    self() ! poll,
    _ = is_map_key(session, Options) andalso ?ETA_LOG({session_trace, {worker, self(), node()}}),
    {ok, #state{options = Options, candidate = Candidate}}.

start_candidate(#{candidate := CandidateOptions, coordinators := Coordinators}) ->
    {ok, Candidate} = redwall_cluster_controller:start_link(
        CandidateOptions#{coordinators => Coordinators}
    ),
    Candidate;
start_candidate(_NoCandidate) ->
    undefined.

%% @private
terminate(_Reason, #state{candidate = Candidate}) ->
    _ = is_pid(Candidate) andalso exit(Candidate, shutdown),
    ok.

%% @private
handle_call({start_role, Role, RoleOptions}, _From, State) ->
    Reply =
        try
            start_role_on_this_node(Role, RoleOptions, State#state.options)
        catch
            Class:Reason ->
                {error, {Class, Reason}}
        end,
    {reply, Reply, State};
handle_call({subscribe, Pid, Tag}, _From, State = #state{subscribers = Subscribers}) ->
    Expired = expire_lease(State),
    Monitor =
        case Subscribers of
            #{Pid := {_Tag, Known}} -> Known;
            _ -> erlang:monitor(process, Pid)
        end,
    Reply = {ok, session_of(Expired)},
    {reply, Reply, Expired#state{subscribers = Subscribers#{Pid => {Tag, Monitor}}}};
handle_call({unsubscribe, Pid}, _From, State = #state{subscribers = Subscribers}) ->
    case maps:take(Pid, Subscribers) of
        {{_Tag, Monitor}, Rest} ->
            true = erlang:demonitor(Monitor, [flush]),
            {reply, ok, State#state{subscribers = Rest}};
        error ->
            {reply, ok, State}
    end;
handle_call(close, _From, State = #state{options = Options}) when
    not is_map_key(session, Options)
->
    {reply, ok, State};
handle_call(close, _From, State = #state{closing = closed}) ->
    {reply, ok, State};
handle_call(close, From, State = #state{closing = {closing, Callers}}) ->
    {noreply, State#state{closing = {closing, [From | Callers]}}};
handle_call(close, From, State = #state{closing = undefined}) ->
    Ended = end_lease(State#state{closing = {closing, [From]}}),
    _ = ?ETA_LOG(
        {session_trace, {close, self(), erlang:monotonic_time(millisecond), Ended#state.lease_end}}
    ),
    {noreply, send_registration(Ended)};
handle_call(info, _From, State) ->
    Info = #{
        controller => State#state.controller,
        registered => State#state.registered,
        candidate => State#state.candidate
    },
    {reply, Info, State}.

start_role_on_this_node(Role, RoleOptions, #{roles := StartRole}) ->
    StartRole(Role, RoleOptions);
start_role_on_this_node(proxy, RoleOptions, _Options) ->
    redwall_epoch:start(RoleOptions).

%% @private
%% The worker reports a new StorageServer to the ClusterController at once.
%%
%% A message `db_info' has the information about the database, from the
%% ClusterController of `Term'. The message is also the answer to a
%% registration.
handle_cast({storage, Storage, CaughtUp}, State = #state{storage = Storage, caught_up = CaughtUp}) ->
    {noreply, State};
handle_cast({storage, Storage, CaughtUp}, State = #state{storage = Storage}) ->
    {noreply, send_registration(State#state{caught_up = CaughtUp})};
handle_cast({storage, Storage, CaughtUp}, State = #state{storage_monitor = Old}) ->
    _ = is_reference(Old) andalso erlang:demonitor(Old, [flush]),
    Monitor = erlang:monitor(process, Storage),
    Registered = State#state{storage = Storage, storage_monitor = Monitor, caught_up = CaughtUp},
    {noreply, send_registration(Registered)};
handle_cast({db_info, Info = #{term := Term}}, State = #state{controller = {Term, _Pid}}) ->
    true = ets:insert(maps:get(name, State#state.options), {db_info, Info}),
    {noreply, State#state{registered = true, db_info = Info}};
handle_cast(
    {session, Term, Id, LeaseStart},
    State = #state{controller = {Term, _Pid}, options = #{session := Session}}
) ->
    LeaseEnd = LeaseStart + maps:get(timeout_ms, redwall_session:options(Session)),
    Answered = session_answer(Id, LeaseEnd, State),
    _ = ?ETA_LOG(
        {session_trace,
            {answer_in, self(), erlang:monotonic_time(millisecond), {Term, Id, LeaseStart},
                Answered#state.session_id, Answered#state.lease_end}}
    ),
    {noreply, Answered};
handle_cast(session_closed, State = #state{closing = {closing, Callers}, session_id = Id}) ->
    _ = ?ETA_LOG({session_trace, {closed_in, self(), erlang:monotonic_time(millisecond)}}),
    ok = notify_if(Id =/= undefined, {ended, Id}, State),
    ok = lists:foreach(fun(Caller) -> gen_server:reply(Caller, ok) end, lists:reverse(Callers)),
    {noreply, State#state{closing = closed}};
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
%% When the candidate stops, the worker stops too, so that a supervisor
%% starts both again.
%%
%% When the ClusterController stops, or the connection to its node ends,
%% the worker registers again when the coordinated state has another term,
%% or at the next poll with the same ClusterController. The next poll is
%% soon, so that the worker registers with a new ClusterController shortly
%% after its election.
handle_info({'EXIT', Candidate, Reason}, State = #state{candidate = Candidate}) ->
    {stop, {candidate, Reason}, State#state{candidate = undefined}};
handle_info(poll, State) ->
    {noreply, read_cstate(schedule_poll(State#state{register_again = true}))};
handle_info({'DOWN', Reader, process, _Pid, Reason}, State = #state{cstate_reader = Reader}) ->
    RegisterAgain = State#state.register_again,
    Idle = State#state{cstate_reader = undefined, register_again = false},
    _ = ?ETA_LOG({session_trace, {read_end, self(), erlang:monotonic_time(millisecond), Reason}}),
    case Reason of
        {cstate, Result = {ok, #{controller := _}}} ->
            %% The registration after this read goes to the
            %% ClusterController of this read, so the lease of its answer
            %% starts at the start of this read.
            Read = Idle#state{lease_start = State#state.read_started},
            Registered = register_after_read(Result, RegisterAgain, Read),
            {noreply, Registered};
        {cstate, Result} ->
            {noreply, register_after_read(Result, RegisterAgain, Idle)};
        _ReaderFailed ->
            {noreply, Idle}
    end;
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State = #state{storage_monitor = Monitor}) ->
    NoStorage = State#state{
        storage = undefined, storage_monitor = undefined, caught_up = undefined
    },
    {noreply, send_registration(NoStorage)};
handle_info(
    {'DOWN', Monitor, process, _Pid, _Reason}, State = #state{controller_monitor = Monitor}
) ->
    NoController = State#state{
        controller_monitor = undefined, registered = false, fast_ms = ?FAST_MS
    },
    {noreply, read_cstate(schedule_poll(NoController))};
handle_info({lease_end, LeaseEnd}, State = #state{lease_end = LeaseEnd}) ->
    {noreply, expire_lease(State)};
handle_info({'DOWN', Monitor, process, Pid, _Reason}, State = #state{subscribers = Subscribers}) when
    is_map_key(Pid, Subscribers)
->
    case Subscribers of
        #{Pid := {_Tag, Monitor}} ->
            {noreply, State#state{subscribers = maps:remove(Pid, Subscribers)}};
        _ ->
            {noreply, State}
    end;
handle_info(_Message, State) ->
    {noreply, State}.

%% Handles the answer of the ClusterController to a registration with a
%% session: the session of this worker is `Id', and its lease ends at
%% `LeaseEnd'. Another identifier than the known one means that the known
%% session has ended. A worker that ends its session ignores the answer:
%% the ClusterController can have sent it before it received the request.
%% The key `close_ignore' of the option `session' plants a defect for the
%% simulation: the worker accepts the answer.
session_answer(
    _Id, _LeaseEnd, State = #state{closing = Closing, options = #{session := Session}}
) when
    Closing =/= undefined, not is_map_key(close_ignore, Session)
->
    State;
session_answer(Id, LeaseEnd, State = #state{session_id = Id, lease_end = Known}) when
    LeaseEnd =< Known
->
    State;
session_answer(Id, LeaseEnd, State = #state{session_id = Id}) ->
    renew_lease(Id, LeaseEnd, State);
session_answer(Id, LeaseEnd, State = #state{session_id = Ended}) ->
    ok = notify_if(Ended =/= undefined, {ended, Ended}, State),
    renew_lease(Id, LeaseEnd, State#state{session_id = Id, held = false, lease_end = undefined}).

%% Records the end of the lease. A lease that lasts sends the event `held'
%% if the lease did not last before. A lease of a new session that has
%% ended already sends the event `lost'.
renew_lease(Id, LeaseEnd, State = #state{options = #{name := Name}, lease_timer = Timer}) ->
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    true = ets:insert(Name, {session, Id, LeaseEnd}),
    Remaining = LeaseEnd - erlang:monotonic_time(millisecond),
    case Remaining > 0 of
        true ->
            ok = notify_if(not State#state.held, {held, Id}, State),
            NewTimer = erlang:send_after(Remaining, self(), {lease_end, LeaseEnd}),
            State#state{held = true, lease_end = LeaseEnd, lease_timer = NewTimer};
        false ->
            ok = notify_if(State#state.lease_end =:= undefined, {lost, Id}, State),
            expire_lease(State#state{lease_end = LeaseEnd, lease_timer = undefined})
    end.

%% Ends the lease of a worker that ends its session. The lease ends before
%% the worker sends the request to the ClusterController, so that the
%% session does not end while the lease lasts. With `close_lease => false'
%% in the option `session', a planted defect for the simulation, the worker
%% keeps its lease.
end_lease(State = #state{session_id = undefined}) ->
    State;
end_lease(State = #state{options = #{session := Session}}) ->
    case maps:get(close_lease, Session, true) of
        true -> end_held_lease(State);
        false -> State
    end.

end_held_lease(State) ->
    #state{
        options = #{name := Name},
        session_id = Id,
        lease_end = Known,
        lease_timer = Timer
    } = State,
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    LeaseEnd = min(Known, erlang:monotonic_time(millisecond)),
    true = ets:insert(Name, {session, Id, LeaseEnd}),
    expire_lease(State#state{lease_end = LeaseEnd, lease_timer = undefined}).

%% Sends the event `lost' if the lease has ended.
expire_lease(State = #state{held = true, session_id = Id, lease_end = LeaseEnd}) ->
    case erlang:monotonic_time(millisecond) >= LeaseEnd of
        true ->
            ok = notify_if(true, {lost, Id}, State),
            State#state{held = false};
        false ->
            State
    end;
expire_lease(State) ->
    State.

session_of(#state{session_id = undefined}) ->
    none;
session_of(#state{session_id = Id, held = true}) ->
    {held, Id};
session_of(#state{session_id = Id, held = false}) ->
    {lost, Id}.

notify_if(true, Event, #state{subscribers = Subscribers}) ->
    lists:foreach(
        fun({Pid, {Tag, _Monitor}}) -> Pid ! {redwall_session, Tag, Event} end,
        lists:sort(maps:to_list(Subscribers))
    );
notify_if(false, _Event, _State) ->
    ok.

%% Starts the timer of the next poll. A worker with an answer of the
%% ClusterController polls every `poll_ms'. A worker without an answer
%% polls after 10 ms, and doubles the time with each poll up to `poll_ms',
%% so that it registers shortly after the election of a
%% ClusterController.
schedule_poll(State = #state{options = Options, poll_timer = Timer}) ->
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    start_poll_timer(maps:get(poll_ms, Options, 1000), State).

start_poll_timer(PollMs, State = #state{registered = true}) ->
    State#state{poll_timer = erlang:send_after(PollMs, self(), poll), fast_ms = ?FAST_MS};
start_poll_timer(PollMs, State = #state{registered = false, fast_ms = FastMs}) ->
    State#state{
        poll_timer = erlang:send_after(min(FastMs, PollMs), self(), poll),
        fast_ms = min(PollMs, FastMs * 2)
    }.

%% Starts a process that reads the coordinated state, if no read is in
%% progress.
read_cstate(State = #state{cstate_reader = undefined, options = #{coordinators := Coordinators}}) ->
    Timeout = maps:get(cstate_timeout_ms, State#state.options, 1000),
    Started = read_start_time(State#state.options),
    {_Pid, Reader} = spawn_monitor(
        fun() -> exit({cstate, redwall_cstate:read(Coordinators, Timeout)}) end
    ),
    _ = ?ETA_LOG({session_trace, {read_begin, self(), Started}}),
    State#state{cstate_reader = Reader, read_started = Started};
read_cstate(State) ->
    State.

%% The time of the clock at the start of a read, for the lease of a
%% session. A worker without the option `session' does not read the clock.
read_start_time(#{session := _}) ->
    erlang:monotonic_time(millisecond);
read_start_time(_Options) ->
    undefined.

%% Handles the coordinated state that a read returned, and registers if
%% the ClusterController has not answered. With `RegisterAgain' false, the
%% worker does not send a second registration to the ClusterController
%% that it knows. A monitor of a process that has stopped ends at once, so
%% the worker waits for the next poll.
register_after_read({ok, #{controller := Controller}}, _RegisterAgain, State) when
    Controller =/= State#state.controller
->
    send_registration(monitor_controller(Controller, State));
register_after_read({ok, #{controller := _Known}}, true, State) ->
    send_registration(State);
register_after_read(_KnownOrNoResult, _RegisterAgain, State) ->
    State.

monitor_controller(Controller = {_Term, Pid}, State = #state{controller_monitor = Old}) ->
    _ = is_reference(Old) andalso erlang:demonitor(Old, [flush]),
    State#state{
        controller = Controller,
        controller_monitor = monitor_if_process(Pid),
        registered = false
    }.

monitor_if_process(Pid) when is_pid(Pid) ->
    erlang:monitor(process, Pid);
monitor_if_process(_NoProcess) ->
    undefined.

%% After the end of a monitor, a new monitor and the registration connect
%% the nodes again.
send_registration(State = #state{controller = {_Term, undefined}}) ->
    State;
send_registration(State = #state{controller = {Term, Pid}, options = Options}) ->
    Monitor = controller_monitor(State#state.controller_monitor, Pid),
    Registration = with_session(State, #{
        node => node(),
        class => maps:get(class, Options, unset),
        storage => State#state.storage,
        caught_up => State#state.caught_up
    }),
    ok = gen_server:cast(Pid, {register, self(), Registration, Term}),
    _ = ?ETA_LOG(
        {session_trace,
            {register, self(), erlang:monotonic_time(millisecond), Term,
                case Registration of
                    #{close := Close} -> {close, Close};
                    #{} -> maps:get(session, Registration, undefined)
                end}}
    ),
    State#state{controller_monitor = Monitor}.

controller_monitor(undefined, Pid) ->
    erlang:monitor(process, Pid);
controller_monitor(Monitor, _Pid) ->
    Monitor.

%% A worker with the option `session' adds the identifier of its session
%% and the start time of the lease to a registration. A worker that ends
%% its session adds the request `close' with the identifier.
with_session(#state{closing = {closing, _Callers}, session_id = Id}, Registration) ->
    Registration#{close => Id};
with_session(#state{closing = closed}, Registration) ->
    Registration;
with_session(
    #state{options = #{session := _}, session_id = Id, lease_start = LeaseStart}, Registration
) when is_integer(LeaseStart) ->
    Registration#{session => {Id, LeaseStart}};
with_session(_State, Registration) ->
    Registration.
