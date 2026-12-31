%% @doc The ClusterController.
%%
%% The ClusterController monitors the roles of the transaction system and
%% recruits a new Sequencer when a role fails. In redwall, the Sequencer,
%% the Resolver and the Proxy of an epoch are one process
%% ({@link redwall_epoch}), which this module calls the process of the
%% epoch. See section 2.3.1 of Zhou
%% et al., "FoundationDB: A Distributed Unbundled Transactional Key Value
%% Store", SIGMOD 2021, and `fdbserver/ClusterController.actor.cpp' and
%% `design/recovery-internals.md' of FoundationDB 7.3.
%%
%% A process of this module is a candidate or the leader. Several nodes
%% can each run one candidate. The leader is the ClusterController.
%%
%% == Election ==
%%
%% The coordinated state has the term and the process of the
%% ClusterController ({@link redwall_cstate}).
%%
%% <ol>
%% <li>A candidate reads the coordinated state every `poll_ms' (default
%%   1000 ms) and monitors the ClusterController of the term.</li>
%% <li>If the term has no ClusterController, or the monitor of the
%%   ClusterController has ended, the candidate proposes itself with the
%%   term that it read (`redwall_cstate:elect/4').</li>
%% <li>The coordinated state accepts one proposal for a term. The
%%   candidate of that proposal is the leader of the next term.</li>
%% <li>The leader reads the coordinated state every `poll_ms'. If the
%%   coordinated state has another term, the leader is a candidate
%%   again.</li>
%% </ol>
%%
%% A candidate polls again after 10 ms when the coordinated state did not
%% answer, and doubles the time up to `poll_ms'. A peace cluster has no
%% leader directly after its start, and does not answer in that time.
%%
%% A separate process performs each read and each proposal, with a limit
%% of `cstate_timeout_ms' (default 1000 ms). The candidate or the leader
%% answers its other messages in that time. If the answer to a proposal
%% does not arrive, the candidate learns the result from the next
%% read.
%%
%% Two processes can be the leader at the same time, for at most `poll_ms'
%% plus the time of a read. Each of them can recruit a Sequencer. The
%% recovery count of the coordinated state then lets one Sequencer write,
%% as for any two recoveries at the same time. FoundationDB has the same
%% property (`design/recovery-internals.md').
%%
%% == Workers ==
%%
%% A worker ({@link redwall_worker}) registers with the leader. The
%% leader monitors each registered worker, and removes a worker when the
%% worker stops or the connection to its node ends.
%%
%% == Recruitment ==
%%
%% The leader recruits when it has no epoch and at least `min_workers'
%% workers (default 1) with a StorageServer. The StorageServer of every worker
%% that can join the epoch is a member, and receives every record
%% ({@link redwall_storage_log}). A cluster of several nodes
%% sets `min_workers' to 2 or more, so that the first epoch does not have the
%% first StorageServer as its only member.
%%
%% <ol>
%% <li>The leader selects the worker for the process of the epoch. The workers
%%   of the class `stateless' come first and the workers of the class
%%   `storage' last. The leader orders the workers of one class by their
%%   nodes, and starts at a different worker in each attempt.</li>
%% <li>The leader starts the process of the epoch, with the StorageServer of
%%   each worker as a candidate for a member. The process performs the
%%   recovery, and adds each candidate that can join
%%   ({@link redwall_recovery}).</li>
%% <li>The leader sends the information about the database to every
%%   worker (see {@link redwall_worker}).</li>
%% </ol>
%%
%% The leader monitors the process of the epoch, and the members after the
%% recovery. When one of them stops, or the connection to its node ends, or
%% the recovery fails, the leader abandons the attempt and recruits again
%% after `retry_ms' (default 35 ms). FoundationDB waits for the same time
%% (`ATTEMPT_RECRUITMENT_DELAY').
%%
%% The leader also compares the recovery count of the coordinated state
%% with its epoch at every read. If the count is above the epoch, the
%% process of another epoch has started a recovery, and the leader
%% recruits again. In FoundationDB, the roles of an ended epoch stop, and
%% the ClusterController learns it from their failure.
%%
%% == Widening ==
%%
%% The copies of an epoch are the number of its members. Every member has
%% every record, so an epoch keeps its data after the loss of all members
%% except one. A StorageServer that registers after the recruitment is a
%% follower. A follower is a StorageServer that is not a member of the epoch.
%%
%% The leader widens an epoch: it adds each follower that has caught up to the
%% members of the running epoch (`redwall_epoch:add_member/3'). An addition is not
%% a recovery, and commits continue.
%%
%% <ol>
%% <li>After the end of a recovery and after each registration, the leader
%%   examines whether a follower has caught up. In this case, the leader
%%   starts a timer of `widen_ms' (default 1000 ms).</li>
%% <li>At the end of the timer, the leader examines the followers again. If a
%%   follower has caught up, the leader sends the event `widening' to its
%%   `notify' function, and adds the followers one after another.</li>
%% <li>If an addition fails, the leader starts the timer again. The next
%%   addition starts with another follower, if there are several.</li>
%% </ol>
%%
%% A temporary process sends the request to the process of the epoch, so the leader
%% answers its other messages in that time.
%%
%% With `widen_ms => infinity', the leader does not widen an epoch.
%% FoundationDB recruits again when a better choice of workers exists
%% (`betterMasterExists' in `fdbserver/ClusterController.actor.h'). This
%% part is not in the paper.
%%
%% == Leave ==
%%
%% A StorageServer can leave its epoch before it stops (`leave/3'). The leader
%% removes the StorageServer from the members of the running epoch
%% (`redwall_epoch:remove_member/3') and ends its monitor of the StorageServer. The
%% stop of the StorageServer then causes no recovery. {@link redwall_leave}
%% sends the request at a planned stop of a node.
%%
%% <ul>
%% <li>A removal starts before an addition. One change of the members runs at a
%%   time.</li>
%% <li>Without an epoch, the request waits for the end of the recovery.</li>
%% <li>The leader does not add the StorageServer again. A recovery uses the
%%   StorageServer as a candidate only if no other StorageServer is
%%   registered.</li>
%% <li>The result is `{error, last_member}' for the only member of the
%%   epoch.</li>
%% </ul>
%%
%% == Sessions ==
%%
%% With the option `sessions', the leader manages the sessions of the
%% workers. See {@link redwall_session} for the keys and for the lease.
%%
%% <ol>
%% <li>The leader has no sessions until its first transaction for the
%%   sessions has committed. That transaction writes the term of the
%%   leader to the database and reads the open sessions. Each session
%%   that it reads has `grace_ms' from that moment.</li>
%% <li>A registration of a worker with a session that is open is
%%   answered at once with the message `session', and the leader records
%%   the time of the registration.</li>
%% <li>For a registration with another session or without one, the
%%   leader opens a new session in a transaction, and answers after the
%%   commit.</li>
%% <li>At each poll, the leader ends the sessions without a registration
%%   for `grace_ms', in a transaction. The leader does not answer a
%%   registration of a session while a transaction ends the session.</li>
%% <li>A registration with the key `close' asks for the end of the
%%   session of the worker (`redwall_session:close/2'). The leader ends
%%   the session with its next transaction, without the wait for
%%   `grace_ms'. The leader sends the message `session_closed' after a
%%   transaction that started after the registration, if no session of the
%%   worker is open. Otherwise the next transaction ends the session.</li>
%% </ol>
%%
%% A temporary process performs each transaction, and one transaction
%% runs at a time. The leader stops the process at a poll if the process
%% has run for 5 seconds or the epoch has changed, and performs the work
%% again. If the database has a higher term, the transaction changes
%% nothing, and the leader has no sessions again. After a recovery that
%% has reset the database, the leader also has no sessions, and reads them
%% again.
%%
%% The transaction that ends a session writes an end record. The leader
%% then clears the owned keys of the session, in the cleanup:
%%
%% <ol>
%% <li>Each transaction for the sessions returns the sessions with an end
%%   record. The leader adds them to its list of ended sessions. The
%%   first transaction of a leader therefore returns the ended sessions
%%   whose cleanup an earlier leader did not complete.</li>
%% <li>A temporary process performs one transaction of the cleanup for the
%%   first session of the list (`redwall_session:clean/3'). It is not the
%%   process of the transactions for the sessions, so a long cleanup does
%%   not delay the start or the end of another session.</li>
%% <li>If the cleanup of the session is not complete, the leader moves the
%%   session to the end of the list. The leader then starts the
%%   next transaction.</li>
%% <li>If the transaction has no result, the leader also moves the session
%%   to the end of the list, so that a session whose cleanup fails does
%%   not stop the cleanup of another session. The leader starts the next
%%   transaction at the next poll or registration.</li>
%% </ol>
%%
%% The leader stops the process of the cleanup in the same cases as the
%% process of a transaction for the sessions.
%%
%% == Departures from FoundationDB ==
%%
%% <ul>
%% <li>FoundationDB has no sessions of workers.</li>
%% <li>FoundationDB elects the ClusterController with a register on each
%%   coordinator, which is not a consensus operation, and the leader sends
%%   a heartbeat to the coordinators (`fdbserver/LeaderElection.actor.cpp').
%%   redwall stores the leader in the coordinated state, and a candidate
%%   detects the failure of the leader with an Erlang monitor. This part
%%   is not in the paper.</li>
%% <li>In FoundationDB 7.3 the recovery runs in the process of the
%%   ClusterController. In redwall the process of the epoch performs the
%%   recovery, as the Sequencer of the paper does.</li>
%% <li>The ClusterController recruits one process for the Sequencer, the
%%   Resolver and the Proxy. FoundationDB recruits a process for each
%%   role.</li>
%% </ul>
%%
%% == Limitations ==
%%
%% <ul>
%% <li>A candidate proposes itself when the connection to the node of the
%%   leader ends. If two candidates cannot connect to each other and both
%%   can connect to the coordinators, each election replaces the leader,
%%   and each new leader starts a recovery.</li>
%% <li>The leader does not stop the process of an abandoned epoch whose
%%   recovery has ended. The process continues to run.</li>
%% <li>The leader learns the process of an attempt in a message. If the
%%   leader abandons the attempt before that message, the leader stops
%%   the process when the message arrives. If the network loses the
%%   message, the process continues, and the recovery of the next attempt
%%   can fail on the recovery count. The leader then recruits again.</li>
%% <li>The leader keeps the workers and the epoch in memory. A new leader
%%   starts a recovery, also when the roles of the current epoch run.
%%   FoundationDB has the same property.</li>
%% <li>The leader does not start StorageServers.</li>
%% <li>If a worker is connected to the leader and not to the worker with the
%%   process of the epoch, the recovery of an attempt fails, and the cluster has no
%%   epoch until a later attempt succeeds.</li>
%% <li>The stop of the node with the process of the epoch, or of the node with the
%%   leader, starts a recovery, also after the StorageServer of the node has
%%   left the epoch.</li>
%% <li>A worker has one of three classes. FoundationDB has more classes,
%%   a fitness of each class for each role, and the locality of a
%%   process.</li>
%% </ul>
-module(redwall_cluster_controller).

-behaviour(gen_server).

-include("redwall_eta.hrl").
-eta_observe({state, [role, term, db_info, ended]}).

-export([start/1, start_link/1, stop/1, info/1, sessions/1, force_recovery/1, leave/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
-export([recruit/4, session_job/4, cleanup_job/4, change_job/3]).

-export_type([options/0, event/0]).

%% `proxy' holds further options of the process of the epoch. `notify'
%% receives the events of the process. A test uses it.
-type options() :: #{
    coordinators := redwall_cstate:servers(),
    min_workers => pos_integer(),
    %% The time in milliseconds from the registration of a follower that
    %% allows more copies until the leader adds it to the epoch. The default
    %% is 1000. With `infinity', the leader does not widen an epoch. See
    %% "Widening".
    widen_ms => non_neg_integer() | infinity,
    proxy => map(),
    poll_ms => pos_integer(),
    retry_ms => non_neg_integer(),
    %% The time limit of a recovery in milliseconds. The default is 5,000.
    %% A recovery in which every operation on the coordinated state and every
    %% request to the members takes its whole default time limit takes about
    %% 4 s.
    recovery_timeout_ms => pos_integer(),
    cstate_timeout_ms => pos_integer(),
    notify => fun((event()) -> term()),
    %% The leader manages the sessions of the workers. The map has
    %% `grace_ms' and `cleanup_batch' (`redwall_session:options/1'). See
    %% "Sessions". The keys `fence' and `end_record' of the map
    %% plant defects for the simulation (`redwall_session:work()'), and
    %% the keys `compare' and `keep_record' also
    %% (`redwall_session:cleanup()'). With `cleanup => false', the leader
    %% performs no cleanup. With `close_commit => false', the leader
    %% answers a request for the end of a session at the start of its
    %% transaction.
    sessions => map(),
    %% `monitor_roles => false' and `step_down => false' plant defects
    %% for the simulation. With the first, the leader does not recruit
    %% after the failure of a role. With the second, a leader stays the
    %% leader when the coordinated state has another term.
    monitor_roles => boolean(),
    step_down => boolean(),
    %% `leave => false' plants a defect for the simulation: the leader answers a
    %% StorageServer that leaves without the removal.
    leave => boolean()
}.

-type event() ::
    {leader, Term :: pos_integer()}
    | {candidate, Term :: non_neg_integer()}
    | {recruiting, Attempt :: pos_integer(), #{atom() => term()}}
    | {recovered, map()}
    | {reset, Epoch :: pos_integer()}
    | {widening, Copies :: pos_integer(), Allowed :: pos_integer()}
    | {members, add | remove, [pid()]}
    | {change_failed, add | remove, pid(), term()}
    | {recovery_failed, term()}
    | {role_failed, redwall_worker:role(), pid()}
    | {superseded, Epoch :: pos_integer(), Count :: pos_integer()}
    | {sessions, map()}
    | {cleanup, map()}.
%% `{sessions, Result}' follows a committed transaction for the sessions.
%% It has the result of the transaction (`redwall_session:result()') with
%% the keys `term' and `ends': the term of the leader, and the sessions
%% that the transaction ended.
%% `{cleanup, Result}' follows a committed transaction of the cleanup. It
%% has the result of the transaction (`redwall_session:clean/3') with the
%% keys `term' and `id': the term of the leader, and the session.
%% `{recovered, Result}' has the result of the recovery
%% (`redwall_recovery:result()') with the key `proxy'. `{reset, Epoch}'
%% follows it when the recovery of the epoch has reset the database
%% (`redwall_recovery', "Reset").
%% `{members, Kind, Members}' follows a change of the members of the epoch and has
%% the members after the change. `{change_failed, Kind, Storage, Reason}' follows a
%% change that failed.
%% `{widening, Copies, Allowed}' precedes the additions of a widening. It has the copies of the epoch and the copies that the
%% members and the followers allow.

%% The first time until the next poll of a candidate after the coordinated
%% state did not answer. The time doubles with each such poll, up to
%% `poll_ms'.
-define(RETRY_MS, 10).

%% The time after which the leader stops the process of a transaction for
%% the sessions.
-define(SESSION_JOB_MS, 5000).

%% The time limit of a change of the members in milliseconds. The change can
%% continue after it.
-define(CHANGE_TIMEOUT_MS, 5000).

%% The default of the option `widen_ms'.
-define(WIDEN_MS, 1000).

%% A registered worker.
-record(worker, {
    node :: node(),
    class :: redwall_worker:class(),
    monitor :: reference(),
    %% The StorageServer of the node of the worker.
    storage :: pid() | undefined,
    %% The epoch in which the StorageServer has caught up as a follower.
    caught_up :: redwall_cstate:epoch() | undefined,
    %% The session of the last registration that the leader has not
    %% answered, with the start time of the lease of the worker.
    session :: {redwall_session:id() | undefined, integer()} | undefined,
    %% The worker asks for the end of this session, and the leader has not
    %% answered.
    close :: {close, redwall_session:id() | undefined} | undefined
}).

%% An open session.
-record(session, {
    node :: node(),
    %% The worker that registered with the session last.
    worker :: pid() | undefined,
    %% The time of the last registration, or the time at which the leader
    %% read the session from the database.
    heard :: integer(),
    %% Whether a transaction that ends the session has started.
    ending = false :: boolean()
}).

%% The process of a transaction for the sessions.
-record(session_job, {
    pid :: pid(),
    monitor :: reference(),
    started :: integer(),
    proxy :: pid(),
    %% The term of the leader that started the transaction.
    term :: pos_integer(),
    %% The sessions that the transaction ends, and the workers of the
    %% sessions that it opens.
    ends :: [redwall_session:id()],
    creates :: [{redwall_session:id(), pid(), node()}],
    %% The workers that asked for the end of their session before the start
    %% of the transaction.
    closes :: [pid()]
}).

%% The process of a transaction of the cleanup.
-record(cleanup_job, {
    pid :: pid(),
    monitor :: reference(),
    started :: integer(),
    proxy :: pid(),
    id :: redwall_session:id()
}).

%% The process of a change of the members.
-record(change_job, {
    pid :: pid(),
    monitor :: reference(),
    kind :: add | remove,
    storage :: pid()
}).

%% The epoch of one attempt.
-record(generation, {
    attempt :: pos_integer(),
    %% The members of the epoch after the recovery.
    members = [] :: [pid()],
    %% The process that waits for the recovery, with its monitor.
    recruiter :: {pid(), reference()} | undefined,
    %% The process of the epoch.
    proxy :: pid() | undefined,
    %% The monitored roles of the attempt.
    roles = #{} :: #{reference() => {redwall_worker:role(), pid()}},
    recovered = false :: boolean()
}).

-record(state, {
    options :: options(),
    role = candidate :: candidate | leader,
    %% The term of this process as the leader.
    term = 0 :: non_neg_integer(),
    %% The term and the ClusterController that this process read last.
    known = {0, undefined} :: {non_neg_integer(), pid() | undefined},
    monitor :: reference() | undefined,
    %% Whether the ClusterController of `known' has stopped or is not
    %% connected.
    down = true :: boolean(),
    %% The monitor of the process that reads the coordinated state or
    %% proposes this process.
    job :: reference() | undefined,
    %% The timer of the next poll, and the time until the next poll of a
    %% candidate after the coordinated state did not answer.
    timer :: reference() | undefined,
    retry_ms = ?RETRY_MS :: pos_integer(),
    workers = #{} :: #{pid() => #worker{}},
    %% The StorageServer of each node, from the last read of the
    %% coordinated state.
    storages = #{} :: #{node() => pid()},
    attempt = 0 :: non_neg_integer(),
    %% Whether the leader waits for `retry_ms' after a failure.
    waiting = false :: boolean(),
    %% The timer of the widening of the epoch.
    widen_timer :: reference() | undefined,
    %% The change of the members in progress, and the number of additions that
    %% the leader has started.
    change_job :: #change_job{} | undefined,
    additions = 0 :: non_neg_integer(),
    %% The StorageServers that leave, each with the caller that waits, or
    %% `undefined' after the answer. See "Leave".
    leaving = #{} :: #{pid() => gen_server:from() | undefined},
    generation :: #generation{} | undefined,
    db_info :: redwall_worker:db_info() | undefined,
    %% The open sessions, or `undefined' before the first transaction of
    %% this leader for the sessions. See "Sessions".
    sessions :: #{redwall_session:id() => #session{}} | undefined,
    session_job :: #session_job{} | undefined,
    %% The number of the last session that this leader opened.
    session_number = 0 :: non_neg_integer(),
    %% Whether a transaction has failed, so that the leader reads the
    %% sessions again.
    session_read = false :: boolean(),
    %% The sessions with an end record, in the order in which the leader
    %% performs their cleanup.
    ended = [] :: [redwall_session:id()],
    cleanup_job :: #cleanup_job{} | undefined
}).

%% @doc Starts a candidate without a link to the caller.
-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options) ->
    gen_server:start(?MODULE, Options, []).

-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    gen_server:start_link(?MODULE, Options, []).

-spec stop(gen_server:server_ref()) -> ok.
stop(Controller) ->
    gen_server:stop(Controller).

%% @doc Returns whether the process is the leader, its term, the nodes of
%% the registered workers, and the information about the database. `copies'
%% is the number of members of the epoch, or `undefined' without an epoch.
%% `allowed_copies' is the number that the members and the followers that
%% have caught up allow. See "Widening".
-spec info(gen_server:server_ref()) ->
    #{
        role := candidate | leader,
        term := non_neg_integer(),
        workers := [node()],
        %% The StorageServers of the cluster, from the coordinated state.
        storages := [pid()],
        copies := pos_integer() | undefined,
        allowed_copies := non_neg_integer(),
        db_info := redwall_worker:db_info() | undefined
    }.
info(Controller) ->
    gen_server:call(Controller, info).

%% @doc Returns the open sessions with the nodes of their workers, in the
%% order of the identifiers, or `undefined' if the process has not read
%% the sessions from the database. See "Sessions".
-spec sessions(gen_server:server_ref()) -> [{redwall_session:id(), node()}] | undefined.
sessions(Controller) ->
    gen_server:call(Controller, sessions).

%% @doc Asks the process to abandon its epoch and to recruit again. A
%% candidate ignores the request. The ClusterController of FoundationDB
%% has the trigger `forceMasterFailure' for the same purpose.
-spec force_recovery(gen_server:server_ref()) -> ok.
force_recovery(Controller) ->
    gen_server:cast(Controller, force_recovery).

%% @doc Removes the StorageServer `Storage' from the members of the epoch, before a
%% planned stop of the StorageServer. After the result `ok', the stop causes
%% no recovery. The error `not_leader' means that the process is not the
%% ClusterController. See "Leave".
-spec leave(gen_server:server_ref(), pid(), timeout()) -> ok | {error, term()}.
leave(Controller, Storage, Timeout) ->
    try
        gen_server:call(Controller, {leave, Storage}, Timeout)
    catch
        exit:{Reason, _Call} ->
            {error, Reason}
    end.

%% @private
init(Options) ->
    self() ! poll,
    {ok, #state{options = Options}}.

%% @private
handle_call(info, _From, State = #state{role = Role, workers = Workers, db_info = Info}) ->
    Reply = #{
        role => Role,
        term => info_term(State),
        workers => lists:sort([Node || #worker{node = Node} <- maps:values(Workers)]),
        storages => storages(State),
        copies => epoch_copies(State),
        allowed_copies => allowed_copies(State),
        db_info => Info
    },
    {reply, Reply, State};
handle_call({leave, _Storage}, _From, State = #state{role = leader, options = #{leave := false}}) ->
    {reply, ok, State};
handle_call({leave, Storage}, From, State = #state{role = leader, leaving = Leaving}) ->
    {noreply, next_change(State#state{leaving = Leaving#{Storage => From}})};
handle_call({leave, _Storage}, _From, State) ->
    {reply, {error, not_leader}, State};
handle_call(sessions, _From, State) ->
    {reply, open_sessions(State), State}.

open_sessions(#state{sessions = undefined}) ->
    undefined;
open_sessions(#state{sessions = Sessions}) ->
    [{Id, Node} || {Id, #session{node = Node}} <- lists:sort(maps:to_list(Sessions))].

info_term(#state{role = leader, term = Term}) ->
    Term;
info_term(#state{role = candidate, known = {Term, _Controller}}) ->
    Term.

%% @private
%% The registration of a worker for the term of this leader.
handle_cast(
    {register, Worker, Registration = #{node := _, class := _}, Term},
    State = #state{role = leader, term = LeaderTerm}
) when Term =:= LeaderTerm ->
    {noreply, register_worker(Worker, Registration, State)};
handle_cast(force_recovery, State = #state{role = leader}) ->
    {noreply, maybe_recruit(abandon(State#state{waiting = false}))};
handle_cast(_Message, State) ->
    {noreply, State}.

register_worker(Worker, Registration = #{node := Node, class := Class}, State) ->
    #state{workers = Workers, db_info = Info} = State,
    Storage = maps:get(storage, Registration, undefined),
    Registered = #worker{
        node = Node,
        class = Class,
        monitor = worker_monitor(Worker, Workers),
        storage = Storage,
        caught_up = maps:get(caught_up, Registration, undefined),
        session = maps:get(session, Registration, undefined),
        close = close_request(Registration)
    },
    _ = ?ETA_LOG(
        {session_trace,
            {reg_in, self(), erlang:monotonic_time(millisecond), State#state.term, Worker,
                case Registered of
                    #worker{close = undefined, session = Session} -> Session;
                    #worker{close = Close} -> Close
                end}}
    ),
    ok = record_storage(Node, Storage, State),
    ok = gen_server:cast(Worker, {db_info, Info}),
    Managed = manage_sessions(State#state{workers = Workers#{Worker => Registered}}),
    schedule_widening(maybe_recruit(forget_stopped(Managed))).

close_request(#{close := Id}) -> {close, Id};
close_request(_Registration) -> undefined.

worker_monitor(Worker, Workers) ->
    case Workers of
        #{Worker := #worker{monitor = Monitor}} ->
            Monitor;
        _ ->
            erlang:monitor(process, Worker)
    end.

%% The leader records a StorageServer that the coordinated state does not
%% have for the node. A temporary process writes it, and the leader then
%% reads the coordinated state, which has the list of the StorageServers
%% of the cluster. The information about the database has the
%% StorageServers. Every worker receives it when the StorageServers
%% change.
record_storage(Node, Storage, #state{options = Options, storages = Storages})
        when is_pid(Storage) ->
    case maps:get(Node, Storages, undefined) =:= Storage of
        true ->
            ok;
        false ->
            Controller = self(),
            #{coordinators := Coordinators} = Options,
            Timeout = maps:get(cstate_timeout_ms, Options, 1000),
            spawn(fun() ->
                _ = redwall_cstate:storage(Coordinators, Node, Storage, Timeout),
                Controller ! poll
            end),
            ok
    end;
record_storage(_Node, _NoStorage, _State) ->
    ok.

%% @private
%% A `recruited' message of another attempt has a process of an attempt
%% that the leader has abandoned. The leader stops the process of the
%% epoch of that attempt.
handle_info(poll, State = #state{options = Options, timer = Timer}) ->
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    Next = erlang:send_after(maps:get(poll_ms, Options, 1000), self(), poll),
    {noreply, poll(manage_sessions(stop_old_session_jobs(State#state{timer = Next})))};
handle_info(recruit, State) ->
    {noreply, maybe_recruit(State#state{waiting = false})};
handle_info({timeout, Timer, widen}, State = #state{widen_timer = Timer}) ->
    {noreply, widen(State#state{widen_timer = undefined})};
handle_info(
    {recruited, Attempt, Role, Pid},
    State = #state{role = leader, generation = #generation{attempt = Current}}
) when Attempt =:= Current ->
    {noreply, recruited(Role, Pid, State)};
handle_info({recruited, _Attempt, proxy, Pid}, State = #state{role = leader}) ->
    exit(Pid, kill),
    {noreply, State};
handle_info(
    {recovered, Attempt, Result, Proxy},
    State = #state{role = leader, generation = #generation{attempt = Current}}
) when Attempt =:= Current ->
    {noreply, recovered(Result, Proxy, State)};
handle_info(
    {recruit_failed, Attempt, Reason},
    State = #state{role = leader, generation = #generation{attempt = Current}}
) when Attempt =:= Current ->
    ok = notify({recovery_failed, Reason}, State),
    {noreply, retry(abandon(State))};
handle_info({'DOWN', Monitor, process, _Pid, Reason}, State = #state{job = Job})
        when Monitor =:= Job ->
    {noreply, job_ended(Reason, State#state{job = undefined})};
handle_info(
    {'DOWN', Monitor, process, _Pid, Reason},
    State = #state{session_job = Job = #session_job{monitor = Monitor}}
) ->
    {noreply, session_job_ended(Reason, Job, State#state{session_job = undefined})};
handle_info(
    {'DOWN', Monitor, process, _Pid, Reason},
    State = #state{cleanup_job = Job = #cleanup_job{monitor = Monitor}}
) ->
    {noreply, cleanup_job_ended(Reason, Job, State#state{cleanup_job = undefined})};
handle_info(
    {'DOWN', Monitor, process, _Pid, Reason},
    State = #state{change_job = Job = #change_job{monitor = Monitor}}
) ->
    {noreply, change_ended(Reason, Job, State#state{change_job = undefined})};
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State = #state{monitor = Watched})
        when Monitor =:= Watched ->
    {noreply, elect(State#state{monitor = undefined, down = true})};
handle_info({'DOWN', Monitor, process, Pid, Reason}, State) ->
    {noreply, process_down(Monitor, Pid, Reason, State)};
handle_info(_Message, State) ->
    {noreply, State}.

%% Starts a process that reads the coordinated state, if no read and no
%% proposal is in progress. The ClusterController process does not wait
%% for the coordinated state, so it answers its other messages in that
%% time.
poll(State = #state{job = undefined, options = Options = #{coordinators := Coordinators}}) ->
    Timeout = maps:get(cstate_timeout_ms, Options, 1000),
    {_Pid, Monitor} = spawn_monitor(fun() ->
        exit({cstate, redwall_cstate:read(Coordinators, Timeout)})
    end),
    State#state{job = Monitor};
poll(State) ->
    State.

recruited(proxy, Pid, State = #state{generation = Generation}) ->
    Monitored = monitor_role(proxy, Pid, Generation),
    State#state{generation = Monitored#generation{proxy = Pid}}.

monitor_role(Role, Pid, Generation = #generation{roles = Roles}) ->
    Generation#generation{roles = Roles#{erlang:monitor(process, Pid) => {Role, Pid}}}.

%% The recovery of the attempt has ended. The event `reset' follows the
%% event `recovered' when the recovery has reset the database. See "Reset"
%% in `redwall_recovery'.
%%
%% The recruiter can receive the result of the recovery before the Proxy
%% stops, and the `'DOWN'' message of the Proxy can reach the leader before
%% the message `recovered'. The leader has then removed the monitor of the
%% Proxy, and the Proxy is not among the roles. The leader treats the
%% recovery as failed, because the Proxy of the epoch does not run.
recovered(Result, Proxy, State = #state{generation = #generation{roles = Roles}}) ->
    case lists:member({proxy, Proxy}, maps:values(Roles)) of
        true -> recovered_monitored(Result, Proxy, State);
        false -> role_failed(proxy, Proxy, State)
    end.

recovered_monitored(Result, Proxy, State = #state{term = Term, generation = Generation}) ->
    #generation{recruiter = {_Pid, Monitor}} = Generation,
    true = erlang:demonitor(Monitor, [flush]),
    #{epoch := Epoch, log_system := #{members := Members}} = Result,
    Recovered = lists:foldl(
        fun(Member, Acc) -> monitor_role(member, Member, Acc) end,
        Generation#generation{
            recruiter = undefined, proxy = Proxy, members = Members, recovered = true
        },
        Members
    ),
    Info = #{term => Term, epoch => Epoch, proxies => [Proxy], storages => storages(State)},
    ok = notify({recovered, Result#{proxy => Proxy}}, State),
    IsReset = maps:get(reset, Result, false),
    _ = IsReset andalso notify({reset, Epoch}, State),
    Broadcast = broadcast(State#state{generation = Recovered, db_info = Info}),
    schedule_widening(next_change(manage_sessions(forget_sessions_if(IsReset, Broadcast)))).

%% A worker has stopped, or the connection to its node has ended. The
%% StorageServer of the worker stays in the coordinated state, so the
%% status of the cluster names a StorageServer that does not run.
process_down(Monitor, Pid, Reason, State = #state{workers = Workers}) ->
    case Workers of
        #{Pid := #worker{monitor = WorkerMonitor}} when WorkerMonitor =:= Monitor ->
            _ = ?ETA_LOG(
                {session_trace,
                    {reg_drop, self(), erlang:monotonic_time(millisecond), State#state.term, Pid}}
            ),
            forget_stopped(State#state{workers = maps:remove(Pid, Workers)});
        _ ->
            generation_process_down(Monitor, Pid, Reason, State)
    end.

%% The recruiter or a role of the attempt has stopped. When the process of
%% the epoch stops during its recovery, the recruiter waits for the
%% process and reports the reason, so the leader only removes the monitor.
%% If the recruiter reports a result instead, `recovered/3' finds that the
%% monitor is gone.
generation_process_down(Monitor, Pid, Reason, State = #state{generation = Generation}) ->
    case Generation of
        #generation{recruiter = {Pid, Monitor}} ->
            ok = notify({recovery_failed, {recruiter, Reason}}, State),
            retry(abandon(State));
        #generation{
            roles = Roles = #{Monitor := {proxy, Pid}}, recovered = false, recruiter = {_, _}
        } ->
            Recovering = Generation#generation{roles = maps:remove(Monitor, Roles)},
            State#state{generation = Recovering};
        #generation{roles = #{Monitor := {Role, Pid}}} ->
            role_failed(Role, Pid, State);
        _ ->
            State
    end.

role_failed(Role, Pid, State = #state{options = Options}) ->
    ok = notify({role_failed, Role, Pid}, State),
    case Options of
        #{monitor_roles := false} ->
            State;
        _ ->
            retry(abandon(State))
    end.

%% The process that read the coordinated state or proposed this process
%% has ended. The reason of its exit has the result.
job_ended({cstate, Result}, State) ->
    cstate_read(Result, State);
job_ended({elected, Result}, State) ->
    elected(Result, State);
job_ended(_NoResult, State) ->
    State.

%% Handles the answer to a read of the coordinated state.
cstate_read({ok, CState}, State) ->
    controller_read(CState, known_storages(CState, State));
cstate_read(_NoAnswer, State) ->
    poll_soon(State).

%% Takes the StorageServers from a read of the coordinated state. If they
%% have changed, every worker receives the information about the
%% database. A candidate keeps the list, so that it has the list when it
%% becomes the leader.
known_storages(
    #{storages := Storages},
    State = #state{role = leader, storages = Known, db_info = Info}
) when Storages =/= Known, is_map(Info) ->
    Changed = State#state{storages = Storages},
    broadcast(Changed#state{db_info = Info#{storages => storages(Changed)}});
known_storages(#{storages := Storages}, State) ->
    State#state{storages = Storages};
known_storages(_CState, State) ->
    State.

controller_read(CState = #{controller := Controller}, State = #state{role = leader}) ->
    leader_read(Controller, CState, State);
controller_read(#{controller := Controller}, State) ->
    candidate_read(Controller, State);
controller_read(_CState, State) ->
    poll_soon(State).

%% The leader is a candidate again when the coordinated state has another
%% ClusterController: another candidate has won an election. `step_down
%% => false' is a planted defect.
leader_read({Term, Pid}, #{count := Count}, State = #state{term = LeaderTerm})
        when Term =:= LeaderTerm, Pid =:= self() ->
    recruit_if_superseded(Count, State);
leader_read(_Controller, _CState, State = #state{options = #{step_down := false}}) ->
    State;
leader_read(Controller = {Term, _Pid}, _CState, State) ->
    Watching = watch(Controller, abandon(refuse_leaves(State))),
    ok = notify({candidate, Term}, Watching),
    Candidate = Watching#state{role = candidate, db_info = undefined},
    elect(forget_workers(forget_sessions_if(true, Candidate))).

%% Recruits again if the recovery count of the coordinated state is above
%% the epoch of the leader. Another Sequencer has then raised the count,
%% and the members of the epoch of the leader are locked or will be locked. No role of the epoch stops in this case, so the monitors of
%% the leader do not show it. The other Sequencer belongs to another
%% leader of an earlier term, or to an attempt that this leader has
%% abandoned.
recruit_if_superseded(
    Count,
    State = #state{generation = #generation{recovered = true}, db_info = #{epoch := Epoch}}
) when is_integer(Epoch), Count > Epoch ->
    ok = notify({superseded, Epoch, Count}, State),
    maybe_recruit(abandon(State#state{waiting = false}));
recruit_if_superseded(_Count, State) ->
    State.

forget_workers(State = #state{workers = Workers}) ->
    lists:foreach(
        fun(#worker{monitor = Monitor}) -> erlang:demonitor(Monitor, [flush]) end,
        maps:values(Workers)
    ),
    State#state{workers = #{}}.

%% The coordinated state can have this candidate as the ClusterController:
%% the coordinated state accepted a proposal of this process, and the
%% answer did not arrive.
candidate_read({Term, Pid}, State) when Pid =:= self() ->
    lead(Term, State);
candidate_read(Controller, State = #state{known = Known}) when Controller =:= Known ->
    elect(State#state{retry_ms = ?RETRY_MS});
candidate_read(Controller, State) ->
    elect(watch(Controller, State#state{retry_ms = ?RETRY_MS})).

%% Polls again soon, after the coordinated state did not answer a
%% candidate. A peace cluster without a leader does not answer, for
%% example directly after its start. The time is 10 ms and doubles up to
%% `poll_ms'.
poll_soon(State = #state{role = candidate, options = Options, timer = Timer}) ->
    #state{retry_ms = RetryMs} = State,
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    PollMs = maps:get(poll_ms, Options, 1000),
    Next = erlang:send_after(min(RetryMs, PollMs), self(), poll),
    State#state{timer = Next, retry_ms = min(PollMs, RetryMs * 2)};
poll_soon(State) ->
    State.

%% Monitors the ClusterController of the term.
watch(Controller = {_Term, Pid}, State = #state{monitor = Watched}) ->
    _ = is_reference(Watched) andalso erlang:demonitor(Watched, [flush]),
    case is_pid(Pid) of
        true ->
            Monitor = erlang:monitor(process, Pid),
            State#state{known = Controller, monitor = Monitor, down = false};
        false ->
            State#state{known = Controller, monitor = undefined, down = true}
    end.

%% Starts a process that proposes this process, if the ClusterController
%% of the term has stopped or is not connected, and no read and no
%% proposal is in progress.
elect(
    State = #state{
        role = candidate,
        down = true,
        job = undefined,
        known = {Term, _Pid},
        options = Options = #{coordinators := Coordinators}
    }
) ->
    Candidate = self(),
    Timeout = maps:get(cstate_timeout_ms, Options, 1000),
    {_Job, Monitor} = spawn_monitor(fun() ->
        exit({elected, redwall_cstate:elect(Coordinators, Term, Candidate, Timeout)})
    end),
    State#state{job = Monitor};
elect(State) ->
    State.

%% Handles the answer to a proposal. The error `term' with this process
%% means that the coordinated state accepted an earlier proposal of this
%% process. Without an answer of the coordinated state, the next poll
%% reads the coordinated state, and the process proposes itself again.
elected(Result, State = #state{role = candidate}) ->
    case Result of
        {ok, Term} ->
            lead(Term, State);
        {error, {term, Actual, Current}} when Current =:= self() ->
            lead(Actual, State);
        {error, {term, Actual, Current}} ->
            elect(watch({Actual, Current}, State));
        _NoAnswer ->
            poll_soon(State)
    end;
elected(_Result, State) ->
    State.

lead(Term, State = #state{monitor = Watched}) ->
    _ = is_reference(Watched) andalso erlang:demonitor(Watched, [flush]),
    Info = #{term => Term, epoch => undefined, proxies => [], storages => storages(State)},
    Leader = State#state{
        role = leader,
        term = Term,
        known = {Term, self()},
        monitor = undefined,
        down = false,
        db_info = Info
    },
    ok = notify({leader, Term}, Leader),
    Leader.

%% Starts an attempt, if the leader has no epoch, does not wait after a
%% failure, and has at least `min_workers' workers with a StorageServer.
maybe_recruit(State = #state{role = leader, generation = undefined, waiting = false}) ->
    case enough_workers(State) of
        true ->
            start_attempt(State);
        false ->
            State
    end;
maybe_recruit(State) ->
    State.

start_attempt(State = #state{workers = Workers, attempt = Previous, options = Options}) ->
    Attempt = Previous + 1,
    Plan = plan(Workers, State#state.leaving, Attempt),
    ok = notify({recruiting, Attempt, Plan}, State),
    Recruiter = spawn_monitor(?MODULE, recruit, [self(), Attempt, Plan, Options]),
    Generation = #generation{attempt = Attempt, recruiter = Recruiter},
    State#state{attempt = Attempt, generation = Generation}.

epoch_copies(#state{generation = #generation{recovered = true, members = Members}}) ->
    length(Members);
epoch_copies(_NoEpoch) ->
    undefined.

%% The number of members that an epoch can have now.
allowed_copies(State) ->
    length(possible_members(State)).

%% The members of the epoch, and the followers that have caught up in this
%% epoch. Without an epoch, the StorageServer of each worker.
possible_members(#state{
    generation = #generation{recovered = true, members = Members},
    db_info = #{epoch := Epoch},
    workers = Workers,
    leaving = Leaving
}) ->
    CaughtUp = [
        Storage
     || #worker{storage = Storage, caught_up = Caught} <- maps:values(Workers),
        is_pid(Storage),
        Caught =:= Epoch,
        not is_map_key(Storage, Leaving)
    ],
    lists:usort(Members ++ CaughtUp);
possible_members(#state{workers = Workers}) ->
    storages_of_workers(Workers).

storages_of_workers(Workers) ->
    [Storage || #worker{storage = Storage} <- maps:values(Workers), is_pid(Storage)].

%% Whether the epoch of the leader can have more copies.
allows_more_copies(State = #state{role = leader, generation = #generation{recovered = true}}) ->
    allowed_copies(State) > epoch_copies(State);
allows_more_copies(_State) ->
    false.

%% Starts the timer of the widening, if the epoch can have more copies and no
%% timer runs. See "Widening" in the module documentation.
schedule_widening(State = #state{widen_timer = undefined, options = Options}) ->
    case {maps:get(widen_ms, Options, ?WIDEN_MS), allows_more_copies(State)} of
        {WidenMs, true} when is_integer(WidenMs) ->
            State#state{widen_timer = erlang:start_timer(WidenMs, self(), widen)};
        _ ->
            State
    end;
schedule_widening(State) ->
    State.

%% The leader can have fewer followers or another epoch at the end of the
%% timer, so it compares the copies again.
widen(State) ->
    case allows_more_copies(State) of
        true ->
            ok = notify({widening, epoch_copies(State), allowed_copies(State)}, State),
            add_next(State);
        false ->
            State
    end.

%% Adds a follower that has caught up, if no change is in progress. The end of a
%% change starts the timer of the widening again.
add_next(State = #state{change_job = undefined, additions = Additions}) ->
    #state{generation = #generation{members = Members}} = State,
    case allows_more_copies(State) of
        true ->
            Followers = possible_members(State) -- Members,
            Storage = lists:nth(Additions rem length(Followers) + 1, Followers),
            start_change(add, Storage, State#state{additions = Additions + 1});
        false ->
            State
    end;
add_next(State) ->
    State.

%% Starts the removal of a StorageServer that leaves, if the leader has an epoch and
%% no change is in progress.
next_change(
    State = #state{
        change_job = undefined,
        generation = #generation{recovered = true, members = Members},
        leaving = Leaving
    }
) ->
    case lists:sort([Storage || Storage := From <- Leaving, From =/= undefined]) of
        [] ->
            State;
        [Storage | _] ->
            case lists:member(Storage, Members) of
                true -> start_change(remove, Storage, State);
                false -> next_change(answer_leave(Storage, ok, State))
            end
    end;
next_change(State) ->
    State.

answer_leave(Storage, Reply, State = #state{leaving = Leaving}) ->
    case Leaving of
        #{Storage := From} when From =/= undefined ->
            ok = gen_server:reply(From, Reply),
            State#state{leaving = Leaving#{Storage := undefined}};
        _ ->
            State
    end.

%% A candidate has no StorageServer that leaves.
refuse_leaves(State = #state{leaving = Leaving}) ->
    Refused = lists:foldl(
        fun(Storage, Acc) -> answer_leave(Storage, {error, not_leader}, Acc) end,
        State,
        maps:keys(Leaving)
    ),
    Refused#state{leaving = #{}}.

%% Forgets the StorageServers that have left and that no worker has.
forget_stopped(State = #state{leaving = Leaving, workers = Workers}) ->
    Registered = storages_of_workers(Workers),
    Kept = maps:filter(
        fun(Storage, From) -> From =/= undefined orelse lists:member(Storage, Registered) end,
        Leaving
    ),
    State#state{leaving = Kept}.

start_change(Kind, Storage, State = #state{generation = #generation{proxy = Proxy}}) ->
    {Pid, Monitor} = spawn_monitor(?MODULE, change_job, [Kind, Proxy, Storage]),
    Job = #change_job{pid = Pid, monitor = Monitor, kind = Kind, storage = Storage},
    State#state{change_job = Job}.

%% @private
%% The process of one change of the members. The reason of its exit has the result.
-spec change_job(add | remove, pid(), pid()) -> no_return().
change_job(Kind, Proxy, Storage) ->
    Result =
        try
            case Kind of
                add -> redwall_epoch:add_member(Proxy, Storage, ?CHANGE_TIMEOUT_MS);
                remove -> redwall_epoch:remove_member(Proxy, Storage, ?CHANGE_TIMEOUT_MS)
            end
        catch
            exit:{Reason, _Call} -> {error, Reason}
        end,
    exit({change, Result}).

%% The leader ends its monitor of a removed member before it answers the
%% StorageServer, so the stop of the StorageServer is not the failure of a role.
change_ended({change, {ok, Members}}, #change_job{kind = Kind, storage = Storage}, State) ->
    Changed = set_members(Members, State),
    ok = notify({members, Kind, Members}, Changed),
    Next = next_change(answer_leave_if(Kind =:= remove, Storage, ok, Changed)),
    schedule_widening(add_next(Next));
change_ended(Failed, #change_job{kind = Kind, storage = Storage}, State) ->
    Error =
        case Failed of
            {change, {error, Reason}} -> {error, Reason};
            Reason -> {error, Reason}
        end,
    ok = notify({change_failed, Kind, Storage, element(2, Error)}, State),
    Next = next_change(answer_leave_if(Kind =:= remove, Storage, Error, State)),
    schedule_widening(Next).

answer_leave_if(true, Storage, Reply, State) ->
    answer_leave(Storage, Reply, State);
answer_leave_if(false, _Storage, _Reply, State) ->
    State.

%% Monitors the added members, and ends the monitors of the removed members.
set_members(Members, State = #state{generation = Generation = #generation{members = Known, roles = Roles}}) ->
    Removed = Known -- Members,
    Kept = maps:filter(
        fun
            (Monitor, {member, Pid}) ->
                not (lists:member(Pid, Removed) andalso erlang:demonitor(Monitor, [flush]));
            (_Monitor, _Role) ->
                true
        end,
        Roles
    ),
    Changed = lists:foldl(
        fun(Member, Acc) -> monitor_role(member, Member, Acc) end,
        Generation#generation{members = Members, roles = Kept},
        Members -- Known
    ),
    State#state{generation = Changed}.

stop_change_job(State = #state{change_job = #change_job{pid = Pid, monitor = Monitor}}) ->
    true = erlang:demonitor(Monitor, [flush]),
    true = exit(Pid, kill),
    State#state{change_job = undefined};
stop_change_job(State) ->
    State.

enough_workers(#state{workers = Workers, options = Options}) ->
    length(storages_of_workers(Workers)) >= maps:get(min_workers, Options, 1).

%% The candidates for the members, and the worker of the process of the
%% epoch. The attempt selects the first worker of a class.
plan(Workers, Leaving, Attempt) ->
    Sorted = lists:sort([
        {Node, Class, Worker}
     || {Worker, #worker{node = Node, class = Class}} <- maps:to_list(Workers)
    ]),
    [ForProxy | _] = order_by_rank(Sorted, #{stateless => 0, unset => 1, storage => 2}, Attempt),
    Registered = [
        Storage
     || {_Node, _Class, Worker} <- Sorted,
        #worker{storage = Storage} <- [maps:get(Worker, Workers)],
        is_pid(Storage)
    ],
    Candidates =
        case [Storage || Storage <- Registered, not is_map_key(Storage, Leaving)] of
            [] -> Registered;
            Staying -> Staying
        end,
    #{candidates => Candidates, proxy => ForProxy}.

%% The workers of the rank 0, then of the rank 1, then of the rank 2.
order_by_rank(Sorted, Ranks, Attempt) ->
    rotate(workers_of_rank(0, Sorted, Ranks), Attempt) ++
        rotate(workers_of_rank(1, Sorted, Ranks), Attempt) ++
        rotate(workers_of_rank(2, Sorted, Ranks), Attempt).

workers_of_rank(Rank, Sorted, Ranks) ->
    [Worker || {_Node, Class, Worker} <- Sorted, maps:get(Class, Ranks) =:= Rank].

%% The workers of one rank in the order of their nodes, with a first
%% worker that the attempt selects. Two attempts in sequence then have
%% different workers for a role, if the rank has several workers.
rotate([], _Attempt) ->
    [];
rotate(Group, Attempt) ->
    {Front, Back} = lists:split(Attempt rem length(Group), Group),
    Back ++ Front.

%% @private
%% The process of one attempt. It starts the process of the epoch and waits
%% for the end of its recovery.
recruit(Controller, Attempt, Plan, Options = #{coordinators := Coordinators}) ->
    #{candidates := Candidates, proxy := ProxyWorker} = Plan,
    ProxyOptions = (maps:get(proxy, Options, #{}))#{
        coordinators => Coordinators,
        candidates => Candidates
    },
    Started = redwall_worker:start_role(ProxyWorker, proxy, ProxyOptions),
    case Started of
        {ok, Proxy} ->
            Controller ! {recruited, Attempt, proxy, Proxy},
            await_recovery(Proxy, Controller, Attempt, Options);
        {error, Reason} ->
            Controller ! {recruit_failed, Attempt, {proxy, Reason}}
    end.

await_recovery(Proxy, Controller, Attempt, Options) ->
    try redwall_epoch:recovered(Proxy, maps:get(recovery_timeout_ms, Options, 5000)) of
        {ok, Result} ->
            Controller ! {recovered, Attempt, Result, Proxy}
    catch
        exit:{{shutdown, {recovery, Reason}}, _Call} ->
            Controller ! {recruit_failed, Attempt, Reason};
        exit:{Reason, _Call} ->
            Controller ! {recruit_failed, Attempt, {proxy, Reason}}
    end.

%% Ends the attempt. The leader stops the Sequencer of an attempt whose
%% recovery has not ended, so that the Sequencer does not recruit after
%% this point. If the leader does not know the Sequencer yet, it stops the
%% Sequencer when the message of the recruiter arrives. The recruiter and
%% the other roles continue. The leader ignores the later messages of the
%% recruiter.
abandon(State = #state{generation = undefined}) ->
    State;
abandon(State0 = #state{generation = Generation}) ->
    State = #state{db_info = Info} = stop_change_job(State0),
    #generation{recruiter = Recruiter, proxy = Proxy, roles = Roles, recovered = Recovered} =
        Generation,
    true = demonitor_recruiter(Recruiter),
    _ = is_pid(Proxy) andalso not Recovered andalso exit(Proxy, kill),
    lists:foreach(fun(Monitor) -> erlang:demonitor(Monitor, [flush]) end, maps:keys(Roles)),
    Abandoned = State#state{generation = undefined},
    case Info of
        #{epoch := Epoch} when Epoch =/= undefined ->
            broadcast(Abandoned#state{db_info = Info#{epoch := undefined, proxies := []}});
        _ ->
            Abandoned
    end.

demonitor_recruiter({_Pid, Monitor}) ->
    erlang:demonitor(Monitor, [flush]);
demonitor_recruiter(undefined) ->
    true.

%% Recruits again after `retry_ms'. A registration of a worker in that
%% time does not start an attempt.
retry(State = #state{waiting = true}) ->
    State;
retry(State = #state{options = Options}) ->
    _ = erlang:send_after(maps:get(retry_ms, Options, 35), self(), recruit),
    State#state{waiting = true}.

%% Answers the registrations with an open session, and starts a
%% transaction for the sessions and one of the cleanup if the leader has
%% work for them. See
%% "Sessions" in the module documentation.
manage_sessions(State = #state{role = leader, options = #{sessions := _}}) ->
    start_cleanup_job(start_session_job(answer_sessions(State)));
manage_sessions(State) ->
    State.

%% Answers each registration that the leader has not answered and whose
%% worker has an open session.
answer_sessions(State = #state{sessions = undefined}) ->
    State;
answer_sessions(State = #state{workers = Workers}) ->
    lists:foldl(fun answer_session/2, State, lists:sort(maps:to_list(Workers))).

answer_session({_Pid, #worker{session = undefined}}, State) ->
    State;
answer_session({Pid, Worker = #worker{session = {Requested, LeaseStart}}}, State) ->
    #state{sessions = Sessions, workers = Workers, term = Term} = State,
    case session_of_worker(Pid, Requested, Sessions) of
        {ok, Id, Session} ->
            Heard = Session#session{worker = Pid, heard = erlang:monotonic_time(millisecond)},
            ok = gen_server:cast(Pid, {session, Term, Id, LeaseStart}),
            _ = ?ETA_LOG(
                {session_trace,
                    {answer, self(), Heard#session.heard, Term, Pid, Id, LeaseStart}}
            ),
            State#state{
                sessions = Sessions#{Id := Heard},
                workers = Workers#{Pid := Worker#worker{session = undefined}}
            };
        none ->
            State
    end.

%% The open session of a worker: the session with which the worker
%% registered last, or else the session of the registration. A worker can
%% send a registration with its earlier session before it receives the
%% answer with a new one.
session_of_worker(Pid, Requested, Sessions) ->
    Open = [Entry || Entry = {_Id, #session{ending = false}} <- lists:sort(maps:to_list(Sessions))],
    case lists:search(fun({_Id, #session{worker = Worker}}) -> Worker =:= Pid end, Open) of
        {value, {Id, Session}} ->
            {ok, Id, Session};
        false ->
            case lists:keyfind(Requested, 1, Open) of
                {Id, Session} -> {ok, Id, Session};
                false -> none
            end
    end.

%% Starts the process of one transaction, if no such process runs, the
%% cluster has an epoch, and the leader has work: it has not read the
%% sessions, a session has had no registration for `grace_ms', a
%% registration has no open session, or a worker asks for the end of its
%% session.
start_session_job(
    State = #state{
        session_job = undefined,
        options = #{sessions := Options},
        db_info = #{proxies := [Proxy | _]},
        term = Term
    }
) ->
    #{grace_ms := Grace} = redwall_session:options(Options),
    Closes = sessions_to_close(State),
    {Ends, Ending} = sessions_to_end(Grace, Closes, State),
    {Creates, Numbered} = sessions_to_open(Ending),
    Needed =
        Numbered#state.sessions =:= undefined orelse Numbered#state.session_read orelse
            Ends =/= [] orelse Creates =/= [] orelse Closes =/= [],
    case Needed of
        true ->
            Defects = maps:with([fence, end_record], Options),
            Work = Defects#{ends => Ends, creates => [{Id, Node} || {Id, _Pid, Node} <- Creates]},
            Arguments = [Proxy, storages(Numbered), Term, Work],
            {Pid, Monitor} = spawn_monitor(?MODULE, session_job, Arguments),
            _ = ?ETA_LOG(
                {session_trace,
                    {job_start, self(), erlang:monotonic_time(millisecond), Term, Ends,
                        [{Id, Worker} || {Id, Worker, _Node} <- Creates],
                        [Closing || {Closing, _Id} <- Closes]}}
            ),
            Job = #session_job{
                pid = Pid,
                monitor = Monitor,
                term = Term,
                started = erlang:monotonic_time(millisecond),
                proxy = Proxy,
                ends = Ends,
                creates = Creates,
                closes = [Closing || {Closing, _Id} <- Closes]
            },
            Started = Numbered#state{session_job = Job, session_read = false},
            case maps:get(close_commit, Options, true) of
                true -> Started;
                false -> answer_closes(Closes, Started)
            end;
        false ->
            State
    end;
start_session_job(State) ->
    State.

%% The workers that ask for the end of their session, each with the
%% identifier of its request.
sessions_to_close(#state{workers = Workers}) ->
    [{Pid, Id} || {Pid, #worker{close = {close, Id}}} <- lists:sort(maps:to_list(Workers))].

%% Whether the open session `Id' is a session of a worker that asks for
%% the end of its session. A worker that has not received the answer with
%% its session does not know the identifier.
is_session_to_close(Id, #session{worker = Worker}, Closes) ->
    lists:any(fun({Pid, Requested}) -> Pid =:= Worker orelse Requested =:= Id end, Closes).

%% Answers the requests for the end of a session.
answer_closes(Closes, State) ->
    lists:foldl(
        fun({Pid, _Id}, Acc = #state{workers = Workers}) ->
            #{Pid := Worker} = Workers,
            ok = gen_server:cast(Pid, session_closed),
            Acc#state{workers = Workers#{Pid := Worker#worker{close = undefined}}}
        end,
        State,
        Closes
    ).

%% The sessions without a registration for `Grace' milliseconds, the
%% sessions that an earlier transaction did not end, and the sessions of
%% the workers of `Closes'. The leader marks them, and answers no
%% registration of them.
sessions_to_end(_Grace, _Closes, State = #state{sessions = undefined}) ->
    {[], State};
sessions_to_end(Grace, Closes, State = #state{sessions = Sessions}) ->
    Now = erlang:monotonic_time(millisecond),
    Marked = maps:map(
        fun(Id, Session = #session{heard = Heard, ending = Ending}) ->
            End =
                Ending orelse Now - Heard >= Grace orelse
                    is_session_to_close(Id, Session, Closes),
            Session#session{ending = End}
        end,
        Sessions
    ),
    Ends = [Id || {Id, #session{ending = true}} <- lists:sort(maps:to_list(Marked))],
    {Ends, State#state{sessions = Marked}}.

%% A new session for each registration that the leader has not answered.
%% The leader has answered the registrations with an open session before.
sessions_to_open(State = #state{sessions = undefined}) ->
    {[], State};
sessions_to_open(State = #state{workers = Workers, term = Term, session_number = Last}) ->
    Waiting = [
        {Pid, Node}
     || {Pid, #worker{node = Node, session = {_Requested, _LeaseStart}}} <-
            lists:sort(maps:to_list(Workers))
    ],
    Numbers = lists:seq(Last + 1, Last + length(Waiting)),
    Creates = [{{Term, Number}, Pid, Node} || {Number, {Pid, Node}} <- lists:zip(Numbers, Waiting)],
    {Creates, State#state{session_number = Last + length(Waiting)}}.

%% @private
%% The process of one transaction for the sessions. The reason of its exit
%% has the result.
-spec session_job(pid(), [pid()], pos_integer(), redwall_session:work()) -> no_return().
session_job(Proxy, Storages, Term, Work) ->
    Db = redwall:open(#{proxy => Proxy, storage => Storages}),
    exit({sessions, redwall_session:manage(Db, Term, Work)}).

%% The transaction has committed, and `Open' has the open sessions of the
%% database. A session that the leader knows keeps its worker and its
%% time. A session that the transaction opened has its worker. Another
%% session is one that an earlier leader opened, and has `grace_ms' from
%% now.
%%
%% The leader answers each worker that asked for the end of its session
%% before the start of the transaction, if no session of the worker is
%% open.
session_job_ended({sessions, {ok, Result = #{open := Open, ended := Ended}}}, Job, State) ->
    #session_job{ends = Ends, creates = Creates, closes = Before} = Job,
    ok = notify({sessions, Result#{term => State#state.term, ends => Ends}}, State),
    Known = known_sessions(State),
    Now = erlang:monotonic_time(millisecond),
    Sessions = maps:from_list([
        {Id, open_session(Id, Node, Known, Creates, Now)}
     || {Id, Node} <- Open
    ]),
    Closed = [
        Close
     || Close = {Pid, _Id} <- sessions_to_close(State),
        lists:member(Pid, Before),
        not lists:any(
            fun({Id, Session}) -> is_session_to_close(Id, Session, [Close]) end,
            maps:to_list(Sessions)
        )
    ],
    _ = ?ETA_LOG(
        {session_trace,
            {job_return, self(), Now, Job#session_job.term,
                {ok, maps:get(read_version, Result), [Pid || {Pid, _} <- Closed]}, [
                {Id, Heard, Ending, Worker}
             || {Id, #session{heard = Heard, ending = Ending, worker = Worker}} <-
                    lists:sort(maps:to_list(Sessions))
            ]}}
    ),
    Queue = State#state.ended,
    Answered = answer_closes(Closed, State),
    manage_sessions(Answered#state{sessions = Sessions, ended = Queue ++ (Ended -- Queue)});
%% The database has a higher term: another leader manages the sessions.
%% This leader has no sessions and answers no registration.
session_job_ended({sessions, superseded}, _Job, State) ->
    _ = ?ETA_LOG(
        {session_trace,
            {job_return, self(), erlang:monotonic_time(millisecond), _Job#session_job.term,
                superseded, []}}
    ),
    State#state{sessions = undefined, ended = []};
%% The transaction has no result. The leader performs the work again at
%% the next poll, and reads the sessions also when it has no other work.
session_job_ended(_NoResult, _Job, State) ->
    _ = ?ETA_LOG(
        {session_trace,
            {job_return, self(), erlang:monotonic_time(millisecond), _Job#session_job.term, lost,
                []}}
    ),
    State#state{session_read = true}.

known_sessions(#state{sessions = undefined}) ->
    #{};
known_sessions(#state{sessions = Sessions}) ->
    Sessions.

open_session(Id, Node, Known, Creates, Now) ->
    case {Known, lists:keyfind(Id, 1, Creates)} of
        {#{Id := Session}, _} ->
            Session#session{ending = false};
        {_, {Id, Pid, Node}} ->
            #session{node = Node, worker = Pid, heard = Now};
        {_, false} ->
            #session{node = Node, heard = Now}
    end.

%% Starts the process of one transaction of the cleanup, if no such
%% process runs, the cluster has an epoch, and a session has an end
%% record.
start_cleanup_job(
    State = #state{
        cleanup_job = undefined,
        ended = [Id | _],
        options = #{sessions := Options},
        db_info = #{proxies := [Proxy | _]}
    }
) when not is_map_key(cleanup, Options) ->
    #{cleanup_batch := Batch} = redwall_session:options(Options),
    Cleanup = (maps:with([compare, keep_record], Options))#{batch => Batch},
    {Pid, Monitor} = spawn_monitor(?MODULE, cleanup_job, [Proxy, storages(State), Id, Cleanup]),
    Job = #cleanup_job{
        pid = Pid,
        monitor = Monitor,
        started = erlang:monotonic_time(millisecond),
        proxy = Proxy,
        id = Id
    },
    State#state{cleanup_job = Job};
start_cleanup_job(State) ->
    State.

%% @private
%% The process of one transaction of the cleanup. The reason of its exit
%% has the result.
-spec cleanup_job(pid(), [pid()], redwall_session:id(), redwall_session:cleanup()) -> no_return().
cleanup_job(Proxy, Storages, Id, Cleanup) ->
    Db = redwall:open(#{proxy => Proxy, storage => Storages}),
    exit({cleanup, redwall_session:clean(Db, Id, Cleanup)}).

%% After a transaction without a result, the leader does not start the
%% next one here, so that a transaction that fails at once does not run
%% again without a pause.
cleanup_job_ended({cleanup, {ok, Result = #{complete := Complete}}}, Job, State) ->
    #cleanup_job{id = Id} = Job,
    ok = notify({cleanup, Result#{term => State#state.term, id => Id}}, State),
    Others = lists:delete(Id, State#state.ended),
    case Complete of
        true -> start_cleanup_job(State#state{ended = Others});
        false -> start_cleanup_job(State#state{ended = Others ++ [Id]})
    end;
cleanup_job_ended(_NoResult, #cleanup_job{id = Id}, State = #state{ended = Ended}) ->
    State#state{ended = lists:delete(Id, Ended) ++ [Id]}.

%% Stops the process of a transaction that has run for 5 seconds, or whose
%% Proxy is not the Proxy of the epoch. A transaction waits without a
%% limit while its Proxy does not answer.
stop_old_session_jobs(State = #state{session_job = SessionJob, cleanup_job = CleanupJob}) ->
    ok =
        case SessionJob of
            #session_job{pid = SessionPid, started = SessionStarted, proxy = SessionProxy} ->
                stop_old_job(SessionPid, SessionStarted, SessionProxy, State);
            undefined ->
                ok
        end,
    ok =
        case CleanupJob of
            #cleanup_job{pid = CleanupPid, started = CleanupStarted, proxy = CleanupProxy} ->
                stop_old_job(CleanupPid, CleanupStarted, CleanupProxy, State);
            undefined ->
                ok
        end,
    State.

stop_old_job(Pid, Started, JobProxy, #state{db_info = Info}) ->
    Age = erlang:monotonic_time(millisecond) - Started,
    Current =
        case Info of
            #{proxies := [Proxy | _]} -> Proxy =:= JobProxy;
            _ -> false
        end,
    _ = (Age >= ?SESSION_JOB_MS orelse not Current) andalso exit(Pid, kill),
    ok.

%% The leader has no sessions after a reset of the database, and a
%% candidate has none.
forget_sessions_if(false, State) ->
    State;
forget_sessions_if(true, State = #state{session_job = Job, cleanup_job = CleanupJob}) ->
    _ = ?ETA_LOG(
        {session_trace,
            {forget, self(), erlang:monotonic_time(millisecond), State#state.role,
                State#state.term, Job =/= undefined andalso Job#session_job.term}}
    ),
    ok = stop_session_job(Job),
    ok = stop_cleanup_job(CleanupJob),
    State#state{
        sessions = undefined,
        session_job = undefined,
        session_read = false,
        ended = [],
        cleanup_job = undefined
    }.

stop_session_job(#session_job{pid = Pid, monitor = Monitor}) ->
    true = erlang:demonitor(Monitor, [flush]),
    true = exit(Pid, kill),
    ok;
stop_session_job(undefined) ->
    ok.

stop_cleanup_job(#cleanup_job{pid = Pid, monitor = Monitor}) ->
    true = erlang:demonitor(Monitor, [flush]),
    true = exit(Pid, kill),
    ok;
stop_cleanup_job(undefined) ->
    ok.

%% The StorageServers of the cluster from the coordinated state, in the
%% order of their nodes.
storages(#state{storages = Storages}) ->
    [Storage || {_Node, Storage} <- lists:sort(maps:to_list(Storages))].

%% Sends the information about the database to every registered worker.
broadcast(State = #state{workers = Workers, db_info = Info}) ->
    lists:foreach(
        fun(Worker) -> gen_server:cast(Worker, {db_info, Info}) end,
        lists:sort(maps:keys(Workers))
    ),
    State.

notify(Event, #state{options = #{notify := Notify}}) ->
    _ = Notify(Event),
    ok;
notify(_Event, _State) ->
    ok.
