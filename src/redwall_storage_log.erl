%% @doc The log of a StorageServer, and its duties as a member of an epoch.
%%
%% redwall has no LogServer. The Proxy of an epoch sends each log record to
%% the members of the epoch. A member is a StorageServer
%% ({@link redwall_storage}). See sections 2.4.3 and 2.4.4 of Zhou et al.,
%% "FoundationDB: A Distributed Unbundled Transactional Key Value Store",
%% SIGMOD 2021, for the LogServer of the paper. `formal/Recovery.tla' models
%% a member with the actions `Persist', `LockMember' and `Join'.
%%
%% The functions with a state as an argument run in the process of the
%% StorageServer. The other functions send a message to it.
%%
%% == Records ==
%%
%% A record has:
%%
%% <ul>
%% <li>the LSN of the record;</li>
%% <li>the previous LSN: the LSN that the Sequencer assigned before this
%%   LSN;</li>
%% <li>the Known Committed Version (KCV) of the Proxy;</li>
%% <li>the body.</li>
%% </ul>
%%
%% A member accepts a record only when the previous LSN of the record is the
%% version of the member. A record that arrives before the record with the
%% previous LSN waits. The member adds the record to its log, answers the
%% push, and then applies the writes of the record to its store. The version
%% of a member is therefore also its Durable Version.
%%
%% == Epoch of a member ==
%%
%% A StorageServer keeps three epochs:
%%
%% <ul>
%% <li>`epoch': the last epoch that the StorageServer knows from the
%%   coordinated state, from a push, or from a join as the previous epoch.
%%   The data of the StorageServer is the data of the records of this epoch,
%%   and of the epochs before it, up to the version of the StorageServer.</li>
%% <li>`joined': the last epoch that the StorageServer has joined as a
%%   member.</li>
%% <li>`promised': the highest epoch whose Sequencer has locked the
%%   StorageServer or has added it as a member. The StorageServer accepts a
%%   push only when `joined' and `promised' are the epoch of the push.</li>
%% </ul>
%%
%% == Lock ==
%%
%% The Sequencer of a later epoch locks the members of the previous epoch
%% during a recovery. A locked member accepts no push, and answers
%% `{error, stopped}' to every push, also to the pushes that wait. The
%% answer to the lock has the version of the member. A member does not
%% answer the lock of an epoch at or below `promised' with a version.
%%
%% == Join ==
%%
%% The Sequencer adds a StorageServer to the new epoch with a join. The join
%% has the previous epoch and the Recovery Version. The StorageServer checks
%% that its data is from the previous epoch:
%%
%% <ul>
%% <li>With a version above the Recovery Version, it removes the writes above
%%   the Recovery Version.</li>
%% <li>With a version below the Recovery Version, it answers `{behind,
%%   Version}'. The Sequencer reads the missing records from a locked member
%%   and sends the join again with these records.</li>
%% <li>In the first epoch of a database, the StorageServer has no data. After
%%   a reset it removes its data of the generation before.</li>
%% </ul>
%%
%% The coordinated state can refuse the log system of the new epoch after
%% the join. The StorageServer then has the data of the previous epoch up to
%% the Recovery Version. Every acknowledged record is at or below that
%% version, so the next recovery can use the StorageServer.
%%
%% == Join of a running epoch ==
%%
%% The process of an epoch can add a follower to the members while the epoch runs
%% ({@link redwall_epoch}, "Changes of the members"). The request is
%% `{join_running, Epoch, First}'. `First' is the LSN of the recovery transaction
%% of the epoch.
%%
%% <ul>
%% <li>A StorageServer that knows the epoch and has the record `First' joins the
%%   epoch, and answers with its version. It answers a second request in the
%%   same way.</li>
%% <li>The StorageServer accepts the pushes of the epoch from then on. It also
%%   continues to read records from a member, because it does not have
%%   the records between its version and the first push. When it has read the
%%   record of a push that waits, it answers the push.</li>
%% <li>When the StorageServer reads from the coordinated state that it is a
%%   member, it stops reading records from the other member.</li>
%% <li>If the other member has removed the records that the StorageServer needs, the
%%   StorageServer is a follower again before it copies the data.</li>
%% </ul>
%%
%% A StorageServer that reads from the coordinated state that it is not a member
%% any more is a follower again. The answer to a tail is then
%% `{error, not_member}', and the other StorageServer reads the
%% coordinated state.
%%
%% == Tail ==
%%
%% A StorageServer that is not a member of the epoch reads the records with
%% the request `{tail, Epoch, After, Wait}' from one member. The member
%% answers with the records above `After', and with its Known Committed
%% Version. If the member has no such record, the answer waits for the next
%% record. With `Wait' false, the member answers at once without a record.
%% The follower then knows that it has caught up. An answer ends when the
%% size of the bodies reaches `tail_bytes'.
%%
%% == Followers that are behind ==
%%
%% A follower is behind when an answer does not have the last record of the
%% log. The member then limits the records that it accepts, so that the
%% follower catches up at every load:
%%
%% <ul>
%% <li>After an answer with `N' bytes, the member accepts records with `N / 2'
%%   bytes. The next push then waits until the follower sends its next
%%   request. The follower therefore receives two times as many bytes as the
%%   member accepts, also if the follower is slower than the member.</li>
%% <li>The last accepted record can exceed the limit. The member subtracts
%%   the excess from the next limit.</li>
%% <li>The member keeps the records above the version of the last request in
%%   its log.</li>
%% <li>The two rules end when an answer has the last record of the log, or
%%   250 ms after the last request. A follower that has stopped therefore
%%   delays a commit by at most 250 ms.</li>
%% </ul>
%%
%% This part is not in the paper.
%%
%% == Size of the log ==
%%
%% Every StorageServer keeps the last records that it has applied. A
%% StorageServer that is behind needs them, and a recovery needs the records
%% above the Known Committed Version. When the bodies have more than
%% `log_bytes' bytes, the StorageServer removes the oldest records. It keeps
%% the records above its Known Committed Version, the records above the
%% version of each copy that another StorageServer reads from it, and the
%% records for a follower that is behind. The last removed LSN is the floor
%% of the log. The answer to a request for records below the floor is
%% `{removed, Floor}', and the other StorageServer then copies the data.
%%
%% == Confirmation of the epoch ==
%%
%% A Proxy asks the members whether the epoch is live before it gives a read
%% version. A member answers `ok' until a Sequencer locks it. FoundationDB
%% has the same request (`confirmRunning' in `fdbserver/TLogServer.actor.cpp').
%% The paper does not describe it.
-module(redwall_storage_log).

-include("redwall_eta.hrl").
-include("redwall_storage.hrl").

%% Messages to a StorageServer.
-export([push/6, lock/2, join/2, confirm/2, peek/3, tail/4]).
-export([lost/2, alive/1]).
%% The process of the StorageServer.
-export([new/0, handle/3, add/4, remove_above/2, remove_all/2, trim/1]).
-export([is_member/1, stop_callers/1, answer_tails/1, follower_expired/3]).
-export([release/1, leave_running/1, removed/1]).

-export_type([body/0, record/0, join/0]).

-type epoch() :: redwall_cstate:epoch().
-type version() :: redwall_cstate:version().

%% The body of a log record.
-type body() :: term().

%% `{LSN, PreviousLSN, Body}'.
-type record() :: {version(), version(), body()}.

%% `previous' is the previous epoch, or `undefined' for the first epoch of a
%% database and after a reset. `records' has the records between the version
%% of the StorageServer and the Recovery Version `version'. The value
%% `skip' is a planted defect: the StorageServer takes the Recovery Version
%% without the records.
-type join() :: #{
    epoch := epoch(),
    previous := epoch() | undefined,
    generation := non_neg_integer(),
    version := version(),
    records := [record()] | skip
}.

-define(TIMEOUT_MS, 5000).
%% The time in milliseconds after which a follower that is behind no longer
%% limits the member. The value is below the default of `push_timeout_ms'
%% (`redwall_epoch').
-define(BEHIND_MS, 250).

%% @doc Sends the record `LSN' to a member. `Prev' is the previous LSN and
%% `KCV' is the Known Committed Version of the Proxy. The result `{ok, LSN}'
%% means that the member has the record. The other results are:
%%
%% <ul>
%% <li>`{error, stopped}': the StorageServer knows a later epoch.</li>
%% <li>`{error, {epoch, Epoch}}': the StorageServer has not joined the
%%   epoch. `Epoch' is the last epoch that it has joined.</li>
%% <li>`{error, {conflict, LSN}}': the member has a different record with
%%   the same LSN or with the same previous LSN.</li>
%% </ul>
-spec push(gen_server:server_ref(), epoch(), version(), version(), version(), body()) ->
    {ok, version()} | {error, term()}.
push(Storage, Epoch, Prev, LSN, KCV, Body) ->
    gen_server:call(Storage, {push, Epoch, Prev, LSN, KCV, Body}, ?TIMEOUT_MS).

%% @doc Locks a member for the Sequencer of `Epoch'. The result has the
%% version of the member.
-spec lock(gen_server:server_ref(), epoch()) -> {ok, version()} | {error, term()}.
lock(Storage, Epoch) ->
    gen_server:call(Storage, {lock, Epoch}, ?TIMEOUT_MS).

%% @doc Adds the StorageServer to an epoch. See "Join".
-spec join(gen_server:server_ref(), join()) -> ok | {behind, version()} | {error, term()}.
join(Storage, Join) ->
    gen_server:call(Storage, {join, Join}, ?TIMEOUT_MS).

%% @doc Asks whether the epoch of the member is live.
-spec confirm(gen_server:server_ref(), epoch()) -> ok | {error, term()}.
confirm(Storage, Epoch) ->
    gen_server:call(Storage, {confirm, Epoch}, ?TIMEOUT_MS).

%% @doc Returns the records with `After < LSN =< UpTo', in the order of the
%% LSNs, or `{removed, Floor}' if the log does not have all of them.
-spec peek(gen_server:server_ref(), version(), version()) ->
    {ok, [record()]} | {removed, version()}.
peek(Storage, After, UpTo) ->
    gen_server:call(Storage, {peek, After, UpTo}, ?TIMEOUT_MS).

%% @doc Returns records above `After'. See "Tail". The third element is
%% whether the answer has the last record of the member.
-spec tail(gen_server:server_ref(), epoch(), version(), boolean()) ->
    {ok, [record()], boolean(), version()} | {removed, version()} | {error, stopped}.
tail(Storage, Epoch, After, Wait) ->
    gen_server:call(Storage, {tail, Epoch, After, Wait}, ?TIMEOUT_MS).

%% @doc Whether the process does not run, and whether this is known. The
%% result is `true' if the node of the process answers that the process does
%% not run. The data of a StorageServer in memory is then lost. The result
%% is `false' if the process runs, or if its node does not answer within
%% `Timeout': the process can then run on a node that is cut off.
-spec lost(pid(), timeout()) -> boolean().
lost(Pid, Timeout) ->
    case node(Pid) =:= node() of
        true ->
            not alive(Pid);
        false ->
            try erpc:call(node(Pid), ?MODULE, alive, [Pid], Timeout) of
                Alive ->
                    Alive =:= false
            catch
                _:_ ->
                    false
            end
    end.

%% @private
%% A pid of an earlier start of this node is not a pid of this node, and
%% `is_process_alive/1' raises an error for it.
alive(Pid) ->
    try
        is_process_alive(Pid)
    catch
        error:badarg ->
            false
    end.

%% @private
%% An ETS table of the kind `ordered_set' with one row `{LSN, Prev, Body,
%% Size}' for each record. The records are not on the heap of the process,
%% so a garbage collection of the process does not copy them.
new() ->
    ets:new(redwall_storage_log, [ordered_set, protected]).

%% @private
%% Whether the StorageServer is a member of an epoch that is not locked.
is_member(#state{joined = Joined, promised = Promised, adding = Adding}) ->
    Joined =/= undefined andalso Joined =:= Promised andalso Joined =/= Adding.

%% @private
%% Handles a request for the log.
handle({push, Epoch, Prev, LSN, KCV, Body}, From, State) ->
    case is_live(Epoch, State) of
        ok -> handle_push(Prev, LSN, KCV, Body, From, State);
        Error -> {reply, Error, State}
    end;
handle({lock, Epoch}, _From, State) ->
    handle_lock(Epoch, State);
handle({join, Join}, _From, State) ->
    handle_join(Join, State);
handle({join_running, Epoch, First}, _From, State) ->
    handle_join_running(Epoch, First, State);
handle({confirm, Epoch}, _From, State) ->
    {reply, is_live(Epoch, State), State};
handle({peek, After, _UpTo}, _From, State = #state{floor = Floor}) when After < Floor ->
    {reply, {removed, Floor}, State};
handle({peek, After, UpTo}, _From, State = #state{log = Log}) ->
    {reply, {ok, records_between(Log, After, UpTo)}, State};
handle({tail, Epoch, After, Wait}, From, State) ->
    handle_tail(Epoch, After, Wait, From, State).

%% Whether the StorageServer is a member of the epoch, and no Sequencer of a
%% later epoch has locked it.
is_live(Epoch, #state{joined = Epoch, promised = Epoch}) ->
    ok;
is_live(Epoch, #state{promised = Promised}) when Epoch < Promised ->
    {error, stopped};
is_live(_Epoch, #state{joined = Joined}) ->
    {error, {epoch, Joined}}.

%% The first push of an epoch shows that the coordinated state has the epoch.
%% Its previous LSN is the Recovery Version, and no later recovery discards
%% a record at or below that version.
handle_push(Prev, LSN, KCV, Body, From, State = #state{version = Version}) when
    Prev =:= Version, LSN > Version
->
    case is_limited(State) of
        true ->
            wait_push(Prev, LSN, KCV, Body, From, State);
        false ->
            Accepted = accept(Prev, LSN, KCV, Body, [From], redwall_storage:enter_epoch(State)),
            {noreply, redwall_storage:applied(release(Accepted))}
    end;
handle_push(Prev, LSN, KCV, Body, From, State = #state{version = Version, order = false}) when
    Prev > Version, LSN > Prev
->
    Accepted = accept(Prev, LSN, KCV, Body, [From], redwall_storage:enter_epoch(State)),
    {noreply, redwall_storage:applied(Accepted)};
handle_push(Prev, LSN, KCV, Body, From, State = #state{version = Version}) when
    Prev > Version, LSN > Prev
->
    wait_push(Prev, LSN, KCV, Body, From, State);
%% The member has the record, or has removed it from the log.
handle_push(Prev, LSN, _KCV, Body, _From, State = #state{log = Log, floor = Floor}) ->
    case ets:lookup(Log, LSN) of
        [{LSN, Prev, Body, _Size}] ->
            {reply, {ok, LSN}, State};
        [] when LSN =< Floor ->
            {reply, {ok, LSN}, State};
        _NoRecordOrOtherRecord ->
            {reply, {error, {conflict, LSN}}, State}
    end.

%% Keeps the push until the member accepts the record. See `release/1'.
wait_push(Prev, LSN, KCV, Body, From, State = #state{pushes = Pushes}) ->
    case Pushes of
        #{Prev := {LSN, KCV, Body, Callers}} ->
            Waiting = Pushes#{Prev := {LSN, KCV, Body, [From | Callers]}},
            {noreply, State#state{pushes = Waiting}};
        #{Prev := _OtherRecord} ->
            {reply, {error, {conflict, LSN}}, State};
        _NoRecord ->
            {noreply, State#state{pushes = Pushes#{Prev => {LSN, KCV, Body, [From]}}}}
    end.

%% The member answers when the log has the record. The writes of the record
%% follow the answer, so the time of a commit does not include them.
accept(Prev, LSN, KCV, Body, Callers, State = #state{kcv = Known}) ->
    Added = add(LSN, Prev, Body, State),
    ok = reply_to_callers(Callers, {ok, LSN}),
    Size = Added#state.log_size - State#state.log_size,
    Behind = maps:map(
        fun(_Follower, {After, Left, Timer}) -> {After, Left - Size, Timer} end,
        State#state.behind
    ),
    redwall_storage:apply_record(LSN, Body, Added#state{kcv = max(Known, KCV), behind = Behind}).

%% @private
%% Answers the pushes of the records that the StorageServer has read from a member.
%% Then accepts the waiting records whose previous LSN is now the version, until
%% a follower that is behind limits the member.
release(State = #state{pushes = Pushes}) when map_size(Pushes) =:= 0 ->
    State;
release(State = #state{version = Version, pushes = Pushes, kcv = Known}) ->
    Read = maps:filter(fun(_Prev, {LSN, _KCV, _Body, _Callers}) -> LSN =< Version end, Pushes),
    maps:foreach(
        fun(_Prev, {LSN, _KCV, _Body, Callers}) -> reply_to_callers(Callers, {ok, LSN}) end, Read
    ),
    Highest = lists:max([Known | [KCV || {_LSN, KCV, _Body, _Callers} <- maps:values(Read)]]),
    release_next(State#state{pushes = maps:without(maps:keys(Read), Pushes), kcv = Highest}).

release_next(State = #state{version = Version, pushes = Pushes}) ->
    case is_limited(State) of
        false when is_map_key(Version, Pushes) ->
            {{LSN, KCV, Body, Callers}, Others} = maps:take(Version, Pushes),
            Entered = redwall_storage:enter_epoch(State#state{pushes = Others}),
            release_next(accept(Version, LSN, KCV, Body, Callers, Entered));
        _LimitedOrNoRecord ->
            State
    end.

%% Whether a follower that is behind must send a request before the member
%% accepts a record.
is_limited(#state{behind = Behind}) ->
    lists:any(fun({_After, Left, _Timer}) -> Left =< 0 end, maps:values(Behind)).

%% The member has sent `Size' bytes to the follower. `IsLast' is whether the
%% answer had the last record.
follower_answered(Follower, _After, _Size, true, State) ->
    forget_follower(Follower, State);
follower_answered(Follower, After, Size, false, State = #state{behind = Behind}) ->
    {_, Left, _} = maps:get(Follower, Behind, {After, 0, undefined}),
    Forgotten = forget_follower(Follower, State),
    Timer = erlang:start_timer(?BEHIND_MS, self(), {behind, Follower}),
    Entry = {After, min(0, Left) + Size div 2, Timer},
    Forgotten#state{behind = (Forgotten#state.behind)#{Follower => Entry}}.

forget_follower(Follower, State = #state{behind = Behind}) ->
    case maps:take(Follower, Behind) of
        {{_After, _Left, Timer}, Others} ->
            _ = erlang:cancel_timer(Timer),
            State#state{behind = Others};
        error ->
            State
    end.

%% @private
%% The follower has sent no request for 250 ms. A timer that ended before
%% its cancellation is not the timer of the entry.
follower_expired(Follower, Timer, State = #state{behind = Behind}) ->
    case Behind of
        #{Follower := {_After, _Left, Timer}} ->
            redwall_storage:applied(release(forget_follower(Follower, State)));
        _LaterRequest ->
            State
    end.

handle_lock(_Epoch, State = #state{copy = Copy}) when Copy =/= undefined ->
    {reply, {error, copying}, State};
handle_lock(Epoch, State = #state{promised = Promised, epoch = Known}) when
    Epoch =< Promised; is_integer(Known), Epoch =< Known
->
    {reply, {error, {locked, Promised}}, State};
handle_lock(Epoch, State) ->
    Locked = stop_callers(State#state{promised = Epoch, system = undefined, asked = undefined}),
    {reply, {ok, Locked#state.version}, redwall_storage:schedule_refresh(Locked)}.

%% @private
%% Answers the pushes and the requests for records that wait.
stop_callers(State) ->
    stop_callers({error, stopped}, State).

%% @private
%% The epoch runs without the StorageServer, so a follower that waits for a
%% record must use another member.
removed(State) ->
    (stop_callers({error, not_member}, State))#state{joined = undefined, caught_up = false}.

stop_callers(Reply, State = #state{pushes = Pushes, tails = Tails}) ->
    maps:foreach(
        fun(_Prev, {_LSN, _KCV, _Body, Callers}) -> reply_to_callers(Callers, Reply) end,
        Pushes
    ),
    maps:foreach(fun(_Caller, {From, _After}) -> gen_server:reply(From, Reply) end, Tails),
    State#state{pushes = #{}, tails = #{}}.

%% See "Join of a running epoch" in the module documentation.
%% A StorageServer that the epoch has removed can receive the request before it has
%% read the smaller set of members.
handle_join_running(Epoch, _First, State = #state{joined = Epoch, promised = Epoch, version = Version}) ->
    {reply, {ok, Version}, State#state{adding = Epoch}};
handle_join_running(_Epoch, _First, State = #state{copy = Copy}) when Copy =/= undefined ->
    {reply, {error, copying}, State};
handle_join_running(Epoch, First, State = #state{epoch = Epoch, promised = Epoch, version = Version}) when
    Version >= First
->
    {reply, {ok, Version}, State#state{joined = Epoch, adding = Epoch}};
handle_join_running(Epoch, _First, State = #state{promised = Promised}) when Epoch < Promised ->
    {reply, {error, stopped}, State};
handle_join_running(_Epoch, _First, State = #state{epoch = Known, version = Version}) ->
    {reply, {error, {behind, Known, Version}}, State}.

%% @private
%% A StorageServer that joins a running epoch is a follower again.
leave_running(State = #state{joined = Joined, adding = Joined}) when Joined =/= undefined ->
    (stop_callers(State))#state{joined = undefined, adding = undefined};
leave_running(State) ->
    State.

handle_join(#{epoch := Epoch}, State = #state{promised = Promised, epoch = Known}) when
    Epoch < Promised; is_integer(Known), Epoch =< Known
->
    {reply, {error, {locked, Promised}}, State};
handle_join(_Join, State = #state{copy = Copy}) when Copy =/= undefined ->
    {reply, {error, copying}, State};
handle_join(Join = #{previous := undefined, generation := Generation}, State) ->
    #state{version = Version, generation = Known} = State,
    case Version =:= 0 of
        true ->
            joined(Join, State#state{generation = Generation, epoch = undefined});
        false when is_integer(Known), Generation > Known ->
            joined(Join, redwall_storage:remove_data(Generation, State));
        false ->
            {reply, {error, not_empty}, State}
    end;
handle_join(#{previous := Previous}, State = #state{epoch = Known, joined = Joined}) when
    Previous =/= Known, Previous =/= Joined
->
    {reply, {error, {epoch, Known}}, State};
handle_join(#{version := RecoveryVersion}, State = #state{kcv = KCV}) when
    RecoveryVersion < KCV
->
    {reply, {error, {below_known_committed_version, KCV}}, State};
handle_join(Join = #{version := RecoveryVersion}, State = #state{version = Version}) when
    Version > RecoveryVersion
->
    joined(Join, redwall_storage:rollback(RecoveryVersion, State));
handle_join(Join = #{version := RecoveryVersion}, State = #state{version = Version}) when
    Version =:= RecoveryVersion
->
    joined(Join, State);
handle_join(#{records := []}, State = #state{version = Version}) ->
    {reply, {behind, Version}, State};
handle_join(Join = #{records := skip, version := RecoveryVersion}, State) ->
    joined(Join, redwall_storage:apply_record(RecoveryVersion, skipped, State));
handle_join(Join = #{records := All, version := RecoveryVersion}, State = #state{version = Version}) ->
    Records = lists:dropwhile(fun({LSN, _Prev, _Body}) -> LSN =< Version end, All),
    case is_chain(Records, Version, RecoveryVersion) of
        true ->
            Applied = lists:foldl(
                fun({LSN, Prev, Body}, S) ->
                    redwall_storage:apply_record(LSN, Body, add(LSN, Prev, Body, S))
                end,
                State,
                Records
            ),
            joined(Join, Applied);
        false ->
            {reply, {error, missing_record}, State}
    end.

%% Whether the records lead from the version `Version' to `Last'.
is_chain([{LSN, Version, _Body} | Rest], Version, Last) ->
    is_chain(Rest, LSN, Last);
is_chain([], Version, Last) ->
    Version =:= Last;
is_chain(_Records, _Version, _Last) ->
    false.

%% The data is now the data of the previous epoch up to the Recovery Version.
%% The StorageServer keeps the previous epoch, because the recovery can stop
%% before it writes the coordinated state. The next recovery then has the same
%% previous epoch.
joined(#{epoch := Epoch, previous := Previous}, State) ->
    Stopped = stop_callers(State),
    Joined = Stopped#state{
        epoch = Previous,
        joined = Epoch, promised = Epoch, adding = undefined, system = undefined, asked = undefined, caught_up = false
    },
    {reply, ok, redwall_storage:schedule_refresh(redwall_storage:applied(Joined))}.

handle_tail(Epoch, _After, _Wait, _From, State = #state{joined = Joined, promised = Epoch}) when
    Epoch =/= Joined
->
    {reply, {error, not_member}, State};
handle_tail(Epoch, _After, _Wait, _From, State = #state{joined = Joined, promised = Promised}) when
    Epoch =/= Joined; Epoch =/= Promised
->
    {reply, {error, stopped}, State};
handle_tail(_Epoch, After, _Wait, _From, State = #state{floor = Floor}) when After < Floor ->
    {reply, {removed, Floor}, State};
handle_tail(_Epoch, After, Wait, From, State = #state{version = Version}) when
    After < Version; not Wait
->
    {Follower, _Tag} = From,
    {Answer, IsLast, Size} = tail_answer(After, State),
    ok = gen_server:reply(From, Answer),
    Answered = follower_answered(Follower, After, Size, IsLast, State),
    {noreply, redwall_storage:applied(release(Answered))};
handle_tail(_Epoch, After, true, From = {Caller, _Tag}, State = #state{tails = Tails}) ->
    {noreply, State#state{tails = Tails#{Caller => {From, After}}}}.

%% @private
%% Answers the requests for records that wait for a version below the version
%% of the member.
answer_tails(State = #state{tails = Tails}) when map_size(Tails) =:= 0 ->
    State;
answer_tails(State = #state{version = Version, tails = Tails}) ->
    Waiting = maps:filter(
        fun
            (_Caller, {From, After}) when After < Version ->
                {Answer, _IsLast, _Size} = tail_answer(After, State),
                ok = gen_server:reply(From, Answer),
                false;
            (_Caller, _Tail) ->
                true
        end,
        Tails
    ),
    State#state{tails = Waiting}.

%% The answer, whether it has the last record, and the size of its bodies.
tail_answer(After, #state{log = Log, tail_bytes = Bytes, kcv = KCV}) ->
    {Records, IsLast, Left} = tail_records(Log, After, Bytes),
    {{ok, Records, IsLast, KCV}, IsLast, Bytes - Left}.

%% The records above `After' until the size of their bodies reaches `Bytes',
%% whether the last record of the log is among them, and the rest of
%% `Bytes'.
tail_records(Log, After, Bytes) ->
    case ets:next_lookup(Log, After) of
        '$end_of_table' ->
            {[], true, Bytes};
        {_LSN, _Row} when Bytes =< 0 ->
            {[], false, Bytes};
        {LSN, [{LSN, Prev, Body, Size}]} ->
            {Rest, IsLast, Left} = tail_records(Log, LSN, Bytes - Size),
            {[{LSN, Prev, Body} | Rest], IsLast, Left}
    end.

%% The records with `After < LSN =< UpTo', in the order of the LSNs.
records_between(Log, After, UpTo) ->
    case ets:next_lookup(Log, After) of
        {LSN, [{LSN, Prev, Body, _Size}]} when LSN =< UpTo ->
            [{LSN, Prev, Body} | records_between(Log, LSN, UpTo)];
        _EndOfTableOrAbove ->
            []
    end.

%% @private
%% Adds a record to the log.
add(LSN, Prev, Body, State = #state{log = Log, log_size = LogSize}) ->
    Size = erlang:external_size(Body),
    true = ets:insert(Log, {LSN, Prev, Body, Size}),
    State#state{log_size = LogSize + Size}.

%% @private
%% Removes the records above `End' from the log.
remove_above(End, State = #state{log = Log, log_size = LogSize}) ->
    case ets:last_lookup(Log) of
        {LSN, [{LSN, _Prev, _Body, Size}]} when LSN > End ->
            true = ets:delete(Log, LSN),
            remove_above(End, State#state{log_size = LogSize - Size});
        _EmptyOrAtOrBelow ->
            State
    end.

%% @private
%% Removes every record. `Floor' is the version of the data of the
%% StorageServer without the log.
remove_all(Floor, State = #state{log = Log}) ->
    true = ets:delete_all_objects(Log),
    State#state{log_size = 0, floor = Floor}.

%% @private
%% Removes the oldest records while the log is too large. See "Size of the
%% log".
trim(State = #state{log_size = LogSize, log_bytes = LogBytes}) when LogSize =< LogBytes ->
    State;
trim(State = #state{kcv = KCV, version = Version, pins = Pins, behind = Behind}) ->
    Requested = [After || {After, _Left, _Timer} <- maps:values(Behind)],
    Lowest = lists:min([KCV, Version | Requested]),
    trim_up_to(redwall_storage:lowest_with_pins(Lowest, Pins), State).

trim_up_to(Limit, State = #state{log = Log, log_size = LogSize, log_bytes = LogBytes}) when
    LogSize > LogBytes
->
    case ets:first_lookup(Log) of
        {LSN, [{LSN, _Prev, _Body, Size}]} when LSN =< Limit ->
            true = ets:delete(Log, LSN),
            trim_up_to(Limit, State#state{log_size = LogSize - Size, floor = LSN});
        _EmptyOrAboveLimit ->
            State
    end;
trim_up_to(_Limit, State) ->
    State.

reply_to_callers(Callers, Reply) ->
    lists:foreach(fun(Caller) -> gen_server:reply(Caller, Reply) end, Callers).
