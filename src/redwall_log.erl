%% @doc The LogServer.
%%
%% A LogServer stores the log records of one epoch. See sections 2.4.3 and
%% 2.4.4 of Zhou et al., "FoundationDB: A Distributed Unbundled
%% Transactional Key Value Store", SIGMOD 2021. `formal/Recovery.tla' models
%% the LogServer with the actions `Persist' and `LockLog'.
%%
%% == Records ==
%%
%% A Proxy sends every log record to every LogServer of the epoch. A record
%% has:
%%
%% <ul>
%% <li>the LSN of the record;</li>
%% <li>the previous LSN: the LSN that the Sequencer assigned before this
%%   LSN;</li>
%% <li>the Known Committed Version (KCV) of the Proxy;</li>
%% <li>a body, or the atom `empty'. The k LogServers that replicate the
%%   record receive the body. The other LogServers receive `empty'.</li>
%% </ul>
%%
%% A LogServer stores the records in the order of the LSNs. The LogServer
%% stores a record only when the previous LSN of the record is the Durable
%% Version (DV) of the LogServer. A record that arrives before the record
%% with the previous LSN waits. The LogServer answers a push after the
%% LogServer has stored the record.
%%
%% The LogServer keeps:
%%
%% <ul>
%% <li>the DV: the highest LSN that the LogServer has stored;</li>
%% <li>the KCV: the maximum of the KCVs of the stored records.</li>
%% </ul>
%%
%% == Lock ==
%%
%% The Sequencer of a later epoch locks the LogServer during a recovery.
%% A locked LogServer is stopped: it stores no more records, and it answers
%% `{error, stopped}' to every push, including the pushes that wait. The
%% answer to the lock contains the DV and the KCV. The Sequencer computes
%% the Recovery Version and the previous epoch's end version from these
%% answers.
%%
%% A LogServer that the Sequencer of epoch `N' has locked does not answer
%% the lock of an epoch below `N'. A stopped LogServer still answers
%% `peek/3', so that the Sequencer can copy records and StorageServers can
%% read records.
%%
%% == Tail ==
%%
%% A StorageServer reads the records with the request `{tail, After}'
%% (`tail/2'). The LogServer answers with the stored records above `After',
%% with a flag that tells whether the LogServer is stopped, and with the
%% Known Committed Version of the LogServer. No recovery discards a record
%% at or below that version, because the Recovery Version is at or above
%% the KCV of every LogServer of the epoch. If the
%% LogServer has no record above `After' and is not stopped, the answer
%% waits until the LogServer stores a record above `After' or is locked.
%% The LogServer keeps one waiting request for each calling process. A new
%% request of the same process replaces the waiting one, which gets no
%% answer.
%%
%% An answer has a limit in bytes, the option `tail_bytes'. The LogServer
%% adds records to the answer in the order of the LSNs until the size of
%% their bodies reaches the limit, so an answer has at least one record.
%% The size is that of the external term format. The StorageServer asks for
%% the next records after each answer. The flag of a stopped LogServer is
%% `true' only in an answer with the last record.
%%
%% Without the limit, the answer to a StorageServer that is behind has
%% every record that it has not received. The LogServer stores no record
%% while it builds and sends the answer. In a benchmark on 2026-12-22,
%% one answer took up to 303 ms, and the commits waited for that time.
%%
%% The peek of FoundationDB waits for new records in the same way, and
%% also has a limit in bytes. This part is not in the paper.
%%
%% == Pop ==
%%
%% A LogServer discards the records that every StorageServer of the
%% cluster has stored. The pop of FoundationDB has the same purpose
%% (`tLogPop' of `fdbserver/TLogServer.actor.cpp'). This part is not in
%% the paper.
%%
%% <ol>
%% <li>The ClusterController sends the request `{pop, Version, kcv}'
%%   (`pop/2'): every StorageServer of the cluster has stored the records
%%   at or below `Version' (see "Pop" in
%%   {@link redwall_cluster_controller}).</li>
%% <li>The LogServer keeps the highest `Version' of the requests. It
%%   discards the records at or below the lower one of that version and
%%   of its Known Committed Version. The highest LSN that the LogServer
%%   has discarded in this way is its popped version.</li>
%% <li>A push can raise the Known Committed Version. The LogServer then
%%   discards the records up to the new limit.</li>
%% </ol>
%%
%% The limit of the Known Committed Version keeps the records that a
%% recovery copies. A recovery copies the records above the previous
%% epoch's end version, which is the maximum of the Known Committed
%% Versions of the LogServers that answer the lock. The popped version of
%% each of these LogServers is at or below that maximum.
%%
%% A LogServer has no record at or below its popped version:
%%
%% <ul>
%% <li>The answer to `tail/2' with `After' below the popped version is
%%   `{popped, Popped}'. The StorageServer that sent the request cannot
%%   read the records between `After' and `Popped' from this LogServer.
%%   It copies the data from another StorageServer.</li>
%% <li>The answer to a push of a record at or below the popped version is
%%   `{ok, DV}'. Every LogServer of the epoch has stored such a
%%   record.</li>
%% </ul>
%%
%% A LogServer that a Sequencer has locked discards records in the same
%% way. Its Known Committed Version does not change, so it keeps the
%% records above that version until its process stops.
%%
%% == Confirmation of the epoch ==
%%
%% A Proxy asks the LogServers of its epoch whether the epoch is live
%% before the Proxy gives a read version (`confirm/2'). A LogServer answers
%% `ok' until a Sequencer locks the LogServer, and `{error, stopped}'
%% after that. FoundationDB has the same request (`confirmRunning' in
%% `fdbserver/TLogServer.actor.cpp'). The paper does not describe it.
%%
%% == Departures from the paper ==
%%
%% The records are in an ETS table of the kind `ordered_set', with the LSN
%% as the key. The heap of the LogServer process then does not grow with
%% the records. With the records on the heap, a benchmark on 2026-11-23
%% had garbage collections of the LogServer of up to 90 ms.
%%
%% A LogServer of redwall keeps the records in memory. A LogServer that
%% stops loses the records. FoundationDB writes the records to disk. This
%% part is not in the paper.
%%
%% A LogServer that has stopped must not start again with the same
%% identifier. The new LogServer would answer a lock with a Durable Version
%% below the Durable Version of the stopped LogServer, and a recovery could
%% then discard an acknowledged record.
-module(redwall_log).

-behaviour(gen_server).

-include("redwall_eta.hrl").
-eta_observe({state, [epoch, dv, kcv, records, stopped_by, popped]}).

-export([start/1, start_link/1, stop/1, ref/1]).
-export([lost/2, alive/1, durability/0]).
-export([replicas/3]).
-export([push/6, push/7, send_push/6, lock/2, lock/3, confirm/2]).
-export([peek/3, peek/4, tail/2, tail/3, info/1]).
-export([pop/2, pop/3]).
-export([init/1, handle_call/3, handle_cast/2]).

-export_type([id/0, body/0, record/0, options/0, info/0]).

%% The identifier of a LogServer: the epoch, and the index of the LogServer
%% in the log system of the epoch, from 1. The coordinated state stores
%% these identifiers.
-type id() :: {redwall_cstate:epoch(), pos_integer()}.

-type epoch() :: redwall_cstate:epoch().
-type version() :: redwall_cstate:version().

%% The body of a log record, or `empty' on a LogServer that does not
%% replicate the record.
-type body() :: {body, term()} | empty.

%% `{LSN, PreviousLSN, Body}'.
-type record() :: {version(), version(), body()}.

%% `start' is the DV of a new LogServer: 0 in the first epoch, and the
%% Recovery Version in a later epoch. `kcv' is the previous epoch's end
%% version. `records' are the records that the recovery copied from the
%% previous epoch.
%%
%% `id' is the identifier of the LogServer in its log system. The
%% LogServer does not use it.
-type options() :: #{
    epoch := epoch(),
    id => id(),
    start => version(),
    kcv => version(),
    records => [{version(), body()}],
    %% Whether a push waits for the record with its previous LSN. The
    %% default is `true'. `false' is a planted defect for the simulation:
    %% the LogServer stores a record whose previous record it does not
    %% have.
    order => boolean(),
    %% The size in bytes at which the LogServer ends an answer to a tail
    %% request. The default is 500,000. See "Tail".
    tail_bytes => pos_integer()
}.

-type info() :: #{
    epoch := epoch(),
    dv := version(),
    kcv := version(),
    stopped_by := epoch() | undefined,
    waiting := non_neg_integer(),
    %% The popped version, and the number of records that the LogServer
    %% has.
    popped := version(),
    records := non_neg_integer()
}.

%% `{push, Epoch, PreviousLSN, LSN, KCV, Body}'.
-type push() :: {push, epoch(), version(), version(), version(), body()}.

%% `{LSN, KCV, Body, Callers}': a record that waits for the record with
%% its previous LSN, and the callers that pushed the record.
-type waiting_push() :: {version(), version(), body(), [gen_server:from()]}.

-type tail_answer() :: {ok, [record()], boolean(), version()} | {popped, version()}.

%% The default of the option `tail_bytes'. The value is below the default
%% size of the buffer of a connection between two nodes (1 MB). The VM
%% suspends a process that sends to a connection with a full buffer.
-define(TAIL_BYTES, 500000).

-record(state, {
    epoch :: epoch(),
    dv :: version(),
    kcv :: version(),
    %% LSN -> {PreviousLSN, Body}
    %% An ETS table of the kind `ordered_set' with one row
    %% `{LSN, Prev, Body}' for each record. The records are not on the
    %% heap of the process, so a garbage collection of the process does
    %% not copy them.
    records :: ets:table(),
    %% PreviousLSN -> {LSN, KCV, Body, Callers}: the pushes that wait for
    %% the record with the previous LSN.
    waiting = #{} :: #{version() => waiting_push()},
    %% The option `order'.
    order = true :: boolean(),
    tail_bytes = ?TAIL_BYTES :: pos_integer(),
    %% Caller -> {From, After}: the tail requests that wait for a record.
    tails = #{} :: #{pid() => {gen_server:from(), version()}},
    stopped_by :: epoch() | undefined,
    %% The highest LSN that the LogServer has discarded after a pop
    %% request, the highest version of the pop requests, and the limit of
    %% the last pop request. See "Pop" in the module documentation.
    popped = 0 :: version(),
    pop_request = 0 :: version(),
    pop_limit = kcv :: kcv | none
}).

-define(TIMEOUT_MS, 5000).

%% @doc Starts a LogServer without a link to the caller. A recovery uses
%% this function: the LogServers of an epoch outlive the process that
%% recruits them.
-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options) ->
    gen_server:start(?MODULE, Options, []).

-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    gen_server:start_link(?MODULE, Options, []).

%% A call, and not `gen_server:stop/1'. `gen_server:stop/1' starts a
%% process inside OTP, which the scheduler of eta does not own.
-spec stop(gen_server:server_ref()) -> ok.
stop(Log) ->
    gen_server:call(Log, stop).

%% @doc The process of a LogServer of a log system, for the functions of
%% this module. The entry of a LogServer in a log system is
%% `{Id, Pid}': the identifier, and the process that the recovery
%% started. The coordinated state has the log systems, so a process that
%% reads the coordinated state has the process of each LogServer.
%%
%% The result is the atom `undefined' if the process is on this node and
%% has stopped. A `gen_server' call to `undefined' fails in the same way
%% as a call to a process that has stopped. For a process on another
%% node the result is the process, and a call to a process that has
%% stopped fails.
%%
%% `is_process_alive/1' raises an error for a process of another node.
-spec ref({id(), pid()}) -> pid() | undefined.
ref({_Id, Pid}) when is_pid(Pid) ->
    try is_process_alive(Pid) of
        true ->
            Pid;
        false ->
            undefined
    catch
        error:badarg ->
            Pid
    end;
ref(_NoProcess) ->
    undefined.

%% @doc Returns where a LogServer of this module keeps its records:
%% `memory'. The records of a LogServer are lost when its process stops.
%% The recovery records the value in the log system of the coordinated
%% state, and resets the database after the loss of such LogServers (see
%% "Reset" in {@link redwall_recovery}). A LogServer that keeps its
%% records on a disk would have the value `disk': its records are not lost
%% when its process stops, and the recovery waits for it.
-spec durability() -> memory | disk.
durability() ->
    memory.

%% @doc Whether the LogServer does not run, and whether this is known.
%% The result is `true' if the node of the LogServer answers that the
%% process does not run. A LogServer keeps its records in memory, so its
%% records are then lost. The result is `false' if the process runs, or
%% if its node does not answer within `Timeout': the LogServer can then
%% run on a node that is cut off.
-spec lost({id(), pid()}, timeout()) -> boolean().
lost({_Id, Pid}, Timeout) when is_pid(Pid) ->
    lost_on(node(Pid), Pid, Timeout);
lost(_NoProcess, _Timeout) ->
    false.

lost_on(Node, Pid, _Timeout) when Node =:= node() ->
    not alive(Pid);
lost_on(Node, Pid, Timeout) ->
    try erpc:call(Node, ?MODULE, alive, [Pid], Timeout) of
        Alive ->
            Alive =:= false
    catch
        _:_ ->
            false
    end.

%% @private
%% The process runs on this node. A pid of an earlier start of this node
%% is not a pid of this node, and `is_process_alive/1' raises an error for
%% it.
alive(Pid) ->
    try
        is_process_alive(Pid)
    catch
        error:badarg ->
            false
    end.

%% @doc The LogServers that receive the body of the record `LSN', out of
%% the LogServers `Logs', with the replication degree `Replication'. The
%% choice rotates with the LSN.
%%
%% FoundationDB chooses the LogServers from the tags of the record.
%% redwall has no tags yet. This part is not in the paper.
-spec replicas([Log], pos_integer(), version()) -> [Log].
replicas(Logs, Replication, LSN) ->
    Count = length(Logs),
    [
        lists:nth((LSN + Offset) rem Count + 1, Logs)
     || Offset <- lists:seq(0, Replication - 1)
    ].

%% @equiv push(Log, Epoch, Prev, LSN, KCV, Body, 5000)
-spec push(gen_server:server_ref(), epoch(), version(), version(), version(), body()) ->
    {ok, version()} | {error, term()}.
push(Log, Epoch, Prev, LSN, KCV, Body) ->
    push(Log, Epoch, Prev, LSN, KCV, Body, ?TIMEOUT_MS).

%% @doc Sends the record `LSN' to the LogServer. `Prev' is the previous LSN
%% and `KCV' is the KCV of the Proxy.
%%
%% The result `{ok, DV}' means that the LogServer has stored the record.
%% The other results are:
%%
%% <ul>
%% <li>`{error, stopped}': a Sequencer has locked the LogServer.</li>
%% <li>`{error, {epoch, Epoch}}': the LogServer belongs to another
%%   epoch.</li>
%% <li>`{error, {conflict, LSN}}': the LogServer has a different record
%%   with the same LSN or with the same previous LSN.</li>
%% </ul>
-spec push(
    gen_server:server_ref(), epoch(), version(), version(), version(), body(), timeout()
) ->
    {ok, version()} | {error, term()}.
push(Log, Epoch, Prev, LSN, KCV, Body, Timeout) ->
    gen_server:call(Log, {push, Epoch, Prev, LSN, KCV, Body}, Timeout).

%% @doc Sends the record and returns at once. The caller reads the answer
%% with `gen_server:receive_response/2' or `gen_server:check_response/2'.
%% A Proxy uses this function to send one record to every LogServer.
-spec send_push(gen_server:server_ref(), epoch(), version(), version(), version(), body()) ->
    gen_server:request_id().
send_push(Log, Epoch, Prev, LSN, KCV, Body) ->
    gen_server:send_request(Log, {push, Epoch, Prev, LSN, KCV, Body}).

%% @equiv lock(Log, Epoch, 5000)
-spec lock(gen_server:server_ref(), epoch()) ->
    {ok, #{dv := version(), kcv := version()}} | {error, term()}.
lock(Log, Epoch) ->
    lock(Log, Epoch, ?TIMEOUT_MS).

%% @doc Stops the LogServer for the Sequencer of `Epoch'. `Epoch' must be
%% above the epoch of the LogServer. The result contains the DV and the KCV
%% of the LogServer. The result is `{error, {locked, Higher}}' if the
%% Sequencer of a higher epoch has locked the LogServer.
-spec lock(gen_server:server_ref(), epoch(), timeout()) ->
    {ok, #{dv := version(), kcv := version()}} | {error, term()}.
lock(Log, Epoch, Timeout) ->
    gen_server:call(Log, {lock, Epoch}, Timeout).

%% @doc Asks whether the epoch of the LogServer is live. The result is `ok'
%% if no Sequencer has locked the LogServer.
-spec confirm(gen_server:server_ref(), epoch()) -> ok | {error, term()}.
confirm(Log, Epoch) ->
    gen_server:call(Log, {confirm, Epoch}, ?TIMEOUT_MS).

%% @equiv peek(Log, After, UpTo, 5000)
-spec peek(gen_server:server_ref(), version(), version() | infinity) -> {ok, [record()]}.
peek(Log, After, UpTo) ->
    peek(Log, After, UpTo, ?TIMEOUT_MS).

%% @doc Returns the stored records with `After < LSN =< UpTo', in the order
%% of the LSNs. The result includes the records with an `empty' body.
-spec peek(gen_server:server_ref(), version(), version() | infinity, timeout()) ->
    {ok, [record()]}.
peek(Log, After, UpTo, Timeout) ->
    gen_server:call(Log, {peek, After, UpTo}, Timeout).

%% @equiv tail(Log, After, 5000)
-spec tail(gen_server:server_ref(), version()) -> tail_answer().
tail(Log, After) ->
    tail(Log, After, ?TIMEOUT_MS).

%% @doc Returns stored records above `After', whether the LogServer is
%% stopped, and the Known Committed Version of the LogServer. The call
%% waits while the LogServer has no record above `After' and is not
%% stopped. The result is `{popped, Popped}' if `After' is below the
%% popped version `Popped' of the LogServer: the LogServer has discarded
%% records above `After'. The result has a limit in bytes. If the result
%% does not have the last record, its flag is `false'.
-spec tail(gen_server:server_ref(), version(), timeout()) -> tail_answer().
tail(Log, After, Timeout) ->
    gen_server:call(Log, {tail, After}, Timeout).

%% @equiv pop(Log, Version, kcv)
-spec pop(gen_server:server_ref(), version()) -> ok.
pop(Log, Version) ->
    pop(Log, Version, kcv).

%% @doc Tells the LogServer that every StorageServer of the cluster has
%% stored the records at or below `Version'. The LogServer discards these
%% records up to its Known Committed Version. See "Pop" in the module
%% documentation. The function does not wait for the LogServer.
%%
%% The limit `none' plants a defect for the simulation: the LogServer
%% discards the records at or below `Version' without the limit of its
%% Known Committed Version.
-spec pop(gen_server:server_ref(), version(), kcv | none) -> ok.
pop(Log, Version, Limit) when is_integer(Version), Limit =:= kcv orelse Limit =:= none ->
    gen_server:cast(Log, {pop, Version, Limit}).

-spec info(gen_server:server_ref()) -> info().
info(Log) ->
    gen_server:call(Log, info).

%% @private
init(Options = #{epoch := Epoch}) ->
    Start = maps:get(start, Options, 0),
    Copied = sort_by_lsn(maps:get(records, Options, [])),
    case [LSN || {LSN, _Body} <- Copied, LSN > Start] of
        [] ->
            {ok, #state{
                epoch = Epoch,
                dv = Start,
                kcv = maps:get(kcv, Options, 0),
                order = maps:get(order, Options, true),
                tail_bytes = maps:get(tail_bytes, Options, ?TAIL_BYTES),
                records = table_of_copied_records(Copied, maps:get(kcv, Options, 0))
            }};
        Above ->
            {stop, {records_above_start, Above}}
    end.

sort_by_lsn(Copied) ->
    lists:keysort(1, Copied).

table_of_copied_records(Copied, KCV) ->
    Table = ets:new(redwall_log_records, [ordered_set, protected]),
    ok = insert_copied_records(Copied, KCV, Table),
    Table.

%% Each copied record has the LSN of the copied record before it as the
%% previous LSN.
insert_copied_records([], _Prev, _Table) ->
    ok;
insert_copied_records([{LSN, Body} | Rest], Prev, Table) ->
    true = ets:insert(Table, {LSN, Prev, Body}),
    insert_copied_records(Rest, LSN, Table).

%% @private
handle_call(Push = {push, _Epoch, _Prev, _LSN, _KCV, _Body}, From, State) ->
    handle_push(Push, From, State);
handle_call({lock, Epoch}, _From, State) ->
    handle_lock(Epoch, State);
handle_call({confirm, Epoch}, _From, State) ->
    handle_confirm(Epoch, State);
handle_call({tail, After}, From, State) ->
    handle_tail(After, From, State);
handle_call({peek, After, UpTo}, _From, State = #state{records = Records}) ->
    {reply, {ok, records_between(Records, After, UpTo)}, State};
handle_call(stop, _From, State) ->
    {stop, normal, ok, State};
handle_call(info, _From, State) ->
    {reply, info_of_state(State), State}.

%% A push can raise the Known Committed Version, which is the limit of a
%% pop. The LogServer therefore discards records after a push.
%%
%% A push with an LSN at or below the popped version is a push of a record
%% that the LogServer has stored and has discarded after a pop.
-spec handle_push(push(), gen_server:from(), #state{}) ->
    {reply, {ok, version()} | {error, term()}, #state{}} | {noreply, #state{}}.
handle_push({push, Epoch, _Prev, _LSN, _KCV, _Body}, _From, State = #state{epoch = Mine}) when
    Epoch =/= Mine
->
    {reply, {error, {epoch, Mine}}, State};
handle_push(_Push, _From, State = #state{stopped_by = StoppedBy}) when StoppedBy =/= undefined ->
    {reply, {error, stopped}, State};
handle_push({push, _Epoch, Prev, LSN, KCV, Body}, From, State = #state{dv = DurableVersion}) when
    Prev =:= DurableVersion, LSN > DurableVersion
->
    Stored = store(Prev, LSN, KCV, Body, State),
    gen_server:reply(From, {ok, Stored#state.dv}),
    {noreply, discard_popped(answer_tails_after_push(release(Stored)))};
handle_push(Push = {push, _Epoch, Prev, LSN, _KCV, _Body}, From, State) when
    Prev > State#state.dv, LSN > Prev
->
    handle_push_before_previous(Push, From, State);
handle_push({push, _Epoch, _Prev, LSN, _KCV, _Body}, _From, State) when
    LSN =< State#state.popped
->
    {reply, {ok, State#state.dv}, State};
handle_push(Push, _From, State) ->
    handle_push_at_or_below_dv(Push, State).

%% Stores the waiting records whose previous LSN is now the DV.
release(State = #state{dv = DurableVersion, waiting = Waiting}) ->
    case maps:take(DurableVersion, Waiting) of
        {{LSN, KCV, Body, Callers}, Others} ->
            Stored = store(DurableVersion, LSN, KCV, Body, State#state{waiting = Others}),
            ok = reply_to_callers(Callers, {ok, LSN}),
            release(Stored);
        error ->
            State
    end.

%% Answers the tail requests that wait with `After' below the DV.
answer_tails_after_push(State = #state{dv = DurableVersion, tails = Tails}) ->
    Unanswered = maps:filter(
        fun(_Caller, Tail) -> not answered_tail_below(DurableVersion, Tail, State) end,
        Tails
    ),
    State#state{tails = Unanswered}.

answered_tail_below(DurableVersion, {From, After}, State) when After < DurableVersion ->
    gen_server:reply(From, tail_answer(After, State)),
    true;
answered_tail_below(_DurableVersion, _Tail, _State) ->
    false.

%% The record with the previous LSN has not arrived. The push waits for
%% that record.
%%
%% With the planted defect `order => false', the LogServer stores the
%% record without the record with the previous LSN.
handle_push_before_previous({push, _Epoch, Prev, LSN, KCV, Body}, _From, State) when
    State#state.order =:= false
->
    Stored = store(Prev, LSN, KCV, Body, State),
    {reply, {ok, Stored#state.dv}, Stored};
handle_push_before_previous({push, _Epoch, Prev, LSN, KCV, Body}, From, State) ->
    Waiting = State#state.waiting,
    case Waiting of
        #{Prev := {LSN, KCV, Body, Callers}} ->
            Pushes = Waiting#{Prev := {LSN, KCV, Body, [From | Callers]}},
            {noreply, State#state{waiting = Pushes}};
        #{Prev := _OtherRecord} ->
            {reply, {error, {conflict, LSN}}, State};
        _NoRecord ->
            {noreply, State#state{waiting = Waiting#{Prev => {LSN, KCV, Body, [From]}}}}
    end.

%% The LSN is at or below the DV, or the previous LSN is below the DV. The
%% push is not a conflict if the LogServer has the same record.
handle_push_at_or_below_dv({push, _Epoch, Prev, LSN, _KCV, Body}, State) ->
    case ets:lookup(State#state.records, LSN) of
        [{LSN, Prev, Body}] ->
            {reply, {ok, State#state.dv}, State};
        _NoRecordOrOtherRecord ->
            {reply, {error, {conflict, LSN}}, State}
    end.

store(Prev, LSN, KCV, Body, State = #state{kcv = Mine, records = Records}) ->
    true = ets:insert(Records, {LSN, Prev, Body}),
    State#state{dv = LSN, kcv = max(Mine, KCV)}.

handle_lock(Epoch, State = #state{epoch = Mine}) when Epoch =< Mine ->
    {reply, {error, {epoch, Mine}}, State};
handle_lock(Epoch, State = #state{stopped_by = StoppedBy}) when
    StoppedBy =/= undefined, StoppedBy > Epoch
->
    {reply, {error, {locked, StoppedBy}}, State};
handle_lock(Epoch, State = #state{dv = DurableVersion, kcv = KCV, waiting = Waiting}) ->
    maps:foreach(
        fun(_Prev, {_LSN, _KCV, _Body, Callers}) ->
            reply_to_callers(Callers, {error, stopped})
        end,
        Waiting
    ),
    Stopped = answer_tails_after_lock(State#state{stopped_by = Epoch, waiting = #{}}),
    {reply, {ok, #{dv => DurableVersion, kcv => KCV}}, Stopped}.

%% Answers every tail request that waits.
answer_tails_after_lock(State = #state{tails = Tails}) ->
    maps:foreach(
        fun(_Caller, {From, After}) -> gen_server:reply(From, tail_answer(After, State)) end,
        Tails
    ),
    State#state{tails = #{}}.

handle_confirm(Epoch, State = #state{epoch = Mine}) when Epoch =/= Mine ->
    {reply, {error, {epoch, Mine}}, State};
handle_confirm(_Epoch, State = #state{stopped_by = undefined}) ->
    {reply, ok, State};
handle_confirm(_Epoch, State) ->
    {reply, {error, stopped}, State}.

handle_tail(After, {Caller, _Tag}, State = #state{popped = Popped, tails = Tails}) when
    After < Popped
->
    {reply, {popped, Popped}, State#state{tails = maps:remove(Caller, Tails)}};
handle_tail(After, From = {Caller, _Tag}, State = #state{tails = Tails}) ->
    case After < State#state.dv orelse State#state.stopped_by =/= undefined of
        true ->
            Answered = State#state{tails = maps:remove(Caller, Tails)},
            {reply, tail_answer(After, State), Answered};
        false ->
            {noreply, State#state{tails = Tails#{Caller => {From, After}}}}
    end.

-spec tail_answer(version(), #state{}) -> tail_answer().
tail_answer(After, State = #state{kcv = KCV, stopped_by = StoppedBy, records = Records}) ->
    {Answered, IsLast} = tail_records(Records, After, State#state.tail_bytes),
    {ok, Answered, IsLast andalso StoppedBy =/= undefined, KCV}.

%% The records above `After' until the size of their bodies reaches
%% `Bytes', and whether the last record of the LogServer is among them.
-spec tail_records(ets:table(), version(), integer()) -> {[record()], boolean()}.
tail_records(Records, After, Bytes) ->
    case ets:next(Records, After) of
        '$end_of_table' ->
            {[], true};
        _LSN when Bytes =< 0 ->
            {[], false};
        LSN ->
            [Record = {LSN, _Prev, Body}] = ets:lookup(Records, LSN),
            {Rest, IsLast} = tail_records(Records, LSN, Bytes - erlang:external_size(Body)),
            {[Record | Rest], IsLast}
    end.

-spec info_of_state(#state{}) -> info().
info_of_state(State) ->
    #{
        epoch => State#state.epoch,
        dv => State#state.dv,
        kcv => State#state.kcv,
        stopped_by => State#state.stopped_by,
        waiting => map_size(State#state.waiting),
        popped => State#state.popped,
        records => ets:info(State#state.records, size)
    }.

%% @private
handle_cast({pop, Version, Limit}, State = #state{pop_request = Request}) ->
    Requested = State#state{pop_request = max(Request, Version), pop_limit = Limit},
    {noreply, discard_popped(Requested)};
handle_cast(_Message, State) ->
    {noreply, State}.

%% Discards the records at or below the lower one of the highest version
%% of the pop requests and of the Known Committed Version. See "Pop" in
%% the module documentation.
discard_popped(State = #state{popped = Popped, records = Records}) ->
    Target = pop_target(State),
    case Target > Popped of
        true ->
            ok = delete_up_to(Target, ets:first(Records), Records),
            State#state{popped = Target};
        false ->
            State
    end.

%% With the planted defect of the limit `none', the Known Committed Version
%% is no limit.
pop_target(#state{pop_limit = kcv, pop_request = Request, kcv = KCV}) ->
    min(Request, KCV);
pop_target(#state{pop_limit = none, pop_request = Request}) ->
    Request.

%% Deletes the rows with an LSN at or below `Target', from the lowest LSN
%% up. The function reads only these rows and the row after them.
delete_up_to(Target, LSN, Records) when is_integer(LSN), LSN =< Target ->
    Next = ets:next(Records, LSN),
    true = ets:delete(Records, LSN),
    delete_up_to(Target, Next, Records);
delete_up_to(_Target, _LSNAboveTargetOrEndOfTable, _Records) ->
    ok.

%% The records with `After < LSN =< UpTo', in the order of the LSNs. The
%% function reads only these rows of the table.
records_between(Records, After, UpTo) ->
    case ets:next(Records, After) of
        LSN when is_integer(LSN), UpTo =:= infinity orelse LSN =< UpTo ->
            [Record] = ets:lookup(Records, LSN),
            [Record | records_between(Records, LSN, UpTo)];
        _EndOfTableOrAbove ->
            []
    end.

reply_to_callers(Callers, Reply) ->
    lists:foreach(fun(Caller) -> gen_server:reply(Caller, Reply) end, Callers).
