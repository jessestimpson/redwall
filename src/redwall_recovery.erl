%% @doc The recovery of the transaction system.
%%
%% A new Sequencer performs the recovery before it assigns a version. See
%% section 2.4.4 of Zhou et al., "FoundationDB: A Distributed Unbundled
%% Transactional Key Value Store", SIGMOD 2021, and
%% `design/recovery-internals.md' in the FoundationDB repository.
%% `formal/Recovery.tla' models the recovery with the actions `LockCState',
%% `LockLog', `Recruit' and `WriteCState'.
%%
%% == Steps ==
%%
%% <ol>
%% <li>Read the coordinated state and lock it. The lock raises the recovery
%%   count by 1. The new count is the epoch of the Sequencer.</li>
%% <li>Lock every LogServer of the previous epoch. A locked LogServer stores
%%   no more records, and answers with its Durable Version (DV) and its
%%   Known Committed Version (KCV). Every LogServer has every record, so
%%   the recovery needs one answer. The paper requires more than `m - k'
%%   answers for `m' LogServers and a replication degree of `k', which is
%%   one answer for `k = m'.</li>
%% <li>Compute the previous epoch's end version (PEV) as the maximum of the
%%   KCVs, and the Recovery Version (RV) as the minimum of the DVs.</li>
%% <li>Read the records with `PEV &lt; LSN =&lt; RV' from one of the
%%   LogServers that answered.</li>
%% <li>Recruit the LogServers of the new epoch. Each new LogServer starts
%%   with the DV `RV', the KCV `PEV' and the records of step 4.</li>
%% <li>Write the new log system to the coordinated state, with the PEV. The
%%   write succeeds only if the recovery count is still the epoch of the
%%   Sequencer. A StorageServer with a version at or above the PEV reads the
%%   records of step 4 from the new LogServers. See "Epochs" in {@link
%%   redwall_storage}.</li>
%% </ol>
%%
%% The first recovery finds no log system in the coordinated state. It skips
%% steps 2 to 4, and uses 0 for the PEV and for the RV.
%%
%% == Failure ==
%%
%% A recovery that fails after step 1 has raised the recovery count. The
%% next recovery uses a higher epoch. A recovery that fails after step 2 has
%% stopped LogServers of the previous epoch. The previous epoch then
%% acknowledges no more commits. Both effects are safe: the model allows a
%% Sequencer to stop at any step.
%%
%% A recovery that fails after step 5 stops the LogServers that it
%% recruited.
%%
%% == Reset ==
%%
%% A LogServer of redwall keeps its records in memory. When no LogServer of
%% the previous epoch runs, the records of that epoch are lost, and a
%% recovery cannot end the epoch: no LogServer answers the lock. This is
%% the state after the stop of every node of a cluster.
%%
%% The recovery then resets the database, if the LogServers of the
%% previous epoch keep their records in memory. The log system of the
%% coordinated state has this in the key `durability', from
%% `redwall_log:durability/0'. redwall has LogServers in memory only, so a
%% reset is the default. A LogServer with a disk would have its records
%% when it starts again, and the recovery would wait for it. The option
%% `reset_after_log_loss' replaces the default: with `false' the recovery
%% does not reset.
%%
%% <ol>
%% <li>The recovery asks the node of each LogServer of the previous epoch
%%   whether the process runs (`redwall_log:lost/2'). A LogServer counts
%%   only if its node answers that it does not run. A node that does not
%%   answer can be cut off, and its LogServer can run.</li>
%% <li>If every LogServer is lost in this way, the
%%   recovery writes a reset to the coordinated state
%%   (`redwall_cstate:reset/4'): the coordinated state then has no log
%%   system, and a generation that is 1 higher.</li>
%% <li>The recovery continues as the first recovery of a database. The
%%   versions start again.</li>
%% <li>A StorageServer that reads the higher generation removes its data
%%   and reads the log of the new epoch.</li>
%% </ol>
%%
%% The data of the database is lost by a reset, also the data of a
%% StorageServer that runs. A reset is reported in three places: the recovery writes a
%% warning to the log, the ClusterController sends the event `{reset,
%% Epoch}' to its `notify' function, and `redwall_status:status/1' has the
%% number of resets in the key `generation'. Without a reset, the recovery
%% fails with `no_replies', and the cluster has no epoch.
%% FoundationDB has no reset. Its LogServers write to disk, and a cluster
%% that has lost them needs an operator. This part is not in the paper.
%%
%% The Resolver rejects a transaction with a read version at or above its
%% commit version, so a transaction of the time before a reset does not
%% commit after it.
%%
%% == Epochs of an earlier version ==
%%
%% An earlier version of redwall had the option `replication', and sent the
%% body of a record to that number of LogServers. The log system of such an
%% epoch has the key `replication'. One LogServer of the epoch does not
%% have every record, so the recovery fails with `partial_replication' if
%% a LogServer of the epoch answers. After the stop of every node, no
%% LogServer answers, and the recovery resets the database.
%%
%% == Departures from the paper ==
%%
%% <ul>
%% <li>The recovery copies each record of step 4 to every new LogServer.
%%   FoundationDB copies a record to the new LogServers that replicate the
%%   tags of the record, and collects the records from several old
%%   LogServers.</li>
%% <li>The recovery waits for the answer of every old LogServer until
%%   `lock_timeout_ms' has passed. This part is not in the paper.</li>
%% <li>The recovery has no recovery transaction and no transaction state
%%   store.</li>
%% </ul>
-module(redwall_recovery).

-include("redwall_eta.hrl").

-export([recover/1]).

-export_type([options/0, result/0]).

-type version() :: redwall_cstate:version().

%% `logs' is the number of LogServers of the new epoch. `recruit' starts
%% one LogServer. The default is `redwall_log:start/1'.
%%
%% `recruit' receives the options of the LogServer, with the identifier of
%% the LogServer in `id'. The LogServer must register with that
%% identifier.
-type options() :: #{
    coordinators := redwall_cstate:servers(),
    logs := pos_integer(),
    recruit => fun((redwall_log:options()) -> {ok, term()} | {error, term()}),
    lock_timeout_ms => non_neg_integer(),
    %% The options of the Sequencer. See `redwall_sequencer'.
    versions_per_second => non_neg_integer(),
    max_versions_in_flight => pos_integer(),
    epoch_gap => pos_integer(),
    max_read_life => pos_integer(),
    mvcc_window => pos_integer() | infinity,
    cstate_timeout_ms => timeout()
}.

-type result() :: #{
    epoch := redwall_cstate:epoch(),
    log_system := redwall_cstate:log_system(),
    recovery_version := version(),
    previous_epoch_end_version := version(),
    %% Whether the recovery has reset the database. See "Reset".
    reset := boolean(),
    %% Added by the Sequencer.
    recovery_transaction_version => version()
}.

%% The end of the previous epoch: the result of steps 2 to 4. `records'
%% has the records of step 4. `end_version' is the version that the
%% coordinated state stores as the end of the previous epoch.
-type ended_epoch() :: #{
    previous_epoch_end_version := version(),
    recovery_version := version(),
    records := [{version(), term()}],
    end_version := version() | undefined,
    reset => true
}.

-define(LOCK_TIMEOUT_MS, 1000).
-define(CSTATE_TIMEOUT_MS, 5000).

%% @doc Performs a recovery. The result gives the epoch and the log system
%% of the caller. The caller assigns the LSNs above `recovery_version'.
%%
%% The errors are:
%%
%% <ul>
%% <li>`{error, {count, Count}}': another Sequencer locked the coordinated
%%   state during this recovery.</li>
%% <li>`{error, {locked, Epoch}}': the Sequencer of a higher epoch locked a
%%   LogServer of the previous epoch.</li>
%% <li>`{error, no_replies}': no LogServer of the previous epoch
%%   answered.</li>
%% <li>`{error, {partial_replication, Epoch}}': an earlier version of
%%   redwall started the previous epoch `Epoch'. See "Epochs of an earlier
%%   version".</li>
%% <li>`{error, {copy_failed, Logs}}': the LogServers `Logs' answered the
%%   lock, and none of them answered the read of its records.</li>
%% <li>`{error, {missing_record, LSN}}': a LogServer that answered the lock
%%   does not have every record that the recovery must copy. `LSN' is the
%%   Recovery Version.</li>
%% <li>`{error, {recruit, Reason}}': a new LogServer did not start.</li>
%% <li>`{error, {write_unknown, Reason}}': the write of the new log system
%%   to the coordinated state had no answer. The coordinated state has the
%%   new log system or does not have it. The recovery does not stop the
%%   new LogServers in this case.</li>
%% <li>`{error, Reason}': an operation on the coordinated state failed.</li>
%% </ul>
-spec recover(options()) -> {ok, result()} | {error, term()}.
recover(
    Options = #{coordinators := Coordinators, logs := LogCount}
) when is_integer(LogCount), LogCount >= 1 ->
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    Owner = make_ref(),
    maybe
        {ok, #{count := Count}} ?= redwall_cstate:read(Coordinators, Timeout),
        {ok, Epoch, CState} ?= redwall_cstate:lock(Coordinators, Count, Owner, Timeout),
        {ok, Ended} ?= end_previous_epoch(Epoch, CState, Options#{owner => Owner}),
        {ok, Logs} ?= recruit_logs(LogCount, log_options(Epoch, Ended), Options),
        LogSystem = #{
            epoch => Epoch,
            logs => Logs,
            durability => redwall_log:durability(),
            previous_epoch_end_version => maps:get(previous_epoch_end_version, Ended)
        },
        write_log_system(LogSystem, Ended, Owner, Options)
    end.

%% Steps 2 to 4.
-spec end_previous_epoch(redwall_cstate:epoch(), redwall_cstate:state(), map()) ->
    {ok, ended_epoch()} | {error, term()}.
end_previous_epoch(_Epoch, #{current := undefined}, _Options) ->
    {ok, #{
        previous_epoch_end_version => 0,
        recovery_version => 0,
        records => [],
        end_version => undefined
    }};
end_previous_epoch(
    Epoch,
    #{current := Previous = #{logs := OldLogs}},
    Options
) ->
    LockTimeoutMs = maps:get(lock_timeout_ms, Options, ?LOCK_TIMEOUT_MS),
    case lock_logs(OldLogs, Epoch, LockTimeoutMs) of
        {ok, []} ->
            reset(Epoch, Previous, Options);
        {ok, Replies} ->
            case is_partial(Previous) of
                true -> {error, {partial_replication, maps:get(epoch, Previous)}};
                false -> ended_epoch(Replies)
            end;
        {error, Locked} ->
            {error, Locked}
    end.

%% Whether a LogServer of the epoch can lack the body of a record. See
%% "Epochs of an earlier version" in the module documentation.
is_partial(#{logs := Logs, replication := Replication}) ->
    Replication < length(Logs);
is_partial(_LogSystem) ->
    false.

%% Sends a lock to every old LogServer, and collects the answers until
%% every LogServer has answered or the time has passed. A LogServer that is
%% not alive answers with an error at once.
%%
%% The time limit is a timer message, and not a time-out of
%% `gen_server:receive_response/3'. A timer that this module starts is on
%% the virtual clock in a simulation.
%%
%% The messages that are not answers to a lock go back to the mailbox, in
%% the order of their arrival. A request to the Sequencer that arrives
%% during the recovery is such a message.
lock_logs(OldLogs, Epoch, TimeoutMs) ->
    Requests = send_locks(OldLogs, Epoch, gen_server:reqids_new()),
    Timer = erlang:start_timer(TimeoutMs, self(), lock_timeout),
    {Result, Others} = collect_locks(Requests, Timer, [], []),
    _ = erlang:cancel_timer(Timer),
    ok = flush_lock_timeout(Timer),
    lists:foreach(fun(Message) -> self() ! Message end, lists:reverse(Others)),
    Result.

%% A LogServer that does not run gives no answer, so it receives no lock.
send_locks([], _Epoch, Requests) ->
    Requests;
send_locks([Log | Rest], Epoch, Requests) ->
    case redwall_log:ref(Log) of
        undefined ->
            send_locks(Rest, Epoch, Requests);
        Pid ->
            Sent = gen_server:send_request(Pid, {lock, Epoch}, Log, Requests),
            send_locks(Rest, Epoch, Sent)
    end.

%% `gen_server:check_response/3' is the only way to recognise an answer, so
%% this function takes every message out of the mailbox.
collect_locks(Requests, Timer, Replies, Others) ->
    case gen_server:reqids_size(Requests) of
        0 ->
            {{ok, Replies}, Others};
        _ ->
            receive
                {timeout, Timer, lock_timeout} ->
                    {{ok, Replies}, Others};
                Message ->
                    collect_lock_reply(Message, Requests, Timer, Replies, Others)
            end
    end.

collect_lock_reply(Message, Requests, Timer, Replies, Others) ->
    case gen_server:check_response(Message, Requests, true) of
        {{reply, {ok, Reply}}, Log, Waiting} ->
            collect_locks(Waiting, Timer, [{Log, Reply} | Replies], Others);
        {{reply, {error, {locked, Higher}}}, _Log, _Waiting} ->
            {{error, {locked, Higher}}, Others};
        {_Error, _Log, Waiting} ->
            collect_locks(Waiting, Timer, Replies, Others);
        _NoReply ->
            collect_locks(Requests, Timer, Replies, [Message | Others])
    end.

%% The timer can end before `erlang:cancel_timer/1'. Its message is then
%% in the mailbox.
flush_lock_timeout(Timer) ->
    receive
        {timeout, Timer, lock_timeout} ->
            ok
    after 0 ->
        ok
    end.

%% Steps 3 and 4. The PEV is the maximum of the KCVs, and the Recovery
%% Version is the minimum of the DVs, of the LogServers that answered the
%% lock.
ended_epoch(Replies) ->
    PEV = lists:max([KCV || {_Log, #{kcv := KCV}} <- Replies]),
    RecoveryVersion = lists:min([DV || {_Log, #{dv := DV}} <- Replies]),
    maybe
        {ok, Records} ?= copy_records([Log || {Log, _Reply} <- Replies], PEV, RecoveryVersion),
        {ok, #{
            previous_epoch_end_version => PEV,
            recovery_version => RecoveryVersion,
            records => Records,
            end_version => RecoveryVersion
        }}
    end.

%% Reads the records with `PEV < LSN =< RecoveryVersion' from one of the
%% LogServers that answered the lock. Every one of these LogServers has a
%% DV at or above the Recovery Version, so every one of them has every
%% record of the range. A LogServer discards no record above the PEV (see
%% "Pop" in `redwall_log').
%%
%% A LogServer can fail between its answer to the lock and the read. The
%% recovery then reads the next LogServer.
copy_records(_Logs, PEV, RecoveryVersion) when RecoveryVersion =< PEV ->
    {ok, []};
copy_records(Logs, PEV, RecoveryVersion) ->
    copy_records(Logs, PEV, RecoveryVersion, Logs).

copy_records([], _PEV, _RecoveryVersion, Failed) ->
    {error, {copy_failed, Failed}};
copy_records([Log | Rest], PEV, RecoveryVersion, All) ->
    case peek_log(Log, PEV, RecoveryVersion) of
        {ok, Records} ->
            complete_records(Records, PEV, RecoveryVersion);
        failed ->
            copy_records(Rest, PEV, RecoveryVersion, All)
    end.

%% The first record follows a record at or below the PEV, and the last
%% record is the Recovery Version. Another result shows that the LogServer
%% has discarded a record that the recovery must copy, which is a defect.
complete_records(Records = [{_First, Previous, _Body} | _], PEV, RecoveryVersion) when
    Previous =< PEV
->
    case lists:last(Records) of
        {RecoveryVersion, _, _} ->
            {ok, [{LSN, Body} || {LSN, _Prev, Body} <- Records]};
        _Earlier ->
            {error, {missing_record, RecoveryVersion}}
    end;
complete_records(_Incomplete, _PEV, RecoveryVersion) ->
    {error, {missing_record, RecoveryVersion}}.

peek_log(Log, PEV, RecoveryVersion) ->
    try
        redwall_log:ref(Log) =/= undefined andalso
            redwall_log:peek(redwall_log:ref(Log), PEV, RecoveryVersion)
    of
        {ok, Records} ->
            {ok, Records};
        false ->
            failed
    catch
        exit:_ ->
            failed
    end.

%% Resets the database after the loss of the LogServers of the previous
%% epoch `Previous', if those LogServers keep their records in memory.
%% See "Reset" in the module documentation.
%%
%% The records of a LogServer in memory are lost when its process stops. A
%% LogServer with a disk would have its records when it starts again, so
%% the recovery would wait for it.
reset(Epoch, Previous, Options) ->
    InMemory = maps:get(durability, Previous, memory) =:= memory,
    case maps:get(reset_after_log_loss, Options, InMemory) of
        true ->
            reset_if_logs_lost(Epoch, Previous, Options);
        false ->
            {error, no_replies}
    end.

reset_if_logs_lost(Epoch, Previous = #{logs := OldLogs}, Options) ->
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    case lists:all(fun(Log) -> redwall_log:lost(Log, Timeout) end, OldLogs) of
        true ->
            write_reset(Epoch, Previous, Options);
        false ->
            {error, no_replies}
    end.

write_reset(Epoch, Previous, Options = #{coordinators := Coordinators}) ->
    #{epoch := LostEpoch, logs := OldLogs} = Previous,
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    case redwall_cstate:reset(Coordinators, Epoch, maps:get(owner, Options), Timeout) of
        ok ->
            logger:warning(
                "redwall: the database is reset. None of the ~b LogServers of the epoch ~b "
                "runs. The LogServers keep their records in memory, so records of the epoch are "
                "lost. The epoch ~b starts without data.",
                [length(OldLogs), LostEpoch, Epoch]
            ),
            {ok, #{
                previous_epoch_end_version => 0,
                recovery_version => 0,
                records => [],
                end_version => undefined,
                reset => true
            }};
        {error, Reason} ->
            {error, {reset, Reason}}
    end.

%% The options of each new LogServer. A new LogServer starts with the DV
%% of the Recovery Version, the KCV of the PEV and the records of step 4.
log_options(Epoch, Ended) ->
    #{
        previous_epoch_end_version := PEV,
        recovery_version := RecoveryVersion,
        records := Records
    } = Ended,
    #{epoch => Epoch, start => RecoveryVersion, kcv => PEV, records => Records}.

%% Step 5.
recruit_logs(LogCount, LogOptions, Options) ->
    Recruit = maps:get(recruit, Options, fun redwall_log:start/1),
    recruit_logs(1, LogCount, LogOptions, Recruit, []).

%% The entry of a LogServer in the log system has the process. The
%% coordinated state then has the process of each LogServer.
recruit_logs(Index, LogCount, _LogOptions, _Recruit, Logs) when Index > LogCount ->
    {ok, lists:reverse(Logs)};
recruit_logs(Index, LogCount, LogOptions = #{epoch := Epoch}, Recruit, Logs) ->
    Id = {Epoch, Index},
    case Recruit(LogOptions#{id => Id}) of
        {ok, Started} when is_pid(Started) ->
            recruit_logs(Index + 1, LogCount, LogOptions, Recruit, [{Id, Started} | Logs]);
        {ok, Other} ->
            stop_logs(Logs),
            {error, {recruit, {not_a_process, Other}}};
        {error, Reason} ->
            stop_logs(Logs),
            {error, {recruit, Reason}}
    end.

%% Step 6. The coordinated state refuses a write with `badarg' or with its
%% count. No log system then names the new LogServers, and the recovery
%% stops them.
%%
%% A write without an answer can have changed the coordinated state. The
%% new LogServers then continue: if the coordinated state names them, the
%% next recovery needs them.
write_log_system(LogSystem = #{epoch := Epoch, logs := Logs}, Ended, Owner, Options) ->
    #{coordinators := Coordinators} = Options,
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    #{end_version := EndVersion} = Ended,
    case redwall_cstate:write(Coordinators, Epoch, Owner, LogSystem, EndVersion, Timeout) of
        ok ->
            {ok, #{
                epoch => Epoch,
                log_system => LogSystem,
                recovery_version => maps:get(recovery_version, Ended),
                previous_epoch_end_version => maps:get(previous_epoch_end_version, Ended),
                reset => maps:get(reset, Ended, false)
            }};
        {error, badarg} ->
            stop_logs(Logs),
            {error, badarg};
        {error, {count, Count}} ->
            stop_logs(Logs),
            {error, {count, Count}};
        {error, Reason} ->
            {error, {write_unknown, Reason}}
    end.

stop_logs([]) ->
    ok;
stop_logs([Log | Rest]) ->
    _ =
        try
            redwall_log:ref(Log) =/= undefined andalso redwall_log:stop(redwall_log:ref(Log))
        catch
            exit:_ ->
                ok
        end,
    stop_logs(Rest).
