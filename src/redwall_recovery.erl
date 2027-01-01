%% @doc The recovery of the transaction system.
%%
%% A new Sequencer performs the recovery before it assigns a version. See
%% section 2.4.4 of Zhou et al., "FoundationDB: A Distributed Unbundled
%% Transactional Key Value Store", SIGMOD 2021, and
%% `design/recovery-internals.md' in the FoundationDB repository.
%% `formal/Recovery.tla' models the recovery with the actions `LockCState',
%% `LockMember', `EndEpoch', `Join' and `WriteCState'.
%%
%% redwall has no LogServer. The members of an epoch are StorageServers with
%% the duties of the LogServers of the paper. See {@link
%% redwall_storage_log}.
%%
%% == Steps ==
%%
%% <ol>
%% <li>Read the coordinated state and lock it. The lock raises the recovery
%%   count by 1. The new count is the epoch of the Sequencer.</li>
%% <li>Lock every member of the previous epoch. A locked member accepts no
%%   more records, and answers with its version. Every member has every
%%   acknowledged record, so the recovery needs one answer. The paper requires
%%   more than `m - k' answers for `m' LogServers and a replication degree of
%%   `k', which is one answer for `k = m'.</li>
%% <li>Compute the Recovery Version (RV) as the minimum of the versions.</li>
%% <li>Add each StorageServer to the epoch with a join: the members that
%%   answered the lock, and the StorageServers of the option `candidates'. A
%%   StorageServer above the RV removes its writes above the RV. A
%%   StorageServer below the RV answers with its version. The recovery then
%%   reads the missing records from a member that answered the lock, and sends
%%   the join again with these records. The StorageServers that join are the
%%   members of the epoch. Another StorageServer is a follower.</li>
%% <li>Write the new log system to the coordinated state, with the RV as the
%%   end version of the previous epoch. The write succeeds only if the
%%   recovery count is still the epoch of the Sequencer.</li>
%% </ol>
%%
%% The first recovery finds no log system in the coordinated state. It skips
%% steps 2 and 3, and uses 0 for the RV. The candidates have no data.
%%
%% == Failure ==
%%
%% A recovery that fails after step 1 has raised the recovery count. The
%% next recovery uses a higher epoch. A recovery that fails after step 2 has
%% locked members of the previous epoch. The previous epoch then acknowledges
%% no more commits. A recovery that fails after step 4 has removed writes
%% above the RV. No such write is acknowledged. The three effects are safe:
%% the model allows a Sequencer to stop at any step.
%%
%% == Reset ==
%%
%% A StorageServer keeps its data in memory. When no member of the previous
%% epoch runs, records of that epoch can be lost, and a recovery cannot end
%% the epoch: no member answers the lock. This is the state after the stop of
%% every node of a cluster.
%%
%% The recovery then resets the database. With the option
%% `reset_after_log_loss => false', the recovery does not reset.
%%
%% <ol>
%% <li>The recovery asks the node of each member of the previous epoch
%%   whether the process runs (`redwall_storage_log:lost/2'). A member counts
%%   as lost only if its node answers that it does not run. A node that does
%%   not answer can be cut off, and its member can run.</li>
%% <li>If every member is lost in this way, the recovery writes a reset to
%%   the coordinated state (`redwall_cstate:reset/4'): the coordinated state
%%   then has no log system, and a generation that is 1 higher.</li>
%% <li>The recovery continues as the first recovery of a database. The
%%   first version of the epoch is above every version of the time before the
%%   reset. See "Version limit" in {@link redwall_sequencer}.</li>
%% <li>A StorageServer that joins the epoch, or that reads the higher
%%   generation, removes its data.</li>
%% </ol>
%%
%% The data of the database is lost by a reset, also the data of a
%% StorageServer that runs and is not a member. A reset is reported in three
%% places: the recovery writes a warning to the log, the ClusterController
%% sends the event `{reset, Epoch}' to its `notify' function, and
%% `redwall_status:status/1' has the number of resets in the key
%% `generation'. Without a reset, the recovery fails with `no_replies', and
%% the cluster has no epoch. FoundationDB has no reset. Its LogServers write
%% to disk, and a cluster that has lost them needs an operator. This part is
%% not in the paper.
%%
%% A transaction that reads, and has a read version of the time before a
%% reset, does not commit after it: its read version is below the MVCC window.
%%
%% == Epochs of an earlier version ==
%%
%% An earlier version of redwall had LogServers. The log system of such an
%% epoch has the key `logs' and no key `members'. No LogServer gives an answer
%% to a lock that this version can use. The recovery fails with `no_replies'
%% while a LogServer of the epoch runs. After the stop of every LogServer of
%% the epoch, the recovery resets the database.
%%
%% == Departures from the paper ==
%%
%% <ul>
%% <li>The paper starts new LogServers for each epoch, and copies the records
%%   between the previous epoch's end version and the RV to them. The members
%%   of redwall have the data of the epochs before, so a recovery copies
%%   records only to a StorageServer that is behind.</li>
%% <li>The recovery waits for the answer of every member until
%%   `lock_timeout_ms' has passed. This part is not in the paper.</li>
%% <li>The recovery has no recovery transaction and no transaction state
%%   store.</li>
%% </ul>
-module(redwall_recovery).

-include("redwall_eta.hrl").

-export([recover/1]).

-export_type([options/0, result/0]).

-type version() :: redwall_cstate:version().

%% `candidates' has the StorageServers that can be members.
-type options() :: #{
    coordinators := redwall_cstate:servers(),
    candidates := [pid()],
    %% The time limit for the answers to the locks, and for the answers to the
    %% joins that the recovery sends at the same time. The default is 250.
    lock_timeout_ms => non_neg_integer(),
    reset_after_log_loss => boolean(),
    %% `false' plants a defect for the simulation: a StorageServer below the
    %% Recovery Version joins without the missing records.
    copy_records => boolean(),
    %% The options of the Sequencer. See `redwall_sequencer'.
    versions_per_second => non_neg_integer(),
    max_versions_in_flight => pos_integer(),
    epoch_gap => pos_integer(),
    max_read_life => pos_integer(),
    mvcc_window => pos_integer() | infinity,
    %% The time limit of each operation on the coordinated state. The default
    %% is 1,000.
    cstate_timeout_ms => timeout()
}.

-type result() :: #{
    epoch := redwall_cstate:epoch(),
    log_system := redwall_cstate:log_system(),
    recovery_version := version(),
    %% The first commit version of the epoch, and the version limit that the
    %% recovery has written. See `redwall_sequencer'.
    first_version := version(),
    version_limit := version(),
    %% Whether the recovery has reset the database. See "Reset".
    reset := boolean(),
    %% Added by the Sequencer.
    recovery_transaction_version => version()
}.

%% The end of the previous epoch: the result of steps 2 and 3. `locked' has
%% the members that answered the lock, and `silent' has the other members.
%% `end_version' is the version that the coordinated state stores as the end
%% of the previous epoch.
-type ended_epoch() :: #{
    previous := redwall_cstate:epoch() | undefined,
    generation := non_neg_integer(),
    reset_version := version(),
    recovery_version := version(),
    locked := [pid()],
    silent := [pid()],
    end_version := version() | undefined,
    reset := boolean()
}.

-define(LOCK_TIMEOUT_MS, 250).
-define(CSTATE_TIMEOUT_MS, 1000).

%% @doc Performs a recovery. The result gives the epoch and the log system
%% of the caller. The caller assigns the LSNs above `recovery_version'.
%%
%% The errors are:
%%
%% <ul>
%% <li>`{error, {count, Count}}': another Sequencer locked the coordinated
%%   state during this recovery.</li>
%% <li>`{error, {locked, Epoch}}': the Sequencer of a higher epoch locked a
%%   member of the previous epoch.</li>
%% <li>`{error, no_replies}': no member of the previous epoch answered.</li>
%% <li>`{error, no_members}': no StorageServer joined the new epoch.</li>
%% <li>`{error, {write_unknown, Reason}}': the write of the new log system
%%   to the coordinated state had no answer. The coordinated state has the
%%   new log system or does not have it.</li>
%% <li>`{error, Reason}': an operation on the coordinated state failed.</li>
%% </ul>
-spec recover(options()) -> {ok, result()} | {error, term()}.
recover(Options = #{coordinators := Coordinators}) ->
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    Owner = make_ref(),
    maybe
        {ok, #{count := Count}} ?= redwall_cstate:read(Coordinators, Timeout),
        {ok, Epoch, CState} ?= redwall_cstate:lock(Coordinators, Count, Owner, Timeout),
        {ok, Ended} ?= end_previous_epoch(Epoch, CState, Options#{owner => Owner}),
        {ok, Members} ?= join_members(Epoch, Ended, Options),
        write_log_system(#{epoch => Epoch, members => Members}, Ended, Owner, Options)
    end.

%% Steps 2 and 3.
-spec end_previous_epoch(redwall_cstate:epoch(), redwall_cstate:state(), map()) ->
    {ok, ended_epoch()} | {error, term()}.
end_previous_epoch(_Epoch, CState = #{current := undefined, generation := Generation}, _Options) ->
    {ok, no_previous_epoch(Generation, redwall_cstate:reset_version(CState), false)};
end_previous_epoch(Epoch, CState = #{current := Previous, generation := Generation}, Options) ->
    Members = members(Previous),
    Lock = fun(_Member) -> {lock, Epoch} end,
    Answers = ask(Members, Lock, maps:get(lock_timeout_ms, Options, ?LOCK_TIMEOUT_MS)),
    case {higher_epoch(Answers), [{Pid, V} || {Pid, {ok, V}} <- Answers, is_integer(V)]} of
        {{locked, Higher}, _Versions} ->
            {error, {locked, Higher}};
        {none, []} ->
            reset(Epoch, Members, CState, Options);
        {none, Versions} ->
            RecoveryVersion = lists:min([Version || {_Pid, Version} <- Versions]),
            Locked = [Pid || Pid <- Members, lists:keymember(Pid, 1, Versions)],
            {ok, #{
                previous => maps:get(epoch, Previous),
                generation => Generation,
                reset_version => redwall_cstate:reset_version(CState),
                recovery_version => RecoveryVersion,
                locked => Locked,
                silent => Members -- Locked,
                end_version => RecoveryVersion,
                reset => false
            }}
    end.

no_previous_epoch(Generation, ResetVersion, IsReset) ->
    #{
        previous => undefined,
        generation => Generation,
        reset_version => ResetVersion,
        recovery_version => 0,
        locked => [],
        silent => [],
        end_version => undefined,
        reset => IsReset
    }.

%% The processes with the records of an epoch. See "Epochs of an earlier
%% version" in the module documentation.
members(#{members := Members}) ->
    Members;
members(#{logs := Logs}) ->
    [Pid || {_Id, Pid} <- Logs].

higher_epoch(Answers) ->
    case [Higher || {_Pid, {error, {locked, Higher}}} <- Answers] of
        [] -> none;
        Epochs -> {locked, lists:max(Epochs)}
    end.

%% Sends a request to each process, and collects the answers until every
%% process has answered or the time has passed. The result has `{Pid, Answer}'
%% for each answer. A process that does not run gives no answer.
%%
%% The time limit is a timer message, and not a time-out of
%% `gen_server:receive_response/3'. A timer that this module starts is on
%% the virtual clock in a simulation.
%%
%% The messages that are not answers go back to the mailbox, in the order of
%% their arrival. A request to the Sequencer that arrives during the recovery
%% is such a message.
ask(Pids, Request, TimeoutMs) ->
    Requests = lists:foldl(
        fun(Pid, Sent) -> gen_server:send_request(Pid, Request(Pid), Pid, Sent) end,
        gen_server:reqids_new(),
        Pids
    ),
    Timer = erlang:start_timer(TimeoutMs, self(), recovery_timeout),
    {Answers, Others} = collect(Requests, Timer, [], []),
    _ = erlang:cancel_timer(Timer),
    ok = flush_timeout(Timer),
    lists:foreach(fun(Message) -> self() ! Message end, lists:reverse(Others)),
    Answers.

%% `gen_server:check_response/3' is the only way to recognise an answer, so
%% this function takes every message out of the mailbox.
collect(Requests, Timer, Answers, Others) ->
    case gen_server:reqids_size(Requests) of
        0 ->
            {Answers, Others};
        _ ->
            receive
                {timeout, Timer, recovery_timeout} ->
                    {Answers, Others};
                Message ->
                    case gen_server:check_response(Message, Requests, true) of
                        {{reply, Answer}, Pid, Waiting} ->
                            collect(Waiting, Timer, [{Pid, Answer} | Answers], Others);
                        {_Error, _Pid, Waiting} ->
                            collect(Waiting, Timer, Answers, Others);
                        _NoReply ->
                            collect(Requests, Timer, Answers, [Message | Others])
                    end
            end
    end.

%% The timer can end before `erlang:cancel_timer/1'. Its message is then
%% in the mailbox.
flush_timeout(Timer) ->
    receive
        {timeout, Timer, recovery_timeout} ->
            ok
    after 0 ->
        ok
    end.

%% Resets the database after the loss of the members of the previous epoch.
%% See "Reset" in the module documentation.
reset(Epoch, Members, CState, Options) ->
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    IsReset =
        maps:get(reset_after_log_loss, Options, true) andalso
            lists:all(fun(Member) -> redwall_storage_log:lost(Member, Timeout) end, Members),
    case IsReset of
        true -> write_reset(Epoch, Members, CState, Timeout, Options);
        false -> {error, no_replies}
    end.

write_reset(Epoch, Members, #{current := #{epoch := Lost}}, Timeout, Options) ->
    #{coordinators := Coordinators, owner := Owner} = Options,
    case redwall_cstate:reset(Coordinators, Epoch, Owner, Timeout) of
        {ok, Generation, ResetVersion} ->
            logger:warning(
                "redwall: the database is reset. None of the ~b members of the epoch ~b "
                "runs. The members keep the data in memory, so records of the epoch are "
                "lost. The epoch ~b starts without data.",
                [length(Members), Lost, Epoch]
            ),
            {ok, no_previous_epoch(Generation, ResetVersion, true)};
        {error, Reason} ->
            {error, {reset, Reason}}
    end.

%% Step 4. The recovery sends no join to a member that did not answer the
%% lock.
join_members(Epoch, Ended, Options = #{candidates := Candidates}) ->
    #{locked := Locked, silent := Silent} = Ended,
    Others = lists:filter(
        fun(Pid) -> not lists:member(Pid, Locked) andalso not lists:member(Pid, Silent) end,
        Candidates
    ),
    Join = #{
        epoch => Epoch,
        previous => maps:get(previous, Ended),
        generation => maps:get(generation, Ended),
        reset_version => maps:get(reset_version, Ended),
        version => maps:get(recovery_version, Ended),
        records => []
    },
    Storages = Locked ++ Others,
    TimeoutMs = maps:get(lock_timeout_ms, Options, ?LOCK_TIMEOUT_MS),
    Answers = ask(Storages, fun(_Pid) -> {join, Join} end, TimeoutMs),
    Behind = missing_records([Behind || Behind = {_Pid, {behind, _V}} <- Answers], Ended, Options),
    Completed = ask(
        [Pid || {Pid, _Records} <- Behind],
        fun(Pid) -> {join, Join#{records => proplists:get_value(Pid, Behind)}} end,
        TimeoutMs
    ),
    case [Pid || Pid <- Storages, lists:member({Pid, ok}, Answers ++ Completed)] of
        [] -> {error, no_members};
        Members -> {ok, Members}
    end.

%% The records between the version of each StorageServer that is behind and
%% the Recovery Version. The members that answered the lock have a version at
%% or above the Recovery Version. A StorageServer for which no member has
%% every record does not join. It copies the data after the recovery.
missing_records(Behind, _Ended, #{copy_records := false}) ->
    [{Pid, skip} || {Pid, {behind, _Version}} <- Behind];
missing_records(Behind, #{locked := Locked, recovery_version := RecoveryVersion}, _Options) ->
    [
        {Pid, Records}
     || {Pid, {behind, Version}} <- Behind,
        {ok, Records} <- [read_records(Locked, Version, RecoveryVersion)]
    ].

read_records([], _After, _UpTo) ->
    none;
read_records([Member | Rest], After, UpTo) ->
    try redwall_storage_log:peek(Member, After, UpTo) of
        {ok, Records} -> {ok, Records};
        {removed, _Floor} -> read_records(Rest, After, UpTo)
    catch
        exit:_ -> read_records(Rest, After, UpTo)
    end.

%% Step 5. The coordinated state refuses a write with `badarg' or with its
%% count.
%%
%% A write without an answer can have changed the coordinated state. If the
%% coordinated state has the new log system, the next recovery locks its
%% members.
write_log_system(LogSystem = #{epoch := Epoch}, Ended, Owner, Options) ->
    #{coordinators := Coordinators} = Options,
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    #{end_version := EndVersion, recovery_version := RecoveryVersion, reset_version := ResetVersion} = Ended,
    #{version_buffer := Buffer} = redwall_sequencer:defaults(Options),
    First = redwall_sequencer:first_version(RecoveryVersion, ResetVersion, Options),
    Limit = First + Buffer,
    case redwall_cstate:write(Coordinators, Epoch, Owner, LogSystem, EndVersion, Limit, Timeout) of
        ok ->
            {ok, #{
                epoch => Epoch,
                log_system => LogSystem,
                recovery_version => RecoveryVersion,
                first_version => First,
                version_limit => Limit,
                reset => maps:get(reset, Ended)
            }};
        {error, badarg} ->
            {error, badarg};
        {error, {count, Count}} ->
            {error, {count, Count}};
        {error, Reason} ->
            {error, {write_unknown, Reason}}
    end.
