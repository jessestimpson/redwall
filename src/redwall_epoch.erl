%% @doc The process of an epoch: the Sequencer, the Resolver and the Proxy.
%%
%% One process does the work of three roles of the paper for one epoch.
%% See sections 2.3.1, 2.4.1, 2.4.2 and 2.4.3 of Zhou et al.,
%% "FoundationDB: A Distributed Unbundled Transactional Key Value Store",
%% SIGMOD 2021. `formal/Recovery.tla' models the roles with the recovery
%% actions, with `RecoveryTxn', `Accept', `Assign' and `Ack', and a request
%% for a read version with `ReadStart', `ReadConfirm', `ReadSeq' and
%% `ReadDone'. `formal/Resolver.tla' models the conflict check.
%%
%% <ul>
%% <li>As the Sequencer, the process performs the recovery at its start
%%   ({@link redwall_recovery}), commits the recovery transaction, assigns
%%   the commit versions and keeps the read version. The rules for the
%%   versions are in {@link redwall_sequencer}.</li>
%% <li>As the Resolver, the process checks each batch for conflicts with
%%   the functions of {@link redwall_resolver}, on a history that it
%%   owns.</li>
%% <li>As the Proxy, the process collects the transactions of clients into
%%   batches, sends the records to the LogServers, and gives read
%%   versions.</li>
%% </ul>
%%
%% == One process ==
%%
%% FoundationDB has one process for each role, because a process of
%% FoundationDB runs on one thread, and separate processes are its way to
%% use several processors. The three roles have the same lifetime: they
%% start with an epoch, and the failure of each of them starts a recovery.
%% In redwall they are one process:
%%
%% <ul>
%% <li>The process assigns the commit version of a batch and checks the
%%   batch in one step. The checks are therefore in the order of the
%%   versions, without a protocol for the order.</li>
%% <li>The process raises the read version when the LogServers have stored
%%   a record, before it answers the client. No report to another process
%%   is needed.</li>
%% <li>A commit has one round trip between nodes, to the LogServers.</li>
%% </ul>
%%
%% One process is one place for the conflict check. FoundationDB can add
%% Proxies and Resolvers on more machines. This part is not in the paper.
%%
%% == Read version ==
%%
%% For `read_version/1', the process does two things:
%%
%% <ul>
%% <li>It takes its read version: the highest commit version that every
%%   LogServer of the epoch has stored.</li>
%% <li>It asks every LogServer of the epoch that runs whether the epoch is
%%   live (`redwall_log:confirm/2').</li>
%% </ul>
%%
%% The requests of several clients share these messages. While the Proxy
%% waits for the answers of one confirmation, the requests that arrive
%% wait. When the Proxy has answered the clients of that confirmation, it
%% starts one confirmation for all the requests that wait. A request does
%% not use a confirmation that started before the request arrived, because
%% the read version of that confirmation can be below a commit that was
%% acknowledged in between. The GrvProxy of FoundationDB also answers a
%% batch of requests with one read version. The option
%% `read_version_share => false' gives each request its own messages.
%%
%% The process answers the client when k LogServers have answered, where k
%% is the replication degree. FoundationDB has the same
%% rule (`getLiveCommittedVersion' in `fdbserver/GrvProxyServer.actor.cpp'
%% and `confirmEpochLive' in `fdbserver/TagPartitionedLogSystem.actor.cpp').
%% The paper does not state it.
%%
%% The confirmation gives this guarantee: the read version is at or above
%% the commit version of every transaction that was acknowledged before
%% the client asked, in any epoch. The reason has three parts, for a Proxy
%% of epoch `E' and m LogServers:
%%
%% <ul>
%% <li>A recovery needs answers to its lock from more than m - k
%%   LogServers of epoch `E'. At least one of the k LogServers that
%%   confirmed is among them. That LogServer answered the lock after its
%%   confirmation, and so after the client asked. A commit of a later
%%   epoch is therefore acknowledged after the client asked.</li>
%% <li>A commit of epoch `E' that was acknowledged before the client asked
%%   raised the read version of the process before the process took
%%   it.</li>
%% <li>A commit of an earlier epoch has a commit version below the first
%%   commit version of epoch `E'.</li>
%% </ul>
%%
%% If a LogServer answers that it is stopped, or more than m - k LogServers
%% of the epoch do not run, the epoch has ended or cannot commit, and the
%% Proxy stops.
%%
%% == Batch ==
%%
%% The Proxy collects the transactions that arrive in a short time into
%% one batch. A batch has one commit version and is one log record (paper,
%% section 2.4.1). The Proxy closes a batch in three cases:
%%
%% <ul>
%% <li>Fewer than `batch_depth' earlier batches are in progress, and none
%%   of them waits for the Resolver. The default of `batch_depth' is 1. A
%%   transaction that arrives at an idle Proxy is then a batch of its
%%   own, and does not wait for a timer. While a batch is in progress,
%%   the transactions that arrive form the next batch, and the Proxy
%%   closes that batch when the LogServers have stored the earlier
%%   one. The option `batch_idle => false' removes this case.</li>
%% <li>`batch_ms' milliseconds have passed since the first transaction of
%%   the batch arrived. The default is 1 ms. With 0, the batch has the
%%   transactions that are in the message queue of the Proxy at that
%%   time.</li>
%% <li>The batch has `batch_max' transactions. The default is 1,000.</li>
%% </ul>
%%
%% The first case is not taken from FoundationDB, which changes the time
%% of a batch with the load. This part is not in the paper.
%%
%% The order of the transactions in a batch is the order of their arrival.
%% The index of a transaction is its position in the batch, from 0.
%% `commit_with_index/3' returns the index. The pair of the commit version
%% and the index gives the order of all committed transactions.
%% FoundationDB uses the same pair for a versionstamp.
%%
%% The CommitProxy of FoundationDB closes a batch after a time, at a number
%% of transactions, or at a number of bytes (`commitBatcher' in
%% `fdbserver/CommitProxyServer.actor.cpp'). The time of FoundationDB
%% changes with the load. redwall has a fixed time and no limit in bytes.
%%
%% == Commit ==
%%
%% <ol>
%% <li>When the process closes a batch, it assigns the commit version: an
%%   LSN, with the last LSN as the previous LSN.</li>
%% <li>The process checks the read version, the read keys, the read ranges
%%   and the write keys of each transaction of the batch
%%   (`redwall_resolver:resolve/4'). For a transaction with the result
%%   `conflict' or `too_old', the process answers the client with
%%   `{error, not_committed}' or `{error, transaction_too_old}'.</li>
%% <li>The process sends a record to every LogServer of the epoch, with
%%   the LSN, the previous LSN and its Known Committed Version (KCV). The
%%   body is `{batch, Entries}', with one entry for each transaction of
%%   the batch in the order of the batch. The entry of an admitted
%%   transaction has the mutations of the transaction: sets of keys,
%%   clears of keys and clears of key ranges. The entry of another
%%   transaction is `no_transaction'. The k LogServers that replicate the
%%   record receive the body. The other LogServers receive an empty
%%   body.</li>
%% <li>When every LogServer of the epoch has answered, the process raises
%%   its KCV and its read version to the LSN.</li>
%% <li>The process then answers the client of each admitted transaction
%%   with `{ok, LSN}'.</li>
%% </ol>
%%
%% The process also sends the record when no transaction of the batch is
%% admitted. A LogServer stores a record only after the record with the
%% previous LSN, so every assigned LSN must reach the LogServers.
%%
%% Steps 4 and 5 give the order that a read version needs: the read
%% version is at or above an LSN before any client knows that the LSN is
%% committed. A client that starts after an answer therefore gets a read
%% version at or above that LSN.
%%
%% The process waits for every LogServer, and not only for the k
%% LogServers with the body. A recovery computes the Recovery Version as
%% the minimum of the Durable Versions of the LogServers that answer. The
%% config `RecoveryAckReplicasOnly' of the model shows that a process that
%% waits for k LogServers lets a recovery discard an acknowledged record.
%%
%% == Failure ==
%%
%% If the recovery fails, the process stops with the reason
%% `{shutdown, {recovery, Reason}}'. A request that arrives during the
%% recovery waits for its end.
%%
%% The process assigns no version that is `max_versions_in_flight' or more
%% above the read version (see {@link redwall_sequencer}). In that case it
%% stops.
%%
%% If a LogServer answers with an error, or is not alive, the process
%% cannot know whether a later recovery keeps the record. The process
%% answers `{error, commit_unknown_result}' to every client that waits,
%% and stops. A LogServer answers with an error after the process of a
%% later epoch has locked it, so the process of an ended epoch stops at
%% its next commit.
%%
%% If a LogServer has not answered a record `push_timeout_ms'
%% milliseconds after the process sent it, the process stops in the same
%% way, with the reason `{shutdown, {log, LSN, push_timeout}}'. The default
%% is 1,000 ms. A LogServer stores a record only after the record with the
%% previous LSN. A LogServer that did not receive one record, or that
%% does not answer, therefore stops every later commit of the epoch. The
%% ClusterController then recruits a new epoch, and the recovery decides
%% which records the database keeps. FoundationDB ends a generation in
%% the same way when its failure monitor finds that a TLog does not
%% answer. Erlang distribution loses a message only with its connection,
%% and the monitor of the request then ends the epoch. The time limit
%% also ends the epoch when the LogServer runs and does not answer, and
%% when the simulation drops a message without a signal.
%%
%% `commit/2' also returns `{error, commit_unknown_result}' when the
%% process does not answer in time or is not alive.
%%
%% == Lag of the StorageServers ==
%%
%% The process measures how far each StorageServer is behind the commits.
%% {@link redwall_sampler} reads the versions of the StorageServers in a
%% process of its own, and {@link redwall_rate} has the rules. `info/1' has
%% the result in the key `rate'. If the sampler stops, the process starts
%% another one. A process without the option `worker' or `storages'
%% measures nothing and has no limit.
%%
%% == Limit of the commit rate ==
%%
%% The process admits a transaction to the open batch at the rate that the
%% lag allows. The rest of the commit does not change. Without an
%% overload, the process admits each transaction at its arrival.
%%
%% <ul>
%% <li>A transaction that the process does not admit at once waits. The
%%   process admits the waiting transactions in the order of their
%%   arrival.</li>
%% <li>If the estimated wait of a new transaction is above
%%   `rate_max_wait_ms' (default 1,000), the process answers
%%   `{error, process_behind}' at once.</li>
%% <li>The rate can fall while a transaction waits. After two times
%%   `rate_max_wait_ms', the process answers `{error, process_behind}'.</li>
%% <li>A transaction with the answer `process_behind' has no commit
%%   version and is not committed.</li>
%% <li>The option `rate_limit => false' removes the limit.</li>
%% </ul>
%%
%% `docs/commit-rate.md' has the design.
%%
%% == Departures from the paper ==
%%
%% <ul>
%% <li>The Sequencer, the Resolver and the Proxy are one process. See "One
%%   process" above.</li>
%% <li>The time of a batch is fixed, and a batch has no limit in bytes.
%%   The time of a batch of FoundationDB changes with the load.</li>
%% <li>The process chooses the LogServers that receive the body from the
%%   LSN (`redwall_log:replicas/3'). FoundationDB chooses them from the
%%   tags of the record.</li>
%% <li>The process commits and gives read versions. FoundationDB has
%%   CommitProxies and GrvProxies.</li>
%% </ul>
-module(redwall_epoch).

-behaviour(gen_server).

-include("redwall_eta.hrl").

-export([start/1, start_link/1, stop/1, recovered/1, recovered/2]).
-export([commit/2, commit/3, commit_with_index/3, read_version/1, read_version/2]).
-export([commit_request/2, read_version_request/1]).
-export([info/1, reset_stats/1]).
-export([expire/2]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2]).

-export_type([options/0]).

-export_type([transaction/0, mutation/0]).

-type version() :: redwall_cstate:version().

%% `ack => replicas' plants a defect for the simulation: the Proxy answers
%% the client when the k LogServers with the body have answered. The config
%% `RecoveryAckReplicasOnly' of the model has the same defect. The default
%% is `all'.
%%
%% `report => false' plants a second defect: the process answers the
%% client and does not raise its read version. The read version then does
%% not follow the commits.
%%
%% `confirm => false' plants a third defect: the Proxy gives a read version
%% without the confirmation that the epoch is live.
%%
%% The options of {@link redwall_recovery}, of
%% {@link redwall_sequencer:defaults/1} and of
%% {@link redwall_resolver:resolve/4} are options of the process too.
-type options() :: #{
    coordinators := redwall_cstate:servers(),
    logs := pos_integer(),
    replication := pos_integer(),
    _ => _,
    ack => all | replicas,
    report => boolean(),
    confirm => boolean(),
    %% The time of a batch in milliseconds, and the highest number of
    %% transactions in a batch.
    batch_ms => non_neg_integer(),
    batch_max => pos_integer(),
    %% Whether the Proxy closes a batch at once when fewer than
    %% `batch_depth' batches are in progress. The defaults are `true' and
    %% 1.
    batch_idle => boolean(),
    batch_depth => pos_integer(),
    %% Whether the requests for a read version that arrive during a
    %% confirmation share the next confirmation. The default is `true'.
    read_version_share => boolean(),
    %% The time in milliseconds that the process waits for every
    %% LogServer to answer a record before it stops. The default is
    %% 1,000. See "Failure".
    push_timeout_ms => pos_integer(),
    %% The StorageServers whose lag the process measures, or a function
    %% that returns them. The default is the list of the worker with the
    %% name `worker' on this node. Without the two options, the process
    %% measures nothing. See "Lag of the StorageServers".
    storages => [pid()] | fun(() -> [pid()] | undefined),
    worker => atom(),
    %% The time in milliseconds between two samples. The default is 100.
    rate_sample_ms => pos_integer(),
    %% Whether the lag limits the commits (default `true'), the target
    %% of the lag, the range of the lag in which the rate changes, and the
    %% highest estimated wait of a transaction, in milliseconds. The
    %% defaults are 200, 100 and 1,000. See "Limit of the commit rate".
    rate_limit => boolean(),
    rate_target_ms => pos_integer(),
    rate_spring_ms => pos_integer(),
    rate_max_wait_ms => non_neg_integer(),
    %% The lowest rate in mutations per second. The default is 1,000.
    rate_lowest => pos_integer(),
    %% Planted defects: `commit' puts a rejected transaction among the
    %% waiting transactions, and `lose' removes the first waiting
    %% transaction without an answer.
    rate_defect => none | commit | lose
}.

-type commit_error() ::
    not_committed | transaction_too_old | process_behind | commit_unknown_result.

%% The client, the part for the Resolver and the entry of a transaction.
-type item() :: {gen_server:from(), redwall_resolver:transaction(), term()}.

%% A transaction. `reads' are the keys that the transaction read at
%% `read_version'. `read_ranges' are the key ranges that the transaction
%% read at `read_version': the range `{Begin, End}' has every key `K' with
%% `Begin =< K' and `K < End'. `writes' are the keys and the values that
%% the transaction writes. `mutations' are further changes, which the
%% StorageServer applies in their order after `writes'. The default of
%% `read_version' is 0, and the default of the lists is `[]'.
-type transaction() :: #{
    read_version => version(),
    reads => [term()],
    read_ranges => [redwall_resolver:key_range()],
    writes => [{term(), term()}],
    mutations => [mutation()]
}.

%% A change of the database. `{set, Key, Value}' writes a value.
%% `{clear, Key}' removes a key. `{clear_range, Begin, End}' removes every
%% key `K' with `Begin =< K' and `K < End'. The entry of a transaction in a
%% log record is a list of mutations.
%% `{set_versionstamp, Key}' sets the key to `{CommitVersion, Index}' of its
%% transaction. The process of the epoch replaces it with a `set' when it
%% has assigned the commit version, so a LogServer and a StorageServer
%% receive a `set'. FoundationDB has the mutation
%% `SetVersionstampedValue' for this.
-type mutation() ::
    {set, term(), term()}
    | {clear, term()}
    | {clear_range, term(), term()}
    | {set_versionstamp, term()}.

%% The simulation reads these fields of the state for trace validation.
%% See `dst/redwall_dst_trace.erl'. Trace validation also reads the field
%% `prev' of a `commit' record and the fields `version' and `needed' of a
%% `read' record by their positions, so the order of the fields of the two
%% records is fixed.
-eta_observe({state, [epoch, last, live, kcv, commits, reads, next_read, stats]}).

%% A batch that the Proxy has closed and has not finished.
-record(commit, {
    %% The clients that the Proxy has not answered, each with the index of
    %% its transaction in the batch.
    clients :: [{non_neg_integer(), gen_server:from() | internal}],
    prev :: version(),
    %% The entries of the batch, in the order of the batch.
    entries :: [term()],
    %% The number of LogServers that have not answered.
    left = 0 :: non_neg_integer(),
    %% The time of the last step of the batch, in microseconds.
    time = 0 :: integer()
}).

%% A request for a read version that the Proxy has not answered.
-record(read, {
    %% The clients that this confirmation answers.
    from :: [gen_server:from()],
    %% The time of the start, in microseconds.
    time = 0 :: integer(),
    %% The read version at the start of the confirmation.
    version :: version() | undefined,
    %% The number of confirmations that the Proxy still needs.
    needed :: non_neg_integer(),
    %% The number of LogServers that do not run or did not answer.
    unreachable = 0 :: non_neg_integer()
}).

-record(state, {
    options :: map(),
    %% The result of the recovery, for `recovered/2'.
    recovered :: redwall_recovery:result() | undefined,
    %% The state of the Sequencer: the last commit version, the time of
    %% its assignment in microseconds, and the read version, which is the
    %% highest commit version that every LogServer has stored.
    last = 0 :: version(),
    last_time = 0 :: integer(),
    live = 0 :: version(),
    %% The state of the Resolver.
    history :: redwall_resolver:history() | undefined,
    epoch :: redwall_cstate:epoch() | undefined,
    logs = [] :: [{redwall_log:id(), pid()}],
    replication = 1 :: pos_integer(),
    ack = all :: all | replicas,
    report = true :: boolean(),
    confirm = true :: boolean(),
    kcv = 0 :: version(),
    %% The requests without an answer. The label of a request is
    %% `{push, LSN}' or `{confirm, Id}'. `Id' is the number of a request
    %% for a read version.
    requests :: gen_server:request_id_collection(),
    commits = #{} :: #{version() => #commit{}},
    batch_ms = 1 :: non_neg_integer(),
    batch_max = 1000 :: pos_integer(),
    push_timeout_ms = 1000 :: pos_integer(),
    %% The open batch: the client, the part for the Resolver and the entry
    %% of each transaction, with the last transaction first.
    batch = [] :: [item()],
    batch_timer :: reference() | undefined,
    batch_idle = true :: boolean(),
    batch_depth = 1 :: pos_integer(),
    %% The keys of the records of idempotency ids that clients do not
    %% need, and the time of the last removal of old records, in
    %% milliseconds.
    expired = [] :: [term()],
    cleaned = 0 :: integer(),
    %% Whether a transaction with an idempotency id has arrived in this
    %% epoch. The process removes old records only then, so an epoch
    %% without such a transaction has no transaction of its own.
    idempotent = false :: boolean(),
    %% The time at which the first transaction of the open batch arrived.
    batch_opened = 0 :: integer(),
    read_version_share = true :: boolean(),
    %% The number of the confirmation in progress that later requests for
    %% a read version wait for, and those requests, newest first.
    read_round :: pos_integer() | undefined,
    read_queue = [] :: [gen_server:from()],
    %% Sums for `info/1': numbers of batches and transactions, and times
    %% in microseconds.
    stats = #{} :: #{atom() => non_neg_integer()},
    reads = #{} :: #{pos_integer() => #read{}},
    next_read = 1 :: pos_integer(),
    %% The measurements of the StorageServers, and the monitor of the
    %% sampler. Both are `undefined' without a list of StorageServers.
    rate :: redwall_rate:rate() | undefined,
    sampler :: reference() | undefined,
    %% The transactions that wait for the limit of the commit rate, each
    %% with its work and the time of its arrival, and the sum of their
    %% work.
    delayed = queue:new() :: queue:queue({item(), non_neg_integer(), integer()}),
    delayed_work = 0 :: non_neg_integer(),
    release_timer :: reference() | undefined,
    %% The work of the open batch that the process has charged.
    charged = 0 :: non_neg_integer(),
    max_wait = 1000000 :: non_neg_integer()
}).

-define(TIMEOUT_MS, 5000).
-define(RECOVERY_TIMEOUT_MS, 10000).

%% @doc Starts the process of a new epoch, without a link to the caller.
%% The function returns before the recovery ends. If the recovery fails,
%% the process stops with the reason `{shutdown, {recovery, Reason}}'.
-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options) ->
    gen_server:start(?MODULE, Options, []).

-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    gen_server:start_link(?MODULE, Options, []).

-spec stop(gen_server:server_ref()) -> ok.
stop(Proxy) ->
    gen_server:stop(Proxy).

%% @equiv commit(Proxy, Transaction, 5000)
-spec commit(gen_server:server_ref(), transaction() | term()) ->
    {ok, version()} | {error, commit_error()}.
commit(Proxy, Transaction) ->
    commit(Proxy, Transaction, ?TIMEOUT_MS).

%% @doc Commits a transaction. The result `{ok, LSN}' means that every
%% LogServer of the epoch has stored the record, and that no recovery
%% discards it. The other results are:
%%
%% <ul>
%% <li>`{error, not_committed}': a transaction that committed after the
%%   read version wrote a key that this transaction read.</li>
%% <li>`{error, transaction_too_old}': the read version is below the MVCC
%%   window.</li>
%% <li>`{error, process_behind}': the transaction is not committed, because
%%   a StorageServer is behind and too many transactions wait. See "Limit
%%   of the commit rate".</li>
%% <li>`{error, commit_unknown_result}': the transaction is committed or is
%%   not committed.</li>
%% </ul>
%%
%% A term that is not a map is committed as the body of a record, without
%% read keys and without write keys. It has no conflict with any
%% transaction.
-spec commit(gen_server:server_ref(), transaction() | term(), timeout()) ->
    {ok, version()} | {error, commit_error()}.
commit(Proxy, Transaction, Timeout) ->
    case commit_with_index(Proxy, Transaction, Timeout) of
        {ok, LSN, _Index} ->
            {ok, LSN};
        Error ->
            Error
    end.

%% @doc Commits as `commit/3' does. The result also has the index of the
%% transaction in its batch. Of two committed transactions with one LSN,
%% the transaction with the lower index is the earlier one.
-spec commit_with_index(gen_server:server_ref(), transaction() | term(), timeout()) ->
    {ok, version(), non_neg_integer()}
    | {error, commit_error()}.
commit_with_index(Proxy, Transaction, Timeout) ->
    try
        gen_server:call(Proxy, {commit, Transaction}, Timeout)
    catch
        exit:_ ->
            {error, commit_unknown_result}
    end.

%% @doc Sends the request of `commit_with_index/3', and does not wait.
-spec commit_request(gen_server:server_ref(), transaction() | term()) -> gen_server:request_id().
commit_request(Proxy, Transaction) ->
    gen_server:send_request(Proxy, {commit, Transaction}).

%% @doc Sends the request of `read_version/2', and does not wait.
-spec read_version_request(gen_server:server_ref()) -> gen_server:request_id().
read_version_request(Proxy) ->
    gen_server:send_request(Proxy, read_version).

%% @doc Tells the process that the records of idempotency ids with the
%% keys `Keys' are not needed. The process clears the keys with its next
%% batch. The call sends one message and has no answer. See "Idempotency
%% ids" in the module documentation.
-spec expire(gen_server:server_ref(), [term()]) -> ok.
expire(Proxy, Keys) when is_list(Keys) ->
    gen_server:cast(Proxy, {expire, Keys}).

%% @equiv read_version(Proxy, 5000)
-spec read_version(gen_server:server_ref()) -> {ok, version()} | {error, term()}.
read_version(Proxy) ->
    read_version(Proxy, ?TIMEOUT_MS).

%% @doc Returns a read version for a new transaction. The read version is
%% at or above the commit version of every transaction that was
%% acknowledged before the call.
-spec read_version(gen_server:server_ref(), timeout()) -> {ok, version()} | {error, term()}.
read_version(Proxy, Timeout) ->
    try
        gen_server:call(Proxy, read_version, Timeout)
    catch
        exit:Reason ->
            {error, Reason}
    end.

%% @doc Returns the epoch, the KCV, the number of batches in progress, and
%% sums since the start of the Proxy in `stats'. The sums are the numbers
%% of batches (`batches'), transactions (`transactions'), confirmations
%% for read versions (`read_rounds') and answered requests for a read
%% version (`read_versions'), and times in microseconds: from the arrival
%% of the first transaction of a batch to the close of the batch
%% (`wait_us'), for the commit version (`version_us'), for the Resolver
%% (`resolve_us'), for the LogServers (`push_us'), for the report to the
%% Sequencer (`report_us'), and for the confirmations (`read_us'). For each
%% time, `stats' also has the longest single time, for example
%% `resolve_max_us'.
%%
%% The key `rate' has the lag of each StorageServer and the rate of the
%% commits that the lag allows. It is there only when the process has a
%% list of StorageServers. See {@link redwall_rate}. It also has the number
%% of transactions that wait for the limit now (`delayed'), and the number
%% of transactions that the limit rejected (`rejected'). `stats' has the
%% number of transactions that waited (`delayed') and their waits
%% (`delay_us').
-spec info(gen_server:server_ref()) ->
    #{
        epoch := redwall_cstate:epoch(),
        kcv := version(),
        waiting := non_neg_integer(),
        stats := #{atom() => non_neg_integer()},
        %% `redwall_rate:info()' with the keys `delayed' and `rejected'.
        rate => map()
    }.
info(Proxy) ->
    gen_server:call(Proxy, info).

%% @doc Sets the sums of `info/1' to 0.
-spec reset_stats(gen_server:server_ref()) -> ok.
reset_stats(Proxy) ->
    gen_server:call(Proxy, reset_stats).

%% @equiv recovered(Proxy, 10000)
-spec recovered(gen_server:server_ref()) -> {ok, redwall_recovery:result()}.
recovered(Proxy) ->
    recovered(Proxy, ?RECOVERY_TIMEOUT_MS).

%% @doc Returns the result of the recovery: the epoch, the log system, the
%% Recovery Version, the previous epoch's end version, and the first commit
%% version of the epoch (`recovery_transaction_version'). The call waits
%% for the end of the recovery. It exits if the recovery fails.
-spec recovered(gen_server:server_ref(), timeout()) -> {ok, redwall_recovery:result()}.
recovered(Proxy, Timeout) ->
    gen_server:call(Proxy, recovered, Timeout).

%% @private
init(Options) ->
    State = #state{
        options = Options,
        ack = maps:get(ack, Options, all),
        report = maps:get(report, Options, true),
        confirm = maps:get(confirm, Options, true),
        batch_ms = maps:get(batch_ms, Options, 1),
        batch_max = maps:get(batch_max, Options, 1000),
        push_timeout_ms = maps:get(push_timeout_ms, Options, 1000),
        batch_idle = maps:get(batch_idle, Options, true),
        batch_depth = maps:get(batch_depth, Options, 1),
        read_version_share = maps:get(read_version_share, Options, true),
        max_wait = maps:get(rate_max_wait_ms, Options, 1000) * 1000,
        requests = gen_server:reqids_new()
    },
    {ok, State, {continue, recover}}.

%% @private
%% The work of the Sequencer at the start of an epoch: the recovery and
%% the recovery transaction. A request that arrives in this time waits.
handle_continue(recover, State = #state{options = Options}) ->
    maybe
        {ok, Recovered} ?= redwall_recovery:recover(Options),
        #{recovery_version := RecoveryVersion} = Recovered,
        First = redwall_sequencer:first_version(RecoveryVersion, Options),
        ok ?= recovery_transaction(Recovered, First),
        {noreply, start_measuring(First, start_epoch(Recovered, First, State))}
    else
        {error, Reason} ->
            {stop, {shutdown, {recovery, Reason}}, State}
    end.

%% Starts the measurement of the lag of the StorageServers, if the options
%% give a list of them.
start_measuring(First, State = #state{options = Options}) ->
    case storages_option(Options) of
        undefined -> State;
        _Storages -> start_sampler(State#state{rate = redwall_rate:new(First, Options)})
    end.

storages_option(#{storages := Storages}) when is_function(Storages, 0) ->
    Storages;
storages_option(#{storages := Storages}) ->
    fun() -> Storages end;
storages_option(#{worker := Worker}) ->
    fun() -> redwall_worker:storages(Worker) end;
storages_option(_Options) ->
    undefined.

start_sampler(State = #state{options = Options}) ->
    SamplerOptions = #{
        epoch => self(),
        storages => storages_option(Options),
        sample_ms => maps:get(rate_sample_ms, Options, 100)
    },
    {ok, Sampler} = redwall_sampler:start(SamplerOptions),
    State#state{sampler = monitor(process, Sampler)}.

%% Commits the recovery transaction: the record `First' with the Recovery
%% Version as its previous LSN. The KCV of the record is the previous
%% epoch's end version.
recovery_transaction(Recovered, First) ->
    #{log_system := #{logs := Logs, replication := Replication}} = Recovered,
    Replicas = redwall_log:replicas(Logs, Replication, First),
    try
        push_recovery_transaction(Logs, Replicas, Recovered, First)
    catch
        exit:{Reason, {_Module, call, _Arguments}} ->
            {error, {recovery_transaction, Reason}};
        exit:Reason ->
            {error, {recovery_transaction, Reason}};
        error:Reason ->
            {error, {recovery_transaction, Reason}}
    end.

push_recovery_transaction([], _Replicas, _Recovered, _First) ->
    ok;
push_recovery_transaction([Log | Rest], Replicas, Recovered, First) ->
    #{
        epoch := Epoch,
        recovery_version := RecoveryVersion,
        previous_epoch_end_version := PEV
    } = Recovered,
    Body = body_for_log(recovery_transaction, Log, Replicas),
    Pid = redwall_log:ref(Log),
    _ = is_pid(Pid) orelse exit(noproc),
    Push = {push, Epoch, RecoveryVersion, First, PEV, Body},
    {ok, _DV} = gen_server:call(Pid, Push, ?RECOVERY_TIMEOUT_MS),
    push_recovery_transaction(Rest, Replicas, Recovered, First).

%% The history of the Resolver has no transaction. The recovery
%% transaction gives the history the first version of the epoch, so a
%% transaction with a read version of the previous epoch is too old.
%%
%% The process starts with the previous epoch's end version as its KCV.
start_epoch(Recovered, First, State = #state{options = Options}) ->
    #{
        epoch := Epoch,
        previous_epoch_end_version := PEV,
        log_system := #{logs := Logs, replication := Replication}
    } = Recovered,
    #{mvcc_window := Window} = redwall_sequencer:defaults(Options),
    RecoveryTransaction = #{read_version => 0, reads => [], writes => []},
    {committed, History} =
        redwall_resolver:check(RecoveryTransaction, First, redwall_resolver:new(Window)),
    State#state{
        recovered = Recovered#{recovery_transaction_version => First},
        epoch = Epoch,
        logs = Logs,
        replication = Replication,
        kcv = PEV,
        last = First,
        last_time = now_us(),
        live = First,
        history = History
    }.

%% @private
handle_call({commit, Transaction}, From, State) ->
    {ResolverPart, Entry} = split_transaction(Transaction),
    Idempotent = State#state.idempotent orelse is_idempotent(Transaction),
    arrived({From, ResolverPart, Entry}, State#state{idempotent = Idempotent});
handle_call(read_version, From, State = #state{read_round = undefined}) ->
    confirm([From], State);
handle_call(read_version, From, State = #state{read_queue = Queue}) ->
    {noreply, State#state{read_queue = [From | Queue]}};
handle_call(reset_stats, _From, State) ->
    {reply, ok, State#state{stats = #{}}};
handle_call(recovered, _From, State = #state{recovered = Recovered}) ->
    {reply, {ok, Recovered}, State};
handle_call(info, _From, State = #state{epoch = Epoch, kcv = KCV, commits = Commits}) ->
    Info = #{
        epoch => Epoch,
        kcv => KCV,
        waiting => map_size(Commits),
        stats => State#state.stats
    },
    {reply, with_rate(Info, State), State}.

with_rate(Info, #state{rate = undefined}) ->
    Info;
with_rate(Info, #state{rate = Rate, delayed = Delayed, stats = Stats}) ->
    Measured = redwall_rate:info(now_us(), Rate),
    Info#{
        rate => Measured#{
            delayed => queue:len(Delayed),
            rejected => maps:get(rejected, Stats, 0)
        }
    }.

is_idempotent(Transaction) when is_map(Transaction) ->
    maps:get(idempotent, Transaction, false);
is_idempotent(_Entry) ->
    false.

%% A transaction arrived. It waits if the limit of the commit rate does not
%% admit it now, or if other transactions wait. See "Limit of the commit
%% rate" in the module documentation.
arrived(Item, State = #state{rate = undefined}) ->
    add_to_batch([Item], State);
arrived(Item = {_From, _ResolverPart, Entry}, State = #state{delayed = Delayed}) ->
    Now = now_us(),
    Work = mutations([Entry], 0),
    Rate = redwall_rate:refill(Now, State#state.rate),
    Refilled = State#state{rate = Rate},
    case queue:is_empty(Delayed) andalso redwall_rate:is_open(Rate) of
        true -> add_to_batch([Item], charge(Work, Refilled));
        false -> delay_or_reject({Item, Work, Now}, Refilled)
    end.

charge(Work, State = #state{rate = Rate, charged = Charged}) ->
    State#state{rate = redwall_rate:charge(Work, Rate), charged = Charged + Work}.

delay_or_reject(Waiting, State = #state{rate = Rate, delayed_work = DelayedWork, max_wait = MaxWait}) ->
    case redwall_rate:wait_us(DelayedWork, Rate) > MaxWait of
        true ->
            Rejected = reject(Waiting, State),
            case defect(State) of
                commit -> delay(Waiting, Rejected);
                _ -> {noreply, Rejected}
            end;
        false ->
            delay(Waiting, State)
    end.

delay(Waiting = {_Item, Work, _Arrived}, State = #state{delayed = Delayed, delayed_work = DelayedWork}) ->
    {noreply, start_release_timer(State#state{delayed = queue:in(Waiting, Delayed), delayed_work = DelayedWork + Work})}.

%% The transaction has no commit version, so it is not committed.
reject({{From, _ResolverPart, _Entry}, _Work, _Arrived}, State) ->
    ok = reply_client(From, {error, process_behind}),
    add_stats(#{rejected => 1}, State).

defect(#state{options = Options}) ->
    maps:get(rate_defect, Options, none).

%% The timer ends when the credit is above 0. It also ends when the first
%% waiting transaction has reached its highest wait.
start_release_timer(State = #state{release_timer = undefined, rate = Rate, delayed = Delayed}) ->
    case queue:peek(Delayed) of
        empty ->
            State;
        {value, {_Item, _Work, Arrived}} ->
            Expires = Arrived + highest_wait(State) - now_us(),
            WaitMs = max(0, min(redwall_rate:wait_us(0, Rate), Expires)) div 1000 + 1,
            State#state{release_timer = erlang:send_after(WaitMs, self(), release)}
    end;
start_release_timer(State) ->
    State.

%% The rate can fall while a transaction waits, so its wait can be longer
%% than the estimate at its arrival.
highest_wait(#state{max_wait = MaxWait}) ->
    2 * MaxWait.

%% Adds the waiting transactions that the limit admits now to the open
%% batch, in their order.
release(State = #state{release_timer = Timer, rate = Rate}) ->
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    Now = now_us(),
    Refilled = State#state{release_timer = undefined, rate = redwall_rate:refill(Now, Rate)},
    {Items, Released} = take_delayed(Now, [], lose_first(Refilled)),
    add_to_batch(Items, start_release_timer(Released)).

take_delayed(Now, Items, State = #state{delayed = Delayed, rate = Rate}) ->
    case {queue:peek(Delayed), redwall_rate:is_open(Rate)} of
        {empty, _IsOpen} ->
            {lists:reverse(Items), State};
        {{value, {Item, Work, Arrived}}, true} ->
            Sums = #{delayed => 1, delay_us => Now - Arrived},
            Admitted = add_stats(Sums, charge(Work, drop_delayed(State))),
            take_delayed(Now, [Item | Items], Admitted);
        {{value, First = {_Item, _Work, Arrived}}, false} ->
            case Now - Arrived >= highest_wait(State) of
                true -> take_delayed(Now, Items, reject(First, drop_delayed(State)));
                false -> {lists:reverse(Items), State}
            end
    end.

drop_delayed(State = #state{delayed = Delayed, delayed_work = DelayedWork}) ->
    {{value, {_Item, Work, _Arrived}}, Rest} = queue:out(Delayed),
    State#state{delayed = Rest, delayed_work = DelayedWork - Work}.

%% The planted defect `lose'.
lose_first(State = #state{delayed = Delayed}) ->
    case defect(State) =:= lose andalso not queue:is_empty(Delayed) of
        true -> drop_delayed(State);
        false -> State
    end.

%% Adds the transactions to the open batch, and closes each batch that has
%% `batch_max' transactions.
add_to_batch([], State) ->
    {noreply, State};
add_to_batch(Items, State = #state{batch = Batch, batch_max = Max}) ->
    Size = length(Batch),
    {Added, Rest} = lists:split(min(Max - Size, length(Items)), Items),
    Filled = opened(Size, State#state{batch = lists:reverse(Added, Batch)}),
    case close_or_wait(Size, Size + length(Added), Filled) of
        {noreply, Next} ->
            add_to_batch(Rest, Next);
        Stop ->
            lists:foreach(fun({From, _, _}) -> reply_client(From, {error, process_behind}) end, Rest),
            Stop
    end.

opened(0, State) ->
    State#state{batch_opened = now_us()};
opened(_Size, State) ->
    State.

%% The open batch had `Before' transactions and has `Size' transactions.
%% See "Batch" in the module documentation.
close_or_wait(_Before, Size, State = #state{batch_max = Max}) when Size =:= Max ->
    close_batch(State);
close_or_wait(0, _Size, State = #state{batch_ms = BatchMs}) ->
    case is_idle(State) of
        true ->
            close_batch(State);
        false ->
            Timer = erlang:send_after(BatchMs, self(), close_batch),
            {noreply, State#state{batch_timer = Timer}}
    end;
close_or_wait(_Before, _Size, State) ->
    {noreply, State}.

%% @private
handle_cast({expire, Keys}, State = #state{expired = Expired}) ->
    {noreply, State#state{expired = Keys ++ Expired}};
handle_cast({sample, Storage, Result, Time}, State = #state{rate = Rate}) when Rate =/= undefined ->
    release(State#state{rate = redwall_rate:sample(Storage, Result, Time, Rate)});
handle_cast({storages, Storages}, State = #state{rate = Rate}) when Rate =/= undefined ->
    release(State#state{rate = redwall_rate:storages(Storages, Rate)});
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
%% The timer of a batch can end after the Proxy closed the batch at
%% `batch_max' transactions. The open batch is then empty.
handle_info(close_batch, State = #state{batch = []}) ->
    {noreply, State};
handle_info(close_batch, State) ->
    close_batch(State);
handle_info(release, State) ->
    release(State);
handle_info({push_timeout, LSN}, State = #state{commits = Commits}) ->
    case Commits of
        #{LSN := #commit{left = Left}} when Left > 0 ->
            fail({shutdown, {log, LSN, push_timeout}}, State);
        _Committed ->
            {noreply, State}
    end;
handle_info({'DOWN', Sampler, process, _Pid, _Reason}, State = #state{sampler = Sampler}) ->
    {noreply, start_sampler(State)};
handle_info(Message, State = #state{requests = Requests}) ->
    case gen_server:check_response(Message, Requests, true) of
        {{reply, Reply}, Label, Waiting} ->
            answered(Label, Reply, State#state{requests = Waiting});
        {{error, {Reason, _Process}}, Label, Waiting} ->
            not_answered(Label, Reason, State#state{requests = Waiting});
        _NoRequestOrNoReply ->
            {noreply, State}
    end.

%% The answer to a request. A LogServer answers a confirmation with an
%% error after a Sequencer of a later epoch has locked the LogServer. The
%% epoch of the Proxy has then ended.
answered({confirm, Id}, ok, State = #state{reads = Reads}) ->
    case Reads of
        #{Id := Read = #read{needed = Needed}} when Needed > 0 ->
            Confirmed = Reads#{Id := Read#read{needed = Needed - 1}},
            read_progress(Id, noproc, State#state{reads = Confirmed});
        _AnsweredOrEnoughConfirmations ->
            {noreply, State}
    end;
answered({confirm, _Id}, {error, Reason}, State) ->
    fail({shutdown, {log, read_version, Reason}}, State);
answered({push, LSN}, {ok, _DV}, State) ->
    stored(LSN, State);
answered({push, LSN}, {error, Reason}, State) ->
    fail({shutdown, {log, LSN, Reason}}, State).

%% A LogServer did not answer a request, for the reason `Reason'.
not_answered({confirm, Id}, Reason, State = #state{reads = Reads}) ->
    case Reads of
        #{Id := Read = #read{unreachable = Unreachable}} ->
            Counted = Reads#{Id := Read#read{unreachable = Unreachable + 1}},
            read_progress(Id, Reason, State#state{reads = Counted});
        _Answered ->
            {noreply, State}
    end;
not_answered({push, LSN}, Reason, State) ->
    fail({shutdown, {log, LSN, Reason}}, State).

%% Closes the open batch. The process assigns the commit version, as the
%% Sequencer of the paper does, and checks the transactions for conflicts,
%% as the Resolver does. It then sends the record to the LogServers.
%%
%% The Sequencer assigns no version when too many versions are assigned
%% and not committed. The process then stops.
close_batch(State = #state{batch = OpenBatch, batch_timer = Timer}) ->
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    {Internal, Cleaned} = internal_transaction(State),
    Batch = lists:reverse(OpenBatch) ++ Internal,
    ClosedAt = now_us(),
    Sums = #{
        batches => 1,
        transactions => length(OpenBatch),
        wait_us => ClosedAt - Cleaned#state.batch_opened
    },
    Closed = add_stats(Sums, Cleaned#state{batch = [], batch_timer = undefined}),
    #state{options = Options, last = Last, last_time = LastTime, live = Live} = Closed,
    case redwall_sequencer:next_version(Last, LastTime, ClosedAt, Live, Options) of
        {ok, LSN} ->
            resolve_batch(LSN, Batch, ClosedAt, Closed);
        {error, Reason} ->
            Commits = (Closed#state.commits)#{0 => unassigned_commit(Batch)},
            fail({shutdown, {sequencer, Reason}}, Closed#state{commits = Commits})
    end.

%% The transaction of the process itself for a batch, as a list with one
%% element of the batch or without an element. The transaction clears the
%% records of the idempotency ids that clients do not need (`expire/2').
%% Every `idempotency_clean_ms' it also removes the records of the ids
%% that are older than `idempotency_min_age_ms'
%% (`redwall_idempotency:clean/2'). The transaction has no client, no
%% read and no read version, so the Resolver admits it.
internal_transaction(State = #state{idempotent = false, expired = []}) ->
    {[], State};
internal_transaction(State = #state{expired = Expired}) ->
    {OldRecords, CleanedAt} = clear_old_idempotency_records(State),
    case [{clear, Key} || Key <- Expired] ++ OldRecords of
        [] ->
            {[], State#state{cleaned = CleanedAt}};
        Mutations ->
            {ResolverPart, Entry} = split_transaction(#{mutations => Mutations}),
            Internal = {internal, ResolverPart, Entry},
            {[Internal], State#state{expired = [], cleaned = CleanedAt}}
    end.

%% Returns the mutations that remove the old records, and the time of the
%% last removal.
clear_old_idempotency_records(State) ->
    #state{options = Options, idempotent = Idempotent, cleaned = Cleaned} = State,
    Now = erlang:system_time(millisecond),
    case Idempotent andalso Now - Cleaned >= maps:get(idempotency_clean_ms, Options, 10000) of
        true ->
            MinAgeMs = maps:get(idempotency_min_age_ms, Options, 3600000),
            {redwall_idempotency:clean(Now, MinAgeMs), Now};
        false ->
            {[], Cleaned}
    end.

%% The batch has the commit version `LSN'. The process sends the LSN to
%% the LogServers also when the Resolver admits no transaction.
resolve_batch(LSN, Batch, ClosedAt, State = #state{options = Options, last = Last}) ->
    ResolverParts = [ResolverPart || {_From, ResolverPart, _Entry} <- Batch],
    {Results, History} =
        redwall_resolver:resolve(ResolverParts, LSN, State#state.history, Options),
    ResolvedAt = now_us(),
    {Clients, Entries} = admit_transactions(Batch, Results, LSN, 0, {[], []}),
    Commit = #commit{
        clients = lists:reverse(Clients),
        prev = Last,
        entries = lists:reverse(Entries),
        time = ResolvedAt
    },
    Resolved = State#state{
        last = LSN,
        last_time = ClosedAt,
        history = History,
        commits = (State#state.commits)#{LSN => Commit},
        rate = record_sent(LSN, Entries, ResolvedAt, State),
        charged = 0
    },
    push(LSN, add_stats(#{resolve_us => ResolvedAt - ClosedAt}, Resolved)).

%% The process charged the work of every transaction of the batch. The
%% record has no work of a transaction that the Resolver did not admit.
record_sent(_LSN, _Entries, _Now, #state{rate = undefined}) ->
    undefined;
record_sent(LSN, Entries, Now, #state{rate = Rate, charged = Charged}) ->
    Work = mutations(Entries, 0),
    redwall_rate:sent(LSN, Work, Now, redwall_rate:refund(Charged - Work, Rate)).

%% The number of mutations. An entry that is not a list has no
%% transaction.
mutations([], Count) ->
    Count;
mutations([Entry | Rest], Count) when is_list(Entry) ->
    mutations(Rest, Count + length(Entry));
mutations([_NoTransaction | Rest], Count) ->
    mutations(Rest, Count).

%% Returns the clients and the entries of the batch, each with the last
%% transaction first. `Index' is the index of the first transaction of the
%% list in the batch.
%%
%% The process answers the client of each transaction that the Resolver
%% did not admit. The entry of that transaction has no write.
admit_transactions([], [], _LSN, _Index, Admitted) ->
    Admitted;
admit_transactions([Transaction | Batch], [committed | Results], LSN, Index, Admitted) ->
    {From, _ResolverPart, Entry} = Transaction,
    {Clients, Entries} = Admitted,
    Stamped = set_versionstamps(Entry, LSN, Index),
    WithTransaction = {[{Index, From} | Clients], [Stamped | Entries]},
    admit_transactions(Batch, Results, LSN, Index + 1, WithTransaction);
admit_transactions([Transaction | Batch], [Rejected | Results], LSN, Index, Admitted) ->
    {From, _ResolverPart, _Entry} = Transaction,
    {Clients, Entries} = Admitted,
    ok = reply_client(From, {error, rejection_error(Rejected)}),
    WithoutTransaction = {Clients, [no_transaction | Entries]},
    admit_transactions(Batch, Results, LSN, Index + 1, WithoutTransaction).

%% Replaces each `{set_versionstamp, Key}' of the entry of a committed
%% transaction with a `set' of `{CommitVersion, Index}'.
set_versionstamps(Entry, LSN, Index) when is_list(Entry) ->
    [set_versionstamp(Mutation, LSN, Index) || Mutation <- Entry];
set_versionstamps(Entry, _LSN, _Index) ->
    Entry.

set_versionstamp({set_versionstamp, Key}, LSN, Index) ->
    {set, Key, {LSN, Index}};
set_versionstamp(Mutation, _LSN, _Index) ->
    Mutation.

rejection_error(conflict) ->
    not_committed;
rejection_error(too_old) ->
    transaction_too_old.

%% The batch without a commit version. The process answers its clients
%% when it stops.
unassigned_commit(Batch) ->
    Froms = [From || {From, _ResolverPart, _Entry} <- Batch],
    Entries = [Entry || {_From, _ResolverPart, Entry} <- Batch],
    #commit{clients = lists:enumerate(0, Froms), prev = 0, entries = Entries}.

%% Sends the record to every LogServer of the epoch.
push(LSN, State = #state{logs = Logs, replication = Replication, commits = Commits}) ->
    #{LSN := Commit} = Commits,
    Pids = [{Log, redwall_log:ref(Log)} || Log <- Logs],
    case has_stopped_log(Pids) of
        true ->
            fail({shutdown, {log, LSN, noproc}}, State);
        false ->
            Replicas = redwall_log:replicas(Logs, Replication, LSN),
            Requests = send_pushes(Pids, Replicas, LSN, State, State#state.requests),
            _ = erlang:send_after(State#state.push_timeout_ms, self(), {push_timeout, LSN}),
            Pushed = Commits#{LSN := Commit#commit{left = acks_needed(State)}},
            {noreply, State#state{requests = Requests, commits = Pushed}}
    end.

has_stopped_log([]) ->
    false;
has_stopped_log([{_Log, undefined} | _Rest]) ->
    true;
has_stopped_log([{_Log, _Pid} | Rest]) ->
    has_stopped_log(Rest).

send_pushes([], _Replicas, _LSN, _State, Requests) ->
    Requests;
send_pushes([{Log, Pid} | Rest], Replicas, LSN, State, Requests) ->
    #state{epoch = Epoch, kcv = KCV, commits = #{LSN := Commit}} = State,
    #commit{prev = Prev, entries = Entries} = Commit,
    Body = body_for_log({batch, Entries}, Log, Replicas),
    Push = {push, Epoch, Prev, LSN, KCV, Body},
    Sent = gen_server:send_request(Pid, Push, {push, LSN}, Requests),
    send_pushes(Rest, Replicas, LSN, State, Sent).

%% The number of answers of LogServers that a commit needs. `ack =>
%% replicas' is a planted defect.
acks_needed(#state{ack = all, logs = Logs}) ->
    length(Logs);
acks_needed(#state{ack = replicas, replication = Replication}) ->
    Replication.

%% One LogServer has stored the record `LSN'. When the last one has, the
%% process raises the read version and then answers the clients. A client
%% that starts after an answer therefore gets a read version at or above
%% the LSN.
%%
%% The process can receive an answer for a record that it has finished.
%% This case occurs only with the planted defect `ack => replicas'.
stored(LSN, State = #state{commits = Commits}) ->
    case Commits of
        #{LSN := Commit = #commit{left = 1}} ->
            committed(LSN, Commit, State);
        #{LSN := Commit = #commit{left = Left}} when Left > 1 ->
            {noreply, State#state{commits = Commits#{LSN := Commit#commit{left = Left - 1}}}};
        _Finished ->
            {noreply, State}
    end.

committed(LSN, #commit{clients = Clients, time = Time}, State) ->
    #state{kcv = KCV, commits = Commits} = State,
    Live = live_after_commit(LSN, State),
    ok = reply_committed(LSN, Clients),
    Committed = State#state{
        kcv = max(KCV, LSN),
        live = Live,
        commits = maps:remove(LSN, Commits)
    },
    close_if_idle(add_stats(#{push_us => now_us() - Time}, Committed)).

%% With the planted defect `report => false', the read version does not
%% follow the commits.
live_after_commit(LSN, #state{report = true, live = Live}) ->
    max(Live, LSN);
live_after_commit(_LSN, #state{report = false, live = Live}) ->
    Live.

reply_committed(LSN, Clients) ->
    lists:foreach(fun({Index, From}) -> reply_client(From, {ok, LSN, Index}) end, Clients).

%% Closes the open batch, which has the transactions that arrived while
%% earlier batches were in progress, if the Proxy is idle now.
close_if_idle(State = #state{batch = [_ | _]}) ->
    case is_idle(State) of
        true ->
            close_batch(State);
        false ->
            {noreply, State}
    end;
close_if_idle(State) ->
    {noreply, State}.

%% Starts a confirmation for the clients `Froms': takes the read version,
%% and asks the LogServers whether the epoch is live. The read version is
%% the highest commit version that every LogServer has stored. The process
%% raises it before it answers the client of a commit, so the read version
%% is at or above every commit that was acknowledged before this point.
%%
%% The process sends to a LogServer only if the LogServer runs.
confirm(Froms, State = #state{epoch = Epoch, live = Live, reads = Reads, next_read = Id}) ->
    Pids = confirming_logs(State),
    Running = [Pid || Pid <- Pids, Pid =/= undefined],
    Requests = send_confirms(Running, Epoch, Id, State#state.requests),
    Read = #read{
        from = Froms,
        time = now_us(),
        version = Live,
        needed = confirms_needed(State),
        unreachable = length(Pids) - length(Running)
    },
    Confirming = State#state{
        requests = Requests,
        reads = Reads#{Id => Read},
        next_read = Id + 1,
        read_round = shared_round(Id, State)
    },
    read_progress(Id, noproc, Confirming).

%% With the planted defect `confirm => false', the Proxy asks no LogServer
%% and needs no confirmation.
confirming_logs(#state{confirm = true, logs = Logs}) ->
    [redwall_log:ref(Log) || Log <- Logs];
confirming_logs(#state{confirm = false}) ->
    [].

send_confirms([], _Epoch, _Id, Requests) ->
    Requests;
send_confirms([Pid | Rest], Epoch, Id, Requests) ->
    Sent = gen_server:send_request(Pid, {confirm, Epoch}, {confirm, Id}, Requests),
    send_confirms(Rest, Epoch, Id, Sent).

confirms_needed(#state{confirm = true, replication = Replication}) ->
    Replication;
confirms_needed(#state{confirm = false}) ->
    0.

%% The confirmation that later requests for a read version wait for.
shared_round(Id, #state{read_version_share = true}) ->
    Id;
shared_round(_Id, #state{read_version_share = false}) ->
    undefined.

%% Answers the request for a read version `Id' when the Sequencer and
%% enough LogServers have answered. Stops the Proxy when more than m - k
%% LogServers of the epoch do not run: the epoch cannot be confirmed, and
%% cannot commit. `Reason' is the reason of the last LogServer that the
%% Proxy did not reach.
read_progress(Id, Reason, State = #state{logs = Logs, replication = Replication}) ->
    case State#state.reads of
        #{Id := #read{unreachable = Unreachable}} when Unreachable > length(Logs) - Replication ->
            fail({shutdown, {log, read_version, Reason}}, State);
        #{Id := Read = #read{version = Version, needed = 0}} when Version =/= undefined ->
            answer_read(Id, Read, State);
        _ ->
            {noreply, State}
    end.

answer_read(Id, #read{from = Froms, time = Time, version = Version}, State) ->
    lists:foreach(fun(From) -> gen_server:reply(From, {ok, Version}) end, Froms),
    Sums = #{read_rounds => 1, read_versions => length(Froms), read_us => now_us() - Time},
    Answered = State#state{reads = maps:remove(Id, State#state.reads)},
    confirm_queue(Id, add_stats(Sums, Answered)).

%% The requests that arrived during the confirmation `Id' share the next
%% confirmation.
confirm_queue(Id, State = #state{read_round = Round}) when Round =/= Id ->
    {noreply, State};
confirm_queue(_Id, State = #state{read_queue = []}) ->
    {noreply, State#state{read_round = undefined}};
confirm_queue(_Id, State = #state{read_queue = Queue}) ->
    confirm(lists:reverse(Queue), State#state{read_round = undefined, read_queue = []}).

%% The part of a transaction that the Resolver needs, and the body of the
%% record. A set and a clear of a key are writes of the key for the
%% Resolver. A clear of a range is a write range.
split_transaction(Transaction) when is_map(Transaction) ->
    Sets = [{set, Key, Value} || {Key, Value} <- maps:get(writes, Transaction, [])],
    Mutations = Sets ++ maps:get(mutations, Transaction, []),
    ResolverPart = #{
        read_version => maps:get(read_version, Transaction, 0),
        reads => maps:get(reads, Transaction, []),
        read_ranges => maps:get(read_ranges, Transaction, []),
        writes => written_keys(Mutations, []),
        write_ranges => [{Begin, End} || {clear_range, Begin, End} <- Mutations]
    },
    {ResolverPart, Mutations};
split_transaction(Entry) ->
    {#{read_version => 0, reads => [], writes => []}, Entry}.

written_keys([], Keys) ->
    lists:reverse(Keys);
written_keys([Mutation | Rest], Keys) ->
    case Mutation of
        {set, Key, _Value} ->
            written_keys(Rest, [Key | Keys]);
        {set_versionstamp, Key} ->
            written_keys(Rest, [Key | Keys]);
        {clear, Key} ->
            written_keys(Rest, [Key | Keys]);
        {clear_range, _Begin, _End} ->
            written_keys(Rest, Keys)
    end.

%% Whether the Proxy closes the open batch at once: no earlier batch
%% waits for the Resolver, and fewer than `batch_depth' batches are in
%% progress.
is_idle(#state{batch_idle = Idle, commits = Commits, batch_depth = Depth}) ->
    Idle andalso map_size(Commits) < Depth.

%% The LogServers that replicate a record receive the body. The other
%% LogServers receive an empty body.
body_for_log(Body, Log, Replicas) ->
    case lists:member(Log, Replicas) of
        true ->
            {body, Body};
        false ->
            empty
    end.

%% Answers the client of a transaction. The transaction of the process
%% itself has no client.
reply_client(internal, _Reply) ->
    ok;
reply_client(From, Reply) ->
    gen_server:reply(From, Reply),
    ok.

fail(Reason, State) ->
    {stop, Reason, reply_unknown_result(State)}.

%% Answers every client that waits: the clients of the closed batches, the
%% clients of the open batch, and the clients of the transactions that wait
%% for the limit. The last ones are not committed.
reply_unknown_result(State = #state{commits = Commits, batch = Batch, delayed = Delayed}) ->
    lists:foreach(fun({{From, _, _}, _, _}) -> reply_client(From, {error, process_behind}) end, queue:to_list(Delayed)),
    ok = reply_unknown_result_of_commits(maps:values(Commits)),
    Froms = [From || {From, _ResolverPart, _Entry} <- Batch],
    lists:foreach(fun(From) -> reply_client(From, {error, commit_unknown_result}) end, Froms),
    State#state{commits = #{}, batch = [], delayed = queue:new(), delayed_work = 0}.

reply_unknown_result_of_commits([]) ->
    ok;
reply_unknown_result_of_commits([#commit{clients = Clients} | Rest]) ->
    Froms = [From || {_Index, From} <- Clients],
    lists:foreach(fun(From) -> reply_client(From, {error, commit_unknown_result}) end, Froms),
    reply_unknown_result_of_commits(Rest).

now_us() ->
    erlang:monotonic_time(microsecond).

%% Adds to the sums of `info/1', and keeps the longest single time.
add_stats(Sums, State = #state{stats = Stats}) ->
    Summed = maps:merge_with(fun(_Key, Sum, Added) -> Sum + Added end, Stats, Sums),
    State#state{stats = keep_longest_times(maps:to_list(Sums), Summed)}.

keep_longest_times([], Stats) ->
    Stats;
keep_longest_times([{Key, Value} | Rest], Stats) ->
    case max_key(Key) of
        none ->
            keep_longest_times(Rest, Stats);
        MaxKey ->
            Longest = max(Value, maps:get(MaxKey, Stats, 0)),
            keep_longest_times(Rest, Stats#{MaxKey => Longest})
    end.

max_key(wait_us) ->
    wait_max_us;
max_key(version_us) ->
    version_max_us;
max_key(resolve_us) ->
    resolve_max_us;
max_key(push_us) ->
    push_max_us;
max_key(report_us) ->
    report_max_us;
max_key(read_us) ->
    read_max_us;
max_key(delay_us) ->
    delay_max_us;
max_key(_Count) ->
    none.
