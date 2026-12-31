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
%%   batches, sends the records to the members, and gives read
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
%% <li>The process raises the read version when the members have stored
%%   a record, before it answers the client. No report to another process
%%   is needed.</li>
%% <li>A commit has one round trip between nodes, to the members.</li>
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
%%   member of the epoch has stored.</li>
%% <li>It asks every member of the epoch that runs whether the epoch is
%%   live (`redwall_storage_log:confirm/2').</li>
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
%% The process answers the client when every member of the epoch has
%% answered. FoundationDB waits for k LogServers, where k is the
%% replication degree (`getLiveCommittedVersion' in
%% `fdbserver/GrvProxyServer.actor.cpp' and `confirmEpochLive' in
%% `fdbserver/TagPartitionedLogSystem.actor.cpp'). In redwall, every
%% member has every record, so k is the number of members. The paper
%% does not state the rule.
%%
%% The confirmation gives this guarantee: the read version is at or above
%% the commit version of every transaction that was acknowledged before
%% the client asked, in any epoch. The reason has three parts, for a Proxy
%% of epoch `E':
%%
%% <ul>
%% <li>A recovery needs the answer of at least one member of epoch `E'
%%   to its lock. That member has confirmed, because every member
%%   has. It answered the lock after its
%%   confirmation, and so after the client asked. A commit of a later
%%   epoch is therefore acknowledged after the client asked.</li>
%% <li>A commit of epoch `E' that was acknowledged before the client asked
%%   raised the read version of the process before the process took
%%   it.</li>
%% <li>A commit of an earlier epoch has a commit version below the first
%%   commit version of epoch `E'.</li>
%% </ul>
%%
%% If a member answers that it is stopped, does not run, or does not
%% answer in `push_timeout_ms', the epoch has ended or cannot commit, and
%% the Proxy stops. The ClusterController then recruits a new epoch.
%%
%% == Batch ==
%%
%% The Proxy collects the transactions that arrive in a short time into
%% one batch. A batch has one commit version and is one log record (paper,
%% section 2.4.1). The Proxy closes a batch in three cases:
%%
%% <ul>
%% <li>Fewer than `batch_depth' earlier batches are in progress, and none
%%   of them waits for the Resolver. The default of `batch_depth' is 4. A
%%   transaction that arrives at an idle Proxy is then a batch of its
%%   own, and does not wait for a timer. While `batch_depth' batches are
%%   in progress, the transactions that arrive form the next batch, and
%%   the Proxy closes that batch when the members have stored one of
%%   the earlier batches. The option `batch_idle => false' removes this case.</li>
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
%% <li>The process puts the versionstamp of each transaction in its
%%   versionstamped keys and values ({@link redwall_versionstamp}). The
%%   versionstamp is the LSN and the index of the transaction in the
%%   batch. The next step therefore has the final keys.</li>
%% <li>The process checks the read version, the read keys, the read ranges
%%   and the write keys of each transaction of the batch
%%   (`redwall_resolver:resolve/4'). For a transaction with the result
%%   `conflict' or `too_old', the process answers the client with
%%   `{error, not_committed}' or `{error, transaction_too_old}'.</li>
%% <li>The process sends a record to every member of the epoch, with
%%   the LSN, the previous LSN and its Known Committed Version (KCV). The
%%   body is `{batch, Entries}', with one entry for each transaction of
%%   the batch in the order of the batch. The entry of an admitted
%%   transaction has the mutations of the transaction: sets of keys,
%%   clears of keys, clears of key ranges and atomic operations. The entry of another
%%   transaction is `no_transaction'.</li>
%% <li>When every member of the epoch has answered, the process raises
%%   its KCV and its read version to the LSN.</li>
%% <li>The process then answers the client of each admitted transaction
%%   with `{ok, LSN}'.</li>
%% </ol>
%%
%% The process also sends the record when no transaction of the batch is
%% admitted. A member stores a record only after the record with the
%% previous LSN, so every assigned LSN must reach the members.
%%
%% The last two steps give the order that a read version needs: the read
%% version is at or above an LSN before any client knows that the LSN is
%% committed. A client that starts after an answer therefore gets a read
%% version at or above that LSN.
%%
%% The process waits for every member. A recovery computes the Recovery
%% Version as the minimum of the versions of the members that
%% answer. The config `RecoveryAckEarly' of the model shows that a process
%% that waits for all members except one lets a recovery discard an
%% acknowledged record.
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
%% If a member answers with an error, or is not alive, the process
%% cannot know whether a later recovery keeps the record. The process
%% answers `{error, commit_unknown_result}' to every client that waits,
%% and stops. A member answers with an error after the process of a
%% later epoch has locked it, so the process of an ended epoch stops at
%% its next commit.
%%
%% If a member has not answered a record `push_timeout_ms'
%% milliseconds after the process sent it, the process stops in the same
%% way, with the reason `{shutdown, {member, LSN, push_timeout}}'. The default
%% is 500 ms. A member stores a record only after the record with the
%% previous LSN. A member that did not receive one record, or that
%% does not answer, therefore stops every later commit of the epoch. The
%% ClusterController then recruits a new epoch, and the recovery decides
%% which records the database keeps. FoundationDB ends a generation in
%% the same way when its failure monitor finds that a TLog does not
%% answer. Erlang distribution loses a message only with its connection,
%% and the monitor of the request then ends the epoch. The time limit
%% ends the epoch when the member runs and does not answer.
%%
%% `commit/2' also returns `{error, commit_unknown_result}' when the
%% process does not answer in time or is not alive.
%%
%% == Changes of the members ==
%%
%% The process can add a StorageServer to the members of its epoch
%% (`add_member/3') and remove one (`remove_member/3') without a recovery.
%% Commits continue during a change. `formal/Recovery.tla' models the changes with
%% `StartAdd', `SendAdd', `AbortAdd', `StartRemove', `WriteMembers' and
%% `EndChange'. This part is not in the paper.
%%
%% The rule is: while the coordinated state can have one of two sets of members,
%% every acknowledged record is on every member of both sets.
%%
%% An addition has these steps:
%%
%% <ol>
%% <li>The process asks the StorageServer to join the running epoch
%%   (`redwall_storage_log', "Join of a running epoch"). The StorageServer
%%   answers with its version.</li>
%% <li>The process sends the records in progress above that version, and every
%%   later record, to the StorageServer. From now on a commit and a read version
%%   need the answer of the StorageServer. The StorageServer reads the records
%%   in between from another member.</li>
%% <li>When the StorageServer has every acknowledged record, the process writes
%%   the larger set to the coordinated state (`redwall_cstate:members/6').</li>
%% </ol>
%%
%% If the StorageServer fails, or does not have the records after half of
%% `push_timeout_ms', the process abandons the addition before step 3. The epoch
%% continues without the StorageServer. After the start of step 3 the
%% StorageServer is a member, and its failure ends the epoch.
%%
%% A removal has these steps:
%%
%% <ol>
%% <li>The process asks the other members whether the epoch is live. A member that
%%   has stopped could otherwise be the only member of the smaller set. If a
%%   member does not answer, the epoch ends, as for a commit.</li>
%% <li>The process writes the smaller set to the coordinated state. A commit
%%   still needs the answer of the StorageServer.</li>
%% <li>After the answer of the coordinated state, the process waits for the
%%   StorageServer no longer. The StorageServer can then stop.</li>
%% </ol>
%%
%% The process does not remove the last member. It makes one change at a time. A
%% write without an answer can have changed the coordinated state, so the process
%% repeats the write until it has an answer, and keeps the members of both
%% sets in that time. If the coordinated state refuses the write, another recovery
%% has started. The process then keeps the members of both sets and makes no further
%% change.
%%
%% == Departures from the paper ==
%%
%% <ul>
%% <li>The Sequencer, the Resolver and the Proxy are one process. See "One
%%   process" above.</li>
%% <li>The time of a batch is fixed, and a batch has no limit in bytes.
%%   The time of a batch of FoundationDB changes with the load.</li>
%% <li>Every member receives the body of each record. FoundationDB
%%   chooses the LogServers from the tags of the record.</li>
%% <li>The process commits and gives read versions. FoundationDB has
%%   CommitProxies and GrvProxies.</li>
%% </ul>
-module(redwall_epoch).

-behaviour(gen_server).

-include("redwall_eta.hrl").

-export([start/1, start_link/1, stop/1, recovered/1, recovered/2]).
-export([commit/2, commit/3, commit_with_index/3, read_version/1, read_version/2]).
-export([commit_request/2, read_version_request/1]).
-export([add_member/3, remove_member/3]).
-export([info/1, reset_stats/1]).
-export([expire/2]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2]).

-export_type([options/0]).

-export_type([transaction/0, mutation/0]).

-type version() :: redwall_cstate:version().

%% `ack => early' plants a defect for the simulation: the Proxy answers the
%% client when all members except one have answered. The config
%% `RecoveryAckEarly' of the model has the same defect. The default is
%% `all'.
%%
%% `report => false' plants a second defect: the process answers the
%% client and does not raise its read version. The read version then does
%% not follow the commits.
%%
%% `confirm => false' plants a third defect: the Proxy gives a read version
%% without the confirmation that the epoch is live.
%%
%% `stamp_index => false' plants a fourth defect: each versionstamp has the
%% index 0, so two transactions of one batch have one versionstamp.
%%
%% `member_change' plants a defect of the changes of the members. With
%% `early_remove', the process waits for a removed member no longer before the
%% coordinated state has the smaller set. With `late_add', the process
%% waits for an added member only after the coordinated state has the
%% larger set. With `missing_records', the process does not compare the version
%% of an added member with the acknowledged records.
%%
%% The options of {@link redwall_recovery}, of
%% {@link redwall_sequencer:defaults/1} and of
%% {@link redwall_resolver:resolve/4} are options of the process too.
-type options() :: #{
    coordinators := redwall_cstate:servers(),
    candidates := [pid()],
    _ => _,
    ack => all | early,
    report => boolean(),
    confirm => boolean(),
    stamp_index => boolean(),
    member_change => correct | early_remove | late_add | missing_records,
    %% The time of a batch in milliseconds, and the highest number of
    %% transactions in a batch.
    batch_ms => non_neg_integer(),
    batch_max => pos_integer(),
    %% Whether the Proxy closes a batch at once when fewer than
    %% `batch_depth' batches are in progress. The defaults are `true' and
    %% 4.
    batch_idle => boolean(),
    batch_depth => pos_integer(),
    %% Whether the requests for a read version that arrive during a
    %% confirmation share the next confirmation. The default is `true'.
    read_version_share => boolean(),
    %% The time in milliseconds that the process waits for every
    %% member to answer a record, or to confirm a read version, before
    %% it stops. The default is 500. See "Failure".
    push_timeout_ms => pos_integer()
}.

-type commit_error() ::
    not_committed | transaction_too_old | commit_unknown_result.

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
%% has assigned the commit version, so a member and a StorageServer
%% receive a `set'. FoundationDB has the mutation
%% `SetVersionstampedValue' for this.
%% `{atomic, Key, Op, Param}' is an atomic operation ({@link redwall_atomic}).
%% The StorageServer computes the value when it applies the mutation.
%% `{set_versionstamped, Key, Value}' has two templates of
%% {@link redwall_versionstamp}. The process of the epoch replaces it with a
%% `set', as for `set_versionstamp'.
-type mutation() ::
    {set, term(), term()}
    | {clear, term()}
    | {clear_range, term(), term()}
    | {atomic, term(), redwall_atomic:op(), redwall_atomic:param()}
    | {set_versionstamp, term()}
    | {set_versionstamped, redwall_versionstamp:template(), redwall_versionstamp:template()}.

%% The simulation reads these fields of the state for trace validation.
%% See `dst/redwall_dst_trace.erl'. Trace validation also reads the field
%% `prev' of a `commit' record and the fields `version' and `needed' of a
%% `read' record by their positions, so the order of the fields of the two
%% records is fixed.
-eta_observe({state, [epoch, last, live, kcv, members, change, commits, reads, next_read, stats]}).

%% A batch that the Proxy has closed and has not finished.
-record(commit, {
    %% The clients that the Proxy has not answered, each with the index of
    %% its transaction in the batch.
    clients :: [{non_neg_integer(), gen_server:from() | internal}],
    prev :: version(),
    %% The entries of the batch, in the order of the batch.
    entries :: [term()],
    %% The members that have not answered.
    left = [] :: [pid()],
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
    %% The members whose confirmation the Proxy still needs.
    needed :: [pid()],
    %% The timer of `push_timeout_ms'.
    timer :: reference()
}).

%% A change of the members in progress. See "Changes of the members".
-type change() :: #{
    kind := add | remove,
    storage := pid(),
    callers := [gen_server:from()],
    %% The other members that have not answered before a removal.
    unconfirmed := [pid()],
    %% The time limit of the steps before the write.
    timer := reference() | undefined,
    %% The version of an added StorageServer, as far as the process knows it.
    stored := version() | undefined,
    %% The set of members that the process writes to the coordinated state, or
    %% `undefined' before the write.
    target := [pid()] | undefined,
    %% The monitor of the process that writes, or `refused' after the
    %% coordinated state has refused the write.
    writer := reference() | undefined | refused
}.

-record(state, {
    options :: map(),
    %% The result of the recovery, for `recovered/2'.
    recovered :: redwall_recovery:result() | undefined,
    %% The state of the Sequencer: the last commit version, the time of
    %% its assignment in microseconds, and the read version, which is the
    %% highest commit version that every member has stored.
    last = 0 :: version(),
    last_time = 0 :: integer(),
    live = 0 :: version(),
    %% The state of the Resolver.
    history :: redwall_resolver:history() | undefined,
    epoch :: redwall_cstate:epoch() | undefined,
    %% The members that a commit waits for. During a change, the list has the
    %% members of both sets.
    members = [] :: [pid()],
    %% The change in progress, and the number of the last change.
    change :: change() | undefined,
    changes = 0 :: non_neg_integer(),
    member_change = correct :: correct | early_remove | late_add | missing_records,
    ack = all :: all | early,
    report = true :: boolean(),
    confirm = true :: boolean(),
    kcv = 0 :: version(),
    %% The requests without an answer. The label of a request is
    %% `{push, LSN, Member}', `{confirm, Id, Member}', `{add, Storage}' or
    %% `{remove, Storage, Member}'.
    %% `Id' is the number of a request for a read version.
    requests :: gen_server:request_id_collection(),
    commits = #{} :: #{version() => #commit{}},
    batch_ms = 1 :: non_neg_integer(),
    batch_max = 1000 :: pos_integer(),
    push_timeout_ms = 500 :: pos_integer(),
    %% The open batch: the client, the part for the Resolver and the entry
    %% of each transaction, with the last transaction first.
    batch = [] :: [item()],
    batch_timer :: reference() | undefined,
    batch_idle = true :: boolean(),
    batch_depth = 4 :: pos_integer(),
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
    next_read = 1 :: pos_integer()
}).

-define(TIMEOUT_MS, 5000).
-define(RECOVERY_TIMEOUT_MS, 10000).
-define(CSTATE_TIMEOUT_MS, 1000).
%% The time after which the process asks an added StorageServer again for its
%% version, and the time after which it repeats a write of the members.
-define(ASK_MS, 10).
-define(WRITE_AGAIN_MS, 100).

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
%% member of the epoch has stored the record, and that no recovery
%% discards it. The other results are:
%%
%% <ul>
%% <li>`{error, not_committed}': a transaction that committed after the
%%   read version wrote a key that this transaction read.</li>
%% <li>`{error, transaction_too_old}': the read version is below the MVCC
%%   window.</li>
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
%% (`resolve_us'), for the members (`push_us'), for the report to the
%% Sequencer (`report_us'), and for the confirmations (`read_us'). For each
%% time, `stats' also has the longest single time, for example
%% `resolve_max_us'.
-spec info(gen_server:server_ref()) ->
    #{
        epoch := redwall_cstate:epoch(),
        members := [pid()],
        kcv := version(),
        waiting := non_neg_integer(),
        stats := #{atom() => non_neg_integer()}
    }.
info(Proxy) ->
    gen_server:call(Proxy, info).

%% @doc Adds the StorageServer `Storage' to the members of the epoch. The
%% StorageServer must be a follower with a record of the epoch. The result has
%% the members of the epoch. The result is `{ok, Members}' also if `Storage' is a
%% member. The errors are:
%%
%% <ul>
%% <li>`{error, busy}': another change is in progress.</li>
%% <li>`{error, superseded}': another recovery has started.</li>
%% <li>`{error, {not_added, Reason}}': the process has abandoned the addition.</li>
%% </ul>
%%
%% The function exits if the process does not answer in `Timeout'. The
%% change can then continue. See "Changes of the members".
-spec add_member(gen_server:server_ref(), pid(), timeout()) -> {ok, [pid()]} | {error, term()}.
add_member(Proxy, Storage, Timeout) ->
    gen_server:call(Proxy, {add_member, Storage}, Timeout).

%% @doc Removes the StorageServer `Storage' from the members of the epoch. After
%% the result `{ok, Members}', the epoch does not need the StorageServer. The
%% result is `{ok, Members}' also if `Storage' is not a member. The errors are
%% `{error, busy}' and `{error, superseded}', as for `add_member/3', and
%% `{error, last_member}'.
-spec remove_member(gen_server:server_ref(), pid(), timeout()) ->
    {ok, [pid()]} | {error, term()}.
remove_member(Proxy, Storage, Timeout) ->
    gen_server:call(Proxy, {remove_member, Storage}, Timeout).

%% @doc Sets the sums of `info/1' to 0.
-spec reset_stats(gen_server:server_ref()) -> ok.
reset_stats(Proxy) ->
    gen_server:call(Proxy, reset_stats).

%% @equiv recovered(Proxy, 10000)
-spec recovered(gen_server:server_ref()) -> {ok, redwall_recovery:result()}.
recovered(Proxy) ->
    recovered(Proxy, ?RECOVERY_TIMEOUT_MS).

%% @doc Returns the result of the recovery: the epoch, the log system, the
%% Recovery Version, and the first commit
%% version of the epoch (`recovery_transaction_version'). The call waits
%% for the end of the recovery. It exits if the recovery fails.
-spec recovered(gen_server:server_ref(), timeout()) -> {ok, redwall_recovery:result()}.
recovered(Proxy, Timeout) ->
    gen_server:call(Proxy, recovered, Timeout).

%% @private
init(Options0) ->
    Options = maps:merge(#{owner => make_ref()}, Options0),
    State = #state{
        options = Options,
        member_change = maps:get(member_change, Options, correct),
        ack = maps:get(ack, Options, all),
        report = maps:get(report, Options, true),
        confirm = maps:get(confirm, Options, true),
        batch_ms = maps:get(batch_ms, Options, 1),
        batch_max = maps:get(batch_max, Options, 1000),
        push_timeout_ms = maps:get(push_timeout_ms, Options, 500),
        batch_idle = maps:get(batch_idle, Options, true),
        batch_depth = maps:get(batch_depth, Options, 4),
        read_version_share = maps:get(read_version_share, Options, true),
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
        {noreply, start_epoch(Recovered, First, State)}
    else
        {error, Reason} ->
            {stop, {shutdown, {recovery, Reason}}, State}
    end.

%% Commits the recovery transaction: the record `First' with the Recovery
%% Version as its previous LSN. The KCV of the record is the Recovery
%% Version.
recovery_transaction(Recovered, First) ->
    #{log_system := #{members := Members}} = Recovered,
    try
        push_recovery_transaction(Members, Recovered, First)
    catch
        exit:{Reason, {_Module, call, _Arguments}} ->
            {error, {recovery_transaction, Reason}};
        exit:Reason ->
            {error, {recovery_transaction, Reason}};
        error:Reason ->
            {error, {recovery_transaction, Reason}}
    end.

push_recovery_transaction([], _Recovered, _First) ->
    ok;
push_recovery_transaction([Member | Rest], Recovered, First) ->
    #{epoch := Epoch, recovery_version := RecoveryVersion} = Recovered,
    Push = {push, Epoch, RecoveryVersion, First, RecoveryVersion, recovery_transaction},
    {ok, _LSN} = gen_server:call(Member, Push, ?RECOVERY_TIMEOUT_MS),
    push_recovery_transaction(Rest, Recovered, First).

%% The history of the Resolver has no transaction. The recovery
%% transaction gives the history the first version of the epoch, so a
%% transaction with a read version of the previous epoch is too old.
%%
%% The process starts with the Recovery Version as its KCV. No later recovery
%% discards a record at or below it.
start_epoch(Recovered, First, State = #state{options = Options}) ->
    #{
        epoch := Epoch,
        recovery_version := RecoveryVersion,
        log_system := #{members := Members}
    } = Recovered,
    #{mvcc_window := Window} = redwall_sequencer:defaults(Options),
    RecoveryTransaction = #{read_version => 0, reads => [], writes => []},
    {committed, History} =
        redwall_resolver:check(RecoveryTransaction, First, redwall_resolver:new(Window)),
    State#state{
        recovered = Recovered#{recovery_transaction_version => First},
        epoch = Epoch,
        members = Members,
        kcv = RecoveryVersion,
        last = First,
        last_time = now_us(),
        live = First,
        history = History
    }.

%% @private
handle_call({commit, Transaction}, From, State) ->
    {ResolverPart, Entry} = split_transaction(Transaction),
    Idempotent = State#state.idempotent orelse is_idempotent(Transaction),
    add_to_batch({From, ResolverPart, Entry}, State#state{idempotent = Idempotent});
handle_call(read_version, From, State = #state{read_round = undefined}) ->
    confirm([From], State);
handle_call(read_version, From, State = #state{read_queue = Queue}) ->
    {noreply, State#state{read_queue = [From | Queue]}};
handle_call(reset_stats, _From, State) ->
    {reply, ok, State#state{stats = #{}}};
handle_call(recovered, _From, State = #state{recovered = Recovered}) ->
    {reply, {ok, Recovered}, State};
handle_call({add_member, Storage}, From, State) ->
    start_add(Storage, From, State);
handle_call({remove_member, Storage}, From, State) ->
    start_remove(Storage, From, State);
handle_call(info, _From, State = #state{epoch = Epoch, kcv = KCV, commits = Commits}) ->
    Info = #{
        epoch => Epoch,
        members => State#state.members,
        kcv => KCV,
        waiting => map_size(Commits),
        stats => State#state.stats
    },
    {reply, Info, State}.

is_idempotent(Transaction) when is_map(Transaction) ->
    maps:get(idempotent, Transaction, false);
is_idempotent(_Entry) ->
    false.

%% Adds a transaction to the open batch.
add_to_batch(Item, State = #state{batch = Batch}) ->
    Size = length(Batch),
    close_or_wait(Size, Size + 1, opened(Size, State#state{batch = [Item | Batch]})).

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
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
%% The timer of a batch can end after the Proxy closed the batch at
%% `batch_max' transactions. The open batch is then empty.
handle_info(close_batch, State = #state{batch = []}) ->
    {noreply, State};
handle_info(close_batch, State) ->
    close_batch(State);
handle_info({push_timeout, LSN}, State = #state{commits = Commits}) ->
    case Commits of
        #{LSN := #commit{left = Left}} ->
            members_silent(Left, {member, LSN, push_timeout}, State);
        _Committed ->
            {noreply, State}
    end;
handle_info({confirm_timeout, Id}, State = #state{reads = Reads}) when is_map_key(Id, Reads) ->
    #{Id := #read{needed = Needed}} = Reads,
    members_silent(Needed, {member, read_version, confirm_timeout}, State);
handle_info({confirm_timeout, _Id}, State) ->
    {noreply, State};
handle_info({timeout, Timer, change_members}, State = #state{change = Change}) ->
    case Change of
        #{kind := add, timer := Timer, target := undefined} ->
            abandon_add(timeout, State);
        #{kind := remove, timer := Timer, target := undefined} ->
            fail({shutdown, {member, change_members, confirm_timeout}}, State);
        _WrittenOrOtherChange ->
            {noreply, State}
    end;
handle_info({ask_version, Storage}, State) ->
    {noreply, ask_version(Storage, State)};
handle_info(write_members, State = #state{change = #{target := [_ | _], writer := undefined}}) ->
    {noreply, write_members(State)};
handle_info(write_members, State) ->
    {noreply, State};
handle_info(
    {'DOWN', Writer, process, _Pid, Reason}, State = #state{change = #{writer := Writer}}
) ->
    members_written(Reason, State);
handle_info(Message, State = #state{requests = Requests}) ->
    case gen_server:check_response(Message, Requests, true) of
        {{reply, Reply}, Label, Waiting} ->
            answered(Label, Reply, State#state{requests = Waiting});
        {{error, {Reason, _Process}}, Label, Waiting} ->
            not_answered(Label, Reason, State#state{requests = Waiting});
        _NoRequestOrNoReply ->
            {noreply, State}
    end.

%% The answer to a request. A member answers a confirmation with an
%% error after a Sequencer of a later epoch has locked the member. The
%% epoch of the Proxy has then ended.
answered({confirm, Id, Member}, ok, State = #state{reads = Reads}) ->
    case Reads of
        #{Id := Read = #read{needed = Needed}} ->
            Confirmed = Reads#{Id := Read#read{needed = lists:delete(Member, Needed)}},
            read_progress(Id, State#state{reads = Confirmed});
        _AnsweredWithoutTheMember ->
            {noreply, State}
    end;
answered({push, LSN, Member}, {ok, _DV}, State) ->
    stored(LSN, Member, State);
answered({add, Storage}, {ok, Version}, State) ->
    joined(Storage, Version, State);
answered({remove, Storage, Member}, ok, State) ->
    {noreply, confirmed(Storage, Member, State)};
answered(Label, {error, Reason}, State) ->
    not_answered(Label, Reason, State).

%% A member did not answer a request, or answered with an error, for the reason
%% `Reason'.
not_answered({confirm, _Id, Member}, Reason, State) ->
    member_failed(Member, {member, read_version, Reason}, State);
not_answered({push, LSN, Member}, Reason, State) ->
    member_failed(Member, {member, LSN, Reason}, State);
not_answered({remove, _Storage, Member}, Reason, State) ->
    member_failed(Member, {member, change_members, Reason}, State);
not_answered({add, Storage}, Reason, State = #state{change = Change}) ->
    case Change of
        #{kind := add, storage := Storage, target := undefined} -> abandon_add(Reason, State);
        _WrittenOrOtherChange -> {noreply, State}
    end.

%% The epoch cannot continue without a member, with two exceptions. The process
%% abandons the addition of a StorageServer that the coordinated state cannot
%% have. The process ignores the error of a StorageServer that it removes: the
%% StorageServer can have read the smaller set from the coordinated state
%% before the process has the answer of the coordinated state. If the write has no
%% result, `push_timeout_ms' ends the epoch.
member_failed(Member, Reason, State = #state{members = Members, change = Change}) ->
    case Change of
        #{kind := add, storage := Member, target := undefined} ->
            abandon_add(Reason, State);
        #{kind := remove, storage := Member, target := [_ | _]} ->
            {noreply, State};
        _ ->
            case lists:member(Member, Members) of
                true -> fail({shutdown, Reason}, State);
                false -> {noreply, State}
            end
    end.

%% The members `Silent' have not answered in `push_timeout_ms'.
members_silent([Storage], Reason, State = #state{change = #{kind := add, storage := Storage, target := undefined}}) ->
    abandon_add(Reason, State);
members_silent(_Silent, Reason, State) ->
    fail({shutdown, Reason}, State).

%% Starts the addition of a StorageServer. See "Changes of the members" in the
%% module documentation.
start_add(Storage, From, State = #state{change = undefined, members = Members}) ->
    case lists:member(Storage, Members) of
        true ->
            {reply, {ok, Members}, State};
        false ->
            Timer = erlang:start_timer(State#state.push_timeout_ms div 2, self(), change_members),
            Change = #{
                kind => add,
                storage => Storage,
                callers => [From],
                unconfirmed => [],
                timer => Timer,
                stored => undefined,
                target => undefined,
                writer => undefined
            },
            {noreply, ask_version(Storage, State#state{change = Change})}
    end;
start_add(Storage, From, State) ->
    join_change(add, Storage, From, State).

start_remove(Storage, From, State = #state{change = undefined, members = Members}) ->
    case {lists:member(Storage, Members), lists:delete(Storage, Members)} of
        {false, _} ->
            {reply, {ok, Members}, State};
        {true, []} ->
            {reply, {error, last_member}, State};
        {true, Others} ->
            Timer = erlang:start_timer(State#state.push_timeout_ms, self(), change_members),
            Change = #{
                kind => remove,
                storage => Storage,
                callers => [From],
                unconfirmed => Others,
                timer => Timer,
                stored => undefined,
                target => undefined,
                writer => undefined
            },
            Requests = lists:foldl(
                fun(Member, Acc) ->
                    Label = {remove, Storage, Member},
                    gen_server:send_request(Member, {confirm, State#state.epoch}, Label, Acc)
                end,
                State#state.requests,
                Others
            ),
            {noreply, State#state{change = Change, requests = Requests}}
    end;
start_remove(Storage, From, State) ->
    join_change(remove, Storage, From, State).

%% The process writes the smaller set of members when every other member has
%% confirmed that the epoch is live.
confirmed(Storage, Member, State = #state{change = Change, members = Members}) ->
    case Change of
        #{kind := remove, storage := Storage, target := undefined, unconfirmed := Unconfirmed} ->
            case lists:delete(Member, Unconfirmed) of
                [] ->
                    Target = lists:delete(Storage, Members),
                    Written = Change#{unconfirmed := [], target := Target},
                    removing(write_members(State#state{change = Written}));
                Left ->
                    State#state{change = Change#{unconfirmed := Left}}
            end;
        _WrittenOrOtherChange ->
            State
    end.

%% With the planted defect `early_remove', the process waits for the
%% StorageServer no longer.
removing(State = #state{member_change = early_remove, change = #{storage := Storage}}) ->
    {noreply, Dropped} = drop_member(Storage, State),
    Dropped;
removing(State) ->
    State.

%% A request during a change. A second request for the same change waits for the
%% end of the change: the answer to the first request can be lost.
join_change(Kind, Storage, From, State = #state{change = Change}) ->
    case Change of
        #{writer := refused} ->
            {reply, {error, superseded}, State};
        #{kind := Kind, storage := Storage, callers := Callers} ->
            {noreply, State#state{change = Change#{callers := [From | Callers]}}};
        _OtherChange ->
            {reply, {error, busy}, State}
    end.

%% Asks the added StorageServer to join the epoch, and for its version.
ask_version(Storage, State = #state{change = #{kind := add, storage := Storage, target := undefined}}) ->
    #state{epoch = Epoch, requests = Requests, recovered = Recovered} = State,
    #{recovery_transaction_version := First} = Recovered,
    Request = {join_running, Epoch, First},
    State#state{requests = gen_server:send_request(Storage, Request, {add, Storage}, Requests)};
ask_version(_Storage, State) ->
    State.

%% The added StorageServer has joined the epoch and has the version `Version'. The
%% version of a StorageServer in an epoch does not become lower, so an answer that
%% arrives late is a lower bound.
joined(Storage, Version, State = #state{change = Change}) ->
    case Change of
        #{kind := add, storage := Storage, target := undefined, stored := undefined} ->
            Added = start_pushes(Storage, Version, State),
            {noreply, ask_again(write_if_complete(Added#state{change = Change#{stored := Version}}))};
        #{kind := add, storage := Storage, target := undefined, stored := Stored} ->
            Known = State#state{change = Change#{stored := max(Stored, Version)}},
            {noreply, ask_again(write_if_complete(Known))};
        _WrittenOrOtherChange ->
            {noreply, State}
    end.

%% Without a commit in progress, no answer to a record gives the version of the
%% StorageServer.
ask_again(State = #state{change = #{storage := Storage, target := undefined}}) ->
    _ = erlang:send_after(?ASK_MS, self(), {ask_version, Storage}),
    State;
ask_again(State) ->
    State.

%% The added StorageServer receives the records in progress above its version,
%% and confirms the reads in progress.
start_pushes(_Storage, _Version, State = #state{member_change = late_add}) ->
    State;
start_pushes(Storage, Version, State0 = #state{members = Members, commits = Commits, reads = Reads}) ->
    LSNs = lists:sort([LSN || LSN <- maps:keys(Commits), LSN > Version]),
    Waiting = maps:map(
        fun
            (LSN, Commit = #commit{left = Left}) when LSN > Version ->
                Commit#commit{left = Left ++ [Storage]};
            (_LSN, Commit) ->
                Commit
        end,
        Commits
    ),
    State = State0#state{members = Members ++ [Storage], commits = Waiting},
    Pushed = lists:foldl(
        fun(LSN, Requests) -> send_pushes([Storage], LSN, State, Requests) end,
        State#state.requests,
        LSNs
    ),
    Confirming = maps:map(
        fun(_Id, Read = #read{needed = Needed}) -> Read#read{needed = Needed ++ [Storage]} end,
        Reads
    ),
    Asked = lists:foldl(
        fun(Id, Requests) -> send_confirms([Storage], State#state.epoch, Id, Requests) end,
        Pushed,
        lists:sort(maps:keys(Reads))
    ),
    State#state{requests = Asked, reads = Confirming}.

%% Writes the larger set of members when the added StorageServer has every
%% acknowledged record. A record that the process acknowledges later has the answer
%% of the StorageServer.
write_if_complete(
    State = #state{
        change = Change = #{kind := add, storage := Storage, target := undefined, stored := Stored},
        members = Members,
        kcv = KCV,
        member_change = Defect
    }
) when is_integer(Stored), (Stored >= KCV orelse Defect =:= missing_records) ->
    write_members(State#state{change = Change#{target := lists:delete(Storage, Members) ++ [Storage]}});
write_if_complete(State) ->
    State.

%% Starts a process that writes the members to the coordinated state.
write_members(State = #state{change = Change = #{target := Target}}) ->
    #state{options = Options, epoch = Epoch, changes = Last} = State,
    #{coordinators := Coordinators, owner := Owner} = Options,
    Timeout = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
    {_Pid, Writer} = spawn_monitor(fun() ->
        exit({members, redwall_cstate:members(Coordinators, Epoch, Owner, Last + 1, Target, Timeout)})
    end),
    State#state{change = Change#{writer := Writer}}.

%% The write has ended. A write without an answer can have changed the coordinated
%% state, so the process repeats it.
members_written({members, ok}, State) ->
    end_change(State);
members_written({members, {error, {Kind, _Actual}}}, State) when Kind =:= count; Kind =:= change ->
    write_refused(State);
members_written({members, {error, badarg}}, State) ->
    write_refused(State);
members_written(_NoAnswer, State = #state{change = Change}) ->
    _ = erlang:send_after(?WRITE_AGAIN_MS, self(), write_members),
    {noreply, State#state{change = Change#{writer := undefined}}}.

write_refused(State = #state{change = Change}) ->
    ok = reply_change({error, superseded}, State),
    {noreply, State#state{change = Change#{writer := refused, callers := []}}}.

%% The coordinated state has the new set of members. The StorageServer reads the
%% coordinated state soon after the message `read_cstate'.
end_change(State = #state{change = #{storage := Storage, target := Target, kind := Kind}, changes = Last}) ->
    ok = reply_change({ok, Target}, State),
    ok = gen_server:cast(Storage, read_cstate),
    Changed = State#state{change = undefined, changes = Last + 1, members = Target},
    case Kind of
        add -> {noreply, Changed};
        remove -> drop_member(Storage, Changed)
    end.

%% Ends an addition that the coordinated state cannot have.
abandon_add(Reason, State = #state{change = #{storage := Storage}}) ->
    ok = reply_change({error, {not_added, Reason}}, State),
    drop_member(Storage, State#state{change = undefined}).

reply_change(Reply, #state{change = #{callers := Callers, timer := Timer}}) ->
    _ = is_reference(Timer) andalso erlang:cancel_timer(Timer),
    lists:foreach(fun(From) -> gen_server:reply(From, Reply) end, Callers).

%% The commits and the reads in progress wait for the StorageServer no longer.
drop_member(Storage, State = #state{members = Members, commits = Commits, reads = Reads}) ->
    Dropped = State#state{
        members = lists:delete(Storage, Members),
        commits = maps:map(
            fun(_LSN, C = #commit{left = Left}) -> C#commit{left = lists:delete(Storage, Left)} end,
            Commits
        ),
        reads = maps:map(
            fun(_Id, R = #read{needed = Needed}) -> R#read{needed = lists:delete(Storage, Needed)} end,
            Reads
        )
    },
    Committed = lists:foldl(fun commit_if_stored/2, Dropped, lists:sort(maps:keys(Commits))),
    Answered = lists:foldl(
        fun(Id, Acc) ->
            {noreply, Progressed} = read_progress(Id, Acc),
            Progressed
        end,
        Committed,
        lists:sort(maps:keys(Reads))
    ),
    close_if_idle(Answered).

commit_if_stored(LSN, State = #state{commits = Commits}) ->
    #{LSN := Commit} = Commits,
    case is_stored(Commit, State) of
        true -> end_commit(LSN, Commit, State);
        false -> State
    end.

%% Closes the open batch. The process assigns the commit version, as the
%% Sequencer of the paper does, and checks the transactions for conflicts,
%% as the Resolver does. It then sends the record to the members.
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
%% the members also when the Resolver admits no transaction.
resolve_batch(LSN, OpenBatch, ClosedAt, State = #state{options = Options, last = Last}) ->
    Batch = complete_batch(OpenBatch, LSN, 0, maps:get(stamp_index, Options, true)),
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
        commits = (State#state.commits)#{LSN => Commit}
    },
    push(LSN, add_stats(#{resolve_us => ResolvedAt - ClosedAt}, Resolved)).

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
    WithTransaction = {[{Index, From} | Clients], [Entry | Entries]},
    admit_transactions(Batch, Results, LSN, Index + 1, WithTransaction);
admit_transactions([Transaction | Batch], [Rejected | Results], LSN, Index, Admitted) ->
    {From, _ResolverPart, _Entry} = Transaction,
    {Clients, Entries} = Admitted,
    ok = reply_client(From, {error, rejection_error(Rejected)}),
    WithoutTransaction = {Clients, [no_transaction | Entries]},
    admit_transactions(Batch, Results, LSN, Index + 1, WithoutTransaction).

%% Replaces the entry `{incomplete, Mutations}' of each transaction with a
%% versionstamp by its mutations with the versionstamp, and adds the written
%% keys to the part for the Resolver. `Index' is the index of the first
%% transaction of the list in the batch. A rejected transaction has an index too,
%% so the versionstamp does not depend on the result of the Resolver.
complete_batch([], _LSN, _Index, _StampIndex) ->
    [];
complete_batch([{From, ResolverPart, {incomplete, Mutations}} | Batch], LSN, Index, StampIndex) ->
    Stamp =
        case StampIndex of
            true -> {LSN, Index};
            false -> {LSN, 0}
        end,
    Entry = [complete_mutation(Mutation, Stamp) || Mutation <- Mutations],
    Completed = {From, ResolverPart#{writes := written_keys(Entry, [])}, Entry},
    [Completed | complete_batch(Batch, LSN, Index + 1, StampIndex)];
complete_batch([Transaction | Batch], LSN, Index, StampIndex) ->
    [Transaction | complete_batch(Batch, LSN, Index + 1, StampIndex)].

complete_mutation({set_versionstamp, Key}, Stamp) ->
    {set, Key, Stamp};
complete_mutation({set_versionstamped, Key, Value}, Stamp) ->
    {set, redwall_versionstamp:complete(Key, Stamp), redwall_versionstamp:complete(Value, Stamp)};
complete_mutation(Mutation, _Stamp) ->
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

%% Sends the record to every member of the epoch.
push(LSN, State = #state{members = Members, commits = Commits}) ->
    #{LSN := Commit} = Commits,
    Requests = send_pushes(Members, LSN, State, State#state.requests),
    _ = erlang:send_after(State#state.push_timeout_ms, self(), {push_timeout, LSN}),
    Pushed = Commits#{LSN := Commit#commit{left = Members}},
    {noreply, State#state{requests = Requests, commits = Pushed}}.

send_pushes([], _LSN, _State, Requests) ->
    Requests;
send_pushes([Pid | Rest], LSN, State, Requests) ->
    #state{epoch = Epoch, kcv = KCV, commits = #{LSN := Commit}} = State,
    #commit{prev = Prev, entries = Entries} = Commit,
    Push = {push, Epoch, Prev, LSN, KCV, {batch, Entries}},
    Sent = gen_server:send_request(Pid, Push, {push, LSN, Pid}, Requests),
    send_pushes(Rest, LSN, State, Sent).

%% Whether the members that a commit needs have answered. `ack => early' is a
%% planted defect: the process does not wait for the last member.
is_stored(#commit{left = []}, _State) ->
    true;
is_stored(#commit{left = [_LastMember]}, #state{ack = early}) ->
    true;
is_stored(_Commit, _State) ->
    false.

%% The member `Member' has stored the record `LSN'. When the last one has, the
%% process raises the read version and then answers the clients. A client
%% that starts after an answer therefore gets a read version at or above
%% the LSN.
%%
%% The process can receive an answer for a record that it has finished. This
%% case occurs after the removal of a member, and with the planted defect
%% `ack => early'.
stored(LSN, Member, State0) ->
    State = #state{commits = Commits} = stored_by_added(LSN, Member, State0),
    case Commits of
        #{LSN := Commit0 = #commit{left = Left}} ->
            Commit = Commit0#commit{left = lists:delete(Member, Left)},
            case is_stored(Commit, State) of
                true ->
                    close_if_idle(write_if_complete(end_commit(LSN, Commit, State)));
                false ->
                    {noreply, write_if_complete(State#state{commits = Commits#{LSN := Commit}})}
            end;
        _Finished ->
            {noreply, write_if_complete(State)}
    end.

%% The answer to a record gives the version of an added StorageServer.
stored_by_added(LSN, Member, State = #state{change = Change}) ->
    case Change of
        #{kind := add, storage := Member, stored := Stored} when is_integer(Stored) ->
            State#state{change = Change#{stored := max(Stored, LSN)}};
        _ ->
            State
    end.

end_commit(LSN, #commit{clients = Clients, time = Time}, State) ->
    #state{kcv = KCV, commits = Commits} = State,
    Live = live_after_commit(LSN, State),
    ok = reply_committed(LSN, Clients),
    Committed = State#state{
        kcv = max(KCV, LSN),
        live = Live,
        commits = maps:remove(LSN, Commits)
    },
    add_stats(#{push_us => now_us() - Time}, Committed).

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
%% and asks the members whether the epoch is live. The read version is
%% the highest commit version that every member has stored. The process
%% raises it before it answers the client of a commit, so the read version
%% is at or above every commit that was acknowledged before this point.
%%
%% If a member does not run, the epoch cannot commit, and the process
%% stops.
confirm(Froms, State = #state{live = Live, reads = Reads, next_read = Id}) ->
    Pids = confirming_members(State),
    Timer = erlang:send_after(State#state.push_timeout_ms, self(), {confirm_timeout, Id}),
    Read = #read{from = Froms, time = now_us(), version = Live, needed = Pids, timer = Timer},
    Confirming = State#state{
        reads = Reads#{Id => Read},
        next_read = Id + 1,
        read_round = shared_round(Id, State)
    },
    Requests = send_confirms(Pids, State#state.epoch, Id, State#state.requests),
    read_progress(Id, Confirming#state{requests = Requests}).

%% With the planted defect `confirm => false', the Proxy asks no member
%% and needs no confirmation.
confirming_members(#state{confirm = true, members = Members}) ->
    Members;
confirming_members(#state{confirm = false}) ->
    [].

send_confirms([], _Epoch, _Id, Requests) ->
    Requests;
send_confirms([Pid | Rest], Epoch, Id, Requests) ->
    Sent = gen_server:send_request(Pid, {confirm, Epoch}, {confirm, Id, Pid}, Requests),
    send_confirms(Rest, Epoch, Id, Sent).

%% The confirmation that later requests for a read version wait for.
shared_round(Id, #state{read_version_share = true}) ->
    Id;
shared_round(_Id, #state{read_version_share = false}) ->
    undefined.

%% Answers the request for a read version `Id' when every member has
%% confirmed the epoch.
read_progress(Id, State = #state{reads = Reads}) ->
    case Reads of
        #{Id := Read = #read{needed = []}} ->
            answer_read(Id, Read, State);
        _Waiting ->
            {noreply, State}
    end.

answer_read(Id, #read{from = Froms, time = Time, version = Version, timer = Timer}, State) ->
    _ = erlang:cancel_timer(Timer),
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
%% record. A set, a clear and an atomic operation are writes of the key for the
%% Resolver. A clear of a range is a write range.
%%
%% The body of a transaction with a versionstamp is `{incomplete, Mutations}',
%% and its part for the Resolver has no written key. `complete_batch/4' completes
%% both when the batch has its commit version.
split_transaction(Transaction) when is_map(Transaction) ->
    Sets = [{set, Key, Value} || {Key, Value} <- maps:get(writes, Transaction, [])],
    Mutations = Sets ++ maps:get(mutations, Transaction, []),
    ResolverPart = #{
        read_version => maps:get(read_version, Transaction, 0),
        reads => maps:get(reads, Transaction, []),
        read_ranges => maps:get(read_ranges, Transaction, []),
        writes => [],
        write_ranges => [{Begin, End} || {clear_range, Begin, End} <- Mutations]
    },
    case lists:any(fun has_versionstamp/1, Mutations) of
        true -> {ResolverPart, {incomplete, Mutations}};
        false -> {ResolverPart#{writes := written_keys(Mutations, [])}, Mutations}
    end;
split_transaction(Entry) ->
    {#{read_version => 0, reads => [], writes => []}, Entry}.

has_versionstamp({set_versionstamp, _Key}) -> true;
has_versionstamp({set_versionstamped, _Key, _Value}) -> true;
has_versionstamp(_Mutation) -> false.

written_keys([], Keys) ->
    lists:reverse(Keys);
written_keys([Mutation | Rest], Keys) ->
    case Mutation of
        {set, Key, _Value} ->
            written_keys(Rest, [Key | Keys]);
        {atomic, Key, _Op, _Param} ->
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

%% Answers the client of a transaction. The transaction of the process
%% itself has no client.
reply_client(internal, _Reply) ->
    ok;
reply_client(From, Reply) ->
    gen_server:reply(From, Reply),
    ok.

fail(Reason, State) ->
    {stop, Reason, reply_unknown_result(State)}.

%% Answers every client that waits: the clients of the closed batches and
%% the clients of the open batch.
reply_unknown_result(State = #state{commits = Commits, batch = Batch}) ->
    ok = reply_unknown_result_of_commits(maps:values(Commits)),
    Froms = [From || {From, _ResolverPart, _Entry} <- Batch],
    lists:foreach(fun(From) -> reply_client(From, {error, commit_unknown_result}) end, Froms),
    State#state{commits = #{}, batch = []}.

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
