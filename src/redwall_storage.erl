%% @doc The StorageServer.
%%
%% A StorageServer has every key. It applies the writes of each log record to
%% a store with versions, and answers a read at a version. See sections 2.4.3
%% and 2.4.4 of Zhou et al., "FoundationDB: A Distributed Unbundled
%% Transactional Key Value Store", SIGMOD 2021. `formal/Recovery.tla' models
%% the StorageServer.
%%
%% == Members and followers ==
%%
%% redwall has no LogServer. A StorageServer has one of two parts in an
%% epoch:
%%
%% <ul>
%% <li>A member receives each record from the Proxy. The Proxy acknowledges a
%%   commit when every member has the record. {@link redwall_storage_log}
%%   describes the duties of a member.</li>
%% <li>A follower reads the records from one member. No commit waits for a
%%   follower.</li>
%% </ul>
%%
%% The recovery selects the members of an epoch ({@link redwall_recovery}).
%% The coordinated state has their processes.
%%
%% == Records ==
%%
%% The StorageServer has a version: the LSN of the last record that it has
%% applied. The StorageServer applies a record only when the previous LSN of
%% the record is the version of the StorageServer. The records of all epochs
%% form one chain, because the previous LSN of the first record of an epoch
%% is the Recovery Version.
%%
%% The body of a record of a Proxy is `{batch, Entries}', with one entry for
%% each transaction of the batch, in the order of the batch. The entry of a
%% transaction is a list of mutations (`redwall_epoch:mutation()'): `{set,
%% Key, Value}', `{clear, Key}', `{clear_range, Begin, End}' and
%% `{atomic, Key, Op, Param}'. Another entry, and a record with another body, contain no mutation. The
%% StorageServer applies the mutations of an entry in their order. A clear
%% adds a version without a value to each key that has a value. A clear of a
%% range examines the keys of the range. The StorageServer applies the entries
%% in their order. When two transactions of a batch write one key, the
%% StorageServer keeps the value of the later transaction for the version of
%% the batch.
%%
%% == Epochs ==
%%
%% A temporary process reads the coordinated state for the StorageServer, so
%% a member accepts records in that time. The StorageServer reads it:
%%
%% <ul>
%% <li>at its start;</li>
%% <li>after a lock, a join, and an error of a member. It reads again after 10
%%   ms, and doubles the time with each read up to `poll_ms', until the
%%   coordinated state has a current epoch at or above the epoch that it
%%   waits for;</li>
%% <li>at every tenth interval of `poll_ms'.</li>
%% </ul>
%%
%% When the StorageServer reads a later epoch than its own, it compares its
%% version with the end version of its own epoch. If its version is above the
%% end version, the StorageServer has applied records that the recovery
%% discarded. It removes every write above the end version, and sets its
%% version to the end version. This is the rollback of the paper (section
%% 2.4.4).
%%
%% If the StorageServer has not joined the epoch, it is a follower. A member
%% has the records of every epoch in one log, so a follower sends its requests
%% to a member of the current epoch only. It needs no process of an ended
%% epoch. The follower has one request in progress. It uses the next member of
%% the list after an error. It also does so at a tenth interval without an
%% answer since the tenth interval before, because a request or an answer can
%% be lost. A member that sends records to a follower that is behind limits
%% the records that it accepts. See "Followers that are behind" in
%% {@link redwall_storage_log}.
%%
%% == Reads ==
%%
%% A read at the version `V' returns the value of the last write to the key
%% at or below `V'. The read waits until the version of the StorageServer
%% is at or above `V'.
%%
%% `V' must be a read version from a Proxy. A read version is the LSN of an
%% acknowledged record, or of the recovery transaction of the epoch. No
%% recovery discards these records, so a rollback does not change the
%% answer to such a read:
%%
%% <ul>
%% <li>A write of the same epoch at or below `V' is at or below the end
%%   version of the epoch.</li>
%% <li>A record of a client that a recovery discards has an LSN below the
%%   first version of the next epoch, because the Sequencer limits the
%%   versions in flight (see {@link redwall_sequencer}). The
%%   StorageServer therefore has no discarded write at or below a version
%%   of a later epoch when it reaches that version. A discarded recovery
%%   transaction can have the first LSN of the next epoch. It contains no
%%   write.</li>
%% </ul>
%%
%% == Storage engine ==
%%
%% The StorageServer keeps the keys and the values in a storage engine
%% ({@link redwall_storage_engine}). The option `engine' selects the
%% engine, and a cluster has one engine.
%%
%% <ul>
%% <li>The engine `ets' is the default and the only engine of redwall
%%   ({@link redwall_storage_ets}). It keeps the data in ETS tables in
%%   memory, and a StorageServer with it loses its data when it
%%   stops.</li>
%% <li>FoundationDB has an ordered keyspace. An engine keeps the keys in
%%   their order, so that a read or a clear of a key range examines only
%%   the keys of the range. The order of the keys is the order of Erlang
%%   terms.</li>
%% <li>`info/1' returns the module of the engine, the view of its store
%%   for another process, and the durability of the engine.</li>
%% <li>A process other than the StorageServer has the view of the store
%%   (`view/1' of the engine) and not the store: a client with a handle,
%%   the process of a page of a copy, and the harness of the simulation.
%%   The view of the engine `ets' has no private table.</li>
%% </ul>
%%
%% == Select ==
%%
%% `select/4' and the query `{select, Begin, End, MatchSpec, Limit}' of
%% `read_direct/3' evaluate an ETS match spec on the keys of a range at a
%% read version. The match spec is for rows `{Key, Value}'. The result is
%% the result of `ets:match_spec_run/2' on the result of a read of the
%% range, with the key of each row: `{Key, Result}'.
%%
%% <ul>
%% <li>The StorageServer reads the rows of the range in the order of the
%%   keys with `ets:next_lookup/2', takes the value of each key at the
%%   read version, and runs the match spec on batches of 100 rows. It
%%   reads no row outside the range, and stops at `Limit' results.</li>
%% <li>A benchmark on 2026-11-23 compared this walk with `ets:select/2'.
%%   A select with guards on the key for the range reads every row of the
%%   table: 20 ms for a table of 1,000,000 rows and a range of 100 keys,
%%   against 6 us for the walk. See "Select" in `docs/storage-server.md'.</li>
%% <li>For a read by message of more than one key, a temporary process
%%   performs the read as a direct read and answers the client. The
%%   StorageServer accepts and applies records in that time.</li>
%% <li>A match spec cannot call a function of a module, so a client cannot
%%   run its own code in the StorageServer.</li>
%% </ul>
%%
%% Only this StorageServer, with its ETS tables, has the select. Its
%% handle has the feature `select'. FoundationDB has no such read. This
%% part is not in the paper.
%%
%% == Scan ==
%%
%% `scan/4' and the query `{scan, From, To, Options}' of `read_direct/3'
%% read the keys between two bounds at a read version, in the order of the
%% keys or in the reverse order, with a limit of rows. The client uses
%% the scan for `get_range/4' with the options `limit' and `reverse' and
%% for key selectors (see {@link redwall}).
%%
%% <ul>
%% <li>`From' is the lower bound and `To' is the upper bound. A bound is
%%   `{incl, Key}' or `{excl, Key}': the key is in the range or is not.</li>
%% <li>With `reverse => true', the scan starts at the upper bound and reads
%%   towards the lower bound (`ets:prev_lookup/2'). The result has the
%%   highest key first.</li>
%% <li>With `limit => N', the scan stops after `N' keys that have a value
%%   at the read version. The scan reads only the rows up to that key,
%%   and the row after it.</li>
%% </ul>
%%
%% The handle has the feature `scan'.
%%
%% == Watches ==
%%
%% A watch is a request that the StorageServer answers when the value of
%% a key differs from a value (`watch_value/5'). The request is the
%% `WatchValueRequest' of FoundationDB 7.3 (`watchValueSendReply' and
%% `watchWaitForValueChange' of `fdbserver/storageserver.actor.cpp'). The
%% client of redwall sends the request after the commit of a transaction
%% with a watch (see "Watches" in {@link redwall}).
%%
%% The request has a key, a value and a version. The value is `{ok, Value}',
%% or `not_found' for a key without a value.
%%
%% <ol>
%% <li>The StorageServer keeps the request until its version is at or
%%   above the version of the request.</li>
%% <li>The StorageServer reads the key at its version. If the value
%%   differs from the value of the request, the StorageServer answers
%%   `{ok, Version}' with its version.</li>
%% <li>Otherwise the StorageServer keeps the request in an ETS table of
%%   type `ordered_set' with the key `{Key, Reference}'. When the
%%   StorageServer applies a record with a set or a clear of the key, or
%%   with a clear of a key range that contains the key, it reads the key
%%   again after the record, as in step 2.</li>
%% <li>After `watch_timeout_ms' (default 30,000, `WATCH_TIMEOUT' of
%%   FoundationDB) the StorageServer answers `{error, timed_out}' and
%%   removes the request. The client sends a new request. A request of a
%%   client that has stopped therefore leaves the StorageServer.</li>
%% <li>With `max_watches' requests (default 100,000), the StorageServer
%%   answers `{error, watch_cancelled}' to a new request whose value does
%%   not differ. The client then asks again at an interval.</li>
%% </ol>
%%
%% The StorageServer compares with the value at its version. That version
%% can be the LSN of a record that a recovery discards later, so an answer
%% `{ok, Version}' is not a proof of a committed change. The client
%% confirms the change with a read at a read version.
%%
%% <ul>
%% <li>After a rollback, the StorageServer reads the key of every request
%%   again. A discarded record can be the reason that a value did not
%%   differ.</li>
%% <li>A StorageServer that removes its data, for a copy from a member or
%%   after a reset of the database, answers `{error, not_ready}' to every
%%   request.</li>
%% </ul>
%%
%% Departures from FoundationDB:
%%
%% <ul>
%% <li>The StorageServer keeps one entry for each request. FoundationDB
%%   keeps one entry for each key, and the requests for the key share the
%%   entry. A request with another value and a higher version then
%%   answers the earlier requests.</li>
%% <li>The limit is a number of requests. The limit of FoundationDB is a
%%   number of bytes (`MAX_STORAGE_SERVER_WATCH_BYTES').</li>
%% <li>FoundationDB uses a shorter time limit of 20 seconds while a
%%   StorageServer has no recent update (`FAST_WATCH_TIMEOUT'). redwall
%%   has one time limit.</li>
%% </ul>
%%
%% `watch_trigger => false' plants a defect for the simulation: the
%% StorageServer does not read the key of a request when it applies a
%% record.
%%
%% == Copy from a member ==
%%
%% A follower that needs records below the floor of the log of a member copies
%% the data of the member, and then reads the records from the version of the
%% copy. This is the case for a new StorageServer, and for a StorageServer
%% that is far behind. FoundationDB copies the data of a shard in the same
%% way (`fetchKeys' and `AddingShard' of `fdbserver/storageserver.actor.cpp').
%%
%% <ol>
%% <li>The follower asks the member for the start of a copy (`copy_start').
%%   The version of the copy is the lower one of the version of the member and
%%   of its Known Committed Version, so no recovery discards a write of the
%%   copy. The member keeps its oldest version and the floor of its log at or
%%   below the version of the copy while the copy is in progress.</li>
%% <li>The follower removes its own data, and reads the keys of the member in
%%   pages of 1 MB at the version of the copy (`copy_page'). A
%%   temporary process of the member reads each page, so the member accepts
%%   records in that time.</li>
%% <li>The follower then has the version of the copy as its version and as
%%   its oldest version. A read below that version is answered with
%%   `transaction_too_old'.</li>
%% <li>If the member stops during the copy, the follower removes the copied
%%   keys and starts again after 200 ms.</li>
%% </ol>
%%
%% A StorageServer that copies does not answer a read, and refuses to join an
%% epoch. A member ends a copy without a page for 30 seconds.
%%
%% Limitations: the copy has every key of the member, and the member keeps the
%% versions above the version of the copy for the time of the copy.
%%
%% == Equal keys ==
%%
%% The tables of the engine `ets' are of the type `ordered_set', which
%% compares two keys with `=='. Two keys that are equal and not identical are one
%% key, as in an ETS table of that type: an integer and a float with the
%% same value, also as a part of a key, for example `[users, 1]' and
%% `[users, 1.0]'. A write of one of them replaces the other, and a read
%% or a clear of one of them finds the other. A read returns the key of
%% the last write. The Resolver compares keys in the same way.
%%
%% == Direct reads ==
%%
%% The simulation checks these rules only in its runs with preemption
%% points. See "Runs with preemption points" in `docs/verification.md'.
%%
%% A client can read the store of the storage engine in its own process,
%% without a message to the StorageServer (`handle/1' and
%% `read_direct/3'). A client asks the StorageServer for the handle once,
%% and the node keeps the handle for every transaction (`kept_handle/1').
%% The rules below are those of the engine `ets'. The
%% StorageServer publishes its version and its oldest version in an
%% `atomics' array for this purpose:
%%
%% <ul>
%% <li>The StorageServer writes the rows of a record before it publishes
%%   the version of the record. A client that finds the published version
%%   at or above its read version finds every row at or below the read
%%   version.</li>
%% <li>The StorageServer publishes a new oldest version before it removes
%%   the versions below it. A client reads the published oldest version
%%   after it has read its rows. If its read version is below that oldest
%%   version, the read is too old, and the client discards the rows.</li>
%% <li>A read at a read version returns only versions at or below the read
%%   version, so a record that the StorageServer applies during the read
%%   does not change the result.</li>
%% <li>A write of a key adds the row of the older version before it
%%   changes the row of the key. A rollback changes the row of the key
%%   before it removes the row of the older version. A direct read that
%%   uses the table of the older versions reads the row of the key again
%%   afterwards, and starts again if that row has changed.</li>
%% </ul>
%%
%% == Replicas ==
%%
%% Several StorageServers can run at the same time, on one node or on
%% several nodes. Each of them has every key, and has its own version, its own
%% oldest version, its own tables and its own rollbacks.
%%
%% Two StorageServers apply the same chain of records. At a read version,
%% each of them returns the same result, or waits for the version, or
%% answers that the read version is too old. The client chooses the
%% StorageServer of a read (see {@link redwall}).
%%
%% == MVCC window ==
%%
%% The StorageServer keeps the versions of the MVCC window (paper, section
%% 2.4.5; `mvcc_window', default: 5,000,000 versions, the versions of 5
%% seconds). The StorageServer has an oldest version:
%%
%% <ul>
%% <li>The oldest version rises to the lower one of two versions: the
%%   version of the StorageServer minus the window, and the highest Known
%%   Committed Version that it has received with its records. No
%%   recovery discards a record at or below a Known Committed Version, so
%%   a rollback never needs a version that the StorageServer has
%%   removed.</li>
%% <li>For each key, the StorageServer keeps the versions above the oldest
%%   version, and the last version at or below the oldest version.</li>
%% <li>A read at a version below the oldest version returns
%%   `{error, transaction_too_old}'.</li>
%% </ul>
%%
%% == Known Committed Version ==
%%
%% The StorageServer keeps a Known Committed Version: a version at or below
%% which no recovery discards a record. The oldest version, the version of
%% a copy for another StorageServer and the floor of the log are at or below
%% it.
%%
%% A Proxy sends its Known Committed Version with each record, and a member
%% sends its own with the records for a follower. A Proxy sends the Known
%% Committed Version with the next record, so on a cluster without commits
%% this version stays below the last record. The first record of an epoch has
%% the Recovery Version as the Known Committed Version, because every record
%% at or below the end version of an ended epoch is committed.
%%
%% The first version of an epoch is more than the window above the last
%% version of the previous epoch (see {@link redwall_sequencer}). A read
%% at a read version of the previous epoch is therefore too old when the
%% StorageServer has applied a committed record of the new epoch.
%%
%% == Departures from the paper ==
%%
%% <ul>
%% <li>With the storage engine `ets', the StorageServer keeps the data
%%   in memory. A StorageServer of FoundationDB keeps the versions of the
%%   MVCC window in memory and writes older data to its storage engine
%%   on a disk. This part is not in the paper.</li>
%% <li>Each StorageServer has every key. FoundationDB divides the key
%%   space into shards. Each shard has a team of StorageServers, and a
%%   StorageServer reads the records with its tag.</li>
%% <li>A StorageServer has the duties of the LogServer of the paper. The paper
%%   has LogServers with a disk, which store a record in less time than a
%%   StorageServer. redwall keeps both in memory.</li>
%% <li>The StorageServer reads the log system from the coordinated state. A
%%   StorageServer of FoundationDB receives it from the ClusterController.
%%   This part is not in the paper.</li>
%% </ul>
-module(redwall_storage).

-behaviour(gen_server).

-include("redwall_eta.hrl").
-include("redwall_storage.hrl").
%% In a simulation with the option `preempt', a process can yield before each
%% call of `atomics' in this module: the calls that publish the versions of
%% the StorageServer, and the calls of a direct read that read them. See
%% `redwall_storage_ets' for the calls of `ets'.
-eta_preempt([atomics]).
-eta_observe(
    {state, [
        version,
        oldest,
        engine,
        view,
        kcv,
        epoch,
        joined,
        promised,
        behind,
        pushes,
        log,
        floor,
        rollbacks,
        copy,
        copies,
        resets,
        behind_log,
        watching,
        watches_fired,
        watches_timed_out
    ]}
).

-export([start/1, start_link/1, stop/1]).
-export([read/3, read/4, read_with_version/4, info/1]).
-export([read_range/4, read_range/5, read_range_with_version/5]).
-export([handle/1, kept_handle/1, forget_handle/1, read_direct/3, request/3, request_unless_behind/3, versions/1]).
-export([select/4, select_rows/2, scan/4, watch_value/5, watch_request/4]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
%% For `redwall_storage_log'.
-export([apply_record/3, applied/1, enter_epoch/1, rollback/2, remove_data/3, enter_generation/3]).
-export([schedule_refresh/1, lowest_with_pins/2]).

-export_type([version/0]).
-export_type([watched/0]).
-export_type([bound/0, scan_options/0]).
-export_type([handle/0, query/0]).
-export_type([options/0]).

-type version() :: redwall_cstate:version().

%% `mvcc_window' is a number of versions, or `infinity'.
%%
%% `rollback => false' plants a defect for the simulation: the
%% StorageServer keeps the writes above the end version of an epoch.
%% `check_window => false' plants a second defect: the StorageServer
%% answers a read below the oldest version. `clear => false' plants a third
%% defect: the StorageServer does not apply a clear. `wait => false' plants
%% a fourth defect: the StorageServer answers a read at a version that it
%% has not applied. `copy_rows => false' plants a fifth defect: the
%% StorageServer does not store the rows of a copy from another
%% StorageServer, and has the version of the copy without its data.
%% `history_first => false' plants a sixth defect, in the storage engine
%% `ets': a write changes the row of a key before it stores the older
%% version of the key. See `redwall_storage_ets'. `rows_first => false'
%% plants a seventh defect: the StorageServer publishes the version of a
%% record before it writes the rows of the record.
-type options() :: #{
    coordinators := redwall_cstate:servers(),
    poll_ms => pos_integer(),
    cstate_timeout_ms => timeout(),
    mvcc_window => pos_integer() | infinity,
    rollback => boolean(),
    check_window => boolean(),
    clear => boolean(),
    wait => boolean(),
    copy_rows => boolean(),
    history_first => boolean(),
    %% `atomic_base => false' plants a defect. See `redwall_storage_ets'.
    atomic_base => boolean(),
    rows_first => boolean(),
    %% The time after which the StorageServer answers `timed_out' to a
    %% watch, and the highest number of watches. See "Watches" in the
    %% module documentation. `watch_trigger => false' plants a defect.
    watch_timeout_ms => pos_integer() | infinity,
    max_watches => non_neg_integer(),
    watch_trigger => boolean(),
    %% The size in bytes of the bodies in the log, above which the
    %% StorageServer removes the oldest records. The default is 67,108,864.
    %% See "Size of the log" in `redwall_storage_log'.
    log_bytes => non_neg_integer(),
    %% The size in bytes at which a member ends an answer with records. The
    %% default is 500,000.
    tail_bytes => pos_integer(),
    %% `false' plants a defect for the simulation: a member accepts a record
    %% before the record with its previous LSN.
    order => boolean(),
    %% The storage engine: `ets' (the default), or a module with the
    %% behaviour `redwall_storage_engine'. Every StorageServer of a
    %% cluster has the same engine. See "Storage engine" in the module
    %% documentation.
    engine => redwall_storage_engine:engine(),
    %% A registered name for the StorageServer, so that a StorageServer of
    %% another node can name it: `{Name, Node}'.
    name => atom(),
    %% The registered name of the worker of this node. The StorageServer
    %% registers with the worker, so that the ClusterController has it in
    %% the list of the StorageServers of the cluster
    %% (`redwall_worker:register_storage/3').
    worker => atom()
}.

%% The storage engine, the view of its store and the published versions
%% of a StorageServer. `wait' is `false' only with the planted defect
%% `wait => false'.
-type handle() :: #{
    engine := module(),
    store := redwall_storage_engine:store(),
    published := atomics:atomics_ref(),
    wait => boolean(),
    features => [select | scan]
}.

%% The value of a watch: the value of the key, or `not_found' for a key
%% without a value.
-type watched() :: {ok, term()} | not_found.

%% A bound of a scan: the key is in the range (`incl') or is not (`excl').
-type bound() :: {incl, term()} | {excl, term()}.
-type scan_options() :: #{limit => pos_integer() | infinity, reverse => boolean()}.

-type limit() :: pos_integer() | infinity.

-type query() ::
    {key, term()}
    | {range, term(), term()}
    | {scan, From :: bound(), To :: bound(), scan_options()}
    | {select, Begin :: term(), End :: term(), ets:match_spec(), limit()}.

%% The key of the `persistent_term' with the handles that a node keeps.
-define(KEPT_HANDLES, {?MODULE, handles}).

%% The elements of the `atomics' array `published': the version of the
%% StorageServer, its oldest version, and the number of times that the
%% StorageServer has removed its data after a reset of the database.
-define(PUBLISHED_VERSION, 1).
-define(PUBLISHED_OLDEST, 2).
-define(PUBLISHED_RESETS, 3).

%% The number of bytes of a page of a copy, the time limit for the answer of
%% a member to the start of a copy, the time before a new start of a copy,
%% and the time after which a member ends a copy without a page, in
%% milliseconds.
-define(COPY_PAGE, 1000000).
-define(COPY_START_TIMEOUT_MS, 1000).
-define(COPY_RETRY_MS, 200).
-define(COPY_PIN_MS, 30000).

-define(TIMEOUT_MS, 5000).
-define(POLL_MS, 500).
-define(MVCC_WINDOW, 5000000).
-define(CSTATE_TIMEOUT_MS, 1000).
%% A follower sends its request again at each tenth interval.
-define(RESEND_TICKS, 10).
%% The defaults of `log_bytes' and `tail_bytes'. The second value is below the
%% default size of the buffer of a connection between two nodes (1 MB). The VM
%% suspends a process that sends to a connection with a full buffer.
-define(LOG_BYTES, 67108864).
-define(TAIL_BYTES, 500000).
%% WATCH_TIMEOUT of `fdbclient/ClientKnobs.cpp', in milliseconds, and the
%% highest number of watches.
-define(WATCH_TIMEOUT_MS, 30000).
-define(MAX_WATCHES, 100000).

%% @doc Starts a StorageServer without a link to the caller.
-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options = #{name := Name}) ->
    gen_server:start({local, Name}, ?MODULE, Options, []);
start(Options) ->
    gen_server:start(?MODULE, Options, []).

-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options = #{name := Name}) ->
    gen_server:start_link({local, Name}, ?MODULE, Options, []);
start_link(Options) ->
    gen_server:start_link(?MODULE, Options, []).

-spec stop(gen_server:server_ref()) -> ok.
stop(Storage) ->
    gen_server:call(Storage, stop).

%% @equiv read(Storage, Key, Version, 5000)
-spec read(gen_server:server_ref(), term(), version()) ->
    {ok, term()} | not_found | {error, term()}.
read(Storage, Key, Version) ->
    read(Storage, Key, Version, ?TIMEOUT_MS).

%% @doc Reads the value of `Key' at the read version `Version'. The result
%% is `not_found' if no record at or below `Version' wrote the key. The
%% result is `{error, transaction_too_old}' if `Version' is below the MVCC
%% window. The result is `{error, Reason}' if the StorageServer does not
%% reach `Version' in time, or is not alive.
-spec read(gen_server:server_ref(), term(), version(), timeout()) ->
    {ok, term()} | not_found | {error, term()}.
read(Storage, Key, Version, Timeout) ->
    case read_with_version(Storage, Key, Version, Timeout) of
        {ok, Value, _Written} ->
            {ok, Value};
        Other ->
            Other
    end.

%% @doc Reads as `read/4' does. The result also has the LSN of the record
%% that wrote the value.
-spec read_with_version(gen_server:server_ref(), term(), version(), timeout()) ->
    {ok, term(), version()} | not_found | {error, term()}.
read_with_version(Storage, Key, Version, Timeout) ->
    call_storage(Storage, {read, Key, Version}, Timeout).

%% @equiv read_range(Storage, Begin, End, Version, 5000)
-spec read_range(gen_server:server_ref(), term(), term(), version()) ->
    {ok, [{term(), term()}]} | {error, term()}.
read_range(Storage, Begin, End, Version) ->
    read_range(Storage, Begin, End, Version, ?TIMEOUT_MS).

%% @doc Reads the keys of the range `{Begin, End}' at the read version
%% `Version'. The range has every key `K' with `Begin =< K' and `K < End'.
%% The result has each key that a record at or below `Version' wrote, with
%% its value, in the order of the keys. The errors are the errors of
%% `read/4'.
-spec read_range(gen_server:server_ref(), term(), term(), version(), timeout()) ->
    {ok, [{term(), term()}]} | {error, term()}.
read_range(Storage, Begin, End, Version, Timeout) ->
    case read_range_with_version(Storage, Begin, End, Version, Timeout) of
        {ok, Found} ->
            {ok, [{Key, Value} || {Key, Value, _Written} <- Found]};
        Other ->
            Other
    end.

%% @doc Reads as `read_range/5' does. The result also has, for each key,
%% the LSN of the record that wrote the value.
-spec read_range_with_version(gen_server:server_ref(), term(), term(), version(), timeout()) ->
    {ok, [{term(), term(), version()}]} | {error, term()}.
read_range_with_version(Storage, Begin, End, Version, Timeout) ->
    call_storage(Storage, {read_range, Begin, End, Version}, Timeout).

%% @doc Performs the query `{scan, From, To, Options}': reads the keys
%% between the bounds `From' and `To' at the read version `Version'. See
%% "Scan" in the module documentation. The result
%% has `{Key, Value, Written}' for each key with a value at `Version', in
%% the order of the keys, or in the reverse order with `reverse => true'.
%% With `limit => N', the result has the first `N' of them. The errors are
%% the errors of `read/4'.
-spec scan(gen_server:server_ref(), Scan, version(), timeout()) ->
    {ok, [{term(), term(), version()}]} | {error, term()}
when
    Scan :: {scan, From :: bound(), To :: bound(), scan_options()}.
scan(Storage, {scan, From, To, Options}, Version, Timeout) ->
    call_storage(Storage, {scan, From, To, Options, Version}, Timeout).

%% @doc Waits until the value of `Key' differs from `Value' at a version
%% of the StorageServer at or above `Version'. See "Watches" in the module
%% documentation. The results are:
%%
%% <ul>
%% <li>`{ok, Changed}': the value differs at the version `Changed' of the
%%   StorageServer. A recovery can discard the record `Changed'.</li>
%% <li>`{error, timed_out}': the value did not differ in the time
%%   `watch_timeout_ms' of the StorageServer.</li>
%% <li>`{error, watch_cancelled}': the StorageServer has `max_watches'
%%   watches.</li>
%% <li>`{error, not_ready}': the StorageServer has removed its data.</li>
%% <li>`{error, Reason}': the StorageServer is not alive, or did not
%%   answer in `Timeout'.</li>
%% </ul>
%%
%% `watch_request/4' sends the same request and does not wait.
-spec watch_value(gen_server:server_ref(), term(), watched(), version(), timeout()) ->
    {ok, version()} | {error, term()}.
watch_value(Storage, Key, Value, Version, Timeout) ->
    call_storage(Storage, {watch, Key, Value, Version}, Timeout).

%% @doc Sends a watch to the StorageServer, and returns the tag of the
%% request. The caller receives the answer of `watch_value/5' in the
%% message `{redwall_watch_answer, Tag, Answer}'. The tag is a monitor of
%% the StorageServer, so the caller receives `{'DOWN', Tag, process, _,
%% Reason}' if the StorageServer is not alive.
-spec watch_request(gen_server:server_ref(), term(), watched(), version()) -> reference().
watch_request(Storage, Key, Value, Version) ->
    Tag = monitor(process, Storage),
    ok = gen_server:cast(Storage, {watch, {watch_request, self(), Tag}, Key, Value, Version}),
    Tag.

%% @doc Sends a query of `read_direct/3' for the read version `Version' to
%% the StorageServer, and does not wait. The answer is the result of
%% `read_with_version/4', `read_range_with_version/5', `scan/4' or
%% `select/4' for that query.
-spec request(gen_server:server_ref(), query(), version()) -> gen_server:request_id().
request(Storage, Query, Version) ->
    gen_server:send_request(Storage, request_message(Query, Version)).

%% @doc Sends the query as `request/3' does. If the StorageServer has not applied
%% `Version' and is behind, the answer is `{error, behind}', without a wait for the
%% version. A StorageServer is behind if it copies its data from a member, or if it
%% is not a member of an epoch and has not received the last record of the epoch.
-spec request_unless_behind(gen_server:server_ref(), query(), version()) -> gen_server:request_id().
request_unless_behind(Storage, Query, Version) ->
    gen_server:send_request(Storage, {unless_behind, Version, request_message(Query, Version)}).

request_message({key, Key}, Version) ->
    {read, Key, Version};
request_message({range, Begin, End}, Version) ->
    {read_range, Begin, End, Version};
request_message({scan, From, To, Options}, Version) ->
    {scan, From, To, Options, Version};
request_message({select, Begin, End, MatchSpec, Limit}, Version) ->
    {select, Begin, End, MatchSpec, Limit, Version}.

%% @doc Performs the query `{select, Begin, End, MatchSpec, Limit}':
%% evaluates a match spec on the keys of the range `{Begin, End}' at the
%% read version `Version'. See "Select" in the module documentation.
%% The match spec is for rows `{Key, Value}'. The result has `{Key,
%% Result}' for each row that matches, in the order of the keys, where
%% `Result' is the result of the body of the match spec. With a `Limit',
%% the result has the first `Limit' of them. The errors are the errors of
%% `read/4'.
-spec select(gen_server:server_ref(), Select, version(), timeout()) ->
    {ok, [{term(), term()}]} | {error, term()}
when
    Select :: {select, Begin :: term(), End :: term(), ets:match_spec(), limit()}.
select(Storage, {select, Begin, End, MatchSpec, Limit}, Version, Timeout) ->
    call_storage(Storage, {select, Begin, End, MatchSpec, Limit, Version}, Timeout).

%% @doc Runs the match spec on the rows `{Key, Value}', and returns
%% `{Key, Result}' for each row that matches. The client uses this
%% function for the writes of a transaction that is not committed.
-spec select_rows([{term(), term()}], ets:match_spec()) -> [{term(), term()}].
select_rows(Rows, MatchSpec) ->
    redwall_storage_engine:select_rows(Rows, MatchSpec).

%% @doc Returns the handle for direct reads, or an error if the
%% StorageServer does not answer.
-spec handle(gen_server:server_ref()) -> {ok, handle()} | {error, term()}.
handle(Storage) ->
    try gen_server:call(Storage, handle, ?TIMEOUT_MS) of
        Handle ->
            {ok, Handle}
    catch
        exit:Reason ->
            {error, Reason}
    end.

%% @doc Returns the handle of a StorageServer on this node. The function
%% sends a message to the StorageServer only if the node does not have the
%% handle.
%%
%% The node keeps the handles in one `persistent_term', a map from the pid
%% of a StorageServer to its handle. A StorageServer has one handle from
%% its start to its end, and a StorageServer that starts again has another
%% pid. A write of the map removes the handles of the StorageServers that
%% have stopped. A write also starts a global garbage collection, so the
%% map changes only for a handle that is new or that is not valid.
%%
%% Two processes can write the map at the same time, and the map can then
%% lose the handle of one of them. The next call for that StorageServer
%% asks for the handle again.
-spec kept_handle(pid() | atom() | {atom(), node()}) -> {ok, handle()} | {error, term()}.
kept_handle(Storage) ->
    case local_pid(Storage) of
        undefined ->
            {error, noproc};
        Pid ->
            case kept_handles() of
                #{Pid := Handle} -> {ok, Handle};
                #{} -> keep_handle(Pid, handle(Pid))
            end
    end.

keep_handle(Pid, {ok, Handle}) ->
    Running = maps:filter(fun(Kept, _Handle) -> is_process_alive(Kept) end, kept_handles()),
    ok = persistent_term:put(?KEPT_HANDLES, Running#{Pid => Handle}),
    {ok, Handle};
keep_handle(_Pid, Error) ->
    Error.

%% @doc Removes the handle of a StorageServer from the handles that this
%% node keeps. A client calls the function when `read_direct/3' has
%% returned `gone'.
-spec forget_handle(pid() | atom() | {atom(), node()}) -> ok.
forget_handle(Storage) ->
    Pid = local_pid(Storage),
    case kept_handles() of
        Handles = #{Pid := _} -> persistent_term:put(?KEPT_HANDLES, maps:remove(Pid, Handles));
        #{} -> ok
    end.

kept_handles() ->
    persistent_term:get(?KEPT_HANDLES, #{}).

local_pid(Pid) when is_pid(Pid) ->
    Pid;
local_pid({Name, _ThisNode}) ->
    whereis(Name);
local_pid(Name) when is_atom(Name) ->
    whereis(Name).

%% @doc Reads at the read version `Version' in the calling process. See
%% "Direct reads" in the module documentation. The results are:
%%
%% <ul>
%% <li>`{ok, Result}': `Result' is the result of `read_with_version/4' for
%%   a key, or of `read_range_with_version/5' for a range.</li>
%% <li>`behind': the StorageServer has not applied the record `Version'.
%%   `read_with_version/4' waits for the record.</li>
%% <li>`too_old': `Version' is below the oldest version.</li>
%% <li>`gone': the table does not exist. The StorageServer has stopped.</li>
%% </ul>
%%
%% The number of resets changes when the StorageServer removes its data
%% after a reset of the database. A read that started before that is not
%% answered from the tables.
-spec read_direct(handle(), query(), version()) -> {ok, term()} | behind | too_old | gone.
read_direct(Handle = #{engine := _, store := _, published := Published}, Query, Version) ->
    Resets = atomics:get(Published, ?PUBLISHED_RESETS),
    IsApplied = atomics:get(Published, ?PUBLISHED_VERSION) >= Version,
    case IsApplied orelse not maps:get(wait, Handle, true) of
        false ->
            behind;
        true ->
            read_applied(Handle, Query, Version, Resets)
    end.

read_applied(#{engine := Engine, store := Store, published := Published}, Query, Version, Resets) ->
    try Engine:read(Store, Query, Version) of
        Result ->
            IsTooOld = Version < atomics:get(Published, ?PUBLISHED_OLDEST),
            IsReset = atomics:get(Published, ?PUBLISHED_RESETS) =/= Resets,
            direct_result(Result, IsTooOld, IsReset)
    catch
        error:badarg ->
            gone
    end.

direct_result(_Result, _IsTooOld, true) ->
    behind;
direct_result(_Result, true, false) ->
    too_old;
direct_result(Result, false, false) ->
    {ok, Result}.

-spec info(gen_server:server_ref()) ->
    #{
        version := version(),
        oldest := version(),
        epoch := redwall_cstate:epoch() | undefined,
        rollbacks := non_neg_integer(),
        %% The number of copies from another StorageServer that this one
        %% has finished, and whether a copy is in progress.
        copies := non_neg_integer(),
        copying := boolean(),
        %% The number of times that the StorageServer has removed its
        %% data after a reset of the database.
        resets := non_neg_integer(),
        %% The number of times that a member did not have the records above
        %% the version of the StorageServer.
        behind_log := non_neg_integer(),
        %% The Known Committed Version of the StorageServer.
        kcv := version(),
        %% The last epoch that the StorageServer has joined, whether it is a
        %% member of an epoch that is not locked, the number of records in
        %% its log, and the floor of its log.
        joined := redwall_cstate:epoch() | undefined,
        member := boolean(),
        records := non_neg_integer(),
        floor := version(),
        %% The number of watches that the StorageServer keeps, and the
        %% numbers of answers `{ok, Version}' and `timed_out' to a watch.
        watches := non_neg_integer(),
        watches_fired := non_neg_integer(),
        watches_timed_out := non_neg_integer(),
        %% The module of the storage engine, the view of its store for
        %% another process, and whether the data of the engine is there
        %% after a stop of the StorageServer.
        %% See "Storage engine" in the module documentation.
        engine := module(),
        store := redwall_storage_engine:store(),
        durability := memory | disk
    }.
info(Storage) ->
    gen_server:call(Storage, info).

%% @doc Returns every version of every key, from the result of `info/1'
%% or of `handle/1': a map from the key to the list of `{Version, Change}'
%% with the highest version first. `Change' is `{set, Value}' or `clear'.
%% The function is for tests and for the simulation. It reads every row.
-spec versions(#{engine := module(), store := redwall_storage_engine:store(), _ => _}) ->
    #{term() => [{version(), {set, term()} | clear}]}.
versions(#{engine := Engine, store := Store}) ->
    Engine:versions(Store).

call_storage(Storage, Request, Timeout) ->
    try
        gen_server:call(Storage, Request, Timeout)
    catch
        exit:Reason ->
            {error, Reason}
    end.

%% @private
init(Options = #{coordinators := Coordinators}) ->
    Engine = redwall_storage_engine:module(maps:get(engine, Options, ets)),
    Store = Engine:new(Options),
    State = #state{
        coordinators = Coordinators,
        poll_ms = maps:get(poll_ms, Options, ?POLL_MS),
        cstate_timeout_ms = maps:get(cstate_timeout_ms, Options, ?CSTATE_TIMEOUT_MS),
        rollback = maps:get(rollback, Options, true),
        window = maps:get(mvcc_window, Options, ?MVCC_WINDOW),
        check_window = maps:get(check_window, Options, true),
        clear = maps:get(clear, Options, true),
        wait = maps:get(wait, Options, true),
        copy_rows = maps:get(copy_rows, Options, true),
        rows_first = maps:get(rows_first, Options, true),
        engine = Engine,
        store = Store,
        view = Engine:view(Store),
        watches = redwall_storage_watches:new_table(),
        watch_timeout_ms = maps:get(watch_timeout_ms, Options, ?WATCH_TIMEOUT_MS),
        max_watches = maps:get(max_watches, Options, ?MAX_WATCHES),
        watch_trigger = maps:get(watch_trigger, Options, true),
        log = redwall_storage_log:new(),
        log_bytes = maps:get(log_bytes, Options, ?LOG_BYTES),
        tail_bytes = maps:get(tail_bytes, Options, ?TAIL_BYTES),
        order = maps:get(order, Options, true),
        published = atomics:new(3, [{signed, true}]),
        requests = gen_server:reqids_new(),
        worker = maps:get(worker, Options, undefined)
    },
    ok = register_with_worker(State),
    self() ! poll,
    {ok, start_reader(State)}.

%% Asks the member for the start of a copy. A member does not copy, so two
%% StorageServers do not wait for each other.
start_copy(Source, State) ->
    try gen_server:call(Source, copy_start, ?COPY_START_TIMEOUT_MS) of
        {ok, Offer = #{generation := Generation}} when Generation =:= State#state.generation ->
            copy_from(Source, Offer, State);
        _NoCopy ->
            tail_later(State)
    catch
        exit:_ ->
            tail_later(State)
    end.

%% The StorageServer removes its own data before the copy. It publishes the
%% version of the copy as its oldest version first, so a direct read of the
%% old data is answered with `too_old'.
copy_from(Source, #{ref := Ref, version := Version, epoch := Epoch}, State) ->
    #state{published = Published, engine = Engine, store = Store} = State,
    ok = atomics:put(Published, ?PUBLISHED_OLDEST, Version),
    ok = atomics:put(Published, ?PUBLISHED_VERSION, 0),
    ok = Engine:clear(Store),
    Emptied = redwall_storage_log:remove_all(0, redwall_storage_watches:cancel_all(State)),
    Copy = #{source => Source, ref => Ref, version => Version, epoch => Epoch, next => first},
    self() ! {copy_page, Ref},
    Emptied#state{
        copy = Copy,
        version = 0,
        oldest = Version,
        kcv = 0,
        asked = undefined,
        caught_up = false
    }.

%% The StorageServer handles its other messages between two pages.
read_copy_page(State = #state{copy = Copy = #{source := Source, ref := Ref, next := Next}}) ->
    try gen_server:call(Source, {copy_page, Ref, Next, ?COPY_PAGE}, ?TIMEOUT_MS) of
        {ok, Rows, done} ->
            finish_copy(Rows, State);
        {ok, Rows, {next, Last}} ->
            ok = load_copy(Rows, State),
            self() ! {copy_page, Ref},
            State#state{copy = Copy#{next := {after_key, Last}}};
        {error, _Reason} ->
            copy_failed(State)
    catch
        exit:_ ->
            copy_failed(State)
    end.

%% A read that has waited for the copy with a read version below the version
%% of the copy is too old: the copy has no version below its own.
%%
%% The request for the next records precedes the end of the copy, so the
%% member does not remove these records from its log.
%%
%% The member can have entered another epoch than the StorageServer. The
%% StorageServer then has the epoch of the copied data, and sends its next
%% request after it has read the coordinated state. A read that started before
%% the member entered its epoch can return an earlier epoch, which the
%% StorageServer ignores.
finish_copy(Rows, State = #state{copy = Copy, system = System, promised = Promised}) ->
    #{source := Source, ref := Ref, version := Version, epoch := Epoch} = Copy,
    ok = load_copy(Rows, State),
    ok = atomics:put(State#state.published, ?PUBLISHED_OLDEST, Version),
    ok = atomics:put(State#state.published, ?PUBLISHED_VERSION, Version),
    IsTooOld = fun({_From, _Query, ReadVersion}) -> ReadVersion < Version end,
    {TooOld, Waiting} = lists:partition(IsTooOld, State#state.waiting),
    ok = answer_too_old(TooOld),
    Copied = State#state{
        copy = undefined,
        copies = State#state.copies + 1,
        version = Version,
        oldest = Version,
        kcv = Version,
        epoch = Epoch,
        promised = max(Promised, Epoch),
        system =
            case System of
                #{epoch := Epoch} -> System;
                _OtherEpoch -> undefined
            end,
        floor = Version,
        waiting = Waiting
    },
    Following = start_reader(tail(answer_waiting(Copied))),
    ok = gen_server:cast(Source, {copy_done, Ref}),
    Following.

%% Stores the rows of one page of a copy. With the planted defect
%% `copy_rows => false', the StorageServer stores no row.
load_copy(Rows, #state{engine = Engine, store = Store, copy_rows = true}) ->
    Engine:load(Store, Rows);
load_copy(_Rows, #state{copy_rows = false}) ->
    ok.

%% Removes the copied keys. The next request for records starts a new copy.
copy_failed(State = #state{engine = Engine, store = Store}) ->
    ok = Engine:clear(Store),
    tail_later(State#state{copy = undefined}).

tail_later(State) ->
    _ = erlang:send_after(?COPY_RETRY_MS, self(), tail),
    start_reader(State#state{asked = undefined, source = State#state.source + 1}).

%% @private
handle_call({read, Key, Version}, From, State) ->
    read_at({key, Key}, Version, From, State);
handle_call({read_range, Begin, End, Version}, From, State) ->
    read_at({range, Begin, End}, Version, From, State);
handle_call({scan, Lower, Upper, Options, Version}, From, State) ->
    read_at({scan, Lower, Upper, Options}, Version, From, State);
handle_call({select, Begin, End, MatchSpec, Limit, Version}, From, State) ->
    read_at({select, Begin, End, MatchSpec, Limit}, Version, From, State);
handle_call({unless_behind, Version, Request}, From, State = #state{version = Applied}) ->
    case Version > Applied andalso is_behind(State) of
        true -> {reply, {error, behind}, State};
        false -> handle_call(Request, From, State)
    end;
handle_call({watch, Key, Value, Version}, From, State) ->
    {noreply, redwall_storage_watches:add(Key, Value, Version, From, State)};
handle_call(handle, _From, State) ->
    {reply, handle_of(State), State};
handle_call(copy_start, _From, State) ->
    offer_copy(State);
handle_call({copy_page, Ref, Next, Limit}, From, State) ->
    read_page_for_copy(Ref, Next, Limit, From, State);
handle_call(info, _From, State) ->
    {reply, info_of(State), State};
handle_call(stop, _From, State) ->
    {stop, normal, ok, State};
handle_call(Request, From, State) ->
    redwall_storage_log:handle(Request, From, State).

%% Whether the StorageServer needs more than the next records for a read version of
%% the Proxy. A member receives every record from the process of the epoch, and
%% `caught_up' is for a follower only. With `system' undefined and an epoch in
%% `joined', the StorageServer has joined an epoch and has not read it from the
%% coordinated state yet.
is_behind(#state{wait = false}) ->
    false;
is_behind(#state{copy = Copy}) when Copy =/= undefined ->
    true;
is_behind(#state{caught_up = true}) ->
    false;
is_behind(#state{system = undefined, joined = Joined}) ->
    Joined =:= undefined;
is_behind(#state{system = #{epoch := Epoch}, joined = Joined}) ->
    Joined =/= Epoch.

%% Answers a read at `Version', or keeps the read until the StorageServer
%% has the version.
read_at(_Query, Version, _From, State = #state{oldest = Oldest, check_window = true}) when
    Version < Oldest
->
    {reply, {error, transaction_too_old}, State};
read_at(Query, Version, From, State = #state{version = Applied, wait = Wait}) when
    Version =< Applied orelse not Wait
->
    ok = answer(From, Query, Version, State),
    {noreply, State};
read_at(Query, Version, From, State = #state{waiting = Waiting}) ->
    {noreply, State#state{waiting = [{From, Query, Version} | Waiting]}}.

%% A StorageServer without a version that is known to be committed, and one
%% that copies itself, offer no copy.
offer_copy(State = #state{copy = undefined, version = Version, kcv = KCV, oldest = Oldest}) ->
    case min(Version, KCV) of
        Copy when Copy > 0, Copy >= Oldest ->
            Ref = make_ref(),
            Timer = erlang:send_after(?COPY_PIN_MS, self(), {unpin, Ref}),
            Offer = #{
                ref => Ref,
                version => Copy,
                epoch => State#state.epoch,
                generation => State#state.generation
            },
            {reply, {ok, Offer}, State#state{pins = (State#state.pins)#{Ref => {Copy, Timer}}}};
        _NoCommittedVersion ->
            {reply, {error, not_ready}, State}
    end;
offer_copy(State) ->
    {reply, {error, not_ready}, State}.

%% A temporary process reads the page, and the StorageServer applies
%% records in that time.
read_page_for_copy(Ref, Next, Limit, From, State = #state{pins = Pins}) ->
    case Pins of
        #{Ref := {Version, Timer}} ->
            _ = erlang:cancel_timer(Timer),
            Renewed = erlang:send_after(?COPY_PIN_MS, self(), {unpin, Ref}),
            #state{engine = Engine, view = View} = State,
            _ = spawn(fun() -> gen_server:reply(From, Engine:page(View, Next, Limit, Version)) end),
            {noreply, State#state{pins = Pins#{Ref := {Version, Renewed}}}};
        _ ->
            {reply, {error, expired}, State}
    end.

info_of(State = #state{engine = Engine}) ->
    #{
        version => State#state.version,
        oldest => State#state.oldest,
        epoch => State#state.epoch,
        kcv => State#state.kcv,
        joined => State#state.joined,
        member => redwall_storage_log:is_member(State),
        records => ets:info(State#state.log, size),
        floor => State#state.floor,
        rollbacks => State#state.rollbacks,
        copies => State#state.copies,
        copying => State#state.copy =/= undefined,
        resets => State#state.resets,
        behind_log => State#state.behind_log,
        watches => redwall_storage_watches:count(State),
        watches_fired => State#state.watches_fired,
        watches_timed_out => State#state.watches_timed_out,
        engine => Engine,
        store => State#state.view,
        durability => Engine:durability()
    }.

%% @private
handle_cast({copy_done, Ref}, State) ->
    {noreply, redwall_storage_log:trim(advance_oldest(unpin(Ref, State)))};
handle_cast({watch, From = {watch_request, _Pid, _Tag}, Key, Value, Version}, State) ->
    {noreply, redwall_storage_watches:add(Key, Value, Version, From, State)};
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
handle_info({copy_page, Ref}, State = #state{copy = #{ref := Ref}}) ->
    {noreply, read_copy_page(State)};
handle_info({'DOWN', Reader, process, _Pid, Reason}, State = #state{reader = Reader}) ->
    {noreply, cstate_read(Reason, State#state{reader = undefined})};
handle_info({unpin, Ref}, State) ->
    {noreply, redwall_storage_log:trim(advance_oldest(unpin(Ref, State)))};
handle_info({timeout, Timer, {behind, Follower}}, State) ->
    {noreply, redwall_storage_log:follower_expired(Follower, Timer, State)};
handle_info({watch_timeout, Key, Ref}, State) ->
    {noreply, redwall_storage_watches:time_out(Key, Ref, State)};
handle_info(poll, State) ->
    {noreply, poll(State)};
handle_info(refresh, State) ->
    ok = register_with_worker(State),
    {noreply, start_reader(State#state{refresh_timer = undefined})};
handle_info(tail, State) ->
    {noreply, tail(State)};
handle_info(Message, State = #state{requests = Requests}) ->
    case gen_server:check_response(Message, Requests, true) of
        {Answer, Number, Rest} when Number =:= State#state.asked ->
            {noreply, tail_answered(Answer, State#state{requests = Rest, asked = undefined})};
        {_AnswerToEarlierRequest, _Number, Rest} ->
            {noreply, State#state{requests = Rest}};
        _NoRequestOrNoReply ->
            {noreply, State}
    end.

%% The StorageServer registers with the worker at every interval and at every
%% early read of the coordinated state, because the worker can have started
%% after the StorageServer. The leader recruits only StorageServers that have
%% registered.
%%
%% At every tenth interval, the StorageServer reads the coordinated state: a
%% member that is cut off receives no lock. A follower without an answer since
%% the last tenth interval sends its request again to another member. A
%% follower that copies, or that receives answers, continues with its member,
%% because only that member keeps the records for the follower.
poll(State0 = #state{poll_ms = PollMs, ticks = Ticks}) ->
    _ = erlang:send_after(PollMs, self(), poll),
    ok = register_with_worker(State0),
    State = schedule_refresh(State0#state{ticks = Ticks + 1}),
    case (Ticks + 1) rem ?RESEND_TICKS =:= 0 of
        true when State#state.copy =/= undefined; State#state.answered ->
            start_reader(tail(State#state{answered = false}));
        true ->
            Resent = State#state{asked = undefined, source = State#state.source + 1},
            start_reader(tail(Resent));
        false ->
            State
    end.

%% Sends a request for records to a member of the epoch, if the StorageServer
%% is a follower and has no request in progress.
tail(State = #state{copy = Copy, asked = Asked, system = System}) when
    Copy =/= undefined; Asked =/= undefined; System =:= undefined
->
    State;
tail(State = #state{system = #{epoch := Epoch}, joined = Epoch}) ->
    State;
tail(State = #state{system = #{epoch := Epoch, members := Members}, source = Source}) ->
    #state{requests = Requests, request_number = Last, version = Version, caught_up = Wait} = State,
    Member = member_at(Source, Members),
    Number = Last + 1,
    Sent = gen_server:send_request(Member, {tail, Epoch, Version, Wait}, Number, Requests),
    State#state{requests = Sent, request_number = Number, asked = Number}.

member_at(Source, Members) ->
    lists:nth(Source rem length(Members) + 1, Members).

%% The answer of a member to the last request. An answer without a record does
%% not change the Known Committed Version.
tail_answered({reply, {ok, [], IsLast, _KCV}}, State) ->
    tail(caught_up(IsLast, State#state{answered = true}));
tail_answered({reply, {ok, Records, IsLast, KCV}}, State = #state{kcv = Known}) ->
    Followed = follow_records(Records, State#state{kcv = max(KCV, Known), answered = true}),
    tail(caught_up(IsLast, applied(Followed)));
tail_answered({reply, {removed, _Floor}}, State) ->
    #state{system = #{members := Members}, source = Source, behind_log = Count} = State,
    start_copy(member_at(Source, Members), State#state{behind_log = Count + 1});
tail_answered({reply, {error, stopped}}, State = #state{system = #{epoch := Epoch}}) ->
    schedule_refresh(State#state{ended = Epoch, system = undefined});
%% The member does not run, or the connection to its node has ended. The
%% epoch can have ended, or the follower can use another member.
tail_answered({error, _Reason}, State) ->
    tail_later(State).

%% Applies the records of a member. The records follow the version of the
%% StorageServer. A record that does not follow it is a defect or the result
%% of a planted defect, and the StorageServer does not apply it.
follow_records([{LSN, Previous, Body} | Rest], State = #state{version = Version}) when
    Previous =:= Version
->
    Added = redwall_storage_log:add(LSN, Previous, Body, State),
    follow_records(Rest, apply_record(LSN, Body, Added));
follow_records(_NoRecordOrNotNext, State) ->
    State.

%% The worker tells the ClusterController that the StorageServer has caught
%% up. The ClusterController can then widen the epoch.
caught_up(true, State = #state{caught_up = false}) ->
    CaughtUp = State#state{caught_up = true},
    ok = register_with_worker(CaughtUp),
    CaughtUp;
caught_up(_IsLast, State) ->
    State.

%% @private
%% Applies one record to the store.
apply_record(LSN, Body, State) ->
    ok = write_and_publish(without_clears(Body, State), LSN, State),
    redwall_storage_watches:answer_changed(Body, State#state{version = LSN}).

%% @private
%% The work after a change of the version: the answers to the reads and to
%% the followers that wait, and the removal of old versions and records.
applied(State) ->
    redwall_storage_log:trim(
        advance_oldest(redwall_storage_log:answer_tails(answer_waiting(State)))
    ).

%% The rows of a record are written before the version is published.
write_and_publish(Body, LSN, State = #state{rows_first = true, published = Published}) ->
    ok = write(Body, LSN, State),
    atomics:put(Published, ?PUBLISHED_VERSION, LSN);
write_and_publish(Body, LSN, State = #state{rows_first = false, published = Published}) ->
    ok = atomics:put(Published, ?PUBLISHED_VERSION, LSN),
    write(Body, LSN, State).

%% The planted defect `clear => false': the body without the clears.
without_clears({batch, Entries}, #state{clear = false}) ->
    {batch, [sets_of_entry(Entry) || Entry <- Entries]};
without_clears(Body, _State) ->
    Body.

sets_of_entry(Entry) when is_list(Entry) ->
    [Mutation || Mutation <- Entry, not lists:member(element(1, Mutation), [clear, clear_range])];
sets_of_entry(NoTransaction) ->
    NoTransaction.

%% Applies the mutations of each transaction of a record, in their order.
%% An entry that is not a list has no transaction.
write({batch, Entries}, LSN, State) ->
    write_entries(Entries, LSN, State);
write(_NoTransaction, _LSN, _State) ->
    ok.

write_entries([], _LSN, _State) ->
    ok;
write_entries([Entry | Rest], LSN, State = #state{engine = Engine, store = Store}) when
    is_list(Entry)
->
    ok = Engine:write(Store, LSN, Entry),
    write_entries(Rest, LSN, State);
write_entries([_NoTransaction | Rest], LSN, State) ->
    write_entries(Rest, LSN, State).

%% Whether the StorageServer has no log system: it has not read one yet, or
%% its epoch has ended.
waits_for_epoch(#state{system = System}) ->
    System =:= undefined.

%% @private
%% Starts the timer of an early read of the coordinated state, if the
%% StorageServer waits for an epoch. The first epoch and the epoch after a
%% recovery are in the coordinated state some milliseconds after the start of
%% the recovery. The early read is after 10 ms, and the time doubles up to
%% `poll_ms'.
schedule_refresh(State = #state{refresh_timer = undefined, reader = undefined}) ->
    #state{poll_ms = PollMs, refresh_ms = RefreshMs} = State,
    case waits_for_epoch(State) of
        true ->
            Timer = erlang:send_after(min(RefreshMs, PollMs), self(), refresh),
            State#state{refresh_timer = Timer, refresh_ms = min(PollMs, RefreshMs * 2)};
        false ->
            State#state{refresh_ms = ?REFRESH_MS}
    end;
schedule_refresh(State) ->
    State.

%% Starts a process that reads the coordinated state, if no read is in
%% progress.
start_reader(State = #state{reader = undefined, coordinators = Coordinators}) ->
    Timeout = State#state.cstate_timeout_ms,
    {_Pid, Reader} = spawn_monitor(fun() ->
        exit({cstate, redwall_cstate:read(Coordinators, Timeout)})
    end),
    State#state{reader = Reader};
start_reader(State) ->
    State.

cstate_read({cstate, {ok, CState = #{current := _, old := _}}}, State) ->
    schedule_refresh(tail(follow_cstate(CState, State)));
cstate_read(_NoAnswer, State) ->
    schedule_refresh(State).

%% Compares the generation of the coordinated state with the generation of
%% the StorageServer. After a reset of the database the generation is higher,
%% and the StorageServer removes its data. See
%% "Reset" in `redwall_recovery'. A lower generation is from a read that
%% started before the StorageServer joined an epoch.
follow_cstate(CState = #{generation := Generation}, State = #state{generation = undefined}) ->
    follow_current(CState, enter_generation(Generation, redwall_cstate:reset_version(CState), State));
follow_cstate(CState = #{generation := Generation}, State = #state{generation = Known}) when
    Generation > Known
->
    follow_current(CState, remove_data(Generation, redwall_cstate:reset_version(CState), State));
follow_cstate(CState = #{generation := Generation}, State = #state{generation = Known}) when
    Generation =:= Known
->
    follow_current(CState, State);
follow_cstate(_EarlierCState, State) ->
    State.

%% The StorageServer enters the current epoch of the coordinated state. The
%% epoch is not the next one if a Sequencer has locked the StorageServer for a
%% later epoch, or if a member has answered that the epoch has ended. A
%% StorageServer that copies enters the epoch after the copy.
follow_current(_CState, State = #state{copy = Copy}) when Copy =/= undefined ->
    State;
follow_current(#{current := undefined}, State) ->
    State;
%% An earlier version of redwall wrote the log system. Its epoch has no member.
follow_current(#{current := Current}, State) when not is_map_key(members, Current) ->
    State;
follow_current(#{current := #{epoch := Epoch}}, State = #state{promised = Promised, ended = Ended}) when
    Epoch < Promised; Epoch =< Ended
->
    State;
follow_current(#{current := System = #{epoch := Epoch}, old := Old}, State = #state{epoch = Known}) ->
    Entered =
        case Known of
            Epoch -> State;
            undefined -> State#state{epoch = Epoch};
            _Earlier -> enter_later_epoch(Epoch, end_version(Known, Old), State)
        end,
    without_membership(Entered#state{system = System, promised = Epoch}).

%% The recovery does not use a StorageServer whose answer to the join arrived
%% late. The StorageServer has then joined an epoch and is not one of its
%% members, so it is a follower.
without_membership(State = #state{joined = Epoch, system = #{epoch := Epoch, members := Members}}) ->
    case lists:member(self(), Members) of
        true -> State;
        false -> State#state{joined = undefined}
    end;
without_membership(State) ->
    State.

end_version(Epoch, Old) ->
    [End] = [Version || #{epoch := Ended, end_version := Version} <- Old, Ended =:= Epoch],
    End.

enter_later_epoch(Epoch, End, State = #state{version = Version}) when Version > End ->
    enter_later_epoch(Epoch, End, rollback(End, State));
enter_later_epoch(Epoch, _End, State) ->
    Stopped = redwall_storage_log:stop_callers(State),
    Stopped#state{epoch = Epoch, asked = undefined, caught_up = false}.

%% @private
%% A push of the epoch that the StorageServer has joined shows that the
%% coordinated state has the epoch.
enter_epoch(State = #state{epoch = Epoch, joined = Joined}) when Epoch =:= Joined ->
    State;
enter_epoch(State = #state{joined = Joined}) ->
    State#state{epoch = Joined}.

%% @private
%% Removes the data of an earlier generation.
%%
%% A direct read with a read version of the time before the reset finds a
%% version of 0, and a read in progress finds another number of resets. Later
%% it finds an oldest version above its read version: see `enter_generation/3'.
remove_data(Generation, ResetVersion, State = #state{published = Published}) ->
    logger:warning(
        "redwall: the StorageServer ~p removes its data at the version ~b, "
        "after the reset ~b of the database.",
        [self(), State#state.version, Generation]
    ),
    ok = atomics:put(Published, ?PUBLISHED_VERSION, 0),
    ok = atomics:add(Published, ?PUBLISHED_RESETS, 1),
    ok = (State#state.engine):clear(State#state.store),
    ok = answer_too_old(State#state.waiting),
    Cancelled = redwall_storage_watches:cancel_all(redwall_storage_log:stop_callers(State)),
    Removed = redwall_storage_log:remove_all(0, Cancelled),
    enter_generation(Generation, ResetVersion, Removed#state{
        resets = State#state.resets + 1,
        version = 0,
        kcv = 0,
        epoch = undefined,
        system = undefined,
        copy = undefined,
        asked = undefined,
        caught_up = false,
        waiting = []
    }).

%% @private
%% The StorageServer has no data. Its data will be of the generation.
%% `ResetVersion' is the version limit at the reset before the generation. It is
%% above every version of the time before the reset. It becomes the oldest version,
%% so a transaction with an earlier read version is too old, and does not read
%% the empty database of the new generation.
enter_generation(Generation, ResetVersion, State) ->
    ok = publish_oldest(ResetVersion, State),
    State#state{generation = Generation, oldest = ResetVersion}.

%% @private
%% Removes every write above `End'. A removed write can be the reason that
%% the value of a watch did not differ, so the StorageServer reads the key
%% of every watch again. With the planted defect `rollback => false', the
%% StorageServer keeps the writes.
rollback(End, State = #state{rollback = false}) ->
    redwall_storage_log:remove_above(End, State#state{version = End});
rollback(End, State = #state{engine = Engine, store = Store, rollbacks = Rollbacks}) ->
    ok = atomics:put(State#state.published, ?PUBLISHED_VERSION, End),
    ok = Engine:rollback(Store, End),
    Kept = redwall_storage_log:remove_above(End, State),
    redwall_storage_watches:recheck_all(Kept#state{version = End, rollbacks = Rollbacks + 1}).

%% Raises the oldest version, and removes the versions that no read at or
%% above the oldest version returns. The oldest version stays at or below
%% the version of each copy that another StorageServer reads from this
%% one.
%%
%% The oldest version is published before the versions below it are
%% removed.
%%
%% The engine can remove a part of the versions in each call, so the
%% StorageServer also calls it when the oldest version does not rise. The
%% limit of the engine `ets' depends on the writes since the last call.
advance_oldest(State = #state{window = infinity}) ->
    State;
advance_oldest(State = #state{version = Version, kcv = KCV, oldest = Oldest, window = Window}) ->
    case lowest_with_pins(min(Version - Window, KCV), State#state.pins) of
        Raised when Raised > Oldest ->
            ok = publish_oldest(Raised, State),
            ok = (State#state.engine):advance(State#state.store, Raised),
            State#state{oldest = Raised};
        _ ->
            ok = (State#state.engine):advance(State#state.store, Oldest),
            State
    end.

%% With the planted defect `check_window => false', the oldest version is
%% not published.
publish_oldest(Oldest, #state{check_window = true, published = Published}) ->
    atomics:put(Published, ?PUBLISHED_OLDEST, Oldest);
publish_oldest(_Oldest, #state{check_window = false}) ->
    ok.

%% @private
%% The lowest one of `Version' and of the versions of the copies that
%% other StorageServers read from this one.
lowest_with_pins(Version, Pins) ->
    maps:fold(fun(_Ref, {Pinned, _Timer}, Lowest) -> min(Pinned, Lowest) end, Version, Pins).

%% Ends a copy that another StorageServer reads from this one.
unpin(Ref, State = #state{pins = Pins}) ->
    case maps:take(Ref, Pins) of
        {{_Version, Timer}, Rest} ->
            _ = erlang:cancel_timer(Timer),
            State#state{pins = Rest};
        error ->
            State
    end.

%% Answers the reads that have waited for a version at or below the
%% version of the StorageServer.
answer_waiting(State = #state{version = Applied, waiting = Waiting}) ->
    IsReady = fun({_From, _Query, Version}) -> Version =< Applied end,
    {Ready, Later} = lists:partition(IsReady, Waiting),
    lists:foreach(fun({From, Query, Version}) -> answer(From, Query, Version, State) end, Ready),
    redwall_storage_watches:answer_ready(State#state{waiting = Later}).

%% Answers a read at a version that the StorageServer has applied. A read of
%% several keys can take a long time, so a temporary process performs it as a
%% direct read. The StorageServer accepts records in that time.
answer(From, Query = {key, _Key}, Version, #state{engine = Engine, store = Store}) ->
    gen_server:reply(From, Engine:read(Store, Query, Version)),
    ok;
answer(From, Query, Version, State) ->
    answer_from_process(From, Query, Version, State).

answer_from_process(From, Query, Version, State) ->
    Handle = handle_of(State),
    _ = spawn(fun() -> gen_server:reply(From, direct_reply(Handle, Query, Version)) end),
    ok.

direct_reply(Handle, Query, Version) ->
    try read_direct(Handle, Query, Version) of
        {ok, Result} ->
            Result;
        too_old ->
            {error, transaction_too_old};
        Other ->
            {error, Other}
    catch
        error:badarg ->
            {error, badarg}
    end.

answer_too_old([]) ->
    ok;
answer_too_old([{From, _Query, _Version} | Rest]) ->
    gen_server:reply(From, {error, transaction_too_old}),
    answer_too_old(Rest).

%% The handle for direct reads. `features' has the kinds of read that this
%% StorageServer supports in addition to keys and ranges.
handle_of(#state{engine = Engine, view = View, published = Published, wait = Wait}) ->
    #{
        engine => Engine,
        store => View,
        published => Published,
        wait => Wait,
        features => Engine:features()
    }.

register_with_worker(#state{worker = undefined}) ->
    ok;
register_with_worker(State = #state{worker = Worker}) ->
    CaughtUp =
        case State of
            #state{caught_up = true, epoch = Epoch} -> Epoch;
            #state{caught_up = false} -> undefined
        end,
    redwall_worker:register_storage(Worker, self(), CaughtUp).
