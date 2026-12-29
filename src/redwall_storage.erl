%% @doc The StorageServer.
%%
%% A StorageServer reads the log records from the LogServers, applies the
%% writes of each record to a store with versions, and answers a read at a
%% version. See sections 2.4.3 and 2.4.4 of Zhou et al., "FoundationDB: A
%% Distributed Unbundled Transactional Key Value Store", SIGMOD 2021.
%% `formal/Recovery.tla' models the StorageServer with the actions
%% `SSApply' and `SSFollow'.
%%
%% == Records ==
%%
%% The StorageServer has a version: the LSN of the last record that it has
%% applied. The StorageServer applies a record only when the previous LSN
%% of the record is the version of the StorageServer. The records of all
%% epochs form one chain, because the previous LSN of the first record of
%% an epoch is the Recovery Version.
%%
%% The StorageServer has one request at each LogServer of one epoch that
%% runs (`redwall_log:tail/2'). A LogServer answers when it has a record
%% that the StorageServer has not received from it, or when a Sequencer
%% locks it. After an answer, the StorageServer sends the next request.
%% Each record has its body on k of the LogServers. The StorageServer
%% applies a record when it has received the body.
%%
%% While the StorageServer has no log system, or a LogServer of its epoch
%% is stopped, it reads the coordinated state after 10 ms, and doubles the
%% time with each read up to `poll_ms'. It then follows the first epoch
%% and the epoch after a recovery within some 10 ms.
%%
%% At an interval of `poll_ms', the StorageServer sends a request to each
%% LogServer of the epoch that has received none, because a LogServer can
%% start after the first request. At every tenth interval, the
%% StorageServer sends every request again, because a request or an answer
%% can be lost. At that interval, and when a request to a LogServer of
%% its epoch fails, it also reads the coordinated state: an epoch can end
%% while none of its LogServers can answer that it is stopped.
%%
%% The body of a record of a Proxy is `{batch, Entries}', with one entry
%% for each transaction of the batch, in the order of the batch. The entry
%% of a transaction is a list of mutations (`redwall_epoch:mutation()'):
%% `{set, Key, Value}', `{clear, Key}' and `{clear_range, Begin, End}'.
%% Another entry, and a record with another body, contain no mutation. The
%% StorageServer applies the mutations of an entry in their order. A clear
%% adds a version without a value to each key that has a value. A clear of
%% a range examines the keys of the range. The StorageServer applies the
%% entries in their order. When two transactions of a batch write one key,
%% the StorageServer keeps the value of the later transaction for the
%% version of the batch.
%%
%% == Epochs ==
%%
%% The StorageServer reads the log systems of all epochs from the
%% coordinated state. It reads the coordinated state at its start, and when
%% a LogServer answers that it is stopped. While a LogServer of the epoch
%% is stopped and the coordinated state has no later epoch, the
%% StorageServer reads the coordinated state at the interval of `poll_ms'.
%% The StorageServer reads the records of one epoch at a time, from the
%% LogServers of that epoch. A LogServer of an ended epoch still
%% answers.
%%
%% When the StorageServer learns that the epoch that it reads has ended
%% with the end version `End':
%%
%% <ul>
%% <li>If the version of the StorageServer is above `End', the
%%   StorageServer has applied records that the recovery discarded. The
%%   StorageServer removes every write above `End', and sets its version to
%%   `End'. This is the rollback of the paper (section 2.4.4).</li>
%% <li>If the version is at or above the previous epoch's end version (PEV)
%%   of the next epoch, and not above `End', the StorageServer continues with
%%   the next epoch. The recovery has copied every record above the PEV, up
%%   to `End', to each LogServer of the next epoch.</li>
%% <li>If the version is below the PEV, the StorageServer reads the records
%%   up to the PEV from the LogServers of the ended epoch. Each of these
%%   records has its body on `k' LogServers of that epoch, because every
%%   LogServer has stored it.</li>
%% </ul>
%%
%% A record above the PEV can have its body on one LogServer of the ended
%% epoch only, because the Proxy did not receive the answer of every
%% LogServer. Until 2026-12-28, the StorageServer read the records up to
%% `End' from the ended epoch. After a stop of that LogServer, no
%% StorageServer reached the next epoch, although its LogServers had the
%% record. A log system without a PEV is from that time, and the
%% StorageServer then uses `End' as the PEV.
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
%% <li>For a read by message, a temporary process performs the select as
%%   a direct read and answers the client. The StorageServer applies
%%   records in that time.</li>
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
%% <li>A StorageServer that removes its data, for a copy from a peer or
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
%% == Copy from another StorageServer ==
%%
%% A StorageServer with the option `peers' that starts without data copies
%% the data from another StorageServer, and then reads the log from the
%% version of the copy. Without the copy, a new StorageServer reads every
%% record from the LogServers of every epoch. A LogServer keeps its
%% records in memory, so after the stops of several nodes a record of an
%% earlier epoch can be on no LogServer. FoundationDB copies the data of a
%% shard in the same way (`fetchKeys' and `AddingShard' of
%% `fdbserver/storageserver.actor.cpp'): it reads the data at one version
%% from other StorageServers, and then applies the later mutations.
%%
%% <ol>
%% <li>The new StorageServer asks each peer for the start of a copy
%%   (`copy_start'). A peer without data answers `empty'. A peer with data
%%   answers with the version of the copy: the lower one of its version
%%   and of its Known Committed Version, so no recovery discards a write
%%   of the copy. The peer keeps its oldest version at or below the
%%   version of the copy while the copy is in progress.</li>
%% <li>If a peer has data, the new StorageServer reads the keys of the
%%   peer in pages of 1,000 keys at the version of the copy
%%   (`copy_page'), and writes them to its tables. A temporary process of
%%   the peer reads each page, so the peer applies records in that
%%   time.</li>
%% <li>The new StorageServer then has the version of the copy as its
%%   version and as its oldest version. It reads the log of the epoch of
%%   that version from that version on. A read below that version is
%%   answered with `transaction_too_old'.</li>
%% <li>If every peer that answers is empty, the new StorageServer reads
%%   the log from the start. This is the case at the start of a new
%%   cluster.</li>
%% <li>If no peer answers, or a peer stops during the copy, the new
%%   StorageServer removes the copied keys and starts again after 200
%%   ms.</li>
%% </ol>
%%
%% A StorageServer that reads the log can also need a copy later. It reads
%% an epoch that has ended, and the LogServers with the records that it
%% needs do not run, or it is cut off from them. A StorageServer with peers
%% that reads an ended epoch asks its peers in two cases:
%%
%% <ul>
%% <li>At an interval of `poll_ms', if it has applied no record since the
%%   interval before, and no LogServer of the epoch can send a record: each
%%   of them does not run, has failed to answer the last request, or has
%%   sent its last record.</li>
%% <li>At every tenth interval, if it has applied no record since the tenth
%%   interval before.</li>
%% </ul>
%%
%% If a peer has a copy above its version, the StorageServer removes its
%% data and copies. A read of its old data is then answered with
%% `transaction_too_old'.
%%
%% The first case occurs after a recovery. A peer that has not read the end
%% of the ended epoch offers a copy at its Known Committed Version, which
%% can be below the end version of that epoch. The records between the two
%% versions are on no LogServer if the LogServers of that epoch have
%% stopped. The peer reads the next epoch shortly after that, and then
%% offers a later copy.
%%
%% A StorageServer that copies does not answer a read, and answers
%% `not_ready' to the start of a copy. The peer ends a copy without a
%% page for 30 seconds.
%%
%% Limitations: the copy has every key of the peer, and the peer keeps the
%% versions above the version of the copy for the time of the copy.
%%
%% == Pop ==
%%
%% The LogServers discard the records that every StorageServer of the
%% cluster has stored (see "Pop" in {@link redwall_cluster_controller}
%% and in {@link redwall_log}).
%%
%% <ul>
%% <li>The ClusterController asks the StorageServer for its stored version
%%   (`stored/2'). The stored version is the lowest one of the version of
%%   the StorageServer, of its Known Committed Version, and of the version
%%   of each copy that another StorageServer reads from this one. No
%%   recovery discards a record at or below the stored version, and no
%%   rollback removes one. A StorageServer that copies from a peer answers
%%   `not_ready'.</li>
%% <li>The answer has the generation of the coordinated state that the
%%   StorageServer has read. After a reset of the database the versions
%%   start again, so the ClusterController uses only the answers with the
%%   generation that it has read itself.</li>
%% <li>A LogServer answers `{popped, Popped}' to a request below its
%%   popped version. If `Popped' is at or below the version of the
%%   StorageServer, the StorageServer sends the request again from its
%%   version. Otherwise the StorageServer cannot read the records that it
%%   needs from this LogServer. It asks its peers, and copies from a peer
%%   with a copy above its version. A StorageServer without peers does
%%   not continue.</li>
%% </ul>
%%
%% A StorageServer that starts without data and without a peer with data
%% reads the log from the start. After a pop the LogServers do not have
%% every record. See "Limitations" of the pop in
%% {@link redwall_cluster_controller}.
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
%% several nodes. Each of them has every key. Each of them reads every
%% record from the LogServers, and has its own version, its own oldest
%% version, its own tables and its own rollbacks. A LogServer keeps one
%% request for each StorageServer. The StorageServers send no message to
%% each other.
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
%%   Committed Version that a LogServer has sent with its records. No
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
%% a copy for another StorageServer and the stored version for the pop are
%% at or below it. The StorageServer raises it in two ways:
%%
%% <ul>
%% <li>A LogServer sends its Known Committed Version with its records. A
%%   Proxy sends the Known Committed Version with the next record, so on a
%%   cluster without commits this version stays below the last
%%   record.</li>
%% <li>When the StorageServer has the end version of an ended epoch as its
%%   version, that version is its Known Committed Version. Every record at
%%   or below the end version of an ended epoch is committed. Without this
%%   rule, a StorageServer on a cluster without commits offers a copy at a
%%   version of an earlier epoch, and a new StorageServer cannot read the
%%   records after that version when the LogServers of that epoch do not
%%   run.</li>
%% </ul>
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
%% <li>The StorageServer reads the log systems from the coordinated state.
%%   A StorageServer of FoundationDB receives them from the
%%   ClusterController. This part is not in the paper.</li>
%% <li>The StorageServer does not send a pop to a LogServer. A
%%   StorageServer of FoundationDB pops its tag at each LogServer. In
%%   redwall the ClusterController asks every StorageServer and sends one
%%   pop to the LogServers, because redwall has no tags: every
%%   StorageServer reads every record.</li>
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
        system,
        rollbacks,
        copies,
        resets,
        popped,
        watching,
        watches_fired,
        watches_timed_out
    ]}
).

-export([start/1, start_link/1, stop/1]).
-export([read/3, read/4, read_with_version/4, info/1, stored/2]).
-export([read_range/4, read_range/5, read_range_with_version/5]).
-export([handle/1, kept_handle/1, forget_handle/1, read_direct/3, request/3, versions/1]).
-export([select/4, select_rows/2, scan/4, watch_value/5, watch_request/4]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, handle_continue/2]).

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
    rows_first => boolean(),
    %% The time after which the StorageServer answers `timed_out' to a
    %% watch, and the highest number of watches. See "Watches" in the
    %% module documentation. `watch_trigger => false' plants a defect.
    watch_timeout_ms => pos_integer() | infinity,
    max_watches => non_neg_integer(),
    watch_trigger => boolean(),
    %% `false' plants a defect for the simulation: the end version of an
    %% ended epoch is not a Known Committed Version. See "Known Committed
    %% Version" in the module documentation.
    committed_at_epoch_end => boolean(),
    %% `false' plants a defect for the simulation: the StorageServer reads an
    %% ended epoch up to its end version. See "Epochs" in the module
    %% documentation.
    follow_at_pev => boolean(),
    %% The storage engine: `ets' (the default), or a module with the
    %% behaviour `redwall_storage_engine'. Every StorageServer of a
    %% cluster has the same engine. See "Storage engine" in the module
    %% documentation.
    engine => redwall_storage_engine:engine(),
    %% A registered name for the StorageServer, so that a StorageServer of
    %% another node can name it as a peer: `{Name, Node}'.
    name => atom(),
    %% The registered name of the worker of this node. The StorageServer
    %% registers with the worker, so that the ClusterController has it in
    %% the list of the StorageServers of the cluster
    %% (`redwall_worker:register_storage/2').
    worker => atom(),
    %% The other StorageServers of the cluster, or a function that returns
    %% them. See "Copy from another StorageServer". With the option
    %% `worker' and without this option, the peers are the other
    %% StorageServers of that list.
    peers => [gen_server:server_ref()] | fun(() -> [gen_server:server_ref()] | undefined)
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

%% The number of keys of a page of a copy, the time limit for the answer
%% of a peer to the start of a copy, the time before a new start of a
%% copy, and the time after which a peer ends a copy without a page, in
%% milliseconds.
-define(COPY_PAGE, 1000).
-define(COPY_START_TIMEOUT_MS, 1000).
-define(COPY_RETRY_MS, 200).
-define(COPY_PIN_MS, 30000).

-define(TIMEOUT_MS, 5000).
-define(POLL_MS, 500).
-define(MVCC_WINDOW, 5000000).
-define(CSTATE_TIMEOUT_MS, 1000).
%% The StorageServer sends every request again at each tenth interval.
-define(RESEND_TICKS, 10).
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
        %% The number of answers `popped' of a LogServer with a popped
        %% version above the version of the StorageServer. See "Pop" in
        %% the module documentation.
        popped := non_neg_integer(),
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

%% @doc Returns the stored version of the StorageServer, with the
%% generation of the coordinated state that the StorageServer has read and
%% with its version. The LogServers can discard the records at or below
%% the stored version of every StorageServer. See "Pop" in the module
%% documentation. The result is `{error, not_ready}' if the StorageServer
%% copies from a peer or has not read the coordinated state.
-spec stored(gen_server:server_ref(), timeout()) ->
    {ok, #{generation := non_neg_integer(), stored := version(), version := version()}}
    | {error, not_ready}.
stored(Storage, Timeout) ->
    gen_server:call(Storage, stored, Timeout).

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
        committed_at_epoch_end = maps:get(committed_at_epoch_end, Options, true),
        follow_at_pev = maps:get(follow_at_pev, Options, true),
        buffer = gb_trees:empty(),
        published = atomics:new(3, [{signed, true}]),
        requests = gen_server:reqids_new(),
        worker = maps:get(worker, Options, undefined),
        peers = peers_option(Options)
    },
    ok = register_with_worker(State),
    start_copy_or_polling(State).

peers_option(#{peers := Peers}) ->
    Peers;
peers_option(#{worker := Worker}) ->
    Self = self(),
    fun() -> other_storages(Worker, Self) end;
peers_option(_Options) ->
    [].

%% The other StorageServers that the ClusterController has given to the
%% worker of this node, or `undefined' before its first answer.
other_storages(Worker, Self) ->
    case redwall_worker:storages(Worker) of
        undefined ->
            undefined;
        Storages ->
            Storages -- [Self]
    end.

%% A StorageServer with peers reads the log after the copy.
start_copy_or_polling(State = #state{peers = []}) ->
    {ok, start_polling(State)};
start_copy_or_polling(State) ->
    {ok, State#state{copy = probe}, {continue, copy}}.

%% @private
%% One step of the copy from another StorageServer. See "Copy from
%% another StorageServer" in the module documentation.
handle_continue(copy, State = #state{copy = probe}) ->
    probe_peers(probe, State);
handle_continue(copy, State = #state{copy = reprobe}) ->
    probe_peers(reprobe, State);
handle_continue({probed, Answer, Probe}, State) ->
    probed(Answer, Probe, State);
handle_continue(copy, State = #state{copy = Copy}) when is_map(Copy) ->
    read_copy_page(State).

%% A temporary process asks the peers, so that this StorageServer answers
%% the same question of a peer in that time. Two StorageServers that ask
%% each other with a call at the same time would both wait for the time
%% limit of the call.
probe_peers(Probe, State = #state{peers = PeersOption, version = Applied}) ->
    Peers = current_peers(PeersOption),
    {_Pid, Monitor} = spawn_monitor(fun() -> exit({probe, ask_peers(Peers, Applied)}) end),
    {noreply, State#state{copy = {probing, Monitor, Probe}}}.

current_peers(PeersOption) when is_function(PeersOption, 0) ->
    PeersOption();
current_peers(Peers) ->
    Peers.

%% Without a peer, the StorageServer has nothing to copy. `undefined' is
%% the answer of a worker that does not know the StorageServers of the
%% cluster yet, and the StorageServer asks again later.
ask_peers([], _Applied) ->
    empty;
ask_peers(undefined, _Applied) ->
    none;
ask_peers(Peers, Applied) ->
    ask_each_peer(Peers, Applied, none).

%% Asks the peers for the start of a copy, one after another. The result
%% is the first peer with a copy above the version `Applied', `empty' if a
%% peer answered and none has such a copy, or `none' if no peer answered.
ask_each_peer([], _Applied, Answer) ->
    Answer;
ask_each_peer([Peer | Peers], Applied, Answer) ->
    try gen_server:call(Peer, copy_start, ?COPY_START_TIMEOUT_MS) of
        {ok, Ref, Version} when Version > Applied ->
            {ok, Peer, Ref, Version};
        {ok, Ref, _NotAhead} ->
            ok = gen_server:cast(Peer, {copy_done, Ref}),
            ask_each_peer(Peers, Applied, empty);
        empty ->
            ask_each_peer(Peers, Applied, empty);
        {error, _NotReady} ->
            ask_each_peer(Peers, Applied, Answer)
    catch
        exit:_ ->
            ask_each_peer(Peers, Applied, Answer)
    end.

probed({ok, Peer, Ref, Version}, _Probe, State) ->
    start_copy(Peer, Ref, Version, State);
probed(empty, probe, State = #state{published = Published}) ->
    ok = atomics:put(Published, ?PUBLISHED_OLDEST, 0),
    {noreply, start_polling(State#state{copy = undefined, oldest = 0})};
probed(none, probe, State) ->
    _ = erlang:send_after(?COPY_RETRY_MS, self(), copy),
    {noreply, State#state{copy = probe}};
probed(_NoPeerIsAhead, reprobe, State) ->
    {noreply, State#state{copy = undefined}}.

%% The StorageServer removes its own data before the copy. It publishes
%% the version of the copy as its oldest version first, so a direct read
%% of the old data is answered with `too_old'.
start_copy(Peer, Ref, Version, State = #state{published = Published}) ->
    ok = atomics:put(Published, ?PUBLISHED_OLDEST, Version),
    ok = atomics:put(Published, ?PUBLISHED_VERSION, 0),
    ok = (State#state.engine):clear(State#state.store),
    Emptied = without_log_system(redwall_storage_watches:cancel_all(State)),
    Copy = #{peer => Peer, ref => Ref, version => Version, next => first},
    {noreply, Emptied#state{copy = Copy, version = 0, oldest = Version}, {continue, copy}}.

read_copy_page(State = #state{copy = Copy = #{peer := Peer, ref := Ref, next := Next}}) ->
    try gen_server:call(Peer, {copy_page, Ref, Next, ?COPY_PAGE}, ?TIMEOUT_MS) of
        {ok, Rows, done} ->
            finish_copy(Rows, State);
        {ok, Rows, {next, Last}} ->
            ok = load_copy(Rows, State),
            {noreply, State#state{copy = Copy#{next := {after_key, Last}}}, {continue, copy}};
        {error, _Reason} ->
            copy_again(State)
    catch
        exit:_ ->
            copy_again(State)
    end.

%% A read that has waited for the copy with a read version below the
%% version of the copy is too old: the copy has no version below its own.
finish_copy(Rows, State = #state{copy = #{peer := Peer, ref := Ref, version := Version}}) ->
    ok = load_copy(Rows, State),
    ok = gen_server:cast(Peer, {copy_done, Ref}),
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
        checked = -1,
        polled = -1,
        waiting = Waiting
    },
    {noreply, answer_waiting(start_polling(Copied))}.

%% Stores the rows of one page of a copy. With the planted defect
%% `copy_rows => false', the StorageServer stores no row.
load_copy(Rows, #state{engine = Engine, store = Store, copy_rows = true}) ->
    Engine:load(Store, Rows);
load_copy(_Rows, #state{copy_rows = false}) ->
    ok.

%% Removes the copied keys, and starts the copy again later.
copy_again(State = #state{engine = Engine, store = Store}) ->
    ok = Engine:clear(Store),
    _ = erlang:send_after(?COPY_RETRY_MS, self(), copy),
    {noreply, State#state{copy = probe}}.

%% @private
handle_call({read, Key, Version}, From, State) ->
    read_at({key, Key}, Version, From, State);
handle_call({read_range, Begin, End, Version}, From, State) ->
    read_at({range, Begin, End}, Version, From, State);
handle_call({scan, Lower, Upper, Options, Version}, From, State) ->
    read_at({scan, Lower, Upper, Options}, Version, From, State);
handle_call({select, Begin, End, MatchSpec, Limit, Version}, From, State) ->
    read_at({select, Begin, End, MatchSpec, Limit}, Version, From, State);
handle_call({watch, Key, Value, Version}, From, State) ->
    {noreply, redwall_storage_watches:add(Key, Value, Version, From, State)};
handle_call(handle, _From, State) ->
    {reply, handle_of(State), State};
handle_call(copy_start, _From, State) ->
    offer_copy(State);
handle_call({copy_page, Ref, Next, Limit}, From, State) ->
    read_page_for_peer(Ref, Next, Limit, From, State);
handle_call(stored, _From, State) ->
    {reply, stored_version(State), State};
handle_call(info, _From, State) ->
    {reply, info_of(State), State};
handle_call(stop, _From, State) ->
    {stop, normal, ok, State}.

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

%% A StorageServer that copies from a peer itself answers `not_ready'.
%%
%% A StorageServer without data answers `empty', also while it asks its
%% own peers: at the start of a new cluster every StorageServer asks the
%% others, and each of them then reads the log.
%%
%% A StorageServer without a version that is known to be committed answers
%% `empty'. The other StorageServer reads the log from the start, which
%% has every record in this case.
offer_copy(State = #state{copy = Copy}) when is_map(Copy) ->
    {reply, {error, not_ready}, State};
offer_copy(State = #state{version = 0}) ->
    {reply, empty, State};
offer_copy(State = #state{version = Version, kcv = KCV, oldest = Oldest, pins = Pins}) ->
    case min(Version, KCV) of
        Copy when Copy > 0, Copy >= Oldest ->
            Ref = make_ref(),
            Timer = erlang:send_after(?COPY_PIN_MS, self(), {unpin, Ref}),
            {reply, {ok, Ref, Copy}, State#state{pins = Pins#{Ref => {Copy, Timer}}}};
        _NoCommittedVersion ->
            {reply, empty, State}
    end.

%% A temporary process reads the page, and the StorageServer applies
%% records in that time.
read_page_for_peer(Ref, Next, Limit, From, State = #state{pins = Pins}) ->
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

%% A StorageServer that copies from this one reads the log from the
%% version of its copy, so the stored version is at or below that version.
stored_version(#state{copy = Copy}) when is_map(Copy) ->
    {error, not_ready};
stored_version(#state{generation = undefined}) ->
    {error, not_ready};
stored_version(#state{version = Version, kcv = KCV, pins = Pins, generation = Generation}) ->
    Stored = lowest_with_pins(min(Version, KCV), Pins),
    {ok, #{generation => Generation, stored => Stored, version => Version}}.

info_of(State = #state{engine = Engine}) ->
    #{
        version => State#state.version,
        oldest => State#state.oldest,
        epoch => epoch_of(State#state.system),
        rollbacks => State#state.rollbacks,
        copies => State#state.copies,
        copying => State#state.copy =/= undefined,
        resets => State#state.resets,
        popped => State#state.popped,
        watches => redwall_storage_watches:count(State),
        watches_fired => State#state.watches_fired,
        watches_timed_out => State#state.watches_timed_out,
        engine => Engine,
        store => State#state.view,
        durability => Engine:durability()
    }.

epoch_of(#{epoch := Epoch}) ->
    Epoch;
epoch_of(undefined) ->
    undefined.

%% @private
handle_cast({copy_done, Ref}, State) ->
    {noreply, advance_oldest(unpin(Ref, State))};
handle_cast({watch, From = {watch_request, _Pid, _Tag}, Key, Value, Version}, State) ->
    {noreply, redwall_storage_watches:add(Key, Value, Version, From, State)};
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
%% The StorageServer reads no log during a copy. `poll' then only starts
%% its timer again.
handle_info(copy, State = #state{copy = probe}) ->
    {noreply, State, {continue, copy}};
handle_info(
    {'DOWN', Monitor, process, _Pid, Reason},
    State = #state{copy = {probing, Probing, Probe}}
) when Monitor =:= Probing ->
    {noreply, State, {continue, {probed, probe_answer(Reason), Probe}}};
handle_info(poll, State = #state{poll_ms = PollMs, copy = Copy}) when Copy =/= undefined ->
    _ = erlang:send_after(PollMs, self(), poll),
    {noreply, State};
handle_info(copy, State) ->
    {noreply, State};
handle_info({unpin, Ref}, State) ->
    {noreply, advance_oldest(unpin(Ref, State))};
handle_info({watch_timeout, Key, Ref}, State) ->
    {noreply, redwall_storage_watches:time_out(Key, Ref, State)};
handle_info(poll, State) ->
    poll(State);
handle_info(refresh, State) ->
    refresh_early(State);
handle_info(Message, State) ->
    log_answer(Message, State).

probe_answer({probe, Answer}) ->
    Answer;
probe_answer(_Failed) ->
    none.

poll(State0 = #state{poll_ms = PollMs, ticks = Ticks}) ->
    State = refresh_at_poll(State0),
    _ = erlang:send_after(PollMs, self(), poll),
    tail_at_poll(State#state{ticks = Ticks + 1}).

%% The StorageServer also reads the coordinated state at every tenth
%% interval. A LogServer of an ended epoch that does not run, or that is
%% cut off, does not answer that it is stopped. Without this read, the
%% StorageServer would wait for that epoch without an end.
refresh_at_poll(State = #state{ticks = Ticks}) ->
    case waits_for_epoch(State) orelse (Ticks + 1) rem ?RESEND_TICKS =:= 0 of
        true ->
            refresh(State);
        false ->
            State
    end.

%% At every tenth interval, the StorageServer registers with the worker
%% again: the worker of the node can have started after this StorageServer.
%%
%% A stalled StorageServer asks its peers for a copy. Its epoch has ended,
%% and it has applied no record in 10 intervals, or in 1 interval if no
%% LogServer of the epoch can send a record. The records that it needs can
%% be on no LogServer.
%%
%% At every tenth interval, a stalled StorageServer also sends every request
%% again. No peer can have a later copy, and a LogServer that was cut off can
%% then answer. A copy removes the answers to these requests.
tail_at_poll(State = #state{ticks = Ticks, version = Version}) when
    Ticks rem ?RESEND_TICKS =:= 0
->
    ok = register_with_worker(State),
    case is_stalled(State) of
        true ->
            {noreply, (tail_all(State))#state{copy = reprobe}, {continue, copy}};
        false ->
            {noreply, schedule_refresh((tail_all(State))#state{checked = Version})}
    end;
tail_at_poll(State = #state{version = Version, polled = Polled}) ->
    Polling = State#state{polled = Version},
    case Version =:= Polled andalso reads_ended_epoch(State) andalso has_no_log(State) of
        true ->
            {noreply, Polling#state{copy = reprobe}, {continue, copy}};
        false ->
            {noreply, schedule_refresh(tail_new(Polling))}
    end.

%% Whether the StorageServer has the version of the last tenth interval,
%% and reads an epoch that has ended.
is_stalled(State = #state{version = Version, checked = Checked}) ->
    Version =:= Checked andalso reads_ended_epoch(State).

%% Whether the StorageServer has peers, and reads an epoch that has ended.
reads_ended_epoch(#state{peers = Peers, system = System}) ->
    Peers =/= [] andalso is_map(System) andalso is_map_key(end_version, System).

%% Whether no LogServer of the epoch can send a record: each of them does
%% not run, has failed to answer the last request, or has sent its last
%% record.
has_no_log(#state{system = #{logs := Logs}, stopped = Stopped, failed = Failed}) ->
    lists:all(fun(Log) -> redwall_log:ref(Log) =:= undefined end, (Logs -- Stopped) -- Failed).

%% Sends a request to every LogServer of the epoch that runs and has
%% received no request.
tail_new(State = #state{system = undefined}) ->
    State;
tail_new(State = #state{system = #{logs := Logs}, stopped = Stopped, sent = Sent}) ->
    lists:foldl(fun tail/2, State, (Logs -- Stopped) -- maps:keys(Sent)).

refresh_early(State0 = #state{poll_ms = PollMs, refresh_ms = RefreshMs}) ->
    State = refresh(State0#state{refresh_timer = undefined}),
    case waits_for_epoch(State) of
        true ->
            {noreply, schedule_refresh(State#state{refresh_ms = min(PollMs, RefreshMs * 2)})};
        false ->
            {noreply, State#state{refresh_ms = ?REFRESH_MS}}
    end.

%% An error for a request to a LogServer of the epoch: the LogServer does
%% not run, or the connection to its node has ended. The epoch can have
%% ended, so the StorageServer reads the coordinated state.
log_answer(Message, State = #state{requests = Requests}) ->
    case gen_server:check_response(Message, Requests, true) of
        {{reply, {ok, Records, Stopped, KCV}}, Label, Rest} ->
            State1 = State#state{requests = Rest, kcv = max(KCV, State#state.kcv)},
            {noreply, schedule_refresh(advance_oldest(received(Label, Records, Stopped, State1)))};
        {{reply, {popped, Popped}}, Label, Rest} ->
            popped(Label, Popped, State#state{requests = Rest});
        {{error, _Reason}, Label = {Epoch, _Log, _Number}, Rest} when
            Epoch =:= map_get(epoch, State#state.system)
        ->
            Failed = request_failed(Label, State#state{requests = Rest}),
            {noreply, schedule_refresh(refresh(Failed))};
        {_ErrorOrOtherReply, _Label, Rest} ->
            {noreply, State#state{requests = Rest}};
        _NoRequestOrNoReply ->
            {noreply, State}
    end.

%% Records that the last request to a LogServer has failed. The next request
%% to the LogServer removes it from the list (`tail/2').
request_failed(Label = {_Epoch, Log, _Number}, State = #state{failed = Failed}) ->
    case is_last_request(Label, State) of
        true -> State#state{failed = lists:usort([Log | Failed])};
        false -> State
    end.

%% The answer of the LogServer `Log' of `Epoch' to the request `Number'.
received(
    Label = {Epoch, Log, _Number},
    Records,
    Stopped,
    State = #state{system = #{epoch := Current}}
) when Epoch =:= Current ->
    follow_after_answer(Label, Stopped, apply_records(buffer_records(Log, Records, State)));
received(_OtherEpoch, _Records, _Stopped, State) ->
    State.

buffer_records(Log, Records, State = #state{version = Version, cursors = Cursors}) ->
    End = maps:get(end_version, State#state.system, infinity),
    Cursor = highest_lsn(Records, maps:get(Log, Cursors, Version)),
    State#state{
        buffer = add_records(Records, Version, End, State#state.buffer),
        cursors = Cursors#{Log => Cursor}
    }.

highest_lsn([], Highest) ->
    Highest;
highest_lsn([{LSN, _Previous, _Body} | Rest], Highest) ->
    highest_lsn(Rest, max(LSN, Highest)).

add_records([], _Version, _End, Buffer) ->
    Buffer;
add_records([{LSN, Previous, Body} | Rest], Version, End, Buffer) when
    LSN > Version, End =:= infinity orelse LSN =< End
->
    add_records(Rest, Version, End, add_record(LSN, Previous, Body, Buffer));
add_records([_Record | Rest], Version, End, Buffer) ->
    add_records(Rest, Version, End, Buffer).

%% Each record has its body on k of the LogServers. The body from one
%% LogServer replaces the record without a body from another one.
add_record(LSN, Previous, Body, Buffer) ->
    case gb_trees:lookup(LSN, Buffer) of
        none ->
            gb_trees:insert(LSN, {Previous, Body}, Buffer);
        {value, {Buffered, empty}} when Buffered =:= Previous, Body =/= empty ->
            gb_trees:update(LSN, {Previous, Body}, Buffer);
        {value, _} ->
            Buffer
    end.

%% Applies the records of the buffer in the order of the chain.
apply_records(State = #state{buffer = Buffer}) ->
    case gb_trees:is_empty(Buffer) of
        true ->
            answer_waiting(State);
        false ->
            apply_smallest(gb_trees:smallest(Buffer), State)
    end.

%% The rows of a record are written before the version is published.
apply_smallest({LSN, _Record}, State = #state{version = Version, buffer = Buffer}) when
    LSN =< Version
->
    apply_records(State#state{buffer = gb_trees:delete(LSN, Buffer)});
apply_smallest({LSN, {Previous, {body, Body}}}, State = #state{version = Version}) when
    Previous =:= Version
->
    ok = write_and_publish(without_clears(Body, State), LSN, State),
    Applied = State#state{version = LSN, buffer = gb_trees:delete(LSN, State#state.buffer)},
    apply_records(redwall_storage_watches:answer_changed(Body, Applied));
apply_smallest(_BodyNotReceivedOrPreviousRecordNotReceived, State) ->
    answer_waiting(State).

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
    [Mutation || Mutation <- Entry, element(1, Mutation) =:= set];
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

%% After the answer of a stopped LogServer, the StorageServer reads the
%% coordinated state. After another answer, it sends the next request.
follow_after_answer({_Epoch, Log, _Number}, true, State = #state{stopped = Stopped}) ->
    refresh(State#state{stopped = lists:usort([Log | Stopped])});
follow_after_answer(Label = {_Epoch, Log, _Number}, false, State0) ->
    State = follow(State0),
    case is_last_request(Label, State) of
        true ->
            tail(Log, State);
        false ->
            State
    end.

%% The answer `{popped, Popped}' of the LogServer `Log' of `Epoch' to the
%% request `Number': the LogServer has discarded the records at or below
%% `Popped'. See "Pop" in the module documentation.
popped(Label = {Epoch, _Log, _Number}, Popped, State = #state{system = #{epoch := Current}}) when
    Epoch =:= Current
->
    popped_in_epoch(Label, Popped, State);
popped(_OtherEpoch, _Popped, State) ->
    {noreply, State}.

%% With `Popped' at or below its version, the StorageServer has the
%% discarded records. The next request is from its version.
%%
%% Otherwise the LogServer does not have the records that the
%% StorageServer needs. A peer with a copy above the version has them. A
%% StorageServer without a peer does not continue.
popped_in_epoch(Label = {_Epoch, Log, _Number}, Popped, State = #state{version = Version}) when
    Popped =< Version
->
    case is_last_request(Label, State) of
        true ->
            {noreply, tail(Log, State)};
        false ->
            {noreply, State}
    end;
popped_in_epoch(_Label, _Popped, State = #state{copy = undefined, peers = [], popped = Count}) ->
    {noreply, State#state{popped = Count + 1}};
popped_in_epoch(_Label, _Popped, State = #state{copy = undefined, popped = Count}) ->
    {noreply, State#state{copy = reprobe, popped = Count + 1}, {continue, copy}};
popped_in_epoch(_Label, _Popped, State) ->
    {noreply, State}.

%% Whether the StorageServer still reads the epoch of the request, and the
%% request is the last request to its LogServer.
is_last_request({Epoch, Log, Number}, #state{system = #{epoch := Current}, sent = Sent}) ->
    Epoch =:= Current andalso maps:find(Log, Sent) =:= {ok, Number};
is_last_request(_Label, _StateWithoutSystem) ->
    false.

%% Whether the StorageServer has no log system to read: it has none yet,
%% or a LogServer of its epoch is stopped and the next epoch is not known.
waits_for_epoch(#state{system = System, stopped = Stopped}) ->
    System =:= undefined orelse Stopped =/= [].

%% Starts the timer of an early read of the coordinated state, if the
%% StorageServer waits for an epoch. The first epoch and the epoch after a
%% recovery are in the coordinated state some milliseconds after the
%% start of the recovery. With a read only at the interval `poll_ms', a
%% read of a client waits for up to `poll_ms' in that time. The early
%% read is after 10 ms, and the time doubles up to `poll_ms'.
schedule_refresh(State = #state{refresh_timer = undefined}) ->
    #state{poll_ms = PollMs, refresh_ms = RefreshMs} = State,
    case waits_for_epoch(State) of
        true ->
            Timer = erlang:send_after(min(RefreshMs, PollMs), self(), refresh),
            State#state{refresh_timer = Timer};
        false ->
            State#state{refresh_ms = ?REFRESH_MS}
    end;
schedule_refresh(State) ->
    State.

%% Reads the log systems from the coordinated state, and updates the log
%% system that the StorageServer reads.
refresh(State = #state{coordinators = Coordinators, cstate_timeout_ms = Timeout}) ->
    try redwall_cstate:read(Coordinators, Timeout) of
        {ok, CState = #{current := _, old := _}} ->
            follow_cstate(CState, State);
        _Error ->
            State
    catch
        exit:_ ->
            State
    end.

follow_cstate(CState = #{current := Current, old := Old}, State0) ->
    State = follow_generation(CState, State0),
    case Current of
        undefined ->
            State;
        _ ->
            follow(State#state{systems = sort_by_epoch([Current | Old])})
    end.

%% Compares the generation of the coordinated state with the generation
%% of the StorageServer. After a reset of the database the generation is
%% higher, and the StorageServer removes its data: the log systems of its
%% data are not in the coordinated state, and the versions start again.
%% See "Reset" in `redwall_recovery'. A StorageServer that copies from a
%% peer ends the copy first.
follow_generation(#{generation := Generation}, State = #state{generation = undefined}) ->
    State#state{generation = Generation};
follow_generation(
    #{generation := Generation},
    State = #state{generation = Known, copy = undefined}
) when Generation =/= Known ->
    remove_data_after_reset(Generation, State);
follow_generation(_CState, State) ->
    State.

%% A direct read with a read version of the time before the reset finds a
%% version of 0, and a read in progress finds another number of resets.
remove_data_after_reset(Generation, State = #state{published = Published}) ->
    logger:warning(
        "redwall: the StorageServer ~p removes its data at the version ~b, "
        "after the reset ~b of the database.",
        [self(), State#state.version, Generation]
    ),
    ok = atomics:put(Published, ?PUBLISHED_VERSION, 0),
    ok = atomics:add(Published, ?PUBLISHED_RESETS, 1),
    ok = (State#state.engine):clear(State#state.store),
    ok = atomics:put(Published, ?PUBLISHED_OLDEST, 0),
    ok = answer_too_old(State#state.waiting),
    Emptied = without_log_system(redwall_storage_watches:cancel_all(State)),
    Emptied#state{
        generation = Generation,
        resets = State#state.resets + 1,
        version = 0,
        oldest = 0,
        kcv = 0,
        checked = -1,
        polled = -1,
        systems = [],
        waiting = []
    }.

sort_by_epoch(Systems) ->
    lists:sort(fun(#{epoch := EpochA}, #{epoch := EpochB}) -> EpochA =< EpochB end, Systems).

%% Updates the log system that the StorageServer reads from the known log
%% systems and the version.
%%
%% A StorageServer without a log system starts with the epoch of its
%% version: the first epoch without an end version, or with an end version
%% at or above the version. A StorageServer without data starts with the
%% first epoch. A StorageServer with a copy starts with the epoch of the
%% version of the copy.
follow(State = #state{systems = []}) ->
    State;
follow(State = #state{system = undefined, systems = Systems, version = Version}) ->
    [First | _] = [System || System <- Systems, ends_at_or_above(System, Version)],
    follow(start_epoch(First, State));
follow(State = #state{system = #{epoch := Epoch}, systems = Systems}) ->
    case [System || System = #{epoch := Other} <- Systems, Other =:= Epoch] of
        [Ended = #{end_version := End}] ->
            follow_ended_epoch(Ended, End, State);
        _CurrentEpoch ->
            State
    end.

ends_at_or_above(#{end_version := End}, Version) ->
    Version =< End;
ends_at_or_above(_SystemWithoutEnd, _Version) ->
    true.

%% The StorageServer has learned that the epoch that it reads has ended
%% with the end version `End'. See "Epochs" in the module documentation.
%% The coordinated state has the next epoch, because the epoch has an end
%% version. `Start' is the previous epoch's end version of the next epoch.
%% With the planted defect `follow_at_pev => false', `Start' is `End'.
follow_ended_epoch(Ended, End, State = #state{version = Version}) when Version > End ->
    follow(rollback(End, State#state{system = Ended}));
follow_ended_epoch(Ended = #{epoch := Epoch}, End, State = #state{version = Version}) ->
    [Next | _] = [System || System = #{epoch := Later} <- State#state.systems, Later > Epoch],
    case follow_from(Next, End, State) of
        Start when Version >= Start ->
            follow(start_epoch(Next, State#state{kcv = kcv_at_epoch_end(Version, State)}));
        _AboveVersion ->
            read_ended_epoch(Ended, End, State)
    end.

follow_from(Next, End, #state{follow_at_pev = true}) ->
    maps:get(previous_epoch_end_version, Next, End);
follow_from(_Next, End, #state{follow_at_pev = false}) ->
    End.

read_ended_epoch(Ended, End, State = #state{buffer = Buffer}) ->
    UpToEnd = [Record || Record = {LSN, _} <- gb_trees:to_list(Buffer), LSN =< End],
    State#state{system = Ended, buffer = gb_trees:from_orddict(UpToEnd)}.

%% No recovery discards a record at or below the end version of an ended
%% epoch, so the version of the StorageServer is committed. See "Known
%% Committed Version" in the module documentation. With the planted defect
%% `committed_at_epoch_end => false', the Known Committed Version does not
%% change.
kcv_at_epoch_end(Version, #state{committed_at_epoch_end = true, kcv = KCV}) ->
    max(KCV, Version);
kcv_at_epoch_end(_Version, #state{committed_at_epoch_end = false, kcv = KCV}) ->
    KCV.

%% Starts to read the log system `System'.
start_epoch(System, State) ->
    tail_all(State#state{
        system = System,
        buffer = gb_trees:empty(),
        sent = #{},
        cursors = #{},
        stopped = [],
        failed = []
    }).

%% Removes every write above `End'. A removed write can be the reason that
%% the value of a watch did not differ, so the StorageServer reads the key
%% of every watch again. With the planted defect `rollback => false', the
%% StorageServer keeps the writes.
rollback(End, State = #state{rollback = false}) ->
    State#state{version = End, buffer = gb_trees:empty()};
rollback(End, State = #state{engine = Engine, store = Store, rollbacks = Rollbacks}) ->
    ok = atomics:put(State#state.published, ?PUBLISHED_VERSION, End),
    ok = Engine:rollback(Store, End),
    redwall_storage_watches:recheck_all(State#state{
        version = End, buffer = gb_trees:empty(), rollbacks = Rollbacks + 1
    }).

%% Sends a request to every LogServer of the epoch that runs and has not
%% answered that it is stopped.
tail_all(State = #state{system = undefined}) ->
    State;
tail_all(State = #state{system = #{logs := Logs}, stopped = Stopped}) ->
    lists:foldl(fun tail/2, State, Logs -- Stopped).

%% The request is from the version at the least. The LogServer can have
%% discarded the records below the version.
tail(Log, State = #state{system = #{epoch := Epoch}, version = Version}) ->
    case redwall_log:ref(Log) of
        undefined ->
            State;
        Pid ->
            #state{requests = Requests, sent = Sent, cursors = Cursors} = State,
            Number = maps:get(Log, Sent, 0) + 1,
            After = max(maps:get(Log, Cursors, Version), Version),
            Label = {Epoch, Log, Number},
            State#state{
                requests = gen_server:send_request(Pid, {tail, After}, Label, Requests),
                sent = Sent#{Log => Number},
                failed = lists:delete(Log, State#state.failed)
            }
    end.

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

%% Answers a read at a version that the StorageServer has applied. A
%% select can read many rows, so a temporary process performs the select
%% as a direct read, and the StorageServer applies records in that time.
answer(From, Query = {select, _Begin, _End, _MatchSpec, _Limit}, Version, State) ->
    answer_from_process(From, Query, Version, State);
answer(From, Query, Version, #state{engine = Engine, store = Store}) ->
    gen_server:reply(From, Engine:read(Store, Query, Version)),
    ok.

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

%% The state without the log system that the StorageServer reads, and
%% without the records and the requests of that log system.
without_log_system(State) ->
    State#state{
        system = undefined,
        buffer = gb_trees:empty(),
        requests = gen_server:reqids_new(),
        sent = #{},
        cursors = #{},
        stopped = [],
        failed = []
    }.

%% Starts the timer of `poll', if it does not run.
start_polling(State = #state{polling = false}) ->
    self() ! poll,
    State#state{polling = true};
start_polling(State) ->
    State.

register_with_worker(#state{worker = undefined}) ->
    ok;
register_with_worker(#state{worker = Worker}) ->
    _ = redwall_worker:register_storage(Worker, self()),
    ok.
