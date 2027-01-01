%% @doc The client of redwall.
%%
%% The functions have the names, the arguments and the results of erlfdb
%% (https://github.com/foundationdb-beam/erlfdb, version 1.2.3), so that
%% redwall can replace erlfdb in an application later. The tags of the
%% errors differ. See "Errors" below. This module has the basic functions
%% only. See "Limitations" below.
%%
%% == Example ==
%%
%% ```
%% Db = redwall:open(#{proxy => Proxy, storage => Storage}),
%% redwall:transactional(Db, fun(Tx) ->
%%     Balance = redwall:wait(redwall:get(Tx, account)),
%%     redwall:set(Tx, account, Balance + 1)
%% end).
%% '''
%%
%% == Transaction ==
%%
%% A transaction of erlfdb is a mutable object of the C library of
%% FoundationDB. A transaction of redwall is an ETS table of type
%% `ordered_set'. The table is `public', so several processes can use one
%% transaction, as with erlfdb. The table has these rows:
%%
%% <ul>
%% <li>`{read_version, Version}': the read version, from the first read
%%   on.</li>
%% <li>`{{r, Key}}' and `{{rr, N}, Begin, End}': the read conflict keys and
%%   the read conflict ranges.</li>
%% <li>`{{w, Key}, Change}': the change of each written key, for the reads of
%%   the same transaction.</li>
%% <li>`{{cr, N}, Begin, End}': the cleared key ranges.</li>
%% <li>`{{m, N}, Mutation}': the mutations in their order.</li>
%% </ul>
%%
%% The table ends with the process that created the transaction.
%% `transactional/2' deletes the table when it returns.
%%
%% == Reads ==
%%
%% <ul>
%% <li>The first read asks the Proxy for a read version. Every read of the
%%   transaction uses this version.</li>
%% <li>A read returns a write of the same transaction (paper, section
%%   2.4.1). Such a read adds no read conflict key.</li>
%% <li>Another read goes to a StorageServer. See "StorageServers"
%%   below.</li>
%% <li>A read of a transaction adds a read conflict key or a read conflict
%%   range. A read of a snapshot (`snapshot/1') adds none.</li>
%% <li>A read that waits for a process returns a future. See "Futures"
%%   below.</li>
%% </ul>
%%
%% == Atomic operations ==
%%
%% An atomic operation changes the value of a key without a read of the key by
%% the client. The transaction gets no read conflict key, so two transactions
%% with an atomic operation on one key do not conflict with each other. The
%% operation is a write of the key, so a transaction that reads the key conflicts
%% with it.
%%
%% ```
%% ok = redwall:add(Tx, [counter], 1),
%% ok = redwall:add(Tx, [fdb_counter], <<1:64/little>>)
%% '''
%%
%% `add/3', `bit_and/3', `bit_or/3', `bit_xor/3', `min/3' and `max/3' take an
%% integer or a binary. `byte_min/3' and `byte_max/3' take a binary.
%% `atomic_op/4' also has the operations `append_if_fits' and
%% `compare_and_clear'. {@link redwall_atomic} describes each operation.
%%
%% <ul>
%% <li>With a binary, the operation gives the result of FoundationDB.</li>
%% <li>With an integer, the value of the key is an Erlang integer. This is a
%%   difference from erlfdb, which encodes the integer as a binary of 8
%%   bytes.</li>
%% <li>An operation does not change a value of another type, for example a
%%   binary value with an integer argument. The client gets no error.</li>
%% <li>A read after the operation in the same transaction returns the value with
%%   the operation. The read can need the stored value. It then adds a read
%%   conflict key as another read does. A read of a snapshot adds none.</li>
%% <li>A transaction that is committed and gets the error 1021 can be applied
%%   twice by `transactional/2'. An `add' is then applied twice. An idempotency
%%   id prevents this. See "Idempotency".</li>
%% </ul>
%%
%% == Versionstamps ==
%%
%% The versionstamp of a transaction is its commit version and its index in the
%% batch. No other transaction has the same versionstamp, and the versionstamps
%% are in the order of the commits. The database puts the versionstamp in the key
%% or in the value at the commit:
%%
%% ```
%% Stamp = redwall_versionstamp:incomplete(),
%% ok = redwall:set_versionstamped_key(Tx, [log, Stamp], Entry),
%% ok = redwall:set_versionstamped_value(Tx, [last_change], Stamp),
%% ok = redwall:set_versionstamped_key_value(Tx, [queue, Stamp], {job, Stamp})
%% '''
%%
%% The committed term has `{versionstamp, CommitVersion, Index}' in the place of
%% `Stamp'. `set_versionstamped_key_value/3' puts one versionstamp in the key and
%% in the value of one mutation. FoundationDB has no such operation. A template is
%% a term with one incomplete versionstamp, or a binary in the format of
%% FoundationDB. See {@link redwall_versionstamp}.
%%
%% <ul>
%% <li>Two versionstamped keys of one transaction have the same versionstamp. If
%%   the other elements of the keys are also the same, the second key replaces the
%%   first one. `redwall_versionstamp:incomplete/1' with `get_next_tx_id/1' gives
%%   different keys.</li>
%% <li>The order of the versionstamps ends at a reset of the database (see
%%   {@link redwall_recovery}). A reset removes every key, and the later commit
%%   versions can be below the earlier ones.</li>
%% </ul>
%%
%% == Reads after a versionstamped write ==
%%
%% The client does not know the versionstamp before the commit. A read in the
%% same transaction raises 1036, `accessed_unreadable', as in FoundationDB, if it
%% needs one of these keys:
%%
%% <ul>
%% <li>The key of `set_versionstamped_value/3', until the transaction sets or
%%   clears the key.</li>
%% <li>A key that a versionstamped key of the transaction can become. These are
%%   the keys from the template with the version after the read version to the
%%   template with the highest version. If the read version is not known at the
%%   time of the write, the keys start at version 0. A `clear_range/3' of all of
%%   these keys makes them readable.</li>
%% </ul>
%%
%% A range read with a limit does not need the keys after its last key. A read of
%% a snapshot also raises the error. FoundationDB has transaction options that
%% turn the error off, and redwall has none.
%%
%% == Futures ==
%%
%% An operation that needs an answer of another process sends its request,
%% and returns a future. `wait/1' returns the result of the future, or
%% raises its error. An application starts several operations before it
%% waits for the first one, so that their requests are in progress at the
%% same time:
%%
%% ```
%% Futures = [redwall:get(Tx, Key) || Key <- Keys],
%% Values = redwall:wait_for_all(Futures)
%% '''
%%
%% These functions can return a future: `get/2', `get_key/2',
%% `get_read_version/1', `commit/1' and `on_error/2'. `get_range/4',
%% `select/5' and `get_range_startswith/3' wait for their result, as in erlfdb, and can return a future with the option
%% `{wait, false}'. `watch/2,3' always returns a future. See "Watches".
%%
%% <ul>
%% <li>An operation returns its result, and not a future, if it needs no
%%   answer: a read of a key that the transaction has written, a read
%%   from an ETS table on this node after the read version is known, and
%%   a commit without a mutation. `wait/1' returns an argument that is not
%%   a future. An application must therefore call `wait/1' for each
%%   result.</li>
%% <li>The first operation that needs the read version asks the Proxy for
%%   it. The operations that start before the answer use the same request.
%%   Their reads are sent together when the process receives the read
%%   version.</li>
%% <li>A read returns the state of the keys at its start. It does not
%%   return a later write of the transaction.</li>
%% <li>`get/2' adds its read conflict key at its start. Another read adds
%%   its read conflicts when it has its result, because the conflicts
%%   depend on the result. A read whose result the application does not
%%   ask for can add no read conflict.</li>
%% <li>Only the process that started an operation can wait for its future.
%%   In another process, `wait/1' raises `{not_owner, Pid}' until the
%%   future is ready.</li>
%% <li>The process receives the answers in `wait/1,2', `is_ready/1',
%%   `block_until_ready/1', `wait_for_any/1,2' and `wait_for_all/1,2'. No
%%   other process works on the future. A read that needs a second
%%   request, for example at the next StorageServer, sends it in one of
%%   these functions.</li>
%% <li>After `reset/1', `cancel/1' and the end of `transactional/2', the
%%   futures of the transaction have the error 1025. An answer that
%%   arrives later does not stay in the mailbox of the process that ended
%%   the transaction.</li>
%% </ul>
%%
%% == Watches ==
%%
%% `watch/2' creates a watch on a key, and returns a future. The future
%% becomes ready when the value of the key differs from the value that the
%% transaction read. The design is the design of FoundationDB 7.3
%% (`ReadYourWritesTransaction::watch' of
%% `fdbclient/ReadYourWrites.actor.cpp', and `Transaction::watch',
%% `setupWatches' and `watchValue' of `fdbclient/NativeAPI.actor.cpp').
%%
%% In the transaction:
%%
%% <ul>
%% <li>`watch/2' reads the key as `get/2' does, and does not wait for the
%%   value. The value of the watch is the result: the value at the read
%%   version, or the write of this transaction. The read adds a read
%%   conflict key. `commit/1' waits for the value before it sends the
%%   commit, and raises the error of a read that failed.</li>
%% <li>A later set or clear of the key in the same transaction with
%%   another value makes the future ready at once. The set or the clear
%%   waits for the value of the watch, if the value is not known, and
%%   raises the error of a read that failed.</li>
%% <li>The watch starts when the transaction commits. Its version is the
%%   commit version, or the read version for a transaction without a
%%   mutation. `transactional/2' commits a transaction with a watch also
%%   when the transaction has no mutation.</li>
%% <li>If the commit fails, the future has the error of the commit. If
%%   the transaction is reset or cancelled before its commit, or the
%%   process that created the transaction ends, the future has the error
%%   1025, `transaction_cancelled'.</li>
%% <li>A database has at most `max_watches' watches whose futures are not
%%   ready (default 10,000, as in FoundationDB). `watch/2' raises 1032,
%%   `too_many_watches', above the limit.</li>
%% </ul>
%%
%% After the commit, one process for each watch does the work of
%% `watchValue':
%%
%% <ol>
%% <li>The process sends the key, the value and the version to a
%%   StorageServer (`redwall_storage:watch_value/5'). The StorageServer
%%   answers when the value at its version differs. See "Watches" in
%%   {@link redwall_storage}.</li>
%% <li>After an answer with the version `Changed', the process asks the
%%   Proxy for read versions until one is at or above `Changed'
%%   (`waitForCommittedVersion' of FoundationDB). It then reads the key at
%%   that read version.</li>
%% <li>If the value differs from the value of the watch, the future is
%%   ready. Otherwise a recovery has discarded the record that the
%%   StorageServer answered for, or the value has changed back. The
%%   process sends the watch again with the read version as its
%%   version.</li>
%% <li>After `timed_out', after `watch_cancelled', and when the
%%   StorageServer does not answer in `watch_call_timeout_ms' (default
%%   35,000) or is not alive, the process waits, performs the read of
%%   step 2, and sends the watch again. The waits are 10 ms, 1,000 ms
%%   (`WATCH_POLLING_TIME') and 10 ms. After a failed request, the next
%%   request goes to the next StorageServer.</li>
%% </ol>
%%
%% The guarantees are the guarantees of FoundationDB:
%%
%% <ul>
%% <li>If the value of the key differs from the value of the watch from
%%   some commit on, the future becomes ready.</li>
%% <li>If the value changes and changes back, the future can stay not
%%   ready.</li>
%% <li>When a future is ready without an error, a read at a read version
%%   at or above the version of the watch returned another value.</li>
%% </ul>
%%
%% The future is `{redwall_future, Reference, Watch}'. When the future
%% becomes ready, or gets an error, the process `To' receives the message
%% `{Reference, ready}', as with erlfdb. `To' is the caller of `watch/2',
%% or the process of the option `to' of `watch/3'. `wait/1,2', `is_ready/1',
%% `get_error/1', `get/1', `cancel/1,2', `wait_for_any/1,2' and
%% `wait_for_all/1,2' take the future. A watch ends when its future is
%% ready or cancelled, and when the process `To' ends.
%%
%% Departures from FoundationDB:
%%
%% <ul>
%% <li>Step 3 is a read of the key. FoundationDB compares versions: the
%%   future is ready if the read version is less than 50,000,000 versions
%%   above `Changed', because a recovery adds 100,000,000 versions. In
%%   redwall a discarded record can be 1 version below the first version
%%   of the next epoch (see {@link redwall_sequencer}), so the comparison
%%   of versions does not show a recovery.</li>
%% <li>The process performs the read of step 2 also after a failed
%%   request. A watch therefore also becomes ready when no StorageServer
%%   has answered that the value differs.</li>
%% <li>Each watch has its own process and its own request. The client of
%%   FoundationDB keeps one request for each key, and the watches of a
%%   database on the key share it.</li>
%% <li>After a reset of the database (see {@link redwall_recovery}), the
%%   read versions are of a later generation than the version of the watch
%%   (see {@link redwall_sequencer}). The future is then ready.</li>
%% <li>A future of FoundationDB is cancelled when the application drops
%%   it. A watch of redwall ends with the process `To'.</li>
%% </ul>
%%
%% `watch_verify => false' of `open/1' plants a defect for the simulation:
%% the future is ready after the answer of the StorageServer, without the
%% read of step 2.
%%
%% == StorageServers ==
%%
%% A database names one StorageServer or several. Each StorageServer has
%% every key (see {@link redwall_storage}), so each of them can answer
%% each read. A read uses the StorageServers in this way:
%%
%% <ol>
%% <li>The read puts the StorageServers in an order. The first one is
%%   selected by a hash of the read version, so that the transactions use
%%   the StorageServers in equal parts, and the reads of one transaction
%%   start at the same StorageServer.</li>
%% <li>The read tries each StorageServer on the node of the caller, in the
%%   order. It reads the ETS table of the StorageServer in the process of
%%   the caller, without a message
%%   (`redwall_storage:read_direct/3'). The first direct read of a
%%   StorageServer on a node asks for its handle with a message, and the
%%   node keeps the handle. A StorageServer that has applied
%%   the read version gives the result. An ETS table cannot be read from
%%   another node.</li>
%% <li>If no StorageServer gave a result, the read sends a message to each
%%   StorageServer in the order, with the StorageServers on the node of
%%   the caller first. A StorageServer that is behind, for example after its
%%   start, answers at once that it is behind, and the read continues with the
%%   next one. Another StorageServer process
%%   waits for the read version. If no StorageServer gave a result, the read
%%   sends a message to each StorageServer that is behind, and waits. The read
%%   has 5 seconds in total, in equal
%%   parts for the StorageServers. When a StorageServer is not alive, or
%%   does not answer in its part of the time, the read continues with the
%%   next one.</li>
%% <li>When a StorageServer answers that the read version is too old, the
%%   read raises 1007 and tries no other StorageServer.</li>
%% <li>When no StorageServer answered, the read raises 1009 if a
%%   StorageServer did not answer in time, and 1037 otherwise.</li>
%% </ol>
%%
%% The option `direct => false' of `open/1' turns step 2 off.
%%
%% The client of FoundationDB chooses a StorageServer of the team from a
%% model of the latency of each one, and sends a second request to another
%% one when the first is slow (`fdbrpc/LoadBalance.actor.h'). It tries the
%% next StorageServer after a failed delivery and after `process_behind',
%% and returns `future_version' and `transaction_too_old' to the caller.
%% redwall has no model of the latency and no second request. A
%% StorageServer of redwall does not answer `future_version'. If a
%% StorageServer that is not behind does not answer, the client continues
%% with the next StorageServer after its part of the time.
%%
%% == Errors ==
%%
%% A function raises `error({redwall_error, Code})' with the error code of
%% FoundationDB. The tag is a difference from erlfdb, which raises
%% `error({erlfdb_error, Code})'. The tuple layer, in
%% the application `redwall_tuple', raises
%% `error({redwall_tuple_error, Reason})', and the tuple layer of erlfdb
%% raises `error({erlfdb_tuple_error, Reason})'. An application that comes
%% from erlfdb must change the two tags in its `catch' clauses. A clause
%% with a tag of erlfdb compiles and does not match.
%%
%% The codes are from `flow/include/flow/error_definitions.h' of
%% FoundationDB 7.3:
%%
%% <ul>
%% <li>1007, `transaction_too_old': the read version is below the MVCC
%%   window of the Resolver or of the StorageServer.</li>
%% <li>1009, `future_version': the StorageServer did not reach the read
%%   version in time.</li>
%% <li>1020, `not_committed': the transaction has a conflict.</li>
%% <li>1021, `commit_unknown_result': the transaction is committed or is
%%   not committed.</li>
%% <li>1022, `commit_unknown_result_fatal': the record of the idempotency
%%   id can be removed, so the result of the commit cannot be
%%   determined.</li>
%% <li>1025, `transaction_cancelled'.</li>
%% <li>1032, `too_many_watches', and 1101, `operation_cancelled', for a
%%   cancelled future.</li>
%% <li>1036, `accessed_unreadable': a read needs a key with a versionstamp of
%%   the same transaction. `on_error/2' raises it again.</li>
%% <li>1037, `process_behind': the Proxy does not answer, or no
%%   StorageServer is alive. The
%%   transaction is not committed. FoundationDB has this code for a StorageServer that is
%%   behind. The client of FoundationDB waits for a new Proxy instead of
%%   raising an error.</li>
%% </ul>
%%
%% `on_error/2' follows `Transaction::onError' of
%% `fdbclient/NativeAPI.actor.cpp':
%%
%% <ul>
%% <li>For 1020, 1021 and 1037 it resets the transaction and waits for a
%%   random part of the backoff. The backoff starts at 1 ms, doubles with
%%   each error and is at most 100 ms. The options `retry_delay_ms' and
%%   `max_retry_delay_ms' of `open/1' change the two values.</li>
%% <li>For 1007 and 1009 it resets the transaction and waits for 10
%%   ms.</li>
%% <li>For another code it raises the error again.</li>
%% </ul>
%%
%% `transactional/2' runs the function again after `on_error/2' returns.
%% After 1021 the first attempt can be committed, so the function must
%% give the same result when it runs twice, unless the transaction has an
%% idempotency id.
%%
%% == Idempotency ==
%%
%% A transaction with an idempotency id is not applied two times by
%% `transactional/2'. The option `automatic_idempotency => true' of
%% `open/1' gives an id to every transaction of the database, and
%% `set_option(Tx, automatic_idempotency)' gives one to a transaction.
%% FoundationDB has the transaction option `AUTOMATIC_IDEMPOTENCY' for
%% this (`design/idempotency_ids.md'). See {@link redwall_idempotency}
%% for the keys.
%%
%% <ol>
%% <li>`commit/1' adds the mutation `{set_versionstamp, Key}' for the key
%%   of the id, and the lock key of the id as a read conflict key. A
%%   committed transaction therefore has a record with its commit version
%%   in the database.</li>
%% <li>When the commit has no answer, `commit/1' does not raise 1021. It
%%   commits a transaction that clears the lock key of the id. After this
%%   commit, the first transaction cannot commit: the Resolver rejects it
%%   for its read conflict key. A commit before it is visible to a later
%%   read.</li>
%% <li>`commit/1' then reads the record of the id. With the record, the
%%   transaction is committed, and `commit/1' returns `ok' with the commit
%%   version of the record. Without the record, the transaction is not
%%   committed and cannot commit, and `commit/1' raises 1007, so that
%%   `transactional/2' runs the function again.</li>
%% <li>The two steps are repeated until they have an answer, also while
%%   no Proxy runs. `commit/1' does not return in that time.</li>
%% <li>After a commit with an answer, the client tells the Proxy that the
%%   record is not needed (`redwall_epoch:expire/2'), and the Proxy
%%   clears it with its next batch. The Proxy also removes the records
%%   that are older than `idempotency_min_age_ms' (default 1 hour), and
%%   records that time. A client whose id is older than that time cannot
%%   determine the result, and `commit/1' raises 1022,
%%   `commit_unknown_result_fatal'.</li>
%% </ol>
%%
%% A transaction with an id has one more mutation and one more read
%% conflict key. A transaction with an id and without a read asks the
%% Proxy for a read version at its commit, because the read conflict key
%% needs one. The transaction keeps its id over `on_error/2', and gets
%% a new id after a commit.
%%
%% == Profiles ==
%%
%% A profile is a set of client options for one kind of StorageServer.
%% `open/1' takes the profile in the option `profile', and `profile/1'
%% returns its options. An option of `open/1' replaces the option of the
%% profile.
%%
%% The only profile is `default'. The StorageServer of redwall keeps the data
%% in ETS tables in memory, and a commit takes about 0.2 ms with it. The first
%% backoff after a conflict is therefore 1 ms, and the highest backoff is
%% 100 ms. The values are from the benchmark of 2026-11-23. The values of
%% FoundationDB are 10 ms and 1,000 ms.
%%
%% A StorageServer with another store can need other values, and gets a
%% profile of its own. A profile is not taken from FoundationDB. This part
%% is not in the paper.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>A read, a commit or `on_error/2' sends no message `{Reference,
%%   ready}'. In erlfdb, each future sends this message. Only a watch of
%%   redwall sends it.</li>
%% <li>After a commit without an answer, a transaction with an idempotency
%%   id determines the result inside the function that receives the end of
%%   the wait. `is_ready/1' can therefore wait in this case, and
%%   `{timeout, Ms}' does not limit the time.</li>
%% <li>`wait_for_any/1,2' with futures of watches and of other operations
%%   examines the futures of the watches every 10 ms.</li>
%% <li>`get_range/4' has the options `limit', `reverse' and `snapshot'
%%   of erlfdb. A database with the kind `any' has no key selectors. See
%%   the documentation of `get_range/4' and of `get_key/2'.</li>
%% <li>The module has no tenants and no `get_last_error/0'. The only transaction
%%   option is `automatic_idempotency'.</li>
%% <li>A database is a Proxy and a list of StorageServers that the caller
%%   names. redwall has no process that tells a client which Proxy and
%%   which StorageServers run.</li>
%% <li>A key and a value are Erlang terms. A key and a value of erlfdb are
%%   binaries. The option `keys' of `open/1' gives a database keys of one
%%   kind: `list' or `binary'. A list key and a binary key have the
%%   property of a key of the tuple layer that the keys with a common
%%   prefix are one key range. See {@link redwall_key}.</li>
%% <li>A transaction that `create_transaction/1' returns keeps its table
%%   until its process ends. erlfdb frees a transaction when no process
%%   has a reference to it.</li>
%% <li>The transaction has no limit of time or of size on the client. The
%%   MVCC window gives the limit of 5 seconds for a read.</li>
%% <li>Two processes that use one transaction at the same time get no
%%   error. FoundationDB raises `used_during_commit' in some of these
%%   cases.</li>
%% </ul>
-module(redwall).

-include("redwall_eta.hrl").

%% `get/1' of this module is `erlfdb:get/1', the result of a future.
-compile({no_auto_import, [get/1]}).

-export([start_cluster/2, stop_cluster/1]).
-export([open/0, open/1, profile/1, create_transaction/1, transactional/2, snapshot/1]).
-export([get/2, get_range/3, get_range/4, get_key/2, select/4, select/5]).
-export([set/3, clear/2, clear_range/3]).
-export([add/3, bit_and/3, bit_or/3, bit_xor/3, min/3, max/3, byte_min/3, byte_max/3, atomic_op/4]).
-export([set_versionstamped_key/3, set_versionstamped_value/3, set_versionstamped_key_value/3, get_next_tx_id/1]).
-export([get_range_startswith/2, get_range_startswith/3, clear_range_startswith/2]).
-export([commit/1, reset/1, cancel/1, cancel/2, on_error/2, wait/1, wait/2, set_option/2]).
-export([watch/2, watch/3, get_and_watch/2, set_and_watch/3, clear_and_watch/2, has_watches/1]).
-export([is_ready/1, get_error/1, get/1, block_until_ready/1]).
-export([wait_for_any/1, wait_for_any/2, wait_for_all/1, wait_for_all/2]).
-export([get_read_version/1, set_read_version/2, get_committed_version/1, get_versionstamp/1]).
-export([add_read_conflict_key/2, add_read_conflict_range/3, is_read_only/1]).

-export_type([database/0, transaction/0, snapshot/0, key/0, value/0, profile/0]).
-export_type([future/0]).

%% The future of an operation or of a watch. See "Futures" and "Watches" in
%% the module documentation.
-type future() :: redwall_future:future() | redwall_watch:future().

-type key() :: term().
-type value() :: term().
-type version() :: redwall_cstate:version().

%% A process, or a function that returns the process that runs now.
-type server() :: gen_server:server_ref() | fun(() -> gen_server:server_ref() | undefined).

%% One StorageServer, a list of StorageServers, or a function that returns
%% the StorageServers that run now.
-type storage() ::
    gen_server:server_ref()
    | [gen_server:server_ref()]
    | fun(() -> gen_server:server_ref() | [gen_server:server_ref()] | undefined).

-type servers() :: #{
    %% The name of a cluster of the application on this node, in the
    %% place of `proxy' and `storage'. See `redwall_cluster'.
    cluster => redwall_cluster:name(),
    proxy => server(),
    %% The read version batcher of this node. See
    %% `redwall_version_batcher'.
    version_batcher => atom() | pid(),
    storage => storage(),
    direct => boolean(),
    retry_delay_ms => number(),
    max_retry_delay_ms => number(),
    automatic_idempotency => boolean(),
    keys => redwall_key:kind(),
    profile => profile(),
    %% The watches. See "Watches" in the module documentation.
    %% `watch_count' is the counter of the watches of the database, which
    %% `open/1' creates.
    max_watches => non_neg_integer(),
    watch_call_timeout_ms => timeout(),
    watch_verify => boolean(),
    watch_count => atomics:atomics_ref()
}.

-type profile() :: default.

-type database() :: {redwall_database, servers()}.
-type transaction() :: {redwall_transaction, ets:tid()}.
-type snapshot() :: {redwall_snapshot, transaction()}.

-define(IS_DB, {redwall_database, _}).
-define(IS_TX, {redwall_transaction, _}).
-define(IS_SS, {redwall_snapshot, _}).
-define(IS_FUTURE, {redwall_future, _, _}).
-define(IS_TX_FUTURE, {redwall_future, _, {redwall_tx, _, _}}).

%% The time between two examinations of the futures of watches in
%% `wait_for_any/2' with futures of other operations.
-define(MIXED_WAIT_MS, 10).

%% The first backoff and the highest backoff of the profile `default', in
%% milliseconds.
-define(BACKOFF_MS, 1).
-define(MAX_BACKOFF_MS, 100).

-define(UNSUPPORTED_OPERATION, 2108).

%% @doc Starts the processes of the cluster `Name' on this node, with the
%% configuration `Config' (`redwall_cluster:config()'). The redwall
%% application must run. The keys of `Config' are in "Start" in
%% `docs/cluster.md'. The key `coordinators' has a value of the type
%% `redwall_cstate:servers()', for example the result of
%% `redwall_peace:coordinators/1'.
%%
%% The result is `{ok, Pid}' with the supervisor of the cluster,
%% `{error, {already_started, Pid}}' if the cluster runs, or
%% `{error, Reason}' if a process of the cluster does not start. The call
%% raises `{badarg, {cluster, Name}}' if `Name' is not an atom or `Config'
%% is not a map, `{badarg, {coordinators, Value}}' if the key
%% `coordinators' has another value, and `{badarg, {coordinator, Servers}}'
%% if `Config' has the key `coordinator' and the backend starts no
%% coordinators.
-spec start_cluster(redwall_cluster:name(), redwall_cluster:config()) ->
    {ok, pid()} | {error, term()}.
start_cluster(Name, Config) ->
    redwall_sup:start_cluster(Name, Config).

%% @doc Stops the processes of the cluster `Name' on this node, with its
%% coordinator. The roles that the worker of
%% the cluster started on this node for an epoch do not stop. The result
%% is `{error, not_found}' if the cluster does not run.
-spec stop_cluster(redwall_cluster:name()) -> ok | {error, not_found}.
stop_cluster(Name) ->
    redwall_sup:stop_cluster(Name).

%% @doc Returns a database. Without the options `proxy' and `storage', the
%% database uses the worker and the StorageServer of the cluster `cluster'
%% that `start_cluster/2' started on this node (see "Start" in
%% `docs/cluster.md'): the Proxy is the process of the current epoch, and
%% the StorageServers are the StorageServers of the cluster, from the
%% information of the ClusterController that the worker of this node has.
%% A node without a StorageServer of the cluster reads from the
%% StorageServers of other nodes by message. Without the option `cluster',
%% the cluster is the one cluster that runs on this node
%% (`redwall_cluster:default/0'). The call raises `{no_worker, Cluster}'
%% if the node has no worker of the cluster.
%%
%% With the options, the function returns a database for a Proxy and for
%% one StorageServer or several. The Proxy is a process, or a function that
%% returns the process that runs now. `storage' is a process, a list of
%% processes, or a function that returns one of the two. With
%% `direct => false', no read uses the ETS table of a StorageServer.
%%
%% `retry_delay_ms' is the first backoff of `on_error/2' after a conflict,
%% in milliseconds. The default is 1. `DEFAULT_BACKOFF' of FoundationDB is 10.
%% `max_retry_delay_ms' is the highest backoff. The default is 100.
%% `DEFAULT_MAX_BACKOFF' of FoundationDB is 1,000. A longer backoff delays the
%% client after a recovery. FoundationDB has the transaction option
%% `max_retry_delay' for the highest backoff, and no option for the first one.
%%
%% `version_batcher' is a process of {@link redwall_version_batcher} on this
%% node, which asks the Proxy for the read versions. A database of a cluster
%% uses the process of the cluster on this node. Without the option, each
%% transaction of a database with the option `proxy' asks the Proxy itself.
%%
%% `profile' is `default', which is also the default. See "Profiles" in the
%% module documentation. Each option above replaces the
%% option of the profile.
%%
%% `max_watches' is the highest number of watches of the database whose
%% futures are not ready. The default is 10,000. `watch_call_timeout_ms'
%% is the time limit of one request of a watch to a StorageServer. The
%% default is 35,000. See "Watches" in the module documentation.
-spec open(servers()) -> database().
open(Servers = #{proxy := _, storage := _}) ->
    Options = maps:with(
        [
            proxy,
            version_batcher,
            storage,
            direct,
            retry_delay_ms,
            max_retry_delay_ms,
            automatic_idempotency,
            keys,
            max_watches,
            watch_call_timeout_ms,
            watch_verify
        ],
        Servers
    ),
    _ = lists:member(maps:get(keys, Options, any), [any, list, binary]) orelse error(badarg),
    WatchCount = atomics:new(1, [{signed, true}]),
    Profile = profile(maps:get(profile, Servers, default)),
    {redwall_database, maps:merge(Profile, Options#{watch_count => WatchCount})};
open(Servers = #{cluster := Cluster}) ->
    open(maps:merge(local(Cluster), maps:remove(cluster, Servers)));
open(Servers) when is_map(Servers) ->
    open(Servers#{cluster => redwall_cluster:default()}).

%% @equiv open(#{})
-spec open() -> database().
open() ->
    open(#{}).

%% The Proxy and the StorageServers of the cluster `Cluster' for a node
%% that runs the redwall application with a worker of that cluster. The
%% worker has the information of the ClusterController about the
%% database: the process of the current epoch, and the StorageServers of
%% the cluster.
local(Cluster) ->
    Worker = redwall_cluster:worker(Cluster),
    _ = whereis(Worker) =:= undefined andalso error({no_worker, Cluster}),
    #{
        proxy => fun() -> local_proxy(Worker) end,
        version_batcher => redwall_cluster:version_batcher(Cluster),
        storage => fun() -> local_storages(Worker) end
    }.

local_proxy(Worker) ->
    case redwall_worker:db_info(Worker) of
        #{proxies := [Process | _]} ->
            Process;
        _ ->
            undefined
    end.

%% The StorageServers of this node are the first ones, so a read uses the
%% ETS tables of this node if the node has a StorageServer.
local_storages(Worker) ->
    case redwall_worker:storages(Worker) of
        undefined ->
            undefined;
        Storages ->
            {Here, Others} = lists:partition(fun(Pid) -> node(Pid) =:= node() end, Storages),
            Here ++ Others
    end.

%% @doc Returns the client options of a profile.
-spec profile(profile()) ->
    #{direct := boolean(), retry_delay_ms := number(), max_retry_delay_ms := number()}.
profile(default) ->
    #{direct => true, retry_delay_ms => ?BACKOFF_MS, max_retry_delay_ms => ?MAX_BACKOFF_MS}.

-spec create_transaction(database()) -> transaction().
create_transaction(?IS_DB = Db) ->
    redwall_tx:create(Db).

%% @doc Sets an option of the transaction. The only option is
%% `automatic_idempotency'. See "Idempotency" in the module
%% documentation. The transaction keeps the option over `reset/1'.
-spec set_option(transaction(), automatic_idempotency) -> ok.
set_option(?IS_TX = Tx, automatic_idempotency) ->
    redwall_tx:set_option(Tx, automatic_idempotency).

%% @doc Runs `Fun' in a transaction, and commits the transaction. After an
%% error that `on_error/2' accepts, `transactional/2' runs `Fun' again. With
%% a transaction or a snapshot as the first argument, the function runs
%% `Fun' and does not commit.
-spec transactional(
    database() | transaction() | snapshot(), fun((transaction() | snapshot()) -> Result)
) -> Result.
transactional(?IS_DB = Db, Fun) when is_function(Fun, 1) ->
    Tx = create_transaction(Db),
    try
        attempt(Tx, Fun)
    after
        redwall_tx:delete(Tx)
    end;
transactional(?IS_TX = Tx, Fun) when is_function(Fun, 1) ->
    Fun(Tx);
transactional(?IS_SS = Snapshot, Fun) when is_function(Fun, 1) ->
    Fun(Snapshot).

attempt(Tx, Fun) ->
    try
        Result = Fun(Tx),
        ok = commit_if_needed(Tx),
        Result
    catch
        error:{redwall_error, Code} ->
            ok = wait(on_error(Tx, Code)),
            attempt(Tx, Fun)
    end.

%% A transaction with a watch commits also without a mutation, because the
%% watch starts at the commit.
commit_if_needed(Tx) ->
    case is_read_only(Tx) andalso not has_watches(Tx) of
        true ->
            ok;
        false ->
            ok = wait(commit(Tx))
    end.

%% @doc Returns an object for reads without read conflict keys.
-spec snapshot(transaction() | snapshot()) -> snapshot().
snapshot(?IS_TX = Tx) ->
    {redwall_snapshot, Tx};
snapshot(?IS_SS = Snapshot) ->
    Snapshot.

%% @equiv wait(Future, [])
-spec wait(future() | Result) -> Result | term().
wait(Future) ->
    wait(Future, []).

%% @doc Returns the result of a future, or raises its error. The function
%% returns another argument as it is.
%%
%% The process that started an operation can wait for its future. For the
%% future of a watch, the process `To' of the watch can wait: the function
%% waits for the message `{Reference, ready}', and the result is `ok'. The
%% option `{timeout, Ms}' limits the wait, and the function then raises
%% `{timeout, Future}', as erlfdb does. The caller can wait for the future
%% again.
-spec wait(future() | Result, [{timeout, timeout()} | term()]) -> Result | term().
wait(?IS_TX_FUTURE = Future, Options) ->
    redwall_future:wait(Future, proplists:get_value(timeout, Options, infinity));
wait(?IS_FUTURE = Future, Options) ->
    {redwall_future, MsgRef, _Watch} = Future,
    case is_ready(Future) of
        true ->
            ok = flush(MsgRef),
            get(Future);
        false ->
            receive
                {MsgRef, ready} ->
                    get(Future)
            after proplists:get_value(timeout, Options, infinity) ->
                error({timeout, Future})
            end
    end;
wait(Result, _Options) ->
    Result.

%% Removes the message of a future from the mailbox of the caller.
flush(MsgRef) ->
    receive
        {MsgRef, ready} ->
            ok
    after 0 ->
        ok
    end.

%% @doc Whether the future is ready: it has a result or an error, or it
%% is cancelled.
-spec is_ready(future() | term()) -> boolean().
is_ready(?IS_TX_FUTURE = Future) ->
    redwall_future:is_ready(Future);
is_ready({redwall_future, _MsgRef, {_Pid, _Status, _Count}} = Future) ->
    redwall_watch:is_ready(Future);
is_ready(_Result) ->
    true.

%% @doc Returns `ok' for a future that is ready without an error, and
%% `{redwall_error, Code}' for a future with an error. A future that is not
%% ready gives `{redwall_error, 2015}', `future_not_set'.
-spec get_error(future() | term()) -> ok | {redwall_error, integer()}.
get_error(?IS_TX_FUTURE = Future) ->
    redwall_future:get_error(Future);
get_error({redwall_future, _MsgRef, {_Pid, _Status, _Count}} = Future) ->
    redwall_watch:get_error(Future);
get_error(_Result) ->
    ok.

%% @doc Returns the result of a ready future: `ok' for the future of a
%% watch. The function raises the error of the future, and 2015 for a
%% future that is not ready.
-spec get(future() | Result) -> Result | term().
get(?IS_TX_FUTURE = Future) ->
    redwall_future:get(Future);
get(?IS_FUTURE = Future) ->
    case get_error(Future) of
        ok ->
            ok;
        Error ->
            error(Error)
    end;
get(Result) ->
    Result.

%% @doc Waits until the future is ready. See `wait/2' for the process
%% that can wait.
-spec block_until_ready(future() | term()) -> ok.
block_until_ready(?IS_TX_FUTURE = Future) ->
    case is_ready(Future) of
        true ->
            ok;
        false ->
            _ = wait_for_any([Future]),
            ok
    end;
block_until_ready(?IS_FUTURE = Future) ->
    {redwall_future, MsgRef, _Watch} = Future,
    case is_ready(Future) of
        true ->
            flush(MsgRef);
        false ->
            receive
                {MsgRef, ready} ->
                    ok
            end
    end;
block_until_ready(_Result) ->
    ok.

%% @equiv wait_for_any(Futures, [])
-spec wait_for_any([future() | term()]) -> future() | term().
wait_for_any(Futures) ->
    wait_for_any(Futures, []).

%% @doc Waits until one future of the list is ready, and returns that
%% future. An element that is not a future is ready. The option
%% `{timeout, Ms}' limits the wait.
-spec wait_for_any([future() | term()], [{timeout, timeout()} | term()]) -> future() | term().
wait_for_any(Futures, Options) ->
    Timeout = proplists:get_value(timeout, Options, infinity),
    wait_for_any_until(Futures, redwall_future:deadline(Timeout)).

wait_for_any_until(Futures, Deadline) ->
    Operations = [Future || ?IS_TX_FUTURE = Future <- Futures],
    Left = redwall_future:left(Deadline),
    case [Future || Future <- Futures, is_ready(Future)] of
        [Ready | _] ->
            Ready;
        [] when Operations =:= [] ->
            wait_for_any_message(Futures, Deadline);
        [] when Left =:= 0 ->
            error({timeout, Futures});
        [] when length(Operations) =:= length(Futures) ->
            ok = redwall_future:wait_any(Operations, Left),
            wait_for_any_until(Futures, Deadline);
        [] ->
            ok = redwall_future:wait_any(Operations, min(Left, ?MIXED_WAIT_MS)),
            wait_for_any_until(Futures, Deadline)
    end.

%% A selective receive for the references of the futures.
wait_for_any_message(Futures, Deadline) ->
    Refs = [MsgRef || {redwall_future, MsgRef, _Watch} <- Futures],
    receive
        {MsgRef, ready} when is_reference(MsgRef), Refs =/= [] ->
            future_of_message(MsgRef, Futures, Deadline)
    after redwall_future:left(Deadline) ->
        error({timeout, Futures})
    end.

%% The message of another future goes to the end of the mailbox.
future_of_message(MsgRef, Futures, Deadline) ->
    case lists:keyfind(MsgRef, 2, Futures) of
        false ->
            self() ! {MsgRef, ready},
            wait_for_any_until(Futures, Deadline);
        Future ->
            Future
    end.

%% @equiv wait_for_all(Futures, [])
-spec wait_for_all([future() | term()]) -> [term()].
wait_for_all(Futures) ->
    wait_for_all(Futures, []).

%% @doc Returns the result of each future, in the order of the list. The
%% option `{timeout, Ms}' limits the wait for each future, as in erlfdb.
-spec wait_for_all([future() | term()], [{timeout, timeout()} | term()]) -> [term()].
wait_for_all(Futures, Options) ->
    [wait(Future, Options) || Future <- Futures].

%% @equiv watch(DbOrTx, Key, [])
-spec watch(database() | transaction() | snapshot(), key()) -> future().
watch(DbOrTx, Key) ->
    watch(DbOrTx, Key, []).

%% @doc Creates a watch on `Key', and returns its future. The function is
%% `erlfdb:watch/3'. See "Watches" in the module documentation.
%%
%% ```
%% Future = redwall:transactional(Db, fun(Tx) -> redwall:watch(Tx, Key) end),
%% %% Another transaction sets the key to another value.
%% ok = redwall:wait(Future)
%% '''
%%
%% The option `{to, Pid}' names the process that receives the message
%% `{Reference, ready}'. The default is the caller. With a database, the
%% function creates the watch in a transaction of its own. With a
%% snapshot, the function uses the transaction of the snapshot, and the
%% read adds a read conflict key, as in erlfdb.
-spec watch(database() | transaction() | snapshot(), key(), [{to, pid()}]) -> future().
watch(?IS_DB = Db, Key, Options) ->
    transactional(Db, fun(Tx) -> watch(Tx, Key, Options) end);
watch({redwall_snapshot, Tx}, Key, Options) ->
    watch(Tx, Key, Options);
watch(?IS_TX = Tx, Key, Options) when is_list(Options) ->
    redwall_tx:watch(Tx, Key, Options).

%% @doc Reads `Key' and creates a watch on it, in one transaction. The
%% function is `erlfdb:get_and_watch/2'.
-spec get_and_watch(database(), key()) -> {value() | not_found, future()}.
get_and_watch(?IS_DB = Db, Key) ->
    transactional(Db, fun(Tx) ->
        Value = get(Tx, Key),
        Watch = watch(Tx, Key),
        {wait(Value), Watch}
    end).

%% @doc Sets `Key' and creates a watch on it, in one transaction. The
%% function is `erlfdb:set_and_watch/3'.
-spec set_and_watch(database(), key(), value()) -> future().
set_and_watch(?IS_DB = Db, Key, Value) ->
    transactional(Db, fun(Tx) ->
        ok = set(Tx, Key, Value),
        watch(Tx, Key)
    end).

%% @doc Clears `Key' and creates a watch on it, in one transaction. The
%% function is `erlfdb:clear_and_watch/2'.
-spec clear_and_watch(database(), key()) -> future().
clear_and_watch(?IS_DB = Db, Key) ->
    transactional(Db, fun(Tx) ->
        ok = clear(Tx, Key),
        watch(Tx, Key)
    end).

%% @doc Whether the transaction has created a watch since its start or
%% its last reset.
-spec has_watches(transaction() | snapshot()) -> boolean().
has_watches(TxOrSnapshot) ->
    redwall_tx:has_watches(TxOrSnapshot).

%% @doc Cancels a future. The watch or the wait of the operation ends, and
%% `wait/1' of the future raises 1101, `operation_cancelled'. A commit
%% whose future is cancelled can be applied. With `{flush, true}', the
%% function removes the message of the future from the mailbox of the
%% caller.
-spec cancel(future(), [{flush, boolean()}]) -> ok.
cancel(?IS_TX_FUTURE = Future, _Options) ->
    redwall_future:cancel(Future);
cancel({redwall_future, MsgRef, {_Pid, _Status, _Count}} = Future, Options) ->
    ok = redwall_watch:cancel(Future),
    case proplists:get_value(flush, Options, false) of
        true ->
            flush(MsgRef);
        false ->
            ok
    end.

%% @doc Reads the value of `Key'. The result is the value, `not_found', or
%% a future with one of them. See "Futures" in the module documentation.
-spec get(transaction() | snapshot(), key()) -> value() | not_found | future().
get(TxOrSnapshot, Key) ->
    redwall_tx:get(TxOrSnapshot, Key).

%% @equiv get_range(TxOrSnapshot, Begin, End, [])
-spec get_range(transaction() | snapshot(), key(), key()) -> [{key(), value()}] | future().
get_range(TxOrSnapshot, Begin, End) ->
    get_range(TxOrSnapshot, Begin, End, []).

%% @doc Reads the keys `K' with `Begin =< K' and `K < End'. The result is
%% the list of `{Key, Value}' in the order of the keys. The function is
%% `erlfdb:get_range/4'.
%%
%% `Options' is a list:
%%
%% <ul>
%% <li>`{limit, N}': the result has the first `N' keys. 0 is no limit.</li>
%% <li>`{reverse, true}': the result has the highest key first, and a
%%   limit keeps the highest keys. An integer other than 0 has the same
%%   meaning, as in erlfdb.</li>
%% <li>`{snapshot, true}': the read adds no read conflict range.</li>
%% <li>`{wait, false}': the result can be a future with the list. The
%%   default is `true'.</li>
%% <li>The function ignores the other options of erlfdb, for example
%%   `target_bytes' and `streaming_mode'.</li>
%% </ul>
%%
%% In a database with the kind `list' or `binary', `Begin' and `End' can
%% be key selectors (see {@link redwall_key} and `get_key/2'). The range
%% is then the range between the keys of the two selectors. In a database
%% with the kind `any', a tuple is a key.
%%
%% <ul>
%% <li>The function returns the changes of this transaction.</li>
%% <li>The StorageServer reads only the keys of the result, and the key
%%   after them: it applies the limit and the order. If the transaction
%%   has changed a key of the range, the client reads the stored keys in
%%   parts until it has `N' keys.</li>
%% <li>The read conflict range is the range `{Begin, End}'. With a limit
%%   that the result reaches, the read conflict range ends at the last
%%   key of the result, as in FoundationDB.</li>
%% </ul>
%%
%% Differences from erlfdb: the first argument is a transaction or a
%% snapshot, and not a database. With `{wait, false}', erlfdb returns a
%% future for `erlfdb:fold_range_wait/4', and redwall returns a future for
%% `wait/1'.
-spec get_range(
    transaction() | snapshot(),
    key() | redwall_key:selector(),
    key() | redwall_key:selector(),
    [{atom(), term()}]
) -> [{key(), value()}] | future().
get_range(TxOrSnapshot, Begin, End, Options) when is_list(Options) ->
    redwall_tx:get_range(TxOrSnapshot, Begin, End, Options).

%% @doc Returns the key of a key selector, or a future with the key. The
%% function is
%% `erlfdb:get_key/2'. See "Key selectors" in {@link redwall_key} for the
%% forms of a key selector.
%%
%% ```
%% %% The last key of the keys with the prefix [users].
%% {_Begin, End} = redwall_key:range([users]),
%% Last = redwall:wait(redwall:get_key(Tx, redwall_key:last_less_than(End)))
%% '''
%%
%% <ul>
%% <li>The database must have the kind `list' or `binary'. With the kind
%%   `any', the function raises `{unsupported, key_selector}', because
%%   the Erlang terms have no lowest and no highest term.</li>
%% <li>A key selector that names a key before the first key gives the
%%   lowest bound of the kind: `[]' or `<<>>'. A key selector that names
%%   a key after the last key gives the highest bound: `<<>>' for the
%%   kind `list', and `<<255>>' for the kind `binary'.</li>
%% <li>The function sees the changes of this transaction.</li>
%% <li>A transaction gets a read conflict range for the keys between the
%%   key of the selector and the result, with both keys. A snapshot gets
%%   none.</li>
%% <li>The StorageServer walks from the key of the selector to the
%%   result. The read does not depend on the number of keys of the
%%   database.</li>
%% </ul>
-spec get_key(transaction() | snapshot(), redwall_key:selector()) -> key() | future().
get_key(TxOrSnapshot, Selector) ->
    redwall_tx:get_key(TxOrSnapshot, Selector).

%% @doc Reads the keys with the prefix `Prefix', which is a list or a
%% binary. The result is the list of `{Key, Value}' in the order of the
%% keys. With a list, the keys are the lists that start with the elements
%% of `Prefix'. With a binary, the keys are the binaries that start with
%% the bytes of `Prefix', as in `erlfdb:get_range_startswith/2'. See
%% {@link redwall_key}.
-spec get_range_startswith(transaction() | snapshot(), list() | binary()) ->
    [{key(), value()}] | future().
get_range_startswith(TxOrSnapshot, Prefix) ->
    get_range_startswith(TxOrSnapshot, Prefix, []).

%% @doc Reads as `get_range_startswith/2' does, with the options of
%% `get_range/4'.
-spec get_range_startswith(transaction() | snapshot(), list() | binary(), [{atom(), term()}]) ->
    [{key(), value()}] | future().
get_range_startswith(TxOrSnapshot, Prefix, Options) ->
    {Begin, End} = redwall_key:range(Prefix),
    get_range(TxOrSnapshot, Begin, End, Options).

%% @doc Clears the keys with the prefix `Prefix', which is a list or a
%% binary.
-spec clear_range_startswith(transaction(), list() | binary()) -> ok.
clear_range_startswith(Tx, Prefix) ->
    {Begin, End} = redwall_key:range(Prefix),
    clear_range(Tx, Begin, End).

%% @equiv select(TxOrSnapshot, Begin, End, MatchSpec, [])
-spec select(transaction() | snapshot(), key(), key(), ets:match_spec()) -> [term()] | future().
select(TxOrSnapshot, Begin, End, MatchSpec) ->
    select(TxOrSnapshot, Begin, End, MatchSpec, []).

%% @doc Evaluates an ETS match spec on the keys of the range
%% `{Begin, End}', and returns the results in the order of the keys.
%%
%% The match spec is for rows `{Key, Value}'. The result is the result of
%% `ets:match_spec_run/2' on the result of `get_range/3'. The
%% StorageServer evaluates the match spec, so a value that does not match
%% does not reach the client. See "Select" in {@link redwall_storage}.
%%
%% <ul>
%% <li>The transaction gets the whole range as a read conflict range, as
%%   `get_range/3' does. A write of another transaction to a key of the
%%   range that does not match is a conflict too, because the write can
%%   make the key match.</li>
%% <li>The function sees the changes of this transaction. It reads the stored
%%   value of each key of the range with an atomic operation of this transaction,
%%   one key after the other.</li>
%% <li>`Options' is a list. `{limit, N}' returns the first `N' results. To
%%   continue, a caller starts the next call at the last key, and
%%   excludes that key with a guard of the match spec. With `{wait,
%%   false}', the result can be a future with the list.</li>
%% <li>A match spec that ETS does not accept raises `badarg'.</li>
%% </ul>
%%
%% FoundationDB and erlfdb have no such function. Only a StorageServer
%% whose handle has the feature `select' supports it. This part is not in
%% the paper.
-spec select(
    transaction() | snapshot(), key(), key(), ets:match_spec(), [
        {limit, pos_integer()} | {wait, boolean()}
    ]
) -> [term()] | future().
select(TxOrSnapshot, Begin, End, MatchSpec, Options) when is_list(Options) ->
    redwall_tx:select(TxOrSnapshot, Begin, End, MatchSpec, Options).

-spec set(transaction(), key(), value()) -> ok.
set(?IS_TX = Tx, Key, Value) ->
    redwall_tx:set(Tx, Key, Value).

-spec clear(transaction(), key()) -> ok.
clear(?IS_TX = Tx, Key) ->
    redwall_tx:clear(Tx, Key).

%% @doc Clears the keys `K' with `Begin =< K' and `K < End'.
-spec clear_range(transaction(), key(), key()) -> ok.
clear_range(?IS_TX = Tx, Begin, End) ->
    redwall_tx:clear_range(Tx, Begin, End).

%% @doc Adds an integer to the value. See "Atomic operations"
%% in the module documentation.
-spec add(transaction(), key(), integer() | binary()) -> ok.
add(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, add).

%% @doc Performs a bitwise AND on the value. See "Atomic operations"
%% in the module documentation.
-spec bit_and(transaction(), key(), integer() | binary()) -> ok.
bit_and(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, bit_and).

%% @doc Performs a bitwise OR on the value. See "Atomic operations"
%% in the module documentation.
-spec bit_or(transaction(), key(), integer() | binary()) -> ok.
bit_or(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, bit_or).

%% @doc Performs a bitwise XOR on the value. See "Atomic operations"
%% in the module documentation.
-spec bit_xor(transaction(), key(), integer() | binary()) -> ok.
bit_xor(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, bit_xor).

%% @doc Stores the lower of the value and `Param', as integers. See "Atomic operations"
%% in the module documentation.
-spec min(transaction(), key(), integer() | binary()) -> ok.
min(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, min).

%% @doc Stores the higher of the value and `Param', as integers. See "Atomic operations"
%% in the module documentation.
-spec max(transaction(), key(), integer() | binary()) -> ok.
max(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, max).

%% @doc Stores the lower of two binaries, in the order of the bytes. See "Atomic operations"
%% in the module documentation.
-spec byte_min(transaction(), key(), binary()) -> ok.
byte_min(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, byte_min).

%% @doc Stores the higher of two binaries, in the order of the bytes. See "Atomic operations"
%% in the module documentation.
-spec byte_max(transaction(), key(), binary()) -> ok.
byte_max(Tx, Key, Param) ->
    atomic_op(Tx, Key, Param, byte_max).

%% @doc Performs the atomic operation `Op' on the value of `Key'. See "Atomic
%% operations" in the module documentation. The function raises `badarg' if
%% the operation does not accept `Param'. `set_versionstamped_key' and
%% `set_versionstamped_value' are also operations, as in erlfdb.
-spec atomic_op(
    transaction(),
    key(),
    redwall_atomic:param(),
    redwall_atomic:op() | set_versionstamped_key | set_versionstamped_value
) -> ok.
atomic_op(?IS_TX = Tx, Key, Param, set_versionstamped_key) ->
    set_versionstamped_key(Tx, Key, Param);
atomic_op(?IS_TX = Tx, Key, Param, set_versionstamped_value) ->
    set_versionstamped_value(Tx, Key, Param);
atomic_op(?IS_TX = Tx, Key, Param, Op) ->
    redwall_tx:atomic_op(Tx, Key, Param, Op).

%% @doc Sets a key with the versionstamp of the transaction. `Key' is a template
%% with one incomplete versionstamp. See "Versionstamps" in the module
%% documentation. The function raises `badarg' if `Key' is not a template.
-spec set_versionstamped_key(transaction(), key(), value()) -> ok.
set_versionstamped_key(?IS_TX = Tx, Key, Value) ->
    redwall_tx:set_versionstamped_key(Tx, Key, Value).

%% @doc Sets `Key' to a value with the versionstamp of the transaction. `Value'
%% is a template with one incomplete versionstamp.
-spec set_versionstamped_value(transaction(), key(), value()) -> ok.
set_versionstamped_value(?IS_TX = Tx, Key, Value) ->
    redwall_tx:set_versionstamped_value(Tx, Key, Value).

%% @doc Sets a key with the versionstamp of the transaction to a value with the
%% same versionstamp. `Key' and `Value' are templates with one incomplete
%% versionstamp each. FoundationDB and erlfdb have no such function: an
%% operation of FoundationDB puts the versionstamp in the key or in the value.
-spec set_versionstamped_key_value(transaction(), key(), value()) -> ok.
set_versionstamped_key_value(?IS_TX = Tx, Key, Value) ->
    redwall_tx:set_versionstamped_key_value(Tx, Key, Value).

%% @doc Returns 0 at the first call in the transaction, and the next integer at
%% each later call. The call number 65,537 raises `badarg'. A transaction with
%% several versionstamped keys uses the result as the last element of
%% `redwall_versionstamp:incomplete/1', so that the keys differ. The numbers
%% start at 0 again after `reset/1'.
-spec get_next_tx_id(transaction()) -> 0..65535.
get_next_tx_id(?IS_TX = Tx) ->
    redwall_tx:get_next_tx_id(Tx).

%% @doc Commits the transaction. A transaction without a mutation sends no
%% message, and its committed version is -1, as in FoundationDB. The
%% function sends the commit, and returns a future with the result `ok'.
%% The transaction has no commit version before `wait/1' of that future
%% returns.
%%
%% After the commit, the watches of the transaction start with the commit
%% version, or with the read version for a transaction without a
%% mutation. After a failed commit, the future of each watch has the error
%% of the commit.
-spec commit(transaction()) -> ok | future().
commit(?IS_TX = Tx) ->
    redwall_tx:commit(Tx).

%% @doc Removes the reads and the writes of the transaction.
-spec reset(transaction()) -> ok.
reset(?IS_TX = Tx) ->
    redwall_tx:reset(Tx).

%% @doc Cancels the transaction. A later operation of the transaction
%% raises the error 1025. The future of each watch of the transaction that
%% waits for the commit gets the error 1025. With the future of a watch,
%% the function is `cancel(Future, [])'.
-spec cancel(transaction() | future()) -> ok.
cancel(?IS_FUTURE = Future) ->
    cancel(Future, []);
cancel(?IS_TX = Tx) ->
    redwall_tx:cancel(Tx).

%% @doc Handles the error of an operation of the transaction. See "Errors"
%% in the module documentation. The function resets the transaction, and
%% returns a future that is ready after the backoff.
-spec on_error(transaction(), integer() | {redwall_error, integer()}) -> ok | future().
on_error(Tx, Error) ->
    redwall_tx:on_error(Tx, Error).

-spec get_read_version(transaction() | snapshot()) -> version() | future().
get_read_version(TxOrSnapshot) ->
    redwall_tx:get_read_version(TxOrSnapshot).

-spec set_read_version(transaction(), version()) -> ok.
set_read_version(?IS_TX = Tx, Version) when is_integer(Version) ->
    redwall_tx:set_read_version(Tx, Version).

%% @doc Returns the commit version of a committed transaction, or -1 for a
%% transaction without a mutation.
-spec get_committed_version(transaction()) -> version() | -1.
get_committed_version(?IS_TX = Tx) ->
    redwall_tx:get_committed_version(Tx).

%% @doc Returns the versionstamp of a committed transaction with a
%% mutation: the commit version in 8 bytes and the index of the
%% transaction in its batch in 2 bytes.
-spec get_versionstamp(transaction()) -> binary().
get_versionstamp(?IS_TX = Tx) ->
    redwall_tx:get_versionstamp(Tx).

-spec add_read_conflict_key(transaction(), key()) -> ok.
add_read_conflict_key(?IS_TX = Tx, Key) ->
    redwall_tx:add_read_conflict_key(Tx, Key).

-spec add_read_conflict_range(transaction(), key(), key()) -> ok.
add_read_conflict_range(?IS_TX = Tx, Begin, End) ->
    redwall_tx:add_read_conflict_range(Tx, Begin, End).

%% @doc The transaction has no mutation.
-spec is_read_only(transaction()) -> boolean().
is_read_only(?IS_TX = Tx) ->
    redwall_tx:is_read_only(Tx).
