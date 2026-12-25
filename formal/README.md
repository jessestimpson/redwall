# Formal model

The directory has five models:

| Model | Contents | Module for model checking |
|---|---|---|
| [Recovery.tla](Recovery.tla) | The logging protocol, the recovery, read versions and the StorageServer (paper, sections 2.4.3, 2.4.4 and 2.5) | [MCRecovery.tla](MCRecovery.tla) |
| [Resolver.tla](Resolver.tla) | The Resolver and the versions that protect a Resolver without history (paper, section 2.4.2 and Algorithm 1) | [MCResolver.tla](MCResolver.tla) |
| [Watch.tla](Watch.tla) | The watch: the request to the StorageServer, the answer, and the read of the client after the answer (FoundationDB 7.3, `watchValue` and `watchWaitForValueChange`). The paper does not describe watches | [MCWatch.tla](MCWatch.tla) |
| [Session.tla](Session.tla) | The sessions of the workers: the lease of a worker, the transactions of the leaders that open and end sessions, and the writes of clients to the key range of a session. FoundationDB has no sessions of workers | [MCSession.tla](MCSession.tla) |
| [Owned.tla](Owned.tla) | The owned keys of a session, and the cleanup of these keys after the end of the session. FoundationDB has no sessions of workers | [MCOwned.tla](MCOwned.tla) |

The models are separate:

- The Resolver depends on versions and epochs only, and not on the
  LogServers. One model with the recovery and the Resolver has a state
  space that TLC does not finish.
- The watch depends on the order of the records, on the acknowledged
  records and on the discarded records only. `Watch.tla` has a log
  without LogServers and without epochs.
- A session depends on the transactions of the database only. In
  `Session.tla`, a transaction of a leader is one atomic step, and the
  database is three values.
- The cleanup of the owned keys depends on the start and the end of a
  session only, and not on the lease. `Owned.tla` has no workers and no
  clocks. `SessionSafe` already has 17 million states without owned keys.

## Contents of Recovery.tla

| Part | In the model |
|---|---|
| Coordinated state | One register with two atomic operations: `LockCState` and `WriteCState` |
| Sequencer | One for each epoch. It performs the recovery, sends the recovery transaction, assigns LSNs and keeps the read version |
| Proxy | One for each epoch. It keeps a Known Committed Version, answers clients and gives read versions |
| LogServer | One for each element of `Logs`, in each epoch. It keeps a Durable Version, a Known Committed Version and the bodies of records |
| Log record | An LSN, the previous LSN, the Known Committed Version of the Proxy, and the set of `K` LogServers that store the body |
| Request for a read version | One for each element of `Reads`. The Sequencer answers, and LogServers confirm that the epoch is live, in any order |
| StorageServer | One. It applies the records of one epoch at a time, and removes the records above the end version of an ended epoch |

The model does not contain Resolvers, keys and values, tags, the content
of the recovery transaction, the clock, the election of a
ClusterController or the removal of old LogServers.

### Recovery

1. `LockCState(n)`: the Sequencer of epoch `n` raises the recovery count
   from `n - 1` to `n`, and reads the current log system.
2. `LockLog(n, l)`: the Sequencer stops LogServer `l` of the old epoch. The
   LogServer answers with its Durable Version and its Known Committed
   Version.
3. `Recruit(n)`: with `MinReplies` answers, the Sequencer computes the
   previous epoch's end version (PEV) as the maximum of the Known Committed
   Versions, and the Recovery Version (RV) as the minimum of the Durable
   Versions.
4. `WriteCState(n)`: the Sequencer writes the new log system, if the
   recovery count is still `n`. The records in `PEV + 1 .. RV` are copied to
   the new LogServers.
5. `RecoveryTxn(n, R)`: the Sequencer sends the recovery transaction. Its
   LSN is `RV + Gap`, or 1 if the RV is 0. Its previous LSN is the RV.
6. `Accept(n)`: every LogServer of the epoch has persisted the recovery
   transaction. The Sequencer assigns LSNs. Its read version is the LSN of
   the recovery transaction.

### Commit

- `Assign(e, R)`: the Sequencer assigns the next LSN, if the LSN is less
  than `Gap` above the read version (`LimitInFlight`).
- `Persist(e, l, v)`: a LogServer persists a record.
- `Ack(e, v)`: the Proxy raises its Known Committed Version, the Sequencer
  raises its read version (`Report`), and the Proxy answers the client. The
  model joins the three steps.

### Read version

`ReadStart(r, e)`, `ReadConfirm(r, l)`, `ReadSeq(r)` and `ReadDone(r)`
model one request. The Proxy answers when the Sequencer has answered and
`Confirms` LogServers have confirmed that no Sequencer has stopped them.

### StorageServer

- `SSApply(l, v)`: the StorageServer applies a record whose body is on
  LogServer `l`, if the previous LSN of the record is the version of the
  StorageServer.
- `SSFollow`: the StorageServer learns that its epoch has ended. It removes
  the records above the end version (`Rollback`), or continues with the
  next epoch.

## Contents of Resolver.tla

| Part | In the model |
|---|---|
| Resolver | One for each epoch, with `lastCommit` of Algorithm 1 and the oldest version of the MVCC window |
| Transaction | A read version, a set of read keys and a set of write keys |
| Commit version | 1 to `MaxStep` above the last one, as with the clock of redwall |
| Batch | A transaction can join the batch of the last commit version. The Resolver checks the transactions of a batch in their order |
| New epoch | A Resolver without history. The first version is the last version plus `Gap` |

The model assumes that a recovery keeps every record. It does not contain
LogServers, the StorageServer or more than one Resolver in an epoch.

A read range and a write range of redwall are sets of keys in the model.
The model does not have the tables of `redwall_resolver`, which keep the
written keys and the bounds of the written ranges. Three generated tests
compare the tables with one version for each key (`T3` of
[VERIFIED.md](../VERIFIED.md)).

## Contents of Watch.tla

| Part | In the model |
|---|---|
| Log | A sequence of records. A record has an LSN and the value of one key after the record |
| Acknowledged records | A prefix of the log. A read at a read version returns the value of the last acknowledged record |
| Recovery | `Recover` discards the records that are not acknowledged, and adds the recovery transaction, which has a higher LSN and does not write the key |
| StorageServer | One. `SSApply` applies the next record of the log, also a record that is not acknowledged. `SSRollback` removes the discarded records |
| Watch | One, with a value and a version. `Create` takes them from the last acknowledged record |
| Request | `SSReceive`: the StorageServer handles the request when its version is at or above the version of the request. It answers if the value differs, and keeps the request otherwise. It reads the key again after a record that writes the key and after a rollback |
| Client | `ClientAnswer`: after the answer, the client waits for a read version at or above the version of the answer, and reads the key. The future is ready if the value differs. Otherwise the client sends the watch again with the read version |
| Time limit | `Timeout`: the request ends without an answer, and the client reads the key (`ClientRetry`) |

The model does not contain LogServers, epochs, the Resolver, more than
one key, more than one watch, more than one StorageServer, or the
watches of a transaction before its commit.

`Fires` is a liveness property. The fairness conditions of the model
are: a record is acknowledged unless a recovery discards it, and the
StorageServer and the client take their steps. `Timeout` has no fairness
condition, so `Fires` does not depend on the time limit of a request.

## Contents of Session.tla

| Part | In the model |
|---|---|
| Coordinated state | The term of the current leader. `Elect` raises the term |
| Leader | One for each term. A leader of an earlier term keeps running, and takes every step that a current leader takes |
| Database | The stored term, the set of the open sessions, and the set of the sessions with a key in their key range |
| Transaction of a leader | Three steps. `JobStart` chooses the sessions to end and to open. `JobCommit` is the transaction. `JobReturn` gives the result to the leader. `JobLose` stops the process of the transaction before or after the commit. A process that `JobLose` stops before the commit can commit later (`ZombieCommit`), because a kill of the process does not withdraw a commit request that the Proxy has |
| Worker | `ReadBegin` records the time of the clock and starts a read of the coordinated state. `ReadEnd` returns a term that the coordinated state had during the read. `ReadFail` ends a read without a result. `Register` sends a registration to the leader of the last read. `Receive` takes an answer of that leader. `Restart` starts a new worker process without a session |
| Registration | A message with the term, the worker process, the session of the worker and the start time of the last read. `Deliver` gives the message to the leader of its term. The leader has the last registration of each worker process that it has not answered. `Forget` removes the registration of a worker process whose connection the leader has lost |
| Answer | A message with the session and the start time of the registration. A worker receives the answers in any order. A message can be delivered more than one time, because two messages of the code can have the same content |
| End of a session by its worker | `Close` ends the lease of the worker. The registrations of the worker then ask for the end of the session and have no start time. The next `JobStart` of the leader ends the session. `JobReturn` answers the worker, if the worker asked before `JobStart` and no session of the worker is open. `ReceiveClosed` takes the answer. `MaxCloses` is the number of workers that end their session |
| Clock | One for each worker and one for each leader. `Tick` advances a set of clocks by 1. Two clocks differ by at most `Drift` |
| Lease | The lease of a worker ends `Timeout` after the start time of the answer. A leader ends a session `Grace` after the last answer for the session |
| Transaction of a client | Two steps. `TxnBegin` reads the key of a session. `TxnCommit` writes a key in the key range of the session, and fails if a commit has cleared the key of the session since the read |

The model does not contain epochs, LogServers, the Resolver, the
StorageServer, the election of a leader, a reset of the database, the
keys inside a key range, or the subscribers of the events of a session.

### The rules of the lease

1. The start time of a lease is the time at which the worker started the
   read of the coordinated state (`LeaseFromRead`). The leader of that
   read was the current leader at or after that time.
2. A leader records the time of each answer, and ends a session `Grace`
   after the last answer. `Grace` is at least `Timeout` plus 2 times
   `Drift`.
3. A leader does not answer a registration of a session while a
   transaction ends the session (`HoldAnswer`).
4. The transaction of a leader does nothing when the database has a
   higher term (`Fence`). The first transaction of a leader writes the
   term of the leader.
5. A new leader gives each session that it reads from the database
   `Grace` from the time of the result of its first transaction.
6. A worker that ends its session ends its lease before it sends the
   request (`CloseLease`), and then ignores each answer with a session
   (`CloseIgnore`).
7. A leader answers the request after a transaction that started after the
   request (`CloseCommit`).

## Contents of Owned.tla

`Owned.tla` is a model of the owned keys of `redwall_session`.
[docs/owned-keys.md](../docs/owned-keys.md) has the design and the terms.

| Part | In the model |
|---|---|
| Session | `Open` starts a session, and `End` ends it at any time. `EndAgain` is a second transaction that ends the same session, also after the cleanup |
| Database | The open sessions, the end records, the owner of each owned key, and the ownership rows |
| Transaction of a client | Two steps. `SetBegin` has the reads of `set_owned/4`, and `ClearBegin` has the read of `clear_owned/3`. `TxnCommit` is the commit |
| Transaction of the cleanup | Two steps. `CleanBegin` reads at most `Batch` ownership rows, and the owned key of each row. `CleanCommit` is the commit. `CleanLose` stops the process before the commit |
| Conflict | A commit fails if another commit has written a key that the transaction read. The range read of a full batch conflicts up to the last row of the batch only |

The model does not contain workers, leases, clocks, terms, the values of the
owned keys, a reset of the database, or an application that changes an owned
key with `redwall:set/3` or `redwall:clear/2`.

`CleanupEnds` and `RecordsEnd` are liveness properties. They need two fairness
conditions for one leader and for each session:

1. The leader starts the cleanup of a session with an end record again and
   again.
2. If the cleanup of a session starts again and again, its transaction reaches
   the commit again and again. The process of the cleanup can stop any number
   of times between these commits.

Clients and the other leaders have no fairness condition.

## Trace validation

Trace validation checks that a run of the code is a behaviour of
`Recovery.tla`.

1. The simulation records the state of the coordinated state, of each
   LogServer, of the process of each epoch and of each StorageServer
   after every step.
2. [`dst/redwall_dst_trace.erl`](../dst/redwall_dst_trace.erl) converts
   the changes into a sequence of model actions with their arguments, and
   writes the sequence to `TraceData.tla`. The header of that module
   describes the derivation.
3. `TraceRecovery.tla` has one behaviour, which takes the actions in
   order. After a change of the code, the variables of the model must
   equal the state of the code.
4. `check_trace.sh <dir>` runs TLC. If TLC cannot take every action, the
   script prints the first action that the model did not permit.

`make trace` validates 220 runs. Results of 2026-11-26:

| Runs | Seeds | Actions of the model | Confirmations | StorageServers followed | `SSApply` | `SSFollow` |
|---|---|---|---|---|---|---|
| No faults | 40 | 29,830 | 2,812 | 80 | 4,103 | 462 |
| Faults | 100 | 32,901 | 3,275 | 243 | 3,407 | 1,443 |
| ClusterControllers and faults | 40 | 10,891 | 1,163 | 104 | 935 | 427 |
| A peace cluster and faults | 40 | 12,017 | 1,166 | 94 | 1,247 | 507 |

The traces also have 6,290 `Switch` steps, which are not actions of the
model.

`Recovery.tla` has one StorageServer. A run has 1 to 3 StorageServers,
and more after a kill. `TraceRecovery.tla` keeps the variables of each
StorageServer of the run, and a `Switch` step exchanges them with the
variables of the model. No action outside the StorageServer reads or
changes these variables, so the steps of one StorageServer with the
other steps of the trace are a behaviour of `Recovery.tla`.
`AllStorageSafe` and `AllStorageComplete` are `StorageSafe` and
`StorageComplete` for each StorageServer.

TLC takes 0.3 to 2 seconds for one run. `make trace` also runs 7 planted
defects, which TLC must reject:

| Planted defect | First seed that TLC rejects | Rejected action |
|---|---|---|
| `ack_replicas` | 1 | `Ack`: not every LogServer of the epoch has persisted the LSN |
| `no_cas` | 1 | A write of the coordinated state by an epoch that is not the recovery count |
| `no_report` | 1 | `Ack`: the read version of the code is not the read version of the model |
| `no_push_order` | 48 | `Persist`: the previous LSN is not the Durable Version of the LogServer |
| `no_copy` | 1 | The first `Persist` of a new LogServer: the LogServer does not have a record that the model copied |
| `no_confirm` | 1 | `ReadDone`: fewer than `Confirms` LogServers have confirmed the epoch |
| `no_rollback` | 3 | `SSApply`: the store has a write whose record the StorageServer of the model has removed |

Because trace validation checks the code against the model, the long TLC
configs do not need a new run when only the code changes.

Limitations:

- One confirmation of the process of an epoch is one request of the
  model. The trace does not have the time at which a client sent its
  request.
- The process of an epoch counts the answers of the LogServers to a
  confirmation and does not keep their names. A `ReadConfirm` action is
  placed at the start of the confirmation, for a LogServer that no
  `LockLog` action had stopped. The trace does not validate that the
  LogServer that answered was not stopped.
- The trace follows a StorageServer from its start without data. It does
  not follow a StorageServer after a copy from a peer: 50 StorageServers
  in the 220 runs. The model has no copy and no pop.
- The trace compares the LSNs of the writes of a store with the records
  that the StorageServer of the model has applied. It does not compare
  keys and values.
- In the model, an LSN is the previous LSN plus 1. Each LSN of the code
  gets a number of the model that keeps the order of the LSNs. The values
  of the LSNs and the limit on the versions in flight
  (`LimitInFlight = FALSE`) are not validated.
- A `LockLog` action is placed directly before `Recruit`, for a set of
  stopped LogServers whose versions give the Recovery Version and the
  previous epoch's end version of the code.
- The model copies each kept record to every new LogServer. The trace
  compares, for each new LogServer, which of these records the LogServer
  has with a body. It does not compare the content of a body.
- The process of an epoch can assign an LSN and stop before the harness
  reads its state. The record of a LogServer then gives the `Assign`
  action.
- `Resolver.tla` and `Watch.tla` have no trace validation.

## Trace validation of Session.tla

Trace validation also checks that a run of the code with sessions is a
behaviour of `Session.tla`.

1. `redwall_worker` and `redwall_cluster_controller` log the content of
   each message that they send or receive, and values of their state.
   The harness logs each new term of the coordinated state, and each
   committed record of a LogServer that changes a key of a session.
2. [`dst/redwall_dst_session_trace.erl`](../dst/redwall_dst_session_trace.erl)
   converts the log into a sequence of model actions with their
   arguments, and writes the sequence to `TraceData.tla`. The header of
   that module describes the derivation.
3. `TraceSession.tla` has one behaviour, which takes the actions in
   order. After an action, the variables of the model must equal the
   values of the code. TLC checks `LeaseSafe`, `KeysOfOpen`,
   `OneHolder` and `ClosedSafe` in each state.
4. `check_trace.sh <dir> TraceSession` runs TLC.

The trace spec has the times of the simulation: a `Timeout` of 200, a
`Grace` of 500 and a `Drift` of 0. A `Clock` step sets every clock of the
model to the time of the virtual clock.

`make trace` validates 380 runs with sessions. Results of 2026-12-25:

| Runs | Seeds | Actions of the model | `Receive` | `JobCommit` | `TxnCommit` | Transactions that end a session |
|---|---|---|---|---|---|---|
| No faults | 30 | 31,563 | 3,815 | 60 | 270 | 0 |
| Cuts of a worker node | 100 | 260,456 | 24,833 | 404 | 918 | 91 |
| Every fault | 100 | 97,181 | 7,341 | 321 | 82 | 47 |
| Partitions between ClusterController nodes | 50 | 46,984 | 3,853 | 166 | 50 | 26 |
| Cuts of a worker node, and calls of `redwall_session:close/2` | 50 | 119,569 | 10,420 | 294 | 287 | 139 |
| Every fault, and calls of `redwall_session:close/2` | 50 | 50,350 | 3,213 | 171 | 24 | 42 |

The last two rows have 242 `Close` actions and 234 `ReceiveClosed` actions.

A trace has 325 to 4,225 actions. TLC takes under 2 seconds for one
run. The runs also have 8 planted defects, which TLC must reject. The
seeds are the results of 2026-12-25:

| Planted defect | First seed that TLC rejects | Rejected action |
|---|---|---|
| `session_long_lease` | 1 | `Receive`: the end of the lease of the code is not the start time of the read plus `Timeout` |
| `session_no_check` | 4 | `TxnBegin`: the session of the write is not open |
| `session_no_clear` | 3 | `JobCommit`: the database of the code has a key of a session that the transaction of the model cleared |
| `session_clear_all` | 2 | `JobCommit`: the database of the code does not have the keys of the other sessions |
| `session_no_fence` | 1 | `JobCommit` of a leader, after the database has a higher term |
| `session_close_held` | 2 | `Close`: the lease of the code does not end |
| `session_close_answer` | 32 | `Receive`: the worker of the code has the lease of an answer after its request for the end |
| `session_close_early` | 2 | `ReceiveClosed`: the leader of the model has not answered the request |

No invariant of the simulation is violated in the rejected run of
`session_long_lease` and of `session_no_check`.

Limitations:

- A run has one virtual clock, so the trace spec has a `Drift` of 0.
- The trace does not have the read of a client. `TxnBegin` is placed
  directly before `TxnCommit`. The trace validates that the session is
  open at the commit of a client. It does not validate that a commit of
  a client fails after a clear of the key of its session.
- The trace does not have the step at which a read of the coordinated
  state took its value. The model allows each term that the coordinated
  state had since the start of the read.
- A commit is placed at the step in which the harness sees that the
  record is committed.
- One trace has the action `ZombieCommit`, in a transaction that ends and
  opens no session. No trace has the action `Restart`.
- The trace does not have the owned keys, the ownership rows, the end
  records or the cleanup.
- A message that is lost stays in flight in the model.
- The trace does not follow a run after a reset of the database. No run
  has a reset.

## Invariants and properties

| Model | Invariant | Meaning |
|---|---|---|
| Recovery | `Durable` | When an epoch has ended, every LSN that the Proxy of the epoch acknowledged is at or below the Recovery Version |
| Recovery | `NoLoss` | Every record that a recovery must copy has its body on an old LogServer that answered |
| Recovery | `UniqueVersions` | An LSN is acknowledged in one epoch only |
| Recovery | `KcvSound` | The Known Committed Version of a LogServer is an acknowledged LSN, or the PEV of its epoch |
| Recovery | `BelowNextEpoch` | No LogServer persists a record of a client at or above the first LSN of the next epoch |
| Recovery | `ReadVersionOrder` | A read version is at or above every LSN that was acknowledged, in any epoch, before the client asked |
| Recovery | `StorageSafe` | When the StorageServer has the version of a read version, it has no record of a client at or below that version that a recovery discarded |
| Recovery | `StorageComplete` | At that time the StorageServer has every acknowledged record at or below that version |
| Resolver | `NoConflict` | No committed transaction read a key that another committed transaction wrote between the read version and the commit version of the first one, or at that commit version and earlier in the batch |
| Resolver | `BlindWritesCommit` | A transaction without read keys is never rejected |
| Watch | `ReadySound` | When the future of the watch is ready, an acknowledged record above the version of the watch has written another value than the value of the watch |
| Watch | `Fires` (temporal property) | If the value of the last acknowledged record differs from the value of the watch from some time on, the future becomes ready |
| Session | `LeaseSafe` | While the lease of a worker lasts, the session of the worker is open |
| Session | `KeysOfOpen` | The database has a key in the key range of an open session only |
| Session | `OneHolder` | No two workers have a lease that lasts for one session |
| Session | `ClosedSafe` | After a worker has the answer that its session has ended, the session is not open |
| Owned | `RowsMatch` | A session is the owner of a key exactly if the session has the ownership row of the key |
| Owned | `NoAbandonedKey` | A session with an ownership row is open or has an end record |
| Owned | `ForeignKeyKept` | The cleanup of a session clears no key of another session |
| Owned | `CleanupEnds` (temporal property) | Each owned key of an ended session is cleared or gets another owner |
| Owned | `RecordsEnd` (temporal property) | Each end record is cleared |

## Configs and results

All Recovery configs have 3 LogServers, a replication degree of 2 and a
`Gap` of 2. All Resolver configs have 2 keys, 3 transactions, a window of 3
versions and a `MaxStep` of 2. All Watch configs have 2 values. All
Session configs have a `Timeout` of 1. The results are from one machine
with 10 processors, on 2026-11-22 for Recovery and Resolver, on
2026-11-24 for Watch, on 2026-12-25 for Session, and on 2026-12-24 for
Owned.

### Configs that must pass

| Config | Bounds | Invariants | Distinct states | Time |
|---|---|---|---|---|
| `RecoverySafe` | 2 epochs, 7 versions | `Durable`, `NoLoss`, `UniqueVersions`, `KcvSound`, `BelowNextEpoch` | 1,107,907 | 9 s |
| `RecoveryReads` | 2 epochs, 5 versions, 1 request | `ReadVersionOrder` | 10,135,698 | 1 min 23 s |
| `RecoveryStorage` | 2 epochs, 6 versions | `StorageSafe`, `StorageComplete`, `BelowNextEpoch` | 3,580,158 | 37 s |
| `RecoverySafeThreeEpochs` | 3 epochs, 6 versions | As `RecoverySafe` | 48,258,908 | 19 min 5 s |
| `RecoveryStorageThreeEpochs` | 3 epochs, 6 versions | As `RecoveryStorage` | 713,242,009 | 3 h 34 min |
| `ResolverSafe` | 2 epochs, 11 versions, `Gap` 3 | `NoConflict`, `BlindWritesCommit` | 970,557 | 3 s |
| `ResolverSafeThreeEpochs` | 3 epochs, 15 versions, `Gap` 3 | As `ResolverSafe` | 4,445,361 | 14 s |
| `ResolverSmallestGap` | 2 epochs, 10 versions, `Gap` 2 | As `ResolverSafe` | 970,557 | 3 s |
| `WatchSafe` | 6 LSNs, 2 recoveries | `ReadySound`, and the temporal property `Fires` | 1,591,146 | 22 s |
| `SessionSafe` | 1 worker, 2 leaders, 1 session for each leader, no restart, clock times 0 to 3, `Grace` 2, `Drift` 0 | `LeaseSafe`, `KeysOfOpen`, `OneHolder`, `ClosedSafe` | 17,376,197 | 2 min 40 s |
| `SessionRestart` | 1 worker with 1 restart, 1 leader, 2 sessions, clock times 0 to 3, `Grace` 2, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 5,255,944 | 41 s |
| `SessionTwoWorkers` | 2 workers, 1 leader, 2 sessions, no restart, clock times 0 and 1, `Grace` 1, `Drift` 0 | As `SessionSafe` | 1,595,221 | 16 s |
| `SessionDrift` | 1 worker, 1 leader, 1 session, no restart, clock times 0 to 4, `Grace` 3, `Drift` 1, 1 stopped transaction that commits later | As `SessionSafe` | 605,900 | 5 s |
| `SessionKeys` | 1 worker, 1 transaction of a client at a time, 1 leader, 1 session, no restart, clock times 0 to 3, `Grace` 2, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 249,010 | 2 s |
| `SessionZombie` | 1 worker, 2 leaders, 1 session for each leader, no restart, clock times 0 and 1, `Grace` 1, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 1,979,727 | 18 s |
| `SessionClose` | 1 worker that ends its session, 2 leaders, 1 session for each leader, no restart, clock times 0 to 2, `Grace` 2, `Drift` 0 | As `SessionSafe` | 16,800,186 | 2 min 21 s |
| `SessionCloseRestart` | 1 worker that ends its session, with 1 restart, 1 leader, 2 sessions, clock times 0 to 2, `Grace` 2, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 8,756,691 | 1 min 2 s |
| `SessionCloseKeys` | 1 worker that ends its session, 1 transaction of a client at a time, 1 leader, 1 session, no restart, clock times 0 to 3, `Grace` 2, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 1,264,476 | 9 s |
| `OwnedSafe` | 3 sessions, 2 owned keys, 2 clients, 2 leaders, `Batch` 1, 1 second end of a session | `RowsMatch`, `NoAbandonedKey`, `ForeignKeyKept` | 9,888,874 | 41 s |
| `OwnedBatch` | 2 sessions, 3 owned keys, 2 clients, 2 leaders, `Batch` 2, 1 second end of a session | As `OwnedSafe` | 3,638,700 | 16 s |
| `OwnedCleanup` | 2 sessions, 3 owned keys, 1 client, 2 leaders, `Batch` 1, 1 second end of a session | As `OwnedSafe`, and the temporal properties `CleanupEnds` and `RecordsEnd` | 56,456 | 47 s |
| `OwnedNoCompare` | As `OwnedSafe`, with `CompareOwner = FALSE` | As `OwnedSafe` | 9,888,874 | 58 s |

Every config also checks `TypeOK`. Only `SessionKeys` and
`SessionCloseKeys` have a transaction of a client, so `KeysOfOpen` has no
key to check in the other 7 Session configs. Only `SessionClose`,
`SessionCloseRestart` and `SessionCloseKeys` have a worker that ends its
session, so `ClosedSafe` has no session to check in the other 6 Session
configs. Every Session config has at most 1 registration in flight for
each worker process.

### Configs with a planted bug

Each config must produce a counterexample.

| Config | Planted bug | Violated invariant | Time |
|---|---|---|---|
| `RecoveryAckReplicasOnly` | `AckAll = FALSE` | `Durable` | under 1 s |
| `RecoveryFewReplies` | `MinReplies = 1` | `NoLoss` | under 1 s |
| `RecoveryNoCas` | `CasWrite = FALSE` | `UniqueVersions` | 1 min 45 s |
| `RecoveryNoReport` | `Report = FALSE` | `ReadVersionOrder` | under 1 s |
| `RecoveryFewConfirms` | `Confirms = 1` | `ReadVersionOrder` | 5 s |
| `RecoveryNoRollback` | `Rollback = FALSE` | `StorageSafe` | 1 s |
| `RecoveryNoInFlightLimit` | `LimitInFlight = FALSE` | `StorageSafe` | 5 s |
| `ResolverNoCheck` | `Check = FALSE` | `NoConflict` | under 1 s |
| `ResolverNoBatchCheck` | `CheckBatch = FALSE` | `NoConflict` | under 1 s |
| `ResolverNoGap` | `Gap = 1` with a window of 3 | `NoConflict` | under 1 s |
| `WatchNoVerify` | `Verify = FALSE` | `ReadySound` | under 1 s |
| `WatchNoTrigger` | `Trigger = FALSE` | `Fires` | under 1 s |
| `WatchNoRecheck` | `Recheck = FALSE` | `Fires` | 3 s |
| `SessionNoFence` | `Fence = FALSE` | `LeaseSafe` | 6 s |
| `SessionAnswerWhileEnding` | `HoldAnswer = FALSE` | `LeaseSafe` | 2 s |
| `SessionLeaseFromAnswer` | `LeaseFromRead = FALSE` | `LeaseSafe` | 1 s |
| `SessionShortGrace` | `Grace = 2` with a `Timeout` of 1 and a `Drift` of 1 | `LeaseSafe` | 1 s |
| `SessionNoCheck` | `Check = FALSE` | `KeysOfOpen` | under 1 s |
| `SessionNoClear` | `Clear = FALSE` | `KeysOfOpen` | under 1 s |
| `SessionCloseHeld` | `CloseLease = FALSE` | `LeaseSafe` | 1 s |
| `SessionCloseAnswer` | `CloseIgnore = FALSE` | `LeaseSafe` | 1 s |
| `SessionCloseEarly` | `CloseCommit = FALSE` | `ClosedSafe` | 2 s |
| `OwnedNoEndRecord` | `EndRecord = FALSE` | `NoAbandonedKey` | under 1 s |
| `OwnedNoCheck` | `CheckSession = FALSE` | `NoAbandonedKey` | under 1 s |
| `OwnedKeepRow` | `MoveRow = FALSE` | `RowsMatch` | under 1 s |
| `OwnedClearRecord` | `KeepRecord = FALSE` | `NoAbandonedKey` | under 1 s |
| `OwnedClearForeign` | `MoveRow = FALSE` and `CompareOwner = FALSE` | `ForeignKeyKept` | under 1 s |
| `OwnedNoCleanup` | `EndRecord = FALSE` | `CleanupEnds` | 1 s |

- **`RecoveryAckReplicasOnly`**. A Proxy answers a client after the `K`
  LogServers that store the body have persisted the LSN. A LogServer that
  received the empty body has a lower Durable Version. A recovery that
  hears from that LogServer chooses a Recovery Version below the
  acknowledged LSN. A Proxy must therefore wait for every LogServer of the
  epoch. The recovery document defines the Known Committed Version in the
  same way: the version that is durable on all LogServers.
- **`RecoveryFewReplies`**. The paper requires more than `m - k` answers
  from `m` LogServers. With fewer answers, the LogServers that answered can
  all lack the body of a record.
- **`RecoveryNoCas`**. Two Sequencers recover the same epoch, and both
  write the coordinated state. Both new epochs acknowledge the same LSN.
- **`RecoveryNoReport`**. The Proxy answers a client and the Sequencer
  does not learn the LSN. The next read version is below the acknowledged
  LSN.
- **`RecoveryFewConfirms`**. One LogServer confirms the epoch. A recovery
  locks the 2 other LogServers, and the next epoch acknowledges an LSN. The
  Proxy of the ended epoch then gives a read version below that LSN. The
  number of confirmations must be `K`, because a recovery needs more than
  `m - k` locks.
- **`RecoveryNoRollback`**. The StorageServer keeps a record above the end
  version of an epoch, and has it when it reaches a read version of the
  next epoch.
- **`RecoveryNoInFlightLimit`**. The Sequencer of epoch 1 assigns the LSNs
  2 and 3 while its read version is 1. One LogServer persists both. A
  recovery chooses the Recovery Version 1, so the first LSN of epoch 2 is
  3. The StorageServer has the discarded record 3 of epoch 1 at the read
  version 3 of epoch 2. The unit tests of the StorageServer found this
  defect before the model had a StorageServer.
- **`ResolverNoCheck`**. The Resolver admits a transaction that read a
  key below a later write.
- **`ResolverNoBatchCheck`**. Two transactions of one batch read and write
  one key. The Resolver checks both against the versions before the batch,
  and admits both.
- **`ResolverNoGap`**. The Resolver of the new epoch has no history, and
  the read version of a transaction of the previous epoch is inside the
  MVCC window. The Resolver admits the transaction.
- **`WatchNoVerify`**. The StorageServer applies a record that is not
  acknowledged and that writes another value. It answers the watch, and
  the future is ready without a read. A recovery discards the record, so
  no acknowledged record has written another value.
- **`WatchNoTrigger`**. The StorageServer keeps the request, and applies
  a record that writes another value without a read of the key. The
  record is acknowledged, and the future never becomes ready.
- **`WatchNoRecheck`**. The watch has the value `v1`. An acknowledged
  record writes `v2`, and a record that is not acknowledged writes `v1`
  again. The StorageServer has applied both, so it keeps the request. A
  recovery discards the second record. After the rollback the
  StorageServer has `v2`. Without a read of the key after the rollback,
  the future never becomes ready. The recovery transaction does not
  write the key, so it causes no read.
- **`SessionNoFence`**. The leader of term 1 and the leader of term 2
  both know one session. The worker registers with the leader of term 2,
  and its lease lasts. The leader of term 1 has had no registration for
  `Grace`, and its transaction ends the session.
- **`SessionAnswerWhileEnding`**. A leader starts a transaction that
  ends a session. Before the commit, the leader answers a new
  registration of the session, and the lease of the worker lasts when
  the transaction commits.
- **`SessionLeaseFromAnswer`**. The lease of a worker starts when the
  worker receives the answer. The answer arrives late, and the lease
  lasts after the leader has ended the session.
- **`SessionShortGrace`**. The clock of the leader is 1 ahead of the
  clock of the worker. The leader ends the session 2 after its answer,
  and the clock of the worker has advanced by less than the `Timeout`
  since the start of the lease.
- **`SessionNoCheck`**. A client writes a key of a session without a
  read of the key of the session, after the end of the session. No later
  transaction clears the key.
- **`SessionNoClear`**. The end of a session clears the key of the
  session and not its key range.
- **`SessionCloseHeld`**. A worker asks for the end of its session and
  keeps its lease. The leader ends the session during the lease.
- **`SessionCloseAnswer`**. A leader answers a registration, and the worker
  then asks for the end of its session. The worker receives the answer
  after the request, and has a lease when the leader ends the session.
- **`SessionCloseEarly`**. A leader answers the request at the start of its
  transaction. The worker has the answer before the commit, and the
  session is open.

- **`OwnedNoEndRecord`**. A session with an owned key ends. No record names
  the session, so no leader finds its ownership rows.
- **`OwnedNoCheck`**. A session ends, and its cleanup clears the end record.
  A client then sets an owned key of the session.
- **`OwnedKeepRow`**. A session takes a key of another session, and the
  ownership row of the first session stays.
- **`OwnedClearRecord`**. A session has 2 owned keys. The first transaction
  of the cleanup reads 1 row and clears the end record.
- **`OwnedClearForeign`**. A session takes a key of another session, and the
  row of the first session stays. The cleanup of the first session clears the
  key of the second session.
- **`OwnedNoCleanup`**. A session has no end record, so no cleanup starts.

### The read of the owned keys in the cleanup

`OwnedNoCompare` passes without the read of the owned keys in the cleanup
(`CompareOwner = FALSE`). `OwnedClearForeign` has the same constant, and fails
because `set_owned/4` also keeps the row of the earlier owner. The read is
therefore necessary only if a row can name a key of another session. The
design keeps the read, because an application can cause that state with
`redwall:set/3`.

### The smallest gap

`ResolverSmallestGap` passes with a `Gap` of 2 and a window of 3, and
`ResolverNoGap` fails with a `Gap` of 1. In the model, the gap must be at
least the window minus 1: the first commit of a client in the new epoch is
at least `Gap + 1` above the last version of the previous epoch.
FoundationDB and redwall use a gap of 100,000,000 versions and a window
of 5,000,000 versions.

### Reachability configs

Each config must reach the state that its invariant says is never reached.

| Config | State |
|---|---|
| `RecoveryReachThirdEpoch` | The third epoch acknowledges a transaction |
| `RecoveryReachDiscard` | A recovery discards a persisted record |
| `RecoveryReachCopy` | A recovery copies a record to the new epoch |
| `RecoveryReachRollback` | The StorageServer removes a record |
| `RecoveryReachReadSecondEpoch` | A client receives a read version of the second epoch |
| `RecoveryReachStoreSecondEpoch` | The StorageServer applies a record of a client of the second epoch |
| `ResolverReachConflict` | The Resolver rejects a transaction for a conflict |
| `ResolverReachTooOldInEpoch` | The Resolver rejects a transaction as too old in the epoch of its read version |
| `ResolverReachTooOldAcrossEpochs` | The Resolver of a later epoch rejects a transaction with a read version of an earlier epoch as too old |
| `ResolverReachCommitSecondEpoch` | A transaction with read keys commits in the second epoch |
| `ResolverReachTwoInBatch` | Two transactions of one batch commit |
| `ResolverReachConflictInBatch` | The Resolver rejects a transaction for a conflict with an earlier transaction of its batch, and for no other reason |
| `WatchReachReady` | The future of the watch is ready |
| `WatchReachResend` | The client sends the watch again after a read that returned the value of the watch |
| `WatchReachRollbackAnswer` | The StorageServer answers the watch after a rollback |
| `WatchReachReadyAfterTimeout` | The future is ready after a request without an answer |
| `SessionReachEnd` | A transaction ends the session of a worker |
| `SessionReachSuperseded` | A transaction of a leader finds a higher term in the database |
| `SessionReachTakeover` | The lease of a worker lasts for a session that the leader of term 1 opened, after an answer of the leader of term 2 |
| `SessionReachSwitch` | A worker with a session has an answer with another session |
| `SessionReachLostCommit` | The process of a transaction stops after a commit that opened a session, and the leader has no result |
| `SessionReachAbort` | A commit clears the key of a session between the read and the commit of a client, so that the commit of the client fails |
| `SessionReachHeldWithDrift` | The clocks of a worker and of the leader of its session differ while the lease of the worker lasts |
| `SessionReachEndWithDrift` | A transaction ends the session of a worker, with a `Drift` of 1 |
| `SessionReachLateCommit` | A transaction whose process stopped before the commit ends the session of a worker |
| `SessionReachStaleRead` | The read of a worker returns an earlier term than the term of the coordinated state |
| `SessionReachClosed` | A worker with a session has the answer that its session has ended, before the clock of a leader is at `Grace` |
| `SessionReachClosedTakeover` | A leader ends a session that the leader of an earlier term opened, because the worker asks for the end |
| `OwnedReachTake` | A client takes a key of an ended session before the cleanup |
| `OwnedReachLateSet` | The end of a session makes a commit of `set_owned/4` fail |
| `OwnedReachCleanConflict` | A commit of a client makes the commit of a cleanup fail |
| `OwnedReachTwoCleanups` | Two leaders clean the same rows of one session |
| `OwnedReachSecondBatch` | The cleanup of a session needs more than one transaction |
| `OwnedReachRecordAgain` | A session has an end record after a second end, and has no ownership row |

All 34 configs reach their state in 2 s or less, except
`SessionReachSwitch`, which takes 11 s, and `SessionReachClosedTakeover`,
which takes 4 s.

### The smallest grace

`SessionDrift` passes with a `Timeout` of 1, a `Drift` of 1 and a `Grace`
of 3, and `SessionShortGrace` fails with a `Grace` of 2. In the model,
`Grace` must be at least `Timeout` plus 2 times `Drift`. With the
defaults of redwall, a `timeout_ms` of 5000 and a `grace_ms` of 10000,
this is a difference of at most 2500 ms between the clocks of two nodes
during a run.

### A finding of the model

The first version of `BelowNextEpoch` applied to every record. TLC found a
counterexample with 3 epochs: the recovery transaction of epoch 2 reaches
one LogServer, epoch 2 never accepts commits, and epoch 3 has the Recovery
Version of epoch 2. The two recovery transactions then have the same LSN.
A recovery transaction has no content, so no read is affected. The
invariant now applies to the records of clients, and the comments in
`redwall_sequencer` and `redwall_storage` state the exception.

## Commands

```
./check.sh RecoverySafe            # one config that must pass
./check.sh RecoveryNoCas fail      # one config that must find a violation
./check_all.sh resolver            # the Resolver configs, about 30 seconds
./check_all.sh watch               # the Watch configs, about 40 seconds
./check_all.sh session             # the Session configs, about 9 minutes
./check_all.sh recovery            # the quick Recovery configs, about 5 minutes
./check_all.sh owned               # the Owned configs, about 3 minutes
./check_all.sh quick               # resolver, watch, session, owned and recovery
./check_all.sh long                # the Recovery configs with 3 epochs, about 4 hours
```

## When to run TLC

The configs with 3 epochs take about 4 hours, so a change does not run
every config. The rule is:

| Change | Configs to run | Time |
|---|---|---|
| Code, tests or documents, and no file in `formal/` | None | 0 |
| A comment in a model | None | 0 |
| `Resolver.tla` or `MCResolver.tla` | `./check_all.sh resolver` | about 30 seconds |
| `Watch.tla` or `MCWatch.tla` | `./check_all.sh watch` | about 40 seconds |
| `Session.tla` or `MCSession.tla` | `./check_all.sh session`, and `make trace` | about 9 minutes, and 6 minutes |
| `Owned.tla` or `MCOwned.tla` | `./check_all.sh owned` | about 3 minutes |
| `Recovery.tla` or `MCRecovery.tla` | `./check_all.sh recovery` | about 5 minutes |
| `Recovery.tla`, before the end of a milestone or before a release | `./check_all.sh long`, as a background job | about 4 hours |

A change of the code that changes a rule of a model changes the model in
the same step. The configs with 3 epochs last passed for the commit
`1b56582`. A later change of `Recovery.tla` is recorded in the table of
results as not checked with 3 epochs until the long configs have passed
again.

## Limitations

- The bounds are small: 3 LogServers, at most 3 epochs and 7 versions in
  Recovery; 2 keys, 3 transactions and at most 3 epochs in Resolver; at
  most 2 workers, 2 leaders, 2 sessions and 5 clock times in Session; at
  most 3 sessions, 3 owned keys, 2 clients and 2 leaders in Owned.
- The five models are not composed. Session assumes that a transaction
  of a leader is one atomic step, and that the commit of a client fails
  after a commit that cleared a key that the client read. Resolver
  states the second assumption as `NoConflict`. Resolver assumes that a recovery keeps
  every record, and Recovery treats every transaction as admitted. Watch
  assumes that a read at a read version returns the value of the last
  acknowledged record, which Recovery states as `StorageSafe` and
  `StorageComplete`. Owned assumes that no session has the identifier of an
  ended session. `Session.tla` gives each session a new identifier.
- No trace validation covers Owned. The simulation checks the statements of
  Owned on the code (`S7` to `S10` of [VERIFIED.md](../VERIFIED.md)).
- The liveness properties of Owned are checked with 1 client, 2 sessions and
  3 owned keys only.
- Watch has one key, one watch, one StorageServer, 2 values, at most 6
  LSNs and at most 2 recoveries. It has no LogServers and no epochs.
- Recovery has no keys and no values. `StorageSafe` and `StorageComplete`
  are statements about sets of records, not about values that a client
  reads.
- Recovery has no clock. An LSN is the previous LSN plus 1, and the gap is
  2 versions.
- `Ack` joins the report to the Sequencer and the answer to the client in
  one step. The model does not have the state between the two steps.
- The StorageServer of the model can apply a record above the end version
  of an epoch at any time before `SSFollow`. The StorageServer of redwall
  applies no such record after it has read the coordinated state.
- The model copies each record in `PEV + 1 .. RV` to every new LogServer.
  FoundationDB copies a record to the LogServers of its tags.
- The model has one Proxy for each epoch, and one request for a read
  version.
- A Sequencer whose lock fails is not modelled, because that Sequencer
  changes nothing.
- Recovery, Resolver and Session check safety only. Watch has the
  liveness property `Fires`, and Owned has `CleanupEnds` and `RecordsEnd`. No property states that a leader ends the
  session of a stopped worker.
- In Session, a worker that ends its session has 1 leader and 2 sessions,
  or 2 leaders and 1 session for each leader. No config has a worker that
  ends its session together with a second worker, or with a `Drift` of 1.
- `ClosedSafe` covers the session that the worker knows. A registration
  from before the request that arrives after the answer can open another
  session. That session ends after `Grace`.
- No Session config has 2 workers with 2 leaders, a restart with 2
  leaders, a transaction of a client with 2 leaders or with a restart,
  or 2 registrations of one worker process in flight. The config with 2
  workers has the clock times 0 and 1. TLC did not finish a config with
  2 workers, 1 leader and the clock times 0 to 2 in 120 seconds.
- In Session, all clocks start at 0 and two clocks differ by at most
  `Drift` at every time. The model has no clock whose difference from
  another clock grows without a limit.
- In Session, a leader of an earlier term never stops. A leader of
  redwall stops when it learns of a later term.
- Trace validation checks the code against Session only without a
  difference between the clocks. See "Trace validation of Session.tla".
