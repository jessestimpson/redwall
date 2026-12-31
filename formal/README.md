# Formal model

The directory has five models:

| Model | Contents | Module for model checking |
|---|---|---|
| [Recovery.tla](Recovery.tla) | The logging protocol, the recovery, read versions and the StorageServers (paper, sections 2.4.3, 2.4.4 and 2.5) | [MCRecovery.tla](MCRecovery.tla) |
| [Resolver.tla](Resolver.tla) | The Resolver and the versions that protect a Resolver without history (paper, section 2.4.2 and Algorithm 1) | [MCResolver.tla](MCResolver.tla) |
| [Watch.tla](Watch.tla) | The watch: the request to the StorageServer, the answer, and the read of the client after the answer (FoundationDB 7.3, `watchValue` and `watchWaitForValueChange`). The paper does not describe watches | [MCWatch.tla](MCWatch.tla) |
| [Session.tla](Session.tla) | The sessions of the workers: the lease of a worker and the transactions of the leaders that open and end sessions. FoundationDB has no sessions of workers | [MCSession.tla](MCSession.tla) |
| [Owned.tla](Owned.tla) | The owned keys of a session, and the cleanup of these keys after the end of the session. FoundationDB has no sessions of workers | [MCOwned.tla](MCOwned.tla) |

The models are separate.

**Resolver.** The Resolver depends on versions and epochs only, and not on the
members of an epoch. One model with the recovery and the Resolver has a state space
that TLC does not finish.

**Watch.** The watch depends on the order of the records, on the acknowledged
records and on the discarded records only. `Watch.tla` has a log without
members and without epochs.

**Session.** A session depends on the transactions of the database only. In
`Session.tla`, a transaction of a leader is one atomic step, and the database
is three values.

**Owned.** The cleanup of the owned keys depends on the start and the end of a
session only, and not on the lease. `Owned.tla` has no workers and no clocks.
`SessionSafe` already has 17 million states without owned keys.

## Contents of Recovery.tla

| Part | In the model |
|---|---|
| Coordinated state | One register with two atomic operations: `LockCState` and `WriteCState`. `WriteMembers` is a third one, with `MaxChanges` above 0 |
| Sequencer | One for each epoch. It performs the recovery, sends the recovery transaction, assigns LSNs and keeps the read version |
| Proxy | One for each epoch. It keeps a Known Committed Version, answers clients and gives read versions |
| StorageServer | One for each element of `Stores`. It is a member of an epoch, or a follower. It keeps its version, its Known Committed Version and its records from one epoch to the next one |
| Members of an epoch | A set of StorageServers. Each non-empty set can be the members of epoch 1. The members of a later epoch are the StorageServers that joined it before the write of the coordinated state, so two epochs can have different numbers of members |
| Change of the members | With `MaxChanges` above 0, the Sequencer adds a StorageServer to the running epoch or removes a member from it |
| Log record | An LSN, the previous LSN, and the Known Committed Version of the Proxy |
| Request for a read version | One for each element of `Reads`. The Sequencer answers, and the members confirm that the epoch is live, in any order |

The model does not contain Resolvers, keys and values, the content of the
recovery transaction, the clock, the election of a ClusterController, the
removal of old records from the log of a StorageServer, a StorageServer that
starts again, or the reset of the database. A StorageServer that stops is a
StorageServer that takes no further step.

### Recovery

1. `LockCState(n)`: the Sequencer of epoch `n` raises the recovery count
   from `n - 1` to `n`, and reads the current log system.
2. `LockMember(n, s)`: the Sequencer locks the member `s` of the old epoch.
   The member answers with its version.
3. `EndEpoch(n)`: with at least one answer, the Sequencer computes the
   Recovery Version (RV) as the lowest version of the answers.
4. `Join(n, s)`: a StorageServer joins epoch `n`. A StorageServer above the RV
   removes the records above the RV. A StorageServer below the RV receives the
   missing records from a member that answered the lock (`CopyRecords`). The
   StorageServer then has the data of the old epoch up to the RV. A join
   can arrive after step 5. The StorageServer is then not a member.
5. `WriteCState(n)`: the Sequencer writes the new log system, if the
   recovery count is still `n`. The epoch needs at least one member.
6. `RecoveryTxn(n)`: the Sequencer sends the recovery transaction. Its
   LSN is `RV + Gap`, or 1 if the RV is 0. Its previous LSN and its Known
   Committed Version are the RV.
7. `Accept(n)`: every member has the recovery transaction. The Sequencer
   assigns LSNs. Its read version is the LSN of the recovery transaction.

### Commit

- `Assign(e)`: the Sequencer assigns the next LSN, if the LSN is less
  than `Gap` above the read version (`LimitInFlight`).
- `Persist(e, s, v)`: a member stores and applies a record, if the previous LSN
  of the record is the version of the member.
- `Ack(e, v)`: every member has the record. The Proxy raises its Known
  Committed Version, the Sequencer raises its read version (`Report`), and the
  Proxy answers the client. The model joins the three steps.

### Read version

`ReadStart(r, e)`, `ReadConfirm(r, s)`, `ReadSeq(r)` and `ReadDone(r)`
model one request. The Proxy answers when the Sequencer has answered and
every member has confirmed that no Sequencer has locked it.

### Followers

- `Follow(s, n)`: a StorageServer reads from the coordinated state that epoch
  `n` is written. It removes the records above the end version of its epoch
  (`Rollback`).
- `Tail(s, m)`: a follower applies the next record of a member.
- `Copy(s, m)`: a follower replaces its data with the data of another
  StorageServer, at the lower one of the version and the Known Committed
  Version of that StorageServer. The code copies only after the removal of
  records from the log. The model permits the copy at any time.

### Changes of the members of a running epoch

The process of an epoch changes the members without a recovery
([`redwall_epoch`](../src/redwall_epoch.erl), "Changes of the members"). The configs
with the name `RecoveryChange` and four reachability configs have
`MaxChanges = 2`. The trace validation has `MaxChanges = 1000`. The other configs
have `MaxChanges = 0`, without these changes.

The rule is: while the coordinated state can have one of two sets of
members, every acknowledged LSN is on every member of both sets. A recovery reads
one of the two sets, and needs the answer of one member of that set.

A StorageServer joins a running epoch in these steps:

1. `StartAdd(e, s)`: the follower `s` has a record of the epoch `e`. It joins the
   epoch and answers with its version. The Proxy sends the later records to `s`, and
   waits for the answers of `s` from now on.
2. `SendAdd(e)`: when `s` has every acknowledged LSN of the epoch, the Sequencer
   sends the larger set of members to the coordinated state.
3. `WriteMembers(e)`: the coordinated state takes the set, if the recovery count is
   still `e`.
4. `EndChange(e)`: the Sequencer learns that the coordinated state has the set.

`AbortAdd(e)` ends the addition without a recovery. It is possible only before step 2.

A member leaves a running epoch in these steps:

1. `StartRemove(e, s)`: the Sequencer sends the set without `s` to the coordinated
   state. The Proxy still waits for the answers of `s`. The set has at least one
   member.
2. `WriteMembers(e)`: as for an addition.
3. `EndChange(e)`: the Sequencer learns that the coordinated state has the set. The
   Proxy waits for `s` no longer, and `s` can stop.

The Sequencer makes one change at a time. If the coordinated state refuses the write,
or if the write has no answer, the Proxy continues to wait for the members of both
sets. `StepDown(s)` is the step in which a StorageServer reads from the coordinated
state that it is not a member, and becomes a follower.

An added StorageServer can still read the records of a member (`Tail`) until the
coordinated state has it. A removed member can still receive the records that were
sent before `EndChange` (`Persist`).

A write of the coordinated state can arrive more than one time, because the process
repeats a write without an answer. Each write of redwall has the number of the
change, and the coordinated state takes a write only with the number after the last
one. The model has no numbers: it does not take a set again after the end of the
change. The defect `repeated_write` removes this rule.

`ReadDone(r)` compares the confirmations with the members at the time of the answer. A
request that is in progress at `StartAdd` therefore also needs the confirmation of the
added StorageServer.

## Contents of Resolver.tla

| Part | In the model |
|---|---|
| Resolver | One for each epoch, with `lastCommit` of Algorithm 1 and the oldest version of the MVCC window |
| Transaction | A read version, a set of read keys and a set of write keys |
| Commit version | 1 to `MaxStep` above the last one, as with the clock of redwall |
| Batch | A transaction can join the batch of the last commit version. The Resolver checks the transactions of a batch in their order |
| New epoch | A Resolver without history. The first version is the last version plus `Gap` |

The model assumes that a recovery keeps every record. It does not contain
the StorageServer or more than one Resolver in an epoch.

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

The model does not contain epochs, the Resolver, more than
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
| Database | The stored term and the set of the open sessions |
| Transaction of a leader | Three steps. `JobStart` chooses the sessions to end and to open. `JobCommit` is the transaction. `JobReturn` gives the result to the leader. `JobLose` stops the process of the transaction before or after the commit. A process that `JobLose` stops before the commit can commit later (`ZombieCommit`), because a kill of the process does not withdraw a commit request that the Proxy has |
| Worker | `ReadBegin` records the time of the clock and starts a read of the coordinated state. `ReadEnd` returns a term that the coordinated state had during the read. `ReadFail` ends a read without a result. `Register` sends a registration to the leader of the last read. `Receive` takes an answer of that leader. `Restart` starts a new worker process without a session |
| Registration | A message with the term, the worker process, the session of the worker and the start time of the last read. `Deliver` gives the message to the leader of its term. The leader has the last registration of each worker process that it has not answered. `Forget` removes the registration of a worker process whose connection the leader has lost |
| Answer | A message with the session and the start time of the registration. A worker receives the answers in any order. A message can be delivered more than one time, because two messages of the code can have the same content |
| End of a session by its worker | `Close` ends the lease of the worker. The registrations of the worker then ask for the end of the session and have no start time. The next `JobStart` of the leader ends the session. `JobReturn` answers the worker, if the worker asked before `JobStart` and no session of the worker is open. `ReceiveClosed` takes the answer. `MaxCloses` is the number of workers that end their session |
| Clock | One for each worker and one for each leader. `Tick` advances a set of clocks by 1. Two clocks differ by at most `Drift` |
| Lease | The lease of a worker ends `Timeout` after the start time of the answer. A leader ends a session `Grace` after the last answer for the session |

The model does not contain epochs, the Resolver, the
StorageServer, the election of a leader, a reset of the database, the
keys of an application, or the subscribers of the events of a session.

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

1. The simulation records the state of the coordinated state, of the process
   of each epoch and of each StorageServer after every step.
2. [`dst/redwall_dst_trace.erl`](../dst/redwall_dst_trace.erl) converts
   the changes into a sequence of model actions with their arguments, and
   writes the sequence to `TraceData.tla`. The header of that module
   describes the derivation.
3. `TraceRecovery.tla` has one behaviour, which takes the actions in
   order. After a change of the code, the variables of the model must
   equal the state of the code.
4. `check_trace.sh <dir>` runs TLC. If TLC cannot take every action, the
   script prints the first action that the model did not permit.

`make trace` validates 360 runs of `Recovery.tla`. Results of 2026-12-31:

| Runs | Seeds | Actions of the model | Confirmations | StorageServers | `Persist` | `Follow` | `Tail` | `Copy` |
|---|---|---|---|---|---|---|---|---|
| No faults | 40 | 34,188 | 2,819 | 160 | 8,251 | 45 | 868 | 0 |
| Faults | 100 | 36,946 | 2,878 | 551 | 6,308 | 764 | 1,821 | 49 |
| ClusterControllers and faults | 40 | 14,331 | 1,090 | 203 | 2,444 | 224 | 338 | 23 |
| A peace cluster and faults | 40 | 13,025 | 1,056 | 220 | 2,166 | 243 | 792 | 39 |
| Changes of the members, no faults | 40 | 29,334 | 2,370 | 160 | 5,778 | 102 | 2,180 | 1 |
| Changes of the members and faults | 60 | 20,463 | 1,476 | 331 | 3,219 | 490 | 1,266 | 43 |
| ClusterControllers, planned stops and faults | 40 | 13,434 | 1,056 | 332 | 1,874 | 420 | 743 | 110 |

The last three rows have these actions of the changes of the members:

| Runs | `StartAdd` | `SendAdd` | `AbortAdd` | `StartRemove` | `WriteMembers` | `EndChange` | `StepDown` |
|---|---|---|---|---|---|---|---|
| Changes of the members, no faults | 134 | 134 | 0 | 269 | 395 | 395 | 261 |
| Changes of the members and faults | 62 | 44 | 5 | 138 | 170 | 167 | 124 |
| ClusterControllers, planned stops and faults | 22 | 21 | 0 | 135 | 148 | 135 | 95 |

A run has 3 to 5 StorageServers, and more after a kill. `Stores` of
`TraceRecovery.tla` has every StorageServer of the run. TLC checks the
invariants `Durable`, `UniqueVersions`, `KcvSound`, `ReadVersionOrder`,
`StorageSafe` and `StorageComplete` in each state.

`make trace` also runs 9 planted defects, which TLC must reject:

| Planted defect | First seed that TLC rejects | Rejected action |
|---|---|---|
| `ack_early` | 1 | `Ack`: not every member of the epoch has persisted the LSN |
| `no_cas` | 7 | `EndEpoch` of epoch 2, the first action of the trace |
| `no_report` | 1 | `Ack`: the read version of the code is not the read version of the model |
| `no_push_order`, in the runs of `disconnects_test_` | 1 | A StorageServer whose log has a record and does not have the previous record |
| `no_confirm` | 1 | `ReadDone`: a member has not confirmed the epoch |
| `no_rollback` | 3 | `Persist`: the StorageServer has a record that the StorageServer of the model has removed |
| `early_remove` | 1 | `StartRemove`: the process of the epoch no longer has the removed member |
| `late_add` | 1 | `SendAdd`: the process of the epoch does not have the added StorageServer as a member |
| `missing_records` | 2 | `SendAdd`: the StorageServer lacks an acknowledged LSN |

Because trace validation checks the code against the model, the TLC configs
do not need a new run when only the code changes.

### Limitations of the trace validation

**Requests for a read version.** One confirmation of the process of an epoch
is one request of the model. The trace does not have the time at which a
client sent its request. A `ReadConfirm`
action is placed at the start of the confirmation, for a member that no
`LockMember` action had locked.

**StorageServer.** The trace compares the LSNs of the writes of a store with the
records that the StorageServer of the model has applied. It does not compare
keys and values. The model does not have the removal of records from the log.

**LSNs.** In the model, an LSN is the previous LSN plus 1. Each LSN of the
code gets a number of the model that keeps the order of the LSNs. The values
of the LSNs and the limit on the versions in flight (`LimitInFlight = FALSE`)
are not validated. The process of an epoch can assign an LSN and stop before
the harness reads its state. The record of a member then gives the `Assign`
action.

**Other models.** `Resolver.tla` and `Watch.tla` have no trace validation.

## Trace validation of Session.tla

Trace validation also checks that a run of the code with sessions is a
behaviour of `Session.tla`.

1. `redwall_worker` and `redwall_cluster_controller` log the content of
   each message that they send or receive, and values of their state.
   The harness logs each new term of the coordinated state, and each
   committed record of a member that changes a key of a session.
2. [`dst/redwall_dst_session_trace.erl`](../dst/redwall_dst_session_trace.erl)
   converts the log into a sequence of model actions with their
   arguments, and writes the sequence to `TraceData.tla`. The header of
   that module describes the derivation.
3. `TraceSession.tla` has one behaviour, which takes the actions in
   order. After an action, the variables of the model must equal the
   values of the code. TLC checks `LeaseSafe`, `OneHolder` and
   `ClosedSafe` in each state.
4. `check_trace.sh <dir> TraceSession` runs TLC.

The trace spec has the times of the simulation: a `Timeout` of 200, a
`Grace` of 500 and a `Drift` of 0. A `Clock` step sets every clock of the
model to the time of the virtual clock.

`make trace` validates 380 runs with sessions. Results of 2026-12-31:

| Runs | Seeds | Actions of the model | `Receive` | `JobCommit` |
|---|---|---|---|---|
| No faults | 30 | 33,306 | 5,162 | 60 |
| Cuts of a worker node | 100 | 339,611 | 34,400 | 306 |
| Every fault | 100 | 119,339 | 9,987 | 352 |
| Partitions between ClusterController nodes | 50 | 61,907 | 5,297 | 201 |
| Cuts of a worker node, and calls of `redwall_session:close/2` | 50 | 154,779 | 13,198 | 257 |
| Every fault, and calls of `redwall_session:close/2` | 50 | 55,142 | 3,523 | 199 |

The last two rows have 255 `Close` actions and 245 `ReceiveClosed` actions.

The runs also have 5 planted defects, which TLC must reject. The
seeds are the results of 2026-12-31:

| Planted defect | First seed that TLC rejects | Rejected action |
|---|---|---|
| `session_long_lease` | 1 | `Receive`: the end of the lease of the code is not the start time of the read plus `Timeout` |
| `session_no_fence` | 9 | `JobCommit` of a leader, after the database has a higher term |
| `session_close_held` | 2 | `Close`: the lease of the code does not end |
| `session_close_answer` | 4 | `Receive`: the worker of the code has the lease of an answer after its request for the end |
| `session_close_early` | 2 | `ReceiveClosed`: the leader of the model has not answered the request |

An invariant of the simulation is also violated in 4 of the 5 rejected runs. The
run of `session_long_lease` at seed 1 violates none.

Limitations:

- A run has one virtual clock, so the trace spec has a `Drift` of 0.
- The trace does not have the step at which a read of the coordinated
  state took its value. The model allows each term that the coordinated
  state had since the start of the read.
- A commit is placed at the step in which the harness sees that the
  record is committed.
- The 380 traces have 4 `ZombieCommit` actions. No trace has the action `Restart`.
- The trace does not have the transactions of the clients, the owned keys,
  the ownership rows, the end records or the cleanup.
- A message that is lost stays in flight in the model.
- The trace does not follow a run after a reset of the database. No run
  has a reset.

## Invariants and properties

| Model | Invariant | Meaning |
|---|---|---|
| Recovery | `Durable` | When an epoch has ended, every LSN that the Proxy of the epoch acknowledged is at or below the Recovery Version |
| Recovery | `UniqueVersions` | An LSN is acknowledged in one epoch only |
| Recovery | `KcvSound` | A StorageServer has no record at or below its Known Committed Version that a recovery discarded, and no recovery in progress discards one |
| Recovery | `BelowNextEpoch` | No member persists a record of a client at or above the first LSN of the next epoch |
| Recovery | `MembersCanJoin` | A member that answered the lock of a recovery has joined the new epoch or can join it |
| Recovery | `ReadVersionOrder` | A read version is at or above every LSN that was acknowledged, in any epoch, before the client asked |
| Recovery | `StorageSafe` | When a StorageServer has the version of a read version, it has no record of a client at or below that version that a recovery discarded |
| Recovery | `StorageComplete` | At that time the StorageServer has every acknowledged record at or below that version |
| Resolver | `NoConflict` | No committed transaction read a key that another committed transaction wrote between the read version and the commit version of the first one, or at that commit version and earlier in the batch |
| Resolver | `BlindWritesCommit` | A transaction without read keys is never rejected |
| Watch | `ReadySound` | When the future of the watch is ready, an acknowledged record above the version of the watch has written another value than the value of the watch |
| Watch | `Fires` (temporal property) | If the value of the last acknowledged record differs from the value of the watch from some time on, the future becomes ready |
| Session | `LeaseSafe` | While the lease of a worker lasts, the session of the worker is open |
| Session | `OneHolder` | No two workers have a lease that lasts for one session |
| Session | `ClosedSafe` | After a worker has the answer that its session has ended, the session is not open |
| Owned | `RowsMatch` | A session is the owner of a key exactly if the session has the ownership row of the key |
| Owned | `NoAbandonedKey` | A session with an ownership row is open or has an end record |
| Owned | `ForeignKeyKept` | The cleanup of a session clears no key of another session |
| Owned | `CleanupEnds` (temporal property) | Each owned key of an ended session is cleared or gets another owner |
| Owned | `RecordsEnd` (temporal property) | Each end record is cleared |

## Configs and results

All Recovery configs have 3 StorageServers, except `RecoveryNoCas`,
`RecoveryReads`, `RecoveryFourEpochs`, `RecoveryChangeThreeEpochs`,
`RecoveryChangeReads` and `RecoveryChangeReadsLateAdd` with 2. They have a `Gap` of 2, except
`RecoveryFourEpochs` with 1, and `AckMissing = 0` and
`ConfirmMissing = 0` unless the config plants a bug. All Resolver configs have
2 keys, 3 transactions, a window of 3 versions and a `MaxStep` of 2. All Watch
configs have 2 values. All Session configs have a `Timeout` of 1. The results
are from two runs on 2026-12-31, on one machine with 10 processors: one run of the
Recovery configs, and an earlier run of the other configs.

### Configs that must pass

| Config | Bounds | Invariants | Distinct states | Time |
|---|---|---|---|---|
| `RecoverySafe` | 3 StorageServers, 3 epochs, 4 versions | `Durable`, `UniqueVersions`, `KcvSound`, `BelowNextEpoch`, `StorageSafe`, `StorageComplete` | 33,754,769 | 10 min 44 s |
| `RecoveryReads` | 2 StorageServers, 3 epochs, 4 versions, 1 request | `ReadVersionOrder` | 3,996,118 | 47 s |
| `RecoveryFourEpochs` | 2 StorageServers, 4 epochs, 3 versions, `Gap` 1 | As `RecoverySafe`, and `MembersCanJoin` | 2,074,045 | 24 s |
| `RecoveryChange` | 3 StorageServers, 2 epochs, 4 versions, 2 changes of the members | As `RecoveryFourEpochs` | 8,491,956 | 2 min 59 s |
| `RecoveryChangeThreeEpochs` | 2 StorageServers, 3 epochs, 4 versions, 2 changes of the members | As `RecoveryFourEpochs` | 4,101,975 | 53 s |
| `RecoveryChangeReads` | 2 StorageServers, 2 epochs, 4 versions, 1 request, 2 changes of the members | `ReadVersionOrder` | 2,648,245 | 30 s |
| `ResolverSafe` | 3 epochs, 15 versions, `Gap` 3 | `NoConflict`, `BlindWritesCommit` | 4,445,361 | 19 s |
| `ResolverSmallestGap` | 2 epochs, 10 versions, `Gap` 2 | As `ResolverSafe` | 970,557 | 3 s |
| `WatchSafe` | 6 LSNs, 2 recoveries | `ReadySound`, and the temporal property `Fires` | 1,591,146 | 24 s |
| `SessionSafe` | 1 worker, 2 leaders, 1 session for each leader, no restart, clock times 0 to 3, `Grace` 2, `Drift` 0 | `LeaseSafe`, `OneHolder`, `ClosedSafe` | 17,376,197 | 2 min 50 s |
| `SessionRestart` | 1 worker with 1 restart, 1 leader, 2 sessions, clock times 0 to 3, `Grace` 2, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 5,255,944 | 44 s |
| `SessionTwoWorkers` | 2 workers, 1 leader, 2 sessions, no restart, clock times 0 and 1, `Grace` 1, `Drift` 0 | As `SessionSafe` | 1,595,221 | 17 s |
| `SessionDrift` | 1 worker, 1 leader, 1 session, no restart, clock times 0 to 4, `Grace` 3, `Drift` 1, 1 stopped transaction that commits later | As `SessionSafe` | 605,900 | 5 s |
| `SessionZombie` | 1 worker, 2 leaders, 1 session for each leader, no restart, clock times 0 and 1, `Grace` 1, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 1,979,727 | 19 s |
| `SessionClose` | 1 worker that ends its session, 2 leaders, 1 session for each leader, no restart, clock times 0 to 2, `Grace` 2, `Drift` 0 | As `SessionSafe` | 16,800,186 | 2 min 33 s |
| `SessionCloseRestart` | 1 worker that ends its session, with 1 restart, 1 leader, 2 sessions, clock times 0 to 2, `Grace` 2, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 8,756,691 | 1 min 6 s |
| `SessionCloseZombie` | 1 worker that ends its session, 1 leader, 1 session, no restart, clock times 0 to 3, `Grace` 2, `Drift` 0, 1 stopped transaction that commits later | As `SessionSafe` | 484,083 | 4 s |
| `OwnedSafe` | 3 sessions, 2 owned keys, 2 clients, 2 leaders, `Batch` 1, 1 second end of a session | `RowsMatch`, `NoAbandonedKey`, `ForeignKeyKept` | 9,888,874 | 49 s |
| `OwnedBatch` | 2 sessions, 3 owned keys, 2 clients, 2 leaders, `Batch` 2, 1 second end of a session | As `OwnedSafe` | 3,638,700 | 17 s |
| `OwnedCleanup` | 2 sessions, 3 owned keys, 1 client, 2 leaders, `Batch` 1, 1 second end of a session | As `OwnedSafe`, and the temporal properties `CleanupEnds` and `RecordsEnd` | 56,456 | 44 s |
| `OwnedNoCompare` | As `OwnedSafe`, with `CompareOwner = FALSE` | As `OwnedSafe` | 9,888,874 | 49 s |

Every config also checks `TypeOK`. Only `SessionClose`,
`SessionCloseRestart` and `SessionCloseZombie` have a worker that ends its
session, so `ClosedSafe` has no session to check in the other 5 Session
configs. Every Session config has at most 1 registration in flight for
each worker process.

### Configs with a planted bug

Each config must produce a counterexample.

| Config | Planted bug | Violated invariant | Time |
|---|---|---|---|
| `RecoveryAckEarly` | `AckMissing = 1` | `Durable` | under 1 s |
| `RecoveryNoCas` | `CasWrite = FALSE` | `UniqueVersions` | 1 s |
| `RecoveryNoReport` | `Report = FALSE` | `ReadVersionOrder` | under 1 s |
| `RecoveryFewConfirms` | `ConfirmMissing = 1` | `ReadVersionOrder` | 12 s |
| `RecoveryNoRollback` | `Rollback = FALSE` | `StorageSafe` | 1 s |
| `RecoveryNoInFlightLimit` | `LimitInFlight = FALSE` | `StorageSafe` | 4 s |
| `RecoveryNoRecordCopy` | `CopyRecords = FALSE` | `StorageComplete` | under 1 s |
| `RecoveryChangeNoCas` | `ChangeDefect = "no_cas"` | `Durable` | 3 s |
| `RecoveryChangeEarlyRemove` | `ChangeDefect = "early_remove"` | `Durable` | 1 s |
| `RecoveryChangeMissingRecords` | `ChangeDefect = "missing_records"` | `Durable` | 2 s |
| `RecoveryChangeLateAdd` | `ChangeDefect = "late_add"` | `Durable` | 3 s |
| `RecoveryChangeReadsLateAdd` | `ChangeDefect = "late_add"`, with 1 request for a read version | `ReadVersionOrder` | 7 s |
| `RecoveryChangeUnknownAbort` | `ChangeDefect = "unknown_abort"` | `Durable` | 5 s |
| `RecoveryChangeRepeatedWrite` | `ChangeDefect = "repeated_write"` | `Durable` | 52 s |
| `ResolverNoCheck` | `Check = FALSE` | `NoConflict` | under 1 s |
| `ResolverNoBatchCheck` | `CheckBatch = FALSE` | `NoConflict` | under 1 s |
| `ResolverNoGap` | `Gap = 1` with a window of 3 | `NoConflict` | under 1 s |
| `WatchNoVerify` | `Verify = FALSE` | `ReadySound` | under 1 s |
| `WatchNoTrigger` | `Trigger = FALSE` | `Fires` | under 1 s |
| `WatchNoRecheck` | `Recheck = FALSE` | `Fires` | 3 s |
| `SessionNoFence` | `Fence = FALSE` | `LeaseSafe` | 6 s |
| `SessionAnswerWhileEnding` | `HoldAnswer = FALSE` | `LeaseSafe` | 3 s |
| `SessionLeaseFromAnswer` | `LeaseFromRead = FALSE` | `LeaseSafe` | 1 s |
| `SessionShortGrace` | `Grace = 2` with a `Timeout` of 1 and a `Drift` of 1 | `LeaseSafe` | 1 s |
| `SessionCloseHeld` | `CloseLease = FALSE` | `LeaseSafe` | 2 s |
| `SessionCloseAnswer` | `CloseIgnore = FALSE` | `LeaseSafe` | 2 s |
| `SessionCloseEarly` | `CloseCommit = FALSE` | `ClosedSafe` | 2 s |
| `OwnedNoEndRecord` | `EndRecord = FALSE` | `NoAbandonedKey` | under 1 s |
| `OwnedNoCheck` | `CheckSession = FALSE` | `NoAbandonedKey` | under 1 s |
| `OwnedKeepRow` | `MoveRow = FALSE` | `RowsMatch` | under 1 s |
| `OwnedClearRecord` | `KeepRecord = FALSE` | `NoAbandonedKey` | under 1 s |
| `OwnedClearForeign` | `MoveRow = FALSE` and `CompareOwner = FALSE` | `ForeignKeyKept` | under 1 s |
| `OwnedNoCleanup` | `EndRecord = FALSE` | `CleanupEnds` | under 1 s |

#### Defects of Recovery

**`RecoveryAckEarly`**. A Proxy answers a client when one member does not have
the LSN. A recovery that hears from that member chooses a Recovery Version below
the acknowledged LSN. A Proxy must therefore wait for every member of the
epoch. The recovery document defines the Known Committed Version in the same
way: the version that is durable on all LogServers, whose duties the members have
in redwall.

**`RecoveryNoCas`**. Two Sequencers recover the same epoch, and both write the
coordinated state. Both new epochs acknowledge the same LSN.

**`RecoveryNoReport`**. The Proxy answers a client and the Sequencer does not
learn the LSN. The next read version is below the acknowledged LSN.

**`RecoveryFewConfirms`**. One member does not confirm the epoch. A recovery
needs the answer of 1 member. It locks that member, and the next epoch
acknowledges an LSN. The Proxy of the ended epoch then gives a read version
below that LSN. Every member must therefore confirm the epoch.

**`RecoveryNoRollback`**. A StorageServer keeps a record above the end version
of an epoch, and has it when it reaches a read version of the next epoch.

**`RecoveryNoInFlightLimit`**. The Sequencer of epoch 1 assigns the LSNs 2 and 3
while its read version is 1. One member persists both. A recovery chooses the
Recovery Version 1, so the first LSN of epoch 2 is 3. A StorageServer has the
discarded record 3 of epoch 1 at the read version 3 of epoch 2.

**`RecoveryNoRecordCopy`**. A StorageServer below the Recovery Version joins the
new epoch without the missing records. It then lacks an acknowledged record at
a read version of the new epoch.

**`RecoveryChangeNoCas`**. A Sequencer locks the coordinated state and reads the
members of the epoch. The coordinated state then takes a removal. The epoch
acknowledges an LSN without the removed member. The recovery uses the answer of the
removed member only, and discards the LSN.

**`RecoveryChangeEarlyRemove`**. The Proxy stops waiting for a member before the
coordinated state has the removal. A recovery that uses the answer of that member
only discards an acknowledged LSN.

**`RecoveryChangeMissingRecords`**. The coordinated state takes the addition of a
StorageServer that lacks an acknowledged LSN. A recovery that uses the answer of that
StorageServer only discards the LSN.

**`RecoveryChangeLateAdd`** and **`RecoveryChangeReadsLateAdd`**. The coordinated
state has the added StorageServer, and the Proxy does not wait for it yet. A recovery
that uses the answer of the added StorageServer only discards an acknowledged LSN. A
request for a read version without the confirmation of that StorageServer returns a
version below an acknowledged LSN of the next epoch.

**`RecoveryChangeRepeatedWrite`**. The coordinated state takes an old write of the
members after a later change. The coordinated state then has a StorageServer that
the Proxy does not wait for.

**`RecoveryChangeUnknownAbort`**. The write of an addition has changed the coordinated
state, and the Sequencer has no answer. The Sequencer treats the write as failed, and
the Proxy stops waiting for the added StorageServer. The result is the one of
`RecoveryChangeLateAdd`.

#### Defects of Resolver

**`ResolverNoCheck`**. The Resolver admits a transaction that read a key below
a later write.

**`ResolverNoBatchCheck`**. Two transactions of one batch read and write one
key. The Resolver checks both against the versions before the batch, and
admits both.

**`ResolverNoGap`**. The Resolver of the new epoch has no history, and the
read version of a transaction of the previous epoch is inside the MVCC window.
The Resolver admits the transaction.

#### Defects of Watch

**`WatchNoVerify`**. The StorageServer applies a record that is not
acknowledged and that writes another value. It answers the watch, and the
future is ready without a read. A recovery discards the record, so no
acknowledged record has written another value.

**`WatchNoTrigger`**. The StorageServer keeps the request, and applies a
record that writes another value without a read of the key. The record is
acknowledged, and the future never becomes ready.

**`WatchNoRecheck`**. The watch has the value `v1`. An acknowledged record
writes `v2`, and a record that is not acknowledged writes `v1` again. The
StorageServer has applied both, so it keeps the request. A recovery discards
the second record. After the rollback the StorageServer has `v2`. Without a
read of the key after the rollback, the future never becomes ready. The
recovery transaction does not write the key, so it causes no read.

#### Defects of Session

**`SessionNoFence`**. The leader of term 1 and the leader of term 2 both know
one session. The worker registers with the leader of term 2, and its lease
lasts. The leader of term 1 has had no registration for `Grace`, and its
transaction ends the session.

**`SessionAnswerWhileEnding`**. A leader starts a transaction that ends a
session. Before the commit, the leader answers a new registration of the
session, and the lease of the worker lasts when the transaction commits.

**`SessionLeaseFromAnswer`**. The lease of a worker starts when the worker
receives the answer. The answer arrives late, and the lease lasts after the
leader has ended the session.

**`SessionShortGrace`**. The clock of the leader is 1 ahead of the clock of
the worker. The leader ends the session 2 after its answer, and the clock of
the worker has advanced by less than the `Timeout` since the start of the
lease.

**`SessionCloseHeld`**. A worker asks for the end of its session and keeps its
lease. The leader ends the session during the lease.

**`SessionCloseAnswer`**. A leader answers a registration, and the worker then
asks for the end of its session. The worker receives the answer after the
request, and has a lease when the leader ends the session.

**`SessionCloseEarly`**. A leader answers the request at the start of its
transaction. The worker has the answer before the commit, and the session is
open.

#### Defects of Owned

**`OwnedNoEndRecord`**. A session with an owned key ends. No record names the
session, so no leader finds its ownership rows.

**`OwnedNoCheck`**. A session ends, and its cleanup clears the end record. A
client then sets an owned key of the session.

**`OwnedKeepRow`**. A session takes a key of another session, and the
ownership row of the first session stays.

**`OwnedClearRecord`**. A session has 2 owned keys. The first transaction of
the cleanup reads 1 row and clears the end record.

**`OwnedClearForeign`**. A session takes a key of another session, and the row
of the first session stays. The cleanup of the first session clears the key of
the second session.

**`OwnedNoCleanup`**. A session has no end record, so no cleanup starts.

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
| `RecoveryReachKeep` | A recovery with the answer of 1 of several members keeps a record that no Proxy acknowledged, and the new epoch accepts commits |
| `RecoveryReachRollback` | A StorageServer removes a record |
| `RecoveryReachNewMember` | An epoch that accepts commits has a member that was not a member of the epoch before |
| `RecoveryReachLateJoin` | A StorageServer joins an epoch and is not a member of it |
| `RecoveryReachReadSecondEpoch` | A client receives a read version of the second epoch |
| `RecoveryReachFollowSecondEpoch` | A follower applies a record of a client of the second epoch |
| `RecoveryReachReplace` | An epoch adds a StorageServer, removes another member, and acknowledges an LSN that the removed member does not have. No recovery has started |
| `RecoveryReachRecoverFromAdded` | A recovery uses the answer of an added member only, after the epoch has acknowledged an LSN |
| `RecoveryReachWriteRefused` | An epoch ends before the coordinated state has taken a set of members, and the next epoch accepts commits |
| `RecoveryReachUnknownWrite` | An epoch ends after the coordinated state has taken a set of members and before the Sequencer has learned it |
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

All 39 configs reach their state in 2 s or less, except
`RecoveryReachRecoverFromAdded`, which takes 26 s,
`SessionReachSwitch`, which takes 12 s, and `SessionReachClosedTakeover`,
which takes 4 s.

### The smallest grace

`SessionDrift` passes with a `Timeout` of 1, a `Drift` of 1 and a `Grace`
of 3, and `SessionShortGrace` fails with a `Grace` of 2. In the model,
`Grace` must be at least `Timeout` plus 2 times `Drift`. With the
defaults of redwall, a `timeout_ms` of 5000 and a `grace_ms` of 10000,
this is a difference of at most 2500 ms between the clocks of two nodes
during a run.

### A finding of the simulation

The simulation found a cluster without an epoch on 2026-12-29. An epoch ended
before its first record, and the recovery of the next epoch stopped after the
joins. The StorageServers then refused every later join, because they did not
record the epoch that the joins had recovered. The state needs 4 epochs, so
`RecoverySafe` with 3 epochs did not contain it. `RecoveryFourEpochs` and the
invariant `MembersCanJoin` were added with the correction. TLC finds a violation
of `MembersCanJoin` in the model without the correction after 31,365 distinct
states.

### A finding of the model

The first version of `BelowNextEpoch` applied to every record. TLC found a
counterexample with 3 epochs: the recovery transaction of epoch 2 reaches
one member, epoch 2 never accepts commits, and epoch 3 has the Recovery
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
./check_all.sh recovery            # the Recovery configs, about 15 minutes
./check_all.sh owned               # the Owned configs, about 3 minutes
./check_all.sh all                 # every config
```

## When to run TLC

The time of a set depends on the model, so a change does not run every
config. The rule is:

| Change | Configs to run | Time |
|---|---|---|
| Code, tests or documents, and no file in `formal/` | None | 0 |
| A comment in a model | None | 0 |
| `Resolver.tla` or `MCResolver.tla` | `./check_all.sh resolver` | about 30 seconds |
| `Watch.tla` or `MCWatch.tla` | `./check_all.sh watch` | about 40 seconds |
| `Session.tla` or `MCSession.tla` | `./check_all.sh session`, and `make trace` | about 9 minutes, and 6 minutes |
| `Owned.tla` or `MCOwned.tla` | `./check_all.sh owned` | about 3 minutes |
| `Recovery.tla` or `MCRecovery.tla` | `./check_all.sh recovery`, and `make trace` | about 19 minutes, and 6 minutes |

A change of the code that changes a rule of a model changes the model in
the same step.

## Limitations

### All models

**Bounds.** The bounds are small: 3 StorageServers, at most 3 epochs and 4
versions in Recovery; 2 keys, 3 transactions and at most 3 epochs in Resolver;
at most 2 workers, 2 leaders, 2 sessions and 5 clock times in Session; at most
3 sessions, 3 owned keys, 2 clients and 2 leaders in Owned.

**Composition.** The five models are not composed. Session assumes that a
transaction of a leader is one atomic step, and that the commit of a client
fails after a commit that cleared a key that the client read. Resolver states
the second assumption as `NoConflict`. Resolver assumes that a recovery keeps
every record, and Recovery treats every transaction as admitted. Watch assumes
that a read at a read version returns the value of the last acknowledged
record, which Recovery states as `StorageSafe` and `StorageComplete`. Owned
assumes that no session has the identifier of an ended session. `Session.tla`
gives each session a new identifier.

**Safety and liveness.** Recovery, Resolver and Session check safety only.
Watch has the liveness property `Fires`, and Owned has `CleanupEnds` and
`RecordsEnd`. No property states that a leader ends the session of a stopped
worker.

### Limitations of Recovery

**Data.** Recovery has no keys and no values. `StorageSafe` and
`StorageComplete` are statements about sets of records, not about values that
a client reads.

**Versions.** Recovery has no clock. An LSN is the previous LSN plus 1, and
the gap is 2 versions.

**Acknowledgement.** `Ack` joins the report to the Sequencer and the answer to
the client in one step. The model does not have the state between the two
steps.

**Copy.** The model joins the copy of the data of a StorageServer in one step.
It also joins the copy of the missing records and the join in one step. The
simulation has the steps of both copies.

**StorageServer.** The model has no StorageServer that starts again without
data, and no removal of records from the log. The simulation has both.

**Proxy and Sequencer.** The model has one Proxy for each epoch, and one
request for a read version. A Sequencer whose lock fails is not modelled,
because that Sequencer changes nothing.

**Changes of the members.** No config has more than 2 different changes, or an
addition and a removal in progress at the same time. In the model, an added
StorageServer can receive each record that it does not have from the Sequencer, and a
removed member answers no follower. The model has no property that a change ends: an
addition can wait without a limit. It has no move of the Sequencer or the Proxy to
another node. That move needs a new epoch. One run on 2026-12-31 of
`RecoveryChangeReads` with 3 epochs had 108,568,029 distinct states, took 16 min 29 s,
and found no violation. The model of that run did not permit an added StorageServer to
read the records of a member. That config is not in the repository.

### Limitations of Watch

Watch has one key, one watch, one StorageServer, 2 values, at most 6 LSNs and
at most 2 recoveries. It has no members and no epochs.

### Limitations of Session

**Clocks.** In Session, all clocks start at 0 and two clocks differ by at most
`Drift` at every time. The model has no clock whose difference from another
clock grows without a limit. Trace validation checks the code against Session
only without a difference between the clocks. See "Trace validation of
Session.tla".

**Leader of an earlier term.** In Session, a leader of an earlier term never
stops. A leader of redwall stops when it learns of a later term.

**End of a session by the worker.** In Session, a worker that ends its session
has 1 leader and 2 sessions, or 2 leaders and 1 session for each leader. No
config has a worker that ends its session together with a second worker, or
with a `Drift` of 1. `ClosedSafe` covers the session that the worker knows. A
registration from before the request that arrives after the answer can open
another session. That session ends after `Grace`.

**Cases without a config.** No Session config has 2 workers with 2 leaders, a
restart with 2 leaders, a transaction of a client with 2 leaders or with a
restart, or 2 registrations of one worker process in flight. The config with 2
workers has the clock times 0 and 1. TLC did not finish a config with 2
workers, 1 leader and the clock times 0 to 2 in 120 seconds.

### Limitations of Owned

No trace validation covers Owned. The simulation checks the statements of
Owned on the code (`S7` to `S10` of [VERIFIED.md](../VERIFIED.md)). The
liveness properties of Owned are checked with 1 client, 2 sessions and 3 owned
keys only.
