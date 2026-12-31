# Verified properties of redwall

This file lists the properties of redwall that a mechanical check supports.
It follows the [verified_md](https://github.com/jessestimpson/verified_md) convention.

| Field | Value |
|---|---|
| Project | redwall, a transactional key-value store in Erlang |
| Version of redwall | 0.1.0 |
| Detailed sources | [docs/verification.md](docs/verification.md), [formal/README.md](formal/README.md), [docs/limitations.md](docs/limitations.md) |

## How to read this file

1. A reader can treat each statement under "Verified properties" as true
   for the version of redwall in the same commit as this file, within the
   bound that the entry states and under the assumptions in "Assumptions".
2. An entry is not verified beyond its bound. The entry can be true or
   false there. An entry with the method `TLC` for 3 epochs does not state
   anything about 4 epochs.
3. A property that is not in this file is not verified. The property can
   be true or false. "Not verified" lists only the most important gaps.
4. Each entry has an identifier, such as `R1`. The identifier does not
   change when the file is edited.
5. "Reproduction" gives the date of the last recorded run of each check
   that GitHub Actions does not run on each push. No later run supports
   the entries of that check.
6. An entry that relies on peace is verified only within the bounds of the
   entries of peace that "Dependencies" names.

## Methods

Each entry names the method that supports it.

| Method | Kind | Check | What a pass shows | What a pass does not show |
|---|---|---|---|---|
| `TLC` | Exhaustive | TLC visits every reachable state of a TLA+ model. For the temporal properties `Fires`, `CleanupEnds` and `RecordsEnd`, TLC checks every behaviour under the fairness conditions of the model. | The property holds in the model, for the constants of the config. | Anything about other constants, or about the code. `TRACE` connects the code to `Recovery.tla` and to `Session.tla` for the checked runs. |
| `SIM` | Generated | The processes of redwall run under [eta](https://github.com/jessestimpson/eta) with a seeded scheduler, a virtual clock and a simulated network. The harness kills nodes, cuts and ends connections, and delays messages. The harness checks invariants after every step, and further statements at the end of a run. | The invariant held at every step of every run. | Anything about a schedule that no seed produced. A step of a run is the code of one process between two `receive` expressions. No run has a state between two calls of one step, except the runs of `G4`. |
| `GEN` | Generated | An EUnit test in [test/](test/) runs the code with inputs that a seeded generator produces, and compares the results with a model or with another function. | The property holds for every input that the seeds of the test produce. | Anything about an input that no seed produced. |
| `PORC` | Generated | The clients of a simulated run record what they observe: the values that a transaction read, the keys that it set and cleared, and whether its commit returned. [Porcupine](https://github.com/anishathalye/porcupine), a checker that shares no code with redwall, searches for an order of the transactions that explains every read and that agrees with the order of the transactions in time. See [dst/porcupine/main.go](dst/porcupine/main.go). | The client history of each checked run is strictly serializable. | Anything about other runs. A read of a record that a recovery discards later is accepted, unless a later read shows that the value is gone. |
| `TRACE` | Generated | Trace validation. The harness records the state of the coordinated state, of the process of each epoch and of each StorageServer after every step of a simulated run. [dst/redwall_dst_trace.erl](dst/redwall_dst_trace.erl) derives the actions of [formal/Recovery.tla](formal/Recovery.tla) from the changes, without a statement of the code about its action. TLC checks that the actions, in their order, are a behaviour of the model, and that the model has the state of the code after each change. For [formal/Session.tla](formal/Session.tla), the worker and the ClusterController log the content of each message and values of their state, the harness reads the commits from the logs of the members, and [dst/redwall_dst_session_trace.erl](dst/redwall_dst_session_trace.erl) derives the actions. | Each checked run is a behaviour of the model for its 24 actions, and the invariants `Durable`, `UniqueVersions`, `KcvSound`, `ReadVersionOrder`, `StorageSafe` and `StorageComplete` hold in it. For `Session.tla`, see `V4`. | Anything about other runs. The values of the LSNs, the limit on the versions in flight, the removal of records from a log, and the keys and values of a StorageServer are not validated. |

The column "Kind" uses the terms of the
[verified_md](https://github.com/jessestimpson/verified_md) convention:

- An exhaustive check covers every case within its bound.
- A generated check covers only the cases that its generator produced.

The other tests in [test/](test/), and every test in `coordinators/`, are
example-based: each one runs cases that a person selected. An example-based
test supports no entry in this file.
[docs/verification.md](docs/verification.md), "Example-based tests", lists
what these tests cover.

The five models are [formal/Recovery.tla](formal/Recovery.tla),
[formal/Resolver.tla](formal/Resolver.tla),
[formal/Watch.tla](formal/Watch.tla),
[formal/Session.tla](formal/Session.tla) and
[formal/Owned.tla](formal/Owned.tla). The models are separate. No model
contains two of the five subjects.

## Assumptions

- **A1. The coordinated state is one register with atomic operations.**
  Each `lock`, `write` and `elect` value takes effect at most once in one
  order, an acknowledged value is not lost, and a read returns the result
  of every acknowledged value. peace provides the register. See
  "Dependencies". With a backend (`redwall_cstate_backend`), the backend
  provides the register. No entry covers a backend other than
  `redwall_peace`. See "Not verified".
- **A2. The assumptions of peace.** redwall inherits the assumptions `A1`
  to `A4`, `A6` and `A8` of the `VERIFIED.md` of peace. redwall does not
  use read leases or sessions, so `A5` and `A7` of peace do not apply.
- **A3. No Byzantine faults.** A process runs the code of redwall. A
  message is lost or delayed, and is not altered.
- **A4. At least one member of each epoch keeps running.** Every member of
  an epoch has every acknowledged record. Every entry about acknowledged
  transactions holds while at least one member of each epoch runs, until
  the next recovery has ended the epoch. The members of an epoch are the
  StorageServers that could join it at its start. When every member of an epoch is lost, the recovery resets the
  database, if the node of each lost member answers.
- **A5. At least one node keeps running.** A StorageServer keeps its log in
  memory. With the storage engine `ets` it also keeps its data in memory, and
  every check uses the engine `ets`. After the stop of every node, the cluster
  starts without data if nodes with the same names start again. With new names
  only, the cluster has no epoch.
- **A6. A read uses a read version from a Proxy.** A read at another
  version can return a write that a recovery discards.
- **A7. The two MVCC windows are equal.** The window of the StorageServer
  and the window of the Resolver are two options. No part of redwall
  checks that they are equal.
- **A8. The other dependencies behave as "Dependencies" states.**
- **A9. The clocks of two nodes differ by a bounded amount.** In
  `Session.tla`, two clocks differ by at most `Drift` at every time, and
  `Grace` is at least `Timeout` plus 2 times `Drift`. `L1` is checked
  with a `Drift` of 0 and with a `Drift` of 1. redwall does not measure
  the clocks of its nodes. The config `SessionShortGrace` shows that
  `L1` needs the bound.
- **A10. A message between two running nodes is lost only when the
  connection of the nodes ends.** A process with a monitor on the other node
  then receives `noconnection`. Erlang distribution has this behaviour. The
  runs of `SIM`, `PORC` and `TRACE` lose messages in this way only. `L1` also
  covers a registration or an answer that never arrives.

## Dependencies

Dependencies with a `VERIFIED.md`:

| Dependency | Version | Entries relied on | Used for | Treatment |
|---|---|---|---|---|
| [peace](https://github.com/jessestimpson/peace/blob/main/VERIFIED.md) | The commit that `coordinators/redwall_peace/rebar.config` fixes. The `dst` profile of `rebar.config` fixes the same commit, for the `SIM`, `TRACE` and `PORC` runs. Only the application `redwall_peace` depends on peace. | `C1`, `C2`, `C3`, `K1`, `K2`, `K4`, `K5`, `D1`, `D2`, `L1`, `L2`, `L3`, `M1`, `M3`, `M4`, `I1`, `I2` | The coordinated state of a cluster with `redwall_peace`, which is assumption `A1`. The coordinators are a peace cluster with majority quorums, the write-ahead log backend, no read leases and no sessions. A value is proposed with `peace:propose/3` and read with `peace:consistent_query/3`. `redwall_peace:change/2` changes the members with `peace:change_members/4`, and `redwall_peace:replace/2` replaces a member with `peace:replace_member/3`. Both then wait until every coordinator has a commit index at or above the commit index of the leader, which they read with `peace:overview/1`. | `TLC`: assumed. `Recovery.tla` has one register with the atomic operations `LockCState` and `WriteCState`. `SIM`: replaced by one `redwall_cstate_local` process in 114 tests, and included in the 10 tests with the name `peace_`, in the test `mixed_peace_faults_test_` and in the 3 tests of the planted defects `no_list_write`, `fixed_coordinators` and `no_apply_wait`. `TRACE`: included in 40 of the 360 runs of `V1` and `V5`. `PORC`: included in 40 of the 360 runs of `X6`. `GEN`: replaced by a `redwall_cstate_local` process in the tests of `C1`, `C2`, `C5`, `C6` and `X4`, and not used in the tests of `T3`, `C7` and `C8`. |

The following paragraphs compare the use of peace with the bounds of the
entries relied on.

**Quorums.** redwall uses majority quorums. The entries of peace cover
majority quorums with 3 and 5 servers. The example configuration of redwall
has 3 coordinators.

**Repeated proposals.** redwall proposes a value again after a timeout,
without a session. The entry `S1` of peace is therefore not relied on. Each
value of the coordinated state is a compare-and-set, and a value that is
applied a second time for the same owner gives the same reply and does not
change the state. No check of redwall plants a second application of a value.

**Change of the members.** `redwall_peace:change/2` changes the members of the
peace cluster with majority quorums. `M1` covers 1 change between 2
configurations of 3 acceptors in a model. `M3` and `M4` cover changes in the
code.

**Replacement of a member.** `redwall_peace:replace/2` asks for a replacement
as an operator, with `peace:replace_member/3`. The `VERIFIED.md` of peace
lists this form of replacement under "Not verified": the model `Replace.tla`
does not contain a replacement without a challenge. `I1` and `I2` cover the
replacement that a server asks for itself. `P4` and `P5` test this form in the
simulation of redwall.

**Wait after a change.** peace answers a change of the members when the leader
has decided the final configuration. The other servers can still have the
joint configuration. The simulation of redwall found that a second loss of
data at that time leaves the cluster without a quorum for a candidate.
`change/2` and `replace/2` therefore wait until every coordinator has applied
the configuration. The wait uses the key `commit_index` of `peace:overview/1`,
which peace documents as a function for people and for tests. No entry of
peace covers `peace:overview/1`.

**Start of the cluster.** `redwall_peace:form/1` calls
`peace:trigger_election/1` after `peace:form_cluster/3` when the key `leader`
of `peace:overview/1` is `undefined`. A campaign that peace starts this way
has no pre-vote. peace states that a campaign is always safe. No entry of
peace covers `peace:trigger_election/1`. The example-based test
`form_election_test_` shows that `form/1` returns `ok` within its time limit
of 5 s when the election timeout is 60 s.

**Loss of power on macOS.** peace states that its assumption about stored
state does not hold for a loss of power on macOS: Erlang/OTP 25 and later sync
a file there with a call that does not wait for the disk. The coordinated
state of redwall on a peace cluster has the same limit on macOS.

**Order of the servers.** peace sends a request to the servers of a list in
order. peace sends the request to the next server after
`{not_leader, undefined}`, after `noproc`, and when the caller cannot connect
to the node of a server. Versions of peace before commit `2cdddf0` returned
`{error, {server_down, {nodedown, Node}}}` for a server on a node that does
not run, and every read and write through a list with that server first
failed. redwall relies on this behaviour: the coordinators of a list stay
reachable when the node of the first coordinator does not run. No entry of
peace covers it. The example-based test `local_coordinator_test_` reads
through such a list, on one Erlang node without distribution.

**Assumption `A1`.** No check supports the statement that the entries relied
on provide assumption `A1`. The `SIM` tests with a peace cluster test redwall
and peace together. See `P1` to `P5`.

Dependencies without a `VERIFIED.md`. No check in redwall verifies the
behaviour assumed.

| Dependency | Version | Used for | Behaviour assumed |
|---|---|---|---|
| Erlang/OTP: the emulator, `kernel` and `stdlib`, with ETS | 28.3 in GitHub Actions | Processes, distribution, ETS tables and timers | A message between two processes is not altered. An ETS table returns the objects that were written to it. |
| [eta](https://github.com/jessestimpson/eta) | The commit that the `dst` profile of `rebar.config` fixes. | `SIM` | A run is determined by its seed. The simulated network, clock and disk produce only faults that a real system can produce. One difference is known: eta answers a call to a node that the simulation killed with `noproc`, and real distribution answers with `{nodedown, Node}`. See "Not verified". |
| [epgsql](https://github.com/epgsql/epgsql), version 4.8, and PostgreSQL | Only the application `redwall_postgres` depends on epgsql. | Example-based tests only. No entry relies on it. | epgsql returns the result of a statement, and the warnings of the statement before its result. PostgreSQL performs each `INSERT` and `UPDATE` atomically, does not lose a commit that it has acknowledged, and has at most one server that accepts writes. With synchronous replication, a commit that PostgreSQL acknowledges without a warning is on the synchronous standby server, with every earlier commit. |
| [erlfdb](https://github.com/foundationdb-beam/erlfdb), version 1.2, and FoundationDB | Only the application `redwall_erlfdb` depends on erlfdb. | Example-based tests only. No entry relies on it. | The transactions of FoundationDB have strict serializability, and FoundationDB does not lose a commit that it has acknowledged. |
| [ra](https://github.com/rabbitmq/ra) | The version in `coordinators/redwall_ra/rebar.config`. Only the application `redwall_ra` depends on ra. | Example-based tests only. No entry relies on it. | A command that ra has acknowledged is not lost, and a consistent query is linearizable. |
| TLC | The jar in `formal/vendor` | `TLC` | TLC visits every reachable state of a model and reports every violation, except for a state that a fingerprint collision hides. |
| EUnit | The version in Erlang/OTP | `GEN`, and the runner of `SIM`, `PORC` and `TRACE` | A test that fails is reported as failed. |
| [Porcupine](https://github.com/anishathalye/porcupine), with Go | 1.3.1, in `dst/porcupine/go.mod`. The current stable version of Go in GitHub Actions. | `PORC` | Porcupine reports a history as legal only if the model of [dst/porcupine/main.go](dst/porcupine/main.go) has an order of the operations that explains the history. |

## Verified properties

### Logging protocol and recovery: the model

The model is `Recovery.tla`. The bounds are those of the config `RecoverySafe`,
with 3 StorageServers and a `Gap` of 2, and `RecoveryReads`, with 2
StorageServers. A third config, `RecoveryFourEpochs`, checks `R1`, `R3` to `R5`,
`R7` and `R8` with 2 StorageServers, 4 epochs, 3 versions and a `Gap` of 1. Each non-empty set of StorageServers can be the members of the
first epoch. A recovery needs the answer of 1 member. A StorageServer below the
Recovery Version joins an epoch with a copy of the missing records.

Three more configs have at most 2 changes of the members of running epochs. In a
change, a StorageServer joins a running epoch or leaves it without a recovery. The
configs above have no such change.

- `RecoveryChange` checks `R1`, `R3` to `R5`, `R7` and `R8` with 3 StorageServers,
  2 epochs and 4 versions.
- `RecoveryChangeThreeEpochs` checks the same properties with 2 StorageServers,
  3 epochs and 4 versions.
- `RecoveryChangeReads` checks `R6` with 2 StorageServers, 2 epochs, 4 versions and
  1 request.

| Id | Property | Method | Bound |
|---|---|---|---|
| `R1` | `Durable`. When an epoch has ended, every LSN that the Proxy of the epoch acknowledged is at or below the Recovery Version. | `TLC` | 3 epochs and 4 versions. |
| `R3` | `UniqueVersions`. An LSN is acknowledged in one epoch only. | `TLC` | The same. Assumes `A1`. The config `RecoveryNoCas` shows that the property fails without a compare-and-set on the register. |
| `R4` | `KcvSound`. A StorageServer has no record at or below its Known Committed Version that a recovery discarded, and no recovery in progress discards one. | `TLC` | The same. |
| `R5` | `BelowNextEpoch`. No member persists a record of a client at or above the first LSN of the next epoch. | `TLC` | The same. |
| `R6` | `ReadVersionOrder`. A read version is at or above every LSN that was acknowledged, in any epoch, before the client asked. | `TLC` | 2 StorageServers, 3 epochs, 4 versions and 1 request. |
| `R7` | `StorageSafe`. When a StorageServer has the version of a read version, it has no record of a client at or below that version that a recovery discarded. | `TLC` | 3 epochs and 4 versions. |
| `R8` | `StorageComplete`. At that time the StorageServer has every acknowledged record at or below that version. | `TLC` | The same. |

### Conflict checks: the model

The model is `Resolver.tla`. Every config has 2 keys, 3 transactions, an
MVCC window of 3 versions and a `MaxStep` of 2.

| Id | Property | Method | Bound |
|---|---|---|---|
| `T1` | `NoConflict`. No committed transaction read a key that another committed transaction wrote between the read version and the commit version of the first one, or at that commit version and earlier in the batch. | `TLC` | 3 epochs, 15 versions and `Gap` 3. 2 epochs, 10 versions and `Gap` 2. |
| `T2` | `BlindWritesCommit`. A transaction without read keys is never rejected. | `TLC` | The same. |
| `T3` | The tables of `redwall_resolver`, with the written keys and the bounds of the written ranges, give the same decisions as one version for each key. | `GEN` | Random transactions over 6 keys, in `test/redwall_resolver_tests.erl`. `random_test`: 3,000 transactions without an MVCC window. `random_window_test`: 5,000 transactions with a window of 8 versions. `random_backlog_test_`: 50 histories of 40 transactions, in which old entries wait for their removal. `random_batch_test`: 2,000 batches of 1 to 8 transactions with a window of 8 versions. |

### Watches: the model

The model is `Watch.tla`. The config has 1 key, 1 watch, 1 StorageServer,
2 values, 6 LSNs and 2 recoveries.

| Id | Property | Method | Bound |
|---|---|---|---|
| `W1` | `ReadySound`. When the future of the watch is ready, an acknowledged record above the version of the watch has written another value than the value of the watch. | `TLC` | The config above. |
| `W2` | `Fires`, a liveness property. If the value of the last acknowledged record differs from the value of the watch from some time on, the future becomes ready. | `TLC` | The config above, under the fairness conditions of the model. The property does not depend on the time limit of a request. |

### Sessions: the model

The model is `Session.tla`. Every config has a `Timeout` of 1. A leader
of an earlier term keeps running in every config. A transaction of a
leader is one atomic step.

| Id | Property | Method | Bound |
|---|---|---|---|
| `L1` | `LeaseSafe`. While the lease of a worker lasts, the session of the worker is open. | `TLC` | 8 configs, each with at most 1 registration in flight for each worker process. 1 worker, 2 leaders, 1 session for each leader, clock times 0 to 3, `Grace` 2 and no difference between the clocks. 1 worker with 1 restart, 1 leader, 2 sessions and clock times 0 to 3. 2 workers, 1 leader, 2 sessions, clock times 0 and 1 and `Grace` 1. 1 worker, 1 leader, 1 session, clock times 0 to 4, `Grace` 3 and clocks that differ by at most 1. 1 worker, 2 leaders, 1 session for each leader, clock times 0 and 1 and `Grace` 1, with 1 transaction that commits after the leader has stopped its process. In 3 of the configs the worker ends its session with `redwall_session:close/2`; `L8` has their bounds. Assumes `A9`. The process of a transaction of a leader can stop before or after the commit. A registration and an answer are messages that arrive in any order, more than one time, or never. |
| `L3` | `OneHolder`. No two workers have a lease that lasts for one session. | `TLC` | 2 workers, 1 leader, 2 sessions, clock times 0 and 1 and `Grace` 1. |
| `L8` | `ClosedSafe`. After a worker has received the answer that its session has ended, the session that the worker knows is not open. | `TLC` | 3 configs, each with 1 worker that ends its session, `Grace` 2, no difference between the clocks and at most 1 registration in flight for each worker process. 2 leaders, 1 session for each leader and clock times 0 to 2. 1 restart of the worker, 1 leader, 2 sessions, clock times 0 to 2 and 1 transaction that commits after the leader has stopped its process. 1 leader, 1 session, clock times 0 to 3 and 1 such transaction. |

### Owned keys of a session: the model

The model is `Owned.tla`. A transaction of a client and a transaction of the
cleanup each have two steps: the reads, and the commit. A commit fails if
another commit has written a key that the transaction read. This failure is a
rule of the model. `T1` states the rule for the Resolver.

| Id | Property | Method | Bound |
|---|---|---|---|
| `L4` | `RowsMatch`. A session is the owner of an owned key exactly if the session has the ownership row of the key. | `TLC` | 3 configs. 3 sessions, 2 owned keys, 2 clients, 2 leaders, and 1 ownership row in each transaction of the cleanup. 2 sessions, 3 owned keys, 2 clients, 2 leaders, and 2 rows in each transaction. 2 sessions, 3 owned keys, 1 client, 2 leaders, and 1 row in each transaction. Each config has 1 second transaction that ends a session again. Every client uses the functions of `redwall_session`. |
| `L5` | `NoAbandonedKey`. A session with an ownership row is open or has an end record. | `TLC` | The configs of `L4`. |
| `L6` | `ForeignKeyKept`. A transaction of the cleanup of a session clears no key of another session. | `TLC` | The configs of `L4`. |
| `L7` | `CleanupEnds` and `RecordsEnd`, liveness properties. Each owned key of an ended session is cleared or gets another owner, and each end record is cleared. | `TLC` | The third config of `L4`, under the fairness conditions of the model: a leader starts the cleanup of each ended session again and again, and a cleanup that can commit again and again commits. |

### Logging protocol and recovery: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `K1` | `durable`. An acknowledged LSN of an ended epoch is at or below the Recovery Version that ended the epoch. | `SIM` | Every run. See "Simulation runs". |
| `K2` | `unique_versions`. No LSN is acknowledged in two epochs or to two clients. | `SIM` | Every run. |
| `K3` | `no_loss`. No recovery resets the database. | `SIM` | Every run. |
| `K4` | `stored_by_members`. A member of the current epoch runs, and each member of that epoch that runs has every acknowledged record, in its log or, after the removal of the record from the log, in its store. | `SIM` | Every run. |
| `K6` | `kcv_below_version`. The highest Known Committed Version of a StorageServer that runs is at or below the last version that each member of the current epoch has stored. | `SIM` | Every run. |
| `K7` | `chain`. In the log of each StorageServer, the previous LSN of each record is the LSN of the record before it. | `SIM` | Every run. |

### The code against the model of the recovery

| Id | Property | Method | Bound |
|---|---|---|---|
| `V1` | A simulated run is a behaviour of `Recovery.tla` for these actions: `LockCState`, `LockMember`, `EndEpoch`, `Join`, `WriteCState`, `RecoveryTxn`, `Accept`, `Assign`, `Persist` and `Ack`. After each change, the model has the recovery count, the current epoch and the end versions of the coordinated state, the Recovery Version of a recovery, the epoch, the version and the Known Committed Version of the StorageServer, and the last LSN, the read version and the Known Committed Version of the process of the epoch. | `TRACE` | 220 runs in 4 tests of [dst/redwall_dst_trace_tests.erl](dst/redwall_dst_trace_tests.erl), with 98,490 actions of the model: 40 seeds without faults, 100 with faults, 40 with ClusterControllers and faults, and 40 with a peace cluster and faults. Each action of `V1`, `V2` and `V3` occurs at least 45 times in each kind of run, except `Copy`, which does not occur in the runs without faults and occurs at least 23 times in each other kind. The trace spec has `LimitInFlight = FALSE`. An LSN of the code has a number of the model that keeps the order of the LSNs. |
| `V2` | In the same runs, the confirmations of the process of an epoch are a behaviour of `Recovery.tla` for the actions `ReadStart`, `ReadConfirm`, `ReadSeq` and `ReadDone`, with `ConfirmMissing = 0`. One confirmation is one request of the model. The model has the read version that the process takes for the confirmation and the read version of its answer. `ReadVersionOrder` holds: the read version is at or above every LSN that the trace acknowledged, in any epoch, before the start of the confirmation. | `TRACE` | The runs of `V1`: 7,843 confirmations, of which 6,655 have an answer. A `ReadConfirm` action is placed at the start of the confirmation, for each member, before a `LockMember` action has locked it. |
| `V3` | In the same runs, each StorageServer is a behaviour of a StorageServer of `Recovery.tla`, also for the actions `Follow`, `Tail` and `Copy`. After each change, the StorageServer of the model has applied, and has not removed, the record of each write of the store between the version before and the version after. `StorageSafe` and `StorageComplete` hold for each StorageServer. | `TRACE` | The runs of `V1`: 1,134 StorageServers, 1,276 `Follow` actions, 3,819 `Tail` actions and 111 `Copy` actions. The keys and values of a write are not compared. |
| `V5` | In runs with changes of the members, the changes of the process of an epoch and of the coordinated state are a behaviour of `Recovery.tla` for the actions `StartAdd`, `SendAdd`, `AbortAdd`, `StartRemove`, `WriteMembers`, `EndChange` and `StepDown`. After a change, the model has the members of the epoch in the coordinated state and in the process of the epoch. `V1`, `V2` and `V3` hold in these runs. | `TRACE` | 140 runs in 3 tests: 60 seeds with faults, 40 without faults, and 40 with ClusterControllers and planned stops of worker nodes. 63,231 actions of the model: 218 `StartAdd`, 199 `SendAdd`, 5 `AbortAdd`, 542 `StartRemove`, 713 `WriteMembers`, 697 `EndChange` and 480 `StepDown`. An addition to an epoch by a StorageServer that has already joined or followed a later epoch is not in the trace. |

### The code against the model of the sessions

| Id | Property | Method | Bound |
|---|---|---|---|
| `V4` | A simulated run with sessions is a behaviour of `Session.tla` for these actions: `Elect`, `ReadBegin`, `ReadEnd`, `ReadFail`, `Register`, `Deliver`, `Forget`, `Answer`, `Receive`, `JobStart`, `JobCommit`, `JobReturn`, `JobLose`, `Close` and `ReceiveClosed`. After each action, the model has the values of the code: the term of the coordinated state, the start time of a read, the content of each registration and of each answer, the session and the end of the lease of a worker after an answer, the time that a leader records for an answer, the end of the lease after a call of `redwall_session:close/2`, the sessions that a transaction of a leader ends and opens, the workers that ask for the end of their session at the start of a transaction and the workers that the leader answers, the term and the open sessions in the database after each commit, and the sessions of a leader after the result of a transaction. `LeaseSafe`, `OneHolder` and `ClosedSafe` hold in each state of the behaviour. | `TRACE` | 380 runs: the 280 runs of `S1`, and 100 of the runs of `S11`, 50 with cuts of a worker node and 50 with every fault. The tests are in [dst/redwall_dst_session_trace_tests.erl](dst/redwall_dst_session_trace_tests.erl), with 764,084 actions of the model: 71,567 answers that a worker handles, 1,375 commits of leaders, 255 calls of `redwall_session:close/2` and 245 answers to these calls. Each worker process is on a node of its own. The trace spec has a `Timeout` of 200, a `Grace` of 500 and a `Drift` of 0. The traces have 4 `ZombieCommit` actions, and no `Restart` action. The trace does not have the transactions of the clients, the owned keys, the ownership rows, the end records or the cleanup. |

### Transactions: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `X1` | `no_conflict`. No acknowledged transaction read a key that another acknowledged transaction wrote between the read version and the commit version of the first one. | `SIM` | Every run. Transactions have read keys, read ranges, sets and clears from 4 keys. In `conflict_test_`, 2 transactions read and write one key at the same time: in 20 seeds the run passes, and with the planted defect `no_check` `no_conflict` fails. |
| `X2` | `read_version_order`. A read version is at or above the commit version of every transaction that was acknowledged before the client asked for it, in any epoch. | `SIM`, `GEN` | `SIM`: every run. In 160 runs, 60 without faults and 100 with faults, the clients of a node ask through one `redwall_version_batcher` process with a `depth` of 1 to 4. The runs with faults also kill this process. `GEN`: `random_test` in `test/redwall_version_batcher_tests.erl`, 200 random schedules of 60 steps for one `redwall_version_batcher` process with a `depth` of 1 to 4. The test process is the Proxy, and answers a request with the highest version that was acknowledged when the request arrived. |
| `X3` | `read_value`. A read of a key at a read version returns the write of the acknowledged transaction with the highest commit version at or below the read version, or a later write at or below the read version whose client received no answer. | `SIM` | Every run. |
| `X4` | `own_writes`. Before the commit, the reads of a transaction return its sets and its clears. After a failed commit, `on_error/2` leaves a transaction without a read version and without a mutation. | `SIM`, `GEN` | `SIM`: every run. `GEN`: `range_options_random` in `test/redwall_tests.erl`, the range reads of 60 transactions with 0, 4 or 8 random sets, clears and clears of a range. |
| `X5` | `X1` to `X4`, `G1`, `G2`, `C1` and the options `reverse` and `limit` of `C2` hold with keys of 4 types: a number, an atom, a tuple and a binary. They hold when two clients use two forms of one key that are equal and not identical: `1` and `1.0`, and `{k, 3}` and `{k, 3.0}`. | `SIM` | 210 runs with mixed keys: 40 without faults, 70 with faults, 40 with ClusterControllers and faults, 30 with kills of StorageServers, and 30 with a peace cluster and faults. These runs have no `redwall:get_key/2` and no watch. No key is a list or a map. |
| `X6` | The client history of a run is strictly serializable: the transactions have an order in which each transaction reads the values of the transactions before it, and a transaction that ended before another one started is before it. The check uses only what the clients observed, and not the commit versions. | `PORC` | 360 runs in 8 tests of [dst/redwall_dst_porcupine_tests.erl](dst/redwall_dst_porcupine_tests.erl), with 11,557 operations: 40 seeds without faults, 100 with faults, 40 with ClusterControllers and faults, 30 with kills of StorageServers, 40 with mixed keys and faults, 40 with a peace cluster and faults, 40 with watches and faults, and 30 with mixed keys and kills of StorageServers. The history has the transactions on the 4 keys of the workload. A transaction without a known result is in the order only if a client read its value or if it cleared a key. |
| `X7` | `atomic_state` and `atomic_own_write`, for atomic operations. At the read version of an audit, the database has applied the `add` and the `append_if_fits` of each committed transaction once, in the order of the commits. It has applied them for each acknowledged transaction with a commit version at or below the read version, and for no transaction with the error 1020 or 1007. A committed transaction that read the two keys has read the operations of the transactions before it, and no other operation. A read after the operations of the same transaction has these operations. | `SIM` | 280 runs with atomic operations: 60 without faults, 100 with faults, 60 with ClusterControllers and faults, and 60 with ClusterControllers and kills of StorageServers. 5,110 acknowledged transactions, 1,738 of them with a read, and 2,193 audits. |
| `X8` | `atomic_state`, for versionstamps. `redwall:set_versionstamped_key_value/3` puts one versionstamp in the key and in the value. It is the versionstamp that `redwall:get_versionstamp/1` returns. Two transactions have two versionstamps, and the order of the versionstamps is the order in which the database applied the transactions. | `SIM` | The runs of `X7`, with templates that are terms. 773 of the acknowledged transactions were not the first one of their batch. |

### StorageServers: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `G1` | `storage_rollback`. When a StorageServer has a version of an epoch, it has no write between the end version of an earlier epoch and the first version of the epoch after that one. | `SIM` | Every run. |
| `G2` | `replicas_agree`. Two StorageServers have the same writes for each key, for the versions that both have applied and that are above the oldest version of both. | `SIM` | Every run. |
| `G3` | `X1` to `X4` hold when a StorageServer is killed and a new StorageServer without data copies from a member or tails its log. | `SIM` | The runs with faults and the runs with kills of StorageServers. |
| `G4` | `X1` to `X4`, `C1` and `C2` hold when a process can yield before each call of `ets` in `redwall_storage_ets` and before each call of `atomics` in `redwall_storage`. Another process then runs between two ETS calls of a StorageServer, and between two ETS calls of a client that reads the tables of a StorageServer. `G1` and `G2` hold at each check at which no StorageServer waits at such a call. | `SIM` | 160 runs with the option `preempt => 0.3` of eta: 80 with ClusterControllers and faults, and 80 with kills of StorageServers. 503,739 such calls, and a yield at 151,294 of them. The calls include the step of a scan, `ets:Step`, which has a variable in the place of the function. 1,983 transactions with reads of the tables in the process of the client. The harness performed the checks of `G1` and `G2` 23,539 times and skipped them 96,606 times. |

### Reads of the client: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `C1` | `select_agrees`. `redwall:select/4` returns the result of the match spec on the result of `get_range/3` at the same read version. | `SIM`, `GEN` | `SIM`: every run. `GEN`: `select_random` in `test/redwall_tests.erl`, 3 match specs after each of 400 random transactions, on one node without faults. |
| `C2` | `range_options_agree`. `redwall:get_range/4` with the options `reverse` and `limit` returns the rows of `get_range/3` at the same read version in the reverse order, the first rows, and the last rows. `redwall:get_key/2` returns the first key at or above the start of the range, and the last key below its end. | `SIM`, `GEN` | `SIM`: every run. `GEN`: `range_options_random` in `test/redwall_tests.erl`, on one node without faults. In each of 60 transactions, 20 random ranges with a limit from 0 to 11 and an order, and 20 random key selectors with an offset from -4 to 4, are compared with a model of the keys. |
| `C4` | `X3`, `C1` and `C2` hold for a client that reads the ETS tables of a StorageServer on its node, and for a client that reads by message. | `SIM` | 1 client in 2 reads the ETS tables. |
| `C5` | The reads of a transaction that are in progress at the same time, and that the client waits for in any order, each return the keys as they were for the transaction at the start of the read. A later set, clear or clear of a range in the transaction does not change a result. | `GEN` | `futures_random` in `test/redwall_tests.erl`, 600 random transactions with 12 steps each, on one node without faults, with 1 StorageServer and with keys that are lists. 400 of the transactions read by message. A step is a set, a clear, a clear of a range, or the start of a `get/2`, a `get_range/4` with a limit, an order or a key selector, a `get_key/2` or a `select/5`. The client waits with `wait/1`, `is_ready/1` and `wait_for_any/1`. |
| `C6` | The reads of a transaction with atomic operations and versionstamped writes return the keys with the changes of the transaction. A read raises 1036 exactly if it needs a key that the transaction cannot read before the commit. After the commit, the database has the result of the mutations in their order, with the versionstamp of the transaction. | `GEN` | `atomic_random` in `test/redwall_tests.erl`, 1,000 random transactions with 16 to 19 steps each, on one node without faults, with keys that are lists. Half of the transactions read by message. A step is a set, a clear, a clear of a range, an atomic operation other than `byte_min` and `byte_max`, a versionstamped write, or a `get/2`, a `get_range/4`, a `get_key/2` or a `select/5`. |
| `C7` | The atomic operations of `redwall_atomic` on binaries give the result of a model that computes byte by byte, as `fdbclient/Atomic.h` of FoundationDB does. | `GEN` | `binary_random_test` in `test/redwall_atomic_tests.erl`, 60,000 random operations on binaries of 0 to 5 bytes. The model is a part of the test. |
| `C8` | `redwall_versionstamp` puts the versionstamp in the place of the incomplete versionstamp of a term and changes nothing else. The result is between the lowest and the highest key that `bounds/2` returns. | `GEN` | `template_random_test` in the same file, 5,000 random terms with lists, improper lists, tuples and maps, and a depth of at most 4. |

### Watches: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `H1` | `watch_change`. The read of a client after a ready future returns another value than the value of the watch. | `SIM` | 210 runs with watches: 60 without faults and 150 with faults. 2 keys. No client clears a key of a watch, and the value of a key never changes back. |
| `H2` | `watch_error`. The future of a watch whose commit failed has the error of the commit, and the future of a watch whose commit succeeded has no error. | `SIM` | The same. |
| `H3` | `watch_fires`. At the end of a run, the future of every watch is ready if an acknowledged transaction set the key of the watch at a commit version above the version of the watch. | `SIM` | The 60 runs without faults and without a time limit of a watch. |
| `H4` | `watch_change` with clears of the keys of the watches. When the future of a watch is ready, the read after it returns another value than the value of the watch, or the key has another value than the value of the watch at a version between the version of the watch and the read version of the read. The value at a version is the value after the last change at or below the version that no recovery discarded. | `SIM` | 240 runs in which 1 watch client in 3 clears the key: 50 without faults, 140 with faults, and the 50 runs of `H6`. The value of a key changed back in each of the 4 tests. `H2` holds in these runs. |
| `H5` | `watch_fires` with clears. At the end of a run, each StorageServer that runs has applied the changes of the watch clients, and the future of each watch is ready if the value of the key in a StorageServer that runs differs from the value of the watch. | `SIM` | The 50 runs with clears, without faults and without a time limit of a watch. In these 50 runs no watch stayed not ready after a change and a change back. |
| `H6` | After the faults stop, a watch becomes ready. The harness starts 4 watch clients and 2 clients that set the keys after the last operation. Each of the 6 clients commits (`late_commit`), and `H5` holds for the 4 late watches. | `SIM` | 50 runs with ClusterControllers and faults, for at most 20,000 steps after the last operation. A StorageServer of these runs has no time limit of a watch. The late changes are sets. |

### ClusterController: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `E1` | `one_leader`. No two ClusterController processes are the leader of one term. | `SIM` | The 350 runs with ClusterControllers, the 100 runs of `E4` with 3 worker nodes, and the 200 runs of `P3`. |
| `E2` | After the faults stop, a run ends with one leader, which is the ClusterController of the coordinated state (`leader`, `stale_leader`). | `SIM` | The runs with ClusterControllers, for at most 20,000 steps after the last operation. |
| `E3` | At that time the leader has the current epoch of the coordinated state, and the Sequencer and the Proxy of the epoch run (`epoch`). Each worker that runs has the information of the leader about the database (`worker_db_info`). | `SIM` | The same. |
| `E4` | At that time every StorageServer that runs is a member of the current epoch (`member_copies`). | `SIM` | The runs of `E2`, which include 100 runs with 3 worker nodes and a `min_workers` of 1. The leaders widened 38 epochs in these 100 runs. |
| `E5` | `planned_stop`. After `redwall_leave:leave/1` has returned `ok` for the StorageServer of a node, the stop of the StorageServer is not a failure of a role for the leader. | `SIM` | 100 runs with ClusterControllers, planned stops and no other fault, in which 374 StorageServers left their epoch and 360 of them stopped as planned. In 100 more runs with every fault, the harness does not check `E5`. |

### Sessions: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `S1` | `session_lease`. No worker has a lease that lasts for a session whose end a leader has reported. The harness compares the lease end of each worker with the virtual clock after each step. | `SIM` | 280 runs with sessions and ClusterControllers: 30 without faults, 100 in which the only fault is the cut of a worker node from the nodes with a ClusterController process, 100 with every fault, and 50 with partitions between ClusterController nodes. 8 workers, a `timeout_ms` of 200, a `grace_ms` of 500 and a read of the coordinated state every 50 ms. One virtual clock serves every node. The leaders reported the end of 214 sessions: 41 in the runs with cuts, 103 in the runs with every fault and 70 in the runs with partitions. The check does not cover a session that ended in a transaction whose leader stopped before the report. |
| `S3` | `session_ended_open`. No session is open at the read version of an audit that started after a leader has reported the end of the session. An audit reads the open sessions in one transaction. | `SIM` | The 986 audits that succeeded in the runs of `S1`. |
| `S4` | `session_unique`. No two workers that run have a lease that lasts for one session, and no two transactions of the leaders open one session. | `SIM` | The runs of `S1`. The leaders opened 2,407 sessions. |
| `S5` | `session_final`. After the faults stop, an audit succeeds, the lease of each worker that runs lasts, and the open sessions of the last audit are the sessions of the workers that run, each with the node of its worker. The session of each killed worker has ended. | `SIM` | The runs of `S1`, for at most 30,000 steps after the last operation. 397 kills of a worker node in the 150 runs with kills. |
| `S11` | `session_closed`. After the result `ok` of `redwall_session:close/2`, the worker has no lease that lasts, and a transaction that starts after the result does not read the session as open. | `SIM` | 230 runs with sessions in which clients call the function with a `Timeout` of 2,000: 30 without faults, 100 with cuts of a worker node and 100 with every fault. 700 calls returned `ok`, and 639 of them returned within the `grace_ms` of 500. No call returned an error. The check in a transaction completed 440 times. A call without a session to end can return `ok`, and has no such check. `S1` and `S3` to `S5` hold in these runs, where a worker that has ended its session has no open session at the end of the run. |

### Owned keys of a session: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `S7` | `owned_rows`. At the read version of an audit, each owned key has the ownership row of its owner, and each ownership row names a key whose owner is the session of the row. | `SIM` | 150 runs with owned keys, 160 operations each: 100 in which the faults are the cut of a worker node from the nodes with a ClusterController process and the kill of a leader during a cleanup, and 50 with every fault. 797 audits succeeded. The database acknowledged 2,236 transactions of clients that set, take or clear owned keys. A `cleanup_batch` of 1 or 2. Every client uses the functions of `redwall_session`. |
| `S8` | `owned_abandoned`. At the read version of an audit, each session with an ownership row is open or has an end record. | `SIM` | The audits of `S7`. The leaders reported 414 transactions of the cleanup, which cleared 217 ownership rows. After 154 of them the cleanup of the session was not complete. Two leaders performed the cleanup of one session 9 times. 38 transactions of clients ended with the error `session_ended`. |
| `S9` | `owned_kept`. At the read version of an audit, the database has the value of the last set of an owned key that was acknowledged before the audit started, if the session of the set is open and no other client can have changed the key after the set. | `SIM` | The audits of `S7`. In 10 cases a client took an owned key of a session that was not open. |
| `S10` | `owned_final`. After the faults stop, the last audit has no end record, and the owner of each owned key is open. `S5` holds in these runs. | `SIM` | The runs of `S7`, for at most 30,000 steps after the last operation. The harness killed the node of a leader during a cleanup 33 times. |

### redwall on a peace cluster: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `P1` | The invariants of `K1` to `K8`, `X1` to `X4`, `G1`, `G2`, `C1` and `C2` hold when a peace cluster of 3 servers stores the coordinated state. | `SIM` | 450 runs: 50 without faults, 200 with faults, and 200 with ClusterControllers. The harness kills the node of a coordinator, and in 1 kill operation of 4 the node of every coordinator. A killed node loses the data that was not synced. |
| `P2` | `coordinators_agree`. No two servers have two states of the coordinated state for one index of the log of peace. | `SIM` | The same. The invariant has not failed in a run, also not with a planted defect. |
| `P3` | `E1` to `E3` hold on a peace cluster. | `SIM` | The 200 runs with ClusterControllers of `P1`. |
| `P4` | In runs with changes and replacements of the coordinators, the invariants of `P1` and `P2` hold, and `E1` to `E3` hold at the end of each run. | `SIM` | 150 runs: the 100 runs of `peace_coordinator_changes_test_` and the 50 runs of `peace_second_cluster_test_`, 80 operations each, with kills, partitions, disconnects and delayed messages. A peace cluster of 3 servers, with one change or replacement at a time. A change waits until every worker node that runs has the list of the last change. |
| `P5` | At the end of each run with changes of the coordinators: no change or replacement still runs (`coordinator_change_done`). After each change, the leader of the peace cluster reported the new list as its members (`coordinator_members`). The coordinated state has the list of the last change (`coordinator_list`). The `persistent_term` of each worker node that runs has the list and the number of changes of the coordinated state (`coordinators_learned`). | `SIM` | The runs of `P4`, for at most 20,000 steps after the last operation. |

### Two clusters on the same nodes: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `B1` | When a second cluster runs on the worker nodes of the first cluster, the invariants of every run and `E1` hold for the first cluster. A read of the second cluster returns no value of the first cluster (`isolation`), and a read of the first cluster returns no value of the second cluster (`read_value`). No two acknowledged increments of the second cluster read the same value of its counter (`b_serial`). | `SIM` | 150 runs: the 100 runs of `second_cluster_test_` with the `redwall_cstate_local` process, and the 50 runs of `peace_second_cluster_test_`, in which the first cluster has a peace cluster and changes of the coordinators. 80 operations each, with kills of worker nodes, partitions, disconnects and delayed messages. The second cluster has the engine `redwall_storage_test_engine`. |
| `B2` | At the end of each run with two clusters, `E2` and `E3` hold for the first cluster. A final transaction of the second cluster commits (`b_live`), and its counter is at least the number of acknowledged increments and above every value that one of them read (`b_counter`). | `SIM` | The runs of `B1`, for at most 20,000 steps after the last operation. |

### Simulation harness

| Id | Property | Method | Bound |
|---|---|---|---|
| `N1` | The same seed gives the same trace, the trace replays, and the audit of eta reports nothing. | `SIM` | 131 seeds in 10 tests, 3 runs each: 8 seeds of the runs with atomic operations, 6 seeds of the runs with a read version batcher, 3 seeds of the runs with preemption points, 16 seeds of the runs with sessions, of which 4 with owned keys and 4 with ends of sessions by `redwall_session:close/2`, 20 seeds of the basic runs, 24 with ClusterControllers, of which 6 with two clusters, 18 with a peace cluster, of which 6 with changes of the coordinators, 6 with kills of StorageServers only, 12 with watches, 12 with mixed keys and 6 with clears of the keys of the watches and with late watches. |

## Simulation runs

The entries with the method `SIM` and the bound "every run" refer to the
73 tests of [dst/redwall_dst_tests.erl](dst/redwall_dst_tests.erl) whose
name does not contain `is_found`.

| Runs | Seeds |
|---|---|
| No faults | 200 |
| Kills, partitions, disconnects and delayed messages | 500 |
| Disconnects as the only fault with delayed messages, and 160 operations of which most write without a read (`disconnects_test_`) | 100 |
| ClusterControllers: no faults, faults, and cuts between ClusterController nodes | 50, 200 and 100 |
| Kills of StorageServers only | 60 |
| Watches: no faults, and faults | 60 and 150 |
| Watches with clears: no faults, and faults | 50 and 140 |
| Late watches with ClusterControllers and faults | 50 |
| Mixed keys: no faults, and faults | 40 and 70 |
| Mixed keys: ClusterControllers with faults, kills of StorageServers, and a peace cluster with faults | 40, 30 and 30 |
| A peace cluster: no faults, faults, and ClusterControllers | 50, 200 and 200 |
| A peace cluster, ClusterControllers and changes of the coordinators | 100 |
| ClusterControllers and two clusters: with the `redwall_cstate_local` process, and with a peace cluster and changes of the coordinators | 100 and 50 |
| Preemption points (`G4`): ClusterControllers with faults, and kills of StorageServers | 80 and 80 |
| Sessions with ClusterControllers: no faults, cuts of a worker node only, every fault, and partitions between ClusterController nodes | 30, 100, 100 and 50 |
| Owned keys: cuts of a worker node and kills of a leader during a cleanup, and every fault | 100 and 50 |
| A read version batcher on each node with clients: no faults, and faults | 60 and 100 |
| Sessions in which clients call `redwall_session:close/2`: no faults, cuts of a worker node only, and every fault | 30, 100 and 100 |
| 3 worker nodes with ClusterControllers and faults (`E4`) | 100 |
| Atomic operations and versionstamps: no faults, faults, ClusterControllers with faults, and kills of StorageServers | 60, 100, 60 and 60 |
| Changes of the members of running epochs: no faults, and faults | 100 and 300 |
| ClusterControllers and planned stops of worker nodes: no other fault, and every fault | 100 and 100 |
| Determinism | 131 |

A sweep of 24,900 further seeds on 2026-12-14 found no violation after
the change of `recovered/3`. The design had LogServers at that time. The sweep
is a single run, and the entries
do not extend their bounds to its seeds.
[docs/verification.md](docs/verification.md), "Wider sweep of
2026-12-14", has the runs and the defect that the sweep found before the
change.

Every run has:

- 80 operations, and 160 in the runs with owned keys, in the runs with a read
  version batcher, in the runs with atomic operations without ClusterControllers
  and in `disconnects_test_`. The runs with atomic operations and
  ClusterControllers have 120
- 3, 4 or 5 StorageServers, or 4 with ClusterControllers. Each StorageServer
  that can join an epoch at its start is a member
- 1 StorageServer in 2 with one record in each answer to a follower
  (`tail_bytes` of 1)
- a log without the records at or below the Known Committed Version in the
  StorageServers of the places 2 and 4
- a limit of 1 for the removal of older versions (`remove_changes`), except in
  the second StorageServer, which has the default of 1,000
- a network that delays 20% of the messages between nodes, in the runs with
  faults. 3 operations in 100 of these runs, and 8 in 100 in
  `disconnects_test_`, end the connection of two nodes, and the messages in
  flight between the two nodes are lost. In the runs without sessions, 3 of
  4 disconnects are between the process of an epoch and a StorageServer
- at least one member of each epoch that runs. In the runs with faults,
  the harness kills a member only while another member of the epoch runs. In a run of
  `make dst` on 2026-12-31, the harness killed 2 members of 16 epochs in the
  100 runs with 3 worker nodes, and of 18 epochs in the 200 runs with
  ClusterControllers and faults

## Evidence that the checks can fail

| Method | Changes that the method must reject | Count |
|---|---|---|
| `TLC` | Configs with a planted bug. Each config produces a counterexample. | 33: 14 of Recovery, of which 7 are bugs of the changes of the members, 3 of Resolver, 3 of Watch, 7 of Session, 6 of Owned |
| `TLC` | Reachability configs. Each config reaches a state that the properties depend on. | 39 |
| `SIM` | Planted defects in the code or in the harness. Each one is found by an invariant or by a check at the end of a run. `watch_no_trigger` and `watch_no_verify` are also found in the runs with clears, and `watch_no_trigger` in the runs of `H6`. `row_before_history` is found only in a run with preemption points: at seed 11 of the runs of `G4` with kills of StorageServers, and in none of the 60 runs of seeds 1 to 60 without the option. `version_before_rows` is found in the same way, at seed 120. The 3 planted defects of the sessions are found in the runs of `S1`: `session_long_lease` and `session_no_fence` by `session_lease`, and `session_no_end` by `session_final`. The 6 planted defects of the owned keys are found in the first runs of `S7`, at seed 48 or below: `owned_keep_row` by `owned_rows`, `owned_no_end_record`, `owned_no_check` and `owned_clear_record` by `owned_abandoned`, `owned_clear_foreign` by `owned_kept`, and `owned_no_cleanup` by `owned_final`. The 3 planted defects of `redwall_session:close/2` are found in the runs of `S11` with cuts: `session_close_held` at seed 2 and `session_close_answer` at seed 4 by `session_lease`, and `session_close_early` at seed 2 by `session_closed`. `no_push_order` is found by `replicas_agree` at seed 1 of the runs of `disconnects_test_`. `no_widening` is found by `member_copies` of `E4`, at seed 3 of the runs with 3 worker nodes. `ack_early` is found by `stored_by_members` at seed 2. `no_cas` is found by `stored_by_members` at seed 532 and by `durable` at seed 608, and at no other seed from 1 to 1,000. `atomic_no_base` and `stamp_index_zero` are found by `atomic_state` at seed 1 of the runs of `X7`. `atomic_state` also finds `no_check`, at seed 11. The planted defects of the changes of the members `early_remove`, `late_add` and `missing_records` are found by `stored_by_members`, at the seeds 5, 64 and 2. `leave_not_removed` is found by `planned_stop` of `E5`, at seed 2. | 50 |
| `SIM` | Defects that were planted in the source on 2026-11-23 and are not in the repository. 4 more defects of that day were in the mapped range read, which redwall no longer has | 2 |
| `GEN` | Mutations of the source ([test/mutations.sh](test/mutations.sh)): 4 for `T3`, one for each test, 1 for `C1`, 2 for `C2`, 1 for `X2`, 1 for `X4`, 1 for `C5`, 4 for `C6`, 1 for `C7` and 1 for `C8` | 16 |
| `PORC` | Planted defects of the simulation whose history Porcupine rejects: `no_check`, `no_range_check`, `no_batch_check`, `no_write_range`, `no_equal_keys`, `no_confirm`, `no_report`, `no_clear` and `no_copy_rows`. For each one, Porcupine accepts the history of the same seed without the defect. | 9 |
| `TRACE` | Planted defects of the simulation whose trace TLC rejects: `ack_early`, `no_cas`, `no_report`, `no_push_order`, `no_confirm`, `no_rollback`, `early_remove`, `late_add` and `missing_records`. For each one, TLC accepts the trace of the same seed without the defect. | 9 |
| `TRACE` | Planted defects of the sessions whose trace TLC rejects against `Session.tla`: `session_long_lease` at a `Receive` action of seed 1, `session_no_fence` at a `JobCommit` action of seed 9, `session_close_held` at a `Close` action of seed 2, `session_close_answer` at a `Receive` action of seed 4, and `session_close_early` at a `ReceiveClosed` action of seed 2. For each one, TLC accepts the trace of the same seed without the defect. An invariant of the simulation is also violated in 4 of the 5 rejected runs, and not in the run of `session_long_lease`. | 5 |

Entries with a part for which no planted defect is recorded:

- `P2`. No planted defect violates `coordinators_agree`.
- `P5`. The planted defects `no_list_write` and `fixed_coordinators` are
  found by `coordinator_list` and `coordinators_learned`. The planted defect
  `no_apply_wait` is found by `epoch` of `E3`, at seed 18. No planted defect is
  recorded for `coordinator_change_done` or `coordinator_members`.
- `B1` and `B2`. The planted defect `wrong_cluster` is found by
  `isolation`, at seed 4. No planted defect is recorded for `b_serial`,
  `b_live` or `b_counter`.
- `K2` and `K3`. No planted defect is recorded as found by
  `unique_versions` or `no_loss`.
- `C2`, `X4` and `H2`. `own_writes` finds `no_window_check`,
  which is a defect of the StorageServer. The planted defects of the client
  that `own_writes` finds are the 2 defects that are not in the repository. No planted defect is
  recorded for `range_options_agree` or `watch_error`. The mutations of `GEN`
  support `C2` and `X4`.
- `X7`. No planted defect is recorded for `atomic_own_write`. The mutations of
  `C6` support the reads of a transaction with atomic operations.
- `S3` and `S4`. No planted defect is recorded for `session_ended_open`
  or `session_unique`.
- `L3`. No config with a planted bug violates `OneHolder`.
- `L7`. No config with a planted bug is recorded for `RecordsEnd`.

## Not verified

This section lists only the most important gaps. A property that is not in
this file is also not verified. [docs/verification.md](docs/verification.md),
"Properties without a check", has a longer list.

- **The loss of every member of an epoch.** The recovery then resets the
  database, and every key is lost. The simulation keeps at least one member
  of each epoch running.
- **An upgrade from a version with LogServers.** Only an
  example-based test covers the refusal of such an epoch. The data of the
  cluster is lost with the upgrade ([docs/limitations.md](docs/limitations.md)).
- **The stop of every node.** The cluster loses its data, because every
  StorageServer keeps its log and its data in memory. Example-based
  tests cover the start after such a stop. Nodes with new names do not start
  an epoch until an operator removes the coordinated state
  ([docs/cluster.md](docs/cluster.md), "Loss of every node").
- **A backend of the coordinated state other than `redwall_peace`.** Only
  example-based tests cover `redwall_ra`, `redwall_postgres` and
  `redwall_erlfdb`. No check covers a failover of PostgreSQL while a cluster
  of redwall runs, a FoundationDB cluster of several processes, or a
  partition between redwall and one of these systems. A backend that does not provide the register of `A1` can
  lose acknowledged transactions.
- **Real nodes under faults.** redwall has no Jepsen test. Example-based
  tests stop one Erlang node of a cluster on one computer. No test cuts a
  connection between two real nodes, and no check examines a history of real
  nodes.
- **A transaction that `redwall:transactional/2` runs again after a commit
  with an unknown result.** Only example-based tests cover the function and
  the idempotency ids. Without an idempotency id, the transaction can take
  effect two times. An `add` is then applied two times.
- **Changes of the coordinators outside the bounds of `P4` and `P5`.** The
  simulation changes or replaces one coordinator at a time, in a peace
  cluster of 3 servers. No check covers two changes at the same time, or a
  change of the number of coordinators under faults.
- **A message that is lost while its connection stays.** `A10` excludes this
  loss. The simulation had it until 2026-12-25, and loses a message only with
  a kill, a cut or a disconnect of two nodes since then.
- **Clocks of the code that run at different rates.** `L1` covers a bounded
  difference in the model. The simulation has one virtual clock for every
  node. A lease of a session can last after the end of the session if the
  clocks differ by more than `A9` permits.
- **The code against `Resolver.tla`, `Watch.tla` and `Owned.tla`.** Trace validation
  covers `Recovery.tla` and `Session.tla` only. It does not cover `Owned.tla`.
  No model contains two of the
  five subjects, so the composition of the models is an argument.
- **Liveness.** `W2` and `L7` are the only liveness properties of a model of
  redwall. `E2`, `E3`, `H3`, `H5`, `H6`, `P5`, `S5`, `S10` and `B2` are generated checks of the end of
  a run. No check supports a bound of the lag of a StorageServer or a lowest
  commit rate.
- **Other sizes of a cluster.** No check covers more than 5 members for
  each epoch, or, in a model, more than 3 members or more than 4 epochs.
- **A new StorageServer under load.** No entry states that a StorageServer
  catches up and becomes a member while clients write at a high rate.
  [docs/storage-server.md](docs/storage-server.md), "Followers that are
  behind", has a measurement.
- **The applications in `layers/`.** No entry of this file is about them.
  [layers/etx/VERIFIED.md](layers/etx/VERIFIED.md) lists the verified
  properties of etx. No check covers `redwall_tuple` except example-based
  tests.
  [layers/redwall_registry/README.md](layers/redwall_registry/README.md) has
  the tests and the simulation of that application.
- **A storage engine other than `ets`.** Every entry is a statement about a
  cluster with the engine `ets`.

## Limitations

- The bounds of the models are small: 3 StorageServers, 3 epochs and 4 versions,
  or 2 StorageServers, 4 epochs and 3 versions, in Recovery; 2 keys, 3 transactions and at most 3 epochs in
  Resolver; 1 key, 1 watch and 6 LSNs in Watch; at most 2 workers, 2
  leaders, 2 sessions and 5 clock times in Session; at most 3 sessions, 3
  owned keys, 2 clients and 2 leaders in Owned.
- `Session.tla` has no epochs and no Resolver. A transaction of a leader
  is one atomic step.
- `Recovery.tla` has no clock. An LSN is the previous LSN plus 1. The model
  has no removal of records from the log, and no StorageServer that starts again.
  The copy of the data of a StorageServer is one step.
- `Ack` in `Recovery.tla` joins the report to the Sequencer and the answer
  to the client in one step.
- `Resolver.tla` has a key range as a set of keys. `T3` compares the
  tables of the code, with the written keys and the bounds of the written
  ranges, with one version for each key.
- In the simulation, a read that returns no value is accepted when a
  transaction without a known result cleared the key at any version.
- 114 of the 128 simulation tests replace the peace cluster with one
  process.
- In the runs of `G4`, the harness does not check `G1` and `G2` while a
  StorageServer waits at a preemption point. The tables then have a part
  of a record, of a rollback or of a rise of the oldest version.
- In the runs with a peace cluster, a recovery waits until the first read
  of the cluster has succeeded. This wait is in the harness.

## Reproduction

| Method | Command | Time | Runs in GitHub Actions | Last recorded run |
|---|---|---|---|---|
| `GEN` | `make test` | 40 seconds | Yes, on each push | |
| `GEN`, mutations | `make mutations` | about 2 minutes | Yes, on each push | |
| `SIM` | `make dst` | about 15 minutes with 8 nodes | Yes, on each push | |
| `TRACE` | `make trace`. The command needs Java. | about 6 minutes with 8 nodes | Yes, on each push | |
| `PORC` | `make porcupine`. The command needs Go. | about 90 seconds with 8 nodes | Yes, on each push | |
| `TLC` | `make tlc` | about 32 minutes | Yes, on each change in `formal/` | 2026-12-31: the 21 configs that must pass passed, and the 33 configs with a planted bug and the 39 reachability configs each produced a violation. The 32 configs of Recovery ran in 19 minutes, after the last change of the model. The other 61 configs ran earlier on that day. |

GitHub Actions also runs the workloads of `SIM` each night on new seeds, with
`dst/sweep.sh`. The bounds of the entries in this file do not include those
runs. A failure is reported in an issue with the label `nightly`.

[formal/README.md](formal/README.md), "When to run TLC", gives the rule for
the next run.

## Maintenance

1. A change that adds, removes or weakens a check updates this file in the
   same commit.
2. A change that makes an entry false removes the entry or narrows its
   bound in the same commit.
3. An entry is added only when a check that can fail supports it. An
   example-based test supports no entry. See "Methods".
4. A run of a check that GitHub Actions does not run on each push updates
   the "Last recorded run" column in "Reproduction".
5. A change of the version of peace, or of the options with which redwall
   uses peace, compares the "Dependencies" section with the `VERIFIED.md`
   of peace again.

These identifiers belong to removed entries and are not used again: `C3`,
`K5`, `K8`, `K9`, `L2`, `Q1`, `Q2`, `R2`, `S2`, `S6`, `U1` to `U12`.
