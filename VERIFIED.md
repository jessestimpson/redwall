# Verified properties of redwall

This file lists the properties of redwall that a mechanical check supports.
It follows the [verified_md](https://github.com/jessestimpson/verified_md) convention.

| Field | Value |
|---|---|
| Project | redwall, a transactional key-value store in Erlang |
| Detailed sources | [docs/verification.md](docs/verification.md), [formal/README.md](formal/README.md), [docs/limitations.md](docs/limitations.md) |

## How to read this file

1. A reader can treat each statement under "Verified properties" as true
   for the version of redwall in the same commit as this file, within the
   bound that the entry states and under the assumptions in "Assumptions".
2. An entry is not verified beyond its bound. The entry can be true or
   false there. An entry with the method `TLC` for 2 epochs does not state
   anything about 4 epochs.
3. A property that is not in this file is not verified. The property can
   be true or false. "Not verified" lists the properties that a reader is
   most likely to assume.
4. Each entry has an identifier, such as `R1`. The identifier does not
   change when the file is edited.
5. "Reproduction" gives the date of the last recorded run of each check
   that GitHub Actions does not run on each push. No later run supports
   the entries of that check.
6. An entry that relies on peace is verified only within the bounds of the
   entries of peace that "Dependencies" names.

## Methods

| Method | Check | What a pass shows | What a pass does not show |
|---|---|---|---|
| `TLC` | TLC visits every reachable state of a TLA+ model. For the temporal property `Fires`, TLC checks every behaviour under the fairness conditions of the model. | The property holds in the model, for the constants of the config. | Anything about other constants, or about the code. `TRACE` connects the code to `Recovery.tla` and to `Session.tla` for the checked runs. |
| `SIM` | The processes of redwall run under [eta](https://github.com/jessestimpson/eta) with a seeded scheduler, a virtual clock and a simulated network. The harness kills nodes, cuts connections, and loses and delays messages. The harness checks invariants after every step, and further statements at the end of a run. | The invariant held at every step of every run. | Anything about a schedule that no seed produced. A step of a run is the code of one process between two `receive` expressions. No run has a state between two calls of one step, except the runs of `G4`. |
| `UNIT` | EUnit tests in [test/](test/), in [coordinators/redwall_erlfdb/test/](coordinators/redwall_erlfdb/test/), in [coordinators/redwall_peace/test/](coordinators/redwall_peace/test/), in [coordinators/redwall_postgres/test/](coordinators/redwall_postgres/test/) and in [coordinators/redwall_ra/test/](coordinators/redwall_ra/test/). | The named case behaves as stated. | Anything about other cases. |
| `PORC` | The clients of a simulated run record what they observe: the values that a transaction read, the keys that it set and cleared, and whether its commit returned. [Porcupine](https://github.com/anishathalye/porcupine), a checker that shares no code with redwall, searches for an order of the transactions that explains every read and that agrees with the order of the transactions in time. See [dst/porcupine/main.go](dst/porcupine/main.go). | The client history of each checked run is strictly serializable. | Anything about other runs. A read of a record that a recovery discards later is accepted, unless a later read shows that the value is gone. |
| `TRACE` | Trace validation. The harness records the state of the coordinated state, of each LogServer, of the process of each epoch and of each StorageServer after every step of a simulated run. [dst/redwall_dst_trace.erl](dst/redwall_dst_trace.erl) derives the actions of [formal/Recovery.tla](formal/Recovery.tla) from the changes, without a statement of the code about its action. TLC checks that the actions, in their order, are a behaviour of the model, and that the model has the state of the code after each change. For [formal/Session.tla](formal/Session.tla), the worker and the ClusterController log the content of each message and values of their state, the harness reads the commits from the LogServers, and [dst/redwall_dst_session_trace.erl](dst/redwall_dst_session_trace.erl) derives the actions. | Each checked run is a behaviour of the model for its 15 actions, and the invariants `Durable`, `NoLoss`, `UniqueVersions`, `KcvSound`, `ReadVersionOrder`, `StorageSafe` and `StorageComplete` hold in it. For `Session.tla`, see `V4`. | Anything about other runs. The values of the LSNs, the limit on the versions in flight, the LogServer that answers a confirmation, and the keys and values of a StorageServer are not validated. |

`TLC` is exhaustive within its bounds. `SIM`, `PORC`, `TRACE` and `UNIT`
are tests: each one checks a finite set of runs.

The four models are [formal/Recovery.tla](formal/Recovery.tla),
[formal/Resolver.tla](formal/Resolver.tla),
[formal/Watch.tla](formal/Watch.tla) and
[formal/Session.tla](formal/Session.tla). The models are separate. No
model contains two of the four subjects.

## Assumptions

- **A1. The coordinated state is one register with atomic operations.**
  Each `lock`, `write` and `elect` value takes effect at most once in one
  order, an acknowledged value is not lost, and a read returns the result
  of every acknowledged value. peace provides the register. See
  "Dependencies". With a backend (`redwall_cstate_backend`), the backend
  provides the register. `U10` covers the backend `redwall_ra`, `U11` covers
  the backend `redwall_postgres`, `U12` covers the backend
  `redwall_erlfdb`, and no check of redwall covers a backend of another application.
- **A2. The assumptions of peace.** redwall inherits the assumptions `A1`
  to `A4`, `A6` and `A8` of the `VERIFIED.md` of peace. redwall does not
  use read leases or sessions, so `A5` and `A7` of peace do not apply.
- **A3. No Byzantine faults.** A process runs the code of redwall. A
  message is lost or delayed, and is not altered.
- **A4. The LogServers of an epoch are not all lost.** Every entry about
  acknowledged transactions holds while at most 1 of the 3 LogServers of
  each epoch has stopped. When the LogServers of an epoch are lost, the
  recovery resets the database, if the node of each lost LogServer
  answers.
- **A5. At least one node keeps running.** The LogServers keep their data
  in memory. A StorageServer with the storage engine `ets` keeps its data
  in memory, and every check uses the engine `ets`. After the stop of
  every node, the cluster starts without data if nodes with the same
  names start again. With new names only, the cluster has no epoch. See
  `U11` and `U12`.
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

## Dependencies

Dependencies with a `VERIFIED.md`:

| Dependency | Version | Entries relied on | Used for | Treatment |
|---|---|---|---|---|
| [peace](https://github.com/jessestimpson/peace/blob/main/VERIFIED.md) | The commit that `coordinators/redwall_peace/rebar.config` fixes. The `dst` profile of `rebar.config` fixes the same commit, for the `SIM`, `TRACE` and `PORC` runs. Only the application `redwall_peace` depends on peace. | `C1`, `C2`, `C3`, `K1`, `K2`, `K4`, `K5`, `D1`, `D2`, `L1`, `L2`, `L3`, `M1`, `M3`, `M4`, `I1`, `I2` | The coordinated state of a cluster with `redwall_peace`, which is assumption `A1`. The coordinators are a peace cluster with majority quorums, the write-ahead log backend, no read leases and no sessions. A value is proposed with `peace:propose/3` and read with `peace:consistent_query/3`. `redwall_peace:change/2` changes the members with `peace:change_members/4`, and `redwall_peace:replace/2` replaces a member with `peace:replace_member/3`. Both then wait until every coordinator has a commit index at or above the commit index of the leader, which they read with `peace:overview/1`. | `TLC`: assumed. `Recovery.tla` has one register with the atomic operations `LockCState` and `WriteCState`. `SIM`: replaced by one `redwall_cstate_local` process in 44 tests, and included in the 11 tests with the name `peace_` and in the 3 tests of the planted defects `no_list_write`, `fixed_coordinators` and `no_apply_wait`. `UNIT`: included in the tests of `redwall_peace`, and replaced by a `redwall_cstate_local` process or a test backend in the tests of redwall. |

Comparison of the use with the bounds of the entries relied on:

- redwall uses majority quorums. The entries of peace cover majority
  quorums with 3 and 5 servers. The example configuration of redwall has
  3 coordinators.
- redwall proposes a value again after a timeout, without a session. The
  entry `S1` of peace is therefore not relied on. Each value of the
  coordinated state is a compare-and-set, and a value that is applied a
  second time for the same owner gives the same reply and does not change
  the state. No check of redwall plants a second application of a value.
- `redwall_peace:change/2` changes the members of the peace
  cluster with majority quorums. `M1` covers 1 change between 2
  configurations of 3 acceptors in a model. `M3` and `M4` cover changes
  in the code.
- `redwall_peace:replace/2` asks for a replacement as an operator,
  with `peace:replace_member/3`. The `VERIFIED.md` of peace lists this
  form of replacement under "Not verified": the model `Replace.tla` does
  not contain a replacement without a challenge. `I1` and `I2` cover the
  replacement that a server asks for itself. `P4` and `P5` test this form
  in the simulation of redwall.
- peace answers a change of the members when the leader has decided the
  final configuration. The other servers can still have the joint
  configuration. The simulation of redwall found that a second loss of
  data at that time leaves the cluster without a quorum for a candidate.
  `change/2` and `replace/2` therefore wait until every coordinator has
  applied the configuration. The wait uses the key `commit_index` of
  `peace:overview/1`, which peace documents as a function for people and
  for tests. No entry of peace covers `peace:overview/1`.
- `redwall_peace:form/1` calls `peace:trigger_election/1` after
  `peace:form_cluster/3` when the key `leader` of `peace:overview/1` is
  `undefined`. A campaign that peace starts this way has no pre-vote.
  peace states that a campaign is always safe. No entry of peace covers
  `peace:trigger_election/1`. `form_election_test_` tests that `form/1`
  returns `ok` within its time limit of 5 s when the election timeout is
  60 s.
- peace states that its assumption about stored state does not hold for
  a loss of power on macOS: Erlang/OTP 25 and later sync a file there
  with a call that does not wait for the disk. The coordinated state of
  redwall on a peace cluster has the same limit on macOS.
- peace sends a request to the servers of a list in order. peace sends
  the request to the next server after `{not_leader, undefined}`, after
  `noproc`, and when the caller cannot connect to the node of a server.
  Versions of peace before commit `2cdddf0` returned
  `{error, {server_down, {nodedown, Node}}}` for a server on a node that
  does not run, and every read and write through a list with that server
  first failed. redwall relies on this behaviour: the coordinators of a
  list stay reachable when the node of the first coordinator does not
  run. No entry of peace covers it. `U8` tests a read through such a
  list, on one Erlang node without distribution.
- No check supports the statement that the entries relied on provide
  assumption `A1`. The 9 `SIM` tests with a peace cluster test redwall and
  peace together. See `P1` to `P3`.

Dependencies without a `VERIFIED.md`. No check in redwall verifies the
behaviour assumed.

| Dependency | Version | Used for | Behaviour assumed |
|---|---|---|---|
| Erlang/OTP: the emulator, `kernel` and `stdlib`, with ETS | 28.3 in GitHub Actions | Processes, distribution, ETS tables and timers | A message between two processes is not altered. An ETS table returns the objects that were written to it. |
| [eta](https://github.com/jessestimpson/eta) | The commit that the `dst` profile of `rebar.config` fixes. | `SIM` | A run is determined by its seed. The simulated network, clock and disk produce only faults that a real system can produce. One difference is known: eta answers a call to a node that the simulation killed with `noproc`, and real distribution answers with `{nodedown, Node}`. See "Not verified". |
| [epgsql](https://github.com/epgsql/epgsql), version 4.8, and PostgreSQL | Only the application `redwall_postgres` depends on epgsql. | `UNIT` | epgsql returns the result of a statement. PostgreSQL performs each `INSERT` and `UPDATE` atomically, does not lose a commit that it has acknowledged, and has at most one server that accepts writes. |
| [erlfdb](https://github.com/foundationdb-beam/erlfdb), version 1.2, and FoundationDB | Only the application `redwall_erlfdb` depends on erlfdb. | `UNIT` | The transactions of FoundationDB have strict serializability, and FoundationDB does not lose a commit that it has acknowledged. |
| TLC | The jar in `formal/vendor` | `TLC` | TLC visits every reachable state of a model and reports every violation, except for a state that a fingerprint collision hides. |
| EUnit | The version in Erlang/OTP | `UNIT`, and the runner of `SIM` | A test that fails is reported as failed. |
| [Porcupine](https://github.com/anishathalye/porcupine), with Go | 1.3.1, in `dst/porcupine/go.mod`. The current stable version of Go in GitHub Actions. | `PORC` | Porcupine reports a history as legal only if the model of [dst/porcupine/main.go](dst/porcupine/main.go) has an order of the operations that explains the history. |

## Verified properties

### Logging protocol and recovery: the model

The model is `Recovery.tla`. Every config has 3 LogServers, a replication
degree of 2 and a `Gap` of 2.

| Id | Property | Method | Bound |
|---|---|---|---|
| `R1` | `Durable`. When an epoch has ended, every LSN that the Proxy of the epoch acknowledged is at or below the Recovery Version. | `TLC` | 2 epochs and 7 versions. 3 epochs and 6 versions. |
| `R2` | `NoLoss`. Every record that a recovery must copy has its body on an old LogServer that answered. | `TLC` | The same. |
| `R3` | `UniqueVersions`. An LSN is acknowledged in one epoch only. | `TLC` | The same. Assumes `A1`. The config `RecoveryNoCas` shows that the property fails without a compare-and-set on the register. |
| `R4` | `KcvSound`. The Known Committed Version of a LogServer is an acknowledged LSN, or the previous epoch's end version of its epoch. | `TLC` | The same. |
| `R5` | `BelowNextEpoch`. No LogServer persists a record of a client at or above the first LSN of the next epoch. | `TLC` | The same. |
| `R6` | `ReadVersionOrder`. A read version is at or above every LSN that was acknowledged, in any epoch, before the client asked. | `TLC` | 2 epochs, 5 versions and 1 request. Not checked with 3 epochs. |
| `R7` | `StorageSafe`. When the StorageServer has the version of a read version, it has no record of a client at or below that version that a recovery discarded. | `TLC` | 2 epochs and 6 versions. 3 epochs and 6 versions. 1 StorageServer. |
| `R8` | `StorageComplete`. At that time the StorageServer has every acknowledged record at or below that version. | `TLC` | The same. |

### Conflict checks: the model

The model is `Resolver.tla`. Every config has 2 keys, 3 transactions, an
MVCC window of 3 versions and a `MaxStep` of 2.

| Id | Property | Method | Bound |
|---|---|---|---|
| `T1` | `NoConflict`. No committed transaction read a key that another committed transaction wrote between the read version and the commit version of the first one, or at that commit version and earlier in the batch. | `TLC` | 2 epochs, 11 versions and `Gap` 3. 3 epochs, 15 versions and `Gap` 3. 2 epochs, 10 versions and `Gap` 2. |
| `T2` | `BlindWritesCommit`. A transaction without read keys is never rejected. | `TLC` | The same. |
| `T3` | The tables of `redwall_resolver`, with the written keys and the bounds of the written ranges, give the same decisions as one version for each key. | `UNIT` | 3,000 random transactions over 6 keys. |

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
| `L1` | `LeaseSafe`. While the lease of a worker lasts, the session of the worker is open. | `TLC` | 6 configs, each with at most 1 registration in flight for each worker process. 1 worker, 2 leaders, 1 session for each leader, clock times 0 to 3, `Grace` 2 and no difference between the clocks. 1 worker with 1 restart, 1 leader, 2 sessions and clock times 0 to 3. 2 workers, 1 leader, 2 sessions, clock times 0 and 1 and `Grace` 1. 1 worker, 1 leader, 1 session, clock times 0 to 4, `Grace` 3 and clocks that differ by at most 1. 1 worker, 2 leaders, 1 session for each leader, clock times 0 and 1 and `Grace` 1, with 1 transaction that commits after the leader has stopped its process. The config of `L2`. Assumes `A9`. The process of a transaction of a leader can stop before or after the commit. A registration and an answer are messages that arrive in any order, more than one time, or never. |
| `L2` | `KeysOfOpen`. The database has a key in the key range of an open session only, when each transaction of a client reads the key of the session. A commit of a client fails if a commit has cleared the key of the session since the read of the client. | `TLC` | 1 worker, 1 transaction of a client at a time, 1 leader, 1 session and clock times 0 to 3. The failure of the commit is a rule of the model. `T1` states the rule for the Resolver. |
| `L3` | `OneHolder`. No two workers have a lease that lasts for one session. | `TLC` | 2 workers, 1 leader, 2 sessions, clock times 0 and 1 and `Grace` 1. |

### Logging protocol and recovery: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `K1` | `durable`. An acknowledged LSN of an ended epoch is at or below the Recovery Version that ended the epoch. | `SIM` | Every run. See "Simulation runs". |
| `K2` | `unique_versions`. No LSN is acknowledged in two epochs or to two clients. | `SIM` | Every run. |
| `K3` | `no_loss`. No recovery ends with a missing body. | `SIM` | Every run. |
| `K4` | `body_available`. The body of every acknowledged record is on a LogServer of its epoch that runs, or the record is at or below the popped version of such a LogServer. | `SIM` | Every run. |
| `K5` | `copied`. Every LogServer of a new epoch has the body of every acknowledged record above the previous epoch's end version and above the popped version of the LogServer. | `SIM` | Every run. |
| `K6` | `kcv_below_dv`. In each epoch, the Known Committed Version of every LogServer is at or below the Durable Version of every LogServer. | `SIM` | Every run. |
| `K7` | `chain`. In each LogServer, the previous LSN of each record is the LSN of the record before it. | `SIM` | Every run. |
| `K8` | `popped_stored`. A StorageServer that runs has a version at or above the popped version of every LogServer that runs. | `SIM` | Every run. LogServers discard records in the 190 runs with the pop. |
| `K9` | The recovery handles the first epoch, a second epoch with records to copy, 1 and 2 LogServers down, and two recoveries at the same time. | `UNIT` | `test/redwall_recovery_tests.erl`: one Erlang node, with a `redwall_cstate_local` process as the coordinated state. |

### The code against the model of the recovery

| Id | Property | Method | Bound |
|---|---|---|---|
| `V1` | A simulated run is a behaviour of `Recovery.tla` for these actions: `LockCState`, `LockLog`, `Recruit`, `WriteCState`, `RecoveryTxn`, `Accept`, `Assign`, `Persist` and `Ack`. After each change, the model has the recovery count, the current epoch and the end versions of the coordinated state, the Durable Version and the Known Committed Version of the LogServer, and the last LSN, the read version and the Known Committed Version of the process of the epoch. Each new LogServer has, with a body, the records that the model copies from the previous epoch: the records above the previous epoch's end version, up to the Recovery Version. | `TRACE` | 220 runs in 4 tests of [dst/redwall_dst_trace_tests.erl](dst/redwall_dst_trace_tests.erl), with 85,639 actions of the model: 40 seeds without faults, 100 with faults, 40 with ClusterControllers and faults, and 40 with a peace cluster and faults. Each action of `V1`, `V2` and `V3` occurs at least 230 times in each test. The trace spec has `LimitInFlight = FALSE`. An LSN of the code has a number of the model that keeps the order of the LSNs. |
| `V2` | In the same runs, the confirmations of the process of an epoch are a behaviour of `Recovery.tla` for the actions `ReadStart`, `ReadConfirm`, `ReadSeq` and `ReadDone`, with `Confirms = 2`. One confirmation is one request of the model. The model has the read version that the process takes for the confirmation and the read version of its answer. `ReadVersionOrder` holds: the read version is at or above every LSN that the trace acknowledged, in any epoch, before the start of the confirmation. | `TRACE` | The runs of `V1`: 8,416 confirmations, of which 7,436 have an answer. A `ReadConfirm` action is placed at the start of the confirmation, for a LogServer that no `LockLog` action had stopped. The process counts the answers and does not keep the names of the LogServers. |
| `V3` | In the same runs, each StorageServer that the trace follows is a behaviour of the StorageServer of `Recovery.tla` for the actions `SSApply` and `SSFollow`. After each change, the model has the epoch and the version of the StorageServer, and the StorageServer of the model has applied, and has not removed, the record of each write of the store between the version before and the version after. `StorageSafe` and `StorageComplete` hold for each StorageServer. | `TRACE` | The runs of `V1`: 521 StorageServers from their start, 9,692 `SSApply` actions and 2,839 `SSFollow` actions. The trace does not follow a StorageServer after a copy from a peer: 50 StorageServers. The keys and values of a write are not compared. |

### The code against the model of the sessions

| Id | Property | Method | Bound |
|---|---|---|---|
| `V4` | A simulated run with sessions is a behaviour of `Session.tla` for these actions: `Elect`, `ReadBegin`, `ReadEnd`, `ReadFail`, `Register`, `Deliver`, `Forget`, `Answer`, `Receive`, `JobStart`, `JobCommit`, `JobReturn`, `JobLose`, `TxnBegin` and `TxnCommit`. After each action, the model has the values of the code: the term of the coordinated state, the start time of a read, the content of each registration and of each answer, the session and the end of the lease of a worker after an answer, the time that a leader records for an answer, the sessions that a transaction of a leader ends and opens, the term, the open sessions and the sessions with a key in the database after each commit, and the sessions of a leader after the result of a transaction. `LeaseSafe`, `KeysOfOpen` and `OneHolder` hold in each state of the behaviour. | `TRACE` | The 280 runs of `S1`, in 4 tests of [dst/redwall_dst_session_trace_tests.erl](dst/redwall_dst_session_trace_tests.erl), with 449,296 actions of the model: 39,602 answers that a worker handles, 991 commits of leaders, of which 171 are in a transaction that ends a session, and 1,238 commits of clients. The runs have 1 to 4 terms and 8 to 15 worker processes, each on a node of its own. The trace spec has a `Timeout` of 200, a `Grace` of 500 and a `Drift` of 0. `TxnBegin` is placed directly before `TxnCommit`: the trace does not have the read of a client. No trace has the action `ZombieCommit` or `Restart`. |

### Transactions: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `X1` | `no_conflict`. No acknowledged transaction read a key that another acknowledged transaction wrote between the read version and the commit version of the first one. | `SIM` | Every run. Transactions have read keys, read ranges, sets and clears from 4 keys. In `conflict_test_`, 2 transactions read and write one key at the same time: in 20 seeds the run passes, and with the planted defect `no_check` `no_conflict` fails. |
| `X2` | `read_version_order`. A read version is at or above the commit version of every transaction that was acknowledged before the client asked for it, in any epoch. | `SIM` | Every run. |
| `X3` | `read_value`. A read of a key at a read version returns the write of the acknowledged transaction with the highest commit version at or below the read version, or a later write at or below the read version whose client received no answer. | `SIM` | Every run. |
| `X4` | `own_writes`. Before the commit, the reads of a transaction return its sets and its clears. After a failed commit, `on_error/2` leaves a transaction without a read version and without a mutation. | `SIM` | Every run. |
| `X5` | `X1` to `X4`, `G1`, `G2`, `C1` and the options `reverse` and `limit` of `C2` hold with keys of 4 types: a number, an atom, a tuple and a binary. They hold when two clients use two forms of one key that are equal and not identical: `1` and `1.0`, and `{k, 3}` and `{k, 3.0}`. | `SIM` | 210 runs with mixed keys: 40 without faults, 70 with faults, 40 with ClusterControllers and faults, 30 with the pop and kills of StorageServers, and 30 with a peace cluster and faults. These runs have no mapped range read, no `redwall:get_key/2` and no watch. No key is a list or a map. |
| `X6` | The client history of a run is strictly serializable: the transactions have an order in which each transaction reads the values of the transactions before it, and a transaction that ended before another one started is before it. The check uses only what the clients observed, and not the commit versions. | `PORC` | 400 runs in 9 tests of [dst/redwall_dst_porcupine_tests.erl](dst/redwall_dst_porcupine_tests.erl), with 14,252 operations: 40 seeds without faults, 100 with faults, 40 with ClusterControllers and faults, 30 with the pop and kills of StorageServers, 40 with mixed keys and faults, 40 with a peace cluster and faults, 40 with watches and faults, 30 with mixed keys and the pop, and 40 with a limit of the commit rate, faults and 80 operations each. The history has the transactions on the 4 keys of the workload. A transaction without a known result is in the order only if a client read its value or if it cleared a key. |

### Limit of the commit rate: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `Q1` | `rejected_not_in_log`. No LogServer that runs has a write of a transaction that the Proxy rejected: for the limit of the commit rate (`process_behind`), for a conflict or for a read version below the MVCC window. | `SIM` | 160 runs with slow StorageServers: 60 without faults and 100 with faults. |
| `Q2` | `commit_answered`. A Proxy that runs answers each commit within 5,000 ms, also a commit that waits for the limit. | `SIM` | The 60 runs without faults of `Q1`. |

### StorageServers: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `G1` | `storage_rollback`. When a StorageServer has a version of an epoch, it has no write between the end version of an earlier epoch and the first version of the epoch after that one. | `SIM` | Every run. |
| `G2` | `replicas_agree`. Two StorageServers have the same writes for each key, for the versions that both have applied and that are above the oldest version of both. | `SIM` | Every run with 2 or 3 StorageServers. |
| `G3` | `X1` to `X4` hold when a StorageServer is killed and a new StorageServer without data copies from a peer or reads the log. | `SIM` | The runs with faults and the runs with the pop. |
| `G4` | `X1` to `X4` and `C1` to `C3` hold when a process can yield before each call of `ets` in `redwall_storage_ets` and before each call of `atomics` in `redwall_storage`. Another process then runs between two ETS calls of a StorageServer, and between two ETS calls of a client that reads the tables of a StorageServer. `G1` and `G2` hold at each check at which no StorageServer waits at such a call. | `SIM` | 160 runs with the option `preempt => 0.3` of eta: 80 with ClusterControllers and faults, and 80 with the pop and kills of StorageServers. 544,660 such calls, and a yield at 163,364 of them. The calls include the step of a scan, `ets:Step`, which has a variable in the place of the function. 2,326 transactions with reads of the tables in the process of the client. The harness performed the checks of `G1` and `G2` 7,941 times and skipped them 90,373 times. |

### Reads of the client: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `C1` | `select_agrees`. `redwall:select/4` returns the result of the match spec on the result of `get_range/3` at the same read version. | `SIM` | Every run. |
| `C2` | `range_options_agree`. `redwall:get_range/4` with the options `reverse` and `limit` returns the rows of `get_range/3` at the same read version in the reverse order, the first rows, and the last rows. `redwall:get_key/2` returns the first key at or above the start of the range, and the last key below its end. | `SIM` | Every run. |
| `C3` | `mapped_range_agrees`. `redwall:get_mapped_range/4` returns the rows of `get_range/3` at the same read version, each with the result of its second read. | `SIM` | Every run. A mapper with a second read of a key, and a mapper with a second read of a prefix. |
| `C4` | `X3` and `C1` to `C3` hold for a client that reads the ETS tables of a StorageServer on its node, and for a client that reads by message. | `SIM` | 1 client in 2 reads the ETS tables. |

### Watches: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `H1` | `watch_change`. The read of a client after a ready future returns another value than the value of the watch. | `SIM` | 210 runs with watches: 60 without faults and 150 with faults. 2 keys. No client clears a key of a watch, and the value of a key never changes back. |
| `H2` | `watch_error`. The future of a watch whose commit failed has the error of the commit, and the future of a watch whose commit succeeded has no error. | `SIM` | The same. |
| `H3` | `watch_fires`. At the end of a run, the future of every watch is ready if an acknowledged transaction set the key of the watch at a commit version above the version of the watch. | `SIM` | The 60 runs without faults and without a time limit of a watch. |
| `H4` | `watch_change` with clears of the keys of the watches. When the future of a watch is ready, the read after it returns another value than the value of the watch, or the key has another value than the value of the watch at a version between the version of the watch and the read version of the read. The value at a version is the value after the last change at or below the version that no recovery discarded. | `SIM` | 220 runs in which 1 watch client in 3 clears the key: 50 without faults, 70 with faults, and the 100 runs of `H6`. The value of a key changed back in each of the 4 tests. `H2` holds in these runs. |
| `H5` | `watch_fires` with clears. At the end of a run, each StorageServer that runs has applied the changes of the watch clients, and the future of each watch is ready if the value of the key in a StorageServer that runs differs from the value of the watch. | `SIM` | The 50 runs with clears, without faults and without a time limit of a watch. In these 50 runs no watch stayed not ready after a change and a change back. |
| `H6` | After the faults stop, a watch becomes ready. The harness starts 4 watch clients and 2 clients that set the keys after the last operation. Each of the 6 clients commits (`late_commit`), and `H5` holds for the 4 late watches. | `SIM` | 100 runs with ClusterControllers and faults: 50 without the pop and 50 with the pop, for at most 20,000 steps after the last operation. A StorageServer of these runs has no time limit of a watch. The late changes are sets. |

### ClusterController: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `E1` | `one_leader`. No two ClusterController processes are the leader of one term. | `SIM` | The 350 runs with ClusterControllers, and the 200 runs of `P3`. |
| `E2` | After the faults stop, a run ends with one leader, which is the ClusterController of the coordinated state (`leader`, `stale_leader`). | `SIM` | The runs with ClusterControllers, for at most 20,000 steps after the last operation. |
| `E3` | At that time the leader has the current epoch of the coordinated state, and the Sequencer and the Proxy of the epoch run (`epoch`). Each worker that runs has the information of the leader about the database (`worker_db_info`). | `SIM` | The same. |

### Sessions: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `S1` | `session_lease`. No worker has a lease that lasts for a session whose end a leader has reported. The harness compares the lease end of each worker with the virtual clock after each step. | `SIM` | 280 runs with sessions, ClusterControllers and the pop: 30 without faults, 100 in which the only fault is the cut of a worker node from the nodes with a ClusterController process, 100 with every fault, and 50 with partitions between ClusterController nodes. 8 workers, a `timeout_ms` of 200, a `grace_ms` of 500 and a read of the coordinated state every 50 ms. One virtual clock serves every node. The leaders reported the end of 209 sessions: 117 in the runs with cuts, 63 in the runs with every fault and 29 in the runs with partitions. The check does not cover a session that ended in a transaction whose leader stopped before the report. |
| `S2` | `session_keys`. At the read version of an audit, the database has no key in the key range of a session that is not open. An audit reads the open sessions and the keys of every session in one transaction. | `SIM` | The 1,129 audits that succeeded in the runs of `S1`. The database acknowledged 1,198 writes of a key of a session, and 284 writes ended with the error `session_ended`. Each client calls `redwall_session:check/2`. The Resolver rejected 1 write of a client, so the runs seldom have a write that commits at the same time as the end of its session. |
| `S3` | `session_range`. At the read version of an audit, the database has the key of each write that was acknowledged before the audit started, if the session of the key is open. `session_ended_open`. No session is open in an audit after a leader has reported the end of the session. | `SIM` | The audits of `S2`. No client clears a key of a session. |
| `S4` | `session_unique`. No two workers that run have a lease that lasts for one session, and no two transactions of the leaders open one session. | `SIM` | The runs of `S1`. The leaders opened 2,436 sessions. |
| `S5` | `session_final`. After the faults stop, an audit succeeds, the lease of each worker that runs lasts, and the open sessions of the last audit are the sessions of the workers that run, each with the node of its worker. The session of each killed worker has ended. | `SIM` | The runs of `S1`, for at most 30,000 steps after the last operation. 341 kills of a worker node in the 150 runs with kills. |
| `S6` | `redwall_session:options/1` gives the defaults and rejects a `grace_ms` at or below the `timeout_ms`. On one Erlang node: a worker receives a session, `set/4` and `check/2` raise `session_ended` for a session that is not open, `range/2` selects the keys of a prefix, the session of a stopped worker ends after `grace_ms` with its key range cleared and a key outside the range kept, a new leader keeps the open sessions, a subscriber receives `lost`, `held` and `ended`, and a transaction of a lower term returns `superseded`. | `UNIT` | The 4 tests of `test/redwall_session_tests.erl`. |

### redwall on a peace cluster: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `P1` | The invariants of `K1` to `K8`, `X1` to `X4`, `G1`, `G2` and `C1` to `C3` hold when a peace cluster of 3 servers stores the coordinated state. | `SIM` | 450 runs: 50 without faults, 200 with faults, and 200 with ClusterControllers. The harness kills the node of a coordinator, and in 1 kill operation of 4 the node of every coordinator. A killed node loses the data that was not synced. |
| `P2` | `coordinators_agree`. No two servers have two states of the coordinated state for one index of the log of peace. | `SIM` | The same. The invariant has not failed in a run, also not with a planted defect. |
| `P3` | `E1` to `E3` hold on a peace cluster. | `SIM` | The 200 runs with ClusterControllers of `P1`. |

| `P4` | In runs with changes and replacements of the coordinators, the invariants of `P1` and `P2` hold, and `E1` to `E3` hold at the end of each run. | `SIM` | 150 runs: the 100 runs of `peace_coordinator_changes_test_` and the 50 runs of `peace_second_cluster_test_`, 80 operations each, with kills, partitions, lost and delayed messages. A peace cluster of 3 servers, with one change or replacement at a time. A change waits until every worker node that runs has the list of the last change. |
| `P5` | At the end of each run with changes of the coordinators: no change or replacement still runs (`coordinator_change_done`). After each change, the leader of the peace cluster reported the new list as its members (`coordinator_members`). The coordinated state has the list of the last change (`coordinator_list`). The `persistent_term` of each worker node that runs has the list and the number of changes of the coordinated state (`coordinators_learned`). | `SIM` | The runs of `P4`, for at most 20,000 steps after the last operation. |

### Two clusters on the same nodes: the code

| Id | Property | Method | Bound |
|---|---|---|---|
| `B1` | When a second cluster runs on the worker nodes of the first cluster, the invariants of every run and `E1` hold for the first cluster. A read of the second cluster returns no value of the first cluster (`isolation`), and a read of the first cluster returns no value of the second cluster (`read_value`). No two acknowledged increments of the second cluster read the same value of its counter (`b_serial`). | `SIM` | 150 runs: the 100 runs of `second_cluster_test_` with the `redwall_cstate_local` process, and the 50 runs of `peace_second_cluster_test_`, in which the first cluster has a peace cluster and changes of the coordinators. 80 operations each, with kills of worker nodes, partitions, lost and delayed messages. The second cluster has the engine `redwall_storage_test_engine`. |
| `B2` | At the end of each run with two clusters, `E2` and `E3` hold for the first cluster. A final transaction of the second cluster commits (`b_live`), and its counter is at least the number of acknowledged increments and above every value that one of them read (`b_counter`). | `SIM` | The runs of `B1`, for at most 20,000 steps after the last operation. |

### Simulation harness

| Id | Property | Method | Bound |
|---|---|---|---|
| `N1` | The same seed gives the same trace, the trace replays, and the audit of eta reports nothing. | `SIM` | 120 seeds in 9 tests, 3 runs each: 8 seeds of the runs with sessions, 6 with a limit of the commit rate, 20 seeds of the basic runs, 24 with ClusterControllers, of which 6 with two clusters, 18 with a peace cluster, of which 6 with changes of the coordinators, 12 with the pop, 12 with watches, 12 with mixed keys and 8 with clears of the keys of the watches and with late watches. |

### Other unit tests

| Id | Property | Method | Bound |
|---|---|---|---|
| `U1` | On one Erlang node, the application starts without a cluster, and `redwall:open/0` raises `no_cluster`. `redwall:start_cluster/2` starts a cluster, a second call returns `{error, {already_started, Pid}}`, and `redwall:open/0` returns a database of that cluster. The database writes and reads before and after the stop of the process of an epoch. `redwall:stop_cluster/1` stops the worker, the candidate and the StorageServer of the cluster, and a second call returns `{error, not_found}`. The cluster starts again after the stop, and the stop of the application stops it. A coordinator that `start_cluster/2` starts keeps the coordinated state over a stop of the cluster and a stop of the application. On two Erlang nodes, a database with the Proxy of one node and the StorageServers of both nodes writes and reads on both nodes, and the worker of each node receives the same information about the database from the ClusterController. | `UNIT` | `application_test_` in `test/redwall_cluster_controller_tests.erl` and `application_test_` in `coordinators/redwall_peace/test/redwall_peace_tests.erl` on one node. `two_nodes_test_` and `controller_test_` in `test/redwall_nodes_tests.erl` on two nodes: these tests start the application without a cluster and start the roles with their own functions. No test cuts the connection between the two nodes. |
| `U2` | One LogServer keeps the order of the LSNs, the Known Committed Version, repeated records and the lock. | `UNIT` | |
| `U3` | The Proxy handles commits in sequence, 50 commits at the same time, a recovery after commits, a LogServer down and the Sequencer down. With a LogServer that runs and does not answer, the Proxy answers `{error, commit_unknown_result}` and stops with `{shutdown, {log, LSN, push_timeout}}`. | `UNIT` | `log_silent` in `test/redwall_epoch_tests.erl`: one Erlang node, a suspended LogServer, `push_timeout_ms` of 100. The test fails when the Proxy has no time limit for a record. |
| `U4` | `redwall_status:status/1` reports the epoch, the ClusterController, the storage engine, the counts of coordinators, LogServers, workers and StorageServers, and these problems: no coordinated state, a coordinator down, no epoch, no ClusterController, too few workers, a StorageServer down, a LogServer down and a StorageServer that limits the commits. With 2 nodes, the fault tolerance in nodes follows from the replication degree, the StorageServers and `min_workers`. With a `redwall_cstate_local` process as the coordinated state, the majority of the coordinators is 0. A healthy cluster of 3 nodes with that process on a fourth node, a replication degree of 2 and `min_workers` of 2 has each of the 3 nodes in `safe_to_stop`. After the stop of the node of the ClusterController, the other 2 nodes start the next epoch, and `safe_to_stop` is empty. With `redwall_ra` and a coordinator on each of 3 nodes, the majority is 2 and one node can stop. After the stop of one node, the status has 2 coordinators up, the problem `coordinator_down` and an empty `safe_to_stop`. Without the option `min_workers`, the value is the `min_workers` of the candidate in the configuration of the cluster, or 1. | `UNIT` | Two tests in `coordinators/redwall_peace/test/redwall_peace_status_tests.erl`: one Erlang node, and two Erlang nodes on one computer. `backend_nodes_test_` in `test/redwall_status_tests.erl`: four Erlang nodes on one computer. The cluster runs on 3 of the nodes, and the fourth node has only the `redwall_cstate_local` process. `nodes_test_` in `coordinators/redwall_ra/test/redwall_ra_tests.erl`: three Erlang nodes on one computer. `status_min_workers_test_` in `test/redwall_cluster_controller_tests.erl`: one Erlang node, a candidate with `min_workers` of 3 and a candidate without it. The test fails when the status does not read the configuration. No test has the problems `epoch_not_recruited`, `storage_copying` or `storage_behind`, and no test has a cluster of more than 3 nodes.  The test `engine` of `test/redwall_storage_tests.erl` has the problem `storage_engines_differ`. |
| `U5` | The second application of a value of the coordinated state gives the same reply. It does not change the state for the values `lock`, `write`, `elect`, `storage`, `forget_storage` and `coordinators`. For the value `reset`, it raises the generation again and changes nothing else. | `UNIT` | `values_are_idempotent_test`, `elect_is_compare_and_set_test`, `coordinators_is_compare_and_set_test` and `second_application_test` in `test/redwall_cstate_tests.erl`, on the function `redwall_cstate:transition/2`. |
| `U6` | `redwall_peace:change/2` changes the coordinators from c1, c2 and c3 to c2, c3 and c4. After the change, the peace cluster has the new members, the coordinated state has the new list, and the `persistent_term` of the caller has the new list. The term of another process learns the list with its next read, and a lower number of changes does not replace a higher one. A process that names c1, c2 and c3 reads the coordinated state while c1 runs and after c1 stops. A list without a coordinator of the present list is refused. A second call with the same list changes nothing. A call after a change that stopped between the change of the members of peace and the write of the list completes the change. `redwall_peace:replace/2` makes a coordinator that lost its directory a member again. | `UNIT` | `change_test_` and `learn_test` in `coordinators/redwall_peace/test/redwall_peace_tests.erl`: two changes, 3 to 3 coordinators and 3 to 2 coordinators, on a peace cluster of 3 servers on one Erlang node, without faults. The reads of the test are repeated until they succeed. |
| `U7` | The application starts two clusters on one node, `a` with the engine `ets` and `b` with `redwall_storage_test_engine`. Each cluster has its worker and StorageServer under the names of `redwall_cluster`. A write to one cluster is not visible in the other. `redwall_status:status/1` reports the engine and the durability of each cluster. A recovery of one cluster does not change the epoch of the other. `redwall:open/0` raises `{several_clusters, [a, b]}`. After `redwall:stop_cluster(a)`, cluster `b` keeps its epoch and its data, and `redwall:open/0` opens cluster `b`. | `UNIT` | `two_clusters_test_` in `test/redwall_cluster_controller_tests.erl`: one Erlang node, each cluster with a `redwall_cstate_local` process as its coordinated state. |
| `U8` | With `redwall_peace`, `redwall:start_cluster/2` puts the `id` of the key `coordinator` first in the list of the coordinators, also when the key `coordinators` does not have it. With the list `[Down]`, where `Down` is a server on a node that does not run, the list of the node is `[Id, Down]`, and a read of the coordinated state succeeds and replaces the list with the list of the coordinated state. A read through `[Down, Id]` succeeds, and a read through `[Down]` returns `{error, nodedown}`. | `UNIT` | `local_coordinator_test_` in `coordinators/redwall_peace/test/redwall_peace_tests.erl`: one Erlang node, a peace cluster of 1 server. The test fails when `start_cluster/2` does not add the coordinator of the node. |
| `U9` | The functions of `redwall_cstate` with `{backend, Module, Arg}` call `read/2` and `propose/3` of `Module`. With a backend that keeps the coordinated state as a binary in an ETS table and replaces it by a compare-and-set, `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`, a second application does not write, and the list of the coordinators is empty. A cluster with that backend in the key `coordinators` reaches epoch 1, commits and reads a key, and reaches epoch 2 with the key after a kill of the process of the epoch. `redwall:start_cluster/2` raises `badarg` for the key `coordinator` with a backend that starts no coordinators, and for a list in the key `coordinators`. | `UNIT` | `backend_test` in `test/redwall_cstate_tests.erl`, and `backend_cluster_test_` in `test/redwall_cluster_controller_tests.erl`: one Erlang node, with `redwall_cstate_test_backend`. |
| `U10` | With the coordinated state in a ra cluster (`redwall_ra`), `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`. When 8 processes lock at the same time while the leader of ra stops and starts 5 times, no two locks get the same epoch, and no process reads a count lower than a count that it has seen. The coordinated state stays after the stop of every coordinator, also from a snapshot after 5,000 values. `redwall_ra:form/1` starts no coordinator if a node has one of the servers in its directory, or if a node does not run the ra system. A `lock` succeeds within its time limit when the first coordinator of the list does not answer, and a read without a majority returns an error. A cluster of redwall on three nodes with a coordinator on each commits and keeps its data after the stop of the node of the leader of ra. | `UNIT` | `coordinators/redwall_ra/test/redwall_ra_tests.erl`, `make coordinators`: 8 tests. One test calls the machine without a ra cluster, 6 tests have 3 coordinators on one Erlang node, and `nodes_test_` has 3 coordinators on three Erlang nodes on one computer. The tests fail with each of these 5 changes of the code: a local query in the place of the consistent query, no check of the directory in `form/1`, the whole time limit for each coordinator, no start of the coordinators by `start/1`, and no release of the log. The tests cut no connection, lose no data on a disk, and do not stop a coordinator during a write to its disk. |
| `U11` | With the coordinated state in a PostgreSQL database (`redwall_postgres`), `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`, and a second application does not write. When 8 connections lock at the same time, each epoch has one lock, and no process reads a count lower than a count that it has seen. When 8 connections use a database without the table at the same time, one lock succeeds. A read and a proposal return an error within about the time limit when the server accepts a connection and does not answer, and when another transaction holds the row. An acknowledged state is present after a stop of the server without a checkpoint, with `synchronous_commit` off in its configuration. A standby server gives `{error, not_primary}`. A cluster that starts while PostgreSQL does not run reaches an epoch after the start of PostgreSQL. A cluster on three nodes commits while PostgreSQL does not run, and keeps its data after the stop of the node of the ClusterController and the start of PostgreSQL. After the stop of the only node of a cluster, a node with the same name starts the cluster in a later epoch without the data. A node with a new name does not start an epoch within 3 s, and starts the cluster after the removal of the row. | `UNIT` | `coordinators/redwall_postgres/test/redwall_postgres_tests.erl`, `make coordinators`: 12 tests with one PostgreSQL server and one standby server on one computer, with PostgreSQL 17.6 and with PostgreSQL 13.4. The tests with a cluster use one or three Erlang nodes. The tests fail with each of these 7 changes of the code: no comparison of the version, `synchronous_commit` not set, a standby server accepted, a later time limit of a statement, a connection that stays after a time limit, no creation of the table, and the password as text in the state of the process. The tests have no failover, no connection with TLS, and no partition of the network. |
| `U12` | With the coordinated state in a FoundationDB database (`redwall_erlfdb`), `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`. When 8 processes lock at the same time, each epoch has one lock, and no process reads a count lower than a count that it has seen. When the server does not answer, a read and a proposal return `{error, timeout}` within about the time limit, and no process that waits for the server stays. An acknowledged state is present after the end of the process of the server with the signal KILL. A coordinated state above the limit of a value returns an error and does not change the state. A cluster that starts while FoundationDB does not run reaches an epoch after the start of FoundationDB. A cluster on three nodes commits while FoundationDB does not run, and keeps its data after the stop of the node of the ClusterController and the start of FoundationDB. After the stop of the only node of a cluster, a node with the same name starts the cluster in a later epoch without the data. A node with a new name does not start an epoch within 3 s, and starts the cluster after the removal of the key. | `UNIT` | `coordinators/redwall_erlfdb/test/redwall_erlfdb_tests.erl`, `make coordinators-erlfdb`: 9 tests with one FoundationDB 8.0.1 server process on one computer. The tests with a cluster use one or three Erlang nodes. The tests fail with each of these 4 changes of the code: a snapshot read in a proposal, a write in a second transaction, no time limit of the transaction, and a database that stays after `redwall:stop_cluster/1`. The tests have no FoundationDB cluster of several processes, no loss of power, and no partition of the network. |

## Simulation runs

The entries with the method `SIM` and the bound "every run" refer to the
56 tests of [dst/redwall_dst_tests.erl](dst/redwall_dst_tests.erl) without
a planted defect.

| Runs | Seeds |
|---|---|
| No faults | 200 |
| Kills, partitions, lost and delayed messages | 500 |
| ClusterControllers: no faults, faults, and cuts between ClusterController nodes | 50, 200 and 100 |
| ClusterControllers: 3 seeds outside the seeds above, in which the Proxy of an epoch stops after the recruiter has received the result of the recovery (`recovered_proxy_down_test_`) | 3 |
| The pop: no faults, faults, and kills of StorageServers only | 30, 100 and 60 |
| Watches: no faults, and faults | 60 and 150 |
| Watches with clears: no faults, and faults | 50 and 70 |
| Late watches with ClusterControllers and faults: without the pop, and with the pop | 50 and 50 |
| Mixed keys: no faults, and faults | 40 and 70 |
| Mixed keys: ClusterControllers with faults, the pop with kills of StorageServers, and a peace cluster with faults | 40, 30 and 30 |
| A peace cluster: no faults, faults, and ClusterControllers | 50, 200 and 200 |
| A peace cluster, ClusterControllers and changes of the coordinators | 100 |
| ClusterControllers and two clusters: with the `redwall_cstate_local` process, and with a peace cluster and changes of the coordinators | 100 and 50 |
| Preemption points (`G4`): ClusterControllers with faults, and the pop with kills of StorageServers | 80 and 80 |
| Sessions with ClusterControllers and the pop: no faults, cuts of a worker node only, every fault, and partitions between ClusterController nodes | 30, 100, 100 and 50 |
| A limit of the commit rate: no faults, and faults | 60 and 100 |
| Determinism | 123 |

A sweep of 24,900 further seeds on 2026-12-14 found no violation after
the change of `recovered/3`. The sweep is a single run, and the entries
do not extend their bounds to its seeds.
[docs/verification.md](docs/verification.md), "Wider sweep of
2026-12-14", has the runs and the defect that the sweep found before the
change.

Every run has:

- 80 operations, and 160 in the runs with a limit of the commit rate
- 3 LogServers for each epoch, with a replication degree of 2
- 1 LogServer in 2 with one record in each answer to a StorageServer
  (`tail_bytes` of 1)
- 1, 2 or 3 StorageServers. The first and the third one have a limit of 1
  for the removal of older versions (`remove_changes`), and the second
  one has the default of 1,000.
- a network that loses 0.1% of the messages between nodes and delays 20%
  of them, in the runs with faults
- at most 1 killed LogServer for each epoch

## Evidence that the checks can fail

| Method | Changes that the method must reject | Count |
|---|---|---|
| `TLC` | Configs with a planted bug. Each config produces a counterexample. | 19: 7 of Recovery, 3 of Resolver, 3 of Watch, 6 of Session |
| `TLC` | Reachability configs. Each config reaches a state that the properties depend on. | 26 |
| `SIM` | Planted defects in the code or in the harness. Each one is found by an invariant or by a check at the end of a run. `watch_no_trigger` and `watch_no_verify` are also found in the runs with clears, and `watch_no_trigger` in the runs of `H6`. `row_before_history` is found only in a run with preemption points: at seed 22 of the runs with the pop of `G4`, and in none of the 60 runs of seeds 1 to 60 without the option. The 6 planted defects of the sessions are found in the runs of `S1`: `session_long_lease` and `session_no_fence` by `session_lease`, `session_no_check` and `session_no_clear` by `session_keys`, `session_clear_all` by `session_range`, and `session_no_end` by `session_final`. `rate_commit` is found by `rejected_not_in_log`, and `rate_lose` by `commit_answered`. | 40 |
| `SIM` | Defects that were planted in the source on 2026-11-23 and are not in the repository | 6 |
| `PORC` | Planted defects of the simulation whose history Porcupine rejects: `no_check`, `no_range_check`, `no_batch_check`, `no_write_range`, `no_equal_keys`, `no_confirm`, `no_report`, `no_clear` and `no_copy_rows`. For each one, Porcupine accepts the history of the same seed without the defect. Porcupine rejects `no_copy_rows` at seed 11, where no invariant of the simulation is violated. | 9 |
| `TRACE` | Planted defects of the simulation whose trace TLC rejects: `ack_replicas`, `no_cas`, `no_report`, `no_push_order`, `no_copy`, `no_confirm` and `no_rollback`. For each one, TLC accepts the trace of the same seed without the defect. TLC rejects `ack_replicas` and `no_confirm` at seed 1, where no invariant of the simulation is violated. | 7 |
| `TRACE` | Planted defects of the sessions whose trace TLC rejects against `Session.tla`: `session_long_lease` at the `Receive` action of seed 1, `session_no_check` at a `TxnBegin` action of seed 7, `session_no_clear` and `session_clear_all` at a `JobCommit` action of seed 4, and `session_no_fence` at a `JobCommit` action of seed 1. For each one, TLC accepts the trace of the same seed without the defect. At seed 1, no invariant of the simulation is violated with `session_long_lease`. | 5 |

Entries without a planted defect that is specific to them:

- `P2`. No planted defect violates `coordinators_agree`.
- `P5`. The planted defects `no_list_write` and `fixed_coordinators` are
  found by `coordinator_list` and `coordinators_learned`. No planted
  defect is recorded for `coordinator_change_done` or
  `coordinator_members`. The planted defect `no_apply_wait` is found by
  `epoch` of `E3`, at seed 268. The seeds 1 to 267 do not find it.
- `B1` and `B2`. The planted defect `wrong_cluster` is found by
  `b_serial` and by `isolation`. No planted defect is recorded for
  `b_live` or `b_counter`.
- `K2` and `K8`. No planted defect is recorded as found by
  `unique_versions` or `popped_stored`. On 2026-12-22, `no_loss` of `K3`
  found the planted defect `no_copy`, and `body_available` of `K4` found
  `no_cas`, both at seed 1.
- `C2`, `C3`, `X4` and `H2`. The planted defects of `mapped_range_agrees`
  and `own_writes` are the 6 defects that are not in the repository. No
  planted defect is recorded for `range_options_agree` or `watch_error`.
- `S3` and `S4`. No planted defect is recorded for `session_ended_open`
  or `session_unique`.
- `L3`. No config with a planted bug violates `OneHolder`.
- Every `UNIT` entry.

## Not verified

- **The rules of a direct read outside the bounds of `G4`.** "Direct
  reads" in `redwall_storage` states the order of the writes of a
  StorageServer and of the reads of a client. `G4` and the planted defect
  `row_before_history` support one rule: a write adds the row of the
  older version before it changes the row of the key. No check supports
  these rules:
  - The StorageServer writes the rows of a record before it publishes the
    version. A defect that was planted in the source on 2026-11-27 and
    is not in the repository published the version first. No invariant
    failed in 520 runs with preemption points. A client asks the
    StorageServer for its handle with a message in each transaction, and
    the answer comes after the callback that applies a record.
  - A read reads the row of a key again after the table of the older
    versions. A defect that removed the second read was planted in the
    same way. No invariant failed in 120 runs with preemption points.
  - The StorageServer publishes a new oldest version before it removes
    the versions below it, and a reset changes its count before the data
    is removed. No defect was planted for these two.
- **The effect of the limit of the commit rate.** `Q1` and `Q2` are about
  the result of a commit. No check supports a bound of the lag or a lowest
  throughput. Unit tests check the rules of `redwall_rate` for named
  cases, and no invariant checks the measured lag. A benchmark on
  2026-12-22 has the lag and the throughput for two loads
  ([docs/commit-rate.md](docs/commit-rate.md)).
- **A yield at a call that is not a preemption point.** Only the calls of
  `ets` in `redwall_storage_ets` and of `atomics` in `redwall_storage`
  are preemption points. The tables of `redwall_log` and
  `redwall_worker`, the table of a transaction, and the tables of the
  watches have none. In every run, a step of a process with these tables
  is atomic.
- **Strict serializability outside the bounds of `X6`.** The
  transactions of the watches are in no history. Porcupine rejected no
  history with the planted defect `no_rollback` in 300 seeds, and none
  with `no_copy` or `ack_replicas` in 120 seeds. The invariants of the
  simulation find these three defects. No check examines a history of
  real nodes.
- **The code against the models, outside the bounds of `V1`, `V2` and
  `V3`.** Trace validation covers `Recovery.tla`. It does not cover
  `Resolver.tla` or `Watch.tla`. Within `Recovery.tla`:
  - It does not compare the content of the body of a record, on the
    LogServers of its epoch or on the new LogServers after a recovery.
    It compares which LogServers have a body.
  - It does not validate the values of the LSNs or the limit on the
    versions in flight.
  - A `LockLog` action is placed at the write of the Sequencer, and not
    at the step in which the LogServer was stopped.
  - It does not validate that the LogServer that answers a confirmation
    is not stopped. The trace does not have the name of that LogServer.
  - It does not have the time at which a client sent a request for a
    read version. One confirmation is one request of the model.
  - It does not follow a StorageServer after a copy from a peer or after
    a reset of the database, and it has no run with the pop.
  - It does not compare the keys and values of a StorageServer.
- **The composition of the models.** Resolver assumes that a recovery
  keeps every record. Recovery treats every transaction as admitted. Watch
  assumes `R7` and `R8`.
- **Values in the model of the recovery.** `R7` and `R8` are statements
  about sets of records, and not about values that a client reads.
- **Liveness, other than `W2`.** `E2`, `E3` and `H3` are tests of the end
  of a run.
- **The election of a ClusterController, in a model.** `SIM` covers it.
- **The pop, in a model.** `SIM` covers it.
- **More than 3 epochs, more than 3 LogServers or a replication degree
  other than 2**, in a model or in the simulation.
- **The loss of 2 LogServers of one epoch, and the reset of the
  database.** The simulation kills at most 1 LogServer of each epoch.
- **The stop of every node.**
- **A storage engine other than `ets`.** A cluster is configured with a
  storage engine, a module with the behaviour `redwall_storage_engine`.
  redwall has one engine, `ets`, and every entry is a statement about a
  cluster with that engine. One unit test, `engine` in
  `test/redwall_storage_tests.erl`, runs a StorageServer with an engine
  of the test. No simulation test and no model has another engine, and
  no check covers an engine that keeps data after a stop.
- **A change or a replacement of the coordinators outside the bounds of
  `U6`, `P4` and `P5`.** The simulation changes or replaces one
  coordinator at a time, in a peace cluster of 3 servers. No check
  covers a change of the number of coordinators under faults, a change
  in which no coordinator of the present list remains a member, two
  changes at the same time, or two processes that learn two changes at
  the same time. In the simulation, a worker node that starts after a
  change reads the new list from the configuration that the harness
  writes.
- **The coordinated state when a coordinator is on a node that does not
  run, in real distribution.** peace connects to the node of a server
  before a request, and eta answers that attempt for a
  node that the simulation killed with `false`, as real distribution
  does. No check runs redwall on real Erlang nodes of which one with a
  coordinator does not run, and no check covers a connection that is lost after a request was
  sent.
- **A backend of the coordinated state other than `redwall_peace`,
  outside `U9` to `U12`.** `U9` covers the calls of redwall to
  a backend, with a backend of the unit tests on one node. `U10` covers `redwall_ra`, `U11` covers `redwall_postgres` and
  `U12` covers `redwall_erlfdb`, with unit tests. ra, PostgreSQL and
  FoundationDB are not a part of any simulation run, and redwall relies on no list of verified
  properties of them. No check covers a failover of PostgreSQL. No
  check covers a partition of the network, a change
  of the members of the ra cluster, or coordinators with two versions of
  redwall. No check covers a backend of another application: whether
  its read is linearizable, whether its `propose/3` is atomic, and its
  behaviour under faults. The simulation, the trace validation and the
  Porcupine runs use a `redwall_cstate_local` process or a peace
  cluster. Every entry that assumes `A1` holds for a backend only if the
  backend provides the register of `A1`.
- **Two clusters outside the bounds of `U7`, `B1` and `B2`.** The
  simulation runs a second cluster only with ClusterControllers, with a
  `redwall_cstate_local` process as its coordinated state, and with the
  engine `redwall_storage_test_engine`, which calls the engine `ets`. No
  check covers two clusters that both have a peace cluster, two clusters
  on real Erlang nodes, or a storage engine that keeps its data on a
  disk.
- **A value of the coordinated state that is applied twice, in the
  simulation or on a peace cluster.** `U5` covers the function
  `redwall_cstate:transition/2`. No simulation run and no test with a peace
  cluster proposes a value twice on purpose.
- **`redwall:transactional/2` in the simulation.** Unit tests cover it.
- **The errors of a mapper in the simulation.** Unit tests cover them.
- **A watch that becomes ready while faults occur.** `H3` and `H5` have
  no faults, and `H6` starts its watches after the faults stop. In the
  runs with faults, the simulation checks only a future that is ready.
- **A late change that is a clear, and late watches with a time limit of
  a watch in the StorageServer.** See `H6`.
- **A record that `H4` treats as kept and that a recovery discarded.**
  The harness can accept such a record for an ended epoch with an end
  version of 0, when the recovery lost its write of the coordinated
  state. No run was constructed for this case.
- **Mixed keys with watches, and keys that are lists or maps.** See
  `X5`.
- **The original form of the Resolver defect with equal keys.** The
  defect of commit `7b1ee91` stopped the process of an epoch. The planted
  defect `no_equal_keys` misses a conflict and does not stop the process.
  With the original form, 30 runs with mixed keys violated no invariant,
  and the number of acknowledged transactions fell from about 1,130 to
  290.
- **`batch_depth` above 1, with a planted defect of its own.** The runs
  use it. The planted defect `no_push_order` covers the order of two
  records of one Proxy that are on the way at the same time. The defect
  is not specific to `batch_depth` above 1: with `batch_depth` of 1 for
  every Proxy, the simulation finds it at the same seed, because a Proxy
  also closes a batch at the end of the time of the batch.
- **A process that stops during a step of the recovery**, in the unit
  tests. The simulation kills the process of an epoch during its recovery.
- **Sessions, outside `S1` to `S6`, `L1` to `L3` and `V4`.**
  - `V4` does not validate the read of a client. The trace has the
    commit of a client and not its read, so the trace does not show
    that a commit of a client fails after a clear of the key of its
    session. `L2` has this failure as a rule of the model.
  - No trace of `V4` has a transaction of a leader that commits after
    the leader has stopped its process (`ZombieCommit`). `L1` covers
    that commit in the model. No trace has a second worker process on
    one node (`Restart`).
  - `V4` has no trace with the planted defect `session_no_end`. The
    model has no liveness property that the defect violates.
  - `V4` places a commit at the step in which the harness sees that
    the record is committed, and the end of a read of the coordinated
    state at the step in which the worker handles the result.
  - The simulation has one virtual clock for every node. `L1` covers
    clocks that differ by at most 1 in the model. No check covers a
    lease of the code when the clocks of the worker and of the
    ClusterController run at different rates, or when a node is
    suspended.
  - `Session.tla` has no liveness property. No model states that a
    leader ends the session of a stopped worker.
  - No config of `Session.tla` has 2 workers with 2 leaders, a restart
    of a worker with 2 leaders, a transaction of a client with 2
    leaders, or 2 registrations of one worker process in flight. The
    runs of `V4` have up to 15 workers and 4 leaders.
  - No simulation run has a subscriber of the events of a session. The
    unit tests of `S6` cover the events on one node.
  - No simulation run has a reset of the database, a clear of a key of a
    session by a client, or a client that reads a key of a session.
  - The Resolver rejected 1 write of a client in the runs of `S2`. A
    write that commits at the same time as the end of its session is
    seldom reached in the simulation. `L2` covers that write in the
    model.
  - `S1` does not cover a session whose end no leader reported. `L1`
    covers that end in the model. `V4` reads each end from the records
    of the LogServers, in the checked runs.
  - `redwall:start_cluster/2` with the key `sessions` runs only in a
    unit test, on one node.
- **Real nodes under faults.** redwall has no Jepsen test. Two unit tests
  in `test/redwall_nodes_tests.erl` use two Erlang nodes on one computer
  without faults. The tests of `U4` with two, three and four Erlang nodes
  on one computer each stop one node.
- **The functions of erlfdb that redwall does not have.** See
  [docs/limitations.md](docs/limitations.md).
- **Performance.** The README holds measurements, not verified bounds.
- **etx.** etx depends on redwall and is a separate project.

## Limitations

- The bounds of the models are small: 3 LogServers, at most 3 epochs and
  7 versions in Recovery; 2 keys, 3 transactions and at most 3 epochs in
  Resolver; 1 key, 1 watch and 6 LSNs in Watch; at most 2 workers, 2
  leaders, 2 sessions and 5 clock times in Session.
- `Session.tla` has no epochs and no Resolver. A transaction of a leader
  is one atomic step.
- `Recovery.tla` has no clock. An LSN is the previous LSN plus 1.
- `Ack` in `Recovery.tla` joins the report to the Sequencer and the answer
  to the client in one step.
- `Resolver.tla` has a key range as a set of keys. `T3` compares the
  tables of the code, with the written keys and the bounds of the written
  ranges, with one version for each key.
- In the simulation, a read that returns no value is accepted when a
  transaction without a known result cleared the key at any version.
- 63 of the 73 simulation tests replace the peace cluster with one
  process.
- In the runs of `G4`, the harness does not check `G1` and `G2` while a
  StorageServer waits at a preemption point. The tables then have a part
  of a record, of a rollback or of a rise of the oldest version.
- In the runs with a peace cluster, a recovery waits until the first read
  of the cluster has succeeded. This wait is in the harness.

## Reproduction

| Method | Command | Time | Runs in GitHub Actions | Last recorded run |
|---|---|---|---|---|
| `UNIT` | `make test` | 40 seconds | Yes, on each push | |
| `UNIT`, the tests in `coordinators/` | `make coordinators`. The command downloads peace, ra and epgsql, and needs the programs of a PostgreSQL server. | 40 seconds | Yes, on each push | |
| `UNIT`, `U12` only | `make coordinators-erlfdb`. The command downloads erlfdb, and needs the client and the server of FoundationDB. | 30 seconds | Yes, on each push | |
| `SIM` | `make dst` | about 10 minutes | Yes, on each push | |
| `TRACE` | `make trace`. The command needs Java. | 9 minutes with 4 nodes | Yes, on each push | |
| `PORC` | `make porcupine`. The command needs Go. | 2 to 3 minutes | Yes, on each push | |
| `TLC`, quick configs | `make tlc` | about 10 minutes | Yes, on each change in `formal/` | 2026-12-21: the 13 configs that must pass passed, and the 19 configs with a planted bug and the 26 reachability configs each produced a violation, in 9 min 27 s. |
| `TLC`, Recovery with 3 epochs | `make tlc-long` | about 4 hours | On a manual start | Commit `1b56582` of 2026-11-22. `Recovery.tla` has changed only in comments since that commit. |

The 3-epoch bounds of `R1` to `R5`, `R7` and `R8` rest on the last row.
[formal/README.md](formal/README.md), "When to run TLC", gives the rule for
the next run.

## Maintenance

1. A change that adds, removes or weakens a check updates this file in the
   same commit.
2. A change that makes an entry false removes the entry or narrows its
   bound in the same commit.
3. An entry is added only when a check that can fail supports it.
4. A run of a check that GitHub Actions does not run on each push updates
   the "Last recorded run" column in "Reproduction".
5. A change of the version of peace, or of the options with which redwall
   uses peace, compares the "Dependencies" section with the `VERIFIED.md`
   of peace again.
