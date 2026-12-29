# Verification

| Level | What it checks | Command | Time |
|---|---|---|---|
| Unit tests | The rules of the coordinated state. One LogServer: the order of the LSNs, the KCV, repeated records and the lock. The recovery, with a `redwall_cstate_local` process as the coordinated state: the first epoch, a second epoch with records to copy, 1, 2 and 3 LogServers down, an epoch of an earlier version, and two recoveries at the same time. The Proxy: commits in sequence, 50 commits at the same time, a recovery after commits, a LogServer down and the Sequencer down. Two clusters on one node, with two storage engines | `make test` | 40 seconds |
| Unit tests of `redwall_peace` | The coordinated state in a peace cluster of three servers on one node: the values, a restart, and the election of the ClusterController. A change of the coordinators and the replacement of a coordinator, with four servers on one node. The coordinator of a node first in the list of the coordinators. The status of a cluster on one node and on two nodes, with a coordinator down | `make coordinators` | 40 seconds, with the tests of `redwall_postgres` and `redwall_ra` |
| Unit tests of `redwall_ra` | The coordinated state in a ra cluster of three servers on one node: the values, a restart, a second formation, coordinators that do not answer, concurrent locks while the leader stops, and a snapshot. A cluster of redwall on three nodes with a coordinator on each, and the stop of the node of the leader | `make coordinators` | 40 seconds, with the tests of `redwall_peace` and `redwall_postgres` |
| Unit tests of `redwall_postgres` | The coordinated state in a PostgreSQL database: the values, 8 connections at the same time, the first use of a database without the table, a statement that another transaction blocks, a server that does not answer, a crash of the server, a standby server, a failover to a synchronous standby server, and settings of the server, the role and the schema. A cluster of redwall on one node, with a node that returns with the same name and with a new name. A cluster on three nodes that commits while PostgreSQL does not run | `make coordinators` | 40 seconds, with the tests of `redwall_peace` and `redwall_ra` |
| Unit tests of `redwall_erlfdb` | The coordinated state in a FoundationDB database: the values, 8 processes at the same time, a coordinated state above the limit of a value, a server that does not answer, and the end of the process of the server. A cluster of redwall on one node, with a node that returns with the same name and with a new name. A cluster on three nodes that commits while FoundationDB does not run | `make coordinators-erlfdb` | 30 seconds |
| Simulation | The LogServer, the recovery, the Sequencer, the Resolver, the Proxy and the StorageServer under the scheduler and the simulated network of eta, with kills, partitions, disconnects and delayed messages. Changes and replacements of the coordinators, and two clusters on the same nodes. Sessions and owned keys | `make dst` | about 13 minutes |
| Model checking | The logging protocol, the recovery, the read versions, the StorageServer and the Resolver, with 3 epochs, the watch, the sessions, and the owned keys of a session | `make tlc` | about 13 minutes |

The models have 26 planted bugs. TLC finds a counterexample for each. See
[formal/README.md](../formal/README.md).

## Dependencies

The verification of redwall depends on the verification of
[peace](https://github.com/jessestimpson/peace):

- redwall stores the coordinated state in a peace cluster. The recovery
  and the election of the ClusterController are correct only if peace
  decides one value for each operation on the coordinated state.
- The models of redwall treat the coordinated state as one register with
  atomic operations. Most simulation runs of redwall use one process in
  the place of the peace cluster.
- peace has its own verification. [VERIFIED.md](../VERIFIED.md),
  "Dependencies", names the entries of the `VERIFIED.md` of peace that
  redwall relies on.

The dependencies form a sequence: etx depends on redwall, and redwall
depends on peace. A result of a higher level holds only if the
verification of each level below it holds.

## Simulation

`make dst` runs the system under the scheduler and the simulated network
of eta. The harness is [dst/redwall_dst.erl](../dst/redwall_dst.erl).

The simulated system has one process for the coordinated state
([redwall_cstate_local](../src/redwall_cstate_local.erl)), or a peace
cluster of 3 servers in the tests with the name `peace_`. It has 3 LogServers for each epoch,
except in the runs with 3 worker nodes. See "Copies of the log and widening".
A run has 1, 2 or 3 StorageServers. The number depends on the seed. Each
node with the process of an epoch, a LogServer or a StorageServer has
the process of each LogServer from the coordinated state. The process of
an epoch starts each LogServer on its node through `erpc`. Two simulated
nodes connect with the first message between them. The coordinated
state, each StorageServer, each process of an epoch and each LogServer
run on a
simulated node of their own. The network delays 20% of the
messages between nodes. It loses a message only when the connection of the
two nodes ends: with a kill, a cut or a disconnect.

The workload starts epochs, runs transactions, and injects kills, cuts and
disconnects.

**Start of an epoch.** An operation starts a Sequencer and, after its
recovery, a Proxy.

**Transactions.** A client gets a read version from a Proxy of any epoch,
reads the read keys from the StorageServers at the read version, and commits
through a Proxy of any epoch. The read keys and the write keys are from 4
keys. One client in three waits 20 ms to 100 ms before the commit, so that a
recovery can end the epoch of the read version.

**Reads.** 1 client in 2 runs on the node of a StorageServer and reads the ETS
table of that StorageServer. The other clients read by message. 1 client in 2
starts its reads of keys and of ranges, and then waits for them in the reverse
order. The other clients wait for each read before the next one.

**Kill of a LogServer.** The workload kills a LogServer of the current epoch.
At least one LogServer of each epoch keeps running, so the workload kills at
most 2 of 3 LogServers.

**Kill of the process of an epoch.** This kill can occur during the recovery
of the process. The workload has three operations for this kill, from the time
when the Sequencer, the Proxy and the Resolver were three processes.

**Kill of a StorageServer.** The workload kills one StorageServer, and starts
a new StorageServer without data, which reads every record from the LogServers
of every epoch. The clients read from the other StorageServers in that time.

**Cut.** The workload cuts the connection between two nodes, and removes every
cut.

**Disconnect.** The workload disconnects two nodes with the function
`eta_net:disconnect_node/1`. The messages in flight between the two nodes are
lost, each process with a monitor on the other node receives `noconnection`,
and the next message connects the nodes again.

Before 2026-12-25 the workload had no disconnect, and the network lost 0.1%
of the messages while the connection stayed. Erlang distribution does not
lose a message in that way. The results below with an earlier date, with the
name "lost and delayed messages", are from that network.

### Runs with ClusterControllers

In these runs, the harness starts no process of an epoch.

**Nodes.** A run has 8 worker nodes: 4 of the class `stateless`, of which 3
have a candidate for the ClusterController, and 4 of the class `log`.

**Epochs.** The ClusterController recruits the process of each epoch. The
operation that starts an epoch asks the ClusterController for a recovery, and
starts a new worker node for each killed worker node.

**Kills.** A kill of a LogServer or of the process of an epoch kills the
worker node of the role, with every role on the node and with the candidate of
the node. The harness kills a worker node only if no epoch then has 2 killed
LogServers.

**End of a run.** After the last operation, the harness removes every cut,
replaces every killed worker node, and stops the loss of messages. The run
continues until the checks at the end of a run hold, for at most 20,000 steps.

### Runs with the pop

In these runs, the LogServers discard records. The tests have the name
`pop_`.

**List of the StorageServers.** The runs have ClusterControllers. The harness
records the StorageServers of the places 1 and 2 in the list of the
coordinated state. A run with 1 StorageServer has no pop. The StorageServer of
the place 3 is not in the list, so the LogServers can discard a record that it
has not stored.

**Copy.** A StorageServer of the place 3 that starts after a kill finds no
peer at its first question, and reads the log from the start. A LogServer
answers that it has discarded the first records, and the StorageServer then
copies from a peer.

**Kills.** The harness kills a StorageServer only if another StorageServer
runs with a version above 0 that is at or above the version of the first one.
The discarded records are lost when every StorageServer with them stops.

**Planted defect `pop_no_limit`.** The pop version is the highest version of a
StorageServer, and a LogServer discards the records without the limit of its
Known Committed Version.

### Runs with watches

In these runs, the workload has watches. The tests have the name `watch_`. See [Watches](client.md#watches).

**Operations.** 1 operation in 4 is a watch, in the place of a transaction. A
client creates a watch on one of 2 keys, which are not the keys of the
transactions. 2 clients in 3 set the key to a value of their own in the
transaction of the watch. The other clients read the key. No client clears a
key of a watch, and each client writes its own value, so the value of a key
never changes back. The client waits for the future. When the future is ready,
the client reads the key in a new transaction.

**Runs with faults.** In the runs with faults, a StorageServer answers
`timed_out` to a watch after 300 ms, a request of a watch has a time limit of
1,000 ms, and a client waits for its future for 3,000 ms.

**Runs without faults.** In the runs without faults, a StorageServer and a
request of a watch have no time limit. A future is then ready only after the
answer of a StorageServer that the value differs. The harness checks
`watch_fires` at the end of the run: the future of every watch is ready, if an
acknowledged transaction set the key of the watch at a commit version above
the version of the watch.

**Planted defect `watch_no_trigger`.** A StorageServer does not read the key
of a watch when it applies a record.

**Planted defect `watch_no_verify`.** The client does not read the key after
the answer of a StorageServer.

### Checks of the simulation

The runs with ClusterControllers have one more invariant after every step,
`one_leader`: no
two ClusterController processes are the leader of one term. The harness
checks at the end of each of these runs:

| Check | Statement |
|---|---|
| `leader` | The ClusterController of the coordinated state runs and is the leader |
| `stale_leader` | No other process is a leader |
| `epoch` | The leader has the current epoch of the coordinated state, and the Sequencer and the Proxy of the epoch run |
| `worker_db_info` | Each worker that runs has the information of the leader about the database |
| `watch_fires` | At the end of a run without a time limit of a watch, the future of a watch is ready if the key has changed. A run with clears of the keys of the watches compares the value of the watch with the value in the StorageServers. See `H3`, `H5` and `H6` in [VERIFIED.md](../VERIFIED.md) |
| `late_commit` | In a run with late watches, each of the 6 late clients has a committed transaction at the end of the run |

The harness checks these invariants after every step:

| Invariant | Statement |
|---|---|
| `durable` | An acknowledged LSN of an ended epoch is at or below the Recovery Version that ended the epoch. `Durable` of the model |
| `unique_versions` | No LSN is acknowledged in two epochs or to two clients. `UniqueVersions` of the model |
| `no_loss` | No recovery ends with a missing record |
| `body_available` | The body of every acknowledged record is on a LogServer of its epoch that runs, or the record is at or below the popped version of such a LogServer |
| `copied` | Every LogServer of a new epoch has the body of every acknowledged record above the previous epoch's end version and above the popped version of the LogServer |
| `popped_stored` | A StorageServer that runs has a version at or above the popped version of every LogServer that runs |
| `no_conflict` | No acknowledged transaction read a key that another acknowledged transaction wrote between the read version and the commit version of the first one |
| `read_version_order` | A read version is at or above the commit version of every transaction that was acknowledged before the client asked for it, in any epoch |
| `read_value` | A read of a key at a read version returns the write of the acknowledged transaction with the highest commit version at or below the read version, or a later write at or below the read version whose client received no answer |
| `storage_rollback` | When a StorageServer has a version of an epoch, it has no write between the end version of an earlier epoch and the first version of the epoch after that one |
| `replicas_agree` | Two StorageServers have the same writes for each key, for the versions that both have applied and that are above the oldest version of both |
| `select_agrees` | A `redwall:select/4` of a client returns the result of the match spec on the result of `get_range/3` at the same read version |
| `range_options_agree` | A `redwall:get_range/4` of a client with the options `reverse` and `limit` returns the rows of `get_range/3` at the same read version in the reverse order, the first rows, and the last rows. `redwall:get_key/2` returns the first key at or above the start of the range, and the last key below its end |
| `own_writes` | Before the commit, the reads of a transaction return its sets and its clears. After a failed commit, `on_error/2` leaves a transaction without a read version and without a mutation |
| `coordinators_agree` | In a run with a peace cluster, no two servers have two states of the coordinated state for one index of the log of peace |
| `watch_change` | In a run with watches, the read of a client after a ready future returns another value than the value of the watch |
| `watch_error` | In a run with watches, the future of a watch whose commit failed has the error of the commit, and the future of a watch whose commit succeeded has no error |
| `kcv_below_dv` | In each epoch, the KCV of every LogServer is at or below the DV of every LogServer |
| `chain` | In each LogServer, the previous LSN of each record is the LSN of the record before it |

Results of `make dst` on 2026-11-22:

| Test | Runs | Result |
|---|---|---|
| The same seed gives the same trace, the trace replays, and the audit of eta reports nothing | 20 seeds, 3 runs each | Pass |
| The same for the runs with ClusterControllers: without faults, with faults, and with cuts between ClusterController nodes | 18 seeds, 3 runs each | Pass |
| The same for the runs with a peace cluster: with faults, and with ClusterControllers and faults | 12 seeds, 3 runs each | Pass |
| No kills, no partitions, no lost or delayed messages | 200 seeds in 4 tests, 80 operations each, 399 StorageServers at the start of the runs | No violation. 8,883 acknowledged transactions, of which 2,289 with a read range, 1,100 with a clear of keys and 546 in a batch with another acknowledged transaction, 3,446 rejected for a conflict, 391 too old, 12,683 transactions with reads, of which 4,995 with direct reads on the node of a StorageServer and 2,517 by message only, 7,610 selects, 12 reads below the MVCC window of the StorageServer, 1,388 recoveries, 89 failed recoveries |
| Kills, partitions, lost and delayed messages | 500 seeds in 5 tests, 80 operations each, 999 StorageServers at the start of the runs | No violation. 3,934 acknowledged transactions, of which 839 with a read range, 497 with a clear of keys and 371 in a batch with another acknowledged transaction, 3,756 rejected for a conflict, 1,470 too old, 13,757 transactions with reads, of which 2,475 after the start of a new StorageServer, 237 while one of several StorageServers was not alive, 5,646 with direct reads on the node of a StorageServer and 2,781 by message only, 8,326 selects, 164 reads below the MVCC window of the StorageServer, 1,145 rollbacks of StorageServers, 3,666 recoveries, 1,397 failed recoveries, 1,641 kills, of which 210 of a StorageServer, 285 partitions |
| ClusterControllers, no kills, no partitions, no lost or delayed messages | 50 seeds in 1 test, 80 operations each | No violation, and each run ends with a leader and an epoch. 1,708 acknowledged transactions, 328 recoveries, 2 failed recoveries, 50 elections |
| ClusterControllers, kills of worker nodes, partitions, lost and delayed messages | 200 seeds in 2 tests, 80 operations each | No violation, and each run ends with a leader and an epoch. 1,267 acknowledged transactions, 1,256 recoveries, 165 failed recoveries, 541 kills of a worker node, of which 306 with a ClusterController process, 308 elections, 244 recoveries after the failure of a role, 368 rollbacks of StorageServers, 96 partitions |
| ClusterControllers, kills of worker nodes, cuts between nodes with a ClusterController process only, lost and delayed messages | 100 seeds in 1 test, 80 operations each | No violation, and each run ends with a leader and an epoch. 16 runs with two leaders at the same time, 172 elections, 2 epochs that the leader found superseded, 619 acknowledged transactions, 641 recoveries, 264 kills of a worker node, 30 cuts |
| Planted defect: the coordinated state accepts the proposal of a candidate for the ClusterController with any term | Seeds from 1, runs with cuts between ClusterController nodes | Found at seed 1, `one_leader`: two processes are the leader of term 1 |
| Planted defect: a ClusterController does not recruit after the failure of a role | Seeds from 1, runs with cuts between ClusterController nodes | Found at seed 10, `epoch`: the run ends with an epoch whose Sequencer or Proxy does not run |
| Planted defect: a ClusterController stays the leader when the coordinated state has another term | Seeds from 1, runs with cuts between ClusterController nodes | Found at seed 1, `stale_leader` |
| Planted defect: the Proxy answers after 2 of 3 LogServers | Seeds from 1 | Found at seed 1, `kcv_below_dv`. In 120 seeds the defect also violates `durable`, the counterexample of `RecoveryAckEarly` |
| Planted defect: a recovery copies no record | Seeds from 1 | Found at seed 1, `copied` |
| Planted defect: the coordinated state accepts any write | Seeds from 1 | Found at seed 3, `kcv_below_dv` |
| Planted defect: the Resolver admits every transaction | Seeds from 1 | Found at seed 1, `no_conflict` |
| Planted defect: the Resolver does not check the read ranges | Seeds from 1 | Found at seed 1, `no_conflict` |
| Planted defect: the Resolver does not check a transaction against the earlier transactions of its batch | Seeds from 1 | Found at seed 1, `no_conflict` between two transactions of one batch |
| Planted defect: the Resolver does not record the write ranges | Seeds from 1 | Found at seed 1, `no_conflict`: a transaction read a key that another transaction cleared in a range |
| Planted defect: the first commit version of an epoch is the Recovery Version plus 1 | Seeds from 1 | Found at seed 2, `no_conflict` |
| Planted defect: the process of an epoch does not raise its read version after a commit | Seeds from 1 | Found at seed 1, `read_version_order` |
| Planted defect: a Proxy gives a read version without the confirmation that its epoch is live | Seeds from 1 | Found at seed 1, `read_version_order` |
| Planted defect: the StorageServer keeps the writes above the end version of an epoch | Seeds from 1 | Found at seed 8, `storage_rollback` |
| Planted defect: the StorageServer answers a read below its oldest version | Seeds from 1 | Found at seed 3, `select_agrees`: a select and a read of one range differ, because the StorageServer removed versions between the two |
| Planted defect: the StorageServer does not apply a clear | Seeds from 1 | Found at seed 3, `read_value`: a read returned a value for a key that a later acknowledged transaction cleared |
| Planted defect: the second StorageServer of a run does not apply a clear | Seeds from 1, runs without faults | Found at seed 2, `replicas_agree`: the first StorageServer has a clear of a key at a version, and the second one has none |
| Planted defect: the StorageServer answers a read at a version that it has not applied | Seeds from 1 | Found at seed 1, `read_value`, on 2026-11-22. Since 2026-11-24, with the reads of `range_options_agree`, found at seed 5, `own_writes`: two reads of one transaction at one read version differ. The same seed passes without the defect |

Results of the 5 tests with the pop in a run of `make dst` on
2026-11-24. The 46 tests of that run pass in 219 s. The test
`pop_determinism_test_` was added after that run and passes in 18 s:

| Test | Runs | Result |
|---|---|---|
| Pop, no kills, no partitions, no lost or delayed messages | 30 seeds in 1 test, 80 operations each | No violation. 795 acknowledged transactions. 267 LogServers that ran at the end of a run had discarded records |
| Pop, kills of worker nodes and of StorageServers, partitions, lost and delayed messages | 100 seeds in 1 test | No violation, and each run ends with a leader and an epoch. 383 acknowledged transactions, 257 kills of a worker node, 23 kills of a StorageServer, 341 LogServers with discarded records |
| Pop, kills of StorageServers only | 60 seeds in 1 test | No violation. 1,577 acknowledged transactions, 150 kills of a StorageServer, 594 LogServers with discarded records, 139 copies from another StorageServer. A StorageServer received the answer `popped` above its version 25 times |
| The same seed gives the same trace, the trace replays, and the audit of eta reports nothing, for the runs with the pop | 12 seeds, 3 runs each | Pass |
| Planted defect `pop_no_limit` | Seeds from 1 | Found at seed 2, `epoch`: a recovery finds no LogServer with a record that it must copy, and the run ends without an epoch. The same seed passes without the defect |

Results of the 5 tests with watches in a run of `make dst` on
2026-11-24. The 52 tests of that run pass in 249 s:

| Test | Runs | Result |
|---|---|---|
| Watches, no kills, no partitions, no lost or delayed messages, no time limit of a watch | 60 seeds in 1 test, 80 operations each | No violation, and `watch_fires` holds at the end of each run. 1,087 committed watches, 902 ready futures, 894 reads after a ready future, 911 answers of a StorageServer that the value differs, 0 answers `timed_out` |
| Watches, kills, partitions, lost and delayed messages | 150 seeds in 1 test | No violation. 1,154 committed watches, 703 ready futures, 674 reads after a ready future, 1,253 futures with the error of a failed commit, 3,902 answers `timed_out` of a StorageServer, 271 rollbacks of a StorageServer |
| The same seed gives the same trace, the trace replays, and the audit of eta reports nothing, for the two kinds of runs with watches | 12 seeds, 3 runs each | Pass |
| Planted defect `watch_no_trigger` | Seeds from 1, runs without faults | Found at seed 1, `watch_fires`: 14 futures are not ready at the end of the run. The same seed passes without the defect |
| Planted defect `watch_no_verify` | Seeds from 1, runs with faults | Found at seed 2, `watch_change`: the read after a ready future returns the value of the watch. The same seed passes without the defect |

The tests without the name `watch_` have no watch, and their operations
are the operations of the runs before 2026-11-24.

Results of the 14 tests that were added on 2026-11-25, in a run of
`make dst` on that day. The 66 tests of that run pass in 332 s. The
operations of the 52 earlier tests are unchanged:

| Test | Runs | Result |
|---|---|---|
| Mixed keys, no faults | 40 seeds in 1 test | No violation. 1,513 acknowledged transactions. 655 transactions read the number key in the form `1` and 672 in the form `1.0`. 397 and 383 acknowledged transactions set the two forms. 309 rows of a range read had a key in another form than the form of the client |
| Mixed keys, faults | 70 seeds in 1 test | No violation. 392 acknowledged transactions, 28 kills of a StorageServer, 118 rollbacks of a StorageServer |
| Mixed keys, ClusterControllers, faults (added on 2026-11-26) | 40 seeds in 1 test | No violation. 154 acknowledged transactions, 87 kills of a worker node, 59 elected leaders |
| Mixed keys, the pop, kills of StorageServers (added on 2026-11-26) | 30 seeds in 1 test | No violation. 763 acknowledged transactions, 83 kills of a StorageServer, 68 copies from another StorageServer, 279 pops of a LogServer |
| Mixed keys, a peace cluster, faults (added on 2026-11-26) | 30 seeds in 1 test | No violation. 145 acknowledged transactions, 26 kills of a coordinator |
| Watches with clears, no faults, no time limit of a watch | 50 seeds in 1 test | No violation, and `watch_fires` holds at the end of each run. 883 committed watches. 265, 219 and 178 ready futures of the clients that set, read and cleared the key. The value of a key changed back 58 times |
| Watches with clears, faults | 70 seeds in 1 test | No violation. 555 committed watches. 93, 85 and 76 ready futures of the three kinds of clients. The value of a key changed back 43 times. 2,632 answers `timed_out` of a StorageServer |
| Late watches, ClusterControllers, faults | 50 seeds in 1 test | No violation. 200 late watches and 100 late changes, each change above the version of its watches. 200 late watches became ready. 131 kills of a worker node |
| Late watches, ClusterControllers, the pop, faults | 50 seeds in 1 test | No violation. 200 late watches, 100 late changes, 200 late watches became ready. 330 LogServers with discarded records |
| The same seed gives the same trace, the trace replays, and the audit of eta reports nothing | 12 seeds with mixed keys and 8 seeds with clears and late watches, 3 runs each | Pass |
| Planted defect `no_equal_keys`: the Resolver compares the keys and the bounds of its rows with `=:=` | Seeds from 1, mixed keys | Found at seed 1, `no_conflict`. Not found with the packed keys in 300 seeds with faults and 100 seeds without faults |
| Planted defect `no_push_order`: a LogServer stores a record whose previous record has not arrived | Seeds from 1, runs with faults | Found at seed 48, `chain`. Also found at seed 48 when every Proxy has a `batch_depth` of 1 |
| Planted defect `no_copy_rows`: a StorageServer stores no row of a copy | Seeds from 1, runs with faults | Found at seed 14, `own_writes`, at seed 15, `replicas_agree`, and at seed 27, `read_value` (2026-12-28) |
| Planted defect `watch_no_trigger` with clears | Seeds from 1, runs without faults | Found at seed 1, `watch_fires` |
| Planted defect `watch_no_verify` with clears | Seeds from 1, runs with faults | Found at seed 1, `watch_change` |
| Planted defect `watch_no_trigger` with late watches | Seeds from 1, with and without the pop | Found at seed 1 in both kinds of run, `watch_fires` of a late watch |

The mixed keys found one defect in a function that only the harness and
the unit tests call. `redwall_storage_ets:versions/1` lost the older
versions of a key that were stored under another form of the key. Seed 2
of the runs with mixed keys showed it as a violation of `replicas_agree`.

A run of `make dst` on 2026-11-23, with the invariant `own_writes`: the 32 tests pass in 130 s
without a violation. The test `controller_determinism_test_` was added
after that run and passes in 22 s. The checks of the client in that run:

| Check | No faults, 4 tests | Faults, 5 tests | ClusterControllers, 4 tests |
|---|---|---|---|
| Selects compared with `get_range/3`, each also with a limit | 5,884 | 6,356 | 4,672 |
| Transactions whose reads of their own writes were checked before the commit | 12,582 | 11,530 | 8,716 |
| Calls of `on_error/2` after a failed commit | 6,102 | 11,054 | 6,937 |

The process of an epoch has `batch_depth` 1 in 1 epoch of 2, and 3 in
the others.

1 LogServer in 2 has a `tail_bytes` of 1. Each of its answers to a
StorageServer has one record.

The StorageServer of the place 2 has the default limit for the removal
of older versions (`remove_changes` of 1,000). The other StorageServers
have a limit of 1, so versions wait for their removal.

On 2026-11-23, defects were planted in the source one at a time, to
check that the invariants of the client fail. The defects are not part
of the repository. Each one was found at seed 1 of the runs with faults:

| Planted defect | Invariant that failed |
|---|---|
| `select/5` returns a stored row of a key range that the transaction cleared | `own_writes` |
| `select/5` sends the limit to the StorageServer when the transaction has written a key of the range | `own_writes` |

### Results of 2026-12-25 with the disconnect

These results are from the network that loses a message only with its
connection. The 116 tests of `make dst` pass in 921 s, with 8 tests at the
same time. The tables of the sessions and of the owned keys are in the
sections below.

| Runs | Seeds | Acknowledged transactions | Disconnects | Disconnects that lost a message | Messages lost with a disconnect |
|---|---|---|---|---|---|
| Kills, partitions, disconnects and delayed messages | 500 | 2,949 | 1,171 | 121 | 185 |
| Disconnects as the only fault with delayed messages (`disconnects_test_`) | 100 | 1,989 | 1,229 | 128 | 206 |
| ClusterControllers and faults | 200 | 864 | 465 | 73 | 106 |
| ClusterControllers, and cuts between ClusterController nodes | 100 | 425 | 258 | 42 | 69 |
| The pop and faults | 100 | 415 | 243 | 38 | 55 |
| A peace cluster and faults | 200 | 1,136 | 453 | 25 | 35 |
| Watches and faults | 150 | 603 | 349 | 52 | 80 |
| Watches with clears, and faults | 140 | 590 | 298 | 38 | 56 |

- No run without a planted defect violated an invariant.
- In the runs without sessions, 3 of 4 disconnects are between the process
  of an epoch and a LogServer. In the runs with sessions, each connection
  of the selected node has the same chance.
- `disconnects_test_` has 160 operations in each run. 74 operations in 100
  write 1 or 2 keys without a read, and 8 in 100 are a disconnect.
- The planted defect `no_push_order` is found at seed 94 of the runs of
  `disconnects_test_`, by `chain`. The seeds 1 to 300 of the runs with every
  fault do not find it. The defect needs a lost record and a later record of
  the same epoch that arrives.

The first seeds that find the other planted defects can differ from the
tables above, because the disconnect changes the operations of a seed.

### Runs with preemption points

A step of eta runs a process until the process waits in a `receive`. A
callback of a StorageServer is therefore one step, and a direct read of a
client is one step. On the BEAM, a direct read can run between two ETS
calls of the StorageServer.

- `redwall_storage_ets` declares its calls of `ets` as preemption points,
  and `redwall_storage` its calls of `atomics`, with the attribute
  `-eta_preempt`.
- With the option `preempt` of `eta_run`, the seed decides at each of
  these calls whether the process yields. The option is 0.0 in every
  other run, and the attribute then has no effect.
- The harness reads the tables of a StorageServer between steps for
  `storage_rollback` and `replicas_agree`. It skips these two checks
  while a StorageServer waits at a preemption point
  (`eta_sched:preempted/1`), and performs them at a later check.

Results of 2026-12-26, with `preempt => 0.3`. Since 2026-12-12, eta makes a
call with a variable in the place of the function a preemption point, so
the step of a scan in `redwall_storage_ets`, `ets:Step`, is a preemption
point:

| Runs | Seeds | Preemption points | Yields | Transactions with direct reads | Checks of the tables: performed and skipped |
|---|---|---|---|---|---|
| ClusterControllers and faults | 80 | 120,313 | 35,954 | 703 | 3,374 and 21,000 |
| The pop and kills of StorageServers | 80 | 326,716 | 98,122 | 1,720 | 4,911 and 76,154 |

A third test runs 3 seeds 3 times each and replays the trace of each.

The planted defect `row_before_history` (`history_first => false` of the
StorageServer) changes the row of a key before it stores the older
version of the key. A direct read at a lower version between the two
writes does not find the older version.

| Runs with the planted defect | Result |
|---|---|
| The pop and kills of StorageServers, with `preempt => 0.3` | Found at seed 11, by `read_value` |
| The same seed without the option | No violation |
| Seeds 1 to 60 without the option | No violation |
| ClusterControllers and faults, with `preempt => 0.3`, seeds 1 to 300 (run on 2026-11-27, before the step of a scan was a preemption point) | No violation |

The planted defect `version_before_rows` (`rows_first => false` of the
StorageServer) publishes the version of a record before it writes the rows
of the record. A direct read between the two finds the version and does
not find the rows.

| Runs with the planted defect | Result |
|---|---|
| The pop and kills of StorageServers, with `preempt => 0.3` | Found at seed 8, by `read_value` |
| The same seed without the option | No violation |
| Seeds 1 to 60 without the option | No violation |

On 2026-11-27, 520 runs with preemption points did not find this defect.
At that time, a client asked the StorageServer for its handle with a
message in each transaction, and the answer came after the callback that
applied the record. A node now keeps the handle for every transaction. See
[Handles of the StorageServers](client.md#handles-of-the-storageservers).

One further defect was planted in the source and is not in the
repository: a read does not read the row of a key again after the table of
the older versions. No invariant failed in 120 runs with `preempt`. The
runs are of 2026-11-27, before the step of a scan was a preemption point.
The probable reason is that the read must be between the two writes of a
rollback of the same key.

### Runs with a peace cluster

In the runs above, the coordinated state is one `redwall_cstate_local`
process. The tests with the name `peace_` run a peace cluster of 3
servers in its place, under the scheduler and the network of eta.

**Compilation.** peace and `redwall_peace` are compiled with the parse
transform of eta in the `dst` profile ([rebar.config](../rebar.config)). The
harness raises `compiled_without_dst` if one of them is not.

**Servers.** Each server is on a simulated node of its own. The cluster has
majority quorums. Each server is a coordinator with the configuration of
[redwall_peace](../coordinators/redwall_peace/src/redwall_peace.erl): it keeps
its data in the write-ahead log of peace, on the simulated disk of eta.
[dst/redwall_dst_machine.erl](../dst/redwall_dst_machine.erl) is the machine
of the servers. It records the decided state for the invariants, and plants
the defects `no_cas` and `no_elect_cas`.

**Kills.** The harness kills the node of a coordinator, and in 1 kill
operation of 4 the node of every coordinator. A kill is also a crash of the
disk of the node: the node loses the data that was not synced. The next
`recover` operation starts each killed coordinator again, with its data.

**Partitions.** A partition can cut a server off, and can leave the cluster
without a majority until the next heal.

**Rate of the operations.** A step injects an operation with the probability
0.004 in the place of 0.015, because the heartbeats of peace add steps for
each unit of the virtual clock.

**Invariant.** The invariant `coordinators_agree` holds when no two servers
have two states of the coordinated state for one index of the log of peace.

Results of `make dst` on 2026-11-23. The 42 tests pass in 260 s:

| Test | Runs | Result |
|---|---|---|
| peace cluster, no faults | 50 seeds in 1 test, 80 operations each | No violation. 1,991 acknowledged transactions, 346 recoveries, 16 failed recoveries |
| peace cluster, kills, partitions, lost and delayed messages | 200 seeds in 2 tests | No violation. 866 acknowledged transactions, 1,261 recoveries, 735 failed recoveries, 180 kills of a coordinator, of which 30 times every coordinator, 160 starts of a killed coordinator |
| peace cluster, ClusterControllers, kills of worker nodes, partitions | 100 seeds in 1 test | No violation, and each run ends with a leader and an epoch. 270 acknowledged transactions, 375 recoveries, 134 elections, 96 kills of a coordinator, of which 20 times every coordinator |
| peace cluster, ClusterControllers, cuts between ClusterController nodes | 100 seeds in 1 test | No violation, and each run ends with a leader and an epoch. 274 acknowledged transactions, 176 elections, 94 kills of a coordinator, of which 20 times every coordinator |
| Planted defect `no_cas` in the machine of the peace cluster | Seeds from 1 | Found at seed 4, `replicas_agree`. The same seed passes without the defect |
| Planted defect `no_elect_cas` in the machine of the peace cluster | Seeds from 1 | Found at seed 1, `one_leader` |
| Planted defect: a coordinator never syncs its files | Seeds from 1, runs with ClusterControllers | Found at seed 11: the run ends without an epoch. The same seed passes without the defect. In 60 seeds, 10 runs ended without an epoch or without a leader. The coordinators synced 2 times, against 44,646 times without the defect |

The failed recoveries of the runs with a peace cluster were examined on
2026-11-23, in 100 seeds with faults, before the coordinators had a
disk:

| Reason of a failed recovery | Count | Cause |
|---|---|---|
| `count` | 252 | Another recovery raised the recovery count first. The harness starts recoveries at times that the seed selects, so recoveries overlap |
| `recovery_transaction` | 60 | The first commit of the new epoch found a LogServer that a later recovery had stopped, or a killed node |
| `locked`, `noproc`, `server_down`, `write_unknown` | 22 | A LogServer was stopped or killed, or a call to the peace cluster ended without an answer |
| `no_leader` | 0 | The peace cluster had a leader for every recovery |

- The same 100 seeds without the peace cluster and with the same rate
  of operations have 137 failures with the reason `count`. A call to
  the peace cluster takes several messages, each of which the network
  can delay, so two recoveries overlap more often. This cause was
  concluded from the counts and was not measured.
- Before this examination, the first recovery of a run failed in 99
  runs of 100 with `no_leader` or `noproc`, because the first operation
  starts the servers of the cluster and the first recovery at the same
  time. A recovery now waits until the first read of the cluster has
  succeeded. This wait is in the harness. In a deployment, the
  ClusterController recruits again after a failed recovery.

These limitations apply to the simulation.

**Invariant `coordinators_agree`.** The invariant `coordinators_agree` has not
failed in a run, also not with the planted defect of a coordinator that never
syncs. peace does not let a server that lost its data act as the member that
it was, so that defect costs the availability of the coordinated state, and
`check_final/2` finds it in the runs with ClusterControllers.

**Changes of the coordinators.** The runs of this section do not change or
replace a coordinator. See [Runs with changes of the
coordinators](#runs-with-changes-of-the-coordinators).

**Throughput.** A run with a peace cluster and faults acknowledges 4.3
transactions on average, against 5.0 without the cluster.

**Functions outside the simulation.** The application start (`redwall_sup`)
and `redwall:open/0` are not in the simulation. Example-based tests on one
node cover them. See [Example-based tests](#example-based-tests).
`redwall:transactional/2` is not in the simulation. A client calls
`on_error/2` after a failed commit, and does not run the transaction again.

**`batch_depth`.** No planted defect is specific to `batch_depth` above 1.

**End of a run.** Temporary processes of a worker and of a ClusterController
can run after the end of a run, until the tables of eta are deleted. They
write an error report.

### Runs with changes of the coordinators

The config `coordinator_changes => true` adds changes and replacements
of the coordinators to the runs with a peace cluster and
ClusterControllers. Every process reads the list of the coordinators from
the `persistent_term` of its simulated node, as a process of the
application does. [dst/redwall_dst.erl](../dst/redwall_dst.erl), "Runs
with changes of the coordinators", describes the workload.

**Operations.** 1 operation in 25 changes or replaces a coordinator, one at a
time. A change starts a new coordinator on a new node, and calls
`redwall_peace:change/3` with a list in which the new coordinator takes the
place of one member. The removed coordinator runs until a kill. A replacement
kills the node of a member and starts the member again in an empty directory,
then calls `redwall_peace:replace/3`.

**Configuration of the nodes.** After a change, the harness writes the new
list to the configuration of every node, which a new worker node reads.

**Wait after a change.** A change waits until every worker node that runs has
the list of the last change, as the operator rule in `redwall_peace` requires.
The statistic `coordinator_change_waits` counts the operations that waited.
Before 2026-12-19 the harness did not wait. Seed 8 of
`peace_second_cluster_test_` then made three changes before four worker nodes
read the coordinated state, and the list of those nodes had no member left
(`coordinators_learned`). This is the limitation of a change without a common
coordinator, not a defect of the change.

The checks at the end of a run are `coordinator_change_done`,
`coordinator_members`, `coordinator_list` and `coordinators_learned`,
with the checks of the runs with ClusterControllers.

The first version of the workload found a defect in
`redwall_peace` at seed 11:

1. `replace/2` returned `ok` for coordinator 1 when the leader,
   coordinator 3, had decided the final configuration.
2. Coordinators 1 and 2 had not applied the final configuration. A
   candidate that has not applied it needs a quorum of the old
   configuration.
3. The next operation replaced coordinator 3. The old configuration had
   then lost 2 of its 3 members, and no candidate won an election until
   the end of the run.

`change/2` and `replace/2` now wait until every coordinator of the list
has a commit index at or above the commit index of the leader that
answered. The planted defect `no_apply_wait` removes the wait from a
replacement. Seed 11 found it on 2026-12-18. After the forced election
of `form/1` on 2026-12-19, seed 67 finds it with `stale_leader`: at the
end of the run, the three coordinators run and each is a follower, and
the ClusterController of term 1 cannot read term 2 of the coordinated
state. Since the process of an epoch has a sampler (2026-12-22), no seed
from 1 to 267 finds the defect. Seed 268 finds it with `epoch`: the run
ends without an epoch. The same seed passes without the defect.

Results of `make dst` on 2026-12-19, with peace at commit `2cdddf0`. The 82 tests pass in 494 s.

| Test | Runs | Result |
|---|---|---|
| `peace_coordinator_changes_test_` | 100 seeds, 80 operations each | No violation, and each run ends with a leader and an epoch. 382 acknowledged transactions, 68 changes and 83 replacements of a coordinator, 6 changes that waited for the worker nodes, 98 kills of a coordinator, of which 16 times every coordinator, 181 kills of a worker node, 63 partitions, 424 recoveries, 145 elections |
| `peace_second_cluster_test_` | 50 seeds, with a second cluster | No violation. 140 acknowledged transactions of the first cluster, 32 changes and 46 replacements of a coordinator, 3 changes that waited for the worker nodes, 36 kills of a coordinator |
| Planted defect `no_list_write`: a change does not write the list to the coordinated state | Seeds from 1 | Found at seed 2, `coordinator_list` |
| Planted defect `fixed_coordinators`: the workers keep the first list of the coordinators | Seeds from 1 | Found at seed 1, `coordinators_learned` |
| Planted defect `no_apply_wait`: a replacement does not wait for the application of the configuration | Seeds from 81 | Found at seed 91 on 2026-12-29, `coordinator_change_done`: a replacement still runs at the end of the run. 2 of the seeds 1 to 900 find the defect: 91, and 544 with `epoch`. Seed 91 passes without the defect |


### Runs with two clusters

The config `second_cluster => true` adds a second cluster `b` to the
runs with ClusterControllers. [dst/redwall_dst.erl](../dst/redwall_dst.erl),
"Runs with two clusters", describes the runs.

**Nodes.** Each worker node has a worker of each cluster. Each worker node of
the class `stateless` has a StorageServer of cluster `b`, with the storage
engine `redwall_storage_test_engine`. The StorageServers of cluster `a` use
the engine `ets`. A kill of a worker node stops the roles of both clusters.

**Processes.** The processes of cluster `b` have the names of
`redwall_cluster`. A StorageServer of cluster `b` registers with the worker
and copies from the other StorageServers of that list, as a StorageServer of
the application does.

**Clients.** The clients of cluster `b` call `redwall:open(#{cluster => b})`
and increment a counter. Each transaction also writes a key of the workload of
cluster `a`.

The invariants of cluster `b` are `isolation`, `read_value` with the
reason `second_cluster_value`, and `b_serial`. The checks at the end of
a run are `b_live` and `b_counter`.

The first version of the check `b_counter` failed at seeds 2 and 26. The
final client read the counter before the commits of older clients, which
retried through the faults and committed later. The history of cluster
`b` in its LogServers was serializable. The final client now waits until
every other client of cluster `b` has ended.

On 2026-12-19 two more failures came from new schedules:

| Seed | Check | Cause | Change |
|---|---|---|---|
| 50 | `b_counter` | A client recorded itself only when it first ran. The final client ran before the client of the last operation, and did not wait for it | The harness records each client of cluster `b` when it starts the client |
| 30, 40 | `b_live` | At seed 30, the simulation dropped the first record of epoch 2 to one LogServer. That LogServer stayed at the Recovery Version, and the Proxy waited for it without a time limit. Seed 40 had the same symptom and was not traced | The Proxy stops when a LogServer has not answered a record in `push_timeout_ms`. See [transactions.md](transactions.md) |

Results of `make dst` on 2026-12-19:

| Test | Runs | Result |
|---|---|---|
| `second_cluster_test_` | 100 seeds, 80 operations each | No violation, and each run ends with a leader and an epoch of the first cluster and a final transaction of the second cluster. 357 acknowledged transactions of the first cluster, 513 acknowledged increments of the second cluster, 0 failed final transactions, 234 kills of a worker node, 127 kills of a ClusterController, 60 partitions |
| `peace_second_cluster_test_` | 50 seeds, with a peace cluster and changes of the coordinators of the first cluster | No violation. 287 acknowledged increments of the second cluster, 95 kills of a worker node |
| Planted defect `wrong_cluster`: the clients of the second cluster open the Proxy and the StorageServers of the first cluster | Seeds from 1 | Found at seed 1, `b_serial`, and at seed 3, `isolation` |


### Runs with sessions

The config `sessions => true` gives each worker a session, in runs with
ClusterControllers and the pop. [dst/redwall_dst.erl](../dst/redwall_dst.erl),
"Runs with sessions", describes the runs:

- A worker reads the coordinated state every 50 ms. `timeout_ms` is 200
  and `grace_ms` is 500, in milliseconds of the virtual clock.
- An audit reads the open sessions in one transaction.
- The operation `session_cut` cuts a worker node off from every node with
  a ClusterController process. The worker runs, and its registrations do
  not reach the leader.
- After the last operation, the harness starts one audit every 300 ms.

The invariants of these runs after every step:

| Invariant | Statement |
|---|---|
| `session_lease` | No worker has a lease that lasts for a session whose end a leader has reported |
| `session_unique` | No two workers that run have a lease that lasts for one session, and no two transactions open one session |
| `session_ended_open` | No session is open in an audit after a leader has reported the end of the session |

The check at the end of a run is `session_final`: an audit has
succeeded, the lease of each worker that runs lasts, and the open
sessions are the sessions of the workers that run.

The first runs used a `timeout_ms` of 1000 and a `grace_ms` of 2500. A
run without faults lasts about 1 s of the virtual clock, so no
session ended before the last operation, and no seed found the planted
defect `session_long_lease`. The runs now use the shorter times and the
operation `session_cut`.

Results of `make dst` on 2026-12-25. The 116 tests of that run pass in
921 s, with 8 tests at the same time:

| Test | Runs | Result |
|---|---|---|
| `sessions_calm_test_` | 30 seeds, no faults | No violation. 240 sessions opened, 0 ended. 131 audits. The mean length of a run is 841 ms |
| `sessions_cuts_1_test_`, `sessions_cuts_2_test_` | 100 seeds, cuts of a worker node only | No violation. 594 cuts. 876 sessions opened, and the leaders reported the end of 93. 476 audits. The mean length of a run is 1,816 ms |
| `sessions_faults_1_test_`, `sessions_faults_2_test_` | 100 seeds, every fault | No violation. 245 kills of a worker node, 60 partitions, 204 disconnects, 231 cuts. 842 sessions opened, 59 reported ends, 288 audits. The mean length of a run is 661 ms |
| `sessions_partitions_test_` | 50 seeds, kills, and partitions between ClusterController nodes | No violation. 19 runs with two leaders at the same time. 415 sessions opened, 23 reported ends, 143 audits |
| `sessions_determinism_test_` | 16 seeds, 3 runs each, of which 4 with owned keys and 4 with ends of sessions | Pass |
| Planted defect `session_long_lease`: the lease of a worker lasts 3000 ms | Seeds from 1, cuts only | Found at seed 4, `session_lease` |
| Planted defect `session_no_fence`: the transaction of a ClusterController does not compare the terms, and a leader does not step down | Seeds from 1, partitions between ClusterController nodes | Found at seed 3, `session_lease` |
| Planted defect `session_no_end`: a leader ends no session | Seeds from 1, every fault | Found at seed 1, `session_final` |

In each of the 3 tests, the run of the same seed without the defect
passes.

Limits of these runs:

- One virtual clock serves every node.
- No process subscribes to the events of a session.
- No run resets the database.
- `session_lease` uses the reports of the leaders. A leader that stops
  after the commit of a transaction and before its report leaves an end
  without a report.

The model `formal/Session.tla` covers two of these cases within its
bounds: clocks that differ by at most 1, and a transaction of a leader
whose process stops after the commit. Trace validation checks
the 280 runs, and 100 of the runs with ends of sessions, against the model. See "Trace validation" below, and
[formal/README.md](../formal/README.md), "Contents of Session.tla".

### Runs with ends of sessions

The config `closes => true` adds calls of `redwall_session:close/2` to the
runs with sessions. 1 operation in 25 is such a call: a client on a node with
a worker calls the function with a `Timeout` of 2,000. The client then checks
the result `ok`:

- The worker has no lease that lasts.
- The session is not open in a transaction that starts after the result.
  The client starts the transaction again after an error, at most 20 times.

A violation has the name `session_closed`. The invariants of the runs with
sessions also apply. The check `session_final` has one more condition: a
worker that ends its session has received the answer, and has no open session.

Results of `make dst` on 2026-12-25:

| Test | Runs | Result |
|---|---|---|
| `closes_calm_test_` (run on 2026-12-28) | 30 seeds, no faults | No violation. Each of the 98 calls returned `ok`, and 96 of them returned within 500 ms, which is the `grace_ms`. 64 checks in a transaction. 216 sessions opened, 55 reported ends |
| `closes_cuts_1_test_`, `closes_cuts_2_test_` | 100 seeds, cuts of a worker node only | No violation. 315 calls returned `ok`, 300 of them within 500 ms. 246 checks in a transaction. 812 sessions opened, 288 reported ends |
| `closes_faults_1_test_`, `closes_faults_2_test_` | 100 seeds, every fault | No violation. 288 calls returned `ok`, 287 of them within 500 ms. No call had another result. 34 checks in a transaction. 654 sessions opened, 85 reported ends, 232 kills of a worker node |
| Planted defect `session_close_held`: a worker that ends its session keeps its lease | Seeds from 1, cuts only | Found at seed 2, `session_lease` |
| Planted defect `session_close_answer`: a worker that ends its session accepts an answer with a session | Seeds from 1, cuts only | Found at seed 25, `session_lease` |
| Planted defect `session_close_early`: a leader answers the request at the start of its transaction | Seeds from 1, cuts only | Found at seed 2, `session_closed` |

A call can take longer than the `grace_ms` in a run without faults. A recovery
at the start of the run can lose the result of the transaction of the leader,
and the leader then runs the transaction again. In 720 seeds without faults, 34
of 2,236 calls took longer than 500 ms, and no call failed. Without the change
of 2026-12-28, the number was 32 of 2,236. `closes_calm_test_` requires that at
least 90% of the calls return before the `grace_ms`.

A call can return `ok` without a check in a transaction: the worker had no
session, or each transaction of the client ended with an error.

No run has both calls of `redwall_session:close/2` and owned keys.

### Runs with owned keys

The config `owned => true` adds owned keys to the runs with sessions.
[dst/redwall_dst.erl](../dst/redwall_dst.erl), "Runs with owned keys",
describes the runs:

- A client on a worker node sets or clears 2 to 5 of 24 owned keys in one
  transaction.
- While a leader has a session in its list for the cleanup, 1 operation in
  2 takes owned keys of that session for another session, and 3 operations
  in 10 kill the node of the leader.
- One transaction of the cleanup clears at most 1 or 2 owned keys.
- An audit also reads the owned keys, the ownership rows and the end
  records.
- After the last operation, a client sets owned keys of a session that has
  ended.

| Invariant | Statement |
|---|---|
| `owned_rows` | Each owned key has the ownership row of its owner, and each ownership row names a key of its session |
| `owned_abandoned` | Each session with an ownership row is open or has an end record |
| `owned_kept` | The database has the last acknowledged value of an owned key, if the session of the set is open and no other client can have changed the key after the set |

The check at the end of a run is `owned_final`: no end record remains, and
the owner of each owned key is open.

Results of `make dst` on 2026-12-25:

| Test | Runs | Result |
|---|---|---|
| `owned_cuts_1_test_`, `owned_cuts_2_test_` | 100 seeds, cuts of a worker node and kills of a leader during a cleanup | No violation. 35 kills of a leader. 2,666 acknowledged transactions with owned keys, 15 owned keys taken from a session that was not open, 93 transactions that the Resolver rejected, 65 with the error `session_ended`. 303 transactions of the cleanup, 233 ownership rows cleared, 9 sessions with a cleanup by two leaders, 797 audits |
| `owned_faults_1_test_`, `owned_faults_2_test_` | 50 seeds, every fault | No violation. 220 kills of a worker node. 149 acknowledged transactions with owned keys, 125 transactions of the cleanup, 21 ownership rows cleared, 271 audits. No owned key taken from an ended session, and no cleanup by two leaders |
| Planted defect `owned_no_end_record`: the end of a session writes no end record | Seeds from 1, cuts and kills of a leader | Found at seed 1, `owned_abandoned` |
| Planted defect `owned_no_check`: a client does not read the key of the session | Seeds from 1, cuts and kills of a leader | Found at seed 1, `owned_abandoned` |
| Planted defect `owned_keep_row`: a client keeps the ownership row of the earlier owner | Seeds from 1, cuts and kills of a leader | Found at seed 1, `owned_rows` |
| Planted defect `owned_clear_record`: each transaction of the cleanup clears the end record | Seeds from 1, cuts and kills of a leader | Found at seed 1, `owned_abandoned` |
| Planted defect `owned_clear_foreign`: `owned_keep_row`, and the cleanup does not compare the owner of a key | Seeds from 1, cuts and kills of a leader | Found at seed 6, `owned_kept` |
| Planted defect `owned_no_cleanup`: a leader performs no cleanup | Seeds from 1, cuts and kills of a leader | Found at seed 1, `owned_final` |

Limits of these runs:

- No client changes an owned key without the functions of
  `redwall_session`.
- Trace validation does not cover the owned keys, the ownership rows, the
  end records or the cleanup.
- No run has a batch of more than 2 owned keys.

### Runs with a limit of the commit rate

The config `rate => true` makes the lag of the StorageServers limit the
commits. See [commit-rate.md](commit-rate.md). A run has 160 operations,
and 7 operations in 10 are transactions that write 1 or 2 keys without a
read.

| Setting | Value |
|---|---|
| Storage engine | `redwall_dst_slow_engine`, which waits for 40 ms before it writes a record |
| Target and spring of the lag | 60 ms and 30 ms |
| Time between two samples | 20 ms |
| Lowest rate | 10 mutations per second |
| Highest wait of a transaction | 300 ms |

The runs have two checks in addition to the invariants of every run:

| Check | Content |
|---|---|
| `rejected_not_in_log` | No LogServer that runs has a write of a rejected transaction |
| `commit_answered` | In a run without faults, a Proxy that runs answers each commit within 5,000 ms |

Results of 2026-12-22:

| Test | Runs | Result |
|---|---|---|
| `rate_calm_test_` | 60 seeds without faults | No violation. 5,652 acknowledged transactions, 839 delayed transactions and 950 transactions with `process_behind` |
| `rate_faults_test_` | 100 seeds with faults | No violation. 2,804 acknowledged transactions, 76 delayed transactions and 301 transactions with `process_behind` |
| Planted defect `rate_commit`: the Proxy commits a transaction that it rejects | Seeds from 1 | Found at seed 4, `rejected_not_in_log` |
| Planted defect `rate_lose`: the Proxy loses a waiting transaction | Seeds from 1 | Found at seed 4, `commit_answered` |

The number of delayed transactions is a lower bound. The harness reads the
number at each check, and does not count the delays between the last check
and a kill of the process.

### Copies of the log and widening

Every LogServer of an epoch stores every record since 2026-12-29. The harness
kills up to 2 of 3 LogServers of an epoch in every kind of run with kills of
LogServers. This change also changed the schedule of each seed. The tables of
other sections with an earlier date have the counts and the seeds of the runs
before the change. [VERIFIED.md](../VERIFIED.md) has the counts after the change.
Results of a run of `make dst` on 2026-12-29:

| Test | Runs | Result |
|---|---|---|
| 3 worker nodes, a `min_workers` of 1 and faults (`three_workers_test_`) | 100 seeds in 1 test, 80 operations each | No violation, and each run ends with LogServers on as many nodes as the workers allow. 40 widenings, 38 epochs with 2 killed LogServers |
| ClusterControllers and faults (`controller_faults_`) | 200 seeds in 2 tests, 80 operations each | No violation. 817 acknowledged transactions, 1,259 recoveries, 531 kills of a worker node, 90 epochs with 2 killed LogServers |
| Every test of `make dst` | 119 tests | 945 epochs with 2 killed LogServers |
| Planted defect `no_widening`: a ClusterController does not widen an epoch | Seeds from 1, runs with 3 worker nodes | Found at seed 2, `log_copies` |

The model `Recovery.tla` has one number of LogServers for all epochs. The
simulation covers a recovery from an epoch with 1 or 2 LogServers to an epoch
with 3 LogServers.

### Runs with a read version batcher

With the config `version_batcher => true`, the clients of a node ask for
their read versions through one read version batcher on the node
([transactions.md](transactions.md#read-version-batcher)). The process has a
`depth` of 1 to 4, from the seed of the run. The clients ask with
`redwall:get_read_version/1`. With faults, 1 operation in 50 kills the process
of a node, and the next client of the node starts another one.

The runs have 160 operations. Operations start more often than in the other
runs, so that several clients of a node ask at the same time. The runs have no
invariant of their own: `read_version_order` checks each read version.

Results of 2026-12-27:

| Test | Runs | Result |
|---|---|---|
| `batcher_calm_test_` | 60 seeds without faults | No violation. 1,184 acknowledged transactions, 242 recoveries, and 8,549 read versions in 7,603 requests to a Proxy |
| `batcher_faults_test_` | 100 seeds with faults | No violation. 936 acknowledged transactions, 1,016 recoveries, 287 kills of a read version batcher, and 6,632 read versions in 6,425 requests to a Proxy |
| `batcher_determinism_test_` | 6 seeds with faults, 3 runs each | Pass |
| Planted defect `late_read_version`: the answer to a request also goes to the clients that asked after the process sent the request | Seeds from 1, runs without faults | Found at seed 12, `read_version_order`. The same seed passes without the defect |

The numbers of read versions and requests are lower bounds. The harness reads
them after each step, and not at a kill of the process.

The simulation of `layers/redwall_registry` starts its clusters with
`redwall:start_cluster/2`, so its runs have the read version batcher under the
supervisor of the cluster.

### Wider sweep of 2026-12-14

A sweep outside `make dst` ran each test without a planted defect with 10
times the seeds of the test, from seed 1001. Each run ran with the options
of its test. A run passed when its outcome was `ok` and the audit of eta
reported nothing. The sweep used eta at commit `0639c52` and peace at
commit `88f1d18`, compiled with `DST`.

| Kind of run | Runs |
|---|---|
| No faults | 2,000 |
| Kills, partitions, lost and delayed messages | 5,000 |
| ClusterControllers: no faults, faults, and cuts between ClusterController nodes | 500, 2,000 and 1,000 |
| The pop: no faults, faults, and kills of StorageServers only | 300, 1,000 and 600 |
| Watches: no faults, and faults | 600 and 1,500 |
| Watches with clears: no faults, and faults | 500 and 700 |
| Late watches: without the pop, and with the pop | 500 and 500 |
| Mixed keys: no faults, faults, ClusterControllers with faults, the pop with kills of StorageServers, and a peace cluster with faults | 400, 700, 400, 300 and 300 |
| A peace cluster: no faults, faults, ClusterControllers with faults, and cuts between ClusterController nodes | 500, 2,000, 1,000 and 1,000 |
| Preemption points: ClusterControllers with faults, and the pop with kills of StorageServers | 800 and 800 |
| Total | 24,900 |

Results:

| Version of `redwall_cluster_controller` | Failed runs | Time |
|---|---|---|
| Before the change of `recovered/3` | 3: seed 1802 of ClusterControllers with faults, seed 1802 of cuts between ClusterController nodes, and seed 1091 of the pop with faults | 2,583 s for 18 kinds of run with 8 nodes, and 809 s for the other 7 kinds with 7 nodes |
| After the change of `recovered/3` | 0 | 3,251 s with 8 nodes |

The 3 failed runs violated `epoch` with the reason `role_down` (`E3`). The
Proxy of the current epoch had stopped, and the leader did not recruit
again. The runs failed in the same way with 200,000 steps after the last
operation instead of 20,000.

The cause was an order of messages:

1. The recruiter of the attempt received the result of the recovery from
   the Proxy.
2. The Proxy stopped.
3. The `'DOWN'` message of the Proxy reached the leader before the
   message `recovered` of the recruiter. The recovery had not ended, so
   `generation_process_down/4` removed the monitor of the Proxy and
   waited for the recruiter.
4. `recovered/3` made the stopped Proxy the Proxy of the epoch, without a
   monitor.

`recovered/3` now checks that the Proxy is among the monitored roles. If
the Proxy is not, the leader handles the recovery as a failure of the
Proxy, and recruits again. `recovered_proxy_down_test_` runs the 3 seeds.

### Nightly sweep

The workflow [nightly.yml](../.github/workflows/nightly.yml) runs
[dst/sweep.sh](../dst/sweep.sh) each night on 4 runners, for 180 minutes on
each runner. Each night uses seeds that no earlier night used. A manual start
of the workflow can set the time and select one workload.

The sweep has 54 workloads without a planted defect: 43 of `make dst`, 7 of
`make etx-dst` and 4 of `make registry-dst`. `workloads/0` in
[dst/redwall_dst_sweep.erl](../dst/redwall_dst_sweep.erl) lists them. A new
workload of a suite is added to that list by hand.

The sweep checks the invariants, the checks at the end of a run and the audit
of eta for each run. It does not check the limits of the statistics over many
runs. It does not run Porcupine or the trace validation.

A run is unreliable if the audit of eta rejects it and no invariant was
violated. The sweep then runs the seed again, and discards the unreliable run
if the second run passes.

The script [report_sweep.py](../.github/report_sweep.py) reports the failures
in issues with the label `nightly`. Failures with the same workload and the
same check belong to one issue. A later failure adds a comment to the open
issue. Each issue has a second label:

| Label | Meaning |
|---|---|
| `nightly: safety` | An invariant was violated |
| `nightly: convergence` | A check of the end of a run did not hold within the step limit |
| `nightly: broken` | A run had no usable result, or the sweep did not complete |

An issue has the seeds, the commits of redwall, eta and peace, the start of the
result and the command that repeats the run:

```
dst/sweep.sh -w WORKLOAD -s SEED
```

The workloads `planted_no_check` and `planted_no_cleanup` have a planted defect,
and run only by name. They show that the sweep and the report can fail.

An Erlang node runs at most 5 seeds, and the order of the pids depends on the
earlier runs of the node. A failure that a run of one seed does not repeat can
occur again in a run of the 5 seeds of the node. The first of them is in the
name of the log file of the run:

```
dst/sweep.sh -w WORKLOAD -s FIRST -n 5
```

GitHub disables the schedule of a public repository after 60 days without
activity in the repository.

#### Failures of 2026-12-27

The first scheduled sweep had 6 failures in 82,786 runs.

**`idle_convergence` in `etx_alone_idle`, 5 seeds.** A node that started on a
cluster without commits was current after 8 to 10 seconds of the virtual clock.
The bound is 5 seconds. After a recovery, a StorageServer that had not read the
end of the ended epoch offered a copy at its Known Committed Version, which was
below the end version of that epoch. The records between the two versions were
on no LogServer that ran. The new StorageServer asked for a later copy only at
the second tenth interval, after 5 to 10 seconds. It now asks at the next
interval if no LogServer of the ended epoch can send a record. No data was lost.
The 5 seeds pass with the change. The unit test `copy_without_logs` in
`test/redwall_storage_tests.erl` fails without it.

**An exception in `etx_full_restart`, seed 275279.** This was a defect of the
harness. `node_state/1` of `etx_dst` did not handle the result of
`etx_cluster:storage/1` on a node whose StorageServer has not started. The seed
alone passed. The 5 seeds from 275275 on repeated the exception before the
change and pass with it.

A sweep of `etx_alone_idle` on the seeds from 400000 on had 2 failures in 1,451
runs without the changes, one of each kind, and no failure in 1,500 runs with
them.

#### Failures of 2026-12-28

The sweep had 3 failures of `session_final`: `closes_faults` at seed 325440, and
`sessions_faults` and `sessions_partitions` at seed 375125. One defect of the
StorageServer caused the 3 failures.

A StorageServer read an ended epoch up to its end version from the LogServers
of that epoch. A record above the previous epoch's end version can be on one of
these LogServers only. After a stop of that LogServer, every StorageServer that
needed the record waited permanently, although the recovery had copied the
record to the LogServers of the next epoch. No read at a later version
completed, so no transaction for the sessions committed. No data was lost. The
3 runs also failed with a limit of 200,000 steps after the last operation.

The StorageServer now continues with the next epoch when its version is at or
above the previous epoch's end version. See
[The StorageServer](storage-server.md), "The end of an epoch". The 3 seeds pass
with the change. The unit test `copied_by_recovery` in
`test/redwall_storage_tests.erl` fails without it. `Recovery.tla` has the new
rule and the invariant `StorageNotStuck`, which the config
`RecoveryFollowAtEnd` violates with the earlier rule.

A sweep on the seeds from 700001 on had no failure with the change: 868 runs of
`sessions_faults`, 879 of `sessions_partitions`, 660 of `closes_faults`, 297 of
`etx_alone_idle`, and 2,593 of all 53 workloads from seed 710001 on.

The change has an effect on the planted defect `no_epoch_end` of `make etx-dst`.
With the new rule, a StorageServer leaves an ended epoch at the version of the
copy, and no seed from 1 to 60 found the defect. The planted defect now also
disables the new rule (`follow_at_pev => false`), and seed 1 finds it.

### StorageServer that did not send its requests again

A StorageServer that read an ended epoch and applied no record in 10 intervals
asked its peers at each tenth interval, and did not send its requests to the
LogServers again. If the connection to the LogServers then ended, and no peer
had a later copy, the StorageServer stayed behind after the nodes were connected
again. A reading of the code found this on 2026-12-27. The StorageServer now
sends the requests again at each tenth interval. The test
`lost_connection_test_` in `test/redwall_nodes_tests.erl` repeats the case with
two Erlang nodes, and fails without the change.

### Trace validation

`make trace` checks with TLC that each of 220 simulation runs is a
behaviour of `formal/Recovery.tla`, for the logging protocol, the
recovery, the read versions and the StorageServer. [formal/README.md](../formal/README.md), "Trace validation",
has the method, the results and the limitations.

`make trace` also checks that each of 380 simulation runs with
sessions is a behaviour of `formal/Session.tla`, and that TLC rejects
the traces of 5 planted defects of the sessions. The trace does not
have the read of a client, and a run has one virtual clock.
[formal/README.md](../formal/README.md), "Trace validation of
Session.tla", has the method, the results and the limitations.

### Strict serializability with Porcupine

`make porcupine` checks the client histories of simulation runs with
[Porcupine](https://github.com/anishathalye/porcupine). The check is
independent of the invariants of the harness: it uses only what the
clients observed, and the checker shares no code with redwall.

| Part | File |
|---|---|
| The record of a client | `redwall_dst_client:transaction/5` writes one row for each transaction. |
| The export of a history as JSON | [dst/redwall_dst_history.erl](../dst/redwall_dst_history.erl) |
| The model and the checker | [dst/porcupine/main.go](../dst/porcupine/main.go) |
| The tests | [dst/redwall_dst_porcupine_tests.erl](../dst/redwall_dst_porcupine_tests.erl) |

One operation of the model is one transaction. The state is the value of
each of the 4 keys. A transaction of the client `C` sets a key to the
value `{client, C}`, so each value is written at most once.

Results of 2026-12-29. The 18 tests pass in 73 s with 8 nodes. If Porcupine
has no verdict for a history after 60 seconds, the test repeats the check
with a limit of 1,200 seconds.

| Runs | Seeds | Operations | Verdict |
|---|---|---|---|
| No faults | 40 | 2,677 | ok |
| Faults | 100 | 2,644 | ok |
| ClusterControllers and faults | 40 | 1,021 | ok |
| The pop and kills of StorageServers | 30 | 1,769 | ok |
| Mixed keys and faults | 40 | 991 | ok |
| A peace cluster and faults | 40 | 882 | ok |
| Watches and faults | 40 | 636 | ok |
| Mixed keys, the pop and kills of StorageServers | 30 | 1,776 | ok |
| A limit of the commit rate and faults, with 80 operations in each run | 40 | 962 | ok |

On 2026-12-22, the Proxy rejected 112 transactions with `process_behind` in
the runs with a limit of the commit rate. A run with 160 operations has more
transactions at the same time, and Porcupine had no verdict for one
history after 60 seconds.

| Planted defect | First seed that Porcupine rejects | Invariants of the simulation at that seed |
|---|---|---|
| `no_check` | 1 | violation |
| `no_range_check` | 9 | violation |
| `no_batch_check` | 1 | violation |
| `no_write_range` | 12 | violation |
| `no_equal_keys`, with mixed keys | 1 | violation |
| `no_confirm` | 6 | violation |
| `no_report` | 1 | violation |
| `no_clear` | 4 | violation |
| `no_copy_rows` | 3 | violation |

The harness copies the history before eta releases the processes of the
run. A run with a history continues after a violation of an invariant, so
that a client records what it observed. The outcome of the run is the first
violation.

Before 2026-12-22 the harness ended the run at the violation, and copied the
history after the release. A client could write one more row in that time, so
two histories of one seed could differ. In 8 runs of each of 80 seeds, the
histories of 3 seeds differed before the change, and of no seed after it.
Porcupine rejected `no_confirm` first at seed 58 before the change.

Limitations of this check:

- Porcupine rejected no history with `no_rollback` in 300 seeds, and none
  with `no_copy` in 120 seeds. A client that read the
  value of a transaction without a known result makes that transaction
  committed in the model.
- A transaction without a known result is in the model only if a client
  read its value or if it cleared a key. `dst/porcupine/main.go` states
  why this loses nothing. With every such transaction in the model, the
  check of one history with 23 of them did not end in 17 minutes of
  processor time.
- The transactions of the watches are in no history.

`make dst` runs each test in an Erlang node of its own, with several
nodes at the same time ([dst/run.sh](../dst/run.sh)). The runs without faults
are 4 tests of 50 seeds, and the runs with faults are 5 tests of 100
seeds. `dst/run.sh` prints the sums of the statistics of these tests.

`dst/run.sh` also runs the other suites with simulated runs. Each suite
tests a copy of the compiled code, so several suites can run at the same
time, and the source can change while they run.

`dst/run.sh -p 2/4` runs the second of 4 parts of a suite. The script sorts
the names of the tests and gives them to the parts in turn, so each test is in
exactly one part. GitHub Actions runs the simulation in 4 parts, with one
runner for each part. Each part prints the sums of the statistics of its own
tests.

| Command | Suite |
|---|---|
| `make quick` | About 1 seed in 10 of each simulation test without a planted defect. The tests assert the invariants, and not the limits of the statistics. The command does not find a defect that needs one of the other seeds |
| `make dst` | The simulation |
| `make porcupine` | The check of strict serializability |
| `make trace` | The trace validation |

A step of a simulated run has a limit of 30 s of real time (`step_timeout`).
The default of eta is 1 s. eta ends a step above the limit, and the audit then
rejects the run. The audit rejected runs in 3 jobs on GitHub Actions, and no
invariant was violated. Every rejected run had a peace cluster, whose
coordinators write real files.

| Date | Limit | Rejected runs | Cause |
|---|---|---|---|
| 2026-12-22 | 1 s | 1 | Not known. One of the two causes below |
| 2026-12-22 | 30 s | 1 | Probably a defect of eta: eta ended a step after 5 ms when the process had the status `suspended` ([eta issue 41](https://github.com/jessestimpson/eta/issues/41)). The commit of eta in `rebar.config` contains the correction |
| 2026-12-23 | 1 s | 6 | Steps longer than 1 s. Four tests in four Erlang nodes reached the limit within 60 ms, and two tests reached it 9 s later. The probable cause is a file operation that blocked |

A file operation that blocks for 1.5 s was added to one run. With a limit of
1 s, the audit rejected the run. With a limit of 30 s, the audit accepted the
run, and the trace was the trace of the run without the block.

| Command | Nodes at the same time | Time |
|---|---|---|
| `make dst-serial` | 1 | 10 min 38 s |
| `make dst` | 8 | 3 min 32 s and 3 min 47 s in 2 runs with one StorageServer and one registry. 7 min 7 s in 1 run with 1 to 3 StorageServers and a registry on each simulated node. 3 min 4 s in 1 run after the change of a run from 150 operations to 80. 3 min 3 s in 1 run with the 8 tests with ClusterControllers, 33 tests in total. 2 min 23 s in 1 run with one process for each epoch. 2 min 1 s in 1 run of 32 tests without the registry. 3 min 3 s in 1 run of 41 tests, with the 8 tests with a peace cluster. 4 min 20 s in 1 run of 42 tests, with the coordinators on the simulated disk |
| `dst/run.sh -j 5` | 5 | 4 min 6 s |

The machine has 4 performance cores and 6 efficiency cores. The
commands run the same seeds, and the sums of the statistics are equal.
With 8 nodes, the tests use 2.2 times the processor time of the serial
command, because one test takes longer while other nodes run.

A run has about 5,000 steps and takes about 0.65 s in a node alone. About
30% of that time, the node uses no processor. The invariant checks of the
harness take less than 1% of the time.

## Unit tests

The unit tests are of two kinds, in the terms of the
[verified_md](https://github.com/jessestimpson/verified_md) convention.

| Kind | Tests | Supports an entry of VERIFIED.md |
|---|---|---|
| Generated | `random_test`, `random_window_test`, `random_backlog_test` and `random_batch_test` in `test/redwall_resolver_tests.erl`. `select_random`, `range_options_random` and `futures_random` in `test/redwall_tests.erl`. `random_test` in `test/redwall_version_batcher_tests.erl`. | Yes: `T3`, `C1`, `C2`, `C5`, `X2` and `X4`, with the method `GEN` |
| Generated | `removal_model_test_` in `test/redwall_storage_tests.erl`: 40 seeds of 300 random steps on the tables of a StorageServer | No. No entry names this test, and `test/mutations.sh` has no mutation for it |
| Example-based | Every other test in `test/`, and every test in `coordinators/` | No |

`make mutations` shows that each test of the method `GEN` can fail.
[test/mutations.sh](../test/mutations.sh) changes one place of the source in
a copy of the repository, and the test must fail with the change. The script
has 10 mutations and takes about 80 seconds.

### Example-based tests

An example-based test runs cases that a person selected. It shows that these
cases pass, and nothing about other cases. The tests in which several
processes write at the same time (`race`) are in this table too: no
seeded generator selects the order of the processes.

The column "Removed entry" has the identifier that the row had in
VERIFIED.md before the convention excluded example-based tests.

| Subject | Removed entry | What the tests show | Tests |
|---|---|---|---|
| The recovery | `K9` | The recovery handles the first epoch, a second epoch with records to copy, 1, 2 and 3 LogServers down, and two recoveries at the same time. The recovery refuses an epoch of an earlier version whose replication degree is below the number of LogServers, while a LogServer of the epoch runs. | `test/redwall_recovery_tests.erl`: one Erlang node, with a `redwall_cstate_local` process as the coordinated state. |
| Sessions | `S6` | `redwall_session:options/1` gives the defaults and rejects a `grace_ms` at or below the `timeout_ms`. On one Erlang node: a worker receives a session, `set_owned/4` raises `session_ended` for a session that is not open, the session of a stopped worker ends after `grace_ms`, the cleanup clears its owned keys and keeps the other keys, a new leader keeps the open sessions, a subscriber receives `lost`, `held` and `ended`, and a transaction of a lower term returns `superseded`. The functions of the owned keys, a cleanup by the leader with a batch of 2, a key that `redwall:set/3` has replaced, and each transaction of a cleanup with a key that another session has taken. `redwall_session:close/2` ends the session before `grace_ms`, returns `{error, timeout}` while the leader does not answer, clears the owned key of the session, and gives the worker no new session. | The 6 tests of `test/redwall_session_tests.erl`. |
| The application and two nodes | `U1` | On one Erlang node, the application starts without a cluster, and `redwall:open/0` raises `no_cluster`. `redwall:start_cluster/2` starts a cluster, a second call returns `{error, {already_started, Pid}}`, and `redwall:open/0` returns a database of that cluster. The database writes and reads before and after the stop of the process of an epoch. `redwall:stop_cluster/1` stops the worker, the candidate and the StorageServer of the cluster, and a second call returns `{error, not_found}`. The cluster starts again after the stop, and the stop of the application stops it. A coordinator that `start_cluster/2` starts keeps the coordinated state over a stop of the cluster and a stop of the application. On two Erlang nodes, a database with the Proxy of one node and the StorageServers of both nodes writes and reads on both nodes, and the worker of each node receives the same information about the database from the ClusterController. | `application_test_` in `test/redwall_cluster_controller_tests.erl` and `application_test_` in `coordinators/redwall_peace/test/redwall_peace_tests.erl` on one node. `two_nodes_test_` and `controller_test_` in `test/redwall_nodes_tests.erl` on two nodes: these tests start the application without a cluster and start the roles with their own functions. No test cuts the connection between the two nodes. |
| One LogServer | `U2` | One LogServer keeps the order of the LSNs, the Known Committed Version, repeated records and the lock. | `test/redwall_log_tests.erl`: one LogServer on one Erlang node. |
| The Proxy | `U3` | The Proxy handles commits in sequence, 50 commits at the same time, a recovery after commits, a LogServer down and the Sequencer down. With a LogServer that runs and does not answer, the Proxy answers `{error, commit_unknown_result}` and stops with `{shutdown, {log, LSN, push_timeout}}`. | `log_silent` in `test/redwall_epoch_tests.erl`: one Erlang node, a suspended LogServer, `push_timeout_ms` of 100. The test fails when the Proxy has no time limit for a record. `read_version_with_log_down` and `read_version_with_log_suspended` in the same file: the process of the epoch stops when a LogServer does not confirm a read version. |
| The status | `U4` | `redwall_status:status/1` reports the epoch, the ClusterController, the storage engine, the counts of coordinators, LogServers, workers and StorageServers, and these problems: no coordinated state, a coordinator down, no epoch, no ClusterController, too few workers, a StorageServer down, a LogServer down and a StorageServer that limits the commits. With 2 nodes, the fault tolerance in nodes follows from the LogServers, the StorageServers and `min_workers`. With a `redwall_cstate_local` process as the coordinated state, the majority of the coordinators is 0. A healthy cluster of 3 nodes with that process on a fourth node and a `min_workers` of 2 has each of the 3 nodes in `safe_to_stop`. After the stop of the node of the ClusterController, the other 2 nodes start the next epoch, and `safe_to_stop` is empty. With `redwall_ra` and a coordinator on each of 3 nodes, the majority is 2 and one node can stop. After the stop of one node, the status has 2 coordinators up, the problem `coordinator_down` and an empty `safe_to_stop`. Without the option `min_workers`, the value is the `min_workers` of the candidate in the configuration of the cluster, or 1. | Two tests in `coordinators/redwall_peace/test/redwall_peace_status_tests.erl`: one Erlang node, and two Erlang nodes on one computer. `backend_nodes_test_` in `test/redwall_status_tests.erl`: four Erlang nodes on one computer. The cluster runs on 3 of the nodes, and the fourth node has only the `redwall_cstate_local` process. `nodes_test_` in `coordinators/redwall_ra/test/redwall_ra_tests.erl`: three Erlang nodes on one computer. `status_min_workers_test_` in `test/redwall_cluster_controller_tests.erl`: one Erlang node, a candidate with `min_workers` of 3 and a candidate without it. The test fails when the status does not read the configuration. No test has the problems `epoch_not_recruited`, `storage_copying` or `storage_behind`, and no test has a cluster of more than 3 nodes.  The test `engine` of `test/redwall_storage_tests.erl` has the problem `storage_engines_differ`. |
| Widening of an epoch | None | A ClusterController with 1 worker recruits one epoch with LogServers on 3 workers after 2 more workers register. The epoch keeps the records, and the status has the problem `copies` before it. A worker that stops within `widen_ms` and `widen_ms => infinity` cause no recovery. | The tests `widening_` in `test/redwall_cluster_controller_tests.erl`: one Erlang node with workers of the test. |
| The stop of 2 of 3 nodes | None | The first epoch has 2 LogServers, and the ClusterController widens it to 3 LogServers. Two nodes stop one directly after the other. One of them starts again without data, and the other one does not. The cluster has the value of an earlier transaction, commits a new one, and has a `generation` of 0. | `second_stop_before_recovery_test_` in `coordinators/redwall_peace/test/redwall_peace_nodes_tests.erl`: three Erlang nodes on one computer, with a peace cluster. |
| A second application of a value of the coordinated state | `U5` | The second application of a value of the coordinated state gives the same reply. It does not change the state for the values `lock`, `write`, `elect`, `storage`, `forget_storage` and `coordinators`. For the value `reset`, it raises the generation again and changes nothing else. | `values_are_idempotent_test`, `elect_is_compare_and_set_test`, `coordinators_is_compare_and_set_test` and `second_application_test` in `test/redwall_cstate_tests.erl`, on the function `redwall_cstate:transition/2`. |
| `redwall_peace:change/2` and `redwall_peace:replace/2` | `U6` | `redwall_peace:change/2` changes the coordinators from c1, c2 and c3 to c2, c3 and c4. After the change, the peace cluster has the new members, the coordinated state has the new list, and the `persistent_term` of the caller has the new list. The term of another process learns the list with its next read, and a lower number of changes does not replace a higher one. A process that names c1, c2 and c3 reads the coordinated state while c1 runs and after c1 stops. A list without a coordinator of the present list is refused. A second call with the same list changes nothing. A call after a change that stopped between the change of the members of peace and the write of the list completes the change. `redwall_peace:replace/2` makes a coordinator that lost its directory a member again. | `change_test_` and `learn_test` in `coordinators/redwall_peace/test/redwall_peace_tests.erl`: two changes, 3 to 3 coordinators and 3 to 2 coordinators, on a peace cluster of 3 servers on one Erlang node, without faults. The reads of the test are repeated until they succeed. |
| Futures | None | On one Erlang node with reads by message: the operations that start before the read version use one request to the Proxy, and their reads are at the StorageServer together. The functions for futures return a result, a timeout, 2015 for a future that is not ready, 1101 after a cancel, and 1025 after a reset, a cancel or the end of the transaction. No answer is in the mailbox after the end of a transaction. A read continues with the next StorageServer after a kill of the first one. `watch/2` does not wait for the value. A commit has the read conflict of a `get/2` without a `wait/1`. | `test/redwall_tests.erl`: `futures`, `futures_after_the_end`, `futures_next_storage` and `futures_of_a_watch`. |
| The read version batcher | None | The transactions that wait while `depth` requests are in progress share the next request. An error of the Proxy goes to each transaction of the request. After the stop of a Proxy, its transactions get an error, and the transactions of another Proxy do not. After a kill of the process, a transaction that waits gets an error. Without the process, the request goes to the Proxy. A cluster on one node starts the process, and its database uses the process. Transactions commit after a kill of the process, and in a cluster with `version_batcher => false`. | `test/redwall_version_batcher_tests.erl`: one Erlang node. |
| Two clusters on one node | `U7` | The application starts two clusters on one node, `a` with the engine `ets` and `b` with `redwall_storage_test_engine`. Each cluster has its worker and StorageServer under the names of `redwall_cluster`. A write to one cluster is not visible in the other. `redwall_status:status/1` reports the engine and the durability of each cluster. A recovery of one cluster does not change the epoch of the other. `redwall:open/0` raises `{several_clusters, [a, b]}`. After `redwall:stop_cluster(a)`, cluster `b` keeps its epoch and its data, and `redwall:open/0` opens cluster `b`. | `two_clusters_test_` in `test/redwall_cluster_controller_tests.erl`: one Erlang node, each cluster with a `redwall_cstate_local` process as its coordinated state. |
| The coordinator of the node with `redwall_peace` | `U8` | With `redwall_peace`, `redwall:start_cluster/2` puts the `id` of the key `coordinator` first in the list of the coordinators, also when the key `coordinators` does not have it. With the list `[Down]`, where `Down` is a server on a node that does not run, the list of the node is `[Id, Down]`, and a read of the coordinated state succeeds and replaces the list with the list of the coordinated state. A read through `[Down, Id]` succeeds, and a read through `[Down]` returns `{error, nodedown}`. | `local_coordinator_test_` in `coordinators/redwall_peace/test/redwall_peace_tests.erl`: one Erlang node, a peace cluster of 1 server. The test fails when `start_cluster/2` does not add the coordinator of the node. |
| A backend of the coordinated state | `U9` | The functions of `redwall_cstate` with `{backend, Module, Arg}` call `read/2` and `propose/3` of `Module`. With a backend that keeps the coordinated state as a binary in an ETS table and replaces it by a compare-and-set, `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`, a second application does not write, and the list of the coordinators is empty. A cluster with that backend in the key `coordinators` reaches epoch 1, commits and reads a key, and reaches epoch 2 with the key after a kill of the process of the epoch. `redwall:start_cluster/2` raises `badarg` for the key `coordinator` with a backend that starts no coordinators, and for a list in the key `coordinators`. | `backend_test` in `test/redwall_cstate_tests.erl`, and `backend_cluster_test_` in `test/redwall_cluster_controller_tests.erl`: one Erlang node, with `redwall_cstate_test_backend`. |
| `redwall_ra` | `U10` | With the coordinated state in a ra cluster (`redwall_ra`), `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`. When 8 processes lock at the same time while the leader of ra stops and starts 5 times, no two locks get the same epoch, and no process reads a count lower than a count that it has seen. The coordinated state stays after the stop of every coordinator, also from a snapshot after 5,000 values. `redwall_ra:form/1` starts no coordinator if a node has one of the servers in its directory, or if a node does not run the ra system. A `lock` succeeds within its time limit when the first coordinator of the list does not answer, and a read without a majority returns an error. A cluster of redwall on three nodes with a coordinator on each commits and keeps its data after the stop of the node of the leader of ra. | `coordinators/redwall_ra/test/redwall_ra_tests.erl`, `make coordinators`: 8 tests. One test calls the machine without a ra cluster, 6 tests have 3 coordinators on one Erlang node, and `nodes_test_` has 3 coordinators on three Erlang nodes on one computer. The tests fail with each of these 5 changes of the code: a local query in the place of the consistent query, no check of the directory in `form/1`, the whole time limit for each coordinator, no start of the coordinators by `start/1`, and no release of the log. The tests cut no connection, lose no data on a disk, and do not stop a coordinator during a write to its disk. |
| `redwall_postgres` | `U11` | With the coordinated state in a PostgreSQL database (`redwall_postgres`), `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`, and a second application does not write. When 8 connections lock at the same time, each epoch has one lock, and no process reads a count lower than a count that it has seen. When 8 connections use a database without the table at the same time, one lock succeeds. A read and a proposal return an error within about the time limit when the server accepts a connection and does not answer, and when another transaction holds the row. An acknowledged state is present after a stop of the server without a checkpoint, with `synchronous_commit` off in its configuration. A standby server gives `{error, not_primary}`. With the default isolation levels `repeatable read` and `serializable` of the role, 8 connections lock without an error. Two roles with different schemas in `search_path` use one table. A server with `fsync` off gives `{error, fsync_off}`. With a synchronous standby server, the wait of a change ends early by a cancel, by the end of the server process, and by a crash of the primary server. No read and no proposal then returns the change until the standby server has it. After the failover, the new primary server has every state that redwall got, and the earlier primary server gives `{error, timeout}`. The calls that end at their time limit leave no waiting server process. A cluster that starts while PostgreSQL does not run reaches an epoch after the start of PostgreSQL. A cluster on three nodes commits while PostgreSQL does not run, and keeps its data after the stop of the node of the ClusterController and the start of PostgreSQL. After the stop of the only node of a cluster, a node with the same name starts the cluster in a later epoch without the data. A node with a new name does not start an epoch within 3 s, and starts the cluster after the removal of the row. | `coordinators/redwall_postgres/test/redwall_postgres_tests.erl`, `make coordinators`: 16 tests with one PostgreSQL server and one standby server on one computer, and one more pair of servers with synchronous replication, with PostgreSQL 19.0, 17.6 and 13.4. The tests with a cluster use one or three Erlang nodes. The tests fail with each of these 14 changes of the code: a read without a message in the write-ahead log, a warning about replication that is ignored, no request to cancel a statement, no isolation level, no level of the warnings, a table without a schema, `fsync` not examined, no comparison of the version, `synchronous_commit` not set, a standby server accepted, a later time limit of a statement, a connection that stays after a time limit, no creation of the table, and the password as text in the state of the process. The tests have no failover while a cluster of redwall runs, no connection with TLS, and no partition of the network. |
| `redwall_erlfdb` | `U12` | With the coordinated state in a FoundationDB database (`redwall_erlfdb`), `lock`, `write`, `elect` and `storage` give the replies of `redwall_cstate:transition/2`. When 8 processes lock at the same time, each epoch has one lock, and no process reads a count lower than a count that it has seen. When the server does not answer, a read and a proposal return `{error, timeout}` within about the time limit, and no process that waits for the server stays. An acknowledged state is present after the end of the process of the server with the signal KILL. A coordinated state above the limit of a value returns an error and does not change the state. A cluster that starts while FoundationDB does not run reaches an epoch after the start of FoundationDB. A cluster on three nodes commits while FoundationDB does not run, and keeps its data after the stop of the node of the ClusterController and the start of FoundationDB. After the stop of the only node of a cluster, a node with the same name starts the cluster in a later epoch without the data. A node with a new name does not start an epoch within 3 s, and starts the cluster after the removal of the key. | `coordinators/redwall_erlfdb/test/redwall_erlfdb_tests.erl`, `make coordinators-erlfdb`: 9 tests with one FoundationDB 8.0.1 server process on one computer. The tests with a cluster use one or three Erlang nodes. The tests fail with each of these 4 changes of the code: a snapshot read in a proposal, a write in a second transaction, no time limit of the transaction, and a database that stays after `redwall:stop_cluster/1`. The tests have no FoundationDB cluster of several processes, no loss of power, and no partition of the network. |

## Properties without a check

"Not verified" in [VERIFIED.md](../VERIFIED.md) lists the most important
gaps. This section has more gaps, and is not complete. An identifier such as `G4`
names an entry of VERIFIED.md.

### Reads, commits and transactions

**The rules of a direct read outside the bounds of `G4`.** "Direct reads" in
`redwall_storage` states the order of the writes of a StorageServer and of the
reads of a client. `G4` and two planted defects support two rules. With
`row_before_history`: a write adds the row of the older version before it
changes the row of the key. With `version_before_rows`: the StorageServer
writes the rows of a record before it publishes the version. No check supports
these rules:

- A read reads the row of a key again after the table of the older
  versions. A defect that removed the second read was planted in the
  source on 2026-11-27 and is not in the repository. No invariant failed
  in 120 runs with preemption points.
- The StorageServer publishes a new oldest version before it removes
  the versions below it, and a reset changes its count before the data
  is removed. No defect was planted for these two.

**The effect of the limit of the commit rate.** `Q1` and `Q2` are about the
result of a commit. No check supports a bound of the lag or a lowest
throughput. Unit tests check the rules of `redwall_rate` for named cases, and
no invariant checks the measured lag. A benchmark on 2026-12-22 has the lag
and the throughput for two loads ([commit-rate.md](commit-rate.md)).

**A yield at a call that is not a preemption point.** Only the calls of `ets`
in `redwall_storage_ets` and of `atomics` in `redwall_storage` are preemption
points. The tables of `redwall_log` and `redwall_worker`, the table of a
transaction, and the tables of the watches have none. In every run, a step of
a process with these tables is atomic.

**Strict serializability outside the bounds of `X6`.** The transactions of the
watches are in no history. Porcupine rejected no history with the planted
defect `no_rollback` in 300 seeds, and none with `no_copy` in 120 seeds. The
invariants of the simulation find these two defects. No
check examines a history of real nodes.

**`redwall:transactional/2` in the simulation.** Unit tests cover it.

**Mixed keys with watches, and keys that are lists or maps.** See `X5`.

**The original form of the Resolver defect with equal keys.** The defect of
commit `7b1ee91` stopped the process of an epoch. The planted defect
`no_equal_keys` misses a conflict and does not stop the process. With the
original form, 30 runs with mixed keys violated no invariant, and the number
of acknowledged transactions fell from about 1,130 to 290.

**`batch_depth` above 1, with a planted defect of its own.** The runs use it.
The planted defect `no_push_order` covers the order of two records of one
Proxy that are on the way at the same time. The defect is not specific to
`batch_depth` above 1: with `batch_depth` of 1 for every Proxy, the simulation
finds it at the same seed, because a Proxy also closes a batch at the end of
the time of the batch.

### Models

**The code against the models, outside the bounds of `V1`, `V2` and `V3`.**
Trace validation covers `Recovery.tla`. It does not cover `Resolver.tla` or
`Watch.tla`. Within `Recovery.tla`:

- It does not compare the body of a record, or the records that a
  recovery copies to the new LogServers. The invariants `copied` and
  `body_available` of the simulation check these records.
- It does not validate the values of the LSNs or the limit on the
  versions in flight.
- A `LockLog` action is placed at the write of the Sequencer, and not
  at the step in which the LogServer was stopped.
- It does not have the time at which a client sent a request for a
  read version. One confirmation is one request of the model.
- It does not follow a StorageServer after a copy from a peer or after
  a reset of the database, and it has no run with the pop.
- It does not compare the keys and values of a StorageServer.

**The composition of the models.** Resolver assumes that a recovery keeps
every record. Recovery treats every transaction as admitted. Watch assumes
`R7` and `R8`.

**Values in the model of the recovery.** `R7` and `R8` are statements about
sets of records, and not about values that a client reads.

**Liveness, other than `W2`.** `E2`, `E3` and `H3` are tests of the end of a
run.

**The election of a ClusterController, in a model.** `SIM` covers it.

**The pop, in a model.** `SIM` covers it.

**The copy of records to the new LogServers, in a model.** `SIM` covers it.

**More than 3 epochs in a model, or more than 3 LogServers** in a model or in
the simulation.

**Epochs of different sizes, in a model.** Every epoch of `Recovery.tla` has
the same number of LogServers. `SIM` covers a widening.

### Loss of data and failures

**The loss of every LogServer of an epoch, and the reset of the database.** The
simulation keeps at least one LogServer of each epoch running.

**The stop of every node.**

**A process that stops during a step of the recovery**, in the unit tests. The
simulation kills the process of an epoch during its recovery.

**Real nodes under faults.** redwall has no Jepsen test. Two unit tests in
`test/redwall_nodes_tests.erl` use two Erlang nodes on one computer without
faults. The tests of the status with two, three and four Erlang nodes on one
computer each stop one node.

### Coordinated state and clusters

**A change or a replacement of the coordinators outside the bounds of `P4` and
`P5`.** The simulation changes or replaces one coordinator at a time, in a
peace cluster of 3 servers. No check covers a change of the number of
coordinators under faults, a change in which no coordinator of the present
list remains a member, two changes at the same time, or two processes that
learn two changes at the same time. In the simulation, a worker node that
starts after a change reads the new list from the configuration that the
harness writes.

**The coordinated state when a coordinator is on a node that does not run, in
real distribution.** peace connects to the node of a server before a request,
and eta answers that attempt for a node that the simulation killed with
`false`, as real distribution does. No check runs redwall on real Erlang nodes
of which one with a coordinator does not run, and no check covers a connection
that is lost after a request was sent.

**A backend of the coordinated state other than `redwall_peace`.**
Example-based tests cover the calls of redwall to a backend, and the backends
`redwall_ra`, `redwall_postgres` and `redwall_erlfdb`. ra, PostgreSQL and
FoundationDB are not a part of any simulation run, and redwall relies on no
list of verified properties of them. No check covers a failover of PostgreSQL
while a cluster of redwall runs, a partition of the network, a change of the
members of the ra cluster, or coordinators with two versions of redwall. For a
backend of another application, no check covers whether its read is linearizable, whether its
`propose/3` is atomic, and its behaviour under faults. The simulation, the
trace validation and the Porcupine runs use a `redwall_cstate_local` process
or a peace cluster. Every entry that assumes `A1` holds for a backend only if
the backend provides the register of `A1`.

**A value of the coordinated state that is applied twice, in the simulation or
on a peace cluster.** Example-based tests cover the function
`redwall_cstate:transition/2`. No simulation run and no test with a peace
cluster proposes a value twice on purpose.

**Two clusters outside the bounds of `B1` and `B2`.** The simulation runs a
second cluster only with ClusterControllers, with a `redwall_cstate_local`
process as its coordinated state, and with the engine
`redwall_storage_test_engine`, which calls the engine `ets`. No check covers
two clusters that both have a peace cluster, two clusters on real Erlang
nodes, or a storage engine that keeps its data on a disk.

### Watches

**A watch that becomes ready while faults occur.** `H3` and `H5` have no
faults, and `H6` starts its watches after the faults stop. In the runs with
faults, the simulation checks only a future that is ready.

**A late change that is a clear, and late watches with a time limit of a watch
in the StorageServer.** See `H6`.

**A record that `H4` treats as kept and that a recovery discarded.** The
harness can accept such a record for an ended epoch with an end version of 0,
when the recovery lost its write of the coordinated state. No run was
constructed for this case.

### Sessions and owned keys

These gaps are outside `S1`, `S3` to `S5`, `S7` to `S11`, `L1`, `L3` to `L8`
and `V4`.

**End of a session with `close/2`.** No check covers `redwall_session:close/2`
with a ClusterController of an earlier version of redwall, which ends the
session after `grace_ms`. No property states that `redwall_session:close/2`
returns `ok` within a time. The runs without faults check that at least
90% of the calls return before `grace_ms`. No run has both `redwall_session:close/2` and owned
keys. One example-based test has both. No config of `Session.tla` has a worker
that ends its session together with a second worker, or with clocks that
differ.

**Trace validation.** `V4` does not have the transactions of the clients.
`R-3` of [owned-keys.md](owned-keys.md), the conflict of `set_owned/4` with
the end of the session, is a rule of the model of `L5`. One trace of `V4` has
a transaction of a leader that commits after the leader has stopped its
process (`ZombieCommit`). The transaction ends and opens no session. `L1`
covers a commit that ends a session in the model. No trace has a second worker
process on one node (`Restart`). `V4` has no trace with the planted defect
`session_no_end`. The model has no liveness property that the defect violates.
`V4` places a commit at the step in which the harness sees that the record is
committed, and the end of a read of the coordinated state at the step in which
the worker handles the result.

**Clocks.** The simulation has one virtual clock for every node. `L1` covers
clocks that differ by at most 1 in the model. No check covers a lease of the
code when the clocks of the worker and of the ClusterController run at
different rates, or when a node is suspended.

**Model.** `Session.tla` has no liveness property. No model states that a
leader ends the session of a stopped worker. No config of `Session.tla` has 2
workers with 2 leaders, a restart of a worker with 2 leaders, or 2
registrations of one worker process in flight. The runs of `V4` have up to 15
workers and 4 leaders.

**Sessions without a reported end.** `S1` does not cover a session whose end
no leader reported. `L1` covers that end in the model. `V4` reads each end
from the records of the LogServers, in the checked runs.

**Simulation and benchmark.** No simulation run has a subscriber of the events
of a session. Example-based tests cover the events on one node. No simulation
run has a reset of the database. No benchmark has measured the cleanup of the
owned keys, and no simulation run has a batch of more than 2 owned keys.
`redwall:start_cluster/2` with the key `sessions` runs only in a unit test, on
one node.

### Storage engines, client functions and performance

**A storage engine other than `ets`.** A cluster is configured with a storage
engine, a module with the behaviour `redwall_storage_engine`. redwall has one
engine, `ets`, and every entry is a statement about a cluster with that
engine. One unit test, `engine` in `test/redwall_storage_tests.erl`, runs a
StorageServer with an engine of the test. No simulation test and no model has
another engine, and no check covers an engine that keeps data after a stop.

**The functions of erlfdb that redwall does not have.** See
[limitations.md](limitations.md).

**Performance.** The README holds measurements, not verified bounds.

**The applications in `layers/`.**
[layers/etx/VERIFIED.md](../layers/etx/VERIFIED.md) has the properties of etx.
The READMEs of `redwall_registry` and `redwall_tuple` describe the checks of
these applications.
