# Architecture

In FoundationDB, consensus is not on the commit path. The Coordinators store
a small record, the coordinated state. Every other part of the transaction
system is created again in each epoch (paper, sections 2.3.4 and 2.3.5).
redwall keeps this design, with one addition: the process of an epoch raises a
version limit in the coordinated state from time to time. A commit does not wait
for this write. If the process reaches the limit, it stops. See
[Versions after a reset](recovery.md#versions-after-a-reset).

| Role in the paper | Function | In redwall |
|---|---|---|
| Coordinators | Store the coordinated state | The rules of [redwall_cstate](../src/redwall_cstate.erl) in a consensus system, with [redwall_peace](../coordinators/redwall_peace/src/redwall_peace.erl), [redwall_postgres](../coordinators/redwall_postgres/src/redwall_postgres.erl), [redwall_erlfdb](../coordinators/redwall_erlfdb/src/redwall_erlfdb.erl) or [redwall_ra](../coordinators/redwall_ra/src/redwall_ra.erl) |
| ClusterController | Monitors the roles and recruits the Sequencer | [redwall_cluster_controller](../src/redwall_cluster_controller.erl) and [redwall_worker](../src/redwall_worker.erl). Not modelled |
| Sequencer | Assigns read versions and commit versions, and performs the recovery | A role of the process of an epoch, [redwall_epoch](../src/redwall_epoch.erl), with the rules in [redwall_sequencer](../src/redwall_sequencer.erl) and [redwall_recovery](../src/redwall_recovery.erl). The recovery, the recovery transaction and the versions are modelled in [formal/Recovery.tla](../formal/Recovery.tla) |
| Proxy | Gives read versions to clients and commits transactions | A role of the process of an epoch, [redwall_epoch](../src/redwall_epoch.erl). The commit to the members and the read version are modelled |
| Resolver | Checks a transaction for conflicts | A role of the process of an epoch, with the functions of [redwall_resolver](../src/redwall_resolver.erl). Modelled in [formal/Resolver.tla](../formal/Resolver.tla) |
| LogServer | Stores the log records of an epoch | Work of the StorageServers, [redwall_storage_log](../src/redwall_storage_log.erl). See [No LogServer](#no-logserver). Modelled |
| StorageServer | Stores data and answers reads at a version | [redwall_storage](../src/redwall_storage.erl). Modelled, without keys and values |

## No LogServer

redwall has no LogServer. The members of an epoch are StorageServers. A member
stores each record before the Proxy acknowledges the commit. Every
StorageServer that can join the epoch at its start is a member. A StorageServer
that starts later is a follower. It reads the records from a member until it
has caught up, and the ClusterController then starts a new epoch with it as a
member.

**Reason.** In FoundationDB, a LogServer writes a record to a log on a disk,
and a StorageServer writes to its storage engine later. The append to the log
takes less time than the write to the storage engine. redwall keeps the data in
memory. A LogServer in memory would store a second copy of each record in the
same kind of memory, and each StorageServer would receive the record one
message later.

**Order of the work.** A member adds the record to its log, answers the Proxy,
and then applies the writes to its store. The latency of a commit does not
have the time of the writes to the store, if the member is idle.

**Effect on a failure.** The kill of a member removes a copy of the log and a
copy of the data at the same time. An epoch keeps its data while one of its
members runs.

**Effect on a commit.** A commit waits for every StorageServer that is a
member. The slowest member therefore limits the commits, and no member is
behind an acknowledged commit. redwall therefore has no Ratekeeper, which is
the role of FoundationDB that limits the transactions when a StorageServer is
behind.

This part is not in the paper.

## One process for an epoch

The Sequencer, the Resolver and the Proxy of an epoch are one process in
redwall ([redwall_epoch](../src/redwall_epoch.erl)). The documents of this directory
use the names of the three roles for the parts of its work.

**Failures.** The three roles have the same lifetime. They start with an
epoch, and the failure of each of them starts a recovery. One process for the
three adds no failure case.

**Versions.** The process assigns the commit version of a batch and checks the
batch for conflicts in one step. The checks are in the order of the versions
without a protocol for the order. The process raises the read version when the
members have stored a record, before it answers the client. No report to
another process is needed.

**Round trips.** A commit has one round trip between nodes, to the members.

**Comparison with FoundationDB.** FoundationDB has one process for each role.
A process of FoundationDB runs on one thread, and separate processes are its
way to use several processors. One process is one place for the conflict
check. FoundationDB can add Proxies and Resolvers on more machines. redwall
cannot, in this design.

This part is not in the paper.

## The coordinated state

The coordinated state holds:

- the recovery count;
- the log system of the current epoch;
- the log systems of the epochs that have ended, each with the Recovery
  Version that ended the epoch.

A Sequencer performs two operations on the coordinated state during a
recovery (paper, section 2.4.4):

1. The Sequencer locks the coordinated state. The lock raises the recovery
   count by 1. The new count is the epoch of the Sequencer.
2. After the Sequencer has locked the members of the previous epoch and has computed the
   Recovery Version, the Sequencer writes the new log system. The write
   succeeds only if the recovery count is still the epoch of the Sequencer.

Both operations are compare-and-set operations on the recovery count. If two
Sequencers recover at the same time, at most one of them writes.

## Departures from the paper

The table compares redwall with FoundationDB. The mark (*) shows a part of
redwall that is not in the paper.

### Coordinated state and recovery

| Topic | redwall | FoundationDB |
|---|---|---|
| Storage of the coordinated state (*) | The replicated log of a peace cluster or of a ra cluster, a row of a PostgreSQL database, or a key of a FoundationDB database | Active Disk Paxos on the Coordinators (paper, section 2.5) |
| Owner of the recovery count (*) | The coordinated state records an owner. A lock or a write that is proposed a second time after a timeout has no second effect | No owner in the paper |
| Election of the ClusterController (*) | The coordinated state stores the ClusterController. A candidate detects its failure with an Erlang monitor | A register on each coordinator, which is not a consensus operation. The ClusterController sends a heartbeat to the coordinators (`fdbserver/LeaderElection.actor.cpp`) |
| Process that performs the recovery | The Sequencer, as in the paper | The process of the ClusterController, in FoundationDB 7.3 |
| Recovery transaction | The Sequencer sends it, after the write of the coordinated state | The master sends it through a proxy, before the write of the coordinated state |
| Copy of the records in a recovery | A recovery sends records only to a StorageServer that is behind the Recovery Version | A record goes to the new LogServers that replicate its tags |

### Commits and read versions

| Topic | redwall | FoundationDB |
|---|---|---|
| Processes of an epoch | The Sequencer, the Resolver and the Proxy are one process. See [One process for an epoch](#one-process-for-an-epoch) | One process for each role |
| Resolvers | One Resolver handles every key | Several Resolvers divide the key space |
| Commit versions | Rise with the elapsed time only | Stay near the time of the wall clock |
| Limit of the commit versions (*) | The process of an epoch assigns only versions below a limit in the coordinated state, and raises the limit before it reaches it | None |
| Batch of commits | The time is fixed, and the batch has no limit in bytes | The time changes with the load |
| Limit of the commit rate (*) | None. A commit waits for every member, and a member limits its records while a follower is behind | The Ratekeeper limits the transactions from the lag of the StorageServers |
| Confirmation of the epoch | For each request of a read version | Once for a batch of requests |
| Proxy, when a member or a LogServer answers that it is stopped | The Proxy stops | The proxy does not answer the request, and stops when it learns of the recovery |

### Log and storage

| Topic | redwall | FoundationDB |
|---|---|---|
| Process that stores a record before the acknowledgement (*) | Every member of the epoch, which is a StorageServer. No replication degree | k LogServers, chosen from the tags of the record |
| Log records (*) | In memory. A StorageServer keeps the last records, up to 67,108,864 bytes by default | On the disk of the LogServers, until every StorageServer with the tags has stored them |
| Data of a StorageServer (*) | In memory, with the storage engine `ets`. redwall has the interface of a storage engine ([redwall_storage_engine](../src/redwall_storage_engine.erl)) and no engine on a disk | The versions of the MVCC window in memory, and older data in a storage engine on a disk |
| Division of the key space | Each StorageServer has every key | Shards, each with a team of StorageServers |
| Source of the log systems for a StorageServer (*) | The coordinated state | The ClusterController |

The rule for the oldest version of the StorageServer is not taken from the
FoundationDB source.

### Client and data model

| Topic | redwall | FoundationDB |
|---|---|---|
| Key | An Erlang term, in the order of Erlang terms | A byte string |
| Mutations | The set of a key, the clear of a key, the clear of a key range, the atomic operations, and a set with a versionstamp in the key, in the value or in both | The same mutations, except the set with a versionstamp in both |
| StorageServer of a read | A hash of the read version selects the first one | A model of the latency of each one selects it. The client sends a second request to another one when the first is slow |
