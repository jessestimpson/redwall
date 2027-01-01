# Limitations

This document lists the limitations of redwall by component. The
limitations that can lose data are in the first section. The limitations of
the simulation, the models and the tests are in the last section, "Checks".

## Loss of data

**Data in memory.** redwall has one storage engine, `ets`. With this
engine, a StorageServer keeps the data and the log in memory, and loses both
when it stops. A cluster therefore starts without data after the stop of every
node.

**Loss of every member of an epoch.** Every member of an epoch has every
acknowledged record. If all of them stop before a recovery has ended the
epoch, the recovery resets the database and every key is lost, also the data
of a StorageServer that is not a member. The members are the StorageServers
that could join the epoch at its start. A partition can therefore cause an epoch
with one member.

**Upgrade from a version with LogServers.** An earlier version of redwall
stored the records on LogServers. This version does not recover such an epoch
while a LogServer of the epoch runs. An upgrade needs the stop of every node,
and the data is lost. See "Epochs of an earlier version" in
[recovery.md](recovery.md).

**Node without a StorageServer.** Only a StorageServer stores data. A cluster
in which one node has a StorageServer loses its data with that node.

**Loss of every node.** A cluster whose nodes return with new names has no
epoch. The reset of the database needs an answer of the node of each lost
member. See "Loss of every node" in [cluster.md](cluster.md).

**Reads at another version.** A read at a version that is not a read
version from a Proxy can return a write that a recovery discards.

**Lost messages.** redwall assumes that a message is lost only together
with its connection, as Erlang distribution does. redwall does not send a
message again. When the connection between a Proxy and a member ends
during a commit, the process of the epoch stops, and the ClusterController
recruits a new epoch.

## Commits

### Batches and the speed of the commits

A transaction that arrives while an earlier batch is in progress waits in the
open batch. The wait ends when the earlier batch ends, or after the time of a
batch, 1 ms by default. A transaction at an idle Proxy does not wait. The time
of a batch does not change with the load. A batch has no limit in bytes. See
"Batches" in [transactions.md](transactions.md).

The slowest StorageServer limits the commits of the whole cluster, because
each commit and each request for a read version waits for every member. In a
benchmark on 2026-12-29 with 4 StorageServers on one computer, one
StorageServer that was 3 times slower reduced the commits from about 19,600 to
11,400 per second.

The Proxy has no limit for the transactions that wait. A transaction waits
longer when the load rises.

**A StorageServer that catches up reduces the commits.** The member that sends
the records to it accepts at most half as many bytes as it sends. See
"Followers that are behind" in
[storage-server.md](storage-server.md#followers-that-are-behind). The time to
catch up has no limit: it depends on the size of the data and on the load.

### Failures during a commit

Some failures stop the commits of an epoch, or block a request until a
timeout:

| Failure | Effect |
|---|---|
| The Resolver stops | The Resolver is not started again. The commits of its epoch stop until the next recovery |
| The Proxy stops between the assignment of an LSN and the push | No member receives the LSN. Every later record of the epoch waits in the members until a recovery |
| A member is alive and does not answer a commit | The commit waits until the timeout of the client. The Proxy does not stop |
| A member does not answer a request for a read version, and the connection to the member stays | The request waits until the timeout of the client. The Proxy has no time limit for this request |

### Memory of the Resolver

The Resolver removes old entries only during a commit, and at most 100 for
each batch and 4 for each write. After many writes and a time without a
commit, the memory of the old entries is free only after many later
commits.

## Recovery and the ClusterController

**Unnecessary recoveries.** A new ClusterController starts a recovery, also
when the roles of the current epoch run. FoundationDB has the same
property. A candidate for the ClusterController proposes itself when the
connection to the node of the ClusterController ends. If two candidates
cannot connect to each other and both can connect to the coordinators, each
election replaces the ClusterController, and each new ClusterController
starts a recovery.

**Failed recoveries.** A leader that abandons an attempt stops the
Sequencer of the attempt when it learns the Sequencer. If that Sequencer
has raised the recovery count, the recovery of the next attempt can fail,
and the leader recruits again. In 50 simulation runs without faults, 2 of
270 recoveries failed in this way.

**Time of a recovery.** The recovery waits up to `lock_timeout_ms` (default
250 ms) for a member of the previous epoch that does not answer, and for a
candidate that does not answer the join.

**Frozen node with the ClusterController.** A candidate detects the failure of
the ClusterController only from the end of its connection. If the node of the
ClusterController is frozen, loses its power or loses its network, commits
stop for up to 1.25 times the kernel parameter `net_ticktime`, which is 75 s
with the default of Erlang/OTP. See "Time limits" in [cluster.md](cluster.md).

**A recovery for each StorageServer.** The start and the stop of each
StorageServer cause a recovery, and commits wait during a recovery. A cluster
with more StorageServers has more recoveries.

**Ended epochs.** The ClusterController does not stop the process of an
ended epoch. The process continues to run until its next commit or its next
request for a read version.

**Roles.** The ClusterController does not start StorageServers. The roles
do not read the information of the ClusterController about the database.
They read the processes of the members from the coordinated state.

**Polling.** A worker and a candidate read the coordinated state every
`poll_ms`. A process of FoundationDB waits for a change with one request.

**Two processes on each node.** The worker and the candidate for the
ClusterController of a node are two linked processes. They are not one
process, because each of them is simpler alone. A worker lives as long as
its node, and a candidate changes between candidate and leader.

## StorageServer

**Write latency and load.** A member applies the writes of a record after it
has answered the Proxy. The answer to the next record waits for these writes. A
read by message to a member also delays the answer to a record.

**Memory of the log.** A StorageServer keeps the last records in its log, up
to `log_bytes` (default 67,108,864). It keeps the records above its Known
Committed Version, and the records that a copy needs, without a limit. The
number of records that wait for an earlier record has no limit.

**Follower that is behind.** A follower that needs a record below the start of
the log of a member removes its data and copies the data of the member. It
answers no read during the copy. A follower that stops while it is behind
delays the commits by at most 250 ms.

**Memory of a StorageServer.** A StorageServer removes the versions below
the MVCC window only when it receives a record. After the last commit,
the versions of the last MVCC window stay in memory. The next commits
remove them in parts.

**MVCC windows.** The MVCC window of the StorageServer and the MVCC window
of the Resolver are two options. No part of redwall checks that they are
equal.

**Interface of a storage engine.** The interface is that of the engine
`ets`: the engine keeps the versions of the MVCC window. An engine on a
disk needs a StorageServer that keeps these versions in memory and reads
the engine at its start. Both are not built.

**Different storage engines.** The coordinated state does not record the
storage engine. A StorageServer with another engine than the other
StorageServers of its cluster starts. The status reports the problem
`storage_engines_differ`.

**Polling.** After a lock, the StorageServer reads the coordinated state
again and again until the coordinated state has a later epoch. The first wait is
10 ms, and each wait is two times the wait before, up to `poll_ms`.

## Client

### Functions

The client has a part of the functions of erlfdb. These parts are missing
or limited:

| Part of erlfdb or FoundationDB | In redwall |
|---|---|
| `get_range/4` | Has the options `limit`, `reverse`, `snapshot` and `wait`. Has no fold and no iterator |
| Key selectors | A database with the kind `any` has none. In a database with the kind `binary`, a key selector does not find a key at or above `<<255>>` |
| Tuple layer | In the application [redwall_tuple](../layers/redwall_tuple) |
| Subspaces and the directory layer | None |
| Atomic operations | The operations of erlfdb. An integer argument gives an integer value, and not a binary of 8 bytes. An operation does not change a value of another type, and the client gets no error |
| Versionstamped keys and values | The functions of erlfdb, and `set_versionstamped_key_value/3`. No option turns off the error 1036 of a read after a versionstamped write in the same transaction |
| Transaction options | None |
| Tenants | None |
| `get_last_error/0` | None |

### Finding the cluster

A database of the client is a Proxy and a list of StorageServers. The
client does not find the Proxy from the coordinators, and redwall has no
process that tells a client which Proxy and which StorageServers run.

`redwall:open/1` with the option `cluster` works on a node with a worker of
that cluster. On another node, the caller names the Proxy and the
StorageServers. `redwall:open/0` works only on a node with one cluster.
With several clusters it raises `{several_clusters, Names}`.

### Reads

A range read without the option `limit` returns every key of the range, and
has no limit of rows. A read copies each value from the ETS table to the
StorageServer, and from the StorageServer to the client.

A read by message waits for its part of the 5 seconds at a StorageServer
that is cut off, before it continues with the next StorageServer. A
StorageServer that is cut off does not know that it is behind.
The client has no record of the StorageServers that did not answer an
earlier read.

### Transactions

A transaction of `create_transaction/1` keeps its ETS table until its
process ends. erlfdb frees a transaction when no process has a reference to
it. Two processes that use one transaction at the same time get no error.

The client raises the error 1037 when the Proxy does not answer. The client
of FoundationDB waits for a new Proxy.

Only a database that `redwall:open/1` opened with the option `cluster` or
`version_batcher` uses a read version batcher. The application `etx` opens its
database with the option `proxy`, so each transaction of `etx` asks the Proxy
itself.

### Futures and watches

Only the process that started an operation can wait for its future. A
future makes no progress while the process calls no function for futures.
See [Futures](client.md#futures). Only the process that receives the
message of a watch can wait for the future of the watch with `wait/1,2`.

Each watch has a process in the client and a request at one StorageServer.
Two watches of one database on one key do not share a request, as they do
in FoundationDB.

A watch ends when the process that receives its message ends. The client
does not learn that an application has dropped a future. A StorageServer
does not learn the stop of a client with a watch, and removes the request
of the watch after `watch_timeout_ms`.

## Coordinators

### Commits without the coordinated state

Commits continue for a limited time while the coordinated state is not available,
for example while a majority of the coordinators does not run. The process of an
epoch assigns only versions below the version limit of the coordinated state. With
the default `version_buffer` and commits all the time, the process reaches the limit
after 30 to 60 minutes and stops. The cluster then has no epoch until the coordinated
state is available. The next epoch keeps every acknowledged commit. See
[Versions after a reset](recovery.md#versions-after-a-reset).

A recovery needs the coordinated state at once. If a member stops in that time,
commits stop until the coordinated state is available.

### Start and stop

The application starts the coordinator of a node, and does not form the
peace cluster. A caller forms it once with `redwall_peace:form/1`.

No function stops only the coordinator of a cluster on a node. An operator
who removes a coordinator stops the cluster on its node and starts it again
without the key `coordinator`. The worker and the StorageServer of the node
stop and start with it.

### Change of the coordinators

A change of the coordinators needs a new list with a coordinator of the
present list. To replace every coordinator, an operator makes several
changes.

A node learns a new list of the coordinators only from a read of the
coordinated state. A node that does not run the cluster during a change
starts it with the list of its configuration. On a node without a
coordinator, that list must have a member, or a server that names the
leader. An operator keeps a coordinator that stays a member in that list.

`redwall_peace:change/2` and `redwall_peace:replace/2` wait until every
coordinator of the list has applied the configuration. A coordinator that
does not run blocks the wait, and the result is then
`{error, {not_applied, Coordinators}}`. The wait reads the commit index from
`peace:overview/1`, which peace documents as a function for people and for
tests. The time limit of the wait is 5 s and cannot be set.

### Connection to a node that does not run

peace connects to the node of each server of a list before it sends a
request. A server on a node that does not run delays a read or a write of
the coordinated state by up to the `net_setuptime` of `kernel` (default
7 s). The time limit of the read or the write does not limit that delay.
This needs peace at commit `2cdddf0` or later.

### Other backends

| Backend | Limitation | Section of [cluster.md](cluster.md) |
|---|---|---|
| `redwall_postgres` | Needs a PostgreSQL server that does not lose an acknowledged commit. With synchronous replication, recoveries and elections wait while no synchronous standby server runs, and commits continue for a limited time. Has one connection for each cluster on a node | "Coordinated state in PostgreSQL" |
| `redwall_erlfdb` | Keeps the coordinated state in one value, which has at most 100,000 bytes | "Coordinated state in FoundationDB" |
| `redwall_ra` | Has no function that changes its coordinators. Its machine has one version | "Coordinated state in ra" |

`redwall_status:status/1` does not examine the fault tolerance of the
system of a backend without the callback `coordinator_list/1`. If that
system runs on a node of the cluster, `safe_to_stop` can have that node
although its stop ends the coordinated state. `redwall_peace` and
`redwall_ra` have the callback.

## Clusters and nodes

The application starts without a cluster. An application that embeds
redwall calls `redwall:start_cluster/2` after each start of redwall.

The coordinators of two clusters on one node are two servers of peace with
two ids. The clusters share no coordinator.

Two processes on two nodes can register one name at the same time.

## Sessions

These limitations are about `redwall_session`.

### Lease and end of a session

The lease of a worker depends on the clocks of two nodes. `grace_ms` on the
clock of the ClusterController must be longer than `timeout_ms` on the
clock of the worker. A node that is suspended does not report the end of
its lease in time.

A worker that stops does not end its session. The session ends after
`grace_ms`, unless the application calls `redwall_session:close/2` before
the stop. `redwall_session:close/2` does not wait for the subscribers of the
events or for the cleanup of the owned keys. A worker whose session was
closed receives a new session only after a new start.

The ClusterController needs an epoch and a StorageServer of the list of the
coordinated state to open or to end a session. A session belongs to a
worker process, and redwall has no session for a client process.
`redwall_status:status/1` does not report the sessions.

### Owned keys

The owned keys of a session stay in the database until the cleanup has
cleared them. The time has no bound while the cluster has no epoch or is
overloaded. `redwall_session:get_owned/2` can return the value of an ended
session in that time.

An application that changes an owned key without
`redwall_session:set_owned/4` or `redwall_session:clear_owned/3` can leave a
key that no transaction of redwall clears.

Each owned key uses the memory of two keys. No benchmark has measured the
cleanup. The default of 100 for `cleanup_batch` is a first value.

### Earlier versions of the ClusterController

| ClusterController of a version without | Effect |
|---|---|
| Owned keys | It writes no end record. The owned keys of the sessions that it ends stay in the database |
| `redwall_session:close/2` | It does not know the request. The session ends after `grace_ms` |

## Checks

[VERIFIED.md](../VERIFIED.md) lists the properties that a check supports.
"Properties without a check" in [verification.md](verification.md) lists
more gaps.

### Simulation

**Faults.** The simulation keeps at least one member of each epoch running.
A new StorageServer starts without data after a kill. The simulation loses messages only with a kill, a cut or a
disconnect of two nodes. No check covers a message that is lost while the
connection stays.

**Client.** The simulation does not use `transactional/2` and `on_error/2`.
Unit tests cover them. A read that returns no value is accepted when a
transaction without a known result cleared the key at any version.

**Watches.** The simulation with watches and a check that every watch
becomes ready has no faults. In the runs with faults, a client waits for
3,000 ms, and the simulation checks only a future that is ready.

**Coordinators.** The simulation changes and replaces coordinators one at a
time, in a peace cluster of 3 servers. No simulation test changes the
number of coordinators. The simulation covers one backend of the
coordinated state for another system, `redwall_peace`. Only unit tests
cover `redwall_erlfdb`, `redwall_postgres` and `redwall_ra`. No check covers
a backend of another application.

**Several clusters.** The simulation runs two clusters on the same nodes
only with ClusterControllers, and with a `redwall_cstate_local` process as
the coordinated state of the second cluster. The second engine of the
simulation, `redwall_storage_test_engine`, calls the engine `ets`.

**Reproduction of a run.** The harness of the simulation orders the
StorageServers by pid. After about 1,048,576 processes in one Erlang VM,
the VM reuses pid values, and a seed then does not reproduce a run.
`dst/run.sh` runs each test in a VM of its own, which stays below that
number. See [ROADMAP.md](../ROADMAP.md).

### Models

The model of the recovery, the model of the Resolver and the model of the
watch are separate. No model has two of the three. The models have no keys
and values in the StorageServer, no tags, no clock and no election of a
ClusterController. The model of the Resolver has a key range as a set of
keys, without the bounds. The model of the watch has one key, one watch and
one StorageServer.

The model of the recovery is checked with 3 StorageServers, 3 epochs and 4
versions, and the model of the Resolver with 2 keys and 3 transactions. See "Limitations" in
[formal/README.md](../formal/README.md).

The model of the sessions, `formal/Session.tla`, has small bounds. Trace
validation checks the simulation runs with sessions against the model. In
these runs, one virtual clock serves every node, no process subscribes to
the events of a session, and no run resets the database. Trace validation
does not cover the owned keys. See [VERIFIED.md](../VERIFIED.md), `L1`, `L3`
to `L8`, `S1`, `S3` to `S5`, `S7` to `S11` and `V4`.

### Tests with Erlang nodes

Two unit tests in
[test/redwall_nodes_tests.erl](../test/redwall_nodes_tests.erl) use two
Erlang nodes on one computer. One of them has a worker and a candidate for
the ClusterController on each node. Each test starts Erlang distribution
and needs `epmd`. Two unit tests of the status, in
[test/redwall_status_tests.erl](../test/redwall_status_tests.erl), use two
and four Erlang nodes.

No test cuts the connection between two Erlang nodes. The simulation cuts
the connection between simulated nodes. The tests of the recovery stop
members between steps, and no test stops a process during a step.
