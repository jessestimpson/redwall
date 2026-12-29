# Limitations

This document lists the limitations of redwall by component. The
limitations that can lose data are in the first section. The limitations of
the simulation, the models and the tests are in the last section, "Checks".

## Loss of data

**Data in memory.** redwall has one storage engine, `ets`. With this
engine, a StorageServer keeps the data in memory and loses the data when it
stops. A LogServer keeps the records in memory with every storage engine,
and loses the records when it stops. A cluster with the engine `ets`
therefore starts without data after the stop of every node.

**Loss of every LogServer of an epoch.** Every LogServer of an epoch has every
record. If all of them stop before a recovery has ended the epoch, the
recovery resets the database and every key is lost. An epoch has as many
LogServers on different nodes as the workers allow, up to `logs` (default 3).

**Upgrade from a version with a replication degree.** An earlier version of
redwall stored each record on some of the LogServers of an epoch. This version
does not recover such an epoch while a LogServer of the epoch runs. An upgrade
needs the stop of every node, and the data is lost. See "Epochs of an earlier
version" in [recovery.md](recovery.md).

**Start of a StorageServer.** A new StorageServer copies the data from
another StorageServer. Without another StorageServer with data, it reads
every record again from the LogServers. This is possible only while the
LogServers of every epoch run and have discarded no record.

**Start of a LogServer.** A LogServer that has stopped must not start again
with the same identifier, because it has lost its records. The coordinated
state has the process of each LogServer. A LogServer that starts again is
another process, and no log system names it.

**Loss of every node.** A cluster whose nodes return with new names has no
epoch. The reset of the database needs an answer of the node of each lost
LogServer. See "Loss of every node" in [cluster.md](cluster.md).

**Reads at another version.** A read at a version that is not a read
version from a Proxy can return a write that a recovery discards.

**Lost messages.** redwall assumes that a message is lost only together
with its connection, as Erlang distribution does. redwall does not send a
message again. When the connection between a Proxy and a LogServer ends
during a commit, the process of the epoch stops, and the ClusterController
recruits a new epoch.

## Commits

### Batches and the commit rate

A transaction that arrives while an earlier batch is in progress waits in the
open batch. The wait ends when the earlier batch ends, or after the time of a
batch, 1 ms by default. A transaction at an idle Proxy does not wait. The time
of a batch does not change with the load. A batch has no limit in bytes. See
"Batches" in [transactions.md](transactions.md).

The slowest StorageServer limits the commits of the whole cluster. The
target of its lag is 200 ms. A StorageServer that copies, or that has not
reached the target since the start of the epoch, can fall behind without a
limit. See "Limitations" in [commit-rate.md](commit-rate.md).

### Failures during a commit

Some failures stop the commits of an epoch, or block a request until a
timeout:

| Failure | Effect |
|---|---|
| The Resolver stops | The Resolver is not started again. The commits of its epoch stop until the next recovery |
| The Proxy stops between the assignment of an LSN and the push | No LogServer receives the LSN. Every later record of the epoch waits in the LogServers until a recovery |
| A LogServer is alive and does not answer a commit | The commit waits until the timeout of the client. The Proxy does not stop |
| Too few LogServers answer a request for a read version, and the connections to the LogServers stay | The request waits until the timeout of the client. The Proxy has no time limit for this request |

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
1,000 ms) for an old LogServer that does not answer.

**Ended epochs.** The ClusterController does not stop the process of an
ended epoch. The process continues to run until its next commit or its next
request for a read version.

**Roles.** The ClusterController does not start StorageServers. The roles
do not read the information of the ClusterController about the database.
They read the process of each LogServer from the coordinated state.

**Polling.** A worker and a candidate read the coordinated state every
`poll_ms`. A process of FoundationDB waits for a change with one request.

**Two processes on each node.** The worker and the candidate for the
ClusterController of a node are two linked processes. They are not one
process, because each of them is simpler alone. A worker lives as long as
its node, and a candidate changes between candidate and leader.

## StorageServer and LogServer

**Memory of a LogServer.** A LogServer discards a record only after every
StorageServer of the list of the coordinated state has stored it, and only
if the list has `pop_storages` StorageServers. Otherwise the memory of a
LogServer grows with every record. See [Pop](log-server.md#pop). The number
of records that wait in a LogServer has no limit.

**Memory of a StorageServer.** A StorageServer removes the versions below
the MVCC window only when a LogServer answers it. After the last commit,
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

**Polling.** After a LogServer is stopped, the StorageServer reads the
coordinated state every 500 ms until the coordinated state has a later
epoch.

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
| Atomic operations | None |
| Versionstamped keys and values | None |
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
that is behind or cut off, before it continues with the next StorageServer.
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
| `redwall_postgres` | Needs a PostgreSQL server that does not lose an acknowledged commit. With synchronous replication, recoveries and elections wait while no synchronous standby server runs. Has one connection for each cluster on a node | "Coordinated state in PostgreSQL" |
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

**Faults.** The simulation keeps at least one LogServer of each epoch running.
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

The models are checked with 3 LogServers, at most 3 epochs and 7 versions,
and for the Resolver 2 keys and 3 transactions. The model of the recovery does
not have the copy of records to the new LogServers. See "Limitations" in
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
LogServers between steps, and no test stops a process during a step.
