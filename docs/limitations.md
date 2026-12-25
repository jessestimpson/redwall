# Limitations

- A commit waits for the time of a batch, 1 ms by default, also when no
  other transaction arrives. The time does not change with the load.
- A batch has no limit in bytes.
- The client has a part of the functions of erlfdb. `get_range/4` has
  the options `limit`, `reverse`, `snapshot` and `wait`, and no fold and no
  iterator. A database with the kind `any` has no key selectors. A key
  selector in a database with the kind `binary` does not find a key at
  or above `<<255>>`. The client has no atomic operations, no
  versionstamped keys and values, no transaction options, no
  tenants and no `get_last_error/0`. It has the tuple layer, but no subspaces
  and no directory layer.
- Each watch has a process in the client and a request at one
  StorageServer. Two watches of one database on one key do not share a
  request, as they do in FoundationDB.
- A watch ends when the process that receives its message ends. The
  client does not learn that an application has dropped a future.
- Only the process that receives the message of a watch can wait for
  its future with `wait/1,2`.
- Only the process that started an operation can wait for its future. A
  future makes no progress while the process calls no function for
  futures. See [Futures](client.md#futures).
- A StorageServer does not learn the stop of a client with a watch. It
  removes the request of the watch after `watch_timeout_ms`.
- The simulation with watches and a check that every watch becomes
  ready has no faults. In the runs with faults, a client waits for
  3,000 ms, and the simulation checks only a future that is ready.
- The model of the watch has one key, one watch and one StorageServer.
  It is not composed with the model of the recovery.
- A database of the client is a Proxy and a list of StorageServers that
  the caller names. redwall has no process that tells a client which
  Proxy and which StorageServers run.
- A read by message waits for its part of the 5 seconds at a
  StorageServer that is behind or cut off, before it continues with the
  next StorageServer. The client has no record of the StorageServers that
  did not answer an earlier read.
- The coordinated state has the process of each LogServer. A LogServer
  that starts again after a stop is another process, and no log system
  names it.
- Two unit tests, in
  [test/redwall_nodes_tests.erl](../test/redwall_nodes_tests.erl), use two
  Erlang nodes on one computer. One of them has a worker and a candidate
  for the ClusterController on each node. Each test starts Erlang
  distribution and
  needs `epmd`. Two unit tests of the status, in
  [test/redwall_status_tests.erl](../test/redwall_status_tests.erl), use
  two and four Erlang nodes. No test cuts the connection between two Erlang nodes.
  The simulation cuts the connection between simulated nodes.
- Two processes on two nodes can register one name at the same time.
  The client raises the error 1037 when the Proxy does not answer. The
  client of FoundationDB waits for a new Proxy.
- A transaction of `create_transaction/1` keeps its ETS table until its
  process ends. erlfdb frees a transaction when no process has a
  reference to it.
- Two processes that use one transaction at the same time get no error.
- The simulation does not use `transactional/2` and `on_error/2`. Unit
  tests cover them.
- redwall has one storage engine, `ets`. With it, the StorageServer
  keeps the data in memory, and loses the data when it stops. A new
  StorageServer copies the data from another StorageServer.
  Without another StorageServer with data, it reads every record again
  from the LogServers, which is possible only while the LogServers of
  every epoch run and have discarded no record.
- A read at a version that is not a read version from a Proxy can return
  a write that a recovery discards.
- After a LogServer is stopped, the StorageServer reads the coordinated
  state every 500 ms until the coordinated state has a later epoch.
- A read of a key range returns every key of the range. A read has no
  limit of rows.
- A read copies each value from the ETS table to the StorageServer, and
  from the StorageServer to the client.
- In the simulation, a read that returns no value is accepted when a
  transaction without a known result cleared the key at any version.
- The harness of the simulation orders the StorageServers by pid. After
  about 1,048,576 processes in one Erlang VM, the VM reuses pid values,
  and a seed then does not reproduce a run. `dst/run.sh` runs each test
  in a VM of its own, which stays below that number. See
  [ROADMAP.md](../ROADMAP.md).
- A StorageServer removes the versions below the MVCC window only when a
  LogServer answers it. After the last commit, the versions of the last
  MVCC window stay in memory. The next commits remove them in parts.
- The MVCC window of the StorageServer and the MVCC window of the Resolver
  are two options. No part of redwall checks that they are equal.
- In the simulation, a new StorageServer starts without data after a
  kill. The simulation kills at most 1
  LogServer of each epoch, so a LogServer with each body runs.
- A request for a read version waits until the timeout of the client
  when a message to a LogServer or its answer is lost. The Proxy does not
  send the message again.
- The Resolver removes old entries only during a commit, and at most 100
  for each batch and 4 for each write. After many writes and a time
  without a commit, the memory of the old entries is free only after many
  later commits.
- A Resolver that stops is not started again. The commits of its epoch
  stop until the next recovery.
- A Proxy that stops between the assignment of an LSN and the push leaves
  an LSN that no LogServer receives. Every later record of the epoch then
  waits in the LogServers until a recovery.
- A commit to a LogServer that is alive and does not answer waits until
  the timeout of the client. The Proxy does not stop in this case.
- A LogServer that has stopped must not start again with the same
  identifier, because it has lost its records.
- A candidate for the ClusterController proposes itself when the
  connection to the node of the ClusterController ends. If two candidates
  cannot connect to each other and both can connect to the coordinators,
  each election replaces the ClusterController, and each new
  ClusterController starts a recovery.
- A leader that abandons an attempt stops the Sequencer of the attempt
  when it learns the Sequencer. If that Sequencer has raised the recovery
  count, the recovery of the next attempt can fail, and the leader
  recruits again. In 50 simulation runs without faults, 2 of 270
  recoveries failed in this way.
- A new ClusterController starts a recovery, also when the roles of the
  current epoch run. FoundationDB has the same property.
- The ClusterController does not stop the process of an ended epoch.
  The process continues to run until its next commit or its next request
  for a read version.
- The ClusterController does not start StorageServers.
- The roles do not read the information of the ClusterController about
  the database. They read the process of each LogServer from the
  coordinated state.
- The client does not find the Proxy from the coordinators.
  `redwall:open/1` with the option `cluster` works on a node with a
  worker of that cluster. On another node, a caller names the Proxy and
  the StorageServers.
- `redwall:open/0` works only on a node with one cluster. With several
  clusters it raises `{several_clusters, Names}`.
- The worker and the candidate for the ClusterController of a node are
  two linked processes. They are not one process, because each of them
  is simpler alone: a worker lives as long as its node, and a candidate
  changes between candidate and leader.
- A worker and a candidate read the coordinated state every `poll_ms`. A
  process of FoundationDB waits for a change with one request.
- The application starts the coordinator of a node, and does not form
  the peace cluster. A caller forms it once with
  `redwall_peace:form/1`.
- A change of the coordinators needs a new list with a coordinator of
  the present list. To replace every coordinator, an operator makes
  several changes.
- A node learns a new list of the coordinators only from a read of the
  coordinated state. A node that does not run the cluster during a
  change starts it with the list of its configuration. On a node without
  a coordinator, that list must have a member, or a server that names
  the leader. An operator keeps a coordinator that stays a member in
  that list.
- peace connects to the node of each server of a list before it sends a
  request. A server on a node that does not run delays a read or a write
  of the coordinated state by up to the `net_setuptime` of `kernel`
  (default 7 s), and the time limit of the read or the write does not
  limit that delay. This needs peace at commit `2cdddf0` or later.
- No function stops only the coordinator of a cluster on a node. An
  operator who removes a coordinator stops the cluster on its node and
  starts it again without the key `coordinator`, and the worker and the
  StorageServer of the node stop and start with it.
- The application starts without a cluster. An application that embeds
  redwall calls `redwall:start_cluster/2` after each start of redwall.
- `redwall_peace:change/2` and `redwall_peace:replace/2`
  wait until every coordinator of the list has applied the
  configuration. A coordinator that does not run blocks the wait, and
  the result is then `{error, {not_applied, Coordinators}}`.
- The wait of `change/2` and `replace/2` reads the commit index from
  `peace:overview/1`, which peace documents as a function for people
  and for tests. Its time limit is 5 s and cannot be set.
- The simulation changes and replaces coordinators one at a time, in a
  peace cluster of 3 servers. No simulation test changes the number of
  coordinators.
- The simulation covers one backend of the coordinated state for another
  system, `redwall_peace`. Only unit tests cover `redwall_erlfdb`,
  `redwall_postgres` and `redwall_ra`. No check covers a backend of another application.
- `redwall_postgres` needs a PostgreSQL server that does not lose an
  acknowledged commit, and has one connection for each cluster on a node.
  See "Coordinated state in PostgreSQL" in [cluster.md](cluster.md).
- `redwall_erlfdb` keeps the coordinated state in one value, which has at
  most 100,000 bytes. See "Coordinated state in FoundationDB" in
  [cluster.md](cluster.md).
- After the loss of every node, a cluster whose nodes return with new
  names has no epoch. The reset needs an answer of the node of each lost
  LogServer. See "Loss of every node" in [cluster.md](cluster.md).
- `redwall_ra` has no function that changes its coordinators, and its
  machine has one version. See "Coordinated state in ra" in
  [cluster.md](cluster.md).
- `redwall_status:status/1` does not examine the fault tolerance of the
  system of a backend without the callback `coordinator_list/1`. If that
  system runs on a node of the cluster, `safe_to_stop` can have that node
  although its stop ends the coordinated state. `redwall_peace` and
  `redwall_ra` have the callback.
- The coordinators of two clusters on one node are two servers of peace
  with two ids. The clusters share no coordinator.
- The simulation runs two clusters on the same nodes only with
  ClusterControllers, and with a `redwall_cstate_local` process as the
  coordinated state of the second cluster. The second engine of the
  simulation, `redwall_storage_test_engine`, calls the engine `ets`.
- The recovery waits up to `lock_timeout_ms` (default 1,000 ms) for an old
  LogServer that does not answer.
- The tests of the recovery stop LogServers between steps. No test stops a
  process during a step.
- A LogServer keeps the records in memory, with every storage engine. A
  LogServer that stops loses the records. A cluster with the storage
  engine `ets` therefore starts without data after the stop of every
  node.
- The interface of a storage engine is that of the engine `ets`: the
  engine keeps the versions of the MVCC window. An engine on a disk
  needs a StorageServer that keeps these versions in memory and reads
  the engine at its start. Both are not built.
- The coordinated state does not record the storage engine. A
  StorageServer with another engine than the other StorageServers of
  its cluster starts. The status reports the problem
  `storage_engines_differ`.
- A LogServer discards a record only after every StorageServer of the
  list of the coordinated state has stored it, and only if the list has
  `pop_storages` StorageServers. Otherwise the memory of a LogServer
  grows with every record. See [Pop](log-server.md#pop).
- The number of records that wait in a LogServer has no limit.
- The slowest StorageServer limits the commits of the whole cluster. The
  target of its lag is 200 ms. A StorageServer that copies, or that has not
  reached the target since the start of the epoch, can fall behind without
  a limit. See "Limitations" in [commit-rate.md](commit-rate.md).
- The model of the recovery, the model of the Resolver and the model of
  the watch are separate. No model has two of the three.
- The models have no keys and values in the StorageServer, no tags, no
  clock and no election of a ClusterController. The model of the Resolver
  has a key range as a set of keys, without the bounds.
- The Recovery configs with 3 epochs take about 4 hours. They are not run
  for every change. See "When to run TLC" in
  [formal/README.md](../formal/README.md).
- The models are checked with 3 LogServers, a replication degree of 2, at
  most 3 epochs and 7 versions, and for the Resolver 2 keys and 3
  transactions.
- Sessions (`redwall_session`):
  - The lease of a worker depends on the clocks of two nodes: `grace_ms`
    on the clock of the ClusterController must be longer than
    `timeout_ms` on the clock of the worker. A node that is suspended
    does not report the end of its lease in time.
  - The keys of a session are tuples of the form
    `{'$redwall', session_key, _}`, in one key range for each session.
    A database with the kind `list` or `binary` has no key selector for
    them, and the tuple layer does not pack them.
  - A transaction that writes a key of a session without
    `redwall_session:check/2` or `redwall_session:set/4` can write the
    key after the end of the session. The key then stays in the database.
  - An application that changes an owned key without
    `redwall_session:set_owned/4` or `redwall_session:clear_owned/3` can
    leave a key that no transaction of redwall clears.
  - The owned keys of a session stay in the database until the cleanup
    has cleared them. The time has no bound while the cluster has no
    epoch or is overloaded. `redwall_session:get_owned/2` can return the
    value of an ended session in that time.
  - Each owned key uses the memory of two keys.
  - No benchmark has measured the cleanup. The default of 100 for
    `cleanup_batch` is a first value.
  - A ClusterController of a version without owned keys writes no end
    record. The owned keys of the sessions that it ends stay in the
    database.
  - A worker that stops does not end its session. The session ends
    after `grace_ms`, unless the application calls
    `redwall_session:close/2` before the stop.
  - `redwall_session:close/2` does not wait for the subscribers of the
    events or for the cleanup of the owned keys. A worker whose session
    was closed receives a new session only after a new start.
  - A ClusterController of a version without `redwall_session:close/2`
    does not know the request. The session then ends after `grace_ms`.
  - The ClusterController needs an epoch and a StorageServer of the list
    of the coordinated state to open or to end a session.
  - A session belongs to a worker process. redwall has no session for a
    client process.
  - `redwall_status:status/1` does not report the sessions.
  - The model `formal/Session.tla` has small bounds. Trace validation
    checks the simulation runs with sessions against the model, without
    the read of a client. In these runs, one virtual clock serves every
    node, no process subscribes to the events of a session, and no run
    resets the database. See [VERIFIED.md](../VERIFIED.md), `L1` to
    `L8`, `S1` to `S5`, `S7` to `S11` and `V4`. Trace validation does
    not cover the owned keys.
- redwall does not send a message again. In the simulation, a lost
  message to a LogServer stops the commits of the epoch until the next
  recovery.
