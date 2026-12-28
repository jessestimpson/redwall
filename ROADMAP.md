# Roadmap

redwall follows the design of FoundationDB as the paper describes it. See
[README.md](README.md) for the sources and [docs](docs/README.md) for
the design.

## Current status

State on 2026-11-25.

| Part | Status |
|---|---|
| TLA+ models of the logging protocol, the recovery, the Resolver and the watch | Done, checked with TLC |
| Coordinated state on peace | Done, in the application `coordinators/redwall_peace`. A coordinator keeps its data on a disk |
| LogServer | Done in memory. A LogServer discards the records that every StorageServer of the cluster has stored |
| Process of an epoch: Sequencer, Resolver and Proxy | Done, as one process |
| StorageServer | Done, with a copy from another StorageServer. A cluster is configured with a storage engine. The one engine, `ets`, keeps the data in ETS tables in memory |
| ClusterController and workers | Done: election, recruitment, one LogServer for each worker |
| Client with the function names of erlfdb | The basic functions, `select`, idempotency ids, list keys and binary keys, range options, key selectors and watches |
| Status | Done: the health of a cluster and its fault tolerance in Erlang nodes (`redwall_status`) |
| Simulation with eta | 82 tests: kills, partitions, disconnects and delayed messages, a peace cluster with coordinators on the simulated disk, changes and replacements of the coordinators, and two clusters on the same nodes |
| Benchmark | Done for one computer with 7 nodes |
| etx | Done: an application in `layers/etx` with the interface of `ets` on redwall, with its own unit tests and simulation |

Each new part goes into the simulation in the step that adds the part.

## Milestones

### Milestone 1: Recovery

The correctness of the design is in the recovery, so the recovery is built
before the commit path is complete.

#### Open

- [ ] Simulate two clusters that both have a peace cluster as the
      coordinated state, and change the coordinators of the second
      cluster.
- [ ] Start a cluster again without an operator after the loss of every
      node, when the nodes return with new names.
- [ ] Decide whether a node keeps the list of the coordinators that it
      learned over its stop, as FoundationDB keeps the cluster file, so
      that the configuration of a node need not change after a change of
      the coordinators.
- [ ] Form the peace cluster of the coordinators without a call of the
      operator, for example from the list of the coordinators in the
      configuration of `redwall:start_cluster/2`. etx does this for its clusters. redwall
      has `redwall_peace:form/1` for the operator.

#### Done

- Model the logging protocol and the recovery in TLA+ (paper, sections 2.4.3
  and 2.4.4).
- Implement the coordinated state as a state machine for peace.
- Implement the LogServer: it stores records in the order of the LSNs, keeps
  the Durable Version and the Known Committed Version, and stops when a
  Sequencer of a higher epoch locks it.
- Implement the recovery in the Sequencer: lock the coordinated state, stop
  the old LogServers, compute the Recovery Version and the previous epoch's
  end version, copy the records between them, and write the coordinated state.
- Implement a Proxy that commits a record without a conflict check.
- Identify a LogServer in the coordinated state with a stable identifier, and
  find its process through a registry.
- Run these parts under eta, with kills at every step of the recovery.
- Run the simulation with the network of eta: lost and delayed messages, and
  nodes that are cut off.
- Run the coordinated state on a peace cluster in the simulation.
- Require a disk for a coordinator (`redwall_peace`), give the coordinators a
  disk in the simulation, and start a killed coordinator again.
- Replace a coordinator whose data is lost, and change the coordinators of a
  cluster: `redwall_peace:replace/2` and `redwall_peace:change/2`.
- Change and replace coordinators in the simulation, with faults, on the peace
  cluster of the simulation.
- Run several clusters on one node: `redwall:start_cluster/2` and
  `redwall:stop_cluster/1`, a supervisor and derived names for each cluster
  (`redwall_cluster`), `redwall:open(#{cluster => Name})`, and a storage
  engine for each cluster.
- Accept a backend of the coordinated state that another application defines
  (`redwall_cstate_backend`), so that a cluster can keep the coordinated state
  in a system other than peace.
- Keep the coordinated state in a ra cluster, with the application
  `coordinators/redwall_ra`.
- Keep the coordinated state in a PostgreSQL database, with the application
  `coordinators/redwall_postgres`.
- Keep the coordinated state in a FoundationDB database, with the application
  `coordinators/redwall_erlfdb`.
- Move peace out of the dependencies of redwall, to the application
  `coordinators/redwall_peace`.

Done when: the simulation kills Sequencers, Proxies and LogServers during
commits and recoveries, and no run violates an invariant.

### Milestone 2: Transactions

#### Open

- [ ] Change the time of a batch with the load, as FoundationDB does, and
      limit the bytes of a batch.
- [ ] Add a client profile for each further store of the StorageServer,
      and choose its values from a benchmark.
- [ ] Decide the defaults of `retry_ms` (500 ms today, 35 ms in
      FoundationDB) and of the placement of the Sequencer, the Resolver
      and the Proxy (`spread` today) from the benchmark.
- [ ] Find where a simulation run waits without the use of a processor,
      which is about 30% of the time of a run. The wait is not in the
      harness of redwall. A change of eta needs the agreement of the
      owner of eta.
- [ ] Check strict serializability of client histories with Elle. The
      simulation checks its client histories with Porcupine (`make
      porcupine`). No check examines a history of real nodes.

#### Done

- Implement the Resolver with Algorithm 1 of the paper and an MVCC window.
- Give a new epoch a first version that makes every transaction of the earlier
  epoch too old for the new Resolvers.
- Implement read versions in the Sequencer and the Proxy.
- Raise the commit version with the time, as FoundationDB does.
- Confirm that the epoch is live before a Proxy gives a read version.
- Check key ranges in the Resolver, and read a key range from the
  StorageServer.
- Add an operation that clears a key range: a mutation in the log record, a
  write range for the Resolver, and the removal of the keys in the
  StorageServer.
- Collect the transactions of a short time into one batch with one commit
  version in the Proxy.
- Close a batch at once when no batch is in progress, and share one
  confirmation among the requests for a read version.
- Find the cause of the p99.9 of a commit in the benchmark: garbage
  collections of the LogServer and of the Resolver, and the removal of old
  entries in the Resolver.
- Keep the history of the Resolver in two ETS tables, chosen from a benchmark
  of three structures.
- Keep the newest version of a key in the row of the key, and the older
  versions in a second table of the StorageServer, chosen from a benchmark of
  three layouts.
- Add the client profile `ets` for the StorageServer with ETS tables, with a
  first backoff of 1 ms and a highest backoff of 100 ms.
- Compare keys with `==` in the Resolver and the StorageServer, as their ETS
  tables do.
- Kill the Resolver in the simulation.
- Implement a StorageServer that pulls records from the LogServers, answers
  reads at a version, and discards the records above the Recovery Version
  after a recovery.
- Implement the recovery transaction (paper, section 2.4.4), without content.
- Limit the versions in flight in the Sequencer, so that a discarded record
  has an LSN below every version of the next epoch.
- Kill the StorageServer in the simulation and start a new one.
- Run several StorageServers that each have every key, on one Erlang node or
  on several.
- Find a LogServer on another Erlang node through the registry.
- Run a registry on each simulated node, and start each LogServer on its own
  simulated node, so that the simulation covers the exchange of names between
  registries.
- Record the process of each LogServer in the coordinated state, as
  FoundationDB records the interface of each LogServer.
- Reduce the time of the simulation suite: run each test in a node of its own,
  with several nodes at the same time.
- Keep only the versions of the MVCC window in the StorageServer.
- Write a client: get a read version, read, commit, retry on conflict.

Done when: a Jepsen test with a transactional workload passes under kills
and partitions.

### The API of erlfdb

The goal is that redwall replaces erlfdb in an application. The
application must change the module name and the two error tags
([docs/client.md](docs/client.md#error-tags)). The client has the basic
functions. The remaining parts, in the planned order:

#### Open

- [ ] `select` for every key with a prefix, with `ets:select/2` and a
      bound prefix of the key, together with `get_range_startswith`.
- [ ] A count with a match spec, and a continuation for `select` with a
      limit.
- [ ] Subspaces and the directory layer of erlfdb, which the key selectors
      of `get_range/4` make possible.
- [ ] Decide the bounds of the keys for key selectors in a database
      with the kind `any`. The Erlang terms have no lowest and no highest
      term, so such a database has no key selectors.
- [ ] Decide whether `keys` has another default than `any`, and whether
      a database rejects the tuple keys of an application.
- [ ] An encoding of a term that keeps the order of the Erlang terms,
      for a storage engine with keys in the order of their bytes.
- [ ] The fold functions.
- [ ] An idempotency id that the application supplies, and the functions
      of FoundationDB for the result and the expiry of an id.
- [ ] Transaction options, for example `timeout` and `retry_limit`, and
      the limits of a transaction for time and size.
- [ ] `add_write_conflict_key`, `add_write_conflict_range` and
      `get_conflicting_keys`.
- [ ] Atomic operations, versionstamped keys and versionstamped values.
- [ ] Share one request among the watches of a database on one key, as
      the client of FoundationDB does (`watchValueMap`).
- [ ] Answer a watch in the StorageServer only for a record at or below
      the Known Committed Version, so that the client needs no read
      after the answer. The source of FoundationDB names this change in
      a comment of `watchValue`. A StorageServer of redwall learns the
      Known Committed Version only with the next record.
- [ ] Tenants, and the functions for locality and statistics.
- [ ] `get_last_error/0`. erlfdb keeps the last error in the process
      dictionary, and an error that causes a retry is hidden by a later
      timeout error of the transaction. The design is open.
- [ ] Find the Proxy and the StorageServers from the coordinators in
      `open`, on a node without a worker.
- [ ] Client options for the read version, not planned soon:
  - [ ] A cache of the read version in the client, as `USE_GRV_CACHE` of
        FoundationDB. A read can then miss a commit that was
        acknowledged in the time of the cache.
  - [ ] A read version without the confirmation of the LogServers, as
        `CAUSAL_READ_RISKY` of FoundationDB.
- [ ] Run the test suite of erlfdb against redwall. A test that matches
      an error tag of erlfdb needs a translation of the tag.

#### Done

- The read version batcher: the transactions of a node share the requests
  for a read version (`readVersionBatcher` of FoundationDB).
- `select/4`: evaluate an ETS match spec on a key range in the StorageServer
  with ETS tables. erlfdb has no such function.
- The tuple layer, in the application `layers/redwall_tuple`.
- `get_range/4` with `limit`, `reverse` and `snapshot`, key selectors and
  `get_key/2`, for a database with the kind `list` or `binary`.
- Keys with the prefix property of the tuple layer: list keys and binary keys,
  the option `keys` of `open/1`, `redwall_key:range/1`,
  `get_range_startswith/2` and `clear_range_startswith/2`.
- Idempotency ids: a transaction whose commit has no answer is not applied a
  second time (`automatic_idempotency`).
- Watches, with the design of FoundationDB: `watch/2,3`, `get_and_watch/2`,
  `set_and_watch/3`, `clear_and_watch/2`, `has_watches/1`, and the functions
  for the future of a watch.
- Futures for the reads, the commit and `on_error/2`, so that a transaction
  has several requests in progress, and `wait_for_any/1` waits for a read and
  for a watch.
- Shorten the start of a node from about 3 s to about 40 ms: a process that
  waits for the ClusterController, for the coordinated state or for an epoch
  reads again after 10 ms.
- `open/0`: find the Proxy and the StorageServer on a node that runs the
  application with a worker and a StorageServer.

### Milestone 3: Scale and operations

#### Open

**ClusterController and recovery**

- [ ] Decide whether a candidate replaces the ClusterController only
      after a majority of the coordinators has no heartbeat, as in
      FoundationDB. Today one candidate without a connection to the
      ClusterController replaces it.
- [ ] Wait for the stop of the Sequencer of an abandoned attempt before
      the next attempt, so that the recovery of the next attempt does not
      fail on the recovery count.
- [ ] Stop the Sequencer, the Resolver and the Proxy of an ended epoch.
- [ ] Model the election and the recruitment in TLA+, or state why the
      recovery count makes a model unnecessary.
- [ ] Remove the LogServers of an ended epoch when no StorageServer needs
      them, and remove the epoch from the coordinated state.

**Sessions**

- [ ] Measure the cleanup of the owned keys with several values of
      `cleanup_batch`.
- [ ] Check the lease of a session with clocks that differ between the
      nodes, and check the events of a subscriber, in the simulation.
- [ ] Add the read of a client to the trace of a run with sessions, and
      reach a late commit of a stopped transaction and a second worker
      process on one node in a validated run.
- [ ] End the session of a worker at the stop of the worker, without the
      wait for `grace_ms`.

**StorageServers and status**

- [ ] Start StorageServers through the ClusterController.
- [ ] Remove a StorageServer from the list without a call of the
      operator, when its node does not start again.
- [ ] Copy a part of the keys, and limit the time for which a peer keeps
      old versions for a copy.
- [ ] Examine partitions in the status, and return the state of one
      moment.
- [ ] Report the popped versions and the number of records of the
      LogServers in `redwall_status:status/1`.

**Data on a disk and loss of data**

- [ ] Keep the data over the stop of every node. This needs LogServers
      or StorageServers on disk.
  - [x] Configure a cluster with a storage engine: the behaviour
        `redwall_storage_engine`, the engine `ets` with the present
        properties, the setting `storage_engine`, and the engine in the
        status.
  - [ ] Divide the StorageServer as FoundationDB does: the versions of
        the MVCC window in memory, and older versions in the engine. The
        interface of an engine changes for this.
  - [ ] Read the data of an engine at the start of a StorageServer.
  - [ ] Write a storage engine on a disk, for data that does not fit in
        memory.
  - [ ] Record the storage engine in the coordinated state, and refuse
        a StorageServer with another engine.
- [ ] Write the records of a LogServer to disk, and start a LogServer
      again from the disk.
- [ ] Recover from a StorageServer after the loss of LogServers. A
      StorageServer that runs has the data up to its version. A recovery
      could start the new epoch from the data of the StorageServer with
      the highest version instead of a reset. The transactions above that
      version are lost, so the recovery must report them.
- [ ] Decide what a cluster does when every StorageServer with the
      discarded records has stopped and LogServers run. Today a new
      StorageServer applies no record, and the database is not reset.

**Scale**

- [ ] Shard the key space over StorageServers, with tags on log records:
  - [ ] A shard map from a key range to a team of StorageServers, fixed
        at the start of the cluster.
  - [ ] Tags on the mutations of a log record, and a tail request of a
        StorageServer for its tag.
  - [ ] A cache of the shard map in the client, and a read of a key range
        over several shards.
  - [ ] The copy of records in a recovery for each tag, in the code and in
        the model.
  - [ ] The shard map in system keys, changed by transactions, and the
        move of a shard between StorageServers.
- [ ] Decide how redwall scales the conflict check and the entry point
      for clients. The Sequencer, the Resolver and the Proxy of an epoch
      are one process, so the items "more than one Proxy" and "more than
      one Resolver" of FoundationDB do not apply in their form.
- [ ] Add a DataDistributor and a Ratekeeper.

**Commits and simulation**

- [ ] Decide the time after which a commit, a read or the determination
      of a commit result gives up. Today a client waits without a limit
      while the cluster has no epoch.
- [ ] Send the Known Committed Version to the LogServers without a new
      record, for example with an empty record after a time without
      commits, as the proxies of FoundationDB do. On a cluster without
      commits, the Known Committed Version of an epoch that runs stays
      below the last record. The pop and the oldest version of a
      StorageServer wait for the next commit.
- [ ] Remove the dependence of the simulation on the order of pids. The
      harness lists the StorageServers in the order of their pids
      (`lists:sort(ets:match(Tab, {{storage, '_'}, '$1', '_', '$2'}))` in
      `dst/redwall_dst.erl`, in 2 places), and the node of a client
      follows that list. The Erlang VM reuses pid values after it has
      created about 1,048,576 processes, and the order of pids is then
      not the order of creation. Found on 2026-11-25:
      `pop_determinism_test_` with 45 seeds fails near its end, and
      passes with its 6 seeds. The correction is an order by the place
      of the StorageServer. It changes the trace of every seed, so the
      statistics of [docs/verification.md](docs/verification.md) must
      be measured again. Other sorts of pids in `src/` and `dst/` must
      be searched for. eta reports the condition as `sched.pid_reuse`.
      `make dst-serial` runs every test in one VM and can reach the
      limit; this was not checked.

#### Done

- Elect a ClusterController through the coordinated state.
- Recruit LogServers on other nodes, through a worker on each node.
- Make the Sequencer, the Resolver and the Proxy of an epoch one process.
- Record the process of each LogServer in the coordinated state, and remove
  the registry and its waits.
- Let the worker start the candidate for the ClusterController of its node, as
  two linked processes.
- Name the module of the process of an epoch `redwall_epoch`.
- Treat a lost message as a failed connection.
- Start the worker, with its candidate, and the StorageServer of a node in the
  application.
- Start the coordinator of a node in the application, from the configuration
  of a cluster.
- Place each LogServer of an epoch on a worker of its own, when the
  ClusterController has several workers.
- Report the health of a cluster and its fault tolerance in Erlang nodes
  (`redwall_status:status/1`).
- Keep a list of the StorageServers of a cluster in the coordinated state.
- Sessions of the workers (`redwall_session`).
- Run sessions in the simulation, with a check that no worker has a lease for
  a session whose end a leader has reported, and with cuts between a worker
  and the ClusterControllers.
- Model the sessions, in the separate model `formal/Session.tla`, with clocks
  that differ, a leader of an earlier term, and a transaction of a leader
  without a result.
- Model the owned keys of a session, in the separate model `formal/Owned.tla`.
  [docs/owned-keys.md](docs/owned-keys.md) is the design.
- Owned keys of a session: the functions of `redwall_session`, the cleanup by
  the ClusterController, and their simulation.
- Use owned keys in `layers/redwall_registry`.
- Add `redwall_session:close/2`, which ends a session without the wait for
  `grace_ms`, with its part of `formal/Session.tla`.
- Validate the traces of the simulation runs with sessions against
  `formal/Session.tla`: 380 runs, and 8 planted defects that TLC rejects.
- Start a cluster again after the stop of every node: a recovery that finds
  `replication` LogServers of the previous epoch lost resets the database.
- Copy the data of a StorageServer from another StorageServer, so that a new
  StorageServer does not need every record of the LogServers of every epoch.
- Discard the records of a LogServer that every StorageServer has stored (the
  pop of FoundationDB).
- Treat the end version of an ended epoch as a Known Committed Version in the
  StorageServer, so that a new StorageServer on a cluster without commits
  copies the data of the last epoch.

### Use case: a table in memory for the whole cluster

The goal is a storage backend in memory with low latency and high
throughput, which an application uses as it uses an ETS table, on every
node of the cluster. See [etx](layers/etx).

#### Open

- [ ] Decide whether this configuration gets LogServers on disk, or a
      rule for the start after the stop of every node.
- [ ] Measure the latency and the throughput of reads and of commits
      through etx, and compare them with an ETS table on one node. One
      measurement exists: `update_counter/3` of etx takes about 135 us
      with three nodes on one computer.
- [ ] Count the keys of a range, so that `info(T, size)` of etx does
      not read every key.

#### Done

- Keep the keys of the StorageServer in their order, in an ETS table of type
  `ordered_set`.
- Read from the ETS table of the StorageServer in the process of the client,
  without a message to the StorageServer.
- Keep the data of the StorageServer in memory, in ETS tables.
- Write an interface that follows the functions of `ets`: the application
  `layers/etx`.
- State what a restart of every node loses with the storage engine `ets`: the
  data of every table.
- Read in the reverse order, so that `last/1` and `prev/2` of etx read one
  key.

## Verification work

### Open

- [ ] Add keys and values to the model of the StorageServer, so that the
      model has the value that a client reads.
- [ ] Add the pop to `formal/Recovery.tla`: an action that discards the
      records of a LogServer at or below its Known Committed Version and
      at or below the version of the StorageServer. The model has no
      pop.
- [ ] Model the copy of records to a subset of the new LogServers. The
      model copies each record to every new LogServer.
- [ ] Reduce the time of the Recovery configs with 3 epochs, which is
      about 4 hours. Until then, run them as `formal/README.md` states
      under "When to run TLC".
- [ ] Extend trace validation to the LogServer that answers a
      confirmation, and to a StorageServer after a copy from a peer.
- [ ] Find the two planted defects of the direct read that the runs with
      preemption points do not find: the version that is published
      before the rows, and the read without the second read of the row.
      See "Runs with preemption points" in `docs/verification.md`.
- [ ] Declare preemption points for the tables of `redwall_log` and
      `redwall_worker` and for the table of a transaction.

### Done

- Extend the model with the read version, the recovery transaction and the
  first version of an epoch.
- Extend the model with the StorageServer and the rollback above the Recovery
  Version.
- Model the Resolver, in the separate model `formal/Resolver.tla`.
- Model the watch, in the separate model `formal/Watch.tla`, with the liveness
  property `Fires`.
- Add watches to the simulation runs with ClusterControllers and to the runs
  with the pop, and check `watch_fires` in a run with faults after the harness
  has stopped the faults.
- Add clears of the keys of the watches to the simulation.
- Validate traces of the implementation against the model, as peace does:
  `make trace`, for the logging protocol and the recovery of `Recovery.tla`.
- Extend trace validation to the requests for a read version and to the
  StorageServer of `Recovery.tla`.
- Compare, in trace validation, the records that a recovery copies to the new
  LogServers.
- Use keys of several types in the simulation, also keys that are equal and
  not identical.
- Add unit tests for `redwall_status` in redwall.
- Add a planted defect for `batch_depth` above 1, and one for the copy of a
  StorageServer in the simulation of redwall.
- Run mixed keys with ClusterControllers, with the pop and with a peace
  cluster in the simulation: 100 seeds in 3 tests.
- Check the client histories of simulation runs for strict serializability
  with Porcupine, an external checker: 360 runs, and 9 planted defects that
  Porcupine rejects.
- Run the storage engine `ets` with preemption points of eta, so that a direct
  read of a client runs between two ETS calls of a StorageServer: 160 runs,
  and 1 planted defect that only these runs find.
- Make the statistics of two runs of the suite equal.
