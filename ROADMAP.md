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
| Client with the function names of erlfdb | The basic functions, `select`, `get_mapped_range`, the tuple layer, idempotency ids, list keys and binary keys, range options, key selectors and watches |
| Status | Done: the health of a cluster and its fault tolerance in Erlang nodes (`redwall_status`) |
| Simulation with eta | 82 tests: kills, partitions, lost and delayed messages, a peace cluster with coordinators on the simulated disk, changes and replacements of the coordinators, and two clusters on the same nodes |
| Benchmark | Done for one computer with 7 nodes |
| etx | A separate application with the interface of `ets` on redwall, with its own unit tests and simulation |

Each new part goes into the simulation in the step that adds the part.

## Milestones

### Milestone 1: Recovery

The correctness of the design is in the recovery, so the recovery is built
before the commit path is complete.

- [x] Model the logging protocol and the recovery in TLA+ (paper, sections
      2.4.3 and 2.4.4).
- [x] Implement the coordinated state as a state machine for peace.
- [x] Implement the LogServer: it stores records in the order of the LSNs,
      keeps the Durable Version and the Known Committed Version, and stops
      when a Sequencer of a higher epoch locks it.
- [x] Implement the recovery in the Sequencer: lock the coordinated state,
      stop the old LogServers, compute the Recovery Version and the
      previous epoch's end version, copy the records between them, and
      write the coordinated state.
- [x] Implement a Proxy that commits a record without a conflict check.
- [x] Identify a LogServer in the coordinated state with a stable
      identifier, and find its process through a registry.
- [x] Run these parts under eta, with kills at every step of the recovery.
      Check the invariants of the model in the simulation: `Durable`,
      `NoLoss` and `UniqueVersions`.
- [x] Run the simulation with the network of eta: lost and delayed
      messages, and nodes that are cut off.
- [x] Run the coordinated state on a peace cluster in the simulation.
- [x] Require a disk for a coordinator (`redwall_peace`), give the
      coordinators a disk in the simulation, and start a killed
      coordinator again.
- [x] Replace a coordinator whose data is lost, and change the
      coordinators of a cluster: `redwall_peace:replace/2` and
      `redwall_peace:change/2`. Each process reads the list of the
      coordinators from a `persistent_term` of its node, and a read of
      the coordinated state writes a new list to the term.
- [x] Change and replace coordinators in the simulation, with faults,
      on the peace cluster of the simulation. The simulation found that
      a change must wait until every coordinator has applied the new
      configuration of peace (`redwall_peace`).
- [x] Run several clusters on one node: `redwall:start_cluster/2` and
      `redwall:stop_cluster/1`, a supervisor and derived names for each
      cluster (`redwall_cluster`), `redwall:open(#{cluster => Name})`,
      and a storage engine for each cluster. The simulation runs a
      second cluster on the worker nodes.
- [ ] Simulate two clusters that both have a peace cluster as the
      coordinated state, and change the coordinators of the second
      cluster.
- [x] Accept a backend of the coordinated state that another
      application defines (`redwall_cstate_backend`), so that a cluster
      can keep the coordinated state in a system other than peace.
      The application redwall has no dependency on such a system.
- [x] Keep the coordinated state in a ra cluster, with the application
      `coordinators/redwall_ra`. The application is in the repository of
      redwall and has its own dependencies.
- [x] Keep the coordinated state in a PostgreSQL database, with the
      application `coordinators/redwall_postgres`.
- [x] Keep the coordinated state in a FoundationDB database, with the
      application `coordinators/redwall_erlfdb`.
- [ ] Start a cluster again without an operator after the loss of every
      node, when the nodes return with new names.
- [x] Move peace out of the dependencies of redwall, to the application
      `coordinators/redwall_peace`.
- [ ] Decide whether a node keeps the list of the coordinators that it
      learned over its stop, as FoundationDB keeps the cluster file, so
      that the configuration of a node need not change after a change of
      the coordinators.
- [ ] Form the peace cluster of the coordinators without a call of the
      operator, for example from the list of the coordinators in the
      configuration of `redwall:start_cluster/2`. etx does this for its clusters. redwall
      has `redwall_peace:form/1` for the operator.

Done when: the simulation kills Sequencers, Proxies and LogServers during
commits and recoveries, and no run violates an invariant.

### Milestone 2: Transactions

- [x] Implement the Resolver with Algorithm 1 of the paper and an MVCC
      window.
- [x] Give a new epoch a first version that makes every transaction of the
      earlier epoch too old for the new Resolvers. The rule is from the
      FoundationDB source: the Recovery Version plus the versions of 100
      seconds.
- [x] Implement read versions in the Sequencer and the Proxy.
- [x] Raise the commit version with the time, as FoundationDB does.
- [x] Confirm that the epoch is live before a Proxy gives a read version.
- [x] Check key ranges in the Resolver, and read a key range from the
      StorageServer.
- [x] Add an operation that clears a key range: a mutation in the log
      record, a write range for the Resolver, and the removal of the keys
      in the StorageServer.
- [x] Collect the transactions of a short time into one batch with one
      commit version in the Proxy.
- [x] Close a batch at once when no batch is in progress, and share one
      confirmation among the requests for a read version.
- [ ] Change the time of a batch with the load, as FoundationDB does, and
      limit the bytes of a batch.
- [x] Find the cause of the p99.9 of a commit in the benchmark: garbage
      collections of the LogServer and of the Resolver, and the removal
      of old entries in the Resolver. The LogServer keeps its records in
      an ETS table now.
- [x] Keep the history of the Resolver in two ETS tables, chosen from a
      benchmark of three structures. See
      [docs/transactions.md](docs/transactions.md).
- [x] Keep the newest version of a key in the row of the key, and the
      older versions in a second table of the StorageServer, chosen from
      a benchmark of three layouts. See
      [docs/storage-server.md](docs/storage-server.md).
- [x] Add the client profile `ets` for the StorageServer with ETS
      tables, with a first backoff of 1 ms and a highest backoff of
      100 ms. The profile `default` has the values of FoundationDB.
- [ ] Add a client profile for each further store of the StorageServer,
      and choose its values from a benchmark.
- [ ] Decide the defaults of `retry_ms` (500 ms today, 35 ms in
      FoundationDB) and of the placement of the Sequencer, the Resolver
      and the Proxy (`spread` today) from the benchmark.
- [x] Compare keys with `==` in the Resolver and the StorageServer, as
      their ETS tables do. An integer and a float with the same value are
      one key. Before, a write of such a key stopped the process of the
      epoch.
- [x] Kill the Resolver in the simulation.
- [x] Implement a StorageServer that pulls records from the LogServers,
      answers reads at a version, and discards the records above the
      Recovery Version after a recovery.
- [x] Implement the recovery transaction (paper, section 2.4.4), without
      content.
- [x] Limit the versions in flight in the Sequencer, so that a discarded
      record has an LSN below every version of the next epoch.
- [x] Kill the StorageServer in the simulation and start a new one.
- [x] Run several StorageServers that each have every key, on one Erlang
      node or on several. The client reads from a StorageServer that
      answers.
- [x] Find a LogServer on another Erlang node through the registry.
- [x] Run a registry on each simulated node, and start each LogServer on
      its own simulated node, so that the simulation covers the exchange
      of names between registries.
- [x] Record the process of each LogServer in the coordinated state, as
      FoundationDB records the interface of each LogServer.
- [x] Reduce the time of the simulation suite: run each test in a node of
      its own, with several nodes at the same time.
- [ ] Find where a simulation run waits without the use of a processor,
      which is about 30% of the time of a run. The wait is not in the
      harness of redwall. A change of eta needs the agreement of the
      owner of eta.
- [x] Keep only the versions of the MVCC window in the StorageServer.
- [x] Write a client: get a read version, read, commit, retry on conflict.
      The client has the function names of erlfdb.
- [ ] Check strict serializability of client histories with Elle. The
      simulation checks its client histories with Porcupine (`make
      porcupine`). No check examines a history of real nodes.

Done when: a Jepsen test with a transactional workload passes under kills
and partitions.

### The API of erlfdb

The goal is that redwall replaces erlfdb in an application. The
application must change the module name and the two error tags
([docs/client.md](docs/client.md#error-tags)). The client has the basic
functions. The remaining parts, in the planned order:

- [x] `select/4`: evaluate an ETS match spec on a key range in the
      StorageServer with ETS tables. erlfdb has no such function.
- [x] `get_mapped_range/4,5` with the mapper of FoundationDB, and the
      tuple layer (`redwall_tuple`). The argument `{term, Term}` is
      reserved for a mapper that is an Erlang term.
- [ ] A mapper that is an Erlang term, for `get_mapped_range`. The
      design is open. FoundationDB has no such mapper.
- [ ] `get_mapped_range` with key selectors, `reverse`, a database as
      the first argument, and the fold and iterator forms of erlfdb.
- [ ] `select` for every key with a prefix, with `ets:select/2` and a
      bound prefix of the key, together with `get_range_startswith`.
- [ ] A count with a match spec, and a continuation for `select` with a
      limit.
- [x] `get_range/4` with `limit`, `reverse` and `snapshot`, key
      selectors and `get_key/2`, for a database with the kind `list` or
      `binary`. The StorageServer reads in the reverse order and applies
      the limit (`redwall_storage:scan/6`).
- [ ] Subspaces and the directory layer of erlfdb, which the item above
      makes possible.
- [ ] Decide the bounds of the keys for key selectors in a database
      with the kind `any`. The Erlang terms have no lowest and no highest
      term, so such a database has no key selectors.
- [x] Keys with the prefix property of the tuple layer: list keys and
      binary keys, the option `keys` of `open/1`, `redwall_key:range/1`,
      `get_range_startswith/2` and `clear_range_startswith/2`. Tuple
      keys of the form `{'$redwall', _, _}` are reserved.
- [ ] Decide whether `keys` has another default than `any`, and whether
      a database rejects the tuple keys of an application.
- [ ] An encoding of a term that keeps the order of the Erlang terms,
      for a storage engine with keys in the order of their bytes.
- [ ] The fold functions.
- [x] Idempotency ids: a transaction whose commit has no answer is not
      applied a second time (`automatic_idempotency`).
- [ ] An idempotency id that the application supplies, and the functions
      of FoundationDB for the result and the expiry of an id.
- [ ] Transaction options, for example `timeout` and `retry_limit`, and
      the limits of a transaction for time and size.
- [ ] `add_write_conflict_key`, `add_write_conflict_range` and
      `get_conflicting_keys`.
- [ ] Atomic operations, versionstamped keys and versionstamped values.
- [x] Watches, with the design of FoundationDB: `watch/2,3`,
      `get_and_watch/2`, `set_and_watch/3`, `clear_and_watch/2`,
      `has_watches/1`, and the functions for the future of a watch. The
      StorageServer answers a watch when the value of its key differs
      (`redwall_storage:watch_value/5`), and the client confirms the
      change with a read at a read version.
- [ ] Share one request among the watches of a database on one key, as
      the client of FoundationDB does (`watchValueMap`).
- [ ] Answer a watch in the StorageServer only for a record at or below
      the Known Committed Version, so that the client needs no read
      after the answer. The source of FoundationDB names this change in
      a comment of `watchValue`. A StorageServer of redwall learns the
      Known Committed Version only with the next record.
- [x] Futures for the reads, the commit and `on_error/2`, so that a
      transaction has several requests in progress, and `wait_for_any/1`
      waits for a read and for a watch.
- [ ] Tenants, and the functions for locality and statistics.
- [ ] `get_last_error/0`. erlfdb keeps the last error in the process
      dictionary, and an error that causes a retry is hidden by a later
      timeout error of the transaction. The design is open.
- [x] Shorten the start of a node from about 3 s to about 40 ms: a
      process that waits for the ClusterController, for the coordinated
      state or for an epoch reads again after 10 ms.
- [x] `open/0`: find the Proxy and the StorageServer on a node that runs
      the application with a worker and a StorageServer.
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

### Milestone 3: Scale and operations

- [x] Elect a ClusterController through the coordinated state. The
      ClusterController starts a Sequencer when a Sequencer, a LogServer,
      the Resolver or the Proxy fails.
- [x] Recruit LogServers on other nodes, through a worker on each node.
- [x] Make the Sequencer, the Resolver and the Proxy of an epoch one
      process. The process recruits its LogServers itself, so the wait of
      the Proxy for the names of its epoch is removed.
- [x] Record the process of each LogServer in the coordinated state, and
      remove the registry and its waits.
- [x] Let the worker start the candidate for the ClusterController of
      its node, as two linked processes. One process for both was
      considered and not done: the two state machines are simpler apart.
- [x] Name the module of the process of an epoch `redwall_epoch`. Its
      earlier name was `redwall_proxy`.
- [ ] Decide whether a candidate replaces the ClusterController only
      after a majority of the coordinators has no heartbeat, as in
      FoundationDB. Today one candidate without a connection to the
      ClusterController replaces it.
- [ ] Wait for the stop of the Sequencer of an abandoned attempt before
      the next attempt, so that the recovery of the next attempt does not
      fail on the recovery count.
- [ ] Send a message again after a lost message, or treat a lost message
      as a failed connection. Today a lost message costs the time limit
      of a call, and the simulation stops the loss of messages before its
      checks at the end of a run.
- [ ] Stop the Sequencer, the Resolver and the Proxy of an ended epoch.
- [x] Start the worker, with its candidate, and the StorageServer of a
      node in the application. `redwall:start_cluster/2` starts them
      from the configuration of a cluster.
- [x] Start the coordinator of a node in the application, from the
      configuration of a cluster.
- [x] Place each LogServer of an epoch on a worker of its own, when the
      ClusterController has several workers.
- [x] Report the health of a cluster and its fault tolerance in Erlang
      nodes (`redwall_status:status/1`).
- [x] Keep a list of the StorageServers of a cluster in the coordinated
      state. A StorageServer registers with the worker of its node, and
      the ClusterController records it. `redwall:open/0`, the peers of a
      copy and the status use the list.
- [x] Sessions of the workers, each with one key range
      (`redwall_session`). The ClusterController ends a session without
      a registration for `grace_ms`, and clears its key range in one
      transaction.
- [x] Run sessions in the simulation, with a check that no worker has
      a lease for a session whose end a leader has reported, and with
      cuts between a worker and the ClusterControllers.
- [x] Model the sessions, in the separate model `formal/Session.tla`,
      with clocks that differ, a leader of an earlier term, a write of
      a client at the time of the end of its session, and a
      transaction of a leader without a result.
- [x] Model the owned keys of a session, in the separate model
      `formal/Owned.tla`. [docs/owned-keys.md](docs/owned-keys.md) is the
      design.
- [x] Owned keys of a session: the functions of `redwall_session`, the
      cleanup by the ClusterController, and their simulation.
- [x] Use owned keys in `layers/redwall_registry`, with a stop of the
      supervisor in its simulation.
- [x] Add `redwall_session:close/2`, which ends a session without the wait
      for `grace_ms`, with its part of `formal/Session.tla`.
- [ ] Measure the cleanup of the owned keys with several values of
      `cleanup_batch`.
- [ ] Check the lease of a session with clocks that differ between the
      nodes, and check the events of a subscriber, in the simulation.
- [x] Validate the traces of the simulation runs with sessions against
      `formal/Session.tla`: 380 runs, and 8 planted defects that TLC
      rejects. The model now has registrations and answers as messages,
      and a transaction of a leader that commits after the leader has
      stopped its process.
- [ ] Add the read of a client to the trace of a run with sessions, and
      reach a late commit of a stopped transaction and a second worker
      process on one node in a validated run.
- [ ] End the session of a worker at the stop of the worker, without the
      wait for `grace_ms`.
- [ ] Remove a StorageServer from the list without a call of the
      operator, when its node does not start again.
- [ ] Start StorageServers through the ClusterController.
- [ ] Examine partitions in the status, and return the state of one
      moment.
- [ ] Decide the time after which a commit, a read or the determination
      of a commit result gives up. Today a client waits without a limit
      while the cluster has no epoch.
- [x] Start a cluster again after the stop of every node: a recovery
      that finds `replication` LogServers of the previous epoch lost
      resets the database. A cluster with the storage engine `ets`
      then starts without data. The reset is the default for LogServers
      in memory, which the log system records in the key `durability`. The log, the event `reset` of the
      ClusterController and the key `generation` of the status report a
      reset.
- [ ] Recover from a StorageServer after the loss of LogServers. A
      StorageServer that runs has the data up to its version. A recovery
      could start the new epoch from the data of the StorageServer with
      the highest version instead of a reset. The transactions above that
      version are lost, so the recovery must report them.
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
- [ ] Model the election and the recruitment in TLA+, or state why the
      recovery count makes a model unnecessary.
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
- [ ] Write the records of a LogServer to disk, and start a LogServer
      again from the disk.
- [x] Copy the data of a StorageServer from another StorageServer, so
      that a new StorageServer does not need every record of the
      LogServers of every epoch.
- [ ] Copy a part of the keys, and limit the time for which a peer keeps
      old versions for a copy.
- [x] Discard the records of a LogServer that every StorageServer has
      stored (the pop of FoundationDB). The ClusterController asks every
      StorageServer of the list of the coordinated state for its stored
      version, and sends the lowest one to the LogServers. A LogServer
      discards up to its Known Committed Version.
- [x] Treat the end version of an ended epoch as a Known Committed
      Version in the StorageServer, so that a new StorageServer on a
      cluster without commits copies the data of the last epoch.
- [ ] Send the Known Committed Version to the LogServers without a new
      record, for example with an empty record after a time without
      commits, as the proxies of FoundationDB do. On a cluster without
      commits, the Known Committed Version of an epoch that runs stays
      below the last record. The pop and the oldest version of a
      StorageServer wait for the next commit.
- [ ] Decide what a cluster does when every StorageServer with the
      discarded records has stopped and LogServers run. Today a new
      StorageServer applies no record, and the database is not reset.
- [ ] Report the popped versions and the number of records of the
      LogServers in `redwall_status:status/1`.
- [ ] Remove the LogServers of an ended epoch when no StorageServer needs
      them, and remove the epoch from the coordinated state.
- [ ] Add a DataDistributor and a Ratekeeper.

### Use case: a table in memory for the whole cluster

The goal is a storage backend in memory with low latency and high
throughput, which an application uses as it uses an ETS table, on every
node of the cluster. See [etx](https://github.com/jessestimpson/etx).

- [x] Keep the keys of the StorageServer in their order, in an ETS table
      of type `ordered_set`.
- [x] Read from the ETS table of the StorageServer in the process of the
      client, without a message to the StorageServer.
- [x] Keep the data of the StorageServer in memory, in ETS tables. This
      is the storage engine `ets`.
- [x] Write an interface that follows the functions of `ets`: the
      application etx, in its own repository. Its unit tests compare it
      with an ETS table of the type `ordered_set`.
- [x] State what a restart of every node loses with the storage engine
      `ets`: the data of every table. The coordinators write to disk,
      and the LogServers and the StorageServers do not.
- [ ] Decide whether this configuration gets LogServers on disk, or a
      rule for the start after the stop of every node.
- [ ] Measure the latency and the throughput of reads and of commits
      through etx, and compare them with an ETS table on one node. One
      measurement exists: `update_counter/3` of etx takes about 135 us
      with three nodes on one computer.
- [x] Read in the reverse order, so that `last/1` and `prev/2` of etx
      read one key.
- [ ] Count the keys of a range, so that `info(T, size)` of etx does
      not read every key.

## Verification work

- [x] Extend the model with the read version, the recovery transaction
      and the first version of an epoch.
- [x] Extend the model with the StorageServer and the rollback above the
      Recovery Version.
- [x] Model the Resolver, in the separate model `formal/Resolver.tla`.
- [x] Model the watch, in the separate model `formal/Watch.tla`, with
      the liveness property `Fires`.
- [x] Add watches to the simulation runs with ClusterControllers and to
      the runs with the pop, and check `watch_fires` in a run with
      faults after the harness has stopped the faults.
- [x] Add clears of the keys of the watches to the simulation. The
      value of a key then changes back, and `watch_change` needs another
      statement.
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
- [x] Validate traces of the implementation against the model, as peace
      does: `make trace`, for the logging protocol and the recovery of
      `Recovery.tla`. 220 runs, and 4 planted defects that TLC rejects.
- [x] Extend trace validation to the requests for a read version and to
      the StorageServer of `Recovery.tla`. 2 more planted defects that
      TLC rejects: `no_confirm` and `no_rollback`.
- [x] Compare, in trace validation, the records that a recovery copies
      to the new LogServers. TLC rejects the planted defect `no_copy`.
- [ ] Extend trace validation to the LogServer that answers a
      confirmation, and to a StorageServer after a copy from a peer.
- [x] Use keys of several types in the simulation, also keys that are
      equal and not identical. The keys of the simulation are packed
      tuples, and the simulation did not find the defect of such keys in
      the Resolver.
- [x] Add unit tests for `redwall_status` in redwall. Its tests are in
      etx.
- [x] Add a planted defect for `batch_depth` above 1, and one for the
      copy of a StorageServer in the simulation of redwall. The defects
      are `no_push_order` and `no_copy_rows`. `no_push_order` is not
      specific to `batch_depth` above 1: the simulation finds it at the
      same seed with a `batch_depth` of 1, because a Proxy also closes a
      batch at the end of the time of the batch.
- [x] Run mixed keys with ClusterControllers, with the pop and with a
      peace cluster in the simulation: 100 seeds in 3 tests.
- [x] Check the client histories of simulation runs for strict
      serializability with Porcupine, an external checker: 360 runs, and
      9 planted defects that Porcupine rejects.
- [x] Run the storage engine `ets` with preemption points of eta, so
      that a direct read of a client runs between two ETS calls of a
      StorageServer: 160 runs, and 1 planted defect that only these runs
      find.
- [ ] Find the two planted defects of the direct read that the runs with
      preemption points do not find: the version that is published
      before the rows, and the read without the second read of the row.
      See "Runs with preemption points" in `docs/verification.md`.
- [ ] Declare preemption points for the tables of `redwall_log` and
      `redwall_worker` and for the table of a transaction.
- [x] Make the statistics of two runs of the suite equal. Two runs
      differed by 1 in a few counters. The harness kills the temporary
      processes of a worker, of a ClusterController and of a
      StorageServer at the end of a run. The cause of the difference was
      another one: eta releases the processes of a run before it calls
      `terminate/1`, and the harness read the statistics in
      `terminate/1`. The harness now records them in `check_final/2`.
      Two runs of the 66 tests gave the same 29 statistics files.
