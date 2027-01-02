<img src="assets/redwall.svg" alt="Redwall logo" width="160">

# Redwall

[![CI](https://github.com/jessestimpson/redwall/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jessestimpson/redwall/actions/workflows/ci.yml)
[![Model check](https://github.com/jessestimpson/redwall/actions/workflows/model.yml/badge.svg?branch=main)](https://github.com/jessestimpson/redwall/actions/workflows/model.yml)
[![Nightly sweep](https://github.com/jessestimpson/redwall/actions/workflows/nightly.yml/badge.svg?branch=main)](https://github.com/jessestimpson/redwall/actions/workflows/nightly.yml)

Redwall is a transactional key-value store in Erlang. It implements the
transaction system of FoundationDB, following this paper:

> Zhou et al., "FoundationDB: A Distributed Unbundled Transactional Key
> Value Store", SIGMOD 2021.

A transaction has strict serializability. The client reads at a read version,
and if another transaction has written a key that the transaction read, the
commit fails and must be retried.

The cluster is formed via a quorum of coordinators in a consensus system. Redwall
itself has no dependencies, but does require you to bring your own consensus, with
some choices being provided within this repository, in [coordinators/](coordinators):

- [redwall_peace](coordinators/redwall_peace): Flexible Paxos via [peace](https://github.com/jessestimpson/peace).
  Redwall is rigorously tested using peace, and not the others.
- [redwall_postgres](coordinators/redwall_postgres): Consensus via an existing PostgreSQL
  database.
- [redwall_erlfdb](coordinators/redwall_erlfdb): Consensus via an existing FoundationDB
  database.
- [redwall_ra](coordinators/redwall_ra): Raft consensus via [ra](https://github.com/rabbitmq/ra)

At its current stage of development, Redwall is focused on in-memory use cases
embedded into your application's Erlang and Elixir runtime. Durability is not yet provided.

The directory [layers/](layers) has some applications built on Redwall:

- [redwall_registry](layers/redwall_registry): A process registry for a
  cluster of BEAM nodes.
- [etx](layers/etx): The interface of `ets` for a table shared in a cluster.
- [redwall_tuple](layers/redwall_tuple): The tuple layer of FoundationDB for binary keys.

## Verified properties

[VERIFIED.md](VERIFIED.md) lists the properties of redwall that a
mechanical check supports. Each entry states the property, the method that
checked it and the bound of the check. The file also lists the
assumptions, the entries of peace that redwall relies on, and the most
important properties that are not verified.

A reader who has a question about the behavior of Redwall should read
VERIFIED.md first.

## Status

> [!WARNING]
> Redwall is in development. It keeps all data in memory, and a full shutdown
> of the cluster loses the data.

| Part | Status |
|---|---|
| Transactions: read versions, commits, conflict checks | Done |
| Recovery after the failure of a role | Done |
| Election of a ClusterController, and recruitment of the roles on the nodes | Done |
| Replication of the data on several nodes | Done, in memory. Each StorageServer has every key, and every member of the epoch has a record before its commit is acknowledged |
| Selection of a storage engine for a cluster | Done: the interface of an engine, and the setting `storage_engine`. Redwall has one engine, `ets`, with the data in memory |
| Data on disk | Not done. No storage engine writes to disk, and the log of a StorageServer does not. Only the Coordinators write to disk |
| Shards of the key space | Not done |
| The whole API of erlfdb | In progress. See [docs/limitations.md](docs/limitations.md) |

## Example

The Redwall application starts in an idle state. Your application must start
a cluster with `redwall:start_cluster/2`, with the name of the cluster and
its configuration. More than one cluster can exist at the same time. Clusters
can be independently organized across a set of nodes as you see fit.

In this example, we'll start the cluster `main` on a single node called `a@host`,
which expects to be one of a cluster of 3 nodes.

The config `coordinator`, `worker`, and `storage` each define a separate role of
a process in Redwall. `coordinators` defines the set of nodes expected in the cluster.

This example uses `redwall_peace` for the coordinators' consensus.

```erlang
{deps, [
    {redwall, {git, "https://github.com/jessestimpson/redwall.git", {branch, "main"}}},
    {redwall_peace,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "coordinators/redwall_peace"}}
]}.
```

On `a@host`:

```erlang
{ok, _} = application:ensure_all_started(redwall_peace),
{ok, _} = redwall:start_cluster(main, #{
    coordinators => redwall_peace:coordinators([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}]),
    coordinator => #{id => {c1, 'a@host'}, dir => "/var/lib/redwall/coordinator"},
    worker => #{candidate => #{min_workers => 2}},
    storage => #{}
}).
```

The nodes `b@host` and `c@host` must also start the cluster with a `coordinator`, `worker`,
and `storage` in the same manner, but with the ids `{c2, 'b@host'}` and `{c3, 'c@host'}`,
and the same `coordinators`.

Once the Redwall cluster is created, the cluster can be formed:

1. Start the cluster on each node.
2. Call `redwall_peace:form([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}])`
   once, on one node.

The cluster is now ready to process transactions:

```erlang
Db = redwall:open(#{cluster => main}),
redwall:transactional(Db, fun(Tx) ->
    Balance = redwall:wait(redwall:get(Tx, account)),
    redwall:set(Tx, account, Balance + 1)
end).
```

The `transactional/2` function implements the retries necessary in an Optimistic Concurrency Control
system. [docs/cluster.md](docs/cluster.md) has every option of the start, and
[docs/client.md](docs/client.md) has the functions of the client.

## Bring your own consensus

The transaction system of Redwall can run fully in memory, with the
consensus provided by a database that you already operate. The nodes of
the application then need no disk for Redwall, and you operate no second
consensus system.

This is possible because Redwall needs consensus only for the coordinated
state, which is one small record:

- Redwall writes the record in a recovery, in the election of a
  ClusterController, and when the list of the StorageServers changes. While
  the cluster commits, it also writes a version limit to the record, at most
  once in 30 minutes with the defaults.
- Each worker, candidate and StorageServer reads the record at an
  interval. The default is 1 s for a worker and a candidate, and 5 s for
  a StorageServer that follows an epoch. A process that waits for an
  epoch reads more often.
- A commit does not wait for the coordinators. If your consensus database is
  not available, commits continue for 30 to 60 minutes with the defaults, if
  no recovery is necessary in that time. Commits then stop until the database
  is available. See [Versions after a
  reset](docs/recovery.md#versions-after-a-reset).

[redwall_postgres](coordinators/redwall_postgres) keeps
the record in one row of a PostgreSQL database. You can add it to the
dependencies instead of `redwall_peace` as shown in the example above,
and start the cluster on each node:

```erlang
{ok, _} = application:ensure_all_started(redwall_postgres),
{ok, _} = redwall:start_cluster(main, #{
    coordinators => redwall_postgres:coordinators(<<"main">>),
    coordinator => #{
        host => "db.example.com",
        username => "app",
        password => fun() -> os:getenv("DB_PASSWORD") end,
        database => "app"
    },
    worker => #{candidate => #{min_workers => 2}},
    storage => #{}
}).
```

The application [redwall_erlfdb](coordinators/redwall_erlfdb) keeps the
record in one key of a FoundationDB database:

```erlang
    coordinators => redwall_erlfdb:coordinators(<<"main">>),
    coordinator => #{cluster_file => "/etc/foundationdb/fdb.cluster"},
```

For another database, write a module with the behaviour
[`redwall_cstate_backend`](src/redwall_cstate_backend.erl). The module
has two required functions:

| Function | Requirement |
|---|---|
| `read/2` | Returns the record with a linearizable read |
| `propose/3` | Replaces the record with the result of `redwall_cstate:transition/2` in one atomic step |

Some use cases for this approach:

- **A database cache.** Keep the rows that the application reads often in
  Redwall, on the nodes of the application. A transaction reads and
  updates several cached rows with strict serializability, and a watch
  reports a change of a row. The database stays the source of the data,
  so the application can fill an empty cache again.
- **A process registry.** Map names to process identifiers across the
  nodes of the application. A transaction registers a name only if the
  name is free. With [sessions](docs/cluster.md#sessions), the
  ClusterController itself keeps the keys up to date in the presence of
  a `nodedown`. The application [redwall_registry](layers/redwall_registry)
  is such a registry.
- **Rate limiting.** Increment counters cluster-wide for incoming traffic
  and use those values to make decisions about rejecting requests beyond
  a certain application-specified rate.

Limitations of this approach:

- The database keeps only the coordinated state. The data of redwall is
  lost after the stop of every node, and can be lost after the stop of 2
  nodes at the same time. The cluster then starts again without data. See
  [docs/recovery.md](docs/recovery.md#reset-after-the-loss-of-the-members).
- That start needs Erlang nodes with the names of the lost nodes. If
  every node returns with a new name, the cluster has no epoch until an
  operator removes the record of the cluster. See
  [Loss of every node](docs/cluster.md#loss-of-every-node).
- While the database is not available, Redwall cannot complete a recovery
  or elect a ClusterController. But it can still commit as long as a recovery
  is not needed.
- Redwall is verified with `redwall_peace`. Other coordinator backends are
  minimally tested.

[docs/cluster.md](docs/cluster.md#backend-of-the-coordinated-state) has
the complete interface.

## Features

### Data and transactions

| Feature | Description |
|---|---|
| Transactions | Reads of keys and of key ranges, sets, clears and clears of key ranges, with optimistic concurrency control and an MVCC window of 5 seconds |
| Ordered keys | A key is an Erlang term, and the keys are in the order of Erlang terms. The tuple layer of erlfdb is the application [redwall_tuple](layers/redwall_tuple) |
| Range reads | `redwall:get_range/4` has the options `limit` and `reverse` of erlfdb, and `redwall:get_key/2` resolves a key selector. The StorageServer reads only the keys of the result |
| Reads without a message | With the storage engine `ets`, a client on the node of a StorageServer reads the ETS tables of the StorageServer in its own process |
| [Futures](docs/client.md#futures) | A read, a commit and `on_error/2` return a future, as in erlfdb. A transaction can start several reads before it waits for the first one |
| [Watches](docs/client.md#watches) | `redwall:watch/2` returns a future that becomes ready when the value of a key changes, as a watch of FoundationDB does |
| [Select](docs/storage-server.md#select) | `redwall:select/4` evaluates an ETS match spec on a key range in the StorageServer. FoundationDB has no such read |
| [Atomic operations](docs/client.md#atomic-operations) | An atomic operation, for example `redwall:add/3`, changes a value without a read. Two transactions with an atomic operation on one key do not conflict |
| [Versionstamps](docs/client.md#versionstamps) | The database puts the commit version of a transaction in a key, in a value, or in both with `redwall:set_versionstamped_key_value/3` |
| [Idempotency ids](docs/client.md#idempotency-ids) | A transaction whose commit has no answer is not applied a second time |

### Clusters and operations

| Feature | Description |
|---|---|
| Fault tolerance | Each acknowledged commit is on every member of the epoch, and every StorageServer that has caught up is a member. The cluster keeps its data while one member runs. The cluster starts a new epoch after the failure of a role. A new StorageServer copies the data from a member |
| [Sessions](docs/cluster.md#sessions) | A worker holds a session with the ClusterController (`redwall_session`). A node that stops can end its session at once with `redwall_session:close/2`. FoundationDB has no such feature |
| [Owned keys](docs/cluster.md#owned-keys) | A session can own keys of the application. The ClusterController clears the owned keys after the end of the session. (This feature was created with process registries in mind) |
| [Storage engine](docs/storage-server.md#the-storage-engine) | A cluster is configured with a storage engine, as a cluster of FoundationDB is. The engine `ets` keeps the data in ETS tables in memory. A module with the behaviour `redwall_storage_engine` is another engine |
| [Status](docs/cluster.md#status) | `redwall_status:status/1` returns the health of a cluster, the number of nodes that can fail, and the nodes that are safe to stop |
| Several clusters on one node | `redwall:start_cluster/2` and `redwall:stop_cluster/1` start and stop a cluster. Each cluster has its own coordinators, roles, data and storage engine. The application reads no application environment |
| [Change of the coordinators](docs/cluster.md#change-of-the-coordinators) | `redwall_peace:change/2` changes the coordinators of a running cluster, and `redwall_peace:replace/2` replaces a coordinator that lost its data. Each node learns the new list from the coordinated state |

## Architecture

| Role in the paper | Function | Module |
|---|---|---|
| Coordinators | Store the coordinated state | [redwall_cstate](src/redwall_cstate.erl), with [redwall_peace](coordinators/redwall_peace/src/redwall_peace.erl), [redwall_postgres](coordinators/redwall_postgres/src/redwall_postgres.erl), [redwall_erlfdb](coordinators/redwall_erlfdb/src/redwall_erlfdb.erl) or [redwall_ra](coordinators/redwall_ra/src/redwall_ra.erl) |
| ClusterController | Monitors the roles and recruits the Sequencer | [redwall_cluster_controller](src/redwall_cluster_controller.erl), [redwall_worker](src/redwall_worker.erl) |
| Sequencer | Assigns versions and performs the recovery | [redwall_epoch](src/redwall_epoch.erl), [redwall_sequencer](src/redwall_sequencer.erl), [redwall_recovery](src/redwall_recovery.erl) |
| Proxy | Gives read versions and commits transactions | [redwall_epoch](src/redwall_epoch.erl) |
| Read version batcher | Asks the Proxy for the read versions of the transactions of a node, with one request for several transactions | [redwall_version_batcher](src/redwall_version_batcher.erl) |
| Resolver | Checks a transaction for conflicts | [redwall_epoch](src/redwall_epoch.erl), [redwall_resolver](src/redwall_resolver.erl) |
| LogServer | Stores the log records of an epoch | Work of the StorageServers: [redwall_storage_log](src/redwall_storage_log.erl) |
| StorageServer | Stores data and answers reads at a version | [redwall_storage](src/redwall_storage.erl), [redwall_storage_watches](src/redwall_storage_watches.erl), with a storage engine: [redwall_storage_engine](src/redwall_storage_engine.erl), [redwall_storage_ets](src/redwall_storage_ets.erl) |

The two largest departures from the paper:

- The Sequencer, the Proxy and the Resolver of an epoch are one Erlang
  process. A commit then has one round trip between nodes.
- Redwall has no LogServer. The Proxy sends each record to every
  StorageServer. See "No LogServer" in
  [docs/architecture.md](docs/architecture.md).

## Documentation

The design is in [docs](docs/README.md):

| Document | Contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | The roles, the process of an epoch, the coordinated state, and the departures from the paper |
| [docs/recovery.md](docs/recovery.md) | The recovery, the versions, and the reset after the loss of the members |
| [docs/transactions.md](docs/transactions.md) | The Proxy, the batches, the read versions and the Resolver |
| [docs/storage-server.md](docs/storage-server.md) | The StorageServer, the members of an epoch, the storage engine, select and the watches |
| [docs/client.md](docs/client.md) | The client, the kinds of key, the watches and the idempotency ids |
| [docs/cluster.md](docs/cluster.md) | The ClusterController, the start of a node, the coordinators and the status |
| [docs/verification.md](docs/verification.md) | The simulation, its invariants and its results |
| [docs/limitations.md](docs/limitations.md) | The complete list of limitations |
| [formal/README.md](formal/README.md) | The TLA+ models |

Each module also has its design in its module documentation.

## Verification

| Level | What it checks | Command |
|---|---|---|
| Unit tests | Each module, and clusters on one node, on two Erlang nodes and on four Erlang nodes. 172 tests | `make test` |
| Mutations | The 11 unit tests with random inputs that VERIFIED.md names can fail. Each of 16 changes of the source makes one of these tests fail | `make mutations` |
| Unit tests of `redwall_peace`, `redwall_ra` and `redwall_postgres` | The coordinated state in a peace cluster, on one node, on two Erlang nodes and on three Erlang nodes. The coordinated state in a ra cluster, on one node and on three Erlang nodes. The coordinated state in PostgreSQL, on one node and on three Erlang nodes, and with a failover of PostgreSQL. | `make coordinators` |
| Unit tests of `redwall_erlfdb` | The coordinated state in FoundationDB, on one node and on three Erlang nodes. | `make coordinators-erlfdb` |
| Simulation | The whole system under the scheduler and the simulated network of [eta](https://github.com/jessestimpson/eta), with kills, partitions, disconnects and delayed messages, with planted defects. | `make dst` |
| Strict serializability | The client histories of simulation runs, with [Porcupine](https://github.com/anishathalye/porcupine), a checker that shares no code with Redwall. Includes planted defects. | `make porcupine` |
| Trace validation | Simulation runs are verified to be behaviours of the TLA+ model of the logging protocol, the recovery, the read versions and the StorageServer, and sessions, all checked with TLC. Includes planted defects | `make trace` |
| Model checking | TLA+ models with TLC: the logging protocol, the recovery, the read versions and the StorageServer; the Resolver; the watch; the sessions; and the owned keys of a session. Includes planted bugs. | `make tlc` |

The simulation checks a set of invariants after every step, for example: no
acknowledged transaction is lost by a recovery, no two acknowledged
transactions conflict, and a read returns the last acknowledged write at
or below its read version. See
[docs/verification.md](docs/verification.md).

The verification of a cluster depends on the verification of the system
that keeps its coordinated state:

- The recovery and the election of the ClusterController are correct only
  if that system decides one value for each operation on the coordinated
  state.
- The simulation runs a [peace](https://github.com/jessestimpson/peace)
  cluster with `redwall_peace`. Only unit tests cover
  `redwall_erlfdb`, `redwall_postgres` and `redwall_ra`.
- The models of Redwall treat the coordinated state as one register with
  atomic operations. Most simulation runs of Redwall use one process in
  the place of the peace cluster.
- peace has its own verification. [VERIFIED.md](VERIFIED.md),
  "Dependencies", names the entries of the `VERIFIED.md` of peace that
  redwall relies on.

GitHub Actions runs the unit tests, the mutations, the simulation, the check of strict
serializability and the trace validation on each push to `main` and on each
pull request. It runs the quick TLC configs when a file in `formal/`
changes. Each night it runs the simulation on new seeds, and reports each
failure in an issue with the label `nightly`. See
[docs/verification.md](docs/verification.md), "Nightly sweep".

`make quick` is a short form of the simulation for use during a change. It
supports no entry of [VERIFIED.md](VERIFIED.md).

## Performance

`make bench` runs a cluster of 6 Erlang nodes on one computer, and the clients
on one more Erlang node ([bench/redwall_bench.erl](bench/redwall_bench.erl)).
Each value is the median of 3 runs on 2026-12-29 on a computer with 10 cores
and AC power. The cluster has the storage engine `ets`, so every StorageServer
keeps its data in memory, and a message between two nodes has no network delay.

| Operation | Clients | Operations per second | p50 |
|---|---|---|---|
| Transaction with one write | 1 | 11,761 | 85 us |
| Transaction with one write | 64 | 83,328 | 766 us |
| Transaction with one read and one write | 64 | 37,400 | 1,705 us |
| Read of one key by message | 1 | 33,968 | 30 us |
| 5 async reads by message, as one operation | 1 | 14,080 | 72 us |
| Read of one key on the node of the StorageServer | 1 | 584,796 | 2 us |

## Development

### Commands

| Command | Meaning |
|---|---|
| `make compile` | Compile |
| `make test` | Run the unit tests. Three tests need `epmd` |
| `make mutations` | Show that the unit tests that VERIFIED.md names can fail |
| `make coordinators` | Run the unit tests of the applications in `coordinators/`, without `redwall_erlfdb`. This command downloads peace, ra and epgsql, and needs the programs of a PostgreSQL server. Five tests need `epmd` |
| `make coordinators-erlfdb` | Run the unit tests of `redwall_erlfdb`. This command downloads erlfdb, and needs the client and the server of FoundationDB. Three tests need `epmd` |
| `make layers` | Run the unit tests of the applications in `layers/`. This command downloads peace |
| `make registry-dst` | Run the simulation of `layers/redwall_registry` |
| `make etx-mutations` | Check that the unit test of the properties of `layers/etx` rejects each mutation of the source |
| `make etx-dst` | Run the simulation of `layers/etx` |
| `make quick` | Run about 1 seed in 10 of the simulation, without the tests with a planted defect. This command takes about 2 minutes |
| `make dst` | Run the simulation suite, each test in an Erlang node of its own |
| `make dst-serial` | Run the simulation suite in one node |
| `dst/sweep.sh -s FIRST -n SEEDS` | Run every simulation workload, also of `layers/`, on `SEEDS` seeds from the seed `FIRST` on |
| `make porcupine` | Check the client histories of simulation runs with Porcupine |
| `make trace` | Validate simulation runs against `formal/Recovery.tla` and `formal/Session.tla` with TLC |
| `make bench` | Run the benchmark |
| `make tlc` | Run the TLC configs |

### Build Requirements

| Requirement | Needed for | Notes |
|---|---|---|
| Erlang/OTP 28 and rebar3 | Every command | |
| Go | `make porcupine` | |
| The programs of a PostgreSQL server | `make coordinators` | The tests start a server of their own. `PG_BIN` names the directory of the programs if the tests do not find it |
| The client and the server of FoundationDB | `make coordinators-erlfdb` | The tests start a server of their own. `FDBSERVER` and `FDBCLI` name the programs if the tests do not find them |
| Java | `make trace` and `make tlc` | |
- Java 11 or later for the TLC targets. The TLC jar is in `formal/vendor`.

### Source layout

| Path | Contents |
|---|---|
| `src/` | The application. [docs/README.md](docs/README.md) lists each module |
| `test/` | The unit tests |
| `coordinators/` | The applications that keep the coordinated state in another system |
| `layers/` | The applications on redwall |
| `config/` | `test.config`, which turns off the log reports during the unit tests |
| `dst/` | The simulation: the eta harness, its clients and the suite |
| `formal/` | The TLA+ models and their configs |
| `bench/` | The benchmark |
| `docs/` | The design documents |

## Viewing a simulation run

[eta_explore](https://github.com/jessestimpson/eta/blob/main/docs/08-inspecting-a-run.md)
writes a simulation run to an HTML file. The page shows each message, log
line, timer and state change of the run, with the source line that caused
it. The workload `conflict` gives two short runs that differ in the
decision of the Resolver:

| Run | Outcome | Rows at seed 1 |
|---|---|---|
| Healthy: the Resolver checks each transaction | `ok` | 224 |
| Planted defect `no_check`: the Resolver admits every transaction | `no_conflict` fails | 224 |

In both runs, a recovery starts epoch 1. Then 2 clients start at the same
time. Each client gets a read version, reads key `k1` from the
StorageServer, writes key `k1`, and commits through the Proxy.

To write both pages, run the following in `rebar3 as dst shell`:

```erlang
Healthy = redwall_dst_tests:conflict(1, correct),
Bug = redwall_dst_tests:conflict(1, no_check),
#{outcome := ok, trace := HealthyTrace} = eta_run:run(redwall_dst, Healthy),
{ok, HealthyRec} = eta_explore:record(redwall_dst, HealthyTrace, Healthy),
ok = eta_explore:write("conflict_healthy.html", HealthyRec),
#{outcome := {violation, Violation}, trace := BugTrace} = eta_run:run(redwall_dst, Bug),
{ok, BugRec} = eta_explore:record(redwall_dst, BugTrace, Bug),
ok = eta_explore:write("conflict_no_check.html", BugRec),
Violation.
```

To compare the two pages:

1. Open the Fields menu and show only `commits`. The page saves the
   choice in the browser.
2. Find the `read_version` calls of `client-21` and `client-22`. Both
   clients get read version 1.
3. Find the `read` of key `k1` by each client. Both reads return
   `not_found`.
4. Find the `commit` call of each client. Both transactions read `k1` at
   version 1 and set `k1`.
5. The Proxy puts both transactions in one batch with commit version
   15001. In the healthy run, the Resolver checks the second transaction
   of the batch against the first. `client-21` gets
   `{error,not_committed}`, and the batch that the Proxy pushes to the
   members holds only the write of `client-22`.
6. In the run with `no_check`, the batch holds the writes of both
   clients, and both clients get `{ok,15001,...}`. The last row shows the
   violation of `no_conflict`: `client-21` read `k1` at version 1, and
   `client-22` wrote `k1` at version 15001, before the commit of
   `client-21`.

Other seeds give other runs of the same workload. Seeds 1 to 20 give
pages of 224 to 803 rows. A run of the random workload has many more
rows.

## License

Apache License 2.0. See [LICENSE.md](LICENSE.md).
