# etx

etx (Erlang Term Transactions) is an Erlang application with the
interface of `ets` for a table shared across a distributed cluster.

- A table of etx has the functions of an ETS table of the type
  `ordered_set`.
- Each function is a transaction with strict serializability. When a
  call returns, a read on any node returns the new value.
- Each node has every object in memory, so a read does not leave the
  node.

## How it works

- **Consensus:** [peace](https://github.com/jessestimpson/peace), or
  another system for which redwall has a backend
- **MVCC, transactions, replication:** [redwall](../../README.md)

## Example

```erlang
{ok, _} = application:ensure_all_started(etx),
T = etx:open(accounts),
true = etx:insert(T, [{alice, 10}, {bob, 5}]),
[{alice, 10}] = etx:lookup(T, alice),
11 = etx:update_counter(T, alice, 1),
[bob] = etx:select(T, [{{'$1', '$2'}, [{'<', '$2', 10}], ['$1']}]),

%% Several functions in one transaction.
ok = etx:transaction(T, fun(Tx) ->
    [{alice, A}] = etx:lookup(Tx, alice),
    [{bob, B}] = etx:lookup(Tx, bob),
    true = etx:insert(Tx, [{alice, A - 3}, {bob, B + 3}]),
    ok
end).
```

## Installation

In `rebar.config`:

```erlang
{deps, [
    {etx,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "layers/etx"}}
]}.
```

The directory has no `mix.exs`. No check covers a build with Mix.

## Functions

`etx:open/1,2` takes the place of `ets:new/2`. The other functions have
the names, the arguments and the results of `ets`.

| Group | Functions of `etx` |
|---|---|
| Tables | `open/1,2`, `delete/1`, `info/1,2`, `clusters/0` |
| Clusters | `status/0,1` |
| Transactions | `transaction/2` |
| Objects | `insert/2`, `insert_new/2`, `lookup/2`, `lookup_element/3,4`, `member/2`, `take/2`, `delete/2`, `delete_object/2`, `delete_all_objects/1` |
| Order of the keys | `first/1`, `next/2`, `last/1`, `prev/2` |
| Match specs and patterns | `select/1,2,3`, `select_count/2`, `select_delete/2`, `match/2`, `match_object/2`, `match_delete/2` |
| Whole table | `tab2list/1`, `foldl/3`, `foldr/3` |
| Updates | `update_counter/3,4`, `update_element/3` |

Options of `open/2`:

| Option | Meaning | Default |
|---|---|---|
| `{cluster, Name}` | The cluster of the table | `default`, or the only cluster of the node |
| `{keypos, Pos}` | The element of an object that is the key | 1 |
| `set`, `ordered_set` | The type. Both give a table with ordered keys | `ordered_set` |

`etx:transaction/2` runs several functions in one transaction, on one
table or on a list of tables of one cluster.

## Configuration

The key `clusters` of the application environment is a map from the name
of a cluster to its options. The application starts the processes of each
cluster on the node ([src/etx_cluster.erl](src/etx_cluster.erl)).

| Option of a cluster | Meaning | Default |
|---|---|---|
| `coordinators` | The servers of the peace cluster with the coordinated state: a list of `{Name, Node}`. Every node of the cluster has the same list. Or `{backend, Module, Arg}`, see [Another system in the place of peace](#another-system-in-the-place-of-peace) | One coordinator on this node, which gives a cluster of one node |
| `coordinator` | The options of the backend for this node. Not allowed with peace | No options |
| `min_workers` | The number of nodes that an epoch needs to start | 1 with coordinators on one node, or else 2 |
| `dir` | The directory of the coordinator of this node | A directory with the names of the cluster and of the node, below the cache directory of the user for `etx` |
| `fresh` | Delete the data of the coordinator of this node before the start, for a cluster that starts as a new cluster | `false` |
| `reset_after_log_loss` | Start the cluster again without its tables after the loss of the LogServers of an epoch, for example after the stop of every node. redwall writes a warning to the log at a reset, and `etx:status/0` has the number of resets in the key `generation` | The default of redwall: `true` for LogServers in memory |
| `logs` | The number of LogServers of an epoch. Each LogServer has every record of the epoch. In a cluster of several nodes, each LogServer is on a node of its own, so an epoch has at most one LogServer for each node that runs | 3 |
| `widen_ms` | The time in milliseconds that the ClusterController waits after a node joins, before it starts an epoch with LogServers on more nodes. Transactions wait during the start of the epoch. `infinity` turns this off | 1,000 |
| `automatic_idempotency` | Give each transaction an idempotency id of redwall, so that a transaction whose commit has no answer is not applied a second time | `true` |
| `storage_copy` | A StorageServer that starts without data copies the data from the StorageServer of another node with a coordinator | `true` |
| `storage` | Start a StorageServer on this node. Without one, the functions of `etx` on this node read from the StorageServers of the other nodes by message | `true` |

### Another system in the place of peace

A cluster can keep its coordinated state in another system than peace. It
then starts no server of peace. redwall has an application for each of
these systems:

| Application | System |
|---|---|
| [redwall_postgres](../../coordinators/redwall_postgres) | PostgreSQL |
| [redwall_erlfdb](../../coordinators/redwall_erlfdb) | FoundationDB |
| [redwall_ra](../../coordinators/redwall_ra) | A ra cluster |

The application is not a dependency of etx. Add it to the project, with the
same `Commit` as etx:

```erlang
{redwall_postgres,
    {git_subdir, "https://github.com/jessestimpson/redwall.git", {ref, Commit},
        "coordinators/redwall_postgres"}}
```

This configuration keeps the coordinated state in PostgreSQL:

```erlang
[{etx, [{clusters, #{
    default => #{
        %% The value of redwall_postgres:coordinators(<<"etx">>).
        coordinators => {backend, redwall_postgres, <<"etx">>},
        coordinator => #{
            host => "db.example.org",
            database => "etx",
            username => "etx",
            password => "secret"
        }
    }
}}]}].
```

- `coordinators` is equal on every node of the cluster. `coordinator` has
  the options of the node.
- The application of the backend must start before etx.
- A cluster of one node needs `min_workers => 1`.
- The option `fresh` is not allowed.
- Transactions do not go through the system of the backend. While that
  system does not run, the tables work, and the cluster cannot recover from
  the stop of a node.
- The verification of etx does not cover this configuration with a real
  system. The
  [documentation of redwall](../../docs/cluster.md)
  has the options and the requirements of each application.

## Fault tolerance

With the defaults and three nodes, each record of the log is on 3 LogServers on
3 nodes, and each node has a copy of every object. A cluster of three nodes continues after
the stop of one node. A function that runs at that time waits about 0.5 s for
the new epoch. A node that starts again copies the data from another node.

After the stop of every node, or the loss of every LogServer of one epoch, the
cluster starts again without its tables. A cluster of three nodes whose epoch
has 3 LogServers keeps the tables after the stop of two nodes. The functions
wait until one of the two nodes has started again.

`etx:status/0` returns the health of a cluster, the number of nodes that can
stop, and the nodes that are safe to stop. An operator uses it to restart the
nodes one after another. See [docs/status.md](docs/status.md).

## Performance

`update_counter/3` takes about 140 us (p50) in a cluster of three nodes
on one computer, measured on 2026-11-23. The update is one transaction
of the cluster. A function of `ets` on one node takes less than 1 us.
etx has no benchmark.

## Verification

[VERIFIED.md](VERIFIED.md) lists the properties of etx that a mechanical
check supports. Read it first for a question about the behaviour of etx. A
statement in it is true within the bound of its entry.

## Documentation

| Document | Contents |
|---|---|
| [docs/design.md](docs/design.md) | The keys of a table in redwall, the transactions, and the processes of a cluster on a node |
| [docs/three-nodes.md](docs/three-nodes.md) | An example with three nodes on one computer |
| [docs/status.md](docs/status.md) | The status of a cluster, and the restart of the nodes one after another |
| [docs/verification.md](docs/verification.md) | How to run the checks |
| [docs/limitations.md](docs/limitations.md) | The complete list of limitations |

## Commands

Run the commands in the root directory of the repository of redwall.

| Command | Meaning |
|---|---|
| `make layers` | Run the unit tests of the applications in `layers/`. The test of etx with three nodes needs `epmd` |
| `make etx-dst` | Run the simulation suite of etx. Each test runs in an Erlang node of its own |

## Source layout

| Path | Contents |
|---|---|
| [src/etx.erl](src/etx.erl) | The functions for tables, with the names of `ets` |
| [src/etx_cluster.erl](src/etx_cluster.erl) | The supervisor of the processes of one cluster on a node |
| [src/etx_sup.erl](src/etx_sup.erl), [src/etx_app.erl](src/etx_app.erl) | The application and its supervisor, which has one child for each cluster |
| [dst/etx_dst.erl](dst/etx_dst.erl) | The eta harness: the nodes, the workload, the faults and the invariants |
| [dst/etx_dst_client.erl](dst/etx_dst_client.erl) | The processes of a simulated node: the supervisor of etx and the clients |
| [dst/etx_dst_tests.erl](dst/etx_dst_tests.erl) | The simulation suite. [dst/run.sh](../../dst/run.sh) of redwall runs it |
| [test/etx_tests.erl](test/etx_tests.erl) | Tests on one node, with `ets` as the model |
| [test/etx_nodes_tests.erl](test/etx_nodes_tests.erl) | A test with three nodes |
| [test/etx_backend_tests.erl](test/etx_backend_tests.erl), [test/etx_test_backend.erl](test/etx_test_backend.erl) | Tests of a cluster with a backend other than peace, and the backend of these tests |

## License

Apache License 2.0. See [LICENSE.md](../../LICENSE.md).
