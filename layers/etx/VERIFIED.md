# Verified properties of etx

This file lists the properties of etx that a mechanical check supports.
It follows the [verified_md](https://github.com/jessestimpson/verified_md)
convention.

| Field | Value |
|---|---|
| Version of etx | 0.1.0 |
| Detailed sources | [docs/verification.md](docs/verification.md), [dst/etx_dst.erl](dst/etx_dst.erl) |

etx has no transaction system of its own. Each function of etx is a
transaction of redwall. Most of the evidence for etx is in the
[VERIFIED.md](../../VERIFIED.md) of redwall. The checks of etx cover the functions for tables,
and etx, redwall and peace together. See "Dependencies".

## How to read this file

1. A statement under "Verified properties" is true for the version of etx
   in the same commit as this file, within the bound of the entry and under
   "Assumptions".
2. A property outside a bound, or a property that is not in this file, is
   not verified. The property can be true or false.
3. An entry that relies on redwall holds only within the bounds and the
   assumptions of the entries of redwall.
4. The identifier of an entry does not change when the file is edited.

## Methods

Both methods are tests. Each one checks a finite set of runs.

| Method | Check | What a pass shows | What a pass does not show |
|---|---|---|---|
| `SIM` | Three simulated nodes run etx, redwall and peace under [eta](https://github.com/jessestimpson/eta), with a seeded scheduler, a virtual clock, kills, restarts, partitions and a simulated disk. The harness checks invariants after every step. | The invariant held at every step of every run. | Anything about a schedule that no seed produced. |
| `UNIT` | EUnit tests in [test/](test/), on one Erlang node and on three. | The named case behaves as stated. | Anything about other cases. |

## Assumptions

- **A1. The assumptions of redwall.** etx inherits `A1` to `A8` of the
  `VERIFIED.md` of redwall, and through `A2` the assumptions of peace. etx
  does not use the sessions of redwall, so `A9` does not apply. `T5` covers
  the reset of the database, which `A4` and `A5` of redwall exclude.
- **A2. The default options of a cluster.** The entries hold for
  `automatic_idempotency`, `storage_copy` and `reset_after_log_loss` with
  the value `true`.
- **A3. A message is lost only when its connection ends.** This assumption is
  `A10` of redwall.
- **A4. peace has the coordinated state.** No entry holds for a cluster with
  `coordinators => {backend, Module, Arg}` and another module than
  `redwall_peace`. See "Not verified".

## Dependencies

Dependencies with a `VERIFIED.md`:

| Dependency | Version | Entries relied on | Used for | Treatment |
|---|---|---|---|---|
| [redwall](../../VERIFIED.md) | The same commit | Transactions: `X1` to `X6`. Durability and recovery: `K1` to `K5`. StorageServers: `G1` to `G3`. Reads: `C1`, `C2`, `C4`. ClusterController: `E1` to `E3`. On a peace cluster: `P1` to `P3`. | Every read and write. Engine `ets`, 3 LogServers, replication 2. | `SIM`, `UNIT`: included |
| [peace](https://github.com/jessestimpson/peace/blob/main/VERIFIED.md) | The commit in the `rebar.config` of `redwall_peace` | The entries that the `VERIFIED.md` of redwall names | The coordinated state of redwall, through the application `redwall_peace`. 3 coordinators, majority quorums. | `SIM`, `UNIT`: included |

The commit of peace is the commit with which redwall was verified.

Dependencies without a `VERIFIED.md`:

| Dependency | Version | Behaviour assumed |
|---|---|---|
| Erlang/OTP, with EUnit | 28.3 in GitHub Actions | The behaviour that redwall assumes. The table type `ordered_set` of `ets` is the reference for `T1`. |
| eta | The commit in the `dst` profile of the `rebar.config` of redwall | A run is determined by its seed. The simulated faults are faults that a real system can produce. |

## Verified properties

### Functions for tables

| Id | Property | Method | Bound |
|---|---|---|---|
| `T1` | A function of etx returns the result of the function of `ets` with the same name, on a table of the type `ordered_set`. Results are compared with `=:=`. | `UNIT` | `model`: 600 random calls of 15 functions, with 17 keys, by one process. `match_specs`, `counters`, `equal_keys`: named cases of the match functions and of the updates. |
| `T2` | Calls at the same time lose no update. | `UNIT` | `concurrent`: 8 processes with 50 updates each, on one node. `three_nodes`: 90 updates from three nodes. |

### A cluster of three nodes

`SIM` has 770 runs in 7 workloads. See "Simulation workloads".

| Id | Property | Method | Bound |
|---|---|---|---|
| `T3` | `transaction/2` is atomic (`conservation`). Each read of the accounts in one transaction has the sum of the accounts at the start. | `SIM` | Every run. 4 accounts in one table. |
| `T4` | `update_counter/3` and reads of the counter are strictly serializable. No two calls return one value (`counter_unique`). A later call returns a higher value (`counter_order`). A read returns at least the value of every call that ended before the read (`stale_read`). | `SIM` | Every run. One counter. |
| `T5` | After the stop and the start of every node, the cluster starts without its tables, and `T3`, `T4` and `T7` hold for the new table. | `SIM`, `UNIT` | `SIM`: 100 runs. `UNIT`: `full_restart`, on three Erlang nodes. |
| `T6` | A transaction is applied at most once (`at_most_once`), also when the process of the epoch stops before the client has the answer. | `SIM` | Every run. |
| `T7` | After the faults stop, each node answers a count and a read of every object, and its StorageServer is current (`final`). The read has every object of an `insert/2` that ended before the read (`durable`). | `SIM` | Every run. |
| `T8` | The tables are kept when the nodes stop one after another, if each stop waits until `etx:status/0` has the node in `safe_to_stop`. | `SIM` | The workload `rolling`. |
| `T9` | A node that starts on a cluster without commits is current and answers reads within 5,000 ms of the virtual clock (`idle_convergence`). | `SIM` | The workloads `idle` and `alone_idle`. |

### Simulation harness

| Id | Property | Method | Bound |
|---|---|---|---|
| `N1` | The same seed gives the same trace, the trace replays, and the audit of eta reports nothing. | `SIM` | 8 seeds, 3 runs each. |

### Simulation workloads

| Workload | Runs | Faults |
|---|---|---|
| `calm` | 50 | None |
| `faults`, in 3 tests | 300 | Kills and restarts of one node, partitions |
| `rolling` | 100 | Kills of different nodes, one at a time, that `etx:status/0` approved |
| `full_restart` | 100 | The faults of `faults`, and one restart of every node |
| `alone` | 60 | Two nodes stop, one after another, and start again |
| `idle` | 100 | The faults of `faults`, then a start of a node without commits |
| `alone_idle` | 60 | The faults of `alone`, then a start of two nodes without commits |

## Evidence that the checks can fail

`make etx-dst` runs each planted defect of `SIM`, and fails if no seed finds
the defect.

| Method | Planted defect | Rejected by |
|---|---|---|
| `SIM` | A transfer in two transactions | `conservation` |
| `SIM` | A count with a read and a write in two transactions | `counter_unique` |
| `SIM` | No idempotency ids | `at_most_once` |
| `SIM` | A node stops without a question to `etx:status/0`, or without a wait for the new epoch | `conservation` |
| `SIM` | No copy of a StorageServer, no reset, or no end version of an ended epoch | `final` |
| `UNIT` | `update_counter/3` reads without a read conflict | `concurrent` |
| `UNIT` | `insert_new/2` replaces an object | `basics` |
| `UNIT` | `delete_object/2` does not compare the object | `basics` |

The defects of `UNIT` were planted in the source on 2026-12-23 and are not
in the repository. No planted defect is found by `counter_order`,
`stale_read`, `durable` or `idle_convergence`.

## Not verified

- **Strict serializability of every function.** `T4` covers one counter.
  For the other functions, it follows from `X6` of redwall by argument.
- **The functions that `SIM` does not call**, under faults. `SIM` calls
  `open/1`, `insert/2`, `insert_new/2`, `lookup/2`, `lookup_element/3`,
  `tab2list/1`, `select/2`, `update_counter/3` and `transaction/2`.
- **Several tables or several clusters under faults.** `UNIT` covers two
  clusters on one node without faults.
- **A cluster with a number of nodes other than 1 or 3**, and options of a
  cluster other than the options in `A2`.
- **The loss of 2 LogServers of one epoch while a node runs.** The cluster
  then resets the database and loses its tables.
- **Real nodes under partitions.** `UNIT` stops real nodes and cuts no
  connection. etx has no Jepsen test.
- **The coordinated state in another system than peace.** Example-based tests of
  redwall cover `redwall_ra`, `redwall_postgres` and `redwall_erlfdb`,
  without etx. If the backend and its
  system provide the register of `A1` of redwall, the entries of redwall
  that do not name peace apply by argument. The tests in
  `test/etx_backend_tests.erl` cover the calls of etx to a backend, with a
  backend of the tests on one node. No simulation of etx has such a backend.
- **Performance.** The README holds measurements, not verified bounds.

## Limitations

- `SIM` starts the supervisor of etx and not the application.
- `UNIT` runs its three nodes on one computer.

## Reproduction

GitHub Actions runs both methods on each push to `main` and on each pull
request.

| Method | Command | Duration |
|---|---|---|
| `UNIT` | `make layers` | about 10 seconds, 15 tests of etx |
| `SIM` | `make etx-dst` | about 6 minutes, 18 tests |

## Maintenance

1. A change that adds, removes or weakens a check updates this file in the
   same commit.
2. A change that makes an entry false removes the entry or narrows its
   bound in the same commit.
3. An entry is added only when a check that can fail supports it.
4. A change of an entry of redwall that "Dependencies" names, or of the
   commit of peace, compares "Dependencies" with the changed `VERIFIED.md`.
