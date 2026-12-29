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
2. An entry is not verified beyond its bound. The entry can be true or false
   there.
3. A property that is not in this file is not verified. The property can be
   true or false. "Not verified" lists only the most important gaps.
4. An entry that relies on redwall is verified only within the bounds and
   the assumptions of the entries of redwall that "Dependencies" names.
5. The identifier of an entry does not change when the file is edited.

## Methods

Each entry names the method that supports it.

| Method | Kind | Check | What a pass shows | What a pass does not show |
|---|---|---|---|---|
| `SIM` | Generated | Three simulated nodes run etx, redwall and peace under [eta](https://github.com/jessestimpson/eta), with a seeded scheduler, a virtual clock, kills, restarts, partitions and a simulated disk. The harness checks invariants after every step, and further statements at the end of a run. | The invariant held at every step of every run. | Anything about a schedule that no seed produced. |
| `GEN` | Generated | The EUnit test `model_test_` in [test/etx_tests.erl](test/etx_tests.erl) calls functions of etx with inputs that a seeded generator produces, and compares each result with the result of `ets`. | The property holds for every input that the seed produces. | Anything about an input that the seed did not produce, about calls at the same time, or about faults. |

A generated check covers only the cases that its generator produced. The
column "Kind" uses the terms of the
[verified_md](https://github.com/jessestimpson/verified_md) convention.

The other tests in [test/](test/) are example-based: each one runs cases that
a person selected. An example-based test supports no entry in this file.
[docs/verification.md](docs/verification.md), "Example-based tests", lists
what these tests cover.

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
| [redwall](../../VERIFIED.md) | The same commit | Transactions: `X1` to `X6`. Durability and recovery: `K1` to `K5`. StorageServers: `G1` to `G3`. Reads: `C1`, `C2`, `C4`. ClusterController: `E1` to `E3`. On a peace cluster: `P1` to `P3`. | Every read and write. Engine `ets`, 3 LogServers, replication 2. | `SIM`, `GEN`: included |
| [peace](https://github.com/jessestimpson/peace/blob/main/VERIFIED.md) | The commit in the `rebar.config` of `redwall_peace` | The entries that the `VERIFIED.md` of redwall names | The coordinated state of redwall, through the application `redwall_peace`. 3 coordinators, majority quorums. | `SIM`, `GEN`: included |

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
| `T1` | A function of etx returns the result of the function of `ets` with the same name, on a table of the type `ordered_set`. Results are compared with `=:=`. | `GEN` | 600 calls from one seed by one process, on a cluster of one node without faults. 15 functions: `insert/2`, `insert_new/2`, `delete/2`, `lookup/2`, `member/2`, `take/2`, `next/2`, `prev/2`, `first/1`, `last/1`, `select/2`, `match_object/2`, `select_delete/2`, `delete_object/2` and `tab2list/1`. 17 keys, some of them equal and not identical. One match spec or pattern for each function that has one. |

### A cluster of three nodes

`SIM` has 770 runs in 7 workloads. See "Simulation workloads".

| Id | Property | Method | Bound |
|---|---|---|---|
| `T3` | `transaction/2` is atomic (`conservation`). Each read of the accounts in one transaction has the sum of the accounts at the start. | `SIM` | Every run. 4 accounts in one table. |
| `T4` | `update_counter/3` and reads of the counter are strictly serializable. No two calls return one value (`counter_unique`). A later call returns a higher value (`counter_order`). A read returns at least the value of every call that ended before the read (`stale_read`). | `SIM` | Every run. One counter. |
| `T5` | After the stop and the start of every node, the cluster starts without its tables, and `T3`, `T4` and `T7` hold for the new table. | `SIM` | The workload `full_restart`. |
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
the defect. `make etx-mutations` runs each mutation of `GEN`, and fails if the
test does not reject the mutation.

| Method | Planted defect or mutation | Rejected by | Entry |
|---|---|---|---|
| `SIM` | `split_transfer`: a transfer in two transactions | `conservation` | `T3` |
| `SIM` | `lost_update`: a count with a read and a write in two transactions | `counter_unique` | `T4` |
| `SIM` | `held_value`: a count returns the result of an earlier call of the node | `counter_order` | `T4` |
| `SIM` | `cached_read`: a read of the counter returns the result of the first read of the node | `stale_read` | `T4` |
| `SIM` | `no_reset`: no reset of the database after the loss of the LogServers of an epoch | `final` | `T5` |
| `SIM` | `no_idempotency`: no idempotency ids | `at_most_once` | `T6` |
| `SIM` | `no_copy`: a StorageServer that starts does not copy the data of another StorageServer | `final` | `T7`, `T8` |
| `SIM` | `no_epoch_end`: a StorageServer does not use the end version of an ended epoch as its Known Committed Version, and reads an ended epoch up to that version | `final` | `T7` |
| `SIM` | `early_note`: a client records the end of an `insert/2` before the call | `durable` | `T7` |
| `SIM` | `no_status`: a node stops without a question to `etx:status/0` | `final` | `T8` |
| `SIM` | `alone_no_wait`: a second node stops without a wait for the new epoch | `conservation` | `T7` |
| `SIM` | `slow_poll`: a StorageServer asks for records at an interval of 4,000 ms | `idle_convergence` | `T9` |
| `SIM` | `unseeded`: an operation does not depend on the seed | The comparison of the traces, and the replay | `N1` |
| `SIM` | `not_instrumented`: the module `supervisor` runs without the parse transform of eta | The audit of eta | `N1` |
| `GEN` | 6 mutations of `etx.erl` ([test/mutations.sh](test/mutations.sh)), one each in `insert_new/2`, `delete_object/2`, `take/2`, `next/2`, `last/1` and `select_delete/2` | `model_test_` | `T1` |

`split_transfer`, `lost_update`, `held_value`, `cached_read`, `early_note` and
`unseeded` are defects of the clients of the harness. They show that an
invariant can fail, and are not defects of etx.

## Not verified

This section lists only the most important gaps. A property that is not in
this file is also not verified. [docs/verification.md](docs/verification.md),
"Properties without a check", has a longer list.

- **Strict serializability of every function.** `T4` covers one counter.
  For the other functions, the property follows from `X6` of redwall by
  argument.
- **The functions that `SIM` does not call**, under faults and with calls at
  the same time. `SIM` calls `open/1`, `insert/2`, `insert_new/2`,
  `lookup/2`, `lookup_element/3`, `tab2list/1`, `select/2`,
  `update_counter/3` and `transaction/2`.
- **The loss of 2 LogServers of one epoch while a node runs.** The cluster
  then resets the database and loses its tables.
- **Real nodes under partitions.** No test cuts a connection between real
  nodes. etx has no Jepsen test.
- **The coordinated state in another system than peace.** Only example-based
  tests cover a cluster with another backend.

## Limitations

- `SIM` starts the supervisor of etx and not the application.
- `GEN` has one seed.
- A run of `SIM` has one cluster and one table.

## Reproduction

| Method | Command | Time | Runs in GitHub Actions | Last recorded run |
|---|---|---|---|---|
| `GEN` | `make layers` | about 10 seconds | Yes, on each push to `main` and on each pull request | |
| `GEN`, mutations | `make etx-mutations` | about 5 seconds | Yes, on each push to `main` and on each pull request | |
| `SIM` | `make etx-dst` | about 6 minutes, 24 tests | Yes, on each push to `main` and on each pull request | |

## Maintenance

1. A change that adds, removes or weakens a check updates this file in the
   same commit.
2. A change that makes an entry false removes the entry or narrows its
   bound in the same commit.
3. An entry is added only when a check that can fail supports it. An
   example-based test supports no entry. See "Methods".
4. A change of an entry of redwall that "Dependencies" names, or of the
   commit of peace, compares "Dependencies" with the changed `VERIFIED.md`.

This identifier belongs to a removed entry and is not used again: `T2`.
