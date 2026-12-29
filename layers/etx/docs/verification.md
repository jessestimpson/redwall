# Verification

[VERIFIED.md](../VERIFIED.md) lists the verified properties, their bounds,
the planted defects and the limitations. This document describes how to run
the checks.

Run the commands in the root directory of the repository of redwall.

| Check | Command | Source |
|---|---|---|
| Unit tests | `make layers` | [test/](../test/) |
| Mutations of `etx.erl` | `make etx-mutations` | [test/mutations.sh](../test/mutations.sh) |
| Simulation | `make etx-dst` | [dst/etx_dst.erl](../dst/etx_dst.erl) describes the workloads and the invariants |
| Named tests of the simulation | `dst/run.sh -s etx idle_test_ calm_test_` | [dst/etx_dst_tests.erl](../dst/etx_dst_tests.erl) |

- The unit tests with three nodes need `epmd`.
- The output of each simulation test is in `_build/etx-logs/TEST.log`. A
  failure names the seed. The same seed gives the same run.

## Example-based tests

An example-based test runs cases that a person selected. These tests support
no entry of [VERIFIED.md](../VERIFIED.md).

| Test | Cases |
|---|---|
| `basics`, `order`, `keypos` of [etx_tests](../test/etx_tests.erl) | The functions for tables, the order of the keys, and the option `keypos` |
| `counters` | `update_counter` and `update_element`, compared with `ets` |
| `equal_keys` | Keys that are equal and not identical, such as 1 and 1.0, compared with `ets` |
| `match_specs` | The functions with a match spec or a pattern, compared with `ets` |
| `transactions` | `transaction/2` with one table and with two tables |
| `concurrent` | 8 processes with 50 updates each of one counter lose no update, and 4 processes that move amounts keep the sum of two accounts |
| `two_clusters`, `restart` | Two clusters on one node, and a start of the application after a stop |
| [etx_nodes_tests](../test/etx_nodes_tests.erl) | Three Erlang nodes on one computer: 90 updates of one counter, the stop of a node, and the restart of every node |
| [etx_backend_tests](../test/etx_backend_tests.erl) | The calls of etx to a backend of the coordinated state, with a backend of the tests on one node |

## Properties without a check

"Not verified" in [VERIFIED.md](../VERIFIED.md) has the most important gaps.
These properties also have no check, or only example-based tests:

- Several tables under faults, and several clusters under faults.
- A cluster with a number of nodes other than 1 or 3.
- Options of a cluster other than the options in `A2`.
- `redwall_ra`, `redwall_postgres` and `redwall_erlfdb` as the backend of a
  cluster of etx. Example-based tests of redwall cover the three backends
  without etx.
- Performance. The README has measurements.

## Known problem

With random loss of single messages, every commit of a cluster stopped in 18
of 40 seeds on 2026-11-23, because redwall did not send a message to a
LogServer again. The present design has no LogServer, and redwall does not send
a record to a member again. The simulation of etx therefore loses no single message.
Erlang distribution loses messages only when a connection ends.
