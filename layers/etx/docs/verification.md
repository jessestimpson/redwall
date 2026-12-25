# Verification

[VERIFIED.md](../VERIFIED.md) lists the verified properties, their bounds,
the planted defects and the limitations. This document describes how to run
the checks.

Run the commands in the root directory of the repository of redwall.

| Check | Command | Source |
|---|---|---|
| Unit tests | `make layers` | [test/](../test/) |
| Simulation | `make etx-dst` | [dst/etx_dst.erl](../dst/etx_dst.erl) describes the workloads and the invariants |
| Named tests of the simulation | `dst/run.sh -s etx idle_test_ calm_test_` | [dst/etx_dst_tests.erl](../dst/etx_dst_tests.erl) |

- The unit tests with three nodes need `epmd`.
- The output of each simulation test is in `_build/etx-logs/TEST.log`. A
  failure names the seed. The same seed gives the same run.

## Known problem

With random loss of single messages, every commit of a cluster stopped in 18
of 40 seeds on 2026-11-23, because redwall does not send a message to a
LogServer again. The simulation of etx therefore loses no single message.
Erlang distribution loses messages only when a connection ends.
