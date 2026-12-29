# Limit of the commit rate

Status: redwall has this limit. The design is of 2026-12-22.

This document describes a limit for the rate of the commits. The Proxy
delays commits when a StorageServer applies records more slowly than the
Proxy commits them. FoundationDB has the Ratekeeper for this purpose.

## Problem

The Proxy commits a transaction when every member of the epoch has its record
in its log. It does not wait until a StorageServer has applied the record. A
benchmark on 2026-12-22 had 256 clients and a version of redwall with
LogServers. Each transaction set 10 keys. All Erlang nodes ran on
one computer.

| Measurement | Value |
|---|---|
| Committed transactions per second | 43,000 |
| Applied transactions per second, 0 to 3.4 s | 42,400 |
| Applied transactions per second, 10 to 13.4 s | 20,100 |
| Lag of the StorageServer after 12.7 s | 4.7 s |

The lag has these effects:

- A read at a new read version waits until the StorageServer has applied
  that version. The wait grows with the lag.
- A member that applies a record cannot answer the next one, so the latency of
  the commits grows with the work of a record.
- A follower that is behind the log of a member copies the whole data.

## Terms

| Term | Definition |
|---|---|
| Work | The number of mutations of a record |
| Queue | The work of the records that the Proxy has sent to the members and that a StorageServer has not applied |
| Age | The time since the Proxy sent the oldest record of the queue |
| Capacity | The work that a StorageServer applies per second while its queue is not empty |
| Lag | The queue divided by the capacity, in milliseconds |
| Rate | The work per second that the Proxy admits |

## Goals

- The lag of each counted StorageServer stays near 200 ms under a
  constant overload.
- The Proxy admits at least 90% of the work that the slowest counted
  StorageServer can apply.
- A cluster without an overload has no delay from the limit.
- The failure of a StorageServer does not stop the commits.
- The limit does not change which transactions can commit together, or
  the order of the records.

The following are not goals: priorities of transactions, limits for each
client, and a higher capacity of the StorageServer.

## Design

### Overview

1. The process of an epoch starts one linked process, the sampler.
2. Every 100 ms, the sampler asks each StorageServer for its version.
3. The sampler sends the answers to the process of the epoch.
4. The process of the epoch computes the queue and the capacity of each
   StorageServer, and then the rate.
5. The Proxy admits a transaction to a batch only when the rate permits
   it.

The rules of step 4 and the credit of step 5 are functions of the module
[redwall_rate](../src/redwall_rate.erl), without a process. The queue of
step 5 is in [redwall_epoch](../src/redwall_epoch.erl). `redwall_sequencer` and `redwall_resolver` have the same
structure. The sampler is [redwall_sampler](../src/redwall_sampler.erl).

### Measurement

**List of the StorageServers.** The sampler takes the list of the
StorageServers from `redwall_worker:storages/1` on its node. The worker starts the process of the epoch,
and gives it the name of the worker in the option `worker`. The option
`storages` replaces the list in tests and in an epoch without a worker. A
process of an epoch without the two options measures nothing.

**Requests.** The sampler calls `redwall_storage:stored/2`, which exists. The
result has the version of the StorageServer. The StorageServer needs no new
message. The sampler sends the requests to all StorageServers at the same
time, with a time limit of 1,000 ms. A StorageServer answers between two
records. In the benchmark of the version with LogServers, it handled one answer
of a LogServer in about 13 ms.

The process of the epoch keeps one row `{LSN, Before, SentAt}` for each
record that a StorageServer has not applied. `Before` is the sum of the
work of the epoch before that record. The first row above the version of a
StorageServer gives two values:

- the queue: the current sum minus `Before`
- the age: the time of the sample minus `SentAt`

The process removes the rows that every StorageServer has applied, and the
rows that are older than 10 s. The queue and the age of a StorageServer
below a removed row are lower bounds.

An interval between two samples changes the capacity only if the age at its
end is at least the length of the interval. The queue was then not empty at
any time of the interval. In another interval, the applied work shows the
load and not the capacity. Without this rule, one commit per second gives a
capacity of a few mutations per second, and a sample during that commit
gives a lag of about 1 s. The capacity is an exponential average with a
time constant of 1,000 ms.

### Rate

For each counted StorageServer, with a target lag of 200 ms and a spring
of 100 ms:

```
Factor = (Target + Spring - Lag) / Spring
```

| Lag | Factor | Result |
|---|---|---|
| 100 ms or less | 2 or more | No limit |
| 150 ms | 1.5 | 1.5 times the capacity |
| 200 ms | 1 | The capacity |
| 290 ms or more | 0.1, the lowest value | 0.1 times the capacity |

The rate of the cluster is the lowest rate of the counted StorageServers.
The rate is never below `rate_lowest`, 1,000 mutations per second, so the
commits continue and the process can observe progress.

### Counted StorageServers

A StorageServer that starts, or that does not answer, must not stop the
commits.

| State of the StorageServer | Counted | Reason |
|---|---|---|
| Its age was below the target at least once in this epoch | Yes | It can follow the commits |
| It copies from a member (`{error, not_ready}`) | No | It has no version |
| It has not applied every record of the earlier epochs, or has not reached an age below the target | No | Its queue is from the time before its start or before this epoch |
| It has not answered for 1,000 ms | No | It can be stopped or cut off |
| It has a queue and has applied nothing for 5,000 ms | No | It cannot follow at any rate |

A StorageServer that was removed from the count is counted again when its
age is below the target.

While a StorageServer copies or applies old records, the rate is at most
0.8 times the capacity of the slowest counted StorageServer. A
StorageServer with the same capacity can then reach the others: it
reduces a lag of 5 s to the target in about 24 s. At the full capacity it
never does, because its queue does not become shorter. If no
StorageServer is counted, the Proxy has no limit.

### Admission

The Proxy has a credit in mutations.

1. The credit grows with the rate. Its highest value is the work of
   100 ms.
2. The Proxy admits a transaction to the open batch when no other
   transaction waits and the credit is above 0. Without a limit, it admits
   each transaction at its arrival.
3. The Proxy subtracts the work of an admitted transaction from the
   credit. The credit can become negative, so a transaction with more
   mutations than the highest credit can commit.
4. If the credit is 0 or less, the transaction waits. The Proxy starts a
   timer for the time at which the credit is above 0, and then admits the
   waiting transactions in the order of their arrival.
5. The Proxy returns the work of a transaction with a conflict to the
   credit, because no StorageServer applies it.

The rules of a batch do not change. The Proxy applies them to the admitted
transactions. A batch still has at most `batch_max` transactions.

The wait has a limit of 1,000 ms. The Proxy computes the wait of a new
transaction from the waiting work and the rate. If the wait is above the
limit, the Proxy answers `{error, process_behind}` at once. The rate can
fall while a transaction waits. The Proxy therefore also gives this answer
to a transaction that has waited for two times the limit.

A transaction with this answer has no commit version, so it is not
committed. The client raises the error 1037 (`process_behind`).
`redwall:on_error/2` accepts this error, and runs the transaction again
after a backoff.

When the process of the epoch stops, it gives the same answer to the
transactions that wait for the credit.

Two times the limit is below these two times:

- the 5 s of the MVCC window, so the wait alone does not make a read
  version too old
- the 5,000 ms after which a client raises `commit_unknown_result`

### Status

`redwall_epoch:info/1` has these values:

| Key | Value |
|---|---|
| `rate` of `rate` | The rate in mutations per second, or `infinity` |
| `slowest` of `rate` | The StorageServer with the lowest rate, or `undefined` without a limit |
| `delayed` of `rate` | The number of transactions that wait now |
| `rejected` of `rate` | The number of transactions that the limit rejected |
| `storages` of `rate` | The state, the queue, the age, the capacity and the lag of each StorageServer |
| `delayed`, `delay_us` and `delay_max_us` of `stats` | The number of transactions that waited, the sum of their waits and the longest wait |

`redwall_status:status/1` reports the problem `{commit_rate_limited, Node}`
with the node of the slowest StorageServer. The cluster is then not
`healthy`.

### Options

| Option | Default | Meaning |
|---|---|---|
| `rate_limit` | `true` | `false` removes the limit |
| `rate_target_ms` | 200 | The target lag |
| `rate_spring_ms` | 100 | The range of the lag in which the rate changes |
| `rate_sample_ms` | 100 | The time between two samples |
| `rate_max_wait_ms` | 1,000 | The highest estimated wait of a new transaction |
| `rate_lowest` | 1,000 | The lowest rate, in mutations per second |

The options are options of the process of an epoch. A ClusterController
gives them to the process with its option `proxy`.

## Failures

| Event | Result |
|---|---|
| The sampler stops | The process of the epoch starts a new sampler. The last rate stays |
| No sample arrives for 1,000 ms | No StorageServer is counted, so the Proxy has no limit |
| A new epoch starts | The new process has no capacity, so the Proxy has no limit until 2 samples have arrived, after about 200 ms |
| A StorageServer has not applied every record of an earlier epoch | The new process does not know the work of those records. It counts the StorageServer after the StorageServer has applied them |
| The recovery resets the database | A new epoch starts with a sum of 0 |

The limit has no part in the correctness of a commit. An error in the
rate changes the delay of commits and the lag.

## Comparison with FoundationDB

The source is the branch `release-7.3` of FoundationDB:
`fdbserver/Ratekeeper.actor.cpp` and `fdbserver/GrvProxyServer.actor.cpp`.

| Subject | FoundationDB | This design |
|---|---|---|
| Place of the rule | The Ratekeeper, a role of its own | The process of an epoch |
| Place of the delay | The GrvProxy delays requests for a read version | The Proxy delays transactions before their batch |
| Unit of the queue | Bytes, with a target and a spring | Time, with a target and a spring |
| Slow StorageServers | The Ratekeeper ignores the slowest zones, up to a limit | Every counted StorageServer limits the rate |
| Full queue | The GrvProxy rejects the request with an error | The Proxy rejects the commit with an error |

### Reason for a delay at the commit

- In redwall, a transaction that only writes asks for no read version.
  Its commit has the read version 0 (`commit_read_version/2` in
  `redwall_tx`). A limit on read versions would not limit the
  transactions of the benchmark.
- The Proxy knows the mutations of a transaction at the commit. It does
  not know them at the request for a read version.
- A transaction that only reads adds no work to a queue of a StorageServer.
  It has no delay from the limit.

The disadvantage is that a transaction with reads waits between its reads
and its commit. The wait raises the probability of a conflict. The wait
has a limit of 1,000 ms.

## Alternatives

| Alternative | Reason against it |
|---|---|
| Delay the requests for a read version | Transactions that only write have no such request |
| Compute the rate in the ClusterController | The ClusterController does not have the work of the records. A change of the leader would interrupt the limit |
| Take the position of a StorageServer from its answers to the pushes and from its requests to a member | It needs no sampler. A StorageServer without an answer then looks like a slow one, and the messages of a member change |
| Limit the number of bytes or versions between the last record and the slowest StorageServer | The highest queue depends on the hardware. At a fixed limit, the commits stop and start |
| Wait for a StorageServer in each commit | Each commit gets the delay of a StorageServer |

## Results of a model

A program computed the lag in steps of 1 ms, with the measured rates of
the benchmark: 43,000 offered transactions per second, and a capacity of
42,400, then 30,900, then 25,500, and 20,100 after 10 s. Each capacity
except the last one is for 3.35 s. In the model without the limit, the
capacity after 13.4 s stays at 20,100. The program is not part of
this repository. It has one StorageServer with a constant flow, and no
batches, no network, no conflicts and no lowest rate of 1,000 mutations
per second. The results show that the rule is
stable for these inputs. They do not show the behaviour of redwall.

The run has 30 s. The last two columns are for the second half.

| Case | Highest lag | Mean lag | Admitted transactions per second |
|---|---|---|---|
| No limit | 12,977 ms, and growing | 8,983 ms | 43,000 |
| Design | 273 ms | 195 ms | 20,100 |
| A sample every 250 ms | 419 ms | 212 ms | 20,100 |
| A sample every 1,000 ms | 1,878 ms | 441 ms | 18,700 |
| Target 100 ms, spring 50 ms | 165 ms | 99 ms | 20,100 |
| Target 500 ms, spring 250 ms | 669 ms | 495 ms | 20,100 |
| The StorageServer stops for 500 ms | 695 ms | 206 ms | 19,400 |
| The capacity becomes half | 495 ms | 217 ms | 9,900 |
| One commit of 10 mutations per second, without an overload | 0 ms | 0 ms | 1 |

A sample every 1,000 ms is the interval at which the ClusterController
reads the coordinated state. That interval is too long for this rule.

## Results of the measurement

A benchmark on 2026-12-22 compared the age that the process of the epoch
computes with the lag that a second program measured. That lag is the
highest version of a LogServer minus the version of the StorageServer. The
versions rise by 1,000 per millisecond. Each run had 256 clients and 13.7 s.

| Load | Measured lag | Computed age | Highest difference of 11 samples |
|---|---|---|---|
| 10 keys in each transaction | 18 ms to 4,975 ms | 29 ms to 4,940 ms | 39 ms |
| 1 key in each transaction | 0 ms | 0 ms to 3 ms | 7 ms |

With 1 key, the process measured no capacity, because the queue was empty
at some time of each interval. The rate was therefore `infinity`.

## Results of the limit

A benchmark on 2026-12-22 had 256 clients, and all Erlang nodes ran on one
computer. The first row had 15 s without the limit
(`rate_limit => false`), and the second row had 60 s with it. Each
transaction set 10 keys.

| Limit | Highest lag | Mean lag after 10 s | Committed transactions per second after 10 s |
|---|---|---|---|
| No | 5,595 ms, and growing | 4,487 ms | 34,171 |
| Yes | 311 ms | 196 ms | 20,570 to 22,459 |

With the limit, a transaction waited for 9.6 ms on average and for 23 ms
at most, and the Proxy rejected no transaction. Without the limit, the
StorageServer applied 20,100 transactions per second after its window was
full, in a benchmark of the same day.

With 1 key in each transaction, the process had no limit. The mean of 3
runs of 8 s was 118,300 transactions per second with the option, and
117,200 without it. The runs differed by up to 9%.

## Verification

| Check | Content |
|---|---|
| Unit tests of `redwall_rate` | The queue from a version, the capacity with an empty queue, each row of the tables "Rate" and "Counted StorageServers", and the credit |
| Unit tests of `redwall_epoch` | The order of waiting transactions, `batch_max`, a rejected transaction that is not in the log, the end of the limit, and the stop of the process |
| Simulation | Runs with slow StorageServers, a low target and a low rate. The invariants of every run hold. No StorageServer has a write of a rejected transaction in its log, and a Proxy that runs answers each commit |
| Planted defects | `rate_commit`: the Proxy commits a rejected transaction. `rate_lose`: the Proxy loses a waiting transaction |
| Porcupine | Histories with `process_behind`, which the checker treats as not committed |
| TLA+ models | No change. The limit delays the action `Assign` and adds no state of the models |

"Runs with a limit of the commit rate" in
[verification.md](verification.md) has the results.

The benchmark had these conditions:

| Condition | Result |
|---|---|
| With 256 clients and 10 keys, the lag stays below 1 s for 60 s | Met: at most 311 ms |
| In the same run, the Proxy admits at least 90% of the work that the StorageServer applies without the limit after the window is full | Met: at least 20,570 transactions per second, against 20,100 |
| With 256 clients and 1 key, the throughput falls by at most 3% | No decrease of the mean. The difference between two runs is larger than 3% |

## Limitations

- The work of a mutation is 1 for each kind of mutation. A clear of a
  large range and a set of a large value need more time. The capacity
  follows a constant mixture of mutations, and is wrong for up to a few
  seconds after a change of the mixture.
- The slowest counted StorageServer limits the whole cluster.
- The limit does not keep the lag below the target. The lag rises above
  the target for the time that the process needs to observe a change.
- A StorageServer that is not counted can fall behind without a limit.
- The limit does not raise the capacity of a StorageServer.

## Decisions

| Date | Decision | Reason |
|---|---|---|
| 2026-12-22 | The slowest counted StorageServer limits the whole cluster. The Proxy does not ignore a slow StorageServer that is counted. | Each StorageServer has all the data, and a client reads from the StorageServer of its node first. The limit keeps the wait of these reads short on every node. |

## Open question

Is a target of 200 ms correct? Under an overload, a read at a new read
version waits for about the target. A target of 100 ms also keeps the
throughput in the model. A pause of a StorageServer, such as a garbage
collection, then reduces the rate more often. The benchmark of step 3 can
compare the two values. The option `rate_target_ms` changes the target.
