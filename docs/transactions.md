# Transactions

## The Proxy

The process of an epoch commits a batch of transactions in five steps
(paper, sections 2.4.1 and 2.4.3):

1. When the process closes a batch, it assigns an LSN, with the last LSN
   as the previous LSN. This is the work of the Sequencer.
2. The process checks the read version, the read keys, the read ranges
   and the write keys of each transaction of the batch. This is the work
   of the Resolver. If the check rejects a transaction, the process
   answers the client of that transaction with an error.
3. The process sends one record to every member of the epoch. The
   record has the writes of the admitted transactions, in the order of
   the batch.
4. When every member of the epoch has answered, the process raises its
   KCV and its read version to the LSN.
5. The process then answers the clients of the admitted transactions.

The Proxy also sends the record when the Resolver admitted no transaction
of the batch. A member stores a record only after the record with the
previous LSN, so every LSN must reach the members.

### Batches

The Proxy collects the transactions of a short time into one batch
(paper, section 2.4.1). A batch has one commit version and is one log
record.

| Rule | In redwall | In the FoundationDB source |
|---|---|---|
| A batch closes when fewer than `batch_depth` earlier batches are in progress | Yes, with `batch_idle` (default `true`). The default of `batch_depth` is 4. A transaction at an idle Proxy does not wait, and the next batch has the transactions that arrive while `batch_depth` batches are in progress | No. This part is not in the paper |
| A batch closes after a time | `batch_ms`, default 1 ms, fixed. With the rule above, this time is an upper limit | A time that changes with the load (`commitBatcher` in `fdbserver/CommitProxyServer.actor.cpp`) |
| A batch closes at a number of transactions | `batch_max`, default 1,000 | `COMMIT_TRANSACTION_BATCH_COUNT_MAX` |
| A batch closes at a number of bytes | No limit | A limit that depends on the number of CommitProxies |
| One commit version for each batch | Yes | Yes (`preresolutionProcessing`) |
| The Resolver checks a transaction against the earlier admitted transactions of its batch | Yes | Yes (`checkIntraBatchConflicts` in `fdbserver/SkipList.cpp`) |
| The writes of a rejected transaction give no conflict | Yes | Yes |

**Versionstamps.** The Proxy puts the versionstamp of a transaction in its
versionstamped keys and values when the batch has its commit version, before the
conflict check. The versionstamp is the commit version and the index of the
transaction in the batch. A rejected transaction has an index too, so the indexes
of the committed transactions can have gaps. The Resolver, the members and the
StorageServers receive the final keys and values. See
[Versionstamps](client.md#versionstamps).

**`batch_depth`.** With a `batch_depth` of 1, a transaction that arrives during
a batch waits for the end of that batch, and then for its own batch. A higher
value shortens this wait, which matters most between nodes with a network
between them. A higher value also gives smaller batches and more messages. The
table has the commits per second and the median latency of the Proxy with 3
members. The harness delayed each record by 1 ms on its way to a member. It was
measured on 2026-12-31 on one computer.

| `batch_depth` | 16 clients (commits per second) | 16 clients, median (us) | 256 clients (commits per second) | 256 clients, median (us) |
|---|---|---|---|---|
| 1 | 7,832 | 2,043 | 102,014 | 2,536 |
| 2 | 10,240 | 1,563 | 133,235 | 1,913 |
| 4 | 12,279 | 1,199 | 162,614 | 1,539 |
| 8 | 13,704 | 1,100 | 169,695 | 1,467 |

Without the delay, 4 gave 11% fewer commits than 1 with 16 clients, 14% more
with 64 clients and 4% more with 256 clients. 8 gave 23% fewer with 16 clients
and 16% fewer with 64 clients.

**Overload.** The Proxy acknowledges a commit after every member has stored the
record. A transaction that arrives while an earlier batch is in progress waits
in the open batch, so it waits longer when a member is slow. The Proxy rejects no transaction because
of the load.

**Order in a batch.** The index of a transaction is its position in the batch,
from 0. `redwall_epoch:commit_with_index/3` returns the LSN and the index. The
pair of the LSN and the index gives the order of all committed transactions.
When two transactions of a batch write one key, the StorageServer keeps the
value of the transaction with the higher index.

**Sources.** The rules in the table are taken from the named functions of
FoundationDB 7.3. The default values of the knobs of FoundationDB are not
taken from the source.

Because of step 4, the Sequencer knows that an LSN is committed before any
client does. A client that starts after an answer gets a read version at
or above that LSN.

The Proxy waits for every member. A recovery needs the answer of one member
only, and discards the records above the version of that member. The config
`RecoveryAckEarly` of the model shows that a Proxy that does not wait for every
member lets a recovery discard an acknowledged record.

If the Resolver, a member or the Sequencer answers with an error or is
not alive, the Proxy answers `{error, commit_unknown_result}` to every
client that waits, and stops. The Proxy of an ended epoch stops in this
way at its next commit.

The Proxy also stops in this way when a member has not answered a
record `push_timeout_ms` after the Proxy sent it. The default is
500 ms. The reason is `{shutdown, {member, LSN, push_timeout}}`.

- A member stores a record only after the record with the previous
  LSN. A member that did not receive one record therefore stops
  every later commit of the epoch.
- Erlang distribution loses a message only together with its
  connection. The monitor of the request then stops the Proxy. The time
  limit covers a member that runs and does not answer.
- FoundationDB ends a generation in the same way when its failure
  monitor finds that a TLog does not answer. The ClusterController then
  recruits a new epoch.

## Read versions

A Proxy gives a read version in three steps. The rule is from
`getLiveCommittedVersion` in `fdbserver/GrvProxyServer.actor.cpp` and
`confirmEpochLive` in `fdbserver/TagPartitionedLogSystem.actor.cpp` of
FoundationDB 7.3. The paper does not state it.

1. The process of the epoch takes its read version.
2. At the same time, it asks every member of the epoch
   whether the epoch is live. A member confirms until a Sequencer of a
   later epoch locks it.
3. When the Sequencer and every member have answered, the Proxy answers
   the client.

The requests of several clients share these messages. The requests that
arrive while the Proxy waits for the answers of one confirmation wait,
and then share the next confirmation. A request does not use a
confirmation that started before the request arrived. The option
`read_version_share => false` gives each request its own messages.

A recovery needs the answer of at least one member of the epoch to its
lock, and every member of the epoch confirmed. The member therefore
answered the lock after the client asked. A commit of
a later epoch is therefore acknowledged after the client asked. The read
version is at or above the commit version of every transaction that was
acknowledged before the client asked, in any epoch.

The Proxy stops in three cases, because it cannot confirm the epoch:

- A member answers that it is stopped. The epoch has ended.
- A member of the epoch does not run. The epoch also cannot commit.
- A member has not answered `push_timeout_ms` after the request.

The reason is `{shutdown, {member, read_version, Reason}}`, with the `Reason`
`stopped`, `noproc` or `confirm_timeout`. The ClusterController then recruits
a new epoch.

### Read version batcher

Each node with a worker of a cluster has one read version batcher for the
cluster ([redwall_version_batcher](../src/redwall_version_batcher.erl)). The
transactions of a database that `redwall:open/1` opened with the option
`cluster` ask this process for their read versions. The process sends one
request to the Proxy for several transactions, so the node and the Proxy
exchange fewer messages. The design follows `readVersionBatcher` in
`fdbclient/NativeAPI.actor.cpp` of FoundationDB 7.3.

1. A transaction that asks for a read version waits in the queue of its
   Proxy.
2. If fewer than `depth` requests to the Proxy are in progress, the process
   reads the messages that are in its mailbox, and then sends one request for
   the whole queue. The default of `depth` is 4.
3. Otherwise, the queue waits until the Proxy answers a request.

A request has only the transactions that asked before the process sent the
request. The rule of the Proxy then holds for each of these transactions: the
read version is at or above the commit version of every transaction that was
acknowledged before the transaction asked.

The process has no timer. FoundationDB waits for up to 5 ms for more
transactions (`GRV_BATCH_TIMEOUT`).

| Event | Result |
|---|---|
| The Proxy stops, or the connection to its node ends | Each transaction of a request in progress gets the error 1037, as without the process |
| A new epoch has another Proxy | Each Proxy has a queue of its own, so the new transactions do not wait for the ended Proxy |
| The read version batcher stops | The transactions that wait get the error 1037. The supervisor starts the process again. While the process does not run, each transaction asks the Proxy itself |

A commit does not go through the read version batcher.

`bench/redwall_bench.erl` measured transactions with one read and one write
on 2026-12-27, on a computer with 10 cores and AC power. Each value is the
median of 3 runs. A message between two nodes has no network delay.

| Nodes with clients | Clients | Transactions per second without the process | Transactions per second with the process | Change |
|---|---|---|---|---|
| 1 | 1 | 4,899 | 4,933 | +1% |
| 1 | 16 | 21,234 | 21,872 | +3% |
| 1 | 64 | 36,060 | 43,486 | +21% |
| 1 | 256 | 41,304 | 57,809 | +40% |
| 4 | 64 | 41,338 | 45,428 | +10% |
| 4 | 256 | 59,058 | 71,615 | +21% |

## The Resolver

The Resolver follows Algorithm 1 of the paper (section 2.4.2). It keeps,
for each key range, the commit version of the last transaction that wrote
the range.

### Conflict rule

A transaction has read keys and read ranges. The read range `{Begin, End}`
has every key `K` with `Begin =< K` and `K < End`, in the order of Erlang
terms. `redwall_storage:read_range/4` reads the keys of a range at a read
version.

A transaction has a conflict if a key that it read, alone or in a read
range, has a commit version above the read version of the transaction. A
read range includes the keys without a value. A transaction that reads a
range therefore gets a conflict when another transaction writes a new key
in the range.

An atomic operation is a write of its key. It is not a read, so two transactions
with an atomic operation on one key have no conflict. The record has the operation
and not its result.

A transaction with read keys or read ranges and a read version below the
MVCC window is too old.

### Order of the checks

A request has the transactions of one batch of the Proxy. The Resolver
checks them in the order of the batch. A transaction also has a conflict
with an earlier transaction of the batch that the Resolver admitted.

The Resolver handles the commit versions in their order. A request that
arrives before the request with the previous version waits.

### Tables

The Resolver has four ETS tables of the kind `ordered_set`.

| Table | Content |
|---|---|
| Written keys | One row for each key, with its commit version |
| Written ranges | The bounds of the ranges, with the commit version from each bound to the next bound |
| Keys by version | The written keys in the order of their versions. A row has at most 100 keys of one batch |
| Bounds by version | The bounds in the order of their versions |

A read has a conflict if the table of the written keys or the table of the
written ranges has a version above the read version for a key of the read.
The Resolver uses the two tables in the order of the versions to remove
old entries.

### Removal of old versions

The Resolver removes versions below the MVCC window once for each batch,
before the checks of the batch. An entry below the MVCC window that is
still in the tables changes no result.

The Resolver removes at most 100 entries for each batch, and at most 4
more for each key and each key range that the batch writes. The Resolver
removes the written keys in groups of at most 100, so it can remove up to
99 entries more than the limit. Without the limit, the first commit after
a time without a commit removes every entry.

### Benchmarks of the Resolver

**ETS tables, 2026-11-23.** The benchmark compared ETS tables with two
structures of `gb_trees`. With the ETS tables, the Resolver had no garbage
collection of 2 ms or more, and the p99.9 of a batch was 174 us against
about 6 ms. At that time, a written key was a range with two bounds.

**Table of the written keys, 2026-12-22.** The benchmark compared the table
of the written keys with the earlier structure. 256 clients wrote 10 keys
in each transaction, and the MVCC window was full. The mean of two runs
rose from 12,262 to 26,356 transactions per second.

**Limit of the removal, 2026-12-22.** 256 clients wrote 10 keys in each
transaction for 6 seconds, and no client committed in the next 6 seconds.
The longest conflict check of a batch after that time was 1,196 ms without
the limit and 0.35 ms with it.

**Rows with the keys of one batch, 2026-12-26.** The benchmark compared
rows with the keys of one batch with the earlier rows, which had the keys
of one transaction. The MVCC window was full, and each value is the mean of
4 runs. The number of transactions per second did not change by more than
it varied between runs, because the process of the epoch did not limit it.

| Transaction | Clients | Conflict check for each transaction, rows of one transaction | Conflict check for each transaction, rows of one batch |
|---|---|---|---|
| Sets 1 key | 256 | 4.5 us | 2.9 us |
| Sets 1 key | 1,024 | 4.6 us | 2.8 us |
| Sets 1 key | 4,096 | 4.6 us | 3.0 us |
| Sets 10 keys | 256 | 20.0 us | 17.0 us |
