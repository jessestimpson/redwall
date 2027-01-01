# The StorageServer

A StorageServer stores the log records of the cluster, applies their writes to
a store with versions, and answers reads (paper, sections 2.4.3 and 2.4.4).
redwall has no LogServer. See "No LogServer" in
[architecture.md](architecture.md).

## Members and followers

A StorageServer has one of two parts in an epoch:

| Part | Source of the records | Effect on a commit |
|---|---|---|
| Member | The Proxy sends each record to every member | The Proxy acknowledges the commit when every member has the record |
| Follower | The follower reads the records from one member | None after it has caught up. Before that, its member limits the commits |

Every StorageServer that can join an epoch at its start is a member. See
[The recovery](recovery.md). The coordinated state has the processes of the
members, and every StorageServer reads the members from there. No part of
redwall looks up a member by a name.

**Records.** The StorageServer has a version: the LSN of the last record that
it has applied. It applies a record only when the previous LSN of the record
is its version. A record that arrives early waits. The records of all epochs
form one chain, because the previous LSN of a recovery transaction is the
Recovery Version.

**Storage of a record by a member.** The Proxy sends the LSN, the previous LSN,
the Known Committed Version (KCV) of the Proxy and the body. The member adds
the record to its log, answers the Proxy, and then applies the writes of the
record to its store.

**Lock.** The Sequencer of a later epoch locks the member. A locked member
stores no more records of its epoch. The answer to the lock contains the
version. A locked member does not answer the lock of a lower epoch with a
version.

**Join.** The Sequencer adds the StorageServer to a new epoch. The
StorageServer then has exactly the records up to the Recovery Version. See
steps 4 and 5 in [The recovery](recovery.md).

These rules are the actions `Persist`, `LockMember` and `Join` of the model.

**Requests of a follower.** A follower has one request at one member of the
current epoch. The member answers when it has a new record. It ends the answer
when the size of the bodies reaches 500,000 bytes (`tail_bytes`), because it
stores no record while it builds an answer. The follower uses the next member
after an error, and at a tenth interval of `poll_ms` without an answer since
the tenth interval before. An error of the request or the end of a member also
makes the follower read the coordinated state again.

**The log.** Every StorageServer keeps the last records that it has applied.
The log has two uses. A follower reads it, and a recovery reads it for a
StorageServer that is behind the Recovery Version. When the bodies of the log
have more than 67,108,864 bytes (`log_bytes`), the StorageServer removes the
oldest records. It keeps each record above its Known Committed Version, each
record that a copy in progress needs, and each record that a follower that is
behind needs.

**A new member.** The ClusterController starts a new epoch when a follower has
caught up with the epoch. See "Widening" in
[redwall_cluster_controller](../src/redwall_cluster_controller.erl).

## Followers that are behind

A follower is behind when an answer of its member does not have the last record
of the log. Without a limit, a cluster under load can store records faster
than a new StorageServer reads them. The new StorageServer then never becomes
a member. The member therefore limits the records that it accepts:

1. After an answer with `N` bytes, the member accepts records with `N / 2`
   bytes. The next record waits for the next request of the follower.
2. If the last accepted record exceeds the limit, the member subtracts the
   excess from the next limit.
3. The member keeps the records above the version of the last request in its
   log.
4. The limit ends when an answer has the last record, or 250 ms after the last
   request.

The follower receives two times as many bytes as the member accepts, at every
load and at every speed of the follower. A commit waits for every member, so
the limit of one member is the limit of the cluster. This part is not in the
paper.

**Measurement.** On 2026-12-29, a fourth StorageServer without data started
during a load on 3 members with 1,000,000 keys, on one computer. Without the
rule, the StorageServer copied the data 4 times and did not join in 60 s. With
the rule, it joined after one copy, and no commit failed:

| Clients | Keys in a transaction | Speed of the new StorageServer | Commits per second before the start | Commits per second until the join | Time until the join |
|---|---|---|---|---|---|
| 256 | 10 | Normal | 24,114 | 14,351 | 8.3 s |
| 256 | 10 | 3 times slower | 23,881 | 8,113 | 13.9 s |
| 256 | 1 | Normal | 98,670 | 80,680 | 2.5 s |
| 1,024 | 10 | Normal | 23,762 | 13,729 | 23.9 s |

The longest time without a commit was 65 ms.

## Data

**Order of the keys.** The StorageServer keeps the keys in their order, which
is the order of Erlang terms. A read or a clear of a key range examines only
the keys of the range. See [The engine `ets`](#the-engine-ets).

**Mutations.** A transaction has mutations: `{set, Key, Value}`,
`{clear, Key}`, `{clear_range, Begin, End}` and `{atomic, Key, Op, Param}`. The StorageServer applies the
mutations of a transaction in their order. For an atomic operation, the
StorageServer computes the new value from the newest value of the key. Each
StorageServer applies the records in the same order, so each one computes the same
value. The clear of a key range is a write
range for the Resolver, so a transaction that read a key of the range has a
conflict.

**Reads.** A read at a version returns the last write to the key at or below
that version. The read waits until the StorageServer has the version.

**MVCC window.** The StorageServer keeps the versions of the MVCC window,
which is 5,000,000 versions by default (paper, section 2.4.5). For each key it
keeps the versions above its oldest version and the last version at or below
the oldest version. A read below the oldest version returns
`{error, transaction_too_old}`. The oldest version is the lower one of two
versions: the version of the StorageServer minus the window, and its
Known Committed Version. No
recovery discards a record at or below a Known Committed Version, so a
rollback needs no version that the StorageServer has removed.

**Rollback.** The StorageServer applies records that are not yet stored on
every member. A recovery can discard such a record. When the StorageServer
joins a new epoch, or learns that an epoch has ended, it removes every write
above the end version of the ended epoch. This is the rollback of the paper. A read at a read
version from a Proxy is not affected, because a read version is the LSN of
a record that no recovery discards.

## Copy from another StorageServer

A follower copies the data of a member if it needs a record that the member has
removed from its log. A StorageServer that starts without data first asks for
the records from the start. FoundationDB copies the data of a shard in the
same way (`fetchKeys` of `fdbserver/storageserver.actor.cpp`).

1. The member answers a request below the start of its log with
   `{removed, Floor}`. `Floor` is the LSN of the last removed record.
2. The follower asks the member for the start of a copy, and removes its data.
   The member answers with the version of the copy: the lower one of its
   version and its Known Committed Version, so no recovery discards a write of
   the copy.
3. The follower reads the keys of the member in pages of 1 MB at that
   version. The member keeps its oldest version at or below the version of the
   copy, and the records above the version of the copy, until the copy ends.
4. The follower has the version of the copy as its version and as its oldest
   version, and reads the later records from a member. A read below that
   version is too old.

**Limitations.** A copy has every key of the member, and the member keeps the
versions and the records above the version of the copy for the time of the
copy. The follower does not have the version of a read during the copy. A client reads
from another StorageServer, and waits for the follower only if no other
StorageServer answers.

## Known Committed Version

The StorageServer keeps a Known Committed Version: a version at or below which
no recovery discards a record. The oldest version of the MVCC window, the
version of a copy for another StorageServer and the removal of records from the
log are at or below it.

A Proxy sends its Known Committed Version with each record, and a member sends
its own with each answer to a follower. The Proxy sends the version of a commit
with the next record, so on a cluster without commits this version stays below
the last record. The first record of an epoch has the Recovery Version as the
Known Committed Version, because every record at or below the end version of an
ended epoch is committed.

## Several StorageServers

Several StorageServers can run at the same time, on one Erlang node or on
several. This is the replication of the whole key space.

Each StorageServer has every key. Each one receives every record, and has its
own version, its own oldest version, its own log, its own ETS tables and its
own rollbacks. A follower sends messages to one member. The other
StorageServers send no message to each other.

A read version is one version for the whole database. At a read version, each
StorageServer returns the same result, or waits for the version, or answers
that the read version is too old. The client chooses the StorageServer of a
read. See [The client](client.md).

FoundationDB divides the key space into shards. Each shard has a team of
StorageServers, and each mutation has the tags of the team of its key
(paper, section 2.4.3). redwall has one shard with the whole key space.
The team is the list of StorageServers that the caller of
`redwall:open/1` names.

## The storage engine

A StorageServer keeps the keys and the values in a storage engine. A
cluster of FoundationDB is configured with one storage engine
(`configure ssd`, `configure memory`). redwall follows this.

| Engine | Module | Data | Data of a StorageServer after its stop |
|---|---|---|---|
| `ets` (default) | [redwall_storage_ets](../src/redwall_storage_ets.erl) | ETS tables in memory | Lost |

**Configuration.** The key `storage_engine` of the configuration of
`redwall:start_cluster/2` sets the engine of the cluster on a node. Every node
of a cluster has the same value. See [Start](cluster.md#start). A value of
`storage_engine` that is not `ets` is the name of a module with this
behaviour.

**Behaviour of an engine.**
[redwall_storage_engine](../src/redwall_storage_engine.erl) is the behaviour
of an engine. Its functions are: write the mutations of a transaction at a
version, remove the writes above a version (the rollback), set the oldest
version, read at a version, read and store the rows of a copy, and remove
every key. `view/1` returns the part of the store for a process other than the
StorageServer: a client that reads in its own process, the process of a page
of a copy, and the harness of the simulation.

**Status.** `redwall_status:status/1` has the engine in the key
`storage_engine`, and the problem `storage_engines_differ` if two
StorageServers have two engines.

Limitations:

- redwall has no engine that writes to disk.
- The interface is that of the engine `ets`: the engine keeps the
  versions of the MVCC window. A StorageServer of FoundationDB keeps
  these versions in memory for every engine, and writes only older
  versions to the engine. An engine on a disk will need that division,
  and the interface will change for it.
- A StorageServer does not read the data of an engine at its start.
- The log of a StorageServer is in memory with every engine, so an engine on a
  disk alone does not keep the data of a cluster over the stop of every
  node.

### The engine `ets`

FoundationDB has an ordered keyspace. Every structure of redwall that
holds keys keeps the keys in their order.

**Newest versions.** The data of the engine is an ETS table of type
`ordered_set` with one row for each key. The row has the newest version of the
key. The table of the data is readable by other processes. A client on the
node of the StorageServer reads it in its own process. See [The
client](client.md).

**Older versions.** A second ETS table of type `ordered_set` has one row for
each older version of a key, with the key and the version as its key. A read
at a version below the newest version of a key reads one row of this table.

**Changes.** A third ETS table of type `ordered_set` has the changes of each
transaction above the oldest version: each key, the version that the change
replaced, and whether the change is a clear. A row has at most 100 changes. A
rollback examines only the versions that it removes. A rise of the oldest
version removes the replaced versions without a search for them.

**Limit of the removal.** The removal of replaced versions has a limit for
each push or answer with records: 1,000 changes, plus 2 for each change since the
removal before, plus at most 99 for the rest of a row. Without the limit, the
first record after a time without commits removes every version of the MVCC
window in one step.

The owner of the project chose this layout from two benchmarks of
2026-11-22 and 2026-11-23, which are not part of this repository:

- Four stores were compared: `gb_trees`, an ETS table with one row for
  each key, an ETS table with one row for each version, and a NIF with
  `std::map`. An ETS table has a read of one key in about 1 us, lets
  other processes read at the same time, and has no long single write.
- A row with every version of a key costs a copy of every version for
  each read and each write of a key with many versions. The row
  therefore has the newest version only, and the older versions are in
  the second table.

## The StorageServers of a cluster

The coordinated state has the StorageServer of each node of the cluster.

1. A StorageServer with the option `worker` registers with the worker of
   its node. The application sets the option for its StorageServer.
2. The worker reports the StorageServer to the ClusterController with its
   registration. The registration has the epoch for which the StorageServer has
   caught up.
3. The ClusterController records it in the coordinated state
   (`redwall_cstate:storage/4`), and gives the StorageServers of the
   coordinated state to every worker in the information about the
   database.

`redwall:open/0` reads from the StorageServers of that list, with the
StorageServers of the node of the client first. A node without a StorageServer
reads from the other nodes by message. The recovery selects the members of an
epoch from the StorageServers of the workers.
`redwall_status:status/1` reports on the StorageServers of that list.

A StorageServer that has stopped stays in the list until a StorageServer of
its node registers, so the status names it as a StorageServer that does not
run. `redwall_cstate:forget_storage/3` removes a node that does not start
again.

## Select

`redwall:select/4` evaluates an ETS match spec on the keys of a range,
and returns the results in the order of the keys:

```erlang
%% The numbers of the users with the status `active'.
Spec = [{{{user, '$1'}, #{status => active}}, [], ['$1']}],
redwall:transactional(Db, fun(Tx) ->
    redwall:select(Tx, {user, 0}, {user, 1000000}, Spec, [{limit, 100}])
end).
```

**Match spec.** The match spec is for rows `{Key, Value}`. The result is the
result of `ets:match_spec_run/2` on the result of `get_range/3`. The
StorageServer evaluates the match spec. A value that does not match does not
reach the client, and on the node of the StorageServer it is not copied for
the caller. The options are a list. `{limit, N}` returns the first `N`
results.

**Transaction.** The function sees the sets and the clears of its transaction.
The transaction gets the whole range as a read conflict range, as
`get_range/3` does. A write of another transaction to a key of the range that
does not match is a conflict too, because the write can make the key match. A
select of a snapshot gives no conflict.

**Cost.** The StorageServer walks the rows of the range. The cost of a select
grows with the number of keys of the range, and not with the number of
results. A select is not an index.

**Supported engines.** Only the StorageServer with ETS tables supports the
function. Its handle has the feature `select`. On a StorageServer without the
feature, a select on the node of the StorageServer raises
`{unsupported, select}`.

FoundationDB and erlfdb have no such function. This part is not in the paper.

The StorageServer walks the range with `ets:next_lookup/2`. A benchmark
on 2026-11-23, which is not part of this repository, compared the walk
with `ets:select/2` on a table of 1,000,000 rows. `ets:select/2` with
guards for the range reads every row of the table: about 20 ms for a
range of 100 keys, against 6 us for the walk. The owner of the project
chose the walk.

## Watches

A watch is a request with a key, a value and a version
(`redwall_storage:watch_value/5`). It is the `WatchValueRequest` of
FoundationDB 7.3.62. The client sends it after the commit of a
transaction with a watch. See [Watches](client.md#watches).

1. The StorageServer keeps the request until its version is at or above
   the version of the request.
2. The StorageServer reads the key at its version. If the value differs
   from the value of the request, it answers `{ok, Version}` with its
   version.
3. Otherwise it keeps the request in an ETS table of the type
   `ordered_set` with the key `{Key, Reference}`. When it applies a
   record with a set or a clear of the key, or with a clear of a key
   range that contains the key, it reads the key again.
4. After `watch_timeout_ms` (default 30,000, `WATCH_TIMEOUT` of
   FoundationDB), it answers `{error, timed_out}` and removes the
   request. A request of a client that has stopped therefore leaves the
   StorageServer.
5. With `max_watches` requests (default 100,000), it answers
   `{error, watch_cancelled}` to a new request whose value does not
   differ.

**Answers.** The version of the StorageServer can be the LSN of a record that
a recovery discards. An answer `{ok, Version}` is therefore not a proof of a
committed change, and the client reads the key at a read version.

**Rollback.** After a rollback, the StorageServer reads the key of every
request again. A discarded record can be the reason that a value did not
differ. The planted bug `WatchNoRecheck` of the model shows a watch that never
becomes ready without this read.

**Removed data.** A StorageServer that removes its data, for a copy or
after a reset of the database, answers `{error, not_ready}` to every
request.

**Cost.** A StorageServer without a watch performs one comparison of an
integer for each record that it applies.

Differences from FoundationDB:

- The StorageServer keeps one entry for each request. FoundationDB keeps
  one entry for each key, and the requests for the key share it.
- The limit is a number of requests. The limit of FoundationDB is a
  number of bytes.
- redwall has one time limit. FoundationDB uses 20 seconds in the place
  of 30 seconds while a StorageServer has no recent update.
