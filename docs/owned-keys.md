# Owned keys of a session

Status: implemented. redwall has the owned keys, the end record, the cleanup and
`redwall_session:close/2`, and `redwall_registry` uses the owned keys. See
[Changes](#changes).

This document describes keys of the application that belong to a session.
The ClusterController clears these keys after the end of the session. The
document also describes a function that ends a session before `grace_ms`.

The document was written when each session also had a key range of its own,
which the transaction at the end of the session cleared. That key range and
its functions (`key/2`, `range/1,2`, `check/2` and `set/4`) are removed,
because `redwall_registry`, the only application of this repository that used
them, uses owned keys. "Problem" describes the state before the owned keys.

[cluster.md](cluster.md#sessions) describes the sessions of redwall.

## Problem

Before the owned keys, the end of a session cleared one key range: the keys of
the form `{'$redwall', session_key, [Id | Suffix]}`. The identifier of the
session came first in the key. An application that searched by another order
needed an index outside the range. The ClusterController did not clear the
index.

[redwall_registry](../layers/redwall_registry) had this problem before it used
owned keys. A client that looks up a name does not know the session of the
name. The registry therefore wrote two keys for each name:

| Key | Value | After the end of the session |
|---|---|---|
| `{'$redwall', session_key, [Id, redwall_registry, Name]}` | The pid | Cleared |
| `[redwall_registry, Name]` | `{Id, Pid}` | Stays in the database |

The effects were:

- The index key stayed until a process registered the same name again. A
  registry with names that are not used again grew without a limit.
- A lookup read both keys, because an index key could be abandoned.
- A watch on the index key did not become ready when the node of the process
  stopped.

## Terms

| Term | Definition |
|---|---|
| Owned key | A key of the application that belongs to one session |
| Owner | The session in the value of an owned key |
| Ownership row | A key of redwall that names one owned key of one session |
| End record | A key of redwall that states that a session has ended and that its owned keys are not all cleared |
| Cleanup | The transactions that clear the owned keys of an ended session |
| Abandoned key | An owned key whose owner has ended, and that no cleanup will clear |

## Goals

- No owned key is abandoned, also when the ClusterController changes during a
  cleanup.
- The transaction that ends a session has a constant size.
- An application reads an owned key with one read.
- The end of a session and the lease keep their rules.

The following are not goals:

- The stop of the processes that depend on a session. The application stops
  them. See [Processes of a session](#processes-of-a-session).
- An owned key with more than one owner.

## Design

### Overview

1. A transaction sets an owned key with `redwall_session:set_owned/4`. The
   function writes the key and an ownership row.
2. The transaction that ends the session clears the key of the session, and
   writes an end record.
3. The ClusterController starts the cleanup. Each transaction of the cleanup
   clears a limited number of owned keys and their ownership rows.
4. The last transaction of the cleanup clears the end record.

### Keys

| Key | Value | Written by | Cleared by |
|---|---|---|---|
| `Key`, chosen by the application | `{redwall_owned, Id, Value}` | `set_owned/4` | `clear_owned/3`, or the cleanup |
| `{'$redwall', session_owned, [Id, Key]}` | `true` | `set_owned/4` | `clear_owned/3`, `set_owned/4` of another session, or the cleanup |
| `{'$redwall', session_ended, Id}` | `true` | The transaction that ends the session | The last transaction of the cleanup |

- The value of an owned key has the owner. The cleanup needs the owner to
  leave a key of another session in place.
- `redwall_session:sessions/1` reads the keys from `{'$redwall', session, 0}`
  to `{'$redwall', session_end, 0}`. The atoms `session_ended` and
  `session_owned` are above `session_end`, so the new keys are outside that
  read. The atom `session_cleanup` would be inside it.
- A key of the form `{'$redwall', _, _}` is a key of a database of every kind,
  so the feature needs no change of `redwall_key`.

### Functions

| Function | Meaning |
|---|---|
| `redwall_session:set_owned(Tx, Id, Key, Value)` | Sets `Key` to `Value` with the owner `Id`. Raises `{session_ended, Id}` if the session is not open |
| `redwall_session:get_owned(TxOrSnapshot, Key)` | Returns `{Id, Value}`, or `not_found` |
| `redwall_session:clear_owned(Tx, Id, Key)` | Clears `Key` and its ownership row if the owner is `Id`. Otherwise changes nothing |
| `redwall_session:owned(TxOrSnapshot, Id)` | Returns the owned keys of the session, in the order of the keys |
| `redwall_session:is_open(TxOrSnapshot, Id)` | Whether the session is open at the read version |

`set_owned/4` performs these steps in the transaction:

1. Read the key of the session `Id`. Raise `{session_ended, Id}` if it is absent.
2. Read `Key`.
3. If `Key` has another owner, clear the ownership row of that owner.
4. Set `Key` and the ownership row of `Id`.

The reads of step 1 and step 2 do not depend on each other. `set_owned/4`
starts both reads before it waits for the first one.

`set_owned/4` replaces the value of any owner. An application that must not
replace the value of an open session reads the key first.

### Rules

- **R-1.** An owned key with the owner `Id` has the ownership row of `Id`, and
  an ownership row of `Id` names a key with the owner `Id`. Each function
  above keeps this rule in one transaction.
- **R-2.** A session that has an ownership row is open, or has an end record.
- **R-3.** No transaction adds an ownership row for a session that has ended.
  `set_owned/4` reads the key of the session, so a transaction that commits
  after the end of the session fails with a conflict.
- **R-4.** No later session has the identifier of an ended session.

R-1 and R-2 state that no owned key is abandoned: the ClusterController finds
each ended session through its end record, and each owned key through its
ownership row. R-3 states that the number of ownership rows of an ended
session does not grow, so the cleanup ends.

R-1 holds only if the application changes an owned key with these functions
only. See [Limitations](#limitations).

### End of a session

`redwall_session:manage/3` clears the key of the session and sets the end
record. It reads no ownership
row, so the size of the transaction does not depend on the number of owned
keys.

The transaction writes an end record for each session, also for a session
without an owned key. The first transaction of the cleanup then finds no
ownership row and clears the end record.

### Cleanup

One transaction of the cleanup of the session `Id` performs these steps:

1. Read at most `batch` ownership rows of `Id`.
2. Call `redwall:get/2` for the owned key of each row, and then wait for all
   results. Clear each key whose owner is `Id`.
3. Clear the ownership rows of step 1.
4. If step 1 returned fewer than `batch` rows, clear the end record.

The ClusterController runs the cleanup.

**End records.** The leader learns the end records from each transaction of
`manage/3`, which reads them with a range read. A new leader therefore finds
the end records of an earlier leader with its first transaction. The read of
the end records in `manage/3` is a snapshot read, so that a transaction of the
cleanup does not conflict with the start or the end of a session.

**Process of the cleanup.** A temporary process performs each transaction of
the cleanup, and one transaction runs at a time. The process is not the
process of the transactions for the sessions (`session_job`), so a long
cleanup does not delay the start or the end of another session. The leader
stops a process that has run for 5 seconds, or whose Proxy is not the Proxy of
the epoch. If the process stops, or a transaction has no result, the leader
starts the next transaction at the next poll or registration. The end record
is still in the database.

**Order of the sessions.** The leader takes the sessions with an end record in
turn, so that a session whose cleanup fails does not stop the cleanup of
another session.

The transactions of the cleanup do not compare the term of the leader. Two
leaders can clean one session at the same time. Both clear only keys of a
session that has ended, and the Resolver rejects one of two transactions that
read and clear the same rows.

A transaction of the cleanup and `set_owned/4` of another session on the same
key conflict, because each one reads a row or a key that the other one writes.
The cleanup then runs again, and finds the new owner or no row.

### Futures of reads

`redwall:get/2` returns a future if the read needs an answer. A transaction can
start many reads before it waits for the first one.
[client.md](client.md#futures) describes the futures of redwall.

The cleanup depends on these properties:

- The range read of step 1 obtains the read version. `get/2` therefore sends
  each request of step 2 at the time of the call.
- `get/2` adds the read conflict key at the time of the call.
- The process of the cleanup starts the reads and waits for them. Only the
  process that started an operation can wait for its future.
- If a StorageServer does not answer in its part of the 5 seconds, or has
  stopped, the wait sends the request to the next StorageServer.

### Owned keys during the cleanup

An owned key can stay in the database for some time after the end of its
session. A reader has two choices:

| Reader | Reads | Result during the cleanup |
|---|---|---|
| `get_owned/2` | 1 | The value of the ended session |
| `get_owned/2`, then `is_open/2` on the owner | 2 | The reader learns that the session has ended |

A transaction that finds another owner can call `is_open/2`. If the session of
the owner is not open, the transaction can take the key with `set_owned/4`. It
does not wait for the cleanup.

### Events

The event `{ended, Id}` states that the session has ended. Owned keys can
remain until the cleanup has cleared them.

### End of a session by its worker

A worker that stops does not end its session. Without a call of `close/2`, the
names of a node that stops for a deployment stay for `grace_ms`. The function
`redwall_session:close(Cluster, Timeout)` ends the session of the worker of the
node:

1. The application stops the processes that depend on the session.
2. The application calls `close/2`.
3. The worker ends its lease, sends the event `{lost, Id}`, and requests no
   session until it starts again. `state/1` returns `{lost, Id}`.
4. The worker sends a registration with the key `close` and without the key
   `session`. The worker repeats this registration at each poll, so that a new
   ClusterController also receives the request.
5. The ClusterController ends the session with its next transaction for the
   sessions, without the wait for `grace_ms`.
6. The ClusterController sends the message `session_closed` to the worker after a
   transaction that started after the request, if no session of the worker is
   open.
7. The worker sends the event `{ended, Id}`, and `close/2` returns `ok`.

The result is `ok` after step 7, or `{error, timeout}`. After
`{error, timeout}`, the worker continues to repeat the request until step 7. A
second call of `close/2` waits for the same end.

The lease ends before the request is sent, so the rule of the lease holds: a
session does not end while its lease lasts. The worker ignores an answer to a
registration that arrives after step 3.

A ClusterController of an earlier version of redwall ignores the key `close`. The
registration has no key `session`, so such a ClusterController ends the session
after `grace_ms`.

## Use in redwall_registry

The registry has one owned key for each name: `[redwall_registry, Name]` with
the value `Pid`.

| Operation | Steps in one transaction |
|---|---|
| `register_name/2` | Read the owned key, and call `is_open/2` for its owner. If the owner is open, return `yes` for the same pid and `no` for another pid. Otherwise call `set_owned/4` |
| `whereis_name/1` | Read the owned key |
| `unregister_name/1` | Call `clear_owned/3`, if the value is the pid |
| Start of a monitor | Read `owned/2` of the session of the node, and then each key |

A registration of another pid in the same session also returns `no`.

| Property | With an index key | With owned keys |
|---|---|---|
| Reads of a lookup | 2 | 1 |
| Reads of a registration of a free name | 2 | 3. `set_owned/4` reads the name again |
| Keys written by a registration | 2 | 2 |
| Keys that stay after the end of a session | 1 for each name | None after the cleanup |
| A watch on a name becomes ready after the stop of the node | No | Yes, after the cleanup |
| A name of an ended session can be registered again | At once | At once |
| Result of `whereis_name/1` after the end of the session, before the cleanup | `undefined` | The pid of the stopped process |

The last row is a disadvantage of the design. A lookup that needs `undefined`
at once also calls `is_open/2`, and then has 2 reads.

### Processes of a session

Owned keys do not change which process stops the registered processes of a node.
`redwall_registry_lease` on the node kills them when the lease ends. The
ClusterController does not wait for that. Two cases need more than the lease:

| Case | Effect | Solution |
|---|---|---|
| `redwall_registry_sup` stops while its node holds the session | If the lease ends before a new supervisor reads the names, `redwall_registry_lease` does not kill the registered processes | The application starts `redwall_registry_sup` before the registered processes, under a `rest_for_one` supervisor. The registered processes then end with `redwall_registry_sup`. No test covers this case |
| A node is suspended for longer than `grace_ms - timeout_ms` | Its processes can run after another node has registered their names | Fencing by the application |

For fencing, a process calls `redwall_session:is_open(Tx, Id)` with the session of
its registration in each transaction, and ends the transaction if the result is
`false`. A transaction then cannot commit after the end of the session. `get_owned/2` returns that session. An application that
writes to another system must send the identifier with each write, and that
system must reject a write of an earlier owner.

## Options

| Key of `sessions` | Meaning | Default |
|---|---|---|
| `cleanup_batch` | The largest number of owned keys that one transaction of the cleanup clears | 100, a first value. A benchmark decides the value |

Estimates, not measurements, of the time of the reads of owned keys, for a node
with 100,000 owned keys and a batch of 100:

| Time of one read | A wait for each read before the next one | Every read of a batch started before the first wait |
|---|---|---|
| 25 us, the p50 of a read by message in the benchmark of the README, on one computer | 2.5 s | 0.7 s, from the measurement of 100 reads in [client.md](client.md#futures) |
| 500 us, assumed for a network | 50 s | 0.5 s, and the work of the StorageServer |

Each transaction of the cleanup also reads its ownership rows, gets a read
version and commits. The estimates do not contain these times.

## Failures

| Event | Effect |
|---|---|
| The ClusterController stops during a cleanup | The next leader finds the end record, and continues with the ownership rows that remain |
| The cluster has no epoch | The cleanup waits, as every other transaction |
| A transaction of the cleanup has no result | The leader starts the cleanup again. A transaction that did commit has cleared its rows, so the next one reads other rows |
| The recovery resets the database | Every session, owned key, ownership row and end record is lost |
| A cleanup and a high commit rate | The limit of the commit rate also delays the transactions of the cleanup |

## Alternatives

| Alternative | Reason against it |
|---|---|
| A mutation `clear_mapped_range` in the log | The StorageServer computes the cleared keys, so the Resolver does not know them. A write conflict range on the whole index would be necessary. With shards, the keys of the index can be on another StorageServer than the keys of the session |
| One transaction that reads the range of the session and clears the index | The size of the transaction grows with the number of keys, and the work occurs after the failure of a node |
| One index key for each name, and a read of the key of the session in each lookup | Abandoned keys stay, and the names of one session need a read of every name |
| A periodic read of the whole index, which clears abandoned keys | The cost grows with the number of keys of all sessions |
| No end record. The leader compares the sessions of the ownership rows with the open sessions | Each search reads at least one row for each session with owned keys. The end record gives the same result with one range read |
| A cleanup that does not read the owned keys | Saves one read for each key. R-1 makes the read unnecessary. The design keeps the read, because a write of the application without `set_owned/4` could otherwise cause the loss of a key of another session |
| A function `get_many/2` that reads several keys with one message | It saves messages, and no round trip compared with the futures of `get/2`. erlfdb has no such function, and code that is written for erlfdb does not become faster. A benchmark can show later that the number of messages matters |

## Changes

| Part | Change |
|---|---|
| `redwall_session` | The functions, the end record in `manage/3`, and the transaction of the cleanup |
| `redwall_cluster_controller` | The process of the cleanup, and the end of a session on request |
| `redwall_worker` | `close/2` |
| `redwall_registry` | One owned key for each name |

Every node with a candidate must have the new version before an application
writes an owned key. A ClusterController of an earlier version writes no end
record, and the owned keys of the sessions that it ends are abandoned.

The order of the work:

1. The futures of `get/2`. This step is done.
2. The model of the owned keys, `formal/Owned.tla`. This step is done.
3. `set_owned/4`, `get_owned/2`, `clear_owned/3`, `owned/2`, `is_open/2`, the
   end record and the cleanup, with the simulation. This step is done.
4. `redwall_registry` on owned keys. This step is done.
5. `close/2`, with its part of the model `formal/Session.tla`. This step is done.

## Verification

### Futures

The checks of the futures are complete. The entry `C5` of
[VERIFIED.md](../VERIFIED.md) covers reads that are in progress at the same
time. The clients of the simulation also start such reads.
[verification.md](verification.md) has the example-based tests of the futures.

### Model

[formal/Owned.tla](../formal/Owned.tla) is the model of the owned keys, their
ownership rows, the end records and the cleanup. It is a model of its own, and
not a part of `formal/Session.tla`, because the cleanup does not depend on the
lease. [formal/README.md](../formal/README.md) has the bounds and the results.
All configs passed on 2026-12-24.

| Property | Statement |
|---|---|
| `RowsMatch` | R-1 |
| `NoAbandonedKey` | R-2 |
| `ForeignKeyKept` | A transaction of the cleanup clears no key of another session |
| `CleanupEnds`, a temporal property | Each owned key of an ended session is cleared or gets another owner, under fairness of the leader |
| `RecordsEnd`, a temporal property | Each end record is cleared, under fairness of the leader |

| Planted bug | Property that must fail |
|---|---|
| The end of a session writes no end record | `NoAbandonedKey` |
| `set_owned/4` does not read the key of the session | `NoAbandonedKey` |
| `set_owned/4` keeps the ownership row of the earlier owner | `RowsMatch` |
| The cleanup clears the end record while rows remain | `NoAbandonedKey` |
| The cleanup does not compare the owner, and `set_owned/4` keeps the row of the earlier owner | `ForeignKeyKept` |

The model gave these results for the design:

- `RowsMatch`, `NoAbandonedKey` and `ForeignKeyKept` hold with two leaders that
  clean one session at the same time, and with a second transaction that ends
  a session after its cleanup.
- The cleanup of each session must run again and again until it succeeds. If
  the cleanup of one session always fails, and the leader only completes the
  cleanup of other sessions, the keys of the first session stay.
- `ForeignKeyKept` also holds without the read of the owned keys in the
  cleanup, if every application uses the functions of this document.

The function `close/2` depends on the lease, so `formal/Session.tla` contains it.
The invariant `LeaseSafe` covers the lease of a worker that ends its session. The
invariant `ClosedSafe` states that the session of a worker is not open after the
result `ok`. The model has 3 planted bugs of `close/2`:

- The worker sends the request and keeps its lease.
- The worker accepts an answer with a session after the request.
- The leader answers the request before its transaction has committed.

### Simulation

The runs with owned keys are runs with sessions in which clients also set, take
and clear owned keys. One transaction of the cleanup clears at most 1 or 2 keys,
so that a cleanup has several transactions. The harness kills the node of a
leader during a cleanup, and starts clients that take keys of a session during
its cleanup. An audit reads the sessions, the owned keys, the rows and the end
records at one read version.

| Invariant | Statement |
|---|---|
| `owned_rows` | R-1 at the read version of each audit |
| `owned_abandoned` | R-2 at the read version of each audit |
| `owned_kept` | An audit has each acknowledged owned key whose session is open and that no other client can have changed |
| `owned_final`, at the end of a run | No end record remains, and each owned key has an open session |

The 6 planted defects are those of the model. Each one is found.
[verification.md](verification.md#runs-with-owned-keys) has the runs and the
results. The entries `L4` to `L7` and `S7` to `S10` of
[VERIFIED.md](../VERIFIED.md) state the bounds. The entries `L8` and `S11` cover
`close/2`.

In other runs with sessions, clients call `close/2`. The invariant
`session_closed` states that the lease of the worker does not last and that the
session is not open after the result `ok`. The 3 planted bugs of the model are
also planted in the code. [verification.md](verification.md#runs-with-ends-of-sessions)
has the runs. Trace validation covers `close/2`.

Trace validation does not cover the owned keys, the ownership rows, the end
records or the cleanup.

## Limitations

- An application that changes an owned key with `redwall:set/3`,
  `redwall:clear/2` or `redwall:clear_range/3` breaks R-1. An ownership row can
  then name a key that is absent or has another value. The cleanup clears the
  row and leaves a key without the owner in place. An owned key that the
  application writes without its row is abandoned.
- `redwall:get/2` returns the value `{redwall_owned, Id, Value}`. A match spec
  of `select/4` also sees that value.
- Each owned key uses the memory of two keys, and each StorageServer has both.
- The time between the end of a session and the clear of its last owned key has
  no bound while the cluster has no epoch or is overloaded.
- The design depends on the lease as before. It does not protect against a node
  that is suspended.

## Decisions

- `whereis_name/1` uses 1 read. It can return the pid of a stopped process
  until the cleanup has cleared the name. It returns such a pid for up to
  `grace_ms` also without owned keys.

- `redwall:get/2` returns a future for a read that needs an answer. This was the
  first step of the work, and it is done.

## Open question

- Which `cleanup_batch` gives a short cleanup without a delay of other readers?
  The StorageServer handles one request at a time, so a large batch delays the
  reads of other clients. A benchmark decides the value.
