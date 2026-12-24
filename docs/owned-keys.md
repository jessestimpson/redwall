# Owned keys of a session

Status: proposal. The design is of 2026-12-24. redwall does not have this
feature. The design needs a change of `redwall:get/2` first. See
[Futures of reads](#futures-of-reads).

This document describes keys that belong to a session and that are outside
the key range of the session. The ClusterController clears these keys after
the end of the session. The document also describes a function that ends a
session before `grace_ms`.

[cluster.md](cluster.md#sessions) describes the sessions that redwall has
today.

## Problem

The end of a session clears one key range: the keys of the form
`{'$redwall', session_key, [Id | Suffix]}`. The identifier of the session
comes first in the key. An application that searches by another order needs an
index outside the range. The ClusterController does not clear the index.

[redwall_registry](../layers/redwall_registry) has this problem. A client that
looks up a name does not know the session of the name. The registry therefore
writes two keys for each name:

| Key | Value | After the end of the session |
|---|---|---|
| `{'$redwall', session_key, [Id, redwall_registry, Name]}` | The pid | Cleared |
| `[redwall_registry, Name]` | `{Id, Pid}` | Stays in the database |

The effects are:

- The index key stays until a process registers the same name again. A
  registry with names that are not used again grows without a limit.
- A lookup reads both keys, because an index key can be abandoned.
- A watch on the index key does not become ready when the node of the process
  stops.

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
- The end of a session, the lease and the present keys of a session keep their
  rules.

The following are not goals:

- The stop of the processes that depend on a session. The application stops
  them. See [Processes of a session](#processes-of-a-session).
- An owned key with more than one owner.
- A mapper from a key of a session to another key.

## Design

### Overview

1. A transaction sets an owned key with `redwall_session:set_owned/4`. The
   function writes the key and an ownership row.
2. The transaction that ends the session clears the key of the session and its
   key range, as today. It also writes an end record.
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
- The ownership rows are not in the range of `session_key`. The transaction
  that ends a session clears that range, and the cleanup would then have no
  ownership rows.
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

1. Read the key of the session `Id` with `check/2`.
2. Read `Key`.
3. If `Key` has another owner, clear the ownership row of that owner.
4. Set `Key` and the ownership row of `Id`.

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

`redwall_session:manage/3` clears the key of the session and the range of
`session_key`, as today. It also sets the end record. It reads no ownership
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

The ClusterController runs the cleanup in this way:

- The leader learns the end records from each transaction of `manage/3`, which
  reads them with a range read. A new leader therefore finds the end records of
  an earlier leader with its first transaction.
- One process performs the cleanup, one transaction after another. The process
  is not the process of the transactions for the sessions (`session_job`), so a
  long cleanup does not delay the start or the end of another session.
- If the process stops, or a transaction has no result, the leader starts the
  cleanup again at the next poll. The end record is still in the database.

The transactions of the cleanup do not compare the term of the leader. Two
leaders can clean one session at the same time. Both clear only keys of a
session that has ended, and the Resolver rejects one of two transactions that
read and clear the same rows.

A transaction of the cleanup and `set_owned/4` of another session on the same
key conflict, because each one reads a row or a key that the other one writes.
The cleanup then runs again, and finds the new owner or no row.

### Futures of reads

`redwall:get/2` of today waits for the answer of the StorageServer, and returns
the value. `redwall:wait/1` returns its argument. A transaction that reads 100
keys from a StorageServer on another node has 100 round trips, one after
another. In erlfdb, `get/2` returns a future, and the application can start
many reads before it waits for the first one.

This step gives `redwall:get/2` the behaviour of erlfdb:

| Case | Result of `get/2` |
|---|---|
| The transaction has set or cleared the key | The value or `not_found`, as today |
| A StorageServer on the node of the client answers with a direct read | The value or `not_found`, as today |
| Every other read | A future. `get/2` has sent the request |

The rules are:

- `get/2` returns the state of the key at the time of the call. A later `set/3`
  of the same transaction does not change the result of the future.
- `get/2` adds the read conflict key at the time of the call. A future without a
  `wait/1` counts as a read.
- The first read of a transaction waits for the read version, as today.
- `wait/1` receives the answer. If the StorageServer does not answer in its part
  of the 5 seconds, or has stopped, `wait/1` sends the request to the next
  StorageServer. The errors are those of `get/2` today, and `wait/1` raises
  them.
- `is_ready/1`, `get/1`, `get_error/1`, `wait_for_any/1,2` and
  `wait_for_all/1,2` accept the future.
- Only the process that called `get/2` can wait for the future.
- An answer that arrives after the end of the transaction does not stay in the
  mailbox of the process. The request uses an alias of the process, and the end
  of the transaction removes the alias and the answers that have arrived.

A caller without `wait/1` works today, and gets a future after this change when
no direct read answers. Some tests and some clients of the simulation have no
`wait/1`. This step corrects them. A part of the tests runs with
`direct => false`, so that a missing `wait/1` fails.

`get_range/3,4`, `select/4` and `get_mapped_range/4,5` still wait for their
answer after this step. The cleanup needs `get/2` only.

The step changes each read by message, so it is a change of its own. The whole
simulation, the check with Porcupine and the trace validation run before the
next step.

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

The event `{ended, Id}` states today that the key range of the session is
cleared. With this design, it states that the session has ended and that its
range of `session_key` is cleared. Owned keys can remain until the cleanup has
cleared them.

### End of a session by its worker

A worker that stops does not end its session today. The names of a node that
stops for a deployment stay for `grace_ms`. The function
`redwall_session:close(Cluster, Timeout)` ends the session of the worker of the
node:

1. The application stops the processes that depend on the session.
2. The application calls `close/2`.
3. The worker ends its lease, sends the event `{lost, Id}`, and requests no
   session until it starts again. `state/1` returns `{lost, Id}`.
4. The worker sends the request to the ClusterController.
5. The ClusterController ends the session with its next transaction for the
   sessions, without the wait for `grace_ms`.

The result is `ok` after the transaction has committed, or
`{error, timeout}`. After `{error, timeout}`, the session ends as after a stop
of the worker, unless the ClusterController has received the request.

The lease ends before the request is sent, so the rule of the lease holds: a
session does not end while its lease lasts. The worker ignores an answer to a
registration that arrives after step 3.

## Use in redwall_registry

The registry has one owned key for each name: `[redwall_registry, Name]` with
the value `Pid`.

| Operation | Steps in one transaction |
|---|---|
| `register_name/2` | Read the owned key. If the owner is another session that is open, return `no`. Otherwise call `set_owned/4` |
| `whereis_name/1` | Read the owned key |
| `unregister_name/1` | Call `clear_owned/3`, if the value is the pid |
| Start of a monitor | Read `owned/2` of the held session, and then each key |

A registration of another pid in the same session also returns `no`, as today.

| Property | Today | With owned keys |
|---|---|---|
| Reads of a lookup | 2 | 1 |
| Reads of a registration of a free name | 2 | 3. `set_owned/4` reads the name again |
| Keys written by a registration | 2 | 2 |
| Keys that stay after the end of a session | 1 for each name | None after the cleanup |
| A watch on a name becomes ready after the stop of the node | No | Yes, after the cleanup |
| A name of an ended session can be registered again | At once | At once |
| Result of `whereis_name/1` after the end of the session, before the cleanup | `undefined` | The pid of the stopped process |

The last row is a disadvantage of the design. A lookup that needs `undefined`
at once also calls `is_open/2`, and has the 2 reads of today.

### Processes of a session

Owned keys do not change which process stops the registered processes of a node.
`redwall_registry_lease` on the node kills them when the lease ends. The
ClusterController does not wait for that. Two cases need separate work:

| Case | Effect | Work |
|---|---|---|
| `redwall_registry_sup` stops while its node holds the session | The table of the registered processes is lost. If the lease ends before a new supervisor reads the names, no process kills the registered processes | Kill the processes, or read the names again before the lease ends. Add a stop of the supervisor to the simulation |
| A node is suspended for longer than `grace_ms - timeout_ms` | Its processes can run after another node has registered their names | Fencing by the application |

For fencing, a process calls `redwall_session:check(Tx, Id)` with the session of
its registration in each transaction. A transaction then cannot commit after
the end of the session. `get_owned/2` returns that session. An application that
writes to another system must send the identifier with each write, and that
system must reject a write of an earlier owner.

## Options

| Key of `sessions` | Meaning | Default |
|---|---|---|
| `cleanup_batch` | The largest number of owned keys that one transaction of the cleanup clears | 100, a first value. A benchmark decides the value |

Estimates, not measurements, of the time of the reads of owned keys, for a node
with 100,000 owned keys and a batch of 100:

| Time of one read | `get/2` of today | `get/2` with futures |
|---|---|---|
| 25 us, the p50 of a read by message in the benchmark of the README, on one computer | 2.5 s | Not estimated. The work of the StorageServer is the larger part of the time |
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
| A function `get_many/2` that reads several keys with one message | It saves messages, and no round trip compared with futures. erlfdb has no such function, and code that is written for erlfdb does not become faster. A benchmark can show later that the number of messages matters |

## Changes

| Part | Change |
|---|---|
| `redwall`, `redwall_tx` | The futures of `get/2` |
| `redwall_session` | The functions, the end record in `manage/3`, and the transaction of the cleanup |
| `redwall_cluster_controller` | The process of the cleanup, and the end of a session on request |
| `redwall_worker` | `close/2` |
| `redwall_registry` | One owned key for each name |

Every node with a candidate must have the new version before an application
writes an owned key. A ClusterController of an earlier version writes no end
record, and the owned keys of the sessions that it ends are abandoned.

The order of the work:

1. The futures of `get/2`, as a change of its own.
2. The model of the owned keys.
3. `set_owned/4`, `get_owned/2`, `clear_owned/3`, `owned/2`, `is_open/2`, the
   end record and the cleanup, with the simulation.
4. `redwall_registry` on owned keys, with a stop of the supervisor in its
   simulation.
5. `close/2`.

## Verification

### Futures

| Check | Method |
|---|---|
| The results of several futures that wait in any order are the results of the reads one after another | A unit test with random transactions, with `direct => false` |
| A StorageServer stops between `get/2` and `wait/1` | The simulation, with clients that start several reads before the first `wait/1` |
| A future without `wait/1` adds a read conflict key | A planted defect that adds the key in `wait/1`. `no_conflict` must find it |
| No answer stays in the mailbox after the end of a transaction | A unit test |
| The client histories are strictly serializable | Porcupine, on runs with these clients |

### Model

`formal/Session.tla` gets the owners of the owned keys, the ownership rows and
the end records. New actions are a transaction of a client that sets an owned
key, a transaction that takes a key of an ended session, one transaction of the
cleanup, and a request to end a session.

| Property | Statement |
|---|---|
| `RowsMatch` | R-1 |
| `NoAbandonedKey` | R-2 |
| `ForeignKeyKept` | A transaction of the cleanup clears no key of an open session |
| `LeaseSafe` | The present invariant, with a request to end a session |
| `CleanupEnds`, a temporal property | Each owned key of an ended session is cleared or gets another owner, under fairness of the leader |

| Planted bug | Property that must fail |
|---|---|
| The end of a session writes no end record | `NoAbandonedKey` |
| `set_owned/4` does not read the key of the session | `NoAbandonedKey` |
| `set_owned/4` keeps the ownership row of the earlier owner | `RowsMatch` |
| The cleanup clears the end record while rows remain | `NoAbandonedKey` |
| The cleanup does not compare the owner, and `set_owned/4` keeps the row of the earlier owner | `ForeignKeyKept` |
| `close/2` sends the request before the end of the lease | `LeaseSafe` |

### Simulation

The runs with sessions get writes of owned keys, transactions that take a key
of an ended session, and calls of `close/2`. The size of a batch is 2, so that
a cleanup has several transactions and a ClusterController can stop between
two of them. An audit reads the sessions, the owned keys, the rows and the end
records at one read version.

| Invariant | Statement |
|---|---|
| `owned_rows` | R-1 at the read version of each audit |
| `owned_abandoned` | R-2 at the read version of each audit |
| `owned_kept` | An audit has each acknowledged owned key whose session is open and that no other transaction changed |
| `owned_final`, at the end of a run | No end record remains, and each owned key has an open session |

The planted defects are those of the model, except the defect of the lease,
which `session_lease` must find. The statistics of the suite must show that a
ClusterController stopped during a cleanup in at least one run.

Trace validation gets the new actions, or states that it does not cover them.

VERIFIED.md gets entries only after these checks have passed.

## Limitations

- An application that changes an owned key with `redwall:set/3`,
  `redwall:clear/2` or `redwall:clear_range/3` breaks R-1. An ownership row can
  then name a key that is absent or has another value. The cleanup clears the
  row and leaves a key without the owner in place. An owned key that the
  application writes without its row is abandoned.
- `redwall:get/2` returns the value `{redwall_owned, Id, Value}`. A match spec
  of `select/4` and a mapper also see that value.
- Each owned key uses the memory of two keys, and each StorageServer has both.
- The time between the end of a session and the clear of its last owned key has
  no bound while the cluster has no epoch or is overloaded.
- The design depends on the lease as before. It does not protect against a node
  that is suspended.

## Decisions

- `whereis_name/1` uses 1 read. It can return the pid of a stopped process
  until the cleanup has cleared the name. It returns such a pid for up to
  `grace_ms` also today.

- `redwall:get/2` returns a future for a read by message. This is the first step
  of the work.

## Open question

- Which `cleanup_batch` gives a short cleanup without a delay of other readers?
  The StorageServer handles one request at a time, so a large batch delays the
  reads of other clients. A benchmark decides the value.
