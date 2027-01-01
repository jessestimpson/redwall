# The client

The module [redwall](../src/redwall.erl) is the client. The functions have
the names, the arguments and the results of
[erlfdb](https://github.com/foundationdb-beam/erlfdb) 1.2.3, so that
redwall can replace erlfdb in an application later. The tags of the errors
differ from erlfdb. See "Error tags".

```erlang
Db = redwall:open(#{proxy => Proxy, storage => Storage}),
redwall:transactional(Db, fun(Tx) ->
    Balance = redwall:wait(redwall:get(Tx, account)),
    redwall:set(Tx, account, Balance + 1)
end).
```

| Group | Functions |
|---|---|
| Database and transaction | `open/1`, `create_transaction/1`, `transactional/2`, `snapshot/1` |
| Reads | `get/2`, `get_range/3,4`, `get_key/2`, `wait/1`, `wait/2` |
| Writes | `set/3`, `clear/2`, `clear_range/3` |
| Atomic operations | `add/3`, `bit_and/3`, `bit_or/3`, `bit_xor/3`, `min/3`, `max/3`, `byte_min/3`, `byte_max/3`, `atomic_op/4` |
| Versionstamps | `set_versionstamped_key/3`, `set_versionstamped_value/3`, `set_versionstamped_key_value/3`, `get_next_tx_id/1` |
| Commit and errors | `commit/1`, `reset/1`, `cancel/1`, `on_error/2` |
| Versions | `get_read_version/1`, `set_read_version/2`, `get_committed_version/1`, `get_versionstamp/1` |
| Conflict ranges and status | `add_read_conflict_key/2`, `add_read_conflict_range/3`, `is_read_only/1` |

## Transactions

A transaction of erlfdb is a mutable object of the C library of FoundationDB.
A transaction of redwall is an ETS table of type `ordered_set`, so that
several processes can use one transaction, as with erlfdb. A benchmark
measured 213 ns to create and delete such a table, and 1,915 ns for the state
of a transaction with 2 reads and 2 writes.

## Read versions

The first operation of a transaction that needs a read version asks for it. A
database of a cluster asks the read version batcher of the node, which sends
one request to the Proxy for several transactions. A database with the
option `proxy` asks the Proxy itself, unless the option `version_batcher` names
a process of `redwall_version_batcher` on the node. See
[Read version batcher](transactions.md#read-version-batcher).

## Reads

A read returns a write of the same transaction (paper, section 2.4.1).

Another read goes to a StorageServer. A database names one StorageServer or
several, and each of them has every key:

1. The read puts the StorageServers in an order. A hash of the read
   version selects the first one.
2. The read tries each StorageServer on the node of the client. It
   reads the ETS table of the StorageServer in the process of the
   client, without a message. The StorageServer publishes its version
   and its oldest version for this purpose. See
   [Handles of the StorageServers](#handles-of-the-storageservers).
3. If no StorageServer on the node has applied the read version, the
   read sends a message to each StorageServer in the order, on any
   node. A StorageServer that is behind, for example after its start,
   answers at once that it is behind, and the read continues with the
   next one. Another StorageServer process waits for the version. When a
   StorageServer is not alive or does not answer in its part of the
   time, the read continues with the next one.
4. If no StorageServer gave a result, the read sends a message to each
   StorageServer that is behind, and waits for the version. The read has
   5 seconds in total, in equal parts for the StorageServers.

A read that waits for a process returns a future, as in erlfdb. See
[Futures](#futures).

## Handles of the StorageServers

A direct read needs the handle of the StorageServer: the references of its
ETS tables and of its published versions. The first direct read of a
StorageServer on a node asks for the handle with a message. The node keeps
the handle in a `persistent_term`, and the later transactions of every
process on the node use it without a message.

A StorageServer has one handle from its start to its end. A StorageServer
that starts again has another pid, and the node asks for its handle. The
node removes the handle of a stopped StorageServer in one of two cases:

- A direct read finds that the tables do not exist.
- The node asks for the handle of another StorageServer.

Each of these changes of the `persistent_term` starts a global garbage
collection on the node.

Before 2026-12-26, each transaction asked for the handle at its first
direct read. A benchmark on 2026-12-26 measured the first read of a new
transaction at a version that the StorageServer had applied. The clients
ran on the node of the StorageServer. Each value is the median of 3 runs,
and the value of a run is the median of its reads:

| Load | Clients | With a message in each transaction | With a kept handle |
|---|---|---|---|
| None | 1 | 2.9 us | 1.0 us |
| None | 16 | 14.5 us | 1.0 us |
| 256 writers of 1 key | 1 | 10.3 us | 1.3 us |
| 256 writers of 10 keys, more than the StorageServer can apply | 16 | 15,797 us | 1.9 us |

A read at the version of a commit that the client has just made can start
before the StorageServer has applied the record. The read then sends a
message and waits. In the same benchmark, with 16 clients that read at the
commit version without a request for a read version, the part of such reads
rose from 9% to 28%, and the p99 of the read rose from 111 us to 128 us. The
median of the read fell from 26 us to 1 us.

## Errors

An error is `error({redwall_error, Code})` with the error code of FoundationDB
7.3: 1007 `transaction_too_old`, 1009 `future_version`, 1020 `not_committed`,
1021 `commit_unknown_result`, 1025 `transaction_cancelled`, 1036
`accessed_unreadable` and 1037 `process_behind`.

`on_error/2` follows `Transaction::onError` of
`fdbclient/NativeAPI.actor.cpp`. After 1020, 1021 and 1037 it waits for a
random part of a backoff that starts at 1 ms, doubles with each error and is
at most 100 ms. After 1007 and 1009 it waits for 10 ms. `transactional/2` then
runs the function again. The options `retry_delay_ms` and `max_retry_delay_ms`
of `redwall:open/1` set the first backoff and the highest backoff.
FoundationDB has the transaction option `max_retry_delay` for the highest
backoff, and no option for the first one.

## Profiles

A profile is a set of client options for one kind of StorageServer.
`redwall:open/1` takes the option `profile`, and an option of `open/1`
replaces the option of the profile. A StorageServer with another store gets a
profile of its own.

| Profile | For | `retry_delay_ms` | `max_retry_delay_ms` | `direct` |
|---|---|---|---|---|
| `default` | A StorageServer with the storage engine `ets`, which has the data in ETS tables in memory | 1 | 100 | `true` |

The values of FoundationDB are 10 ms for the first backoff and 1,000 ms for the
highest backoff.

## Keys

A key of redwall is an Erlang term, and the keys are in the order of the
Erlang terms. A key of FoundationDB is a byte string, and its tuple layer
encodes a tuple so that the keys with a common prefix of elements are one
key range. An Erlang tuple does not have this property, because Erlang
compares two tuples by their sizes first:

```erlang
lists:sort([{b}, {a, 1}, {a}, {a, 1, x}, {a, 2}]).
%% [{a},{b},{a,1},{a,2},{a,1,x}]
lists:sort([[b], [a, 1], [a], [a, 1, x], [a, 2]]).
%% [[a],[a,1],[a,1,x],[a,2],[b]]
```

redwall supports two kinds of key with the property
([redwall_key](../src/redwall_key.erl)):

| Kind of key | Example | Key range of the prefix `P` | Encoding |
|---|---|---|---|
| List | `[users, 42, name]` | From `P` up to the improper list with the elements of `P` and the tail `<<>>`. A binary is above every list | None |
| Binary | `redwall_tuple:pack({<<"users">>, 42})` | From `P` up to `strinc(P)`, as in FoundationDB | The tuple layer, as in erlfdb. The module is in the application [redwall_tuple](../layers/redwall_tuple) |

```erlang
Db = redwall:open(#{keys => list}),
redwall:transactional(Db, fun(Tx) ->
    ok = redwall:set(Tx, [users, 42, name], <<"Ada">>),
    ok = redwall:set(Tx, [users, 42, city], <<"Oslo">>),
    redwall:get_range_startswith(Tx, [users, 42])
end).
%% [{[users,42,city],<<"Oslo">>},{[users,42,name],<<"Ada">>}]
```

- `get_range_startswith/2` and `clear_range_startswith/2` take a prefix
  that is a list or a binary. `redwall_key:range/1` returns the key range
  of a prefix for the other functions.
- The option `keys` of `open/1` is `list`, `binary` or `any`. With `list`
  or `binary`, a function with a key of another kind raises `badarg`. A
  database with keys of two kinds has key ranges without the keys that
  the application expects.
- The default is `any`. A key is then any term, and the application has
  to know the order of the Erlang terms for its key ranges.

### Rules for keys

**Reserved keys.** A tuple key of the form `{'$redwall', _, _}` is a key of
redwall itself. A tuple is below every list and every binary, so no key range
of a database with the kind `list` or `binary` has such a key. A function with
such a key does not raise `badarg` in a database of any kind, so that
`redwall_session` can use a transaction of the application.

**Order of the types.** The elements of a list key of different types are in
the order of the Erlang terms: numbers, atoms, tuples, maps, lists, binaries.
The tuple layer has another order of the types. The two agree for two integers
and for two binaries.

**Equal keys.** Two keys that are equal and not identical are one key, as in
an ETS table of the type `ordered_set`: an integer and a float with the same
value, also as a part of a key, for example `[1]` and `[1.0]`. A write of one
replaces the other, a read or a clear of one finds the other, and a read of
one conflicts with a write of the other. The tuple layer has two keys for
them. Before 2026-11-24, a write of such a key stopped the process of the
epoch, because the Resolver compared the stored key with `=:=`, and the
StorageServer did not apply a clear of such a key.

**Keys in the order of bytes.** A storage engine with keys in the order of
their bytes would need an encoding that keeps the order of the Erlang terms.
redwall has no such engine and no such encoding.

## Futures

An operation that needs an answer of another process sends its request and
returns a future. `redwall:wait/1` returns the result of the future, or
raises its error. An application starts several operations before it waits
for the first one:

```erlang
redwall:transactional(Db, fun(Tx) ->
    Futures = [redwall:get(Tx, Key) || Key <- Keys],
    redwall:wait_for_all(Futures)
end).
```

| Function | Result |
|---|---|
| `get/2`, `get_key/2`, `get_read_version/1` | The result, or a future |
| `commit/1` | `ok` for a transaction without a mutation and without a watch, and a future otherwise |
| `on_error/2` | A future that is ready after the backoff |
| `get_range/3,4`, `get_range_startswith/2,3`, `select/4,5` | The list. With the option `{wait, false}`, the list or a future |
| `watch/2,3` | The future of the watch. See [Watches](#watches) |

**Results without a future.** An operation returns its result, and not a
future, if it needs no answer: a read of a key that the transaction has
written, and a read from an ETS table on the node after the read version is
known. `wait/1` returns an argument that is not a future, so an application
calls `wait/1` for each result. Code without `wait/1` can work with a
StorageServer on the node, and fail without one.

**Read version.** The first operation that needs the read version asks the
Proxy for it. The operations that start before the answer share this request.
When the process receives the read version, it sends their reads together.

**Reads.** A read returns the keys as they were at the start of the read. It
does not return a later write of the transaction. `get/2` adds its read
conflict key at its start. Another read adds its read conflicts when it has
its result, because the conflicts depend on the result. If the application
does not wait for such a read, the transaction can have no read conflict for
it.

**Process of a future.** Only the process that started an operation can wait
for its future. In another process, `wait/1` raises `{not_owner, Pid}` until
the future is ready. The process receives the answers when it calls a function
for futures. No other process works on the future. A read that needs another
request, for example at the next StorageServer, sends it in one of these
calls.

**End of a transaction.** After `reset/1`, `cancel/1` and the end of
`transactional/2`, the futures of the transaction have the error 1025. The end
of the transaction also removes the answers to the process that ends it.

The time of a transaction with 100 reads of one key each, with a
StorageServer on another Erlang node of the same computer. The median of 5
measurements of 200 transactions, in 2 runs on 2026-12-24:

| Reads | Before the futures | With futures |
|---|---|---|
| A wait for each read before the next one | 2,425 and 2,499 us | 2,524 and 2,645 us |
| Every read started before the first wait | 2,386 and 2,468 us | 661 and 669 us |

A future costs about 1 us for each read by message. With a StorageServer in
the same node and `direct => false`, the 100 reads take 280 us instead of
179 us with a wait for each read, and 300 us to 348 us instead of 180 us with
every read started first.

Differences from erlfdb:

- With `{wait, false}`, the functions of erlfdb return a future for
  `erlfdb:fold_range_wait/4`. redwall returns a future for `wait/1`.
- The future of an operation sends no message `{Reference, ready}`. The
  future of a watch sends it.
- A commit without an answer, in a transaction with an idempotency id,
  determines its result in the call that receives the end of the wait.
  `is_ready/1` can wait in this case, and `{timeout, Ms}` does not limit
  the time.
- `wait_for_any/1,2` with futures of watches and of other operations
  examines the watches every 10 ms.

[src/redwall_future.erl](../src/redwall_future.erl) has the state of a
future.

## Range options and key selectors

`redwall:get_range/4` is `erlfdb:get_range/4`, and `redwall:get_key/2`
is `erlfdb:get_key/2`.

```erlang
Db = redwall:open(#{proxy => Proxy, storage => Storage, keys => list}),
redwall:transactional(Db, fun(Tx) ->
    {Begin, End} = redwall_key:range([users]),
    %% The 10 highest keys with the prefix, the highest key first.
    Rows = redwall:get_range(Tx, Begin, End, [{reverse, true}, {limit, 10}]),
    %% The last key with the prefix.
    Last = redwall:wait(redwall:get_key(Tx, redwall_key:last_less_than(End))),
    {Rows, Last}
end).
```

| Option of `get_range/4` | Meaning |
|---|---|
| `{limit, N}` | The result has the first `N` keys. 0 is no limit |
| `{reverse, true}` | The result has the highest key first, and a limit keeps the highest keys |
| `{snapshot, true}` | The read adds no read conflict range |
| `{wait, false}` | The result can be a future |

| Key selector | Key |
|---|---|
| `redwall_key:last_less_than(Key)`, `{Key, lt}` | The last key below `Key` |
| `redwall_key:last_less_or_equal(Key)`, `{Key, lteq}` | The last key at or below `Key` |
| `redwall_key:first_greater_than(Key)`, `{Key, gt}` | The first key above `Key` |
| `redwall_key:first_greater_or_equal(Key)`, `{Key, gteq}` | The first key at or above `Key` |
| `{Key, Selector, Offset}` | The key `Offset` keys after the key of `{Key, Selector}` |

**Limit and order.** The StorageServer applies the limit and the order
(`redwall_storage:scan/4`). It reads the keys of the result and the key after
them, in the order of the keys or in the reverse order. A read with a limit
returns the sets and the clears of the transaction. If the transaction has
changed a key of the range, the client reads the stored keys in parts until it
has `N` keys.

**Read conflicts.** With a limit that the result reaches, the read conflict
range ends at the last key of the result, as in FoundationDB. A key selector
has a read conflict range from its key to the result.

**Databases with key selectors.** Only a database with the kind `list` or
`binary` has key selectors, because the Erlang terms have no lowest and no
highest term. With the kind `any`, `get_key/2` raises
`{unsupported, key_selector}`, and a tuple as a bound of `get_range/4` is a
key.

**First and last key.** A key selector that names a key before the first key
gives `[]` or `<<>>`. A key selector that names a key after the last key gives
`<<>>` for the kind `list` and `<<255>>` for the kind `binary`. In a database
with the kind `binary`, a key selector does not find a key at or above
`<<255>>`. In FoundationDB these keys are the system keys.

**Difference from erlfdb.** The first argument is a transaction or a snapshot.
erlfdb also takes a database.

**Recommendation.** Use list keys for an application in Erlang, and binary
keys of the tuple layer for an application that comes from erlfdb.

## Atomic operations

An atomic operation changes the value of a key without a read of the key by the
client. The StorageServer computes the new value when it applies the mutation.
The transaction gets no read conflict key, so two transactions with an atomic
operation on one key do not conflict with each other.

```erlang
redwall:transactional(Db, fun(Tx) ->
    ok = redwall:add(Tx, [counter], 1),
    ok = redwall:max(Tx, [highest], 42)
end).
```

The operations are in the module
[redwall_atomic](../src/redwall_atomic.erl):

| Operation | Argument | New value | Value of a key without a value |
|---|---|---|---|
| `add` | An integer or a binary | The sum | The argument |
| `bit_and`, `bit_or`, `bit_xor` | An integer or a binary | The result of the bitwise operation | The argument |
| `min`, `max` | An integer or a binary | The lower or the higher integer | The argument |
| `byte_min`, `byte_max` | A binary | The lower or the higher binary, in the order of the bytes | The argument |
| `append_if_fits` (with `atomic_op/4`) | A binary | The value followed by the argument, or the value if the result has more than 100,000 bytes | The argument |
| `compare_and_clear` (with `atomic_op/4`) | Any term | No value if the value is identical to the argument. Otherwise the value | No value |

**Binary argument.** The operation gives the result of FoundationDB 7.3. The two
binaries are unsigned integers in little-endian order, and the result has the
size of the argument.

**Integer argument.** The value of the key is an Erlang integer without a limit of
size. This is a difference from erlfdb, which encodes an integer argument as a
binary of 8 bytes.

**Value of another type.** An operation does not change a value of another type,
for example a binary value with an integer argument. The client gets no error,
because the StorageServer applies the operation after the commit.

**Conflicts.** An atomic operation is a write of its key. A transaction that read
the key has a conflict with it.

**Reads in the same transaction.** A read of the key returns the value with the
operations of the transaction. If the transaction does not know the value before
the operations, the read reads the stored value and adds a read conflict key. A
read of a snapshot adds none.

**A commit with an unknown result.** `transactional/2` runs the function again
after the error 1021, so an `add` can be applied two times. An idempotency id
prevents this. See [Idempotency ids](#idempotency-ids).

## Versionstamps

The versionstamp of a transaction is its commit version and the index of the
transaction in its batch. No two transactions have the same versionstamp, and the
versionstamps are in the order of the commits. The Proxy puts the versionstamp in a
key or in a value at the commit:

```erlang
Stamp = redwall_versionstamp:incomplete(),
redwall:transactional(Db, fun(Tx) ->
    ok = redwall:set_versionstamped_key(Tx, [log, Stamp], Entry),
    ok = redwall:set_versionstamped_value(Tx, [last_change], Stamp),
    ok = redwall:set_versionstamped_key_value(Tx, [queue, Stamp], {job, Stamp})
end).
```

| Function | Versionstamp in | In FoundationDB and erlfdb |
|---|---|---|
| `set_versionstamped_key/3` | The key | Yes |
| `set_versionstamped_value/3` | The value | Yes |
| `set_versionstamped_key_value/3` | The key and the value of one mutation, with the same versionstamp | No |

**Template.** The argument with the versionstamp is a template
([redwall_versionstamp](../src/redwall_versionstamp.erl)). It has one of two
forms:

- A term with one incomplete versionstamp, `redwall_versionstamp:incomplete()` or
  `redwall_versionstamp:incomplete(Order)`, at any depth in lists, tuples and
  values of maps. The committed term has `{versionstamp, CommitVersion, Index}` or
  `{versionstamp, CommitVersion, Index, Order}` in its place.
- A binary in the format of FoundationDB. Its last 4 bytes are the offset of the
  versionstamp, in little-endian order. `redwall_tuple:pack_vs/1,2` returns such a
  binary. The committed binary has the 10 bytes of `get_versionstamp/1` at the
  offset, and does not have the last 4 bytes.

Another argument raises `badarg`.

**Several versionstamped keys.** The versionstamped keys of one transaction have the
same versionstamp. `redwall:get_next_tx_id/1` returns 0, 1, 2 and so on in one
transaction. Its result as `Order` gives different keys.

**Reads in the same transaction.** The client does not know the versionstamp before
the commit. A read raises the error 1036, `accessed_unreadable`, if it needs one of
these keys:

- A key with a versionstamped value. A later `set/3` or `clear/2` of the key makes
  the key readable.
- A key that a versionstamped key of the transaction can become: the keys from the
  template with the version after the read version to the template with the highest
  version. If the transaction has no read version at the time of the write, the keys
  start at version 0. A `clear_range/3` of all of these keys makes them readable.

`on_error/2` and `transactional/2` raise the error 1036 again. FoundationDB has the
same error, and transaction options that turn it off. redwall has no such option.

**Reset of the database.** A reset removes every key. Later commit versions are
above all earlier ones, so a versionstamp of the time after the reset is above a
versionstamp that an application keeps outside the database. See [Versions after a
reset](recovery.md#versions-after-a-reset).

## Watches

A watch is a future that becomes ready when the value of a key differs
from the value that a transaction read. The functions are the functions
of erlfdb: `watch/2,3`, `get_and_watch/2`, `set_and_watch/3`,
`clear_and_watch/2` and `has_watches/1`. The design is the design of
FoundationDB 7.3.62 (`fdbclient/ReadYourWrites.actor.cpp`,
`fdbclient/NativeAPI.actor.cpp` and `fdbserver/storageserver.actor.cpp`).

```erlang
Future = redwall:transactional(Db, fun(Tx) -> redwall:watch(Tx, Key) end),
%% Another transaction sets the key to another value.
ok = redwall:wait(Future)
```

### Watch in the transaction

**Read of the key.** `watch/2` reads the key as `get/2` does, and does not
wait for the value. The value of the watch is the value at the read version,
or the write of this transaction. The read adds a read conflict key. A later
set or clear of the key in the same transaction with another value makes the
future ready at once.

**Commit.** `commit/1` waits for the values of the watches before it sends the
commit. A set or a clear of the key of a watch waits for the value of that
watch. Both raise the error of a read that failed.

**Start of the watch.** The watch starts when the transaction commits. The
version of the watch is the commit version, or the read version for a
transaction without a mutation. `transactional/2` commits a transaction with a
watch also when the transaction has no mutation.

**Failure.** If the commit fails, the future has the error of the commit. If
the transaction is reset or cancelled before its commit, the future has the
error 1025, `transaction_cancelled`.

**Limit.** A database has at most `max_watches` watches whose futures are not
ready (default 10,000). Above the limit, `watch/2` raises 1032,
`too_many_watches`.

### Watch after the commit

After the commit, one process for each watch follows the watch:

1. The process sends the key, the value and the version to a
   StorageServer. The StorageServer answers when the value of the key at
   its version differs from the value of the watch. See
   [Watches](storage-server.md#watches).
2. The process asks the Proxy for read versions until one is at or above
   the version of the answer. It then reads the key at that read
   version.
3. If the value differs from the value of the watch, the future is
   ready. Otherwise the process sends the watch again, with the read
   version as its version.
4. After the answer `timed_out` or `watch_cancelled`, and when the
   StorageServer does not answer in `watch_call_timeout_ms` (default
   35,000) or is not alive, the process waits, performs the read of
   step 2, and sends the watch again. After a failed request, the next
   request goes to the next StorageServer.

The guarantees are the guarantees of FoundationDB:

- If the value of the key differs from the value of the watch from some
  commit on, the future becomes ready.
- If the value changes and changes back, the future can stay not ready.
- When a future is ready without an error, a read at a read version at
  or above the version of the watch returned another value.

The future is `{redwall_future, Reference, Watch}`. When it becomes
ready or gets an error, a process receives the message
`{Reference, ready}`, as with erlfdb. That process is the caller of
`watch/2`, or the process of the option `to` of `watch/3`.

| Function | Result for the future of a watch |
|---|---|
| `wait/1,2` | `ok`, or the error of the future. `{timeout, Ms}` limits the wait. Only the process that receives the message can wait |
| `is_ready/1` | Whether the future is ready, has an error or is cancelled |
| `get_error/1` | `ok` or `{redwall_error, Code}` |
| `get/1` | `ok`, or the error of the future |
| `cancel/1,2` | Ends the watch. `wait/1` then raises 1101, `operation_cancelled` |
| `wait_for_any/1,2` | A future of the list that is ready |
| `wait_for_all/1,2` | The result of each future of the list |

### Differences from FoundationDB and erlfdb

**Comparison of values.** Step 3 is a read of the key. FoundationDB compares
versions: the future is ready if the read version is less than 50,000,000
versions above the version of the answer, because a recovery adds 100,000,000
versions. In redwall, a record that a recovery discards can be 1 version below
the first version of the next epoch, so a comparison of versions does not show
a recovery.

**Failed requests.** The process performs the read of step 2 also after a
failed request. A watch therefore also becomes ready when no StorageServer has
answered that the value differs.

**Shared requests.** Each watch has its own process and its own request. The
client of FoundationDB keeps one request for each key, and the watches of a
database on the key share it.

**Reset of the database.** A reset of the database (see [Reset after the
loss of the members](recovery.md#reset-after-the-loss-of-the-members)) removes
every key. The future of a watch on a key with a value is then ready. The future
of a watch on a key without a value stays not ready until the key has a value.

**End of a watch.** A watch ends when the process that receives its message
ends. A future of FoundationDB is cancelled when the application drops it.

## Error tags

The tags of the errors are a difference from erlfdb:

| Error | Tag in redwall | Tag in erlfdb |
|---|---|---|
| An error with an error code of FoundationDB | `redwall_error` | `erlfdb_error` |
| An error of the tuple layer | `redwall_tuple_error` | `erlfdb_tuple_error` |

An application that comes from erlfdb must change the tags in its `catch`
clauses. A clause with a tag of erlfdb compiles and does not match. The
error codes and the reasons of the tuple layer are the ones of erlfdb.

## Idempotency ids

A client that receives no answer to a commit does not know whether the
transaction is committed (the error 1021). `transactional/2` runs the
function again, so a committed transaction can be applied a second time.
A transaction with an idempotency id is applied once. The design follows
`design/idempotency_ids.md` of FoundationDB 7.3.62.

```erlang
Db = redwall:open(#{automatic_idempotency => true}),
redwall:transactional(Db, fun(Tx) ->
    N = redwall:wait(redwall:get(Tx, counter)),
    redwall:set(Tx, counter, N + 1)
end).
```

1. The commit of the transaction writes a record with the id and the
   commit version, through the mutation `{set_versionstamp, Key}`, and has
   a lock key of the id as a read conflict key.
2. When the commit has no answer, the client commits a transaction that
   clears the lock key. After this commit, the Resolver rejects the first
   transaction, and a commit before it is visible to a later read.
3. The client reads the record of the id. With the record, `commit/1`
   returns `ok` with the commit version of the record. Without it,
   `commit/1` raises 1007, and `transactional/2` runs the function again.
4. After a commit with an answer, the client tells the Proxy that the
   record is not needed, and the Proxy clears it with its next batch.

**One transaction.** `redwall:set_option(Tx, automatic_idempotency)` gives an
id to one transaction. A transaction with an id and without a read asks the
Proxy for a read version at its commit.

**Removal of the records.** The Proxy removes the records that are older than
`idempotency_min_age_ms` (default 1 hour) and records that time. A client
whose id is older cannot determine the result, and `commit/1` raises 1022,
`commit_unknown_result_fatal`.

**Result that is not determined.** `commit/1` does not return while the result
is not determined, also while no Proxy runs.

**Reserved keys.** A key of the form `{'$redwall', _, _}` is reserved. The
records of the ids have such keys
([redwall_idempotency](../src/redwall_idempotency.erl)). See "Keys".

**Differences from FoundationDB.** The key of a record has the id, so the
client reads one key and not the keys of every possible commit version. The
time of an id is the time of the client. An application cannot supply an id.

A unit test puts a process in the place of the Proxy that stops without
an answer after 2 commits in 7, and before 1 commit in 7. Without an id,
100 increments of a counter give a value above 110. With an id, 200
increments return 1 to 200 and give 200. In the benchmark of etx with
three nodes on one computer, the p50 of `update_counter/3` is 135 us to
139 us with ids, against 130 us to 135 us without.
