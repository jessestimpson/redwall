# Limitations

## Loss of the tables

**Data in memory.** etx uses the storage engine `ets` of redwall, and has no
option for another storage engine. With this engine, the data of a table is in
memory: a StorageServer of redwall has no disk. The data does
not survive the stop of every node of the cluster. The next two paragraphs
hold for this engine.

**Stop of every node.** After the stop of every node of a cluster, the cluster
starts again without its tables. The coordinators keep the coordinated state
on disk, so the nodes form the same cluster, and the recovery resets the
database, because no member of the last epoch runs.

**Loss of every member of an epoch.** The same reset happens when every member
of one epoch is lost while other nodes run. An epoch has a member on each node
that ran at its start, up to `members` (default 3). An epoch that started with
one node has one member, until the ClusterController has started an epoch with
more members (`widen_ms`). `etx:status/0` reports when a node can stop without
this loss.

**Restart of the nodes.** The nodes of a cluster can be restarted one after
another without the loss of the tables only with a wait between two restarts.
`etx:status/0` reports when the next node can stop. See
[status.md](status.md).

## Availability

**One of three nodes.** With one of three nodes, a cluster has no epoch, and a
function waits. The tables are kept if that node runs until another node has
started again, and if its StorageServer is a member of the last epoch. `etx:status/0` does not list the second node in `safe_to_stop`.

**Cluster without an epoch.** A function waits without a limit of time while
the cluster has no epoch. A cluster that cannot start an epoch, for example
after the loss of every member of the last epoch with the option
`reset_after_log_loss => false`, makes a function wait without an end.

**Read during a copy.** A read on a node whose StorageServer has not applied
the read version, for example while the StorageServer copies after its start,
waits for that StorageServer for one third of 5 seconds with three nodes, and
then goes to the StorageServer of another node.

**Status.** `etx:status/0` reports the stop of nodes. It does not examine
partitions, and its result is not the state of one moment.

**Cluster of one node.** In a cluster of one node, the epoch has one member.

## Transactions

A transaction must end within 5 seconds, the MVCC window of redwall. A
transaction that has a conflict runs again. The function of `transaction/2`
must give the same result when it runs several times.

With the cluster option `automatic_idempotency => false`, a function that
writes can be applied two times, when the process of an epoch stops after a
commit is durable and before the client has the answer. The default is `true`.

A `select/3` with a limit and its `select/1` are several transactions if the
handle is not bound to a transaction.

## Tables and functions

The types `bag` and `duplicate_bag` are not supported.

A table has no owner process and no access rights. The options of ets for
access, heir, concurrency and compression are ignored.

`info/2` with `size` counts the objects in the StorageServer.

These functions of ets are missing: `rename/2`, `give_away/3`, `setopts/2`,
`safe_fixtable/2`, `slot/2`, `fun2ms/1`, `file2tab`, `tab2file`,
`select_reverse`, `select_replace`, `first_lookup`, `next_lookup`, `whereis/1`
and the functions for `dets`.

## Configuration of a cluster

A node cannot join a cluster with other coordinators than the coordinators of
its configuration, and the coordinators of a cluster cannot change.

With the coordinated state in another system than peace:

- `etx:status/0` does not examine the fault tolerance of that system. If
  the system runs on the computer of a node, `safe_to_stop` can have that
  node, although the cluster needs the system for the next epoch.
- The loss of an acknowledged write of the system, for example at a
  failover of PostgreSQL to an asynchronous standby, can lose the tables
  or make them incorrect.
- After the stop of every node, nodes with other names do not start an
  epoch. See "Loss of every node" in the
  [documentation of redwall](../../../docs/cluster.md).

## Performance

etx has no benchmark. redwall has one for the transactions that etx uses.
