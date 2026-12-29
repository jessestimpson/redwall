# The recovery

A new Sequencer performs the recovery before it assigns a version (paper,
section 2.4.4):

1. The Sequencer reads the coordinated state and locks it. The new
   recovery count is the epoch of the Sequencer.
2. The Sequencer locks every member of the previous epoch. A member is a
   StorageServer that stores every record of the epoch. See
   [The StorageServer](storage-server.md), "Members and followers". The
   recovery needs the answer of one member, because every member has every
   acknowledged record.
3. The Sequencer computes the Recovery Version (RV) as the minimum of the
   versions of the members that answered.
4. The Sequencer selects the members of the new epoch. The members that
   answered the lock come first, and the other StorageServers of the cluster
   follow. The recovery selects at most `members` StorageServers (default 3).
5. The Sequencer adds each selected StorageServer to the new epoch with a
   join. The join has the RV.
   - A StorageServer with a version above the RV removes its writes above the
     RV.
   - A StorageServer with a version below the RV answers with its version. The
     Sequencer reads the missing records from a member that answered the lock,
     and sends the join again with these records.
   - If a StorageServer does not join, the Sequencer selects the next one.
6. The Sequencer writes the new log system to the coordinated state. The log
   system has the processes of the members, and the RV as the end version of
   the previous epoch.

A recovery that fails after step 5 can have removed writes above the RV. No
such write is acknowledged, because an acknowledged record is on every member.

The Sequencer then commits the recovery transaction (paper, section
2.4.4). The recovery transaction is the first record of the epoch. Its
LSN is the first commit version of the epoch, and its previous LSN is the
RV. The process of the epoch sends it to every member of the epoch,
and gives its version to the conflict check of the Resolver. The read version at the
start of an epoch is therefore the LSN of a record that exists, and every
StorageServer reaches it. The recovery transaction of redwall has no
content.

The Sequencer then assigns the LSNs above the recovery transaction. If a
step fails, the Sequencer stops. A recovery that fails after step 1 leaves a higher
recovery count. A recovery that fails after step 2 leaves locked
members, and the previous epoch acknowledges no more commits. The next recovery handles both.

## Versions

The paper does not state the rules below. They are the rules of
FoundationDB 7.3, from `fdbserver/ClusterRecovery.actor.cpp`,
`fdbserver/masterserver.actor.cpp`, `fdbserver/Resolver.actor.cpp`,
`fdbserver/SkipList.cpp` and `fdbclient/ServerKnobs.cpp`.

| Rule | Value in redwall and in FoundationDB |
|---|---|
| Versions for each second | 1,000,000 |
| A commit version | The last commit version plus the versions of the time since then; at least 1 more, at most 5,000,000 more |
| The first commit version of an epoch | The Recovery Version plus 100,000,000; 1 if the Recovery Version is 0 |
| The read version | The highest LSN that every member of the epoch has stored; at the start of an epoch, the LSN of the recovery transaction |
| The MVCC window of the Resolver | 5,000,000 versions |

The gap at the start of an epoch is larger than the MVCC window. The
Resolver of a new epoch has no history. Because of the gap, it treats a
transaction with a read version of the previous epoch as too old.

The Sequencer of redwall assigns a commit version only if the version is
less than 100,000,000 above the read version. Otherwise the Sequencer
answers `{error, versions_in_flight}` and the Proxy stops. With this
limit, no member stores a record of a client at or above the first
commit version of the next epoch. A record of a client that a recovery
discards therefore has an LSN below every version of the next epoch. A
discarded recovery transaction can have the first LSN of the next epoch;
it has no content. The StorageServer depends on this
rule. FoundationDB uses the constant `MAX_VERSIONS_IN_FLIGHT` for the gap.
The limit in the Sequencer of redwall is not taken from the FoundationDB
source.

## Reset after the loss of the members

A StorageServer keeps its data in memory. When no member of an epoch runs, no
recovery can end the epoch, and acknowledged records can be lost. This is the
state of a cluster after the stop of every node with a member, before a
recovery has ended the epoch.

The recovery then resets the database
([redwall_recovery](../src/redwall_recovery.erl), "Reset").

The steps of a reset are:

1. The recovery asks the node of each member of the previous epoch
   whether the process runs. A member counts as lost only if its node
   answers that it does not run. A node that does not answer can be cut
   off. If every node returns with a new name, no node answers, and the
   recovery does not reset the database.
2. If every member is lost, the recovery removes
   every log system from the coordinated state and raises its
   generation.
3. The recovery continues as the first recovery of a database, and the
   versions start again.
4. A StorageServer that joins the epoch, or that reads the higher generation,
   removes its data.

A reset is reported in three places:

- The recovery writes a warning to the log with `logger`, and a
  StorageServer writes a warning when it removes its data.
- The ClusterController sends the event `{reset, Epoch}` to its `notify`
  function, after the event `recovered`.
- `redwall_status:status/1` has the number of resets of the database in
  the key `generation`.

The option `reset_after_log_loss => false` of the process of an epoch
turns the reset off. The recovery then fails with `no_replies`, and
the cluster has no epoch.

- The data of the database is lost by a reset. A StorageServer that runs and
  is not a member also removes its data. It can have all data except the last
  records. A recovery from that data is not built. See
  [ROADMAP.md](../ROADMAP.md).
- FoundationDB has no reset, because its LogServers write to disk.
- The Resolver rejects a transaction with a read version at or above its
  commit version, so a transaction of the time before a reset does not
  commit after it.

## Epochs of an earlier version

An earlier version of redwall had LogServers. The log system of such an epoch
has the key `logs` in the coordinated state and no key `members`.

The recovery cannot read the records of such an epoch. It fails with
`no_replies` while a LogServer of the epoch runs. An upgrade from such a
version needs the stop of every node. The recovery then finds every LogServer
lost and resets the database.
