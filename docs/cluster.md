# The cluster

## The ClusterController

A node that can run roles has one worker
([redwall_worker](../src/redwall_worker.erl)). A node can also run one
candidate for the ClusterController
([redwall_cluster_controller](../src/redwall_cluster_controller.erl)).

Election:

1. The coordinated state has the term and the process of the
   ClusterController.
2. A candidate reads the coordinated state every `poll_ms` (default
   1,000 ms) and monitors the ClusterController of the term.
3. If the term has no ClusterController, or the monitor of the
   ClusterController has ended, the candidate proposes itself with the
   term that it read.
4. The coordinated state accepts one proposal for a term. The candidate
   of that proposal is the leader of the next term.
5. The leader reads the coordinated state every `poll_ms`. If the
   coordinated state has another term, the leader is a candidate again.

Two processes can be the leader at the same time, for at most `poll_ms`
plus the time of a read. Each of them can recruit a Sequencer. The
recovery count of the coordinated state then lets one Sequencer write, as
for any two recoveries at the same time. FoundationDB has the same
property (`design/recovery-internals.md`).

Recruitment:

1. Each worker reads the ClusterController from the coordinated state
   and registers with it. A worker has the class `log`, `stateless` or
   `unset`.
2. The leader recruits when it has no epoch and at least `min_workers`
   workers (default 1). A cluster of several nodes sets `min_workers` to
   2 or more. With the default, the leader recruits when the first
   worker has registered, and every LogServer of the first epoch is on
   that worker.
3. With several workers, each LogServer of an epoch is on a worker of
   its own: an epoch has `logs` LogServers, or one for each worker if
   the leader has fewer workers, and `replication` is at most the number
   of LogServers. Before 2026-11-23 the leader used a worker for two
   LogServers when it had fewer workers than `logs`, and the stop of one
   node could then end every LogServer with a record. With one worker,
   every LogServer is on that worker. The leader prefers the class `log`
   for a LogServer. It chooses a worker for the process of the
   epoch, and prefers the class `stateless`. Each attempt starts at a
   different worker.
4. The leader starts the process of the epoch on its worker. The process
   performs the recovery, and starts the LogServers on their workers.
5. The leader sends the epoch and the process of the epoch to every
   worker. `redwall_worker:db_info/1` returns them on each node with a
   worker.

The leader monitors the process of the epoch and the LogServers. When
one of them stops, or the connection to its node ends, or the
recovery fails, the leader recruits again after `retry_ms` (default
500 ms). The leader also recruits again when the recovery count of the
coordinated state is above its epoch, because another Sequencer has then
started a recovery.

A worker sends its registration every `poll_ms`, and the leader answers
with the epoch, the Sequencer and the Proxy. A worker that missed a
message receives them within `poll_ms`. A worker, a candidate and the
leader read the coordinated state in a separate process, so each of them
answers its requests while a read waits.

## Start

The redwall application starts without a cluster, and reads no
application environment. `redwall:start_cluster(Name, Config)` starts
the processes of the cluster `Name` on the node, with the configuration
`Config`. `redwall:stop_cluster(Name)` stops them. A node can run the
processes of several clusters. Two clusters share no process and no
data. See [redwall_cluster](../src/redwall_cluster.erl).

| Result of `start_cluster/2` | Meaning |
|---|---|
| `{ok, Pid}` | The cluster runs. `Pid` is the supervisor of the cluster |
| `{error, {already_started, Pid}}` | The cluster runs already |
| `{error, Reason}` | A process of the cluster did not start, for example `{missing_option, dir}` of a coordinator |

`start_cluster/2` raises `{badarg, {cluster, Name}}` if `Name` is not an
atom or `Config` is not a map. `stop_cluster/1` returns `ok`, or
`{error, not_found}` if the cluster does not run. The stop of the
application stops every cluster, and the application starts again
without a cluster. An application that embeds redwall calls
`start_cluster/2` at each start, with a configuration from its own
settings.

The configuration of one cluster has these keys. Each key is optional.

| Key of the configuration | Value | Process |
|---|---|---|
| `coordinators` | The list of the coordinators: the servers of a peace cluster that runs `redwall_cstate:machine/0`. Required with `worker` or `storage`. See [Servers of the coordinated state](#servers-of-the-coordinated-state) | None. The supervisor gives the worker and the StorageServer the option `coordinators` |
| `worker` | The options of `redwall_worker:start_link/1`: `class`, and `candidate` for a candidate for the ClusterController on the node. The supervisor sets the options `name` and `coordinators` | The worker of the cluster on the node. With `candidate`, the worker starts the candidate, and the two processes stop together |
| `storage` | The options of `redwall_storage:start_link/1` | The StorageServer of the cluster on the node |
| `storage_engine` | `ets` (the default), or a module with the behaviour `redwall_storage_engine`. Every node of a cluster has the same value. Two clusters can have two engines. See [The storage engine](storage-server.md#the-storage-engine) | None. The supervisor gives the value to the StorageServer of the cluster |
| `sessions` | A map with `timeout_ms` (default 5,000) and `grace_ms` (default 10,000). `grace_ms` must be above `timeout_ms`. Every node of a cluster has the same value. See [Sessions](#sessions) | None. The supervisor gives the worker the option `session`, and the candidate of the worker the option `sessions` |
| `coordinator` | The options of `redwall_coordinator:start_link/1`: `id` and `dir`, both required | The coordinator of the cluster on the node: one server of the peace cluster with the coordinated state. The supervisor starts it before the worker and the StorageServer |

The application has one supervisor for each cluster that runs. The
processes of a cluster have names that `redwall_cluster` derives from the name of the
cluster:

| Item | Name for the cluster `main` |
|---|---|
| Worker | `redwall_worker_main` (`redwall_cluster:worker(main)`) |
| StorageServer | `redwall_storage_main` (`redwall_cluster:storage(main)`) |
| Term of the coordinators | `{redwall, coordinators, main}` (`redwall_cluster:term_key(main)`) |
| Servers of the coordinated state | `redwall_cluster:servers(main)` |

The coordinators of two clusters need two ids.

Example, for a node that runs every role of the cluster `main`:

```erlang
{ok, _} = application:ensure_all_started(redwall),
{ok, _} = redwall:start_cluster(main, #{
    coordinators => [{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}],
    worker => #{candidate => #{}},
    storage => #{}
}).
```

### Servers of the coordinated state

A process names the coordinated state with the option `coordinators`
(`redwall_cstate:servers()`). The option has one of four forms:

| Form | Meaning |
|---|---|
| A list of servers of peace | The process uses this list at each call |
| `{persistent_term, Key}` | The process reads the list from a `persistent_term` of its node at each call |
| `{local, Server}` | A `redwall_cstate_local` process, for the simulation and the unit tests |
| `{backend, Module, Arg}` | A module with the behaviour `redwall_cstate_backend`, which keeps the coordinated state in another system. See "Backend of the coordinated state" |

`start_cluster/2` writes the list of the key `coordinators` to the
`persistent_term` `redwall_cluster:term_key(Name)`, and `stop_cluster/1`
erases the term. With the key `coordinator`, the `id` of the coordinator
of the node is the first server of that list, also when the key
`coordinators` does not have it. The worker and the StorageServer of the
cluster get the form `redwall_cluster:servers(Name)` of that term. The ClusterController gives
the same term to the processes that it recruits on other nodes, and each
node reads the term of its own application.

The coordinated state also has the list of the coordinators. A read of
the coordinated state through a `persistent_term` writes the list of the
coordinated state to the term when the coordinated state has a higher
number of changes. A worker reads the coordinated state every `poll_ms`,
so every node with a worker learns a change of the coordinators within
that time. The term is written once for each change, because a write of a
`persistent_term` starts a global garbage collection.

A value of `coordinators` that is not a list, for example
`{local, Server}` or `{backend, Module, Arg}`, is given to the worker
and the StorageServer unchanged.

peace sends a request to the servers of a list in order:

| Answer of a server | Next step of peace |
|---|---|
| The name of the leader | peace sends the request to the leader |
| No leader known, for example a coordinator that is not a member | peace sends the request to the next server |
| No process with the name on a node that runs | peace sends the request to the next server |
| This node cannot connect to the node of the server | peace does not send the request, and sends it to the next server. The attempt to connect can last up to the `net_setuptime` of `kernel` (default 7 s) |
| The connection is lost after the request was sent | peace returns `{error, {server_down, Reason}}`. The read or the write fails |
| No answer within the time limit | peace returns `{timeout, Server}`. The read or the write fails |

A list therefore reaches the coordinated state when it has a server that
is a member, or a server that names the leader, and no server before it
fails with a timeout or a lost connection. The coordinated state and the configuration of
the peace cluster are on the disk of each coordinator, so a node does
not keep the list itself. The list of the configuration only has to lead
the node to a member:

- On a node with a coordinator, the coordinator of the node is the first
  server. It runs before the worker and the StorageServer start, and a
  call to it needs no connection. If it is a member, it answers or names
  the leader.
- On a node without a coordinator, the list of the configuration must
  have a member, or a server that names the leader. A coordinator that
  runs, and was removed after it applied the change, names the leader. A
  server on a node that does not run delays each read by the attempt to
  connect.

### Backend of the coordinated state

redwall keeps the coordinated state in a peace cluster by default. An
application can keep the coordinated state in another system that has a
linearizable register, with a module that has the behaviour
[`redwall_cstate_backend`](../src/redwall_cstate_backend.erl). redwall
has no dependency on such a system and contains no such module, except
`redwall_cstate_local` for the tests and the simulation.

The behaviour has two callbacks:

| Callback | Requirement |
|---|---|
| `read(Arg, Timeout)` | Returns `{ok, State}` or `{error, Reason}`. The read is linearizable |
| `propose(Arg, Value, Timeout)` | Replaces the state `State` with the first element of `redwall_cstate:transition(Value, State)` in one atomic step, and returns the second element, or `{error, Reason}` |

The first state is `redwall_cstate:initial()`. The backend does not
interpret a value or a state. Both contain process identifiers, so the
backend stores them as Erlang terms, for example with
`term_to_binary/1`.

`propose/3` can apply a value and return an error, for example after a
timeout. redwall proposes the value again, and each value gives the same
reply at a second application for the same owner.

A cluster uses a backend through the key `coordinators`:

```erlang
{ok, _} = redwall:start_cluster(main, #{
    coordinators => {backend, my_backend, Arg},
    worker => #{candidate => #{}},
    storage => #{}
}).
```

Every node of the cluster names the same backend, and `Arg` is sent to
the nodes on which the ClusterController recruits a role. `Arg` is
therefore a term that has the same meaning on every node.

Limitations of a backend:

- The key `coordinator` is not allowed with a backend. `start_cluster/2`
  raises `{badarg, {coordinator, Backend}}`.
- `redwall_coordinator` and `redwall_cstate:coordinators/4` do not work
  with a backend. `coordinators/4` returns `{error, {backend, Module}}`.
- `redwall_status:status/1` reports 0 coordinators and a majority of 0.
  The coordinators then do not limit the fault tolerance of the result.
  The function does not examine the fault tolerance of the system of the
  backend. If that system runs on a node of the cluster, `safe_to_stop`
  can have that node although its stop ends the coordinated state.
- The safety of redwall depends on the two requirements of the
  callbacks. The checks of redwall do not cover a backend of another
  application.

### Coordinators

A coordinator keeps the coordinated state on a disk, as a coordinator of
FoundationDB does. [redwall_coordinator](../src/redwall_coordinator.erl)
starts a server of peace with the write-ahead log of peace
(`peace_storage_wal`), and the option `dir` is required:

```erlang
{ok, _} = redwall:start_cluster(main, #{
    coordinator => #{id => {c1, 'a@host'}, dir => "/var/lib/redwall/coordinator"},
    coordinators => [{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}],
    worker => #{candidate => #{}}
}).
```

1. Start the cluster on each node with a coordinator.
2. Call `redwall_coordinator:form([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}])`
   once. peace stores the configuration of the cluster on the disk of
   each coordinator, and the function writes the list of the
   coordinators to the coordinated state.

- A coordinator that starts again reads its data from `dir`, and is the
  same member of the cluster as before. The second step is not repeated.
- Without `dir`, the coordinator does not start, and the error is
  `{missing_option, dir}`. The options `storage` and `machine` are not
  allowed.
- A peace cluster that a caller starts with `peace:start_cluster/3` can
  still be named in `coordinators`. The tests of redwall do this with
  the storage in memory. Such a cluster has no list of the coordinators
  in the coordinated state, and `redwall_coordinator:change/2` returns
  `{error, no_list}`.

### Change of the coordinators

`redwall_coordinator:change/2` replaces the list of the coordinators.
Example: replace `c1` on `a@host` with `c4` on `d@host`.

1. Start the cluster on `d@host` with the coordinator `c4` and the new
   list in `coordinators`. The coordinator starts without a
   configuration and waits.
2. On a node of the cluster, call
   `redwall_coordinator:change(redwall_cluster:servers(main), [{c2, 'b@host'}, {c3, 'c@host'}, {c4, 'd@host'}])`.
   The function changes the members of the peace cluster with
   `peace:change_members/4`, and writes the new list to the coordinated
   state. It then waits until every coordinator of the new list has
   applied the new configuration of the peace cluster.
3. Wait for `poll_ms` of the workers. Every node with a worker then uses
   the new list.
4. Stop `c1`: on `a@host`, call `redwall:stop_cluster(main)`, and start
   the cluster again with a configuration without the key
   `coordinator`. The worker and the StorageServer of `a@host` stop and
   start with the cluster.
5. On a node without a coordinator, keep a coordinator that stays a
   member in the key `coordinators` of the configuration with which the
   node starts the cluster. The configuration need not have the whole
   new list. The first read of the coordinated state replaces the list
   with the list of the coordinated state.

Rules of a change:

- The new list must have a coordinator of the present list. Otherwise
  the result is `{error, no_common_coordinator}`. A node that has not
  learned the new list calls the coordinators of the present list, and a
  coordinator that is in both lists is still a member of the peace
  cluster. To replace every coordinator, make several changes, and wait
  for `poll_ms` between two of them.
- A change that fails can be made again with the same list. A change to
  the present list changes nothing, and waits as step 2 does.
- `change/2` returns `ok` only after every coordinator of the new list
  has applied the new configuration. A coordinator that does not run
  gives `{error, {not_applied, Coordinators}}`. Make no other change or
  replacement, and do not stop a removed coordinator, before `change/2`
  has returned `ok`. Without this wait, a loss of data of the leader
  could leave the peace cluster without a quorum for a candidate. The
  simulation found that case. See
  [redwall_coordinator](../src/redwall_coordinator.erl).
- A node that does not run the cluster during a change starts the
  cluster with the list of its configuration. After its start, it
  reaches the cluster only if that list leads to a member, as the table
  in [Servers of the coordinated state](#servers-of-the-coordinated-state)
  states. Step 5 is therefore required on a node without a coordinator.

### Replacement of a coordinator

A coordinator whose directory is lost starts as a new server at the same
address. It is not a member of the peace cluster.
`redwall_coordinator:replace(redwall_cluster:servers(main), {c1, 'a@host'})`
puts it in the place of the earlier server, with
`peace:replace_member/3`. The list of the coordinators does not change.
The other coordinators must have a majority without the replaced one.
`replace/2` returns `ok` only after every coordinator of the list has
applied the configuration, as `change/2` does.

### Start time

The start of one node with all roles takes 35 ms to 46 ms, measured on
2026-11-23 with `peace:trigger_election/1`. Before the changes below it
took about 3 s.

- A worker without an answer of a ClusterController, a candidate without
  an answer of the coordinated state, and a StorageServer without a log
  system read the coordinated state after 10 ms, and double the time
  with each read up to their poll interval. Before, each of them waited
  for its poll interval, which is 1,000 ms for the worker and 500 ms for
  the StorageServer.
- A peace cluster has no leader until the election timer of a server
  expires, after between `election_timeout_ms` (default 1,000 ms) and
  twice that time. `peace:trigger_election/1` starts an election at
  once. `redwall_coordinator:form/1` calls it after
  `peace:form_cluster/3` on the coordinator of the node, or else on the
  first coordinator of the list, when that coordinator knows no leader.
  A forced campaign has no pre-vote and can depose a leader, so `form/1`
  does not call it when a leader is known. On 2026-12-19, on three
  Erlang nodes of one computer, `form/1` took 1,075 ms to 1,481 ms in 3
  runs without the call, and 2 ms with it, after a `peace:form_cluster/3`
  of 3 ms.
- The same early reads shorten the time after a recovery in which a
  read of a client waits: a StorageServer follows the epoch after a
  recovery within some 10 ms. Before, it followed at its poll interval.

On such a node, `redwall:open/1` returns a database of a cluster:

```erlang
Db = redwall:open(#{cluster => main}),
ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, key, value) end).
```

- The Proxy of the database is the process of the current epoch, from
  the information that the worker of the cluster on the node has.
- The StorageServers of the database are the StorageServers of the
  cluster. A read uses the ETS tables of the StorageServer of the node
  in the process of the caller.
- `redwall:open/0` opens the only cluster of the node. With several
  clusters it raises `{several_clusters, Names}`.
- `redwall:open/1` takes the same options as before, and each option
  replaces a default. For example, `redwall:open(#{cluster => main,
  profile => ets})` uses the profile for the ETS StorageServer.

## Sessions

A worker can hold a session with the ClusterController. Each session
has one key range. When a session ends, the ClusterController clears the
key range of the session, in one transaction. A session is the
equivalent of the session of an ephemeral node in ZooKeeper, and of a
lease in etcd. FoundationDB has no such feature. See
[redwall_session](../src/redwall_session.erl).

```erlang
{ok, _} = redwall:start_cluster(main, #{
    coordinators => [{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}],
    worker => #{candidate => #{}},
    storage => #{},
    sessions => #{}
}),
{ok, {held, Id}} = redwall_session:subscribe(main),
Db = redwall:open(#{cluster => main}),
ok = redwall:transactional(Db, fun(Tx) ->
    redwall_session:set(Tx, Id, [name, alice], self())
end),
{Begin, End} = redwall_session:range(Id, [name]),
Names = redwall:transactional(Db, fun(Tx) -> redwall:get_range(Tx, Begin, End) end).
```

| Function | Meaning |
|---|---|
| `redwall_session:state(Cluster)` | The state of the session of the worker of the node: `none`, `{held, Id}` or `{lost, Id}`. The function sends no message |
| `redwall_session:subscribe(Cluster)` | Returns `{ok, State}`. The calling process then receives `{redwall_session, Cluster, Event}` for each change |
| `redwall_session:unsubscribe(Cluster)` | Ends the subscription |
| `redwall_session:key(Id, Suffix)` | The key of the session `Id` for the list `Suffix`: `{'$redwall', session_key, [Id \| Suffix]}` |
| `redwall_session:range(Id)` | The key range `{Begin, End}` of the session: every key of `key/2`, and no other key |
| `redwall_session:range(Id, Prefix)` | The range of the keys of the session whose suffix starts with the list `Prefix` |
| `redwall_session:check(Tx, Id)` | Reads the key of the session. Raises `{session_ended, Id}` if the session is not open |
| `redwall_session:set(Tx, Id, Suffix, Value)` | `check/2`, and then a set of the key of the session |

| Event | Meaning | Action of the application |
|---|---|---|
| `{held, Id}` | The worker has received the session `Id`, or the lease of the session lasts again | Write keys of `Id` |
| `{lost, Id}` | The lease has ended. The session is open, and it ends `grace_ms - timeout_ms` later at the earliest | Stop the processes that depend on the keys of the session |
| `{ended, Id}` | The session has ended, and the ClusterController has cleared its key range | None. An event of a new session follows |

Rules of a session:

- The sessions and the keys of the sessions are keys of the database,
  of the form `{'$redwall', _, _}`. The ClusterController keeps no session on a disk.
  A new ClusterController reads the sessions from the database, and each
  session has `grace_ms` from that moment.
- Only the ClusterController ends a session. It ends a session when it
  has received no registration of the session for `grace_ms`. A worker
  sends a registration every `poll_ms`. A lost connection between two
  workers ends no session.
- A ClusterController writes its term to the database before it answers
  a registration. A ClusterController of a lower term then changes no
  session.
- A session belongs to one worker process. A worker that starts again
  receives a new session, and the session of the earlier process ends
  after `grace_ms`.
- The lease of a worker ends `timeout_ms` after the start of the last
  read of the coordinated state whose ClusterController answered the
  registration of the worker. The session does not end during the
  lease, if `grace_ms` on the clock of the ClusterController is longer
  than `timeout_ms` on the clock of the worker. The times are intervals
  of the monotonic clock of each node. No time of one node is compared
  with a time of another node.

Rules of the keys of a session:

- redwall requires that the keys of a session are in the key range of
  the session. The ClusterController clears that range with one
  mutation, and reads no key of the range. It clears no key outside the
  range.
- A transaction that writes a key of a session reads the key of the
  session first, with `set/4` or `check/2`. A transaction that commits
  after the end of the session then fails with a conflict, and its next
  attempt raises `{session_ended, Id}`. Without the read, a transaction
  can write a key after the end of the session, and that key stays in
  the database.
- The other functions of `redwall` take a key of a session as any other
  key, in a database of every kind: `get/2`, `get_range/3`, `clear/2`
  and `watch/2`.
- A read of a key by another order, for example by a name across every
  session, needs an index outside the range. The application writes the
  index, and treats an entry of the index without its key of the session
  as absent.

The decisions on the open questions of the feature request:

| Question | Decision |
|---|---|
| The owner of a session | A worker process. redwall has no session for a client process. An application monitors its own processes |
| A change of the ClusterController | The session stays open. The new ClusterController reads the sessions from the database |
| The place of the keys of a session | One key range for each session. redwall has no binding of a key outside the range to a session |
| The default times | `timeout_ms` 5,000 and `grace_ms` 10,000, with a `poll_ms` of 1,000 |

## Status

`redwall_status:status/1` returns the health of a cluster and its fault
tolerance in Erlang nodes ([redwall_status](../src/redwall_status.erl)).
FoundationDB reports the same two numbers for zones in the
`fault_tolerance` section of its status.

```erlang
redwall_status:status(#{cluster => main}).
```

The options of `status/1`:

| Option | Meaning | Default |
|---|---|---|
| `cluster` | The name of the cluster | The only cluster of the node |
| `coordinators` | The coordinated state, in the place of the cluster. The status examines the coordinators of the list of the coordinated state | The servers of the cluster |
| `min_workers` | The number of workers that a ClusterController needs to recruit | The `min_workers` of the candidate in the configuration of the cluster on this node. 1 if that configuration has no candidate or no `min_workers`, and with the option `coordinators` |
| `storages` | The StorageServers to examine | The StorageServers of the coordinated state |
| `timeout` | The time limit of each request, in milliseconds | 1,000 |

| Key of the result | Meaning |
|---|---|
| `generation` | The number of resets of the database after the loss of LogServers |
| `storage_engine` | The storage engine of the StorageServers that answer: `ets`, `undefined` if none answers, or `{differ, Names}` |
| `storage_durability` | `memory` if a StorageServer that stops loses its data, which holds for the engine `ets`. `disk` otherwise |
| `healthy` | The cluster has an epoch that the ClusterController has given to the workers, and every coordinator, every LogServer of the epoch and every StorageServer runs and is current |
| `fault_tolerance` | `max_node_failures_without_losing_data` and `max_node_failures_without_losing_availability`: the numbers of nodes that can stop at the same time. `safe_to_stop`: the nodes whose stop alone leaves the cluster available |
| `nodes` | The coordinator, the worker, the LogServers of the epoch and the StorageServer of each node |
| `coordinators`, `logs`, `workers`, `storages` | The numbers of processes that run |
| `problems` | The reasons for which the cluster is not healthy |

- The cluster keeps its data after the stop of a set of nodes if fewer
  than `replication` LogServers of the current epoch are stopped, and a
  current StorageServer is on another node.
- The cluster stays available if it also keeps a majority of the
  coordinators and `min_workers` registered workers. With a backend of
  the coordinated state, the cluster has no coordinators, and only
  `min_workers` applies.
- An operator who restarts the nodes one after another stops a node only
  if it is in `safe_to_stop`, and waits for `healthy` before the next
  node.
- Limitations: the function asks the processes one after another, and
  does not examine partitions.

The simulation of etx uses the function for the kills of its runs with
restarts of different nodes. See the README of etx.
