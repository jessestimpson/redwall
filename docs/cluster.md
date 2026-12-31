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
   and registers with it. A worker has the class `storage`, `stateless` or
   `unset`. The registration has the StorageServer of the node, if the node
   has one.
2. The leader recruits when it has no epoch and at least `min_workers`
   workers with a StorageServer (default 1). A cluster of several nodes sets
   `min_workers` to 2 or more. With the default, the leader recruits when the
   first StorageServer has registered, and that StorageServer is the only
   member of the first epoch.
3. The leader gives the StorageServers of the workers to the recovery as the
   candidates for the members of the epoch. Every candidate that can join is a
   member. The leader chooses a worker for the process of the epoch, and
   prefers the class `stateless`. Each attempt starts at a different worker.
4. The leader starts the process of the epoch on its worker. The process
   performs the recovery, which adds the members to the epoch. See
   [recovery.md](recovery.md).
5. The leader sends the epoch and the process of the epoch to every
   worker. `redwall_worker:db_info/1` returns them on each node with a
   worker.

### Widening of an epoch

A StorageServer that registers after the recruitment is a follower. When a
follower has caught up with the epoch, the leader waits for `widen_ms` (default
1,000 ms) and adds the follower to the members of the running epoch. The
addition is not a recovery, and commits continue. The leader adds several
followers one after another. With `widen_ms => infinity`, the leader does not
widen an epoch.

An addition can fail, for example when the follower does not have the last records
after half of `push_timeout_ms`. The epoch then continues without the follower, and
the leader tries again after `widen_ms`. "Changes of the members" in
[redwall_epoch](../src/redwall_epoch.erl) has the steps of an addition.

While a follower catches up, its member limits the commits. See "Followers that
are behind" in [storage-server.md](storage-server.md#followers-that-are-behind).

### Planned stop of a node

A node leaves the epoch before it stops. The stop of the application `redwall`,
`redwall:stop_cluster/1` and `init:stop/0` are planned stops. The end of the
Erlang VM by a signal such as `SIGKILL`, and the loss of power, are not.

1. The process `redwall_leave` of the node asks the leader to remove the
   StorageServer of the node from the members of the epoch.
2. The process of the epoch confirms that every other member answers, and writes
   the smaller set of members to the coordinated state. Commits continue.
3. The leader answers. The node then stops its StorageServer, its worker and its
   coordinator. The stop of the StorageServer causes no recovery.

The node repeats the request after an error, for at most `leave_timeout_ms`
(default 1,000 ms). The node then stops without the removal, and the leader starts a
recovery, as after a failure. With `leave_timeout_ms => 0`, the node does not
send the request.

A planned stop still causes a recovery in these cases:

- The node has the process of the epoch.
- The node has the leader of the ClusterControllers.
- The StorageServer of the node is the only member of the epoch.

A removal reduces the number of copies. After the removal of one of two members, one
member has the data, and a failure of that member loses the data. The
function [`redwall_status:status/1`](#status) reports the nodes whose
stop keeps the cluster available.

### Copies of the data

Every member of an epoch has every acknowledged record, and an epoch keeps its
data while one of its members runs. A cluster of 3 nodes with 3 members
therefore keeps its data after the stop of 2 nodes.

The cluster has no epoch while a majority of the coordinators does not run. A
node that starts again without data gives the coordinators a majority, and the
recovery uses the member that kept running.

An epoch commits, and gives read versions, only while every one of its members
answers. The stop of one member ends the epoch. Commits and read versions wait
until the next epoch has recovered. The stop of a follower does not end the
epoch.

### Failure of a role

The leader monitors the process of the epoch and the members. When
one of them stops, or the connection to its node ends, or the
recovery fails, the leader recruits again after `retry_ms` (default
35 ms). The leader also recruits again when the recovery count of the
coordinated state is above its epoch, because another Sequencer has then
started a recovery.

A worker sends its registration every `poll_ms`, and the leader answers
with the epoch, the Sequencer and the Proxy. A worker that missed a
message receives them within `poll_ms`. A worker, a candidate and the
leader read the coordinated state in a separate process, so each of them
answers its requests while a read waits.

### Time limits

These options and constants set the time without commits after a failure. The
defaults are chosen for StorageServers that keep the data in memory: the answer
of a member does not wait for a disk.

| Option | Default | Where | Effect |
|---|---|---|---|
| `retry_ms` | 35 ms | `candidate` | The time between a failure and the next recruitment |
| `recovery_timeout_ms` | 5,000 ms | `candidate` | The time limit of a recovery |
| `push_timeout_ms` | 500 ms | `proxy` in `candidate` | A member that runs and does not answer ends the epoch after this time |
| `lock_timeout_ms` | 250 ms | `proxy` in `candidate` | A recovery waits this time for a member that does not answer |
| `cstate_timeout_ms` | 1,000 ms | `candidate`, and `proxy` in `candidate` | The time limit of an operation on the coordinated state |
| Start of a role | 500 ms | No option | The leader selects another worker when a worker does not answer in this time |
| `election_timeout_ms` | 300 ms | `coordinator` of `redwall_peace` | The coordinators elect a new leader between one and two times this time after the last message of the leader |

A value of `push_timeout_ms` below 250 ms is not useful. A member can delay a
record for 250 ms for a follower that is behind (see "Followers that are
behind" in [storage-server.md](storage-server.md)).

A member that does not answer for longer than `lock_timeout_ms` during a
recovery is not a member of the next epoch. It copies the missing records and
becomes a member again with a later epoch. Increase `push_timeout_ms` and
`lock_timeout_ms` if the round trip between the nodes, or a pause of a node, is
near the defaults.

**Measurement.** The table has the longest time between two acknowledged
commits after the failure of one node of three. It was measured on 2026-12-31
on three Erlang nodes of one computer. Each node had a coordinator, a worker,
a candidate and a StorageServer, and each node that stayed had 4 clients. The
kernel parameter `net_ticktime` was 8 s. The values are the lowest and the
highest of 3 to 5 runs. The earlier defaults were `retry_ms` 500,
`push_timeout_ms` 1,000, `lock_timeout_ms` 1,000, `election_timeout_ms` 1,000
and 5,000 ms for the start of a role. The earlier version also sent a request
to the coordinators in the order of the list, so a frozen node at the head of
the list delayed each request by 7 s.

| Failure of the node | Earlier defaults (ms) | Defaults (ms) |
|---|---|---|
| Stopped with `SIGKILL`, a member only | 514 to 653 | 42 to 51 |
| Stopped with `SIGKILL`, with the ClusterController and the process of the epoch | 7 to 9 | 8 to 21 |
| Stopped with `SIGKILL`, with the leader of the coordinators | 1,545 to 2,067 | 582 to 622 |
| Frozen with `SIGSTOP`, a member only | 2,552 to 2,738 | 816 to 840 |
| Frozen with `SIGSTOP`, with the leader of the coordinators | No commit in 12,000 | 1,348 to 1,367 |
| Frozen with `SIGSTOP`, with the ClusterController and the process of the epoch | 10,214 to 10,560 | 9,377 to 9,392 |

**`net_ticktime`.** The other nodes detect the failure of the node of the
ClusterController only when the connection to that node ends. The end of an
operating system process closes its connections at once. A frozen node, a loss
of power and a network that drops packets do not close them. Erlang then ends
the connection after between 0.75 and 1.25 times the kernel parameter
`net_ticktime`. The default of Erlang/OTP is 60 s, so commits can stop for up
to 75 s. redwall does not change this parameter, because it applies to every
connection of the node. Set it in `sys.config` of every node, with the same
value:

```erlang
[{kernel, [{net_ticktime, 8}]}].
```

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
atom or `Config` is not a map, and `{badarg, {coordinators, Value}}` if
the key `coordinators` has a value of another type. `stop_cluster/1` returns `ok`, or
`{error, not_found}` if the cluster does not run. The stop of the
application stops every cluster, and the application starts again
without a cluster. An application that embeds redwall calls
`start_cluster/2` at each start, with a configuration from its own
settings.

The configuration of one cluster has these keys. Each key is optional.

| Key of the configuration | Value | Process |
|---|---|---|
| `coordinators` | The coordinated state of the cluster, a value of the type `redwall_cstate:servers()`, for example the result of `redwall_peace:coordinators/1`, `redwall_postgres:coordinators/1`, `redwall_erlfdb:coordinators/1` or `redwall_ra:coordinators/1`. Required with `coordinator`, `worker` or `storage`. See [Servers of the coordinated state](#servers-of-the-coordinated-state) | None. The supervisor gives the worker and the StorageServer the option `coordinators` |
| `worker` | The options of `redwall_worker:start_link/1`: `class`, and `candidate` for a candidate for the ClusterController on the node. The supervisor sets the options `name` and `coordinators` | The worker of the cluster on the node. With `candidate`, the worker starts the candidate, and the two processes stop together |
| `storage` | The options of `redwall_storage:start_link/1` | The StorageServer of the cluster on the node |
| `version_batcher` | A map with `depth`, the highest number of requests to one Proxy in progress (default 4), or `false`. See [Read version batcher](transactions.md#read-version-batcher) | The read version batcher of the cluster on the node. The supervisor starts it if the configuration has the key `worker`. With `false`, the supervisor does not start it |
| `storage_engine` | `ets` (the default), or a module with the behaviour `redwall_storage_engine`. Every node of a cluster has the same value. Two clusters can have two engines. See [The storage engine](storage-server.md#the-storage-engine) | None. The supervisor gives the value to the StorageServer of the cluster |
| `sessions` | A map with `timeout_ms` (default 5,000), `grace_ms` (default 10,000) and `cleanup_batch` (default 100). `grace_ms` must be above `timeout_ms`. Every node of a cluster has the same value. See [Sessions](#sessions) | None. The supervisor gives the worker the option `session`, and the candidate of the worker the option `sessions` |
| `leave_timeout_ms` | The time limit in milliseconds for the removal of the StorageServer of the node from its epoch at a planned stop (default 1,000). With 0, the node stops without the removal. See [Planned stop of a node](#planned-stop-of-a-node) | `redwall_leave`, which the supervisor starts if the configuration has the keys `worker` and `storage` |
| `coordinator` | With `redwall_peace`, the options of the coordinator on the node, for `redwall_peace:start_link/1`: `id` and `dir`, both required. With `redwall_postgres`, the options of the connection of the node (`redwall_postgres:options()`), required on each node with `worker` or `storage`. With `redwall_erlfdb`, the option `cluster_file`. Not allowed with `redwall_ra` | With `redwall_peace`, one server of the peace cluster with the coordinated state. With `redwall_postgres`, the connection to PostgreSQL. With `redwall_erlfdb`, none. The supervisor starts the process before the worker and the StorageServer |

The application has one supervisor for each cluster that runs. The
processes of a cluster have names that `redwall_cluster` derives from the name of the
cluster:

| Item | Name for the cluster `main` |
|---|---|
| Worker | `redwall_worker_main` (`redwall_cluster:worker(main)`) |
| StorageServer | `redwall_storage_main` (`redwall_cluster:storage(main)`) |
| Read version batcher | `redwall_version_batcher_main` (`redwall_cluster:version_batcher(main)`) |
| Term of the coordinators, with `redwall_peace` | `{redwall, coordinators, main}` (`redwall_peace:term_key(main)`) |
| Servers of the coordinated state | `redwall_cluster:servers(main)` |

The coordinators of two clusters need two ids.

Example, for a node that runs every role of the cluster `main`:

```erlang
{ok, _} = application:ensure_all_started(redwall_peace),
{ok, _} = redwall:start_cluster(main, #{
    coordinators => redwall_peace:coordinators([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}]),
    worker => #{candidate => #{}},
    storage => #{}
}).
```

### Servers of the coordinated state

A process names the coordinated state with the option `coordinators`
(`redwall_cstate:servers()`). The option has one of two forms:

| Form | Meaning |
|---|---|
| `{backend, Module, Arg}` | A module with the behaviour `redwall_cstate_backend`, which keeps the coordinated state in another system, and the argument of its callbacks. See [Backend of the coordinated state](#backend-of-the-coordinated-state) |
| `{local, Server}` | A `redwall_cstate_local` process, for the simulation and the unit tests |

The application redwall has no dependency on a consensus system. The
directory [coordinators/](../coordinators) has one application for each
supported system:

| Application | System | Function for the key `coordinators` | Section |
|---|---|---|---|
| [redwall_peace](../coordinators/redwall_peace) | A [peace](https://github.com/jessestimpson/peace) cluster | `redwall_peace:coordinators/1` | [Coordinated state in peace](#coordinated-state-in-peace) |
| [redwall_postgres](../coordinators/redwall_postgres) | A PostgreSQL database | `redwall_postgres:coordinators/1` | [Coordinated state in PostgreSQL](#coordinated-state-in-postgresql) |
| [redwall_erlfdb](../coordinators/redwall_erlfdb) | A FoundationDB database | `redwall_erlfdb:coordinators/1` | [Coordinated state in FoundationDB](#coordinated-state-in-foundationdb) |
| [redwall_ra](../coordinators/redwall_ra) | A [ra](https://github.com/rabbitmq/ra) cluster | `redwall_ra:coordinators/1` | [Coordinated state in ra](#coordinated-state-in-ra) |

| Property | `redwall_peace` | `redwall_postgres` | `redwall_erlfdb` | `redwall_ra` |
|---|---|---|---|---|
| Location of the coordinated state | A disk of each coordinator, which is an Erlang node | The PostgreSQL server | The FoundationDB cluster | A disk of each coordinator, which is an Erlang node |
| Start of a coordinator | The key `coordinator` of `redwall:start_cluster/2` | None. The key `coordinator` has the connection of the node | None. The key `coordinator` has the cluster file of the node | `redwall_ra:start/1` |
| Change of the coordinators | `redwall_peace:change/2` | None | None | No function |
| Replacement of a coordinator that lost its data | `redwall_peace:replace/2` | None | None | No function |
| Each node learns a new list of the coordinators | Yes | No list | No list | No |
| Checks | Unit tests, simulation, trace validation and Porcupine | Unit tests | Unit tests | Unit tests |

`redwall_cluster:servers(Name)` returns the value that the worker and the
StorageServer of the cluster get. The ClusterController gives the same
value to the processes that it recruits on other nodes.

### Backend of the coordinated state

An application can keep the coordinated state in another system that has
a linearizable register, with a module that has the behaviour
[`redwall_cstate_backend`](../src/redwall_cstate_backend.erl).

The behaviour has two required callbacks:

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

The behaviour has four optional callbacks:

| Callback | Function |
|---|---|
| `start_cluster(Name, Config, Arg)` | Returns the child specifications of the processes of the backend on the node. The supervisor of the cluster starts them before the worker and the StorageServer. The key `coordinator` needs this callback |
| `stop_cluster(Name, Arg)` | Is called after `redwall:stop_cluster/1` has stopped the processes of the cluster |
| `cluster_arg(Name, Arg)` | Returns the argument that the processes of the cluster use in the place of `Arg` |
| `coordinator_list(Arg)` | Returns the name and the node of each coordinator, for `redwall_status:status/1`. The status needs a majority of them |

| Backend | Optional callbacks |
|---|---|
| `redwall_peace` | All four |
| `redwall_postgres` | `start_cluster/3` and `cluster_arg/2` |
| `redwall_erlfdb` | `start_cluster/3`, `stop_cluster/2` and `cluster_arg/2` |
| `redwall_ra` | `coordinator_list/1` |

Limitations of a backend:

- Without `start_cluster/3`, the key `coordinator` is not allowed.
  `start_cluster/2` raises `{badarg, {coordinator, Servers}}`.
- Without `coordinator_list/1`, `redwall_status:status/1` reports 0
  coordinators and a majority of 0. The coordinators then do not limit
  the fault tolerance of the result. If the system of the backend runs on
  a node of the cluster, `safe_to_stop` can have that node although its
  stop ends the coordinated state.
- The safety of redwall depends on the two requirements of the required
  callbacks. The checks of redwall do not cover a backend of another
  application.

### Coordinated state in peace

The application [redwall_peace](../coordinators/redwall_peace) keeps the
coordinated state in a peace cluster. It is an application of its own in
the repository of redwall, so peace is a dependency only of an
application that uses `redwall_peace`:

```erlang
{deps, [
    {redwall, {git, "https://github.com/jessestimpson/redwall.git", {branch, "main"}}},
    {redwall_peace,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "coordinators/redwall_peace"}}
]}.
```

Use the same branch, tag or commit in both entries.

The argument of the backend has one of two forms:

| Form of the argument | Meaning |
|---|---|
| A list of servers of peace | The process uses this list at each call |
| `{persistent_term, Key}` | The process reads the list from a `persistent_term` of its node at each call |

`redwall_peace:coordinators/1` returns a value with a list.
`redwall:start_cluster/2` writes that list to the `persistent_term`
`redwall_peace:term_key(Name)`, and `redwall:stop_cluster/1` erases the
term. With the key `coordinator`, the `id` of the coordinator of the node
is the first server of that list, also when the key `coordinators` does
not have it. The worker and the StorageServer of the cluster get the form
with the term, which `redwall_cluster:servers(Name)` returns. A process
that the ClusterController recruits on another node reads the term of
that node.

The coordinated state also has the list of the coordinators. A read of
the coordinated state through a `persistent_term` writes the list of the
coordinated state to the term when the coordinated state has a higher
number of changes. A worker reads the coordinated state every `poll_ms`,
so every node with a worker learns a change of the coordinators within
that time. The term is written once for each change, because a write of a
`persistent_term` starts a global garbage collection.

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

#### Coordinators

A coordinator keeps the coordinated state on a disk, as a coordinator of
FoundationDB does. [redwall_peace](../coordinators/redwall_peace/src/redwall_peace.erl)
starts a server of peace with the write-ahead log of peace
(`peace_storage_wal`), and the option `dir` is required:

```erlang
{ok, _} = redwall:start_cluster(main, #{
    coordinator => #{id => {c1, 'a@host'}, dir => "/var/lib/redwall/coordinator"},
    coordinators => redwall_peace:coordinators([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}]),
    worker => #{candidate => #{}}
}).
```

1. Start the cluster on each node with a coordinator.
2. Call `redwall_peace:form([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}])`
   once. peace stores the configuration of the cluster on the disk of
   each coordinator, and the function writes the list of the
   coordinators to the coordinated state.

- A coordinator that starts again reads its data from `dir`, and is the
  same member of the cluster as before. The second step is not repeated.
- Without `dir`, the coordinator does not start, and the error is
  `{missing_option, dir}`. The options `storage` and `machine` are not
  allowed.
- A peace cluster that a caller starts with `peace:start_cluster/3` can
  still be named in `redwall_peace:coordinators/1`, if its machine is
  `redwall_peace:machine()`. The tests do this with the storage in
  memory. Such a cluster has no list of the coordinators
  in the coordinated state, and `redwall_peace:change/2` returns
  `{error, no_list}`.

#### Change of the coordinators

`redwall_peace:change/2` replaces the list of the coordinators.
Example: replace `c1` on `a@host` with `c4` on `d@host`.

1. Start the cluster on `d@host` with the coordinator `c4` and the new
   list in the key `coordinators`. The coordinator starts without a
   configuration and waits.
2. On a node of the cluster, call
   `redwall_peace:change(redwall_cluster:servers(main), [{c2, 'b@host'}, {c3, 'c@host'}, {c4, 'd@host'}])`.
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

These rules apply to a change.

**Common coordinator.** The new list must have a coordinator of the present
list. Otherwise the result is `{error, no_common_coordinator}`. A node that
has not learned the new list calls the coordinators of the present list, and a
coordinator that is in both lists is still a member of the peace cluster. To
replace every coordinator, make several changes, and wait for `poll_ms`
between two of them.

**Repeated change.** A change that fails can be made again with the same list.
A change to the present list changes nothing, and waits as step 2 does.

**Wait for the configuration.** `change/2` returns `ok` only after every
coordinator of the new list has applied the new configuration. A coordinator
that does not run gives `{error, {not_applied, Coordinators}}`. Make no other
change or replacement, and do not stop a removed coordinator, before
`change/2` has returned `ok`. Without this wait, a loss of data of the leader
could leave the peace cluster without a quorum for a candidate. The simulation
found that case. See
[redwall_peace](../coordinators/redwall_peace/src/redwall_peace.erl).

**Node that does not run the cluster.** A node that does not run the cluster
during a change starts the cluster with the list of its configuration. After
its start, it reaches the cluster only if that list leads to a member, as the
table in [Coordinated state in peace](#coordinated-state-in-peace) states.
Step 5 is therefore required on a node without a coordinator.

#### Replacement of a coordinator

A coordinator whose directory is lost starts as a new server at the same
address. It is not a member of the peace cluster.
`redwall_peace:replace(redwall_cluster:servers(main), {c1, 'a@host'})`
puts it in the place of the earlier server, with
`peace:replace_member/3`. The list of the coordinators does not change.
The other coordinators must have a majority without the replaced one.
`replace/2` returns `ok` only after every coordinator of the list has
applied the configuration, as `change/2` does.

### Coordinated state in PostgreSQL

The application [redwall_postgres](../coordinators/redwall_postgres)
keeps the coordinated state in one row of the table
`redwall_coordinated_state` of a PostgreSQL database. It uses the client
[epgsql](https://github.com/epgsql/epgsql). The nodes of the cluster need
no disk, and no node is a coordinator.

```erlang
{deps, [
    {redwall, {git, "https://github.com/jessestimpson/redwall.git", {branch, "main"}}},
    {redwall_postgres,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "coordinators/redwall_postgres"}}
]}.
```

Use the same branch, tag or commit in both entries. On each node:

```erlang
{ok, _} = application:ensure_all_started(redwall_postgres),
{ok, _} = redwall:start_cluster(main, #{
    coordinators => redwall_postgres:coordinators(<<"main">>),
    coordinator => #{
        host => "db.example.com",
        username => "app",
        password => fun() -> os:getenv("DB_PASSWORD") end,
        database => "app"
    },
    worker => #{candidate => #{min_workers => 2}},
    storage => #{}
}).
```

**Configuration.** The argument of `coordinators/1` is the name of the
cluster in the table. Two clusters with one name in one table are the same
cluster. The key `coordinator` has the options of the connection: `host`,
`username` and `database`, and optionally `port`, `password`, `ssl`,
`ssl_opts` and `tcp_opts`, as in `epgsql:connect/1`. redwall does not send the
options to another node. A report of a crash can have the configuration of a
cluster, so give the password as a function.

**Table.** The table is in the schema `public`.
`redwall_postgres:coordinators(<<"main">>, #{schema => <<"redwall">>})` gives
another schema, which must exist and be equal on every node. The setting
`search_path` of a role has no effect. In earlier versions, `search_path`
selected the schema. If an existing table is in another schema, give that
schema before the change of the version: a cluster that does not find its row
starts with an empty coordinated state. The application creates the table. A
role without that privilege needs a table that exists. See
[redwall_postgres](../coordinators/redwall_postgres/src/redwall_postgres.erl).

**Stop of PostgreSQL.** A cluster can start while PostgreSQL does not run. It
has no epoch until PostgreSQL runs. Commits continue while PostgreSQL does not
run. A recovery and an election wait for PostgreSQL.

**Synchronous replication.** If `synchronous_standby_names` is not empty, each
read and each change of the coordinated state waits for the standby server. A
read therefore never returns a change that a failover can lose. A primary
server that a failover has replaced gives `{error, timeout}`. While no
synchronous standby server runs, a recovery and an election wait, as after a
stop of PostgreSQL. On one computer, a read took 0.16 ms with the wait and
0.05 ms without it.

**Settings.** The connection uses the isolation level `read committed`, and
raises `synchronous_commit` to `on`. The defaults of the server, the database
and the role have no effect on them. A server with `fsync` off gives
`{error, fsync_off}`.

Requirements for PostgreSQL:

- Every node connects to the same primary server. A standby server gives
  `{error, not_primary}`.
- PostgreSQL does not lose a commit that it has acknowledged. A failover
  to an asynchronous standby can lose a commit, and two epochs can then
  have one number. Use synchronous replication with a failover, and promote
  only a synchronous standby server.
- At most one server accepts writes at a time. Without
  `synchronous_standby_names`, for example with replication of the disk, stop
  the earlier primary server before a failover. Its reads would return an old
  state.
- The nodes connect directly, or through a connection pool that gives a
  session to one client. The application changes settings of the session.
- Only trusted roles write the table, because each node decodes the state
  with `binary_to_term/1`.

### Coordinated state in FoundationDB

The application [redwall_erlfdb](../coordinators/redwall_erlfdb) keeps
the coordinated state in one key of a FoundationDB database. It uses the
client [erlfdb](https://github.com/foundationdb-beam/erlfdb). The nodes
of the cluster need no disk for redwall, and no node is a coordinator.
The compilation needs the client of FoundationDB, and each node needs its
library.

```erlang
{deps, [
    {redwall, {git, "https://github.com/jessestimpson/redwall.git", {branch, "main"}}},
    {redwall_erlfdb,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "coordinators/redwall_erlfdb"}}
]}.
```

Use the same branch, tag or commit in both entries. On each node:

```erlang
{ok, _} = application:ensure_all_started(redwall_erlfdb),
{ok, _} = redwall:start_cluster(main, #{
    coordinators => redwall_erlfdb:coordinators(<<"main">>),
    coordinator => #{cluster_file => "/etc/foundationdb/fdb.cluster"},
    worker => #{candidate => #{min_workers => 2}},
    storage => #{}
}).
```

**Configuration.** The argument of `coordinators/1` is the name of the
cluster in the database. Two clusters with one name in one database are the
same cluster. `redwall_erlfdb:key/1` returns the key in FoundationDB. Without
`cluster_file`, a node uses the default cluster file of the FoundationDB
client.

**Stop of FoundationDB.** A cluster can start while FoundationDB does not run.
It has no epoch until FoundationDB runs. Commits of redwall continue while
FoundationDB does not run. A recovery and an election wait for FoundationDB.

**Size.** A value of FoundationDB has at most 100,000 bytes. A larger
coordinated state gives `{error, {erlfdb_error, 2103, Message}}`. Its size
grows with the number of the StorageServers.

**Access.** Only trusted clients write the key, because each node decodes the
state with `binary_to_term/1`.

### Loss of every node

This section holds for every backend. The StorageServers keep their data in
memory. After the stop of every Erlang node, a recovery resets the database
only when the node of each lost member answers that the member does not run.
See [Reset after the loss of the
members](recovery.md#reset-after-the-loss-of-the-members).

- If nodes with the same names start again, the cluster starts without
  its data, in a later epoch.
- If every node starts with a new name, as in a deployment that names a
  node after its address, the cluster has no epoch, and the status has the
  problem `epoch_not_recruited`. An operator then starts it as a new
  cluster:

1. Make sure that no node with an earlier name runs.
2. Call `redwall:stop_cluster/1` on every node.
3. Remove the coordinated state:

   | Application | Statement |
   |---|---|
   | `redwall_postgres` | `DELETE FROM redwall_coordinated_state WHERE cluster = 'main'` |
   | `redwall_erlfdb` | `erlfdb:clear(Db, redwall_erlfdb:key(<<"main">>))` |

4. Call `redwall:start_cluster/2` on every node.

Do not remove the coordinated state while a node of the cluster runs. Two epochs can
then have one number.

### Coordinated state in ra

The application [redwall_ra](../coordinators/redwall_ra) keeps the
coordinated state in a ra cluster. It is an application of its own in
the repository of redwall, so ra is a dependency only of an application
that uses `redwall_ra`:

```erlang
{deps, [
    {redwall, {git, "https://github.com/jessestimpson/redwall.git", {branch, "main"}}},
    {redwall_ra,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "coordinators/redwall_ra"}}
]}.
```

Use the same branch, tag or commit in both entries. `rebar.lock` of the
application fixes the commit of each one.

1. Call `redwall_ra:start/1` on each node with a coordinator. The
   function starts a ra system with its own directory.
2. Call `redwall_ra:form/1` once, on one node.
3. Call `redwall:start_cluster/2` on each node, with
   `redwall_ra:coordinators/1` in the key `coordinators`.

```erlang
Servers = [{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}],
ok = redwall_ra:start(#{dir => "/var/lib/redwall/ra"}),
ok = redwall_ra:form(Servers),
{ok, _} = redwall:start_cluster(main, #{
    coordinators => redwall_ra:coordinators(Servers),
    worker => #{candidate => #{}},
    storage => #{}
}).
```

- After a restart of a node, call `redwall_ra:start/1` again. The
  function starts the coordinators that the directory contains. The
  second step is not repeated.
- `form/1` returns `{error, {already_formed, Servers}}` if a node has one
  of the servers in its directory, and
  `{error, {not_ready, Nodes}}` if a node does not answer. A second ra
  cluster with an empty coordinated state would lose the state of the
  first one.
- `coordinators/1` sends the list of the servers to each node on which
  the ClusterController recruits a role, so every node of the cluster
  needs the application `redwall_ra` in its code path. A node without a
  coordinator does not call `redwall_ra:start/1`.

Limitations of `redwall_ra`, in addition to the limitations of a backend:

- The application has no function that changes the coordinators. After
  `ra:add_member/2` or `ra:remove_member/2`, the operator changes the key
  `coordinators` of each node.
- The machine of ra has one version. A version of redwall that changes
  `redwall_cstate:transition/2` needs a stop of every coordinator before
  the first coordinator starts with the new version.
- The key `coordinator` is not allowed with `redwall_ra`.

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
  expires, after between `election_timeout_ms` (default 300 ms) and
  twice that time. `peace:trigger_election/1` starts an election at
  once. `redwall_peace:form/1` calls it after
  `peace:form_cluster/3` on the coordinator of the node, or else on the
  first coordinator of the list, when that coordinator knows no leader.
  A forced campaign has no pre-vote and can depose a leader, so `form/1`
  does not call it when a leader is known. On 2026-12-19, on three
  Erlang nodes of one computer, `form/1` took 1,075 ms to 1,481 ms in 3
  runs without the call, and 2 ms with it, after a `peace:form_cluster/3`
  of 3 ms. `election_timeout_ms` was 1,000 ms in these runs.
- The same early reads shorten the time after a recovery in which a
  read of a client waits: a StorageServer follows the epoch after a
  recovery within some 10 ms. Before, it followed at its poll interval.

On such a node, `redwall:open/1` returns a database of a cluster:

```erlang
Db = redwall:open(#{cluster => main}),
ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, key, value) end).
```

The Proxy of the database is the process of the current epoch, from the
information that the worker of the cluster on the node has. The StorageServers
of the database are the StorageServers of the cluster. A read uses the ETS
tables of the StorageServer of the node in the process of the caller.

`redwall:open/0` opens the only cluster of the node. With several clusters it
raises `{several_clusters, Names}`. `redwall:open/1` takes the same options as
before, and each option replaces a default. For example,
`redwall:open(#{cluster => main, direct => false})` reads every key by message.

## Sessions

A worker can hold a session with the ClusterController. A session can own
keys of the application. After the end of a session, the ClusterController
clears the owned keys of the session. A session is the
equivalent of the session of an ephemeral node in ZooKeeper, and of a
lease in etcd. FoundationDB has no such feature. See
[redwall_session](../src/redwall_session.erl).

```erlang
{ok, _} = redwall:start_cluster(main, #{
    coordinators => redwall_peace:coordinators([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}]),
    worker => #{candidate => #{}},
    storage => #{},
    sessions => #{}
}),
{ok, {held, Id}} = redwall_session:subscribe(main),
Db = redwall:open(#{cluster => main}),
ok = redwall:transactional(Db, fun(Tx) ->
    redwall_session:set_owned(Tx, Id, [name, alice], self())
end),
{Id, Pid} = redwall:transactional(Db, fun(Tx) ->
    redwall_session:get_owned(Tx, [name, alice])
end).
```

| Function | Meaning |
|---|---|
| `redwall_session:state(Cluster)` | The state of the session of the worker of the node: `none`, `{held, Id}` or `{lost, Id}`. The function sends no message |
| `redwall_session:subscribe(Cluster)` | Returns `{ok, State}`. The calling process then receives `{redwall_session, Cluster, Event}` for each change |
| `redwall_session:unsubscribe(Cluster)` | Ends the subscription |
| `redwall_session:close(Cluster, Timeout)` | Ends the session of the worker of the node, without the wait for `grace_ms`. Returns `ok` after the end, or `{error, timeout}` |
| `redwall_session:set_owned(Tx, Id, Key, Value)` | Sets the owned key `Key` of the session. Raises `{session_ended, Id}` if the session is not open. Replaces the value of another owner |
| `redwall_session:get_owned(Tx, Key)` | Returns `{Id, Value}` for an owned key, or `not_found` |
| `redwall_session:clear_owned(Tx, Id, Key)` | Clears the owned key if the session `Id` is the owner |
| `redwall_session:owned(Tx, Id)` | Returns the owned keys of the session |
| `redwall_session:is_open(Tx, Id)` | Returns whether the session is open |

| Event | Meaning | Action of the application |
|---|---|---|
| `{held, Id}` | The worker has received the session `Id`, or the lease of the session lasts again | Set owned keys of `Id` |
| `{lost, Id}` | The lease has ended. The session is open, and it ends `grace_ms - timeout_ms` later at the earliest | Stop the processes that depend on the session |
| `{ended, Id}` | The session has ended. Owned keys of the session can remain until the cleanup has cleared them | None. An event of a new session follows, except after `close/2` |

### Rules of a session

**Storage.** The sessions are keys of the database, of the form
`{'$redwall', _, _}`. The ClusterController keeps no session on a disk. A new
ClusterController reads the sessions from the database, and each session has
`grace_ms` from that moment.

**End.** Only the ClusterController ends a session. It ends a session when it
has received no registration of the session for `grace_ms`, or when the worker
of the session asks for the end with `close/2`. A worker sends a registration
every `poll_ms`. A lost connection between two workers ends no session.

**Terms.** A ClusterController writes its term to the database before it
answers a registration. A ClusterController of a lower term then changes no
session.

**Owner.** A session belongs to one worker process. A worker that starts again
receives a new session, and the session of the earlier process ends after
`grace_ms`, unless `close/2` has ended the session.

**Lease.** The lease of a worker ends `timeout_ms` after the start of the last
read of the coordinated state whose ClusterController answered the
registration of the worker. The session does not end during the lease, if
`grace_ms` on the clock of the ClusterController is longer than `timeout_ms`
on the clock of the worker. The times are intervals of the monotonic clock of
each node. No time of one node is compared with a time of another node.

To stop a node without the wait for `grace_ms`:

1. Stop the processes that depend on the session.
2. Call `redwall_session:close(Cluster, Timeout)`. The worker ends its
   lease, and then asks the ClusterController for the end of the session.
   The worker receives no new session until it starts again.
3. Stop the node after the result `ok`. The cleanup of the owned keys
   follows.

After the result `{error, timeout}`, the worker continues to ask for the
end of the session. A second call waits for the end again. If the worker
stops first, the session ends at the latest after `grace_ms`.

### Owned keys

An owned key is a key of the application that belongs to one session. The
application chooses the key. The ClusterController clears the owned keys of a session
after the end of the session.

The example above sets and reads the owned key `[name, alice]`.

These rules apply to the owned keys.

**Changes.** An application changes an owned key with `set_owned/4` and
`clear_owned/3` only. The ClusterController does not find a key that is
written in another way.

**Value.** The database has the value `{redwall_owned, Id, Value}` for an
owned key. `redwall:get/2` and a match spec see that value.

**Cleanup.** The end of a session does not clear its owned keys in the same
transaction. The cleanup clears at most `cleanup_batch` owned keys in each
transaction. A new ClusterController continues the cleanup of an earlier one.
During the cleanup, `get_owned/2` can return the value of a session that has
ended. `is_open/2` shows whether the owner is open.

**Conflicts.** A transaction that calls `set_owned/4` or `is_open/2` reads the
key of the session. If the session ends before the commit, a transaction that
writes fails with a conflict.

**Change of the owner.** A transaction can take an owned key of any other
session with `set_owned/4`, also before the cleanup has cleared the key. An
application that must not replace the value of an open session reads the key
first.

**Versions of redwall.** Every candidate for the ClusterController must have a
version of redwall with owned keys before an application writes an owned key.

[owned-keys.md](owned-keys.md) has the design.

The decisions on the open questions of the feature request:

| Question | Decision |
|---|---|
| The owner of a session | A worker process. redwall has no session for a client process. An application monitors its own processes |
| A change of the ClusterController | The session stays open. The new ClusterController reads the sessions from the database |
| The place of the keys of a session | At any place. The application chooses each owned key |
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
| `generation` | The number of resets of the database after the loss of the members |
| `storage_engine` | The storage engine of the StorageServers that answer: `ets`, `undefined` if none answers, or `{differ, Names}` |
| `storage_durability` | `memory` if a StorageServer that stops loses its data, which holds for the engine `ets`. `disk` otherwise |
| `healthy` | The cluster has an epoch that the ClusterController has given to the workers, and every coordinator, every member of the epoch and every StorageServer runs and is current. The epoch has as many members as its followers that have caught up allow |
| `fault_tolerance` | `max_node_failures_without_losing_data` and `max_node_failures_without_losing_availability`: the numbers of nodes that can stop at the same time. `safe_to_stop`: the nodes whose stop alone leaves the cluster available |
| `nodes` | The coordinator, the worker and the StorageServer of each node. The key `member` is `true` if the StorageServer is a member of the epoch |
| `coordinators`, `members`, `workers`, `storages` | The numbers of processes that run |
| `problems` | The reasons for which the cluster is not healthy |

**Loss of data.** The cluster keeps its data after the stop of a set of nodes
if at least one member of the current epoch is on another node.

**Availability.** The cluster stays available if it also keeps a majority of
the coordinators and `min_workers` registered workers with a StorageServer. With a
`redwall_cstate_local` process, or a backend without the callback
`coordinator_list/1`, the status has no coordinators, and only `min_workers`
applies.

**Copies of the data.** The problem `{copies, Copies, Allowed}` means that
followers have caught up and allow more members than the epoch has. The
problem ends after the [widening of the epoch](#widening-of-an-epoch).

**Restart of the nodes.** An operator who restarts the nodes one after another
stops a node only if it is in `safe_to_stop`, and waits for `healthy` before
the next node.

**Limitations.** The function asks the processes one after another, and does
not examine partitions.

The simulation of etx uses the function for the kills of its runs with
restarts of different nodes. See
[layers/etx](../layers/etx).
