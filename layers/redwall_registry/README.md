# redwall_registry

redwall_registry is a process registry for a cluster of Erlang nodes. A name
belongs to at most one process in the whole cluster.

redwall_registry stores the names in a [redwall](../../README.md) database.
redwall is a transactional key-value store, and each function of
redwall_registry reads or changes the names in one redwall transaction. The
coordinated state of redwall can be in any system that redwall supports. The
tests and the example use `redwall_peace`.

## Example

The example needs three dependencies:

```erlang
{deps, [
    {redwall, {git, "https://github.com/jessestimpson/redwall.git", {branch, "main"}}},
    {redwall_peace,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "coordinators/redwall_peace"}},
    {redwall_registry,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "layers/redwall_registry"}}
]}.
```

Each node starts a worker of the redwall cluster `redwall_registry`, and then
one `redwall_registry_sup` supervisor. The application that uses
redwall_registry starts both. The configuration of the cluster has the key
`sessions`. [The cluster document of redwall](../../docs/cluster.md) has the
options of `redwall:start_cluster/2`.

```erlang
{ok, _} = application:ensure_all_started([redwall_peace, redwall_registry]),
{ok, _} = redwall:start_cluster(redwall_registry, #{
    coordinators => redwall_peace:coordinators([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}]),
    coordinator => #{id => {c1, 'a@host'}, dir => "/var/lib/redwall_registry/coordinator"},
    worker => #{candidate => #{min_workers => 2}},
    storage => #{},
    sessions => #{}
}),
{ok, _} = redwall_registry_sup:start_link().
```

Call `redwall_peace:form([{c1, 'a@host'}, {c2, 'b@host'}, {c3, 'c@host'}])`
once, on one node.

`redwall_registry_sup:start_link/0` is a start function for a child of a
supervisor:

```erlang
#{id => redwall_registry_sup, start => {redwall_registry_sup, start_link, []}, type => supervisor}
```

### Place in the supervision tree

Start `redwall_registry_sup` before the processes that register a name, under a
supervisor with the strategy `rest_for_one`:

```erlang
init([]) ->
    {ok, {#{strategy => rest_for_one}, [
        #{id => redwall_registry_sup, start => {redwall_registry_sup, start_link, []}, type => supervisor},
        #{id => my_servers_sup, start => {my_servers_sup, start_link, []}, type => supervisor}
    ]}}.
```

If `redwall_registry_sup` ends, the supervisor then stops the registered
processes and starts them again after `redwall_registry_sup`.

A process on any node of the cluster registers a name and looks it up:

```erlang
yes = redwall_registry:register_name(printer, self()),
Pid = redwall_registry:whereis_name(printer),
Pid = redwall_registry:send(printer, hello),
ok = redwall_registry:unregister_name(printer).
```

The functions of `redwall_registry` are the callbacks of a `via` name:

```erlang
gen_server:start_link({via, redwall_registry, printer}, printer_server, [], []).
```

## Functions

| Function | Result |
|---|---|
| `redwall_registry:register_name(Name, Pid)` | `yes` if `Name` had no process or had `Pid`. `no` if `Name` has another process, or if the worker of the node of `Pid` holds no session |
| `redwall_registry:unregister_name(Name)` | `ok`. The process that had `Name` no longer has it |
| `redwall_registry:whereis_name(Name)` | The pid of `Name`, or `undefined` |
| `redwall_registry:send(Name, Message)` | The pid of `Name`, after the send of `Message`. The call exits with `{badarg, {Name, Message}}` if `Name` has no process |

A name is any Erlang term.

## Design

redwall_registry uses the sessions of redwall (`redwall_session`). The worker
of redwall on a node holds one session with the ClusterController of redwall.
A session can have owned keys, and the ClusterController clears the owned keys
after the session ends ([Owned keys of a session](../../docs/owned-keys.md)). The ClusterController is the one process that decides
that a node is gone. No node of redwall_registry monitors another node.

### Data and transactions

**Data.** A registered name has one owned key, `[redwall_registry, Name]`. The
value is the pid, and the owner is the session of the node of the process.

**Transactions.** [redwall_registry_db](src/redwall_registry_db.erl) has every
transaction. A lookup reads the owned key. A registration reads the owned key
and, if a session owns the key, whether that session is open. It sets the key
if the name is free or if the owner has ended. redwall aborts one of two
transactions that register the same name at the same time, and runs it again.
A registration that commits after the end of the session of the process fails.

**Table.** The public ETS table `redwall_registry_sup` has one row
`{Pid, SessionId, Names}` for each registered process of the node. The monitor
writes a name to the row before the transaction that registers the name. The
supervisor owns the table, so the table stays when one of the two children
ends.

### Processes

**Two processes for each node.** A transaction waits while the redwall cluster
has no epoch, and the monitor waits with it. `redwall_registry_lease` runs no
transaction, so it handles the end of a lease at once.

**Supervisor.** [redwall_registry_sup](src/redwall_registry_sup.erl) starts
`redwall_registry_lease` and `redwall_registry_monitor`, and starts each again
when it ends (`one_for_one`, at most 10 restarts in 1 second).

**Monitor.** Each node runs one
[redwall_registry_monitor](src/redwall_registry_monitor.erl) process.
`redwall_registry:register_name/2` and `redwall_registry:unregister_name/1`
call the monitor of the node of the pid. The monitor runs the transaction and
monitors the process. When the process ends, the monitor removes the names of
the process in a transaction, if a name still belongs to that process.

### Failures

**Stopped node.** A node that stops sends no registration of its session to
the ClusterController. The ClusterController ends the session after `grace_ms`
(default 10,000). The ClusterController then clears the names of the node, in
transactions of at most `cleanup_batch` names. Another process can register a
name after the end of the session, also before the ClusterController has
cleared the name.

**Lost connection.** The lease of a worker ends `timeout_ms` (default 5,000)
after the last registration that the ClusterController answered.
[redwall_registry_lease](src/redwall_registry_lease.erl) then kills every
registered process of the node. `timeout_ms` is below `grace_ms`, so the
processes of a node that is cut off from the ClusterController are stopped
before another process can get their names. A lost connection between two
nodes that both reach the ClusterController ends no session and removes no
name.

**Stop of the supervisor.** The table ends with the supervisor. The registered
processes do not end with it. While no supervisor runs, no process kills the
registered processes at the end of the lease. The application therefore starts
the supervisor under a `rest_for_one` supervisor, before the registered
processes. See [Place in the supervision
tree](#place-in-the-supervision-tree).

### Start

**Start of a monitor.** A monitor that starts monitors the processes of the
table, and needs no transaction for that. It then reads the names of the
session of the node from the database and monitors each process. A process
that ended while no monitor ran gives a `DOWN` message at once, and the
monitor removes its names.

**Start of `redwall_registry_lease`.** When `redwall_registry_lease`
subscribes to the session, it kills every process of the table that is
registered in a session other than the held session. This covers an event of
the session that arrived while `redwall_registry_lease` did not run.

**Cluster.** The application environment key `cluster` of `redwall_registry`
names the redwall cluster. The default is `redwall_registry`.

## Verification

Run the commands in the root directory of the repository.

| Level | What it checks | Command | Time |
|---|---|---|---|
| Unit tests | The functions of `redwall_registry` on a redwall cluster of one node. 6 tests | `make layers` | 1 second |
| Simulation | redwall_registry, redwall and peace on three simulated nodes, under the scheduler and the simulated network of [eta](https://github.com/jessestimpson/eta). 13 tests | `make registry-dst` | 26 seconds with 8 Erlang nodes |

The simulation harness is
[dst/redwall_registry_dst.erl](dst/redwall_registry_dst.erl). A run has 60
operations: registrations, lookups, calls of `unregister_name/1`, stops of
registered processes, kills and restarts of one node, and partitions. With
the config `crashes => true`, a run also kills `redwall_registry_monitor` or
`redwall_registry_lease` on a node. No run kills `redwall_registry_sup`. The
sessions of the simulation have a
`timeout_ms` of 2,000 and a `grace_ms` of 3,000, so that a session ends
during a partition of a run.

In the runs that end with the killed node stopped, the harness leaves the node
running if the coordinators have not formed their cluster before the last
operation. The first formation of the cluster needs an answer from every
coordinator, so it cannot succeed after one coordinator has stopped for good.
The harness also leaves the node running if no member of the current epoch runs
on another node. The data of the cluster is then only on the killed node. This
state is outside the assumption `A4` of [VERIFIED.md](../../VERIFIED.md).

The harness checks these invariants:

| Invariant | When | Property |
|---|---|---|
| `unique` | After every step, and at the end of every run | No two live processes got `yes` for one name, unless a call of `unregister_name/1` can have removed the name between the two registrations |
| `whereis_known` | After every step | `whereis_name/1` returns only a pid that a client registered with that name |
| `final` | At the end of a run | `unique` holds. On every node that runs, each name of a live process that got `yes` and was not unregistered has that process. Every other name has no process or a live process |

The tests of the simulation suite, with the results of one run on 2026-12-25:

| Test | Seeds | Result |
|---|---|---|
| A seed gives the same trace each time, and the trace replays | 5 | Passed |
| Runs without faults | 20 | Passed. 260 registrations returned `yes`, 257 returned `no`, 2 ended with an error, and 207 processes were stopped |
| Runs with kills of one node, restarts and partitions | 40 | Passed. 90 kills, 90 restarts, 111 partitions, and 273 registrations that returned `yes` |
| Runs that end with the killed node stopped | 20 | Passed. 57 kills, and 160 registrations that returned `yes` |
| Runs in which a partition prevents the formation of the coordinators until the last operation | 2 | Passed on 2026-12-26 |
| Runs in which the current epoch has its only member on the killed node after the last operation | 5 | Passed on 2026-12-31 |
| Runs in which redwall resets the database | 8 | Passed on 2027-01-01 |
| Runs in which the lease of a node with registered processes ends | 20 | Passed. 45 kills, 71 partitions, and 172 registrations that returned `yes` |
| Runs with faults and kills of `redwall_registry_monitor` and `redwall_registry_lease` | 40 | Passed. 363 kills of the two processes, 73 kills of a node, 90 partitions, and 232 registrations that returned `yes` |
| Planted defect: a registration reads and writes in two transactions | 20 | The harness reported `unique` |
| Planted defect: a registration without the monitor | 5 | The harness reported `final` |

Two changes of the source were checked by hand on 2026-12-25. The changes are
not in the repository:

| Source | Runs | Seeds | Runs that passed | Runs that reported `unique` | Runs that reported `final` |
|---|---|---|---|---|---|
| No change | Kills of one node, restarts and partitions | 1 to 720 | 720 | 0 | 0 |
| `redwall_registry_lease` kills no process | Kills of one node, restarts and partitions | 1 to 720 | 697 | 6 | 17 |
| `redwall_registry_monitor` does not monitor the processes of the table when it starts | The same, with `crashes => true` | 1 to 40 | 28 | 0 | 12 |

The test "Runs in which the lease of a node with registered processes ends"
has 20 of the 23 seeds that failed without the kill. The other 3 seeds are among
the seeds 1 to 40 of the runs with kills, restarts and partitions.

An earlier check, with earlier versions of redwall, peace and eta, removed
only the kill at the subscription of `redwall_registry_lease`. No run of 800
seeds failed, so the simulation does not show that this kill is necessary.

## Limitations

### Uniqueness of a name

The guarantee of one live process for each name depends on the lease of
redwall: `grace_ms` on the clock of the ClusterController must be longer than
`timeout_ms` on the clock of the worker. A node that is suspended does not
kill its registered processes in time. The simulation has one virtual clock
for every node.

`redwall_registry_sup` ends after more than 10 restarts of its children in 1
second. If the registered processes do not end with it, two live processes can
have one name in these cases:

- The lease of the node ends before the next monitor has read the names of
  the session. The next monitor needs a transaction for that.
- The worker of redwall starts again before the next monitor has read the
  names. The names are then in the earlier session.
- A registration that is in progress when the supervisor ends commits after
  the next monitor has read the names. No process monitors the registered
  process or kills it at the end of the lease.

A `rest_for_one` supervisor prevents these cases for the registered
processes that it starts after `redwall_registry_sup`. No test covers these
cases.

### Kills of registered processes

A node that is cut off from the ClusterController for `timeout_ms` kills its
registered processes, also when the connection returns before the session
ends.

A worker of redwall that starts again has a new session.
`redwall_registry_lease` kills the registered processes of the node when the
worker stops.

### Names in the database

The names of a node that stops stay in the database for `grace_ms`, and
`register_name/2` returns `no` for these names during that time.
`redwall_session:close/2` ends the session without this wait. The function
does not wait for the kill of the registered processes, so an application
stops these processes first. No test of `redwall_registry` calls
`redwall_session:close/2`.

`whereis_name/1` returns the pid of a process that has ended until the
ClusterController has cleared the name. That is after `grace_ms`, and later if
the cluster has no epoch or is overloaded.

`register_name/2` returns `no` while the worker of the node of the pid holds
no session, for example in the first seconds after the start of the node.

redwall keeps the database in memory. If the cluster loses every member of
an epoch before the next recovery, redwall resets the database and the cluster loses every
name. The reset ends every session, so `redwall_registry_lease` kills the
registered processes. Every member has every record, so a cluster whose epoch has
3 members keeps the names after the stop of 2 nodes. See [Copies of
the log](../../docs/cluster.md#copies-of-the-data).

If the cluster has no epoch for longer than `timeout_ms`, the leases end and
`redwall_registry_lease` kills the registered processes, also when the database
keeps its data.

[The limitations of redwall](../../docs/limitations.md) apply to
redwall_registry.

The database of an earlier version of redwall_registry has two keys for each
name. This version does not read those keys. Every node of a cluster must have
the same version.

### Calls

A node that calls a function of redwall_registry must run a worker of the
redwall cluster. `register_name/2` also requires a `redwall_registry_sup`
supervisor on the node of the pid.

A function does not return while the redwall cluster has no epoch, for example
while a majority of the coordinators is not reachable. `register_name/2` and
`unregister_name/1` exit if the node of the pid is not reachable.

One monitor runs the transactions of its node one at a time: the registrations
and the removals.

redwall_registry has no function that lists the names, and no groups of
processes.

### Access and checks

The table `redwall_registry_sup` is public. A process of the node that writes
to the table can break the registry of the node.

The simulation kills one node only in a run.

## Requirements

- Erlang/OTP 28 and rebar3.
- eta, for the simulation only. The `dst` profile of the repository downloads
  it.

## Source layout

| Path | Contents |
|---|---|
| `src/redwall_registry.erl` | The functions of the registry |
| `src/redwall_registry_db.erl` | The transactions on the names |
| `src/redwall_registry_sup.erl` | The supervisor of a node |
| `src/redwall_registry_monitor.erl` | The monitor of a node |
| `src/redwall_registry_lease.erl` | The process that kills the registered processes of a node at the end of a lease |
| `test/` | The unit tests |
| `dst/` | The simulation: the eta harness, its clients and the suite |
