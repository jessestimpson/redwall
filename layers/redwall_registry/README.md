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
The session has a key range, and the ClusterController clears the key range
when the session ends. The ClusterController is the one process that decides
that a node is gone. No node of redwall_registry monitors another node.

- **Data.** A registered name has two keys. The key of the session of the
  node of the process, `redwall_session:key(Id, [redwall_registry, Name])`,
  has the pid. The index key `[redwall_registry, Name]` has `{Id, Pid}`. A
  name is registered when both keys agree. An index key without its key of
  the session counts as absent.
- **Transactions.** [redwall_registry_db](src/redwall_registry_db.erl) has
  every transaction. A registration reads the two keys and the key of the
  session, and writes the two keys, in one transaction. redwall aborts one of
  two transactions that register the same name at the same time, and runs it
  again. A registration that commits after the end of the session fails.
- **Monitor.** Each node runs one
  [redwall_registry_monitor](src/redwall_registry_monitor.erl) process.
  `redwall_registry:register_name/2` and `redwall_registry:unregister_name/1`
  call the monitor of the node of the pid. The monitor runs the transaction
  and monitors the process. When the process ends, the monitor removes the
  names of the process in a transaction, if a name still belongs to that
  process.
- **Stopped node.** A node that stops sends no registration of its session to
  the ClusterController. The ClusterController ends the session after
  `grace_ms` (default 10,000) and clears the names of the node in one
  transaction.
- **Lost connection.** The lease of a worker ends `timeout_ms` (default
  5,000) after the last registration that the ClusterController answered.
  [redwall_registry_lease](src/redwall_registry_lease.erl) then kills every
  registered process of the node. `timeout_ms` is below `grace_ms`, so the
  processes of a node that is cut off from the ClusterController are stopped
  before another process can get their names. A lost connection between two
  nodes that both reach the ClusterController ends no session and removes no
  name.
- **Two processes for each node.** A transaction waits while the redwall
  cluster has no epoch, and the monitor waits with it.
  `redwall_registry_lease` runs no transaction, so it handles the end of a
  lease at once.
- **Supervisor and table.**
  [redwall_registry_sup](src/redwall_registry_sup.erl) starts
  `redwall_registry_lease` and `redwall_registry_monitor`, and starts each
  again when it ends (`one_for_one`, at most 10 restarts in 1 second). The
  supervisor owns the public ETS table `redwall_registry_sup`. The table has
  one row `{Pid, SessionId, Names}` for each registered process of the node.
  The monitor writes a name to the row before the transaction that registers
  the name.
- **Start of a monitor.** A monitor that starts monitors the processes of the
  table, and needs no transaction for that. It then reads the names of the
  held session from the database and monitors each process. A process that
  ended while no monitor ran gives a `DOWN` message at once, and the monitor
  removes its names.
- **Start of `redwall_registry_lease`.** When `redwall_registry_lease`
  subscribes to the session, it kills every process of the table that is
  registered in a session other than the held session. This covers an event
  of the session that arrived while `redwall_registry_lease` did not run.
- **Cluster.** The application environment key `cluster` of
  `redwall_registry` names the redwall cluster. The default is
  `redwall_registry`.

## Verification

Run the commands in the root directory of the repository.

| Level | What it checks | Command | Time |
|---|---|---|---|
| Unit tests | The functions of `redwall_registry` on a redwall cluster of one node. 4 tests | `make layers` | 1 second |
| Simulation | redwall_registry, redwall and peace on three simulated nodes, under the scheduler and the simulated network of [eta](https://github.com/jessestimpson/eta). 10 tests | `make registry-dst` | 29 seconds with 8 Erlang nodes |

The simulation harness is
[dst/redwall_registry_dst.erl](dst/redwall_registry_dst.erl). A run has 60
operations: registrations, lookups, calls of `unregister_name/1`, stops of
registered processes, kills and restarts of one node, and partitions. With
the config `crashes => true`, a run also kills `redwall_registry_monitor` or
`redwall_registry_lease` on a node. The sessions of the simulation have a
`timeout_ms` of 2,000 and a `grace_ms` of 3,000, so that a session ends
during a partition of a run.

The harness checks these invariants:

| Invariant | When | Property |
|---|---|---|
| `unique` | After every step, and at the end of every run | No two live processes got `yes` for one name, unless a call of `unregister_name/1` can have removed the name between the two registrations |
| `whereis_known` | After every step | `whereis_name/1` returns only a pid that a client registered with that name |
| `final` | At the end of a run | `unique` holds. On every node that runs, each name of a live process that got `yes` and was not unregistered has that process. Every other name has no process or a live process |

The tests of the simulation suite, with the results of one run on 2026-12-24:

| Test | Seeds | Result |
|---|---|---|
| A seed gives the same trace each time, and the trace replays | 5 | Passed |
| Runs without faults | 20 | Passed. 260 registrations returned `yes`, 257 returned `no`, 2 ended with an error, and 207 processes were stopped |
| Runs with kills of one node, restarts and partitions | 40 | Passed. 92 kills, 92 restarts, 102 partitions, and 274 registrations that returned `yes` |
| Runs that end with the killed node stopped | 20 | Passed. 59 kills, and 170 registrations that returned `yes` |
| Runs in which the lease of a node with registered processes ends | 13 | Passed. 29 kills, 40 partitions, and 119 registrations that returned `yes` |
| Runs with faults and kills of `redwall_registry_monitor` and `redwall_registry_lease` | 40 | Passed. 353 kills of the two processes, 72 kills of a node, 90 partitions, and 246 registrations that returned `yes` |
| Planted defect: a registration reads and writes in two transactions | 20 | The harness reported `unique` |
| Planted defect: a registration without the monitor | 5 | The harness reported `final` |

Two changes of the source were checked by hand on 2026-12-24. The changes are
not in the repository:

| Source | Runs | Seeds | Runs that passed | Runs that reported `unique` | Runs that reported `final` |
|---|---|---|---|---|---|
| No change | Kills of one node, restarts and partitions | 1 to 360 | 360 | 0 | 0 |
| `redwall_registry_lease` kills no process | Kills of one node, restarts and partitions | 1 to 360 | 344 | 4 | 12 |
| `redwall_registry_monitor` does not monitor the processes of the table when it starts | The same, with `crashes => true` | 1 to 40 | 27 | 0 | 13 |

The test "Runs in which the lease of a node with registered processes ends"
has 13 of the 16 seeds that failed without the kill. The other 3 are among
the seeds 1 to 40 of the runs with kills, restarts and partitions.

An earlier check, with earlier versions of redwall, peace and eta, removed
only the kill at the subscription of `redwall_registry_lease`. No run of 800
seeds failed, so the simulation does not show that this kill is necessary.

## Limitations

- The guarantee of one live process for each name depends on the lease of
  redwall: `grace_ms` on the clock of the ClusterController must be longer
  than `timeout_ms` on the clock of the worker. A node that is suspended does
  not kill its registered processes in time. The simulation has one virtual
  clock for every node.
- A node that is cut off from the ClusterController for `timeout_ms` kills
  its registered processes, also when the connection returns before the
  session ends.
- `register_name/2` returns `no` while the worker of the node of the pid
  holds no session, for example in the first seconds after the start of the
  node.
- The names of a node that stops stay in the database for `grace_ms`.
  `whereis_name/1` returns the pid of a process that has ended during that
  time, and `register_name/2` returns `no` for these names.
- A worker of redwall that starts again has a new session.
  `redwall_registry_lease` kills the registered processes of the node when
  the worker stops.
- The index key of a name stays in the database after the end of a session,
  until a process registers the name again.
- The table of the registered processes ends with `redwall_registry_sup`. A
  `redwall_registry_sup` that starts again while the lease of its node does
  not last does not kill the processes that the earlier
  `redwall_registry_sup` registered. `redwall_registry_sup` ends after more
  than 10 restarts of its children in 1 second.
- The table `redwall_registry_sup` is public. A process of the node that
  writes to the table can break the registry of the node.
- A node that calls a function of redwall_registry must run a worker of the
  redwall cluster. `register_name/2` also requires a `redwall_registry_sup`
  supervisor on the node of the pid.
- A function does not return while the redwall cluster has no epoch, for
  example while a majority of the coordinators is not reachable.
  `register_name/2` and `unregister_name/1` exit if the node of the pid is
  not reachable.
- One monitor runs the transactions of its node one at a time: the
  registrations and the removals.
- redwall keeps the database in memory. A cluster that loses the LogServers
  of two nodes loses every name, and the processes stay alive. [The
  limitations of redwall](../../docs/limitations.md) apply to
  redwall_registry.
- redwall_registry has no function that lists the names, and no groups of
  processes.
- The simulation kills one node only in a run, because of the limitation of
  the LogServers.

## Requirements

- Erlang/OTP 28 and rebar3.
- eta, for the simulation only. The `dst` profile of the repository downloads
  it.

## Source layout

| Path | Contents |
|---|---|
| `src/redwall_registry.erl` | The functions of the registry |
| `src/redwall_registry_db.erl` | The transactions on the names |
| `src/redwall_registry_sup.erl` | The supervisor of a node, and the owner of the table of registered processes |
| `src/redwall_registry_monitor.erl` | The monitor of a node |
| `src/redwall_registry_lease.erl` | The process that kills the registered processes of a node at the end of a lease |
| `test/` | The unit tests |
| `dst/` | The simulation: the eta harness, its clients and the suite |
