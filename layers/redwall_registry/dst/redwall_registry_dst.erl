%% The eta harness for redwall_registry. The harness starts a redwall
%% cluster and the supervisor of redwall_registry on three simulated nodes,
%% runs clients that call the functions of `redwall_registry' on every node,
%% injects faults, and checks invariants after every step.
%%
%% Operations:
%%   boot            - the first operation. It starts the three nodes and the
%%                     process that forms the coordinators.
%%   {register, _}   - starts a process on one node, and a client on any node
%%                     that registers the process with one of 4 names.
%%   {whereis, _}    - a client looks up a name.
%%   {unregister, _} - a client unregisters a name.
%%   {stop, _}       - a client tells a live process that got `yes' to end.
%%   kill            - kills the node `victim' of the run.
%%   restart         - starts the killed node again.
%%   {crash, _}      - kills `redwall_registry_monitor' or
%%                     `redwall_registry_lease' on one node.
%%                     `redwall_registry_sup' starts the process again. Only
%%                     with the config `crashes => true'.
%%   {partition, _}  - cuts the connection between two nodes.
%%   heal            - removes every cut.
%%
%% After the last operation, the harness removes every cut, starts the
%% killed node, and starts a client on each node that reads every name
%% until the end of the run. With the config `restart_at_end => false', the
%% harness kills the node `victim' instead, and the node stays stopped.
%% The node runs at the end also with that config if the coordinators have
%% not formed their cluster before the last operation, because
%% `peace:form_cluster/3' needs an answer from every coordinator. A partition
%% can prevent the formation until the last operation.
%%
%% Invariants after every step:
%%   unique        - no two live processes got `yes' for one name, unless a
%%                   call of `unregister_name/1' can have removed the name
%%                   between the two registrations.
%%                   `redwall_registry_lease' kills the processes of a node
%%                   that is cut off before another process can get their
%%                   names.
%%   whereis_known - `whereis_name/1' returns only a pid that a client
%%                   registered with that name.
%%
%% Invariant at the end of a run:
%%   final - `unique' holds. On every node that runs, each name of a live
%%           process that got `yes' and was not unregistered has that
%%           process, and every other name has no process or a live
%%           process.
%%
%% A run kills one node only. A StorageServer of redwall keeps its data
%% in memory, and a cluster that loses every member of an epoch loses the
%% database. A partition can cause an epoch whose only member is on the node
%% `victim'. If that node then stays stopped, the cluster has no epoch. This is
%% outside assumption A4 of VERIFIED.md. The victim therefore runs at the end
%% also with `restart_at_end => false', unless a member of the current epoch
%% runs on another node. See `can_lose_victim/1'.
%%
%% A kill during the run does not have this condition. redwall resets the
%% database if the victim had the only member and starts again. The sessions
%% and the names of the time before the reset have then ended. The invariants
%% hold also in such a run. The statistic `resets' counts these runs.
%%
%% The config key `mode' selects a planted defect of
%% `redwall_registry_dst_client:register/5'. The config key `stops' turns the
%% operation `stop' off.
-module(redwall_registry_dst).

-behaviour(eta_harness).

-export([opts/2]).
-export([init/2, processes/1, generate/2, execute/2, check/1, check_final/2, settle_done/1, terminate/1]).
-export([stats/0, reset_stats/0]).

-define(NODES, [n1, n2, n3]).
-define(NAMES, [a, b, c, d]).
-define(LAST_OP, 60).
-define(STATS, redwall_registry_dst_stats).

%% The servers of peace send heartbeats, so a run has many steps for each
%% millisecond of the virtual clock. `op_p' is low for that reason. The
%% network delays messages and loses none, as Erlang distribution does on a
%% connection that stays up.
opts(Seed, Config) ->
    #{
        seed => Seed,
        config => Config,
        max_ops => ?LAST_OP,
        max_steps => 600000,
        settle_steps => 60000,
        op_p => 0.004,
        quiet_p => 0.97,
        preload => [redwall_registry, redwall, redwall_peace, peace],
        disk => true,
        net => #{policy => #{drop_p => 0.0, delay_p => 0.2, max_delay => 5}}
    }.

init(Seed, Config) ->
    {module, _} = code:ensure_loaded(redwall_registry_dst_client),
    Tab = ets:new(redwall_registry_dst, [public, ordered_set]),
    ok = clear_dir(disk_dir()),
    ok = eta_net:place(n1, []),
    ok = eta_net:place(n2, []),
    ok = eta_net:place(n3, []),
    true = connect(n1, n2),
    true = connect(n1, n3),
    true = connect(n2, n3),
    {ok, #{
        tab => Tab,
        mode => maps:get(mode, Config, correct),
        faults => maps:get(faults, Config, true),
        stops => maps:get(stops, Config, true),
        crashes => maps:get(crashes, Config, false),
        restart_at_end => maps:get(restart_at_end, Config, true),
        victim => pick(Seed, ?NODES),
        ops => [],
        op_number => 0
    }}.

connect(NodeA, NodeB) ->
    eta_net:with_node(NodeA, fun() -> eta_net:connect_node(NodeB) end).

processes(#{ops := Ops}) ->
    [Pid || Pid <- Ops, is_process_alive(Pid)].

generate(#{op_number := 0}, Rand) ->
    {boot, Rand};
generate(#{faults := Faults, crashes := Crashes}, Rand) ->
    {Roll, RandAfterRoll} = rand:uniform_s(Rand),
    {Pick, RandAfterPick} = rand:uniform_s(100000, RandAfterRoll),
    {crash_or_operation(Crashes, Faults, Roll, Pick), RandAfterPick}.

crash_or_operation(true, _Faults, Roll, Pick) when Roll < 0.15 ->
    {crash, Pick};
crash_or_operation(true, Faults, Roll, Pick) ->
    operation(Faults, (Roll - 0.15) / 0.85, Pick);
crash_or_operation(false, Faults, Roll, Pick) ->
    operation(Faults, Roll, Pick).

operation(false, Roll, Pick) ->
    client_operation(Roll, Pick);
operation(true, Roll, Pick) when Roll < 0.80 ->
    client_operation(Roll / 0.80, Pick);
operation(true, Roll, _Pick) when Roll < 0.86 ->
    kill;
operation(true, Roll, _Pick) when Roll < 0.93 ->
    restart;
operation(true, Roll, Pick) when Roll < 0.98 ->
    {partition, Pick};
operation(true, _Roll, _Pick) ->
    heal.

client_operation(Roll, Pick) when Roll < 0.45 ->
    {register, Pick};
client_operation(Roll, Pick) when Roll < 0.65 ->
    {whereis, Pick};
client_operation(Roll, Pick) when Roll < 0.75 ->
    {unregister, Pick};
client_operation(_Roll, Pick) ->
    {stop, Pick}.

execute(Op, State = #{op_number := PreviousOpNumber}) ->
    OpNumber = PreviousOpNumber + 1,
    Executed = execute(Op, OpNumber, State#{op_number := OpNumber}),
    repair_after_last_op(OpNumber, Executed).

execute(boot, _OpNumber, State = #{tab := Tab, victim := Victim}) ->
    Coordinators = coordinators(),
    Started = start_nodes(?NODES, State),
    [Survivor | _OtherSurvivor] = ?NODES -- [Victim],
    spawn_op(Survivor, fun() -> redwall_registry_dst_client:form(Tab, Coordinators) end, Started);
execute({register, Pick}, OpNumber, State = #{tab := Tab, mode := Mode, ops := Ops}) ->
    Running = running_nodes(State),
    Name = pick(Pick div 49, ?NAMES),
    Holder = eta_run:spawn_op(fun() -> redwall_registry_dst_client:holder() end),
    ok = eta_net:place(pick(Pick, Running), [Holder]),
    WithHolder = State#{ops := Ops ++ [Holder]},
    spawn_op(pick(Pick div 7, Running), fun() -> redwall_registry_dst_client:register(Tab, OpNumber, Name, Holder, Mode) end, WithHolder);
execute({whereis, Pick}, OpNumber, State = #{tab := Tab}) ->
    Name = pick(Pick div 7, ?NAMES),
    spawn_op(pick(Pick, running_nodes(State)), fun() -> redwall_registry_dst_client:whereis(Tab, OpNumber, Name) end, State);
execute({unregister, Pick}, OpNumber, State = #{tab := Tab}) ->
    Name = pick(Pick div 7, ?NAMES),
    spawn_op(pick(Pick, running_nodes(State)), fun() -> redwall_registry_dst_client:unregister(Tab, OpNumber, Name) end, State);
execute({stop, Pick}, _OpNumber, State = #{tab := Tab, stops := true}) ->
    stop_holder(Pick, live_holders(Tab), State);
execute({stop, _Pick}, _OpNumber, State) ->
    State;
execute(kill, _OpNumber, State) ->
    kill_victim(State);
execute(restart, _OpNumber, State) ->
    restart_victim(State);
execute({crash, Pick}, _OpNumber, State = #{tab := Tab}) ->
    Name = pick(Pick div 7, [redwall_registry_monitor, redwall_registry_lease]),
    spawn_op(pick(Pick, running_nodes(State)), fun() -> redwall_registry_dst_client:kill_registered(Tab, Name) end, State);
execute({partition, Pick}, _OpNumber, State) ->
    NodeA = pick(Pick, ?NODES),
    NodeB = pick(Pick div 7, lists:delete(NodeA, ?NODES)),
    ok = eta_net:partition(NodeA, NodeB),
    ok = bump(partitions),
    State;
execute(heal, _OpNumber, State) ->
    ok = eta_net:heal_all(),
    State.

repair_after_last_op(?LAST_OP, State = #{tab := Tab}) ->
    ok = eta_net:heal_all(),
    ok = eta_net:set_policy((eta_net:policy())#{drop_p => 0.0}),
    Repaired = restart_or_kill_victim(State),
    true = ets:insert(Tab, {repaired, ets:update_counter(Tab, stamp, 1, {stamp, 0})}),
    start_final_clients(running_nodes(Repaired), Repaired);
repair_after_last_op(_OpNumber, State) ->
    State.

stop_holder(_Pick, [], State) ->
    State;
stop_holder(Pick, Holders = [_ | _], State) ->
    #{pid := Holder} = pick(Pick div 7, Holders),
    ok = bump(stops),
    spawn_op(pick(Pick, running_nodes(State)), fun() -> redwall_registry_dst_client:stop(Holder) end, State).

restart_or_kill_victim(State = #{restart_at_end := true}) ->
    restart_victim(State);
restart_or_kill_victim(State = #{restart_at_end := false, tab := Tab}) ->
    case {ets:member(Tab, cluster_formed), can_lose_victim(State)} of
        {true, true} ->
            kill_victim(State);
        {true, false} ->
            ok = bump(only_member),
            restart_victim(State);
        {false, _} ->
            ok = bump(not_formed),
            restart_victim(State)
    end.

%% Whether the cluster keeps its data when the node `victim' stays stopped. A
%% member of the current epoch runs on another node. If the StorageServer of
%% the victim has joined a later epoch, a StorageServer of another node has
%% also joined that epoch, because the recovery can write that epoch after the
%% kill. `redwall_dst:may_kill/3' has the same two conditions.
%%
%% The reads send no message to a process of the cluster.
can_lose_victim(#{victim := Victim}) ->
    Others = lists:delete(Victim, ?NODES),
    #{epoch := Epoch, members := Members} = current_epoch(),
    Joined = joined_epoch(Victim),
    HasMember = Epoch =:= 0 orelse lists:any(fun(Member) -> is_process_alive(Member) andalso eta_net:node_of(Member) =/= Victim end, Members),
    HasMember andalso (Joined =< Epoch orelse lists:any(fun(Node) -> joined_epoch(Node) =:= Joined end, Others)).

%% The latest epoch of the coordinated state that a coordinator has applied.
%% The epoch is 0 before the first epoch.
current_epoch() ->
    ByEpoch = lists:sort([{Epoch, Members} || #{current := #{epoch := Epoch, members := Members}} <- coordinated_states()]),
    case ByEpoch of
        [] ->
            #{epoch => 0, members => []};
        [_ | _] ->
            {Epoch, Members} = lists:last(ByEpoch),
            #{epoch => Epoch, members => Members}
    end.

%% The coordinated state of each coordinator that runs.
coordinated_states() ->
    [
        peace_core:machine_state(Core)
     || Node <- ?NODES,
        #{core := Core} <- [observed(Node, redwall_registry_dst_coordinator)]
    ].

%% Whether redwall has reset the database in the run.
was_reset() ->
    lists:any(fun(#{generation := Generation}) -> Generation > 0; (_NoCluster) -> false end, coordinated_states()).

%% The last epoch that the StorageServer of the node has joined, or 0.
joined_epoch(Node) ->
    case observed(Node, redwall_cluster:storage(redwall_registry)) of
        #{joined := Epoch} when is_integer(Epoch) -> Epoch;
        _NotJoined -> 0
    end.

%% The state that the process with the registered name on the node publishes,
%% or `undefined'.
observed(Node, Name) ->
    case eta_net:with_node(Node, fun() -> redwall_registry_dst_client:registered(Name) end) of
        undefined -> undefined;
        Pid -> eta_observe:read(Pid)
    end.

kill_victim(State = #{tab := Tab, victim := Victim}) ->
    case ets:member(Tab, down) of
        true ->
            State;
        false ->
            true = ets:insert(Tab, {down, Victim}),
            true = ets:delete(Tab, {started, Victim}),
            ok = bump(kills),
            ok = eta_net:kill_node(Victim),
            State
    end.

restart_victim(State = #{tab := Tab, victim := Victim}) ->
    case ets:member(Tab, down) of
        true ->
            true = ets:delete(Tab, down),
            ok = bump(restarts),
            start_nodes([Victim], State);
        false ->
            State
    end.

start_nodes([], State) ->
    State;
start_nodes([Node | Rest], State = #{tab := Tab}) ->
    Coordinators = coordinators(),
    Dir = disk_dir(),
    start_nodes(Rest, spawn_op(Node, fun() -> redwall_registry_dst_client:node(Tab, Coordinators, Dir) end, State)).

start_final_clients([], State) ->
    State;
start_final_clients([Node | Rest], State = #{tab := Tab}) ->
    start_final_clients(Rest, spawn_op(Node, fun() -> redwall_registry_dst_client:final(Tab, ?NAMES) end, State)).

coordinators() ->
    [{redwall_registry_dst_coordinator, Node} || Node <- ?NODES].

running_nodes(#{tab := Tab, victim := Victim}) ->
    case ets:member(Tab, down) of
        true ->
            lists:delete(Victim, ?NODES);
        false ->
            ?NODES
    end.

spawn_op(Node, Fun, State = #{ops := Ops}) ->
    Pid = eta_run:spawn_op(Fun),
    ok = eta_net:place(Node, [Pid]),
    State#{ops := Ops ++ [Pid]}.

pick(Number, List) ->
    lists:nth(Number rem length(List) + 1, List).

%% The rows of the table change only with a new stamp, so the harness
%% examines them again only after a new stamp.
check(State = #{tab := Tab}) ->
    Stamp = ets:lookup(Tab, stamp),
    case ets:lookup(Tab, checked) of
        [{checked, Stamp}] ->
            ok;
        _OlderStamp ->
            true = ets:insert(Tab, {checked, Stamp}),
            check_rows(State)
    end.

check_rows(#{tab := Tab}) ->
    case unique(Tab) of
        ok ->
            unknown_found(Tab, ets:match(Tab, {{found, '_'}, '$1', '$2'}));
        Violation ->
            Violation
    end.

unique(Tab) ->
    case two_holders(live_holders(Tab), unregistered(Tab)) of
        none ->
            ok;
        {First, Second} ->
            violation(unique, #{first => First, second => Second, unregistered => unregistered(Tab)})
    end.

%% The rows of the registrations that returned `yes' for a process that is
%% alive, in the order of their starts.
live_holders(Tab) ->
    Rows = [Row || [Row = #{result := yes, pid := Pid}] <- ets:match(Tab, {{registered, '_'}, '$1'}), is_process_alive(Pid)],
    lists:sort(fun(#{start := StartA}, #{start := StartB}) -> StartA =< StartB end, Rows).

unregistered(Tab) ->
    [Row || [Row] <- ets:match(Tab, {{unregistered, '_'}, '$1'})].

two_holders([], _Unregistered) ->
    none;
two_holders([First | Later], Unregistered) ->
    case later_holder_of_name(First, Later, Unregistered) of
        none ->
            two_holders(Later, Unregistered);
        Second ->
            {First, Second}
    end.

later_holder_of_name(_First, [], _Unregistered) ->
    none;
later_holder_of_name(First = #{name := Name, pid := Pid}, [Second | Rest], Unregistered) ->
    SameName = maps:get(name, Second) =:= Name andalso maps:get(pid, Second) =/= Pid,
    case SameName andalso not unregistered_between(First, Second, Unregistered) of
        true ->
            Second;
        false ->
            later_holder_of_name(First, Rest, Unregistered)
    end.

%% Whether a call of `unregister_name/1' can have removed the name between
%% the commits of the two registrations. `First' started first, and either
%% of the two can have committed first. A call without an end can remove the
%% name at any time after its start.
unregistered_between(_First, _Second, []) ->
    false;
unregistered_between(First = #{name := Name, start := FirstStart, 'end' := FirstEnd}, Second = #{'end' := SecondEnd}, [Call | Rest]) ->
    #{name := CallName, start := CallStart, 'end' := CallEnd} = Call,
    Removes = CallName =:= Name andalso CallStart < max(FirstEnd, SecondEnd) andalso (CallEnd =:= undefined orelse CallEnd > FirstStart),
    Removes orelse unregistered_between(First, Second, Rest).

unknown_found(_Tab, []) ->
    ok;
unknown_found(Tab, [[Name, Pid] | Rest]) when is_pid(Pid) ->
    case ets:match_object(Tab, {{attempt, '_'}, Name, Pid}) of
        [] ->
            violation(whereis_known, #{name => Name, pid => Pid});
        [_Attempt | _OtherAttempts] ->
            unknown_found(Tab, Rest)
    end;
unknown_found(Tab, [[_Name, _NoPid] | Rest]) ->
    unknown_found(Tab, Rest).

check_final(_Settled, State) ->
    final(State).

settle_done(State) ->
    final(State) =:= ok.

final(State = #{tab := Tab}) ->
    case unique(Tab) of
        ok ->
            final_reads(running_nodes(State), Tab);
        {violation, Detail} ->
            violation(final, Detail)
    end.

final_reads([], _Tab) ->
    ok;
final_reads([Node | Rest], Tab) ->
    [{repaired, Repaired}] = ets:lookup(Tab, repaired),
    case ets:lookup(Tab, {final, Node}) of
        [{_Key, Start, Found}] when Start > Repaired, is_list(Found) ->
            case wrong_name(Found, expected_names(Tab)) of
                none ->
                    final_reads(Rest, Tab);
                Wrong ->
                    violation(final, Wrong#{node => Node})
            end;
        NoRead ->
            violation(final, #{node => Node, no_read => NoRead})
    end.

%% The names that must have a process at the end of a run: the names of the
%% live processes that got `yes', except the names that a call of
%% `unregister_name/1' can have removed.
expected_names(Tab) ->
    Unregistered = unregistered(Tab),
    maps:from_list([{Name, Pid} || Holder = #{name := Name, pid := Pid} <- live_holders(Tab), not unregistered_after(Holder, Unregistered)]).

unregistered_after(_Holder, []) ->
    false;
unregistered_after(Holder = #{name := Name, start := HolderStart}, [#{name := CallName, 'end' := CallEnd} | Rest]) ->
    Removes = CallName =:= Name andalso (CallEnd =:= undefined orelse CallEnd > HolderStart),
    Removes orelse unregistered_after(Holder, Rest).

wrong_name([], _Expected) ->
    none;
wrong_name([{Name, Pid} | Rest], Expected) ->
    case is_right_pid(Pid, maps:get(Name, Expected, unknown)) of
        true ->
            wrong_name(Rest, Expected);
        false ->
            #{name => Name, found => Pid, expected => maps:get(Name, Expected, unknown)}
    end.

is_right_pid(undefined, unknown) ->
    true;
is_right_pid(Pid, unknown) ->
    is_process_alive(Pid);
is_right_pid(Pid, ExpectedPid) ->
    Pid =:= ExpectedPid.

%% Every violation has a `property' key. `eta_shrink' compares two failures
%% by this key.
violation(Property, Detail) ->
    {violation, Detail#{property => Property}}.

terminate(#{tab := Tab, ops := Ops}) ->
    ok = count_results(ets:match(Tab, {{registered, '_'}, '$1'})),
    ok = bump(crashes, ets:lookup(Tab, crashes)),
    ok = bump(runs),
    ok = bump(resets, [{resets, 1} || was_reset()]),
    ok = eta_net:kill_node(n1),
    ok = eta_net:kill_node(n2),
    ok = eta_net:kill_node(n3),
    ok = kill_and_wait([Pid || Pid <- Ops, is_process_alive(Pid)]),
    ok = clear_dir(disk_dir()),
    true = ets:delete(Tab),
    ok.

count_results([]) ->
    ok;
count_results([[#{result := yes}] | Rest]) ->
    ok = bump(registered),
    count_results(Rest);
count_results([[#{result := no}] | Rest]) ->
    ok = bump(refused),
    count_results(Rest);
count_results([[#{result := {error, _Reason}}] | Rest]) ->
    ok = bump(failed),
    count_results(Rest).

kill_and_wait([]) ->
    ok;
kill_and_wait([Pid | Rest]) ->
    Ref = erlang:monitor(process, Pid),
    true = exit(Pid, kill),
    receive
        {'DOWN', Ref, process, Pid, _Reason} ->
            kill_and_wait(Rest)
    end.

%% The counts of the runs since `reset_stats/0'. The suite asserts on them,
%% so that a test does not pass with runs that did nothing.
stats() ->
    maps:from_list(ets:tab2list(?STATS)).

reset_stats() ->
    _ = ets:whereis(?STATS) =/= undefined andalso ets:delete(?STATS),
    ?STATS = ets:new(?STATS, [named_table, public]),
    ok.

bump(_Key, []) ->
    ok;
bump(_Key, [{_Row, 0}]) ->
    ok;
bump(Key, [{Row, Count}]) ->
    ok = bump(Key),
    bump(Key, [{Row, Count - 1}]).

bump(Key) ->
    case ets:whereis(?STATS) of
        undefined ->
            ok;
        _Table ->
            _ = ets:update_counter(?STATS, Key, 1, {Key, 0}),
            ok
    end.

%% The directory of the coordinators. Every run uses the same directory, so
%% that the names of the files are the same in every run. The harness
%% empties the directory before and after each run. `dst/run.sh' gives each
%% test a directory of its own.
disk_dir() ->
    filename:absname(os:getenv("REDWALL_DST_DISK_DIR", "_build/redwall_registry_dst_disk")).

%% Uses `prim_file', because the file server is a process that the
%% scheduler of eta does not control.
clear_dir(Dir) ->
    case prim_file:list_dir(Dir) of
        {ok, FileNames} ->
            clear_files(Dir, FileNames);
        {error, enoent} ->
            ok
    end.

clear_files(_Dir, []) ->
    ok;
clear_files(Dir, [FileName | Rest]) ->
    Path = filename:join(Dir, FileName),
    case prim_file:delete(Path) of
        ok ->
            clear_files(Dir, Rest);
        {error, _IsDirectory} ->
            ok = clear_dir(Path),
            ok = prim_file:del_dir(Path),
            clear_files(Dir, Rest)
    end.
