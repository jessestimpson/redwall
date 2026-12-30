%% The processes that the harness `redwall_registry_dst' starts on the
%% simulated nodes: the redwall cluster and the supervisor of
%% redwall_registry of a node, the process that forms the coordinators, the
%% processes that get a name, and the clients that call the functions of
%% `redwall_registry'.
%%
%% A client writes what it called and what it got to the table of the run.
%% Each row has a stamp from one counter, so the harness knows which call
%% ended before another call started.
-module(redwall_registry_dst_client).

-include_lib("redwall/include/redwall_eta.hrl").

-export([node/3, form/2, holder/0, stop/1, kill_registered/2, registered/1]).
-export([register/5, unregister/3, whereis/3, final/2]).

%% Starts the supervisor of the redwall application, the cluster
%% `redwall_registry' and the supervisor of redwall_registry on the node of
%% the caller, and waits. An application cannot start in a run of eta, so
%% this process takes the place of the redwall application and of the
%% application that uses redwall_registry. The times of the sessions are
%% shorter than the defaults, so that a session ends during a partition of a
%% run.
node(Tab, Coordinators, Dir) ->
    ?ETA_LABEL(redwall_registry_node),
    {ok, _RedwallSup} = redwall_sup:start_link(),
    {ok, _Cluster} = redwall:start_cluster(redwall_registry, #{
        coordinators => redwall_peace:coordinators(Coordinators),
        coordinator => #{id => {redwall_registry_dst_coordinator, node()}, dir => Dir},
        worker => #{candidate => #{min_workers => 2}},
        storage => #{},
        sessions => #{timeout_ms => 2000, grace_ms => 3000}
    }),
    {ok, _Supervisor} = redwall_registry_sup:start_link(),
    true = ets:insert(Tab, {{started, node()}, true}),
    receive
        stop ->
            ok
    end.

%% Forms the cluster of the coordinators. The function tries again until
%% every coordinator has the configuration, and then records the row
%% `cluster_formed' in the table of the run.
form(Tab, Coordinators) ->
    ?ETA_LABEL(redwall_registry_former),
    case redwall_peace:form(Coordinators, 1000) of
        ok ->
            true = ets:insert(Tab, {cluster_formed, true}),
            ok;
        {error, _Reason} ->
            ok = timer:sleep(100),
            form(Tab, Coordinators)
    end.

holder() ->
    ?ETA_LABEL(redwall_registry_holder),
    receive
        stop ->
            ok
    end.

stop(Holder) ->
    Holder ! stop,
    ok.

%% The process with the registered name `Name' on the simulated node of the
%% caller, or `undefined'. The harness is not compiled with the parse transform
%% of eta, so it uses this function in the place of `erlang:whereis/1'.
registered(Name) ->
    whereis(Name).

%% Kills `redwall_registry_monitor' or `redwall_registry_lease' on the node
%% of the caller.
kill_registered(Tab, Name) ->
    case whereis(Name) of
        undefined ->
            ok;
        Pid ->
            _ = ets:update_counter(Tab, crashes, 1, {crashes, 0}),
            true = exit(Pid, kill),
            ok
    end.

register(Tab, OpNumber, Name, Holder, Mode) ->
    true = ets:insert(Tab, {{attempt, OpNumber}, Name, Holder}),
    Start = stamp(Tab),
    Result = result_of(fun() -> register_in_mode(Mode, Name, Holder) end),
    Row = #{name => Name, pid => Holder, start => Start, 'end' => stamp(Tab), result => Result},
    true = ets:insert(Tab, {{registered, OpNumber}, Row}),
    ok.

%% A planted defect: the read and the write are two transactions.
register_in_mode(split_register, Name, Holder) ->
    Db = redwall_registry_db:open(),
    {held, Id} = redwall_session:state(redwall_registry_db:cluster()),
    case redwall_registry_db:whereis_name(Db, Name) of
        undefined ->
            ok = redwall:transactional(Db, fun(Tx) ->
                redwall_session:set_owned(Tx, Id, [redwall_registry, Name], Holder)
            end),
            yes;
        _Registered ->
            no
    end;
%% A planted defect: no monitor learns of the registration.
register_in_mode(unmonitored, Name, Holder) ->
    {held, Id} = redwall_session:state(redwall_registry_db:cluster()),
    redwall_registry_db:register_name(redwall_registry_db:open(), Id, Name, Holder);
register_in_mode(_Correct, Name, Holder) ->
    redwall_registry:register_name(Name, Holder).

unregister(Tab, OpNumber, Name) ->
    Row = #{name => Name, start => stamp(Tab), 'end' => undefined},
    true = ets:insert(Tab, {{unregistered, OpNumber}, Row}),
    case result_of(fun() -> redwall_registry:unregister_name(Name) end) of
        ok ->
            true = ets:insert(Tab, {{unregistered, OpNumber}, Row#{'end' := stamp(Tab)}}),
            ok;
        {error, _Reason} ->
            ok
    end.

whereis(Tab, OpNumber, Name) ->
    Result = result_of(fun() -> redwall_registry:whereis_name(Name) end),
    true = ets:insert(Tab, {{found, OpNumber}, Name, Result}),
    ok.

%% Reads every name on the node of the caller, again and again, until the
%% end of the run. The harness ends the run when the reads of the three
%% nodes are correct.
final(Tab, Names) ->
    case ets:member(Tab, {started, node()}) of
        true ->
            Start = stamp(Tab),
            Found = result_of(fun() -> [{Name, redwall_registry:whereis_name(Name)} || Name <- Names] end),
            true = ets:insert(Tab, {{final, node()}, Start, Found});
        false ->
            true
    end,
    ok = timer:sleep(200),
    final(Tab, Names).

result_of(Call) ->
    try
        Call()
    catch
        Class:Reason ->
            {error, {Class, Reason}}
    end.

stamp(Tab) ->
    ets:update_counter(Tab, stamp, 1, {stamp, 0}).
