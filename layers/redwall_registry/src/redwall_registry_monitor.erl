%% Registers the processes of a node, and removes the names of a process
%% that ends.
%%
%% Each node runs one monitor, as a child of `redwall_registry_sup'.
%%
%% The names of the processes of a node are owned keys of the session of the
%% worker of the node (`redwall_session'). redwall clears the keys after the
%% session ends, so no monitor watches another node.
%%
%% A monitor does three jobs:
%%   - It registers and unregisters the processes of its node, and monitors
%%     each registered process. When the process ends, the monitor removes
%%     its names.
%%   - It writes each registered process, with the session and the names of
%%     the process, to the table `redwall_registry_sup'. The monitor writes
%%     a name to the table before the transaction that registers the name.
%%     `redwall_registry_lease' kills the processes of the table when the
%%     lease of their session ends.
%%   - When the monitor starts, it monitors the processes of the table. It
%%     then reads the names of the session of the node from the database
%%     and monitors their processes. This removes the names of the
%%     processes that ended while no monitor ran.
%%
%% A transaction waits while the redwall cluster has no epoch, and the
%% monitor waits with it. `redwall_registry_lease' is another process for
%% that reason.
-module(redwall_registry_monitor).

-include_lib("redwall/include/redwall_eta.hrl").

-behaviour(gen_server).

-export([start_link/0, register_name/2, unregister_name/2]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2]).

-define(TABLE, redwall_registry_sup).

-record(state, {
    db :: redwall:database(),
    monitors = #{} :: #{pid() => reference()}
}).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% The calls have no time limit, because a transaction waits while the
%% redwall cluster has no epoch.
-spec register_name(term(), pid()) -> yes | no.
register_name(Name, Pid) ->
    gen_server:call({?MODULE, node(Pid)}, {register_name, Name, Pid}, infinity).

-spec unregister_name(term(), pid()) -> ok.
unregister_name(Name, Pid) ->
    gen_server:call({?MODULE, node(Pid)}, {unregister_name, Name, Pid}, infinity).

init([]) ->
    {ok, #state{db = redwall_registry_db:open()}, {continue, monitor_registered}}.

%% The rows of the table need no transaction, so the monitor has them also
%% while the node is cut off from the redwall cluster. The lease of a
%% session can last again after it has ended, so the monitor also reads the
%% names of a session whose lease has ended.
handle_continue(monitor_registered, State = #state{db = Db}) ->
    Monitored = monitor_rows(ets:tab2list(?TABLE), State),
    case redwall_session:state(redwall_registry_db:cluster()) of
        none ->
            {noreply, Monitored};
        {_HeldOrLost, Id} ->
            {noreply, monitor_names(redwall_registry_db:names_of_session(Db, Id), Id, Monitored)}
    end.

handle_call({register_name, Name, Pid}, _From, State = #state{db = Db}) ->
    case hold(Pid, State) of
        {Id, Held} ->
            true = add_name(Name, Pid),
            Result = redwall_registry_db:register_name(Db, Id, Name, Pid),
            {reply, Result, registered(Result, Name, Pid, Held)};
        none ->
            {reply, no, State}
    end;
handle_call({unregister_name, Name, Pid}, _From, State = #state{db = Db}) ->
    case ets:lookup(?TABLE, Pid) of
        [{Pid, Id, _Names}] ->
            ok = redwall_registry_db:unregister_name(Db, Id, Name, Pid),
            {reply, ok, forget_name(Name, Pid, State)};
        [] ->
            {reply, ok, State}
    end.

handle_cast(_Request, State) ->
    {noreply, State}.

%% A transaction of redwall runs in this process, and it calls processes of
%% the redwall cluster. In the simulation, a `DOWN' message of such a call
%% arrived here after the call had returned.
handle_info({'DOWN', Ref, process, Pid, _Reason}, State = #state{db = Db, monitors = Monitors}) ->
    case Monitors of
        #{Pid := MonitorRef} when MonitorRef =:= Ref ->
            [{Pid, Id, Names}] = ets:lookup(?TABLE, Pid),
            ok = unregister_names(Names, Id, Pid, Db),
            {noreply, forget(Pid, State)};
        #{} ->
            {noreply, State}
    end;
handle_info(_Message, State) ->
    {noreply, State}.

%% Monitors the process and writes it to the table, and then reads the
%% session again. `redwall_registry_lease' kills the processes of the table
%% when the lease ends. A lease that ends before the second read gives
%% `none', and a lease that ends after it finds the process in the table.
hold(Pid, State) ->
    case {ets:lookup(?TABLE, Pid), redwall_session:state(redwall_registry_db:cluster())} of
        {[{Pid, Id, _Names}], {held, Id}} ->
            {Id, State};
        {[_RowOfOtherSession], _Session} ->
            none;
        {[], {held, Id}} ->
            Held = monitor_process(Pid, Id, [], State),
            still_held(redwall_session:state(redwall_registry_db:cluster()), Id, Pid, Held);
        {[], _NoLease} ->
            none
    end.

still_held({held, Id}, Id, _Pid, Held) ->
    {Id, Held};
still_held(_Session, _Id, Pid, Held) ->
    _ = forget_unnamed(Pid, Held),
    none.

registered(yes, _Name, _Pid, State) ->
    State;
registered(no, Name, Pid, State) ->
    forget_name(Name, Pid, State).

monitor_rows([], State) ->
    State;
monitor_rows([{Pid, _Id, _Names} | Rest], State = #state{monitors = Monitors}) ->
    Ref = erlang:monitor(process, Pid),
    monitor_rows(Rest, State#state{monitors = Monitors#{Pid => Ref}}).

monitor_names([], _Id, State) ->
    State;
monitor_names([{Name, Pid} | Rest], Id, State) ->
    case ets:member(?TABLE, Pid) of
        true ->
            true = add_name(Name, Pid),
            monitor_names(Rest, Id, State);
        false ->
            monitor_names(Rest, Id, monitor_process(Pid, Id, [Name], State))
    end.

monitor_process(Pid, Id, Names, State = #state{monitors = Monitors}) ->
    Ref = erlang:monitor(process, Pid),
    true = ets:insert(?TABLE, {Pid, Id, Names}),
    State#state{monitors = Monitors#{Pid => Ref}}.

add_name(Name, Pid) ->
    [{Pid, Id, Names}] = ets:lookup(?TABLE, Pid),
    ets:insert(?TABLE, {Pid, Id, lists:usort([Name | Names])}).

forget_name(Name, Pid, State) ->
    [{Pid, Id, Names}] = ets:lookup(?TABLE, Pid),
    true = ets:insert(?TABLE, {Pid, Id, lists:delete(Name, Names)}),
    forget_unnamed(Pid, State).

forget_unnamed(Pid, State = #state{monitors = Monitors}) ->
    case ets:lookup(?TABLE, Pid) of
        [{Pid, _Id, []}] ->
            #{Pid := Ref} = Monitors,
            true = erlang:demonitor(Ref, [flush]),
            forget(Pid, State);
        [_RowWithNames] ->
            State
    end.

forget(Pid, State = #state{monitors = Monitors}) ->
    true = ets:delete(?TABLE, Pid),
    State#state{monitors = maps:remove(Pid, Monitors)}.

unregister_names([], _Id, _Pid, _Db) ->
    ok;
unregister_names([Name | Rest], Id, Pid, Db) ->
    ok = redwall_registry_db:unregister_name(Db, Id, Name, Pid),
    unregister_names(Rest, Id, Pid, Db).
