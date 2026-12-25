%% Stops the registered processes of a node when the node can lose their
%% names.
%%
%% The worker of redwall on a node holds a session, and the names of the
%% processes of the node are owned keys of that session. The ClusterController
%% of redwall clears the keys after the session ends. Before that, the lease of
%% the worker ends, and this process then kills the processes that are
%% registered in the session. A name therefore has no live process when
%% another process can get the name.
%%
%% `redwall_registry_sup' starts this process. `redwall_registry_monitor'
%% writes each registered process, with its session, to the table
%% `redwall_registry_sup'. This process runs no transaction, so that it
%% handles an event of the session at once.
%%
%% This process can miss an event of the session while it does not run.
%% When it subscribes to the session, it kills every process of the table
%% that is registered in a session other than the held session.
-module(redwall_registry_lease).

-include_lib("redwall/include/redwall_eta.hrl").

-behaviour(gen_server).

-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(SUBSCRIBE_RETRY_MS, 1000).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    self() ! subscribe,
    {ok, undefined}.

handle_call(_Request, _From, WorkerMonitor) ->
    {reply, ok, WorkerMonitor}.

handle_cast(_Request, WorkerMonitor) ->
    {noreply, WorkerMonitor}.

%% A worker that starts again has a new session, and the session of the
%% earlier worker ends without an event.
handle_info(subscribe, _WorkerMonitor) ->
    case whereis(redwall_cluster:worker(redwall_registry_db:cluster())) of
        undefined ->
            _ = erlang:send_after(?SUBSCRIBE_RETRY_MS, self(), subscribe),
            {noreply, undefined};
        Worker ->
            WorkerMonitor = erlang:monitor(process, Worker),
            {ok, Session} = redwall_session:subscribe(redwall_registry_db:cluster()),
            ok = kill(registered_outside(Session)),
            {noreply, WorkerMonitor}
    end;
handle_info({redwall_session, _Cluster, {held, _Id}}, WorkerMonitor) ->
    {noreply, WorkerMonitor};
handle_info({redwall_session, _Cluster, {_LostOrEnded, Id}}, WorkerMonitor) ->
    ok = kill(ets:select(redwall_registry_sup, [{{'$1', Id, '_'}, [], ['$1']}])),
    {noreply, WorkerMonitor};
handle_info({'DOWN', WorkerMonitor, process, _Worker, _Reason}, WorkerMonitor) ->
    ok = kill(registered_outside(none)),
    _ = erlang:send_after(?SUBSCRIBE_RETRY_MS, self(), subscribe),
    {noreply, undefined};
handle_info(_Message, WorkerMonitor) ->
    {noreply, WorkerMonitor}.

registered_outside({held, Id}) ->
    ets:select(redwall_registry_sup, [{{'$1', '$2', '_'}, [{'=/=', '$2', {const, Id}}], ['$1']}]);
registered_outside(_NoLease) ->
    ets:select(redwall_registry_sup, [{{'$1', '_', '_'}, [], ['$1']}]).

kill([]) ->
    ok;
kill([Pid | Rest]) ->
    true = exit(Pid, kill),
    kill(Rest).
