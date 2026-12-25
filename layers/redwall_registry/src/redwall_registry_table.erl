%% The owner of the table of the registered processes of a node.
%%
%% The table `redwall_registry_sup' has one row `{Pid, SessionId, Names}'
%% for each registered process of the node. `redwall_registry_monitor'
%% writes the rows and `redwall_registry_lease' reads them. The table is
%% public, and it stays when one of the two processes ends.
%%
%% `redwall_registry_sup' starts this process, and the process is not a
%% child of the supervisor. The process monitors the supervisor. When the
%% supervisor ends for any reason, no process of the node kills the
%% registered processes at the end of the lease of their session. This
%% process then performs these steps:
%%
%% 1. It waits until `redwall_registry_monitor' and
%%    `redwall_registry_lease' have ended, so that no process adds a row.
%% 2. It kills every process of the table.
%% 3. It ends, and the table ends with it.
%%
%% A supervisor that starts in that time waits for the end of this process.
-module(redwall_registry_table).

-include_lib("redwall/include/redwall_eta.hrl").

-behaviour(gen_server).

-export([start/1, kill/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(TABLE, redwall_registry_sup).

%% Starts the process for the supervisor `Sup', without a link.
-spec start(pid()) -> {ok, pid()}.
start(Sup) ->
    case gen_server:start({local, ?MODULE}, ?MODULE, Sup, []) of
        {ok, Pid} ->
            {ok, Pid};
        {error, {already_started, Earlier}} ->
            ok = await_end(Earlier),
            start(Sup)
    end.

-spec kill([pid()]) -> ok.
kill([]) ->
    ok;
kill([Pid | Rest]) ->
    true = exit(Pid, kill),
    kill(Rest).

init(Sup) ->
    ?TABLE = ets:new(?TABLE, [named_table, public, set]),
    {ok, erlang:monitor(process, Sup)}.

handle_call(_Request, _From, SupMonitor) ->
    {reply, ok, SupMonitor}.

handle_cast(_Request, SupMonitor) ->
    {noreply, SupMonitor}.

handle_info({'DOWN', SupMonitor, process, _Sup, _Reason}, SupMonitor) ->
    ok = await_end(redwall_registry_monitor),
    ok = await_end(redwall_registry_lease),
    ok = kill(ets:select(?TABLE, [{{'$1', '_', '_'}, [], ['$1']}])),
    {stop, normal, SupMonitor};
handle_info(_Message, SupMonitor) ->
    {noreply, SupMonitor}.

await_end(Process) ->
    Monitor = erlang:monitor(process, Process),
    receive
        {'DOWN', Monitor, process, _Process, _Reason} ->
            ok
    end.
