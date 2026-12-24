%% A process registry for a cluster of Erlang nodes.
%%
%% A name belongs to at most one process in the whole cluster. The names are
%% in a redwall database, and each function changes or reads them in one
%% transaction.
%%
%% The functions are the callbacks of a `via' name, so a process can start
%% as `{via, redwall_registry, Name}'.
-module(redwall_registry).

-include_lib("redwall/include/redwall_eta.hrl").

-export([register_name/2, unregister_name/1, whereis_name/1, send/2]).

-spec register_name(term(), pid()) -> yes | no.
register_name(Name, Pid) when is_pid(Pid) ->
    redwall_registry_monitor:register_name(Name, Pid).

-spec unregister_name(term()) -> ok.
unregister_name(Name) ->
    case whereis_name(Name) of
        undefined ->
            ok;
        Pid ->
            redwall_registry_monitor:unregister_name(Name, Pid)
    end.

-spec whereis_name(term()) -> pid() | undefined.
whereis_name(Name) ->
    redwall_registry_db:whereis_name(redwall_registry_db:open(), Name).

-spec send(term(), term()) -> pid().
send(Name, Message) ->
    case whereis_name(Name) of
        undefined ->
            exit({badarg, {Name, Message}});
        Pid ->
            Pid ! Message,
            Pid
    end.
