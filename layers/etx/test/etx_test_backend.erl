%% A backend of the coordinated state for the tests, with each optional
%% callback that etx calls. The coordinated state is in one process.
-module(etx_test_backend).

-behaviour(redwall_cstate_backend).

-export([read/2, propose/3, start_cluster/3, stop_cluster/2, cluster_arg/2]).
-export([start_link/1]).

read({Server, _Arg}, Timeout) ->
    redwall_cstate_local:read(Server, Timeout).

propose({Server, _Arg}, Value, Timeout) ->
    redwall_cstate_local:propose(Server, Value, Timeout).

%% The option `coordinator' is the process that `stop_cluster/2' informs.
start_cluster(Name, #{coordinator := Observer}, Arg) ->
    ok = persistent_term:put({?MODULE, Arg}, Observer),
    [#{id => backend, start => {?MODULE, start_link, [server(Name)]}}].

stop_cluster(Name, Arg) ->
    persistent_term:get({?MODULE, Arg}) ! {stopped, Name, Arg, whereis(server(Name))},
    _ = persistent_term:erase({?MODULE, Arg}),
    ok.

cluster_arg(Name, Arg) ->
    {server(Name), Arg}.

start_link(Server) ->
    {ok, Pid} = redwall_cstate_local:start_link(#{}),
    true = register(Server, Pid),
    {ok, Pid}.

server(Name) ->
    list_to_atom(lists:concat([Name, "_test_backend"])).
