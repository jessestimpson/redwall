%% The supervisor of the processes of redwall_registry on a node.
%%
%% Each node runs one supervisor, as a child of a supervisor of the
%% application that uses redwall_registry. The supervisor starts after the
%% worker of the redwall cluster of the node. The cluster has the key
%% `sessions' in its configuration.
%%
%% The supervisor has two children:
%%   - `redwall_registry_lease' kills the registered processes of the node
%%     when the lease of the session of the node ends.
%%   - `redwall_registry_monitor' registers the processes of the node.
%%
%% The supervisor owns the table `redwall_registry_sup'. The table has one
%% row `{Pid, SessionId, Names}' for each registered process of the node.
%% `redwall_registry_monitor' writes the rows and `redwall_registry_lease'
%% reads them. The table is public and belongs to the supervisor, so that a
%% child that starts again finds the rows that were written before it ended.
%%
%% The supervisor ends after more than 10 restarts in 1 second. A child that
%% ends each time it starts reaches that limit. A child that ends for
%% another reason does not, and the supervisor and its table stay.
-module(redwall_registry_sup).

-include_lib("redwall/include/redwall_eta.hrl").

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    ?MODULE = ets:new(?MODULE, [named_table, public, set]),
    Children = [
        #{id => redwall_registry_lease, start => {redwall_registry_lease, start_link, []}},
        #{id => redwall_registry_monitor, start => {redwall_registry_monitor, start_link, []}}
    ],
    {ok, {#{strategy => one_for_one, intensity => 10, period => 1}, Children}}.
