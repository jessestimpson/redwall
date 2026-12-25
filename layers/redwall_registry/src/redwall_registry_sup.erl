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
%% The supervisor also starts `redwall_registry_table', which owns the table
%% of the registered processes and is not a child of the supervisor. When
%% the supervisor ends, `redwall_registry_table' kills the registered
%% processes of the node.
%%
%% The supervisor ends after more than 10 restarts in 1 second. A child that
%% ends each time it starts reaches that limit. A child that ends for
%% another reason does not, and the supervisor and the table stay.
-module(redwall_registry_sup).

-include_lib("redwall/include/redwall_eta.hrl").

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    {ok, _Table} = redwall_registry_table:start(self()),
    Children = [
        #{id => redwall_registry_lease, start => {redwall_registry_lease, start_link, []}},
        #{id => redwall_registry_monitor, start => {redwall_registry_monitor, start_link, []}}
    ],
    {ok, {#{strategy => one_for_one, intensity => 10, period => 1}, Children}}.
