%% @private
%% The application callback module of redwall. The application starts the
%% supervisor `redwall_sup'.
-module(redwall_app).

-behaviour(application).

-export([start/2, stop/1]).

start(_Type, _Args) ->
    redwall_sup:start_link().

stop(_State) ->
    ok.
