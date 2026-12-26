%% @private
-module(etx_app).

-behaviour(application).

-export([start/2, stop/1]).

%% The state of the application has the configuration of the clusters.
start(_Type, _Args) ->
    case etx_sup:start_link() of
        {ok, Pid} -> {ok, Pid, application:get_env(etx, clusters, #{})};
        Error -> Error
    end.

stop(Clusters) ->
    maps:foreach(fun etx_cluster:stopped/2, Clusters).
