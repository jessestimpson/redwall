-module(etx_backend_tests).

-include_lib("eunit/include/eunit.hrl").

%% A cluster whose coordinated state is in another backend than
%% `redwall_peace'.
cluster_test_() ->
    {timeout, 60, fun cluster/0}.

cluster() ->
    Options = #{
        coordinators => {backend, etx_test_backend, <<"arg">>},
        coordinator => self(),
        min_workers => 1
    },
    _ = application:load(etx),
    ok = application:set_env(etx, clusters, #{backend => Options}),
    {ok, _} = application:ensure_all_started(etx),
    try
        T = etx:open(accounts),
        true = etx:insert(T, {alice, 10}),
        ?assertEqual(11, etx:update_counter(T, alice, 1)),
        ?assertMatch(#{epoch := 1, coordinators := #{total := 0}}, etx:status()),
        %% No server of peace runs for the cluster.
        ?assertEqual(undefined, whereis(etx_backend_coordinator)),
        {ok, #{count := Count}} = redwall_cstate_local:read(etx_backend_test_backend, 1000),
        ?assertEqual(1, Count)
    after
        ok = application:stop(etx),
        ok = application:unset_env(etx, clusters)
    end,
    %% The call takes place after the stop of the processes.
    receive
        Message -> ?assertEqual({stopped, etx_backend, <<"arg">>, undefined}, Message)
    after 5000 -> error(timeout)
    end.

options_test() ->
    Backend = {backend, etx_test_backend, <<"arg">>},
    List = [{c, node()}],
    ?assertMatch(#{min_workers := 2, coordinators := Backend}, etx_cluster:options(name, #{coordinators => Backend})),
    ?assertEqual(
        etx_cluster:options(name, #{coordinators => List}),
        etx_cluster:options(name, #{coordinators => redwall_peace:coordinators(List)})
    ),
    ?assertError({badarg, {coordinators, {postgres, []}}}, etx_cluster:options(name, #{coordinators => {postgres, []}})),
    etx_registry = ets:new(etx_registry, [named_table, public]),
    try
        ?assertError(
            {option_not_allowed_with_backend, fresh},
            etx_cluster:init({name, #{coordinators => Backend, fresh => true}})
        ),
        ?assertError(
            {badarg, {coordinator, {backend, redwall_cstate_local, server}}},
            etx_cluster:init({name, #{coordinators => {backend, redwall_cstate_local, server}, coordinator => #{}}})
        ),
        ?assertError({badarg, {coordinator, List}}, etx_cluster:init({name, #{coordinators => List, coordinator => #{}}}))
    after
        ets:delete(etx_registry)
    end.
