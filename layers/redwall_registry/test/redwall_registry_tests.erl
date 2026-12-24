%% The tests of redwall_registry on a redwall cluster of one node, without
%% the simulation. The coordinated state is in a peace cluster of one
%% server.
-module(redwall_registry_tests).

-include_lib("eunit/include/eunit.hrl").

-behaviour(gen_server).

-export([init/1, handle_call/3, handle_cast/2]).

registry_test_() ->
    {setup, fun setup/0, fun cleanup/1, [
        {timeout, 30, fun one_process/0},
        {timeout, 30, fun process_ends/0},
        {timeout, 30, fun unregister/0},
        {timeout, 30, fun via_name/0}
    ]}.

setup() ->
    Dir = filename:join([filename:basedir(user_cache, "redwall_test"), "registry", integer_to_list(erlang:unique_integer([positive]))]),
    %% A later Erlang node can get the name of a directory of an earlier
    %% run, so the function deletes the directory first.
    _ = file:del_dir_r(Dir),
    ok = filelib:ensure_dir(filename:join(Dir, "file")),
    Id = {redwall_registry_test_coordinator, node()},
    {ok, _} = application:ensure_all_started([peace, redwall, redwall_peace, redwall_registry]),
    {ok, _} = redwall:start_cluster(redwall_registry, #{
        coordinators => redwall_peace:coordinators([Id]),
        coordinator => #{id => Id, dir => Dir, election_timeout_ms => 100},
        worker => #{candidate => #{}},
        storage => #{},
        sessions => #{}
    }),
    ok = redwall_peace:form([Id]),
    ok = await(fun is_session_held/0, 1000),
    {ok, Sup} = redwall_registry_sup:start_link(),
    {Sup, Dir}.

cleanup({Sup, Dir}) ->
    ok = gen_server:stop(Sup),
    ok = redwall:stop_cluster(redwall_registry),
    ok = application:stop(redwall_registry),
    ok = application:stop(redwall_peace),
    ok = application:stop(redwall),
    ok = file:del_dir_r(Dir).

%% `register_name/2' returns `no' until the worker of the node holds a
%% session.
is_session_held() ->
    case redwall_session:state(redwall_registry) of
        {held, _Id} -> true;
        _NoLease -> false
    end.

await(_Condition, 0) ->
    error(timeout);
await(Condition, Attempts) ->
    case Condition() of
        true ->
            ok;
        false ->
            ok = timer:sleep(10),
            await(Condition, Attempts - 1)
    end.

holder() ->
    spawn(fun() ->
        receive
            stop -> ok
        end
    end).

%% A name belongs to one process.
one_process() ->
    First = holder(),
    ?assertEqual(yes, redwall_registry:register_name(one, First)),
    ?assertEqual(yes, redwall_registry:register_name(one, First)),
    ?assertEqual(no, redwall_registry:register_name(one, holder())),
    ?assertEqual(First, redwall_registry:whereis_name(one)).

%% The name of a process that ends is removed.
process_ends() ->
    Pid = holder(),
    ?assertEqual(yes, redwall_registry:register_name(ends, Pid)),
    ?assertEqual(Pid, redwall_registry:send(ends, stop)),
    ok = await(fun() -> redwall_registry:whereis_name(ends) =:= undefined end, 1000),
    ?assertEqual(yes, redwall_registry:register_name(ends, holder())).

%% `unregister_name/1' removes a name.
unregister() ->
    ?assertEqual(yes, redwall_registry:register_name(removed, holder())),
    ?assertEqual(ok, redwall_registry:unregister_name(removed)),
    ?assertEqual(undefined, redwall_registry:whereis_name(removed)),
    ?assertExit({badarg, {removed, hello}}, redwall_registry:send(removed, hello)).

%% A process starts with a `via' name.
via_name() ->
    Via = {via, redwall_registry, server},
    {ok, Server} = gen_server:start(Via, ?MODULE, 7, []),
    ?assertEqual(Server, redwall_registry:whereis_name(server)),
    ?assertEqual(7, gen_server:call(Via, value)),
    ?assertEqual({error, {already_started, Server}}, gen_server:start(Via, ?MODULE, 8, [])),
    ok = gen_server:stop(Via).

init(Value) ->
    {ok, Value}.

handle_call(value, _From, Value) ->
    {reply, Value, Value}.

handle_cast(_Request, Value) ->
    {noreply, Value}.
