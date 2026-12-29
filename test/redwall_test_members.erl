%% The StorageServers that the unit tests use as the members of an epoch.
-module(redwall_test_members).

-export([members/1, options/1, start/2]).

%% The 3 members for the coordinated state `Servers'. The first call in a
%% process starts them.
members(Servers) ->
    case erlang:get({?MODULE, Servers}) of
        undefined ->
            Members = start(Servers, 3),
            _ = erlang:put({?MODULE, Servers}, Members),
            Members;
        Members ->
            Members
    end.

%% The options of the process of an epoch. Each commit version is the previous
%% one plus 1.
options(Servers) ->
    #{coordinators => Servers, members => 3, candidates => members(Servers), lock_timeout_ms => 200, versions_per_second => 0}.

%% Starts `Count' StorageServers. They stop when the coordinated state stops.
start(Servers = {local, CState}, Count) ->
    Members = [
        begin
            {ok, Member} = redwall_storage:start(#{coordinators => Servers, poll_ms => 5}),
            Member
        end
     || _ <- lists:seq(1, Count)
    ],
    _ = spawn(fun() ->
        Monitor = monitor(process, CState),
        receive
            {'DOWN', Monitor, process, _, _} -> [exit(Member, kill) || Member <- Members]
        end
    end),
    Members.
