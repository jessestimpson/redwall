%% The registered names in the redwall database.
%%
%% A registered name has two keys:
%%   - A key of the session of the node of the process,
%%     `redwall_session:key(Id, [redwall_registry, Name])'. The value is the
%%     pid. The ClusterController of redwall clears the key when the session
%%     ends.
%%   - The index key `[redwall_registry, Name]'. The value is `{Id, Pid}'.
%%     The index key gives the session of a name.
%%
%% A name is registered when the index key has `{Id, Pid}' and the key of
%% the session `Id' has `Pid'. An index key without its key of the session
%% stays in the database after the end of a session, and counts as absent.
%%
%% Every function except `open/0' and `cluster/0' is one transaction.
-module(redwall_registry_db).

-include_lib("redwall/include/redwall_eta.hrl").

-export([cluster/0, open/0]).
-export([register_name/4, unregister_name/4, whereis_name/2, names_of_session/2]).

-spec cluster() -> atom().
cluster() ->
    application:get_env(redwall_registry, cluster, redwall_registry).

%% A commit can succeed without an answer to the client, and redwall then
%% runs the transaction again. With `automatic_idempotency', redwall applies
%% the transaction once.
-spec open() -> redwall:database().
open() ->
    redwall:open(#{
        cluster => cluster(),
        keys => list,
        profile => ets,
        automatic_idempotency => true
    }).

%% `redwall_session:set/4' reads the key of the session, so a transaction
%% that commits after the end of the session fails. The result is then `no'.
-spec register_name(redwall:database(), redwall_session:id(), term(), pid()) -> yes | no.
register_name(Db, Id, Name, Pid) ->
    try
        redwall:transactional(Db, fun(Tx) -> register_in_transaction(Tx, Id, Name, Pid) end)
    catch
        error:{session_ended, Id} ->
            no
    end.

register_in_transaction(Tx, Id, Name, Pid) ->
    case registered(Tx, Name) of
        undefined ->
            ok = redwall_session:set(Tx, Id, [redwall_registry, Name], Pid),
            ok = redwall:set(Tx, index_key(Name), {Id, Pid}),
            yes;
        {_Id, Registered} when Registered =:= Pid ->
            yes;
        {_OtherId, _OtherPid} ->
            no
    end.

%% Removes the name only if it still belongs to `Pid' in the session `Id'.
%% The name can belong to another process by the time the first process
%% ends.
-spec unregister_name(redwall:database(), redwall_session:id(), term(), pid()) -> ok.
unregister_name(Db, Id, Name, Pid) ->
    redwall:transactional(Db, fun(Tx) ->
        case registered(Tx, Name) of
            {Id, Registered} when Registered =:= Pid ->
                ok = redwall:clear(Tx, redwall_session:key(Id, [redwall_registry, Name])),
                redwall:clear(Tx, index_key(Name));
            _NotRegistered ->
                ok
        end
    end).

-spec whereis_name(redwall:database(), term()) -> pid() | undefined.
whereis_name(Db, Name) ->
    redwall:transactional(Db, fun(Tx) ->
        case registered(Tx, Name) of
            undefined ->
                undefined;
            {_Id, Pid} ->
                Pid
        end
    end).

-spec names_of_session(redwall:database(), redwall_session:id()) -> [{term(), pid()}].
names_of_session(Db, Id) ->
    {Begin, End} = redwall_session:range(Id, [redwall_registry]),
    Keys = redwall:transactional(Db, fun(Tx) -> redwall:get_range(Tx, Begin, End) end),
    [{Name, Pid} || {{'$redwall', session_key, [_Id, redwall_registry, Name]}, Pid} <- Keys].

registered(Tx, Name) ->
    case redwall:wait(redwall:get(Tx, index_key(Name))) of
        not_found ->
            undefined;
        {Id, Pid} ->
            registered_in_session(Tx, Id, Name, Pid)
    end.

registered_in_session(Tx, Id, Name, Pid) ->
    case redwall:wait(redwall:get(Tx, redwall_session:key(Id, [redwall_registry, Name]))) of
        Registered when Registered =:= Pid ->
            {Id, Pid};
        _EndedOrOtherPid ->
            undefined
    end.

index_key(Name) ->
    [redwall_registry, Name].
