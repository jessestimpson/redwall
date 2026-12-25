%% The registered names in the redwall database.
%%
%% A registered name has one owned key of `redwall_session',
%% `[redwall_registry, Name]'. The value is the pid, and the owner is the
%% session of the node of the process. The ClusterController of redwall
%% clears the key after the end of the session.
%%
%% The key can stay in the database for a short time after the end of the
%% session. `whereis_name/2' returns the pid of an ended process in that
%% time. `register_name/4' gives the name to another process in that time,
%% because it reads whether the session of the owner is open.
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

%% `redwall_session:set_owned/4' reads the key of the session, so a transaction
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
    case redwall_session:get_owned(Tx, key(Name)) of
        not_found ->
            set(Tx, Id, Name, Pid);
        {Owner, Registered} ->
            case redwall_session:is_open(Tx, Owner) of
                true when Registered =:= Pid ->
                    yes;
                true ->
                    no;
                false ->
                    set(Tx, Id, Name, Pid)
            end
    end.

set(Tx, Id, Name, Pid) ->
    ok = redwall_session:set_owned(Tx, Id, key(Name), Pid),
    yes.

%% Removes the name only if it still belongs to `Pid' in the session `Id'.
%% The name can belong to another process by the time the first process
%% ends.
-spec unregister_name(redwall:database(), redwall_session:id(), term(), pid()) -> ok.
unregister_name(Db, Id, Name, Pid) ->
    redwall:transactional(Db, fun(Tx) ->
        case redwall_session:get_owned(Tx, key(Name)) of
            {Id, Registered} when Registered =:= Pid ->
                redwall_session:clear_owned(Tx, Id, key(Name));
            _NotRegistered ->
                ok
        end
    end).

-spec whereis_name(redwall:database(), term()) -> pid() | undefined.
whereis_name(Db, Name) ->
    case redwall:transactional(Db, fun(Tx) -> redwall_session:get_owned(Tx, key(Name)) end) of
        not_found ->
            undefined;
        {_Id, Pid} ->
            Pid
    end.

%% The names of the session, each with its pid. The application can also
%% have other owned keys of the session.
-spec names_of_session(redwall:database(), redwall_session:id()) -> [{term(), pid()}].
names_of_session(Db, Id) ->
    redwall:transactional(Db, fun(Tx) ->
        Names = [Name || [redwall_registry, Name] <- redwall_session:owned(Tx, Id)],
        %% Every read starts before the first wait.
        Reads = [redwall:get(Tx, key(Name)) || Name <- Names],
        [
            {Name, Pid}
         || {Name, {redwall_owned, _Id, Pid}} <- lists:zip(Names, [redwall:wait(Read) || Read <- Reads])
        ]
    end).

key(Name) ->
    [redwall_registry, Name].
