%% @doc Removes the StorageServer of a node from its epoch at a planned stop.
%%
%% The supervisor of a cluster starts this process as its last child, so it stops
%% this process first. The StorageServer, the worker and the coordinator of the node
%% run in that time. A planned stop is the stop of the application `redwall', of the
%% cluster on this node, or of the VM with `init:stop/0'.
%%
%% When the process stops, it asks the ClusterController to remove the
%% StorageServer from the members of the epoch (`redwall_cluster_controller:leave/3').
%% The epoch continues with the other members, and the stop of the StorageServer causes
%% no recovery. The process repeats the request after an error, until
%% `timeout_ms' have passed. The node then stops without the removal, and the
%% ClusterController starts a recovery, as after a failure.
%%
%% The process sends no request again after the answer `last_member': the
%% StorageServer is the only member of the epoch.
%%
%% == Limitations ==
%%
%% The stop of a node still starts a recovery if the node has the process of the epoch
%% or the ClusterController. A process that receives the signal `kill' does not
%% leave its epoch.
-module(redwall_leave).

-include_lib("redwall/include/redwall_eta.hrl").

-behaviour(gen_server).

-export([start_link/1, leave/1]).
-export([init/1, handle_call/3, handle_cast/2, terminate/2]).

-export_type([options/0]).

%% `worker' is the registered name of the worker of this node, and `storage' is the
%% registered name or the process identifier of its StorageServer.
-type options() :: #{
    worker := atom(),
    storage := atom() | pid(),
    timeout_ms := pos_integer()
}.

%% The time between two requests, and the time limit of one request.
-define(RETRY_MS, 20).
-define(REQUEST_MS, 500).

-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    gen_server:start_link(?MODULE, Options, []).

%% @doc Removes the StorageServer of this node from its epoch.
-spec leave(options()) -> ok | {error, term()}.
leave(Options = #{storage := Storage, timeout_ms := TimeoutMs}) when is_pid(Storage) ->
    leave(Storage, Options, erlang:monotonic_time(millisecond) + TimeoutMs);
leave(Options = #{storage := Name}) ->
    case whereis(Name) of
        undefined -> ok;
        Storage -> leave(Options#{storage := Storage})
    end.

leave(Storage, Options, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case request(Storage, Options, min(Left, ?REQUEST_MS)) of
        ok ->
            ok;
        {error, last_member} ->
            {error, last_member};
        {error, _Reason} when Left > ?RETRY_MS ->
            ok = timer:sleep(?RETRY_MS),
            leave(Storage, Options, Deadline);
        {error, Reason} ->
            {error, Reason}
    end.

request(_Storage, _Options, TimeoutMs) when TimeoutMs =< 0 ->
    {error, timeout};
request(Storage, #{worker := Worker}, TimeoutMs) ->
    try redwall_worker:info(Worker) of
        #{controller := {_Term, Controller}} when is_pid(Controller) ->
            redwall_cluster_controller:leave(Controller, Storage, TimeoutMs);
        _NoController ->
            {error, no_controller}
    catch
        exit:{Reason, _Call} ->
            {error, Reason}
    end.

%% @private
%% The process traps exits, so that a stop of the supervisor calls `terminate/2'.
init(Options) ->
    process_flag(trap_exit, true),
    {ok, Options}.

%% @private
handle_call(_Request, _From, Options) ->
    {reply, {error, badarg}, Options}.

%% @private
handle_cast(_Message, Options) ->
    {noreply, Options}.

%% @private
terminate(_Reason, Options) ->
    _ = leave(Options),
    ok.
