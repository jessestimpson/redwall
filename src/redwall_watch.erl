%% @private
%% @doc The watch of a key, and the future of the watch.
%%
%% `create/4' counts the watch in the counter of the watches of the
%% database, and starts one process for the watch. The process waits for
%% the commit of the transaction that created the watch. After the commit,
%% the process follows the watch at the StorageServers until the value of
%% the key differs from the value of the watch. See "Watches" in
%% {@link redwall} for the design, the guarantees and the departures from
%% FoundationDB.
%%
%% The state of a future is an integer in an `atomics' array: 0 for a
%% future that is not ready, 1 for a ready future, -1 for a cancelled
%% future, and the error code for a future with an error.
-module(redwall_watch).

-include("redwall_eta.hrl").

-export([create/4, fire/2, fail/3, follow/4]).
-export([is_ready/1, get_error/1, cancel/1]).

-export_type([future/0, read_result/0]).

%% The third element has the process of the watch, the state of the future
%% and the counter of the watches of the database.
-type future() ::
    {redwall_future, reference(),
        {pid(), atomics:atomics_ref(), atomics:atomics_ref() | undefined}}.

%% The value of a key as a transaction reads it.
-type read_result() :: {ok, redwall:value()} | not_found.

-record(watch, {
    %% The reference of the future.
    ref :: reference(),
    %% The process that receives the message `{Reference, ready}'. The
    %% documentation of `redwall' names this process `To'.
    receiver :: pid(),
    receiver_monitor :: reference() | undefined,
    %% The state of the future.
    status :: atomics:atomics_ref(),
    %% The counter of the watches of the database.
    count :: atomics:atomics_ref() | undefined,
    %% The options of the database.
    servers :: map(),
    key :: redwall:key(),
    %% The value that the transaction read. `follow/4' gives the value.
    value :: read_result() | undefined
}).

-define(NOT_READY, 0).
-define(READY, 1).
-define(CANCELLED, -1).

%% DEFAULT_MAX_OUTSTANDING_WATCHES, WATCH_POLLING_TIME,
%% WRONG_SHARD_SERVER_DELAY and FUTURE_VERSION_RETRY_DELAY of
%% `fdbclient/ClientKnobs.cpp', the last three in milliseconds. The time
%% limit of a request of a watch is above WATCH_TIMEOUT, the time limit of
%% the StorageServer.
-define(MAX_WATCHES, 10000).
-define(WATCH_POLLING_TIME_MS, 1000).
-define(WRONG_SHARD_SERVER_DELAY_MS, 10).
-define(FUTURE_VERSION_RETRY_DELAY_MS, 10).
-define(WATCH_CALL_TIMEOUT_MS, 35000).

-define(TRANSACTION_CANCELLED, 1025).
-define(TOO_MANY_WATCHES, 1032).
-define(OPERATION_CANCELLED, 1101).
-define(FUTURE_NOT_SET, 2015).

%% @doc Creates a watch on `Key', and returns its future. `Receiver' receives the message of the future. `Owner' is the
%% process that created the transaction of the watch. The function raises
%% 1032, `too_many_watches', above the limit of the database.
-spec create(pid(), pid(), map(), redwall:key()) -> future().
create(Receiver, Owner, Servers, Key) ->
    Count = maps:get(watch_count, Servers, undefined),
    ok = count_watch(Count, maps:get(max_watches, Servers, ?MAX_WATCHES)),
    MsgRef = make_ref(),
    Status = atomics:new(1, [{signed, true}]),
    Watch = #watch{
        ref = MsgRef,
        receiver = Receiver,
        status = Status,
        count = Count,
        servers = Servers,
        key = Key
    },
    Pid = spawn(fun() -> run(Watch, Owner) end),
    {redwall_future, MsgRef, {Pid, Status, Count}}.

count_watch(undefined, _Max) ->
    ok;
count_watch(Count, Max) ->
    case atomics:add_get(Count, 1, 1) > Max of
        true ->
            ok = atomics:sub(Count, 1, 1),
            error({redwall_error, ?TOO_MANY_WATCHES});
        false ->
            ok
    end.

%% @doc Makes the future ready. The transaction of the watch has set or
%% cleared the key, and the new value differs from the value of the watch.
-spec fire(pid(), reference()) -> ok.
fire(Pid, MsgRef) ->
    Pid ! {redwall_watch, MsgRef, fire},
    ok.

%% @doc Gives the future the error `Code'.
-spec fail(pid(), reference(), integer()) -> ok.
fail(Pid, MsgRef, Code) ->
    Pid ! {redwall_watch, MsgRef, {error, Code}},
    ok.

%% @doc Starts the watch at the StorageServers with the value `Value' and
%% the version `Version'.
%% The transaction of the watch is committed.
-spec follow(pid(), reference(), read_result(), redwall_cstate:version()) -> ok.
follow(Pid, MsgRef, Value, Version) ->
    Pid ! {redwall_watch, MsgRef, {start, Value, Version}},
    ok.

-spec is_ready(future()) -> boolean().
is_ready({redwall_future, _MsgRef, {_Pid, Status, _Count}}) ->
    atomics:get(Status, 1) =/= ?NOT_READY.

%% @doc Returns `ok' for a future that is ready without an error, and
%% `{redwall_error, Code}' for a future with an error. A future that is not
%% ready gives `{redwall_error, 2015}', `future_not_set'.
-spec get_error(future()) -> ok | {redwall_error, integer()}.
get_error({redwall_future, _MsgRef, {_Pid, Status, _Count}}) ->
    case atomics:get(Status, 1) of
        ?NOT_READY ->
            {redwall_error, ?FUTURE_NOT_SET};
        ?READY ->
            ok;
        ?CANCELLED ->
            {redwall_error, ?OPERATION_CANCELLED};
        Code ->
            {redwall_error, Code}
    end.

%% @doc Cancels the future, and ends the process of the watch.
-spec cancel(future()) -> ok.
cancel({redwall_future, _MsgRef, {Pid, Status, Count}}) ->
    case atomics:compare_exchange(Status, 1, ?NOT_READY, ?CANCELLED) of
        ok ->
            uncount_watch(Count);
        _Ready ->
            ok
    end,
    true = exit(Pid, shutdown),
    ok.

uncount_watch(undefined) ->
    ok;
uncount_watch(Count) ->
    atomics:sub(Count, 1, 1).

run(Watch = #watch{receiver = Receiver}, Owner) ->
    ReceiverMonitor = monitor(process, Receiver),
    OwnerMonitor = monitor(process, Owner),
    wait_for_commit(Watch#watch{receiver_monitor = ReceiverMonitor}, OwnerMonitor).

%% The table of the transaction ends with the process `Owner'. The
%% transaction then cannot commit.
wait_for_commit(Watch = #watch{ref = MsgRef, receiver_monitor = ReceiverMonitor}, OwnerMonitor) ->
    receive
        {redwall_watch, MsgRef, fire} ->
            finish(Watch, ?READY);
        {redwall_watch, MsgRef, {error, Code}} ->
            finish(Watch, Code);
        {redwall_watch, MsgRef, {start, Value, Version}} ->
            true = demonitor(OwnerMonitor, [flush]),
            send_to_storage(Watch#watch{value = Value}, Version, erlang:phash2(Version));
        {'DOWN', ReceiverMonitor, process, _Pid, _Reason} ->
            finish(Watch, ?CANCELLED);
        {'DOWN', OwnerMonitor, process, _Pid, _Reason} ->
            finish(Watch, ?TRANSACTION_CANCELLED)
    end.

%% `Result' is the new state of the future. A future that `cancel/1' has
%% cancelled keeps its state.
finish(Watch = #watch{status = Status, count = Count}, Result) ->
    case atomics:compare_exchange(Status, 1, ?NOT_READY, Result) of
        ok ->
            ok = uncount_watch(Count),
            notify(Watch, Result);
        _Cancelled ->
            ok
    end.

notify(_Watch, ?CANCELLED) ->
    ok;
notify(#watch{ref = MsgRef, receiver = Receiver}, _ReadyOrCode) ->
    Receiver ! {MsgRef, ready},
    ok.

%% `Turn' selects the StorageServer. After a failed request, the next
%% request goes to the next StorageServer.
send_to_storage(Watch = #watch{servers = Servers}, Version, Turn) ->
    ok = discard_late_answers(),
    case storage_of_turn(Servers, Turn) of
        none ->
            verify_after(?WRONG_SHARD_SERVER_DELAY_MS, Watch, Version, Turn + 1);
        Storage ->
            request(Storage, Watch, Version, Turn)
    end.

%% A request that had no answer in its time limit can have an answer later.
discard_late_answers() ->
    receive
        {redwall_watch_answer, _Tag, _Answer} ->
            discard_late_answers()
    after 0 ->
        ok
    end.

storage_of_turn(#{storage := Storage}, Turn) ->
    case named_storages(Storage) of
        undefined ->
            none;
        [] ->
            none;
        [_ | _] = Storages ->
            lists:nth(Turn rem length(Storages) + 1, Storages);
        One ->
            One
    end.

named_storages(Storage) when is_function(Storage, 0) ->
    Storage();
named_storages(Storage) ->
    Storage.

request(Storage, Watch = #watch{servers = Servers, key = Key, value = Value}, Version, Turn) ->
    Timeout = maps:get(watch_call_timeout_ms, Servers, ?WATCH_CALL_TIMEOUT_MS),
    Tag = redwall_storage:watch_request(Storage, Key, Value, Version),
    case await_answer(Watch, Tag, Timeout) of
        stop ->
            ok;
        {ok, Changed} ->
            verify_answer(Watch, Version, Turn, Changed);
        {error, timed_out} ->
            verify_after(?FUTURE_VERSION_RETRY_DELAY_MS, Watch, Version, Turn);
        {error, watch_cancelled} ->
            verify_after(?WATCH_POLLING_TIME_MS, Watch, Version, Turn);
        {error, _Reason} ->
            verify_after(?WRONG_SHARD_SERVER_DELAY_MS, Watch, Version, Turn + 1)
    end.

%% The result is `stop' if the receiver has ended in that time.
await_answer(Watch = #watch{receiver_monitor = ReceiverMonitor}, Tag, Timeout) ->
    receive
        {'DOWN', ReceiverMonitor, process, _Pid, _Reason} ->
            ok = finish(Watch, ?CANCELLED),
            stop;
        {redwall_watch_answer, Tag, Answer} ->
            true = demonitor(Tag, [flush]),
            Answer;
        {'DOWN', Tag, process, _Storage, Reason} ->
            {error, Reason}
    after Timeout ->
        true = demonitor(Tag, [flush]),
        {error, timeout}
    end.

%% `watch_verify => false' of `redwall:open/1' plants a defect for the
%% simulation: the future is ready without the read of the key.
verify_answer(Watch = #watch{servers = Servers}, Version, Turn, Changed) ->
    case maps:get(watch_verify, Servers, true) of
        true ->
            verify(Watch, Version, Turn, Changed);
        false ->
            finish(Watch, ?READY)
    end.

verify_after(Ms, Watch, Version, Turn) ->
    case pause(Watch, Ms) of
        ok ->
            verify(Watch, Version, Turn, 0);
        stop ->
            ok
    end.

%% Reads the key at a read version at or above `Changed'. The future is
%% ready if the value differs from the value of the watch. Otherwise the
%% process sends the watch again with the read version.
%%
%% After a reset of the database, the read version is of a later generation
%% than the version of the watch (see `redwall_sequencer'). The future is then
%% ready. A read version below the version of the watch also makes the future
%% ready.
%%
%% While the read version is below `Changed', the record `Changed' is not
%% committed, or a recovery will discard the record.
verify(Watch = #watch{servers = Servers, key = Key, value = Value}, Version, Turn, Changed) ->
    case redwall_tx:read_latest(Servers, Key) of
        {ok, ReadVersion, _Current} when ReadVersion < Version ->
            finish(Watch, ?READY);
        {ok, ReadVersion, _Current} when ReadVersion < Changed ->
            verify_after_low_read_version(Watch, Version, Turn, Changed);
        {ok, _ReadVersion, Current} when Current =/= Value ->
            finish(Watch, ?READY);
        {ok, ReadVersion, _Same} ->
            case is_same_generation(ReadVersion, Version) of
                true -> send_to_storage(Watch, ReadVersion, Turn);
                false -> finish(Watch, ?READY)
            end;
        error ->
            verify_after_failed_read(Watch, Version, Turn, Changed)
    end.

is_same_generation(ReadVersion, Version) ->
    redwall_sequencer:generation(ReadVersion) =:= redwall_sequencer:generation(Version).

verify_after_low_read_version(Watch, Version, Turn, Changed) ->
    case pause(Watch, ?FUTURE_VERSION_RETRY_DELAY_MS) of
        ok ->
            verify(Watch, Version, Turn, Changed);
        stop ->
            ok
    end.

%% `Changed' is 0 when no StorageServer has answered that the value
%% differs.
verify_after_failed_read(Watch, Version, Turn, Changed) ->
    case pause(Watch, ?FUTURE_VERSION_RETRY_DELAY_MS) of
        ok when Changed =:= 0 ->
            send_to_storage(Watch, Version, Turn + 1);
        ok ->
            verify(Watch, Version, Turn, Changed);
        stop ->
            ok
    end.

%% Waits for `Ms'. The result is `stop' if the receiver has ended.
pause(Watch = #watch{receiver_monitor = ReceiverMonitor}, Ms) ->
    receive
        {'DOWN', ReceiverMonitor, process, _Pid, _Reason} ->
            ok = finish(Watch, ?CANCELLED),
            stop
    after Ms ->
        ok
    end.
