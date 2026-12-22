%% @doc Reads the version of each StorageServer for the process of an
%% epoch. See "Measurement" in `docs/commit-rate.md'.
%%
%% The process of an epoch ({@link redwall_epoch}) starts one sampler and
%% monitors it. Every `sample_ms', the sampler sends the request `stored' to
%% each StorageServer, all at the same time. It sends no second request to
%% a StorageServer that has not answered, until 1 s after the first one.
%% The sampler gives each answer to the process of the epoch with a
%% message, so a StorageServer that does not answer delays neither the
%% process of the epoch nor the samples of the others.
%%
%% The sampler stops when the process of the epoch stops.
-module(redwall_sampler).

-behaviour(gen_server).

-include("redwall_eta.hrl").

-export([start/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-export_type([options/0]).

-define(SAMPLE_MS, 100).
-define(ANSWER_US, 1000000).

%% The sampler sends these messages to the process `epoch' with
%% `gen_server:cast/2':
%%
%% `{storages, Pids}', when the list of the StorageServers has changed
%% `{sample, Pid, Result, Time}', with the result of
%%   `redwall_storage:stored/2' and the time of its arrival in microseconds
-type options() :: #{
    epoch := pid(),
    storages := fun(() -> [pid()] | undefined),
    sample_ms => pos_integer(),
    _ => _
}.

-record(state, {
    epoch :: pid(),
    monitor :: reference(),
    storages :: fun(() -> [pid()] | undefined),
    sample_ms :: pos_integer(),
    known = [] :: [pid()],
    requests :: gen_server:request_id_collection(),
    %% The time of the request without an answer to each StorageServer.
    asked = #{} :: #{pid() => integer()}
}).

%% @doc Starts a sampler without a link to the caller.
-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options) ->
    gen_server:start(?MODULE, Options, []).

%% @private
init(Options = #{epoch := Epoch, storages := Storages}) ->
    State = #state{
        epoch = Epoch,
        monitor = monitor(process, Epoch),
        storages = Storages,
        sample_ms = maps:get(sample_ms, Options, ?SAMPLE_MS),
        requests = gen_server:reqids_new()
    },
    {ok, wait(State)}.

%% @private
handle_call(_Request, _From, State) ->
    {reply, {error, unknown_request}, State}.

%% @private
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
handle_info(sample, State) ->
    {noreply, wait(ask(State))};
handle_info({'DOWN', Monitor, process, _Epoch, _Reason}, State = #state{monitor = Monitor}) ->
    {stop, normal, State};
handle_info(Message, State = #state{requests = Requests}) ->
    case gen_server:check_response(Message, Requests, true) of
        {{reply, Result}, Storage, Rest} ->
            ok = gen_server:cast(State#state.epoch, {sample, Storage, Result, now_us()}),
            {noreply, answered(Storage, State#state{requests = Rest})};
        {{error, _Reason}, Storage, Rest} ->
            {noreply, answered(Storage, State#state{requests = Rest})};
        _NoRequestOrNoReply ->
            {noreply, State}
    end.

answered(Storage, State = #state{asked = Asked}) ->
    State#state{asked = maps:remove(Storage, Asked)}.

wait(State = #state{sample_ms = SampleMs}) ->
    _ = erlang:send_after(SampleMs, self(), sample),
    State.

%% The list is `undefined' before the worker of the node has received
%% information about the database.
ask(State = #state{storages = Storages}) ->
    case Storages() of
        undefined -> State;
        Pids -> ask_each(Pids, now_us(), report_list(lists:sort(Pids), State))
    end.

report_list(Pids, State = #state{known = Pids}) ->
    State;
report_list(Pids, State = #state{epoch = Epoch, asked = Asked}) ->
    ok = gen_server:cast(Epoch, {storages, Pids}),
    State#state{known = Pids, asked = maps:with(Pids, Asked)}.

ask_each([], _Now, State) ->
    State;
ask_each([Storage | Rest], Now, State = #state{requests = Requests, asked = Asked}) ->
    case Asked of
        #{Storage := Since} when Now - Since < ?ANSWER_US ->
            ask_each(Rest, Now, State);
        _ ->
            Sent = gen_server:send_request(Storage, stored, Storage, Requests),
            ask_each(Rest, Now, State#state{requests = Sent, asked = Asked#{Storage => Now}})
    end.

now_us() ->
    erlang:monotonic_time(microsecond).
