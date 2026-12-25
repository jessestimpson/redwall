%% @private
%% @doc The operations of a transaction that wait, and their futures.
%%
%% An operation is one of these terms (`operation()'):
%%
%% <ul>
%% <li>`{done, Result}': the operation has its result.</li>
%% <li>`{version, Continue}': the operation waits for the read version of
%%   its transaction.</li>
%% <li>`{request, RequestId, Deadline, Continue}': the operation has sent a
%%   request to a process, and waits for the answer until `Deadline'.</li>
%% <li>`{sleep, Deadline, Continue}': the operation waits until
%%   `Deadline'.</li>
%% </ul>
%%
%% `Continue' is a function that takes the answer and returns the next
%% operation, or raises an error. `run/2' performs an operation and waits
%% for its result. `start/2' returns the result of a `done' operation, and
%% a future for another operation.
%%
%% The future is `{redwall_future, Reference, {redwall_tx, Table, N}}'. The
%% table of the transaction has these rows for the futures:
%%
%% <ul>
%% <li>`{{future, N}, Reference, Pid, State}': `Pid' is the process that
%%   started the operation. `State' is an operation, or `{failed, Reason}'.
%%   `N' gives the order of the futures. A reset of the transaction starts
%%   `N' again, so a reader compares the reference.</li>
%% <li>`{{version_request, Pid}, RequestId, Deadline}': the process has
%%   asked for the read version, and has not received it.</li>
%% </ul>
%%
%% No process works on a future in the background. The process that started
%% the operation receives the answers, so only that process can advance the
%% future. It does so in `wait/2', `is_ready/1' and `wait_any/2'. When the
%% read version arrives, `advance_version/2' continues every operation of
%% the process that waits for it. The requests of these operations are
%% therefore sent together.
%%
%% `abandon/1' ends the requests of the process for a transaction. An answer
%% that arrives after that does not reach the mailbox of the process.
-module(redwall_future).

-include("redwall_eta.hrl").

-export([then/2, attempt/2, request/3, sleep/1, read_version/2]).
-export([run/2, start/2, abandon/1]).
-export([wait/2, is_ready/1, get_error/1, get/1, cancel/1, wait_any/2]).
-export([deadline/1, left/1]).

-export_type([future/0, operation/0, answer/0]).

-type future() :: {redwall_future, reference(), {redwall_tx, ets:tid(), pos_integer()}}.
-type deadline() :: integer() | infinity.
-type answer() :: {reply, term()} | {error, term()} | timeout.
-type version_answer() :: {ok, redwall_cstate:version()} | error.
-type operation() ::
    {done, term()}
    | {version, fun((version_answer()) -> operation())}
    | {request, gen_server:request_id(), deadline(), fun((answer()) -> operation())}
    | {sleep, deadline(), fun((ok) -> operation())}.

-define(TIMEOUT_MS, 5000).
-define(TRANSACTION_CANCELLED, 1025).
-define(PROCESS_BEHIND, 1037).
-define(OPERATION_CANCELLED, 1101).
-define(FUTURE_NOT_SET, 2015).

%% @doc Continues with `Fun' after the result of the operation.
-spec then(operation(), fun((term()) -> operation())) -> operation().
then({done, Result}, Fun) ->
    Fun(Result);
then(Operation, Fun) ->
    wrap(Operation, fun(Next) -> then(Next(), Fun) end).

%% @doc Performs the operation that `Fun' returns. After an error of `Fun'
%% or of a later step of the operation, calls `OnError' with the reason, and
%% raises the error again.
-spec attempt(fun(() -> operation()), fun((term()) -> ok)) -> operation().
attempt(Fun, OnError) ->
    try Fun() of
        {done, Result} ->
            {done, Result};
        Operation ->
            wrap(Operation, fun(Next) -> attempt(Next, OnError) end)
    catch
        error:Reason ->
            ok = OnError(Reason),
            error(Reason)
    end.

%% `Around' gets each next step as a function without an argument.
wrap({version, Continue}, Around) ->
    {version, fun(Answer) -> Around(fun() -> Continue(Answer) end) end};
wrap({request, Id, Deadline, Continue}, Around) ->
    {request, Id, Deadline, fun(Answer) -> Around(fun() -> Continue(Answer) end) end};
wrap({sleep, Deadline, Continue}, Around) ->
    {sleep, Deadline, fun(Answer) -> Around(fun() -> Continue(Answer) end) end}.

%% @doc An operation that waits for the answer to a request that is sent.
-spec request(gen_server:request_id(), timeout(), fun((answer()) -> operation())) -> operation().
request(Id, Timeout, Continue) ->
    {request, Id, deadline(Timeout), Continue}.

%% @doc An operation with the result `ok' after `Ms'.
-spec sleep(non_neg_integer()) -> operation().
sleep(Ms) ->
    {sleep, deadline(Ms), fun(ok) -> {done, ok} end}.

%% @doc The read version of the transaction. `Send' sends the request to the
%% Proxy. The operations of one process use one request.
-spec read_version(ets:tid(), fun(() -> gen_server:request_id())) -> operation().
read_version(Table, Send) ->
    case ets:lookup(Table, read_version) of
        [{_, Version}] ->
            {done, Version};
        [] ->
            _ =
                ets:member(Table, {version_request, self()}) orelse
                    ets:insert(Table, {{version_request, self()}, Send(), deadline(?TIMEOUT_MS)}),
            {version, fun version_result/1}
    end.

version_result({ok, Version}) ->
    {done, Version};
version_result(error) ->
    error({redwall_error, ?PROCESS_BEHIND}).

%% @doc Performs the operation, and returns its result or raises its error.
-spec run(ets:tid(), operation()) -> term().
run(_Table, {done, Result}) ->
    Result;
run(Table, {version, Continue}) ->
    ok = advance_version(Table, infinity),
    run(Table, Continue(version_answer(Table)));
run(Table, Operation) ->
    {ok, Next} = step(Operation, infinity),
    run(Table, Next()).

%% @doc Returns the result of a `done' operation, and a future for another
%% operation.
-spec start(ets:tid(), operation()) -> term() | future().
start(_Table, {done, Result}) ->
    Result;
start(Table, Operation) ->
    N = ets:update_counter(Table, seq, 1),
    Ref = make_ref(),
    true = ets:insert(Table, {{future, N}, Ref, self(), Operation}),
    {redwall_future, Ref, {redwall_tx, Table, N}}.

%% @doc Ends the requests of the caller for the transaction. The answers do
%% not reach the caller.
-spec abandon(ets:tid()) -> ok.
abandon(Table) ->
    Request = {version_request, self()},
    ok = abandon_requests([Id || {_, Id, _} <- ets:lookup(Table, Request)]),
    true = ets:delete(Table, Request),
    Waiting = {{future, '_'}, '_', self(), {request, '$1', '_', '_'}},
    abandon_requests(ets:select(Table, [{Waiting, [], ['$1']}])).

abandon_requests([]) ->
    ok;
abandon_requests([Id | Ids]) ->
    _ = gen_server:receive_response(Id, 0),
    abandon_requests(Ids).

%% @doc Waits for the result of the future, for at most `Timeout'.
-spec wait(future(), timeout()) -> term().
wait(Future, Timeout) ->
    case advance(Future, deadline(Timeout)) of
        {done, Result} ->
            Result;
        {failed, Reason} ->
            error(Reason);
        {not_owner, Pid} ->
            error({not_owner, Pid});
        _Waiting ->
            error({timeout, Future})
    end.

%% @doc Whether the future has a result or an error. In the process that
%% started the operation, the function receives the answers that have
%% arrived.
-spec is_ready(future()) -> boolean().
is_ready(Future) ->
    case advance(Future, deadline(0)) of
        {done, _Result} ->
            true;
        {failed, _Reason} ->
            true;
        _Waiting ->
            false
    end.

-spec get_error(future()) -> ok | term().
get_error(Future) ->
    case state_of(Future) of
        {done, _Result} ->
            ok;
        {failed, Reason} ->
            Reason;
        _Waiting ->
            {redwall_error, ?FUTURE_NOT_SET}
    end.

%% @doc The result of a ready future.
-spec get(future()) -> term().
get(Future) ->
    case state_of(Future) of
        {done, Result} ->
            Result;
        {failed, Reason} ->
            error(Reason);
        _Waiting ->
            error({redwall_error, ?FUTURE_NOT_SET})
    end.

%% @doc Gives a future that is not ready the error 1101.
-spec cancel(future()) -> ok.
cancel(Future) ->
    case state(Future) of
        {_Pid, {Ended, _}} when Ended =:= done; Ended =:= failed ->
            ok;
        {Pid, Operation} ->
            _ = Pid =:= self() andalso abandon_requests(request_ids(Operation)),
            store(Future, {failed, {redwall_error, ?OPERATION_CANCELLED}})
    end.

request_ids({request, Id, _Deadline, _Continue}) ->
    [Id];
request_ids(_Operation) ->
    [].

%% @doc Waits until one of the futures has an answer to receive, or for at
%% most `Timeout'. The caller then examines the futures again.
-spec wait_any([future()], timeout()) -> ok.
wait_any(Futures, Timeout) ->
    Events = lists:usort([Event || Future <- Futures, Event <- event(Future)]),
    Until = lists:min([deadline(Timeout) | [Deadline || {_, Deadline, _} <- Events]]),
    Requests = lists:foldl(
        fun
            ({{request, Id}, _Deadline, Label}, Ids) -> gen_server:reqids_add(Id, Label, Ids);
            ({sleep, _Deadline, _Label}, Ids) -> Ids
        end,
        gen_server:reqids_new(),
        Events
    ),
    case gen_server:wait_response(Requests, left(Until), true) of
        no_request ->
            sleep_until(Until);
        timeout ->
            ok;
        {Answer, {version, Table}, _Rest} ->
            version_arrived(Table, Answer);
        {Answer, {future, Future}, _Rest} ->
            {_Pid, {request, _Id, _Deadline, Continue}} = state(Future),
            store(Future, continue(Continue, Answer))
    end.

%% What the future waits for in this process. Several futures can wait for
%% one read version.
event(Future = {redwall_future, _Ref, {redwall_tx, Table, _N}}) ->
    Self = self(),
    case state(Future) of
        {Self, {request, Id, Deadline, _Continue}} ->
            [{{request, Id}, Deadline, {future, Future}}];
        {Self, {sleep, Deadline, _Continue}} ->
            [{sleep, Deadline, Future}];
        {Self, {version, _Continue}} ->
            [{{request, Id}, Deadline, {version, Table}} || {_, Id, Deadline} <- ets:lookup(Table, {version_request, Self})];
        _ ->
            []
    end.

%% Advances the future until it has a result or an error, or until `End'.
%% Returns the state of the future.
advance(Future = {redwall_future, _Ref, {redwall_tx, Table, _N}}, End) ->
    Self = self(),
    case state(Future) of
        {_Pid, State = {Ended, _}} when Ended =:= done; Ended =:= failed ->
            State;
        {Pid, _Operation} when Pid =/= Self ->
            {not_owner, Pid};
        {Self, Operation = {version, _Continue}} ->
            case advance_version(Table, End) of
                ok ->
                    advance(Future, End);
                timeout ->
                    Operation
            end;
        {Self, Operation} ->
            advance_steps(Future, Operation, End)
    end.

%% The table gets the new state after each step, because a step can raise
%% an error of another class, and a function can use the future in a step.
advance_steps(Future, Operation, End) ->
    case step(Operation, End) of
        {ok, Next} ->
            ok = store(Future, continue(fun(ok) -> Next() end, ok)),
            advance(Future, End);
        timeout ->
            Operation
    end.

%% Waits for the event of one step until `End'. Returns the next step as a
%% function.
step({request, Id, Deadline, Continue}, End) ->
    case gen_server:wait_response(Id, left(min(Deadline, End))) of
        timeout when Deadline =< End ->
            %% The answer can arrive before the end of the request.
            Answer = gen_server:receive_response(Id, 0),
            {ok, fun() -> Continue(Answer) end};
        timeout ->
            timeout;
        Answer ->
            {ok, fun() -> Continue(Answer) end}
    end;
step({sleep, Deadline, Continue}, End) ->
    ok = sleep_until(min(Deadline, End)),
    case Deadline =< End orelse left(Deadline) =:= 0 of
        true ->
            {ok, fun() -> Continue(ok) end};
        false ->
            timeout
    end.

%% Waits for the read version until `End'. The result is `ok' if the
%% process has no request for the read version.
advance_version(Table, End) ->
    case ets:lookup(Table, {version_request, self()}) of
        [] ->
            ok;
        [{_, Id, Deadline}] ->
            case step({request, Id, Deadline, fun(Answer) -> version_arrived(Table, Answer) end}, End) of
                {ok, Next} ->
                    Next();
                timeout ->
                    timeout
            end
    end.

%% Stores the read version, and continues the operations of this process
%% that wait for it, in the order of their start. Another process can have
%% stored a read version before. The transaction has one read version.
version_arrived(Table, Answer) ->
    true = ets:delete(Table, {version_request, self()}),
    _ =
        case Answer of
            {reply, {ok, Version}} -> ets:insert_new(Table, {read_version, Version});
            _ -> false
        end,
    Waiting = {{future, '$1'}, '$2', self(), {version, '$3'}},
    Futures = ets:select(Table, [{Waiting, [], [{{'$1', '$2', '$3'}}]}]),
    continue_each(Futures, Table, version_answer(Table)).

continue_each([], _Table, _Answer) ->
    ok;
continue_each([{N, Ref, Continue} | Futures], Table, Answer) ->
    ok = store({redwall_future, Ref, {redwall_tx, Table, N}}, continue(Continue, Answer)),
    continue_each(Futures, Table, Answer).

version_answer(Table) ->
    case ets:lookup(Table, read_version) of
        [{_, Version}] ->
            {ok, Version};
        [] ->
            error
    end.

continue(Continue, Answer) ->
    try
        Continue(Answer)
    catch
        error:Reason ->
            {failed, Reason}
    end.

%% A future of a transaction that is reset, cancelled or deleted has no
%% row, and has the error 1025.
state({redwall_future, Ref, {redwall_tx, Table, N}}) ->
    try ets:lookup(Table, {future, N}) of
        [{_, Ref, Pid, State}] ->
            {Pid, State};
        _ ->
            {none, {failed, {redwall_error, ?TRANSACTION_CANCELLED}}}
    catch
        error:badarg ->
            {none, {failed, {redwall_error, ?TRANSACTION_CANCELLED}}}
    end.

state_of(Future) ->
    {_Pid, State} = state(Future),
    State.

store({redwall_future, _Ref, {redwall_tx, Table, N}}, State) ->
    _ = ets:update_element(Table, {future, N}, {4, State}),
    ok.

%% @doc The time in milliseconds at which `Timeout' ends.
-spec deadline(timeout()) -> deadline().
deadline(infinity) ->
    infinity;
deadline(Timeout) ->
    erlang:monotonic_time(millisecond) + Timeout.

%% @doc The time until the deadline.
-spec left(deadline()) -> timeout().
left(infinity) ->
    infinity;
left(Deadline) ->
    max(0, Deadline - erlang:monotonic_time(millisecond)).

sleep_until(Deadline) ->
    case left(Deadline) of
        0 ->
            ok;
        Ms ->
            timer:sleep(Ms)
    end.
