%% @doc The read version batcher.
%%
%% A node with a worker of a cluster has one process of this module for the
%% cluster. The process asks the Proxy for the read versions of the
%% transactions of the node. Several transactions share one request, so the
%% node and the Proxy exchange fewer messages. The process is modelled on
%% `readVersionBatcher' of `fdbclient/NativeAPI.actor.cpp' of FoundationDB
%% 7.3. The paper does not describe it.
%%
%% == Rule ==
%%
%% A request to the Proxy has only the transactions that asked before the
%% process sent the request. The Proxy gives a read version at or above the
%% commit version of every transaction that was acknowledged before the
%% request. The read version of each transaction is therefore at or above
%% the commit version of every transaction that was acknowledged before
%% this transaction asked. See "Read versions" in `docs/transactions.md'.
%%
%% == Batches ==
%%
%% <ol>
%% <li>A transaction that asks for a read version waits in the queue of its
%%   Proxy.</li>
%% <li>If fewer than `depth' requests to the Proxy are in progress, the
%%   process sends itself a message. When the message arrives, the process
%%   sends one request to the Proxy for the whole queue. The queue then has
%%   every transaction whose message arrived before.</li>
%% <li>If `depth' requests are in progress, the queue waits for an
%%   answer.</li>
%% </ol>
%%
%% The process does not wait for more transactions with a timer.
%% FoundationDB waits for up to 5 ms (`GRV_BATCH_TIMEOUT').
%%
%% The default of `depth' is 4. With 1, more transactions share a request,
%% and a transaction can wait for the time of a whole request before its own
%% request starts.
%%
%% == Epochs and failures ==
%%
%% <ul>
%% <li>A transaction names its Proxy. Each Proxy has its own queue, so a new
%%   epoch needs no change of the process.</li>
%% <li>If the Proxy stops, or the connection to its node ends, each
%%   transaction of the request gets an error, as without this process. The
%%   client library raises 1037.</li>
%% <li>If this process stops, the transactions that wait get the same
%%   error. While it does not run, `request/2' asks the Proxy without
%%   it.</li>
%% </ul>
-module(redwall_version_batcher).

-behaviour(gen_server).

-include("redwall_eta.hrl").
-eta_observe({state, [requests, read_versions]}).

-export([start/1, start_link/1, request/2, info/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-export_type([options/0]).

-type options() :: #{
    %% The registered name. Without it, the process has no name.
    name => atom(),
    %% The highest number of requests to one Proxy in progress.
    depth => pos_integer(),
    %% `late => true' plants a defect for the simulation: the answer to a
    %% request also goes to the transactions that asked after the process
    %% sent the request.
    late => boolean()
}.

-type proxy() :: gen_server:server_ref().

-define(DEPTH, 4).

-record(proxy, {
    %% The transactions that wait for a request, last one first.
    queue = [] :: [gen_server:from()],
    %% The number of requests in progress.
    active = 0 :: non_neg_integer(),
    %% Whether the message `{flush, Proxy}' is on its way.
    flush = false :: boolean()
}).

-record(state, {
    depth :: pos_integer(),
    late :: boolean(),
    %% The Proxies with a transaction that waits or a request in progress.
    proxies = #{} :: #{proxy() => #proxy{}},
    %% The requests in progress, each with its Proxy and its transactions.
    ids = gen_server:reqids_new() :: gen_server:request_id_collection(),
    %% The number of requests and of their transactions.
    requests = 0 :: non_neg_integer(),
    read_versions = 0 :: non_neg_integer()
}).

%% @doc Starts a process without a link to the caller. The function does not
%% use the option `name'.
-spec start(options()) -> {ok, pid()} | {error, term()}.
start(Options) ->
    gen_server:start(?MODULE, checked(Options), []).

%% @doc Starts the process with the name of the option `name'.
-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options = #{name := Name}) when is_atom(Name) ->
    gen_server:start_link({local, Name}, ?MODULE, checked(Options), []).

checked(Options) ->
    case maps:get(depth, Options, ?DEPTH) of
        Depth when is_integer(Depth), Depth > 0 -> Options#{depth => Depth};
        Depth -> error({badarg, {depth, Depth}})
    end.

%% @doc Sends the request of a transaction for a read version of `Proxy', and
%% does not wait. The answer has the form of the answer to
%% `redwall_epoch:read_version_request/1'. `Batcher' is a process of this
%% node. If it does not run, the function sends the request to the Proxy.
-spec request(atom() | pid(), proxy()) -> gen_server:request_id().
request(Batcher, Proxy) ->
    case is_running(Batcher) of
        true -> gen_server:send_request(Batcher, {read_version, Proxy});
        false -> redwall_epoch:read_version_request(Proxy)
    end.

is_running(Name) when is_atom(Name) ->
    whereis(Name) =/= undefined;
is_running(Pid) when is_pid(Pid) ->
    is_process_alive(Pid).

%% @doc Returns the number of requests to the Proxies (`requests') and the
%% number of transactions in these requests (`read_versions'), since the
%% start of the process.
-spec info(atom() | pid()) -> #{requests := non_neg_integer(), read_versions := non_neg_integer()}.
info(Batcher) ->
    gen_server:call(Batcher, info).

%% @private
init(Options = #{depth := Depth}) ->
    {ok, #state{depth = Depth, late = maps:get(late, Options, false)}}.

%% @private
handle_call({read_version, Proxy}, From, State) ->
    P = #proxy{queue = Queue} = proxy(Proxy, State),
    {noreply, schedule(Proxy, P#proxy{queue = [From | Queue]}, State)};
handle_call(info, _From, State = #state{requests = Requests, read_versions = ReadVersions}) ->
    {reply, #{requests => Requests, read_versions => ReadVersions}, State}.

%% @private
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
handle_info({flush, Proxy}, State) ->
    {noreply, send(Proxy, (proxy(Proxy, State))#proxy{flush = false}, State)};
handle_info(Message, State = #state{ids = Ids}) ->
    case gen_server:check_response(Message, Ids, true) of
        {Response, {Proxy, Froms}, Rest} ->
            {noreply, answered(Proxy, Froms, answer(Response), State#state{ids = Rest})};
        _NoResponse ->
            {noreply, State}
    end.

answer({reply, Answer}) ->
    Answer;
answer({error, {Reason, _Proxy}}) ->
    {error, Reason}.

answered(Proxy, Froms, Answer, State = #state{late = Late}) ->
    P = #proxy{active = Active, queue = Queue} = proxy(Proxy, State),
    ok = reply(lists:reverse(Froms), Answer),
    Ended = P#proxy{active = Active - 1},
    case Late of
        false ->
            schedule(Proxy, Ended, State);
        true ->
            ok = reply(lists:reverse(Queue), Answer),
            schedule(Proxy, Ended#proxy{queue = []}, State)
    end.

reply(Froms, Answer) ->
    lists:foreach(fun(From) -> gen_server:reply(From, Answer) end, Froms).

proxy(Proxy, #state{proxies = Proxies}) ->
    maps:get(Proxy, Proxies, #proxy{}).

%% Sends the message `flush' if the queue can have a request. Every
%% transaction whose message is in the mailbox before `flush' is in the
%% request.
schedule(Proxy, P = #proxy{queue = [_ | _], active = Active, flush = false}, State = #state{depth = Depth}) when
    Active < Depth
->
    self() ! {flush, Proxy},
    keep(Proxy, P#proxy{flush = true}, State);
schedule(Proxy, P, State) ->
    keep(Proxy, P, State).

%% Sends one request for the queue. The queue is empty only with the planted
%% defect `late'.
send(Proxy, P = #proxy{queue = []}, State) ->
    keep(Proxy, P, State);
send(Proxy, P = #proxy{queue = Queue, active = Active}, State = #state{ids = Ids}) ->
    Sent = gen_server:send_request(Proxy, read_version, {Proxy, Queue}, Ids),
    keep(Proxy, P#proxy{queue = [], active = Active + 1}, State#state{
        ids = Sent,
        requests = State#state.requests + 1,
        read_versions = State#state.read_versions + length(Queue)
    }).

%% Removes a Proxy without a transaction and without a request, for example
%% the Proxy of an ended epoch.
keep(Proxy, #proxy{queue = [], active = 0, flush = false}, State = #state{proxies = Proxies}) ->
    State#state{proxies = maps:remove(Proxy, Proxies)};
keep(Proxy, P, State = #state{proxies = Proxies}) ->
    State#state{proxies = Proxies#{Proxy => P}}.
