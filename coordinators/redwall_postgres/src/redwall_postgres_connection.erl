%% @doc The connection of one node to PostgreSQL, for one cluster of
%% redwall.
%%
%% The process has at most one connection, and performs one statement at a
%% time. It connects at the first statement, and connects again at the
%% next statement after an error of the connection.
%%
%% The functions of epgsql have no time limit for a statement. This process
%% runs each function in a helper process, and waits until the deadline of
%% the caller. At the deadline, it asks PostgreSQL to cancel the statement and
%% closes the connection. PostgreSQL can still perform the statement after
%% that. Without the request, a statement that waits for a standby server
%% would keep its server process after the end of the connection, and calls
%% that are repeated would use every connection of the server.
-module(redwall_postgres_connection).

-behaviour(gen_server).

-include_lib("epgsql/include/epgsql.hrl").

-export([start_link/2, query/4, deadline/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-export_type([deadline/0]).

%% A time of `erlang:monotonic_time(millisecond)'.
-type deadline() :: integer() | infinity.

-record(state, {
    options :: redwall_postgres:options(),
    connection :: pid() | undefined
}).

%% The time limit of epgsql for a connection, for a caller without a
%% deadline. epgsql does not accept `infinity'.
-define(CONNECT_TIMEOUT_MS, 60000).

%% The time limit for the request to cancel a statement.
-define(CANCEL_TIMEOUT_MS, 5000).

%% The settings of a session. PostgreSQL reports the end of a wait for a
%% standby server as a warning.
-define(SESSION,
    "SELECT set_config('default_transaction_isolation', 'read committed', false), "
    "set_config('client_min_messages', 'warning', false)"
).

-define(REQUIRED, [host, username, database]).
-define(OPTIONAL, [port, password, ssl, ssl_opts, tcp_opts]).

%% @doc Starts the process with the registered name `Name'. The process
%% does not connect at its start.
-spec start_link(atom(), redwall_postgres:options() | undefined) -> {ok, pid()} | {error, term()}.
start_link(_Name, undefined) ->
    {error, {missing_option, coordinator}};
start_link(Name, Options) when is_map(Options) ->
    case {?REQUIRED -- maps:keys(Options), maps:keys(Options) -- (?REQUIRED ++ ?OPTIONAL)} of
        {[], []} -> gen_server:start_link({local, Name}, ?MODULE, hide_password(Options), []);
        {[Missing | _], _} -> {error, {missing_option, Missing}};
        {[], Unknown} -> {error, {unknown_options, Unknown}}
    end.

%% A report of a crash has the state of the process, and not the result of
%% the function.
hide_password(Options = #{password := Password}) when not is_function(Password) ->
    Options#{password := fun() -> Password end};
hide_password(Options) ->
    Options.

%% @doc Performs the statement `Sql' with `epgsql:equery/3'. The function
%% returns an error at the deadline. The error `not_replicated' means that
%% PostgreSQL has performed the statement, and that its commit has not waited
%% for the standby server.
-spec query(atom(), iodata(), [term()], deadline()) -> epgsql:reply(tuple()) | {error, term()}.
query(Name, Sql, Parameters, Deadline) ->
    try
        gen_server:call(Name, {query, Sql, Parameters, Deadline}, remaining(Deadline))
    catch
        exit:{Reason, {gen_server, call, _}} -> {error, Reason}
    end.

%% @doc The deadline of a call that starts now with the time limit
%% `Timeout'.
-spec deadline(timeout()) -> deadline().
deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

remaining(infinity) -> infinity;
remaining(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

%% @private
init(Options) ->
    %% The process of epgsql is linked, and ends with the connection.
    process_flag(trap_exit, true),
    {ok, #state{options = Options}}.

%% @private
handle_call({query, Sql, Parameters, Deadline}, _From, State0) ->
    %% The caller of a statement that waited until its deadline has gone.
    case remaining(Deadline) of
        0 ->
            {reply, {error, timeout}, State0};
        _ ->
            case connect(closed(State0), Deadline) of
                {ok, State = #state{connection = Connection}} ->
                    case run(fun() -> replicated_query(Connection, Sql, Parameters) end, Deadline) of
                        {ok, Result} -> {reply, Result, State};
                        {error, timeout} -> {reply, {error, timeout}, cancel(State)};
                        {error, Reason} -> {reply, {error, Reason}, disconnect(State)}
                    end;
                {error, Reason, State} ->
                    {reply, {error, Reason}, State}
            end
    end.

%% @private
handle_cast(_Message, State) ->
    {noreply, State}.

%% @private
handle_info({'EXIT', Connection, _Reason}, State = #state{connection = Connection}) ->
    {noreply, State#state{connection = undefined}};
handle_info(_Message, State) ->
    {noreply, State}.

%% @private
terminate(_Reason, State) ->
    _ = disconnect(State),
    ok.

%% The end of the connection can be in the mailbox behind the call.
closed(State = #state{connection = undefined}) ->
    State;
closed(State = #state{connection = Connection}) ->
    receive
        {'EXIT', Connection, _Reason} -> State#state{connection = undefined}
    after 0 -> State
    end.

connect(State = #state{connection = undefined, options = Options}, Deadline) ->
    {ok, Connection} = epgsqla:start_link(),
    Connected = State#state{connection = Connection},
    #{host := Host, username := Username} = Options,
    Password = maps:get(password, Options, ""),
    %% `codecs' is empty, so that epgsql does not read the types of
    %% extensions at each connection.
    More = (maps:without([host, username, password], Options))#{
        timeout => ?CONNECT_TIMEOUT_MS,
        codecs => [],
        application_name => "redwall"
    },
    case run(fun() -> epgsql:connect(Connection, Host, Username, Password, More) end, Deadline) of
        {ok, {ok, Connection}} -> set_session(Connected, Deadline);
        {ok, {error, Reason}} -> {error, Reason, disconnect(Connected)};
        {error, Reason} -> {error, Reason, disconnect(Connected)}
    end;
connect(State, _Deadline) ->
    {ok, State}.

set_session(State = #state{connection = Connection}, Deadline) ->
    case run(fun() -> epgsql:equery(Connection, ?SESSION) end, Deadline) of
        {ok, {ok, _Columns, [_Row]}} -> {ok, State};
        {ok, {error, Reason}} -> {error, Reason, disconnect(State)};
        {error, Reason} -> {error, Reason, disconnect(State)}
    end.

%% Performs the statement, and examines the warnings of its commit. The
%% process of epgsql sends a warning before the result, so the warning is in
%% the mailbox of the caller when the result arrives.
replicated_query(Connection, Sql, Parameters) ->
    _ = epgsql:set_notice_receiver(Connection, self()),
    Result = epgsql:equery(Connection, Sql, Parameters),
    case wait_was_canceled(Connection) of
        true -> {error, not_replicated};
        false -> Result
    end.

%% The name of the function of PostgreSQL that waits for the standby server
%% identifies the warning. The text depends on the language of the server.
wait_was_canceled(Connection) ->
    receive
        {epgsql, Connection, {notice, #error{extra = Extra}}} ->
            lists:member({routine, <<"SyncRepWaitForLSN">>}, Extra) orelse wait_was_canceled(Connection)
    after 0 -> false
    end.

%% Asks PostgreSQL to cancel the statement, and closes the connection. The
%% request uses a connection of its own, so another process waits for it.
cancel(State = #state{connection = undefined}) ->
    State;
cancel(State = #state{connection = Connection}) ->
    unlink(Connection),
    _ = spawn(fun() ->
        ok = epgsql:cancel(Connection),
        %% The answer arrives after the process has sent the request.
        _ = catch gen_server:call(Connection, get_backend_pid, ?CANCEL_TIMEOUT_MS),
        exit(Connection, kill)
    end),
    closed(State),
    State#state{connection = undefined}.

disconnect(State = #state{connection = undefined}) ->
    State;
disconnect(State = #state{connection = Connection}) ->
    %% The process of epgsql can wait for the socket, so it does not answer
    %% a request to stop.
    unlink(Connection),
    exit(Connection, kill),
    closed(State),
    State#state{connection = undefined}.

%% Runs `Fun' in a helper process until the deadline.
run(Fun, Deadline) ->
    {Pid, Monitor} = spawn_monitor(fun() -> exit({?MODULE, Fun()}) end),
    receive
        {'DOWN', Monitor, process, Pid, {?MODULE, Result}} -> {ok, Result};
        {'DOWN', Monitor, process, Pid, Reason} -> {error, Reason}
    after remaining(Deadline) ->
        exit(Pid, kill),
        demonitor(Monitor, [flush]),
        {error, timeout}
    end.
