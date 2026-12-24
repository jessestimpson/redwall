%% @doc The coordinated state of redwall in a PostgreSQL database.
%%
%% This module is a backend of the coordinated state
%% (`redwall_cstate_backend'). PostgreSQL stores the election of the
%% ClusterController and the log system of each epoch. No commit of a
%% transaction of redwall uses PostgreSQL.
%%
%% == Example ==
%%
%% On each node of the cluster:
%%
%% ```
%% {ok, _} = application:ensure_all_started(redwall_postgres),
%% {ok, _} = redwall:start_cluster(main, #{
%%     coordinators => redwall_postgres:coordinators(<<"main">>),
%%     coordinator => #{
%%         host => "db.example.com",
%%         username => "app",
%%         password => fun() -> os:getenv("DB_PASSWORD") end,
%%         database => "app"
%%     },
%%     worker => #{candidate => #{min_workers => 2}},
%%     storage => #{}
%% }).
%% '''
%%
%% The key `coordinator' has the options of the connection of the node to
%% PostgreSQL (`options()'). Each node that runs a role of the cluster
%% needs the key. redwall does not send the options to another node. The
%% configuration of a cluster is in the state of a supervisor, which can
%% be in a report of a crash, so give the password as a function.
%%
%% == Table ==
%%
%% The table `redwall_coordinated_state' has one row for each cluster:
%%
%% <ul>
%% <li>`cluster': the argument of `coordinators/1'. Two clusters with one
%%   name in one database are the same cluster.</li>
%% <li>`version': the number of changes of the row.</li>
%% <li>`state': the coordinated state, in the external term format.</li>
%% </ul>
%%
%% The module creates the table when the table does not exist. A role
%% without the privilege to create a table needs a table that exists:
%%
%% ```
%% CREATE TABLE redwall_coordinated_state (
%%     cluster text PRIMARY KEY,
%%     version bigint NOT NULL,
%%     state bytea NOT NULL
%% )
%% '''
%%
%% == Reads and proposals ==
%%
%% A read is one `SELECT' on the primary server. A standby server can be
%% behind the primary server, so the module returns
%% `{error, not_primary}' for a standby server.
%%
%% A proposal reads the row, computes the new state with
%% `redwall_cstate:transition/2', and writes the state with one `UPDATE'
%% that compares the version. If another node has changed the row after
%% the read, the proposal starts again. The module holds no lock between
%% two statements, so a node that stops during a proposal does not block
%% another node.
%%
%% The `UPDATE' sets `synchronous_commit' to `on' for its transaction if
%% the setting is lower, because an acknowledged state must be on the disk
%% of the server.
%%
%% == Requirements for PostgreSQL ==
%%
%% <ul>
%% <li>Every node of the cluster connects to the same primary server.</li>
%% <li>PostgreSQL does not lose a commit that it has acknowledged, also at
%%   a failover. A failover to an asynchronous standby can lose a commit,
%%   and two epochs can then have one number. Use synchronous replication
%%   with a failover.</li>
%% <li>At most one server accepts writes at a time.</li>
%% <li>Only trusted roles write the table. The module decodes the state
%%   with `binary_to_term/1'.</li>
%% </ul>
%%
%% == Limitations ==
%%
%% <ul>
%% <li>Each node has one connection for each cluster. A call waits for the
%%   call before it.</li>
%% <li>Nodes with two versions of redwall apply the values with two
%%   versions of `redwall_cstate:transition/2'. A change of that function
%%   needs a stop of the cluster.</li>
%% <li>`redwall_status:status/1' reports 0 coordinators, and does not
%%   examine the fault tolerance of PostgreSQL.</li>
%% </ul>
-module(redwall_postgres).

-behaviour(redwall_cstate_backend).

-include_lib("epgsql/include/epgsql.hrl").

-export([coordinators/1]).
%% The callbacks of `redwall_cstate_backend'.
-export([read/2, propose/3]).
-export([start_cluster/3, cluster_arg/2]).

-export_type([options/0, arg/0]).

%% The options of the connection to PostgreSQL. `host', `username' and
%% `database' are required. The meaning of each option is the meaning in
%% `epgsql:connect/1'.
-type options() :: #{
    host := epgsql:host(),
    port => inet:port_number(),
    username := string(),
    password => epgsql:password(),
    database := string(),
    ssl => boolean() | required,
    ssl_opts => [ssl:tls_client_option()],
    tcp_opts => [gen_tcp:option()]
}.

%% The argument of the backend: the name of the cluster in the table, or,
%% for the processes of a cluster, the registered name of the connection of
%% the node (`redwall_postgres_connection') and the name in the table.
-type arg() :: binary() | {Connection :: atom(), binary()}.

%% The result has one row, also when the table has no row of the cluster.
-define(SELECT,
    "SELECT pg_is_in_recovery(), s.version, s.state FROM (SELECT 1) AS one "
    "LEFT JOIN redwall_coordinated_state AS s ON s.cluster = $1"
).

-define(CREATE,
    "CREATE TABLE IF NOT EXISTS redwall_coordinated_state ("
    "cluster text PRIMARY KEY, version bigint NOT NULL, state bytea NOT NULL)"
).

%% `remote_apply' is the only setting above `on'.
-define(DURABLE,
    " RETURNING set_config('synchronous_commit', "
    "CASE current_setting('synchronous_commit') WHEN 'remote_apply' THEN 'remote_apply' ELSE 'on' END, true)"
).

-define(INSERT,
    "INSERT INTO redwall_coordinated_state (cluster, version, state) VALUES ($1, 1, $2) "
    "ON CONFLICT (cluster) DO NOTHING" ?DURABLE
).

-define(UPDATE,
    "UPDATE redwall_coordinated_state SET version = version + 1, state = $3 "
    "WHERE cluster = $1 AND version = $2" ?DURABLE
).

%% @doc The value of the key `coordinators' of `redwall:start_cluster/2'.
%% `Cluster' is the name of the cluster in the table, and is equal on every
%% node.
-spec coordinators(binary()) -> redwall_cstate:servers().
coordinators(Cluster) when is_binary(Cluster) ->
    {backend, ?MODULE, Cluster}.

%% @private
%% The connection of this node. The process starts also when PostgreSQL
%% does not run.
-spec start_cluster(redwall_cluster:name(), redwall_cluster:config(), arg()) -> [supervisor:child_spec()].
start_cluster(Name, Config, Cluster) when is_binary(Cluster) ->
    Options = maps:get(coordinator, Config, undefined),
    [#{id => ?MODULE, start => {redwall_postgres_connection, start_link, [connection(Name), Options]}}].

%% @private
-spec cluster_arg(redwall_cluster:name(), arg()) -> arg().
cluster_arg(Name, Cluster) when is_binary(Cluster) ->
    {connection(Name), Cluster}.

connection(Name) ->
    list_to_atom("redwall_postgres_" ++ atom_to_list(Name)).

%% @doc Reads the coordinated state from the primary server.
-spec read(arg(), timeout()) -> {ok, redwall_cstate:state()} | {error, term()}.
read(Arg, Timeout) ->
    case read_row(Arg, redwall_postgres_connection:deadline(Timeout)) of
        {ok, _Version, State} -> {ok, State};
        {error, Reason} -> {error, Reason}
    end.

%% @doc Applies `Value' to the coordinated state. The function can apply a
%% value and return an error. redwall then proposes the value again. See
%% `redwall_cstate_backend'.
-spec propose(arg(), redwall_cstate:value(), timeout()) -> redwall_cstate:reply() | {error, term()}.
propose(Arg, Value, Timeout) ->
    propose_until(Arg, Value, redwall_postgres_connection:deadline(Timeout)).

propose_until(Arg, Value, Deadline) ->
    case read_row(Arg, Deadline) of
        {ok, Version, State} ->
            case redwall_cstate:transition(Value, State) of
                {State, Reply} ->
                    %% The value does not change the state, so the reply is
                    %% the reply at the time of the read.
                    Reply;
                {NewState, Reply} ->
                    case write_row(Arg, Version, NewState, Deadline) of
                        ok -> Reply;
                        changed -> propose_until(Arg, Value, Deadline);
                        {error, Reason} -> {error, Reason}
                    end
            end;
        {error, Reason} ->
            {error, Reason}
    end.

%% The version is `none' if the table has no row of the cluster.
read_row(Arg = {Connection, Cluster}, Deadline) ->
    case redwall_postgres_connection:query(Connection, ?SELECT, [Cluster], Deadline) of
        {ok, _Columns, [{true, _Version, _State}]} ->
            {error, not_primary};
        {ok, _Columns, [{false, null, null}]} ->
            {ok, none, redwall_cstate:initial()};
        {ok, _Columns, [{false, Version, State}]} ->
            {ok, Version, binary_to_term(State)};
        {error, #error{codename = undefined_table}} ->
            case create_table(Connection, Deadline) of
                ok -> read_row(Arg, Deadline);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} ->
            {error, reason(Reason)}
    end.

%% Two nodes can create the table at the same time. One of them can then
%% get the error `unique_violation' or `duplicate_table', also with
%% `IF NOT EXISTS'.
create_table(Connection, Deadline) ->
    case redwall_postgres_connection:query(Connection, ?CREATE, [], Deadline) of
        {ok, _Columns, _Rows} -> ok;
        {error, #error{codename = unique_violation}} -> ok;
        {error, #error{codename = duplicate_table}} -> ok;
        {error, Reason} -> {error, reason(Reason)}
    end.

%% Writes the state if the row still has the version `Version'. The result
%% `changed' means that another proposal has changed the row.
write_row({Connection, Cluster}, none, State, Deadline) ->
    written(redwall_postgres_connection:query(Connection, ?INSERT, [Cluster, term_to_binary(State)], Deadline));
write_row({Connection, Cluster}, Version, State, Deadline) ->
    written(redwall_postgres_connection:query(Connection, ?UPDATE, [Cluster, Version, term_to_binary(State)], Deadline)).

written({ok, 1, _Columns, _Rows}) -> ok;
written({ok, 0, _Columns, _Rows}) -> changed;
written({error, Reason}) -> {error, reason(Reason)}.

reason(#error{codename = Name, message = Message}) -> {postgres, Name, Message};
reason(Reason) -> Reason.
