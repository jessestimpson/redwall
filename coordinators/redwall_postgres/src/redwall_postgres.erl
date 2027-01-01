%% @doc The coordinated state of redwall in a PostgreSQL database.
%%
%% This module is a backend of the coordinated state
%% (`redwall_cstate_backend'). PostgreSQL stores the election of the
%% ClusterController, the log system of each epoch and the version limit. No
%% commit of a transaction of redwall waits for PostgreSQL. Commits continue for a
%% limited time while PostgreSQL does not run: see "Version limit" in
%% `redwall_sequencer'.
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
%%   name in one table are the same cluster.</li>
%% <li>`version': the number of changes of the row.</li>
%% <li>`state': the coordinated state, in the external term format.</li>
%% </ul>
%%
%% The table is in the schema `public'. `coordinators/2' gives another
%% schema, which must exist. The statements name the schema, so the setting
%% `search_path' of a role does not select the table. Two nodes with two
%% tables would be two clusters.
%%
%% The module creates the table when the table does not exist. A role
%% without the privilege to create a table needs a table that exists:
%%
%% ```
%% CREATE TABLE public.redwall_coordinated_state (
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
%% With synchronous replication (`synchronous_standby_names' is not empty),
%% a read also writes a message to the write-ahead log, and its transaction
%% waits for the standby server. The wait is necessary for two reasons:
%%
%% <ul>
%% <li>PostgreSQL commits a change on the primary server before the change
%%   is on the standby server. If the wait of the change ends early, for
%%   example at a restart of the primary server, other transactions see a
%%   change that a failover loses. The commit of the read is after the
%%   change in the log, so the read returns the change only when the standby
%%   server has it.</li>
%% <li>A primary server that a failover has replaced can still run. Its
%%   reads get no confirmation from a standby server, so they return
%%   `{error, timeout}' and not an old state.</li>
%% </ul>
%%
%% A proposal reads the row, computes the new state with
%% `redwall_cstate:transition/2', and writes the state with one `UPDATE'
%% that compares the version. If another node has changed the row after
%% the read, the proposal starts again. The module holds no lock between
%% two statements, so a node that stops during a proposal does not block
%% another node.
%%
%% The comparison of the version is atomic at each isolation level of
%% PostgreSQL. The connection uses `read committed', also if the role or the
%% database has another default. A higher level gives the error
%% `serialization_failure' where `read committed' compares the version again.
%%
%% The `UPDATE' sets `synchronous_commit' to `on' for its transaction if
%% the setting is lower, because an acknowledged state must be on the disk
%% of the server.
%%
%% == Errors ==
%%
%% <ul>
%% <li>`{error, not_primary}': the server is a standby server.</li>
%% <li>`{error, fsync_off}': the setting `fsync' of the server is off, so
%%   that a crash of the computer can lose a commit.</li>
%% <li>`{error, not_replicated}': the wait for the standby server was
%%   canceled. The primary server has the change, and the standby server
%%   possibly does not. PostgreSQL reports a success with a warning in this
%%   case.</li>
%% <li>`{error, timeout}': no answer within the time limit, for example
%%   because no synchronous standby server runs.</li>
%% </ul>
%%
%% == Requirements for PostgreSQL ==
%%
%% <ul>
%% <li>Every node of the cluster connects to the same primary server.</li>
%% <li>PostgreSQL does not lose a commit that it has acknowledged, also at
%%   a failover. A failover to an asynchronous standby can lose a commit,
%%   and two epochs can then have one number. Use synchronous replication
%%   with a failover, and promote only a synchronous standby server.</li>
%% <li>At most one server accepts writes at a time. Without
%%   `synchronous_standby_names', for example with replication of the disk,
%%   the earlier primary server must also be stopped before a failover,
%%   because its reads would return an old state.</li>
%% <li>The nodes connect to PostgreSQL directly or through a connection
%%   pool that gives a session to one client. The module changes settings
%%   of the session.</li>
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

-export([coordinators/1, coordinators/2]).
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

%% The name of a cluster in the table of the schema `public', or a schema and
%% the name in the table of that schema.
-type key() :: binary() | {Schema :: binary(), binary()}.

%% The argument of the backend: the key of the cluster, or, for the
%% processes of a cluster, the registered name of the connection of the node
%% (`redwall_postgres_connection') and the key.
-type arg() :: key() | {Connection :: atom(), key()}.

%% `remote_apply' is the only setting above `on'.
-define(DURABLE,
    "set_config('synchronous_commit', "
    "CASE current_setting('synchronous_commit') WHEN 'remote_apply' THEN 'remote_apply' ELSE 'on' END, true)"
).

%% The first column is the state of the server. The last condition is never
%% true. It writes a message to the write-ahead log, so that the commit of
%% the read waits for the standby server. See "Reads and proposals". A
%% standby server cannot write the message.
%%
%% The result has one row, also when the table has no row of the cluster.
-define(SELECT(Table), [
    "SELECT CASE WHEN pg_is_in_recovery() THEN 'not_primary' "
    "WHEN current_setting('fsync') = 'off' THEN 'fsync_off' "
    "WHEN current_setting('synchronous_standby_names') = '' THEN 'ok' "
    "WHEN " ?DURABLE " IS NULL OR pg_logical_emit_message(true, 'redwall', ''::text) IS NULL THEN 'ok' "
    "ELSE 'ok' END, s.version, s.state FROM (SELECT 1) AS one LEFT JOIN ",
    Table,
    " AS s ON s.cluster = $1"
]).

-define(CREATE(Table), [
    "CREATE TABLE IF NOT EXISTS ",
    Table,
    " (cluster text PRIMARY KEY, version bigint NOT NULL, state bytea NOT NULL)"
]).

-define(INSERT(Table), [
    "INSERT INTO ",
    Table,
    " (cluster, version, state) VALUES ($1, 1, $2) ON CONFLICT (cluster) DO NOTHING RETURNING " ?DURABLE
]).

-define(UPDATE(Table), [
    "UPDATE ",
    Table,
    " SET version = version + 1, state = $3 WHERE cluster = $1 AND version = $2 RETURNING " ?DURABLE
]).

%% @doc The value of the key `coordinators' of `redwall:start_cluster/2'.
%% `Cluster' is the name of the cluster in the table, and is equal on every
%% node.
-spec coordinators(binary()) -> redwall_cstate:servers().
coordinators(Cluster) when is_binary(Cluster) ->
    {backend, ?MODULE, Cluster}.

%% @doc As `coordinators/1', with the table in the schema `schema'. The
%% schema is equal on every node. The module does not create the schema.
-spec coordinators(binary(), #{schema => binary()}) -> redwall_cstate:servers().
coordinators(Cluster, #{schema := Schema}) when is_binary(Cluster), is_binary(Schema) ->
    {backend, ?MODULE, {Schema, Cluster}};
coordinators(Cluster, Options) when map_size(Options) =:= 0 ->
    coordinators(Cluster).

%% @private
%% The connection of this node. The process starts also when PostgreSQL
%% does not run.
-spec start_cluster(redwall_cluster:name(), redwall_cluster:config(), arg()) -> [supervisor:child_spec()].
start_cluster(Name, Config, _Key) ->
    Options = maps:get(coordinator, Config, undefined),
    [#{id => ?MODULE, start => {redwall_postgres_connection, start_link, [connection(Name), Options]}}].

%% @private
-spec cluster_arg(redwall_cluster:name(), arg()) -> arg().
cluster_arg(Name, Key) ->
    {connection(Name), Key}.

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
read_row(Arg = {Connection, Key}, Deadline) ->
    {Table, Cluster} = table(Key),
    case redwall_postgres_connection:query(Connection, ?SELECT(Table), [Cluster], Deadline) of
        {ok, _Columns, [{<<"ok">>, null, null}]} ->
            {ok, none, redwall_cstate:initial()};
        {ok, _Columns, [{<<"ok">>, Version, State}]} ->
            {ok, Version, binary_to_term(State)};
        {ok, _Columns, [{<<"not_primary">>, _Version, _State}]} ->
            {error, not_primary};
        {ok, _Columns, [{<<"fsync_off">>, _Version, _State}]} ->
            {error, fsync_off};
        {error, #error{codename = undefined_table}} ->
            case create_table(Connection, Table, Deadline) of
                ok -> read_row(Arg, Deadline);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} ->
            {error, reason(Reason)}
    end.

%% Two nodes can create the table at the same time. One of them can then
%% get the error `unique_violation' or `duplicate_table', also with
%% `IF NOT EXISTS'.
create_table(Connection, Table, Deadline) ->
    case redwall_postgres_connection:query(Connection, ?CREATE(Table), [], Deadline) of
        {ok, _Columns, _Rows} -> ok;
        {error, #error{codename = unique_violation}} -> ok;
        {error, #error{codename = duplicate_table}} -> ok;
        {error, Reason} -> {error, reason(Reason)}
    end.

%% The table in SQL, and the name of the cluster in the table.
table({Schema, Cluster}) ->
    Quoted = binary:replace(Schema, <<"\"">>, <<"\"\"">>, [global]),
    {[$", Quoted, $", ".redwall_coordinated_state"], Cluster};
table(Cluster) when is_binary(Cluster) ->
    table({<<"public">>, Cluster}).

%% Writes the state if the row still has the version `Version'. The result
%% `changed' means that another proposal has changed the row.
write_row({Connection, Key}, none, State, Deadline) ->
    {Table, Cluster} = table(Key),
    written(redwall_postgres_connection:query(Connection, ?INSERT(Table), [Cluster, term_to_binary(State)], Deadline));
write_row({Connection, Key}, Version, State, Deadline) ->
    {Table, Cluster} = table(Key),
    written(redwall_postgres_connection:query(Connection, ?UPDATE(Table), [Cluster, Version, term_to_binary(State)], Deadline)).

written({ok, 1, _Columns, _Rows}) -> ok;
written({ok, 0, _Columns, _Rows}) -> changed;
written({error, Reason}) -> {error, reason(Reason)}.

reason(#error{codename = Name, message = Message}) -> {postgres, Name, Message};
reason(Reason) -> Reason.
