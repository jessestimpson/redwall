%% @doc Sessions and the keys of a session.
%%
%% A worker ({@link redwall_worker}) can hold a session with the
%% ClusterController ({@link redwall_cluster_controller}). Each session
%% has one key range. When a session ends, the ClusterController clears
%% the key range of the session, in one transaction. A
%% session is the equivalent of the session of an ephemeral node in
%% ZooKeeper, and of a lease in etcd. FoundationDB has no such feature.
%% The design uses the means of FoundationDB: the sessions and their
%% keys are keys of the database, transactions change them, and one
%% mutation clears a key range.
%%
%% == Configuration ==
%%
%% The key `sessions' of the configuration of a cluster
%% (`redwall:start_cluster/2') turns the feature on for the worker of the
%% node, and for the candidate for the ClusterController of the node. The
%% value is a map:
%%
%% <ul>
%% <li>`timeout_ms': the time of the lease of a worker. The default is
%%   5,000.</li>
%% <li>`grace_ms': the time without a registration of a session after
%%   which the ClusterController ends the session. The default is 10,000.
%%   `grace_ms' must be above `timeout_ms'.</li>
%% <li>`cleanup_batch': the largest number of owned keys that one
%%   transaction of the cleanup clears. The default is 100. See "Owned
%%   keys".</li>
%% </ul>
%%
%% Every node of a cluster must have the same value. Without the key, a
%% worker has no session, and a ClusterController does not read or write
%% the keys of the sessions.
%%
%% == Keys ==
%%
%% <ul>
%% <li>`{'$redwall', session, Id}': the session `Id' is open. The value is
%%   the node of the worker. An identifier is `{Term, Number}': the term
%%   of the ClusterController that opened the session, and a number that
%%   the ClusterController counts.</li>
%% <li>`{'$redwall', session_key, [Id | Suffix]}': a key of the session
%%   `Id'. `Suffix' is a list that the application chooses. The keys of
%%   one session are one key range.</li>
%% <li>`{'$redwall', session_term, 0}': the term of the ClusterController
%%   that manages the sessions.</li>
%% <li>`{'$redwall', session_owned, [Id, Key]}': an ownership row. The key
%%   `Key' of the application belongs to the session `Id'.</li>
%% <li>`{'$redwall', session_ended, Id}': an end record. The session `Id'
%%   has ended, and its cleanup is not complete.</li>
%% </ul>
%%
%% == Session ==
%%
%% <ol>
%% <li>A worker sends the identifier of its session with each
%%   registration, every `poll_ms'. A worker without a session sends
%%   `undefined'.</li>
%% <li>The ClusterController answers a registration of an open session
%%   with the same identifier.</li>
%% <li>For another registration, the ClusterController opens a new
%%   session in a transaction, and answers with the new identifier. An
%%   answer with another identifier than the identifier of the
%%   registration means that the earlier session has ended.</li>
%% <li>The ClusterController ends a session when it has received no
%%   registration of the session for `grace_ms'. One transaction clears
%%   the key range of the session and the key of the session, and writes
%%   an end record. The transaction reads no key of the range.</li>
%% </ol>
%%
%% A session belongs to one worker process. A worker that starts again
%% has no session and receives a new one. The session of the earlier
%% process ends after `grace_ms'.
%%
%% == End of a session by its worker ==
%%
%% `close/2' ends the session of the worker of a node, without the wait
%% for `grace_ms'. An application uses the function before it stops a
%% node:
%%
%% <ol>
%% <li>The application stops the processes that depend on the
%%   session.</li>
%% <li>The application calls `close/2'.</li>
%% <li>The worker ends its lease, and sends the event `{lost, Id}' if the
%%   lease lasted. `state/1' returns `{lost, Id}'.</li>
%% <li>The worker asks the ClusterController for the end of the session,
%%   and repeats the request at each poll. The ClusterController ends the
%%   session with its next transaction for the sessions.</li>
%% <li>After that transaction, the worker sends the event `{ended, Id}',
%%   and `close/2' returns `ok'. The cleanup of the owned keys follows.</li>
%% </ol>
%%
%% The worker process holds no session after the call. A worker that starts
%% again receives a new session. The other functions of the worker
%% continue.
%%
%% The result `{error, timeout}' states that the session can be open. The
%% worker continues to repeat its request, and a second call of `close/2'
%% waits for the end again. If the worker stops, the session ends at the
%% latest after `grace_ms'.
%%
%% == Change of the ClusterController ==
%%
%% The ClusterController keeps no session on a disk. A new
%% ClusterController reads the sessions from the database, in a
%% transaction that writes its term to the key `session_term'. A session
%% that it reads has `grace_ms' from that moment. Each transaction of a
%% ClusterController for the sessions reads the key `session_term', and
%% changes nothing if the key has a higher term. A ClusterController of a
%% lower term therefore ends no session after that write. A
%% ClusterController answers a registration only after its first
%% transaction.
%%
%% == Lease ==
%%
%% The worker computes the end of its lease from its own clock:
%%
%% <ol>
%% <li>The worker reads the coordinated state at the time `R' of its
%%   clock. The read returns the ClusterController `C'.</li>
%% <li>The worker sends a registration to `C' after the read. `C' answers
%%   with the identifier of the session of the worker.</li>
%% <li>The lease then ends at `R + timeout_ms'.</li>
%% </ol>
%%
%% `C' received the registration after `R', so `C' does not end the
%% session before `R + grace_ms'. A ClusterController of a higher term was
%% elected after `R', because the read is a consistent read. It read the
%% sessions after `R', and does not end the session before
%% `R + grace_ms'. A ClusterController of a lower term ends no session
%% after the first transaction of `C'.
%%
%% The session therefore does not end while the lease lasts, if the clock
%% of the worker and the clock of the ClusterController measure
%% `timeout_ms' and `grace_ms' so that `grace_ms' of the ClusterController
%% is longer than `timeout_ms' of the worker. After the end of the lease,
%% the application has the difference of the two times to stop the
%% processes that depend on the keys of the session.
%%
%% == State and events ==
%%
%% `state/1' returns the state of the session of the worker of a cluster
%% on this node, without a message:
%%
%% <ul>
%% <li>`none': the worker has no session.</li>
%% <li>`{held, Id}': the lease lasts.</li>
%% <li>`{lost, Id}': the lease has ended. The session is open or has
%%   ended.</li>
%% </ul>
%%
%% `subscribe/1' returns the state. The calling process then receives a
%% message `{redwall_session, Cluster, Event}' for each change:
%%
%% <ul>
%% <li>`{held, Id}': the worker has received a new session, or the lease
%%   of the session lasts again after `{lost, Id}'.</li>
%% <li>`{lost, Id}': the lease has ended.</li>
%% <li>`{ended, Id}': the session has ended, and its key range is
%%   cleared. Owned keys of the session can remain until the cleanup has
%%   cleared them. The event `{held, NewId}' or `{lost, NewId}' of a new
%%   session follows.</li>
%% </ul>
%%
%% == Keys of a session ==
%%
%% The transaction that ends a session clears the key range of the session.
%% The cleanup clears the owned keys of the session after that transaction.
%%
%% <ul>
%% <li>`key/2' returns the key of a session for a suffix, and `range/1'
%%   returns the key range of a session. `range/2' returns the range of
%%   the keys whose suffix starts with a prefix.</li>
%% <li>`set/4' sets a key of a session in a transaction. The function
%%   reads the key of the session first, and raises `{session_ended, Id}'
%%   if the session is not open.</li>
%% <li>`check/2' is that read alone. A transaction that writes a key of a
%%   session with `redwall:set/3' calls `check/2' first. Without the
%%   read, a transaction can write a key after the end of the session,
%%   and no transaction of redwall clears that key.</li>
%% <li>The other functions of `redwall' take a key of a session as any
%%   other key: `get/2', `get_range/3', `clear/2' and `watch/2'. A key of
%%   a session is a key of every kind of database
%%   (`redwall_key:check/2').</li>
%% <li>A key outside the range is not a key of the session. An
%%   application that needs another order of its keys uses owned keys.</li>
%% </ul>
%%
%% ```
%% {held, Id} = redwall_session:state(main),
%% ok = redwall:transactional(Db, fun(Tx) ->
%%     redwall_session:set(Tx, Id, [name, alice], self())
%% end),
%% {Begin, End} = redwall_session:range(Id, [name]),
%% Names = redwall:transactional(Db, fun(Tx) -> redwall:get_range(Tx, Begin, End) end).
%% '''
%%
%% == Owned keys ==
%%
%% An owned key is a key of the application that belongs to one session,
%% the owner. The application chooses the key. The key is outside the key
%% range of the session. The design and its model are in
%% `docs/owned-keys.md' and `formal/Owned.tla'.
%%
%% <ul>
%% <li>`set_owned/4' sets an owned key. The function writes the key with
%%   the value `{redwall_owned, Id, Value}', and an ownership row. It
%%   raises `{session_ended, Id}' if the session is not open. It replaces
%%   the value and the owner of the key.</li>
%% <li>`get_owned/2' returns the owner and the value of a key.</li>
%% <li>`clear_owned/3' clears a key of a session.</li>
%% <li>`owned/2' returns the owned keys of a session.</li>
%% <li>`is_open/2' returns whether a session is open.</li>
%% </ul>
%%
%% The transaction that ends a session does not clear the owned keys of
%% the session. The ClusterController clears them later, in the cleanup:
%% one transaction clears at most `cleanup_batch' owned keys with their
%% ownership rows. The last transaction of the cleanup clears the end
%% record. A new ClusterController reads the end records, and continues
%% the cleanup of an earlier one.
%%
%% `get_owned/2' can return the value of an ended session until the
%% cleanup has cleared the key. A transaction that must know whether the
%% owner is open calls `is_open/2'. A transaction can take the key of an
%% ended session with `set_owned/4' before the cleanup clears it.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>The lease depends on the clocks of two nodes, and on a worker
%%   process that runs. A node that is suspended does not report the end
%%   of its lease in time.</li>
%% <li>The keys of a session are tuples of the form
%%   `{'$redwall', session_key, _}'. A database with the kind `list' or
%%   `binary' has no key selector for them, and the tuple layer does not
%%   pack them.</li>
%% <li>A transaction that writes a key of a session without `check/2' or
%%   `set/4' can write the key after the end of the session. The key then
%%   stays in the database.</li>
%% <li>An application must change an owned key with the functions of this
%%   module only. A key that `redwall:set/3' has changed stays in the
%%   database, unless its value names the ended session. A key that is
%%   written in the form of an owned key without an ownership row also
%%   stays.</li>
%% <li>Each owned key uses the memory of two keys.</li>
%% <li>The time between the end of a session and the clear of its last
%%   owned key has no bound while the cluster has no epoch or is
%%   overloaded.</li>
%% <li>Every candidate for the ClusterController must have a version of
%%   redwall with owned keys before an application writes one. An earlier
%%   version writes no end record, and no transaction then clears the
%%   owned keys of the session.</li>
%% <li>A worker that stops does not end its session. The session ends
%%   after `grace_ms', unless the application calls `close/2' first.</li>
%% <li>`close/2' does not wait for the subscribers of the events, and does
%%   not wait for the cleanup of the owned keys.</li>
%% <li>A ClusterController of an earlier version of redwall does not know
%%   the request of `close/2'. The session then ends after
%%   `grace_ms'.</li>
%% <li>The ClusterController needs an epoch to open or to end a session.
%%   While the cluster has no epoch, a session does not end.</li>
%% <li>After a reset of the database (see `redwall_recovery'), every
%%   session has ended, because the database has no keys.</li>
%% </ul>
-module(redwall_session).

-include("redwall_eta.hrl").

-export([options/1]).
-export([state/1, subscribe/1, unsubscribe/1, close/2]).
-export([key/2, range/0, range/1, range/2, check/2, set/4, sessions/1]).
-export([set_owned/4, get_owned/2, clear_owned/3, owned/2, is_open/2]).
-export([manage/3, clean/3]).
-export([owned_row/2, owned_rows/0, ended/1]).

-export_type([id/0, state/0, event/0, options/0, work/0, result/0, cleanup/0]).

-type id() :: {Term :: pos_integer(), Number :: pos_integer()}.

-type state() :: none | {held, id()} | {lost, id()}.

-type event() :: {held, id()} | {lost, id()} | {ended, id()}.

-type options() :: #{
    timeout_ms => pos_integer(),
    grace_ms => pos_integer(),
    cleanup_batch => pos_integer()
}.

%% The changes of one transaction of the ClusterController: the sessions
%% to end, and the sessions to open with the nodes of their workers.
%% The keys `fence' and `clear' plant defects for the simulation. With
%% `fence => false', the transaction does not compare the term of the
%% database with its term. With `clear => false', the transaction does
%% not clear the key range of a session that it ends. With
%% `clear => all', it clears the key range of every session. With
%% `end_record => false', it writes no end record.
-type work() :: #{
    ends := [id()],
    creates := [{id(), node()}],
    fence => boolean(),
    clear => boolean() | all,
    end_record => boolean()
}.

%% The options of one transaction of the cleanup. The keys `compare' and
%% `keep_record' plant defects for the simulation. With
%% `compare => false', the transaction clears an owned key without a
%% comparison of its owner. With `keep_record => false', each transaction
%% of the cleanup clears the end record.
-type cleanup() :: #{
    batch := pos_integer(),
    compare => boolean(),
    keep_record => boolean()
}.

%% The result of one transaction of the ClusterController: the open
%% sessions after the transaction, the open sessions that the transaction
%% read, the sessions with an end record after the transaction, and its
%% read version.
-type result() :: #{
    open := [{id(), node()}],
    before := [{id(), node()}],
    ended := [id()],
    read_version := redwall_cstate:version()
}.

-define(TIMEOUT_MS, 5000).
-define(GRACE_MS, 10000).
-define(CLEANUP_BATCH, 100).

%% @doc Returns the options with the defaults. The call raises
%% `{badarg, {sessions, Options}}' if a value is not a positive integer, or
%% `grace_ms' is not above `timeout_ms'.
-spec options(options()) ->
    #{timeout_ms := pos_integer(), grace_ms := pos_integer(), cleanup_batch := pos_integer()}.
options(Options) when is_map(Options) ->
    Timeout = maps:get(timeout_ms, Options, ?TIMEOUT_MS),
    Grace = maps:get(grace_ms, Options, ?GRACE_MS),
    Batch = maps:get(cleanup_batch, Options, ?CLEANUP_BATCH),
    Valid =
        is_integer(Timeout) andalso is_integer(Grace) andalso is_integer(Batch) andalso
            Timeout > 0 andalso Grace > Timeout andalso Batch > 0,
    case Valid of
        true ->
            Options#{timeout_ms => Timeout, grace_ms => Grace, cleanup_batch => Batch};
        false ->
            error({badarg, {sessions, Options}})
    end;
options(Options) ->
    error({badarg, {sessions, Options}}).

%% @doc Returns the state of the session of the worker of the cluster
%% `Cluster' on this node. The function sends no message.
-spec state(redwall_cluster:name()) -> state().
state(Cluster) ->
    redwall_worker:session(redwall_cluster:worker(Cluster)).

%% @doc Subscribes the calling process to the events of the session of
%% the worker of the cluster `Cluster' on this node, and returns the state
%% of the session. The process receives `{redwall_session, Cluster,
%% Event}' for each later change. The subscription ends with the process
%% or with the worker.
-spec subscribe(redwall_cluster:name()) -> {ok, state()}.
subscribe(Cluster) ->
    redwall_worker:subscribe(redwall_cluster:worker(Cluster), self(), Cluster).

%% @doc Ends the session of the worker of the cluster `Cluster' on this
%% node, and waits at most `Timeout' milliseconds. See "End of a session by
%% its worker". The result is `ok' also if the worker holds no session. The
%% call exits if the node has no such worker.
-spec close(redwall_cluster:name(), timeout()) -> ok | {error, timeout}.
close(Cluster, Timeout) ->
    redwall_worker:close(redwall_cluster:worker(Cluster), Timeout).

-spec unsubscribe(redwall_cluster:name()) -> ok.
unsubscribe(Cluster) ->
    redwall_worker:unsubscribe(redwall_cluster:worker(Cluster), self()).

%% @doc Returns the key of the session `Id' for the suffix `Suffix', a
%% list. The key is in the key range of the session.
-spec key(id(), [term()]) -> redwall:key().
key(Id, Suffix) when is_list(Suffix), length(Suffix) >= 0 ->
    {'$redwall', session_key, [Id | Suffix]}.

%% @doc Returns the key range `{Begin, End}' of the keys of every
%% session.
-spec range() -> {redwall:key(), redwall:key()}.
range() ->
    {{'$redwall', session_key, []}, {'$redwall', session_key, <<>>}}.

%% @doc Returns the open sessions at the read version of the transaction,
%% each with the node of its worker, in the order of the identifiers. The
%% read adds a read conflict range for a transaction.
-spec sessions(redwall:transaction() | redwall:snapshot()) -> [{id(), node()}].
sessions(Tx) ->
    [
        {Id, Node}
     || {{'$redwall', session, Id}, Node} <-
            redwall:wait(redwall:get_range(Tx, session_key(0), session_end()))
    ].

%% @doc Returns the key range `{Begin, End}' of the session `Id': every
%% key of `key/2' for the session, and no other key.
-spec range(id()) -> {redwall:key(), redwall:key()}.
range(Id) ->
    range(Id, []).

%% @doc Returns the key range of the keys of the session `Id' whose
%% suffix starts with the elements of the list `Prefix'.
-spec range(id(), [term()]) -> {redwall:key(), redwall:key()}.
range(Id, Prefix) when is_list(Prefix), length(Prefix) >= 0 ->
    {Begin, End} = redwall_key:range([Id | Prefix]),
    {{'$redwall', session_key, Begin}, {'$redwall', session_key, End}}.

%% @doc Reads the key of the session `Id' in the transaction. The call
%% raises `{session_ended, Id}' if the session is not open at the read
%% version of the transaction. A transaction that commits after the end
%% of the session fails with a conflict, and its next attempt raises that
%% error.
-spec check(redwall:transaction(), id()) -> ok.
check(Tx, Id) ->
    case redwall:wait(redwall:get(Tx, session_key(Id))) of
        not_found ->
            error({session_ended, Id});
        _Node ->
            ok
    end.

%% @doc Sets the key of the session `Id' for the suffix `Suffix' to
%% `Value' in the transaction, after `check/2'.
-spec set(redwall:transaction(), id(), [term()], redwall:value()) -> ok.
set(Tx, Id, Suffix, Value) ->
    ok = check(Tx, Id),
    redwall:set(Tx, key(Id, Suffix), Value).

%% @doc Sets the owned key `Key' to `Value' with the owner `Id' in the
%% transaction. The call raises `{session_ended, Id}' if the session is
%% not open, as `check/2' does. The call replaces the value of every
%% owner: an application that must not replace the value of an open session
%% reads the key first. See "Owned keys".
-spec set_owned(redwall:transaction(), id(), redwall:key(), redwall:value()) -> ok.
set_owned(Tx, Id, Key, Value) ->
    %% The two reads do not depend on each other, so both start before the
    %% first wait.
    Session = redwall:get(Tx, session_key(Id)),
    Current = redwall:get(Tx, Key),
    _ = redwall:wait(Session) =/= not_found orelse error({session_ended, Id}),
    ok =
        case owner(redwall:wait(Current)) of
            {Owner, _Value} when Owner =/= Id -> redwall:clear(Tx, owned_row(Owner, Key));
            _ -> ok
        end,
    ok = redwall:set(Tx, Key, {redwall_owned, Id, Value}),
    redwall:set(Tx, owned_row(Id, Key), true).

%% @doc Returns the owner and the value of the owned key `Key', or
%% `not_found' if the key is absent or is not an owned key. The function
%% waits for the answer. The owner can be a session that has ended. See
%% "Owned keys".
-spec get_owned(redwall:transaction() | redwall:snapshot(), redwall:key()) ->
    {id(), redwall:value()} | not_found.
get_owned(Tx, Key) ->
    owner(redwall:wait(redwall:get(Tx, Key))).

%% @doc Clears the owned key `Key' and its ownership row, if the owner is
%% `Id'. Otherwise the call changes nothing. The session can be open or
%% have ended.
-spec clear_owned(redwall:transaction(), id(), redwall:key()) -> ok.
clear_owned(Tx, Id, Key) ->
    case get_owned(Tx, Key) of
        {Id, _Value} ->
            ok = redwall:clear(Tx, Key),
            redwall:clear(Tx, owned_row(Id, Key));
        _ ->
            ok
    end.

%% @doc Returns the owned keys of the session `Id', in the order of the
%% keys. The read adds a read conflict range for a transaction.
-spec owned(redwall:transaction() | redwall:snapshot(), id()) -> [redwall:key()].
owned(Tx, Id) ->
    {Begin, End} = owned_rows(Id),
    [Key || {{'$redwall', session_owned, [_Id, Key]}, true} <- redwall:wait(redwall:get_range(Tx, Begin, End))].

%% @doc Returns whether the session `Id' is open at the read version of
%% the transaction. The read adds a read conflict key for a transaction.
-spec is_open(redwall:transaction() | redwall:snapshot(), id()) -> boolean().
is_open(Tx, Id) ->
    redwall:wait(redwall:get(Tx, session_key(Id))) =/= not_found.

owner({redwall_owned, Id, Value}) ->
    {Id, Value};
owner(_NotOwned) ->
    not_found.

%% @private
%% The transaction of the ClusterController of the term `Term'. The result
%% is `superseded' if the database has a higher term, and the transaction
%% then changes nothing. Otherwise the transaction writes the term, ends
%% the sessions of `ends', opens the sessions of `creates', and returns
%% the open sessions and the sessions with an end record.
-spec manage(redwall:database(), pos_integer(), work()) -> {ok, result()} | superseded.
manage(Db, Term, Work = #{ends := Ends, creates := Creates}) ->
    Fence = maps:get(fence, Work, true),
    Clear = maps:get(clear, Work, true),
    EndRecord = maps:get(end_record, Work, true),
    redwall:transactional(Db, fun(Tx) ->
        case redwall:wait(redwall:get(Tx, term_key())) of
            Higher when Fence, is_integer(Higher), Higher > Term ->
                superseded;
            Stored ->
                _ = Stored =:= Term orelse redwall:set(Tx, term_key(), Term),
                Before = sessions(Tx),
                %% The read is a snapshot read, so that a transaction of
                %% the cleanup does not conflict with this transaction.
                Ended = ended(redwall:snapshot(Tx)),
                ok = lists:foreach(fun(Id) -> end_session(Tx, Id, Clear, EndRecord) end, Ends),
                ok = lists:foreach(
                    fun({Id, Node}) -> redwall:set(Tx, session_key(Id), Node) end, Creates
                ),
                Open = [Session || Session = {Id, _} <- Before, not lists:member(Id, Ends)] ++ Creates,
                {ok, #{
                    open => Open,
                    before => Before,
                    ended => lists:usort(Ended ++ [Id || EndRecord, Id <- Ends]),
                    read_version => redwall:wait(redwall:get_read_version(Tx))
                }}
        end
    end).

%% One mutation clears the key range of the session. The transaction
%% reads no key of the range and no ownership row. The end record names the
%% session for the cleanup.
end_session(Tx, Id, Clear, EndRecord) ->
    ok =
        case Clear of
            true -> clear(Tx, range(Id));
            all -> clear(Tx, range());
            false -> ok
        end,
    _ = EndRecord andalso redwall:set(Tx, ended_key(Id), true),
    redwall:clear(Tx, session_key(Id)).

%% @private
%% One transaction of the cleanup of the session `Id', which has ended. The
%% transaction reads at most `batch' ownership rows of the session. It
%% clears these rows, and each of their keys whose owner is the session.
%% With fewer than `batch' rows, it also clears the end record. The result
%% has the number of rows, and whether the cleanup of the session is
%% complete.
%%
%% The transaction does not compare the term of the ClusterController. Two
%% ClusterControllers can clean one session at the same time, because both
%% clear only keys of a session that has ended.
-spec clean(redwall:database(), id(), cleanup()) ->
    {ok, #{rows := non_neg_integer(), complete := boolean()}}.
clean(Db, Id, Options = #{batch := Batch}) ->
    Compare = maps:get(compare, Options, true),
    KeepRecord = maps:get(keep_record, Options, true),
    {Begin, End} = owned_rows(Id),
    redwall:transactional(Db, fun(Tx) ->
        Rows = redwall:wait(redwall:get_range(Tx, Begin, End, [{limit, Batch}])),
        %% Every read starts before the first wait.
        Reads = [
            {Row, Key, redwall:get(Tx, Key)}
         || {Row = {'$redwall', session_owned, [_Id, Key]}, _True} <- Rows
        ],
        ok = lists:foreach(
            fun({Row, Key, Read}) ->
                ok =
                    case owner(redwall:wait(Read)) of
                        {Id, _Value} -> redwall:clear(Tx, Key);
                        _ when not Compare -> redwall:clear(Tx, Key);
                        _ -> ok
                    end,
                redwall:clear(Tx, Row)
            end,
            Reads
        ),
        Complete = length(Rows) < Batch,
        _ = (Complete orelse not KeepRecord) andalso redwall:clear(Tx, ended_key(Id)),
        {ok, #{rows => length(Rows), complete => Complete}}
    end).

clear(Tx, {Begin, End}) ->
    redwall:clear_range(Tx, Begin, End).

session_key(Id) ->
    {'$redwall', session, Id}.

%% A key above the key of every session. The second element is the atom
%% after `session' in the order of the terms that redwall uses.
session_end() ->
    {'$redwall', session_end, 0}.

term_key() ->
    {'$redwall', session_term, 0}.

ended_key(Id) ->
    {'$redwall', session_ended, Id}.

%% @private
%% The sessions with an end record, in the order of the identifiers. An
%% identifier is a tuple, which is above every number and below every
%% list.
-spec ended(redwall:transaction() | redwall:snapshot()) -> [id()].
ended(Tx) ->
    [
        Id
     || {{'$redwall', session_ended, Id}, _True} <-
            redwall:wait(redwall:get_range(Tx, ended_key(0), ended_key([])))
    ].

%% @private
%% The ownership row of the key `Key' for the session `Id'.
-spec owned_row(id(), redwall:key()) -> redwall:key().
owned_row(Id, Key) ->
    {'$redwall', session_owned, [Id, Key]}.

%% @private
%% The key range of the ownership rows of every session.
-spec owned_rows() -> {redwall:key(), redwall:key()}.
owned_rows() ->
    {{'$redwall', session_owned, []}, {'$redwall', session_owned, <<>>}}.

%% The key range of the ownership rows of the session `Id'.
owned_rows(Id) ->
    {Begin, End} = redwall_key:range([Id]),
    {{'$redwall', session_owned, Begin}, {'$redwall', session_owned, End}}.
