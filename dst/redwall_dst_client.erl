%% The processes that perform the operations of the simulation. See
%% `redwall_dst'.
%%
%% Each function runs in a process that the scheduler of eta steps. A
%% function records its result in the table of the run. The harness reads
%% the table in its checks.
-module(redwall_dst_client).

-include("redwall_eta.hrl").

-export([recover/4, transaction/5, write/4, watch/3, late_watch/3, late_change/4, watch_key/1, join/2, start_log/3]).
-export([worker/5, force_recovery/1, worker_node/1, register_storage/4]).
-export([sequencer_node/1, log_node/1, storage_node/1, keys/0, canon/1]).
-export([coordinators/1, coordinator_ids/0, coordinator_id/1, coordinator_node/1, coordinator/3, form_cluster/2]).
-export([term_key/0, change_coordinators/4, replace_coordinator/3]).
-export([b_transaction/5, b_final/3]).
-export([session_write/3, session_late_write/3, session_audit/2, session_auditor/2, session_close/2]).
-export([owned_write/3, owned_take/4, owned_late_write/3]).

%% Starts the process of a new epoch and waits for the end of its
%% recovery. This is the work of a ClusterController. The runs without the
%% config key `controller' use this function.
%%
%% `N' is the number of the operation. `Mode' selects a planted defect.
recover(Tab, N, CState, Mode) ->
    ?ETA_LABEL({recovery, N}),
    ok = join(Tab, Mode),
    %% A recovery waits for the peace cluster only until the first read
    %% of the run has succeeded. A later recovery can fail because the
    %% cluster has no leader.
    _ = ets:member(Tab, cluster_ready) orelse await_cluster(Tab, CState, 200),
    %% Each LogServer runs on a simulated node of its own. The process of
    %% the epoch starts the LogServer on that node through `erpc'. The call
    %% has a limit of time, because the network can lose the request.
    Recruit = fun(Log = #{id := Id}) ->
        Log1 =
            case Mode of
                %% The planted defect: a new LogServer starts without the
                %% records that the recovery read from the previous epoch.
                no_copy -> Log#{records := []};
                _ -> Log
            end,
        ok = eta_net:place(log_node(Id), []),
        try
            erpc:call(log_node(Id), ?MODULE, start_log, [Tab, Log1, Mode], 1000)
        catch
            error:{erpc, Reason} -> {error, {erpc, Reason}};
            Class:Reason -> {error, {Class, Reason}}
        end
    end,
    Options = (maps:merge(proxy_options(N, Mode), rate_options(Tab, Mode)))#{
        coordinators => coordinators(CState),
        logs => 3,
        replication => 2,
        lock_timeout_ms => 200,
        recruit => Recruit
    },
    %% The process starts on the node of this process.
    {ok, Proxy} = redwall_epoch:start(Options),
    true = ets:insert(Tab, {{sequencer, N}, Proxy}),
    try redwall_epoch:recovered(Proxy) of
        {ok, #{epoch := Epoch, recovery_version := RV, previous_epoch_end_version := PEV}} ->
            true = ets:insert(Tab, [{{proxy, N}, Proxy, Epoch}, {{recovered, N}, Epoch, PEV, RV}])
    catch
        exit:{{shutdown, {recovery, Reason}}, _Call} ->
            true = ets:insert(Tab, {{recovery_failed, N}, Reason});
        exit:Reason ->
            %% The process was killed, or did not answer in time.
            true = ets:insert(Tab, {{recovery_failed, N}, {exit, reason(Reason)}})
    end.

%% Starts the worker of the node of the caller. With `Candidate', the
%% function also starts a candidate for the ClusterController on the node.
%% The worker starts each role with `start_role/5', which records the role
%% in the table of the run and applies the planted defect of `Mode'.
worker(Tab, CState, Mode, Class, Candidate) ->
    ok = join(Tab, Mode),
    Node = node(),
    Roles = fun(Role, Options) -> start_role(Tab, Node, Mode, Role, Options) end,
    %% With the planted defect `fixed_coordinators', the worker and its
    %% roles use the first list of the coordinators of the run, and never
    %% learn a change.
    Coordinators =
        case {Mode, CState} of
            {fixed_coordinators, {peace, _Tab, Ids}} -> redwall_peace:coordinators(Ids);
            _ -> coordinators(CState)
        end,
    Options0 = #{name => worker_name(), coordinators => Coordinators, class => Class, roles => Roles, poll_ms => 200, cstate_timeout_ms => 500},
    {ok, Worker} = redwall_worker:start(with_sessions(with_candidate(Options0, Candidate, Tab, Node, Mode), Tab)),
    true = ets:insert(Tab, {{worker, Node}, Worker, Class}),
    case redwall_worker:info(worker_name()) of
        #{candidate := Controller} when is_pid(Controller) -> true = ets:insert(Tab, {{controller, Node}, Controller});
        _ -> true
    end,
    case ets:lookup(Tab, second_cluster) of
        [{second_cluster, TabB, LocalB}] -> second_worker(TabB, LocalB, Node, Class, Candidate);
        [] -> true
    end.

%% The registered name of the worker of the first cluster of a run. The
%% name is that of the cluster `a' of the application.
worker_name() ->
    redwall_cluster:worker(a).

%% The options of a worker with a candidate for the ClusterController, if
%% `Candidate' is `true'. The worker starts the candidate, and the two
%% processes are linked.
with_candidate(Options, false, _Tab, _Node, _Mode) ->
    Options;
with_candidate(Options, true, Tab, Node, Mode) ->
    Options#{
        candidate => #{
            logs => 3,
            replication => 2,
            %% Each LogServer of an epoch is on a node of its own.
            min_workers => 3,
            proxy => #{lock_timeout_ms => 200},
            poll_ms => 200,
            retry_ms => 50,
            recovery_timeout_ms => 2000,
            cstate_timeout_ms => 500,
            notify => fun(Event) -> event(Tab, Node, Event) end,
            %% The planted defects of the ClusterController.
            monitor_roles => Mode =/= no_monitor_roles,
            step_down => Mode =/= no_step_down andalso Mode =/= session_no_fence,
            pop_limit => Mode =/= pop_no_limit
        }
    }.

%% The times of the sessions in a run with sessions, in milliseconds of
%% the virtual clock. A worker of such a run reads the coordinated state
%% every 50 ms. The mean length of a run is between 835 ms and 1861 ms.
%% See "Runs with sessions" in `redwall_dst'.
-define(SESSION_TIMEOUT_MS, 200).
-define(SESSION_GRACE_MS, 500).
-define(SESSION_POLL_MS, 50).

%% Adds the options of the sessions in a run with the config `sessions'.
%% The row `sessions' of the table of the run has the planted defect:
%%
%% <ul>
%% <li>`session_long_lease': the lease of a worker lasts 3000 ms, which
%%   is above the `grace_ms' of the ClusterController.</li>
%% <li>`session_no_fence': the transaction of a ClusterController does
%%   not compare the term of the database with its term, and a leader
%%   does not step down.</li>
%% <li>`session_no_clear': the end of a session does not clear the key
%%   range of the session.</li>
%% <li>`session_clear_all': the end of a session clears the key range of
%%   every session.</li>
%% <li>`session_no_end': the `grace_ms' of the ClusterController is
%%   1,000,000,000, so a leader ends no session.</li>
%% <li>`session_close_held': a worker that ends its session keeps its
%%   lease.</li>
%% <li>`session_close_answer': a worker that ends its session accepts an
%%   answer with a session.</li>
%% <li>`session_close_early': a leader answers a request for the end of a
%%   session at the start of its transaction.</li>
%% <li>`owned_no_end_record': the end of a session writes no end
%%   record.</li>
%% <li>`owned_clear_record': each transaction of the cleanup clears the
%%   end record.</li>
%% <li>`owned_clear_foreign': the cleanup does not compare the owner of a
%%   key with its session, and a client keeps the ownership row of the
%%   earlier owner.</li>
%% <li>`owned_no_cleanup': a leader performs no cleanup.</li>
%% </ul>
%%
%% One transaction of the cleanup clears at most 1 or 2 owned keys, so that
%% the cleanup of a session has several transactions.
with_sessions(Options, Tab) ->
    case ets:lookup(Tab, sessions) of
        [] ->
            Options;
        [{sessions, Mode}] ->
            Session =
                case Mode of
                    session_long_lease -> #{timeout_ms => 3000, grace_ms => 4000};
                    session_close_held -> #{timeout_ms => ?SESSION_TIMEOUT_MS, grace_ms => ?SESSION_GRACE_MS, close_lease => false};
                    session_close_answer -> #{timeout_ms => ?SESSION_TIMEOUT_MS, grace_ms => ?SESSION_GRACE_MS, close_ignore => false};
                    _ -> #{timeout_ms => ?SESSION_TIMEOUT_MS, grace_ms => ?SESSION_GRACE_MS}
                end,
            [{cleanup_batch, Batch}] = ets:lookup(Tab, cleanup_batch),
            NoCleanup = maps:from_list([{cleanup, false} || Mode =:= owned_no_cleanup]),
            Sessions = NoCleanup#{
                cleanup_batch => Batch,
                end_record => Mode =/= owned_no_end_record,
                keep_record => Mode =/= owned_clear_record,
                compare => Mode =/= owned_clear_foreign,
                timeout_ms => ?SESSION_TIMEOUT_MS,
                grace_ms =>
                    case Mode of
                        session_no_end -> 1000000000;
                        _ -> ?SESSION_GRACE_MS
                    end,
                fence => Mode =/= session_no_fence,
                close_commit => Mode =/= session_close_early,
                clear =>
                    case Mode of
                        session_no_clear -> false;
                        session_clear_all -> all;
                        _ -> true
                    end
            },
            maps:map(
                fun
                    (candidate, Candidate) -> Candidate#{sessions => Sessions};
                    (_Key, Value) -> Value
                end,
                Options#{session => Session, poll_ms => ?SESSION_POLL_MS}
            )
    end.

%% A client of a run with sessions, on a worker node. The client writes
%% one key of a session in one transaction: the key with the suffix `[C]'
%% and the value `{session, C}'. In 3 of 4 cases the session is the
%% session of the worker of the node. In the other cases it is a
%% session whose end a ClusterController has reported. Before the first
%% such report it is a session that a client of the run has seen. The client records the row `{session_write, C}' with the
%% session and the outcome: `acked', `ended' for the error
%% `session_ended', or `{error, Code}'.
%%
%% With the planted defect `session_no_check', the transaction does not
%% call `redwall_session:check/2'.
session_write(Tab, C, R) ->
    ?ETA_LABEL({session_client, C}),
    [{sessions, Mode}] = ets:lookup(Tab, sessions),
    %% 1 client in 2 also writes when the lease of the worker has ended.
    Held =
        case redwall_worker:session(worker_name()) of
            {held, HeldId} -> [HeldId];
            {lost, LostId} when R rem 2 =:= 1 -> [LostId];
            _ -> []
        end,
    true = ets:insert(Tab, [{{session_seen, Id}, true} || Id <- Held]),
    %% The sessions whose end a ClusterController has reported, or
    %% without such a session, the sessions that a client has seen.
    Seen =
        case [Id || [Id] <- ets:match(Tab, {{session_ended, '$1'}, '_'})] of
            [] -> [Id || [Id] <- ets:match(Tab, {{session_seen, '$1'}, '_'})];
            Ended -> Ended
        end,
    case {R rem 4, Held, Seen} of
        {0, _, [_ | _]} -> session_write(Tab, C, Mode, lists:nth(R div 4 rem length(Seen) + 1, Seen));
        {_, [Id], _} -> session_write(Tab, C, Mode, Id);
        _ -> true
    end.

session_write(Tab, C, Mode, Id) ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction(session_db(Tab)),
    Outcome =
        try
            ok =
                case Mode of
                    session_no_check -> ok;
                    _ -> redwall_session:check(Tx, Id)
                end,
            ok = redwall:set(Tx, redwall_session:key(Id, [C]), {session, C}),
            ok = redwall:wait(redwall:commit(Tx)),
            acked
        catch
            error:{session_ended, Id} -> ended;
            error:{redwall_error, Code} -> {error, Code}
        after
            ets:delete(Table)
        end,
    Stamp = ets:update_counter(Tab, stamp, 1, {stamp, 0}),
    ets:insert(Tab, {{session_write, C}, #{id => Id, outcome => Outcome, stamp => Stamp}}).

%% A client of a run with sessions, on a worker node. The client ends the
%% session of the worker of the node (`redwall_session:close/2'), and
%% waits at most 2000 ms. It records the row `{session_close, C}' with the
%% outcome and the time that the call took. After the result `ok', the
%% client checks two statements. A violation is `session_closed':
%%
%% <ul>
%% <li>The lease of the worker does not last.</li>
%% <li>The session is not open in a transaction that starts after the
%%   result.</li>
%% </ul>
session_close(Tab, C) ->
    ?ETA_LABEL({session_client, C}),
    Start = erlang:monotonic_time(millisecond),
    Outcome =
        try
            redwall_worker:close(worker_name(), 2000)
        catch
            exit:_WorkerStopped -> stopped
        end,
    Row = #{outcome => Outcome, ms => erlang:monotonic_time(millisecond) - Start},
    case {Outcome, redwall_worker:session(worker_name())} of
        {ok, {held, Id}} -> session_violation(Tab, session_closed, #{held => Id, client => C});
        {ok, {lost, Id}} -> session_check_closed(Tab, C, Id, 20);
        _ -> true
    end,
    ets:insert(Tab, {{session_close, C}, Row}).

session_check_closed(_Tab, _C, _Id, 0) ->
    true;
session_check_closed(Tab, C, Id, Tries) ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction(session_db(Tab)),
    Open =
        try
            redwall_session:is_open(Tx, Id)
        catch
            _:_ -> unknown
        after
            ets:delete(Table)
        end,
    case Open of
        true ->
            session_violation(Tab, session_closed, #{open => Id, client => C});
        false ->
            ets:update_counter(Tab, session_closes_checked, 1, {session_closes_checked, 0});
        unknown ->
            timer:sleep(20),
            session_check_closed(Tab, C, Id, Tries - 1)
    end.

%% A late write of a run with sessions, on the node `clients'. The client
%% waits until a ClusterController has reported the end of a session, for
%% at most 5 s of the virtual clock. It then writes a key of ended
%% session number `I', counted in a circle, and runs the transaction
%% again after an error of the database, at most 100 times.
session_late_write(Tab, C, I) ->
    ?ETA_LABEL({session_client, C}),
    [{sessions, Mode}] = ets:lookup(Tab, sessions),
    case session_await_end(Tab, 50) of
        [] ->
            true;
        Ended ->
            session_late_write(Tab, C, Mode, lists:nth(I rem length(Ended) + 1, Ended), 100)
    end.

session_late_write(_Tab, _C, _Mode, _Id, 0) ->
    true;
session_late_write(Tab, C, Mode, Id, Tries) ->
    true = session_write(Tab, C, Mode, Id),
    case ets:lookup(Tab, {session_write, C}) of
        [{_, #{outcome := {error, _Code}}}] ->
            ok = timer:sleep(100),
            session_late_write(Tab, C, Mode, Id, Tries - 1);
        _ ->
            true
    end.

%% A client of a run with owned keys, on a worker node. The client sets or
%% clears 2 to 5 of the 24 owned keys of the run in one transaction. It
%% selects the session as `session_write/3' does. 1 client in 6 clears the
%% keys, and the other clients set them:
%%
%% <ul>
%% <li>The client reads each key first. If the owner is another session
%%   that is open, 2 clients in 3 leave the key in place.</li>
%% <li>Otherwise the client sets the key with `redwall_session:set_owned/4'
%%   to `{owned, C}'.</li>
%% </ul>
%%
%% The client records the row `{owned_write, C}' before the commit, with
%% the keys that it changes and the outcome `unknown'. It replaces the
%% outcome after the commit: `{acked, Version}', `ended', `conflict', or
%% `unknown' for another error. `takes' is the number of keys that the
%% client took from a session that is not open.
%%
%% With the planted defect `owned_no_check', the transaction does not read
%% the key of the session. With `owned_keep_row' and
%% `owned_clear_foreign', it keeps the ownership row of the earlier owner.
owned_write(Tab, C, R) ->
    ?ETA_LABEL({owned_client, C}),
    case owned_session(Tab, R) of
        none ->
            true;
        Id ->
            Keys = lists:usort([[owned, (R div 7 + 3 * I) rem 24] || I <- lists:seq(0, R rem 4 + 1)]),
            Kind =
                case R div 5 rem 6 of
                    0 -> clear;
                    _ -> set
                end,
            owned_write(Tab, C, R, Id, Kind, Keys)
    end.

%% A client of a run with owned keys, on a worker node. The harness starts
%% the client when a leader has the session `Ended' in its list for the
%% cleanup. The client sets the 3 highest keys that a client has set for
%% that session, for the session of the worker of the node. The cleanup
%% clears the keys in their order, so these keys are the last ones.
owned_take(Tab, C, R, Ended) ->
    ?ETA_LABEL({owned_client, C}),
    Keys = lists:usort([
        Key
     || [#{id := Id, keys := Keys, kind := set, outcome := {acked, _}}] <- ets:match(Tab, {{owned_write, '_'}, '$1'}),
        Id =:= Ended,
        Key <- Keys
    ]),
    case {redwall_worker:session(worker_name()), Keys} of
        {{held, Held}, [_ | _]} when Held =/= Ended ->
            owned_write(Tab, C, R, Held, set, lists:nthtail(max(0, length(Keys) - 3), Keys));
        _ ->
            true
    end.

owned_session(Tab, R) ->
    Held =
        case redwall_worker:session(worker_name()) of
            {held, HeldId} -> [HeldId];
            {lost, LostId} when R rem 2 =:= 1 -> [LostId];
            _ -> []
        end,
    Ended = [Id || [Id] <- ets:match(Tab, {{session_ended, '$1'}, '_'})],
    case {R rem 8, Held, Ended} of
        {0, _, [_ | _]} -> lists:nth(R div 8 rem length(Ended) + 1, Ended);
        {_, [Id], _} -> Id;
        _ -> none
    end.

owned_write(Tab, C, R, Id, Kind, Keys) ->
    [{sessions, Mode}] = ets:lookup(Tab, sessions),
    Tx = {redwall_transaction, Table} = redwall:create_transaction(session_db(Tab)),
    Row = #{id => Id, kind => Kind, keys => [], takes => 0, outcome => unknown},
    Record = fun(Changes) -> true = ets:insert(Tab, {{owned_write, C}, maps:merge(Row, Changes)}) end,
    try
        Taken = [owned_change(Tx, Kind, Mode, Id, Key, {owned, C}, R rem 3 =:= 0) || Key <- Keys],
        Changed = #{
            keys => [Key || {Key, Change} <- lists:zip(Keys, Taken), Change =/= none],
            takes => length([take || take <- Taken])
        },
        true = Record(Changed),
        try redwall:wait(redwall:commit(Tx)) of
            ok -> Record(Changed#{outcome => {acked, redwall:get_committed_version(Tx)}})
        catch
            error:{redwall_error, 1020} -> Record(Changed#{outcome => conflict});
            error:{redwall_error, _Code} -> Record(Changed)
        end
    catch
        error:{session_ended, Id} -> Record(#{outcome => ended});
        %% The transaction has not reached its commit.
        error:{redwall_error, _} -> Record(#{outcome => failed})
    after
        ets:delete(Table)
    end.

%% Changes one owned key. Returns `take' if the client took the key from a
%% session that is not open, `change' for another change, and `none' if it
%% left the key in place.
owned_change(Tx, clear, _Mode, Id, Key, _Value, _Replace) ->
    Before = redwall_session:get_owned(Tx, Key),
    ok = redwall_session:clear_owned(Tx, Id, Key),
    case Before of
        {Id, _} -> change;
        _ -> none
    end;
owned_change(Tx, set, Mode, Id, Key, Value, Replace) ->
    case redwall_session:get_owned(Tx, Key) of
        {Owner, _} when Owner =/= Id ->
            case redwall_session:is_open(Tx, Owner) of
                true when Replace ->
                    ok = owned_set(Tx, Mode, Id, Key, Value, Owner),
                    change;
                true ->
                    none;
                false ->
                    ok = owned_set(Tx, Mode, Id, Key, Value, Owner),
                    take
            end;
        _ ->
            ok = owned_set(Tx, Mode, Id, Key, Value, none),
            change
    end.

%% With `owned_no_check', the client performs the writes of
%% `redwall_session:set_owned/4' without the read of the key of the
%% session.
owned_set(Tx, owned_no_check, Id, Key, Value, Owner) ->
    _ = Owner =/= none andalso redwall:clear(Tx, redwall_session:owned_row(Owner, Key)),
    ok = redwall:set(Tx, Key, {redwall_owned, Id, Value}),
    redwall:set(Tx, redwall_session:owned_row(Id, Key), true);
owned_set(Tx, Mode, Id, Key, Value, Owner) ->
    ok = redwall_session:set_owned(Tx, Id, Key, Value),
    _ =
        Owner =/= none andalso lists:member(Mode, [owned_keep_row, owned_clear_foreign]) andalso
            redwall:set(Tx, redwall_session:owned_row(Owner, Key), true),
    ok.

%% A late write of a run with owned keys, on the node `clients'. The client
%% waits for the end of a session as `session_late_write/3' does, and then
%% sets owned keys for that session. It runs the transaction again after
%% an error of the database, at most 100 times. The transaction waits for
%% 1 s after the end of the session, so that the cleanup of the session
%% can be complete.
owned_late_write(Tab, C, I) ->
    ?ETA_LABEL({owned_client, C}),
    case session_await_end(Tab, 50) of
        [] ->
            true;
        Ended ->
            ok = timer:sleep(1000),
            owned_late_write(Tab, C, I, lists:nth(I rem length(Ended) + 1, Ended), 100)
    end.

owned_late_write(_Tab, _C, _R, _Id, 0) ->
    true;
owned_late_write(Tab, C, R, Id, Tries) ->
    true = owned_write(Tab, C, R, Id, set, [[owned, 24], [owned, 25], [owned, 26]]),
    case ets:lookup(Tab, {owned_write, C}) of
        [{_, #{outcome := Outcome}}] when Outcome =:= conflict; Outcome =:= failed ->
            ok = timer:sleep(100),
            owned_late_write(Tab, C, R, Id, Tries - 1);
        _ ->
            true
    end.

session_await_end(Tab, Tries) ->
    case [Id || [Id] <- ets:match(Tab, {{session_ended, '$1'}, '_'})] of
        [] when Tries > 0 ->
            ok = timer:sleep(100),
            session_await_end(Tab, Tries - 1);
        Ended ->
            Ended
    end.

session_db(Tab) ->
    redwall:open(#{
        proxy => fun() ->
            case latest_proxy(Tab, none) of
                {Proxy, _Epoch} -> Proxy;
                none -> undefined
            end
        end,
        storage => fun() -> storages(Tab) end,
        direct => false
    }).

%% One audit of the sessions, on the node `clients'. See `audit/3'.
session_audit(Tab, C) ->
    ?ETA_LABEL({session_audit, C}),
    audit(Tab, C, false).

%% The audits after the last operation of a run with sessions: one audit
%% every 300 ms, until the end of the run. Each audit that succeeds
%% replaces the row `session_latest', which has the open sessions of the
%% audit.
session_auditor(Tab, C) ->
    ?ETA_LABEL({session_audit, C}),
    session_auditor_loop(Tab, C).

session_auditor_loop(Tab, C) ->
    true = audit(Tab, C, true),
    ok = timer:sleep(300),
    session_auditor_loop(Tab, C).

%% Reads the open sessions and the keys of every session at one read
%% version, and compares them with the rows of the run that the table had
%% before the audit started. An audit whose read fails records nothing.
%% The audit records the first violation of a property in the row
%% `{session_violation, Property}':
%%
%% <ul>
%% <li>`session_keys': the database has a key in the key range of a
%%   session that is not open.</li>
%% <li>`session_ended_open': a session is open after a ClusterController
%%   has reported the end of the session.</li>
%% <li>`session_range': the database does not have the key of an
%%   acknowledged write, and the session of the key is open.</li>
%% </ul>
%%
%% In a run with owned keys, the audit also reads the owned keys, the
%% ownership rows and the end records (`owned_audit/6').
audit(Tab, C, Final) ->
    Ended = [Id || [Id] <- ets:match(Tab, {{session_ended, '$1'}, '_'})],
    Acked = [{Id, Client} || [Client, #{id := Id, outcome := acked}] <- ets:match(Tab, {{session_write, '$1'}, '$2'})],
    OwnedAcked = owned_acked(Tab),
    Tx = {redwall_transaction, Table} = redwall:create_transaction(session_db(Tab)),
    try
        Open = redwall_session:sessions(Tx),
        {Begin, End} = redwall_session:range(),
        Rows = redwall:wait(redwall:get_range(Tx, Begin, End)),
        {Open, Rows, owned_read(Tab, Tx), redwall:wait(redwall:get_read_version(Tx))}
    of
        {Open, Rows, Owned, Version} ->
            Ids = [Id || {Id, _Node} <- Open],
            Keys = [{Id, Suffix} || {{'$redwall', session_key, [Id | Suffix]}, _Value} <- Rows],
            Detail = #{audit => C, read_version => Version, open => Ids},
            _ = [session_violation(Tab, session_keys, Detail#{key => Key}) || Key = {Id, _} <- Keys, not lists:member(Id, Ids)],
            _ = [session_violation(Tab, session_ended_open, Detail#{id => Id}) || Id <- Ended, lists:member(Id, Ids)],
            _ = [
                session_violation(Tab, session_range, Detail#{id => Id, client => Client})
             || {Id, Client} <- Acked, lists:member(Id, Ids), not lists:member({Id, [Client]}, Keys)
            ],
            _ = ets:update_counter(Tab, session_audits, 1, {session_audits, 0}),
            _ = ets:update_counter(Tab, session_audit_keys, length(Keys), {session_audit_keys, 0}),
            true = owned_audit(Tab, Owned, OwnedAcked, Ids, Detail),
            _ = Final andalso ets:insert(Tab, {session_latest, Owned#{open => Open, read_version => Version}}),
            true
    catch
        error:{redwall_error, _Code} ->
            true
    after
        ets:delete(Table)
    end.

%% The owned keys with their owners and values, the ownership rows and the
%% end records, at the read version of the transaction. The result has no
%% keys in a run without owned keys.
owned_read(Tab, Tx) ->
    case ets:member(Tab, owned) of
        false ->
            #{};
        true ->
            {Begin, End} = redwall_session:owned_rows(),
            {KeyBegin, KeyEnd} = redwall_key:range([owned]),
            #{
                owned => [{Key, Id, Value} || {Key, {redwall_owned, Id, Value}} <- redwall:wait(redwall:get_range(Tx, KeyBegin, KeyEnd))],
                rows => [{Id, Key} || {{'$redwall', session_owned, [Id, Key]}, true} <- redwall:wait(redwall:get_range(Tx, Begin, End))],
                ended => redwall_session:ended(Tx)
            }
    end.

%% The acknowledged change of each owned key with the highest commit
%% version. Two transactions that change one key conflict, so they have
%% different versions.
owned_acked(Tab) ->
    lists:foldl(
        fun({Key, Change = #{version := Version}}, Acc) ->
            case Acc of
                #{Key := #{version := Higher}} when Higher > Version -> Acc;
                _ -> Acc#{Key => Change}
            end
        end,
        #{},
        [
            {Key, #{version => Version, client => C, kind => Kind, id => Id}}
         || [C, #{keys := Keys, kind := Kind, id := Id, outcome := {acked, Version}}] <- ets:match(Tab, {{owned_write, '$1'}, '$2'}),
            Key <- Keys
        ]
    ).

%% Compares the owned keys of an audit with the sessions `Ids', which are
%% open, and with the changes `Acked' that the clients had an answer for
%% before the audit started. The violations are:
%%
%% <ul>
%% <li>`owned_rows': an owned key has no ownership row of its owner, or an
%%   ownership row names a key with another owner or an absent key.</li>
%% <li>`owned_abandoned': a session has an ownership row, is not open, and
%%   has no end record.</li>
%% <li>`owned_kept': the database does not have the value of the last
%%   acknowledged set of a key, the session of the set is open, and no
%%   other client can have changed the key after the set.</li>
%% </ul>
%%
%% The planted defect `owned_clear_foreign' also breaks `owned_rows' in
%% most runs. The audit does not check `owned_rows' with that defect, so
%% that the runs reach a violation of `owned_kept'.
owned_audit(_Tab, Owned, _Acked, _Ids, _Detail) when map_size(Owned) =:= 0 ->
    true;
owned_audit(Tab, #{owned := Owned, rows := Rows, ended := Ended}, Acked, Ids, Detail) ->
    [{sessions, Mode}] = ets:lookup(Tab, sessions),
    Pairs = lists:sort([{Id, Key} || {Key, Id, _Value} <- Owned]),
    _ =
        Mode =/= owned_clear_foreign andalso Pairs =/= lists:sort(Rows) andalso
            session_violation(Tab, owned_rows, Detail#{owned => Pairs, rows => Rows}),
    _ = [
        session_violation(Tab, owned_abandoned, Detail#{id => Id, key => Key, ended => Ended})
     || {Id, Key} <- Rows, not lists:member(Id, Ids), not lists:member(Id, Ended)
    ],
    %% The changes of the clients after the read of the audit, so that they
    %% include every change that the audit can have read.
    Writes = [{C, Write} || [C, Write] <- ets:match(Tab, {{owned_write, '$1'}, '$2'})],
    _ = [
        session_violation(Tab, owned_kept, Detail#{key => Key, set => Set, found => lists:keyfind(Key, 1, Owned)})
     || {Key, Set = #{kind := set, id := Id, client := C, version := Version}} <- lists:sort(maps:to_list(Acked)),
        lists:member(Id, Ids),
        not owned_explained(lists:keyfind(Key, 1, Owned), Key, Id, C, Version, Writes)
    ],
    _ = ets:update_counter(Tab, session_owned_audit_keys, length(Owned), {session_owned_audit_keys, 0}),
    Waiting = length([Id || {_Key, Id, _Value} <- Owned, not lists:member(Id, Ids)]),
    _ = ets:update_counter(Tab, session_owned_audit_ended, Waiting, {session_owned_audit_ended, 0}),
    true.

%% Whether the state of the key `Key' in an audit agrees with the
%% acknowledged set of the client `C' at the version `Version'.
owned_explained({_Key, Id, {owned, C}}, _, Id, C, _Version, _Writes) ->
    true;
owned_explained({_, _Id, {owned, Other}}, Key, _, _C, Version, Writes) ->
    [] =/= [W || {Client, W = #{kind := set}} <- Writes, Client =:= Other, owned_can_follow(W, Key, Version)];
owned_explained(false, Key, _Id, C, Version, Writes) ->
    %% A client has cleared the key, or another session has taken the key
    %% and has ended.
    [] =/= [W || {Client, W} <- Writes, Client =/= C, owned_can_follow(W, Key, Version)].

owned_can_follow(#{keys := Keys, outcome := Outcome}, Key, Version) ->
    lists:member(Key, Keys) andalso
        case Outcome of
            {acked, Later} -> Later > Version;
            unknown -> true;
            _ -> false
        end.

session_violation(Tab, Property, Detail) ->
    ets:insert_new(Tab, {{session_violation, Property}, Detail}).

%% Starts the worker of the second cluster `b' on the node of the caller,
%% with the class and the candidate of the worker of the first cluster.
%% A worker of the class `stateless' also has a StorageServer of the
%% second cluster, with the storage engine `redwall_storage_test_engine'.
%% The processes of the second cluster have the registered names of
%% `redwall_cluster' for the cluster `b', and record their rows in the
%% table `TabB'. See "Runs with two clusters" in `redwall_dst'.
second_worker(TabB, LocalB, Node, Class, Candidate) ->
    Name = redwall_cluster:worker(b),
    Roles = fun(Role, Options) -> start_role(TabB, Node, correct, Role, Options) end,
    Options0 = #{name => Name, coordinators => {local, LocalB}, class => Class, roles => Roles, poll_ms => 200, cstate_timeout_ms => 500},
    {ok, Worker} = redwall_worker:start(with_candidate(Options0, Candidate, TabB, Node, correct)),
    true = ets:insert(TabB, {{worker, Node}, Worker, Class}),
    _ =
        case redwall_worker:info(Name) of
            #{candidate := Controller} when is_pid(Controller) -> ets:insert(TabB, {{controller, Node}, Controller});
            _ -> true
        end,
    case Class of
        stateless ->
            {ok, Storage} = redwall_storage:start(#{
                name => redwall_cluster:storage(b),
                coordinators => {local, LocalB},
                worker => Name,
                engine => redwall_storage_test_engine,
                poll_ms => 100
            }),
            true = ets:insert(TabB, {{storage_started, Node}, Storage});
        log ->
            true
    end.

%% A transaction of the second cluster, on a worker node. The client
%% opens the database with `redwall:open(#{cluster => b})'. The
%% transaction reads the key `counter' and writes the value plus 1. It
%% also reads one key of the first cluster's workload and writes the
%% value `{b, C}' to it. A value of the first cluster in that key is a
%% violation of `isolation'. The client records the value of the counter
%% that its transaction read in the row `{b_ack, C}' of `TabB'.
%%
%% With the planted defect `wrong_cluster', the client opens the database
%% of the first cluster: the Proxy of the worker of the first cluster on
%% its node, and the StorageServers of the first cluster.
b_transaction(Tab, TabB, C, R, Mode) ->
    ?ETA_LABEL({b_transaction, C}),
    ok = join(Tab, Mode),
    Key = lists:nth(R rem 4 + 1, keys()),
    try
        Db =
            case Mode of
                wrong_cluster ->
                    redwall:open(#{
                        proxy => fun() -> hd(maps:get(proxies, redwall_worker:db_info(worker_name()))) end,
                        storage => fun() -> [Pid || Pid <- storages(Tab), is_process_alive(Pid)] end
                    });
                _ ->
                    redwall:open(#{cluster => b})
            end,
        {Counter, Found} = redwall:transactional(Db, fun(Tx) -> increment(Tx, Key, {b, C}) end),
        _ = isolated(TabB, C, Key, Found),
        true = ets:insert(TabB, {{b_ack, C}, Counter})
    catch
        Class:Reason ->
            true = ets:insert(TabB, {{b_failed, C}, {Class, reason(Reason)}})
    end.

%% The transaction of the second cluster after the last operation of the
%% run, on a worker node. The client waits until every other client of the
%% second cluster has ended, because a client can commit long after its
%% operation. The harness records the row `{b_client, C}' of a client when
%% it starts the client, before the client runs. It then tries until the increment commits, and reads the
%% counter in a second transaction. It records the row `b_final'. The
%% worker of the node can start after the client.
b_final(Tab, TabB, C) ->
    ?ETA_LABEL(b_final),
    ok = join(Tab, correct),
    case [Pid || [Pid] <- ets:match(TabB, {{b_client, '_'}, '$1'}), is_process_alive(Pid)] of
        [] ->
            b_final_transaction(TabB, C);
        _Running ->
            ok = timer:sleep(100),
            b_final(Tab, TabB, C)
    end.

b_final_transaction(TabB, C) ->
    try
        Db = redwall:open(#{cluster => b}),
        {Counter, Found} = redwall:transactional(Db, fun(Tx) -> increment(Tx, hd(keys()), {b, C}) end),
        _ = isolated(TabB, C, hd(keys()), Found),
        Final = redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, counter)) end),
        true = ets:insert(TabB, [{{b_ack, C}, Counter}, {b_final, Final}]),
        ok
    catch
        _:_ ->
            ok = timer:sleep(100),
            b_final_transaction(TabB, C)
    end.

%% The two reads start before the read version is known.
increment(Tx, Key, Value) ->
    Reads = [redwall:get(Tx, counter), redwall:get(Tx, Key)],
    [Stored, Found] = redwall:wait_for_all(Reads),
    Counter =
        case Stored of
            not_found -> 0;
            Number -> Number
        end,
    ok = redwall:set(Tx, counter, Counter + 1),
    ok = redwall:set(Tx, Key, Value),
    {Counter, Found}.

%% Records a violation of `isolation' if the second cluster returned a
%% value of the first cluster.
isolated(_TabB, _C, _Key, not_found) ->
    true;
isolated(_TabB, _C, _Key, {b, _}) ->
    true;
isolated(TabB, C, Key, Found) ->
    ets:insert(TabB, {{b_violation, C}, #{property => isolation, key => Key, found => Found}}).

%% Records the StorageServer `Storage' of the place `Slot' in the list of
%% the coordinated state, under the name of the place. A run with the pop
%% uses this function. A ClusterController sends a pop when every
%% StorageServer of that list has answered. The function tries `Tries'
%% times, because the coordinated state can give no answer.
register_storage(_CState, _Slot, _Storage, 0) ->
    ok;
register_storage(CState, Slot, Storage, Tries) ->
    Name = list_to_atom(lists:concat(["storage_", Slot])),
    try redwall_cstate:storage(coordinators(CState), Name, Storage, 500) of
        ok -> ok;
        _ -> register_storage(CState, Slot, Storage, Tries - 1)
    catch
        _:_ -> register_storage(CState, Slot, Storage, Tries - 1)
    end.

%% Starts a role on the node `Node', for the worker of that node.
start_role(Tab, Node, Mode, Role, Options0) ->
    Count = ets:update_counter(Tab, roles, 1, {roles, 0}),
    Options =
        case {Role, Mode} of
            {log, no_copy} -> Options0#{records := []};
            {log, no_push_order} -> Options0#{order => false};
            {proxy, _} -> maps:merge(maps:merge(Options0, proxy_options(Count, Mode)), rate_options(Tab, Mode));
            _ -> Options0
        end,
    Start =
        case Role of
            log -> fun redwall_log:start/1;
            proxy -> fun redwall_epoch:start/1
        end,
    case Start(Options) of
        {ok, Pid} ->
            Key =
                case Options of
                    #{id := Id} when Role =:= log -> {log, Id};
                    _ -> {Role, Count}
                end,
            %% The row `{proxy, _}' of the process of an epoch has the
            %% epoch, so the function `event/3' inserts it after the
            %% recovery. The row `{sequencer, _}' has each such process
            %% from its start.
            _ =
                case Role of
                    proxy -> ets:insert(Tab, {{sequencer, {controller, Count}}, Pid});
                    log -> ets:insert(Tab, {Key, Pid})
                end,
            true = ets:insert(Tab, {{at, Pid}, Node, Role}),
            {ok, Pid};
        Error ->
            Error
    end.

%% Records an event of a ClusterController in the table of the run.
event(Tab, Node, {leader, Term}) ->
    %% A second leader of one term is a violation of `one_leader'.
    ets:insert_new(Tab, {{leader, Term}, Node}) orelse ets:insert(Tab, {{second_leader, Term}, Node});
event(Tab, _Node, {recovered, #{epoch := Epoch, recovery_version := RV, previous_epoch_end_version := PEV, proxy := Proxy}}) ->
    ets:insert(Tab, [{{proxy, {controller, Epoch}}, Proxy, Epoch}, {{recovered, {controller, Epoch}}, Epoch, PEV, RV}]);
event(Tab, _Node, {recovery_failed, Reason}) ->
    Count = ets:update_counter(Tab, events, 1, {events, 0}),
    Short =
        case Reason of
            _ when is_tuple(Reason) -> element(1, Reason);
            _ -> Reason
        end,
    ets:insert(Tab, {{recovery_failed, {controller, Count}}, {controller, Short}});
event(Tab, _Node, {superseded, Epoch, _Count}) ->
    ets:insert(Tab, {{superseded, Epoch}, true});
event(Tab, _Node, {role_failed, Role, _Pid}) ->
    Count = ets:update_counter(Tab, events, 1, {events, 0}),
    ets:insert(Tab, {{role_failed, Count}, Role});
event(Tab, _Node, {sessions, #{ends := Ends, before := Before, open := Open}}) ->
    %% A committed transaction of a leader for the sessions. A session
    %% that two transactions open is a violation of `session_unique'.
    true = ets:insert(Tab, [{{session_ended, Id}, true} || Id <- Ends]),
    _ = [
        ets:insert_new(Tab, {{session_opened, Id}, Node}) orelse session_violation(Tab, session_unique, #{id => Id})
     || {Id, Node} <- Open -- Before
    ],
    true;
event(Tab, _Node, {cleanup, Result}) ->
    Count = ets:update_counter(Tab, events, 1, {events, 0}),
    ets:insert(Tab, {{session_cleanup, Count}, Result});
event(_Tab, _Node, _Event) ->
    true.

%% Asks each ClusterController process of the run for a recovery. The
%% leader recruits, and a candidate ignores the request.
force_recovery(Tab) ->
    lists:foreach(
        fun([Controller]) -> redwall_cluster_controller:force_recovery(Controller) end,
        lists:sort(ets:match(Tab, {{controller, '_'}, '$1'}))
    ).

%% The options of the process of an epoch for a planted defect. `Count'
%% selects the batch time of 0 ms, 5 ms or 50 ms of the virtual clock.
%% 1 process in 2 closes a batch at once when no batch is in progress,
%% 1 process in 2 shares the confirmations for read versions, and 1
%% process in 2 has 3 batches in progress at the same time (`batch_depth').
proxy_options(Count, Mode) ->
    Options = #{
        ack =>
            case Mode of
                ack_replicas -> replicas;
                _ -> all
            end,
        report => Mode =/= no_report,
        confirm => Mode =/= no_confirm,
        check => Mode =/= no_check,
        check_ranges => Mode =/= no_range_check,
        check_batch => Mode =/= no_batch_check,
        check_write_ranges => Mode =/= no_write_range,
        equal_keys => Mode =/= no_equal_keys,
        batch_ms => lists:nth(Count rem 3 + 1, [0, 5, 50]),
        batch_idle => Count rem 2 =:= 0,
        read_version_share => Count div 2 rem 2 =:= 0,
        batch_depth => lists:nth(Count div 4 rem 2 + 1, [1, 3])
    },
    case Mode of
        %% The planted defect: the first commit version of an epoch is the
        %% Recovery Version plus 1, inside the MVCC window.
        no_gap -> Options#{epoch_gap => 1};
        _ -> Options
    end.

%% The options of the process of an epoch in a run with a limit of the
%% commit rate. A run has a few mutations per second of the virtual clock,
%% so the times and the lowest rate are below the defaults. See "Runs with
%% a limit of the commit rate" in `redwall_dst'.
rate_options(Tab, Mode) ->
    case ets:member(Tab, rate) of
        false ->
            #{};
        true ->
            #{
                storages => fun() -> storages(Tab) end,
                rate_sample_ms => 20,
                rate_target_ms => 60,
                rate_spring_ms => 30,
                rate_lowest => 10,
                rate_max_wait_ms => 300,
                rate_defect =>
                    case Mode of
                        rate_commit -> commit;
                        rate_lose -> lose;
                        _ -> none
                    end
            }
    end.

%% Records the node of the caller in the table of the run. The workload
%% cuts connections between the recorded nodes. Two nodes connect with the
%% first message between them.
join(Tab, _Mode) ->
    true = ets:insert(Tab, {{node, node()}, true}),
    ok.

%% Starts a LogServer on the node of the caller. `erpc' calls this
%% function on the node of the LogServer.
%%
%% 1 LogServer in 2 has a limit of 1 byte for the answer to a tail request.
%% Each of its answers has one record. The records of a run are too small
%% for the default limit.
start_log(Tab, Log = #{id := Id = {Epoch, Index}}, Mode) ->
    ?ETA_LABEL(log_starter),
    ok = join(Tab, Mode),
    Order = Log#{order => Mode =/= no_push_order},
    Options =
        case (Epoch + Index) rem 2 of
            0 -> Order#{tail_bytes => 1};
            1 -> Order
        end,
    case redwall_log:start(Options) of
        {ok, Pid} ->
            true = ets:insert(Tab, {{log, Id}, Pid}),
            {ok, Pid};
        Error ->
            Error
    end.

%% Runs one transaction. `C' is the number of the client.
%%
%% The client gets a read version from the Proxy `Reader', and commits
%% through the Proxy `Proxy' of `Epoch'. The two Proxies can belong to
%% different epochs. `R' selects the keys that the transaction reads and
%% writes. The transaction writes at least one key, and the value of each
%% key is `{client, C}'.
%%
%% 2 transactions in 7 also read one key range. The range starts at one of
%% the 4 keys and ends at a later key, or after the last key. The client
%% reads the range from the StorageServer, and sends the range to the Proxy
%% as a read range. The client records the keys of the range as read keys,
%% with `not_found' for a key that the StorageServer did not return.
%%
%% 2 transactions in 11 clear one key range before they write their keys.
%% The cleared keys of the transaction are the keys of the range that the
%% transaction does not write. The client records them before the commit,
%% in the row `{attempt, C}', because a clear can be applied when the
%% client receives no answer.
%%
%% The client records every read version that it receives, also when the
%% commit fails. With the read version, the client reads its read keys from
%% the StorageServer, and records the values. The reads and the commit go
%% through the client library, `redwall'.
%%
%% One client in three waits between the read version and the commit, for
%% 20 ms to 100 ms of the virtual clock. A recovery can end the epoch in
%% that time. After the wait the client commits through the Proxy of the
%% highest epoch that runs. These clients bring a read version of an ended
%% epoch to the Resolver of a later epoch.
%%
%% A Proxy collects the commits of a short time into one batch, so two
%% clients can receive one LSN. The client records the index of its
%% transaction in the batch.
%%
%% The table of the run has a counter, `stamp'. The client takes a stamp
%% before it asks for the read version, and with the answer to the commit.
%% The harness compares the stamps of two clients in `read_version_order'.
%%
%% In a run with the config `keys => mixed', the 4 keys are terms of 4
%% types, and `R' selects the form of the number key and the form of the
%% tuple key of the client. See `keys/2' and "Runs with mixed keys" in
%% `redwall_dst'. The client calls the client library with its forms of
%% the keys. Every key that the client records in the table of the run is
%% the canonical form of the key (`canon/1'), so the harness compares two
%% keys that are equal and not identical as one key.
transaction(Tab, C, {Reader, ReaderEpoch}, Chosen, R) ->
    ?ETA_LABEL({client, C}),
    Space = {_Kind, Keys, _Bound} = key_space(Tab, R),
    Reads = [Key || {I, Key} <- lists:enumerate(0, Keys), (R bsr I) band 1 =:= 1],
    Writes0 = [Key || {I, Key} <- lists:enumerate(4, Keys), (R bsr I) band 1 =:= 1],
    Writes =
        case Writes0 of
            [] -> [lists:nth(R rem length(Keys) + 1, Keys)];
            _ -> Writes0
        end,
    Ranges =
        case R rem 7 < 2 of
            true -> [range(R div 7, Space)];
            false -> []
        end,
    %% The transaction of the client library. Its Proxy is the Proxy that
    %% the row `{commit_proxy, C}' names at the time of the commit. Its
    %% StorageServers are the StorageServers that the table of the run has
    %% at the time of a read. One of them can be killed, with its new
    %% StorageServer not yet started. The client library reads the ETS
    %% table of a StorageServer on the node of this process. 1 client in
    %% 5 reads by message in every case.
    Direct = R rem 5 =/= 0,
    Db = redwall:open(#{
        proxy => fun() -> ets:lookup_element(Tab, {commit_proxy, C}, 2) end,
        storage => fun() -> storages(Tab) end,
        direct => Direct
    }),
    Tx = redwall:create_transaction(Db),
    Start = ets:update_counter(Tab, stamp, 1, {stamp, 0}),
    %% The client asks the Proxy `Reader' for the read version itself,
    %% because the Proxy of the commit can be another one.
    case redwall_epoch:read_version(Reader) of
        {ok, ReadVersion} ->
            ok = redwall:set_read_version(Tx, ReadVersion),
            Read = #{read_version => ReadVersion, reader_epoch => ReaderEpoch, start => Start},
            true = ets:insert(Tab, {{read, C}, Read}),
            case read_keys(Tab, Db, Tx, Reads, Ranges, Space) of
                {ok, Values, Generation, Down} ->
                    true = ets:insert(Tab, {{read, C}, Read#{values => Values, ranges => Ranges, storage => Generation, down => Down, direct => Direct, local => node() =/= clients}}),
                    ok = count_forms(Tab, read, Reads, Space),
                    %% What the client observed, for the external checker.
                    %% See `redwall_dst_history'.
                    ReadEnd = ets:update_counter(Tab, stamp, 1, {stamp, 0}),
                    true = ets:insert(Tab, {{history, C}, #{start => Start, read_end => ReadEnd, reads => Values, outcome => read}}),
                    commit(Tab, C, Tx, Read, {Reads, Ranges}, Writes, Chosen, R, Space);
                {error, transaction_too_old} ->
                    %% The read version is below the MVCC window of the
                    %% StorageServer.
                    true = ets:insert(Tab, {{read_too_old, C}, ReaderEpoch});
                {error, _Code} ->
                    true = ets:insert(Tab, {{no_read, C}, ReaderEpoch})
            end;
        {error, _Reason} ->
            true = ets:insert(Tab, {{no_read_version, C}, ReaderEpoch})
    end.

%% Runs a transaction that reads nothing and writes 1 or 2 keys, through the
%% Proxy `Proxy' of the epoch `Epoch'. The Resolver admits it, and no
%% StorageServer delays the client. A run with a limit of the commit rate has
%% this operation.
write(Tab, C, {Proxy, Epoch}, R) ->
    ?ETA_LABEL({client, C}),
    {_Kind, Keys, _Bound} = key_space(Tab, R),
    Writes = lists:usort([lists:nth(R rem 4 + 1, Keys), lists:nth(R div 4 rem 4 + 1, Keys)]),
    Tx = redwall:create_transaction(redwall:open(#{proxy => Proxy, storage => fun() -> storages(Tab) end})),
    Start = ets:update_counter(Tab, stamp, 1, {stamp, 0}),
    %% Porcupine accepts only a history in which the reads end after the
    %% start.
    ReadEnd = ets:update_counter(Tab, stamp, 1, {stamp, 0}),
    lists:foreach(fun(Key) -> ok = redwall:set(Tx, Key, {client, C}) end, Writes),
    true = ets:insert(Tab, [
        {{invoked, C}, Epoch},
        {{commit_proxy, C}, Proxy},
        {{attempt, C}, []},
        {{history, C}, #{start => Start, read_end => ReadEnd, reads => [], writes => canon(Writes), clears => [], outcome => unknown}}
    ]),
    Txn = #{read_version => 0, reader_epoch => Epoch, reads => [], writes => canon(Writes), clears => [], cleared => [], ranges => [], start => Start},
    commit(Tab, C, Tx, {Proxy, Epoch}, Txn, fun() -> ok end).

%% Creates one watch, and waits for its future. `C' is the number of the
%% client, and `R' selects the key and the kind of the transaction. See
%% "Runs with watches" in `redwall_dst'.
%%
%% <ul>
%% <li>In a run without the config `watch_clears', 2 clients in 3 set the
%%   key to `{watch, C}' and create the watch in the same transaction. The
%%   other clients read the key and create the watch, in a transaction
%%   without a mutation.</li>
%% <li>In a run with the config `watch_clears', 1 client in 3 sets the
%%   key to `{watch, C}', 1 client in 3 reads the key, and 1 client in 3
%%   clears the key. Each client creates the watch in the same
%%   transaction. The value of the watch of a client that clears the key
%%   is `not_found'.</li>
%% <li>The Proxy of the database is the Proxy of the highest epoch that
%%   runs, at the time of each request. The StorageServers are the
%%   StorageServers of the table of the run at that time.</li>
%% <li>After a commit, the client records the row `{watch, C}' with the
%%   key, the value, the version and the kind of the watch. When the
%%   future is ready, the client records the row `{watch_fired, C}', and
%%   reads the key in a new transaction.</li>
%% <li>In a run without the config `watch_clears', the value of the watch
%%   as the result of that read is a violation of `watch_change'. The
%%   client records the violation.</li>
%% <li>In a run with the config `watch_clears', the client records the
%%   value and the read version of that read in the row
%%   `{watch_reread, C}'. The harness decides `watch_change' from the row
%%   and from the records of the LogServers.</li>
%% <li>After a failed commit, the future must have the error of the
%%   commit (`watch_error').</li>
%% </ul>
watch(Tab, C, R) ->
    [{watches, Kind}] = ets:lookup(Tab, watches),
    Key = watch_key(R rem 2 + 1),
    Db = watch_db(Tab, R rem 5 =/= 0, Kind),
    Tx = redwall:create_transaction(Db),
    Act = watch_kind(Tab, R),
    try
        watch_create(Tx, Key, C, Act)
    of
        {Value, Future} ->
            true = watcher(Tab, C, Future),
            try redwall:wait(redwall:commit(Tx)) of
                ok ->
                    Version =
                        case redwall:get_committed_version(Tx) of
                            -1 -> redwall:wait(redwall:get_read_version(Tx));
                            LSN -> LSN
                        end,
                    true = ets:insert(Tab, {{watch, C}, watch_row(Tab, Key, Value, Version, Act)}),
                    watch_wait(Tab, C, Db, Key, Value, Future, Kind)
            catch
                error:{redwall_error, Code} ->
                    Got =
                        try
                            redwall:wait(Future, [{timeout, 1000}])
                        catch
                            error:{redwall_error, FutureCode} -> FutureCode;
                            error:{timeout, _} -> timeout
                        end,
                    case Got of
                        Code -> ets:insert(Tab, {{watch_error, C}, Code});
                        _ -> ets:insert(Tab, {{watch_violation, C}, #{property => watch_error, client => C, commit => Code, future => Got}})
                    end
            end
    catch
        error:{redwall_error, Code} ->
            %% The read of the key failed.
            ets:insert(Tab, {{watch_no_read, C}, Code})
    end.

%% The database of a client with a watch. `Kind' is `true' or `live'.
%% With `live', a request of a watch has no time limit. With the planted
%% defect `watch_no_verify', the client does not read the key after the
%% answer of a StorageServer.
watch_db(Tab, Direct, Kind) ->
    [{mode, Mode}] = ets:lookup(Tab, mode),
    redwall:open(#{
        proxy => fun() ->
            case latest_proxy(Tab, none) of
                {Proxy, _Epoch} -> Proxy;
                none -> undefined
            end
        end,
        storage => fun() -> storages(Tab) end,
        direct => Direct,
        watch_call_timeout_ms =>
            case Kind of
                live -> infinity;
                true -> 1000
            end,
        watch_verify => Mode =/= watch_no_verify
    }).

%% Records the process of the watch of a future in the table of the run.
%% The process is not linked to the client. The harness stops it at the
%% end of the run.
watcher(Tab, C, {redwall_future, _Reference, {Pid, _Status, _Count}}) ->
    Count = ets:update_counter(Tab, watchers, 1, {watchers, 0}),
    ets:insert(Tab, {{watcher, C, Count}, Pid}).

%% The row `{watch, C}' of a committed watch: the key, the value and the
%% version of the watch, and whether the transaction set the key. In a
%% run with the config `watch_clears', the row also has the kind of the
%% transaction.
watch_row(Tab, Key, Value, Version, Act) ->
    Row = #{key => Key, value => Value, version => Version, set => Act =:= set},
    case ets:member(Tab, watch_clears) of
        true -> Row#{kind => Act};
        false -> Row
    end.

%% The kind of the transaction of a watch: `set', `read' or `clear'. A
%% run without the config `watch_clears' has no kind `clear'.
watch_kind(Tab, R) ->
    case {ets:member(Tab, watch_clears), R rem 3} of
        {_, 0} -> read;
        {true, 2} -> clear;
        {_, _} -> set
    end.

%% Sets, reads or clears the key, and creates the watch in the same
%% transaction. The result has the value of the watch and the future. The
%% value is `not_found' for a key without a value.
watch_create(Tx, Key, C, Act) ->
    Seen =
        case Act of
            set ->
                ok = redwall:set(Tx, Key, {watch, C}),
                {watch, C};
            read ->
                redwall:wait(redwall:get(Tx, Key));
            clear ->
                ok = redwall:clear(Tx, Key),
                not_found
        end,
    {Seen, redwall:watch(Tx, Key)}.

watch_wait(Tab, C, Db, Key, Value, Future, Kind) ->
    Timeout =
        case Kind of
            live -> infinity;
            true -> 3000
        end,
    try redwall:wait(Future, [{timeout, Timeout}]) of
        ok ->
            true = ets:insert(Tab, {{watch_fired, C}, true}),
            case {watch_reread(Db, Key, 10), ets:member(Tab, watch_clears)} of
                {{ok, Seen, ReadVersion}, true} ->
                    %% The harness decides `watch_change'.
                    ets:insert(Tab, {{watch_reread, C}, #{value => Seen, read_version => ReadVersion}});
                {{ok, Value, _ReadVersion}, false} ->
                    ets:insert(Tab, {{watch_violation, C}, #{property => watch_change, client => C, key => Key, value => Value}});
                {{ok, _Other, _ReadVersion}, false} ->
                    ets:insert(Tab, {{watch_checked, C}, true});
                {error, _Clears} ->
                    true
            end
    catch
        error:{timeout, _} ->
            ok = redwall:cancel(Future),
            ets:insert(Tab, {{watch_pending, C}, true});
        error:{redwall_error, Code} ->
            ets:insert(Tab, {{watch_violation, C}, #{property => watch_error, client => C, commit => ok, future => Code}})
    end.

%% Reads the key in a new transaction, for at most `Tries' attempts. The
%% result has the value, or `not_found', and the read version of the
%% read.
watch_reread(_Db, _Key, 0) ->
    error;
watch_reread(Db, Key, Tries) ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction(Db),
    try
        Seen = redwall:wait(redwall:get(redwall:snapshot(Tx), Key)),
        {ok, Seen, redwall:wait(redwall:get_read_version(Tx))}
    catch
        error:{redwall_error, _Code} ->
            ok = timer:sleep(50),
            watch_reread(Db, Key, Tries - 1)
    after
        ets:delete(Table)
    end.

%% Creates one late watch, and waits for its future. The harness starts
%% this client after the last operation of a run with the config
%% `late_watches', when it has stopped the faults. See "Runs with late
%% watches" in `redwall_dst'. `C' is the number of the client, and `R'
%% selects the key and the kind of the transaction, as for `watch/3'.
%%
%% <ul>
%% <li>The client has no time limit: a request of a watch has no time
%%   limit, and the client waits for its future without a limit.</li>
%% <li>The client runs its transaction again after an error, until the
%%   commit succeeds. Before each new attempt it waits for 50 ms. After
%%   every third failed attempt in a row with another error than a
%%   conflict, the client asks the ClusterControllers for a recovery,
%%   because an epoch with a lost message to a LogServer commits no
%%   transaction.</li>
%% <li>After the commit, the client records the row `{watch, C}' with
%%   `late => true'. When the future is ready, it records the rows
%%   `{watch_fired, C}' and `{watch_reread, C}', as `watch/3' does.</li>
%% </ul>
late_watch(Tab, C, R) ->
    Key = watch_key(R rem 2 + 1),
    Db = watch_db(Tab, R rem 5 =/= 0, live),
    Act = watch_kind(Tab, R),
    Create = fun(Tx) ->
        Created = {_Value, Future} = watch_create(Tx, Key, C, Act),
        true = watcher(Tab, C, Future),
        Created
    end,
    {Value, Version, Future} = late_commit(Tab, C, Db, 0, Create),
    true = ets:insert(Tab, {{watch, C}, (watch_row(Tab, Key, Value, Version, Act))#{late => true}}),
    watch_wait(Tab, C, Db, Key, Value, Future, live).

%% Changes the key of the late watches with the number `I': sets the key
%% to `{watch, C}'. The client first waits until `Watchers' late watches
%% have a committed transaction. It runs its transaction again after an
%% error, as `late_watch/3' does. After the commit it records the row
%% `{late_change, C}' with the key and the commit version.
late_change(Tab, C, I, Watchers) ->
    ok = late_await(Tab, Watchers),
    Key = watch_key(I),
    Db = watch_db(Tab, true, live),
    {ok, Version, none} = late_commit(Tab, C, Db, 0, fun(Tx) -> {redwall:set(Tx, Key, {watch, C}), none} end),
    true = ets:insert(Tab, {{late_change, C}, #{key => Key, version => Version}}),
    ok.

%% Waits until the table of the run has `Watchers' late watches.
late_await(Tab, Watchers) ->
    case length([C || [C, #{late := true}] <- ets:match(Tab, {{watch, '$1'}, '$2'})]) >= Watchers of
        true ->
            ok;
        false ->
            ok = timer:sleep(20),
            late_await(Tab, Watchers)
    end.

%% Runs `Fun' in a new transaction and commits, until the commit
%% succeeds. `Fun' returns a result and the future of a watch, or `none'.
%% The result of this function has the result of `Fun', the version of
%% the watch and the future. The version is the commit version, or the
%% read version for a transaction without a mutation. `Failed' is the
%% number of failed attempts in a row with another error than a conflict.
%% `C' is the number of the client.
late_commit(Tab, C, Db, Failed, Fun) ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction(Db),
    try
        {Result, Future} = Fun(Tx),
        try
            ok = redwall:wait(redwall:commit(Tx)),
            Version =
                case redwall:get_committed_version(Tx) of
                    -1 -> redwall:wait(redwall:get_read_version(Tx));
                    LSN -> LSN
                end,
            {done, {Result, Version, Future}}
        catch
            error:{redwall_error, Code} ->
                %% The future of the watch has the error of the commit.
                _ = Future =/= none andalso redwall:cancel(Future, [{flush, true}]),
                {error, Code}
        end
    of
        {done, Done} ->
            Done;
        {error, CommitCode} ->
            late_again(Tab, C, Db, Failed, CommitCode, Fun)
    catch
        error:{redwall_error, ReadCode} ->
            late_again(Tab, C, Db, Failed, ReadCode, Fun)
    after
        ets:delete(Table)
    end.

%% Records the failed attempt of the client `C' in the row
%% `{late_failed, C}', with the number of failed attempts and the last
%% error code, and starts the next attempt.
late_again(Tab, C, Db, Failed0, Code, Fun) ->
    _ = ets:update_counter(Tab, late_retries, 1, {late_retries, 0}),
    Attempts =
        case ets:lookup(Tab, {late_failed, C}) of
            [{_, #{attempts := Before}}] -> Before;
            [] -> 0
        end,
    true = ets:insert(Tab, {{late_failed, C}, #{attempts => Attempts + 1, code => Code}}),
    Failed =
        case Code of
            %% A conflict with another transaction.
            1020 -> 0;
            _ -> Failed0 + 1
        end,
    _ = Failed rem 3 =:= 0 andalso Failed > 0 andalso begin
        _ = ets:update_counter(Tab, late_recoveries, 1, {late_recoveries, 0}),
        force_recovery(Tab)
    end,
    ok = timer:sleep(50),
    late_commit(Tab, C, Db, Failed, Fun).

%% The 2 keys of the watches. They are not keys of the transactions of
%% the workload, and no read range and no cleared range of the workload
%% contains them.
watch_key(I) -> redwall_tuple:pack({<<"w">>, I}).

%% Reads the keys and the ranges through the client library, which reads
%% the ETS table of the StorageServer in this process. The result has
%% `{Key, not_found}' or `{Key, {Value, unknown}}' for each key, and for
%% each key of the workload in each range. The client library does not
%% return the LSN of the record that wrote a value. The harness finds that
%% LSN in the records of the LogServers.
%%
%% Each key of the result is the canonical form of the key. In a run with
%% mixed keys, a read of a range can return a key in another form than
%% the form of the client, because a StorageServer returns the key of the
%% last write that it applied. The function counts these rows in the
%% counter `other_form_rows' of the table of the run.
%%
%% In a run with mixed keys, the function reads every range with
%% `get_range/3', and reads no range with `get_mapped_range/4', because a
%% mapper needs packed keys.
read_keys(Tab, Db, Tx, Keys, Ranges, Space = {Kind, _Keys, _Bound}) ->
    %% `Generation' is the number of StorageServers that the harness
    %% started after a kill. `Down' is the number of StorageServers that
    %% are not alive, and the number of StorageServers.
    Generation = lists:sum([G || [G] <- ets:match(Tab, {{storage, '_'}, '_', '$1', '_'})]),
    Down = {length([x || Storage <- storages(Tab), not is_process_alive(Storage)]), length(storages(Tab))},
    try
        %% 1 range in 4 is read with `get_mapped_range/4' only, with a
        %% mapper that maps each key to itself. The transaction then has
        %% the read conflict ranges of the mapped range read and no other
        %% for the range, and the invariant `no_conflict' checks them.
        Planned = [
            {Range, Kind =:= packed andalso ets:update_counter(Tab, range_number, 1, {range_number, 0}) rem 4 =:= 0}
         || Range <- Ranges
        ],
        %% 1 client in 2 waits for each read before it starts the next one.
        %% Another client starts its reads, and then waits for them in the
        %% reverse order.
        Overlap = ets:update_counter(Tab, read_number, 1, {read_number, 0}) rem 2 =:= 0,
        {Single, RangeRows} = start_reads(Tab, Tx, Keys, [Range || {Range, false} <- Planned], Overlap),
        InRanges = lists:append([
            begin
                Found =
                    case OnlyMapped of
                        true ->
                            _ = ets:update_counter(Tab, own_mapped_reads, 1, {own_mapped_reads, 0}),
                            Mapped = redwall:get_mapped_range(Tx, Begin, End, {<<"k">>, <<"{K[1]}">>}),
                            Rows = [Row || {Row, _Second, [Same]} <- Mapped, Same =:= Row],
                            _ = length(Rows) =:= length(Mapped) orelse ets:insert(Tab, {{mapped_differs, {own, Begin, End}}, #{range => Range, mapped => Mapped}}),
                            Rows;
                        false ->
                            {Range, Rows} = lists:keyfind(Range, 1, RangeRows),
                            ok = select(Tab, Tx, Range, Rows),
                            Rows
                    end,
                ok = mapped_range(Tab, Db, redwall:wait(redwall:get_read_version(Tx)), Range, Found, Kind),
                ok = range_options(Tab, Db, redwall:wait(redwall:get_read_version(Tx)), Range, Found, Kind),
                %% The read returns no key outside the range, and the keys
                %% are in their order.
                InRange = keys_in(Range, Space),
                Canonical = canon(Found),
                [] = [Key || {Key, _Value} <- Canonical, not lists:member(Key, canon(InRange))],
                Found = lists:ukeysort(1, Found),
                Other = length([Key || {Key, _Value} <- Found, not lists:member(Key, InRange)]),
                _ = Other > 0 andalso ets:update_counter(Tab, other_form_rows, Other, {other_form_rows, 0}),
                [{canon(Key), found(proplists:get_value(canon(Key), Canonical, not_found))} || Key <- InRange]
            end
         || {Range = {Begin, End}, OnlyMapped} <- Planned
        ]),
        {ok, Single ++ InRanges, Generation, Down}
    catch
        error:{redwall_error, 1007} -> {error, transaction_too_old};
        error:{redwall_error, Code} -> {error, Code}
    end.

start_reads(_Tab, Tx, Keys, Ranges, false) ->
    Single = [{canon(Key), found(redwall:wait(redwall:get(Tx, Key)))} || Key <- Keys],
    {Single, [{Range, redwall:get_range(Tx, Begin, End)} || Range = {Begin, End} <- Ranges]};
start_reads(Tab, Tx, Keys, Ranges, true) ->
    KeyReads = [{Key, redwall:get(Tx, Key)} || Key <- Keys],
    RangeReads = [{Range, redwall:get_range(Tx, Begin, End, [{wait, false}])} || Range = {Begin, End} <- Ranges],
    Waiting = length([x || {_, {redwall_future, _, _}} <- KeyReads ++ RangeReads]),
    _ = Waiting > 1 andalso ets:update_counter(Tab, overlapping_reads, Waiting, {overlapping_reads, 0}),
    RangeRows = [{Range, redwall:wait(Read)} || {Range, Read} <- lists:reverse(RangeReads)],
    Single = [{canon(Key), found(redwall:wait(Read))} || {Key, Read} <- lists:reverse(KeyReads)],
    {lists:reverse(Single), RangeRows}.

%% Evaluates two match specs on the range with `redwall:select/4', at the
%% read version of the transaction. The first one returns every row, and
%% the second one the keys of the rows of a client with an even number.
%% The results must be the results of `ets:match_spec_run/2' on `Found',
%% the result of `get_range/3'. The function records a difference in the
%% table of the run, for the invariant `select_agrees'. The function
%% compares the canonical forms of the results, because two reads at one
%% read version can return one key in two forms.
select(Tab, Tx, {Begin, End}, Found) ->
    Specs = [
        [{{'$1', '$2'}, [], [{{'$1', '$2'}}]}],
        [{{'$1', {client, '$2'}}, [{'=:=', {'rem', '$2', 2}, 0}], ['$1']}]
    ],
    lists:foreach(
        fun(Spec) ->
            Expected = ets:match_spec_run(Found, ets:match_spec_compile(Spec)),
            N = ets:update_counter(Tab, selects, 1, {selects, 0}),
            Limit = N rem 3 + 1,
            First = lists:sublist(Expected, Limit),
            Selected = {redwall:select(Tx, Begin, End, Spec), redwall:select(Tx, Begin, End, Spec, [{limit, Limit}])},
            case canon(Selected) =:= canon({Expected, First}) of
                true -> ok;
                false -> true = ets:insert(Tab, {{select_differs, N}, #{range => {Begin, End}, expected => Expected, limit => Limit, selected => Selected}})
            end
        end,
        Specs
    ).

%% Reads the range with `redwall:get_mapped_range/4' and two mappers, at
%% the read version of the transaction:
%%
%% <ul>
%% <li>The mapper `{<<"k">>, <<"{K[1]}">>}' maps each key to itself, so the
%%   second read of a row must return the row.</li>
%% <li>The mapper `{<<"k">>, <<"{...}">>}' maps each key to every key of
%%   the workload, so the second read of a row must return the result of
%%   `get_range/3' on every key.</li>
%% </ul>
%%
%% `Found' is the result of `get_range/3' on the range. The reads use a
%% second transaction with the same read version, so that the transaction
%% of the client gets no read conflict range from them. The function
%% records a difference in the table of the run, for the invariant
%% `mapped_range_agrees'.
%%
%% In a run with mixed keys, the function reads nothing, because a mapper
%% needs packed keys.
mapped_range(_Tab, _Db, _ReadVersion, _Range, _Found, mixed) ->
    ok;
mapped_range(Tab, Db, ReadVersion, {Begin, End}, Found, packed) ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction(Db),
    try
        ok = redwall:set_read_version(Tx, ReadVersion),
        Every = {From, To} = redwall_mapper:range(range, redwall_tuple:pack({<<"k">>})),
        All = redwall:get_range(redwall:snapshot(Tx), From, To),
        Cases = [
            {{<<"k">>, <<"{K[1]}">>}, [{Row, redwall_mapper:range(point, Key), [Row]} || Row = {Key, _Value} <- Found]},
            {{<<"k">>, <<"{...}">>}, [{Row, Every, All} || Row <- Found]}
        ],
        lists:foreach(
            fun({Mapper, Expected}) ->
                N = ets:update_counter(Tab, mapped_reads, 1, {mapped_reads, 0}),
                Limit = N rem 3 + 1,
                First = lists:sublist(Expected, Limit),
                case {redwall:get_mapped_range(Tx, Begin, End, Mapper), redwall:get_mapped_range(Tx, Begin, End, Mapper, [{limit, Limit}])} of
                    {Expected, First} -> ok;
                    Other -> true = ets:insert(Tab, {{mapped_differs, N}, #{range => {Begin, End}, mapper => Mapper, expected => Expected, limit => Limit, mapped => Other}})
                end
            end,
            Cases
        )
    after
        ets:delete(Table)
    end.

%% Reads the range with the options `reverse' and `limit' of
%% `redwall:get_range/4', and resolves two key selectors with
%% `redwall:get_key/2', at the read version of the transaction. `Found'
%% is the result of `get_range/3' on the range. The reads use a second
%% transaction with the same read version, in a database with the kind
%% `binary', which has key selectors. The function records a difference
%% in the table of the run, for the invariant `range_options_agree'.
%%
%% In a run with mixed keys, the database of the second transaction has
%% the kind `any', because the kind `binary' accepts binary keys only.
%% The function then reads the range with the options, and resolves no
%% key selector, because a database of the kind `any' has no key
%% selectors. The function compares the canonical forms of the results.
range_options(Tab, {redwall_database, Servers}, ReadVersion, {Begin, End}, Found, mixed) ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction({redwall_database, Servers}),
    try
        ok = redwall:set_read_version(Tx, ReadVersion),
        N = ets:update_counter(Tab, range_option_reads, 1, {range_option_reads, 0}),
        Limit = N rem 3 + 1,
        Backward = lists:reverse(Found),
        Expected = {Backward, lists:sublist(Found, Limit), lists:sublist(Backward, Limit)},
        Read = {
            redwall:get_range(Tx, Begin, End, [{reverse, true}]),
            redwall:get_range(Tx, Begin, End, [{limit, Limit}]),
            redwall:get_range(Tx, Begin, End, [{limit, Limit}, {reverse, true}])
        },
        _ = canon(Read) =:= canon(Expected) orelse ets:insert(Tab, {{range_options_differ, N}, #{range => {Begin, End}, limit => Limit, expected => Expected, read => Read}}),
        ok
    after
        ets:delete(Table)
    end;
range_options(Tab, {redwall_database, Servers}, ReadVersion, {Begin, End}, Found, packed) ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction({redwall_database, Servers#{keys => binary}}),
    try
        ok = redwall:set_read_version(Tx, ReadVersion),
        N = ets:update_counter(Tab, range_option_reads, 1, {range_option_reads, 0}),
        Limit = N rem 3 + 1,
        Backward = lists:reverse(Found),
        %% Every key of the database, for the keys of the selectors. A
        %% run with watches also has the keys of the watches.
        Keys = [Key || {Key, _Value} <- redwall:get_range(redwall:snapshot(Tx), <<>>, <<255>>)],
        Expected = {
            Backward,
            lists:sublist(Found, Limit),
            lists:sublist(Backward, Limit),
            %% The first key at or above `Begin', and the last key below
            %% `End', or a bound of the keys of the kind `binary'.
            hd([Key || Key <- Keys, Key >= Begin] ++ [<<255>>]),
            lists:last([<<>> | [Key || Key <- Keys, Key < End]])
        },
        Read = {
            redwall:get_range(Tx, Begin, End, [{reverse, true}]),
            redwall:get_range(Tx, Begin, End, [{limit, Limit}]),
            redwall:get_range(Tx, Begin, End, [{limit, Limit}, {reverse, true}]),
            redwall:wait(redwall:get_key(Tx, redwall_key:first_greater_or_equal(Begin))),
            redwall:wait(redwall:get_key(Tx, redwall_key:last_less_than(End)))
        },
        _ = Read =:= Expected orelse ets:insert(Tab, {{range_options_differ, N}, #{range => {Begin, End}, limit => Limit, expected => Expected, read => Read}}),
        ok
    after
        ets:delete(Table)
    end.

%% The coordinators for the options of a process. `CState' is the
%% coordinated state of the run: `{local, Pid}' for a
%% `redwall_cstate_local' process, or `{peace, Tab, Ids}' for a peace
%% cluster with the servers `Ids'. A process of a run with a peace
%% cluster reads the list of the coordinators from the `persistent_term'
%% `term_key()' of its simulated node, as a process of the application
%% does. The harness writes the first list to the term of the VM, which
%% each simulated node reads until the node writes a term of its own. See
%% "Runs with changes of the coordinators" in `redwall_dst'.
coordinators({local, Pid}) -> {local, Pid};
coordinators({peace, _Tab, _Ids}) -> {backend, redwall_peace, {persistent_term, term_key()}}.

%% The key of the `persistent_term' of the list of the coordinators.
term_key() -> {redwall_dst, coordinators}.

%% The servers of the peace cluster of a run, each on a node of its own.
coordinator_ids() -> [coordinator_id(I) || I <- [1, 2, 3]].

%% The coordinator `I'. The coordinators 4 and higher are the coordinators
%% that a change of the coordinators adds.
coordinator_id(I) -> {list_to_atom("redwall_coordinator_" ++ integer_to_list(I)), coordinator_node(I)}.

coordinator_node(I) -> list_to_atom("coordinator_" ++ integer_to_list(I)).

%% Starts the coordinator `Id' on the node of the caller, and waits. The
%% server is linked to this process, so a kill of this process stops the
%% server. The configuration is the configuration of
%% `redwall_peace', with the machine of the simulation in the
%% place of `redwall_peace_machine'. The coordinator keeps its data in the
%% directory `Dir', on the simulated disk of eta, so a killed coordinator
%% starts again with its data. The snapshot interval of 8 values and the
%% chunk of 64 bytes make a coordinator write a checkpoint in several
%% steps in each run.
coordinator(Id, Dir, Mode) ->
    Wal =
        case Mode of
            %% The planted defect: the coordinator never syncs its files.
            unsynced_coordinators -> #{checkpoint_chunk_bytes => 64, io => redwall_dst_nosync_io};
            _ -> #{checkpoint_chunk_bytes => 64}
        end,
    {ok, Config0} = redwall_peace:config(#{
        id => Id,
        dir => Dir,
        wal => Wal,
        election_timeout_ms => 50,
        heartbeat_ms => 10,
        snapshot_interval => 8
    }),
    Config = Config0#{machine := {module, redwall_dst_machine, []}},
    case peace_server:start_link(Config) of
        {ok, _Pid} ->
            receive
                stop -> ok
            end;
        {error, _Reason} ->
            ok
    end.

%% Forms the peace cluster. The servers start in other processes at the
%% same time, and a message can be lost, so the function tries again
%% until every server has the configuration. It then records the row
%% `cluster_formed' in the table of the run. The harness kills no server
%% of the cluster before that, because `peace:form_cluster/3' needs an
%% answer from every server.
form_cluster(Tab, Ids) ->
    case redwall_peace:form(Ids, 500) of
        ok ->
            true = ets:insert(Tab, {cluster_formed, true}),
            ok;
        {error, _NotRunningOrNotFormed} ->
            ok = timer:sleep(20),
            form_cluster(Tab, Ids)
    end.

%% Changes the coordinators to the list `New', on the node `clients'. The
%% function tries again until the change succeeds, because a coordinator
%% can be down or cut off. It then records the rows that the checks of
%% `redwall_dst' read:
%%
%% <ul>
%% <li>`{coordinator_change, N}' - the list `New' and the members that a
%%   server of `New' reports after the change.</li>
%% <li>`{retired, Id}' for the coordinator `Old' that the change
%%   removed.</li>
%% <li>`members' - the list `New'.</li>
%% </ul>
%%
%% With the planted defect `no_list_write', the function changes the
%% members of the peace cluster and does not write the list to the
%% coordinated state.
change_coordinators(Tab, New, Old, Mode) ->
    ?ETA_LABEL(coordinator_change),
    ok = join(Tab, Mode),
    Servers = coordinators({peace, Tab, []}),
    Result =
        case Mode of
            no_list_write ->
                case peace:change_members(redwall_cstate:coordinator_list(Servers), New, majority, 500) of
                    {ok, ok, _ChangeLeader} -> ok;
                    Error -> Error
                end;
            _ ->
                redwall_peace:change(Servers, New, 500)
        end,
    case Result of
        ok ->
            Members = leader_members(New, 20),
            N = ets:update_counter(Tab, coordinator_changes, 1, {coordinator_changes, 0}),
            true = ets:insert(Tab, [{{coordinator_change, N}, #{list => New, members => Members}}, {{retired, Old}, true}, {members, New}]),
            ok;
        _ ->
            ok = timer:sleep(50),
            change_coordinators(Tab, New, Old, Mode)
    end.

%% The members of the peace cluster that the leader reports, or
%% `unknown' after `Attempts' questions without such an answer. Another
%% server can report the members of an older configuration.
leader_members(_Servers, 0) ->
    unknown;
leader_members(Servers, Attempts) ->
    Server = lists:nth(Attempts rem length(Servers) + 1, Servers),
    case peace:members(Server, 200) of
        {ok, Found, Server} ->
            lists:sort(Found);
        {ok, _Found, Leader} when Leader =/= undefined ->
            case peace:members(Leader, 200) of
                {ok, Found, Leader} -> lists:sort(Found);
                _ -> retry_members(Servers, Attempts)
            end;
        _ ->
            retry_members(Servers, Attempts)
    end.

retry_members(Servers, Attempts) ->
    ok = timer:sleep(20),
    leader_members(Servers, Attempts - 1).

%% Puts the coordinator `Id', which has started again without its data,
%% in the place of its member of the peace cluster. The function tries
%% again until the replacement succeeds, and then records the row
%% `{coordinator_replaced, N}'.
%%
%% With the planted defect `no_apply_wait', the function calls
%% `peace:replace_member/3' and does not wait until every coordinator has
%% applied the configuration.
replace_coordinator(Tab, Id, Mode) ->
    ?ETA_LABEL(coordinator_replacement),
    ok = join(Tab, Mode),
    Servers = coordinators({peace, Tab, []}),
    Result =
        case Mode of
            no_apply_wait ->
                case peace:replace_member(redwall_cstate:coordinator_list(Servers), Id, 500) of
                    {ok, ok, _ReplaceLeader} -> ok;
                    Error -> Error
                end;
            _ ->
                redwall_peace:replace(Servers, Id, 500)
        end,
    case Result of
        ok ->
            N = ets:update_counter(Tab, coordinator_replacements, 1, {coordinator_replacements, 0}),
            true = ets:insert(Tab, {{coordinator_replaced, N}, Id}),
            ok;
        _ ->
            ok = timer:sleep(50),
            replace_coordinator(Tab, Id, Mode)
    end.

%% Waits until a read of the peace cluster succeeds, for at most
%% `Attempts' reads, and then records the row `cluster_ready' in the table
%% of the run. The first `recover' operation starts the servers of the
%% cluster and the first recovery at the same time. Without the wait, the
%% first recovery fails in 99 runs of 100 with `no_leader' or `noproc',
%% and the run has no epoch until the next `recover' operation. A
%% ClusterController recruits again after a failed recovery, so a run
%% with ClusterControllers does not need the wait.
await_cluster(_Tab, {local, _Pid}, _Attempts) ->
    ok;
await_cluster(_Tab, _CState, 0) ->
    ok;
await_cluster(Tab, CState = {peace, _Tab, _Ids}, Attempts) ->
    case redwall_cstate:read(coordinators(CState), 200) of
        {ok, _State} ->
            true = ets:insert(Tab, {cluster_ready, true}),
            ok;
        {error, _Reason} ->
            ok = timer:sleep(20),
            await_cluster(Tab, CState, Attempts - 1)
    end.

%% The StorageServers that the table of the run has.
storages(Tab) ->
    [Storage || [_Slot, Storage] <- lists:sort(ets:match(Tab, {{storage, '$1'}, '$2', '_', '_'}))].

found(not_found) -> not_found;
found(Value) -> {Value, unknown}.

%% The keys of the client in a range, in the forms of the client.
keys_in({Begin, End}, {_Kind, Keys, _Bound}) ->
    [Key || Key <- Keys, Key >= Begin, Key < End].

%% One of the 10 ranges whose bounds are the 4 keys of the client and the
%% upper bound of the keys.
range(R, {_Kind, Keys, Bound}) ->
    Bounds = Keys ++ [Bound],
    Pairs = [{Begin, End} || Begin <- Bounds, End <- Bounds, Begin < End],
    lists:nth(R rem length(Pairs) + 1, Pairs).

commit(Tab, C, Tx, #{read_version := ReadVersion, reader_epoch := ReaderEpoch, start := Start}, {Reads, Ranges}, Writes, Chosen, R, Space) ->
    {Proxy, Epoch} =
        case R rem 3 of
            0 ->
                ok = timer:sleep(20 * (R rem 5 + 1)),
                latest_proxy(Tab, Chosen);
            _ ->
                Chosen
        end,
    true = ets:insert(Tab, [{{invoked, C}, Epoch}, {{commit_proxy, C}, Proxy}]),
    Cleared =
        case R rem 11 < 2 of
            true -> [range(R div 11, Space)];
            false -> []
        end,
    Clears = lists:append([keys_in(Range, Space) || Range <- Cleared]) -- Writes,
    true = ets:insert(Tab, {{attempt, C}, canon(Clears)}),
    lists:foreach(fun({Begin, End}) -> ok = redwall:clear_range(Tx, Begin, End) end, Cleared),
    lists:foreach(fun(Key) -> ok = redwall:set(Tx, Key, {client, C}) end, Writes),
    ok = own_writes(Tab, C, Tx, ReadVersion, Writes, Clears, Space),
    %% From here, the client does not know whether the transaction is
    %% committed, until the commit returns.
    ok = history(Tab, C, #{writes => canon(Writes), clears => canon(Clears), outcome => unknown}),
    Txn = #{
        read_version => ReadVersion,
        reader_epoch => ReaderEpoch,
        %% The read keys and the keys of the read ranges.
        reads => lists:usort(canon(Reads ++ lists:append([keys_in(Range, Space) || Range <- Ranges]))),
        writes => canon(Writes),
        %% The keys that the transaction cleared and did not write.
        clears => canon(Clears),
        cleared => Cleared,
        ranges => Ranges,
        start => Start
    },
    commit(Tab, C, Tx, {Proxy, Epoch}, Txn, fun() -> count_forms(Tab, write, Writes, Space) end).

%% Commits the transaction, and records the outcome. With an
%% acknowledgement, the function records the row `Txn' with the index of
%% the transaction in its batch and the stamp of the end.
commit(Tab, C, Tx, {Proxy, Epoch}, Txn, Acknowledged) ->
    Sent = erlang:monotonic_time(millisecond),
    try redwall:wait(redwall:commit(Tx)) of
        ok ->
            LSN = redwall:get_committed_version(Tx),
            <<LSN:64, Index:16>> = redwall:get_versionstamp(Tx),
            End = ets:update_counter(Tab, stamp, 1, {stamp, 0}),
            ok = history(Tab, C, #{outcome => committed, 'end' => End}),
            true = ets:insert(Tab, {{txn, C}, Txn#{index => Index, 'end' => End}}),
            ok = Acknowledged(),
            true = ets:insert(Tab, {{ack, C}, Epoch, LSN})
    catch
        %% The error codes of FoundationDB. See `redwall'.
        error:{redwall_error, 1021} ->
            true = ets:insert(Tab, {{unknown, C}, Epoch}),
            ok = unanswered(Tab, C, Proxy, erlang:monotonic_time(millisecond) - Sent),
            after_error(Tab, Tx, 1021);
        error:{redwall_error, 1037} ->
            %% The Proxy rejected the commit, because too many
            %% transactions wait for the limit of the commit rate.
            ok = history(Tab, C, #{outcome => not_committed}),
            true = ets:insert(Tab, {{rejected, C}, process_behind}),
            after_error(Tab, Tx, 1037);
        error:{redwall_error, 1020} ->
            ok = history(Tab, C, #{outcome => not_committed}),
            true = ets:insert(Tab, {{rejected, C}, not_committed}),
            after_error(Tab, Tx, 1020);
        error:{redwall_error, 1007} ->
            ok = history(Tab, C, #{outcome => not_committed}),
            true = ets:insert(Tab, {{rejected, C}, transaction_too_old}),
            after_error(Tab, Tx, 1007)
    end.

%% In a run without faults, a Proxy that runs answers each commit before
%% the time limit of the client, 5,000 ms. See `commit_answered' in
%% `redwall_dst'.
unanswered(Tab, C, Proxy, WaitedMs) ->
    _ =
        ets:lookup(Tab, rate) =:= [{rate, calm}] andalso WaitedMs >= 5000 andalso is_process_alive(Proxy) andalso
            ets:insert(Tab, {{commit_unanswered, C}, #{client => C, waited_ms => WaitedMs}}),
    ok.

%% Adds `Fields' to the row of the client `C' for the external checker.
%% See `redwall_dst_history'.
history(Tab, C, Fields) ->
    [{_, Row}] = ets:lookup(Tab, {history, C}),
    true = ets:insert(Tab, {{history, C}, maps:merge(Row, Fields)}),
    ok.

%% Calls `redwall:on_error/2' after a failed commit, as
%% `redwall:transactional/2' does. The call waits for the backoff on the
%% virtual clock, and leaves a transaction without a read version and
%% without a mutation. The client does not run the transaction again.
after_error(Tab, Tx = {redwall_transaction, Table}, Code) ->
    ok = redwall:wait(redwall:on_error(Tx, Code)),
    _ = ets:update_counter(Tab, on_errors, 1, {on_errors, 0}),
    case redwall:is_read_only(Tx) andalso ets:lookup(Table, read_version) =:= [] of
        true -> true;
        false -> ets:insert(Tab, {{own_writes_differ, {on_error, Code}}, #{code => Code}})
    end.

%% Checks the reads of a transaction that has written and cleared keys,
%% before the commit. `Writes' are the keys that the transaction has set,
%% and `Clears' are the keys that it has cleared and not set.
%%
%% <ul>
%% <li>`get/2' returns the value of the transaction for a key that it
%%   set, and `not_found' for a key that it cleared.</li>
%% <li>`get_range/3' and `select/4' on every key return the stored rows
%%   at the read version with the sets and the clears of the transaction.
%%   The stored rows are read through a second transaction with the same
%%   read version.</li>
%% <li>`get_mapped_range/4' on every key raises 2039, because the
%%   transaction has written a key of the range.</li>
%% </ul>
%%
%% The reads are reads of a snapshot, so the transaction gets no read
%% conflict range from them. The function records a difference in the
%% table of the run, for the invariant `own_writes'. It checks nothing
%% when a read fails with an error code.
%%
%% The function compares the canonical forms of the results. In a run
%% with mixed keys:
%%
%% <ul>
%% <li>The function does not call `get_mapped_range/4', because a mapper
%%   needs packed keys.</li>
%% <li>`get/2' also returns the value of the transaction for the other
%%   form of a key that the transaction set, and `not_found' for the
%%   other form of a key that it cleared (`other_form/1').</li>
%% </ul>
own_writes(Tab, C, Tx, ReadVersion, Writes, Clears, {Kind, Keys, Bound}) ->
    [{db, Servers}] = ets:lookup(element(2, Tx), db),
    Plain = {redwall_transaction, Table} = redwall:create_transaction({redwall_database, Servers}),
    Snapshot = redwall:snapshot(Tx),
    {Begin, End} = {hd(Keys), Bound},
    try
        ok = redwall:set_read_version(Plain, ReadVersion),
        Stored = redwall:get_range(redwall:snapshot(Plain), Begin, End),
        Expected = lists:ukeymerge(1, [{Key, {client, C}} || Key <- lists:sort(Writes)], [Row || Row = {Key, _} <- Stored, not lists:member(canon(Key), canon(Clears))]),
        All = [{{'$1', '$2'}, [], [{{'$1', '$2'}}]}],
        Mapped =
            case Kind of
                packed ->
                    try redwall:get_mapped_range(Tx, Begin, End, {<<"k">>, <<"{K[1]}">>}) of
                        Rows -> {ok, Rows}
                    catch
                        error:{redwall_error, 2039} -> reads_your_writes
                    end;
                mixed ->
                    not_read
            end,
        Got0 = #{
            sets => [redwall:wait(redwall:get(Snapshot, Key)) || Key <- Writes],
            clears => [redwall:wait(redwall:get(Snapshot, Key)) || Key <- Clears],
            range => redwall:get_range(Snapshot, Begin, End),
            select => redwall:select(Snapshot, Begin, End, All),
            limit => redwall:select(Snapshot, Begin, End, All, [{limit, 2}])
        },
        Want0 = #{
            sets => [{client, C} || _ <- Writes],
            clears => [not_found || _ <- Clears],
            range => Expected,
            select => Expected,
            limit => lists:sublist(Expected, 2)
        },
        {Got, Want} =
            case Kind of
                packed ->
                    {Got0#{mapped => Mapped}, Want0#{mapped => reads_your_writes}};
                mixed ->
                    {
                        Got0#{
                            other_sets => [redwall:wait(redwall:get(Snapshot, other_form(Key))) || Key <- Writes],
                            other_clears => [redwall:wait(redwall:get(Snapshot, other_form(Key))) || Key <- Clears]
                        },
                        Want0#{other_sets => maps:get(sets, Want0), other_clears => maps:get(clears, Want0)}
                    }
            end,
        _ = ets:update_counter(Tab, own_write_checks, 1, {own_write_checks, 0}),
        _ = canon(Got) =:= canon(Want) orelse ets:insert(Tab, {{own_writes_differ, C}, #{got => Got, expected => Want, writes => Writes, clears => Clears}}),
        ok
    catch
        error:{redwall_error, _Code} -> ok
    after
        ets:delete(Table)
    end.

%% The Proxy of the highest epoch that runs, or `Default'.
latest_proxy(Tab, Default) ->
    Running = [{Epoch, Proxy} || [Proxy, Epoch] <- ets:match(Tab, {{proxy, '_'}, '$1', '$2'}), is_process_alive(Proxy)],
    case lists:sort(Running) of
        [] ->
            Default;
        Sorted ->
            {Epoch, Proxy} = lists:last(Sorted),
            {Proxy, Epoch}
    end.

%% The keys of the workload in a run without the config `keys => mixed'.
%% A small number of keys gives many conflicts. The keys are packed
%% tuples, so that the mapper of `redwall:get_mapped_range/4' can read
%% them.
keys() -> [key(I) || I <- [1, 2, 3, 4]].

key(I) -> redwall_tuple:pack({<<"k">>, I}).

%% The keys of one client: `{Kind, Keys, Bound}'. `Kind' is `packed', or
%% `mixed' in a run with the config `keys => mixed', which has the row
%% `{keys, mixed}' in the table of the run. `Keys' are the 4 keys in the
%% order of Erlang terms, and `Bound' is a key above the 4 keys, for the
%% end of a range. `R' is the random number of the client.
key_space(Tab, R) ->
    case ets:lookup(Tab, keys) of
        [] -> {packed, keys(), key(5)};
        [{keys, mixed}] -> {mixed, keys(mixed, R div 256 rem 4), <<"k5">>}
    end.

%% The 4 keys of a client in a run with mixed keys: a number, an atom, a
%% tuple and a binary. The order of Erlang terms has a number before an
%% atom, an atom before a tuple, and a tuple before a binary. `Forms' is
%% a number from 0 to 3:
%%
%% <ul>
%% <li>With an odd number, the number key is the float `1.0'. Otherwise
%%   it is the integer `1'.</li>
%% <li>With 2 or 3, the tuple key is `{k, 3.0}'. Otherwise it is
%%   `{k, 3}'.</li>
%% </ul>
%%
%% The two forms of a key are equal (`==') and not identical (`=:=').
%% redwall treats them as one key.
keys(mixed, Forms) ->
    Number =
        case Forms band 1 of
            0 -> 1;
            1 -> 1.0
        end,
    Tuple =
        case Forms band 2 of
            0 -> {k, 3};
            2 -> {k, 3.0}
        end,
    [Number, k, Tuple, <<"k4">>].

%% The other form of a key with two forms, and the key itself for a key
%% with one form.
other_form(1) -> 1.0;
other_form(1.0) -> 1;
other_form({k, 3}) -> {k, 3.0};
other_form({k, 3.0}) -> {k, 3};
other_form(Key) -> Key.

%% The canonical form of a term: each float with the value of an integer
%% is replaced by that integer, also inside a tuple, a list and a map.
%% Two keys of the workload that are equal have one canonical form. The
%% harness and the client compare the canonical forms of keys, and use
%% them as the keys of maps and of rows. The canonical form of a packed
%% key is the key itself.
canon(Float) when is_float(Float), trunc(Float) == Float -> trunc(Float);
canon(Tuple) when is_tuple(Tuple) -> list_to_tuple(canon(tuple_to_list(Tuple)));
canon([Head | Tail]) -> [canon(Head) | canon(Tail)];
canon(Map) when is_map(Map) -> maps:from_list(canon(maps:to_list(Map)));
canon(Term) -> Term.

%% Counts the forms of the number key in a run with mixed keys, in the
%% table of the run. `Kind' is `read' or `write', and `Used' are the keys
%% that the client read with `get/2', or the keys that its acknowledged
%% transaction set. The counters are `integer_key_reads',
%% `float_key_reads', `integer_key_writes' and `float_key_writes'.
count_forms(_Tab, _Kind, _Used, {packed, _Keys, _Bound}) ->
    ok;
count_forms(Tab, Kind, Used, {mixed, _Keys, _Bound}) ->
    lists:foreach(
        fun
            (Key) when Key == 1 ->
                Counter =
                    case {is_float(Key), Kind} of
                        {false, read} -> integer_key_reads;
                        {true, read} -> float_key_reads;
                        {false, write} -> integer_key_writes;
                        {true, write} -> float_key_writes
                    end,
                _ = ets:update_counter(Tab, Counter, 1, {Counter, 0}),
                ok;
            (_Key) ->
                ok
        end,
        Used
    ).

%% The simulated nodes. `N' is the number of the `recover' operation.
sequencer_node(N) -> list_to_atom("sequencer_" ++ integer_to_list(N)).

worker_node(N) -> list_to_atom("worker_" ++ integer_to_list(N)).



%% The node of the StorageServer of the place `Slot' that the operation
%% `N' started. The first StorageServer of a place has the number 0.
storage_node({Slot, N}) -> list_to_atom(lists:concat(["storage_", Slot, "_", N])).

log_node({Epoch, Index}) ->
    list_to_atom("log_" ++ integer_to_list(Epoch) ++ "_" ++ integer_to_list(Index)).

%% An exit reason without the pid of the call, so that the table holds the
%% same term in every run of a seed.
reason({Reason, {gen_server, call, _}}) -> Reason;
reason({Reason, {eta_net, call, _}}) -> Reason;
reason(Reason) -> Reason.
