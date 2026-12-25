%% This module implements trace validation for the sessions. The module
%% converts a simulated run into a behaviour of `formal/Session.tla'. TLC
%% then accepts or rejects the behaviour. `redwall_dst_trace' does the same
%% for `formal/Recovery.tla'.
%%
%% == Method ==
%%
%% The run has a log of events (`eta_log'). An event has the form
%% `{session_trace, Event}'. The events come from three sources:
%%
%% | Source | Events |
%% |---|---|
%% | `redwall_worker' | The start of a worker, the start and the end of a read of the coordinated state, a registration that the worker sends, and an answer that the worker handles |
%% | `redwall_cluster_controller' | A registration that the leader receives, a registration that the leader removes, an answer that the leader sends, the start of a transaction for the sessions, and the result of the transaction |
%% | The harness, in `record/2' after every step of the scheduler | A new term of the coordinated state, and a committed record of a LogServer that changes a key of a session |
%%
%% An event of the code is a message or a state: the content of a message
%% that the process sent or received, or values of the state of the
%% process. An event does not name an action of the model.
%%
%% `record/2' reads the commits from the LogServers and not from the code
%% of the sessions. A record is committed when every LogServer of its
%% epoch has stored it, when the Known Committed Version of the process
%% of its epoch reaches its LSN, or when the coordinated state has an end
%% version of its epoch at or above its LSN. A record above the end
%% version of its epoch is discarded. The commits are logged in the order
%% of their LSNs.
%%
%% `actions/2' derives the actions of the model from the events, in the
%% order of the log:
%%
%% | Event | Actions |
%% |---|---|
%% | A time above the time of the event before | `Clock(v)' |
%% | A new term of the coordinated state | `Elect' |
%% | The start of a worker on a node that had a worker | `Restart(w)' |
%% | The start of a read | `ReadBegin(w)' |
%% | The end of a read with the term `t' | `ReadEnd(w, t)' |
%% | The end of a read without a result | `ReadFail(w)' |
%% | A registration that a worker sends | `Register(w)' |
%% | A registration with a session that a leader receives | `Deliver(t, m, keep)' |
%% | A registration without a session that a leader receives, or a registration that a leader removes | `Forget(t, p)' |
%% | An answer that a leader sends | `Answer(t, p)' |
%% | An answer that a worker handles | `Receive(w, m, keep)' |
%% | The start of a transaction of a leader | `JobStart(t)' |
%% | A committed record with the term or with the key of a session | `JobCommit(t)', or `ZombieCommit(z)' for a transaction whose process the leader has stopped |
%% | A committed record with a key in the key range of a session | `TxnBegin(c, s)' and `TxnCommit(c)' |
%% | The result of a transaction that wrote nothing | `JobCommit(t)', placed after the last commit at or below the read version of the transaction, and `JobReturn(t)' |
%% | The result of another transaction | `JobReturn(t)' |
%% | The end of the process of a transaction without a result | `JobLose(t)' |
%%
%% Any other event is `Invalid', which the model never allows. Examples
%% are a committed record of a leader for which no leader has a
%% transaction, and a reset of the database.
%%
%% An action carries the values that the code has after the action, and
%% the trace spec (`formal/TraceSession.tla') requires the variables of
%% the model to equal them:
%%
%% <ul>
%% <li>the term of the coordinated state;</li>
%% <li>the start time of a read, and the content of each registration and
%%   of each answer;</li>
%% <li>the session and the end of the lease of a worker after an
%%   answer;</li>
%% <li>the time that a leader records for an answer;</li>
%% <li>the sessions that a transaction ends and opens;</li>
%% <li>the term, the open sessions and the sessions with a key in the
%%   database after each commit;</li>
%% <li>the sessions of a leader after a result, each with its time and its
%%   worker.</li>
%% </ul>
%%
%% TLC also checks the invariants `LeaseSafe', `KeysOfOpen' and
%% `OneHolder' of the model in each state of the behaviour.
%%
%% == Identifiers ==
%%
%% A term of the code is the term of the model. A worker node is a number
%% of the model, and a worker process is the node with the number of
%% starts on the node before. The session `{Term, Number}' of the code is
%% the session `<<Term, n>>' of the model, where `n' counts the sessions
%% of the term in the order of their numbers.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>A run has one virtual clock. The trace spec has a `Drift' of 0.</li>
%% <li>The trace does not have the step at which a read of the coordinated
%%   state took its value. `ReadEnd(w, t)' is placed at the step in which
%%   the worker handles the result. The model allows each term that the
%%   coordinated state had since the start of the read.</li>
%% <li>The trace does not have the read of a client. `TxnBegin' is placed
%%   directly before `TxnCommit', at the commit of the client. The trace
%%   therefore validates that the session is open at the commit, and not
%%   that the commit of a client fails after a clear of the key of its
%%   session.</li>
%% <li>A commit is placed at the step after which the harness sees that
%%   the record is committed. The step is the one in which the last
%%   LogServer of the epoch stores the record, or the write of the
%%   coordinated state by the next epoch. The Proxy answers the client in
%%   a later step.</li>
%% <li>A committed record that ends sessions and opens none does not name
%%   its leader. The record is given to the leader of the highest term
%%   whose transaction ends the same sessions.</li>
%% <li>A message that is lost stays in flight in the model.</li>
%% <li>The trace does not follow a run after a reset of the database. The
%%   model has no reset.</li>
%% <li>A clear of a key of a session by a client is not converted. No run
%%   has such a clear.</li>
%% </ul>
-module(redwall_dst_session_trace).

-export([record/2]).
-export([events/0, actions/2, write/2, counts/1]).

%% The number of LogServers of an epoch in the simulation.
-define(LOGS, 3).

%% ---------------------------------------------------------------------------
%% Recording. The harness calls `record/2' after every step.
%% ---------------------------------------------------------------------------

%% Logs a new term of the coordinated state and the new commits of
%% records with a key of a session. `Tab' is the table of the run.
record(Tab, CState) ->
    Now = eta_time:now_ms(),
    State = redwall_dst:cstate(CState),
    ok = record_term(Tab, State, Now),
    Logs = redwall_dst:logs(Tab),
    ok = remember(Tab, Logs),
    commit(Tab, State, Now).

record_term(Tab, State, Now) ->
    Term =
        case State of
            #{controller := {T, _Pid}} -> T;
            _ -> 0
        end,
    Last = lookup(Tab, session_trace_term, 0),
    _ = [eta_log:log({session_trace, {cstate, Now, T}}) || T <- lists:seq(Last + 1, Term)],
    true = ets:insert(Tab, {session_trace_term, max(Last, Term)}),
    ok.

%% Keeps each new record of a LogServer that changes a key of a session,
%% until the record is committed or discarded.
remember(Tab, Logs) ->
    Done = lookup(Tab, session_trace_done, -1),
    lists:foreach(
        fun({Id = {Epoch, _Index}, #{dv := DV, kcv := KCV, records := Records}}) ->
            true = ets:insert(Tab, {{session_trace_kcv, Epoch}, max(KCV, lookup(Tab, {session_trace_kcv, Epoch}, 0))}),
            Seen = lookup(Tab, {session_trace_dv, Id}, -1),
            case DV > Seen of
                true ->
                    true = ets:insert(Tab, [
                        {{session_trace_pending, LSN}, Epoch, Txns}
                     || {LSN, {_Prev, {body, {batch, Entries}}}} <- gb_trees:to_list(Records),
                        LSN > Seen,
                        LSN > Done,
                        not ets:member(Tab, {session_trace_pending, LSN}),
                        Txns <- [[Txn || Entry <- Entries, is_list(Entry), Txn <- [relevant(Entry)], Txn =/= []]],
                        Txns =/= []
                    ]),
                    true = ets:insert(Tab, {{session_trace_dv, Id}, DV});
                false ->
                    true
            end
        end,
        Logs
    ).

%% The mutations of one transaction that change the term, the key of a
%% session, or a key in the key range of a session.
relevant(Mutations) ->
    lists:append([relevant_mutation(Mutation) || Mutation <- Mutations]).

relevant_mutation({set, {'$redwall', session_term, 0}, Term}) -> [{term, Term}];
relevant_mutation({set, {'$redwall', session, Id}, _Node}) -> [{open, Id}];
relevant_mutation({clear, {'$redwall', session, Id}}) -> [{close, Id}];
relevant_mutation({set, {'$redwall', session_key, [Id | _] = Key}, _Value}) -> [{key, Id, Key}];
relevant_mutation({clear, {'$redwall', session_key, [Id | _] = Key}}) -> [{unkey, Id, Key}];
relevant_mutation({clear_range, Begin = {'$redwall', session_key, _}, End}) -> [{clear_range, Begin, End}];
relevant_mutation(_Other) -> [].

%% Logs the kept records that are committed, in the order of their LSNs,
%% and removes the kept records that are discarded.
commit(Tab, State, Now) ->
    case lists:sort(ets:match_object(Tab, {{session_trace_pending, '_'}, '_', '_'})) of
        [] ->
            ok;
        [{Key = {session_trace_pending, LSN}, Epoch, Txns} | _] ->
            case decided(Tab, State, Epoch, LSN) of
                committed ->
                    _ = eta_log:log({session_trace, {commit, Now, LSN, Txns}}),
                    true = ets:insert(Tab, {session_trace_done, LSN}),
                    true = ets:delete(Tab, Key),
                    commit(Tab, State, Now);
                discarded ->
                    true = ets:delete(Tab, Key),
                    commit(Tab, State, Now);
                unknown ->
                    ok
            end
    end.

decided(Tab, State, Epoch, LSN) ->
    Ends = #{E => End || #{epoch := E, end_version := End} <- maps:get(old, State, [])},
    case Ends of
        #{Epoch := End} when End >= LSN -> committed;
        #{Epoch := _End} -> discarded;
        _ ->
            case kcv(Tab, Epoch) >= LSN orelse stored(Tab, Epoch, LSN) of
                true -> committed;
                false -> unknown
            end
    end.

%% Whether every LogServer of the epoch has stored the record. The
%% process of the epoch answers the client after this point, and each
%% later recovery keeps the record.
stored(Tab, Epoch, LSN) ->
    Stored = [DV || {_Key, DV} <- ets:match_object(Tab, {{session_trace_dv, {Epoch, '_'}}, '_'}), DV >= LSN],
    length(Stored) >= ?LOGS.

%% The highest Known Committed Version that the process of the epoch or a
%% LogServer of the epoch has had. The processes of the epochs are the
%% processes that the harness started, and the Proxies that a
%% ClusterController has named in its information about the database.
kcv(Tab, Epoch) ->
    Named = [
        Proxy
     || [Controller] <- ets:match(Tab, {{controller, '_'}, '$1'}),
        is_process_alive(Controller),
        #{db_info := #{proxies := Proxies}} <- [eta_observe:read(Controller)],
        Proxy <- Proxies,
        is_pid(Proxy)
    ],
    Started = [Pid || [Pid] <- ets:match(Tab, {{sequencer, '_'}, '$1'})] ++ [Pid || [Pid] <- ets:match(Tab, {{proxy, '_'}, '$1', '_'})],
    Pids = lists:usort(Named ++ Started ++ lookup(Tab, session_trace_proxies, [])),
    true = ets:insert(Tab, {session_trace_proxies, [Pid || Pid <- Pids, is_pid(Pid), is_process_alive(Pid)]}),
    Process = [
        KCV
     || Pid <- Pids,
        is_pid(Pid),
        is_process_alive(Pid),
        #{epoch := E, kcv := KCV} <- [eta_observe:read(Pid)],
        E =:= Epoch,
        is_integer(KCV)
    ],
    Known = lists:max([lookup(Tab, {session_trace_kcv, Epoch}, 0) | Process]),
    true = ets:insert(Tab, {{session_trace_kcv, Epoch}, Known}),
    Known.

lookup(Tab, Key, Default) ->
    case ets:lookup(Tab, Key) of
        [{_, Value}] -> Value;
        [] -> Default
    end.

%% Returns the events of the last run, in their order.
events() ->
    [Event || {_Seq, _Label, {session_trace, Event}} <- lists:sort(eta_log:events())].

%% ---------------------------------------------------------------------------
%% Derivation of the actions.
%% ---------------------------------------------------------------------------

%% Returns `{Constants, Actions}' for the events of a run, or `empty' for
%% a run without a term. `Times' has `timeout_ms' and `grace_ms'.
%%
%% An action is a map with `act', the arguments of the action, and `chk':
%% a list of `{Kind, A, B, Value}' that the model must have after the
%% action.
actions(Events, #{timeout_ms := Timeout, grace_ms := Grace}) ->
    S0 = #{
        clock => 0,
        term => 0,
        %% The number of each worker node, and the worker process of the
        %% model for each worker process.
        nodes => #{},
        pids => #{},
        restarts => 0,
        %% The session of the model for each session of the code, and the
        %% number of sessions of each term.
        ids => #{},
        numbers => #{},
        %% The number of messages in flight with one content.
        regs => #{},
        answers => #{},
        %% The transaction of each leader, and the transactions whose
        %% process has stopped before a commit.
        jobs => #{},
        zombies => [],
        %% The database: the term, the open sessions, and the keys in the
        %% key range of each session.
        db_term => 0,
        open => [],
        keys => #{},
        %% The actions, the last one first.
        acts => []
    },
    S = lists:foldl(fun event/2, S0, Events),
    case maps:get(term, S) of
        0 ->
            empty;
        MaxTerm ->
            Actions = lists:reverse(maps:get(acts, S)),
            Constants = #{
                workers => max(1, maps:size(maps:get(nodes, S))),
                max_term => MaxTerm,
                max_number => lists:max([1 | maps:values(maps:get(numbers, S))]),
                max_clock => maps:get(clock, S) + Timeout + Grace,
                max_restarts => maps:get(restarts, S),
                timeout => Timeout,
                grace => Grace
            },
            {Constants, Actions}
    end.

event(Event, S0) ->
    try
        handle(Event, clock(time_of(Event), S0))
    catch
        throw:{invalid, Why} -> act(#{act => "Invalid", why => Why, event => Event}, S0)
    end.

time_of({cstate, Now, _}) -> Now;
time_of({commit, Now, _, _}) -> Now;
time_of({worker, _, _}) -> undefined;
time_of({read_begin, _, Started}) -> Started;
time_of({answer, _, Heard, _, _, _, _}) -> Heard;
time_of(Event) -> element(3, Event).

clock(Now, S = #{clock := Clock}) when is_integer(Now), Now > Clock ->
    act(#{act => "Clock", v => Now}, S#{clock := Now});
clock(_Now, S) ->
    S.

act(Action, S = #{acts := Acts}) ->
    S#{acts := [maps:merge(#{chk => []}, Action) | Acts]}.

handle({cstate, _Now, Term}, S) ->
    act(#{act => "Elect", chk => [{cstate, 0, 0, Term}]}, S#{term := Term});
handle({worker, Pid, Node}, S = #{nodes := Nodes, pids := Pids, restarts := Restarts}) ->
    case Nodes of
        #{Node := {W, Starts}} ->
            Restarted = S#{nodes := Nodes#{Node := {W, Starts + 1}}, pids := Pids#{Pid => {W, Starts}}, restarts := max(Restarts, Starts)},
            act(#{act => "Restart", w => W}, Restarted);
        _ ->
            W = maps:size(Nodes) + 1,
            S#{nodes := Nodes#{Node => {W, 1}}, pids := Pids#{Pid => {W, 0}}}
    end;
handle({read_begin, _Pid, undefined}, S) ->
    S;
handle({read_begin, Pid, Started}, S) ->
    {W, _} = worker(Pid, S),
    act(#{act => "ReadBegin", w => W, chk => [{wread, W, 0, Started}]}, S);
handle({read_end, Pid, _Now, Reason}, S) ->
    case maps:get(pids, S) of
        #{Pid := {W, _}} ->
            case Reason of
                {cstate, {ok, #{controller := {Term, _Controller}}}} ->
                    Chk = [{wctl, W, 0, Term} || Term > 0],
                    act(#{act => "ReadEnd", w => W, t => Term, chk => Chk}, S);
                _ ->
                    act(#{act => "ReadFail", w => W}, S)
            end;
        _ ->
            %% A worker without the option `session'.
            S
    end;
handle({register, _Pid, _Now, _Term, undefined}, S) ->
    S;
handle({register, Pid, _Now, Term, Request}, S = #{regs := Regs}) ->
    {W, _} = P = worker(Pid, S),
    M = registration(Term, P, Request, S),
    act(#{act => "Register", w => W, chk => [{reg, 0, 0, M}]}, S#{regs := count(M, 1, Regs)});
handle({reg_in, _Leader, _Now, Term, Pid, undefined}, S) ->
    case maps:get(pids, S) of
        #{Pid := P} -> act(#{act => "Forget", t => Term, p => P}, S);
        _ -> S
    end;
handle({reg_in, _Leader, _Now, Term, Pid, Request}, S = #{regs := Regs}) ->
    M = registration(Term, worker(Pid, S), Request, S),
    Left = count(M, -1, Regs),
    act(#{act => "Deliver", t => Term, m => M, keep => maps:get(M, Left, 0) > 0}, S#{regs := Left});
handle({close, Pid, _Now, LeaseEnd}, S) ->
    {W, _} = worker(Pid, S),
    act(#{act => "Close", w => W, chk => [{wend, W, 0, lease_end(LeaseEnd)}]}, S);
handle({closed_in, Pid, _Now}, S) ->
    {W, _} = worker(Pid, S),
    act(#{act => "ReceiveClosed", w => W}, S);
handle({reg_drop, _Leader, _Now, Term, Pid}, S) ->
    case maps:get(pids, S) of
        #{Pid := P} -> act(#{act => "Forget", t => Term, p => P}, S);
        _ -> S
    end;
handle({answer, _Leader, Heard, Term, Pid, Id, Start}, S = #{answers := Answers}) ->
    P = worker(Pid, S),
    M = #{term => Term, pid => P, id => id(Id, S), ls => Start},
    Chk = [{answer, 0, 0, M}, {heard, Term, id(Id, S), Heard}],
    act(#{act => "Answer", t => Term, p => P, chk => Chk}, S#{answers := count(M, 1, Answers)});
handle({answer_in, Pid, _Now, {Term, Id, Start}, After, LeaseEnd}, S = #{answers := Answers}) ->
    {W, _} = P = worker(Pid, S),
    M = #{term => Term, pid => P, id => id(Id, S), ls => Start},
    Left = count(M, -1, Answers),
    Chk = [{wsid, W, 0, id(After, S)}, {wend, W, 0, lease_end(LeaseEnd)}],
    act(#{act => "Receive", w => W, m => M, keep => maps:get(M, Left, 0) > 0, chk => Chk}, S#{answers := Left});
handle({job_start, _Leader, _Now, Term, Ends, Creates, Closes}, S0 = #{jobs := Jobs}) ->
    S = lists:foldl(fun({Id, _Pid}, Acc) -> number(Id, Acc) end, S0, lists:sort(Creates)),
    Job = #{
        ends => lists:usort([id(Id, S) || Id <- Ends]),
        creates => lists:usort([{id(Id, S), worker(Pid, S)} || {Id, Pid} <- Creates]),
        committed => false
    },
    Chk = [{jobEnds, Term, 0, {set, maps:get(ends, Job)}}, {jobCreates, Term, 0, {set, maps:get(creates, Job)}}, {jobCloses, Term, 0, {set, [worker(Pid, S) || Pid <- Closes]}}],
    act(#{act => "JobStart", t => Term, creates => maps:get(creates, Job), chk => Chk}, S#{jobs := Jobs#{Term => Job}});
handle({commit, _Now, LSN, Txns}, S) ->
    lists:foldl(fun(Txn, Acc) -> committed(LSN, Txn, Acc) end, S, Txns);
handle({job_return, _Leader, _Now, Term, {ok, ReadVersion, Closed}, Sessions}, S0 = #{jobs := Jobs}) ->
    S =
        case Jobs of
            #{Term := #{committed := true}} -> S0;
            #{Term := #{ends := [], creates := []}} -> read_only(Term, ReadVersion, S0);
            #{Term := _} -> throw({invalid, result_without_commit});
            _ -> throw({invalid, result_without_transaction})
        end,
    Have = {set, [{id(Id, S), Heard, pid_or_none(Pid, S)} || {Id, Heard, false, Pid} <- Sessions]},
    _ = length(Sessions) =:= length(element(2, Have)) orelse throw({invalid, ending_after_result}),
    act(#{act => "JobReturn", t => Term, chk => [{sessions, Term, 0, Have}, {closed, Term, 0, {set, [worker(Pid, S) || Pid <- Closed]}}]}, S#{jobs := maps:remove(Term, Jobs)});
handle({job_return, _Leader, _Now, Term, superseded, _}, S0 = #{jobs := Jobs}) ->
    _ = is_map_key(Term, Jobs) orelse throw({invalid, result_without_transaction}),
    S = act(#{act => "JobCommit", t => Term, chk => [{jobState, Term, 0, "superseded"}]}, S0),
    act(#{act => "JobReturn", t => Term, chk => [{noSessions, Term, 0, 0}]}, S#{jobs := maps:remove(Term, Jobs)});
handle({job_return, _Leader, _Now, Term, lost, _}, S) ->
    lose(Term, S);
handle({forget, _Leader, _Now, _Role, _Term, JobTerm}, S) when is_integer(JobTerm) ->
    lose(JobTerm, S);
handle({forget, _Leader, _Now, leader, _Term, _NoJob}, _S) ->
    throw({invalid, reset});
handle({forget, _Leader, _Now, _Role, _Term, _NoJob}, S) ->
    S.

%% The process of the transaction of the leader `Term' has stopped. A
%% transaction without a commit can commit later.
lose(Term, S = #{jobs := Jobs, zombies := Zombies}) ->
    case Jobs of
        #{Term := Job = #{committed := Committed}} ->
            Later = [Job#{term => Term} || not Committed],
            act(#{act => "JobLose", t => Term}, S#{jobs := maps:remove(Term, Jobs), zombies := Later ++ Zombies});
        _ ->
            S
    end.

%% A transaction of a leader that wrote nothing has no record. Its commit
%% is placed before the first commit above its read version, and not
%% before its start.
read_only(Term, ReadVersion, S = #{acts := Acts}) ->
    Commit = #{act => "JobCommit", t => Term, chk => []},
    {Since, Before} = lists:splitwith(fun(Action) -> not (maps:get(act, Action) =:= "JobStart" andalso maps:get(t, Action) =:= Term) end, Acts),
    %% `Since' has the actions after the start, the last one first.
    {Later, Earlier} = lists:splitwith(fun(Action) -> not (maps:get(lsn, Action, ReadVersion + 1) =< ReadVersion) end, Since),
    %% `Later' has the actions after the last commit at or below the read
    %% version. The commit of this transaction is placed before the first
    %% action of `Later' with an LSN, or at the end.
    {AfterCommit, UpToCommit} =
        case lists:splitwith(fun(Action) -> not is_map_key(lsn, Action) end, lists:reverse(Later)) of
            {All, []} -> {[], lists:reverse(All)};
            {Head, Tail} -> {lists:reverse(Tail), lists:reverse(Head)}
        end,
    S#{acts := AfterCommit ++ [Commit] ++ UpToCommit ++ Earlier ++ Before}.

%% One committed transaction of a record.
committed(LSN, Txn, S0) ->
    Terms = [T || {term, T} <- Txn],
    Opens = lists:sort([Id || {open, Id} <- Txn]),
    Closes = lists:usort([Id || {close, Id} <- Txn]),
    S = apply_txn(Txn, S0),
    Chk = [{dbTerm, 0, 0, maps:get(db_term, S)}, {dbOpen, 0, 0, {set, [id(Id, S) || Id <- maps:get(open, S)]}}, {dbKeys, 0, 0, db_keys(S)}],
    case {Terms, Opens, Closes} of
        {[], [], []} ->
            lists:foldl(
                fun(Id, Acc) ->
                    Begun = act(#{act => "TxnBegin", s => id(Id, Acc)}, Acc),
                    act(#{act => "TxnCommit", lsn => LSN, chk => [{dbKeys, 0, 0, db_keys(S)}]}, Begun)
                end,
                S,
                lists:usort([Id || {key, Id, _Key} <- Txn])
            );
        _ ->
            Ends = [id(Id, S) || Id <- Closes],
            leader_commit(LSN, Terms, Opens, lists:usort(Ends), Chk, S)
    end.

%% The leader of a committed transaction: the term that the transaction
%% wrote, or else the term of a session that it opened, or else the
%% highest term with a transaction that ends the same sessions.
leader_commit(LSN, Terms, Opens, Ends, Chk, S = #{jobs := Jobs, zombies := Zombies}) ->
    Creates = lists:usort([id(Id, S) || Id <- Opens]),
    Same = fun(#{ends := E, creates := C}) -> E =:= Ends andalso lists:usort([Id || {Id, _Pid} <- C]) =:= Creates end,
    Named =
        case {Terms, Opens} of
            {[Written | _], _} -> [Written];
            {[], [{Opener, _Number} | _]} -> [Opener];
            {[], []} -> any
        end,
    Of = fun(Term) -> Named =:= any orelse Named =:= [Term] end,
    Running = lists:reverse(lists:sort([Term || Term := Job = #{committed := false} <- Jobs, Of(Term), Same(Job)])),
    Stopped = lists:reverse(lists:sort([{Term, Zombie} || Zombie = #{term := Term} <- Zombies, Of(Term), Same(Zombie)])),
    case {Running, Stopped} of
        {[Term | _], _} ->
            Job = maps:get(Term, Jobs),
            act(#{act => "JobCommit", t => Term, lsn => LSN, chk => Chk}, S#{jobs := Jobs#{Term := Job#{committed := true}}});
        {[], [{Term, Zombie} | _]} ->
            Action = #{act => "ZombieCommit", t => Term, ends => maps:get(ends, Zombie), creates => maps:get(creates, Zombie), lsn => LSN, chk => Chk},
            act(Action, S#{zombies := Zombies -- [Zombie]});
        {[], []} ->
            throw({invalid, {commit_without_transaction, Named, Ends, Creates}})
    end.

%% Applies the mutations of a transaction to the database of the trace.
apply_txn(Txn, S) ->
    lists:foldl(fun mutation/2, S, Txn).

mutation({term, Term}, S) ->
    S#{db_term := Term};
mutation({open, Id}, S = #{open := Open}) ->
    S#{open := lists:usort([Id | Open])};
mutation({close, Id}, S = #{open := Open}) ->
    S#{open := Open -- [Id]};
mutation({key, Id, Key}, S = #{keys := Keys}) ->
    S#{keys := Keys#{Id => lists:usort([Key | maps:get(Id, Keys, [])])}};
mutation({unkey, _Id, _Key}, _S) ->
    throw({invalid, clear_of_a_client});
mutation({clear_range, Begin, End}, S = #{keys := Keys}) ->
    case {Begin, End} =:= redwall_session:range() of
        true -> S#{keys := #{}};
        false -> S#{keys := maps:filter(fun(Id, _Keys) -> redwall_session:range(Id) =/= {Begin, End} end, Keys)}
    end.

db_keys(S = #{keys := Keys}) ->
    {set, [id(Id, S) || Id := [_ | _] <- Keys]}.

%% A worker without a lease has the end 0 in the model.
lease_end(undefined) -> 0;
lease_end(LeaseEnd) -> LeaseEnd.

%% The content of a registration. A registration that asks for the end of
%% the session has no start time.
registration(Term, P, {close, Id}, S) ->
    #{term => Term, pid => P, id => id(Id, S), ls => 0, close => true};
registration(Term, P, {Id, Start}, S) ->
    #{term => Term, pid => P, id => id(Id, S), ls => Start, close => false}.

%% The worker process of the model.
worker(Pid, #{pids := Pids}) ->
    case Pids of
        #{Pid := P} -> P;
        _ -> throw({invalid, {unknown_worker, Pid}})
    end.

pid_or_none(undefined, _S) -> none;
pid_or_none(Pid, S) -> worker(Pid, S).

%% The session of the model.
id(undefined, _S) ->
    none;
id(Id, #{ids := Ids}) ->
    case Ids of
        #{Id := Model} -> Model;
        _ -> throw({invalid, {unknown_session, Id}})
    end.

number(Id = {Term, _Number}, S = #{ids := Ids, numbers := Numbers}) ->
    case Ids of
        #{Id := _} ->
            S;
        _ ->
            N = maps:get(Term, Numbers, 0) + 1,
            S#{ids := Ids#{Id => {Term, N}}, numbers := Numbers#{Term => N}}
    end.

count(M, Change, Counts) ->
    Counts#{M => max(0, maps:get(M, Counts, 0) + Change)}.

%% ---------------------------------------------------------------------------
%% Output.
%% ---------------------------------------------------------------------------

%% Writes the module `TraceData' for `formal/TraceSession.tla', the number
%% of actions, and one line for each action.
write(Dir, {Constants, Actions}) ->
    #{workers := Workers, max_term := MaxTerm, max_number := MaxNumber, max_clock := MaxClock, max_restarts := MaxRestarts, timeout := Timeout, grace := Grace} = Constants,
    ok = filelib:ensure_path(Dir),
    Data = [
        "---- MODULE TraceData ----\n",
        "EXTENDS Naturals, Sequences\n",
        io_lib:format("TraceWorkers == 1..~b~nTraceClients == {\"c\"}~nTraceClient == \"c\"~n", [Workers]),
        io_lib:format("TraceMaxTerm == ~b~nTraceMaxNumber == ~b~nTraceMaxClock == ~b~n", [MaxTerm, MaxNumber, MaxClock]),
        io_lib:format("TraceMaxRestarts == ~b~nTraceMaxRegs == ~b~nTraceMaxZombies == ~b~nTraceMaxCloses == ~b~n", [MaxRestarts, length(Actions) + 1, length(Actions) + 1, Workers]),
        io_lib:format("TraceTimeout == ~b~nTraceGrace == ~b~n", [Timeout, Grace]),
        "Trace == <<\n",
        lists:join(",\n", [tla_action(Action) || Action <- Actions]),
        "\n>>\n====\n"
    ],
    ok = file:write_file(filename:join(Dir, "TraceData.tla"), Data),
    ok = file:write_file(filename:join(Dir, "TraceData.len"), integer_to_list(length(Actions))),
    ok = file:write_file(filename:join(Dir, "events.txt"), [io_lib:format("~0p~n", [Action]) || Action <- Actions]).

tla_action(Action = #{act := Act, chk := Chk}) ->
    Fields = [
        [atom_to_list(Field), " |-> ", tla(Value)]
     || Field := Value <- maps:iterator(maps:without([act, chk, lsn, why, event], Action), ordered)
    ],
    Checks = [io_lib:format("[k |-> \"~s\", a |-> ~s, b |-> ~s, v |-> ~s]", [Kind, tla(A), tla(B), tla(V)]) || {Kind, A, B, V} <- Chk],
    ["[act |-> \"", Act, "\", ", [[Field, ", "] || Field <- Fields], "chk |-> <<", lists:join(", ", Checks), ">>]"].

tla(none) -> "<<>>";
tla(true) -> "TRUE";
tla(false) -> "FALSE";
tla(Value) when is_integer(Value) -> integer_to_list(Value);
tla({set, Elements}) -> ["{", lists:join(", ", [tla(Element) || Element <- Elements]), "}"];
tla(M = #{close := Close}) ->
    [$] | Fields] = lists:reverse(lists:flatten(tla(maps:remove(close, M)))),
    [lists:reverse(Fields), ", close |-> ", tla(Close), "]"];
tla(#{term := Term, pid := Pid, id := Id, ls := Start}) ->
    ["[term |-> ", tla(Term), ", pid |-> ", tla(Pid), ", id |-> ", tla(Id), ", ls |-> ", tla(Start), "]"];
tla(Value) when is_tuple(Value) -> ["<<", lists:join(", ", [tla(Element) || Element <- tuple_to_list(Value)]), ">>"];
tla(Value) when is_list(Value) ->
    case io_lib:printable_list(Value) andalso Value =/= [] of
        true -> ["\"", Value, "\""];
        false -> tla({set, Value})
    end.

%% The number of actions of each kind.
counts({_Constants, Actions}) ->
    lists:foldl(fun(#{act := Act}, Acc) -> maps:update_with(Act, fun(N) -> N + 1 end, 1, Acc) end, #{}, Actions).
