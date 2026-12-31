%% This module implements trace validation. The module converts a simulated
%% run into a behaviour of `formal/Recovery.tla'. TLC then accepts or
%% rejects the behaviour.
%%
%% TLC checks the model exhaustively, but that check covers only the model.
%% The simulation checks the code, but only against invariants. Trace
%% validation connects the model and the code: every change that the
%% coordinated state, the process of an epoch or a StorageServer makes must
%% be a step that the model allows in the state that the model has reached
%% at that point.
%%
%% == Method ==
%%
%% With the config `trace => Table', the harness calls `record/3' after
%% every step of the scheduler. `record/3' reads the published state of the
%% coordinated state, of the process of each epoch and of each
%% StorageServer, and keeps the state when it differs from the
%% state before (`redwall_dst:check/1'). A process publishes its state at
%% the end of a callback.
%%
%% `actions/1' derives the actions of the model from the changes between
%% two states, in the order of the run. It does not use a statement of the
%% code about the action that the code took.
%%
%% | Change | Actions |
%% |---|---|
%% | The recovery count of the coordinated state rises to `n' | `LockCState(n)' |
%% | The current log system of the coordinated state becomes the one of the epoch `n' | `WriteCState(n)' |
%% | A StorageServer has been locked for the epoch `n' | `LockMember(n, s)' |
%% | A StorageServer has joined the epoch `n' | `EndEpoch(n)' if the StorageServer is the first one, then `Join(n, s)' |
%% | A member has a new record whose previous LSN is the Recovery Version of its epoch | `RecoveryTxn(n)' if the member is the first one, then `Persist' |
%% | A member has another new record | `Persist(e, s, v)' |
%% | The process of an epoch has an epoch for the first time | `Accept(e)' |
%% | The last LSN of the process of an epoch rises | `Assign(e)' for each new LSN |
%% | The Known Committed Version of the process of an epoch rises | `Ack(e, v)' for each assigned LSN up to the new value |
%% | The process of an epoch has a new confirmation | `ReadStart(r, e)', then `ReadConfirm(r, s)' for each answer that the process counts later, then `ReadSeq(r)' |
%% | The process of an epoch has removed a confirmation | `ReadDone(r)' |
%% | A StorageServer knows a later epoch | `Follow(s, n)' |
%% | The version of a follower rises | `Tail(s, m)' for each record between the two versions |
%% | A follower has ended a copy | `Copy(s, m)' |
%% | The process of an epoch has a new member | `StartAdd(e, s)' |
%% | The process of an epoch has the set of members of an addition for the coordinated state | `SendAdd(e)' |
%% | The process of an epoch has removed the StorageServer of an addition without this set | `AbortAdd(e)' |
%% | The process of an epoch has the set of members of a removal for the coordinated state | `StartRemove(e, s)' |
%% | The members of the current epoch of the coordinated state change | `WriteMembers(e)' |
%% | The process of an epoch has ended a change of the members | `EndChange(e)' |
%% | A member is a follower of its epoch | `StepDown(s)' |
%%
%% Any other change is `Invalid', which the model never allows. Examples
%% are a new record of a member that no Sequencer assigned, and a new
%% record of a member after a Sequencer has locked the member.
%%
%% The last action of a change carries the state that the code has after
%% the change. The trace spec (`formal/TraceRecovery.tla') requires the
%% variables of the model to equal that state:
%%
%% <ul>
%% <li>the recovery count, the current epoch and the end version of each
%%   ended epoch of the coordinated state;</li>
%% <li>the members of an epoch in the coordinated state and in the process of the
%%   epoch, after a change of the members;</li>
%% <li>the last LSN, the read version and the Known Committed Version of
%%   the process of an epoch;</li>
%% <li>the Recovery Version of a recovery;</li>
%% <li>the read version that the process of an epoch takes for a
%%   confirmation, and the read version of its answer;</li>
%% <li>the epoch, the version and the Known Committed Version of a
%%   StorageServer, and for each write of its store between the version before and the version after,
%%   that the StorageServer of the model has applied the record of the
%%   write and has not removed it.</li>
%% </ul>
%%
%% TLC has one behaviour to find. Each action must be enabled at its
%% position. For example, `Ack' requires that every member of the epoch has
%% the LSN, `Persist' requires that the previous LSN of the record is the
%% version of the member, `WriteCState' requires that the recovery count is
%% the epoch of the Sequencer, and `ReadDone' requires a `ReadConfirm' action
%% of every member.
%%
%% == StorageServers ==
%%
%% The model has a StorageServer for each StorageServer of the run. A
%% StorageServer that starts during the run has no data in the model until its
%% first action.
%%
%% A follower applies the answer of a member some time after the member sent it.
%% The model has no such delay. The action `Tail' or `Copy' is therefore placed
%% at the last state of the run in which a member of the epoch had the record
%% and the Known Committed Version of the answer, or the version of the copy.
%% The follower takes no other action between that state and the end of the
%% change.
%%
%% A StorageServer that joins a running epoch answers the process of the epoch some
%% time before the process handles the answer. The model joins the two steps. The
%% StorageServer is a follower of the trace until the action `StartAdd'. A record of
%% an added StorageServer gives `Persist' if the Known Committed Version is that of the
%% record, and `Tail' otherwise. The action `StepDown' is placed at the last state in
%% which the coordinated state had the epoch without the StorageServer.
%%
%% == Epochs and LSNs ==
%%
%% The model starts with the epoch 1 in the coordinated state. The trace
%% starts at the first write of the coordinated state of the run. The
%% epoch of that write is the epoch 1 of the model.
%%
%% In the model, an LSN is the previous LSN plus 1, and the first LSN of an
%% epoch is the Recovery Version plus the constant `Gap'. In the code, an
%% LSN follows the clock. `actions/1' therefore gives each LSN of the code
%% a number of the model: the number of the previous LSN plus 1, or the
%% number of the Recovery Version plus `Gap' for a recovery transaction.
%% `Gap' is 1 plus the highest number of LSNs that an epoch of the run
%% assigned above the Recovery Version that ended it. The numbers then
%% have the order of the LSNs.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>The values of the LSNs are not validated, only their order. The
%%   limit on the versions in flight is not validated: the trace spec has
%%   `LimitInFlight = FALSE'.</li>
%% <li>The model does not have the loss of the answer of a member to a lock. If
%%   the version of the member is below the Recovery Version of the code, the
%%   Sequencer has not received the answer, and the trace has no `LockMember'
%%   action.</li>
%% <li>The model does not have an addition to an epoch by a StorageServer that has
%%   already joined or followed a later epoch. The trace does not have such an
%%   addition, because the coordinated state cannot take it.</li>
%% <li>The model does not have the loss of the answer to a join. If a
%%   StorageServer joined an epoch before the write of the coordinated state
%%   and is not a member, the `Join' action is placed after the write.</li>
%% <li>The model has no bodies. The invariants `stored_by_members' and
%%   `read_value' of `redwall_dst' check the bodies.</li>
%% <li>The position of an `Ack' among the `Assign' actions of one step is
%%   chosen from the Known Committed Version that the members have
%%   after the records. See `step_epoch/4'.</li>
%% <li>One confirmation of the process of an epoch is one request of the
%%   model. The trace does not have the time at which a client sent its
%%   request. The requests that share a confirmation arrived before its
%%   start.</li>
%% <li>Each `ReadConfirm' action is placed at the start of the confirmation, or
%%   after the `StartAdd' action of the member. A member that is not locked when it
%%   answers was not locked at the start.</li>
%% <li>The trace compares the LSNs of the writes of a store with the
%%   records that the StorageServer of the model has applied. It does not
%%   compare keys and values. The model has none.</li>
%% <li>The Resolver, the ClusterController and the removal of records from the
%%   log are not in the model.</li>
%% </ul>
-module(redwall_dst_trace).

-export([record/3]).
-export([states/1, actions/1, write/2, counts/1]).

%% ---------------------------------------------------------------------------
%% Recording. The harness calls `record/3' after every step.
%% ---------------------------------------------------------------------------

%% Keeps the state of the run in `Table' if it differs from the last kept
%% state. `Tab' is the table of the run.
record(Table, Tab, CState) ->
    View = view(Tab, CState),
    Last = ets:last(Table),
    case Last =/= '$end_of_table' andalso ets:lookup_element(Table, Last, 2) of
        View ->
            ok;
        _ ->
            Next =
                case Last of
                    '$end_of_table' -> 1;
                    _ -> Last + 1
                end,
            true = ets:insert(Table, {Next, View}),
            ok
    end.

view(Tab, CState) ->
    #{
        cs => view_cstate(redwall_dst:cstate(CState)),
        epochs => maps:from_list(
            lists:append([
                view_epoch(Pid)
             || Pid <- epoch_pids(Tab), is_process_alive(Pid)
            ])
        ),
        storages => maps:from_list(
            lists:append([
                view_storage(Tab, Pid)
             || [Pid] <- ets:match(Tab, {{storage_started, '_'}, '$1'}), is_process_alive(Pid)
            ])
        )
    }.

%% The state of a StorageServer. `rows' has the LSNs of the writes that the
%% store of the StorageServer has, and `records' the previous LSN of each
%% record of its log. `floor' is the last LSN that the log does not have. An epoch that the StorageServer does not have is 0.
view_storage(Tab, Pid) ->
    case eta_observe:read(Pid) of
        State = #{version := Version, oldest := Oldest, rollbacks := Rollbacks, copy := Copy, copies := Copies, adding := Adding, engine := Engine, view := View, log := Log, floor := Floor} ->
            #{kcv := KCV, epoch := Epoch, joined := Joined, promised := Promised} = State,
            [
                {Pid, #{
                    version => Version,
                    kcv => KCV,
                    epoch => epoch_or_0(Epoch),
                    joined => epoch_or_0(Joined),
                    promised => epoch_or_0(Promised),
                    adding => epoch_or_0(Adding),
                    copying => Copy =/= undefined,
                    copies => Copies,
                    records => records(Log),
                    floor => Floor,
                    rows => rows(Tab, Pid, {Version, Rollbacks, Oldest, Copies}, Engine, View)
                }}
            ];
        _ ->
            []
    end.

epoch_or_0(undefined) -> 0;
epoch_or_0(Epoch) -> Epoch.

records(Log) ->
    try
        #{LSN => Prev || {LSN, Prev, _Body, _Size} <- ets:tab2list(Log)}
    catch
        error:badarg -> #{}
    end.

%% The LSNs of the writes of a store, in their order. The table of the run
%% keeps the result for the version, the oldest version and the number of
%% rollbacks and of copies of the StorageServer, because a read of the store reads
%% every row.
rows(Tab, Pid, Key, Engine, View) ->
    case ets:lookup(Tab, {trace_rows, Pid}) of
        [{_, Key, Rows}] ->
            Rows;
        _ ->
            Rows =
                try
                    lists:usort([Written || Versions <- maps:values(redwall_storage:versions(#{engine => Engine, store => View})), {Written, _Change} <- Versions])
                catch
                    error:badarg -> []
                end,
            true = ets:insert(Tab, {{trace_rows, Pid}, Key, Rows}),
            Rows
    end.

%% The processes of the epochs. The row `{sequencer, _}' has a process from
%% its start. In a run with ClusterControllers, two workers can use one
%% key for that row, so the row `{proxy, _}' of the end of the recovery is
%% read too.
epoch_pids(Tab) ->
    lists:usort([Pid || [Pid] <- ets:match(Tab, {{sequencer, '_'}, '$1'})] ++ [Pid || [Pid] <- ets:match(Tab, {{proxy, '_'}, '$1', '_'})]).

view_cstate(#{count := Count, current := Current, old := Old}) ->
    #{
        count => Count,
        current =>
            case Current of
                #{epoch := Epoch} -> Epoch;
                undefined -> 0
            end,
        members =>
            case Current of
                #{members := Members} -> Members;
                undefined -> []
            end,
        ends => maps:from_list([{Epoch, End} || #{epoch := Epoch, end_version := End} <- Old])
    };
view_cstate(_NoState) ->
    #{count => 0, current => 0, members => [], ends => #{}}.

%% The state of the process of an epoch, after its recovery has ended.
view_epoch(Pid) ->
    case eta_observe:read(Pid) of
        #{epoch := Epoch, last := Last, live := Live, kcv := KCV, commits := Commits, reads := Reads, next_read := NextRead, members := Members, change := Change} when is_integer(Epoch) ->
            [
                {Epoch, #{
                    last => Last,
                    live => Live,
                    kcv => KCV,
                    commits => #{LSN => element(3, Commit) || LSN := Commit <- Commits, LSN =/= 0},
                    members => Members,
                    change =>
                        case Change of
                            undefined -> undefined;
                            #{timer := Timer} -> (maps:with([kind, storage, target], Change))#{id => Timer}
                        end,
                    %% For each confirmation in progress: the read version
                    %% and the members whose confirmations the Proxy
                    %% still needs (the fields `version' and `needed').
                    reads => #{Id => {element(4, Read), element(5, Read)} || Id := Read <- Reads},
                    next_read => NextRead
                }}
            ];
        _ ->
            []
    end.

%% Returns the kept states in the order of the run.
states(Table) ->
    [View || {_Seq, View} <- lists:sort(ets:tab2list(Table))].

%% ---------------------------------------------------------------------------
%% Derivation of the actions.
%% ---------------------------------------------------------------------------

%% The difference between the first LSN of an epoch and its Recovery Version in
%% the code.
-define(EPOCH_GAP, 100000000).

%% Returns `{Constants, Actions}' for the states of a run, or `empty' for
%% a run without a write of the coordinated state.
%%
%% An action is a map with `act', the arguments of the action, and `chk':
%% a list of `{Variable, Arguments, Value}' that the model must have after
%% the action.
actions(States) ->
    case lists:dropwhile(fun(#{cs := #{current := Current}}) -> Current =:= 0 end, States) of
        [] ->
            empty;
        [First = #{cs := #{current := E1}} | Rest] ->
            All = [First | Rest],
            Indexed = maps:from_list(lists:enumerate(All)),
            Members = maps:groups_from_list(
                fun({Epoch, _Pids}) -> Epoch end,
                fun({_Epoch, Pids}) -> Pids end,
                [{Epoch, Pids} || #{cs := #{current := Epoch, members := Pids}} <- All]
            ),
            #{E1 := [FirstMembers | _]} = Members,
            S0 = #{
                %% The epoch of the code that is the epoch 1 of the model.
                e1 => E1,
                gap => gap(All, E1),
                %% The kept states, the number of the state that `step/4'
                %% handles, and the sets of members of each epoch in the order
                %% of the run.
                states => Indexed,
                index => 1,
                members => Members,
                %% The members that the process of each epoch has after the last
                %% action, and the epoch of each StorageServer with a `StartAdd'
                %% action.
                mem => #{},
                started => #{},
                %% The previous LSN of each LSN.
                prev => previous(All),
                %% For each epoch: the epoch that the coordinated state had
                %% when the recovery count became the epoch.
                recovers => recovers(All),
                %% The Recovery Version of each epoch that a StorageServer has
                %% joined, and the state in which each epoch wrote the
                %% coordinated state.
                joined_at => joined_at(All),
                written_at => written_at(Indexed),
                %% The epochs with an `EndEpoch' action.
                ended => #{},
                %% The number of the model for each LSN of the code.
                m => #{0 => 0},
                %% The LSN of the recovery transaction of each epoch.
                first => #{},
                %% The Recovery Version of each epoch that wrote the
                %% coordinated state, as an LSN of the code.
                rv => #{E1 => 0},
                %% The LSNs that the process of each epoch has assigned.
                assigned => #{},
                %% The highest LSN of each epoch with an `Ack' action, and
                %% the epochs with an `Accept' action.
                acked => #{},
                accepted => #{},
                %% The Known Committed Version that the record of each LSN carries.
                kcv_of => #{},
                %% The Known Committed Version of the members of each epoch
                %% after each LSN. See `step_epoch/4'.
                kcv_after => kcv_after(All, Members),
                %% The number of the model for each confirmation of the
                %% process of an epoch, and the number and the member of each answer
                %% that the Proxy has received.
                rid => #{},
                filled => #{},
                %% The number of the model for each StorageServer, and the
                %% state of each StorageServer after its last change.
                sid => maps:from_list([{Pid, I} || {I, Pid} <- lists:enumerate(FirstMembers)]),
                ss => #{},
                %% The confirmations that the process of an epoch started
                %% in the change that `step_epoch/4' handles.
                pending => none,
                %% The actions with their positions, and the number of actions.
                acts => [],
                count => 0
            },
            Empty = #{cs => (maps:get(cs, First))#{count := E1}, epochs => #{}, storages => #{}},
            S1 = step(Empty, First, S0),
            S2 = #{acts := Acts, m := M, e1 := E1, gap := Gap, rid := Rids, sid := Sids} = walk(First, Rest, S1),
            Actions = confirmations([Action || {_Position, Action} <- lists:keysort(1, Acts)], S2),
            Epochs = lists:max([1 | [maps:get(e, A) || A <- Actions, is_map_key(e, A)]]),
            {
                #{
                    max_epoch => Epochs + 1,
                    max_version => lists:max(maps:values(M)) + Gap + 1,
                    gap => Gap,
                    reads => map_size(Rids),
                    stores => map_size(Sids),
                    members => lists:seq(1, length(FirstMembers))
                },
                Actions
            }
    end.

%% The previous LSN of each LSN, from the logs of the StorageServers and from
%% the batches of the processes of the epochs. Two epochs have a common LSN only
%% for a recovery transaction, and the previous LSNs are then equal.
previous(States) ->
    lists:foldl(
        fun(#{storages := Storages, epochs := Epochs}, Acc0) ->
            Acc1 = maps:fold(fun(_Pid, #{records := Records}, Acc) -> maps:merge(Acc, Records) end, Acc0, Storages),
            maps:fold(fun(_Epoch, #{commits := Commits}, Acc) -> maps:merge(Acc, Commits) end, Acc1, Epochs)
        end,
        #{},
        States
    ).

recovers(States) ->
    lists:foldl(fun(#{cs := #{count := Count, current := Current}}, Acc) -> maps:merge(#{Count => Current}, Acc) end, #{}, States).

joined_at(States) ->
    lists:foldl(
        fun(#{storages := Storages}, Acc) ->
            maps:merge(#{Joined => Version || _Pid := #{joined := Joined, version := Version} <- Storages}, Acc)
        end,
        #{},
        States
    ).

written_at(Indexed) ->
    maps:fold(
        fun(I, #{cs := #{current := Epoch}}, Acc) -> Acc#{Epoch => min(I, maps:get(Epoch, Acc, I))} end,
        #{},
        Indexed
    ).

walk(_Prev, [], S) ->
    S;
walk(Prev, [Next | Rest], S = #{index := Index}) ->
    walk(Next, Rest, step(Prev, Next, S#{index := Index + 1})).

%% The changes between two kept states. One step of the scheduler changes
%% the state of one process.
step(Prev, Next, S0) ->
    S1 = step_cstate(maps:get(cs, Prev), maps:get(cs, Next), Next, S0),
    S2 = maps:fold(
        fun(Epoch, View, S) -> step_epoch(Epoch, maps:get(Epoch, maps:get(epochs, Prev), undefined), View, S) end,
        S1,
        maps:get(epochs, Next)
    ),
    lists:foldl(
        fun({Pid, View}, S) -> step_storage(Pid, maps:get(Pid, maps:get(storages, Prev), undefined), View, S) end,
        S2,
        lists:sort(maps:to_list(maps:get(storages, Next)))
    ).

%% The coordinated state. The epochs of one change are handled in their
%% order: the lock of an epoch, then its write.
step_cstate(Same, Same, _Next, S) ->
    S;
%% No action of the model lowers the recovery count.
step_cstate(#{count := C0}, #{count := C1}, _Next, S) when C1 < C0 ->
    add(#{act => "Invalid", what => "lower recovery count"}, S);
step_cstate(CS0 = #{count := C0, current := U0, ends := Ends0}, CS = #{count := C1, current := U1, ends := Ends1}, _Next, S00) ->
    S0 = write_members(CS0, CS, S00),
    %% The epochs that wrote the coordinated state in this change.
    Ended = lists:sort(maps:keys(Ends1) -- maps:keys(Ends0)),
    Writers =
        case {U1 =:= U0, Ended} of
            {true, []} -> [];
            {false, [U0 | Others]} -> Others ++ [U1];
            _ -> invalid
        end,
    case Writers of
        invalid ->
            add(#{act => "Invalid", what => "coordinated state"}, S0);
        _ ->
            S1 = lists:foldl(
                fun(N, S) ->
                    SL =
                        case N > C0 of
                            true -> add(#{act => "LockCState", e => me(N, S), chk => [{"csCount", [], me(N, S)}]}, S);
                            false -> S
                        end,
                    case lists:member(N, Writers) of
                        true -> write_cstate(N, CS, SL);
                        false -> SL
                    end
                end,
                S0,
                lists:seq(C0, C1)
            ),
            case [N || N <- Writers, N < C0 orelse N > C1] of
                [] -> S1;
                _ -> add(#{act => "Invalid", what => "write of the coordinated state outside the recovery count"}, S1)
            end
    end.

%% The write of the members of the current epoch.
write_members(#{current := U, members := Before}, #{current := U, members := After}, S) when U =/= 0, Before =/= After ->
    E = me(U, S),
    Checks = [{"csMem", [E, store(Pid, S)], lists:member(Pid, After)} || Pid <- lists:usort(Before ++ After)],
    add(#{act => "WriteMembers", e => E, chk => Checks}, S);
write_members(_Before, _After, S) ->
    S.

%% The write of the epoch `N'.
write_cstate(N, #{ends := Ends}, S = #{m := M, rv := RVs}) ->
    %% The epoch that this write ended, and its end version.
    case [{O, End} || {O, End} <- maps:to_list(Ends), O < N, not lists:any(fun(Other) -> Other > O andalso Other < N end, maps:keys(Ends))] of
        [{Old, RV}] when is_map_key(RV, M) ->
            E = me(N, S),
            Written = S#{rv := RVs#{N => RV}},
            add(#{act => "WriteCState", e => E, chk => [{"csCur", [], E}, {"csEnd", [me(Old, S)], maps:get(RV, M)}]}, Written);
        _ ->
            add(#{act => "Invalid", what => "end of the previous epoch"}, S)
    end.

%% The process of an epoch.
step_epoch(_Epoch, Same, Same, S) ->
    S;
step_epoch(Epoch, undefined, View, S0 = #{first := Firsts, rv := RVs}) ->
    %% The recovery has ended. The process starts with the recovery
    %% transaction as its last LSN and with the Recovery Version as its
    %% Known Committed Version. It can have assigned
    %% further LSNs in the same step.
    case Firsts of
        #{Epoch := First} ->
            S1 = accept(Epoch, S0),
            Members = first_members(Epoch, S1),
            Start = #{last => First, live => First, kcv => maps:get(Epoch, RVs, 0), commits => #{}, reads => #{}, next_read => 1, members => Members, change => undefined},
            S2 = S1#{assigned := maps:merge(#{Epoch => []}, maps:get(assigned, S1)), mem := (maps:get(mem, S1))#{Epoch => Members}},
            case View of
                #{last := First, change := undefined} -> step_reads(Epoch, Start, View, check_epoch(Epoch, View, S2));
                _ -> step_epoch(Epoch, Start, View, S2)
            end;
        _ ->
            add(#{act => "Invalid", what => "an epoch accepts commits and no member has its recovery transaction"}, S0)
    end;
step_epoch(Epoch, Was = #{last := L0, kcv := K0}, View = #{last := L1, kcv := K1, commits := Commits}, S00 = #{assigned := Assigned, acked := Acked, kcv_after := After}) ->
    Had = maps:get(Epoch, Assigned, []),
    %% The new confirmations. A change can contain the start of a
    %% confirmation and a later `Ack'. `ack/3' places the start of a
    %% confirmation before the `Ack' of an LSN above its read version.
    Ended = change_ended(Epoch, Was, View, S00),
    S0 = Ended#{pending := {Epoch, [{Id, maps:get(Id, maps:get(reads, View), answered)} || Id <- lists:seq(maps:get(next_read, Was), maps:get(next_read, View) - 1)]}},
    %% The new LSNs, oldest first, from the previous LSN of each one.
    New = chain(L1, L0, Commits, []),
    Acks = [V || V <- lists:sort(Had), V > K0, V > maps:get(Epoch, Acked, 0), V =< K1],
    case New of
        invalid ->
            add(#{act => "Invalid", what => "the last LSN of an epoch has no chain to the LSN before"}, S0);
        _ ->
            %% The Known Committed Version that the record of an LSN
            %% carries is the Known Committed Version of the process at
            %% the time of the `Assign'. The members have it after the
            %% record. An `Ack' of this change is before the `Assign' of
            %% an LSN if the members have a Known Committed Version at
            %% or above the acknowledged LSN after the next LSN for which
            %% a member was observed.
            {Left, S1} = lists:foldl(
                fun({Prev, V}, {Pending, S}) ->
                    Target = target(Epoch, V, After),
                    {Before, Later} = lists:partition(fun(A) -> Target =:= unknown orelse A =< Target end, Pending),
                    SA = lists:foldl(fun(A, Acc) -> ack(Epoch, A, Acc) end, S, Before),
                    {Later, assign(Epoch, Prev, V, SA)}
                end,
                {Acks, S0},
                New
            ),
            S2 = lists:foldl(fun(A, Acc) -> ack(Epoch, A, Acc) end, S1, Left),
            S3 = check_epoch(Epoch, View, S2#{assigned := Assigned#{Epoch => Had ++ [V || {_Prev, V} <- New]}}),
            (step_reads(Epoch, Was, View, S3))#{pending := none}
    end.

%% The end of a change of the members. The commits and the reads in progress no longer
%% wait for a removed member, so the action is before the `Ack' and the `ReadDone'
%% actions of the same step.
change_ended(_Epoch, #{change := undefined}, _View, S) ->
    S;
change_ended(_Epoch, #{change := #{id := Id}}, #{change := #{id := Id}}, S) ->
    S;
change_ended(Epoch, #{change := #{target := Target}}, _View, S = #{mem := Mem}) when Target =/= undefined ->
    add(#{act => "EndChange", e => me(Epoch, S)}, S#{mem := Mem#{Epoch => Target}});
change_ended(Epoch, #{change := #{kind := add, storage := Pid}}, _View, S = #{mem := Mem}) ->
    #{Epoch := Before} = Mem,
    case lists:member(Pid, Before) of
        true -> add(#{act => "AbortAdd", e => me(Epoch, S)}, S#{mem := Mem#{Epoch => lists:delete(Pid, Before)}});
        false -> S
    end;
change_ended(_Epoch, _Was, _View, S) ->
    S.

%% The start of a change of the members and its set of members, and the check of the
%% members after the step.
change_started(Epoch, Was, View = #{members := Members, change := Change}, S0 = #{mem := Mem, sid := Sids}) ->
    #{Epoch := Before} = Mem,
    Sent =
        case {Was, Change} of
            {_, undefined} -> false;
            {_, #{target := undefined}} -> false;
            {#{change := #{id := Id, target := Target}}, #{id := Id}} -> Target =:= undefined;
            _ -> true
        end,
    S1 =
        case [Pid || Pid <- Members -- Before, not has_left(Pid, Epoch, S0)] of
            [] -> S0;
            [Added] -> start_add(Epoch, Added, View, S0);
            _ -> add(#{act => "Invalid", what => "the process of an epoch has two new members"}, S0)
        end,
    S2 =
        case Change of
            #{kind := add, storage := Late} when Sent ->
                case has_left(Late, Epoch, S1) andalso not lists:member(Late, map_get(Epoch, map_get(mem, S1))) of
                    true -> S1;
                    false -> add(#{act => "SendAdd", e => me(Epoch, S1)}, S1)
                end;
            #{kind := remove, storage := Removed} when Sent -> add(#{act => "StartRemove", e => me(Epoch, S1), s => store(Removed, S1)}, S1);
            _ -> S1
        end,
    case {S2, Before -- Members} of
        {S0, []} ->
            S0;
        _ ->
            #{mem := #{Epoch := Now}} = S2,
            Known = [Pid || Pid <- lists:usort(Before ++ Members), is_map_key(Pid, Sids), lists:member(Pid, Now) orelse not has_left(Pid, Epoch, S2)],
            check([{"mem", [me(Epoch, S2), store(Pid, S2)], lists:member(Pid, Members)} || Pid <- Known], now(S2))
    end.

%% The StorageServer has joined or follows a later epoch. The process of `Epoch' can
%% handle the answer of the StorageServer to an addition after that. A later
%% Sequencer has then locked the coordinated state, and the addition has no effect. The
%% trace does not have the addition. A write of the members to the coordinated state
%% would be a `WriteMembers' action that the model does not allow.
has_left(Pid, Epoch, S) ->
    #{epoch := Known, promised := Promised} = state_of(Pid, S),
    Known > Epoch orelse Promised > Epoch.

%% The added StorageServer is a member of the model from this action. It confirms the
%% reads in progress.
start_add(Epoch, Pid, #{reads := Reads}, S0 = #{mem := Mem, started := Started, ss := SS, rid := Rids, sid := Sids}) ->
    case is_map_key(Pid, Sids) of
        true ->
            State = state_of(Pid, S0),
            S1 = add(#{act => "StartAdd", e => me(Epoch, S0), s => store(Pid, S0)}, S0#{
                mem := Mem#{Epoch => maps:get(Epoch, Mem, first_members(Epoch, S0)) ++ [Pid]},
                started := Started#{Pid => Epoch},
                ss := SS#{Pid => State#{joined := Epoch}}
            }),
            InProgress = lists:sort([maps:get({Epoch, Id}, Rids) || Id <- maps:keys(Reads), is_map_key({Epoch, Id}, Rids)]),
            lists:foldl(fun(R, S) -> slot(R, Pid, S) end, S1, InProgress);
        false ->
            add(#{act => "Invalid", what => "an added StorageServer without data"}, S0)
    end.

%% The place of the `ReadConfirm' action of the member `Pid' for the confirmation `R'.
slot(R, Pid, S = #{sid := Sids}) ->
    add(#{act => slot, q => R, pid => Pid, s => maps:get(Pid, Sids, 0)}, S).

%% The confirmations of the process of an epoch. One confirmation answers
%% the requests for a read version that wait at its start, so one
%% confirmation is one request of the model.
%%
%% <ul>
%% <li>A new confirmation gives `ReadStart' and `ReadSeq'. The process
%%   takes its read version in the step in which it starts the
%%   confirmation.</li>
%% <li>Each answer of a member gives one `ReadConfirm' action, which is placed at
%%   the start of the confirmation. A member that is not locked
%%   when it answers was not locked at the start. See
%%   `confirmations/2'.</li>
%% <li>A confirmation that the process has removed gives `ReadDone'. The
%%   process removes a confirmation only when it answers the clients.</li>
%% </ul>
%%
%% The process adds a member to the reads in progress. The end of a read is
%% therefore before the start of an addition in the same step.
step_reads(Epoch, Was = #{reads := Had, next_read := Next0}, View = #{reads := Reads, next_read := Next1, members := Members}, S0) ->
    S1 = lists:foldl(
        fun(Id, S = #{rid := Rids}) ->
            {Version, Needed0} = maps:get(Id, Had),
            case {Rids, Reads} of
                {#{{Epoch, Id} := R}, #{Id := {_Version, Needed1}}} -> confirmed(R, Needed0 -- Needed1, Members, S);
                {#{{Epoch, Id} := R}, _Answered} -> read_done(R, Version, confirmed(R, Needed0, Members, S));
                _ -> add(#{act => "Invalid", what => "a confirmation without a start"}, S)
            end
        end,
        S0,
        lists:sort(maps:keys(Had))
    ),
    lists:foldl(fun(Id, S) -> read_start(Epoch, Id, maps:get(Id, Reads, answered), S) end, change_started(Epoch, Was, View, S1), lists:seq(Next0, Next1 - 1)).

read_start(Epoch, Id, _Now, S = #{rid := Rids}) when is_map_key({Epoch, Id}, Rids) ->
    %% `ack/3' has placed the start.
    S;
read_start(Epoch, Id, Now, S0 = #{rid := Rids, mem := Mem}) ->
    R = map_size(Rids) + 1,
    S1 = add(#{act => "ReadStart", q => R, e => me(Epoch, S0)}, S0#{rid := Rids#{{Epoch, Id} => R}}),
    %% The places of the `ReadConfirm' actions of this confirmation.
    S2 = lists:foldl(fun(Pid, S) -> slot(R, Pid, S) end, S1, maps:get(Epoch, Mem)),
    %% A confirmation that the process started and removed in one change
    %% is not in the state. The trace does not have its read version.
    #{m := M} = S2,
    case Now of
        answered -> add(#{act => "ReadDone", q => R}, add(#{act => "ReadSeq", q => R}, S2));
        {Version, _Needed} when is_map_key(Version, M) -> add(#{act => "ReadSeq", q => R, chk => [{"rSeq", [R], maps:get(Version, M)}]}, S2);
        _ -> add(#{act => "Invalid", what => "the read version of a confirmation is unknown"}, S2)
    end.

%% The members `Pids' have answered. A StorageServer that is not a member after the
%% step has not answered.
confirmed(R, Pids, Members, S = #{filled := Filled}) ->
    S#{filled := maps:merge(Filled, #{{R, Pid} => true || Pid <- Pids, lists:member(Pid, Members)})}.

read_done(R, Version, S = #{m := M}) ->
    case M of
        #{Version := Number} -> add(#{act => "ReadDone", q => R, chk => [{"rVer", [R], Number}]}, S);
        _ -> add(#{act => "Invalid", what => "the read version of an answer is unknown"}, S)
    end.

%% Replaces the places of the `ReadConfirm' actions. The confirmation `R'
%% has one action for each member that answered. The process can remove a member
%% and add it again during a confirmation. The model then has the first place.
confirmations(Actions, #{filled := Filled}) ->
    {Placed, _Left} = lists:mapfoldl(
        fun
            (#{act := slot, q := R, pid := Pid, s := Store}, Left) ->
                case maps:take({R, Pid}, Left) of
                    {true, Rest} -> {[#{act => "ReadConfirm", q => R, s => Store, chk => []}], Rest};
                    error -> {[], Left}
                end;
            (Action, Left) ->
                {[Action], Left}
        end,
        Filled,
        Actions
    ),
    lists:append(Placed).

accept(Epoch, S = #{accepted := Accepted}) ->
    add(#{act => "Accept", e => me(Epoch, S)}, S#{accepted := Accepted#{Epoch => true}}).

chain(Last, Last, _Commits, Acc) ->
    Acc;
chain(V, Last, Commits, Acc) when V > Last ->
    case Commits of
        #{V := Prev} -> chain(Prev, Last, Commits, [{Prev, V} | Acc]);
        _ -> invalid
    end;
chain(_V, _Last, _Commits, _Acc) ->
    invalid.

target(Epoch, V, After) ->
    case [KCV || {LSN, KCV} <- maps:get(Epoch, After, []), LSN >= V] of
        [KCV | _] -> KCV;
        [] -> unknown
    end.

ack(Epoch, V, S0) ->
    %% The confirmations of this change with a read version below `V'
    %% started before this `Ack'.
    S = #{m := M, acked := Acked} =
        case S0 of
            #{pending := {Epoch, Starts}} ->
                lists:foldl(fun({Id, Now = {Version, _Needed}}, Acc) when Version < V -> read_start(Epoch, Id, Now, Acc); (_Later, Acc) -> Acc end, S0, Starts);
            _ ->
                S0
        end,
    case M of
        #{V := Number} -> add(#{act => "Ack", e => me(Epoch, S), v => Number}, S#{acked := Acked#{Epoch => V}});
        _ -> add(#{act => "Invalid", what => "an acknowledged LSN is unknown"}, S)
    end.

assign(Epoch, Prev, V, S0 = #{m := M, acked := Acked, rv := RVs, kcv_of := Carried}) ->
    S = S0#{kcv_of := Carried#{V => maps:get(Epoch, Acked, maps:get(Epoch, RVs, 0))}},
    case M of
        #{Prev := Number} ->
            add(#{act => "Assign", e => me(Epoch, S), chk => [{"last", [me(Epoch, S)], Number + 1}]}, S#{m := M#{V => Number + 1}});
        _ ->
            add(#{act => "Invalid", what => "the previous LSN of an assigned LSN is unknown"}, S)
    end.

%% The state of the process of an epoch after a change.
check_epoch(Epoch, #{last := Last, live := Live, kcv := KCV}, S = #{m := M}) ->
    E = me(Epoch, S),
    case M of
        #{Last := ML, Live := MV, KCV := MK} ->
            check([{"last", [E], ML}, {"live", [E], MV}, {"pkcv", [E], MK}], now(S));
        _ ->
            add(#{act => "Invalid", what => "the process of an epoch has an unknown LSN"}, S)
    end.

%% The change has an action to which `check/2' can add. The action `Check' of the
%% trace spec changes no variable of the model.
now(S = #{acts := [{{Index, 1, _Count}, _Action} | _], index := Index}) ->
    S;
now(S) ->
    add(#{act => "Check"}, S).

%% A StorageServer. The actions are derived from the epochs and the version
%% before and after the change, in this order:
%%
%% <ul>
%% <li>A new joined epoch gives `Join'.</li>
%% <li>A later known epoch gives `Follow', unless the change has the first
%%   record of the epoch that the StorageServer has joined. `Persist' then
%%   enters the epoch.</li>
%% <li>A higher version gives `Persist' for a member, and `Tail' for a
%%   follower.</li>
%% <li>A new promised epoch that the StorageServer has not joined and does not
%%   know gives `LockMember'.</li>
%% </ul>
%%
%% The last action carries the epoch, the version and the Known Committed
%% Version of the StorageServer, and a check that the model has applied the
%% record of each new write of the store. After a rollback and after a copy the
%% check has every write of the store at or below the version.
step_storage(_Pid, Same, Same, S) ->
    S;
%% A StorageServer removes its data at the start of a copy. The action `Copy'
%% gives the end of the copy.
%% A StorageServer that joins a running epoch is a follower again before a copy.
step_storage(Pid, _Prev, #{copying := true, joined := Joined}, S0) ->
    S = S0#{{copying, Pid} => true},
    case state_of(Pid, S) of
        #{joined := Epoch, epoch := Epoch} when Joined =:= 0, is_map_key(Pid, map_get(sid, S)) ->
            step_down(Pid, Epoch, S);
        _ ->
            S
    end;
step_storage(Pid, Prev, View0 = #{copies := Copies}, S00) ->
    S0 = #{sid := Sids} = failed_copy(Pid, Copies, S00),
    Known = S0#{sid := maps:merge(#{Pid => map_size(Sids) + 1}, Sids)},
    Was = state_of(Pid, Known),
    View = normal(Pid, View0, Known),
    Before = maps:get(count, Known),
    S1 = complete_log(View, changes(Pid, Was, View, Known)),
    S2 = #{m := M, ss := SS} = S1,
    #{version := V0} = Was,
    %% `unseen_add/5' can have made the StorageServer a member.
    #{joined := Joined} = normal(Pid, View0, S2),
    #{version := Version, epoch := Epoch, kcv := KCV, rows := Rows} = View,
    S3 = S2#{ss := SS#{Pid => maps:with([version, epoch, joined, promised, kcv, copies], View#{joined := Joined})}},
    case maps:get(count, S3) of
        Before ->
            S3;
        _ ->
            Old =
                case Prev of
                    undefined -> [];
                    #{rows := Had} -> Had
                end,
            %% The StorageServer publishes its state at the end of a
            %% callback, and writes to its store during the callback. The
            %% store can therefore have writes above the published
            %% version. A write is checked when the version reaches it.
            Copied = maps:get(copies, View) =/= maps:get(copies, Was),
            Checked = [LSN || LSN <- Rows, LSN =< Version, Copied orelse Version < V0 orelse LSN > V0 orelse not lists:member(LSN, Old)],
            Store = store(Pid, S3),
            case {M, [LSN || LSN <- Checked, not is_map_key(LSN, M)]} of
                {#{Version := Number, KCV := Committed}, []} ->
                    State = [{"ep", [Store], me(Epoch, S3)}, {"ver", [Store], Number}, {"kcv", [Store], Committed}],
                    check(State ++ [{"has", [Store, maps:get(LSN, M)], true} || LSN <- Checked], S3);
                _ ->
                    add(#{act => "Invalid", what => "a StorageServer has a version or a write of an unknown LSN"}, S3)
            end
    end.

%% The version of a StorageServer gives the actions `Persist' and `Tail' for
%% each record up to that version. The log must have these records. The previous
%% LSN of each record is therefore in the log, or at or below its floor.
complete_log(#{records := Records, floor := Floor}, S) ->
    case [LSN || LSN := Prev <- Records, Prev > Floor, not is_map_key(Prev, Records)] of
        [] -> S;
        _ -> add(#{act => "Invalid", what => "the log of a StorageServer does not have the previous record of a record"}, S)
    end.

%% A StorageServer has no data after a copy that failed. The model has another
%% StorageServer for it, which has taken no action.
failed_copy(Pid, Copies, S0 = #{sid := Sids, ss := SS}) ->
    case maps:take({copying, Pid}, S0) of
        {true, S} ->
            case state_of(Pid, S0) of
                #{copies := Copies, joined := Joined} ->
                    Number = map_size(Sids) + 1,
                    Empty = (state_of(none, S0))#{joined := Joined, copies := Copies},
                    S#{sid := (maps:put({replaced, Number}, maps:get(Pid, Sids), Sids))#{Pid := Number}, ss := SS#{Pid => Empty}};
                _ ->
                    S
            end;
        error ->
            S0
    end.

%% The state of a StorageServer after its last change. A StorageServer without
%% a change has no data, and has joined the first epoch if it is a member of
%% that epoch.
state_of(Pid, S = #{ss := SS, e1 := E1}) ->
    case SS of
        #{Pid := State} ->
            State;
        _ ->
            Joined =
                case lists:member(Pid, first_members(E1, S)) of
                    true -> E1;
                    false -> 0
                end,
            #{version => 0, epoch => E1, joined => Joined, promised => E1, kcv => 0, copies => 0}
    end.

%% The model has no epoch before the first one. A StorageServer that has joined
%% the first epoch and is not one of its members is a follower in the model. A
%% StorageServer that joins a running epoch is a follower until its `StartAdd'
%% action.
normal(Pid, View = #{epoch := Epoch, joined := Joined, promised := Promised, adding := Adding}, S = #{e1 := E1, started := Started}) ->
    IsMember =
        case Started of
            #{Pid := Joined} -> true;
            _ when Adding =:= Joined -> false;
            _ -> Joined > E1 orelse (Joined =:= E1 andalso lists:member(Pid, first_members(E1, S)))
        end,
    View#{
        epoch := max(E1, Epoch),
        promised := max(E1, Promised),
        joined :=
            case IsMember of
                true -> Joined;
                false -> 0
            end
    }.

%% The change can contain the end of a copy and a join. The Known Committed
%% Version after the change is then the version of the copy.
changes(Pid, Was = #{copies := C0}, View = #{copies := C1, kcv := KCV, epoch := Epoch}, S) when C1 =/= C0 ->
    Copied = Was#{copies := C1, version := KCV, kcv := KCV, epoch := Epoch},
    changes(Pid, Copied, View, copy(Pid, Was, Copied, S));
%% The member is a follower of the same epoch after the change. It received the new
%% records as a member.
changes(Pid, Was = #{joined := K, epoch := K, version := V0}, View = #{joined := 0, epoch := K}, S) when K =/= 0 ->
    S1 = step_down(Pid, K, records(Pid, Was, View#{joined := K}, V0, S)),
    locked(Pid, Was, View, S1);
changes(Pid, Was0 = #{joined := J0, version := V0}, View = #{joined := J1, epoch := K1}, S0 = #{e1 := E1, joined_at := JoinedAt}) ->
    {Was, V, S1} =
        case J1 =/= J0 andalso J1 > E1 of
            %% A join gives the StorageServer the previous epoch. The check of
            %% the last action compares it with the model.
            true -> {Was0#{epoch := K1}, maps:get(J1, JoinedAt), join(Pid, J1, tail_before_join(Pid, Was0, View, S0))};
            false -> {Was0, V0, S0}
        end,
    locked(Pid, Was, View, records(Pid, Was, View, V, S1)).

%% A follower can handle the answer of a member and a join in one step of the
%% scheduler. A join does not change the Known Committed Version, so a higher
%% Known Committed Version shows the answer. The records of the answer give
%% `Tail' actions up to the Recovery Version, before the `Join' action. If the
%% follower had a version at or above the Recovery Version before the step, the
%% function adds no action, and TLC rejects the trace.
tail_before_join(
    Pid,
    #{epoch := K, joined := J0, version := V0, kcv := KCV0},
    #{epoch := K, joined := J1, kcv := KCV1},
    S = #{joined_at := JoinedAt}
) when J0 =/= K, KCV1 > KCV0 ->
    case JoinedAt of
        #{J1 := RV} when RV > V0 -> tails(Pid, K, {V0, KCV0}, {RV, KCV1}, S);
        _ -> S
    end;
tail_before_join(_Pid, _Was, _View, S) ->
    S.

%% The change of the known epoch and of the version, from the version `V'.
records(Pid, #{epoch := K, kcv := KCV0}, #{epoch := K, joined := J, adding := Adding, version := V1, kcv := KCV1}, V, S) ->
    if
        V1 =:= V -> S;
        V1 < V -> add(#{act => "Invalid", what => "a StorageServer has a lower version in its epoch"}, S);
        J =:= K -> member_records(Pid, K, {V, KCV0}, {V1, KCV1}, S);
        Adding =:= K -> unseen_add(Pid, K, {V, KCV0}, {V1, KCV1}, S);
        true -> tails(Pid, K, {V, KCV0}, {V1, KCV1}, S)
    end;
records(Pid, #{epoch := K0}, #{epoch := K1, joined := K1, version := V1}, V, S) when K1 > K0, V1 > V ->
    persists(Pid, K1, V, V1, S);
records(Pid, Was = #{epoch := K0}, View = #{epoch := K1}, V, S0 = #{states := States, index := Index}) when K1 > K0 ->
    #{Index := #{cs := #{ends := Ends}}} = States,
    case Ends of
        #{K0 := End} ->
            Entered = min(V, End),
            S1 = follow(Pid, K1, S0),
            records(Pid, Was#{epoch := K1}, View, Entered, S1);
        _ ->
            add(#{act => "Invalid", what => "a StorageServer leaves an epoch that has not ended"}, S0)
    end;
records(_Pid, _Was, _View, _V, S) ->
    add(#{act => "Invalid", what => "a StorageServer knows an earlier epoch"}, S).

%% The new records of a member. An added StorageServer also follows a member until it has
%% read the coordinated state. The Known Committed Version of an answer of a member can
%% be above that of the record. No member had the records with the version of
%% the change if the process of the epoch sent them.
member_records(Pid, Epoch, {V, KCV0}, {V1, KCV1}, S = #{started := Started, kcv_of := Carried}) ->
    Pushed = maps:get(V1, Carried, unknown),
    case Started of
        #{Pid := Epoch} when Pushed =:= unknown; KCV1 =/= max(KCV0, Pushed) ->
            case tail_source(Pid, Epoch, KCV0, {V1, KCV1}, S) of
                none -> persists(Pid, Epoch, V, V1, S);
                _Found -> tails(Pid, Epoch, {V, KCV0}, {V1, KCV1}, S)
            end;
        _ -> persists(Pid, Epoch, V, V1, S)
    end.

%% New records of a StorageServer that joins the running epoch. If no member had the
%% records, the process of the epoch sent them after the start of the addition, and
%% stopped before the harness read its state. The trace then has the `StartAdd' action
%% before the records, as for `unseen_assign/4'.
unseen_add(Pid, Epoch, {V, KCV0}, {V1, KCV1}, S) ->
    case tail_source(Pid, Epoch, KCV0, {V1, KCV1}, S) of
        none -> persists(Pid, Epoch, V, V1, start_add(Epoch, Pid, #{reads => #{}}, S));
        _Found -> tails(Pid, Epoch, {V, KCV0}, {V1, KCV1}, S)
    end.

%% The StorageServer has read from the coordinated state that it is not a member of the
%% epoch.
step_down(Pid, Epoch, S0 = #{index := Index, states := States, started := Started, ss := SS}) ->
    First = maps:get({last, Pid}, S0, 1),
    Without = fun(I) ->
        #{I := #{cs := #{current := Current, members := Members}}} = States,
        Current =:= Epoch andalso not lists:member(Pid, Members)
    end,
    State = state_of(Pid, S0),
    S = S0#{started := maps:remove(Pid, Started), ss := SS#{Pid => State#{joined := 0}}},
    case lists:dropwhile(fun(I) -> not Without(I) end, lists:seq(Index, First, -1)) of
        [Index | _] -> act(Pid, #{act => "StepDown", s => store(Pid, S)}, S);
        [Found | _] -> add_at(Found, #{act => "StepDown", s => store(Pid, S)}, S#{{last, Pid} => Found});
        [] -> add(#{act => "Invalid", what => "a StorageServer leaves an epoch that has it as a member"}, S)
    end.

%% The StorageServer enters the epoch `N' as a follower. The first state with a
%% StorageServer can be later than its first records, because the harness adds
%% a StorageServer to the table of the run after the start. The first `Follow'
%% action of a StorageServer therefore follows the write of the epoch.
follow(Pid, N, S = #{written_at := WrittenAt}) ->
    Action = #{act => "Follow", s => store(Pid, S), e => me(N, S)},
    case {S, WrittenAt} of
        {#{{last, Pid} := _}, _} -> act(Pid, Action, S);
        {_, #{N := Written}} -> add_at(Written, Action, S#{{last, Pid} => Written});
        _ -> act(Pid, Action, S)
    end.

%% The StorageServer has joined the epoch `N'. The first StorageServer that
%% joins an epoch gives the `EndEpoch' action. If the StorageServer is not a
%% member of the epoch, the action follows the write of the coordinated state.
join(Pid, N, S0 = #{ended := Ended, joined_at := JoinedAt, written_at := WrittenAt, index := Index}) ->
    #{N := RV} = JoinedAt,
    E = me(N, S0),
    S1 =
        case {Ended, S0} of
            {#{N := true}, _} -> S0;
            {_, #{m := #{RV := Number}}} -> add(#{act => "EndEpoch", e => E, chk => [{"rv", [E], Number}]}, S0#{ended := Ended#{N => true}});
            _ -> add(#{act => "Invalid", what => "the Recovery Version of an epoch is unknown"}, S0)
        end,
    Action = #{act => "Join", s => store(Pid, S1), e => E},
    case WrittenAt of
        #{N := Written} when Written > Index ->
            case lists:member(Pid, first_members(N, S1)) of
                true -> act(Pid, Action, S1);
                false -> add_at(Written, Action, S1)
            end;
        _ ->
            act(Pid, Action, S1)
    end.

%% A Sequencer has locked the StorageServer for the epoch `N'. The Sequencer has
%% not received the answer if the version is below the Recovery Version, or if
%% the epoch has an `EndEpoch' action.
%%
%% The StorageServer can handle the locks of several epochs in one step of the
%% scheduler. The state then has the last epoch only. An earlier epoch gives an
%% action if a StorageServer has joined it.
locked(Pid, #{promised := P0}, View = #{promised := N}, S = #{joined_at := JoinedAt}) when N > P0 ->
    Epochs = [E || E <- lists:seq(P0 + 1, N - 1), is_map_key(E, JoinedAt)] ++ [N],
    lists:foldl(fun(E, Acc) -> lock_member(Pid, E, View, Acc) end, S, Epochs);
locked(_Pid, _Was, _View, S) ->
    S.

lock_member(_Pid, N, #{joined := J, epoch := K}, S) when N =:= J; N =:= K ->
    S;
lock_member(Pid, N, #{version := Version}, S) ->
    #{ended := Ended, joined_at := JoinedAt, recovers := Recovers, index := Index, count := Count} = S,
    IsMember = lists:member(Pid, last_members(maps:get(N, Recovers, 0), S)),
    case IsMember andalso not is_map_key(N, Ended) andalso Version >= maps:get(N, JoinedAt, 0) of
        true ->
            First = maps:get({lock, Pid, Index}, S, Count),
            act(Pid, #{act => "LockMember", s => store(Pid, S), e => me(N, S)}, S#{{lock, Pid, Index} => First});
        false ->
            S
    end.

persists(Pid, Epoch, V, V1, S0 = #{prev := Previous}) ->
    case chain(V1, V, Previous, []) of
        invalid -> add(#{act => "Invalid", what => "a member has a version without a chain of records"}, S0);
        Chain -> lists:foldl(fun(Record, S) -> persist(Epoch, Pid, Record, S) end, S0, Chain)
    end.

persist(Epoch, Pid, {Prev, LSN}, S0 = #{m := M0, first := Firsts, gap := Gap, rv := RVs}) ->
    E = me(Epoch, S0),
    RV = maps:get(Epoch, RVs, none),
    %% The recovery transaction is the record whose previous LSN is the
    %% Recovery Version. The first member that has it gives the
    %% `RecoveryTxn' action.
    S1 =
        case Prev =:= RV andalso not is_map_key(Epoch, Firsts) of
            true ->
                case M0 of
                    #{RV := Before} ->
                        Number =
                            case RV of
                                0 -> 1;
                                _ -> Before + Gap
                            end,
                        add(#{act => "RecoveryTxn", e => E, chk => [{"first", [E], Number}]}, S0#{m := M0#{LSN => Number}, first := Firsts#{Epoch => LSN}});
                    _ ->
                        add(#{act => "Invalid", what => "the Recovery Version of a recovery transaction is unknown"}, S0)
                end;
            false ->
                S0
        end,
    S2 = unseen_assign(Epoch, Prev, LSN, S1),
    case S2 of
        #{m := #{LSN := V}} -> act(Pid, #{act => "Persist", e => E, s => store(Pid, S2), v => V}, S2);
        _ -> add(#{act => "Invalid", what => "a member has a record that no Sequencer assigned"}, S2)
    end.

%% A member has a record whose `Assign' the trace has not seen. The
%% process of an epoch can assign an LSN and stop before the harness reads
%% its state: the harness kills a node between two steps, and the process
%% stops itself after an error. If the previous LSN of the record is the
%% last LSN of the epoch in the trace, the record gives the `Assign'
%% action. The actions that the process took before it in the same step
%% are added: `Accept', and the `Ack' of each LSN at or below the Known
%% Committed Version that the members have after the record. The model
%% checks each of them.
unseen_assign(_Epoch, _Prev, LSN, S = #{m := M}) when is_map_key(LSN, M) ->
    S;
unseen_assign(Epoch, Prev, LSN, S0 = #{m := M, first := Firsts, assigned := Assigned, acked := Acked, accepted := Accepted, kcv_after := After}) ->
    Had = maps:get(Epoch, Assigned, []),
    Last = lists:last([maps:get(Epoch, Firsts, none) | Had]),
    case is_map_key(Prev, M) andalso Prev =:= Last of
        true ->
            S1 =
                case Accepted of
                    #{Epoch := true} -> S0;
                    _ -> accept(Epoch, S0)
                end,
            Target = target(Epoch, LSN, After),
            Acks = [V || V <- Had, V > maps:get(Epoch, Acked, 0), Target =/= unknown, V =< Target],
            S2 = lists:foldl(fun(V, S) -> ack(Epoch, V, S) end, S1, Acks),
            S3 = assign(Epoch, Prev, LSN, S2),
            S3#{assigned := Assigned#{Epoch => Had ++ [LSN]}};
        false ->
            S0
    end.

%% A follower has applied the records of an answer of a member of the epoch.
tails(Pid, Epoch, {V, KCV0}, {V1, KCV1}, S0 = #{prev := Previous}) ->
    case {chain(V1, V, Previous, []), tail_source(Pid, Epoch, KCV0, {V1, KCV1}, S0)} of
        {invalid, _} ->
            add(#{act => "Invalid", what => "a follower has a version without a chain of records"}, S0);
        {_, none} ->
            add(#{act => "Invalid", what => "a follower has records that no member had"}, S0);
        {Chain, {Index, Member}} ->
            Action = #{act => "Tail", s => store(Pid, S0), q => store(Member, S0)},
            lists:foldl(fun(_Record, S) -> add_tail(Index, Member, Action, S) end, S0, Chain)
    end.

%% The last state in which a member had the records up to `V1' and the Known Committed
%% Version of the answer, and that member.
tail_source(Pid, Epoch, KCV0, {V1, KCV1}, S) ->
    HadRecords = fun(#{version := Version, kcv := KCV}) -> Version >= V1 andalso max(KCV0, KCV) =:= KCV1 end,
    answered_at(Pid, Epoch, HadRecords, S).

%% A follower has ended a copy of the data of a member of the epoch.
copy(Pid, #{epoch := Epoch}, #{version := Version, epoch := Copied}, S) ->
    Offered = fun(#{version := V, kcv := KCV, epoch := K, copying := C}) -> not C andalso min(V, KCV) =:= Version andalso K =:= Copied end,
    case state_at(Pid, Epoch, Offered, S) of
        none -> add(#{act => "Invalid", what => "a follower has a copy that no member offered"}, S);
        {Index, Member} -> add_at(Index, #{act => "Copy", s => store(Pid, S), q => store(Member, S)}, S)
    end.

%% The last state before the change in which a member of the epoch that
%% no Sequencer had locked had a state with `Fun(State)', and that member. The
%% state is not before the last action of the follower.
%%
%% A member can store a record, answer the follower and handle a lock in one
%% step of the scheduler. The state after the step has the record and the lock.
answered_at(Pid, Epoch, Fun, S) ->
    Serves = fun(View = #{joined := J, promised := P}) -> J =:= Epoch andalso P =:= Epoch andalso Fun(View) end,
    case state_at(Pid, Epoch, Serves, S) of
        none ->
            Locked = fun(View = #{joined := J, promised := P}) -> J =:= Epoch andalso P > Epoch andalso Fun(View) end,
            locked_with_record(state_at(Pid, Epoch, Locked, S), Epoch, S);
        Found ->
            Found
    end.

%% The step in which the member stored its last record and handled a lock.
locked_with_record(none, _Epoch, _S) ->
    none;
locked_with_record({Index, Member}, Epoch, S = #{states := States}) ->
    #{Index := #{storages := #{Member := #{version := Version}}}} = States,
    case States of
        #{(Index - 1) := #{storages := #{Member := Before0}}} ->
            case normal(Member, Before0, S) of
                #{promised := Epoch, version := Before} when Before < Version -> {Index, Member};
                #{version := Version, promised := P} when P > Epoch -> locked_with_record({Index - 1, Member}, Epoch, S);
                _ -> none
            end;
        _ ->
            none
    end.

%% The last state before the change in which a member of the epoch had a
%% state with `Fun(State)', and that member.
state_at(Pid, Epoch, Fun, S = #{index := Index, states := States}) ->
    First = maps:get({last, Pid}, S, 1),
    Members = members(Epoch, S),
    Search = fun
        Search(I) when I < First ->
            none;
        Search(I) ->
            #{I := #{storages := Storages}} = States,
            Found = [
                Member
             || Member <- Members,
                #{Member := View0} <- [Storages],
                Fun(normal(Member, View0, S))
            ],
            case Found of
                [Member | _] -> {I, Member};
                [] -> Search(I - 1)
            end
    end,
    Search(Index - 1).

%% Each StorageServer that was a member of the epoch.
members(Epoch, #{members := Members}) ->
    lists:usort(lists:append(maps:get(Epoch, Members, []))).

%% The members at the write of the epoch, and the members at its end.
first_members(Epoch, #{members := Members}) ->
    hd(maps:get(Epoch, Members, [[]])).

last_members(Epoch, #{members := Members}) ->
    lists:last(maps:get(Epoch, Members, [[]])).

%% The number of the model for a StorageServer.
store(Pid, #{sid := Sids}) ->
    maps:get(Pid, Sids).

%% The epoch of the model for an epoch of the code.
me(Epoch, #{e1 := E1}) ->
    Epoch - E1 + 1.

%% Adds an action of the change to the state that `step/3' handles.
add(Action, S = #{acts := Acts, count := Count, index := Index}) ->
    S#{acts := [{{Index, 1, Count}, maps:merge(#{chk => []}, Action)} | Acts], count := Count + 1}.

%% Adds an action of a StorageServer.
act(Pid, Action, S = #{index := Index}) ->
    add(Action, S#{{last, Pid} => Index}).

%% Adds an action after the actions of the state `Index', which can be an
%% earlier or a later state.
add_at(Index, Action, S = #{acts := Acts, count := Count}) ->
    S#{acts := [{{Index, 2, Count}, maps:merge(#{chk => []}, Action)} | Acts], count := Count + 1}.

%% Adds a `Tail' action after the actions of the state `Index', or before the
%% lock of the member in that state.
add_tail(Index, Member, Action, S = #{acts := Acts, count := Count}) ->
    case S of
        #{{lock, Member, Index} := Lock} ->
            %% The positions of several actions before one lock keep the order
            %% of the actions.
            Position = {Index, 1, Lock - 0.5 + Count * 1.0e-9},
            S#{acts := [{Position, maps:merge(#{chk => []}, Action)} | Acts], count := Count + 1};
        _ ->
            add_at(Index, Action, S)
    end.

%% Adds `Checks' to the last action.
check(Checks, S = #{acts := [{Position, Action = #{chk := Chk}} | Acts]}) ->
    S#{acts := [{Position, Action#{chk := Chk ++ Checks}} | Acts]};
check(_Checks, S = #{acts := []}) ->
    S.

%% For each epoch: `{LSN, KCV}' for each time that a member of the epoch had the
%% version `LSN' after a change, with its Known Committed Version, in the order
%% of the LSNs. An added member is not in the result, because it can have the Known
%% Committed Version of another member.
kcv_after(States, Members) ->
    First = fun(Pid, Epoch) -> lists:member(Pid, first_members(Epoch, #{members => Members})) end,
    Pairs = lists:usort([{Epoch, Version, KCV} || #{storages := Storages} <- States, Pid := #{joined := Epoch, epoch := Epoch, version := Version, kcv := KCV} <- Storages, First(Pid, Epoch)]),
    maps:groups_from_list(fun({Epoch, _, _}) -> Epoch end, fun({_, Version, KCV}) -> {Version, KCV} end, Pairs).

%% 1 plus the highest number of LSNs that an epoch assigned above the
%% Recovery Version that ended it.
gap(States, E1) ->
    #{cs := #{ends := Ends}} = lists:last(States),
    Last = [LSN || #{epochs := Epochs} <- States, _Epoch := #{last := LSN} <- Epochs],
    LSNs = lists:usort(maps:keys(previous(States)) ++ Last),
    1 + lists:max([0 | [length([LSN || LSN <- LSNs, LSN > End, LSN < End + ?EPOCH_GAP]) || Ended := End <- Ends, Ended >= E1, End > 0]]).

%% ---------------------------------------------------------------------------
%% Output.
%% ---------------------------------------------------------------------------

%% Writes `TraceData.tla', `TraceData.len' and `events.txt' to `Dir'.
write(Dir, {#{max_epoch := MaxEpoch, max_version := MaxVersion, gap := Gap, reads := Reads, stores := Stores, members := Members}, Actions}) ->
    ok = filelib:ensure_path(Dir),
    Data = [
        "---- MODULE TraceData ----\n",
        "EXTENDS Naturals, Sequences\n",
        io_lib:format("TraceStores == 1..~b~nTraceMembers == {~s}~n", [Stores, lists:join(", ", [integer_to_list(Member) || Member <- Members])]),
        io_lib:format("TraceMaxEpoch == ~b~nTraceMaxVersion == ~b~nTraceGap == ~b~n", [MaxEpoch, MaxVersion, Gap]),
        io_lib:format("TraceReads == 1..~b~n", [Reads]),
        "Trace == <<\n",
        lists:join(",\n", [tla(Action) || Action <- Actions]),
        "\n>>\n====\n"
    ],
    ok = file:write_file(filename:join(Dir, "TraceData.tla"), Data),
    ok = file:write_file(filename:join(Dir, "TraceData.len"), integer_to_list(length(Actions))),
    ok = file:write_file(filename:join(Dir, "events.txt"), [io_lib:format("~0p~n", [Action]) || Action <- Actions]).

tla(Action = #{act := Act, chk := Chk}) ->
    io_lib:format(
        "[act |-> \"~s\", e |-> ~b, q |-> ~b, s |-> ~b, v |-> ~b, chk |-> <<~s>>]",
        [
            Act,
            maps:get(e, Action, 0),
            maps:get(q, Action, 0),
            maps:get(s, Action, 0),
            maps:get(v, Action, 0),
            lists:join(", ", [tla_check(Check) || Check <- Chk])
        ]
    ).

%% A check has 3 arguments in the trace spec. A missing argument is 0.
tla_check({Variable, Arguments, Value}) ->
    [A, B, C] = Arguments ++ lists:duplicate(3 - length(Arguments), 0),
    io_lib:format("<<\"~s\", ~b, ~b, ~b, ~s>>", [Variable, A, B, C, tla_value(Value)]).

tla_value(true) -> "TRUE";
tla_value(false) -> "FALSE";
tla_value(Value) when is_integer(Value) -> integer_to_list(Value).

%% The number of actions of each kind.
counts({#{stores := Stores}, Actions}) ->
    lists:foldl(
        fun(#{act := Act}, Acc) -> maps:update_with(Act, fun(N) -> N + 1 end, 1, Acc) end,
        #{"StorageServers" => Stores},
        Actions
    ).
