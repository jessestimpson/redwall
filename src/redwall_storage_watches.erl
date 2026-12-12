%% @doc The watches of a StorageServer.
%%
%% A watch is a request that the StorageServer answers when the value of a
%% key differs from a value. See "Watches" in {@link redwall_storage} for
%% the request, its answers and the departures from FoundationDB.
%%
%% The functions of this module change the fields of the state of the
%% StorageServer that hold the watches. A watch is in one of two places:
%%
%% <ul>
%% <li>`watch_waiting': the version of the watch is above the version of
%%   the StorageServer, or the StorageServer copies from a peer.</li>
%% <li>The ETS table `watches': the value of the key did not differ at the
%%   last read of the key.</li>
%% </ul>
-module(redwall_storage_watches).

-include("redwall_eta.hrl").
-include("redwall_storage.hrl").

-export([
    new_table/0,
    count/1,
    add/5,
    answer_ready/1,
    answer_changed/2,
    recheck_all/1,
    cancel_all/1,
    time_out/3
]).

%% @doc Creates the table of the watches whose value does not differ. The
%% calling process owns the table.
-spec new_table() -> ets:tid().
new_table() ->
    ets:new(redwall_storage_watches, [ordered_set, private]).

%% @doc The number of watches that the StorageServer keeps.
-spec count(#state{}) -> non_neg_integer().
count(#state{watching = Watching, watch_waiting = Waiting}) ->
    Watching + length(Waiting).

%% @doc Handles a new watch: an answer, or the StorageServer keeps the
%% watch. A watch waits for a version when the StorageServer has not
%% applied the version of the watch, or when the StorageServer copies from
%% a peer.
-spec add(Key, Value, Version, From, #state{}) -> #state{} when
    Key :: term(),
    Value :: redwall_storage:watched(),
    Version :: redwall_storage:version(),
    From :: gen_server:from() | {watch_request, pid(), reference()}.
add(Key, Value, Version, From, State = #state{version = Applied, copy = undefined}) when
    Version =< Applied
->
    case value_differs(Key, Value, State) of
        true ->
            answer_differs(From, undefined, State);
        false ->
            add_unchanged(Key, Value, Version, From, State)
    end;
add(Key, Value, Version, From, State = #state{watch_waiting = Waiting}) ->
    case is_full(State) of
        true ->
            ok = reply_to_watch(From, {error, watch_cancelled}),
            State;
        false ->
            Watch = new_watch(Key, Value, Version, From, State),
            State#state{watch_waiting = [Watch | Waiting]}
    end.

add_unchanged(Key, Value, Version, From, State) ->
    case is_full(State) of
        true ->
            ok = reply_to_watch(From, {error, watch_cancelled}),
            State;
        false ->
            keep_unchanged(new_watch(Key, Value, Version, From, State), State)
    end.

is_full(State = #state{max_watches = Max}) ->
    count(State) >= Max.

new_watch(Key, Value, Version, From, State) ->
    Ref = make_ref(),
    #watch{
        ref = Ref,
        key = Key,
        value = Value,
        version = Version,
        from = From,
        timer = start_timer(Key, Ref, State)
    }.

start_timer(_Key, _Ref, #state{watch_timeout_ms = infinity}) ->
    undefined;
start_timer(Key, Ref, #state{watch_timeout_ms = TimeoutMs}) ->
    erlang:send_after(TimeoutMs, self(), {watch_timeout, Key, Ref}).

%% @doc Handles the watches that have waited for a version at or below the
%% version of the StorageServer: an answer, or a row in the table of the
%% watches.
-spec answer_ready(#state{}) -> #state{}.
answer_ready(State = #state{watch_waiting = []}) ->
    State;
answer_ready(State = #state{copy = Copy}) when Copy =/= undefined ->
    State;
answer_ready(State = #state{version = Applied, watch_waiting = Waiting}) ->
    IsReady = fun(#watch{version = Version}) -> Version =< Applied end,
    {Ready, Later} = lists:partition(IsReady, Waiting),
    read_ready(lists:reverse(Ready), State#state{watch_waiting = Later}).

%% The StorageServer reads the keys in the order of the requests.
%% `watch_waiting' has the last request first.
read_ready([], State) ->
    State;
read_ready([Watch = #watch{key = Key, value = Value} | Rest], State) ->
    case value_differs(Key, Value, State) of
        true ->
            read_ready(Rest, answer_differs(Watch#watch.from, Watch#watch.timer, State));
        false ->
            read_ready(Rest, keep_unchanged(Watch, State))
    end.

%% @doc Reads the key of each watch that a mutation of the applied record
%% names, and answers the watches whose value differs. With the planted
%% defect `watch_trigger => false' the function does nothing.
-spec answer_changed(Body :: term(), #state{}) -> #state{}.
answer_changed({batch, Entries}, State = #state{watching = Watching, watch_trigger = true}) when
    Watching > 0
->
    Named = lists:usort(watches_of_entries(Entries, State#state.watches, [])),
    read_named(Named, State);
answer_changed(_Body, State) ->
    State.

%% An entry that is not a list has no transaction.
watches_of_entries([], _Watches, Ids) ->
    Ids;
watches_of_entries([Entry | Rest], Watches, Ids) when is_list(Entry) ->
    watches_of_entries(Rest, Watches, watches_of_mutations(Entry, Watches, Ids));
watches_of_entries([_NoTransaction | Rest], Watches, Ids) ->
    watches_of_entries(Rest, Watches, Ids).

watches_of_mutations([], _Watches, Ids) ->
    Ids;
watches_of_mutations([Mutation | Rest], Watches, Ids) ->
    watches_of_mutations(Rest, Watches, watches_of_mutation(Mutation, Watches) ++ Ids).

%% The ids `{Key, Reference}' of the watches on the key of a mutation, or
%% on the keys of a cleared range. The rows of a key are next to each
%% other in the table, because a number is below a reference in the order
%% of Erlang terms.
watches_of_mutation({clear_range, Begin, End}, Watches) ->
    watches_below(ets:next(Watches, {Begin, 0}), End, Watches);
watches_of_mutation(Mutation, Watches) when tuple_size(Mutation) >= 2 ->
    Key = element(2, Mutation),
    watches_of_key(ets:next(Watches, {Key, 0}), Key, Watches);
watches_of_mutation(_Other, _Watches) ->
    [].

watches_below(Id = {Key, _Ref}, End, Watches) when Key < End ->
    [Id | watches_below(ets:next(Watches, Id), End, Watches)];
watches_below(_IdAtOrAfterEndOrEndOfTable, _End, _Watches) ->
    [].

%% The table compares two keys with `=='. See "Equal keys" in
%% `redwall_storage'.
watches_of_key(Id = {Other, _Ref}, Key, Watches) when Other == Key ->
    [Id | watches_of_key(ets:next(Watches, Id), Key, Watches)];
watches_of_key(_IdOfAnotherKeyOrEndOfTable, _Key, _Watches) ->
    [].

read_named([], State) ->
    State;
read_named([Id | Rest], State = #state{watches = Watches}) ->
    case ets:lookup(Watches, Id) of
        [Row] ->
            read_named(Rest, answer_if_differs(Row, State));
        [] ->
            read_named(Rest, State)
    end.

answer_if_differs({Id = {Key, _Ref}, Value, _Version, From, Timer}, State) ->
    case value_differs(Key, Value, State) of
        true ->
            true = ets:delete(State#state.watches, Id),
            answer_differs(From, Timer, State#state{watching = State#state.watching - 1});
        false ->
            State
    end.

%% @doc Reads the key of every watch again. The StorageServer calls the
%% function after a rollback: a removed write can be the reason that the
%% value of a watch did not differ.
-spec recheck_all(#state{}) -> #state{}.
recheck_all(State) ->
    answer_ready(move_all_to_waiting(State)).

%% @doc Answers `not_ready' to every watch. The StorageServer removes its
%% data.
-spec cancel_all(#state{}) -> #state{}.
cancel_all(State0) ->
    State = #state{watch_waiting = Waiting} = move_all_to_waiting(State0),
    ok = answer_not_ready(Waiting),
    State#state{watch_waiting = []}.

answer_not_ready([]) ->
    ok;
answer_not_ready([#watch{from = From, timer = Timer} | Rest]) ->
    ok = cancel_timer(Timer),
    ok = reply_to_watch(From, {error, not_ready}),
    answer_not_ready(Rest).

%% @doc Handles the end of the time limit of a watch: the StorageServer
%% answers `timed_out' and removes the watch.
-spec time_out(term(), reference(), #state{}) -> #state{}.
time_out(Key, Ref, State = #state{watches = Watches, watches_timed_out = TimedOut}) ->
    case ets:take(Watches, {Key, Ref}) of
        [{_Id, _Value, _Version, From, _Timer}] ->
            ok = reply_to_watch(From, {error, timed_out}),
            State#state{watching = State#state.watching - 1, watches_timed_out = TimedOut + 1};
        [] ->
            time_out_waiting(Ref, State)
    end.

time_out_waiting(Ref, State = #state{watch_waiting = Waiting, watches_timed_out = TimedOut}) ->
    case lists:keytake(Ref, #watch.ref, Waiting) of
        {value, #watch{from = From}, Rest} ->
            ok = reply_to_watch(From, {error, timed_out}),
            State#state{watch_waiting = Rest, watches_timed_out = TimedOut + 1};
        false ->
            State
    end.

%% Whether the value of the key at the version of the StorageServer
%% differs from the value of a watch.
value_differs(Key, Value, #state{version = Version, engine = Engine, store = Store}) ->
    case Engine:read(Store, {key, Key}, Version) of
        {ok, Stored, _Written} ->
            {ok, Stored} =/= Value;
        not_found ->
            not_found =/= Value
    end.

%% Answers a watch whose value differs.
answer_differs(From, Timer, State = #state{version = Applied, watches_fired = Fired}) ->
    ok = cancel_timer(Timer),
    ok = reply_to_watch(From, {ok, Applied}),
    State#state{watches_fired = Fired + 1}.

%% Adds a watch whose value does not differ to the table of the watches.
keep_unchanged(Watch, State = #state{watches = Watches, watching = Watching}) ->
    #watch{ref = Ref, key = Key, value = Value, version = Version, from = From, timer = Timer} =
        Watch,
    true = ets:insert(Watches, {{Key, Ref}, Value, Version, From, Timer}),
    State#state{watching = Watching + 1}.

%% Moves every watch of the table to the watches that wait for a version.
move_all_to_waiting(State = #state{watching = 0}) ->
    State;
move_all_to_waiting(State = #state{watches = Watches, watch_waiting = Waiting}) ->
    Moved = [
        #watch{ref = Ref, key = Key, value = Value, version = Version, from = From, timer = Timer}
     || {{Key, Ref}, Value, Version, From, Timer} <- ets:tab2list(Watches)
    ],
    true = ets:delete_all_objects(Watches),
    State#state{watching = 0, watch_waiting = Moved ++ Waiting}.

cancel_timer(undefined) ->
    ok;
cancel_timer(Timer) ->
    _ = erlang:cancel_timer(Timer),
    ok.

%% Sends the answer to a watch: to the caller of
%% `redwall_storage:watch_value/5', or to the process of
%% `redwall_storage:watch_request/4'.
reply_to_watch({watch_request, Pid, Tag}, Answer) ->
    Pid ! {redwall_watch_answer, Tag, Answer},
    ok;
reply_to_watch(From, Answer) ->
    gen_server:reply(From, Answer),
    ok.
