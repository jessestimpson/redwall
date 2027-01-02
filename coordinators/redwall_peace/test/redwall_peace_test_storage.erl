%% @doc A storage backend of peace that loses the data that was not synced.
%%
%% The backend keeps the data of a server in an ETS table of the test. A
%% batch with `sync => false' changes only the state of the backend. The next
%% batch without that key writes the whole state to the table. `open/2'
%% returns the data of the table. The kill of a server with this backend is
%% therefore a loss of power at the worst time that `peace_storage' permits.
%%
%% The argument is `{Table, Key}'. The deletion of the row `Key' is the loss of
%% the disk of the server.
-module(redwall_peace_test_storage).

-behaviour(peace_storage).

-export([open/2, write/2, close/1]).

open(_ServerId, {Table, Key}) ->
    Stored =
        case ets:lookup(Table, Key) of
            [{Key, Data}] -> Data;
            [] -> #{}
        end,
    {ok, {Table, Key, Stored}, Stored}.

write(Batch, {Table, Key, Stored}) ->
    Fields = maps:merge(Stored, maps:with([promised, meta, snapshot], Batch)),
    Written = maps:merge(maps:get(entries, Stored, #{}), maps:from_list(maps:get(entries, Batch, []))),
    Floor =
        case Fields of
            #{snapshot := {Index, _Snapshot}} -> Index;
            _ -> 0
        end,
    New = Fields#{entries => maps:filter(fun(Index, _Entry) -> Index > Floor end, Written)},
    _ = maps:get(sync, Batch, true) andalso ets:insert(Table, {Key, New}),
    {ok, {Table, Key, New}}.

close(_State) ->
    ok.
