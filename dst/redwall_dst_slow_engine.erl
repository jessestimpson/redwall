%% The storage engine of the simulation runs with a limit of the commit
%% rate. It calls the engine `ets' for each function, and waits for 40 ms of
%% the virtual clock before it writes a record with mutations. The
%% StorageServer then applies fewer records than the clients commit. See
%% "Runs with a limit of the commit rate" in `redwall_dst'.
-module(redwall_dst_slow_engine).

-include("redwall_eta.hrl").

-behaviour(redwall_storage_engine).

-export([durability/0, features/0, new/1, view/1, clear/1, write/3, rollback/2, advance/2, read/3, page/4, load/2, versions/1]).

-define(WRITE_MS, 40).

durability() -> memory.

features() -> redwall_storage_ets:features().

new(Options) -> redwall_storage_ets:new(Options).

view(Store) -> redwall_storage_ets:view(Store).

clear(Store) -> redwall_storage_ets:clear(Store).

write(Store, Version, Mutations) ->
    _ = Mutations =/= [] andalso timer:sleep(?WRITE_MS),
    redwall_storage_ets:write(Store, Version, Mutations).

rollback(Store, End) -> redwall_storage_ets:rollback(Store, End).

advance(Store, Oldest) -> redwall_storage_ets:advance(Store, Oldest).

read(View, Query, Version) -> redwall_storage_ets:read(View, Query, Version).

page(View, Next, Limit, Version) -> redwall_storage_ets:page(View, Next, Limit, Version).

load(Store, Rows) -> redwall_storage_ets:load(Store, Rows).

versions(View) -> redwall_storage_ets:versions(View).
