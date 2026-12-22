%% @doc The rules for the rate of the commits, as functions.
%%
%% `docs/commit-rate.md' has the design. The process of an epoch
%% ({@link redwall_epoch}) owns the value of this module. It records each
%% record that it sends to the LogServers (`sent/4'), and the version of
%% each StorageServer that {@link redwall_sampler} reads (`sample/4').
%% `rate/2' is the rate that the measurements give. The process admits
%% transactions at that rate. See "Credit".
%%
%% == Values ==
%%
%% <ul>
%% <li>Work: the number of mutations of a record.</li>
%% <li>Queue: the work of the records that the process has sent and that
%%   the StorageServer has not applied.</li>
%% <li>Age: the time since the process sent the oldest record of the
%%   queue.</li>
%% <li>Capacity: the work that the StorageServer applies per second while
%%   its queue is not empty. It is an exponential average with a time
%%   constant of 1 s.</li>
%% <li>Lag: the queue divided by the capacity.</li>
%% </ul>
%%
%% An interval between two samples changes the capacity only if the age at
%% its end is at least its length. The queue was then not empty at any time
%% of the interval. In another interval, the applied work shows the load
%% and not the capacity.
%%
%% == State of a StorageServer ==
%%
%% <ul>
%% <li>`counted': the StorageServer can limit the rate. A StorageServer
%%   becomes `counted' when its age is below the target.</li>
%% <li>`catching_up': the StorageServer copies from a peer, has not applied
%%   every record of the earlier epochs, or has not reached the target
%%   yet. While a StorageServer is in this state, the rate is at most 0.8
%%   times the lowest capacity of the counted StorageServers.</li>
%% <li>`stuck': the StorageServer has a queue, and has applied nothing for
%%   5 s. It has no effect on the rate.</li>
%% </ul>
%%
%% A StorageServer without a sample in the last second has no effect on the
%% rate either.
%%
%% == Credit ==
%%
%% The credit is the work that the process can admit now. It grows with the
%% rate, up to the work of 100 ms. `is_open/1' is true while the credit is
%% above 0, or without a limit. `charge/2' subtracts the work of an admitted
%% transaction, so the credit can become negative and a transaction with
%% more work than the highest credit can commit. `refund/2' returns the work
%% of a transaction that the Resolver did not admit. `refill/2' brings the
%% limit and the credit to the present time. The process calls it before the
%% other functions.
%%
%% The limit is `infinity' with the option `rate_limit => false'. The rate
%% of `info/2' is then still the rate that the measurements give.
%%
%% == Rows ==
%%
%% An ETS table has a row `{LSN, Before, SentAt}' for each record that a
%% StorageServer has not applied. `Before' is the work of the epoch before
%% the record. The first row above the version of a StorageServer gives its
%% queue and its age. The functions remove the rows that every
%% StorageServer has applied, and the rows that are older than 10 s. The
%% queue and the age of a StorageServer below a removed row are lower
%% bounds, and such a StorageServer is not `counted' again before it has
%% applied the removed rows.
-module(redwall_rate).

-include("redwall_eta.hrl").

-export([new/2, sent/4, storages/2, sample/4, rate/2, info/2]).
-export([refill/2, is_open/1, charge/2, refund/2, wait_us/2]).

-export_type([rate/0, info/0]).

-define(TARGET_MS, 200).
-define(SPRING_MS, 100).

%% Times in microseconds.
-define(CAPACITY_US, 1000000).
-define(FRESH_US, 1000000).
-define(STUCK_US, 5000000).
-define(ROW_US, 10000000).
%% The highest credit is the work of this time.
-define(CREDIT_US, 100000).

%% The lowest factor of the capacity, the factor while a StorageServer
%% catches up, and the lowest rate in mutations per second.
-define(LOWEST_FACTOR, 0.1).
-define(CATCH_UP_FACTOR, 0.8).
-define(LOWEST_RATE, 1000).

-type version() :: redwall_cstate:version().
-type storage_state() :: counted | catching_up | stuck.

-record(storage, {
    state = catching_up :: storage_state(),
    %% `undefined' while the StorageServer copies from a peer.
    version :: version() | undefined,
    %% Whether the rows have every record above the version.
    known = false :: boolean(),
    %% The work of the epoch that the StorageServer has applied.
    applied = 0 :: non_neg_integer(),
    queue = 0 :: non_neg_integer(),
    age = 0 :: non_neg_integer(),
    capacity :: float() | undefined,
    sampled :: integer(),
    %% The time of the last sample with a higher version or without a
    %% queue.
    progress :: integer()
}).

-record(rate, {
    target :: pos_integer(),
    spring :: pos_integer(),
    rows :: ets:tid(),
    %% The work of the epoch.
    total = 0 :: non_neg_integer(),
    %% The rows at or below this version are removed. The first value is
    %% the first version of the epoch.
    removed :: version(),
    storages = #{} :: #{pid() => #storage{}},
    %% Whether the measurements limit the commits.
    enabled = true :: boolean(),
    lowest = ?LOWEST_RATE :: pos_integer(),
    %% The rate since the last sample, and the time at which a sample that
    %% gave it becomes too old.
    limit = infinity :: infinity | number(),
    limit_until = infinity :: infinity | expired | integer(),
    credit = 0 :: number(),
    credit_at :: integer() | undefined
}).

-opaque rate() :: #rate{}.

%% `rate' is in mutations per second. The times are in milliseconds.
-type info() :: #{
    rate := infinity | non_neg_integer(),
    %% The StorageServer that gives the rate, or `undefined' without a
    %% limit.
    slowest := pid() | undefined,
    storages := #{
        pid() => #{
            state := storage_state(),
            version := version() | undefined,
            queue := non_neg_integer(),
            age_ms := non_neg_integer(),
            capacity := non_neg_integer() | undefined,
            lag_ms := non_neg_integer() | undefined,
            sample_age_ms := non_neg_integer()
        }
    }
}.

%% @doc The value at the start of an epoch with the first commit version
%% `First'. The options are `rate_target_ms' (default 200),
%% `rate_spring_ms' (default 100), `rate_lowest' (default 1,000 mutations
%% per second) and `rate_limit' (default `true'). The caller owns the
%% table.
-spec new(version(), map()) -> rate().
new(First, Options) ->
    #rate{
        target = maps:get(rate_target_ms, Options, ?TARGET_MS) * 1000,
        spring = maps:get(rate_spring_ms, Options, ?SPRING_MS) * 1000,
        rows = ets:new(redwall_rate_rows, [ordered_set, private]),
        removed = First,
        enabled = maps:get(rate_limit, Options, true),
        lowest = maps:get(rate_lowest, Options, ?LOWEST_RATE)
    }.

%% @doc The process sent the record `LSN' with the work `Work' at `Now'.
%% The LSNs of the calls rise.
-spec sent(version(), non_neg_integer(), integer(), rate()) -> rate().
sent(LSN, Work, Now, Rate = #rate{rows = Rows, total = Total}) ->
    true = ets:insert(Rows, {LSN, Total, Now}),
    %% Each call adds one row and removes at most two, so the old rows
    %% become fewer.
    remove_old(2, Now, Rate#rate{total = Total + Work}).

remove_old(0, _Now, Rate) ->
    Rate;
remove_old(Left, Now, Rate = #rate{rows = Rows}) ->
    case ets:first_lookup(Rows) of
        {LSN, [{LSN, _Before, SentAt}]} when Now - SentAt > ?ROW_US ->
            true = ets:delete(Rows, LSN),
            remove_old(Left - 1, Now, Rate#rate{removed = LSN});
        _NoRowOrNewRow ->
            Rate
    end.

%% @doc The StorageServers of the cluster are `Pids'. The function removes
%% the measurements of every other StorageServer.
-spec storages([pid()], rate()) -> rate().
storages(Pids, Rate = #rate{storages = Storages}) ->
    %% `refill/2' computes the limit again.
    Rate#rate{storages = maps:with(Pids, Storages), limit_until = expired}.

%% @doc Records the result of `redwall_storage:stored/2' of the
%% StorageServer `Pid', which arrived at `Now'.
-spec sample(pid(), {ok, #{version := version(), _ => _}} | {error, term()}, integer(), rate()) -> rate().
sample(Pid, Result, Now, Rate) ->
    set_limit(Now, sampled(Pid, Result, Now, earn(Now, Rate))).

sampled(Pid, {ok, #{version := Version}}, Now, Rate = #rate{storages = Storages}) ->
    Before = maps:get(Pid, Storages, #storage{sampled = Now, progress = Now}),
    Measured = measure(Version, Now, Before, Rate),
    remove_applied(Rate#rate{storages = Storages#{Pid => Measured}});
sampled(Pid, {error, _NotReady}, Now, Rate = #rate{storages = Storages}) ->
    Rate#rate{storages = Storages#{Pid => #storage{sampled = Now, progress = Now}}}.

measure(Version, Now, Before, Rate = #rate{total = Total, removed = Removed}) ->
    {Queue, Age} = queue(Version, Now, Rate),
    After = Before#storage{
        version = Version,
        known = Version >= Removed,
        applied = Total - Queue,
        queue = Queue,
        age = Age,
        sampled = Now,
        progress = progress(Version, Age, Now, Before)
    },
    After#storage{capacity = capacity(Before, After), state = state(After, Rate)}.

%% The queue and the age of a StorageServer with the version `Version'. A
%% record without a mutation is in the age and adds nothing to the queue.
queue(Version, Now, #rate{rows = Rows, total = Total}) ->
    case ets:next_lookup(Rows, Version) of
        {_LSN, [{_, WorkBefore, SentAt}]} ->
            {Total - WorkBefore, max(0, Now - SentAt)};
        '$end_of_table' ->
            {0, 0}
    end.

progress(Version, Age, Now, #storage{version = Earlier}) when Version =/= Earlier; Age =:= 0 ->
    Now;
progress(_Version, _Age, _Now, #storage{progress = Progress}) ->
    Progress.

capacity(
    #storage{known = true, applied = Earlier, sampled = From, capacity = Capacity},
    #storage{known = true, applied = Applied, sampled = To, age = Age}
) when To > From, Age >= To - From ->
    Interval = To - From,
    average(Capacity, (Applied - Earlier) * 1000000 / Interval, min(1.0, Interval / ?CAPACITY_US));
capacity(#storage{capacity = Capacity}, _QueueWasEmptyOrNotKnown) ->
    Capacity.

average(undefined, Measured, _Weight) ->
    Measured;
average(Capacity, Measured, Weight) ->
    Capacity + Weight * (Measured - Capacity).

state(#storage{known = true, age = Age}, #rate{target = Target}) when Age < Target ->
    counted;
state(#storage{sampled = Now, progress = Progress}, _Rate) when Now - Progress >= ?STUCK_US ->
    stuck;
state(#storage{state = stuck}, _Rate) ->
    catching_up;
state(#storage{state = State}, _Rate) ->
    State.

%% Removes the rows that every StorageServer with a known queue has
%% applied. A StorageServer with a version below the removed rows needs no
%% row before it has applied them.
remove_applied(Rate = #rate{storages = Storages}) ->
    case [Version || #storage{known = true, version = Version} <- maps:values(Storages)] of
        [] -> Rate;
        Versions -> remove_up_to(lists:min(Versions), Rate)
    end.

remove_up_to(Version, Rate = #rate{rows = Rows}) ->
    case ets:first(Rows) of
        LSN when is_integer(LSN), LSN =< Version ->
            true = ets:delete(Rows, LSN),
            remove_up_to(Version, Rate#rate{removed = LSN});
        _NoRowOrRowAbove ->
            Rate
    end.

%% @doc The rate in mutations per second, or `infinity' without a limit.
%% See "Rate" and "Counted StorageServers" in `docs/commit-rate.md'.
-spec rate(integer(), rate()) -> infinity | float() | pos_integer().
rate(Now, Rate = #rate{storages = Storages, lowest = Lowest}) ->
    Fresh = [Storage || Storage = #storage{sampled = At} <- maps:values(Storages), Now - At =< ?FRESH_US],
    Counted = [Storage || Storage = #storage{state = counted, capacity = Capacity} <- Fresh, Capacity =/= undefined],
    CatchesUp = lists:keymember(catching_up, #storage.state, Fresh),
    %% An atom is above every number in the order of Erlang terms.
    lists:min([infinity] ++ [rate_of(Storage, Rate) || Storage <- Counted] ++
        [max(Lowest, ?CATCH_UP_FACTOR * Capacity) || CatchesUp, #storage{capacity = Capacity} <- Counted]).

rate_of(Storage = #storage{capacity = Capacity}, #rate{target = Target, spring = Spring, lowest = Lowest}) ->
    case (Target + Spring - lag(Storage)) / Spring of
        Factor when Factor >= 2 -> infinity;
        Factor -> max(Lowest, max(?LOWEST_FACTOR, Factor) * Capacity)
    end.

%% The lag in microseconds. A StorageServer that applied nothing in the
%% last intervals has a capacity near 0, and its lag is then its age.
lag(#storage{capacity = Capacity, queue = Queue}) when Capacity >= 1 ->
    Queue * 1000000 / Capacity;
lag(#storage{age = Age}) ->
    Age.

%% @doc Brings the limit and the credit to the time `Now'.
-spec refill(integer(), rate()) -> rate().
refill(Now, Rate = #rate{limit_until = Until}) ->
    Earned = earn(Now, Rate),
    case Until of
        infinity -> Earned;
        _ when is_integer(Until), Now =< Until -> Earned;
        _Expired -> set_limit(Now, Earned)
    end.

%% The time of a sample can be before the time of the last call, because
%% another process reads it.
earn(Now, Rate = #rate{limit = infinity}) ->
    Rate#rate{credit = 0, credit_at = Now};
earn(Now, Rate = #rate{limit = Limit, credit = Credit, credit_at = At}) ->
    Earned = Credit + Limit * max(0, Now - At) / 1000000,
    Rate#rate{credit = min(Limit * ?CREDIT_US / 1000000, Earned), credit_at = max(At, Now)}.

set_limit(_Now, Rate = #rate{enabled = false}) ->
    Rate;
set_limit(Now, Rate = #rate{storages = Storages}) ->
    Ends = [At + ?FRESH_US || #storage{sampled = At} <- maps:values(Storages), Now - At =< ?FRESH_US],
    Rate#rate{limit = rate(Now, Rate), limit_until = lists:min([infinity | Ends])}.

%% @doc Whether the process can admit a transaction now.
-spec is_open(rate()) -> boolean().
is_open(#rate{limit = Limit, credit = Credit}) ->
    Limit =:= infinity orelse Credit > 0.

%% @doc The process admitted a transaction with the work `Work'.
-spec charge(non_neg_integer(), rate()) -> rate().
charge(Work, Rate = #rate{credit = Credit}) ->
    Rate#rate{credit = Credit - Work}.

%% @doc The process charged `Work' more than it sent to the LogServers. A
%% negative number is work that it sent and did not charge.
-spec refund(integer(), rate()) -> rate().
refund(Work, Rate = #rate{credit = Credit}) ->
    Rate#rate{credit = Credit + Work}.

%% @doc The time in microseconds until the process can admit a transaction
%% behind waiting transactions with the work `Work'.
-spec wait_us(non_neg_integer(), rate()) -> non_neg_integer().
wait_us(_Work, #rate{limit = infinity}) ->
    0;
wait_us(Work, #rate{limit = Limit, credit = Credit}) ->
    max(0, ceil((Work - Credit) * 1000000 / Limit)).

%% @doc The rate and the measurements of each StorageServer.
-spec info(integer(), rate()) -> info().
info(Now, Rate = #rate{storages = Storages}) ->
    #{
        rate => rounded(rate(Now, Rate)),
        slowest => slowest(Now, Rate),
        storages => maps:map(fun(_Pid, Storage) -> info_of(Now, Storage) end, Storages)
    }.

slowest(Now, Rate = #rate{storages = Storages}) ->
    Alone = [{rate(Now, Rate#rate{storages = #{Pid => Storage}}), Pid} || Pid := Storage <- Storages],
    Limiting = [{Limit, Pid} || {Limit, Pid} <- Alone, Limit =/= infinity],
    case {rate(Now, Rate), lists:sort(Limiting)} of
        {infinity, _} -> undefined;
        {_, [{_Lowest, Pid} | _]} -> Pid;
        %% Only a StorageServer that catches up reduces the rate.
        {_, []} -> undefined
    end.

info_of(Now, Storage = #storage{capacity = Capacity}) ->
    #{
        state => Storage#storage.state,
        version => Storage#storage.version,
        queue => Storage#storage.queue,
        age_ms => Storage#storage.age div 1000,
        capacity => rounded(Capacity),
        lag_ms =>
            case Capacity of
                undefined -> undefined;
                _ -> round(lag(Storage) / 1000)
            end,
        sample_age_ms => (Now - Storage#storage.sampled) div 1000
    }.

rounded(Number) when is_number(Number) -> round(Number);
rounded(Atom) -> Atom.
