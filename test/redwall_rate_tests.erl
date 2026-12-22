-module(redwall_rate_tests).

-include_lib("eunit/include/eunit.hrl").

-define(S, 1000000).
-define(MS, 1000).

pid() ->
    spawn(fun() -> ok end).

at(Version) ->
    {ok, #{generation => 0, stored => Version, version => Version}}.

storage(Pid, Now, Rate) ->
    #{storages := #{Pid := Storage}} = redwall_rate:info(Now, Rate),
    Storage.

%% The queue is the work above the version, and the age is that of the
%% first record above the version.
queue_test() ->
    P = pid(),
    R0 = redwall_rate:new(10, #{}),
    R1 = redwall_rate:sent(11, 5, 1 * ?MS, R0),
    R2 = redwall_rate:sent(12, 7, 2 * ?MS, R1),
    R3 = redwall_rate:sent(13, 0, 3 * ?MS, R2),
    A = redwall_rate:sample(P, at(10), 10 * ?MS, R3),
    ?assertMatch(#{state := counted, version := 10, queue := 12, age_ms := 9, capacity := undefined, lag_ms := undefined}, storage(P, 10 * ?MS, A)),
    B = redwall_rate:sample(P, at(11), 10 * ?MS, A),
    ?assertMatch(#{queue := 7, age_ms := 8}, storage(P, 10 * ?MS, B)),
    %% A record without a mutation has an age and no work.
    C = redwall_rate:sample(P, at(12), 10 * ?MS, B),
    ?assertMatch(#{queue := 0, age_ms := 7}, storage(P, 10 * ?MS, C)),
    D = redwall_rate:sample(P, at(13), 10 * ?MS, C),
    ?assertMatch(#{queue := 0, age_ms := 0, sample_age_ms := 5}, storage(P, 15 * ?MS, D)),
    ?assertMatch(#{rate := infinity}, redwall_rate:info(10 * ?MS, D)).

%% Sends one record of `Load' mutations each millisecond from `From' to `To'
%% (in ms), and applies `Capacity' mutations each millisecond. A sample
%% arrives every 100 ms. The version of a record is its time in ms.
overload(P, From, To, Load, Capacity, State) ->
    lists:foldl(
        fun(T, {Rate0, Sent, Kept}) ->
            Rate = redwall_rate:sent(T, Load, T * ?MS, Rate0),
            {Rest, Left} = apply_work(Sent ++ [{T, Load}], Kept + Capacity),
            Version =
                case Rest of
                    [{Next, _} | _] -> Next - 1;
                    [] -> T
                end,
            case T rem 100 of
                0 -> {redwall_rate:sample(P, at(Version), T * ?MS, Rate), Rest, Left};
                _ -> {Rate, Rest, Left}
            end
        end,
        State,
        lists:seq(From, To)
    ).

%% The records that `Left' does not cover. Work that no record needs is
%% lost.
apply_work([{_, Work} | Rest], Left) when Work =< Left ->
    apply_work(Rest, Left - Work);
apply_work([], _Left) ->
    {[], 0};
apply_work(Rest, Left) ->
    {Rest, Left}.

%% With 40 mutations each ms and a capacity of 20, the measured capacity
%% is 20,000 per second. The rate is lower than the capacity when the lag
%% is above the target.
overload_test() ->
    P = pid(),
    {R, _, _} = overload(P, 1, 1000, 40, 20, {redwall_rate:new(0, #{}), [], 0}),
    #{rate := Rate, storages := #{P := Storage}} = redwall_rate:info(1000 * ?MS, R),
    #{state := counted, capacity := Capacity, lag_ms := Lag, age_ms := Age} = Storage,
    ?assert(abs(Capacity - 20000) =< 200, Storage),
    ?assert(abs(Lag - 1000) =< 20, Storage),
    ?assert(abs(Age - 500) =< 10, Storage),
    ?assertEqual(round(Capacity / 10), Rate).

%% A load below the capacity gives no capacity and no limit, also when a
%% sample finds a record that is not applied.
light_load_test() ->
    P = pid(),
    Rate = lists:foldl(
        fun(N, R0) ->
            R1 = redwall_rate:sent(N, 10, N * ?S, R0),
            R2 = redwall_rate:sample(P, at(N - 1), N * ?S + 5 * ?MS, R1),
            ?assertMatch(#{rate := infinity}, redwall_rate:info(N * ?S + 5 * ?MS, R2)),
            redwall_rate:sample(P, at(N), N * ?S + 105 * ?MS, R2)
        end,
        redwall_rate:new(0, #{}),
        lists:seq(1, 20)
    ),
    ?assertMatch(#{state := counted, capacity := undefined}, storage(P, 21 * ?S, Rate)).

%% The factors of the table "Rate" in `docs/commit-rate.md'. The capacity is
%% 100,000 mutations per second.
factor_test() ->
    P = pid(),
    Cases = [{100, infinity}, {150, 150000}, {200, 100000}, {250, 50000}, {290, 10000}, {1000, 10000}],
    [
        begin
            R0 = redwall_rate:sent(1, 100000, 0, redwall_rate:new(0, #{})),
            R1 = redwall_rate:sent(2, LagMs * 100, 0, R0),
            R2 = redwall_rate:sample(P, at(0), 0, R1),
            %% The StorageServer applied 100,000 mutations in 1 s.
            R3 = redwall_rate:sample(P, at(1), ?S, R2),
            ?assertMatch(#{capacity := 100000, lag_ms := LagMs}, storage(P, ?S, R3)),
            ?assertEqual({LagMs, Expected}, {LagMs, maps:get(rate, redwall_rate:info(?S, R3))})
        end
     || {LagMs, Expected} <- Cases
    ].

%% The rate is at least 1,000 mutations per second.
lowest_rate_test() ->
    P = pid(),
    R0 = redwall_rate:sent(1, 10, 0, redwall_rate:new(0, #{})),
    R1 = redwall_rate:sent(2, 10000, 0, R0),
    R2 = redwall_rate:sample(P, at(0), 0, R1),
    R3 = redwall_rate:sample(P, at(1), ?S, R2),
    ?assertMatch(#{rate := 1000}, redwall_rate:info(?S, R3)).

%% A StorageServer with a lag of 200 ms and a capacity of 100,000.
at_target(P) ->
    R0 = redwall_rate:sent(1, 100000, 0, redwall_rate:new(0, #{})),
    R1 = redwall_rate:sent(2, 20000, 0, R0),
    R2 = redwall_rate:sample(P, at(0), 0, R1),
    redwall_rate:sample(P, at(1), ?S, R2).

%% The slowest counted StorageServer gives the rate. Another StorageServer
%% has an effect only while it catches up.
counted_test() ->
    [P, Q] = [pid(), pid()],
    R = at_target(P),
    RateAt = fun(Now, Rate) -> maps:get(rate, redwall_rate:info(Now, Rate)) end,
    ?assertEqual(100000, RateAt(?S, R)),
    %% A StorageServer that copies, and one that has not applied the
    %% records of the earlier epochs.
    Copies = redwall_rate:sample(Q, {error, not_ready}, ?S, R),
    ?assertMatch(#{state := catching_up, version := undefined}, storage(Q, ?S, Copies)),
    ?assertEqual(80000, RateAt(?S, Copies)),
    New = redwall_rate:new(5, #{}),
    Behind = redwall_rate:sample(Q, at(4), 1, New),
    ?assertMatch(#{state := catching_up}, storage(Q, 1, Behind)),
    ?assertMatch(#{state := counted}, storage(Q, 2, redwall_rate:sample(Q, at(5), 2, Behind))),
    %% A StorageServer that has every record does not limit the rate.
    ?assertEqual(100000, RateAt(?S, redwall_rate:sample(Q, at(2), ?S, R))),
    %% A StorageServer that is not in the list has no effect.
    ?assertEqual(100000, RateAt(?S, redwall_rate:storages([P], Copies))),
    ?assertEqual(infinity, RateAt(?S, redwall_rate:storages([], Copies))),
    %% A sample is valid for 1 s.
    ?assertEqual(100000, RateAt(2 * ?S, R)),
    ?assertEqual(infinity, RateAt(2 * ?S + 1, R)).

%% A StorageServer that applies nothing for 5 s has no effect. It is
%% counted again when its age is below the target.
stuck_test() ->
    P = pid(),
    R = lists:foldl(fun(N, Rate) -> redwall_rate:sample(P, at(1), N * 100 * ?MS, Rate) end, at_target(P), lists:seq(11, 59)),
    ?assertMatch(#{state := counted}, storage(P, 5900 * ?MS, R)),
    Stuck = redwall_rate:sample(P, at(1), 6 * ?S, R),
    ?assertMatch(#{state := stuck}, storage(P, 6 * ?S, Stuck)),
    ?assertMatch(#{rate := infinity}, redwall_rate:info(6 * ?S, Stuck)),
    Again = redwall_rate:sample(P, at(2), 6100 * ?MS, Stuck),
    ?assertMatch(#{state := counted, queue := 0}, storage(P, 6100 * ?MS, Again)).

%% The rows older than 10 s are removed, also without a StorageServer. A
%% StorageServer below them has a lower bound as its age, and is counted
%% after it has applied them.
old_rows_test() ->
    P = pid(),
    Send = fun(N, Rate) -> redwall_rate:sent(N, 1, N * 100 * ?MS, Rate) end,
    R = lists:foldl(Send, redwall_rate:new(0, #{}), lists:seq(1, 1000)),
    Old = redwall_rate:sample(P, at(5), 100 * ?S, R),
    ?assertMatch(#{state := catching_up, queue := 101, age_ms := 10000}, storage(P, 100 * ?S, Old)),
    %% The StorageServer has a known queue, and an age above the target.
    Later = redwall_rate:sample(P, at(990), 100 * ?S, Old),
    ?assertMatch(#{state := catching_up, queue := 10}, storage(P, 100 * ?S, Later)),
    ?assertMatch(#{state := counted}, storage(P, 100 * ?S, redwall_rate:sample(P, at(999), 100 * ?S, Later))).

%% With a rate of 100,000 mutations per second, the credit grows by 100
%% each ms, and is at most the work of 100 ms.
credit_test() ->
    R = redwall_rate:refill(?S, at_target(pid())),
    ?assertNot(redwall_rate:is_open(R)),
    ?assertEqual(5000, redwall_rate:wait_us(500, R)),
    R1 = redwall_rate:refill(?S + ?MS, R),
    ?assert(redwall_rate:is_open(R1)),
    ?assertEqual(0, redwall_rate:wait_us(100, R1)),
    %% A transaction with more work than the credit can commit. The
    %% credit is then negative.
    Large = redwall_rate:charge(20100, R1),
    ?assertNot(redwall_rate:is_open(Large)),
    ?assertEqual(200 * ?MS, redwall_rate:wait_us(0, Large)),
    ?assertNot(redwall_rate:is_open(redwall_rate:refill(?S + 201 * ?MS, Large))),
    ?assert(redwall_rate:is_open(redwall_rate:refill(?S + 202 * ?MS, Large))),
    ?assert(redwall_rate:is_open(redwall_rate:refund(20100, Large))),
    %% The highest credit.
    Full = redwall_rate:refill(?S + 900 * ?MS, R),
    ?assertEqual(?MS, redwall_rate:wait_us(10100, Full)),
    %% The time does not run backwards.
    ?assertEqual(?MS, redwall_rate:wait_us(10100, redwall_rate:refill(?S, Full))).

%% The limit ends when the sample is older than 1 s, when the StorageServer
%% is not in the list, and with the option `rate_limit => false'.
limit_ends_test() ->
    P = pid(),
    R = redwall_rate:charge(1000000, at_target(P)),
    ?assertNot(redwall_rate:is_open(redwall_rate:refill(2 * ?S, R))),
    ?assert(redwall_rate:is_open(redwall_rate:refill(2 * ?S + 1, R))),
    ?assert(redwall_rate:is_open(redwall_rate:refill(?S, redwall_rate:storages([], R)))),
    ?assertMatch(#{slowest := P}, redwall_rate:info(?S, R)),
    ?assertMatch(#{slowest := undefined}, redwall_rate:info(2 * ?S + 1, R)),
    Off0 = redwall_rate:sent(1, 1000, 0, redwall_rate:new(0, #{rate_limit => false})),
    Off1 = redwall_rate:sample(P, at(0), 0, redwall_rate:sent(2, 1000000, 0, Off0)),
    Off2 = redwall_rate:refill(?S, redwall_rate:sample(P, at(1), ?S, Off1)),
    ?assertMatch(#{rate := 1000}, redwall_rate:info(?S, Off2)),
    ?assert(redwall_rate:is_open(Off2)),
    ?assertEqual(0, redwall_rate:wait_us(1000000, Off2)).
