-module(redwall_log_tests).

-include_lib("eunit/include/eunit.hrl").

start(Options) ->
    {ok, Log} = redwall_log:start_link(Options),
    Log.

%% Sends a push and returns the request id.
send(Log, Prev, LSN, KCV, Body) ->
    redwall_log:send_push(Log, 1, Prev, LSN, KCV, Body).

answer(Request) ->
    {reply, Reply} = gen_server:receive_response(Request, 1000),
    Reply.

%% `wait_response/2' keeps the request after a timeout.
no_answer(Request) ->
    ?assertEqual(timeout, gen_server:wait_response(Request, 50)).

push_in_order_test() ->
    Log = start(#{epoch => 1}),
    ?assertEqual({ok, 1}, redwall_log:push(Log, 1, 0, 1, 0, {body, a})),
    ?assertEqual({ok, 2}, redwall_log:push(Log, 1, 1, 2, 1, empty)),
    ?assertEqual({ok, 5}, redwall_log:push(Log, 1, 2, 5, 1, {body, c})),
    ?assertMatch(#{dv := 5, kcv := 1, stopped_by := undefined, waiting := 0}, redwall_log:info(Log)),
    ?assertEqual({ok, [{1, 0, {body, a}}, {2, 1, empty}, {5, 2, {body, c}}]}, redwall_log:peek(Log, 0, infinity)),
    ?assertEqual({ok, [{2, 1, empty}]}, redwall_log:peek(Log, 1, 4)),
    ?assertEqual({ok, []}, redwall_log:peek(Log, 5, infinity)),
    redwall_log:stop(Log).

%% A record that arrives before the record with the previous LSN waits.
push_out_of_order_test() ->
    Log = start(#{epoch => 1}),
    R3 = send(Log, 2, 3, 0, {body, c}),
    R2 = send(Log, 1, 2, 0, {body, b}),
    no_answer(R3),
    no_answer(R2),
    ?assertMatch(#{dv := 0, waiting := 2}, redwall_log:info(Log)),
    ?assertEqual({ok, 1}, redwall_log:push(Log, 1, 0, 1, 0, {body, a})),
    ?assertEqual({ok, 2}, answer(R2)),
    ?assertEqual({ok, 3}, answer(R3)),
    ?assertMatch(#{dv := 3, waiting := 0}, redwall_log:info(Log)),
    redwall_log:stop(Log).

%% The KCV of the LogServer is the maximum of the KCVs of the stored
%% records. A waiting record does not raise the KCV.
kcv_test() ->
    Log = start(#{epoch => 1}),
    R2 = send(Log, 1, 2, 1, empty),
    no_answer(R2),
    ?assertMatch(#{kcv := 0}, redwall_log:info(Log)),
    {ok, 1} = redwall_log:push(Log, 1, 0, 1, 0, empty),
    {ok, 2} = answer(R2),
    ?assertMatch(#{kcv := 1}, redwall_log:info(Log)),
    {ok, 3} = redwall_log:push(Log, 1, 2, 3, 0, empty),
    ?assertMatch(#{kcv := 1}, redwall_log:info(Log)),
    redwall_log:stop(Log).

%% A record that is sent a second time has no second effect.
push_again_test() ->
    Log = start(#{epoch => 1}),
    {ok, 1} = redwall_log:push(Log, 1, 0, 1, 0, {body, a}),
    {ok, 2} = redwall_log:push(Log, 1, 1, 2, 0, {body, b}),
    ?assertEqual({ok, 2}, redwall_log:push(Log, 1, 0, 1, 0, {body, a})),
    ?assertEqual({error, {conflict, 1}}, redwall_log:push(Log, 1, 0, 1, 0, {body, x})),
    ?assertEqual({error, {conflict, 3}}, redwall_log:push(Log, 1, 1, 3, 0, {body, c})),
    %% Two callers wait for the same record.
    R4a = send(Log, 3, 4, 0, {body, d}),
    R4b = send(Log, 3, 4, 0, {body, d}),
    ?assertEqual({error, {conflict, 5}}, redwall_log:push(Log, 1, 3, 5, 0, {body, e})),
    {ok, 3} = redwall_log:push(Log, 1, 2, 3, 0, {body, c}),
    ?assertEqual({ok, 4}, answer(R4a)),
    ?assertEqual({ok, 4}, answer(R4b)),
    redwall_log:stop(Log).

wrong_epoch_test() ->
    Log = start(#{epoch => 2}),
    ?assertEqual({error, {epoch, 2}}, redwall_log:push(Log, 1, 0, 1, 0, empty)),
    ?assertEqual({error, {epoch, 2}}, redwall_log:lock(Log, 2)),
    ?assertEqual({error, {epoch, 2}}, redwall_log:lock(Log, 1)),
    redwall_log:stop(Log).

%% A lock stops the LogServer and answers with the DV and the KCV.
lock_test() ->
    Log = start(#{epoch => 1}),
    {ok, 1} = redwall_log:push(Log, 1, 0, 1, 0, {body, a}),
    {ok, 2} = redwall_log:push(Log, 1, 1, 2, 1, {body, b}),
    R4 = send(Log, 3, 4, 2, {body, d}),
    no_answer(R4),
    %% The LogServer confirms its epoch until the lock.
    ?assertEqual(ok, redwall_log:confirm(Log, 1)),
    ?assertEqual({error, {epoch, 1}}, redwall_log:confirm(Log, 2)),
    ?assertEqual({ok, #{dv => 2, kcv => 1}}, redwall_log:lock(Log, 3)),
    ?assertEqual({error, stopped}, redwall_log:confirm(Log, 1)),
    ?assertEqual({error, stopped}, answer(R4)),
    ?assertEqual({error, stopped}, redwall_log:push(Log, 1, 2, 3, 2, {body, c})),
    ?assertMatch(#{dv := 2, kcv := 1, stopped_by := 3, waiting := 0}, redwall_log:info(Log)),
    %% The same lock a second time gives the same answer.
    ?assertEqual({ok, #{dv => 2, kcv => 1}}, redwall_log:lock(Log, 3)),
    %% A lower epoch gets no answer with the DV. A higher epoch does.
    ?assertEqual({error, {locked, 3}}, redwall_log:lock(Log, 2)),
    ?assertEqual({ok, #{dv => 2, kcv => 1}}, redwall_log:lock(Log, 4)),
    ?assertEqual({error, {locked, 4}}, redwall_log:lock(Log, 3)),
    %% A stopped LogServer answers a peek.
    ?assertEqual({ok, [{1, 0, {body, a}}, {2, 1, {body, b}}]}, redwall_log:peek(Log, 0, infinity)),
    redwall_log:stop(Log).

%% A LogServer of a later epoch starts at the Recovery Version, with the
%% records that the recovery copied.
recruited_test() ->
    Log = start(#{epoch => 2, start => 5, kcv => 3, records => [{5, {body, e}}, {4, empty}]}),
    ?assertMatch(#{epoch := 2, dv := 5, kcv := 3}, redwall_log:info(Log)),
    ?assertEqual({ok, [{4, 0, empty}, {5, 4, {body, e}}]}, redwall_log:peek(Log, 3, infinity)),
    ?assertEqual({ok, 6}, redwall_log:push(Log, 2, 5, 6, 3, {body, f})),
    redwall_log:stop(Log).

records_above_start_test() ->
    process_flag(trap_exit, true),
    ?assertEqual(
        {error, {records_above_start, [6]}},
        redwall_log:start_link(#{epoch => 2, start => 5, records => [{6, empty}]})
    ),
    process_flag(trap_exit, false).

%% A pop discards the records at or below the pop version, up to the
%% Known Committed Version of the LogServer.
pop_test() ->
    Log = start(#{epoch => 1}),
    {ok, 1} = redwall_log:push(Log, 1, 0, 1, 0, {body, a}),
    {ok, 2} = redwall_log:push(Log, 1, 1, 2, 1, {body, b}),
    {ok, 3} = redwall_log:push(Log, 1, 2, 3, 2, {body, c}),
    {ok, 4} = redwall_log:push(Log, 1, 3, 4, 2, {body, d}),
    ?assertMatch(#{kcv := 2, popped := 0, records := 4}, redwall_log:info(Log)),
    %% The pop version 3 is above the Known Committed Version 2.
    ok = redwall_log:pop(Log, 3),
    ?assertMatch(#{popped := 2, records := 2}, redwall_log:info(Log)),
    ?assertEqual({ok, [{3, 2, {body, c}}, {4, 3, {body, d}}]}, redwall_log:peek(Log, 0, infinity)),
    %% A tail request below the popped version has no records.
    ?assertEqual({popped, 2}, redwall_log:tail(Log, 1)),
    ?assertEqual({ok, [{3, 2, {body, c}}, {4, 3, {body, d}}], false, 2}, redwall_log:tail(Log, 2)),
    %% A push raises the Known Committed Version to 4. The LogServer
    %% discards the records up to the pop version 3.
    {ok, 5} = redwall_log:push(Log, 1, 4, 5, 4, {body, e}),
    ?assertMatch(#{kcv := 4, popped := 3, records := 2}, redwall_log:info(Log)),
    %% A lower pop version has no effect.
    ok = redwall_log:pop(Log, 1),
    ?assertMatch(#{popped := 3, records := 2}, redwall_log:info(Log)),
    %% A discarded record that is sent a second time is stored.
    ?assertEqual({ok, 5}, redwall_log:push(Log, 1, 0, 1, 0, {body, a})),
    %% A stopped LogServer discards records, and answers a tail request
    %% below the popped version in the same way.
    {ok, #{dv := 5, kcv := 4}} = redwall_log:lock(Log, 2),
    ok = redwall_log:pop(Log, 10),
    ?assertMatch(#{popped := 4, records := 1}, redwall_log:info(Log)),
    ?assertEqual({popped, 4}, redwall_log:tail(Log, 3)),
    ?assertEqual({ok, [{5, 4, {body, e}}], true, 4}, redwall_log:tail(Log, 4)),
    %% The planted defect of the limit `none': the Known Committed
    %% Version is no limit. The highest pop version is 10.
    ok = redwall_log:pop(Log, 5, none),
    ?assertMatch(#{kcv := 4, popped := 10, records := 0}, redwall_log:info(Log)),
    redwall_log:stop(Log).

%% A tail request is answered when the LogServer has a record above
%% `After', or when the LogServer is locked.
tail_test() ->
    Log = start(#{epoch => 1}),
    {ok, 1} = redwall_log:push(Log, 1, 0, 1, 0, {body, a}),
    %% The last element is the Known Committed Version of the LogServer.
    ?assertEqual({ok, [{1, 0, {body, a}}], false, 0}, redwall_log:tail(Log, 0)),
    %% No record above 1: the request waits.
    R1 = gen_server:send_request(Log, {tail, 1}),
    no_answer(R1),
    {ok, 2} = redwall_log:push(Log, 1, 1, 2, 1, empty),
    ?assertEqual({ok, [{2, 1, empty}], false, 1}, answer(R1)),
    %% A request above the DV waits for a record above `After'.
    R2 = gen_server:send_request(Log, {tail, 3}),
    {ok, 3} = redwall_log:push(Log, 1, 2, 3, 1, {body, c}),
    no_answer(R2),
    %% A second request of the same process replaces the first one.
    R3 = gen_server:send_request(Log, {tail, 3}),
    {ok, 4} = redwall_log:push(Log, 1, 3, 4, 3, {body, d}),
    ?assertEqual({ok, [{4, 3, {body, d}}], false, 3}, answer(R3)),
    no_answer(R2),
    %% A lock answers a waiting request. A stopped LogServer answers at
    %% once.
    R4 = gen_server:send_request(Log, {tail, 4}),
    no_answer(R4),
    {ok, _} = redwall_log:lock(Log, 2),
    ?assertEqual({ok, [], true, 3}, answer(R4)),
    ?assertEqual({ok, [{4, 3, {body, d}}], true, 3}, redwall_log:tail(Log, 3)),
    redwall_log:stop(Log).

%% An answer to a tail request ends when the size of its bodies reaches
%% `tail_bytes', and has at least one record. The flag of a stopped
%% LogServer is `true' only with the last record.
tail_bytes_test() ->
    Body = {body, <<0:8000>>},
    %% 2 bodies of 1,000 bytes reach the limit, and 1 body does not.
    Log = start(#{epoch => 1, tail_bytes => 1500}),
    [{ok, LSN} = redwall_log:push(Log, 1, LSN - 1, LSN, 0, Body) || LSN <- lists:seq(1, 5)],
    LSNs = fun({ok, Records, Stopped, 0}) -> {[LSN || {LSN, _Prev, _Body} <- Records], Stopped} end,
    ?assertEqual({[1, 2], false}, LSNs(redwall_log:tail(Log, 0))),
    ?assertEqual({[3, 4], false}, LSNs(redwall_log:tail(Log, 2))),
    ?assertEqual({[5], false}, LSNs(redwall_log:tail(Log, 4))),
    {ok, _} = redwall_log:lock(Log, 2),
    ?assertEqual({[1, 2], false}, LSNs(redwall_log:tail(Log, 0))),
    ?assertEqual({[3, 4], false}, LSNs(redwall_log:tail(Log, 2))),
    %% The answer has the last record, and the limit is reached with it.
    ?assertEqual({[4, 5], true}, LSNs(redwall_log:tail(Log, 3))),
    ?assertEqual({[5], true}, LSNs(redwall_log:tail(Log, 4))),
    ?assertEqual({[], true}, LSNs(redwall_log:tail(Log, 5))),
    redwall_log:stop(Log),
    %% A body above the limit is in an answer of its own.
    Small = start(#{epoch => 1, tail_bytes => 1}),
    [{ok, LSN} = redwall_log:push(Small, 1, LSN - 1, LSN, 0, Body) || LSN <- [1, 2]],
    ?assertEqual({[1], false}, LSNs(redwall_log:tail(Small, 0))),
    ?assertEqual({[2], false}, LSNs(redwall_log:tail(Small, 1))),
    redwall_log:stop(Small).
