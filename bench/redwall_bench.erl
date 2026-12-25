%% @doc A benchmark of a redwall cluster on one computer.
%%
%% `bench/run.sh' runs `main/0'. The benchmark is not a test: it has no
%% limits, and it does not check the results of the transactions. The
%% tests and the simulation check the safety of the system.
%%
%% == Cluster ==
%%
%% The benchmark starts 7 Erlang nodes with `peer', each with 2 scheduler
%% threads:
%%
%% <ul>
%% <li>3 nodes with a worker of the class `log'. Each receives one
%%   LogServer of an epoch.</li>
%% <li>3 nodes with a worker of the class `stateless'. One of them receives
%%   the process of an epoch, which does the work of the Sequencer, of the
%%   Resolver and of the Proxy. 2 of them have a candidate for the
%%   ClusterController.</li>
%% <li>1 node with a StorageServer.</li>
%% </ul>
%%
%% The node of the benchmark has the peace cluster of 3 servers with the
%% coordinated state, and the clients. A client is one process that runs
%% one operation after another (a closed loop). Every role has its default
%% options.
%%
%% == Measurements ==
%%
%% <ul>
%% <li>`write': a transaction that sets one key, without a read.</li>
%% <li>`read_write': a transaction that reads one key by message and sets
%%   one key. The keys are 2 of 1,000,000 keys.</li>
%% <li>`conflict': `read_write' with 100 keys. The result has the number
%%   of attempts for each transaction.</li>
%% <li>`read_version': one read version from the Proxy.</li>
%% <li>`read': the read of one key at a read version that the client has.
%%   The clients are on the node of the benchmark and read by message, or
%%   on the node of the StorageServer and read the ETS table.</li>
%% <li>`read_after_write': a client commits a write, and reads the key at
%%   the commit version. The row has the time of the read, which ends
%%   when the StorageServer has applied the record.</li>
%% <li>The mean times of the steps of a batch in the Proxy, from
%%   `redwall_epoch:info/1'.</li>
%% <li>`select': `redwall:select/4' on a range of 1,000 of 100,000 rows
%%   with values of 1,000 bytes. 10 rows of a range match. `filter' gives
%%   the same result with `get_range/3' and the match spec in the client.
%%   The clients are on the node of the benchmark, or on the node of the
%%   StorageServer.</li>
%% <li>`mapped': `redwall:get_mapped_range/4' on 100 index rows of
%%   10,000, each with a second read of one record with a value of 1,000
%%   bytes. `join' gives the same result with `get_range/3' for the index
%%   rows and one `get_range/3' for each record. The clients are on the
%%   node of the benchmark, or on the node of the StorageServer.</li>
%% <li>The time without an acknowledged commit after the kill of one
%%   process: a LogServer, the process of the epoch and the
%%   ClusterController.</li>
%% </ul>
%%
%% The latency of an operation is the time of the whole call in the
%% client. The benchmark leaves out the operations of the first 500 ms of
%% each run. A latency of 4,096 us or more is rounded down to 100 us.
%%
%% == Limitations ==
%%
%% <ul>
%% <li>All nodes share the processors of one computer, and a message
%%   between two nodes has no network delay.</li>
%% <li>Every LogServer and the StorageServer keep their data in
%%   memory.</li>
%% <li>The clients of a run share 2 scheduler threads or the scheduler
%%   threads of the node of the benchmark, so many clients measure the
%%   node of the clients too.</li>
%% <li>A kill stops one process. The node of the process continues.</li>
%% </ul>
-module(redwall_bench).

-export([main/0, main/1, depth/1, conflicts/1, epoch/1]).
-export([run/4, client/5, watch/0, probe/3, scheduler_time/0, hold_scheduler_time/0]).

-define(KEYS, 1000000).
-define(WARMUP_US, 500000).
-define(BUCKETS, 14056).
-define(PROXY, {?MODULE, proxy}).
%% The registered name of the worker of each node.
-define(WORKER, redwall_bench_worker).

%% @doc Runs the benchmark with a run time of 3 seconds for each row.
main() ->
    main(#{}).

%% @doc Runs the benchmark. `seconds' is the run time of each row.
%% `clients' is the list of the numbers of clients.
main(Options) ->
    Ms = round(1000 * maps:get(seconds, Options, 3)),
    Counts = maps:get(clients, Options, [1, 4, 16, 64, 256]),
    Cluster = #{storage := Storage, storage_node := StorageNode} = start_cluster(#{}),
    try
        #{proxies := [Proxy]} = db_info(Cluster),
        Db = redwall:open(#{proxy => Proxy, storage => Storage, direct => false}),
        io:format("Erlang/OTP ~s, ~b scheduler threads on the node of the benchmark, ~b ms for each row~n~n", [
            erlang:system_info(otp_release), erlang:system_info(schedulers), Ms
        ]),
        ok = preload(Db),
        header(),
        Writes = [with_stats(Proxy, N, fun() -> row(write, N, run(write, Db, N, Ms)) end) || N <- Counts],
        [row(read_write, N, run(read_write, Db, N, Ms)) || N <- Counts],
        row(conflict, 64, run(conflict, Db, 64, Ms)),
        Versions = [with_stats(Proxy, N, fun() -> row(read_version, N, run(read_version, Db, N, Ms)) end) || N <- Counts],
        [row(read_after_write, N, run(read_after_write, Db, N, Ms)) || N <- [1, 16]],
        [row(read_by_message, N, run(read, Db, N, Ms)) || N <- [1, 16, 64]],
        Direct = redwall:open(#{proxy => Proxy, storage => Storage}),
        [row(read_direct, N, erpc:call(StorageNode, ?MODULE, run, [read, Direct, N, Ms], infinity)) || N <- [1, 2, 16]],
        ok = preload_select(Db),
        [row(select_by_message, N, run(select, Db, N, Ms)) || N <- [1, 16]],
        [row(filter_by_message, N, run(filter, Db, N, Ms)) || N <- [1, 16]],
        [row(select_direct, N, erpc:call(StorageNode, ?MODULE, run, [select, Direct, N, Ms], infinity)) || N <- [1, 2]],
        [row(filter_direct, N, erpc:call(StorageNode, ?MODULE, run, [filter, Direct, N, Ms], infinity)) || N <- [1, 2]],
        ok = preload_mapped(Db),
        [row(mapped_by_message, N, run(mapped, Db, N, Ms)) || N <- [1, 16]],
        [row(join_by_message, N, run(join, Db, N, Ms)) || N <- [1, 16]],
        [row(mapped_direct, N, erpc:call(StorageNode, ?MODULE, run, [mapped, Direct, N, Ms], infinity)) || N <- [1, 2]],
        [row(join_direct, N, erpc:call(StorageNode, ?MODULE, run, [join, Direct, N, Ms], infinity)) || N <- [1, 2]],
        breakdown(Writes, Versions),
        pauses(Cluster),
        io:format("~nThe default options of the ClusterController (`retry_ms` 500, `poll_ms` 1000):~n~n"),
        failures(Cluster)
    after
        stop_cluster(Cluster)
    end,
    %% A second cluster, whose ClusterController recruits 35 ms after a
    %% failure. FoundationDB waits 35 ms (`ATTEMPT_RECRUITMENT_DELAY').
    Fast = start_cluster(#{retry_ms => 35}),
    try
        io:format("~n`retry_ms` 35:~n~n"),
        failures(Fast)
    after
        stop_cluster(Fast)
    end.

%% @doc Measures `write' for several values of the option `batch_depth' of
%% the Proxy, with the Sequencer, the Resolver and the Proxy on one node
%% or on three nodes. Each value has a cluster of its own.
depth(Options) ->
    Ms = round(1000 * maps:get(seconds, Options, 3)),
    lists:foreach(
        fun(Depth) ->
            Cluster = #{storage := Storage} = start_cluster(#{proxy => #{batch_depth => Depth}}),
            try
                #{proxies := [Proxy]} = db_info(Cluster),
                Db = redwall:open(#{proxy => Proxy, storage => Storage, direct => false}),
                io:format("~n`batch_depth` ~b:~n~n", [Depth]),
                header(),
                Writes = [with_stats(Proxy, N, fun() -> row(write, N, run(write, Db, N, Ms)) end) || N <- [1, 16, 64, 256]],
                breakdown(Writes, [])
            after
                stop_cluster(Cluster)
            end
        end,
        maps:get(depths, Options, [1, 2, 4, 8])
    ).

%% @doc Measures `conflict' for several values of the option
%% `retry_delay_ms' of the client, with 16, 64 and 256 clients. An element
%% `{profile, Profile}' of `delays' selects a profile of the client.
conflicts(Options) ->
    Ms = round(1000 * maps:get(seconds, Options, 3)),
    Cluster = #{storage := Storage} = start_cluster(#{}),
    try
        #{proxies := [Proxy]} = db_info(Cluster),
        lists:foreach(
            fun(Delay) ->
                Db =
                    case Delay of
                        {profile, Profile} -> redwall:open(#{proxy => Proxy, storage => Storage, direct => false, profile => Profile});
                        _ -> redwall:open(#{proxy => Proxy, storage => Storage, direct => false, retry_delay_ms => Delay})
                    end,
                io:format("~n`retry_delay_ms` ~p:~n~n", [Delay]),
                Errors = counters:new(6, [write_concurrency]),
                ok = persistent_term:put({?MODULE, errors}, Errors),
                header(),
                Rows = [
                    begin
                        Before = [counters:get(Errors, I) || I <- lists:seq(1, 6)],
                        Stats = with_stats(Proxy, N, fun() -> row(conflict, N, run(conflict, Db, N, Ms)) end),
                        {Stats, [counters:get(Errors, I) - B || {I, B} <- lists:enumerate(Before)]}
                    end
                 || N <- maps:get(clients, Options, [16, 64, 256])
                ],
                io:format("~n| Clients | 1020 not committed | 1007 too old | 1009 future version | 1021 unknown result | 1037 process behind | Other |~n|---|---|---|---|---|---|---|~n"),
                [io:format("| ~b | ~b | ~b | ~b | ~b | ~b | ~b |~n", [N | Counts]) || {{N, _}, Counts} <- Rows],
                breakdown([Stats || {Stats, _} <- Rows], [])
            end,
            maps:get(delays, Options, [10, 2, 1, 0])
        )
    after
        stop_cluster(Cluster)
    end.

%% @doc Measures the load of the process of the epoch. The options are:
%%
%% <ul>
%% <li>`seconds': the run time of each row. The default is 2.</li>
%% <li>`rows': a list of `{Operation, Clients}'. The operations
%%   `write_10_keys' (a transaction that sets 10 keys) and `write_10_kb'
%%   (a transaction that sets one key to 10,000 bytes) are only in this
%%   function.</li>
%% <li>`clusters': the number of clusters that run at the same time, each
%%   with a process of the epoch of its own. The clients of a row are
%%   divided among the clusters. The default is 1.</li>
%% <li>`client_nodes': the number of further Erlang nodes that run the
%%   clients. The default is 0: the node of the benchmark runs them.</li>
%% <li>`proxy': further options of the process of the epoch.</li>
%% <li>`probe': `run' measures the run time of the process, `calls' also
%%   measures the time of each function, and `none' measures neither. The
%%   default is `run'.</li>
%% </ul>
%%
%% The columns of the table are:
%%
%% <ul>
%% <li>`Epoch busy': the part of the time for which a scheduler thread
%%   ran the process of the epoch, from the trace flag `running'. The
%%   time includes garbage collection. With 100 percent, the process
%%   limits the throughput.</li>
%% <li>`Epoch GC': the part of the time for garbage collection.</li>
%% <li>`Conflict check': the part of the time for the conflict check of
%%   the batches, from `redwall_epoch:info/1'. `Longest check' is the
%%   time of the longest check of one batch, and `Longest log wait' is the
%%   longest time from the end of a check to the last answer of a
%%   LogServer. The three columns include the warm-up.</li>
%% <li>`us per operation': the run time of the process for each
%%   operation. Its inverse is the throughput at 100 percent.</li>
%% <li>`Queue': the mean and the highest length of the message queue of
%%   the process, from a sample every 5 ms.</li>
%% <li>`Active schedulers': the number of scheduler threads of every node
%%   that ran, as a mean. Near the number of cores, the computer limits
%%   the throughput.</li>
%% </ul>
epoch(Options) ->
    Ms = round(1000 * maps:get(seconds, Options, 2)),
    Mode = maps:get(probe, Options, run),
    Default = [{write, N} || N <- [1, 16, 64, 256, 1024]] ++ [{Op, N} || Op <- [read_write, read_version], N <- [16, 64, 256]],
    Controller = #{proxy => maps:get(proxy, Options, #{})},
    Clusters = [start_cluster(Controller) || _ <- lists:seq(1, maps:get(clusters, Options, 1))],
    ClientPeers = [start_peer() || _ <- lists:seq(1, maps:get(client_nodes, Options, 0))],
    try
        Targets = [
            begin
                #{proxies := [Proxy]} = db_info(Cluster),
                Db = redwall:open(#{proxy => Proxy, storage => maps:get(storage, Cluster), direct => false}),
                ok = preload(Db),
                {Proxy, Db}
            end
         || Cluster <- Clusters
        ],
        Nodes = [node() | [Node || #{peers := Peers} <- [#{peers => ClientPeers} | Clusters], {_Peer, Node} <- Peers]],
        ClientNodes =
            case ClientPeers of
                [] -> [node()];
                _ -> [Node || {_Peer, Node} <- ClientPeers]
            end,
        Holders = [spawn_link(Node, ?MODULE, hold_scheduler_time, []) || Node <- Nodes],
        ok = timer:sleep(200),
        io:format("~n~b cluster(s), options of the process of the epoch ~0p, probe `~s`, ~b ms for each row:~n~n", [
            length(Clusters), maps:get(proxy, Options, #{}), Mode, Ms
        ]),
        io:format("| Operation | Clients | Operations per second | p50 (us) | p99 (us) | Epoch busy (%) | Epoch GC (%) | Conflict check (%) | Longest check (us) | Longest log wait (us) | us per operation | Queue mean | Queue max | Batch size | Active schedulers |~n"),
        io:format("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|~n"),
        [epoch_row(Op, N, Ms, Mode, Targets, Nodes, ClientNodes) || {Op, N} <- maps:get(rows, Options, Default)],
        [begin unlink(Holder), exit(Holder, kill) end || Holder <- Holders],
        ok
    after
        [stop_cluster(Cluster) || Cluster <- [#{peers => ClientPeers} | Clusters]]
    end.

epoch_row(Op, Clients, Ms, Mode, Targets, Nodes, ClientNodes) ->
    Share = Clients div (length(Targets) * length(ClientNodes)),
    [ok = redwall_epoch:reset_stats(Proxy) || {Proxy, _Db} <- Targets],
    Runs = [erpc:send_request(Node, ?MODULE, run, [Op, Db, Share, Ms]) || {_Proxy, Db} <- Targets, Node <- ClientNodes],
    %% The probe starts after the warm-up and ends before the clients do.
    ok = timer:sleep(?WARMUP_US div 1000),
    ProbeMs = Ms - ?WARMUP_US div 1000 - 100,
    Before = [scheduler_time(Node) || Node <- Nodes],
    Requests = [erpc:send_request(node(Proxy), ?MODULE, probe, [Proxy, ProbeMs, Mode]) || {Proxy, _Db} <- Targets],
    Probes = [erpc:receive_response(Request) || Request <- Requests],
    Active = lists:sum([active_schedulers(B, scheduler_time(Node)) || {B, Node} <- lists:zip(Before, Nodes)]),
    Results = [erpc:receive_response(Run) || Run <- Runs],
    Stats = [maps:get(stats, redwall_epoch:info(Proxy)) || {Proxy, _Db} <- Targets],
    Count = lists:sum([maps:get(count, Result) || Result <- Results]),
    PerSecond = Count * 1000000 / maps:get(us, hd(Results)),
    Latencies = merge_latencies([maps:get(latencies, Result) || Result <- Results]),
    Mean = fun(Key) -> lists:sum([maps:get(Key, Probe) || Probe <- Probes]) / length(Probes) end,
    Batches = lists:sum([maps:get(batches, Stat, 0) || Stat <- Stats]),
    Transactions = lists:sum([maps:get(transactions, Stat, 0) || Stat <- Stats]),
    io:format("| `~s` | ~b | ~b | ~b | ~b | ~.1f | ~.1f | ~.1f | ~b | ~b | ~.2f | ~.1f | ~b | ~.1f | ~.1f |~n", [
        Op,
        Clients,
        round(PerSecond),
        percentile(Latencies, Count, 0.5),
        percentile(Latencies, Count, 0.99),
        100 * Mean(busy),
        100 * Mean(gc),
        lists:sum([maps:get(resolve_us, Stat, 0) || Stat <- Stats]) / (10 * Ms * length(Stats)),
        lists:max([maps:get(resolve_max_us, Stat, 0) || Stat <- Stats]),
        lists:max([maps:get(push_max_us, Stat, 0) || Stat <- Stats]),
        1000000 * Mean(busy) * length(Probes) / max(1, PerSecond),
        float(Mean(queue_mean)),
        lists:max([maps:get(queue_max, Probe) || Probe <- Probes]),
        Transactions / max(1, Batches),
        Active
    ]),
    [print_calls(Calls) || #{calls := Calls = [_ | _]} <- Probes],
    ok.

merge_latencies(Lists) ->
    Merged = lists:foldl(
        fun({Us, Count}, Acc) -> maps:update_with(Us, fun(Sum) -> Sum + Count end, Count, Acc) end,
        #{},
        lists:append(Lists)
    ),
    lists:sort(maps:to_list(Merged)).

%% The functions with the most time of their own, in a part of the sum.
print_calls(Calls) ->
    Sum = lists:sum([Us || {Us, _Count, _MFA} <- Calls]),
    io:format("~n| Function | Calls | Own time (us) | Part of the traced time (%) |~n|---|---|---|---|~n"),
    [
        io:format("| `~s:~s/~b` | ~b | ~b | ~.1f |~n", [M, F, A, Count, Us, 100 * Us / max(1, Sum)])
     || {Us, Count, {M, F, A}} <- lists:sublist(lists:reverse(lists:sort(Calls)), 25)
    ],
    io:format("~n").

scheduler_time(Node) ->
    erpc:call(Node, ?MODULE, scheduler_time, []).

%% The mean number of active scheduler threads of a node between two
%% results of `scheduler_time/0'.
active_schedulers({Schedulers, Active0, Total0}, {Schedulers, Active1, Total1}) ->
    Schedulers * (Active1 - Active0) / (Total1 - Total0).

%% @private
%% The number of normal scheduler threads of this node, and the sums of
%% their active times and of their total times. The unit of the times is
%% not defined, so only a quotient of two times has a meaning.
scheduler_time() ->
    Schedulers = erlang:system_info(schedulers),
    Times = [{Active, Total} || {Id, Active, Total} <- erlang:statistics(scheduler_wall_time), Id =< Schedulers],
    {Actives, Totals} = lists:unzip(Times),
    {Schedulers, lists:sum(Actives), lists:sum(Totals)}.

%% @private
%% The flag `scheduler_wall_time' is set while the process that set it
%% runs.
hold_scheduler_time() ->
    _ = erlang:system_flag(scheduler_wall_time, true),
    receive
        stop -> ok
    end.

%% @private
%% Measures the process `Pid' of this node for `Ms' milliseconds.
probe(Pid, Ms, Mode) ->
    Tracer = spawn_link(fun() -> tracer(#{busy => 0, gc => 0}) end),
    Session = trace:session_create(?MODULE, Tracer, []),
    Start = erlang:monotonic_time(nanosecond),
    _ = Mode =/= none andalso trace:process(Session, Pid, true, [running, garbage_collection, monotonic_timestamp]),
    Functions = traced_functions(Mode),
    [trace:function(Session, MFA, true, [call_time]) || MFA <- Functions],
    _ = Mode =:= calls andalso trace:process(Session, Pid, true, [call, silent]),
    Queue = sample_queue(Pid, Start + Ms * 1000000, []),
    _ = Mode =/= none andalso trace:process(Session, Pid, false, [running, garbage_collection]),
    End = erlang:monotonic_time(nanosecond),
    Calls = lists:append([call_time(Session, MFA) || MFA <- Functions]),
    Delivered = trace:delivered(Session, Pid),
    receive
        {trace_delivered, Pid, Delivered} -> ok
    end,
    Tracer ! {report, self()},
    #{busy := Busy, gc := Gc} =
        receive
            {report, Tracer, Sums} -> Sums
        end,
    true = trace:session_destroy(Session),
    #{
        busy => Busy / (End - Start),
        gc => Gc / (End - Start),
        queue_mean => lists:sum(Queue) / length(Queue),
        queue_max => lists:max(Queue),
        calls => Calls
    }.

sample_queue(Pid, End, Lengths) ->
    {message_queue_len, Length} = erlang:process_info(Pid, message_queue_len),
    case erlang:monotonic_time(nanosecond) >= End of
        true ->
            [Length | Lengths];
        false ->
            ok = timer:sleep(5),
            sample_queue(Pid, End, [Length | Lengths])
    end.

traced_functions(calls) ->
    Modules = [redwall_epoch, redwall_resolver, redwall_sequencer, redwall_log, gen_server],
    [{M, F, A} || M <- Modules, {F, A} <- M:module_info(functions), F =/= module_info];
traced_functions(_Mode) ->
    [].

call_time(Session, MFA) ->
    case trace:info(Session, MFA, call_time) of
        {call_time, Times} when is_list(Times) ->
            [{S * 1000000 + Us, Count, MFA} || {_Pid, Count, S, Us} <- Times, Count > 0];
        _ ->
            []
    end.

%% Adds the times between `in' and `out', and between the start and the
%% end of a garbage collection.
tracer(Sums) ->
    receive
        {trace_ts, _Pid, in, _MFA, Time} -> tracer(Sums#{in => Time});
        {trace_ts, _Pid, out, _MFA, Time} -> tracer(add_time(busy, in, Time, Sums));
        {trace_ts, _Pid, Start, _Info, Time} when Start =:= gc_minor_start; Start =:= gc_major_start -> tracer(Sums#{gc_in => Time});
        {trace_ts, _Pid, End, _Info, Time} when End =:= gc_minor_end; End =:= gc_major_end -> tracer(add_time(gc, gc_in, Time, Sums));
        {report, From} -> From ! {report, self(), Sums};
        _ -> tracer(Sums)
    end.

add_time(Key, From, Time, Sums) ->
    case maps:take(From, Sums) of
        {Start, Rest = #{Key := Sum}} -> Rest#{Key := Sum + Time - Start};
        error -> Sums
    end.

%% ---------------------------------------------------------------------------
%% Runs
%% ---------------------------------------------------------------------------

%% @private
%% Runs `Clients' clients for `Ms' milliseconds on this node. The result
%% has the number of operations after the warm-up, the time of that part
%% in microseconds, the sorted latencies in microseconds, and the number of
%% attempts.
run(Op, Db, Clients, Ms) ->
    %% The clients count each latency in a shared array of counters. A
    %% list of the latencies would grow the heap of each client, and the
    %% garbage collections of the clients would be part of the result.
    Histogram = counters:new(?BUCKETS, [write_concurrency]),
    Start = erlang:monotonic_time(microsecond),
    End = Start + Ms * 1000,
    Pids = [spawn_link(?MODULE, client, [self(), Op, {Db, Histogram}, Start + ?WARMUP_US, End]) || _ <- lists:seq(1, Clients)],
    Attempts = lists:sum([
        receive
            {Pid, Result} -> Result
        end
     || Pid <- Pids
    ]),
    Latencies = [{value(Bucket), Count} || Bucket <- lists:seq(1, ?BUCKETS), Count <- [counters:get(Histogram, Bucket)], Count > 0],
    #{
        count => lists:sum([Count || {_Us, Count} <- Latencies]),
        us => Ms * 1000 - ?WARMUP_US,
        latencies => Latencies,
        attempts => Attempts
    }.

%% The bucket of a latency: one bucket for each microsecond below 4,096 us,
%% and one bucket for each 100 us from there to 1 s.
bucket(Us) when Us < 4096 -> max(0, Us) + 1;
bucket(Us) -> min(?BUCKETS, 4097 + (Us - 4096) div 100).

value(Bucket) when Bucket =< 4096 -> Bucket - 1;
value(Bucket) -> 4096 + (Bucket - 4097) * 100.

%% @private
client(Parent, Op, {Db, Histogram}, Measure, End) ->
    Context =
        case Op of
            read ->
                %% One read version for every read of the client.
                Tx = redwall:create_transaction(Db),
                _ = redwall:wait(redwall:get_read_version(Tx)),
                Tx;
            Scan when Scan =:= select; Scan =:= filter ->
                %% One read version for every scan of the client. A
                %% snapshot keeps no read conflict range.
                Tx = redwall:create_transaction(Db),
                _ = redwall:wait(redwall:get_read_version(Tx)),
                redwall:snapshot(Tx);
            Join when Join =:= mapped; Join =:= join ->
                %% One read version for every read of the client. Each
                %% operation has a transaction of its own, because a
                %% mapped range read is not allowed in a snapshot, and
                %% adds read conflict ranges to its transaction.
                {Db, redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get_read_version(Tx)) end)};
            _ ->
                Db
        end,
    Parent ! {self(), loop(Op, Context, Measure, End, Histogram, 0)}.

loop(Op, Context, Measure, End, Histogram, Attempts) ->
    T0 = erlang:monotonic_time(microsecond),
    case T0 >= End of
        true ->
            Attempts;
        false ->
            {Us, Tried} =
                case op(Op, Context) of
                    {time, Time} -> {Time, 1};
                    Count -> {erlang:monotonic_time(microsecond) - T0, Count}
                end,
            case T0 >= Measure of
                true ->
                    ok = counters:add(Histogram, bucket(Us), 1),
                    loop(Op, Context, Measure, End, Histogram, Attempts + Tried);
                false ->
                    loop(Op, Context, Measure, End, Histogram, Attempts)
            end
    end.

%% One operation. The result is the number of attempts.
op(write, Db) ->
    Key = rand:uniform(?KEYS),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, Key, value()) end),
    1;
op(write_10_keys, Db) ->
    ok = redwall:transactional(Db, fun(Tx) ->
        lists:foreach(fun(_) -> ok = redwall:set(Tx, rand:uniform(?KEYS), value()) end, lists:seq(1, 10))
    end),
    1;
op(write_10_kb, Db) ->
    Key = rand:uniform(?KEYS),
    ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, Key, <<0:80000>>) end),
    1;
op(read_write, Db) ->
    read_write(Db, ?KEYS);
op(conflict, Db) ->
    read_write(Db, 100);
op(read_version, {redwall_database, #{proxy := Proxy}}) ->
    {ok, _Version} = redwall_epoch:read_version(Proxy),
    1;
op(read_after_write, Db) ->
    %% The loop measures this whole operation. The row of the table has
    %% the time of the read only, which `read_after_write/1' returns.
    read_after_write(Db);
op(select, Snapshot) ->
    {Begin, End} = scan_range(),
    10 = length(redwall:select(Snapshot, Begin, End, scan_spec())),
    1;
op(filter, Snapshot) ->
    %% The same result without `select/4': the client reads the range and
    %% runs the match spec itself.
    {Begin, End} = scan_range(),
    10 = length(ets:match_spec_run(redwall:get_range(Snapshot, Begin, End), ets:match_spec_compile(scan_spec()))),
    1;
op(Join, {Db, Version}) when Join =:= mapped; Join =:= join ->
    Tx = {redwall_transaction, Table} = redwall:create_transaction(Db),
    ok = redwall:set_read_version(Tx, Version),
    {Begin, End} = redwall_mapper:range(range, redwall_tuple:pack({<<"b">>, <<"index">>, rand:uniform(100)})),
    Rows =
        case Join of
            mapped ->
                redwall:get_mapped_range(Tx, Begin, End, {<<"b">>, <<"record">>, <<"{K[3]}">>, <<"{...}">>});
            join ->
                %% The same result without `get_mapped_range/4': the
                %% client reads the index rows, and then each record.
                [
                    begin
                        {_, _, _, Id} = redwall_tuple:unpack(Key),
                        Range = {From, To} = redwall_mapper:range(range, redwall_tuple:pack({<<"b">>, <<"record">>, Id})),
                        {Row, Range, redwall:get_range(Tx, From, To)}
                    end
                 || Row = {Key, _Value} <- redwall:get_range(Tx, Begin, End)
                ]
        end,
    100 = length(Rows),
    [{_Index, _Range, [{_Key, <<_:1000/binary, _/binary>>}]} | _] = Rows,
    true = ets:delete(Table),
    1;
op(read, Tx) ->
    _ = redwall:wait(redwall:get(Tx, rand:uniform(10000))),
    1.

read_write(Db, Keys) ->
    Read = rand:uniform(Keys),
    Write = rand:uniform(Keys),
    Tx = redwall:create_transaction(Db),
    attempt(Tx, Read, Write, 1).

%% One attempt of the transaction, as `redwall:transactional/2' runs it.
%% The function counts the error code of a failed attempt, for
%% `conflicts/1'.
attempt(Tx, Read, Write, Attempt) ->
    try
        _ = redwall:wait(redwall:get(Tx, Read)),
        ok = redwall:set(Tx, Write, value()),
        ok = redwall:wait(redwall:commit(Tx)),
        {redwall_transaction, Table} = Tx,
        true = ets:delete(Table),
        Attempt
    catch
        error:{redwall_error, Code} ->
            _ =
                case persistent_term:get({?MODULE, errors}, undefined) of
                    undefined -> ok;
                    Errors -> counters:add(Errors, error_index(Code), 1)
                end,
            ok = redwall:wait(redwall:on_error(Tx, Code)),
            attempt(Tx, Read, Write, Attempt + 1)
    end.

error_index(1020) -> 1;
error_index(1007) -> 2;
error_index(1009) -> 3;
error_index(1021) -> 4;
error_index(1037) -> 5;
error_index(_Code) -> 6.

%% Commits a write, and reads the key at the commit version. The read
%% returns when the StorageServer has applied the record. The result is
%% the time of the read in microseconds, as `{time, Us}'.
read_after_write(Db) ->
    Key = rand:uniform(?KEYS),
    Tx = redwall:create_transaction(Db),
    ok = redwall:set(Tx, Key, value()),
    ok = redwall:wait(redwall:commit(Tx)),
    Version = redwall:get_committed_version(Tx),
    Read = redwall:create_transaction(Db),
    ok = redwall:set_read_version(Read, Version),
    T0 = erlang:monotonic_time(microsecond),
    _ = redwall:wait(redwall:get(Read, Key)),
    {time, erlang:monotonic_time(microsecond) - T0}.

%% A value of 100 bytes.
value() ->
    <<0:800>>.

%% Writes the keys 1 to 10,000, which the reads use.
preload(Db) ->
    lists:foreach(
        fun(First) ->
            ok = redwall:transactional(Db, fun(Tx) ->
                lists:foreach(fun(Key) -> ok = redwall:set(Tx, Key, value()) end, lists:seq(First, First + 99))
            end)
        end,
        lists:seq(1, 10000, 100)
    ),
    %% The StorageServer has applied the last record when a read at a new
    %% read version returns.
    _ = redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, 10000)) end),
    ok.

%% A range of 1,000 of the 100,000 rows for `select' and `filter'.
scan_range() ->
    First = 1 + 1000 * (rand:uniform(100) - 1),
    {{scan, First}, {scan, First + 1000}}.

%% The number of each row with the status `active', which 1 row in 100
%% has.
scan_spec() ->
    [{{{scan, '$1'}, #{status => active}}, [], ['$1']}].

%% Writes 10,000 index rows and 10,000 records for `mapped' and `join'.
%% The key of an index row is `{<<"b">>, <<"index">>, Group, Id}', with
%% 100 groups of 100 rows. The key of a record is
%% `{<<"b">>, <<"record">>, Id}', and its value is a tuple with a byte
%% string of 1,000 bytes.
preload_mapped(Db) ->
    Value = redwall_tuple:pack({binary:copy(<<1>>, 1000)}),
    lists:foreach(
        fun(Group) ->
            ok = redwall:transactional(Db, fun(Tx) ->
                lists:foreach(
                    fun(N) ->
                        Id = Group * 1000 + N,
                        ok = redwall:set(Tx, redwall_tuple:pack({<<"b">>, <<"index">>, Group, Id}), <<>>),
                        ok = redwall:set(Tx, redwall_tuple:pack({<<"b">>, <<"record">>, Id}), Value)
                    end,
                    lists:seq(1, 100)
                )
            end)
        end,
        lists:seq(1, 100)
    ).

%% Writes 100,000 rows with a value of 1,000 bytes for `select' and
%% `filter'.
preload_select(Db) ->
    Blob = binary:copy(<<0>>, 1000),
    lists:foreach(
        fun(First) ->
            ok = redwall:transactional(Db, fun(Tx) ->
                lists:foreach(
                    fun(I) ->
                        Status =
                            case I rem 100 of
                                0 -> active;
                                _ -> idle
                            end,
                        ok = redwall:set(Tx, {scan, I}, #{status => Status, blob => Blob})
                    end,
                    lists:seq(First, First + 499)
                )
            end)
        end,
        lists:seq(1, 100000, 500)
    ),
    _ = redwall:transactional(Db, fun(Tx) -> redwall:wait(redwall:get(Tx, {scan, 100000})) end),
    ok.

header() ->
    io:format("| Operation | Clients | Operations per second | p50 (us) | p99 (us) | p99.9 (us) | Attempts per operation |~n"),
    io:format("|---|---|---|---|---|---|---|~n").

row(Label, Clients, #{count := Count, us := Us, latencies := Latencies, attempts := Attempts}) ->
    io:format("| `~s` | ~b | ~b | ~b | ~b | ~b | ~.2f |~n", [
        Label,
        Clients,
        round(Count * 1000000 / Us),
        percentile(Latencies, Count, 0.5),
        percentile(Latencies, Count, 0.99),
        percentile(Latencies, Count, 0.999),
        Attempts / max(1, Count)
    ]).

%% Runs `Fun', and returns the number of clients with the sums that the
%% Proxy added in that time (`redwall_epoch:info/1').
with_stats(Proxy, Clients, Fun) ->
    ok = redwall_epoch:reset_stats(Proxy),
    _ = Fun(),
    #{stats := Stats} = redwall_epoch:info(Proxy),
    {Clients, Stats}.

%% Prints the times of the steps of a batch in the Proxy, and the
%% confirmations for read versions.
breakdown(Writes, Versions) ->
    io:format("~nThe steps of a `write` batch in the Proxy, as the mean time of a batch:~n~n"),
    io:format("| Clients | Transactions per batch | Wait for the close (us) | Conflict check (us) | LogServers (us) |~n"),
    io:format("|---|---|---|---|---|~n"),
    lists:foreach(
        fun({Clients, Stats = #{batches := Batches, transactions := Transactions}}) ->
            Mean = fun(Key) -> round(maps:get(Key, Stats, 0) / max(1, Batches)) end,
            io:format("| ~b | ~.1f | ~b | ~b | ~b |~n", [Clients, Transactions / max(1, Batches), Mean(wait_us), Mean(resolve_us), Mean(push_us)])
        end,
        Writes
    ),
    io:format("~nThe longest single time of each step:~n~n"),
    io:format("| Clients | Wait for the close (us) | Conflict check (us) | LogServers (us) |~n"),
    io:format("|---|---|---|---|~n"),
    lists:foreach(
        fun({Clients, Stats}) ->
            io:format("| ~b | ~b | ~b | ~b |~n", [Clients | [maps:get(Key, Stats, 0) || Key <- [wait_max_us, resolve_max_us, push_max_us]]])
        end,
        Writes
    ),
    io:format("~nThe confirmations of the Proxy for `read_version`:~n~n"),
    io:format("| Clients | Requests per confirmation | Time of a confirmation (us) |~n"),
    io:format("|---|---|---|~n"),
    lists:foreach(
        fun({Clients, Stats}) ->
            Rounds = max(1, maps:get(read_rounds, Stats, 0)),
            io:format("| ~b | ~.1f | ~b |~n", [Clients, maps:get(read_versions, Stats, 0) / Rounds, round(maps:get(read_us, Stats, 0) / Rounds)])
        end,
        Versions
    ).

%% `Latencies' has `{Us, Count}' in the order of `Us'.
percentile(_Latencies, 0, _P) ->
    0;
percentile(Latencies, Count, P) ->
    rank(Latencies, max(1, min(Count, round(P * Count + 0.5)))).

rank([{Us, Count} | _], Rank) when Rank =< Count -> Us;
rank([{_Us, Count} | Rest], Rank) -> rank(Rest, Rank - Count).

%% ---------------------------------------------------------------------------
%% Pauses
%% ---------------------------------------------------------------------------

%% @private
%% A process that receives a message of the VM for each garbage
%% collection of 2 ms or more, and for each time of 2 ms or more for which
%% a process ran without a pause (`erlang:system_monitor/2').
watch() ->
    _ = erlang:system_monitor(self(), [{long_gc, 2}, {long_schedule, 2}]),
    watch(#{}).

watch(Seen) ->
    receive
        {monitor, Pid, Kind, Info} when is_pid(Pid) ->
            Ms = proplists:get_value(timeout, Info, 0),
            Key = {Kind, label(Pid)},
            {Count, Max, Sum} = maps:get(Key, Seen, {0, 0, 0}),
            watch(Seen#{Key => {Count + 1, max(Max, Ms), Sum + Ms}});
        {report, From} ->
            From ! {pauses, self(), Seen},
            watch(#{});
        _ ->
            watch(Seen)
    end.

%% The callback module of a `gen_server', or the first function of another
%% process.
label(Pid) ->
    case erlang:process_info(Pid, [dictionary, initial_call]) of
        [{dictionary, Dictionary}, {initial_call, Call}] ->
            case proplists:get_value('$initial_call', Dictionary) of
                {Module, _Function, _Arity} -> Module;
                undefined -> element(1, Call)
            end;
        undefined ->
            stopped
    end.

%% Prints the pauses that the watchers have seen since the start of the
%% cluster.
pauses(#{watchers := Watchers}) ->
    Seen = lists:append([
        begin
            Watcher ! {report, self()},
            receive
                {pauses, Watcher, Map} -> [{node(Watcher) =:= node(), Key, Value} || {Key, Value} <- maps:to_list(Map)]
            after 5000 -> []
            end
        end
     || Watcher <- Watchers
    ]),
    io:format("~nGarbage collections and uninterrupted runs of a process of 2 ms or more, since the start of the cluster:~n~n"),
    io:format("| Kind | Process | Count | Longest (ms) | Sum (ms) |~n|---|---|---|---|---|~n"),
    Merged = lists:foldl(
        fun({Local, {Kind, Label}, {Count, Max, Sum}}, Acc) ->
            Name =
                case Local of
                    true -> {Kind, {client_node, Label}};
                    false -> {Kind, Label}
                end,
            {C0, M0, S0} = maps:get(Name, Acc, {0, 0, 0}),
            Acc#{Name => {C0 + Count, max(M0, Max), S0 + Sum}}
        end,
        #{},
        Seen
    ),
    lists:foreach(
        fun({{Kind, Label}, {Count, Max, Sum}}) -> io:format("| ~s | `~0p` | ~b | ~b | ~b |~n", [Kind, Label, Count, Max, Sum]) end,
        lists:reverse(lists:keysort(2, [{K, V} || {K, V = {_, _, _}} <- maps:to_list(Merged)]))
    ).

%% ---------------------------------------------------------------------------
%% Failures
%% ---------------------------------------------------------------------------

%% Kills one process of each kind, with 8 clients that write. Each client
%% reads the Proxy before each transaction from a value that this
%% function keeps current.
failures(Cluster = #{storage := Storage, coordinators := Ids}) ->
    ok = publish(Cluster),
    Refresher = spawn_link(fun() -> refresh(Cluster) end),
    Db = redwall:open(#{proxy => fun() -> persistent_term:get(?PROXY) end, storage => Storage}),
    Collector = self(),
    Writers = [spawn_link(fun() -> writer(Collector, Db) end) || _ <- lists:seq(1, 8)],
    io:format("| Killed process | Time without an acknowledged commit (ms) | Epoch before | Epoch after |~n"),
    io:format("|---|---|---|---|~n"),
    lists:foreach(
        fun(Kind) ->
            ok = timer:sleep(2000),
            #{epoch := Epoch} = Info = db_info(Cluster),
            Pid = victim(Kind, Info, Cluster, Ids),
            _ = drain(),
            Killed = erlang:monotonic_time(microsecond),
            true = exit(Pid, kill),
            After = await_epoch(Cluster, Epoch, 300),
            ok = timer:sleep(1000),
            Acks = lists:sort([T || T <- drain(), T > Killed]),
            Gap =
                case Acks of
                    [] -> infinity;
                    _ -> lists:max([B - A || {A, B} <- lists:zip([Killed | lists:droplast(Acks)], Acks)])
                end,
            io:format("| ~s | ~p | ~p | ~p |~n", [Kind, ms(Gap), Epoch, After])
        end,
        [log, proxy, cluster_controller]
    ),
    [unlink(Pid) || Pid <- [Refresher | Writers]],
    [exit(Pid, kill) || Pid <- [Refresher | Writers]],
    ok.

ms(infinity) -> infinity;
ms(Us) -> round(Us / 1000).

victim(log, _Info, _Cluster, Ids) ->
    %% The coordinated state has the process of each LogServer.
    {ok, #{current := #{logs := [{_Id, Pid} | _]}}} = redwall_cstate:read(Ids),
    Pid;
victim(proxy, #{proxies := [Proxy]}, _Cluster, _Ids) ->
    Proxy;
victim(cluster_controller, _Info, _Cluster, Ids) ->
    {ok, #{controller := {_Term, Controller}}} = redwall_cstate:read(Ids),
    Controller.

%% Waits until the workers have an epoch above `Epoch' with a Proxy, for
%% at most `Tries' times 100 ms.
await_epoch(_Cluster, _Epoch, 0) ->
    timeout;
await_epoch(Cluster, Epoch, Tries) ->
    case db_info(Cluster) of
        #{epoch := New, proxies := [_]} when is_integer(New), New > Epoch ->
            New;
        _ ->
            ok = timer:sleep(100),
            await_epoch(Cluster, Epoch, Tries - 1)
    end.

writer(Collector, Db) ->
    try
        ok = redwall:transactional(Db, fun(Tx) -> redwall:set(Tx, rand:uniform(?KEYS), value()) end),
        Collector ! {ack, erlang:monotonic_time(microsecond)}
    catch
        _:_ -> timer:sleep(5)
    end,
    writer(Collector, Db).

drain() ->
    receive
        {ack, T} -> [T | drain()]
    after 0 -> []
    end.

refresh(Cluster) ->
    ok = timer:sleep(10),
    ok = publish(Cluster),
    refresh(Cluster).

%% Stores the Proxy of the current epoch, or `undefined'.
publish(Cluster) ->
    Proxy =
        case db_info(Cluster) of
            #{proxies := [Pid]} -> Pid;
            _ -> undefined
        end,
    case persistent_term:get(?PROXY, none) of
        Proxy -> ok;
        _ -> persistent_term:put(?PROXY, Proxy)
    end.

%% ---------------------------------------------------------------------------
%% Cluster
%% ---------------------------------------------------------------------------

%% Starts the cluster. `Controller' has further options of the candidates
%% for the ClusterController.
start_cluster(Controller) ->
    _ = os:cmd("epmd -daemon"),
    _ = net_kernel:start(list_to_atom("redwall_bench_" ++ os:getpid()), #{name_domain => shortnames}),
    {ok, _} = application:ensure_all_started(redwall_peace),
    Tag = erlang:unique_integer([positive]),
    Ids = [{list_to_atom(lists:concat([redwall_bench_c, Tag, "_", N])), node()} || N <- [1, 2, 3]],
    {ok, Ids, []} = peace:start_cluster(Ids, redwall_peace:machine(), #{storage => {peace_storage_mem, #{}}}),
    Servers = redwall_peace:coordinators(Ids),
    ok = await(fun() -> element(1, redwall_cstate:read(Servers, 1000)) =:= ok end, 100),
    Peers = [start_peer() || _ <- lists:seq(1, 7)],
    Nodes = [Node || {_Peer, Node} <- Peers],
    {LogNodes, Rest} = lists:split(3, Nodes),
    {StatelessNodes, [StorageNode]} = lists:split(3, Rest),
    [{ok, _} = erpc:call(Node, redwall_worker, start, [#{name => ?WORKER, coordinators => Servers, class => log}]) || Node <- LogNodes],
    [{ok, _} = erpc:call(Node, redwall_worker, start, [#{name => ?WORKER, coordinators => Servers, class => stateless}]) || Node <- StatelessNodes],
    [
        {ok, _} = erpc:call(Node, redwall_cluster_controller, start, [Controller#{coordinators => Servers, min_workers => 6}])
     || Node <- lists:sublist(StatelessNodes, 2)
    ],
    {ok, Storage} = erpc:call(StorageNode, redwall_storage, start, [#{coordinators => Servers}]),
    %% The StorageServer has no worker. The process of the epoch measures the
    %% lag of the StorageServers of the coordinated state.
    ok = redwall_cstate:storage(Servers, StorageNode, Storage, 5000),
    Watchers = [erpc:call(Node, erlang, spawn, [?MODULE, watch, []]) || Node <- [node() | Nodes]],
    Cluster = #{
        watchers => Watchers,
        coordinators => Servers,
        peers => Peers,
        log_nodes => LogNodes,
        stateless_nodes => StatelessNodes,
        storage_node => StorageNode,
        storage => Storage
    },
    ok = await(fun() -> is_map_key(proxies, db_info(Cluster)) andalso maps:get(proxies, db_info(Cluster)) =/= [] end, 300),
    Cluster.

start_peer() ->
    Args = [
        "-setcookie",
        atom_to_list(erlang:get_cookie()),
        "+S",
        "2:2",
        "+sbwt",
        "none",
        "+sbwtdcpu",
        "none",
        "+sbwtdio",
        "none",
        "-pa"
        | [Path || Path <- code:get_path(), filelib:is_dir(Path)]
    ],
    {ok, Peer, Node} = peer:start_link(#{name => peer:random_name(), connection => standard_io, args => Args}),
    true = net_kernel:connect_node(Node),
    {ok, _} = erpc:call(Node, application, ensure_all_started, [redwall]),
    {Peer, Node}.

stop_cluster(#{peers := Peers}) ->
    [catch peer:stop(Peer) || {Peer, _Node} <- Peers],
    ok.

%% The information about the database of the first worker that answers, or
%% an empty map.
db_info(#{stateless_nodes := Stateless, log_nodes := Logs}) ->
    db_info_of(Stateless ++ Logs).

db_info_of([]) ->
    #{};
db_info_of([Node | Nodes]) ->
    try erpc:call(Node, redwall_worker, db_info, [?WORKER], 1000) of
        Info when is_map(Info) -> Info;
        _ -> db_info_of(Nodes)
    catch
        _:_ -> db_info_of(Nodes)
    end.

await(_Fun, 0) ->
    error(timeout);
await(Fun, Tries) ->
    case Fun() of
        true ->
            ok;
        false ->
            ok = timer:sleep(100),
            await(Fun, Tries - 1)
    end.
