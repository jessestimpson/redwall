%% The state of a StorageServer. `redwall_storage' and
%% `redwall_storage_watches', which holds the watches, share this record. No
%% other module includes this file. The section names in the comments refer
%% to the documentation of `redwall_storage'.

%% The first time until an early read of the coordinated state. The time
%% doubles with each such read, up to `poll_ms'.
-define(REFRESH_MS, 10).

%% A watch that waits for a version of the StorageServer. `from' is the
%% caller of `redwall_storage:watch_value/5', or the process and the tag of
%% `redwall_storage:watch_request/4'. `timer' is `undefined' with
%% `watch_timeout_ms => infinity'.
-record(watch, {
    ref :: reference(),
    key :: term(),
    value :: redwall_storage:watched(),
    version :: redwall_storage:version(),
    from :: gen_server:from() | {watch_request, pid(), reference()},
    timer :: reference() | undefined
}).

-record(state, {
    coordinators :: redwall_cstate:servers(),
    poll_ms :: pos_integer(),
    cstate_timeout_ms :: timeout(),
    rollback :: boolean(),
    window :: pos_integer() | infinity,
    check_window :: boolean(),
    clear :: boolean(),
    wait :: boolean(),
    copy_rows :: boolean(),
    %% `false' with the planted defect `rows_first => false'.
    rows_first = true :: boolean(),
    %% The LSN of the last record that the StorageServer has applied.
    version = 0 :: redwall_storage:version(),
    %% The oldest version that a read can have.
    oldest = 0 :: redwall_storage:version(),
    %% The highest Known Committed Version that a LogServer has sent.
    kcv = 0 :: redwall_storage:version(),
    %% The module of the storage engine, and its store. See "Storage
    %% engine".
    engine :: module(),
    store :: redwall_storage_engine:store(),
    %% The part of the store for a process other than the StorageServer:
    %% a direct read, a page of a copy, and the simulation.
    view :: redwall_storage_engine:store(),
    %% The version and the oldest version for direct reads.
    published :: atomics:atomics_ref(),
    %% The log systems of all epochs, from the last read of the coordinated
    %% state, in the order of the epochs.
    systems = [] :: [map()],
    %% The log system that the StorageServer reads, with `end_version' if
    %% the epoch has ended.
    system :: map() | undefined,
    %% LSN -> {PreviousLSN, Body}: the records above the version that the
    %% StorageServer has received and not applied.
    buffer :: gb_trees:tree(
        redwall_storage:version(), {redwall_storage:version(), redwall_log:body()}
    ),
    %% The requests to LogServers without an answer. The label of a
    %% request is `{Epoch, Log, Number}'.
    requests :: gen_server:request_id_collection(),
    %% Log -> the number of the last request to the LogServer.
    sent = #{} :: #{redwall_log:id() => pos_integer()},
    %% Log -> the highest LSN that the LogServer has sent.
    cursors = #{} :: #{redwall_log:id() => redwall_storage:version()},
    %% The LogServers of the epoch that have answered that they are
    %% stopped.
    stopped = [] :: [redwall_log:id()],
    %% The LogServers of the epoch whose last request has failed.
    failed = [] :: [redwall_log:id()],
    %% The reads that wait for a version: the caller, the query and the
    %% read version of each.
    waiting = [] :: [{gen_server:from(), redwall_storage:query(), redwall_storage:version()}],
    %% The watches. See "Watches". `watches' is the ETS table of the
    %% watches whose value did not differ at the last read of the key, with
    %% the rows `{{Key, Reference}, Value, Version, From, Timer}'.
    %% `watching' is the number of its rows. `watch_waiting' has the
    %% watches that wait for a version of the StorageServer, with the last
    %% request first.
    watches :: ets:tid(),
    watching = 0 :: non_neg_integer(),
    watch_waiting = [] :: [#watch{}],
    watch_timeout_ms :: pos_integer() | infinity,
    max_watches :: non_neg_integer(),
    watch_trigger :: boolean(),
    committed_at_epoch_end :: boolean(),
    follow_at_pev :: boolean(),
    %% The number of answers `{ok, Version}' and of answers `timed_out' to
    %% a watch.
    watches_fired = 0 :: non_neg_integer(),
    watches_timed_out = 0 :: non_neg_integer(),
    %% The number of rollbacks.
    rollbacks = 0 :: non_neg_integer(),
    %% The peers, or a function that returns them.
    peers = [] ::
        [gen_server:server_ref()] | fun(() -> [gen_server:server_ref()] | undefined),
    worker :: atom(),
    %% The copy in progress. See "Copy from another StorageServer". `probe'
    %% is the state before a peer has answered. `reprobe' is `probe' for a
    %% StorageServer that has made no progress in an ended epoch.
    %% `{probing, Monitor, Probe}' is the state while a temporary process
    %% asks the peers. The map has the peer, the reference and the version
    %% of the copy, and the key after which the next page starts.
    copy ::
        undefined
        | probe
        | reprobe
        | {probing, reference(), probe | reprobe}
        | #{
            peer := gen_server:server_ref(),
            ref := reference(),
            version := redwall_storage:version(),
            next := first | {after_key, term()}
        },
    copies = 0 :: non_neg_integer(),
    %% The number of answers `popped' of a LogServer with a popped version
    %% above the version of the StorageServer.
    popped = 0 :: non_neg_integer(),
    %% The generation of the coordinated state at the last read, and the
    %% number of times that the StorageServer has removed its data after
    %% a reset of the database.
    generation :: non_neg_integer() | undefined,
    resets = 0 :: non_neg_integer(),
    %% Whether the timer of `poll' runs, the version at the last tenth
    %% interval, and the version at the last interval.
    polling = false :: boolean(),
    checked = -1 :: integer(),
    polled = -1 :: integer(),
    %% The copies that other StorageServers read from this one: the
    %% version and the timer of each.
    pins = #{} :: #{reference() => {redwall_storage:version(), reference()}},
    %% The number of intervals of `poll_ms' since the start.
    ticks = 0 :: non_neg_integer(),
    %% The timer of the next early read of the coordinated state, and the
    %% time until it.
    refresh_timer :: reference() | undefined,
    refresh_ms = ?REFRESH_MS :: pos_integer()
}).
