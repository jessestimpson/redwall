%% The state of a StorageServer. `redwall_storage',
%% `redwall_storage_log' and `redwall_storage_watches' share this record. No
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
    %% The highest Known Committed Version that the StorageServer has
    %% received. No recovery discards a record at or below it.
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
    %% The epochs of the StorageServer. See "Epoch of a member" in
    %% `redwall_storage_log'.
    epoch :: redwall_cstate:epoch() | undefined,
    joined :: redwall_cstate:epoch() | undefined,
    promised = 0 :: non_neg_integer(),
    %% The epoch that the StorageServer has joined while the epoch runs, until
    %% the coordinated state has the StorageServer as a member. See "Join of
    %% a running epoch" in `redwall_storage_log'.
    adding :: redwall_cstate:epoch() | undefined,
    %% The log: the last records that the StorageServer has applied, the
    %% size of their bodies, the highest LSN that is not in the log any
    %% more, and the options `log_bytes', `tail_bytes' and `order'.
    log :: ets:table(),
    log_size = 0 :: non_neg_integer(),
    floor = 0 :: redwall_storage:version(),
    log_bytes :: non_neg_integer(),
    tail_bytes :: pos_integer(),
    order = true :: boolean(),
    %% PreviousLSN -> {LSN, KCV, Body, Callers}: the pushes that wait for
    %% the record with the previous LSN.
    pushes = #{} :: #{
        redwall_storage:version() => {
            redwall_storage:version(),
            redwall_storage:version(),
            redwall_storage_log:body(),
            [gen_server:from()]
        }
    },
    %% Caller -> {From, After}: the requests for records that wait for the
    %% next record.
    tails = #{} :: #{pid() => {gen_server:from(), redwall_storage:version()}},
    %% Follower -> {After, Left, Timer}: the followers that are behind. See
    %% "Followers that are behind" in `redwall_storage_log'. `After' is the
    %% version of the last request, `Left' is the number of bytes that the
    %% member accepts before the next request, and `Timer' ends the entry.
    behind = #{} :: #{pid() => {redwall_storage:version(), integer(), reference()}},
    %% The log system of the current epoch, or `undefined' while the
    %% StorageServer waits for an epoch, and the highest epoch that has
    %% ended as a member has answered.
    system :: redwall_cstate:log_system() | undefined,
    ended = 0 :: non_neg_integer(),
    %% The requests for records without an answer. The label of a request is
    %% its number. `asked' is the number of the request in progress, `source'
    %% selects the member for the next request, and `caught_up' is whether
    %% the last answer had the last record of the member.
    requests :: gen_server:request_id_collection(),
    request_number = 0 :: non_neg_integer(),
    asked :: pos_integer() | undefined,
    source = 0 :: non_neg_integer(),
    %% Whether a member has answered since the last tenth interval of
    %% `poll_ms'.
    answered = false :: boolean(),
    caught_up = false :: boolean(),
    %% The monitor of the process that reads the coordinated state.
    reader :: reference() | undefined,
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
    %% The number of answers `{ok, Version}' and of answers `timed_out' to
    %% a watch.
    watches_fired = 0 :: non_neg_integer(),
    watches_timed_out = 0 :: non_neg_integer(),
    %% The number of rollbacks.
    rollbacks = 0 :: non_neg_integer(),
    worker :: atom(),
    %% The copy in progress. See "Copy from a member". The map has the
    %% member, the reference, the version and the epoch of the copy, and the
    %% key after which the next page starts.
    copy ::
        undefined
        | #{
            source := pid(),
            ref := reference(),
            version := redwall_storage:version(),
            epoch := redwall_cstate:epoch(),
            next := first | {after_key, term()}
        },
    copies = 0 :: non_neg_integer(),
    %% The number of answers `removed' of a member.
    behind_log = 0 :: non_neg_integer(),
    %% The generation of the coordinated state at the last read, and the
    %% number of times that the StorageServer has removed its data after
    %% a reset of the database.
    generation :: non_neg_integer() | undefined,
    resets = 0 :: non_neg_integer(),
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
