%% @doc The Resolver.
%%
%% A Resolver checks a transaction for conflicts with the transactions that
%% committed after the read version of the transaction. See section 2.4.2
%% and Algorithm 1 of Zhou et al., "FoundationDB: A Distributed Unbundled
%% Transactional Key Value Store", SIGMOD 2021. The rules that the paper
%% does not state are taken from `fdbserver/Resolver.actor.cpp' and
%% `fdbserver/SkipList.cpp' of FoundationDB 7.3. The comments below call
%% them "the source". `formal/Resolver.tla' models the Resolver with the
%% actions `Commit' and `NewEpoch'.
%%
%% == Algorithm 1 ==
%%
%% The Resolver keeps `lastCommit': for each key range, the commit version
%% of the last transaction that wrote the range. For a transaction with the
%% read version `Rv', the read ranges `R', the write ranges `W' and the
%% commit version `Cv':
%%
%% <ol>
%% <li>If `lastCommit[K] > Rv' for a key `K' in a range of `R', the
%%   transaction has a conflict and is not committed.</li>
%% <li>Otherwise the transaction is committed, and `lastCommit[K]' becomes
%%   `Cv' for each key `K' in a range of `W'.</li>
%% </ol>
%%
%% == Key ranges ==
%%
%% A key is an Erlang term. The order of the keys is the order of Erlang
%% terms. A transaction has two kinds of read entry and two kinds of write
%% entry:
%%
%% <ul>
%% <li>`reads' and `writes' are lists of keys.</li>
%% <li>`read_ranges' and `write_ranges' are lists of `{Begin, End}'. A
%%   range has every key `K' with `Begin =< K' and `K < End'. A range
%%   with `Begin >= End' has no key.</li>
%% </ul>
%%
%% A read range has the keys that are absent from the database. A
%% transaction that reads a range and finds no value for a key therefore
%% gets a conflict when another transaction writes that key.
%%
%% `lastCommit' is an ordered set of bounds. Each bound has the commit
%% version that holds from the bound to the next bound. The version below
%% the first bound is 0. A bound is `{Key, 0}' for the position of `Key',
%% or `{Key, 1}' for the position directly after `Key'. The key `K' is the
%% interval from `{K, 0}' to `{K, 1}'. The range `{Begin, End}' is the
%% interval from `{Begin, 0}' to `{End, 0}'. FoundationDB keeps the same
%% information in a skip list (`fdbserver/SkipList.cpp'). FoundationDB has
%% byte strings as keys, and the key `K' is the range from `K' to `K'
%% followed by a zero byte.
%%
%% == MVCC window ==
%%
%% The Resolver keeps `lastCommit' only for the versions of the MVCC
%% window. With the commit version `Cv' and the window `Window', the oldest
%% version that the Resolver keeps is `Cv - Window'. This is the rule of the
%% source:
%%
%% <ul>
%% <li>A transaction that has read keys and a read version below
%%   `Cv - Window' is too old, and is not committed.</li>
%% <li>A transaction without read keys is never too old.</li>
%% <li>The Resolver removes entries of `lastCommit' below `Cv - Window',
%%   for each transaction. See "Removal" below.</li>
%% </ul>
%%
%% == Removal ==
%%
%% The Resolver removes a limited number of entries for each transaction,
%% with the lowest versions first. After a time without a commit, every
%% entry can be below the oldest version. Without a limit, the next commit
%% waits for the removal of all of them. The limit is the sum of two
%% numbers:
%%
%% <ul>
%% <li>100 entries, if the oldest version rises. The oldest version rises
%%   at most once for each batch.</li>
%% <li>4 entries for each key and each key range that the transaction
%%   writes. The write of a key or of a key range adds at most 2 entries,
%%   so the number of old entries falls with each write.</li>
%% </ul>
%%
%% An entry below the oldest version that is still in the tables changes
%% no result. A transaction with read keys and a read version below the
%% oldest version is too old. Every other read version is at or above the
%% oldest version, and so above the version of the entry.
%%
%% == Tables ==
%%
%% `lastCommit' is an ETS table of the kind `ordered_set', with a bound as
%% the key. A second ETS table of the kind `ordered_set' has the bounds in
%% the order of their versions. The Resolver finds the entries below the
%% oldest version at the start of the second table, and reads no other
%% entry for the removal. Both tables are outside the heap of the Resolver
%% process, so a garbage collection of the process does not copy them.
%%
%% A benchmark on 2026-11-23 compared this structure with a `gb_trees'
%% tree that was rebuilt at an interval. At 100,000 writes per second, the
%% longest batch took 0.3 ms with the tables and 89 ms with the tree.
%%
%% The functions `check/3' and `check_batch/3' change the tables of the
%% history. A caller uses the history that the last call returned.
%%
%% The Resolver of a new epoch has no history. The first commit version of
%% a new epoch is more than `Window' above the last version of the previous
%% epoch (see {@link redwall_sequencer}). A transaction with a read version
%% of the previous epoch is therefore too old for the new Resolver.
%%
%% == Batch ==
%%
%% A request has the transactions of one batch of a Proxy, in the order of
%% the batch. Every transaction of the batch has the commit version of the
%% batch. The Resolver checks the transactions in the order of the batch:
%%
%% <ul>
%% <li>A transaction has a conflict if a key that it read was written by an
%%   earlier transaction of the batch that the Resolver admitted. The
%%   commit version of the batch is above the read version of every
%%   transaction of the batch.</li>
%% <li>The writes of a transaction that the Resolver did not admit give no
%%   conflict.</li>
%% </ul>
%%
%% The source has the same rules (`checkIntraBatchConflicts' in
%% `fdbserver/SkipList.cpp').
%%
%% == Order ==
%%
%% The Resolver handles the commit versions in their order. In redwall,
%% the process of an epoch ({@link redwall_epoch}) assigns the commit
%% version of a batch and calls `resolve/4' for the batch in one step, so
%% the calls are in the order of the versions. In the source, a request
%% to the Resolver process has the previous commit version, and a request
%% that arrives before the request with the previous version waits
%% (`prevVersion').
%%
%% == Process ==
%%
%% The Resolver is not a process in redwall. This module has functions on
%% a history, and the process of an epoch owns the history. FoundationDB
%% has a process for each role, because a process of FoundationDB runs on
%% one thread. The process of an epoch does the work of the Sequencer, of
%% the Resolver and of the Proxy of the paper. The three have the same
%% lifetime, and the failure of each of them starts a recovery. This part
%% is not in the paper.
%%
%% A Resolver records the writes of a transaction that it admits. If the
%% Proxy then fails before the LogServers store the transaction, a later
%% transaction can get a conflict with a transaction that did not commit.
%% The paper accepts this (section 2.4.2).
%%
%% == Departures from the paper ==
%%
%% <ul>
%% <li>A key is an Erlang term. A key of FoundationDB is a byte
%%   string.</li>
%% <li>One Resolver handles every key. FoundationDB divides the key space
%%   over several Resolvers.</li>
%% </ul>
-module(redwall_resolver).

-include("redwall_eta.hrl").

-export([new/1, check/3, check_batch/3, resolve/4]).

-export_type([flags/0, transaction/0, key_range/0, result/0, history/0]).

-type version() :: redwall_cstate:version().

%% The limits of the removal of old entries. See "Removal" in the module
%% documentation.
-define(EXPIRE_AFTER_RISE, 100).
-define(EXPIRE_FOR_EACH_WRITE, 4).

%% Planted defects for the simulation. See `resolve/4'.
-type flags() :: #{
    check => boolean(),
    check_ranges => boolean(),
    check_batch => boolean(),
    check_write_ranges => boolean(),
    equal_keys => boolean()
}.

-type key_range() :: {Begin :: term(), End :: term()}.

%% The default of `read_ranges' and of `write_ranges' is `[]'.
-type transaction() :: #{
    read_version := version(),
    reads := [term()],
    writes := [term()],
    read_ranges => [key_range()],
    write_ranges => [key_range()]
}.

%% A position in the order of the keys: `{Key, 0}' is the position of
%% `Key', and `{Key, 1}' is the position directly after `Key'.
-type bound() :: {term(), 0 | 1}.

%% The bounds from the first bound up to the second bound, without the
%% second bound.
-type interval() :: {bound(), bound()}.

-type result() :: committed | conflict | too_old.

%% `last_commit' is an ETS table of the kind `ordered_set' with one row
%% `{Bound, Version}' for each bound. `versions' is an ETS table of the
%% kind `ordered_set' with one row `{{Version, Bound}}' for each bound
%% with a version above 0.
-opaque history() :: #{
    last_commit := ets:table(),
    versions := ets:table(),
    oldest := integer(),
    window := pos_integer() | infinity,
    %% The flag `equal_keys' of `resolve/4'. The default is `true'.
    equal_keys => boolean()
}.

%% @doc A history without a transaction. The history is two ETS tables
%% that the calling process owns. `check/3' and `check_batch/3' change
%% the tables. A caller uses the history that the last call returned.
-spec new(pos_integer() | infinity) -> history().
new(Window) ->
    #{
        last_commit => ets:new(redwall_resolver_last_commit, [ordered_set, private]),
        versions => ets:new(redwall_resolver_versions, [ordered_set, private]),
        oldest => 0,
        window => Window
    }.

%% @doc Checks the transaction `Transaction' with the commit version
%% `Version'. Returns the result and the history after the transaction.
-spec check(transaction(), version(), history()) -> {result(), history()}.
check(Transaction, Version, History) ->
    {Result, Checked} = check_reads(Transaction, Version, History),
    ok = record_writes(Result, Transaction, Version, Checked),
    {Result, Checked}.

%% Removes commit versions below the MVCC window, and checks the reads
%% of the transaction. The function does not record the writes of the
%% transaction.
%%
%% A read version at or above the commit version is not a read version of
%% this epoch. After a reset of the database, the versions start again, and
%% a transaction of the time before the reset has such a read version.
-spec check_reads(transaction(), version(), history()) -> {result(), history()}.
check_reads(Transaction = #{read_version := ReadVersion}, Version, History) ->
    #{last_commit := LastCommit, versions := Versions} = History,
    #{oldest := Oldest, window := Window} = History,
    Reads = read_intervals(Transaction),
    NewOldest = new_oldest(Version, Window, Oldest),
    ok = expire(expire_limit(Transaction, NewOldest > Oldest), NewOldest, LastCommit, Versions),
    InWindow = NewOldest =< ReadVersion andalso ReadVersion < Version,
    {result_of_reads(Reads, ReadVersion, InWindow, History), History#{oldest := NewOldest}}.

%% The keys and the ranges that a transaction read, as intervals of bounds.
-spec read_intervals(transaction()) -> [interval()].
read_intervals(Transaction) ->
    intervals(maps:get(reads, Transaction), maps:get(read_ranges, Transaction, [])).

%% The oldest version only rises.
new_oldest(_Version, infinity, Oldest) ->
    Oldest;
new_oldest(Version, Window, Oldest) ->
    max(Oldest, Version - Window).

%% The highest number of entries that the Resolver removes for a
%% transaction.
expire_limit(Transaction, Rises) ->
    Writes = length(maps:get(writes, Transaction)) + length(maps:get(write_ranges, Transaction, [])),
    ForWrites = ?EXPIRE_FOR_EACH_WRITE * Writes,
    case Rises of
        true -> ?EXPIRE_AFTER_RISE + ForWrites;
        false -> ForWrites
    end.

%% Removes at most `Limit' commit versions below `Oldest', the lowest
%% version first. `Versions' has the bounds in the order of their versions,
%% so the function reads only the bounds that it changes.
expire(0, _Oldest, _LastCommit, _Versions) ->
    ok;
expire(Limit, Oldest, LastCommit, Versions) ->
    case ets:first(Versions) of
        {Version, Bound} when Version < Oldest ->
            true = ets:delete(Versions, {Version, Bound}),
            ok = expire_bound(Bound, LastCommit),
            expire(Limit - 1, Oldest, LastCommit, Versions);
        _OldestOrAboveOrEndOfTable ->
            ok
    end.

%% A removed version becomes 0. A bound with the version 0 directly after
%% a bound with the version 0, or after no bound, is removed.
%%
%% The next bound has the version 0 only if the next bound ended an
%% interval with a version above 0, which the interval of `Bound' was.
expire_bound(Bound, LastCommit) ->
    true =
        case version_before(Bound, LastCommit) of
            0 ->
                ets:delete(LastCommit, Bound);
            _Above0 ->
                ets:insert(LastCommit, {Bound, 0})
        end,
    case ets:next(LastCommit, Bound) of
        '$end_of_table' ->
            ok;
        Next ->
            _ = ets:lookup_element(LastCommit, Next, 2) =:= 0 andalso ets:delete(LastCommit, Next),
            ok
    end.

%% A transaction without read keys is never too old.
result_of_reads([], _ReadVersion, _InWindow, _History) ->
    committed;
result_of_reads(_Reads, _ReadVersion, false, _History) ->
    too_old;
result_of_reads(Reads, ReadVersion, true, History = #{last_commit := LastCommit}) ->
    EqualKeys = maps:get(equal_keys, History, true),
    case has_write_after(Reads, ReadVersion, LastCommit, EqualKeys) of
        true ->
            conflict;
        false ->
            committed
    end.

%% Whether one of the intervals has a commit version above `ReadVersion'.
has_write_after([], _ReadVersion, _LastCommit, _EqualKeys) ->
    false;
has_write_after([Interval | Rest], ReadVersion, LastCommit, EqualKeys) ->
    max_version(Interval, LastCommit, EqualKeys) > ReadVersion orelse
        has_write_after(Rest, ReadVersion, LastCommit, EqualKeys).

%% The highest commit version in the interval from `Begin' to `End'. The
%% function reads the bounds of the interval only.
max_version({Begin, End}, LastCommit, EqualKeys) ->
    AtBegin = version_at(Begin, LastCommit, EqualKeys),
    max_until(ets:next(LastCommit, Begin), End, LastCommit, AtBegin).

max_until(Bound, End, LastCommit, Max) when Bound =/= '$end_of_table', Bound < End ->
    Version = ets:lookup_element(LastCommit, Bound, 2),
    max_until(ets:next(LastCommit, Bound), End, LastCommit, max(Max, Version));
max_until(_NoBoundInTheInterval, _End, _LastCommit, Max) ->
    Max.

%% Records the writes of a transaction that the Resolver admitted.
record_writes(committed, Transaction, Version, History) ->
    #{last_commit := LastCommit, versions := Versions} = History,
    EqualKeys = maps:get(equal_keys, History, true),
    lists:foreach(
        fun(Interval) -> set_version(Interval, Version, LastCommit, Versions, EqualKeys) end,
        write_intervals(Transaction)
    );
record_writes(_NotAdmitted, _Transaction, _Version, _History) ->
    ok.

%% The keys and the ranges that a transaction wrote, as intervals of
%% bounds.
-spec write_intervals(transaction()) -> [interval()].
write_intervals(Transaction) ->
    intervals(maps:get(writes, Transaction), maps:get(write_ranges, Transaction, [])).

%% Sets the commit version of the interval from `Begin' to `End'. The
%% version from `End' on does not change.
set_version({Begin, End}, Version, LastCommit, Versions, EqualKeys) ->
    AtEnd = version_at(End, LastCommit, EqualKeys),
    ok = delete_until(ets:next(LastCommit, Begin), End, LastCommit, Versions),
    ok = put_bound(Begin, Version, LastCommit, Versions),
    put_bound(End, AtEnd, LastCommit, Versions).

delete_until(Bound, End, LastCommit, Versions) when Bound =/= '$end_of_table', Bound < End ->
    Next = ets:next(LastCommit, Bound),
    ok = unindex(Bound, LastCommit, Versions),
    true = ets:delete(LastCommit, Bound),
    delete_until(Next, End, LastCommit, Versions);
delete_until(_NoBoundInTheInterval, _End, _LastCommit, _Versions) ->
    ok.

%% Writes the version of a bound, in both tables. `Versions' has one row
%% `{{Version, Bound}}' for each bound with a version above 0.
put_bound(Bound, Version, LastCommit, Versions) ->
    ok = unindex(Bound, LastCommit, Versions),
    _ = Version > 0 andalso ets:insert(Versions, {{Version, Bound}}),
    true = ets:insert(LastCommit, {Bound, Version}),
    ok.

%% Removes the row of a bound from `Versions'.
unindex(Bound, LastCommit, Versions) ->
    case ets:lookup(LastCommit, Bound) of
        [{_Stored, Version}] when Version > 0 ->
            true = ets:delete(Versions, {Version, Bound}),
            ok;
        _NoRowOrVersion0 ->
            ok
    end.

%% The commit version at the bound `Bound': the version of the last bound
%% at or below `Bound', or 0.
%%
%% The table compares two bounds with `==', so the bound of the row can be
%% another term than `Bound': an integer and a float with the same value
%% are one key.
%%
%% With `EqualKeys' false, the function has the planted defect
%% `equal_keys => false' of `resolve/4'.
version_at(Bound, LastCommit, EqualKeys) ->
    case ets:lookup(LastCommit, Bound) of
        [{Stored, Version}] when EqualKeys orelse Stored =:= Bound ->
            Version;
        _NoRowOrPlantedDefect ->
            version_before(Bound, LastCommit)
    end.

%% The version of the last bound below `Bound', or 0.
version_before(Bound, LastCommit) ->
    case ets:prev(LastCommit, Bound) of
        '$end_of_table' ->
            0;
        Below ->
            ets:lookup_element(LastCommit, Below, 2)
    end.

%% @doc Checks the transactions of one batch, in their order, with the
%% commit version `Version'. Returns one result for each transaction, and
%% the history after the batch.
-spec check_batch([transaction()], version(), history()) -> {[result()], history()}.
check_batch(Transactions, Version, History) ->
    lists:mapfoldl(
        fun(Transaction, Checked) -> check(Transaction, Version, Checked) end,
        History,
        Transactions
    ).

%% @doc Checks the transactions of one batch with the commit version
%% `Version', as `check_batch/3' does. `Flags' plants defects for the
%% simulation:
%%
%% <ul>
%% <li>`check => false': every transaction is admitted, and its writes
%%   are recorded.</li>
%% <li>`check_ranges => false': the read ranges are not checked.</li>
%% <li>`check_batch => false': a transaction is not checked against the
%%   earlier transactions of its batch.</li>
%% <li>`check_write_ranges => false': the write ranges are not
%%   recorded.</li>
%% <li>`equal_keys => false': the Resolver uses the row of a bound only
%%   if the bound of the row and the bound are identical (`=:='). The
%%   table of `lastCommit' has one row for two bounds that are equal and
%%   not identical, for example the bounds of the keys `1' and `1.0'.
%%   With the flag, the Resolver reads the version of the bound below
%%   such a row in the place of the version of the row. A read of the
%%   key `1.0' then has no conflict with a write of the key `1'.</li>
%% </ul>
-spec resolve([transaction()], version(), history(), flags()) -> {[result()], history()}.
resolve(Transactions, Version, History, Flags) ->
    Planted = without_unrecorded_write_ranges(
        without_unchecked_read_ranges(Transactions, Flags), Flags
    ),
    resolve_batch(Planted, Version, history_with_equal_keys(History, Flags), Flags).

%% The planted defect `check_ranges => false': the read ranges are not
%% checked.
without_unchecked_read_ranges(Transactions, #{check_ranges := false}) ->
    [Transaction#{read_ranges => []} || Transaction <- Transactions];
without_unchecked_read_ranges(Transactions, _Flags) ->
    Transactions.

%% The planted defect `check_write_ranges => false': the write ranges are
%% not recorded.
without_unrecorded_write_ranges(Transactions, #{check_write_ranges := false}) ->
    [Transaction#{write_ranges => []} || Transaction <- Transactions];
without_unrecorded_write_ranges(Transactions, _Flags) ->
    Transactions.

%% The planted defect `equal_keys => false': `check/3' reads the flag from
%% the history.
history_with_equal_keys(History, #{equal_keys := false}) ->
    History#{equal_keys => false};
history_with_equal_keys(History, _Flags) ->
    History.

resolve_batch(Transactions, Version, History, #{check := false}) ->
    resolve_without_check(Transactions, Version, History);
resolve_batch(Transactions, Version, History, #{check_batch := false}) ->
    resolve_without_batch_check(Transactions, Version, History);
resolve_batch(Transactions, Version, History, _Flags) ->
    check_batch(Transactions, Version, History).

%% The planted defect `check => false': every transaction is admitted, and
%% its writes are recorded.
resolve_without_check(Transactions, Version, History) ->
    Admitted = [without_reads(Transaction) || Transaction <- Transactions],
    check_batch(Admitted, Version, History).

%% The planted defect `check_batch => false': each transaction is checked
%% against the history before the batch. The writes of the admitted
%% transactions are recorded after the checks.
%%
%% The check of a transaction without keys raises the oldest version also
%% when no transaction is admitted.
resolve_without_batch_check(Transactions, Version, History) ->
    Checked = [
        {result_before_batch(Transaction, Version, History), Transaction}
     || Transaction <- Transactions
    ],
    Admitted = [without_reads(Transaction) || {committed, Transaction} <- Checked],
    {_Committed, Recorded} = check_batch(Admitted, Version, History),
    NoKeys = #{read_version => 0, reads => [], writes => []},
    {_Result, Risen} = check(NoKeys, Version, Recorded),
    {[Result || {Result, _Transaction} <- Checked], Risen}.

result_before_batch(Transaction, Version, History) ->
    {Result, _Checked} = check_reads(Transaction, Version, History),
    Result.

without_reads(Transaction) ->
    Transaction#{reads := [], read_ranges => []}.

%% The keys and the ranges of a transaction as intervals of bounds. A range
%% without a key gives no interval.
-spec intervals([term()], [key_range()]) -> [interval()].
intervals(Keys, Ranges) ->
    [{{Key, 0}, {Key, 1}} || Key <- Keys] ++
        [{{Begin, 0}, {End, 0}} || {Begin, End} <- Ranges, Begin < End].
