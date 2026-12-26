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
%% `lastCommit' has two parts:
%%
%% <ul>
%% <li>The written keys. Each key has the commit version of the last
%%   transaction with the key in `writes'.</li>
%% <li>The written ranges, as an ordered set of bounds. Each bound has the
%%   commit version that holds from the bound to the next bound. The
%%   version below the first bound is 0. A bound is `{Key, 0}' for the
%%   position of `Key'. The range `{Begin, End}' is the interval from
%%   `{Begin, 0}' to `{End, 0}'.</li>
%% </ul>
%%
%% The commit version of a key is the higher one of its versions in the
%% two parts, because the commit versions of the writes only rise. A read
%% has a conflict if one of the parts has a version above the read version
%% for a key of the read.
%%
%% FoundationDB keeps the same information in one skip list
%% (`fdbserver/SkipList.cpp'). FoundationDB has byte strings as keys, and
%% the key `K' is the range from `K' to `K' followed by a zero byte. In
%% redwall, a written key is one row, and not a range with two bounds.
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
%%   once for each batch. See "Removal" below.</li>
%% </ul>
%%
%% == Removal ==
%%
%% The Resolver removes a limited number of entries for each batch, before
%% it checks the transactions of the batch, with the lowest versions first.
%% After a time without a commit, every entry can be below the oldest
%% version. Without a limit, the next commit waits for the removal of all of
%% them. The limit is the sum of two numbers:
%%
%% <ul>
%% <li>100 entries, if the oldest version rises.</li>
%% <li>4 entries for each key and each key range that the transactions of
%%   the batch write. The write of a key adds 1 entry, and the write of a
%%   key range adds at most 2 entries, so the number of old entries falls
%%   with each write.</li>
%% </ul>
%%
%% The Resolver removes the entries of written keys first, and then the
%% entries of written ranges. The entries of written keys are in groups of
%% at most 100 keys, and the Resolver removes whole groups. It can
%% therefore remove up to 99 entries more than the limit.
%%
%% An entry below the oldest version that is still in the tables changes
%% no result. A transaction with read keys and a read version below the
%% oldest version is too old. Every other read version is at or above the
%% oldest version, and so above the version of the entry.
%%
%% == Tables ==
%%
%% The history has four ETS tables of the kind `ordered_set':
%%
%% <ul>
%% <li>`keys': the commit version of each written key.</li>
%% <li>`key_versions': the written keys in the order of their versions.
%%   Each row has at most 100 keys of one batch. The Resolver writes the
%%   rows after the last check of the batch.</li>
%% <li>`last_commit': the commit version of each bound of the written
%%   ranges.</li>
%% <li>`versions': the bounds in the order of their versions.</li>
%% </ul>
%%
%% The Resolver finds the entries below the oldest version at the start of
%% `key_versions' and of `versions', and reads no other entry for the
%% removal. A key that a later transaction wrote again has a higher version
%% in `keys', and the removal of the earlier write does not remove it. The
%% tables are outside the heap of the Resolver process, so a garbage
%% collection of the process does not copy them.
%%
%% A benchmark on 2026-11-23 compared ETS tables with a `gb_trees' tree
%% that was rebuilt at an interval. At 100,000 writes per second, the
%% longest batch took 0.3 ms with the tables and 89 ms with the tree. At
%% that time, a written key was a range with two bounds.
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
%% The highest number of keys in a row of the table `key_versions'.
-define(KEYS_OF_ROW, 100).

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
%% `Key', and `{Key, 1}' is the position directly after `Key'. A bound of a
%% written range is `{Key, 0}'.
-type bound() :: {term(), 0 | 1}.

%% The bounds from the first bound up to the second bound, without the
%% second bound.
-type interval() :: {bound(), bound()}.

-type result() :: committed | conflict | too_old.

%% `keys' has one row `{Key, Version}' for each written key.
%% `key_versions' has rows `{{Version, Number}, Keys}'. `last_commit' has
%% one row `{Bound, Version}' for each bound of a written range. `versions'
%% has one row `{{Version, Bound}}' for each bound with a version above 0.
-opaque history() :: #{
    keys := ets:table(),
    key_versions := ets:table(),
    %% The number of the next row of `key_versions'.
    next_row := non_neg_integer(),
    %% Whether `versions' can have a row. If not, no written range is in
    %% the window, and a read does not use `last_commit'.
    ranges := boolean(),
    last_commit := ets:table(),
    versions := ets:table(),
    oldest := integer(),
    window := pos_integer() | infinity,
    %% The flag `equal_keys' of `resolve/4'. The default is `true'.
    equal_keys => boolean()
}.

%% @doc A history without a transaction. The history is four ETS tables
%% that the calling process owns. `check/3' and `check_batch/3' change
%% the tables. A caller uses the history that the last call returned.
-spec new(pos_integer() | infinity) -> history().
new(Window) ->
    #{
        keys => ets:new(redwall_resolver_keys, [ordered_set, private]),
        key_versions => ets:new(redwall_resolver_key_versions, [ordered_set, private]),
        next_row => 0,
        ranges => false,
        last_commit => ets:new(redwall_resolver_last_commit, [ordered_set, private]),
        versions => ets:new(redwall_resolver_versions, [ordered_set, private]),
        oldest => 0,
        window => Window
    }.

%% @doc Checks the transaction `Transaction' with the commit version
%% `Version'. Returns the result and the history after the transaction.
-spec check(transaction(), version(), history()) -> {result(), history()}.
check(Transaction, Version, History) ->
    {[Result], Checked} = check_batch([Transaction], Version, History),
    {Result, Checked}.

%% Checks the reads of the transaction. The function changes no table. The
%% oldest version of the history is the oldest version of the batch.
%%
%% A read version at or above the commit version is not a read version of
%% this epoch. After a reset of the database, the versions start again, and
%% a transaction of the time before the reset has such a read version.
-spec check_reads(transaction(), version(), history()) -> result().
check_reads(Transaction = #{read_version := ReadVersion}, Version, History = #{oldest := Oldest}) ->
    InWindow = Oldest =< ReadVersion andalso ReadVersion < Version,
    Keys = maps:get(reads, Transaction),
    Ranges = without_empty_ranges(maps:get(read_ranges, Transaction, [])),
    result_of_reads(Keys, Ranges, ReadVersion, InWindow, History).

%% A range with `Begin >= End' has no key.
-spec without_empty_ranges([key_range()]) -> [key_range()].
without_empty_ranges(Ranges) ->
    [Range || Range = {Begin, End} <- Ranges, Begin < End].

%% The oldest version only rises.
new_oldest(_Version, infinity, Oldest) ->
    Oldest;
new_oldest(Version, Window, Oldest) ->
    max(Oldest, Version - Window).

%% Raises the oldest version for the batch with the commit version
%% `Version', and removes commit versions below the MVCC window.
expire_before_batch(Transactions, Version, History = #{oldest := Oldest, window := Window}) ->
    NewOldest = new_oldest(Version, Window, Oldest),
    expire(expire_limit(Transactions, NewOldest > Oldest), NewOldest, History).

%% The highest number of entries that the Resolver removes for a batch.
expire_limit(Transactions, Rises) ->
    ForWrites = ?EXPIRE_FOR_EACH_WRITE * count_writes(Transactions, 0),
    case Rises of
        true -> ?EXPIRE_AFTER_RISE + ForWrites;
        false -> ForWrites
    end.

%% The number of the keys and of the key ranges that the transactions
%% write.
count_writes([], Count) ->
    Count;
count_writes([Transaction | Rest], Count) ->
    Keys = length(maps:get(writes, Transaction)),
    Ranges = length(maps:get(write_ranges, Transaction, [])),
    count_writes(Rest, Count + Keys + Ranges).

%% Removes commit versions below `Oldest', the lowest version first: the
%% written keys, and then the written ranges. See "Removal" in the module
%% documentation.
expire(Limit, Oldest, History) ->
    #{keys := Keys, key_versions := KeyVersions, ranges := HasRanges} = History,
    Left = expire_keys(Limit, Oldest, Keys, KeyVersions),
    History#{oldest := Oldest, ranges := HasRanges andalso expire_ranges(Left, Oldest, History)}.

%% Returns the part of the limit that is left.
expire_keys(Limit, _Oldest, _Keys, _KeyVersions) when Limit =< 0 ->
    0;
expire_keys(Limit, Oldest, Keys, KeyVersions) ->
    case ets:first_lookup(KeyVersions) of
        {Row = {Version, _Number}, [{_Row, Written}]} when Version < Oldest ->
            ok = delete_keys(Written, Version, Keys),
            true = ets:delete(KeyVersions, Row),
            expire_keys(Limit - length(Written), Oldest, Keys, KeyVersions);
        _OldestOrAboveOrEndOfTable ->
            Limit
    end.

%% Removes the keys that no later transaction has written.
delete_keys([], _Version, _Keys) ->
    ok;
delete_keys([Key | Rest], Version, Keys) ->
    _ = ets:lookup_element(Keys, Key, 2, 0) =:= Version andalso ets:delete(Keys, Key),
    delete_keys(Rest, Version, Keys).

%% Returns whether a version of a written range is left.
expire_ranges(Limit, Oldest, #{last_commit := LastCommit, versions := Versions}) ->
    ok = expire_bounds(Limit, Oldest, LastCommit, Versions),
    ets:info(Versions, size) > 0.

%% `Versions' has the bounds in the order of their versions, so the
%% function reads only the bounds that it changes.
expire_bounds(0, _Oldest, _LastCommit, _Versions) ->
    ok;
expire_bounds(Limit, Oldest, LastCommit, Versions) ->
    case ets:first(Versions) of
        {Version, Bound} when Version < Oldest ->
            true = ets:delete(Versions, {Version, Bound}),
            ok = expire_bound(Bound, LastCommit),
            expire_bounds(Limit - 1, Oldest, LastCommit, Versions);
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
result_of_reads([], [], _ReadVersion, _InWindow, _History) ->
    committed;
result_of_reads(_Keys, _Ranges, _ReadVersion, false, _History) ->
    too_old;
result_of_reads(Keys, Ranges, ReadVersion, true, History) ->
    case
        has_written_key(Keys, ReadVersion, History) orelse
            has_write_in_range(Ranges, ReadVersion, History)
    of
        true ->
            conflict;
        false ->
            committed
    end.

%% Whether one of the keys has a commit version above `ReadVersion'.
has_written_key([], _ReadVersion, _History) ->
    false;
has_written_key([Key | Rest], ReadVersion, History) ->
    key_version(Key, History) > ReadVersion orelse
        has_range_write_after({{Key, 0}, {Key, 1}}, ReadVersion, History) orelse
        has_written_key(Rest, ReadVersion, History).

%% The commit version of the last write of the key `Key', or 0.
%%
%% The table compares two keys with `==', so the key of the row can be
%% another term than `Key': an integer and a float with the same value are
%% one key.
%%
%% With the flag `equal_keys' false, the function has the planted defect
%% `equal_keys => false' of `resolve/4'.
key_version(Key, #{keys := Keys, equal_keys := false}) ->
    case ets:lookup(Keys, Key) of
        [{Stored, Version}] when Stored =:= Key ->
            Version;
        _NoRowOrEqualKey ->
            0
    end;
key_version(Key, #{keys := Keys}) ->
    ets:lookup_element(Keys, Key, 2, 0).

%% Whether one of the ranges has a key with a commit version above
%% `ReadVersion'.
has_write_in_range([], _ReadVersion, _History) ->
    false;
has_write_in_range([{Begin, End} | Rest], ReadVersion, History = #{keys := Keys}) ->
    ets:lookup_element(Keys, Begin, 2, 0) > ReadVersion orelse
        has_key_after(ets:next_lookup(Keys, Begin), End, ReadVersion, Keys) orelse
        has_range_write_after({{Begin, 0}, {End, 0}}, ReadVersion, History) orelse
        has_write_in_range(Rest, ReadVersion, History).

%% Whether a written key below `End', from the row of the argument on, has
%% a commit version above `ReadVersion'.
has_key_after({Key, [{_Key, Version}]}, End, ReadVersion, Keys) when Key < End ->
    Version > ReadVersion orelse
        has_key_after(ets:next_lookup(Keys, Key), End, ReadVersion, Keys);
has_key_after(_NoKeyInTheRange, _End, _ReadVersion, _Keys) ->
    false.

%% Whether a written range has a commit version above `ReadVersion' in the
%% interval. The function reads the bounds of the interval only.
-spec has_range_write_after(interval(), version(), history()) -> boolean().
has_range_write_after(_Interval, _ReadVersion, #{ranges := false}) ->
    false;
has_range_write_after({Begin, End}, ReadVersion, History = #{last_commit := LastCommit}) ->
    EqualKeys = maps:get(equal_keys, History, true),
    version_at(Begin, LastCommit, EqualKeys) > ReadVersion orelse
        has_bound_after(ets:next_lookup(LastCommit, Begin), End, ReadVersion, LastCommit).

has_bound_after({Bound, [{_Bound, Version}]}, End, ReadVersion, LastCommit) when Bound < End ->
    Version > ReadVersion orelse
        has_bound_after(ets:next_lookup(LastCommit, Bound), End, ReadVersion, LastCommit);
has_bound_after(_NoBoundInTheInterval, _End, _ReadVersion, _LastCommit) ->
    false.

%% Records the writes of a transaction that the Resolver admitted, for the
%% checks of the later transactions. `index_keys/3' writes the rows of
%% `key_versions' at the end of the batch.
record_writes(Transaction, Version, History = #{keys := Keys}) ->
    true = ets:insert(Keys, [{Key, Version} || Key <- maps:get(writes, Transaction)]),
    record_ranges(without_empty_ranges(maps:get(write_ranges, Transaction, [])), Version, History).

%% Writes the rows of `key_versions' for the keys `Written' of a batch. A
%% key that two transactions of the batch wrote can be in two rows. The
%% removal of the second row then finds no row of the key in `keys'.
index_keys([], _Version, History) ->
    History;
index_keys(Written, Version, History = #{key_versions := KeyVersions, next_row := Number}) ->
    {Row, Rest} = split_row(Written, ?KEYS_OF_ROW, []),
    true = ets:insert(KeyVersions, {{Version, Number}, Row}),
    index_keys(Rest, Version, History#{next_row := Number + 1}).

%% The first keys of the list, at most `Left', and the other keys.
split_row([Key | Rest], Left, Row) when Left > 0 ->
    split_row(Rest, Left - 1, [Key | Row]);
split_row(Rest, _Left, Row) ->
    {Row, Rest}.

record_ranges([], _Version, History) ->
    History;
record_ranges([{Begin, End} | Rest], Version, History) ->
    #{last_commit := LastCommit, versions := Versions} = History,
    EqualKeys = maps:get(equal_keys, History, true),
    ok = set_version({{Begin, 0}, {End, 0}}, Version, LastCommit, Versions, EqualKeys),
    record_ranges(Rest, Version, History#{ranges := true}).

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
    Expired = expire_before_batch(Transactions, Version, History),
    check_each(Transactions, Version, Expired, [], []).

%% `Results' has the results of the earlier transactions, and `Written' has
%% the keys that the admitted ones wrote, both with the last one first.
check_each([], Version, History, Results, Written) ->
    {lists:reverse(Results), index_keys(Written, Version, History)};
check_each([Transaction | Rest], Version, History, Results, Written) ->
    case check_reads(Transaction, Version, History) of
        committed ->
            Recorded = record_writes(Transaction, Version, History),
            AllWritten = lists:reverse(maps:get(writes, Transaction), Written),
            check_each(Rest, Version, Recorded, [committed | Results], AllWritten);
        Rejected ->
            check_each(Rest, Version, History, [Rejected | Results], Written)
    end.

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
%% <li>`equal_keys => false': the Resolver uses the row of a key or of a
%%   bound only if the key of the row and the key are identical (`=:=').
%%   A table has one row for two keys that are equal and not identical, for
%%   example `1' and `1.0'. With the flag, a read of the key `1.0' has no
%%   conflict with a write of the key `1'.</li>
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
resolve_without_batch_check(Transactions, Version, History) ->
    Expired = expire_before_batch(Transactions, Version, History),
    Checked = [{check_reads(Transaction, Version, Expired), Transaction} || Transaction <- Transactions],
    Admitted = [without_reads(Transaction) || {committed, Transaction} <- Checked],
    {_Committed, Recorded} = check_batch(Admitted, Version, Expired),
    {[Result || {Result, _Transaction} <- Checked], Recorded}.

without_reads(Transaction) ->
    Transaction#{reads := [], read_ranges => []}.
