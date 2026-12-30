# Proposal: a storage engine on a disk

Status: proposal of 2026-12-23, changed on 2026-12-29 for the design without a
LogServer. redwall contains no part of this design.
No entry of [VERIFIED.md](../VERIFIED.md) covers it.

This document describes four parts:

1. [The key encoding](#1-the-key-encoding)
2. [The storage engine](#2-the-storage-engine), a log-structured merge
   tree (LSM) in Erlang for data that exceeds the memory of a node
3. [The compaction port](#3-the-compaction-port), which is built only if
   a benchmark shows that it is needed
4. [RocksDB as a benchmark reference](#4-rocksdb-as-a-benchmark-reference)

## Requirements and decisions

| Subject | Decision |
|---|---|
| Size of the data | The data of a StorageServer can exceed the memory of its node |
| Native code | The engine is Erlang and uses no NIF outside OTP. A port for compaction is optional |
| Verification | The engine runs in the simulation of eta, with the simulated disk |
| RocksDB | A reference for benchmarks only. It is not an engine of redwall and not a dependency of the application |
| Engine `ets` | Stays, for data in memory |

The following values are not decided. The benchmarks need them as targets:

- the size of the data for each node
- the typical size of a value
- the sustained write rate

## 1. The key encoding

The encoding maps a key to a binary. The order of the binaries is the
order of the Erlang terms. The engine then compares bytes, and a program
that is not Erlang can merge files without the rules of the term order.

### Properties

For two supported keys `A` and `B`, with the encoder `key/1`:

| Property | Statement |
|---|---|
| Order | `key(A) < key(B)` if and only if `A < B` |
| Equal keys | `key(A) =:= key(B)` if and only if `A == B` |
| Prefix | The keys with the list prefix `P` are the binaries that start with `key(P)` without its last byte `09` |

- "Equal keys" gives `[users, 1]` and `[users, 1.0]` one encoding. The
  engine `ets` and the Resolver also treat them as one key.
- A hash of the encoded key is the same for two equal keys. A Bloom
  filter must use the encoded key. `erlang:phash2/1` returns different
  values for `1` and `1.0`.

### Kinds of key

The order "Reserved key, list, binary" is the order of the Erlang terms.

| Kind | Encoding |
|---|---|
| Reserved key of redwall, `{'$redwall', _, _}` | `01`, then the encoded tuple |
| List | The encoded list, without a tag. The first byte is `09` or higher |
| Binary | `FF`, then the bytes of the binary without a change |

A tuple that is not a reserved key, and a key of another type, are not
supported. A database with the kind `any` therefore needs a check of each
key.

### Format

A list is the encoding of each element, followed by an end. Bytes are
hexadecimal.

| Term | Encoding |
|---|---|
| End of a proper list | `09` |
| End of an improper list, with a tail that is not a bitstring | `08`, then the tail |
| End of an improper list, with a tail that is a bitstring | `FE`, then the tail |
| Negative number | `20`, then the inverted bytes of the exponent and the mantissa |
| Zero | `22` |
| Positive number | `23`, then the exponent and the mantissa |
| Atom | `30`, the escaped UTF-8 text, `00` |
| Tuple | `40`, the size in 32 bits, the elements |
| Map | `50`, the size in 32 bits, the keys in their order, the values in the order of the keys |
| List as an element | `60`, then the list |
| Binary as an element | `70`, the escaped bytes, `00` |
| Bitstring as an element | `70`, the escaped bytes with zero bits as padding, `00`, the number of bits in the last byte (1 to 7) |

Rules:

- **Escape.** A byte `00` in a text or in a binary becomes `00 FF`. No
  byte `FF` follows the terminator `00`, because no tag is `FF`.
- **Exponent.** The exponent is the position of the highest bit of the
  absolute value, plus 1,074. It has 16 bits. For a value of 65,535 or
  more, it is `FF FF` and 32 bits.
- **Mantissa.** The mantissa is the bits after the highest bit, without
  the zero bits at the end. Each byte has 7 bits of the mantissa. The
  lowest bit of a byte is 1 if another byte follows.
- **Exact value.** An integer and a float have the same format. The
  encoding is that of the exact value, so no integer is rounded to a
  float.
- **Keys of a map.** Erlang compares the keys of a map with other rules.
  Every integer is below every float, `1` and `1.0` are two keys, and
  `-0.0` is below `0.0`. In a key of a map, a number therefore has the
  additional tag `10` for an integer or `11` for a float, and `-0.0` has
  the tag `21`.

Examples:

| Key | Encoding |
|---|---|
| `[]` | `09` |
| `[users, 42]` | `30 7573657273 00 23 0437 50 09` |
| `[users, 42.0]` | `30 7573657273 00 23 0437 50 09` |
| `[users, 42.5]` | `30 7573657273 00 23 0437 54 09` |
| `[users, 42, name]` | `30 7573657273 00 23 0437 50 30 6E616D65 00 09` |
| <code>[users, 42 &#124; <<>>]</code> | `30 7573657273 00 23 0437 50 FE 70 00` |

The last row is the end of the range of `redwall_key:range([users, 42])`.

### Original key

The encoding does not contain the difference between two equal keys. A
decoder returns `42` for `42.0`. The engine stores the original key with
the value if the key contains `-0.0` or a float with an integer value,
outside the key of a map. For every other key, the decoder returns the
original key.

### Unsupported terms

The encoder raises an error for these terms:

| Term | Reason |
|---|---|
| Pid, port, reference, fun | The term belongs to a running node. Its order was not examined, and it has no use after a restart |
| A map inside another map, in a key or in a value, at any depth | The order depends on the order in which the node created its atoms, and is not transitive for some values. See below |

Observations on OTP 28 (erts 16.2), with maps inside maps:

- **Key of a map.** With `A = #{qx_p => 1, qx_q => 2}` and
  `B = #{qx_p => 1, qx_r => 2}`, the comparison `#{A => 1} < #{B => 1}`
  returned `true` in one VM and `false` in another VM. The two VMs
  created the three atoms in different orders.
- **Value of a map.** With the atom `mq_q` created before `mq_p`, the
  operator `<` is not transitive for these three terms: `X < Y` and
  `Y < Z` are true, and `X < Z` is false. With the other order of
  creation, the same test found no such terms.

```erlang
X = #{mq_q => 0.0, mq_p => 1},
Y = #{mq_q => #{2 => a}, mq_p => 1},
Z = #{mq_q => #{mq_q => 1}, mq_p => 0.0}.
```

No stored encoding can have such an order. An ETS table of the type
`ordered_set` uses the same comparison, so the engine `ets` can also have
wrong results for these keys. This was not tested with redwall.

### Reference encoder

This code is a prototype. It has no decoder and is not optimised.

```erlang
-module(redwall_key_order).
-export([key/1]).

-spec key(term()) -> binary().
key(Key = {'$redwall', _, _}) -> iolist_to_binary([16#01, term(Key, eq)]);
key(Key) when is_list(Key) -> iolist_to_binary(list(Key, eq));
key(Key) when is_binary(Key) -> <<16#FF, Key/binary>>.

%% The mode is `eq', `exact' in a key of a map, or `value' in a value of a
%% map. A map is valid only in the mode `eq'.
list([], _Mode) -> [16#09];
list([Head | Tail], Mode) -> [term(Head, Mode) | list(Tail, Mode)];
list(Tail, Mode) when is_bitstring(Tail) -> [16#FE, term(Tail, Mode)];
list(Tail, Mode) -> [16#08, term(Tail, Mode)].

term(N, Mode) when is_number(N), Mode =/= exact -> number(N);
term(N, exact) when is_integer(N) -> [16#10, number(N)];
term(N, exact) when is_float(N) ->
    case <<N/float>> of
        <<1:1, 0:63>> -> [16#11, 16#21];
        _ -> [16#11, number(N)]
    end;
term(A, _Mode) when is_atom(A) ->
    [16#30, escape(atom_to_binary(A, utf8)), 0];
term(T, Mode) when is_tuple(T) ->
    [16#40, <<(tuple_size(T)):32>>, [term(E, Mode) || E <- tuple_to_list(T)]];
term(Map, eq) when is_map(Map) ->
    %% The encoding of a bitstring is in the correct order only if a byte
    %% follows it, so the sort uses the encoding with the byte 09.
    Sorted = lists:sort([sortable(K, V) || {K, V} <- maps:to_list(Map)]),
    [
        16#50,
        <<(map_size(Map)):32>>,
        [Key || {_, Key, _} <- Sorted],
        [term(Value, value) || {_, _, Value} <- Sorted]
    ];
term(L, Mode) when is_list(L) -> [16#60 | list(L, Mode)];
term(B, _Mode) when is_binary(B) -> [16#70, escape(B), 0];
term(B, _Mode) when is_bitstring(B) ->
    Bits = bit_size(B) rem 8,
    Padding = 8 - Bits,
    [16#70, escape(<<B/bitstring, 0:Padding>>), 0, Bits];
term(_Unsupported, _Mode) ->
    error(badarg).

sortable(Key, Value) ->
    Encoded = iolist_to_binary(term(Key, exact)),
    {<<Encoded/binary, 16#09>>, Encoded, Value}.

escape(Bytes) -> binary:replace(Bytes, <<0>>, <<0, 255>>, [global]).

number(N) when N == 0 -> [16#22];
number(N) ->
    {Integer, Shift} = exact_value(abs(N)),
    Bits = bit_length(Integer),
    Fraction = Bits - 1,
    <<_:1, Mantissa:Fraction/bitstring>> = <<Integer:Bits>>,
    Body = iolist_to_binary([
        exponent(Bits - 1 + Shift + 1074), mantissa(strip_zeros(Mantissa))
    ]),
    case N > 0 of
        true -> [16#23, Body];
        false -> [16#20, <<<<(255 - Byte)>> || <<Byte>> <= Body>>]
    end.

exponent(E) when E < 65535 -> <<E:16>>;
exponent(E) -> <<65535:16, E:32>>.

%% The number is Integer * 2^Shift.
exact_value(N) when is_integer(N) -> {N, 0};
exact_value(F) ->
    case <<F/float>> of
        <<0:1, 0:11, Fraction:52>> -> {Fraction, -1074};
        <<0:1, E:11, Fraction:52>> -> {(1 bsl 52) bor Fraction, E - 1075}
    end.

bit_length(N) ->
    <<First, Rest/binary>> = binary:encode_unsigned(N),
    byte_size(Rest) * 8 + length(integer_to_list(First, 2)).

strip_zeros(Bits) ->
    Size = bit_size(Bits),
    case Bits of
        <<0:Size>> ->
            <<>>;
        <<Value:Size>> ->
            Kept = Size - trailing_zeros(Value, 0),
            <<Prefix:Kept/bitstring, _/bitstring>> = Bits,
            Prefix
    end.

trailing_zeros(N, Count) when N band 16#FFFFFFFF =:= 0 ->
    trailing_zeros(N bsr 32, Count + 32);
trailing_zeros(N, Count) when N band 1 =:= 0 ->
    trailing_zeros(N bsr 1, Count + 1);
trailing_zeros(_N, Count) ->
    Count.

mantissa(<<Group:7, Rest/bitstring>>) when Rest =/= <<>> ->
    [(Group bsl 1) bor 1 | mantissa(Rest)];
mantissa(Bits) ->
    Padding = 7 - bit_size(Bits),
    <<Group:7>> = <<Bits/bitstring, 0:Padding>>,
    [Group bsl 1].
```

### Results of the prototype

Results of 2026-12-23 on macOS with OTP 28 (erts 16.2). The test code is
not part of this repository.

| Check | Bound | Result |
|---|---|---|
| Order and equality of two random keys against the runtime | 4,848,000 pairs from 8 processes in 2 VMs. The VMs created the atoms of the test in opposite orders | No difference |
| Order of two maps with up to 90 keys | 40,000 pairs | No difference |
| Planted defect: a type byte after each number | The same two checks, 4 processes | Each process found a difference |
| `[users, 123456, <<"profile">>, name]` | One key | 28 bytes. `term_to_binary/1` gives 37 bytes |
| Time to encode the same key | 200,000 calls | 0.8 us for each key |

- The random keys have the three kinds of key, numbers near the limits of
  the float precision, denormalised floats, large integers, improper
  lists, bitstrings and Unicode atoms.
- The test does not use the unsupported terms.

### Comparison with sext

[sext](https://github.com/uwiger/sext) is a library with the same goal.
The table is from a reading of its source on 2026-12-23. sext was not
run.

| Case | Erlang | sext |
|---|---|---|
| `[1.0, a]` and `[1, b]` | The first key is lower, because `1 == 1.0` and `a < b` | The first key is higher, because the encoding of `1` is below that of `1.0` |
| `[1]` and `[1.0]` | Equal | Two encodings |
| Two maps of the same size | Compares every key, then the values | Has each key followed by its value |
| An atom with a character above 255 | Valid | Raises `badarg` |

The documentation of sext states the difference for integers and floats.
sext keeps the two types apart so that a decoder returns the original
term.

### Work before use

1. Write the decoder, and test that the decoder returns the original key
   with the rule of "Original key".
2. Add the comparison with the runtime as a property test in `test/`.
3. Run the property test on each release of OTP that redwall supports. A
   change of the order after data is on a disk makes the files invalid.
4. Consider a shorter format for small integers. The format cannot change
   after its first use without a new version of the files.

## 2. The storage engine

### The log on a disk

An engine on a disk does not make a commit durable alone. A member keeps its
log in memory, and the recovery resets the database after the loss of every
member. The following changes are necessary first:

1. A member writes each record to a segment file, and answers a push after the
   sync. One sync serves every push that waits. `peace_storage_wal` and
   `peace_writer` of peace are examples of the record format and of the group
   commit.
2. A member syncs the epoch of a lock before it answers the lock. Otherwise, a
   member that restarts could accept a push of an ended epoch.
3. A member has an identity that is valid after a restart. The coordinated
   state has the process of a member today.
4. The recovery waits for the members with a log on a disk, and does not reset
   the database after their loss.
5. A StorageServer reads an old record from its segment files, so the memory of
   its log has a limit.

A process other than the StorageServer writes the segment files. The sync of a
record then does not wait for the writes of the record before it to the store.

### Structure

```
Proxy --> log (segment files) --> MVCC window (ETS, versions above D)
                                     |
                                     | flush, up to the oldest version
                                     v
                               level 0 files --> level 1 --> ... --> level N
                               (sorted, immutable, named by the manifest)
```

`D` is the durable version: every write at or below `D` is in synced
files that the synced manifest names.

| Part | Contents |
|---|---|
| MVCC window | The versions above `D`, in ETS, with sets, clears and range tombstones |
| Sorted file | Entries in the order of the encoded keys. The file does not change after its creation |
| Manifest | The files of each level, `D`, the generation of the database and the version of the format |
| Block cache | Blocks of the files as binaries, in ETS, with a limit in bytes |
| Reader processes | A pool. Each process owns the file descriptors that it reads |
| Compaction processes | Merge files and write new files |

The engine has no write-ahead log. After a crash, the StorageServer
applies the records above `D` from its segment files again.

### Rules

| Rule | Statement | Reason |
|---|---|---|
| E1 | A flush contains only versions at or below the oldest version of the MVCC window | No read needs an older version of a key in the files. The oldest version is at or below the Known Committed Version, so no recovery discards a write in the files. The engine has no rollback |
| E2 | The files and their directory are synced before the manifest names the files | After a crash, the manifest names only complete files |
| E3 | The StorageServer removes a record from the log only if the LSN is at or below `D` | The log keeps each record that a restart needs |
| E4 | The StorageServer publishes the new files before it removes their versions from the window | A read that looks in the window first and takes the list of files afterwards finds each write |
| E5 | A range tombstone of a file removes entries of older files only | The flush applies the clears to the sets of the same flush, so the order inside one transaction is not needed in the file |
| E6 | A compaction removes a tombstone only if no older file overlaps it | An older value would become visible again |
| E7 | The name of a file is not used a second time | A cached block and an open descriptor always belong to one file |
| E8 | After a failed write or a failed sync, the StorageServer stops and does not try the sync again | The contents of the file are not known |

### Sorted file

| Section | Contents |
|---|---|
| Data blocks | Entries of the form encoded key, version, kind (set or clear), value and optional original key. Each block has a prefix compression of its keys, a table of offsets and a CRC |
| Range tombstones | Begin, end and version |
| Bloom filter | Over the encoded keys, in blocks that the cache can load alone |
| Index | The last key and the position of each data block |
| Footer | Positions of the sections, first and last key, lowest and highest version, format version, CRC |

- A value is the result of `term_to_binary/1`. A merge copies the bytes
  and does not decode the value.
- Compression uses the module `zstd` of OTP 28.
- A file of level 1 or higher has a key range that overlaps no other file
  of its level. A later shard can then move as a set of files.

### Write path

1. The StorageServer applies a record to the window. A clear writes a
   tombstone and does not read the engine. A clear of a range writes one
   range tombstone, not one row for each key.
2. When the window has enough bytes at or below the oldest version, a
   flush process writes the newest version of each key in that range to a
   level 0 file.
3. The flush process syncs the file and the directory.
4. The manifest gets one record with the new file and the new `D`, and is
   synced.
5. The StorageServer publishes the new list of files, and then removes
   the versions at or below `D` from the window.

The manifest is a log of changes, with a complete copy at times. It can
use the format of `peace_storage_wal`.

### Read path

1. Look in the window for the newest version at or below the read
   version, including the range tombstones.
2. If the window has no answer, take the published list of files.
3. For each file that can contain the key, from the newest to the oldest,
   check the range tombstones and the Bloom filter, then read the block
   from the cache.
4. If the block is not in the cache, ask a reader process for it.
5. Compare the read version with the oldest version again, as a direct
   read does today.

**Slow reads.** The process of the StorageServer does not read a data file. A
slow read would delay the records that it applies. A client on the node can
perform steps 1 to 3 and 5 in its own process. It needs a reader process for
step 4: on OTP 28, a call of `file:pread/3` from a process that did not open
the raw file fails with `not_on_controlling_process`.

**Cached blocks.** A cached block is one large binary, so a lookup in ETS does
not copy its contents. The reader decodes only the keys that its search
visits.

**Removed files.** If a file was removed after step 2, the read starts again
from step 1.

**Range reads.** A range read merges the window and the files. It has a limit
in bytes and returns a continuation.

### Compaction

The first version has partitioned levels. Each level is about 10 times the
size of the level above it. The estimate for the rewritten bytes is 10 to 30
times the bytes of the new data. At 10 MB/s of new data, the merge has a rate
of 100 to 300 MB/s. No measurement exists.

If the rate is too high for Erlang, the first alternative is tiered
compaction, which rewrites less and gives a read more files. The second
alternative is a separate file for large values.

A StorageServer that is a member delays its answer to a record when the bytes
of the window or the bytes that wait for compaction are above a limit. A commit
waits for every member, so this delay limits the commits of the cluster.

### Start and copy

1. The StorageServer reads the manifest and deletes each file that the
   manifest does not name.
2. It compares the generation with the coordinated state. With another
   generation, it removes its data.
3. It applies the records above `D` from its segment files.
4. It continues as a follower. If a member has removed the records above its
   version, it copies from the member.

A copy sends a fixed set of files. The member does not delete these files
until the copy ends or its time limit expires. The new StorageServer then
applies the log from the `D` of the copy, and the member keeps these
records for the time of the copy. The member keeps no old version in its
window for the copy.

A block with a wrong CRC stops the StorageServer. An operator, or a later
rule, removes the data, and the StorageServer copies from a member.

### Limits of memory

| Memory | Limit |
|---|---|
| MVCC window | Bytes. The limit delays the commits |
| Block cache | Bytes. Bloom filters and indexes are in the cache |
| Log of a StorageServer | Bytes. Older records are read from segment files |
| Range read | Bytes for each answer |
| Compaction | One block for each input file, and one output block |

A Bloom filter of 10 bits for each key has 1.25 GB for 1 billion keys, so
the filters cannot all be in memory on every node.

### First values for the benchmarks

| Value | Start |
|---|---|
| Data block | 16 KiB |
| File | 64 MiB |
| Ratio between levels | 10 |
| Level 0 files before a compaction | 4 |
| Bloom filter | 10 bits for each key |

### Interface

The behaviour `redwall_storage_engine` changes. The window moves to the
StorageServer, and the engine has one version of each key.

| Function | Purpose |
|---|---|
| `open(Options)` | Opens the files and returns the store and `D` |
| `flush(Store, Changes, Version)` | Writes the changes and returns after `Version` is durable |
| `view(Store)` | The list of files for a reader |
| `get(View, Key)` | One key |
| `range(View, Begin, End, Options)` | A page of rows and a continuation |
| `pin(Store)`, `unpin(Store, Pin)` | Keep the files of a copy |
| `ingest(Store, Files, Version)` | Store the files of a copy |
| `clear(Store)` | Remove all data |

The coordinated state records the engine and the format version, and a
StorageServer with another engine does not start in the cluster.

### Verification

The engine performs its writes with the functions of `file` that
`eta_transform` replaces, on `raw` handles. The simulated disk of eta then
applies torn writes, lost writes, lost directory entries and failed
operations.

| Level | Check |
|---|---|
| Property test | The order of the encoded keys against the order of the runtime |
| Property test | A merge and a read of files against a simple model in memory, with sets, clears and range tombstones |
| Model | `formal/Recovery.tla` with the restart of a member, a durable and a volatile version of its log, and the durable version `D` |
| Simulation | Kills at each step of a flush, of a compaction and of a change of the manifest, and the stop of every node |
| Simulation | Direct reads during a flush, with preemption points |
| Strict serializability | The histories of runs with this engine, with Porcupine |

Each check needs a planted defect that it finds:

| Planted defect | Rule or requirement |
|---|---|
| A member answers a push before the sync | The log, 1 |
| A member does not sync its lock | The log, 2 |
| A flush contains a version above the oldest version | E1 |
| The manifest is synced before its files | E2 |
| The directory is not synced | E2 |
| A record above `D` is removed from the log | E3 |
| The window is reduced before the files are published | E4 |
| A compaction removes a tombstone above an older file | E6 |
| The Bloom filter uses `erlang:phash2/1` of the term | Equal keys |

An entry is added to `VERIFIED.md` only after its check passes. The
assumptions `A4` and `A5` of that file change with a log on a
disk.

### Limitations

- Each StorageServer has every key. The capacity of a cluster is the disk
  of one node until the key space has shards.
- OTP has no `io_uring`, no direct I/O and no `mmap`. The page cache of
  the operating system has a second copy of some blocks.
- On macOS, `file:datasync/1` is a write barrier according to the
  documentation of eta. It does not wait for permanent storage. A claim
  about the loss of power is possible on Linux only.
- The simulated disk of eta does not change stored bytes. A test must
  plant a damaged block.
- A data file is not encrypted.

### Order of the work

1. Run the benchmarks of [section 4](#4-rocksdb-as-a-benchmark-reference)
   with a prototype of the merge and of the block read.
2. Write the log of a member on a disk.
3. Move the MVCC window to the StorageServer, with range tombstones.
4. Write the sorted file, the manifest, the flush and the start.
5. Write the read path and the block cache.
6. Write the compaction.
7. Write the copy of files.

Steps 2 and 3 are useful with every result of step 1.

## 3. The compaction port

The port is an external program that merges sorted files. redwall does
not build it unless the condition below is true.

### Condition

Build the port only if all of these statements are true:

1. The compaction in Erlang does not reach the target write rate, or it
   raises the latency of commits or reads above the target.
2. A profile shows that the time is in the merge, and not in the disk.
3. Tiered compaction and separate files for large values do not solve the
   problem.

### Reasons for a port

| Subject | Port | NIF |
|---|---|---|
| Crash of the native code | Ends the port. The compaction starts again | Ends the Erlang VM |
| Cost of a call | One message for each compaction, so the cost is small | Smaller, with no benefit here |
| Schedulers | The merge uses no scheduler of the VM | Needs dirty schedulers |

The key encoding makes the port simple. The port compares bytes, copies
values without decoding them, and contains no rule of the Erlang term
order.

### Protocol

The port is started with `open_port/2` and the options
`{spawn_executable, Path}`, `{packet, 4}`, `binary` and `exit_status`.

| Message | Direction | Contents |
|---|---|---|
| `merge` | To the port | Request number, input files from the newest to the oldest, output directory, names for the output files, target file size, whether tombstones can be removed, rate limit in bytes per second |
| `progress` | From the port | Request number, bytes read and written |
| `done` | From the port | Request number, and for each output file its name, size, first and last key, number of entries and CRC |
| `failed` | From the port | Request number and reason |

### Rules

1. The port reads immutable files and creates new files. It does not
   change or delete a file, and it does not read or write the manifest.
2. The port syncs each output file before `done`, because the port
   receives the errors of its writes.
3. Erlang checks the footer and the size of each output file, syncs the
   directory, and writes the manifest.
4. If the port exits or sends `failed`, Erlang deletes the output files
   and starts the merge again. After repeated failures, Erlang performs
   the merge itself.
5. The Erlang merge stays in redwall. It is the default, the reference for
   the tests, and the merge of the simulation.

### Verification of the port

- **Comparison.** For random input files, the entries of the output of the
  port are equal to the entries of the output of the Erlang merge. The
  test compares decoded entries, because two versions of zstd can write
  different bytes.
- **Kill.** A test kills the port during a merge, and the data stays
  readable and complete.
- **Damaged input.** The port answers `failed` for a block with a wrong
  CRC.
- **Fuzzing.** The parser of the port runs with damaged files.

The simulation of eta does not cover the port. `VERIFIED.md` must state
this under "Not verified".

### Open decisions

- The language of the port: Rust or C.
- The distribution of the program: a build on the node, or compiled files
  for each platform.

## 4. RocksDB as a benchmark reference

RocksDB shows what a mature LSM reaches on the same computer with the
same work. redwall does not use RocksDB to store data.

### Restrictions

- The dependency is in the profile `bench` of `rebar.config` only.
- No module in `src/` calls RocksDB, and no value of `storage_engine`
  selects it.
- A result of RocksDB is a reference and not a requirement. It is not a
  reason to replace the engine without a new decision.

### Equal conditions

| Condition | Value for both |
|---|---|
| Keys | The encoding of section 1 |
| Values | The same binaries |
| Write-ahead log | Off. The log of redwall has this function |
| Block size, Bloom filter, compression | The same values |
| Block cache | The same number of bytes |
| Compaction threads | The same number |
| Data size | About 10 times the block cache, and larger than the memory that is available to the page cache |
| Computer | Linux with NVMe. A result of macOS is not used for a decision |

RocksDB is called from Erlang through a NIF, so its results include the
cost of the calls. The native benchmark program of RocksDB gives a second
reference without that cost.

### Benchmarks

| Benchmark | Measurements | Decision |
|---|---|---|
| Merge of sorted files, values of 100 bytes, 1 KiB and 10 KiB | MB/s for each scheduler, garbage collection | Compaction method, and the port |
| Read of one key, block in the cache and not in the cache | p50, p99, reads per second | Block size and block format |
| Read of 100 keys in a range | p50, p99 | Number of levels |
| Sustained writes until the size of the data is stable | MB/s, rewritten bytes for each new byte, disk space for each byte of data | Compaction method |
| Commits during a compaction | p50 and p99 of a commit, with and without the merge | Limit of the compaction rate |
| Clear of a range of 1 million keys, then reads of the range | Time of the clear, latency of the reads | Range tombstones |
| Sync of a log segment, by the size of the batch | p50, p99, commits per second | Batch time of the Proxy |
| Start after a crash | Seconds until the first read, by the size of the log | Size of a flush |

RocksDB has no equivalent for the benchmarks of the commits and of the
log. These have no reference value.

Each result records the computer, the disk, the kernel, the file system,
the versions of OTP and RocksDB, the options and the date. A run is long
enough for the compaction to reach a stable state.

## Open questions

- Which structure holds the range tombstones of the window, so that a
  direct read finds them without a search of every tombstone?
- How long can a copy keep files and log records before it is stopped?
- Does a database with the kind `any` accept only the supported keys on
  this engine, or does the engine refuse that kind?
- Does the engine remove damaged data without an operator?
