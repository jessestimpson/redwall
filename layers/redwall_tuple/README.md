# redwall_tuple

redwall_tuple is the tuple layer of FoundationDB for
[redwall](../../README.md). It encodes an Erlang tuple as a binary, so that
the order of the binaries is the order of the tuples. An application that
comes from erlfdb uses it for the keys of a database with the kind `binary`.

An application that has no data in the format of FoundationDB can use list
keys instead, for example `[users, 42]`. List keys need no encoding. See
"Kinds of key" in [docs/client.md](../../docs/client.md).

## Example

```erlang
Db = redwall:open(#{cluster => main, keys => binary}),
ok = redwall:transactional(Db, fun(Tx) ->
    redwall:set(Tx, redwall_tuple:pack({<<"users">>, 42}), alice)
end),
{Begin, End} = redwall_tuple:range({<<"users">>}),
Users = redwall:transactional(Db, fun(Tx) ->
    [{redwall_tuple:unpack(Key), Value} || {Key, Value} <- redwall:get_range(Tx, Begin, End)]
end).
```

## Installation

The application has no dependencies. In `rebar.config`:

```erlang
{deps, [
    {redwall_tuple,
        {git_subdir, "https://github.com/jessestimpson/redwall.git", {branch, "main"},
            "layers/redwall_tuple"}}
]}.
```

## Differences from erlfdb

- The modules are derived from `erlfdb_tuple` and `erlfdb_float` of erlfdb
  1.2.3 (Apache License 2.0). The encoding, the exported functions and the
  reasons of the errors are the ones of erlfdb.
- The tag of an error is `redwall_tuple_error`. The tag of erlfdb is
  `erlfdb_tuple_error`.

## Versionstamps

`pack_vs/1,2` encodes a tuple with one incomplete versionstamp.
`redwall:set_versionstamped_key/3`, `redwall:set_versionstamped_value/3` and
`redwall:set_versionstamped_key_value/3` take the result as a key or as a value.
The versionstamp of the transaction replaces the incomplete one at the commit:

```erlang
Key = redwall_tuple:pack_vs({<<"log">>, redwall_versionstamp:incomplete()}),
ok = redwall:set_versionstamped_key(Tx, Key, Entry).
```

`redwall_tuple:unpack/1` of the committed key returns the tuple with the
versionstamp.

## Limitations

- The application has no subspaces and no directory layer.

## Verification

Example-based tests cover the encoding: `make layers` in the repository of
redwall. No entry of [VERIFIED.md](../../VERIFIED.md) covers it.
