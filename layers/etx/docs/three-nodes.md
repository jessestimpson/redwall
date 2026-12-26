# Example with three nodes

This example runs in `rebar3 as layers shell --sname etx`, in the root
directory of the repository of redwall. The node of the shell is
the first node. The example starts two more Erlang nodes on the same
computer with the module `peer` of Erlang/OTP, and the three nodes run
etx with the same cluster. The node of the shell needs a name, because
the three nodes use Erlang distribution.

```erlang
%% Two more nodes on this computer. The shell controls each of them
%% through its standard input and output.
Args = ["-setcookie", atom_to_list(erlang:get_cookie()), "-pa" | [P || P <- code:get_path(), filelib:is_dir(P)]],
Start = fun() ->
    {ok, Peer, Node} = peer:start(#{name => peer:random_name(), connection => standard_io, args => Args}),
    {Peer, Node}
end,
[{P2, N2}, {P3, N3}] = [Start(), Start()],

%% The same configuration on each node: one cluster with three
%% coordinators. The node of the shell is the first of the three nodes.
Cluster = #{coordinators => [{etx_c, Node} || Node <- [node(), N2, N3]], fresh => true},
[begin
     ok = peer:call(Peer, application, set_env, [etx, clusters, #{default => Cluster}]),
     {ok, _} = peer:call(Peer, application, ensure_all_started, [etx])
 end || Peer <- [P2, P3]],
%% `rebar3 shell' has started etx on this node without a cluster.
_ = application:stop(etx),
ok = application:set_env(etx, clusters, #{default => Cluster}),
{ok, _} = application:ensure_all_started(etx),

%% A table that this node opens is a table of every node.
T = etx:open(accounts),
true = etx:insert(T, {alice, 10}),
[{alice, 10}] = peer:call(P2, etx, lookup, [T, alice]),
11 = peer:call(P3, etx, update_counter, [T, alice, 1]),
[{alice, 11}] = etx:lookup(T, alice),

%% An update on this node takes about 150 us. The update is one
%% transaction, and it is consistent across the cluster in that time: when
%% the call returns, a read on any node returns the new value.
12 = etx:update_counter(T, alice, 1),
[{alice, 12}] = peer:call(P2, etx, lookup, [T, alice]),
[{alice, 12}] = peer:call(P3, etx, lookup, [T, alice]),

%% The third node stops. This node and the second node continue with the
%% table.
ok = peer:stop(P3),
13 = etx:update_counter(T, alice, 1),
[{alice, 13}] = peer:call(P2, etx, tab2list, [T]),

ok = peer:stop(P2).
```
