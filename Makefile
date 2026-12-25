.PHONY: all compile test mutations coordinators coordinators-erlfdb layers registry-dst etx-mutations etx-dst quick dst dst-serial porcupine trace bench tlc tlc-long

all: compile

compile:
	rebar3 compile

# Unit tests of redwall, without the applications in coordinators/.
test:
	rebar3 eunit

# Shows that the unit tests that an entry of VERIFIED.md names can fail. See
# test/mutations.sh.
mutations:
	test/mutations.sh

# The tests of the applications in coordinators/. This target downloads the
# dependencies of these applications, such as peace and ra. The tests of
# redwall_postgres start a PostgreSQL server of their own, and need its
# programs. PG_BIN names their directory if the tests do not find it. The option
# `--app' of rebar3 does not run a test module without a source module of
# the same name, so the target names the directories of the tests.
coordinators:
	rebar3 as coordinators eunit --dir=coordinators/redwall_peace/test,coordinators/redwall_postgres/test,coordinators/redwall_ra/test

# The tests of coordinators/redwall_erlfdb. The compilation needs the client
# of FoundationDB. The tests start a server of their own, and need the
# programs fdbserver and fdbcli. FDBSERVER and FDBCLI name the programs if
# the tests do not find them.
coordinators-erlfdb:
	rebar3 as coordinators_erlfdb eunit --dir=coordinators/redwall_erlfdb/test

# The unit tests of the applications in layers/. This target downloads
# peace, which keeps the coordinated state of the tests. The option
# `--module' names the test modules of etx, because rebar3 does not find
# layers/etx/test with `--dir'. For redwall_tuple it runs the tests in the
# source and redwall_tuple_tests. A test of etx starts three Erlang nodes and
# needs epmd.
layers:
	rebar3 as layers eunit --dir=layers/redwall_registry/test --module=redwall_tuple,etx_tests,etx_backend_tests,etx_nodes_tests

# The simulation of layers/redwall_registry. This target needs eta.
registry-dst:
	dst/run.sh -s registry

# Shows that the unit test that an entry of layers/etx/VERIFIED.md names can
# fail. See layers/etx/test/mutations.sh.
etx-mutations:
	layers/etx/test/mutations.sh

# The simulation of layers/etx. This target needs eta.
etx-dst:
	dst/run.sh -s etx

# The quick form of the simulation, for use during a change: about 1 seed
# in 10 of each test without a planted defect. `make dst' is the check
# before a commit.
quick:
	dst/run.sh -q

# Deterministic simulation with eta. See dst/redwall_dst.erl. A node has
# one scheduler thread, so that the scheduler of eta is the only source of
# the order of the processes. `dst' runs each test in an Erlang node of its
# own, and several nodes at the same time. See dst/run.sh. `dst-serial'
# runs the tests one after another in one node.
dst:
	dst/run.sh

dst-serial:
	ERL_FLAGS="+S 1" rebar3 as dst eunit

# The check of strict serializability with Porcupine, an external checker,
# on the client histories of simulated runs. See
# dst/redwall_dst_porcupine_tests.erl. This target needs eta and Go.
porcupine:
	dst/run.sh -s porcupine

# Trace validation: TLC checks that each simulated run is a behaviour of
# formal/Recovery.tla, and that each simulated run with sessions is a
# behaviour of formal/Session.tla. See dst/redwall_dst_trace.erl and
# dst/redwall_dst_session_trace.erl. This target needs eta and Java.
trace:
	dst/run.sh -s trace

# The benchmark of a cluster of 8 Erlang nodes on this computer. See
# bench/redwall_bench.erl.
bench:
	bench/run.sh

# Model checking with TLC. This target needs Java. formal/README.md states
# which configs a change needs: `formal/check_all.sh resolver' takes about
# 30 seconds, `make tlc' about 20 minutes and `make tlc-long' about 4 hours.
tlc:
	formal/check_all.sh quick

tlc-long:
	formal/check_all.sh long
