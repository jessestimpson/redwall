%% This module is the eta harness for the transaction system of redwall.
%% The harness starts the system, runs a workload of commits, recoveries and
%% kills against it, and checks invariants after every step.
%%
%% == Simulated system ==
%%
%% <ul>
%% <li>The coordinated state is one `redwall_cstate_local' process, or a
%%   peace cluster (see "Runs with a peace cluster"). The process applies one value at a time,
%%   which is the register with atomic operations of
%%   `formal/Recovery.tla'.</li>
%% <li>The process of an epoch, a recovery and a StorageServer read the
%%   process of each LogServer from the coordinated state. Two simulated
%%   nodes connect with the first message between them.</li>
%% <li>A `recover' operation starts the process of a new epoch
%%   (`redwall_epoch'), which does the work of the Sequencer, of the
%%   Resolver and of the Proxy. This is the work of a ClusterController. In these runs the harness does
%%   this work at times that the seed selects, so two recoveries overlap
%%   more often than with a ClusterController.</li>
%% <li>A recovery recruits 3 LogServers. The harness kills up to 2 of
%%   them. The statistic `epochs_with_two_killed_logs' has the number of
%%   the epochs with 2 killed LogServers.</li>
%% <li>A run has 1, 2 or 3 StorageServers. Each one sends each request
%%   to a LogServer again every 1 s of the virtual clock.</li>
%% <li>The run has the simulated network of eta. The coordinated state,
%%   the StorageServer, each Sequencer, each Proxy, each Resolver and each
%%   LogServer run on a simulated node of their own. All clients share one node. The network
%%   policy of the run delays messages between two nodes. A message is lost
%%   only when the connection between its two nodes ends.</li>
%% <li>A LogServer starts on its own node, through `erpc' from the node
%%   of the process of the epoch.</li>
%% </ul>
%%
%% == Runs with a peace cluster ==
%%
%% With the config `cstate => peace', the coordinated state is a peace
%% cluster in the place of the `redwall_cstate_local' process:
%%
%% <ul>
%% <li>The cluster has 3 servers, each on a simulated node of its own,
%%   with majority quorums, an election time limit of 50 ms and a
%%   heartbeat of 10 ms. peace is compiled with the parse transform of
%%   eta in the `dst' profile.</li>
%% <li>The first `recover' operation starts the servers, and a process
%%   that forms the cluster (`peace:form_cluster/3').</li>
%% <li>The machine of the servers is `redwall_dst_machine', which applies
%%   the values with `redwall_cstate' and records the state of the
%%   highest index that a server has applied. The harness reads that
%%   state for the invariants.</li>
%% <li>Each server has the configuration of `redwall_peace': it
%%   keeps its data in the write-ahead log of peace, on the simulated
%%   disk of eta (`disk => true' of the run).</li>
%% <li>`{kill_coordinator, R}' kills the node of one server that runs, or
%%   of every server that runs in 1 operation of 4, after the cluster has
%%   formed. The kill is a crash of the disk of the node. The next
%%   `recover' operation starts each killed server again with its
%%   data.</li>
%% <li>The invariant `coordinators_agree': no two servers have two states
%%   of the coordinated state for one index of the log of peace.</li>
%% <li>The planted defect `unsynced_coordinators': a server never syncs
%%   its files (`redwall_dst_nosync_io').</li>
%% <li>`{partition, R1, R2}' can cut a node of a server off. A cut can
%%   leave the cluster without a majority until the next `heal'.</li>
%% <li>A call to the cluster can end without an answer after peace has
%%   decided its value. The `redwall_cstate_local' process has this case
%%   only for a lost answer.</li>
%% <li>Every process names the coordinators with the `persistent_term'
%%   `redwall_dst_client:term_key()' of its simulated node, as a process of
%%   the application does. The harness writes the first list to the term
%%   of the VM, which a simulated node reads until the node writes a term
%%   of its own. A read of the coordinated state writes the list of the
%%   state to the term of the node.</li>
%% <li>The process that forms the cluster calls `redwall_peace:form/2',
%%   which also writes the list of the coordinators to the coordinated
%%   state.</li>
%% </ul>
%%
%% == Runs with changes of the coordinators ==
%%
%% With the configs `cstate => peace' and `coordinator_changes => true',
%% 1 operation in 25 is `{change_coordinators, R}'. The operation does
%% nothing before the cluster has formed, and nothing while an earlier
%% change or replacement runs. Otherwise it does one of two things:
%%
%% <ul>
%% <li>A change, for an even `R'. The harness starts a new coordinator
%%   `redwall_coordinator_K' on a new node `coordinator_K', and a process
%%   on the node `clients' that calls `redwall_peace:change/3' with
%%   a list in which the new coordinator takes the place of one member.
%%   The removed coordinator keeps running until a `kill_coordinator'
%%   operation kills it. A `recover' operation does not start it
%%   again.</li>
%% <li>A replacement, for an odd `R'. The harness kills the node of a
%%   member that runs and starts the member again in an empty directory.
%%   A process on the node `clients' then calls
%%   `redwall_peace:replace/3'.</li>
%% </ul>
%%
%% A change does nothing while the term of a worker node that runs has
%% another list than the list of the last change, as an operator waits
%% until every node has learned the list. The statistic
%% `coordinator_change_waits' counts these operations. A worker node that
%% is cut off delays the next change until the node has read the
%% coordinated state again.
%%
%% The process tries again every 50 ms until the call returns `ok'. The
%% harness then writes the new list to the term of the VM, as an operator
%% writes it to the configuration with which every node starts the
%% cluster. A worker node that starts
%% after that point starts with the new list. `check_final/2' of a run
%% with ClusterControllers checks at the end of the run:
%%
%% <ul>
%% <li>`coordinator_change_done' - no change and no replacement still
%%   runs.</li>
%% <li>`coordinator_members' - after each change, the leader of the peace
%%   cluster reported the new list as its members.</li>
%% <li>`coordinator_list' - the list of the coordinated state has the
%%   members of the last change.</li>
%% <li>`coordinators_learned' - the term of each worker node that runs has
%%   the list and the number of changes of the coordinated state.</li>
%% </ul>
%%
%% == Runs with ClusterControllers ==
%%
%% With the config key `controller', ClusterControllers recruit the
%% Sequencers:
%%
%% <ul>
%% <li>The first `recover' operation starts 8 worker nodes: 4 of the class
%%   `stateless', of which 3 have a candidate for the ClusterController,
%%   and 4 of the class `log'. Each worker has `poll_ms' of 200 ms. A
%%   ClusterController recruits with at least 3 workers.</li>
%% <li>Each later `recover' operation starts a new worker node for each
%%   killed worker node, and asks the ClusterController for a recovery
%%   (`redwall_cluster_controller:force_recovery/1').</li>
%% <li>`kill_log', `kill_sequencer', `kill_proxy' and `kill_resolver' kill
%%   the worker node of one role of that kind that runs. The kill stops
%%   every role on the node, and the candidate if the node has one.</li>
%% <li>The harness kills a worker node only if the number of killed
%%   LogServers of each epoch is then below the number of LogServers of
%%   the epoch.</li>
%% <li>The ClusterController recruits again after the failure of a role,
%%   and a candidate wins an election after the failure of the
%%   leader.</li>
%% <li>After the last operation, the harness removes every cut, replaces
%%   every killed worker node (`repair/2'). The run continues until the checks of `check_final/2'
%%   hold, for at most the settle steps of the run. The suite uses 20,000
%%   settle steps.</li>
%% <li>With the config `watches', the workload of the run has watches.
%%   With the config `late_watches', the harness also starts watches
%%   after the last operation. See "Runs with late watches".</li>
%% </ul>
%%
%% The invariants of the other runs hold in these runs. These runs have
%% one more invariant, `one_leader': no two ClusterController processes
%% are the leader of one term. `check_final/2' checks at the end of a run:
%%
%% <ul>
%% <li>`leader' - the ClusterController of the coordinated state runs and
%%   is the leader.</li>
%% <li>`stale_leader' - no other process is a leader.</li>
%% <li>`epoch' - the leader has the current epoch of the coordinated
%%   state, and the process of the epoch runs.</li>
%% <li>`worker_db_info' - each worker that runs has the information of
%%   the leader about the database.</li>
%% <li>`log_copies' - the number of nodes with a LogServer of the current
%%   epoch is 3, or the number of the workers that run if it is
%%   lower.</li>
%% <li>`late_commit' and `watch_fires' - in a run with the config
%%   `late_watches'. See "Runs with late watches".</li>
%% </ul>
%%
%% == Runs with three worker nodes ==
%%
%% With the config `workers => three', the first `recover' operation starts
%% 3 worker nodes of the class `unset', each with a candidate, and a
%% ClusterController recruits with 1 worker. An epoch can have its
%% LogServers on fewer nodes than the workers allow. The ClusterController
%% widens the epoch after 300 ms (see "Widening" in `redwall_cluster_controller').
%% The statistic `widenings' has the number of these recoveries.
%%
%% == Runs with the pop ==
%%
%% With the config keys `controller' and `pop', the LogServers discard
%% records (see "Pop" in `redwall_cluster_controller'):
%%
%% <ul>
%% <li>The harness records each StorageServer in the list of the
%%   coordinated state, under the name of its place. A new StorageServer
%%   of a place replaces the killed one in the list, as the StorageServer
%%   of a node that starts again does.</li>
%% <li>The ClusterController sends a pop when the list has 2
%%   StorageServers or more. A run with 1 StorageServer has no pop.</li>
%% <li>The StorageServer of the place 3 is not in the list. The
%%   LogServers can discard a record that it has not stored. It then
%%   copies the data from another StorageServer.</li>
%% <li>A StorageServer of the place 3 that starts after a kill finds no
%%   peer at its first question, and reads the log from the start. A
%%   LogServer answers that it has discarded the first records, and the
%%   StorageServer then copies from a peer.</li>
%% <li>The harness kills a StorageServer only if another StorageServer
%%   runs with a version above 0 that is at or above the version of the
%%   first one. A StorageServer keeps its data in memory, so the
%%   discarded records are lost when every StorageServer with them
%%   stops.</li>
%% <li>The harness keeps the LSN of the record of each client from the
%%   records of the LogServers at each check, because a LogServer does
%%   not keep a discarded record.</li>
%% <li>In a run with the config `watch_clears', the harness also keeps
%%   the changes of the keys of the watches from the records of the
%%   LogServers at each check. See "Runs with clears of the keys of the
%%   watches".</li>
%% </ul>
%%
%% == Runs with watches ==
%%
%% With the config key `watches', the workload has watches (see "Watches"
%% in `redwall'). The value of the key is `true' or `live'.
%%
%% <ul>
%% <li>1 operation in 4 is `{watch, R1, R2}', in the place of a
%%   transaction. A client creates a watch on one of 2 keys, which are
%%   not the keys of the transactions. 2 clients in 3 set the key to the
%%   value `{watch, C}' in the transaction of the watch. The other
%%   clients read the key. Without the config `watch_clears', no client
%%   clears a key of a watch, and each client writes its own value, so
%%   the value of a key never changes back.</li>
%% <li>The client waits for the future of its watch. When the future is
%%   ready, the client reads the key in a new transaction.</li>
%% <li>The invariant `watch_change': the read after a ready future
%%   returns another value than the value of the watch. A run with the
%%   config `watch_clears' has another statement of `watch_change'.</li>
%% <li>The invariant `watch_error': the future of a watch whose commit
%%   failed has the error of the commit, and the future of a watch whose
%%   commit succeeded has no error.</li>
%% <li>With `watches => true', a StorageServer answers `timed_out' to a
%%   watch after 300 ms, a request of a watch has a time limit of 1,000
%%   ms, and a client waits for its future for 3,000 ms.</li>
%% <li>With `watches => live', a StorageServer and a request of a watch
%%   have no time limit, and a client waits without a limit. A watch then
%%   becomes ready only after the answer of a StorageServer that the
%%   value differs. `check_final/2' checks `watch_fires': the future of
%%   every watch is ready, if an acknowledged transaction set the key of
%%   the watch at a commit version above the version of the watch. A run
%%   with the config `watch_clears' has another statement of
%%   `watch_fires'. The run continues until the check holds, for at most
%%   the settle steps of the run. This config is for runs without
%%   faults.</li>
%% <li>The planted defect `watch_no_trigger': a StorageServer does not
%%   read the key of a watch when it applies a record. `watch_fires'
%%   finds it.</li>
%% <li>The planted defect `watch_no_verify': the client does not read the
%%   key after the answer of a StorageServer. A StorageServer answers
%%   for a record that a recovery discards, and `watch_change' finds the
%%   ready future.</li>
%% </ul>
%%
%% == Runs with clears of the keys of the watches ==
%%
%% With the config `watch_clears => true', in a run with the config
%% `watches', clients clear the keys of the watches:
%%
%% <ul>
%% <li>1 client in 3 with a watch sets the key to the value `{watch, C}',
%%   1 client in 3 reads the key, and 1 client in 3 clears the key. Each
%%   client creates the watch in the same transaction. The value of the
%%   watch of a client that clears the key is `not_found'.</li>
%% <li>The value of a key changes back to `not_found': one client sets
%%   the key, and another client clears the key. A client whose watch has
%%   the value `not_found' can therefore read `not_found' after the
%%   future of the watch is ready. The future of such a watch can also
%%   stay not ready after a set of the key, if another transaction clears
%%   the key before the client has read the key. See the guarantees in
%%   "Watches" in `redwall'.</li>
%% <li>The harness keeps the changes of the 2 keys of the watches from
%%   the records of the LogServers at each check
%%   (`remember_watch_records/2'). A kept change has the LSN of the
%%   record, the epoch of the LogServer, and the value of the key after
%%   the record. The value of the key after a record is the result of the
%%   mutations of the transactions of the record, in their order.</li>
%% <li>The harness does not use a kept change of a record that a recovery
%%   discarded (`watch_history/3'). The harness treats a record as
%%   discarded in two cases. In the first case, the record is on a
%%   LogServer of an ended epoch, and its LSN is above the end version of
%%   that epoch. In the second case, the LSN is above the end version of
%%   an ended epoch and below the first version of the next epoch.</li>
%% <li>The value of a key at a version `X' is the value after the kept
%%   change with the highest LSN at or below `X' that the harness uses.
%%   Without such a change, the value is `not_found'.</li>
%% <li>The invariant `watch_change' in these runs: when the future of a
%%   watch is ready, the read after it returns another value than the
%%   value of the watch, or the key has another value than the value of
%%   the watch at a version `X' with `Version =< X' and
%%   `X =< ReadVersion'. `Version' is the version of the watch, and
%%   `ReadVersion' is the read version of the read. The client records the
%%   value and the read version of the read, and the harness decides
%%   (`watch_rereads/2').</li>
%% <li>`watch_fires' in these runs with `watches => live': at the end of
%%   the run, two statements hold. First, each StorageServer that runs
%%   has a version at or above the commit version of every watch whose
%%   transaction set or cleared the key. Second, the future of a watch is
%%   ready, if a StorageServer that runs has a version at or above the
%%   version of the watch, and the value of the key at the version of that
%%   StorageServer differs from the value of the watch
%%   (`watch_fires/2').</li>
%% <li>The second statement follows the StorageServer and the client. A
%%   StorageServer answers a watch when the value of the key after an
%%   applied record differs from the value of the watch. The client then
%%   reads the key. If the read returns the value of the watch, the
%%   client sends the watch again. A watch whose future is not ready is
%%   therefore a request in a StorageServer whose value of the key is the
%%   value of the watch. The first statement prevents a run that ends
%%   before the StorageServers have applied the changes.</li>
%% <li>The statement of `watch_fires' of the runs without clears does not
%%   hold in these runs. The future of a watch with the value `not_found'
%%   can stay not ready after an acknowledged set of the key.</li>
%% <li>`watch_fires' finds the planted defect `watch_no_trigger' in these
%%   runs: a StorageServer has another value of the key than the value of
%%   a watch whose future is not ready. `watch_change' finds the planted
%%   defect `watch_no_verify' in these runs with faults: the read returns
%%   the value of the watch, and the key has no other value up to the
%%   read version.</li>
%% <li>The statistics `watches_ready_set', `watches_ready_read' and
%%   `watches_ready_clear' count the ready futures of each kind of
%%   transaction. `watch_keys_changed_back' counts the changes that gave a
%%   key the value that it had before the previous change.
%%   `watches_changed_back' counts the reads after a ready future that
%%   returned the value of the watch. `watches_waiting_after_change'
%%   counts the watches whose future is not ready at the end of the run
%%   after a change of the key to another value.</li>
%% </ul>
%%
%% == Runs with late watches ==
%%
%% With the config `late_watches => true', the harness starts watches
%% after it has stopped the faults. The config needs the configs
%% `controller', `last_op', `watches => true' and `watch_clears => true'.
%% A run with late watches can have the config `pop'.
%%
%% <ul>
%% <li>Until the last operation, the run is a run with ClusterControllers
%%   and with the workload of `watches => true' and of `watch_clears': a
%%   request of a watch has a time limit of 1,000 ms, and a client waits
%%   for its future for 3,000 ms.</li>
%% <li>A StorageServer of these runs has no time limit for a watch, and
%%   does not answer `timed_out'. A StorageServer takes the time limit at
%%   its start. With a time limit, the client reads the key after each
%%   answer `timed_out', and the future of a late watch becomes ready
%%   without an answer of a StorageServer that the value differs. No
%%   check then finds the planted defect `watch_no_trigger'.</li>
%% <li>After the last operation, `repair/2' also asks the
%%   ClusterControllers for a recovery. The epoch of the time of the
%%   faults can have a LogServer without a record that a disconnect lost.
%%   Such an epoch gives read versions and commits no transaction.</li>
%% <li>`repair/2' then starts 4 clients with a late watch
%%   (`redwall_dst_client:late_watch/3'). 2 of them use the first key of
%%   the watches, and 2 use the second key. The seed selects the kind of
%%   each transaction: a set, a read or a clear of the key. A late client
%%   has no time limit for a request of a watch and for its future. It
%%   runs its transaction again after an error, until the commit
%%   succeeds.</li>
%% <li>`repair/2' also starts 2 clients with a late change
%%   (`redwall_dst_client:late_change/4'), one for each key. A client
%%   with a late change waits until the 4 late watches have a committed
%%   transaction. It then sets its key to its own value `{watch, C}',
%%   and runs the transaction again after an error. A late change
%%   therefore has a commit version above the version of each late watch
%%   of its key, and another value than the value of each late watch.</li>
%% <li>`check_final/2' checks `late_commit': each of the 6 late clients
%%   has a committed transaction.</li>
%% <li>`check_final/2' checks `watch_fires' for the late watches, with
%%   the two statements of "Runs with clears of the keys of the watches".
%%   First, each StorageServer that runs has a version at or above the
%%   commit version of every late change, and of every late watch whose
%%   transaction set or cleared the key. Second, the future of a late
%%   watch is ready, if a StorageServer that runs has a version at or
%%   above the version of the watch, and the value of the key at the
%%   version of that StorageServer differs from the value of the
%%   watch.</li>
%% <li>The run continues until the checks of `check_final/2' hold, for at
%%   most the settle steps of the run.</li>
%% <li>`watch_fires' does not check a watch from the time of the faults.
%%   A client of that time stops to wait after 3,000 ms.</li>
%% <li>`watch_change' and `watch_error' hold for every watch of the run,
%%   also for the late watches.</li>
%% <li>`watch_fires' finds the planted defect `watch_no_trigger' in these
%%   runs: the future of a late watch is not ready after a late
%%   change.</li>
%% <li>The statistics `late_watches', `late_changes' and
%%   `late_watches_ready' count the late watches and the late changes
%%   with a committed transaction, and the ready futures of the late
%%   watches. `late_changes_above' counts the late changes with a commit
%%   version above the version of every late watch of their key.
%%   `late_retries' counts the failed attempts of the late clients.</li>
%% </ul>
%%
%% == Runs with mixed keys ==
%%
%% With the config `keys => mixed', the 4 keys of the workload are terms
%% of 4 types. The default is `keys => binary': the 4 keys are
%% binaries.
%%
%% <ul>
%% <li>The 4 keys are, in the order of Erlang terms: the number `1', the
%%   atom `k', the tuple `{k, 3}' and the binary `<<"k4">>'. The upper
%%   bound of the read ranges and of the cleared ranges is the binary
%%   `<<"k5">>'.</li>
%% <li>The number key has the 2 forms `1' and `1.0', and the tuple key
%%   has the 2 forms `{k, 3}' and `{k, 3.0}'. The 2 forms of a key are
%%   equal (`==') and not identical (`=:='). redwall treats them as one
%%   key (see "Equal keys" in `redwall_storage'). The random number of a
%%   client selects one form of each of the 2 keys. The client uses these
%%   forms for its reads, its writes and the bounds of its ranges. Two
%%   clients then use 2 forms of one key.</li>
%% <li>A StorageServer returns the key of the last write that it has
%%   applied. A read of a range can therefore return a key in another
%%   form than the form of the client, and 2 reads at one read version
%%   can return one key in 2 forms.</li>
%% <li>The harness and the client compare the canonical forms of keys
%%   (`redwall_dst_client:canon/1'): the canonical form of `1.0' is `1'.
%%   A client records the canonical forms of its read keys, of its
%%   written keys and of its cleared keys in the table of the run, and
%%   the canonical forms of the keys of the rows that it read. The
%%   harness uses the canonical form of each key of a StorageServer. The
%%   invariants `no_conflict', `read_value', `replicas_agree' and
%%   `storage_rollback' therefore treat `1' and `1.0' as one key. A client
%%   compares the canonical forms of two results for `select_agrees',
%%   `range_options_agree' and `own_writes'.</li>
%% <li>For `own_writes', a client also reads each key that it set or
%%   cleared in the other form of the key.</li>
%% <li>A run with mixed keys does not have the parts of the workload that
%%   need binary keys:
%%   <ul>
%%   <li>No client calls `redwall:get_key/2', because key selectors need
%%     a database with the kind `list' or `binary'. `range_options_agree'
%%     checks the options `reverse' and `limit' of `get_range/4' in a
%%     database with the kind `any'.</li>
%%   <li>The run has no watches. The config `watches' with
%%     `keys => mixed' is an error.</li>
%%   </ul></li>
%% <li>The statistics `integer_key_reads', `float_key_reads',
%%   `integer_key_writes' and `float_key_writes' count the transactions
%%   that read the number key with `get/2', and the acknowledged
%%   transactions that set it, for each form. `other_form_rows' counts
%%   the rows of the range reads with a key in another form than the form
%%   of the client.</li>
%% <li>The planted defect `no_equal_keys': the Resolver uses the row of a
%%   key or of a bound only if the key of the row and the key are identical
%%   (`equal_keys => false' of `redwall_resolver:resolve/4'). A read of
%%   one form of a key then has no conflict with a write of the other
%%   form. `no_conflict' finds the defect in a run with mixed keys. A run
%%   with binary keys has no two keys that are equal and not identical,
%%   so no invariant finds the defect in such a run.</li>
%% </ul>
%%
%% == Runs with a limit of the commit rate ==
%%
%% With the config `rate => true', the lag of the StorageServers limits the
%% commits (`docs/commit-rate.md'):
%%
%% <ul>
%% <li>Each StorageServer has the storage engine `redwall_dst_slow_engine',
%%   which waits for 40 ms before it writes a record.</li>
%% <li>The process of an epoch has the list of the StorageServers of the
%%   run, a target of 60 ms, a sample every 20 ms, a lowest rate of 10
%%   mutations per second, and a highest wait of 300 ms.</li>
%% <li>7 operations in 10 are `{write, R}': a client writes 1 or 2 keys
%%   without a read.</li>
%% </ul>
%%
%% The invariants of these runs:
%%
%% <ul>
%% <li>`rejected_not_in_log' - no record of a LogServer that runs has a
%%   write of a transaction that the Proxy rejected, for any reason.</li>
%% <li>`commit_answered' - in a run without faults, a Proxy that runs
%%   answers each commit within the time limit of the client, 5,000
%%   ms.</li>
%% </ul>
%%
%% The planted defects are `rate_commit', with which the Proxy commits a
%% transaction that it rejected, and `rate_lose', with which the Proxy
%% loses a waiting transaction. The statistic `delayed' counts the
%% transactions that waited, and `process_behind' the rejected ones.
%%
%% == Runs with a read version batcher ==
%%
%% With the config `version_batcher => true', the clients of a node ask for
%% their read versions through one process of `redwall_version_batcher' on
%% the node:
%%
%% <ul>
%% <li>The process has a limit of 1 to 4 requests in progress, from the seed
%%   of the run.</li>
%% <li>Operations start more often than in the other runs, so that several
%%   clients of a node ask at the same time.</li>
%% <li>With faults, 1 operation in 50 is `{kill_batcher, R}', which kills the
%%   process of a node. The next client on the node starts another one.</li>
%% </ul>
%%
%% `read_version_order' checks each read version. The planted defect
%% `late_read_version' gives the answer to a request also to the clients that
%% asked after the process sent the request. The statistics
%% `batched_read_versions' and `batched_requests' count the clients and the
%% requests of the processes. They are lower bounds, because the harness
%% reads the numbers after each step and not at a kill.
%%
%% == Workload ==
%%
%% <ul>
%% <li>`recover': start the process of a new epoch.</li>
%% <li>`{transaction, R1, R2}': a client runs one transaction. It gets a
%%   read version from one Proxy, and commits through a Proxy that can be
%%   another one. Between the two steps, the client reads its read keys
%%   from the StorageServer at the read version. The StorageServer has an
%%   MVCC window of 100,000 versions in the runs with an odd seed, and of
%%   5,000,000 versions in the other runs. One client in three then
%%   waits, and commits through the Proxy of the highest epoch that
%%   runs. The client uses the Proxy of the highest epoch in 3 of 4
%%   cases, and any Proxy that runs in the others. A Proxy can belong to an
%%   epoch that has ended. The transaction reads and writes some of 4
%%   keys. 2 transactions in 7 also read a key range. 2 transactions in
%%   11 clear a key range before they write their keys. The 4 keys are
%%   binaries, or terms of 4 types with the
%%   config `keys => mixed' (see "Runs with mixed keys").</li>
%% <li>`{kill_log, R}': kill one LogServer of the current epoch. The
%%   harness kills at most 1 LogServer of each epoch, because the design
%%   tolerates the loss of k - 1 LogServers of an epoch, and a LogServer of
%%   redwall keeps its records in memory.</li>
%% <li>`{kill_sequencer, R}': kill the process of one epoch. The process
%%   can be in the middle of its recovery.</li>
%% <li>`{kill_proxy, R}': kill the process of one epoch whose recovery
%%   has ended.</li>
%% <li>`{kill_resolver, R}': kill the process of one epoch whose recovery
%%   has ended, at most once for each epoch. The three operations are
%%   from the time when the Sequencer, the Proxy and the Resolver were
%%   three processes.</li>
%% <li>`{kill_storage, R}': kill one StorageServer, and start a new
%%   StorageServer without data on a new node. The new StorageServer
%%   copies the data from another StorageServer of the run that has data,
%%   and otherwise reads every record from the LogServers of every epoch
%%   (see "Copy from another StorageServer" in `redwall_storage'). In a run with
%%   several StorageServers, the new StorageServer starts at once after 1
%%   kill in 2, and with the next `recover' operation after the other
%%   kills. A run has 1, 2 or 3
%%   StorageServers, each on a node of its own. The number depends on the
%%   seed. A client reads from the StorageServers of the run through the
%%   client library, which continues with the next StorageServer when one
%%   does not answer. 1 client in 2 runs on the node of a StorageServer
%%   and reads the ETS table of that StorageServer. A kill of the node
%%   also stops these clients. The other clients run on the node
%%   `clients' and read by message. 1 client in 5 reads by message in
%%   every case.</li>
%% <li>`{partition, R1, R2}': cut the connection between two nodes. Each
%%   side receives `noconnection' for its monitors on the other side.</li>
%% <li>`heal': remove every cut.</li>
%% <li>`{disconnect, R1, R2}': end the connection between two connected
%%   nodes. The messages in flight between the two nodes are lost, in both
%%   directions, and each side receives `noconnection' for its monitors on
%%   the other side. The next message between the two nodes connects them
%%   again.</li>
%% </ul>
%%
%% A kill stops every process on the node of the target
%% (`eta_net:kill_node/1').
%%
%% `R' is a random number that selects the target when the operation runs.
%% An operation contains no pid, so that a trace can be replayed.
%%
%% == Invariants ==
%%
%% The harness checks these invariants after every step. The first three
%% are invariants of the model.
%%
%% <ul>
%% <li>`durable' - when an epoch has ended, every LSN that a client
%%   received as committed in that epoch is at or below the Recovery
%%   Version that ended the epoch. This is `Durable' of the model.</li>
%% <li>`unique_versions' - no LSN is acknowledged in two epochs, and no
%%   pair of an LSN and an index in a batch is acknowledged to two
%%   clients. This is `UniqueVersions' of the model.</li>
%% <li>`no_loss' - no recovery ends with `missing_record'.</li>
%% <li>`body_available' - the body of every acknowledged record is on a
%%   LogServer of its epoch that runs, or the record is at or below the
%%   popped version of such a LogServer.</li>
%% <li>`copied' - when a recovery ends an epoch, every LogServer of the new
%%   epoch that runs has the body of every acknowledged record of the
%%   ended epoch above the previous epoch's end version and above the
%%   popped version of the LogServer.</li>
%% <li>`popped_stored' - a StorageServer that runs has a version at or
%%   above the popped version of every LogServer that runs.</li>
%% <li>`no_conflict' - no acknowledged transaction read a key, alone or in
%%   a key range, that another
%%   acknowledged transaction wrote at a commit version above the read
%%   version of the first transaction and below its commit version, or
%%   at its commit version with a lower index in the batch. This is the
%%   guarantee of the Resolver.</li>
%% <li>`read_version_order' - a read version is at or above the commit
%%   version of every transaction that was acknowledged before the client
%%   asked for the read version, in any epoch. The harness checks every
%%   read version that a client received, also when the commit failed. A Proxy of an ended epoch
%%   must not give a read version.</li>
%% <li>`read_value' - a read of a key at a read version returns the write
%%   of the acknowledged transaction with the highest commit version at or
%%   below the read version, and with the highest index among the
%%   transactions of that version, or a write with a higher commit version
%%   at or below the read version whose client received no answer. No
%%   acknowledged transaction wrote or cleared the key between the
%%   returned write and the read version. The read returns `not_found'
%%   only in three cases: no acknowledged transaction wrote the key at or
%%   below the read version, the last acknowledged transaction that
%%   changed the key cleared it, or a transaction without a known result
%%   cleared the key.</li>
%% <li>`storage_rollback' - when the StorageServer has a version of an
%%   epoch, it has no write between the end version of an earlier epoch
%%   and the first version of the epoch after that one. A recovery
%%   discarded every record in that range.</li>
%% <li>`replicas_agree' - two StorageServers have the same writes for each
%%   key, for the versions that both have applied and that are above the
%%   oldest version of both. The writes that a recovery discarded are not
%%   compared, because `storage_rollback' covers them.</li>
%% <li>`select_agrees' - a `redwall:select/4' of a client returned the
%%   result of `ets:match_spec_run/2' on the result of `get_range/3' at
%%   the same read version. A client with a read range evaluates two
%%   match specs on the range.</li>
%% <li>`range_options_agree' - a `redwall:get_range/4' of a client with
%%   the options `reverse' and `limit' returned the rows of `get_range/3'
%%   at the same read version in the reverse order, the first rows, and
%%   the last rows. `redwall:get_key/2' returned the first key at or
%%   above the start of the range, and the last key below its end.</li>
%% <li>`own_writes' - before the commit, the reads of a transaction
%%   return its sets and its clears: `get/2', `get_range/3' and
%%   `select/4' of a snapshot. After a failed commit, `on_error/2' leaves a transaction without a read
%%   version and without a mutation.</li>
%% <li>`watch_change' and `watch_error' - in a run with watches. See
%%   "Runs with watches". A run with the config `watch_clears' has
%%   another statement of `watch_change'. See "Runs with clears of the
%%   keys of the watches".</li>
%% <li>`kcv_below_dv' - in each epoch, the Known Committed Version of
%%   every LogServer that runs is at or below the Durable Version of every
%%   LogServer that runs.</li>
%% <li>`chain' - in each LogServer, the previous LSN of each record is the
%%   LSN of the record before it.</li>
%% </ul>
%%
%% == Runs with sessions ==
%%
%% With the configs `controller', `pop', `last_op' and `sessions => true',
%% each worker holds a session, and each candidate for the
%% ClusterController manages the sessions (see `redwall_session'). The
%% leader reads the database through the StorageServers of the list of
%% the coordinated state, which only a run with the pop has.
%%
%% The times are in milliseconds of the virtual clock:
%%
%% <ul>
%% <li>A worker reads the coordinated state every 50 ms.</li>
%% <li>`timeout_ms' is 200, and `grace_ms' is 500.</li>
%% <li>The mean length of a run of `redwall_dst_tests' is 1044 ms without
%%   faults, 1861 ms with cuts of worker nodes only, and 835 ms with
%%   every fault.</li>
%% </ul>
%%
%% The workload has these operations in addition:
%%
%% <ul>
%% <li>`session_audit': a client on the node `clients' reads the open
%%   sessions at one read version. See
%%   `redwall_dst_client:session_audit/2'.</li>
%% <li>`session_close', with the config `closes => true': a client on a
%%   worker node ends the session of the worker. See
%%   `redwall_dst_client:session_close/2'.</li>
%% <li>`session_cut', in a run with faults: the harness cuts the
%%   connections between a worker node without a ClusterController
%%   process and each node with such a process. The worker runs, and its
%%   registrations do not reach the leader. With `faults => sessions',
%%   this cut is the only fault of the run.</li>
%% </ul>
%%
%% After the last operation, the harness starts a client that performs an
%% audit every 300 ms until the end of the run.
%%
%% A leader reports each committed transaction for the sessions with the
%% event `{sessions, Result}'. The harness records the sessions that the
%% transaction opened and ended. A transaction whose leader stops before
%% the event has no record.
%%
%% The invariants of these runs, after each step (`sessions/1'):
%%
%% <ul>
%% <li>`session_lease' - no worker has a lease that lasts for a session
%%   whose end a leader has reported. The harness reads the fields
%%   `session_id' and `lease_end' of the worker, and compares the lease
%%   with the virtual clock.</li>
%% <li>`session_unique' - no two workers that run have a lease that lasts
%%   for one session, and no two transactions open one session.</li>
%% <li>`session_ended_open' - in each audit, no session is open whose end
%%   a leader reported before the audit started.</li>
%% <li>`session_closed' - after the result `ok' of
%%   `redwall_session:close/2', the lease of the worker does not last, and
%%   a transaction that starts after the result does not read the session
%%   as open.</li>
%% </ul>
%%
%% The check at the end of a run (`sessions_final/1'):
%%
%% <ul>
%% <li>`session_final' - an audit after the last operation has succeeded,
%%   the lease of each worker that runs lasts, and the open sessions of
%%   the last audit are the sessions of the workers that run, each with
%%   the node of its worker. The session of each killed worker has
%%   therefore ended. A worker that a client told to end its session has
%%   received the answer, and is not one of these workers.</li>
%% </ul>
%%
%% Limits of these runs:
%%
%% <ul>
%% <li>The virtual clock is one clock for every node, so the clocks of
%%   two nodes do not differ.</li>
%% <li>No process subscribes to the events of a session.</li>
%% <li>No run has a reset of the database.</li>
%% </ul>
%%
%% == Runs with owned keys ==
%%
%% With the config `owned => true' in a run with sessions, clients also
%% change owned keys (`redwall_session:set_owned/4'). One transaction of
%% the cleanup clears at most 1 owned key in a run with an even seed, and
%% at most 2 in the other runs.
%%
%% The workload has these operations in addition:
%%
%% <ul>
%% <li>`owned_write': a client on a worker node sets or clears 2 to 5 of
%%   24 owned keys in one transaction. See
%%   `redwall_dst_client:owned_write/3'.</li>
%% <li>`owned_take': a client sets keys of a session that is in the list of
%%   a leader for the cleanup, for the session of its own node. See
%%   `redwall_dst_client:owned_take/4'.</li>
%% <li>`kill_cleaner': the harness kills the node of a leader that has a
%%   session in its list for the cleanup.</li>
%% </ul>
%%
%% The harness generates the last two operations only while such a leader
%% runs (`cleaning/1'). After the last operation, the harness starts a late
%% write of owned keys for an ended session.
%%
%% The invariants of these runs, in each audit:
%%
%% <ul>
%% <li>`owned_rows' - each owned key has the ownership row of its owner,
%%   and each ownership row names a key of its session.</li>
%% <li>`owned_abandoned' - each session with an ownership row is open or
%%   has an end record.</li>
%% <li>`owned_kept' - the database has the value of the last set of a key
%%   that was acknowledged before the audit started, if the session of the
%%   set is open and no other client can have changed the key after the
%%   set.</li>
%% </ul>
%%
%% The check at the end of a run (`owned_final/1'):
%%
%% <ul>
%% <li>`owned_final' - the last audit has no end record, and the owner of
%%   each owned key is open.</li>
%% </ul>
%%
%% Limits of these runs, in addition to the limits of the runs with
%% sessions:
%%
%% <ul>
%% <li>No client changes an owned key without the functions of
%%   `redwall_session'.</li>
%% <li>Trace validation does not cover the owned keys, the ownership rows,
%%   the end records or the cleanup.</li>
%% </ul>
%%
%% == Runs with two clusters ==
%%
%% With the configs `controller' and `second_cluster => true', a second
%% cluster `b' runs on the same worker nodes as the first cluster:
%%
%% <ul>
%% <li>The coordinated state of the second cluster is a
%%   `redwall_cstate_local' process on the node `coordinators_b'.</li>
%% <li>Each worker node has a worker of the second cluster, with the
%%   registered name `redwall_cluster:worker(b)', the class and the
%%   candidate of the worker of the first cluster.</li>
%% <li>Each worker node of the class `stateless' has a StorageServer of the
%%   second cluster, with the registered name `redwall_cluster:storage(b)'
%%   and the storage engine `redwall_storage_test_engine'. The
%%   StorageServer registers with the worker, as a StorageServer of the
%%   application does, and copies from the other StorageServers of that
%%   list.</li>
%% <li>The second cluster records its rows in a table of its own.</li>
%% <li>A kill of a worker node stops the roles of both clusters on the
%%   node. The harness kills a worker node only if no epoch of either
%%   cluster then has 2 killed LogServers.</li>
%% <li>3 operations in 50 are `{b_transaction, R}': a client on a worker
%%   node of the second cluster opens the database with
%%   `redwall:open(#{cluster => b})', and increments the key `counter'.
%%   The transaction also reads a key of the workload of the first
%%   cluster and writes the value `{b, C}' to it.</li>
%% <li>After the last operation, `repair/2' starts a final client of the
%%   second cluster. The client waits until every other client of the
%%   second cluster has ended, increments the counter, and reads it.</li>
%% </ul>
%%
%% The invariants of the second cluster:
%%
%% <ul>
%% <li>`isolation' - a read of the second cluster returns no value of the
%%   first cluster.</li>
%% <li>`read_value' with the reason `second_cluster_value' - a read of the
%%   first cluster returns no value of the second cluster.</li>
%% <li>`b_serial' - no two acknowledged increments read the same value of
%%   the counter.</li>
%% </ul>
%%
%% `check_final/2' checks at the end of the run:
%%
%% <ul>
%% <li>`b_live' - the final client of the second cluster has
%%   committed.</li>
%% <li>`b_counter' - the counter that the final client read is at least
%%   the number of acknowledged increments, and above every value that an
%%   acknowledged increment read.</li>
%% </ul>
%%
%% A reset of the second cluster empties its database. `b_serial' and
%% `b_counter' do not apply after a reset. The statistic `b_resets' counts
%% the runs with a reset.
%%
%% == Planted defects ==
%%
%% The config key `mode' selects a defect:
%%
%% <ul>
%% <li>`ack_early' - a Proxy answers a client after 2 of the 3 LogServers
%%   have answered. See `RecoveryAckEarly' in `formal/README.md'.</li>
%% <li>`no_cas' - the coordinated state accepts a write from a Sequencer
%%   whose epoch is not the recovery count. See `RecoveryNoCas'.</li>
%% <li>`no_copy' - a recovery copies no record to the new LogServers.</li>
%% <li>`no_wait' - a StorageServer answers a read at a version that it has
%%   not applied.</li>
%% <li>`one_no_clear' - the second StorageServer of a run does not apply a
%%   clear.</li>
%% <li>`no_elect_cas' - the coordinated state accepts the proposal of a
%%   candidate with any term. This defect violates `one_leader'.</li>
%% <li>`no_monitor_roles' - a ClusterController does not recruit after
%%   the failure of a role. `check_final/2' finds a run that ends without
%%   an epoch.</li>
%% <li>`no_step_down' - a ClusterController stays the leader when the
%%   coordinated state has another term. `check_final/2' finds a run that
%%   ends with two leaders.</li>
%% <li>`no_check' - the Resolver admits every transaction.</li>
%% <li>`no_range_check' - the Resolver does not check the read ranges of a
%%   transaction.</li>
%% <li>`no_batch_check' - the Resolver does not check a transaction
%%   against the earlier transactions of its batch.</li>
%% <li>`no_gap' - the first commit version of an epoch is the Recovery
%%   Version plus 1. The Resolver of the new epoch then admits a
%%   transaction with a read version of the previous epoch.</li>
%% <li>`no_report' - a Proxy does not report a committed LSN to the
%%   Sequencer.</li>
%% <li>`no_confirm' - a Proxy gives a read version without the
%%   confirmation that its epoch is live.</li>
%% <li>`no_rollback' - the StorageServer keeps the writes above the end
%%   version of an epoch.</li>
%% <li>`no_write_range' - the Resolver does not record the write ranges of
%%   a transaction, so a clear of a key range gives no conflict.</li>
%% <li>`no_clear' - the StorageServer does not apply a clear.</li>
%% <li>`no_window_check' - the StorageServer answers a read below its
%%   oldest version, after it has removed older versions.</li>
%% <li>`no_push_order' - a LogServer stores a record whose previous
%%   record has not arrived. A Proxy has two records on the way at the
%%   same time when it closes a batch while an earlier batch is in
%%   progress: with `batch_depth' above 1, or when the time of the batch
%%   ends. `chain' finds the record.</li>
%% <li>`no_copy_rows' - a StorageServer that copies from another
%%   StorageServer stores no row of the copy. It then has the version of
%%   the copy without its data.</li>
%% <li>`late_read_version' - see "Runs with a read version batcher".</li>
%% <li>`rate_commit' and `rate_lose' - see "Runs with a limit of the commit
%%   rate".</li>
%% <li>`row_before_history' - the storage engine `ets' changes the row of
%%   a key before it stores the older version of the key. A direct read
%%   between the two writes does not find the older version. A run finds
%%   the defect only with the option `preempt' of eta. See "Runs with
%%   preemption points" in `redwall_dst_tests'.</li>
%% <li>`version_before_rows' - a StorageServer publishes the version of a
%%   record before it writes the rows of the record. A direct read
%%   between the two finds the version and not the rows. A run finds the
%%   defect only with the option `preempt' of eta.</li>
%% <li>`watch_no_trigger' and `watch_no_verify' - see "Runs with
%%   watches", "Runs with clears of the keys of the watches" and "Runs
%%   with late watches".</li>
%% <li>`no_equal_keys' - the Resolver does not treat two keys that are
%%   equal and not identical as one key. See "Runs with mixed
%%   keys".</li>
%% <li>`no_list_write' - a change of the coordinators changes the members
%%   of the peace cluster and does not write the list to the coordinated
%%   state. See "Runs with changes of the coordinators".</li>
%% <li>`fixed_coordinators' - each worker uses the first list of the
%%   coordinators of the run, and never learns a change.</li>
%% <li>`no_apply_wait' - a replacement of a coordinator returns when the
%%   leader has decided the final configuration, without the wait until
%%   every coordinator has applied it.</li>
%% <li>`wrong_cluster' - a client of the second cluster opens the database
%%   of the first cluster. See "Runs with two clusters".</li>
%% <li>`pop_no_limit' - the pop version of the ClusterController is the
%%   highest version of a StorageServer, and a LogServer discards the
%%   records without the limit of its Known Committed Version. A recovery
%%   then cannot copy a record that it must copy.</li>
%% <li>`session_long_lease' - the lease of a worker lasts 3000 ms, which
%%   is above the `grace_ms' of 500 of the ClusterController. See "Runs
%%   with sessions".</li>
%% <li>`session_no_fence' - the transaction of a ClusterController for
%%   the sessions does not compare the term of the database with its
%%   term, and a leader does not step down.</li>
%% <li>`session_no_end' - a leader ends no session.</li>
%% <li>`session_close_held' - a worker that ends its session keeps its
%%   lease.</li>
%% <li>`session_close_answer' - a worker that ends its session accepts an
%%   answer with a session.</li>
%% <li>`session_close_early' - a leader answers a request for the end of a
%%   session at the start of its transaction.</li>
%% <li>`owned_no_end_record' - the end of a session writes no end record.
%%   See "Runs with owned keys".</li>
%% <li>`owned_no_check' - the transaction of a client that sets an owned
%%   key does not read the key of the session.</li>
%% <li>`owned_keep_row' - a client that takes an owned key keeps the
%%   ownership row of the earlier owner.</li>
%% <li>`owned_clear_record' - each transaction of the cleanup clears the
%%   end record.</li>
%% <li>`owned_clear_foreign' - `owned_keep_row', and the cleanup does not
%%   compare the owner of a key with its session. The audit does not check
%%   `owned_rows'.</li>
%% <li>`owned_no_cleanup' - a leader performs no cleanup.</li>
%% <li>`no_widening' - a ClusterController does not widen an epoch. See
%%   "Runs with three worker nodes".</li>
%% </ul>
%%
%% == Limitations ==
%%
%% <ul>
%% <li>Without the config `cstate => peace', the coordinated state is one
%%   process that is never killed.</li>
%% <li>A run without the config `coordinator_changes' has no change of the
%%   members of the peace cluster, and no server is replaced. A run with
%%   it has one change or replacement at a time, and keeps 3 members.</li>
%% <li>A killed process does not start again. A LogServer has no disk.</li>
%% <li>The application start and `redwall:open/0' are not in the run. A
%%   client names its Proxy and its StorageServers.</li>
%% <li>A client does not run a transaction again after an error. It calls
%%   `redwall:on_error/2' and ends.</li>
%% <li>The network loses no message on a connection that lasts. Erlang
%%   distribution runs on TCP, which loses messages only when the
%%   connection ends.</li>
%% <li>redwall does not send a message to a LogServer again. A record that
%%   a disconnect lost stops the commits of the epoch until the next
%%   recovery.</li>
%% <li>The virtual clock advances only when no process can run. The
%%   time-outs of calls and the time limit of the lock fire only then.</li>
%% <li>A run with mixed keys has no key selector and no watch. See "Runs with mixed keys".</li>
%% <li>In a run with mixed keys, the keys with 2 forms are the number
%%   `1' and the tuple `{k, 3}'. The workload has no list key and no map
%%   key with 2 forms.</li>
%% <li>A run with late watches has no answer `timed_out' of a
%%   StorageServer to a watch, because its StorageServers have no time
%%   limit for a watch.</li>
%% <li>In a run with faults, `watch_fires' checks the late watches only.
%%   No check requires the future of a watch from the time of the faults
%%   to become ready.</li>
%% <li>The late watches and the late changes are on the node `clients'.
%%   A run has 4 late watches and 2 late changes. A late change is a set
%%   of the key. No late change is a clear.</li>
%% <li>In a run with clears of the keys of the watches, the harness does
%%   not decide `watch_change' for a ready future whose client could not
%%   read the key in 10 attempts.</li>
%% <li>`watch_change' with clears can use a record that a recovery
%%   discarded, in one case: the ended epoch has the end version 0, and a
%%   LogServer of a recovery that did not write the coordinated state has
%%   the record. The check then accepts a read that it should not accept.
%%   The check reports no violation for this reason.</li>
%% </ul>
-module(redwall_dst).

-behaviour(eta_harness).

-export([init/2, processes/1, generate/2, execute/2, check/1, check_final/2, settle_done/1, terminate/1]).
-export([labels/1, describe/1, describe_op/1]).
-export([stats/0, reset_stats/0]).
%% For `redwall_dst_trace'.
-export([cstate/1, logs/1]).

-define(STATS, redwall_dst_stats).

%% The gap between the Recovery Version and the first commit version of an
%% epoch: the default of `max_versions_in_flight'.
-define(EPOCH_GAP, 100000000).

%% The numbers of the late watches and of the late changes of a run with
%% the config `late_watches'. See "Runs with late watches".
-define(LATE_WATCHES, 4).
-define(LATE_CHANGES, 2).

%% ---------------------------------------------------------------------------
%% eta_harness
%% ---------------------------------------------------------------------------

%% Names the processes of the system that do not label themselves: the
%% coordinated state, the process of each epoch, each LogServer and each
%% StorageServer. A client and a recovery label themselves (see
%% `redwall_dst_client'). eta calls this function once, after the run.
labels(#{tab := Tab, cstate := CState}) ->
    Own =
        case CState of
            {local, Pid} -> [{Pid, cstate}];
            _ -> []
        end,
    Epochs = [Pid || [_N, Pid] <- lists:sort(ets:match(Tab, {{sequencer, '$1'}, '$2'})), is_pid(Pid)],
    Logs = lists:sort([Pid || [_Id, Pid] <- ets:match(Tab, {{log, '$1'}, '$2'})]),
    Storages = [{Pid, {storage, Slot}} || [Slot, Pid] <- ets:match(Tab, {{storage_started, {'$1', '_'}}, '$2'})],
    maps:from_list(
        Own ++
            [{Pid, {epoch, I}} || {I, Pid} <- lists:enumerate(Epochs)] ++
            [{Pid, {log, I}} || {I, Pid} <- lists:enumerate(Logs)] ++
            Storages
    ).

%% Describes the workload of a run for a page of `eta_explore'. The config key
%% `workload' names a workload that has its own description.
%% `redwall_dst_tests:happy_path/1' sets it.
describe(Config = #{workload := happy_path}) ->
    #{
        title => <<"Happy path">>,
        text =>
            <<
                "A recovery starts epoch 1: one Sequencer, Proxy and Resolver process and 3 LogServers. "
                "Clients then run 3 transactions. Each transaction gets a read version, reads from a "
                "StorageServer, and commits through the Proxy. No network faults, no kills. Invariants "
                "are checked after every step."
            >>,
        facts => facts(Config)
    };
describe(Config = #{workload := conflict}) ->
    #{
        title =>
            case maps:get(mode, Config, correct) of
                correct -> <<"Conflict">>;
                Mode -> <<"Conflict, planted defect: ", (atom_to_binary(Mode))/binary>>
            end,
        text =>
            <<
                "A recovery starts epoch 1. Then 2 clients start at the same time. Each client gets a read "
                "version, reads key k1 by message to a StorageServer, writes key k1, and commits through "
                "the Proxy. The Resolver must reject the second commit, because the first commit wrote k1 "
                "after the read version of the second. No network faults, no kills."
            >>,
        facts => facts(Config)
    };
describe(Config) ->
    #{
        title => title(maps:get(mode, Config, correct)),
        text => iolist_to_binary(lists:join(" ", [S || S <- sentences(Config), S =/= <<>>])),
        facts => facts(Config)
    }.

title(correct) -> <<"redwall simulation">>;
title(Mode) -> <<"Planted defect: ", (atom_to_binary(Mode))/binary>>.

sentences(Config) ->
    [
        <<"Recoveries start new epochs. Clients run transactions against the current epoch.">>,
        flag(Config, faults, true, <<"Faults: LogServer, Sequencer, Proxy, Resolver and StorageServer kills, partitions, disconnects.">>),
        flag(Config, controller, false, <<"ClusterControllers recruit the roles of each epoch.">>),
        flag(Config, pop, false, <<"LogServers discard records that every StorageServer has stored.">>),
        flag(Config, rate, false, <<"The StorageServers are slow, and their lag limits the commits.">>),
        flag(Config, version_batcher, false, <<"The clients of a node share requests for read versions.">>),
        flag(Config, watches, false, <<"Clients set watches on keys.">>),
        case maps:get(cstate, Config, local) of
            peace -> <<"The coordinated state is a peace cluster of 3 servers.">>;
            _ -> <<>>
        end,
        flag(Config, coordinator_changes, false, <<"The workload changes the coordinators and replaces coordinators that lose their data.">>),
        flag(Config, second_cluster, false, <<"A second cluster runs on the worker nodes, with the storage engine redwall_storage_test_engine.">>),
        case maps:get(mode, Config, correct) of
            correct -> <<>>;
            Mode -> <<"Planted defect: ", (atom_to_binary(Mode))/binary, " (see redwall_dst). Expect an invariant to fail.">>
        end,
        <<"Invariants are checked after every step.">>
    ].

flag(Config, Key, Default, Sentence) ->
    case maps:get(Key, Config, Default) of
        false -> <<>>;
        _ -> Sentence
    end.

facts(Config) ->
    maps:without([workload, history, trace, session_trace], Config).

%% Describes one operation for a page of `eta_explore'. `R', `R1' and `R2' are
%% random numbers from 1 to 1000 that select a process or a key, not indexes.
describe_op(recover) ->
    <<"Recover: start a new epoch and recruit 3 LogServers">>;
describe_op({transaction, _R1, _R2}) ->
    <<"New client runs a transaction: get a read version, read, commit">>;
describe_op({write, _R}) ->
    <<"New client writes 1 or 2 keys without a read, and commits">>;
describe_op({conflict, _R}) ->
    <<"2 clients start at the same time. Each reads key k1 and writes key k1">>;
describe_op({watch, _R1, _R2}) ->
    <<"New client sets a watch on a key">>;
describe_op({kill_log, _R}) ->
    <<"Kill a LogServer of the current epoch">>;
describe_op({kill_sequencer, _R}) ->
    <<"Kill the process of an epoch (Sequencer)">>;
describe_op({kill_proxy, _R}) ->
    <<"Kill the process of a recovered epoch (Proxy)">>;
describe_op({kill_resolver, _R}) ->
    <<"Kill the process of a recovered epoch (Resolver)">>;
describe_op({kill_batcher, _R}) ->
    <<"Kill the read version batcher of a node">>;
describe_op({kill_storage, _R}) ->
    <<"Kill a StorageServer and start an empty one">>;
describe_op({change_coordinators, R}) when R rem 2 =:= 0 ->
    <<"Change the coordinators: a new coordinator in the place of one member">>;
describe_op({change_coordinators, _R}) ->
    <<"Replace a coordinator: its node stops, and it starts again without its data">>;
describe_op({b_transaction, _R}) ->
    <<"New client of the second cluster increments the counter">>;
describe_op({kill_coordinator, _R}) ->
    <<"Crash the node of a peace server of the coordinated state">>;
describe_op({partition, _R1, _R2}) ->
    <<"Partition two nodes">>;
describe_op({disconnect, _R1, _R2}) ->
    <<"End the connection between two nodes, which connect again">>;
describe_op(heal) ->
    <<"Heal all partitions">>.

check_peace_dst() ->
    lists:foreach(
        fun(Module) ->
            Options = proplists:get_value(options, Module:module_info(compile), []),
            case lists:member({d, 'DST'}, Options) of
                true -> ok;
                false -> error({compiled_without_dst, code:which(Module)})
            end
        end,
        [peace_server, redwall_peace]
    ).

init(Seed, Config) ->
    Mode = maps:get(mode, Config, correct),
    %% The MVCC window of the StorageServer is 100,000 versions in the runs
    %% with an odd seed: the versions of 100 ms of the virtual clock. In
    %% the other runs it is the default of 5,000,000 versions.
    Window =
        case Seed rem 2 of
            1 -> 100000;
            0 -> 5000000
        end,
    %% The modules in dst/ are not part of the redwall application, so
    %% `preload => [redwall]' does not load them.
    {module, _} = code:ensure_loaded(redwall_dst_client),
    {module, _} = code:ensure_loaded(redwall_dst_history),
    %% A peace compiled without DST runs outside the scheduler of eta, and
    %% the checks of the coordinated state then see too little.
    ok = check_peace_dst(),
    Tab = ets:new(redwall_dst, [public, ordered_set]),
    %% Whether the LogServers discard records. See "Runs with the pop".
    _ = maps:get(pop, Config, false) andalso ets:insert(Tab, {pop, true}),
    %% Whether the lag of the StorageServers limits the commits. See "Runs
    %% with a limit of the commit rate".
    _ = maps:get(rate, Config, false) andalso begin
        {module, _} = code:ensure_loaded(redwall_dst_slow_engine),
        ets:insert(Tab, {rate, case maps:get(faults, Config, true) of false -> calm; _ -> faults end})
    end,
    %% Whether the clients of a node share a read version batcher. The row has
    %% the options of the processes. See "Runs with a read version batcher".
    Batcher = maps:get(version_batcher, Config, false),
    _ = Batcher andalso ets:insert(Tab, {version_batcher, #{depth => 1 + Seed div 2 rem 4, late => Mode =:= late_read_version}}),
    %% Whether the workload has watches: `false', `true' or `live'. See
    %% "Runs with watches".
    Watches = maps:get(watches, Config, false),
    _ = Watches =/= false andalso ets:insert(Tab, [{watches, Watches}, {mode, Mode}]),
    %% Whether clients with a watch clear the key of the watch. See "Runs
    %% with clears of the keys of the watches".
    WatchClears = maps:get(watch_clears, Config, false),
    true = not WatchClears orelse Watches =/= false,
    _ = WatchClears andalso ets:insert(Tab, {watch_clears, true}),
    %% Whether the harness starts late watches after the last operation.
    %% See "Runs with late watches".
    Late = maps:get(late_watches, Config, false),
    true = not Late orelse (Watches =:= true andalso WatchClears andalso maps:get(controller, Config, false) andalso is_integer(maps:get(last_op, Config, undefined))),
    _ = Late andalso ets:insert(Tab, {late_watches, true}),
    %% The keys of the workload: `binary' or `mixed'. See "Runs with mixed
    %% keys". A run with mixed keys has no watches, because a read range
    %% of mixed keys contains the keys of the watches.
    Keys = maps:get(keys, Config, binary),
    true = Keys =:= binary orelse (Keys =:= mixed andalso Watches =:= false),
    _ = Keys =:= mixed andalso ets:insert(Tab, {keys, mixed}),
    %% Whether the workers hold sessions. See "Runs with sessions". The
    %% row has the planted defect of the run.
    Sessions = maps:get(sessions, Config, false),
    true = not Sessions orelse (Watches =:= false andalso maps:get(controller, Config, false) andalso maps:get(pop, Config, false) andalso is_integer(maps:get(last_op, Config, undefined))),
    _ = Sessions andalso ets:insert(Tab, [{sessions, Mode}, {cleanup_batch, 1 + Seed rem 2}]),
    %% Whether the clients write owned keys. See "Runs with owned keys".
    Owned = maps:get(owned, Config, false),
    true = not Owned orelse Sessions,
    _ = Owned andalso ets:insert(Tab, {owned, true}),
    %% An ETS table of the caller for trace validation, of the kind
    %% `ordered_set'. See `redwall_dst_trace'.
    _ = [ets:insert(Tab, {trace, Table}) || Table <- [maps:get(trace, Config, undefined)], Table =/= undefined],
    %% Trace validation of the sessions. See `redwall_dst_session_trace'.
    _ = maps:get(session_trace, Config, false) andalso ets:insert(Tab, {session_trace, true}),
    Cas = #{cas => Mode =/= no_cas, elect_cas => Mode =/= no_elect_cas},
    %% The topology is declared before any process creates a monitor.
    CState =
        case maps:get(cstate, Config, local) of
            local ->
                {ok, Local} = redwall_cstate_local:start(Cas),
                ok = eta_net:place(coordinators, [Local]),
                true = ets:insert(Tab, {{node, coordinators}, true}),
                {local, Local};
            peace ->
                %% A peace cluster of 3 servers, each on a node of its
                %% own. The first `recover' operation starts the servers,
                %% because a process on a simulated node starts only in a
                %% step of the scheduler.
                {module, _} = code:ensure_loaded(redwall_dst_machine),
                {module, _} = code:ensure_loaded(redwall_dst_nosync_io),
                ok = clear_dir(disk_dir()),
                ok = redwall_dst_machine:configure(Cas#{tab => Tab}),
                Ids = redwall_dst_client:coordinator_ids(),
                Nodes = [Node || {_Name, Node} <- Ids],
                [ok = eta_net:place(Node, []) || Node <- Nodes],
                [true = eta_net:with_node(A, fun() -> eta_net:connect_node(B) end) || A <- Nodes, B <- Nodes, A < B],
                true = ets:insert(Tab, [{{node, Node}, true} || Node <- Nodes]),
                %% The list of the coordinators in the configuration of every
                %% node, as `redwall:start_cluster/2' writes it. See "Runs with changes
                %% of the coordinators".
                ok = persistent_term:put(redwall_dst_client:term_key(), {0, Ids}),
                true = ets:insert(Tab, [{coordinator_ids, Ids}, {members, Ids}, {environment, 0}]),
                {peace, Tab, Ids}
        end,
    ok = eta_net:place(clients, []),
    true = ets:insert(Tab, {{node, clients}, true}),
    %% The worker nodes. See "Runs with three worker nodes".
    WorkerNodes = maps:get(workers, Config, eight),
    true = WorkerNodes =:= eight orelse maps:get(controller, Config, false),
    _ = WorkerNodes =:= three andalso ets:insert(Tab, {min_workers, 1}),
    %% The second cluster of a run with two clusters. See "Runs with two
    %% clusters".
    Second = maps:get(second_cluster, Config, false),
    true = not Second orelse maps:get(controller, Config, false),
    _ =
        Second andalso
            begin
                {module, _} = code:ensure_loaded(redwall_storage_test_engine),
                TabB = ets:new(redwall_dst_b, [public, ordered_set]),
                {ok, LocalB} = redwall_cstate_local:start(#{cas => true, elect_cas => true}),
                ok = eta_net:place(coordinators_b, [LocalB]),
                ets:insert(Tab, [{second_cluster, TabB, LocalB}, {{node, coordinators_b}, true}])
            end,
    %% 1, 2 or 3 StorageServers, each on a node of its own. The first
    %% `recover' operation starts them, because a process on a simulated
    %% node starts only in a step of the scheduler.
    Count = Seed div 2 rem 3 + 1,
    true = ets:insert(Tab, [{{storage_down, Slot}, -1} || Slot <- lists:seq(1, Count)]),
    {ok, #{
        tab => Tab,
        cstate => CState,
        storage_count => Count,
        mode => Mode,
        window => Window,
        faults => maps:get(faults, Config, true),
        watches => Watches,
        rate => maps:get(rate, Config, false),
        version_batcher => Batcher,
        watch_clears => WatchClears,
        late_watches => Late,
        sessions => Sessions,
        owned => Owned,
        closes => maps:get(closes, Config, false),
        cleaning => Owned,
        seed => Seed,
        %% Whether ClusterControllers recruit the Sequencers of the run.
        controller => maps:get(controller, Config, false),
        workers => WorkerNodes,
        %% Whether the workload cuts connections. With `controllers', it
        %% cuts connections between nodes with a ClusterController
        %% process only.
        partitions => maps:get(partitions, Config, true),
        %% The number of the last operation of the run, or `undefined'.
        last_op => maps:get(last_op, Config, undefined),
        %% An ETS table of the caller for the client history of the run,
        %% or `undefined'. See `redwall_dst_history'.
        history => maps:get(history, Config, undefined),
        coordinators_started => false,
        %% Whether the workload changes and replaces coordinators. See
        %% "Runs with changes of the coordinators".
        coordinator_changes => element(1, CState) =:= peace andalso maps:get(coordinator_changes, Config, false),
        %% Whether the run has a second cluster. See "Runs with two
        %% clusters".
        second_cluster => Second,
        %% The workload that `generate/2' follows: `random', or `conflict'
        %% for the two clients of `redwall_dst_tests:conflict/2'.
        workload => maps:get(workload, Config, random),
        %% Every process that an operation started, oldest first.
        ops => [],
        %% The number of operations that the run has executed.
        n => 0
    }}.

%% The coordinated state, and the operation processes in the order of
%% their start. The scheduler adopts the Sequencers, the
%% Proxies, the LogServers and the StorageServers as children of the
%% processes that start them.
processes(S = #{cstate := {local, CState}, ops := Ops}) ->
    [CState | second_cstate(S) ++ [Pid || Pid <- Ops, is_process_alive(Pid)]];
processes(S = #{ops := Ops}) ->
    second_cstate(S) ++ [Pid || Pid <- Ops, is_process_alive(Pid)].

%% The `redwall_cstate_local' process of the second cluster, in a run with
%% two clusters.
second_cstate(#{tab := Tab}) ->
    [LocalB || {second_cluster, _TabB, LocalB} <- ets:lookup(Tab, second_cluster)].

%% Starts the StorageServer of the place `Slot'. `N' is the number of the
%% operation, and `Generation' is the number of StorageServers of the
%% place before this one. A new StorageServer has no data. It reads every
%% record from the LogServers of every epoch. The StorageServer runs on
%% the node `storage_Slot_N'. After a kill, an operation process on that
%% node calls this function, and the StorageServer starts on the node of
%% that process.
%%
%% With the planted defect `one_no_clear', the StorageServer of the place
%% 2 does not apply a clear. A run with one StorageServer has no defect.
start_storage(Tab, CState, {Mode, Window}, {Slot, N}, Generation) ->
    %% This module is not compiled with the parse transform of eta, so it
    %% calls eta_log in the place of the macro ETA_LABEL.
    ok = eta_log:label(storage_starter),
    ok = redwall_dst_client:join(Tab, Mode),
    {ok, Storage} = redwall_storage:start(#{
        coordinators => redwall_dst_client:coordinators(CState),
        %% The other StorageServers of the run that run. A StorageServer
        %% that starts after a kill copies the data from one of them, if
        %% one of them has data.
        peers => fun() ->
            %% In a run with the pop, a StorageServer of the place 3 that
            %% starts after a kill finds no peer at its first question. It
            %% then reads the log from the start, and a LogServer answers
            %% that it has discarded the first records. A StorageServer
            %% whose peers with data do not answer at its start is in the
            %% same state.
            First = ets:update_counter(Tab, {peer_questions, self()}, 1, {{peer_questions, self()}, 0}) =:= 1,
            case First andalso Slot =:= 3 andalso Generation > 0 andalso ets:member(Tab, pop) of
                true ->
                    bump(starts_from_log_after_pop),
                    [];
                false ->
                    [Peer || Peer <- storages(Tab), Peer =/= self(), is_process_alive(Peer)]
            end
        end,
        poll_ms => 100,
        engine =>
            case ets:member(Tab, rate) of
                true -> redwall_dst_slow_engine;
                false -> ets
            end,
        mvcc_window => Window,
        rollback => Mode =/= no_rollback,
        check_window => Mode =/= no_window_check,
        clear => Mode =/= no_clear andalso not (Mode =:= one_no_clear andalso Slot =:= 2),
        wait => Mode =/= no_wait,
        copy_rows => Mode =/= no_copy_rows,
        history_first => Mode =/= row_before_history,
        rows_first => Mode =/= version_before_rows,
        %% The limit of a removal of older versions. The default is never
        %% reached, because a run has few writes. With a limit of 1,
        %% versions wait for their removal. The StorageServer of the place
        %% 2 has the default.
        remove_changes =>
            case Slot of
                2 -> 1000;
                _ -> 1
            end,
        watch_trigger => Mode =/= watch_no_trigger,
        %% The time limit of a watch. See "Runs with watches" and "Runs
        %% with late watches".
        watch_timeout_ms =>
            case {ets:lookup(Tab, watches), ets:member(Tab, late_watches)} of
                {[{watches, live}], _} -> infinity;
                {[{watches, true}], true} -> infinity;
                {[{watches, true}], false} -> 300;
                {[], _} -> 30000
            end
    }),
    Node = redwall_dst_client:storage_node({Slot, N}),
    true = ets:insert(Tab, [{{storage_started, {Slot, N}}, Storage}, {{storage, Slot}, Storage, Generation, Node}]),
    %% In a run with the pop, the StorageServer is in the list of the
    %% coordinated state under the name of its place. The StorageServer
    %% of the place 3 is not in the list, so the LogServers can discard a
    %% record that it has not stored.
    _ = ets:member(Tab, pop) andalso Slot =< 2 andalso redwall_dst_client:register_storage(CState, Slot, Storage, 10),
    Storage.

%% The StorageServers that the table of the run has, in the order of
%% their places.
storages(Tab) ->
    [Storage || [_Slot, Storage] <- lists:sort(ets:match(Tab, {{storage, '$1'}, '$2', '_', '_'}))].

%% The first operation of a run is a recovery, which creates epoch 1.
generate(#{n := 0}, Rand) ->
    {recover, Rand};
%% The workload `conflict' has one more operation, with 2 clients. See
%% `conflict_r/0'.
generate(#{workload := conflict}, Rand) ->
    {{conflict, conflict_r()}, Rand};
%% In a run with owned keys, while a leader has a session in its list for
%% the cleanup, 1 operation in 2 takes keys of that session, and 3
%% operations in 10 kill the node of the leader.
generate(State = #{owned := true, tab := Tab, cleaning := true}, Rand0) ->
    {Roll, Rand1} = rand:uniform_s(Rand0),
    {R, Rand} = rand:uniform_s(1000, Rand1),
    case cleaning(Tab) of
        [_ | _] when Roll < 0.5 -> {{owned_take, R}, Rand};
        [_ | _] when Roll < 0.8 -> {{kill_cleaner, R}, Rand};
        _ -> generate(State#{cleaning := false}, Rand)
    end;
generate(#{faults := Faults, cstate := CState, watches := Watches, coordinator_changes := Changes, second_cluster := Second, sessions := Sessions, owned := Owned, closes := Closes, rate := Rate, version_batcher := Batcher}, Rand0) ->
    {Roll, Rand1} = rand:uniform_s(Rand0),
    {R, Rand2} = rand:uniform_s(1000, Rand1),
    Op =
        if
            %% In a run with changes of the coordinators, 1 operation in
            %% 25 changes or replaces a coordinator.
            Changes, Roll >= 0.80, Roll < 0.84 -> {change_coordinators, R};
            %% In a run with two clusters, 3 operations in 50 are
            %% transactions of the second cluster.
            Second, Roll >= 0.84, Roll < 0.90 -> {b_transaction, R};
            %% In a run with watches, 1 operation in 4 is a watch. Every
            %% kind of run has a transaction for these values of `Roll'.
            Watches =/= false, Roll >= 0.55, Roll < 0.80 -> {watch, R};
            %% In a run with owned keys, 3 operations in 10 change owned
            %% keys.
            Owned, Roll >= 0.55, Roll < 0.75 -> {owned_write, R};
            Owned, Roll >= 0.80, Roll < 0.90 -> {owned_write, R};
            %% In a run with sessions, 1 operation in 20 is an audit.
            %% With `closes => true', 1 operation in 25 ends the session
            %% of a worker.
            Closes, Roll >= 0.55, Roll < 0.59 -> {session_close, R};
            Sessions, Roll >= 0.75, Roll < 0.80 -> session_audit;
            %% In a run with sessions and faults, 3 operations in 100 cut
            %% a worker node off from the nodes with a ClusterController
            %% process, and 2 operations in 100 remove every cut.
            Sessions, Faults =:= true, Roll >= 0.50, Roll < 0.53 -> {session_cut, R};
            Sessions, Faults =:= true, Roll >= 0.53, Roll < 0.55 -> heal;
            %% With `faults => storage', the only fault is the kill of a
            %% StorageServer.
            %% With `faults => sessions', the only fault is the cut of a
            %% worker node from the ClusterControllers.
            Faults =:= sessions, Roll < 0.08 -> recover;
            Faults =:= sessions, Roll < 0.16 -> {session_cut, R};
            Faults =:= sessions, Roll < 0.19 -> heal;
            Faults =:= sessions -> {transaction, R};
            Faults =:= storage, Roll < 0.08 -> recover;
            Faults =:= storage, Roll < 0.14 -> {kill_storage, R};
            Faults =:= storage -> {transaction, R};
            %% With `faults => disconnects', the only fault is the
            %% disconnect. Most operations write without a read, so that
            %% records are in flight at a disconnect.
            Faults =:= disconnects, Roll < 0.08 -> recover;
            Faults =:= disconnects, Roll < 0.16 -> disconnect;
            Faults =:= disconnects, Roll < 0.90 -> {write, R};
            Faults =:= disconnects -> {transaction, R};
            %% In a run with a limit of the commit rate, 1 operation in 50 is
            %% a recovery, because a new epoch has no measurements.
            %% 7 operations in 10 write without a read. A transaction with a
            %% read waits for a StorageServer before its commit.
            Rate, Roll >= 0.02, Roll < 0.72 -> {write, R};
            Rate, not Faults, Roll < 0.02 -> recover;
            Rate, not Faults -> {transaction, R};
            %% In a run with a read version batcher, 1 operation in 50 is a
            %% recovery without faults, and 4 in 50 with faults. With faults,
            %% 1 operation in 50 kills a batcher.
            Batcher, Roll < 0.02 -> recover;
            Batcher, not Faults -> {transaction, R};
            Batcher, Roll < 0.08 -> recover;
            Batcher, Roll < 0.10 -> {kill_batcher, R};
            Batcher, Roll < 0.90 -> {transaction, R};
            not Faults, Roll < 0.08 -> recover;
            not Faults -> {transaction, R};
            %% Faults are rare. A LogServer that is lost or cut off stops the
            %% commits of its epoch until the next recovery, and only an
            %% acknowledged commit can violate most of the invariants.
            Roll < 0.12 -> recover;
            Roll < 0.90 -> {transaction, R};
            Roll < 0.93 -> disconnect;
            Roll < 0.945 -> {kill_log, R};
            Roll < 0.96 -> {kill_sequencer, R};
            Roll < 0.97 -> {kill_proxy, R};
            Roll < 0.975 -> {kill_resolver, R};
            Roll < 0.98 -> {kill_storage, R};
            Roll < 0.988 -> partition;
            %% Only a run with a peace cluster has this operation, so the
            %% operations of the other runs are the same as before.
            Roll < 0.996, element(1, CState) =:= peace -> {kill_coordinator, R};
            true -> heal
        end,
    case Op of
        partition ->
            {R2, Rand3} = rand:uniform_s(1000, Rand2),
            {{partition, R, R2}, Rand3};
        disconnect ->
            {R2, Rand3} = rand:uniform_s(1000, Rand2),
            {{disconnect, R, R2}, Rand3};
        {transaction, R} ->
            {R2, Rand3} = rand:uniform_s(1000, Rand2),
            {{transaction, R, R2}, Rand3};
        {watch, R} ->
            {R2, Rand3} = rand:uniform_s(1000, Rand2),
            {{watch, R, R2}, Rand3};
        _ ->
            {Op, Rand2}
    end.

execute(Op, S0 = #{n := N0}) ->
    N = N0 + 1,
    ok = update_environment(S0),
    S = execute(Op, N, S0#{n := N}),
    case S of
        #{last_op := N, controller := true} -> repair(N, S);
        _ -> S
    end.

%% After the last operation of a run with ClusterControllers, the harness
%% removes every cut, and starts a new worker node for each killed worker
%% node and a new StorageServer for each place without one. The
%% system then has the nodes for an epoch, and `check_final/2' checks that
%% it has one. In a run with the config `late_watches', the harness also
%% starts the late watches (`late_watches/2').
repair(N, S00 = #{tab := Tab, cstate := CState, mode := Mode, window := Window}) ->
    ok = eta_net:heal_all(),
    S0 = restart_coordinators(S00),
    S1 = lists:foldl(
        fun([Slot, Generation], Acc) ->
            true = ets:delete(Tab, {storage_down, Slot}),
            spawn_op(redwall_dst_client:storage_node({Slot, N * 100}), fun() -> start_storage(Tab, CState, {Mode, Window}, {Slot, N * 100}, Generation + 1) end, Acc)
        end,
        S0,
        lists:sort(ets:match(Tab, {{storage_down, '$1'}, '$2'}))
    ),
    session_auditor(N, second_final_client(N, late_watches(N, replace_workers(N * 100, S1)))).

%% Starts the audits of the end of a run with sessions, on the node
%% `clients', and in a run with owned keys a late write.
session_auditor(N, S = #{tab := Tab, sessions := true}) ->
    Audited = spawn_op(clients, fun() -> redwall_dst_client:session_auditor(Tab, N * 100 + 98) end, S),
    case S of
        #{owned := true} -> spawn_op(clients, fun() -> redwall_dst_client:owned_late_write(Tab, N * 100 + 97, N) end, Audited);
        _ -> Audited
    end;
session_auditor(_N, S) ->
    S.

%% Starts the final transaction of the second cluster, in a run with two
%% clusters, on a worker node of that cluster that runs. Without such a
%% node, the client runs on the first new worker node of `repair/2'.
second_final_client(N, S = #{tab := Tab, second_cluster := true}) ->
    [{second_cluster, TabB, _LocalB}] = ets:lookup(Tab, second_cluster),
    Node =
        case second_nodes(TabB) of
            [First | _] -> First;
            [] -> redwall_dst_client:worker_node(N * 100 + 1)
        end,
    spawn_op(Node, fun() -> redwall_dst_client:b_final(Tab, TabB, N * 100 + 99) end, S);
second_final_client(_N, S) ->
    S.

%% The worker nodes of the second cluster whose worker runs.
second_nodes(TabB) ->
    [Node || [Node, Pid] <- lists:sort(ets:match(TabB, {{worker, '$1'}, '$2', '_'})), is_process_alive(Pid)].

%% Asks the ClusterControllers for a recovery, and starts the clients of
%% the late watches and of the late changes, on the node `clients'. See
%% "Runs with late watches". The late watch `I' has the client number
%% `N * 100 + I', and the late change of the key `I' has the client
%% number `N * 100 + 10 + I'. The late watches with an odd number use the
%% second key of the watches, and the other late watches use the first
%% key. The seed and the number of the late watch select the kind of the
%% transaction.
late_watches(_N, S = #{late_watches := false}) ->
    S;
late_watches(N, S00 = #{tab := Tab, seed := Seed}) ->
    %% A request for a recovery. The epoch of the time of the faults can
    %% have a LogServer without a record that a disconnect lost. Such an
    %% epoch gives read versions and commits no transaction.
    S0 = spawn_op(clients, fun() -> redwall_dst_client:force_recovery(Tab) end, S00),
    S1 = lists:foldl(
        fun(I, Acc) ->
            R = erlang:phash2({Seed, I}, 1000) * 2 + I rem 2,
            spawn_op(clients, fun() -> redwall_dst_client:late_watch(Tab, N * 100 + I, R) end, Acc)
        end,
        S0,
        lists:seq(1, ?LATE_WATCHES)
    ),
    lists:foldl(
        fun(I, Acc) -> spawn_op(clients, fun() -> redwall_dst_client:late_change(Tab, N * 100 + 10 + I, I, ?LATE_WATCHES) end, Acc) end,
        S1,
        lists:seq(1, ?LATE_CHANGES)
    ).

%% Starts a new worker node for each killed worker node, with the class of
%% the killed node, and with a candidate if the killed node had one.
replace_workers(Base, S = #{tab := Tab, cstate := CState, mode := Mode}) ->
    lists:foldl(
        fun({K, [Node, {Class, Candidate}]}, Acc) ->
            true = ets:delete(Tab, {worker_down, Node}),
            spawn_op(redwall_dst_client:worker_node(Base + K), fun() -> redwall_dst_client:worker(Tab, CState, Mode, Class, Candidate) end, Acc)
        end,
        S,
        lists:enumerate(lists:sort(ets:match(Tab, {{worker_down, '$1'}, '$2'})))
    ).

execute(recover, 1, S0 = #{cstate := {peace, Tab, Ids}, coordinators_started := false}) ->
    %% The servers of the peace cluster, and a process that forms the
    %% cluster.
    S1 = lists:foldl(fun(Id, Acc) -> start_coordinator(Id, Acc) end, S0, Ids),
    S2 = spawn_op(clients, fun() -> redwall_dst_client:form_cluster(Tab, Ids) end, S1),
    execute(recover, 1, S2#{coordinators_started := true});
execute({change_coordinators, R}, N, S = #{tab := Tab, ops := Ops, mode := Mode}) ->
    %% One change or replacement at a time, after the cluster has formed
    %% and the coordinated state has the list.
    Busy = [Pid || [Pid] <- ets:match(Tab, {{coordinator_admin, '_'}, '$1'}), lists:member(Pid, Ops), is_process_alive(Pid)],
    [{members, Members}] = ets:lookup(Tab, members),
    Running = [Id || Id <- Members, not ets:member(Tab, {coordinator_down, Id})],
    %% A change waits until every worker node that runs has the list of the
    %% last change, as an operator waits before the next change.
    Learned = R rem 2 =:= 1 orelse workers_learned(Tab, Members),
    case {ets:member(Tab, cluster_formed), Busy, R rem 2} of
        {false, _, _} ->
            S;
        {true, [_ | _], _} ->
            S;
        {true, [], 0} when not Learned ->
            bump(coordinator_change_waits),
            S;
        {true, [], 0} ->
            %% A change: a new coordinator, on a new node, in the place of
            %% one member. The new list has the other 2 members.
            K = length(started_coordinators(Tab)) + 1,
            NewId = redwall_dst_client:coordinator_id(K),
            Old = pick(R div 2, Members),
            New = [case Id of Old -> NewId; _ -> Id end || Id <- Members],
            {_Name, Node} = NewId,
            ok = eta_net:place(Node, []),
            true = ets:insert(Tab, [{coordinator_ids, started_coordinators(Tab) ++ [NewId]}, {{node, Node}, true}]),
            S1 = start_coordinator(NewId, S),
            bump(coordinator_change_starts),
            admin(N, fun() -> redwall_dst_client:change_coordinators(Tab, New, Old, Mode) end, S1);
        {true, [], 1} ->
            %% A replacement: the node of a member that runs stops, and the
            %% member starts again at the same address without its
            %% data.
            case pick(R div 2, Running) of
                none ->
                    S;
                Id = {_Name, Node} ->
                    ok = eta_net:kill_node(Node),
                    true = ets:insert(Tab, {{coordinator_dir, Id}, filename:join(disk_dir(), "replacement_" ++ integer_to_list(N))}),
                    S1 = start_coordinator(Id, S),
                    bump(coordinator_replacement_starts),
                    admin(N, fun() -> redwall_dst_client:replace_coordinator(Tab, Id, Mode) end, S1)
            end
    end;
execute({kill_coordinator, R}, _N, S = #{tab := Tab, cstate := {peace, Tab, _Ids}}) ->
    %% A kill of the node of a coordinator that runs. The kill is also a
    %% crash of the simulated disk of the node: the node loses the data
    %% that the coordinator has not synced. Any number of coordinators can
    %% be killed, because each one starts again with its data at the next
    %% `recover' operation. The harness kills no coordinator before the
    %% cluster has formed.
    %% 1 operation in 4 kills every coordinator that runs, as a loss of
    %% power of every computer does.
    Running = [Id || Id <- started_coordinators(Tab), not ets:member(Tab, {coordinator_down, Id})],
    Targets =
        case R rem 4 of
            0 -> Running;
            _ -> [Id || Id <- [pick(R div 4, Running)], Id =/= none]
        end,
    case ets:member(Tab, cluster_formed) of
        true ->
            lists:foreach(
                fun(Id = {_Name, Node}) ->
                    ok = eta_net:kill_node(Node),
                    true = ets:insert(Tab, {{coordinator_down, Id}, true}),
                    bump(kills_coordinator)
                end,
                Targets
            ),
            _ = Targets =/= [] andalso Targets =:= Running andalso bump(kills_of_every_coordinator),
            S;
        false ->
            S
    end;
execute(recover, N, S00 = #{tab := Tab, cstate := CState, mode := Mode, window := Window, controller := Controller}) ->
    %% The operation starts each killed coordinator again, on its node.
    S0 = restart_coordinators(S00),
    %% The operation also starts a new StorageServer for each place whose
    %% StorageServer was killed without a new one.
    S = lists:foldl(
        fun([Slot, Generation], Acc) ->
            true = ets:delete(Tab, {storage_down, Slot}),
            spawn_op(redwall_dst_client:storage_node({Slot, N}), fun() -> start_storage(Tab, CState, {Mode, Window}, {Slot, N}, Generation + 1) end, Acc)
        end,
        S0,
        lists:sort(ets:match(Tab, {{storage_down, '$1'}, '$2'}))
    ),
    case Controller of
        false ->
            spawn_op(redwall_dst_client:sequencer_node(N), fun() -> redwall_dst_client:recover(Tab, N, CState, Mode) end, S);
        true when N =:= 1, map_get(workers, S) =:= three ->
            %% 3 worker nodes, each with a candidate for the
            %% ClusterController.
            lists:foldl(
                fun(K, Acc) -> spawn_op(redwall_dst_client:worker_node(K), fun() -> redwall_dst_client:worker(Tab, CState, Mode, unset, true) end, Acc) end,
                S,
                lists:seq(1, 3)
            );
        true when N =:= 1 ->
            %% 4 worker nodes of the class `stateless', of which 3 have a
            %% candidate for the ClusterController, and 4 worker nodes of
            %% the class `log'.
            lists:foldl(
                fun(K, Acc) ->
                    Class =
                        case K =< 4 of
                            true -> stateless;
                            false -> log
                        end,
                    spawn_op(redwall_dst_client:worker_node(K), fun() -> redwall_dst_client:worker(Tab, CState, Mode, Class, K =< 3) end, Acc)
                end,
                S,
                lists:seq(1, 8)
            );
        true ->
            %% A new worker node for each killed worker node. Then the
            %% operation asks the ClusterController for a recovery.
            S1 = replace_workers(N * 10, S),
            spawn_op(clients, fun() -> redwall_dst_client:force_recovery(Tab) end, S1)
    end;
execute({b_transaction, R}, N, S = #{tab := Tab, mode := Mode}) ->
    %% A transaction of the second cluster, on a worker node of that
    %% cluster that runs.
    [{second_cluster, TabB, _LocalB}] = ets:lookup(Tab, second_cluster),
    case pick(R, second_nodes(TabB)) of
        none ->
            S;
        Node ->
            S1 = #{ops := Ops} = spawn_op(Node, fun() -> redwall_dst_client:b_transaction(Tab, TabB, N, R, Mode) end, S),
            %% The harness records the client before the client runs, so
            %% that the final client of the second cluster waits for it.
            true = ets:insert(TabB, {{b_client, N}, lists:last(Ops)}),
            S1
    end;
execute({session_close, R}, N, S = #{tab := Tab}) ->
    case pick(R, [Node || [Node, Pid] <- lists:sort(ets:match(Tab, {{worker, '$1'}, '$2', '_'})), is_process_alive(Pid)]) of
        none -> S;
        Node -> spawn_op(Node, fun() -> redwall_dst_client:session_close(Tab, N) end, S)
    end;
execute({owned_write, R}, N, S = #{tab := Tab}) ->
    case pick(R, [Node || [Node, Pid] <- lists:sort(ets:match(Tab, {{worker, '$1'}, '$2', '_'})), is_process_alive(Pid)]) of
        none -> S;
        Node -> spawn_op(Node, fun() -> redwall_dst_client:owned_write(Tab, N, R) end, S)
    end;
execute({owned_take, R}, N, S = #{tab := Tab}) ->
    Nodes = [Node || [Node, Pid] <- lists:sort(ets:match(Tab, {{worker, '$1'}, '$2', '_'})), is_process_alive(Pid)],
    case {pick(R, Nodes), pick(R, cleaning(Tab))} of
        {Node, {_Leader, Ended}} when Node =/= none ->
            spawn_op(Node, fun() -> redwall_dst_client:owned_take(Tab, N, R, Ended) end, S);
        _ ->
            S
    end;
execute({kill_cleaner, R}, _N, S = #{tab := Tab}) ->
    case pick(R, cleaning(Tab)) of
        none -> S;
        {Leader, _Ended} -> kill_worker(Leader, cleaner, S)
    end;
execute({session_cut, R}, _N, S = #{tab := Tab}) ->
    %% A cut between a worker node without a ClusterController process
    %% and each node with such a process that runs. The worker of the
    %% node runs, and its registrations do not reach the leader.
    Controllers = lists:sort([Node || [Node, Pid] <- ets:match(Tab, {{controller, '$1'}, '$2'}), is_process_alive(Pid)]),
    Workers = [
        Node
     || [Node, Pid] <- lists:sort(ets:match(Tab, {{worker, '$1'}, '$2', '_'})),
        is_process_alive(Pid),
        not ets:member(Tab, {controller, Node})
    ],
    case pick(R, Workers) of
        none ->
            S;
        Node ->
            ok = lists:foreach(fun(Controller) -> eta_net:partition(Node, Controller) end, Controllers),
            bump(session_cuts),
            S
    end;
execute(session_audit, N, S = #{tab := Tab}) ->
    spawn_op(clients, fun() -> redwall_dst_client:session_audit(Tab, N) end, S);
execute({write, R}, N, S = #{tab := Tab}) ->
    case lists:keysort(2, [{Proxy, Epoch} || [Proxy, Epoch] <- ets:match(Tab, {{proxy, '_'}, '$1', '$2'}), is_process_alive(Proxy)]) of
        [] -> S;
        Proxies -> spawn_op(clients, fun() -> redwall_dst_client:write(Tab, N, lists:last(Proxies), R) end, S)
    end;
execute({transaction, R1, R2}, N, S = #{tab := Tab}) ->
    Proxies = lists:keysort(2, [{Proxy, Epoch} || [Proxy, Epoch] <- ets:match(Tab, {{proxy, '_'}, '$1', '$2'}), is_process_alive(Proxy)]),
    %% The Proxy of the highest epoch in 3 of 4 cases, and any Proxy that
    %% runs in the others.
    Choose = fun
        (_R) when Proxies =:= [] -> none;
        (R) when R rem 4 =:= 0 -> pick(R div 4, Proxies);
        (_R) -> lists:last(Proxies)
    end,
    case {Choose(R1), Choose(R2)} of
        {none, none} -> S;
        {Reader, Proxy} ->
            %% 1 client in 2 runs on the node of a StorageServer that is
            %% alive, and reads the ETS table of that StorageServer. The
            %% other clients run on the node `clients', and read by
            %% message.
            Local = [Node || [Storage, Node] <- lists:sort(ets:match(Tab, {{storage, '_'}, '$1', '_', '$2'})), is_process_alive(Storage)],
            Node =
                case {R1 rem 2, Local} of
                    {0, [_ | _]} -> pick(R2, Local);
                    _ -> clients
                end,
            spawn_op(Node, fun() -> redwall_dst_client:transaction(Tab, N, Reader, Proxy, R1 + R2) end, S)
    end;
execute({kill_batcher, R}, _N, S = #{tab := Tab}) ->
    case pick(R, lists:sort([Pid || [Pid] <- ets:match(Tab, {{version_batcher, '_'}, '$1'}), is_process_alive(Pid)])) of
        none ->
            S;
        Pid ->
            bump(killed_batchers),
            exit(Pid, kill),
            S
    end;
execute({conflict, R}, N, S = #{tab := Tab}) ->
    %% Both clients use the Proxy of the highest epoch and run on the node
    %% `clients'. Their numbers are 1 and 2 after the number of the
    %% operation, so the numbers of the clients of the workload are 21 and
    %% 22.
    case lists:keysort(2, [{Proxy, Epoch} || [Proxy, Epoch] <- ets:match(Tab, {{proxy, '_'}, '$1', '$2'}), is_process_alive(Proxy)]) of
        [] ->
            S;
        Proxies ->
            Proxy = lists:last(Proxies),
            lists:foldl(
                fun(C, Acc) -> spawn_op(clients, fun() -> redwall_dst_client:transaction(Tab, C, Proxy, Proxy, R) end, Acc) end,
                S,
                [N * 10 + 1, N * 10 + 2]
            )
    end;
execute({watch, R1, R2}, N, S = #{tab := Tab}) ->
    %% A client with a watch. 1 client in 2 runs on the node of a
    %% StorageServer that is alive, as the clients of the transactions do.
    Local = [Node || [Storage, Node] <- lists:sort(ets:match(Tab, {{storage, '_'}, '$1', '_', '$2'})), is_process_alive(Storage)],
    Node =
        case {R1 rem 2, Local} of
            {0, [_ | _]} -> pick(R2, Local);
            _ -> clients
        end,
    spawn_op(Node, fun() -> redwall_dst_client:watch(Tab, N, R1 + R2) end, S);
execute({Kill, R}, _N, S = #{tab := Tab, controller := true}) when Kill =:= kill_log; Kill =:= kill_sequencer; Kill =:= kill_proxy; Kill =:= kill_resolver ->
    %% With ClusterControllers, a kill stops the worker node of a role
    %% that runs, with every role on the node. The process of an epoch
    %% does the work of the Sequencer, of the Resolver and of the Proxy,
    %% so the three kills stop the node of such a process.
    {Role, Name} =
        case Kill of
            kill_log -> {log, log};
            kill_sequencer -> {proxy, sequencer};
            kill_proxy -> {proxy, proxy};
            kill_resolver -> {proxy, resolver}
        end,
    Nodes = lists:usort([Node || [Pid, Node] <- ets:match(Tab, {{at, '$1'}, '$2', Role}), is_process_alive(Pid)]),
    case pick(R, Nodes) of
        none -> S;
        Node -> kill_worker(Node, Name, S)
    end;
execute({kill_log, R}, _N, S = #{tab := Tab, cstate := CState}) ->
    case current(CState) of
        #{epoch := Epoch, logs := Logs} ->
            case may_kill_logs(Tab, CState, Epoch, 1) of
                false ->
                    S;
                true ->
                    {Id, _Pid} = pick(R, Logs),
                    case lists:keymember(Id, 1, log_pids(Tab)) of
                        false ->
                            S;
                        true ->
                            ok = killed_logs(Tab, Epoch, 1),
                            kill(redwall_dst_client:log_node(Id), kills_log, S)
                    end
            end;
        undefined ->
            S
    end;
execute({kill_sequencer, R}, _N, S = #{tab := Tab}) ->
    case pick(R, [N || [N, Pid] <- ets:match(Tab, {{sequencer, '$1'}, '$2'}), is_process_alive(Pid)]) of
        none -> S;
        N -> kill(redwall_dst_client:sequencer_node(N), kills_sequencer, S)
    end;
execute({kill_proxy, R}, _N, S = #{tab := Tab}) ->
    case pick(R, [N || [N, Pid] <- ets:match(Tab, {{proxy, '$1'}, '$2', '_'}), is_process_alive(Pid)]) of
        none -> S;
        N -> kill(redwall_dst_client:sequencer_node(N), kills_proxy, S)
    end;
execute({kill_resolver, R}, _N, S = #{tab := Tab}) ->
    Running = [N || [N] <- ets:match(Tab, {{recovered, '$1'}, '_', '_', '_'}), not ets:member(Tab, {killed_resolver, N})],
    case pick(R, lists:sort(Running)) of
        none ->
            S;
        N ->
            true = ets:insert(Tab, {{killed_resolver, N}, true}),
            kill(redwall_dst_client:sequencer_node(N), kills_resolver, S)
    end;
execute({kill_storage, R}, N, S = #{tab := Tab, cstate := CState, mode := Mode, window := Window, storage_count := Count}) ->
    Slot = R rem Count + 1,
    case [Row || Row = {_, Storage, _, _} <- ets:lookup(Tab, {storage, Slot}), is_process_alive(Storage), expendable(Tab, Storage)] of
        [{_, Storage, Generation, Node}] ->
            %% The rollbacks of the StorageServer that the harness kills.
            case eta_observe:read(Storage) of
                Observed = #{rollbacks := Rollbacks, copies := Copies} ->
                    bump(rollbacks, Rollbacks),
                    bump(storage_copies, Copies),
                    bump(storage_watches_fired, maps:get(watches_fired, Observed, 0)),
                    bump(storage_watches_timed_out, maps:get(watches_timed_out, Observed, 0)),
                    bump(storage_popped, maps:get(popped, Observed, 0));
                _ ->
                    ok
            end,
            S1 = kill(Node, kills_storage, S),
            case Count > 1 andalso R div Count rem 2 =:= 1 of
                true ->
                    %% In a run with several StorageServers, 1 kill in 2
                    %% leaves the place without a StorageServer until the
                    %% next `recover' operation.
                    true = ets:insert(Tab, {{storage_down, Slot}, Generation}),
                    S1;
                false ->
                    %% An operation process starts the new StorageServer,
                    %% because a process starts only in a step of the
                    %% scheduler.
                    spawn_op(redwall_dst_client:storage_node({Slot, N}), fun() -> start_storage(Tab, CState, {Mode, Window}, {Slot, N}, Generation + 1) end, S1)
            end;
        [] ->
            %% The StorageServer of the place has not started.
            S
    end;
execute({partition, _R1, _R2}, _N, S = #{partitions := false}) ->
    S;
execute({partition, R1, R2}, _N, S = #{tab := Tab, partitions := Partitions}) ->
    Nodes =
        case Partitions of
            %% A cut between two nodes with a ClusterController process
            %% that runs. A candidate then proposes itself while the
            %% leader runs.
            controllers -> lists:sort([Node || [Node, Pid] <- ets:match(Tab, {{controller, '$1'}, '$2'}), is_process_alive(Pid)]);
            _ -> [Node || [Node] <- ets:match(Tab, {{node, '$1'}, '_'})]
        end,
    case {pick(R1, Nodes), pick(R2, Nodes)} of
        {A, A} ->
            S;
        {A, B} ->
            ok = eta_net:partition(A, B),
            bump(partitions),
            S
    end;
execute({disconnect, R1, R2}, _N, S = #{tab := Tab, sessions := true}) ->
    %% In a run with sessions, each connection of a node has the same
    %% chance. The end of a session depends on the connections between a
    %% worker node and the ClusterControllers.
    case pick(R1, lists:sort([Node || [Node] <- ets:match(Tab, {{node, '$1'}, '_'})])) of
        none ->
            S;
        A ->
            case pick(R2, connected(A)) of
                none -> S;
                B -> disconnect(A, B, S)
            end
    end;
execute({disconnect, R1, R2}, _N, S = #{tab := Tab}) ->
    %% 3 disconnects in 4 are between the process of an epoch and a
    %% LogServer. A lost message is then often a record or its answer.
    Epochs = lists:usort([eta_net:node(Pid) || [Pid] <- ets:match(Tab, {{proxy, '_'}, '$1', '_'}), is_process_alive(Pid)]),
    LogNodes = lists:usort([eta_net:node(Pid) || {_Id, Pid} <- log_pids(Tab)]),
    Pairs = [{A, B} || A <- Epochs, B <- connected(A), lists:member(B, LogNodes)],
    AllPairs = [{A, B} || [A] <- lists:sort(ets:match(Tab, {{node, '$1'}, '_'})), B <- connected(A)],
    Pair =
        case R1 rem 4 of
            0 -> pick(R2, AllPairs);
            _ when Pairs =:= [] -> pick(R2, AllPairs);
            _ -> pick(R2, Pairs)
        end,
    case Pair of
        none ->
            S;
        {A, B} -> disconnect(A, B, S)
    end;
execute(heal, _N, S) ->
    ok = eta_net:heal_all(),
    S.

check(State = #{history := undefined}) ->
    check_invariants(State);
%% A run with a client history continues after a violation. The invariants
%% can find a violation before the client has recorded what it observed, and
%% the history must contain the observation. `check_final/2' returns the
%% first violation at the end of the run.
check(State = #{tab := Tab}) ->
    case ets:member(Tab, violation) orelse check_invariants(State) of
        true -> ok;
        ok -> ok;
        Violation -> true = ets:insert(Tab, {violation, Violation}), ok
    end.

check_invariants(#{tab := Tab, cstate := CState}) ->
    %% Trace validation. See `redwall_dst_trace'.
    _ = [redwall_dst_trace:record(Table, Tab, CState) || {trace, Table} <- ets:lookup(Tab, trace)],
    _ = ets:member(Tab, session_trace) andalso redwall_dst_session_trace:record(Tab, CState),
    Storages = storages(Tab),
    Acks = [{C, Epoch, LSN} || [C, Epoch, LSN] <- ets:match(Tab, {{ack, '$1'}, '$2', '$3'})],
    Logs = logs(Tab),
    _ = ets:member(Tab, pop) andalso remember_written(Tab, Logs),
    _ = ets:member(Tab, rate) andalso remember_delayed(Tab),
    _ = ets:member(Tab, version_batcher) andalso remember_batched(Tab),
    _ = ets:member(Tab, watch_clears) andalso remember_watch_records(Tab, Logs),
    first_violation([
        fun() -> no_loss(Tab) end,
        fun() -> unique_versions(Tab, Acks) end,
        fun() -> durable(Acks, CState) end,
        fun() -> body_available(Acks, Logs) end,
        fun() -> copied(Tab, Acks, CState, Logs) end,
        fun() -> popped_stored(Tab, Logs) end,
        fun() -> transactions(Tab, Acks, Logs) end,
        fun() -> rejected_not_in_log(Tab, Logs) end,
        fun() -> commit_answered(Tab) end,
        fun() -> storage_rollback(Tab, Storages, CState) end,
        fun() -> kcv_below_dv(Logs) end,
        fun() -> chain(Logs) end,
        fun() -> one_leader(Tab) end,
        fun() -> sessions(Tab) end,
        fun() -> select_agrees(Tab) end,
        fun() -> range_options_agree(Tab) end,
        fun() -> own_writes(Tab) end,
        fun() -> coordinators_agree(Tab) end,
        fun() -> watches(Tab) end,
        fun() -> watch_rereads(Tab, CState) end,
        fun() -> second_cluster(Tab) end
    ]).

%% Keeps the number of delayed transactions of each process of an epoch for
%% the statistics, because the harness cannot read it after a kill.
remember_delayed(Tab) ->
    lists:foreach(
        fun([Pid]) ->
            case is_process_alive(Pid) andalso eta_observe:read(Pid) of
                #{stats := #{delayed := Count}} -> ets:insert(Tab, {{delayed, Pid}, Count});
                _ -> true
            end
        end,
        ets:match(Tab, {{sequencer, '_'}, '$1'})
    ).

%% Keeps the numbers of each read version batcher for the statistics.
remember_batched(Tab) ->
    lists:foreach(
        fun([Pid]) ->
            case is_process_alive(Pid) andalso eta_observe:read(Pid) of
                #{requests := Requests, read_versions := ReadVersions} ->
                    ets:insert(Tab, {{batched, Pid}, Requests, ReadVersions});
                _ ->
                    true
            end
        end,
        ets:match(Tab, {{version_batcher, '_'}, '$1'})
    ).

%% In a run with a limit of the commit rate, no record of a LogServer has a
%% write of a transaction that the Proxy rejected.
rejected_not_in_log(Tab, Logs) ->
    Rejected = [C || [C] <- ets:match(Tab, {{rejected, '$1'}, '_'})],
    case ets:member(Tab, rate) andalso Rejected =/= [] andalso maps:to_list(maps:with(Rejected, written(Logs))) of
        [{C, LSN} | _] -> violation(rejected_not_in_log, #{client => C, lsn => LSN});
        _None -> ok
    end.

%% In a run with a limit of the commit rate and without faults, a Proxy
%% that runs answered each commit in time.
commit_answered(Tab) ->
    case ets:match(Tab, {{commit_unanswered, '_'}, '$1'}) of
        [] -> ok;
        [[Detail] | _] -> violation(commit_answered, Detail)
    end.

%% The invariants of the second cluster, in a run with two clusters. See
%% "Runs with two clusters".
second_cluster(Tab) ->
    case ets:lookup(Tab, second_cluster) of
        [] ->
            ok;
        [{second_cluster, TabB, LocalB}] ->
            first_violation([
                fun() ->
                    case ets:match(TabB, {{b_violation, '_'}, '$1'}) of
                        [] -> ok;
                        [[#{property := Property} = Detail] | _] -> violation(Property, Detail)
                    end
                end,
                fun() -> b_serial(TabB, LocalB) end
            ])
    end.

%% `b_serial': no two acknowledged increments of the counter of the second
%% cluster read the same value. The invariant holds until a reset of the
%% second cluster, which empties the database.
b_serial(TabB, LocalB) ->
    Read = lists:sort([Counter || [Counter] <- ets:match(TabB, {{b_ack, '_'}, '$1'})]),
    case {second_generation(LocalB), Read -- lists:usort(Read)} of
        {0, []} -> ok;
        {0, Twice} -> violation(b_serial, #{read_twice => lists:usort(Twice)});
        {_Reset, _} -> ok
    end.

second_generation(LocalB) ->
    maps:get(generation, cstate({local, LocalB}), 0).

%% `watch_change' and `watch_error'. A client with a watch records a
%% violation in the table of the run. See "Runs with watches".
watches(Tab) ->
    case lists:sort(ets:match(Tab, {{watch_violation, '_'}, '$1'})) of
        [] -> ok;
        [[Detail = #{property := Property}] | _] -> violation(Property, Detail)
    end.

%% `watch_change' in a run with the config `watch_clears'. See "Runs with
%% clears of the keys of the watches". A client records the value and the
%% read version of its read after a ready future in the row
%% `{watch_reread, C}'. The harness decides each row once, and then
%% records one of two rows:
%%
%% <ul>
%% <li>`{watch_checked, C}' - the read returned another value than the
%%   value of the watch.</li>
%% <li>`{watch_changed_back, C}' - the read returned the value of the
%%   watch, and the records of the LogServers give the key another value
%%   at a version from the version of the watch to the read version.</li>
%% </ul>
watch_rereads(Tab, CState) ->
    Open = [{C, Reread} || [C, Reread] <- lists:sort(ets:match(Tab, {{watch_reread, '$1'}, '$2'})), not ets:member(Tab, {watch_decided, C})],
    first_violation([fun() -> watch_reread(Tab, CState, C, Reread) end || {C, Reread} <- Open]).

watch_reread(Tab, CState, C, #{value := Seen, read_version := ReadVersion}) ->
    [{_, Watch = #{key := Key, value := Value, version := Version}}] = ets:lookup(Tab, {watch, C}),
    case Seen =/= Value of
        true ->
            true = ets:insert(Tab, [{{watch_decided, C}, true}, {{watch_checked, C}, true}]),
            ok;
        false ->
            History = watch_history(Tab, CState, Key),
            %% The value of the key at the version of the watch, and the
            %% values after the later records up to the read version.
            At = lists:last([not_found | [After || {LSN, After} <- History, LSN =< Version]]),
            Later = [After || {LSN, After} <- History, LSN > Version, LSN =< ReadVersion],
            case [Other || Other <- [At | Later], Other =/= Value] of
                [_ | _] ->
                    true = ets:insert(Tab, [{{watch_decided, C}, true}, {{watch_changed_back, C}, true}]),
                    ok;
                [] ->
                    violation(watch_change, #{client => C, watch => Watch, read_version => ReadVersion, records => [Record || Record = {LSN, _After} <- History, LSN >= Version]})
            end
    end.

%% Keeps the changes of the keys of the watches from the records of the
%% LogServers in the table of the run, in a run with the config
%% `watch_clears'. The row `{watch_record, Key, LSN, Epoch}' has the value
%% of the key after the record `LSN' on a LogServer of `Epoch', or
%% `not_found'. The harness calls this function at each check, because a
%% LogServer can stop, and a LogServer of a run with the pop discards
%% records. For each LogServer the function reads the records above the
%% highest LSN of its last call.
remember_watch_records(Tab, Logs) ->
    Keys = [redwall_dst_client:watch_key(I) || I <- [1, 2]],
    lists:foreach(
        fun({{Epoch, _Index}, #{pid := Pid, records := Records}}) ->
            Seen =
                case ets:lookup(Tab, {watch_records_seen, Pid}) of
                    [{_, LSN}] -> LSN;
                    [] -> -1
                end,
            case gb_trees:is_empty(Records) orelse element(1, gb_trees:largest(Records)) =< Seen of
                true ->
                    true;
                false ->
                    true = ets:insert(Tab, [
                        {{watch_record, Key, LSN, Epoch}, After}
                     || {LSN, {_Prev, {batch, Entries}}} <- gb_trees:to_list(Records),
                        LSN > Seen,
                        Key <- Keys,
                        {changed, After} <- [value_after(Key, Entries)]
                    ]),
                    true = ets:insert(Tab, {{watch_records_seen, Pid}, element(1, gb_trees:largest(Records))})
            end
        end,
        Logs
    ).

%% The value of `Key' after the mutations of the transactions of one
%% record, in their order: `{changed, Value}', `{changed, not_found}', or
%% `unchanged' for a record without a mutation of the key.
value_after(Key, Entries) ->
    lists:foldl(
        fun
            ({set, Set, Value}, _Acc) when Set == Key -> {changed, Value};
            ({clear, Cleared}, _Acc) when Cleared == Key -> {changed, not_found};
            ({clear_range, Begin, End}, _Acc) when Begin =< Key, Key < End -> {changed, not_found};
            (_Mutation, Acc) -> Acc
        end,
        unchanged,
        lists:append([Entry || Entry <- Entries, is_list(Entry)])
    ).

%% The changes of `Key' that no recovery discarded, in the order of their
%% versions: `{LSN, Value}' with the value of the key after the record
%% `LSN', or `not_found'. A recovery discarded a record in two cases:
%%
%% <ul>
%% <li>The record is on a LogServer of an ended epoch, above the end
%%   version of that epoch.</li>
%% <li>The LSN is between the end version of an ended epoch and the first
%%   version of the next epoch. A LogServer of a recovery that did not
%%   write the coordinated state can have such a record.</li>
%% </ul>
watch_history(Tab, CState, Key) ->
    Old = maps:get(old, cstate(CState), []),
    Ended = maps:from_list([{Epoch, End} || #{epoch := Epoch, end_version := End} <- Old]),
    Ends = [End || End <- maps:values(Ended), End > 0],
    lists:usort([
        {LSN, After}
     || [LSN, Epoch, After] <- ets:match(Tab, {{watch_record, Key, '$1', '$2'}, '$3'}),
        not (is_map_key(Epoch, Ended) andalso LSN > maps:get(Epoch, Ended)),
        not lists:any(fun(End) -> LSN > End andalso LSN < End + ?EPOCH_GAP end, Ends)
    ]).

%% `watch_fires': the future of a watch is ready, if an acknowledged
%% transaction set the key of the watch at a commit version above the
%% version of the watch. The harness checks it at the end of a run with
%% `watches => live' and without the config `watch_clears'.
watch_fires(Tab) ->
    Watches = [{C, Watch} || [C, Watch] <- lists:sort(ets:match(Tab, {{watch, '$1'}, '$2'}))],
    Sets = [{Key, Version} || {_C, #{set := true, key := Key, version := Version}} <- Watches],
    Late = [
        {C, Watch}
     || {C, Watch = #{key := Key, version := Version}} <- Watches,
        not ets:member(Tab, {watch_fired, C}),
        lists:any(fun({K, V}) -> K =:= Key andalso V > Version end, Sets)
    ],
    case Late of
        [] -> ok;
        [{C, Watch} | _] -> violation(watch_fires, #{client => C, watch => Watch, not_ready => length(Late)})
    end.

%% `watch_fires' in a run with the config `watch_clears'. See "Runs with
%% clears of the keys of the watches". `Late' selects the watches: every
%% watch of the run, or the late watches only. The function checks two
%% statements:
%%
%% <ul>
%% <li>Each StorageServer that runs has a version at or above the commit
%%   version of every selected watch whose transaction set or cleared the
%%   key, and of every late change.</li>
%% <li>The future of each selected watch is ready, if a StorageServer
%%   that runs has a version at or above the version of the watch, and the
%%   value of the key at the version of that StorageServer differs from
%%   the value of the watch.</li>
%% </ul>
watch_fires(Tab, Late) ->
    Watches = [{C, Watch} || [C, Watch] <- lists:sort(ets:match(Tab, {{watch, '$1'}, '$2'})), not Late orelse maps:get(late, Watch, false)],
    Changes = [Version || [#{version := Version}] <- ets:match(Tab, {{late_change, '_'}, '$1'})],
    Top = lists:max([0 | Changes] ++ [Version || {_C, #{version := Version, kind := Kind}} <- Watches, Kind =/= read]),
    Running = [{Storage, eta_observe:read(Storage)} || Storage <- storages(Tab), is_process_alive(Storage)],
    Behind = [Storage || {Storage, Published} <- Running, not is_map(Published) orelse maps:get(version, Published, -1) < Top],
    NotReady = [
        {C, Watch, Stored}
     || {C, Watch = #{key := Key, value := Value, version := Version}} <- Watches,
        not ets:member(Tab, {watch_fired, C}),
        {_Storage, Published = #{version := Mine}} <- Running,
        Mine >= Version,
        {ok, Stored} <- [stored(Published, Key)],
        Stored =/= Value
    ],
    case {Behind, NotReady} of
        {[], []} -> ok;
        {[_ | _], _} -> violation(watch_fires, #{reason => storage_behind, version => Top, behind => length(Behind), storages => length(Running)});
        {[], [{C, Watch, Stored} | _]} -> violation(watch_fires, #{client => C, watch => Watch, stored => Stored, not_ready => length(lists:usort([Client || {Client, _, _} <- NotReady]))})
    end.

%% The value of `Key' in a StorageServer at the version of the
%% StorageServer, from its published state: `{ok, Value}',
%% `{ok, not_found}', or `error' if the StorageServer has no table.
stored(#{engine := Engine, view := View, version := Version}, Key) ->
    try Engine:read(View, {key, Key}, Version) of
        {ok, Value, _Written} -> {ok, Value};
        not_found -> {ok, not_found}
    catch
        error:badarg -> error
    end;
stored(_Published, _Key) ->
    error.

%% The checks of the late watches at the end of a run with the config
%% `late_watches'. See "Runs with late watches".
%%
%% <ul>
%% <li>`late_commit' - each client of a late watch and each client of a
%%   late change has a committed transaction.</li>
%% <li>`watch_fires' - the statements of `watch_fires/2' hold for the
%%   late watches.</li>
%% </ul>
late_final(#{late_watches := false}) ->
    ok;
late_final(#{tab := Tab}) ->
    Watches = length([C || [C, #{late := true}] <- ets:match(Tab, {{watch, '$1'}, '$2'})]),
    Changes = length(ets:match(Tab, {{late_change, '_'}, '_'})),
    case {Watches, Changes} of
        {?LATE_WATCHES, ?LATE_CHANGES} -> watch_fires(Tab, true);
        _ -> violation(late_commit, #{watches => Watches, changes => Changes, failed => lists:sort(ets:match(Tab, {{late_failed, '$1'}, '$2'}))})
    end.

%% A `select/4' of a client returned the result of the match spec on the
%% result of `get_range/3' at the same read version.
select_agrees(Tab) ->
    case ets:match(Tab, {{select_differs, '_'}, '$1'}) of
        [] -> ok;
        [[Detail] | _] -> violation(select_agrees, Detail)
    end.

%% No two servers of the peace cluster have two states of the coordinated
%% state for one index of the log of peace. See `redwall_dst_machine'.
coordinators_agree(Tab) ->
    case ets:match(Tab, {{cstate_differs, '_'}, '$1'}) of
        [] -> ok;
        [[Detail] | _] -> violation(coordinators_agree, Detail)
    end.

%% The reads of a transaction returned its own sets and clears, and
%% `on_error/2' left a transaction without a read version and without a
%% mutation.
own_writes(Tab) ->
    case ets:match(Tab, {{own_writes_differ, '_'}, '$1'}) of
        [] -> ok;
        [[Detail] | _] -> violation(own_writes, Detail)
    end.

%% A `get_range/4' of a client with the options `reverse' and `limit',
%% and a `get_key/2', returned the results that follow from `get_range/3'
%% at the same read version.
range_options_agree(Tab) ->
    case ets:match(Tab, {{range_options_differ, '_'}, '$1'}) of
        [] -> ok;
        [[Detail] | _] -> violation(range_options_agree, Detail)
    end.

%% The ClusterController processes that run and are the leader, each with
%% its term and its information about the database.
leaders(Tab) ->
    [
        {Term, Pid, Info}
     || [Pid] <- lists:sort(ets:match(Tab, {{controller, '_'}, '$1'})),
        is_process_alive(Pid),
        #{role := leader, term := Term, db_info := Info} <- [eta_observe:read(Pid)]
    ].

%% The node of each leader that has a session in its list for the cleanup,
%% with the first session of the list.
cleaning(Tab) ->
    [
        {Node, Ended}
     || [Node, Pid] <- lists:sort(ets:match(Tab, {{controller, '$1'}, '$2'})),
        is_process_alive(Pid),
        #{role := leader, ended := [Ended | _]} <- [eta_observe:read(Pid)]
    ].

%% No two ClusterController processes are the leader of one term. Two
%% leaders of two terms can run at the same time. The harness counts the
%% runs with that state.
one_leader(Tab) ->
    Terms = [Term || {Term, _Pid, _Info} <- leaders(Tab)],
    _ = length(Terms) > 1 andalso ets:insert(Tab, {two_leaders, true}),
    case {Terms -- lists:usort(Terms), ets:match(Tab, {{second_leader, '$1'}, '_'})} of
        {[], []} -> ok;
        {[Term | _], _} -> violation(one_leader, #{term => Term});
        {_, [[Term] | _]} -> violation(one_leader, #{term => Term})
    end.

%% The checks of a run with sessions, after each step. See "Runs with
%% sessions".
sessions(Tab) ->
    case ets:member(Tab, sessions) of
        false ->
            ok;
        true ->
            Now = eta_time:now_ms(),
            Held = lists:sort([
                {Id, Node, End}
             || {Node, #{session_id := Id, lease_end := End}} <- session_workers(Tab), is_integer(End), End > Now
            ]),
            first_violation([
                fun() ->
                    case ets:match(Tab, {{session_violation, '$1'}, '$2'}) of
                        [] -> ok;
                        [[Property, Detail] | _] -> violation(Property, Detail)
                    end
                end,
                fun() ->
                    case [Session || Session = {Id, _Node, _End} <- Held, ets:member(Tab, {session_ended, Id})] of
                        [] -> ok;
                        [{Id, Node, End} | _] -> violation(session_lease, #{id => Id, node => Node, lease_end => End, now => Now})
                    end
                end,
                fun() ->
                    case [{Id, A, B} || {Id, A, _} <- Held, {Other, B, _} <- Held, Id =:= Other, A < B] of
                        [] -> ok;
                        [{Id, A, B} | _] -> violation(session_unique, #{id => Id, nodes => [A, B]})
                    end
                end
            ])
    end.

%% The observed state of each worker that runs, with its node.
session_workers(Tab) ->
    [
        {Node, Observed}
     || [Node, Pid] <- lists:sort(ets:match(Tab, {{worker, '$1'}, '$2', '_'})),
        is_process_alive(Pid),
        Observed <- [eta_observe:read(Pid)],
        is_map(Observed)
    ].

%% The check `session_final' at the end of a run with sessions: the last
%% audit has succeeded, the lease of each worker that runs lasts, and the
%% open sessions of the last audit are the sessions of the workers that
%% run, each with the node of its worker. A worker that ends its session
%% has received the answer, and has no open session.
sessions_final(#{sessions := false}) ->
    ok;
sessions_final(#{tab := Tab}) ->
    Now = eta_time:now_ms(),
    {Workers, Closing} = lists:partition(fun({_Node, #{closing := State}}) -> State =:= undefined end, session_workers(Tab)),
    AllClosed = lists:all(fun({_Node, #{closing := State}}) -> State =:= closed end, Closing),
    Held = lists:sort([{Id, Node} || {Node, #{session_id := Id, lease_end := End}} <- Workers, is_integer(End), End > Now]),
    case ets:lookup(Tab, session_latest) of
        [{session_latest, Latest = #{open := Open}}] when AllClosed, length(Held) =:= length(Workers) ->
            case lists:sort(Open) of
                Held -> owned_final(Latest);
                _ -> violation(session_final, #{open => Open, held => Held})
            end;
        _ ->
            violation(session_final, #{held => Held, workers => [Node || {Node, _} <- Workers], closing => Closing})
    end.

%% The check `owned_final' at the end of a run with owned keys: the last
%% audit has no end record, and the owner of each owned key is open.
owned_final(#{open := Open, owned := Owned, rows := Rows, ended := Ended}) ->
    Ids = [Id || {Id, _Node} <- Open],
    case {Ended, [Id || Id <- [O || {_, O, _} <- Owned] ++ [O || {O, _} <- Rows], not lists:member(Id, Ids)]} of
        {[], []} -> ok;
        {_, NotOpen} -> violation(owned_final, #{ended => Ended, owners_not_open => lists:usort(NotOpen)})
    end;
owned_final(_NoOwnedKeys) ->
    ok.

%% The checks at the end of a run with ClusterControllers
%% (`controller_final/1'). Before the end, the harness has removed every
%% cut and has replaced every killed worker node (`repair/2'). A run with
%% the config `late_watches' also has the checks of `late_final/1'.
%%
%% <ul>
%% <li>`leader' - the ClusterController of the coordinated state runs and
%%   is the leader of the term of the coordinated state.</li>
%% <li>`stale_leader' - no other process is a leader.</li>
%% <li>`epoch' - the leader has an epoch, which is the current epoch of
%%   the coordinated state, and the process of the epoch runs.</li>
%% <li>`worker_db_info' - each worker that runs has the information of
%%   the leader about the database.</li>
%% </ul>
check_final(_Settled, State = #{tab := Tab}) ->
    %% The statistics of the run are recorded here, while the scheduler
    %% still holds every process. See `record_run_stats/1'.
    ok = record_run_stats(State),
    ok = copy_history(State),
    case ets:lookup(Tab, violation) of
        [{violation, Violation}] -> Violation;
        [] -> final_checks(State)
    end.

final_checks(State = #{controller := true, last_op := Last}) when is_integer(Last) ->
    first_violation([fun() -> controller_final(State) end, fun() -> late_final(State) end, fun() -> coordinators_final(State) end, fun() -> second_final(State) end, fun() -> sessions_final(State) end]);
final_checks(#{tab := Tab, watches := live, watch_clears := true}) ->
    watch_fires(Tab, false);
final_checks(#{tab := Tab, watches := live}) ->
    watch_fires(Tab);
final_checks(_State) ->
    ok.

controller_final(#{tab := Tab, cstate := CState}) ->
    {Term, Controller} = maps:get(controller, cstate(CState), {0, undefined}),
    Leaders = leaders(Tab),
    Workers = [
        {Node, eta_observe:read(Pid)}
     || [Node, Pid] <- lists:sort(ets:match(Tab, {{worker, '$1'}, '$2', '_'})), is_process_alive(Pid)
    ],
    case lists:keyfind(Controller, 2, Leaders) of
        {Term, Controller, Info} ->
            Epoch =
                case current(CState) of
                    #{epoch := E} -> E;
                    undefined -> 0
                end,
            Alive = fun(Pid) -> is_pid(Pid) andalso is_process_alive(Pid) end,
            first_violation([
                fun() ->
                    case [T || {T, Pid, _} <- Leaders, Pid =/= Controller] of
                        [] -> ok;
                        Stale -> violation(stale_leader, #{terms => Stale, term => Term})
                    end
                end,
                fun() ->
                    case Info of
                        #{epoch := Epoch, proxies := [Proxy]} ->
                            case Alive(Proxy) of
                                true -> ok;
                                false -> violation(epoch, #{epoch => Epoch, reason => role_down})
                            end;
                        #{epoch := Other} ->
                            violation(epoch, #{epoch => Other, current => Epoch})
                    end
                end,
                fun() ->
                    case [Node || {Node, Observed} <- Workers, not is_map(Observed) orelse maps:get(db_info, Observed, undefined) =/= Info] of
                        [] -> ok;
                        Nodes -> violation(worker_db_info, #{nodes => Nodes, workers => length(Workers)})
                    end
                end,
                fun() -> log_copies(Tab, current(CState), length(Workers)) end
            ]);
        _ ->
            violation(leader, #{term => Term, leaders => [T || {T, _, _} <- Leaders]})
    end.

%% The number of nodes with a LogServer of the current epoch is 3, or the
%% number of the workers that run if it is lower.
log_copies(Tab, #{epoch := Epoch, logs := Logs}, WorkerCount) ->
    Nodes = lists:usort([Node || {_Id, Pid} <- Logs, [Node] <- ets:match(Tab, {{at, Pid}, '$1', log})]),
    Copies = length(Nodes),
    case min(3, WorkerCount) of
        Allowed when Copies >= Allowed -> ok;
        Allowed -> violation(log_copies, #{epoch => Epoch, copies => Copies, allowed => Allowed})
    end.

%% The checks of the second cluster at the end of a run with two
%% clusters. See "Runs with two clusters".
second_final(#{second_cluster := false}) ->
    ok;
second_final(#{tab := Tab}) ->
    [{second_cluster, TabB, LocalB}] = ets:lookup(Tab, second_cluster),
    case ets:lookup(TabB, b_final) of
        [] ->
            violation(b_live, #{acks => length(ets:match(TabB, {{b_ack, '_'}, '_'}))});
        [{b_final, Final}] ->
            Read = [Counter || [Counter] <- ets:match(TabB, {{b_ack, '_'}, '$1'})],
            case second_generation(LocalB) =:= 0 andalso (Final < length(Read) orelse lists:max(Read) >= Final) of
                true -> violation(b_counter, #{final => Final, acks => length(Read), highest_read => lists:max(Read)});
                false -> ok
            end
    end.

%% Whether the term of each worker node that runs has the list `Members'.
%% See "Change of the coordinators" in `redwall_peace': an operator
%% waits until every node has learned the list before the next change.
workers_learned(Tab, Members) ->
    Key = redwall_dst_client:term_key(),
    Expected = lists:sort(Members),
    Workers = [Node || [Node, Pid] <- ets:match(Tab, {{worker, '$1'}, '$2', '_'}), is_process_alive(Pid)],
    lists:all(
        fun(Node) ->
            case eta_net:with_node(Node, fun() -> eta_ns:pt_get(Key, none) end) of
                {_Change, List} -> lists:sort(List) =:= Expected;
                none -> true
            end
        end,
        Workers
    ).

%% The checks of a run with changes of the coordinators, at the end of
%% the run. See "Runs with changes of the coordinators".
coordinators_final(#{coordinator_changes := false}) ->
    ok;
coordinators_final(#{tab := Tab, cstate := CState, ops := Ops}) ->
    Busy = [N || [N, Pid] <- ets:match(Tab, {{coordinator_admin, '$1'}, '$2'}), lists:member(Pid, Ops), is_process_alive(Pid)],
    [{members, Members}] = ets:lookup(Tab, members),
    Expected = lists:sort(Members),
    {Change, List} = maps:get(coordinators, cstate(CState), {0, []}),
    Key = redwall_dst_client:term_key(),
    Workers = [Node || [Node, Pid] <- lists:sort(ets:match(Tab, {{worker, '$1'}, '$2', '_'})), is_process_alive(Pid)],
    Learned = [{Node, eta_net:with_node(Node, fun() -> eta_ns:pt_get(Key, none) end)} || Node <- Workers],
    first_violation([
        fun() ->
            case Busy of
                [] -> ok;
                _ -> violation(coordinator_change_done, #{operations => Busy})
            end
        end,
        fun() ->
            %% A change whose client got no answer from a leader is not
            %% checked here. `coordinator_list' checks every change.
            case [C || [C] <- ets:match(Tab, {{coordinator_change, '_'}, '$1'}), not lists:member(maps:get(members, C), [unknown, lists:sort(maps:get(list, C))])] of
                [] -> ok;
                [Wrong | _] -> violation(coordinator_members, Wrong)
            end
        end,
        fun() ->
            case lists:sort(List) of
                Expected -> ok;
                _ -> violation(coordinator_list, #{members => Expected, list => List, change => Change})
            end
        end,
        fun() ->
            case [{Node, Term} || {Node, Term} <- Learned, Term =/= {Change, List}] of
                [] -> ok;
                Stale -> violation(coordinators_learned, #{change => Change, list => List, nodes => Stale})
            end
        end
    ]).

%% Ends a run with ClusterControllers when the checks of `check_final/2'
%% hold. Such a run has a large number of settle steps, because a call
%% that was in progress at the last operation can wait for its time
%% limit.
settle_done(State = #{controller := true, last_op := Last}) when is_integer(Last) ->
    final_checks(State) =:= ok;
settle_done(State = #{watches := live}) ->
    final_checks(State) =:= ok;
%% A run of the workload `conflict' ends when both clients have an answer
%% to their commit and the checks of `check_final/2' hold, so that the page
%% of the run ends with the commits.
settle_done(State = #{workload := conflict, tab := Tab}) ->
    length(ets:match(Tab, {{ack, '_'}, '_', '_'})) + length(ets:match(Tab, {{rejected, '_'}, '_'})) =:= 2 andalso
        final_checks(State) =:= ok;
settle_done(_State) ->
    false.

%% Records the statistics of the run, once for each run.
%%
%% eta calls `check_final/2' at the end of a run that has no violation,
%% before it releases the processes of the run. eta calls `terminate/1'
%% after the release. A released process runs in real time: a client can
%% write one more row to the table of the run, and a StorageServer can
%% apply one more record, before `terminate/1' reads them. The sums of two
%% runs of one seed then differed by 1 in a counter. `check_final/2'
%% therefore records the statistics. `terminate/1' records them only for a
%% run that ended without a call of `check_final/2'.
record_run_stats(#{tab := Tab, cstate := CState}) ->
    case ets:insert_new(Tab, {stats_recorded, true}) of
        true -> record_run_stats(Tab, CState);
        false -> ok
    end.

%% Copies the client history to the table of the caller, once for each run.
%%
%% The copy has the same condition as the statistics: the scheduler of eta
%% must still hold the processes of the run. Otherwise a client can write
%% one more row, and two runs of one seed have different histories.
%% `check_final/2' copies the history. `terminate/1' copies it only for a
%% run that ended without a call of `check_final/2', for example with an
%% error of the harness.
copy_history(#{tab := Tab, history := Table}) ->
    case ets:insert_new(Tab, {history_copied, true}) of
        true -> redwall_dst_history:copy(Tab, Table);
        false -> ok
    end.

%% The statistics of a run with sessions: the sessions that the leaders
%% opened and ended, the audits that succeeded, and the length of the
%% run.
record_session_stats(Tab) ->
    %% The time of the virtual clock at the end of the run.
    bump(session_run_ms, eta_time:now_ms()),
    Closes = [Row || [Row] <- ets:match(Tab, {{session_close, '_'}, '$1'})],
    bump(session_closes_ok, length([ok || #{outcome := ok} <- Closes])),
    bump(session_closes_failed, length([Outcome || #{outcome := Outcome} <- Closes, Outcome =/= ok])),
    %% The calls that returned `ok' before `grace_ms'.
    bump(session_closes_fast, length([Ms || #{outcome := ok, ms := Ms} <- Closes, Ms < 500])),
    bump(sessions_opened, length(ets:match(Tab, {{session_opened, '_'}, '_'}))),
    bump(sessions_ended, length(ets:match(Tab, {{session_ended, '_'}, '_'}))),
    [
        bump(Counter, case ets:lookup(Tab, Counter) of [{Counter, Count}] -> Count; [] -> 0 end)
     || Counter <- [session_audits, session_closes_checked]
    ],
    _ = ets:member(Tab, owned) andalso record_owned_stats(Tab),
    ok.

%% The statistics of a run with owned keys: the writes of the clients by
%% their outcome, the acknowledged takes of a key of a session that is not
%% open, the transactions of the cleanup that a leader reported, and the
%% sessions whose cleanup two leaders performed. `session_owned_audit_ended'
%% counts the owned keys of ended sessions that the audits read.
record_owned_stats(Tab) ->
    Writes = [Write || [Write] <- ets:match(Tab, {{owned_write, '_'}, '$1'})],
    Outcomes = [Outcome || #{outcome := Outcome} <- Writes],
    bump(session_owned_acked, length([acked || {acked, _} <- Outcomes])),
    bump(session_owned_ended, length([ended || ended <- Outcomes])),
    bump(session_owned_conflict, length([conflict || conflict <- Outcomes])),
    bump(session_owned_unknown, length([unknown || unknown <- Outcomes])),
    bump(session_owned_takes, lists:sum([Takes || #{takes := Takes, outcome := {acked, _}} <- Writes])),
    Cleanups = [Result || [Result] <- ets:match(Tab, {{session_cleanup, '_'}, '$1'})],
    bump(session_owned_cleanups, length(Cleanups)),
    bump(session_owned_cleanup_rows, lists:sum([Rows || #{rows := Rows} <- Cleanups])),
    bump(session_owned_cleanups_partial, length([Id || #{id := Id, complete := false} <- Cleanups])),
    Changed = [
        Id
     || Id <- lists:usort([Id || #{id := Id, complete := false} <- Cleanups]),
        length(lists:usort([Term || #{id := Other, term := Term} <- Cleanups, Other =:= Id])) > 1
    ],
    bump(session_owned_cleanups_two_leaders, length(Changed)),
    [
        bump(Counter, case ets:lookup(Tab, Counter) of [{Counter, Count}] -> Count; [] -> 0 end)
     || Counter <- [session_owned_audit_keys, session_owned_audit_ended]
    ],
    ok.

record_run_stats(Tab, CState) ->
    ok = record_stats(Tab),
    _ = ets:member(Tab, watch_clears) andalso record_watch_stats(Tab, CState),
    lists:foreach(
        fun(Storage) ->
            case eta_observe:read(Storage) of
                Observed = #{rollbacks := Rollbacks, copies := Copies} ->
                    bump(rollbacks, Rollbacks),
                    bump(storage_copies, Copies),
                    %% The answers of the StorageServers to watches.
                    bump(storage_watches_fired, maps:get(watches_fired, Observed, 0)),
                    bump(storage_watches_timed_out, maps:get(watches_timed_out, Observed, 0)),
                    %% The answers `popped' of a LogServer with a popped
                    %% version above the version of the StorageServer.
                    bump(storage_popped, maps:get(popped, Observed, 0));
                _ ->
                    ok
            end
        end,
        storages(Tab)
    ),
    ok.

terminate(State = #{tab := Tab, cstate := CState, ops := Ops}) ->
    ok = record_run_stats(State),
    ok = copy_history(State),
    %% A ClusterController, a worker and a StorageServer start temporary
    %% processes with a monitor and without a link: a read of the
    %% coordinated state, a pop, a recruitment, a question to the peers.
    %% Such a process does not end with the process that started it. The
    %% harness kills it too. Otherwise it runs after the end of the run,
    %% in real time, and can act during the next run of the same Erlang
    %% node.
    Parents =
        [Pid || [Pid] <- ets:match(Tab, {{controller, '_'}, '$1'})] ++
            [Pid || [Pid] <- ets:match(Tab, {{worker, '_'}, '$1', '_'})] ++
            [Pid || [Pid] <- ets:match(Tab, {{storage_started, '_'}, '$1'})],
    Temporary = lists:usort([
        Child
     || Parent <- Parents, {monitors, Monitors} <- [erlang:process_info(Parent, monitors)], {process, Child} <- Monitors, is_pid(Child)
    ]),
    %% The ClusterControllers and the workers are killed first, so that
    %% no ClusterController recruits after this point.
    ok = kill_all([Pid || [Pid] <- ets:match(Tab, {{controller, '_'}, '$1'})]),
    ok = kill_all([Pid || [Pid] <- ets:match(Tab, {{worker, '_'}, '$1', '_'})]),
    ok = kill_all(Temporary),
    Started =
        [Pid || [Pid] <- ets:match(Tab, {{sequencer, '_'}, '$1'})] ++
            [Pid || [Pid] <- ets:match(Tab, {{resolver, '_'}, '$1'})] ++
            [Pid || [Pid, _] <- ets:match(Tab, {{proxy, '_'}, '$1', '$2'})],
    %% The Sequencers are killed first, so that no recovery recruits a
    %% LogServer after the harness has read the table of the run.
    %% The process of a watch is not linked to its client, and it does not
    %% end with its client while it waits for the answer to a read.
    Watchers = [Pid || [Pid] <- ets:match(Tab, {{watcher, '_', '_'}, '$1'})],
    ok = kill_all(Started ++ Ops ++ Watchers),
    ok = kill_all([Pid || {_Id, Pid} <- log_pids(Tab)]),
    ok = kill_all([Pid || [Pid] <- ets:match(Tab, {{storage_started, '_'}, '$1'})] ++ [Pid || {local, Pid} <- [CState]]),
    ok = terminate_second(Tab),
    ok = redwall_dst_machine:clear(),
    _ = [clear_dir(disk_dir()) || {peace, _Tab, _Ids} <- [CState]],
    _ = [clear_terms(Tab) || {peace, _Tab, _Ids} <- [CState]],
    catch ets:delete(Tab),
    ok.

%% ---------------------------------------------------------------------------
%% Statistics
%% ---------------------------------------------------------------------------

%% The sums over the runs since `reset_stats/0'. A test uses the sums to
%% show that the runs reached the states that the test is about.
stats() ->
    case ets:whereis(?STATS) of
        undefined -> #{};
        _ -> maps:from_list(ets:tab2list(?STATS))
    end.

reset_stats() ->
    case ets:whereis(?STATS) of
        undefined ->
            Owner = spawn(fun() ->
                receive
                    stop -> ok
                end
            end),
            ?STATS = ets:new(?STATS, [named_table, public, {heir, Owner, none}]),
            ok;
        _ ->
            true = ets:delete_all_objects(?STATS),
            ok
    end.

bump(Key) ->
    bump(Key, 1).

bump(Key, N) ->
    case ets:whereis(?STATS) of
        undefined -> ok;
        _ -> _ = ets:update_counter(?STATS, Key, N, {Key, 0})
    end,
    ok.

record_stats(Tab) ->
    Epochs = [Epoch || [Epoch] <- ets:match(Tab, {{recovered, '_'}, '$1', '_', '_'})],
    bump(runs),
    _ = ets:member(Tab, sessions) andalso record_session_stats(Tab),
    bump(selects, case ets:lookup(Tab, selects) of [{selects, Selects}] -> Selects; [] -> 0 end),
    %% The counters of a run with mixed keys: the reads and the
    %% acknowledged writes of the number key in each of its two forms,
    %% and the rows of a range read with a key in another form than the
    %% form of the client. The other runs do not have these statistics.
    [
        bump(Counter, case ets:lookup(Tab, Counter) of [{Counter, Count}] -> Count; [] -> 0 end)
     || ets:member(Tab, keys),
        Counter <- [integer_key_reads, float_key_reads, integer_key_writes, float_key_writes, other_form_rows]
    ],
    bump(range_option_reads, case ets:lookup(Tab, range_option_reads) of [{range_option_reads, Optioned}] -> Optioned; [] -> 0 end),
    [
        bump(Counter, case ets:lookup(Tab, Counter) of [{Counter, Count}] -> Count; [] -> 0 end)
     || Counter <- [overlapping_reads, own_write_checks, on_errors]
    ],
    %% The watches: the committed ones, the ready futures, the reads
    %% after a ready future, the futures with the error of a failed
    %% commit, the futures that were not ready in the time of the client,
    %% and the clients whose first read failed.
    [
        bump(Stat, length(ets:match(Tab, {{Row, '_'}, '_'})))
     || {Stat, Row} <- [
            {watches, watch},
            {watches_ready, watch_fired},
            {watch_rereads, watch_checked},
            {watch_commit_errors, watch_error},
            {watches_not_ready, watch_pending},
            {watch_no_read, watch_no_read}
        ]
    ],
    bump(runs_with_two_leaders, length(ets:lookup(Tab, two_leaders))),
    bump(leaders, length(ets:match(Tab, {{leader, '_'}, '_'}))),
    bump(role_failures, length(ets:match(Tab, {{role_failed, '_'}, '_'}))),
    bump(widenings, length(ets:match(Tab, {{widening, '_'}, '_'}))),
    bump(superseded, length(ets:match(Tab, {{superseded, '_'}, '_'}))),
    bump(acks, length(ets:match(Tab, {{ack, '_'}, '_', '_'}))),
    %% The changes and the replacements of the coordinators that ended.
    bump(coordinator_changes, length(ets:match(Tab, {{coordinator_change, '_'}, '_'}))),
    bump(coordinator_replacements, length(ets:match(Tab, {{coordinator_replaced, '_'}, '_'}))),
    %% The acknowledged increments of the second cluster, and the runs in
    %% which the second cluster was reset.
    _ = [
        begin
            bump(b_acks, length(ets:match(TabB, {{b_ack, '_'}, '_'}))),
            bump(b_failed, length(ets:match(TabB, {{b_failed, '_'}, '_'}))),
            bump(b_resets, min(1, second_generation(LocalB)))
        end
     || {second_cluster, TabB, LocalB} <- ets:lookup(Tab, second_cluster)
    ],
    bump(unknown, length(ets:match(Tab, {{unknown, '_'}, '_'}))),
    bump(not_committed, length(ets:match(Tab, {{rejected, '_'}, not_committed}))),
    bump(too_old, length(ets:match(Tab, {{rejected, '_'}, transaction_too_old}))),
    ets:member(Tab, rate) andalso record_rate_stats(Tab),
    Batched = ets:match(Tab, {{batched, '_'}, '$1', '$2'}),
    bump(batched_requests, lists:sum([Requests || [Requests, _] <- Batched])),
    bump(batched_read_versions, lists:sum([ReadVersions || [_, ReadVersions] <- Batched])),
    bump(no_read_version, length(ets:match(Tab, {{no_read_version, '_'}, '_'}))),
    bump(no_read, length(ets:match(Tab, {{no_read, '_'}, '_'}))),
    %% The reads below the MVCC window of the StorageServer.
    bump(read_too_old, length(ets:match(Tab, {{read_too_old, '_'}, '_'}))),
    %% The acknowledged transactions that have their LSN together with
    %% another acknowledged transaction.
    LSNs = [LSN || [LSN] <- ets:match(Tab, {{ack, '_'}, '_', '$1'})],
    Repeated = LSNs -- lists:usort(LSNs),
    bump(batched, length([LSN || LSN <- LSNs, lists:member(LSN, Repeated)])),
    bump(reads, length([x || [#{values := [_ | _]}] <- ets:match(Tab, {{read, '_'}, '$1'})])),
    %% The transactions with reads from a StorageServer that the harness
    %% started after a kill.
    bump(reads_after_restart, length([x || [#{values := [_ | _], storage := G}] <- ets:match(Tab, {{read, '_'}, '$1'}), G > 0])),
    %% The transactions with reads at a time when a StorageServer of the
    %% run was not alive, in a run with several StorageServers.
    bump(reads_with_one_down, length([x || [#{values := [_ | _], down := {Down, Count}}] <- ets:match(Tab, {{read, '_'}, '$1'}), Down > 0, Count > 1])),
    bump(reads_by_message, length([x || [#{values := [_ | _], direct := false}] <- ets:match(Tab, {{read, '_'}, '$1'})])),
    %% The transactions with reads of a client on the node of a
    %% StorageServer, with direct reads.
    bump(reads_on_storage_node, length([x || [#{values := [_ | _], direct := true, local := true}] <- ets:match(Tab, {{read, '_'}, '$1'})])),
    bump(storages, length(ets:match(Tab, {{storage, '_'}, '_', '_', '_'}))),
    %% The LogServers that run at the end of the run and have discarded
    %% records after a pop.
    bump(popped_logs, length([x || {_Id, #{popped := Popped}} <- logs(Tab), Popped > 0])),
    %% The acknowledged transactions that cleared a key.
    bump(clears, length([x || [#{clears := [_ | _]}] <- ets:match(Tab, {{txn, '_'}, '$1'})])),
    bump(range_reads, length([x || [#{ranges := [_ | _]}] <- ets:match(Tab, {{read, '_'}, '$1'})])),
    %% The acknowledged transactions with a read range.
    bump(range_acks, length([x || [#{ranges := [_ | _]}] <- ets:match(Tab, {{txn, '_'}, '$1'})])),
    bump(recoveries, length(Epochs)),
    bump(recoveries_failed, length(ets:match(Tab, {{recovery_failed, '_'}, '_'}))),
    %% The number of failed recoveries for each kind of reason.
    lists:foreach(
        fun
            ([{exit, Reason}]) when is_tuple(Reason) -> bump({recovery_failed, exit, element(1, Reason)});
            ([{exit, Reason}]) -> bump({recovery_failed, exit, Reason});
            ([Reason]) when is_tuple(Reason) -> bump({recovery_failed, element(1, Reason)});
            ([Reason]) -> bump({recovery_failed, Reason})
        end,
        ets:match(Tab, {{recovery_failed, '_'}, '$1'})
    ),
    bump(runs_with_three_epochs, length([x || lists:max([0 | Epochs]) >= 3])),
    ok.

%% The statistics of a run with a limit of the commit rate: the commits
%% that the Proxies rejected, and the runs in which a Proxy delayed a
%% commit.
record_rate_stats(Tab) ->
    bump(process_behind, length(ets:match(Tab, {{rejected, '_'}, process_behind}))),
    Delayed = [Count || [Count] <- ets:match(Tab, {{delayed, '_'}, '$1'})],
    bump(delayed, lists:sum(Delayed)),
    bump(runs_with_delay, length([x || lists:sum(Delayed) > 0])).

%% The statistics of a run with the config `watch_clears':
%%
%% <ul>
%% <li>`watches_set', `watches_read' and `watches_clear' - the committed
%%   watches of each kind of transaction.</li>
%% <li>`watches_ready_set', `watches_ready_read' and
%%   `watches_ready_clear' - the ready futures of each kind.</li>
%% <li>`watches_changed_back' - the reads after a ready future that
%%   returned the value of the watch, after a change and a change back of
%%   the key.</li>
%% <li>`watch_keys_changed_back' - the records that no recovery
%%   discarded and that gave a key of the watches the value that the key
%%   had before the previous change of the key.</li>
%% <li>`watches_waiting_after_change' - the watches whose future is not
%%   ready at the end of the run, and whose key had another value than
%%   the value of the watch after a record above the version of the
%%   watch. The clients of a run with faults stop to wait after 3,000
%%   ms.</li>
%% <li>`late_watches', `late_watches_ready' and `late_changes' - the
%%   committed late watches, their ready futures, and the committed late
%%   changes.</li>
%% <li>`late_changes_above' - the late changes with a commit version
%%   above the version of every late watch of their key.</li>
%% <li>`late_retries' and `late_recoveries' - the failed attempts of the
%%   late clients, and their requests for a recovery.</li>
%% </ul>
record_watch_stats(Tab, CState) ->
    bump(watches_changed_back, length(ets:match(Tab, {{watch_changed_back, '_'}, '_'}))),
    Histories = #{Key => watch_history(Tab, CState, Key) || Key <- [redwall_dst_client:watch_key(I) || I <- [1, 2]]},
    Back = fun
        Back([{_, Value}, Middle = {_, Other} | Rest = [{_, Value} | _]]) when Other =/= Value -> 1 + Back([Middle | Rest]);
        Back([_ | Rest]) -> Back(Rest);
        Back([]) -> 0
    end,
    bump(watch_keys_changed_back, lists:sum([Back([{0, not_found} | History]) || History <- maps:values(Histories)])),
    bump(
        watches_waiting_after_change,
        length([
            C
         || [C, #{key := Key, value := Value, version := Version}] <- ets:match(Tab, {{watch, '$1'}, '$2'}),
            not ets:member(Tab, {watch_fired, C}),
            lists:any(fun({LSN, After}) -> LSN > Version andalso After =/= Value end, maps:get(Key, Histories))
        ])
    ),
    bump(late_changes, length(ets:match(Tab, {{late_change, '_'}, '_'}))),
    Watches = [{C, Watch, ets:member(Tab, {watch_fired, C})} || [C, Watch] <- ets:match(Tab, {{watch, '$1'}, '$2'})],
    lists:foreach(
        fun({_C, #{kind := Kind}, Ready}) ->
            bump(list_to_atom(lists:concat(["watches_", Kind]))),
            _ = Ready andalso bump(list_to_atom(lists:concat(["watches_ready_", Kind])))
        end,
        Watches
    ),
    Late = [{Watch, Ready} || {_C, Watch = #{late := true}, Ready} <- Watches],
    bump(late_watches, length(Late)),
    bump(late_watches_ready, length([x || {_Watch, true} <- Late])),
    %% The late changes with a commit version above the version of every
    %% late watch of their key.
    bump(
        late_changes_above,
        length([
            x
         || [#{key := Key, version := Version}] <- ets:match(Tab, {{late_change, '_'}, '$1'}),
            Late =/= [],
            lists:all(fun({#{key := Watched, version := Watch}, _Ready}) -> Watched =/= Key orelse Watch < Version end, Late)
        ])
    ),
    [
        bump(Counter, case ets:lookup(Tab, Counter) of [{Counter, Count}] -> Count; [] -> 0 end)
     || ets:member(Tab, late_watches), Counter <- [late_retries, late_recoveries]
    ],
    ok.

%% ---------------------------------------------------------------------------
%% Invariants
%% ---------------------------------------------------------------------------

no_loss(Tab) ->
    case [Reason || [Reason = {missing_record, _}] <- ets:match(Tab, {{recovery_failed, '_'}, '$1'})] of
        [] -> ok;
        [Reason | _] -> violation(no_loss, #{reason => Reason})
    end.

unique_versions(Tab, Acks) ->
    ByLSN = lists:foldl(
        fun({C, Epoch, LSN}, Acc) ->
            [{_, #{index := Index}}] = ets:lookup(Tab, {txn, C}),
            maps:update_with(LSN, fun(L) -> [{Epoch, Index, C} | L] end, [{Epoch, Index, C}], Acc)
        end,
        #{},
        Acks
    ),
    %% The acknowledgements of one LSN have one epoch, and each has its own
    %% index.
    Same = fun(Who) ->
        length(lists:usort([Epoch || {Epoch, _Index, _C} <- Who])) > 1 orelse
            length(lists:usort([Index || {_Epoch, Index, _C} <- Who])) < length(Who)
    end,
    case [{LSN, Who} || {LSN, Who = [_, _ | _]} <- maps:to_list(ByLSN), Same(Who)] of
        [] -> ok;
        [{LSN, Who} | _] -> violation(unique_versions, #{lsn => LSN, acknowledged => lists:sort(Who)})
    end.

durable(Acks, CState) ->
    Ended = maps:from_list([{Epoch, End} || #{epoch := Epoch, end_version := End} <- maps:get(old, cstate(CState), [])]),
    case [{C, Epoch, LSN, maps:get(Epoch, Ended)} || {C, Epoch, LSN} <- Acks, is_map_key(Epoch, Ended), LSN > maps:get(Epoch, Ended)] of
        [] ->
            ok;
        [{C, Epoch, LSN, End} | _] ->
            violation(durable, #{client => C, epoch => Epoch, lsn => LSN, end_version => End})
    end.

body_available(Acks, Logs) ->
    Missing = [
        {C, Epoch, LSN}
     || {C, Epoch, LSN} <- Acks,
        not lists:any(
            fun
                ({{E, _Index}, Log = #{records := Records}}) when E =:= Epoch ->
                    LSN =< maps:get(popped, Log, 0) orelse has_body(LSN, C, Records);
                (_) ->
                    false
            end,
            Logs
        )
    ],
    case Missing of
        [] -> ok;
        [{C, Epoch, LSN} | _] -> violation(body_available, #{client => C, epoch => Epoch, lsn => LSN})
    end.

%% `Successors' maps an ended epoch to the epoch that ended it, from the
%% order of the log systems in the coordinated state. The table of the run
%% has the PEV and the RV of each recovery that ended.
copied(Tab, Acks, CState, Logs) ->
    #{current := Current, old := Old} = maps:merge(#{current => undefined, old => []}, cstate(CState)),
    Chain = [Epoch || #{epoch := Epoch} <- [Current | Old], Current =/= undefined],
    Successors = maps:from_list(lists:zip(tl(Chain ++ [none]), Chain)),
    Ranges = maps:from_list([{Epoch, {PEV, RV}} || [Epoch, PEV, RV] <- ets:match(Tab, {{recovered, '_'}, '$1', '$2', '$3'})]),
    Missing = [
        {C, Epoch, LSN, Id}
     || {C, Epoch, LSN} <- Acks,
        is_map_key(Epoch, Successors),
        New <- [maps:get(Epoch, Successors)],
        is_map_key(New, Ranges),
        {PEV, RV} <- [maps:get(New, Ranges)],
        LSN > PEV,
        LSN =< RV,
        {Id = {E, _Index}, Log = #{records := Records}} <- Logs,
        E =:= New,
        LSN > maps:get(popped, Log, 0),
        not has_body(LSN, C, Records)
    ],
    case Missing of
        [] -> ok;
        [{C, Epoch, LSN, Id} | _] -> violation(copied, #{client => C, epoch => Epoch, lsn => LSN, log => Id})
    end.

%% A StorageServer that runs has a version at or above the popped version
%% of every LogServer that runs. A LogServer discards a record that every
%% StorageServer of the cluster has stored, and a StorageServer keeps its
%% data in memory. The harness keeps one StorageServer with the discarded
%% records (`expendable/2').
popped_stored(Tab, Logs) ->
    case lists:max([0 | [maps:get(popped, Log, 0) || {_Id, Log} <- Logs]]) of
        0 ->
            ok;
        Popped ->
            Versions = [storage_version(Storage) || Storage <- storages(Tab), is_process_alive(Storage)],
            case lists:max([0 | Versions]) >= Popped of
                true -> ok;
                false -> violation(popped_stored, #{popped => Popped, versions => Versions})
            end
    end.

%% The version of a StorageServer from its published state, or 0.
storage_version(Storage) ->
    case eta_observe:read(Storage) of
        #{version := Version} -> Version;
        _ -> 0
    end.

%% Whether the harness can kill the StorageServer. In a run with the pop,
%% another StorageServer must run with a version above 0 that is at or
%% above the version of this one. A pop version is at or below the
%% version of a StorageServer that answered for it, so a StorageServer
%% with every discarded record then runs after the kill.
expendable(Tab, Storage) ->
    not ets:member(Tab, pop) orelse
        begin
            Mine = storage_version(Storage),
            lists:any(
                fun(Other) ->
                    Other =/= Storage andalso is_process_alive(Other) andalso storage_version(Other) > 0 andalso storage_version(Other) >= Mine
                end,
                storages(Tab)
            )
        end.

%% The record `LSN' has a body with an entry of the client `C'.
has_body(LSN, C, Records) ->
    case gb_trees:lookup(LSN, Records) of
        {value, {_Prev, {batch, Entries}}} ->
            lists:any(
                fun
                    (Entry) when is_list(Entry) -> lists:any(fun(Mutation) -> match_client(Mutation, C) end, Entry);
                    (_Other) -> false
                end,
                Entries
            );
        _ -> false
    end.

match_client({set, _Key, {client, Writer}}, C) -> Writer =:= C;
match_client(_Mutation, _C) -> false.

%% `no_conflict' and `read_version_order'. `no_conflict' compares every
%% pair of acknowledged transactions. `read_version_order' compares every
%% read version with every acknowledged transaction. The harness checks
%% them only when the number of acknowledged transactions or the number of
%% read versions has changed.
transactions(Tab, Acks, Logs) ->
    Reads = [Read#{client => C} || [C, Read] <- ets:match(Tab, {{read, '$1'}, '$2'})],
    Rejected = [C || [C] <- ets:match(Tab, {{rejected, '$1'}, '_'})],
    Count = {length(Acks), length(Reads), length([x || #{values := _} <- Reads]), length(Rejected)},
    case ets:lookup(Tab, transactions_checked) of
        [{_, Count}] ->
            ok;
        _ ->
            Txns = [
                Txn#{client => C, epoch => Epoch, version => LSN}
             || {C, Epoch, LSN} <- Acks, [{_, Txn}] <- [ets:lookup(Tab, {txn, C})]
            ],
            case first_violation([fun() -> no_conflict(Txns) end, fun() -> read_version_order(Reads, Txns) end, fun() -> read_value(Reads, Txns, open_clears(Tab, Acks, Rejected), written(Tab, Logs)) end]) of
                ok ->
                    true = ets:insert(Tab, {transactions_checked, Count}),
                    ok;
                Violation ->
                    Violation
            end
    end.

no_conflict(Txns) ->
    Conflicts = [
        {T, W}
     || T = #{read_version := ReadVersion, version := Version, index := Index, reads := Reads} <- Txns,
        W = #{version := Written, index := WriterIndex, writes := Writes, clears := Clears} <- Txns,
        Written > ReadVersion,
        %% An earlier version, or an earlier transaction of the batch.
        {Written, WriterIndex} < {Version, Index},
        %% A key that the reader read and the writer wrote or cleared.
        [Key || Key <- Writes ++ Clears, lists:member(Key, Reads)] =/= []
    ],
    case Conflicts of
        [] ->
            ok;
        [{T, W} | _] ->
            violation(no_conflict, #{
                reader => maps:with([client, epoch, read_version, version, index, reads], T),
                writer => maps:with([client, epoch, version, index, writes, clears], W)
            })
    end.

%% `Reads' are the read versions that the clients received, also of the
%% transactions that did not commit.
read_version_order(Reads, Txns) ->
    Stale = [
        {T, A}
     || T = #{read_version := ReadVersion, start := Start} <- Reads,
        A = #{version := Version, 'end' := End} <- Txns,
        End < Start,
        ReadVersion < Version
    ],
    case Stale of
        [] ->
            ok;
        [{T, A} | _] ->
            violation(read_version_order, #{
                reader => maps:with([client, reader_epoch, read_version], T),
                acknowledged => maps:with([client, epoch, version], A)
            })
    end.

%% The keys that a transaction without a known result cleared: the cleared
%% keys of every client that started a commit and received neither an
%% acknowledgement nor a rejection. Such a clear can be applied.
open_clears(Tab, Acks, Rejected) ->
    Done = [C || {C, _Epoch, _LSN} <- Acks] ++ Rejected,
    lists:usort(lists:append([Clears || [C, Clears] <- ets:match(Tab, {{attempt, '$1'}, '$2'}), not lists:member(C, Done)])).

%% The LSN of the record of each client, from the records of the
%% LogServers that run. A client commits one transaction, and every write
%% of the transaction has the value `{client, C}'.
written(Tab, Logs) ->
    case ets:member(Tab, pop) of
        true -> maps:from_list([{C, LSN} || [C, LSN] <- ets:match(Tab, {{written, '$1'}, '$2'})]);
        false -> written(Logs)
    end.

%% Keeps the LSN of the record of each client in the table of the run. In
%% a run with the pop, a LogServer discards records, and the harness
%% needs the LSN of a discarded record for `read_value'. The harness
%% calls this function at each check, so it reads each record before a
%% LogServer discards it. For each LogServer it reads the records above
%% the Durable Version of its last call.
remember_written(Tab, Logs) ->
    lists:foreach(
        fun({Id, #{dv := DV, records := Records}}) ->
            Seen =
                case ets:lookup(Tab, {written_dv, Id}) of
                    [{_, Version}] -> Version;
                    [] -> -1
                end,
            case DV > Seen of
                true ->
                    true = ets:insert(Tab, [
                        {{written, C}, LSN}
                     || {LSN, {_Prev, {batch, Entries}}} <- gb_trees:to_list(Records),
                        LSN > Seen,
                        Entry <- Entries,
                        is_list(Entry),
                        {set, _Key, {client, C}} <- Entry
                    ]),
                    true = ets:insert(Tab, {{written_dv, Id}, DV});
                false ->
                    true
            end
        end,
        Logs
    ).

written(Logs) ->
    maps:from_list([
        {C, LSN}
     || {_Id, #{records := Records}} <- Logs,
        {LSN, {_Prev, {batch, Entries}}} <- gb_trees:to_list(Records),
        Entry <- Entries,
        is_list(Entry),
        {set, _Key, {client, C}} <- Entry
    ]).

%% `Reads' have the values that the clients read through the client
%% library: `{Key, not_found}' or `{Key, {Value, unknown}}'. The value of a
%% write is `{client, C}'. The LSN of the record that wrote the value is
%% the commit version of the client `C' if `C' received an
%% acknowledgement, and else the LSN of `Written'. `OpenClears' are the
%% keys of `open_clears/3'.
read_value(Reads, Txns, OpenClears, Written) ->
    ByClient0 = maps:from_list([{C, T} || T = #{client := C} <- Txns]),
    ByClient = {ByClient0, Written},
    Wrong = [
        {R, Key, Found, Reason}
     || R = #{read_version := ReadVersion, values := Values} <- Reads,
        {Key, Found} <- Values,
        Reason <- wrong_value(Key, Found, ReadVersion, ByClient, Txns, OpenClears)
    ],
    case Wrong of
        [] ->
            ok;
        [{R, Key, Found, Reason} | _] ->
            violation(read_value, #{
                reader => maps:with([client, reader_epoch, read_version], R),
                key => Key,
                found => Found,
                reason => Reason
            })
    end.

%% The reasons why the value `Found' is wrong. The empty list means that
%% the value is correct.
wrong_value(Key, not_found, ReadVersion, _ByClient, Txns, OpenClears) ->
    %% The key has no value if the last acknowledged transaction that
    %% changed the key cleared it, or if a transaction without a known
    %% result cleared the key.
    case lists:sort([{{Version, Index}, T} || T = #{version := Version, index := Index} <- changers(Key, 0, ReadVersion, Txns)]) of
        [] ->
            [];
        Changers ->
            {_Order, Last = #{clears := Clears}} = lists:last(Changers),
            [{missed, maps:with([client, epoch, version], Last)} || not lists:member(Key, Clears), not lists:member(Key, OpenClears)]
    end;
wrong_value(_Key, {{b, Writer}, _Written}, _ReadVersion, _ByClient, _Txns, _OpenClears) ->
    %% A value of the second cluster of a run with two clusters.
    [{second_cluster_value, Writer}];
wrong_value(Key, {{client, Writer}, unknown}, ReadVersion, {ByClient, Logged}, Txns, OpenClears) ->
    case {ByClient, Logged} of
        {#{Writer := #{version := Written}}, _} ->
            wrong_value(Key, {{client, Writer}, Written}, ReadVersion, ByClient, Txns, OpenClears);
        {_, #{Writer := Written}} ->
            wrong_value(Key, {{client, Writer}, Written}, ReadVersion, ByClient, Txns, OpenClears);
        _NoRecordOnALogServerThatRuns ->
            []
    end;
wrong_value(Key, {{client, Writer}, Written}, ReadVersion, ByClient, Txns, _OpenClears) ->
    [above_read_version || Written > ReadVersion] ++
        case ByClient of
            #{Writer := #{version := Version, writes := Writes}} ->
                [{writer_committed_at, Version} || Version =/= Written] ++ [writer_did_not_write_key || not lists:member(Key, Writes)];
            _ ->
                []
        end ++
        [{missed, maps:with([client, epoch, version], T)} || T <- changers(Key, Written, ReadVersion, Txns)] ++
        %% An acknowledged transaction of the same batch, after the writer.
        [
            {missed_in_batch, maps:with([client, epoch, version, index], T)}
         || #{Writer := #{version := Version, index := Index}} <- [ByClient],
            Version =:= Written,
            T = #{index := Later} <- changers(Key, Written - 1, Written, Txns),
            Later > Index
        ].

%% The acknowledged transactions that wrote or cleared `Key' at a commit
%% version above `After' and at or below `UpTo'.
changers(Key, After, UpTo, Txns) ->
    [
        T
     || T = #{version := Version, writes := Writes, clears := Clears} <- Txns,
        Version > After,
        Version =< UpTo,
        lists:member(Key, Writes) orelse lists:member(Key, Clears)
    ].

%% The coordinated state has the end version of each ended epoch. The
%% first version of the next epoch is the end version plus the gap.
storage_rollback(Tab, Storages, CState) ->
    %% In a run with the option `preempt' of eta, a step can end between
    %% two ETS calls of one callback of a StorageServer. The tables then
    %% have a part of a record, of a rollback or of a rise of the oldest
    %% version, and the published state is the state before the callback.
    %% The checks compare the tables with the published state, so the
    %% harness does not perform them while a StorageServer waits at a
    %% preemption point. It performs them at a later check.
    case lists:any(fun eta_sched:preempted/1, Storages) of
        true ->
            bump(storage_checks_skipped),
            ok;
        false ->
            storage_rollback_now(Tab, Storages, CState)
    end.

storage_rollback_now(Tab, Storages, CState) ->
    %% The checks read every write of each StorageServer, so the harness
    %% performs them only when a StorageServer or the coordinated state
    %% has changed.
    Observed = [observe(Storage) || Storage <- Storages],
    Old = maps:get(old, cstate(CState), []),
    Key = erlang:phash2({Observed, Old}),
    case ets:lookup(Tab, storage_checked) of
        [{_, Key}] ->
            ok;
        _ ->
            Checks =
                [fun() -> storage_rollback(One, Old) end || One <- Observed] ++
                    [fun() -> replicas_agree(A, B, Old) end || {I, A} <- lists:enumerate(Observed), {J, B} <- lists:enumerate(Observed), I < J],
            case first_violation(Checks) of
                ok ->
                    bump(storage_checks),
                    true = ets:insert(Tab, {storage_checked, Key}),
                    ok;
                Violation ->
                    Violation
            end
    end.

%% The published state of a StorageServer, with every version of every
%% key of its storage engine in the key `data'. The StorageServer
%% publishes the view of its store, which has no private table. See
%% `view/1' of `redwall_storage_ets'. The store of the engine
%% `ets' does not exist after the kill of the StorageServer.
%%
%% Each key of `data' is the canonical form of the key of the
%% StorageServer (`redwall_dst_client:canon/1'). A StorageServer has the
%% key of the last write that it applied, so two StorageServers can have
%% two forms of one key.
observe(Storage) ->
    case eta_observe:read(Storage) of
        Published = #{engine := Engine, view := View} ->
            try
                Data = redwall_storage:versions(#{engine => Engine, store => View}),
                Published#{data => maps:fold(fun(Key, Versions, Acc) -> Acc#{redwall_dst_client:canon(Key) => Versions} end, #{}, Data)}
            catch
                error:badarg -> no_table
            end;
        Other ->
            Other
    end.

%% Two StorageServers have the same writes for each key, for the versions
%% above the oldest version of both, up to the lower one of the two
%% versions. A write that a recovery discarded is not compared.
replicas_agree(#{version := VersionA, oldest := OldestA, data := DataA}, #{version := VersionB, oldest := OldestB, data := DataB}, Old) ->
    Low = max(OldestA, OldestB),
    High = min(VersionA, VersionB),
    Ends = [End || #{end_version := End} <- Old, End > 0],
    Compared = fun(Data) ->
        maps:filtermap(
            fun(_Key, Versions) ->
                case [Write || Write = {Written, _Change} <- Versions, Written > Low, Written =< High, not lists:any(fun(End) -> Written > End andalso Written < End + ?EPOCH_GAP end, Ends)] of
                    [] -> false;
                    Writes -> {true, Writes}
                end
            end,
            Data
        )
    end,
    {A, B} = {Compared(DataA), Compared(DataB)},
    case A =:= B of
        true ->
            ok;
        false ->
            Keys = [Key || Key <- lists:usort(maps:keys(A) ++ maps:keys(B)), maps:get(Key, A, []) =/= maps:get(Key, B, [])],
            Key = hd(Keys),
            violation(replicas_agree, #{key => Key, first => maps:get(Key, A, []), second => maps:get(Key, B, []), above => Low, up_to => High})
    end;
replicas_agree(_NoEventYetOrNoTable, _Other, _Old) ->
    ok.

storage_rollback(Observed, Old) ->
    case Observed of
        #{version := Version, data := Data} ->
            Ends = [End || #{end_version := End} <- Old, End > 0, Version >= End + ?EPOCH_GAP],
            Kept = [
                {Key, Written, End}
             || End <- Ends,
                {Key, Versions} <- maps:to_list(Data),
                {Written, _Value} <- Versions,
                Written > End,
                Written < End + ?EPOCH_GAP
            ],
            case Kept of
                [] -> ok;
                [{Key, Written, End} | _] -> violation(storage_rollback, #{key => Key, written => Written, end_version => End, storage_version => Version})
            end;
        _NoEventYet ->
            ok
    end.

kcv_below_dv(Logs) ->
    ByEpoch = lists:foldl(
        fun({{Epoch, _Index}, #{dv := DV, kcv := KCV}}, Acc) ->
            maps:update_with(Epoch, fun({MaxKCV, MinDV}) -> {max(MaxKCV, KCV), min(MinDV, DV)} end, {KCV, DV}, Acc)
        end,
        #{},
        Logs
    ),
    case [{Epoch, KCV, DV} || {Epoch, {KCV, DV}} <- maps:to_list(ByEpoch), KCV > DV] of
        [] -> ok;
        [{Epoch, KCV, DV} | _] -> violation(kcv_below_dv, #{epoch => Epoch, kcv => KCV, dv => DV})
    end.

chain(Logs) ->
    case [Id || {Id, #{records := Records}} <- Logs, not chained(gb_trees:to_list(Records))] of
        [] -> ok;
        [Id | _] -> violation(chain, #{log => Id})
    end.

%% The first record of a LogServer has any previous LSN.
chained([{LSN, _} | Rest = [{_Next, {Prev, _Body}} | _]]) ->
    Prev =:= LSN andalso chained(Rest);
chained(_) ->
    true.

first_violation([]) ->
    ok;
first_violation([Check | Rest]) ->
    case Check() of
        ok -> first_violation(Rest);
        Violation -> Violation
    end.

%% Every violation has a `property' key. `eta_shrink' compares two
%% failures by this key.
violation(Property, Detail) ->
    {violation, Detail#{property => Property}}.

%% ---------------------------------------------------------------------------
%% Internal
%% ---------------------------------------------------------------------------

spawn_op(Node, Fun, S = #{ops := Ops}) ->
    Pid = eta_run:spawn_op(Fun),
    ok = eta_net:place(Node, [Pid]),
    S#{ops := Ops ++ [Pid]}.

%% Element `R' of the list, counted in a circle, or `none'.
%% Ends the connection between the nodes `A' and `B', and counts the
%% messages that the disconnect lost.
disconnect(A, B, S) ->
    Before = maps:get(cancelled, eta_net:stats(), 0),
    true = eta_net:with_node(A, fun() -> eta_net:disconnect_node(B) end),
    Lost = maps:get(cancelled, eta_net:stats(), 0) - Before,
    bump(disconnects),
    bump(disconnect_messages, Lost),
    _ = Lost > 0 andalso bump(disconnects_with_loss),
    S.

%% The nodes that the node `Node' is connected to, in their order.
connected(Node) ->
    lists:sort(eta_net:with_node(Node, fun() -> eta_net:nodes() end)).

pick(_R, []) -> none;
pick(R, List) -> lists:nth(R rem length(List) + 1, List).

%% The random number of the 2 clients of the workload `conflict'. See
%% `redwall_dst_client:transaction/5'. The number gives each client the
%% same transaction:
%%
%% <ul>
%% <li>Bit 0 and bit 4 are set, and the other bits below 8 are not: the
%%   client reads key 1 and writes key 1.</li>
%% <li>`R rem 5' is 0: the client reads by message, not from the ETS
%%   table of the StorageServer.</li>
%% <li>`R rem 3' is not 0: the client commits at once, through the Proxy
%%   of the read version.</li>
%% <li>`R rem 7' and `R rem 11' are 2 or more: the client reads no range
%%   and clears no range.</li>
%% </ul>
conflict_r() -> 4625.

%% Starts the coordinator `Id' on its node.
%% A coordinator that was replaced keeps its data in a directory of its
%% own, so that it starts without the data of the server that it
%% replaces.
start_coordinator(Id = {_Name, Node}, S = #{tab := Tab, mode := Mode}) ->
    Dir =
        case ets:lookup(Tab, {coordinator_dir, Id}) of
            [{_, Replaced}] -> Replaced;
            [] -> disk_dir()
        end,
    spawn_op(Node, fun() -> redwall_dst_client:coordinator(Id, Dir, Mode) end, S).

%% Starts each killed coordinator again. A coordinator that a change
%% removed does not start again.
restart_coordinators(S = #{tab := Tab, cstate := {peace, Tab, _Ids}}) ->
    lists:foldl(
        fun(Id, Acc) ->
            case ets:member(Tab, {retired, Id}) of
                false ->
                    case ets:take(Tab, {coordinator_down, Id}) of
                        [_Row] ->
                            bump(restarts_coordinator),
                            start_coordinator(Id, Acc);
                        [] ->
                            Acc
                    end;
                true ->
                    Acc
            end
        end,
        S,
        started_coordinators(Tab)
    );
restart_coordinators(S) ->
    S.

%% Every coordinator that the run has started, in the order of the
%% start.
started_coordinators(Tab) ->
    case ets:lookup(Tab, coordinator_ids) of
        [{coordinator_ids, Ids}] -> Ids;
        [] -> []
    end.

%% Starts the process of a change or a replacement of the coordinators,
%% on the node `clients'.
admin(N, Fun, S0 = #{tab := Tab}) ->
    S = #{ops := Ops} = spawn_op(clients, Fun, S0),
    true = ets:insert(Tab, {{coordinator_admin, N}, lists:last(Ops)}),
    S.

%% Writes the list of the last change of the coordinators to the
%% configuration of every node: the term of the VM, which a simulated node
%% reads until it writes a term of its own. The operator does the same
%% when it writes the new list to the configuration with which every node
%% starts the cluster. A
%% simulated node that starts after the change then starts with the new
%% list, with 0 changes.
update_environment(#{tab := Tab, coordinator_changes := true}) ->
    [{environment, Known}] = ets:lookup(Tab, environment),
    case ets:lookup(Tab, coordinator_changes) of
        [{coordinator_changes, Latest}] when Latest > Known ->
            [{_, #{list := List}}] = ets:lookup(Tab, {coordinator_change, Latest}),
            ok = persistent_term:put(redwall_dst_client:term_key(), {0, List}),
            true = ets:insert(Tab, {environment, Latest}),
            ok;
        _ ->
            ok
    end;
update_environment(_S) ->
    ok.

%% Removes the terms of the list of the coordinators from the VM and from
%% each simulated node of the run.
clear_terms(Tab) ->
    Key = redwall_dst_client:term_key(),
    lists:foreach(fun([Node]) -> eta_net:with_node(Node, fun() -> eta_ns:pt_erase(Key) end) end, ets:match(Tab, {{node, '$1'}, '_'})),
    _ = persistent_term:erase(Key),
    ok.

%% The directory of the data of the coordinators. Every run uses this one
%% directory, so that the name of the directory is the same in every run.
%% The harness empties the directory before and after each run. The
%% environment variable `REDWALL_DST_DISK_DIR' sets the directory.
%% `dst/run.sh' gives each test a directory of its own, because the tests
%% run at the same time.
disk_dir() ->
    case os:getenv("REDWALL_DST_DISK_DIR") of
        false -> filename:join(filename:basedir(user_cache, "redwall_dst"), "disk");
        Dir -> Dir
    end.

%% Deletes the files and the directories of a directory. The function
%% uses `prim_file', because the file server is a process that no schedule
%% controls.
clear_dir(Dir) ->
    case prim_file:list_dir(Dir) of
        {ok, Names} ->
            lists:foreach(
                fun(Name) ->
                    Path = filename:join(Dir, Name),
                    case prim_file:delete(Path) of
                        ok ->
                            ok;
                        {error, _} ->
                            ok = clear_dir(Path),
                            ok = prim_file:del_dir(Path)
                    end
                end,
                Names
            );
        {error, enoent} ->
            ok
    end.

%% Reads the coordinated state that the process publishes. The read sends
%% no message to the process.
cstate({local, CState}) ->
    case eta_observe:read(CState) of
        {State, _Cas} when is_map(State) -> State;
        _ -> #{}
    end;
%% The state with the highest index that a server of the peace cluster has
%% applied. See `redwall_dst_machine'.
cstate({peace, Tab, _Ids}) ->
    case ets:lookup(Tab, cstate) of
        [{cstate, _Index, State}] -> State;
        [] -> #{}
    end.

current(CState) ->
    maps:get(current, cstate(CState), undefined).

%% The LogServers that run, from the table of the run.
log_pids(Tab) ->
    lists:sort([{Id, Pid} || [Id, Pid] <- ets:match(Tab, {{log, '$1'}, '$2'}), is_process_alive(Pid)]).

%% The published state of each LogServer that runs and has handled at least
%% one event.
logs(Tab) ->
    [{Id, State#{records := Tree, pid => Pid}} || {Id, Pid} <- log_pids(Tab), State <- [eta_observe:read(Pid)], is_map(State), is_map_key(records, State), Tree <- records(State)].

%% The records of a LogServer as a tree from the LSN to the previous LSN
%% and the body. The LogServer keeps the records in an ETS table. The
%% result is the empty list if the table does not exist.
records(#{records := Table}) ->
    try ets:tab2list(Table) of
        Rows -> [gb_trees:from_orddict([{LSN, {Prev, Body}} || {LSN, Prev, Body} <- Rows])]
    catch
        error:badarg -> []
    end.

%% Whether the kill of `Count' LogServers of the epoch leaves the epoch with
%% a LogServer that the harness has not killed. The harness kills at most 1
%% LogServer of an epoch that is not in the coordinated state.
may_kill_logs(Tab, CState, Epoch, Count) ->
    #{current := Current, old := Old} = maps:merge(#{current => undefined, old => []}, cstate(CState)),
    Limit =
        case [length(Logs) || #{epoch := E, logs := Logs} <- [Current | Old], E =:= Epoch] of
            [LogCount] -> LogCount;
            [] -> 2
        end,
    ets:lookup_element(Tab, {killed_logs, Epoch}, 2, 0) + Count < Limit.

killed_logs(Tab, Epoch, Count) ->
    Killed = ets:update_counter(Tab, {killed_logs, Epoch}, Count, {{killed_logs, Epoch}, 0}),
    _ = Killed >= 2 andalso bump(epochs_with_two_killed_logs),
    ok.

%% Kills a worker node, if each record of every epoch then has a LogServer
%% that runs. See `may_kill_logs/4'.
kill_worker(Node, Role, S = #{tab := Tab, cstate := CState}) ->
    %% In a run with two clusters, the node also has roles of the second
    %% cluster. The rule holds for the epochs of both clusters.
    Tables = [{Tab, CState} | [{TabB, {local, LocalB}} || {second_cluster, TabB, LocalB} <- ets:lookup(Tab, second_cluster)]],
    Logs = [{T, C, Epoch, Count} || {T, C} <- Tables, {Epoch, Count} <- log_epochs(T, Node)],
    case lists:all(fun({T, C, Epoch, Count}) -> may_kill_logs(T, C, Epoch, Count) end, Logs) of
        false ->
            S;
        true ->
            lists:foreach(fun({T, _C, Epoch, Count}) -> ok = killed_logs(T, Epoch, Count) end, Logs),
            Candidate =
                case ets:lookup(Tab, {controller, Node}) of
                    [{_, Controller}] -> is_process_alive(Controller);
                    [] -> false
                end,
            _ = Candidate andalso bump(kills_controller),
            [{_, _Worker, Class}] = ets:lookup(Tab, {worker, Node}),
            true = ets:insert(Tab, {{worker_down, Node}, {Class, Candidate}}),
            bump(kills_worker),
            kill(Node, list_to_atom("kills_" ++ atom_to_list(Role)), S)
    end.

%% The epochs with LogServers on the node `Node', and the number of these
%% LogServers.
log_epochs(Tab, Node) ->
    Epochs = [Epoch || [{Epoch, _Index}, Pid] <- ets:match(Tab, {{log, '$1'}, '$2'}), [] =/= ets:match(Tab, {{at, Pid}, Node, log})],
    [{Epoch, length([E || E <- Epochs, E =:= Epoch])} || Epoch <- lists:usort(Epochs)].

%% Kills every process on a simulated node, between steps.
kill(Node, Stat, S) ->
    ok = eta_net:kill_node(Node),
    bump(Stat),
    S.

%% Kills the processes of the second cluster at the end of a run with two
%% clusters, in the order of `terminate/1', and deletes the table of the
%% second cluster.
terminate_second(Tab) ->
    case ets:lookup(Tab, second_cluster) of
        [] ->
            ok;
        [{second_cluster, TabB, LocalB}] ->
            Parents =
                [Pid || [Pid] <- ets:match(TabB, {{controller, '_'}, '$1'})] ++
                    [Pid || [Pid] <- ets:match(TabB, {{worker, '_'}, '$1', '_'})] ++
                    [Pid || [Pid] <- ets:match(TabB, {{storage_started, '_'}, '$1'})],
            Temporary = lists:usort([
                Child
             || Parent <- Parents, {monitors, Monitors} <- [erlang:process_info(Parent, monitors)], {process, Child} <- Monitors, is_pid(Child)
            ]),
            ok = kill_all([Pid || [Pid] <- ets:match(TabB, {{controller, '_'}, '$1'})]),
            ok = kill_all([Pid || [Pid] <- ets:match(TabB, {{worker, '_'}, '$1', '_'})]),
            ok = kill_all(Temporary),
            ok = kill_all([Pid || [Pid] <- ets:match(TabB, {{sequencer, '_'}, '$1'})] ++ [Pid || [Pid, _] <- ets:match(TabB, {{proxy, '_'}, '$1', '$2'})]),
            ok = kill_all([Pid || [Pid] <- ets:match(TabB, {{at, '$1'}, '_', '_'})]),
            ok = kill_all([Pid || [Pid] <- ets:match(TabB, {{storage_started, '_'}, '$1'})] ++ [LocalB]),
            true = ets:delete(TabB),
            ok
    end.

%% Kills the processes at the end of a run and waits until each process is
%% dead. The scheduler has released every process by then, so a watcher
%% handles its `DOWN' messages at once.
kill_all(Pids) ->
    Refs = [{Pid, erlang:monitor(process, Pid)} || Pid <- Pids],
    lists:foreach(fun({Pid, _Ref}) -> exit(Pid, kill) end, Refs),
    lists:foreach(
        fun({Pid, Ref}) ->
            receive
                {'DOWN', Ref, process, Pid, _} -> ok
            end
        end,
        Refs
    ).
