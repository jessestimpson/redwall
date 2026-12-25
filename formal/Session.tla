------------------------------ MODULE Session ------------------------------
(***************************************************************************)
(* The sessions of the workers of redwall.                                 *)
(*                                                                         *)
(* Sources:                                                                *)
(*   - "Sessions" in redwall_cluster_controller.erl, the lease in          *)
(*     redwall_worker.erl, and redwall_session.erl.                        *)
(*   - FoundationDB has no sessions of workers.                            *)
(*                                                                         *)
(* The model contains:                                                     *)
(*   - the coordinated state, as the term of the current leader.           *)
(*   - one leader for each term. A leader of an earlier term keeps         *)
(*     running.                                                            *)
(*   - the database, as the stored term, the set of the open sessions and  *)
(*     the set of the sessions with a key in their key range.              *)
(*   - the transaction of a leader for the sessions, in three steps: the   *)
(*     start, the commit and the result. The process of the transaction    *)
(*     can stop before or after the commit. A transaction whose process    *)
(*     stopped before the commit can commit later.                         *)
(*   - workers. A worker reads the coordinated state, registers, receives  *)
(*     answers in any order, and restarts. A read returns a term that the  *)
(*     coordinated state had during the read.                              *)
(*   - registrations in flight. A leader receives them in any order, and   *)
(*     each one at most once.                                              *)
(*   - one clock for each worker and for each leader. Two clocks differ    *)
(*     by at most `Drift'.                                                 *)
(*   - the end of a session by its worker (`close/2'). The worker ends     *)
(*     its lease, and its registrations then ask the leader to end the     *)
(*     session. The leader answers after a transaction.                    *)
(*   - transactions of clients that write a key of a session. A            *)
(*     transaction reads the key of the session, and commits in a later    *)
(*     step.                                                               *)
(*                                                                         *)
(* The model does not contain:                                             *)
(*   - epochs, LogServers, the Resolver and the StorageServer. A           *)
(*     transaction of a leader is one atomic step at its commit, and a     *)
(*     transaction of a client fails if a commit between its read and its  *)
(*     commit cleared the key of its session. Resolver.tla states this     *)
(*     rule as NoConflict.                                                 *)
(*   - the election of a leader. `Elect' raises the term.                  *)
(*   - a reset of the database, the keys inside a key range, and the       *)
(*     subscribers of the events of a session.                             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,        \* the nodes of the workers
    Clients,        \* the transactions of clients that can run at one time
    None,           \* no session, no worker, no transaction
    MaxTerm,        \* bound: the number of leaders
    MaxNumber,      \* bound: the number of sessions that one leader opens
    MaxClock,       \* bound: the highest time of a clock
    MaxRestarts,    \* bound: the number of restarts of one worker
    MaxRegs,        \* bound: the number of registrations in flight
    MaxZombies,     \* bound: the number of transactions whose process
                    \*   stopped before the commit
    MaxCloses,      \* bound: the number of workers that end their session
    Timeout,        \* the time of a lease (`timeout_ms')
    Grace,          \* the time without a registration after which a leader
                    \*   ends a session (`grace_ms')
    Drift,          \* the largest difference between two clocks
    Fence,          \* TRUE: a transaction of a leader does nothing when the
                    \*   database has a higher term. FALSE is a defect.
    HoldAnswer,     \* TRUE: a leader does not answer a registration of a
                    \*   session that a transaction ends. FALSE is a defect.
    LeaseFromRead,  \* TRUE: a lease starts at the start of the read of the
                    \*   coordinated state. FALSE is a defect: a lease starts
                    \*   when the worker receives the answer.
    Check,          \* TRUE: a transaction of a client reads the key of the
                    \*   session. FALSE is a defect.
    Clear,          \* TRUE: the end of a session clears its key range.
                    \*   FALSE is a defect.
    CloseLease,     \* TRUE: a worker ends its lease before it asks for the
                    \*   end of its session. FALSE is a defect.
    CloseIgnore,    \* TRUE: a worker that ends its session ignores the
                    \*   answers with a session. FALSE is a defect.
    CloseCommit     \* TRUE: a leader answers a request to end a session
                    \*   after a transaction. FALSE is a defect: the leader
                    \*   answers at the start of the transaction.

VARIABLES
    wclock,   \* the clock of each worker
    lclock,   \* the clock of each leader
    cstate,   \* the term of the leader in the coordinated state, or 0
    dbTerm,   \* the term in the database
    dbOpen,   \* the sessions whose key is in the database
    dbKeys,   \* the sessions with a key in their key range
    ldef,     \* whether a leader has read the sessions
    lsess,    \* the sessions of a leader: for each one the time of the last
              \*   registration, whether a transaction ends the session, and
              \*   the worker of the last registration
    lnum,     \* the number of the last session that a leader opened
    lreg,     \* for each worker, the last registration that a leader has
              \*   not answered: the session, the start of the lease, and
              \*   whether the worker asks for the end of the session
    ljob,     \* the transaction of a leader, or None
    zombies,  \* the transactions whose process stopped before the commit
    lreread,  \* a transaction of a leader ended without a result
    winc,     \* the number of restarts of a worker
    wctl,     \* the term of the leader of the last read of a worker, or 0
    wread,    \* the read that runs, or None: its start time, and the term
              \*   of the coordinated state at its start
    wls,      \* the start time of the last read that returned a leader
    wsid,     \* the session of a worker, or None
    wend,     \* the end of the lease of a worker. 0 is no lease.
    wclose,   \* whether a worker ends its session: "no", "closing" or
              \*   "closed"
    regs,     \* the registrations that leaders have not received
    answers,  \* the answers that workers have not received
    closeds,  \* the workers that have not received the answer that their
              \*   session has ended
    txn       \* the transaction of each client: the session, and whether a
              \*   commit has cleared the key of the session since the read

vars == <<wclock, lclock, cstate, dbTerm, dbOpen, dbKeys, ldef, lsess, lnum,
          lreg, ljob, zombies, lreread, winc, wctl, wread, wls, wsid, wend, wclose, regs,
          answers, closeds, txn>>

Terms == 1..MaxTerm

\* The identifier of a session: the term of the leader that opened it, and
\* a number.
Ids == Terms \X (1..MaxNumber)

\* A worker process: the node and the number of restarts.
Pids == Workers \X (0..MaxRestarts)

Pid(w) == <<w, winc[w]>>

Empty == [x \in {} |-> x]

Less(a, b) == a[1] < b[1] \/ (a[1] = b[1] /\ a[2] < b[2])

First(S) == CHOOSE s \in S : \A u \in S : s = u \/ Less(s, u)

\* The lease of the worker lasts.
Held(w) == wsid[w] # None /\ wclock[w] < wend[w]

SessionRecord == [heard : 0..MaxClock, ending : BOOLEAN, pid : Pids \cup {None}]

TypeOK ==
    /\ wclock \in [Workers -> 0..MaxClock]
    /\ lclock \in [Terms -> 0..MaxClock]
    /\ cstate \in 0..MaxTerm
    /\ dbTerm \in 0..MaxTerm
    /\ dbOpen \subseteq Ids
    /\ dbKeys \subseteq Ids
    /\ ldef \in [Terms -> BOOLEAN]
    /\ \A t \in Terms :
        /\ DOMAIN lsess[t] \subseteq Ids
        /\ \A s \in DOMAIN lsess[t] : lsess[t][s] \in SessionRecord
        /\ DOMAIN lreg[t] \subseteq Pids
        /\ \A p \in DOMAIN lreg[t] :
            lreg[t][p] \in [id : Ids \cup {None}, ls : 0..MaxClock, close : BOOLEAN]
        /\ \/ ljob[t] = None
           \/ /\ ljob[t].state \in {"run", "ok", "superseded"}
              /\ ljob[t].ends \subseteq Ids
              /\ ljob[t].creates \subseteq Ids \X Pids
              /\ ljob[t].open \subseteq Ids
              /\ ljob[t].closes \subseteq Pids
    /\ lnum \in [Terms -> 0..MaxNumber]
    /\ lreread \in [Terms -> BOOLEAN]
    /\ winc \in [Workers -> 0..MaxRestarts]
    /\ wctl \in [Workers -> 0..MaxTerm]
    /\ wread \in [Workers -> [start : 0..MaxClock, low : 0..MaxTerm] \cup {None}]
    /\ wls \in [Workers -> 0..MaxClock]
    /\ zombies \subseteq [term : Terms, ends : SUBSET Ids, creates : SUBSET (Ids \X Pids)]
    /\ regs \subseteq [term : Terms, pid : Pids, id : Ids \cup {None}, ls : 0..MaxClock, close : BOOLEAN]
    /\ wsid \in [Workers -> Ids \cup {None}]
    /\ wend \in [Workers -> 0..(MaxClock + Timeout)]
    /\ wclose \in [Workers -> {"no", "closing", "closed"}]
    /\ closeds \subseteq Pids
    /\ answers \subseteq [pid : Pids, term : Terms, id : Ids, ls : 0..MaxClock]
    /\ txn \in [Clients -> [s : Ids \cup {None}, stale : BOOLEAN]]

Init ==
    /\ wclock = [w \in Workers |-> 0]
    /\ lclock = [t \in Terms |-> 0]
    /\ cstate = 0
    /\ dbTerm = 0
    /\ dbOpen = {}
    /\ dbKeys = {}
    /\ ldef = [t \in Terms |-> FALSE]
    /\ lsess = [t \in Terms |-> Empty]
    /\ lnum = [t \in Terms |-> 0]
    /\ lreg = [t \in Terms |-> Empty]
    /\ ljob = [t \in Terms |-> None]
    /\ lreread = [t \in Terms |-> FALSE]
    /\ winc = [w \in Workers |-> 0]
    /\ wctl = [w \in Workers |-> 0]
    /\ wread = [w \in Workers |-> None]
    /\ wls = [w \in Workers |-> 0]
    /\ zombies = {}
    /\ wclose = [w \in Workers |-> "no"]
    /\ regs = {}
    /\ wsid = [w \in Workers |-> None]
    /\ wend = [w \in Workers |-> 0]
    /\ answers = {}
    /\ closeds = {}
    /\ txn = [c \in Clients |-> [s |-> None, stale |-> FALSE]]

dbVars == <<dbTerm, dbOpen, dbKeys>>
leaderVars == <<ldef, lsess, lnum, lreg, ljob, zombies, lreread>>
workerVars == <<winc, wctl, wread, wls, wsid, wend, wclose>>
clockVars == <<wclock, lclock>>

(***************************************************************************)
(* The clocks and the coordinated state.                                   *)
(***************************************************************************)

\* The clocks of the workers `W' and of the leaders `L' advance by 1. After
\* the step, two clocks differ by at most `Drift'.
Tick(W, L) ==
    /\ W \cup L # {}
    /\ \A w \in W : wclock[w] < MaxClock
    /\ \A t \in L : lclock[t] < MaxClock
    /\ wclock' = [w \in Workers |-> IF w \in W THEN wclock[w] + 1 ELSE wclock[w]]
    /\ lclock' = [t \in Terms |-> IF t \in L THEN lclock[t] + 1 ELSE lclock[t]]
    /\ LET all == {wclock'[w] : w \in Workers} \cup {lclock'[t] : t \in Terms}
       IN \A a, b \in all : a <= b + Drift
    /\ UNCHANGED <<cstate, dbVars, leaderVars, workerVars, regs, answers, txn, closeds>>

\* A new leader is elected. The leaders of the earlier terms keep running.
Elect ==
    /\ cstate < MaxTerm
    /\ cstate' = cstate + 1
    /\ UNCHANGED <<clockVars, dbVars, leaderVars, workerVars, regs, answers, txn, closeds>>

(***************************************************************************)
(* The worker.                                                             *)
(***************************************************************************)

\* The worker starts a read of the coordinated state, and records the time.
ReadBegin(w) ==
    /\ wread[w] = None
    /\ wread' = [wread EXCEPT ![w] = [start |-> wclock[w], low |-> cstate]]
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, winc, wctl, wls, wsid, wend, regs, answers, txn, wclose, closeds>>

\* The read ends with the term `t', which the coordinated state had during
\* the read. With a leader, the worker keeps the term and the start time
\* of the read.
ReadEnd(w, t) ==
    /\ wread[w] # None
    /\ t \in wread[w].low..cstate
    /\ wread' = [wread EXCEPT ![w] = None]
    /\ IF t = 0
       THEN UNCHANGED <<wctl, wls>>
       ELSE /\ wctl' = [wctl EXCEPT ![w] = t]
            /\ wls' = [wls EXCEPT ![w] = wread[w].start]
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, winc, wsid, wend, regs, answers, txn, wclose, closeds>>

\* The read ends without a result.
ReadFail(w) ==
    /\ wread[w] # None
    /\ wread' = [wread EXCEPT ![w] = None]
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, winc, wctl, wls, wsid, wend, regs, answers, txn, wclose, closeds>>

\* The worker sends a registration to the leader of its last read, with
\* its session and the start time of that read. The registration of a
\* worker that ends its session asks for the end of the session, and has no
\* start time. A worker whose session has ended sends no registration with
\* a session.
Register(w) ==
    /\ wctl[w] # 0
    /\ wclose[w] # "closed"
    /\ Cardinality(regs) < MaxRegs
    /\ regs' = regs \cup {[term |-> wctl[w], pid |-> Pid(w), id |-> wsid[w],
                            ls |-> IF wclose[w] = "closing" THEN 0 ELSE wls[w],
                            close |-> wclose[w] = "closing"]}
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, workerVars, answers, txn, closeds>>

\* The worker receives an answer of the leader of its last read. With
\* `keep', a second message with the same content stays in flight. The lease
\* ends `Timeout' after the start time of the answer. An answer for the
\* session of the worker does not move the end of the lease back. An
\* answer with another session replaces the session of the worker. A worker
\* that ends its session ignores the answer.
Receive(w, m, keep) ==
    /\ m.pid = Pid(w)
    /\ m.term = wctl[w]
    /\ LET end == (IF LeaseFromRead THEN m.ls ELSE wclock[w]) + Timeout
       IN IF (CloseIgnore /\ wclose[w] # "no") \/ (m.id = wsid[w] /\ end <= wend[w])
          THEN UNCHANGED <<wsid, wend>>
          ELSE /\ wsid' = [wsid EXCEPT ![w] = m.id]
               /\ wend' = [wend EXCEPT ![w] = end]
    /\ answers' = IF keep THEN answers ELSE answers \ {m}
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, winc, wctl, wread, wls, regs, txn, wclose, closeds>>

\* The application ends the session of the worker (`close/2'). The lease
\* ends at once. The worker can have no session, and an earlier
\* registration can still open one.
Close(w) ==
    /\ wclose[w] = "no"
    /\ Cardinality({v \in Workers : wclose[v] # "no"}) < MaxCloses
    /\ wclose' = [wclose EXCEPT ![w] = "closing"]
    /\ wend' = [wend EXCEPT ![w] = IF CloseLease /\ wclock[w] < @ THEN wclock[w] ELSE @]
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, winc, wctl, wread, wls, wsid, regs, answers, txn, closeds>>

\* The worker receives the answer that its session has ended. `close/2'
\* returns.
ReceiveClosed(w) ==
    /\ wclose[w] = "closing"
    /\ Pid(w) \in closeds
    /\ wclose' = [wclose EXCEPT ![w] = "closed"]
    /\ closeds' = closeds \ {Pid(w)}
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, winc, wctl, wread, wls, wsid, wend, regs, answers, txn>>

\* The worker stops, and a new worker starts on the node without a session.
\* The answers to the stopped worker are removed.
Restart(w) ==
    /\ winc[w] < MaxRestarts
    /\ winc' = [winc EXCEPT ![w] = @ + 1]
    /\ wctl' = [wctl EXCEPT ![w] = 0]
    /\ wread' = [wread EXCEPT ![w] = None]
    /\ wls' = [wls EXCEPT ![w] = 0]
    /\ wsid' = [wsid EXCEPT ![w] = None]
    /\ wend' = [wend EXCEPT ![w] = 0]
    /\ answers' = {m \in answers : m.pid # Pid(w)}
    /\ wclose' = [wclose EXCEPT ![w] = "no"]
    /\ closeds' = closeds \ {Pid(w)}
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, regs, txn>>

(***************************************************************************)
(* The leader.                                                             *)
(***************************************************************************)

\* The sessions with which the leader answers a registration.
Answerable(t) == {s \in DOMAIN lsess[t] : HoldAnswer => ~lsess[t][s].ending}

\* The session of a registration: the session with which the worker
\* registered last, or else the session of the registration, or None.
SessionOf(t, p) ==
    LET byPid == {s \in Answerable(t) : lsess[t][s].pid = p}
    IN IF byPid # {} THEN First(byPid)
       ELSE IF lreg[t][p].id \in Answerable(t) THEN lreg[t][p].id
       ELSE None

CanAnswer(t, p) == ldef[t] /\ p \in DOMAIN lreg[t] /\ ~lreg[t][p].close /\ SessionOf(t, p) # None

\* The workers that ask the leader for the end of their session.
Closing(t) == {p \in DOMAIN lreg[t] : lreg[t][p].close}

\* The session `s' with the worker `q' is a session of the worker `p' that
\* asks for the end of its session.
IsOf(t, p, s, q) == q = p \/ lreg[t][p].id = s

\* The leader of the term of a registration receives the registration. The
\* registration replaces an earlier registration of the worker that the
\* leader has not answered. With `keep', a second message with the same
\* content stays in flight.
Deliver(t, m, keep) ==
    /\ m.term = t
    /\ lreg' = [lreg EXCEPT ![t] =
           [p \in DOMAIN @ \cup {m.pid} |->
               IF p = m.pid THEN [id |-> m.id, ls |-> m.ls, close |-> m.close] ELSE @[p]]]
    /\ regs' = IF keep THEN regs ELSE regs \ {m}
    /\ UNCHANGED <<clockVars, cstate, dbVars, ldef, lsess, lnum, ljob, zombies, lreread, workerVars, answers, txn, closeds>>

\* The leader removes the registration of a worker that has stopped, or
\* whose connection has ended.
Forget(t, p) ==
    /\ lreg' = [lreg EXCEPT ![t] = [q \in DOMAIN @ \ {p} |-> @[q]]]
    /\ UNCHANGED <<clockVars, cstate, dbVars, ldef, lsess, lnum, ljob, zombies, lreread, workerVars, regs, answers, txn, closeds>>

\* The leader answers a registration with an open session, and records
\* the time.
Answer(t, p) ==
    /\ t \in 1..cstate
    /\ CanAnswer(t, p)
    /\ LET s == SessionOf(t, p)
       IN /\ lsess' = [lsess EXCEPT ![t][s] = [@ EXCEPT !.heard = lclock[t], !.pid = p]]
          /\ answers' = answers \cup {[pid |-> p, term |-> t, id |-> s, ls |-> lreg[t][p].ls]}
    /\ lreg' = [lreg EXCEPT ![t] = [q \in DOMAIN @ \ {p} |-> @[q]]]
    /\ UNCHANGED <<clockVars, cstate, dbVars, ldef, lnum, ljob, zombies, lreread, workerVars, regs, txn, closeds>>

\* The leader starts a transaction, after it has answered the registrations
\* with an open session. The transaction ends the sessions without a
\* registration for `Grace', and the sessions that an earlier transaction
\* did not end, and the sessions of the workers that ask for the end of
\* their session. It opens a session for each other registration that is
\* left. The
\* first transaction of a leader ends and opens no session.
\* `creates' gives each registration that is left a session with one of
\* the next numbers of the leader.
JobStartWith(t, creates) ==
    /\ t \in 1..cstate
    /\ ljob[t] = None
    /\ \A p \in DOMAIN lreg[t] : ~CanAnswer(t, p)
    /\ LET marked == [s \in DOMAIN lsess[t] |->
               [lsess[t][s] EXCEPT !.ending = \/ @
                                              \/ lclock[t] >= lsess[t][s].heard + Grace
                                              \/ \E p \in Closing(t) : IsOf(t, p, s, lsess[t][s].pid)]]
           ends == {s \in DOMAIN marked : marked[s].ending}
           waiting == IF ldef[t] THEN DOMAIN lreg[t] \ Closing(t) ELSE {}
           n == Cardinality(waiting)
       IN /\ lnum[t] + n <= MaxNumber
          /\ ~ldef[t] \/ lreread[t] \/ ends # {} \/ waiting # {} \/ Closing(t) # {}
          /\ {c[2] : c \in creates} = waiting
          /\ {c[1] : c \in creates} = {<<t, k>> : k \in (lnum[t] + 1)..(lnum[t] + n)}
          /\ Cardinality(creates) = n
          /\ ljob' = [ljob EXCEPT ![t] =
                 [state |-> "run", ends |-> ends, creates |-> creates, open |-> {},
                  closes |-> Closing(t)]]
          /\ lsess' = [lsess EXCEPT ![t] = marked]
          /\ lnum' = [lnum EXCEPT ![t] = @ + n]
    /\ lreread' = [lreread EXCEPT ![t] = FALSE]
    /\ closeds' = IF CloseCommit THEN closeds ELSE closeds \cup Closing(t)
    /\ UNCHANGED <<clockVars, cstate, dbVars, ldef, lreg, zombies, workerVars, regs, answers, txn>>

JobStart(t) ==
    LET waiting == IF ldef[t] THEN DOMAIN lreg[t] \ Closing(t) ELSE {}
        n == Cardinality(waiting)
    IN \E f \in [waiting -> (lnum[t] + 1)..(lnum[t] + n)] :
           JobStartWith(t, {<<<<t, f[p]>>, p>> : p \in waiting})

\* The effect of a transaction of the leader `t' on the database. The
\* transaction writes its term, clears the key and the key range of each
\* session that it ends, and sets the key of each session that it opens.
\* The commit of a client that has read the key of an ended session fails.
OpenAfter(ends, creates) == (dbOpen \ ends) \cup {c[1] : c \in creates}

Apply(t, ends, creates) ==
    /\ dbTerm' = t
    /\ dbOpen' = OpenAfter(ends, creates)
    /\ dbKeys' = IF Clear THEN dbKeys \ ends ELSE dbKeys
    /\ txn' = [c \in Clients |->
           IF txn[c].s \in ends THEN [txn[c] EXCEPT !.stale = TRUE] ELSE txn[c]]

\* The transaction commits. With a higher term in the database, the
\* transaction changes nothing. The result has the open sessions.
JobCommit(t) ==
    /\ ljob[t] # None
    /\ ljob[t].state = "run"
    /\ IF Fence /\ dbTerm > t
       THEN /\ ljob' = [ljob EXCEPT ![t].state = "superseded"]
            /\ UNCHANGED <<dbVars, txn>>
       ELSE /\ Apply(t, ljob[t].ends, ljob[t].creates)
            /\ ljob' = [ljob EXCEPT ![t].state = "ok",
                                    ![t].open = OpenAfter(ljob[t].ends, ljob[t].creates)]
    /\ UNCHANGED <<clockVars, cstate, ldef, lsess, lnum, lreg, zombies, lreread, workerVars, regs, answers, closeds>>

\* The leader receives the result. A session that the leader knows keeps
\* its time and its worker. A session that the transaction opened has its
\* worker, and another session has no worker. Both have the time of this
\* step. After a transaction that found a higher term, the leader has no
\* sessions. The leader answers a worker that asked for the end of its
\* session before the start of the transaction, if no session of the worker
\* is open. Otherwise the next transaction ends the session.
JobReturn(t) ==
    /\ ljob[t] # None
    /\ ljob[t].state # "run"
    /\ IF ljob[t].state = "superseded"
       THEN /\ ldef' = [ldef EXCEPT ![t] = FALSE]
            /\ lsess' = [lsess EXCEPT ![t] = Empty]
            /\ UNCHANGED <<lreg, closeds>>
       ELSE LET worker(s) ==
                    IF \E c \in ljob[t].creates : c[1] = s
                    THEN (CHOOSE c \in ljob[t].creates : c[1] = s)[2]
                    ELSE None
                pid(s) == IF s \in DOMAIN lsess[t] THEN lsess[t][s].pid ELSE worker(s)
                done == {p \in ljob[t].closes \cap Closing(t) :
                            \A s \in ljob[t].open : ~IsOf(t, p, s, pid(s))}
            IN /\ ldef' = [ldef EXCEPT ![t] = TRUE]
               /\ lreg' = [lreg EXCEPT ![t] = [q \in DOMAIN @ \ done |-> @[q]]]
               /\ closeds' = closeds \cup done
               /\ lsess' = [lsess EXCEPT ![t] =
                      [s \in ljob[t].open |->
                          IF s \in DOMAIN lsess[t]
                          THEN [lsess[t][s] EXCEPT !.ending = FALSE]
                          ELSE [heard |-> lclock[t], ending |-> FALSE, pid |-> worker(s)]]]
    /\ ljob' = [ljob EXCEPT ![t] = None]
    /\ UNCHANGED <<clockVars, cstate, dbVars, lnum, zombies, lreread, workerVars, regs, answers, txn>>

\* The process of the transaction stops, before or after the commit. The
\* leader has no result, and reads the sessions with its next transaction.
\* A transaction whose process stops before the commit can commit later.
JobLose(t) ==
    /\ ljob[t] # None
    /\ ljob' = [ljob EXCEPT ![t] = None]
    /\ lreread' = [lreread EXCEPT ![t] = TRUE]
    /\ ljob[t].state = "run" => Cardinality(zombies) < MaxZombies
    /\ zombies' = IF ljob[t].state = "run"
                  THEN zombies \cup {[term |-> t, ends |-> ljob[t].ends, creates |-> ljob[t].creates]}
                  ELSE zombies
    /\ UNCHANGED <<clockVars, cstate, dbVars, ldef, lsess, lnum, lreg, workerVars, regs, answers, txn, closeds>>

\* A transaction whose process has stopped commits.
ZombieCommit(z) ==
    /\ z \in zombies
    /\ zombies' = zombies \ {z}
    /\ IF Fence /\ dbTerm > z.term
       THEN UNCHANGED <<dbVars, txn>>
       ELSE Apply(z.term, z.ends, z.creates)
    /\ UNCHANGED <<clockVars, cstate, ldef, lsess, lnum, lreg, ljob, lreread, workerVars, regs, answers, closeds>>

(***************************************************************************)
(* The client.                                                             *)
(***************************************************************************)

\* A client starts a transaction for a session that is open or that a
\* worker has (`redwall_session:check/2'). The transaction reads the key
\* of the session, and continues if the session is open.
TxnBegin(c, s) ==
    /\ txn[c].s = None
    /\ s \in dbOpen \cup {wsid[w] : w \in Workers}
    /\ s # None
    /\ Check => s \in dbOpen
    /\ txn' = [txn EXCEPT ![c] = [s |-> s, stale |-> FALSE]]
    /\ UNCHANGED <<clockVars, cstate, dbVars, leaderVars, workerVars, regs, answers, closeds>>

\* The transaction commits a key in the key range of the session. The
\* commit fails if a commit has cleared the key of the session since the
\* read.
TxnCommit(c) ==
    /\ txn[c].s # None
    /\ IF Check /\ txn[c].stale
       THEN UNCHANGED dbKeys
       ELSE dbKeys' = dbKeys \cup {txn[c].s}
    /\ txn' = [txn EXCEPT ![c] = [s |-> None, stale |-> FALSE]]
    /\ UNCHANGED <<clockVars, cstate, dbTerm, dbOpen, leaderVars, workerVars, regs, answers, closeds>>

Next ==
    \/ \E W \in SUBSET Workers, L \in SUBSET Terms : Tick(W, L)
    \/ Elect
    \/ \E w \in Workers : ReadBegin(w) \/ ReadFail(w) \/ Register(w) \/ Restart(w)
    \/ \E w \in Workers : Close(w) \/ ReceiveClosed(w)
    \/ \E w \in Workers, t \in 0..MaxTerm : ReadEnd(w, t)
    \/ \E w \in Workers, m \in answers, keep \in BOOLEAN : Receive(w, m, keep)
    \/ \E t \in Terms, m \in regs, keep \in BOOLEAN : Deliver(t, m, keep)
    \/ \E t \in Terms, p \in Pids : Answer(t, p) \/ Forget(t, p)
    \/ \E t \in Terms : JobStart(t) \/ JobCommit(t) \/ JobReturn(t) \/ JobLose(t)
    \/ \E z \in zombies : ZombieCommit(z)
    \/ \E c \in Clients, s \in Ids : TxnBegin(c, s)
    \/ \E c \in Clients : TxnCommit(c)

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

\* While the lease of a worker lasts, the session of the worker is open.
LeaseSafe == \A w \in Workers : Held(w) => wsid[w] \in dbOpen

\* The database has a key in the key range of an open session only.
KeysOfOpen == dbKeys \subseteq dbOpen

\* No two workers have a lease that lasts for one session.
OneHolder ==
    \A w, v \in Workers : (w # v /\ Held(w) /\ Held(v)) => wsid[w] # wsid[v]

\* After the answer that the session of a worker has ended, the session is
\* not open.
ClosedSafe == \A w \in Workers : wclose[w] = "closed" => wsid[w] \notin dbOpen

=============================================================================
