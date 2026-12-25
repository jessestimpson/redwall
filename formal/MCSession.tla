----------------------------- MODULE MCSession -----------------------------
(***************************************************************************)
(* Constants and invariants for model checking Session.                    *)
(***************************************************************************)
EXTENDS Session, TLC

\* Reachability. TLC must find a state that violates each of these. A
\* violation shows that the model reaches the state.

\* A transaction ends the session of a worker.
NeverEnd == \A w \in Workers : wsid[w] = None \/ wsid[w] \in dbOpen

\* A transaction of a leader finds a higher term in the database.
NeverSuperseded == \A t \in Terms : ljob[t] = None \/ ljob[t].state # "superseded"

\* The process of a transaction stops after a commit that opened a
\* session, and the leader has no result.
NeverLostCommit ==
    \A t \in Terms :
        ~(ljob[t] = None /\ lreread[t] /\ \E s \in dbOpen : s[1] = t /\ s \notin DOMAIN lsess[t])

\* A commit clears the key of a session between the read and the commit
\* of a client, so that the commit of the client fails.
NeverAbort == \A c \in Clients : ~txn[c].stale

\* The lease of a worker lasts for a session that a leader of an earlier
\* term opened, after an answer of the leader of a later term.
NeverTakeover ==
    \A w \in Workers, t \in Terms :
        ~(/\ Held(w)
          /\ wsid[w][1] < t
          /\ wsid[w] \in DOMAIN lsess[t]
          /\ lsess[t][wsid[w]].pid = Pid(w))

\* A worker with a session has an answer with another session.
NeverSwitch ==
    \A w \in Workers, m \in answers :
        ~(wsid[w] # None /\ m.pid = Pid(w) /\ m.term = wctl[w] /\ m.id # wsid[w])

\* A transaction whose process stopped before the commit ends the session
\* of a worker.
NeverLateCommit ==
    ~(\E w \in Workers : wsid[w] # None /\ wsid[w] \notin dbOpen
        /\ \A t \in Terms : ljob[t] = None \/ ljob[t].state = "run")

\* The read of a worker returns an earlier term than the term of the
\* coordinated state.
NeverStaleRead == \A w \in Workers : wread[w] # None \/ wctl[w] = 0 \/ wctl[w] = cstate \/ wls[w] = 0

\* The clocks of a worker and of the leader of its session differ while
\* the lease of the worker lasts.
NeverHeldWithDrift ==
    \A w \in Workers : ~(Held(w) /\ wclock[w] # lclock[wsid[w][1]])

\* A worker has the answer that its session has ended, and no leader has
\* been without a registration for `Grace'.
NeverClosed ==
    \A w \in Workers : ~(wclose[w] = "closed" /\ wsid[w] # None /\ \A t \in Terms : lclock[t] < Grace)

\* A leader ends a session that a leader of an earlier term opened, because
\* its worker asks for the end of the session.
NeverClosedTakeover ==
    \A w \in Workers, t \in Terms :
        ~(/\ ljob[t] # None
          /\ ljob[t].state = "ok"
          /\ Pid(w) \in ljob[t].closes
          /\ wsid[w] \in ljob[t].ends
          /\ wsid[w][1] < t)

=============================================================================
