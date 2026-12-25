------------------------------ MODULE MCOwned ------------------------------
(***************************************************************************)
(* Constants and invariants for model checking Owned.                      *)
(***************************************************************************)
EXTENDS Owned, TLC

\* Reachability. TLC must find a state that violates each of these. A
\* violation shows that the model reaches the state.

\* A client takes a key of an ended session before the cleanup, and the
\* commit of the client will succeed.
NeverTake ==
    \A c \in Clients :
        ~(/\ txn[c] # None /\ txn[c].op = "set" /\ ~txn[c].stale
          /\ txn[c].owner \in records /\ owner[txn[c].key] = txn[c].owner)

\* The end of a session makes the commit of a client fail.
NeverLateSet ==
    \A c \in Clients :
        ~(/\ txn[c] # None /\ txn[c].op = "set" /\ txn[c].stale
          /\ txn[c].session \in ended /\ owner[txn[c].key] = txn[c].owner)

\* The commit of a client makes the commit of the only cleanup fail.
NeverCleanConflict ==
    \A l \in Leaders :
        ~(clean[l] # None /\ clean[l].stale /\ \A m \in Leaders \ {l} : clean[m] = None)

\* Two leaders clean the same rows of one session.
NeverTwoCleanups ==
    \A l, m \in Leaders :
        ~(/\ l # m /\ clean[l] # None /\ clean[m] # None
          /\ clean[l].session = clean[m].session
          /\ ~clean[l].stale /\ ~clean[m].stale
          /\ clean[l].batch \cap clean[m].batch # {})

\* The cleanup of a session needs more than one transaction.
NeverSecondBatch ==
    \A l \in Leaders :
        ~(clean[l] # None /\ ~clean[l].stale /\ RowsOf(clean[l].session) \ clean[l].batch # {})

\* A session has an end record again after its cleanup.
NeverRecordAgain == ~(lateEnds > 0 /\ \E s \in records : RowsOf(s) = {} /\ \A l \in Leaders : clean[l] = None)

=============================================================================
