----------------------------- MODULE MCRecovery -----------------------------
(***************************************************************************)
(* Constants and invariants for model checking Recovery.                   *)
(***************************************************************************)
EXTENDS Recovery, TLC

\* The LogServers of one epoch are interchangeable.
Symm == Permutations(Logs)

\* Reachability. TLC must find a state that violates each of these. A
\* violation shows that the model reaches the state.

\* The third epoch acknowledges a transaction.
NeverThirdEpoch ==
    ~(\E v \in Versions : <<3, v>> \in acked)

\* A recovery discards a record that a LogServer of the old epoch persisted.
NeverDiscard ==
    ~(\E e \in csEnded, l \in Logs : dv[e][l] > csEnd[e])

\* A recovery with the answer of one LogServer keeps a record above the
\* previous epoch's end version, and the new epoch accepts commits.
NeverKeep ==
    ~(\E e \in Epochs :
        /\ phase[e] = "accepting"
        /\ Cardinality(replied[e]) = 1
        /\ \E v \in sent[old[e]] : v > pev[e] /\ v <= rv[e])

\* The StorageServer removes a record.
NeverRollback == ~ssRolled

\* The StorageServer can apply a record that a recovery copied, from a
\* LogServer of the later epoch: the action SSApply is enabled.
NeverStoreCopy ==
    ~(\E l \in Logs, v \in Versions :
        /\ HasRecord(ssEpoch, l, v)
        /\ v <= rv[ssEpoch]
        /\ prevOf[Origin(ssEpoch, v)][v] = ssVersion)

\* A client receives a read version of the second epoch.
NeverReadSecondEpoch ==
    ~(\E r \in Reads : rVer[r] # 0 /\ rEpoch[r] = 2)

\* The StorageServer applies a record of the second epoch above the
\* recovery transaction.
NeverStoreSecondEpoch ==
    ~(\E v \in Versions : <<2, v>> \in ssApplied /\ v > first[2])

=============================================================================
