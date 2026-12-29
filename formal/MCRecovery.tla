----------------------------- MODULE MCRecovery -----------------------------
(***************************************************************************)
(* Constants and invariants for model checking Recovery.                   *)
(***************************************************************************)
EXTENDS Recovery, TLC

\* The StorageServers are interchangeable.
Symm == Permutations(Stores)

\* Reachability. TLC must find a state that violates each of these. A
\* violation shows that the model reaches the state.

\* The third epoch acknowledges a transaction.
NeverThirdEpoch ==
    ~(\E v \in Versions : <<3, v>> \in acked)

\* A recovery discards a record of a member of the old epoch.
NeverDiscard ==
    ~(\E e \in csEnded, s \in Stores : dv[e][s] > csEnd[e])

\* A recovery with the answer of one of several members keeps a record that no
\* Proxy acknowledged, and the new epoch accepts commits.
NeverKeep ==
    ~(\E e \in Epochs :
        /\ phase[e] = "accepting"
        /\ e # 1
        /\ Cardinality(replied[e]) = 1
        /\ Cardinality(mem[old[e]]) > 1
        /\ rv[e] > first[old[e]]
        /\ <<old[e], rv[e]>> \notin acked)

\* A StorageServer removes a record.
NeverRollback == ~rolled

\* A StorageServer below the Recovery Version can join an epoch: the epoch
\* accepts commits, and a member of it was not a member of the epoch before.
NeverNewMember ==
    ~(\E e \in Epochs \ {1} :
        /\ phase[e] = "accepting"
        /\ mem[e] \ mem[old[e]] # {})

\* A StorageServer joins an epoch, and the epoch does not have it as a
\* member.
NeverLateJoin ==
    ~(\E s \in Stores :
        joined[s] > 1 /\ joined[s] \in csEnded \cup {csCur} /\ s \notin mem[joined[s]])

\* A client receives a read version of the second epoch.
NeverReadSecondEpoch ==
    ~(\E r \in Reads : rVer[r] # 0 /\ rEpoch[r] = 2)

\* A follower applies a record of the second epoch above the recovery
\* transaction.
NeverFollowSecondEpoch ==
    ~(\E s \in Stores \ mem[2], v \in Versions : <<2, v>> \in has[s] /\ v > first[2])

=============================================================================
