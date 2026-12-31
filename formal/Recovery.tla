------------------------------ MODULE Recovery ------------------------------
(***************************************************************************)
(* The logging protocol and the transaction system recovery of redwall,    *)
(* after FoundationDB.                                                     *)
(*                                                                         *)
(* Sources:                                                                *)
(*   - Zhou et al., "FoundationDB: A Distributed Unbundled Transactional   *)
(*     Key Value Store", SIGMOD 2021, sections 2.4.3, 2.4.4 and 2.5. The   *)
(*     comments below call it "the paper".                                 *)
(*   - design/recovery-internals.md in the FoundationDB repository. The    *)
(*     comments below call it "the recovery document".                     *)
(*                                                                         *)
(* The model uses the terms of the paper: epoch, Sequencer, Proxy, LSN,    *)
(* Known Committed Version (KCV), Recovery Version (RV) and coordinated    *)
(* state. redwall has no LogServer. The members of an epoch are            *)
(* StorageServers with the duties of the LogServers of the paper.          *)
(*                                                                         *)
(* The model contains:                                                     *)
(*   - the coordinated state, as one register with atomic operations. In   *)
(*     redwall a peace cluster holds this register.                       *)
(*   - one Sequencer and one Proxy for each epoch.                         *)
(*   - the StorageServers. Each of them is a member or a follower of an    *)
(*     epoch, and keeps its data from one epoch to the next one.           *)
(*   - the recovery transaction: the first record of an epoch, which the   *)
(*     Sequencer sends.                                                    *)
(*   - the gap between the Recovery Version and the first LSN of an epoch, *)
(*     and the limit on the versions in flight.                            *)
(*   - the read version of the Sequencer, and the requests of clients for  *)
(*     a read version, with the confirmation that the epoch is live.       *)
(*   - changes of the members of an epoch while the epoch accepts commits:  *)
(*     a StorageServer is added, or a member is removed. redwall does not  *)
(*     have these changes yet. With MaxChanges = 0, the model is the model  *)
(*     of the code.                                                        *)
(*                                                                         *)
(* The rules for the gap and for the confirmation are the rules of         *)
(* FoundationDB 7.3. The paper does not state them. The limit on the       *)
(* versions in flight is a rule of redwall. The changes of the members are *)
(* a design for redwall. FoundationDB changes the LogServers only with a   *)
(* recovery.                                                               *)
(*                                                                         *)
(* The model does not contain:                                             *)
(*   - Resolvers. The model treats every transaction as admitted.          *)
(*     Resolver.tla models the Resolver.                                   *)
(*   - keys and values. A StorageServer of the model has a set of applied  *)
(*     records.                                                            *)
(*   - the removal of old records from the log of a StorageServer. The     *)
(*     action Copy can occur at any time.                                  *)
(*   - a StorageServer that stops and starts again, and the reset of the   *)
(*     database after the loss of every member. A StorageServer that stops *)
(*     is a StorageServer that takes no further step.                      *)
(*   - the content of the recovery transaction and the transaction state   *)
(*     store.                                                              *)
(*   - the clock. An LSN is the previous LSN plus 1.                       *)
(*   - the election of a ClusterController.                                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Stores,      \* the ids of the StorageServers
    MaxEpoch,    \* bound: the highest epoch
    MaxVersion,  \* bound: the highest LSN
    AckMissing,  \* the number of members that can lack an LSN when a Proxy
                 \*   answers the client. The rule is 0. A higher number is
                 \*   unsafe.
    CasWrite,    \* TRUE: a Sequencer writes the coordinated state only if
                 \*   the recovery count is still the count that the
                 \*   Sequencer wrote. FALSE is unsafe.
    Gap,         \* the first LSN of an epoch is the Recovery Version plus
                 \*   Gap (MAX_VERSIONS_IN_FLIGHT in FoundationDB). It is 1
                 \*   if the Recovery Version is 0.
    LimitInFlight, \* TRUE: a Sequencer assigns an LSN only if the LSN is
                 \*   less than Gap above its read version. FALSE is unsafe
                 \*   for a StorageServer.
    Report,      \* TRUE: the Sequencer learns that an LSN is committed
                 \*   before the client does. FALSE is unsafe for read
                 \*   versions.
    ConfirmMissing, \* the number of members that can lack a confirmation
                 \*   that the epoch is live when a Proxy gives a read
                 \*   version. The rule is 0. A higher number is unsafe.
    Reads,       \* the ids of the requests for a read version
    Rollback,    \* TRUE: a StorageServer removes the records above the end
                 \*   version of its epoch. FALSE is unsafe.
    CopyRecords, \* TRUE: a StorageServer below the Recovery Version joins
                 \*   an epoch with the missing records. FALSE is unsafe.
    MaxChanges,  \* bound: the number of different changes of the members
                 \*   of running epochs. 0: the members of an epoch do not
                 \*   change.
    ChangeDefect \* a planted bug of the changes of the members, or "none":
                 \*   "no_cas": the coordinated state accepts the members of
                 \*     an epoch after a later Sequencer has locked it
                 \*   "early_remove": the Proxy stops waiting for a member
                 \*     before the coordinated state has the removal
                 \*   "missing_records": the Sequencer writes the addition of
                 \*     a StorageServer that lacks an acknowledged record
                 \*   "late_add": the Proxy waits for an added StorageServer
                 \*     only after the answer of the coordinated state
                 \*   "unknown_abort": the Sequencer abandons an addition
                 \*     whose write can have changed the coordinated state
                 \*   "repeated_write": the coordinated state takes a set of
                 \*     members again after a later set of the same epoch

ASSUME AckMissing \in Nat
ASSUME ConfirmMissing \in Nat
ASSUME Gap \in Nat \ {0}
ASSUME MaxChanges \in Nat
ASSUME ChangeDefect \in {"none", "repeated_write", "no_cas", "early_remove", "missing_records",
                          "late_add", "unknown_abort"}

Epochs   == 1..MaxEpoch
Versions == 1..MaxVersion

VARIABLES
    \* The coordinated state.
    csCount,   \* the recovery count
    csCur,     \* the epoch of the current log system
    csEnded,   \* the epochs that a later epoch has ended
    csEnd,     \* csEnd[e]: the Recovery Version that ended epoch e
    csMem,     \* csMem[e]: the members of epoch e in the coordinated state
    \* The Sequencer of each epoch.
    phase,     \* "none", "locking", "joining", "written" or "accepting"
    old,       \* old[e]: the epoch that the Sequencer of e recovers
    oldMem,    \* oldMem[e]: the members of the old epoch, from the
               \*   coordinated state at the lock
    replied,   \* replied[e]: the old members that answered the lock
    rv,        \* rv[e]: the lowest version of the answers, which is the
               \*   Recovery Version after the phase "locking"
    mem,       \* mem[e]: the members of epoch e whose answers the Proxy
               \*   waits for
    last,      \* last[e]: the last LSN that the Sequencer assigned
    first,     \* first[e]: the LSN of the recovery transaction, or 0
    live,      \* live[e]: the read version of the Sequencer
    \* The changes of the members of each epoch.
    adding,    \* adding[e]: the StorageServer of an addition in progress, as a
               \*   set with at most one element
    target,    \* target[e]: the members that the Sequencer has sent to the
               \*   coordinated state without an answer yet, or {}
    changes,   \* history: <<e, kind, s>>: the Sequencer of e started to add
               \*   ("add") or to remove ("remove") s
    sentMem,   \* sentMem[e]: every set of members that the Sequencer of e has
               \*   sent, with the planted bug "repeated_write". Otherwise {}
    \* The log records of each epoch.
    sent,      \* sent[e]: the LSNs that the Sequencer of e assigned
    prevOf,    \* prevOf[e][v]: the previous LSN, sent with LSN v
    kcvOf,     \* kcvOf[e][v]: the KCV of the Proxy, sent with LSN v
    \* The Proxy of each epoch.
    pkcv,      \* pkcv[e]: the KCV of the Proxy
    dv,        \* dv[e][s]: the highest LSN of e that the member s answered
    \* The StorageServers.
    ver,       \* ver[s]: the LSN of the last record that s has applied
    has,       \* has[s]: <<e, v>>: s has applied LSN v of epoch e
    ep,        \* ep[s]: the last epoch that s knows to be written
    joined,    \* joined[s]: the last epoch that s has joined, or 0
    prom,      \* prom[s]: the highest epoch that has locked s or added s
    kcv,       \* kcv[s]: the highest KCV that s has received
    rolled,    \* history: a StorageServer has removed a record
    \* The requests of clients for a read version.
    rEpoch,    \* rEpoch[r]: the epoch of the Proxy that r asked, or 0
    rConf,     \* rConf[r]: the members that confirmed the epoch
    rSeq,      \* rSeq[r]: the read version from the Sequencer, or 0
    rVer,      \* rVer[r]: the read version that the client received, or 0
    \* History variables.
    acked,     \* <<e, v>>: the Proxy of e answered "committed" for LSN v
    given,     \* the read versions that a Sequencer has had
    rSeen      \* rSeen[r]: the highest acknowledged LSN when r started

csVars   == <<csCount, csCur, csEnded, csEnd, csMem>>
seqVars  == <<phase, old, oldMem, replied, rv, mem, last, first, live, given>>
recVars  == <<sent, prevOf, kcvOf>>
ssVars   == <<ver, has, ep, joined, prom, kcv, rolled>>
readVars == <<rEpoch, rConf, rSeq, rVer, rSeen>>
chgVars  == <<adding, target, changes, sentMem>>

vars == <<csVars, seqVars, recVars, ssVars, readVars, chgVars, pkcv, dv, acked>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Higher(a, b) == IF a > b THEN a ELSE b
Lower(a, b) == IF a < b THEN a ELSE b

TypeOK ==
    /\ csCount \in Epochs
    /\ csCur \in Epochs
    /\ csEnded \subseteq Epochs
    /\ csEnd \in [Epochs -> 0..MaxVersion]
    /\ csMem \in [Epochs -> SUBSET Stores]
    /\ oldMem \in [Epochs -> SUBSET Stores]
    /\ adding \in [Epochs -> SUBSET Stores]
    /\ sentMem \in [Epochs -> SUBSET SUBSET Stores]
    /\ target \in [Epochs -> SUBSET Stores]
    /\ changes \subseteq Epochs \X {"add", "remove"} \X Stores
    /\ phase \in [Epochs -> {"none", "locking", "joining", "written", "accepting"}]
    /\ old \in [Epochs -> 0..MaxEpoch]
    /\ replied \in [Epochs -> SUBSET Stores]
    /\ rv \in [Epochs -> 0..MaxVersion]
    /\ mem \in [Epochs -> SUBSET Stores]
    /\ last \in [Epochs -> 0..MaxVersion]
    /\ first \in [Epochs -> 0..MaxVersion]
    /\ live \in [Epochs -> 0..MaxVersion]
    /\ given \subseteq Versions
    /\ sent \in [Epochs -> SUBSET Versions]
    /\ prevOf \in [Epochs -> [Versions -> 0..MaxVersion]]
    /\ kcvOf \in [Epochs -> [Versions -> 0..MaxVersion]]
    /\ pkcv \in [Epochs -> 0..MaxVersion]
    /\ dv \in [Epochs -> [Stores -> 0..MaxVersion]]
    /\ ver \in [Stores -> 0..MaxVersion]
    /\ has \in [Stores -> SUBSET (Epochs \X Versions)]
    /\ ep \in [Stores -> Epochs]
    /\ joined \in [Stores -> 0..MaxEpoch]
    /\ prom \in [Stores -> 0..MaxEpoch]
    /\ kcv \in [Stores -> 0..MaxVersion]
    /\ rolled \in BOOLEAN
    /\ rEpoch \in [Reads -> 0..MaxEpoch]
    /\ rConf \in [Reads -> SUBSET Stores]
    /\ rSeq \in [Reads -> 0..MaxVersion]
    /\ rVer \in [Reads -> 0..MaxVersion]
    /\ rSeen \in [Reads -> 0..MaxVersion]
    /\ acked \subseteq Epochs \X Versions

\* Epoch 1 is the first transaction system. In the initial state, its
\* Sequencer has written the coordinated state and has not sent the recovery
\* transaction. Each non-empty set of StorageServers can be its members.
InitWith(M) ==
    /\ csCount = 1
    /\ csCur = 1
    /\ csEnded = {}
    /\ csEnd = [e \in Epochs |-> 0]
    /\ csMem = [e \in Epochs |-> IF e = 1 THEN M ELSE {}]
    /\ oldMem = [e \in Epochs |-> {}]
    /\ adding = [e \in Epochs |-> {}]
    /\ sentMem = [e \in Epochs |-> {}]
    /\ target = [e \in Epochs |-> {}]
    /\ changes = {}
    /\ phase = [e \in Epochs |-> IF e = 1 THEN "written" ELSE "none"]
    /\ old = [e \in Epochs |-> 0]
    /\ replied = [e \in Epochs |-> {}]
    /\ rv = [e \in Epochs |-> 0]
    /\ mem = [e \in Epochs |-> IF e = 1 THEN M ELSE {}]
    /\ joined = [s \in Stores |-> IF s \in M THEN 1 ELSE 0]
    /\ last = [e \in Epochs |-> 0]
    /\ first = [e \in Epochs |-> 0]
    /\ live = [e \in Epochs |-> 0]
    /\ given = {}
    /\ sent = [e \in Epochs |-> {}]
    /\ prevOf = [e \in Epochs |-> [v \in Versions |-> 0]]
    /\ kcvOf = [e \in Epochs |-> [v \in Versions |-> 0]]
    /\ pkcv = [e \in Epochs |-> 0]
    /\ dv = [e \in Epochs |-> [s \in Stores |-> 0]]
    /\ ver = [s \in Stores |-> 0]
    /\ has = [s \in Stores |-> {}]
    /\ ep = [s \in Stores |-> 1]
    /\ prom = [s \in Stores |-> 1]
    /\ kcv = [s \in Stores |-> 0]
    /\ rolled = FALSE
    /\ rEpoch = [r \in Reads |-> 0]
    /\ rConf = [r \in Reads |-> {}]
    /\ rSeq = [r \in Reads |-> 0]
    /\ rVer = [r \in Reads |-> 0]
    /\ rSeen = [r \in Reads |-> 0]
    /\ acked = {}

Init == \E M \in SUBSET Stores : M # {} /\ InitWith(M)

\* The records of a set up to LSN v. With Rollback FALSE, a StorageServer
\* removes no record.
UpTo(S, v) == {a \in S : a[2] <= v}
Kept(s, v) == IF Rollback THEN UpTo(has[s], v) ELSE has[s]

\* StorageServer s is a member of epoch e, and no Sequencer has locked it. After
\* the end of a change, a StorageServer outside mem[e] serves the epoch until it
\* reads from the coordinated state that it is not a member. Records can be on
\* the way to it in this time.
Serves(e, s) ==
    /\ s \in mem[e] \/ \E kind \in {"add", "remove"} : <<e, kind, s>> \in changes
    /\ joined[s] = e
    /\ prom[s] = e

-----------------------------------------------------------------------------
(* The commit path. Paper, sections 2.4.1 and 2.4.3.                       *)

\* The first LSN of epoch n: the LSN of the recovery transaction. The rule
\* is the rule of readTransactionSystemState in FoundationDB 7.3.
First(n) == IF rv[n] = 0 THEN 1 ELSE rv[n] + Gap

\* The Sequencer of epoch n sends the recovery transaction to every member of
\* the epoch. Its previous LSN and its KCV are the Recovery Version.
RecoveryTxn(n) ==
    /\ phase[n] = "written"
    /\ first[n] = 0
    /\ First(n) <= MaxVersion
    /\ LET v == First(n) IN
        /\ sent' = [sent EXCEPT ![n] = @ \cup {v}]
        /\ prevOf' = [prevOf EXCEPT ![n][v] = rv[n]]
        /\ kcvOf' = [kcvOf EXCEPT ![n][v] = rv[n]]
        /\ last' = [last EXCEPT ![n] = v]
        /\ first' = [first EXCEPT ![n] = v]
    /\ UNCHANGED <<csVars, chgVars, phase, old, oldMem, replied, rv, mem, live, given, ssVars,
                   readVars, pkcv, dv, acked>>

\* ACCEPTING_COMMITS. Every member of epoch n has answered the recovery
\* transaction. The Sequencer starts to assign LSNs. Its read version is
\* the LSN of the recovery transaction.
Accept(n) ==
    /\ phase[n] = "written"
    /\ first[n] # 0
    /\ \A s \in mem[n] : dv[n][s] >= first[n]
    /\ phase' = [phase EXCEPT ![n] = "accepting"]
    /\ live' = [live EXCEPT ![n] = first[n]]
    /\ given' = given \cup {first[n]}
    /\ UNCHANGED <<csVars, chgVars, old, oldMem, replied, rv, mem, last, first, recVars, ssVars,
                   readVars, pkcv, dv, acked>>

\* The Sequencer of epoch e assigns the next LSN. The Proxy sends the record
\* to every member of the epoch. The record carries the previous LSN and the
\* KCV of the Proxy.
\*
\* With LimitInFlight, the Sequencer assigns an LSN only if the LSN is less
\* than Gap above its read version.
Assign(e) ==
    /\ phase[e] = "accepting"
    /\ last[e] < MaxVersion
    /\ LimitInFlight => last[e] + 1 < live[e] + Gap
    /\ LET v == last[e] + 1 IN
        /\ sent' = [sent EXCEPT ![e] = @ \cup {v}]
        /\ prevOf' = [prevOf EXCEPT ![e][v] = last[e]]
        /\ kcvOf' = [kcvOf EXCEPT ![e][v] = pkcv[e]]
        /\ last' = [last EXCEPT ![e] = v]
    /\ UNCHANGED <<csVars, chgVars, phase, old, oldMem, replied, rv, mem, first, live, given,
                   ssVars, readVars, pkcv, dv, acked>>

\* The member s of epoch e accepts LSN v, answers the Proxy and applies the
\* record. A member processes the records in the order of the LSNs, so the
\* previous LSN of the record must be the version of the member. A locked
\* member accepts no record.
\*
\* The first record of an epoch shows the member that the coordinated state
\* has the epoch. No later recovery discards a record at or below the
\* version of the member at that time.
Persist(e, s, v) ==
    /\ v \in sent[e]
    /\ Serves(e, s)
    /\ ver[s] = prevOf[e][v]
    /\ ver' = [ver EXCEPT ![s] = v]
    /\ has' = [has EXCEPT ![s] = @ \cup {<<e, v>>}]
    /\ dv' = [dv EXCEPT ![e][s] = v]
    /\ ep' = [ep EXCEPT ![s] = e]
    /\ kcv' = [kcv EXCEPT ![s] = Higher(@, kcvOf[e][v])]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, joined, prom, rolled, readVars,
                   pkcv, acked>>

\* The Proxy of epoch e raises its KCV to LSN v, reports the LSN to the
\* Sequencer, and answers "committed". The model joins the three steps.
\* With Report, the Sequencer raises its read version to the LSN. The Proxy
\* does not know whether a later epoch exists.
\*
\* The recovery transaction has no client, and is not acknowledged.
Ack(e, v) ==
    /\ phase[e] = "accepting"
    /\ v \in sent[e]
    /\ v > first[e]
    /\ <<e, v>> \notin acked
    /\ Cardinality({s \in mem[e] : dv[e][s] < v}) <= AckMissing
    /\ acked' = acked \cup {<<e, v>>}
    /\ pkcv' = [pkcv EXCEPT ![e] = Higher(@, v)]
    /\ live' = [live EXCEPT ![e] = IF Report THEN Higher(@, v) ELSE @]
    /\ given' = IF Report THEN given \cup {v} ELSE given
    /\ UNCHANGED <<csVars, chgVars, phase, old, oldMem, replied, rv, mem, last, first, recVars,
                   ssVars, readVars, dv>>

-----------------------------------------------------------------------------
(* Read versions. The rule is the rule of getLiveCommittedVersion and      *)
(* confirmEpochLive in FoundationDB 7.3. The paper does not state it.      *)

MaxAcked == IF acked = {} THEN 0 ELSE Max({a[2] : a \in acked})

\* A client asks the Proxy of epoch e for a read version. The history
\* variable rSeen keeps the highest LSN that is acknowledged at this time.
ReadStart(r, e) ==
    /\ rEpoch[r] = 0
    /\ phase[e] = "accepting"
    /\ rEpoch' = [rEpoch EXCEPT ![r] = e]
    /\ rSeen' = [rSeen EXCEPT ![r] = MaxAcked]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, ssVars, pkcv, dv, acked, rConf,
                   rSeq, rVer>>

\* The member s confirms that the epoch is live: no Sequencer has locked it.
ReadConfirm(r, s) ==
    /\ rEpoch[r] # 0
    /\ rVer[r] = 0
    /\ s \notin rConf[r]
    /\ Serves(rEpoch[r], s)
    /\ rConf' = [rConf EXCEPT ![r] = @ \cup {s}]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, ssVars, pkcv, dv, acked, rEpoch,
                   rSeq, rVer, rSeen>>

\* The Sequencer answers with its read version.
ReadSeq(r) ==
    /\ rEpoch[r] # 0
    /\ rSeq[r] = 0
    /\ rSeq' = [rSeq EXCEPT ![r] = live[rEpoch[r]]]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, ssVars, pkcv, dv, acked, rEpoch,
                   rConf, rVer, rSeen>>

\* The Proxy answers the client.
ReadDone(r) ==
    /\ rSeq[r] # 0
    /\ rVer[r] = 0
    /\ Cardinality(mem[rEpoch[r]] \ rConf[r]) <= ConfirmMissing
    /\ rVer' = [rVer EXCEPT ![r] = rSeq[r]]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, ssVars, pkcv, dv, acked, rEpoch,
                   rConf, rSeq, rSeen>>

-----------------------------------------------------------------------------
(* The StorageServers outside the commit path. Paper, sections 2.4.3 and   *)
(* 2.4.4.                                                                  *)

\* StorageServer s reads from the coordinated state that epoch n is written.
\* The read can return an epoch that has ended since. If the version of s is
\* above the end version of its epoch, s removes the records above the end
\* version (the rollback). s has then joined n as a member, or is a follower
\* of n.
Follow(s, n) ==
    /\ n \in csEnded \cup {csCur}
    /\ n > ep[s]
    /\ n >= prom[s]
    /\ LET v == Lower(ver[s], csEnd[ep[s]]) IN
        /\ ver' = [ver EXCEPT ![s] = v]
        /\ has' = [has EXCEPT ![s] = Kept(s, v)]
        /\ rolled' = (rolled \/ v < ver[s])
    /\ ep' = [ep EXCEPT ![s] = n]
    /\ prom' = [prom EXCEPT ![s] = n]
    /\ joined' = [joined EXCEPT ![s] = IF @ = n /\ s \notin csMem[n] THEN 0 ELSE @]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, kcv, readVars, pkcv, dv, acked>>

\* The Sequencer of the epoch of s has added s to the running epoch.
Added(s) ==
    /\ joined[s] = ep[s]
    /\ <<ep[s], "add", s>> \in changes

\* StorageServer s is a follower of the epoch that it knows, and m is a
\* member of the epoch that serves it. A StorageServer that joins a running
\* epoch continues to follow a member until it reads from the coordinated
\* state that it is a member. The model does not have the time of this read,
\* and permits that an added member follows until the end of the epoch.
CanTail(s, m) ==
    /\ joined[s] # ep[s] \/ Added(s)
    /\ prom[s] = ep[s]
    /\ Serves(ep[s], m)

\* The follower s applies the next record from the member m. The previous LSN
\* of the record is the version of s. s does not wait until every member has
\* the record. An added StorageServer that has a record from a member answers
\* the Proxy when the Proxy sends the same record.
Tail(s, m) ==
    /\ CanTail(s, m)
    /\ \E a \in has[m] :
        /\ prevOf[a[1]][a[2]] = ver[s]
        /\ a[2] > ver[s]
        /\ ver' = [ver EXCEPT ![s] = a[2]]
        /\ has' = [has EXCEPT ![s] = @ \cup {a}]
        /\ kcv' = [kcv EXCEPT ![s] = Higher(@, kcv[m])]
        /\ dv' = IF Added(s) THEN [dv EXCEPT ![ep[s]][s] = a[2]] ELSE dv
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, ep, joined, prom, rolled, readVars,
                   pkcv, acked>>

\* The follower s replaces its data with a copy of the data of the
\* StorageServer m, at the lower one of the version and the KCV of m. A
\* Sequencer can have locked m, because no recovery discards a record at or
\* below the KCV.
Copy(s, m) ==
    /\ m # s
    /\ joined[s] # ep[s]
    /\ prom[s] = ep[s]
    /\ LET v == Lower(ver[m], kcv[m]) IN
        /\ v > ver[s]
        /\ ver' = [ver EXCEPT ![s] = v]
        /\ has' = [has EXCEPT ![s] = UpTo(has[m], v)]
        /\ kcv' = [kcv EXCEPT ![s] = v]
    /\ ep' = [ep EXCEPT ![s] = ep[m]]
    /\ prom' = [prom EXCEPT ![s] = Higher(@, ep[m])]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, joined, rolled, readVars, pkcv,
                   dv, acked>>

-----------------------------------------------------------------------------
(* Recovery. Paper, section 2.4.4. The phase names in the comments are the *)
(* names of the recovery document.                                         *)

\* READING_CSTATE and LOCKING_CSTATE. The Sequencer of epoch n reads the
\* coordinated state and raises the recovery count from n - 1 to n. This is
\* one compare-and-set on the register. A Sequencer whose compare-and-set
\* fails has no effect and is not modelled.
LockCState(n) ==
    /\ phase[n] = "none"
    /\ csCount = n - 1
    /\ csCount' = n
    /\ phase' = [phase EXCEPT ![n] = "locking"]
    /\ old' = [old EXCEPT ![n] = csCur]
    /\ oldMem' = [oldMem EXCEPT ![n] = csMem[csCur]]
    /\ UNCHANGED <<csCur, csEnded, csEnd, csMem, chgVars, replied, rv, mem, last, first, live,
                   given, recVars, ssVars, readVars, pkcv, dv, acked>>

\* The Sequencer of epoch n locks the member s of the old epoch. The member
\* answers with its version. A member that knows a higher epoch does not
\* answer with a version. The Sequencer knows the members from the
\* coordinated state. rv keeps the lowest version of the answers.
LockMember(n, s) ==
    /\ phase[n] = "locking"
    /\ s \in oldMem[n]
    /\ prom[s] < n
    /\ ep[s] < n
    /\ prom' = [prom EXCEPT ![s] = n]
    /\ rv' = [rv EXCEPT ![n] = IF replied[n] = {} THEN ver[s] ELSE Lower(@, ver[s])]
    /\ replied' = [replied EXCEPT ![n] = @ \cup {s}]
    /\ UNCHANGED <<csVars, chgVars, phase, old, oldMem, mem, last, first, live, given, recVars,
                   ver, has, ep, joined, kcv, rolled, readVars, pkcv, dv, acked>>

\* The Sequencer needs at least one answer. The Recovery Version is the
\* lowest version of the answers. Every member that answered has every record
\* up to the RV. The paper requires more than m - k answers for m LogServers
\* and a replication degree of k, which is one answer for k = m.
EndEpoch(n) ==
    /\ phase[n] = "locking"
    /\ replied[n] # {}
    /\ phase' = [phase EXCEPT ![n] = "joining"]
    /\ UNCHANGED <<csVars, chgVars, old, oldMem, replied, rv, mem, last, first, live, given,
                   recVars, ssVars, readVars, pkcv, dv, acked>>

\* StorageServer s can join epoch n: it knows no higher epoch, and its data
\* is the data of the epoch that n recovers.
CanJoin(n, s) ==
    /\ prom[s] <= n
    /\ ep[s] < n
    /\ joined[s] # n
    /\ old[n] \in {ep[s], joined[s]}

\* RECRUITING. StorageServer s joins epoch n. A StorageServer above the RV
\* removes the records above the RV. A StorageServer below the RV receives the
\* missing records from a member that answered the lock. The data of s is then
\* the data of the epoch that n recovers, up to the RV.
\*
\* The join can arrive after the Sequencer has written the coordinated state.
\* s is then not a member of n.
Join(n, s) ==
    /\ phase[n] \in {"joining", "written", "accepting"}
    /\ n # 1
    /\ CanJoin(n, s)
    /\ \/ /\ ver[s] >= rv[n]
          /\ has' = [has EXCEPT ![s] = Kept(s, rv[n])]
       \/ /\ ver[s] < rv[n]
          /\ IF CopyRecords
             THEN \E m \in replied[n] :
                /\ ver[m] >= rv[n]
                /\ has' = [has EXCEPT ![s] =
                              @ \cup {a \in UpTo(has[m], rv[n]) : a[2] > ver[s]}]
             ELSE UNCHANGED has
    /\ rolled' = (rolled \/ ver[s] > rv[n])
    /\ ver' = [ver EXCEPT ![s] = rv[n]]
    /\ ep' = [ep EXCEPT ![s] = old[n]]
    /\ joined' = [joined EXCEPT ![s] = n]
    /\ prom' = [prom EXCEPT ![s] = n]
    /\ mem' = [mem EXCEPT ![n] = IF phase[n] = "joining" THEN @ \cup {s} ELSE @]
    /\ UNCHANGED <<csVars, chgVars, phase, old, oldMem, replied, rv, last, first, live, given,
                   recVars, kcv, readVars, pkcv, dv, acked>>

\* WRITING_CSTATE. The Sequencer of epoch n writes the new log system and
\* the end of the old epoch to the coordinated state. The write is a
\* compare-and-set on the recovery count. The Sequencer then sends the
\* recovery transaction (RecoveryTxn) and accepts commits (Accept). The epoch
\* has at least one member.
WriteCState(n) ==
    /\ phase[n] = "joining"
    /\ mem[n] # {}
    /\ CasWrite => csCount = n
    /\ LET o == old[n] IN
        /\ csCur' = n
        /\ csEnded' = csEnded \cup {o}
        /\ csEnd' = [csEnd EXCEPT ![o] = rv[n]]
        /\ csMem' = [csMem EXCEPT ![n] = mem[n]]
        /\ last' = [last EXCEPT ![n] = rv[n]]
        /\ pkcv' = [pkcv EXCEPT ![n] = rv[n]]
    /\ phase' = [phase EXCEPT ![n] = "written"]
    /\ UNCHANGED <<csCount, chgVars, old, oldMem, replied, rv, mem, first, live, given, recVars,
                   ssVars, readVars, dv, acked>>

-----------------------------------------------------------------------------
(* Changes of the members of a running epoch. This part is not in the      *)
(* paper.                                                                  *)
(*                                                                         *)
(* The rule: while the coordinated state can have one of two sets of       *)
(* members, every acknowledged LSN is on every member of both sets. A      *)
(* recovery then has every acknowledged LSN with the answer of one member, *)
(* for each of the two sets. mem[e] has the members of both sets.          *)
(*                                                                         *)
(* The Sequencer of an epoch makes one change at a time. A Sequencer whose *)
(* write is refused, or has no answer, takes no further step of the change *)
(* and keeps mem[e].                                                       *)

\* The Sequencer of epoch e has no change in progress and can start the
\* change c.
CanChange(e, c) ==
    /\ phase[e] = "accepting"
    /\ adding[e] = {}
    /\ target[e] = {}
    /\ Cardinality(changes \cup {c}) <= MaxChanges

\* With the planted bug "repeated_write": the sets of members that the Sequencer
\* of epoch e has sent to the coordinated state. The variable does not change
\* without this bug.
SentWith(e, members) ==
    IF ChangeDefect = "repeated_write"
    THEN [sentMem EXCEPT ![e] = @ \cup {members}]
    ELSE sentMem

\* The follower s joins the running epoch e as a new member. s has a record of
\* epoch e, so its records up to its version are the records of the members.
\* s answers with its version. From then on, the Proxy sends the records above
\* that version to s and waits for the answers of s.
\*
\* The model joins the step of s and the step of the Sequencer. An answer that
\* arrives late has a lower version than s, which is safe.
StartAdd(e, s) ==
    /\ CanChange(e, <<e, "add", s>>)
    /\ s \notin mem[e]
    /\ ep[s] = e
    /\ prom[s] = e
    /\ ver[s] >= first[e]
    /\ joined' = [joined EXCEPT ![s] = e]
    /\ dv' = [dv EXCEPT ![e][s] = ver[s]]
    /\ mem' = [mem EXCEPT ![e] = IF ChangeDefect = "late_add" THEN @ ELSE @ \cup {s}]
    /\ adding' = [adding EXCEPT ![e] = {s}]
    /\ changes' = changes \cup {<<e, "add", s>>}
    /\ UNCHANGED <<csVars, phase, old, oldMem, replied, rv, last, first, live,
                   given, recVars, ver, has, ep, prom, kcv, rolled, readVars,
                   target, sentMem, pkcv, acked>>

\* The added StorageServer has every acknowledged LSN of the epoch. The
\* Sequencer sends the larger set of members to the coordinated state.
SendAdd(e) ==
    /\ adding[e] # {}
    /\ target[e] = {}
    /\ \A s \in adding[e] : dv[e][s] >= pkcv[e] \/ ChangeDefect = "missing_records"
    /\ target' = [target EXCEPT ![e] = mem[e] \cup adding[e]]
    /\ sentMem' = SentWith(e, mem[e] \cup adding[e])
    /\ UNCHANGED <<csVars, seqVars, recVars, ssVars, readVars, adding, changes,
                   pkcv, dv, acked>>

\* The Sequencer abandons an addition before it sends the set of members, for
\* example because the StorageServer has stopped.
AbortAdd(e) ==
    /\ adding[e] # {}
    /\ target[e] = {} \/ ChangeDefect = "unknown_abort"
    /\ mem' = [mem EXCEPT ![e] = @ \ adding[e]]
    /\ adding' = [adding EXCEPT ![e] = {}]
    /\ target' = [target EXCEPT ![e] = {}]
    /\ UNCHANGED <<csVars, phase, old, oldMem, replied, rv, last, first, live,
                   given, recVars, ssVars, readVars, changes, sentMem, pkcv, dv,
                   acked>>

\* The Sequencer sends the set of members without s to the coordinated state.
\* The Proxy still waits for s. The epoch keeps at least one member.
StartRemove(e, s) ==
    /\ CanChange(e, <<e, "remove", s>>)
    /\ s \in mem[e]
    /\ mem[e] # {s}
    /\ target' = [target EXCEPT ![e] = mem[e] \ {s}]
    /\ sentMem' = SentWith(e, mem[e] \ {s})
    /\ mem' = [mem EXCEPT ![e] = IF ChangeDefect = "early_remove" THEN @ \ {s} ELSE @]
    /\ changes' = changes \cup {<<e, "remove", s>>}
    /\ UNCHANGED <<csVars, phase, old, oldMem, replied, rv, last, first, live,
                   given, recVars, ssVars, readVars, adding, pkcv, dv, acked>>

\* The coordinated state takes the set of members of epoch e. The write is a
\* compare-and-set on the recovery count: no Sequencer has locked the
\* coordinated state since epoch e.
\*
\* The coordinated state can receive a write more than once, also after a later
\* write. The number of the change in the code prevents that it takes an
\* old write. With the planted bug "repeated_write", it takes one.
WriteMembers(e) ==
    /\ csCur = e
    /\ csCount = e \/ ChangeDefect = "no_cas"
    /\ \E members \in ({target[e]} \ {{}}) \cup sentMem[e] :
        /\ csMem[e] # members
        /\ csMem' = [csMem EXCEPT ![e] = members]
    /\ UNCHANGED <<csCount, csCur, csEnded, csEnd, seqVars, recVars, ssVars,
                   readVars, chgVars, pkcv, dv, acked>>

\* The Sequencer learns that the coordinated state has the set of members. A
\* removed member can stop now.
EndChange(e) ==
    /\ target[e] # {}
    /\ csMem[e] = target[e]
    /\ mem' = [mem EXCEPT ![e] = target[e]]
    /\ adding' = [adding EXCEPT ![e] = {}]
    /\ target' = [target EXCEPT ![e] = {}]
    /\ UNCHANGED <<csVars, phase, old, oldMem, replied, rv, last, first, live,
                   given, recVars, ssVars, readVars, changes, sentMem, pkcv, dv,
                   acked>>

\* StorageServer s reads from the coordinated state that it is not a member of
\* its epoch, and is a follower again. This can also occur during the addition
\* of s.
StepDown(s) ==
    /\ MaxChanges > 0
    /\ csCur = ep[s]
    /\ joined[s] = ep[s]
    /\ prom[s] = ep[s]
    /\ s \notin csMem[csCur]
    /\ joined' = [joined EXCEPT ![s] = 0]
    /\ UNCHANGED <<csVars, chgVars, seqVars, recVars, ver, has, ep, prom, kcv,
                   rolled, readVars, pkcv, dv, acked>>

Next ==
    \/ \E e \in Epochs : RecoveryTxn(e) \/ Assign(e) \/ Accept(e)
    \/ \E r \in Reads, e \in Epochs : ReadStart(r, e)
    \/ \E r \in Reads, s \in Stores : ReadConfirm(r, s)
    \/ \E r \in Reads : ReadSeq(r) \/ ReadDone(r)
    \/ \E s \in Stores, n \in Epochs : Follow(s, n)
    \/ \E s, m \in Stores : Tail(s, m) \/ Copy(s, m)
    \/ \E e \in Epochs, s \in Stores, v \in Versions : Persist(e, s, v)
    \/ \E e \in Epochs, v \in Versions : Ack(e, v)
    \/ \E n \in Epochs \ {1} : LockCState(n) \/ EndEpoch(n) \/ WriteCState(n)
    \/ \E n \in Epochs \ {1}, s \in Stores : LockMember(n, s) \/ Join(n, s)
    \/ \E e \in Epochs, s \in Stores : StartAdd(e, s) \/ StartRemove(e, s)
    \/ \E e \in Epochs : SendAdd(e) \/ AbortAdd(e) \/ WriteMembers(e) \/ EndChange(e)
    \/ \E s \in Stores : StepDown(s)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties.                                                             *)

\* A transaction that a Proxy answered as committed is not discarded: when
\* an epoch has ended, every acknowledged LSN of the epoch is at or below
\* the Recovery Version that ended the epoch.
Durable ==
    \A a \in acked : a[1] \in csEnded => a[2] <= csEnd[a[1]]

\* An LSN is acknowledged in one epoch only. Two epochs that accept commits
\* at the same time violate this property.
UniqueVersions ==
    \A a, b \in acked : a[2] = b[2] => a[1] = b[1]

\* A recovery discarded LSN v of epoch e.
Discarded(e, v) == e \in csEnded /\ v > csEnd[e]

\* A StorageServer has no record at or below its KCV that a recovery
\* discarded, and no recovery in progress discards one. The oldest version, a
\* copy and the removal of records from the log depend on this property.
KcvSound ==
    \A s \in Stores :
        /\ \A a \in has[s] : a[2] <= kcv[s] => ~Discarded(a[1], a[2])
        /\ \A n \in Epochs :
            (phase[n] = "joining" /\ csCount = n /\ CanJoin(n, s)) => kcv[s] <= rv[n]

\* A member that answered the lock of a recovery can join the epoch of the
\* recovery. Otherwise no recovery could end the epoch.
MembersCanJoin ==
    \A n \in Epochs : \A s \in replied[n] :
        (phase[n] = "joining" /\ csCount = n) => (joined[s] = n \/ CanJoin(n, s))

\* A read version is at or above every LSN that was acknowledged, in any
\* epoch, before the client asked for the read version.
ReadVersionOrder ==
    \A r \in Reads : rVer[r] # 0 => rVer[r] >= rSeen[r]

\* A StorageServer answers a read at a read version R when its version is at
\* or above R. At that time it has no record at or below R that a recovery
\* discarded. A recovery transaction has no content, so the property does not
\* apply to it.
StorageSafe ==
    \A s \in Stores : \A R \in given :
        ver[s] >= R =>
            \A a \in has[s] :
                (a[2] <= R /\ a[2] # first[a[1]]) => ~Discarded(a[1], a[2])

\* At that time the StorageServer has every acknowledged record at or
\* below R.
StorageComplete ==
    \A s \in Stores : \A R \in given :
        ver[s] >= R => \A a \in acked : a[2] <= R => a \in has[s]

\* No member has a record of a client at or above the first LSN of the next
\* epoch. A StorageServer depends on this property. It holds with
\* LimitInFlight.
\*
\* The property does not hold for the recovery transaction. If epoch e
\* never accepts commits, the next epoch can have the Recovery Version of
\* epoch e, and then its recovery transaction has the LSN of the recovery
\* transaction of epoch e. A recovery transaction has no content.
BelowNextEpoch ==
    \A n \in Epochs : \A s \in Stores :
        (n # 1 /\ phase[n] \in {"written", "accepting"} /\ rv[n] # 0
            /\ dv[old[n]][s] # first[old[n]])
                => dv[old[n]][s] < First(n)

=============================================================================
