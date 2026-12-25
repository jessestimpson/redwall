------------------------------- MODULE Owned -------------------------------
(***************************************************************************)
(* The owned keys of the sessions, and their cleanup.                      *)
(*                                                                         *)
(* Sources:                                                                *)
(*   - docs/owned-keys.md. redwall does not have this feature yet.         *)
(*   - FoundationDB has no sessions of workers.                            *)
(*                                                                         *)
(* The model contains:                                                     *)
(*   - the database: the keys of the sessions, the end records, the owned  *)
(*     keys and the ownership rows.                                        *)
(*   - the end of a session, as one atomic step. A second transaction can  *)
(*     end a session that has ended, because the process of the first      *)
(*     transaction can stop without a result.                              *)
(*   - transactions of clients that set and clear an owned key.            *)
(*   - transactions of the cleanup. Two leaders can clean one session at   *)
(*     the same time. The process of a transaction can stop.               *)
(*                                                                         *)
(* A transaction has two steps. The first step reads at one read version.  *)
(* The second step commits. The commit fails if another commit has written *)
(* a key that the transaction read. Resolver.tla states this rule as       *)
(* NoConflict.                                                             *)
(*                                                                         *)
(* The model does not contain:                                             *)
(*   - workers, leases, clocks and terms. A session ends at any time. No   *)
(*     session has the identifier of an ended session.                     *)
(*   - the values of the owned keys. A value is its owner.                 *)
(*   - a reset of the database.                                            *)
(*   - an application that changes an owned key with redwall:set/3 or      *)
(*     redwall:clear/2.                                                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Sessions,      \* the sessions, 1..n. They open in this order.
    Keys,          \* the owned keys, 1..m, in the order of a range read
    Clients,       \* the transactions of clients that can run at one time
    Leaders,       \* the leaders that can run a cleanup at one time
    FairLeader,    \* the leader whose cleanup makes progress
    None,          \* no owner, no transaction
    Batch,         \* the largest number of ownership rows that one
                   \*   transaction of the cleanup reads
    MaxLateEnds,   \* bound: the number of second ends of a session
    EndRecord,     \* TRUE: the end of a session sets its end record. FALSE
                   \*   is a defect.
    CheckSession,  \* TRUE: set_owned/4 reads the key of the session. FALSE
                   \*   is a defect.
    MoveRow,       \* TRUE: set_owned/4 clears the ownership row of the
                   \*   earlier owner. FALSE is a defect.
    KeepRecord,    \* TRUE: the cleanup keeps the end record while rows can
                   \*   remain. FALSE is a defect.
    CompareOwner   \* TRUE: the cleanup reads each owned key, and clears it
                   \*   only if the session is its owner.

VARIABLES
    open,      \* the open sessions
    ended,     \* the sessions that have ended
    records,   \* the sessions with an end record
    owner,     \* the owner of each key, or None if the key is absent
    rows,      \* the ownership rows: pairs of a session and a key
    txn,       \* the transaction of each client, or None
    clean,     \* the transaction of the cleanup of each leader, or None
    lateEnds,  \* the number of second ends
    foreign    \* a cleanup has cleared a key of another session

vars == <<open, ended, records, owner, rows, txn, clean, lateEnds, foreign>>

RowsOf(s) == {k \in Keys : <<s, k>> \in rows}

\* The first `Batch' elements of a set of keys.
FirstBatch(S) == {k \in S : Cardinality({j \in S : j < k}) < Batch}

(***************************************************************************)
(* The keys of the database that a transaction reads, for the conflicts.   *)
(***************************************************************************)

SessionKey(s) == <<"session", s>>
OwnedKey(k) == <<"owned", k>>
Row(s, k) == <<"row", s, k>>

\* set_owned/4 reads the key of the session and the owned key.
\* clear_owned/3 reads the owned key.
ReadsOfTxn(t) ==
    {OwnedKey(t.key)} \cup
    (IF t.op = "set" /\ CheckSession THEN {SessionKey(t.session)} ELSE {})

\* The cleanup reads a range of ownership rows. With a full batch, the
\* range of the conflict ends at the last row of the batch.
ReadsOfClean(t) ==
    {Row(t.session, k) : k \in {j \in Keys : t.full => \E b \in t.batch : j <= b}} \cup
    (IF CompareOwner THEN {OwnedKey(k) : k \in t.batch} ELSE {})

\* The running transactions after a commit that wrote `W'.
TxnsAfter(W) ==
    [c \in Clients |->
        IF txn[c] # None /\ ReadsOfTxn(txn[c]) \cap W # {}
        THEN [txn[c] EXCEPT !.stale = TRUE] ELSE txn[c]]

CleansAfter(W) ==
    [l \in Leaders |->
        IF clean[l] # None /\ ReadsOfClean(clean[l]) \cap W # {}
        THEN [clean[l] EXCEPT !.stale = TRUE] ELSE clean[l]]

Txns ==
    [op : {"set", "clear"}, session : Sessions, key : Keys,
     owner : Sessions \cup {None}, stale : BOOLEAN]

Cleans ==
    [session : Sessions, batch : SUBSET Keys, full : BOOLEAN,
     owned : SUBSET Keys, stale : BOOLEAN]

TypeOK ==
    /\ open \subseteq Sessions
    /\ ended \subseteq Sessions
    /\ open \cap ended = {}
    /\ records \subseteq ended
    /\ owner \in [Keys -> Sessions \cup {None}]
    /\ rows \subseteq Sessions \X Keys
    /\ \A c \in Clients : txn[c] = None \/ txn[c] \in Txns
    /\ \A l \in Leaders : clean[l] = None \/ clean[l] \in Cleans
    /\ lateEnds \in 0..MaxLateEnds
    /\ foreign \in BOOLEAN

Init ==
    /\ open = {}
    /\ ended = {}
    /\ records = {}
    /\ owner = [k \in Keys |-> None]
    /\ rows = {}
    /\ txn = [c \in Clients |-> None]
    /\ clean = [l \in Leaders |-> None]
    /\ lateEnds = 0
    /\ foreign = FALSE

(***************************************************************************)
(* The sessions.                                                           *)
(***************************************************************************)

Open(s) ==
    /\ s = Cardinality(open \cup ended) + 1
    /\ open' = open \cup {s}
    /\ txn' = TxnsAfter({SessionKey(s)})
    /\ UNCHANGED <<ended, records, owner, rows, clean, lateEnds, foreign>>

\* The transaction of a leader ends the session: it clears the key of the
\* session and sets the end record. It reads no ownership row.
End(s) ==
    /\ s \in open
    /\ open' = open \ {s}
    /\ ended' = ended \cup {s}
    /\ records' = IF EndRecord THEN records \cup {s} ELSE records
    /\ txn' = TxnsAfter({SessionKey(s)})
    /\ UNCHANGED <<owner, rows, clean, lateEnds, foreign>>

\* A second transaction ends the session, possibly after its cleanup.
EndAgain(s) ==
    /\ s \in ended
    /\ lateEnds < MaxLateEnds
    /\ lateEnds' = lateEnds + 1
    /\ records' = IF EndRecord THEN records \cup {s} ELSE records
    /\ txn' = TxnsAfter({SessionKey(s)})
    /\ UNCHANGED <<open, ended, owner, rows, clean, foreign>>

(***************************************************************************)
(* The clients.                                                            *)
(***************************************************************************)

\* set_owned/4 reads the key of the session and the owned key.
SetBegin(c, s, k) ==
    /\ txn[c] = None
    /\ s \in open \/ (~CheckSession /\ s \in ended)
    /\ txn' = [txn EXCEPT ![c] =
           [op |-> "set", session |-> s, key |-> k, owner |-> owner[k], stale |-> FALSE]]
    /\ UNCHANGED <<open, ended, records, owner, rows, clean, lateEnds, foreign>>

\* clear_owned/3 reads the owned key, and continues if the session is its
\* owner. The function does not read the key of the session.
ClearBegin(c, s, k) ==
    /\ txn[c] = None
    /\ owner[k] = s
    /\ txn' = [txn EXCEPT ![c] =
           [op |-> "clear", session |-> s, key |-> k, owner |-> s, stale |-> FALSE]]
    /\ UNCHANGED <<open, ended, records, owner, rows, clean, lateEnds, foreign>>

\* The commit of a client. A commit that fails changes nothing. The client
\* can then start the transaction again.
TxnCommit(c) ==
    /\ txn[c] # None
    /\ LET t == txn[c]
           cleared == IF t.op = "clear" THEN {<<t.session, t.key>>}
                      ELSE IF MoveRow /\ t.owner \notin {None, t.session}
                      THEN {<<t.owner, t.key>>} ELSE {}
           set == IF t.op = "set" THEN {<<t.session, t.key>>} ELSE {}
           written == {OwnedKey(t.key)} \cup {Row(r[1], r[2]) : r \in cleared \cup set}
       IN IF t.stale
          THEN /\ txn' = [txn EXCEPT ![c] = None]
               /\ UNCHANGED <<owner, rows, clean>>
          ELSE /\ owner' = [owner EXCEPT ![t.key] = IF t.op = "set" THEN t.session ELSE None]
               /\ rows' = (rows \ cleared) \cup set
               /\ txn' = [TxnsAfter(written) EXCEPT ![c] = None]
               /\ clean' = CleansAfter(written)
    /\ UNCHANGED <<open, ended, records, lateEnds, foreign>>

(***************************************************************************)
(* The cleanup.                                                            *)
(***************************************************************************)

\* A transaction of the cleanup reads at most `Batch' ownership rows of an
\* ended session, and the owned key of each row. A leader can start it
\* after another leader has cleared the end record.
CleanBegin(l, s) ==
    /\ clean[l] = None
    /\ s \in ended
    /\ LET batch == FirstBatch(RowsOf(s))
       IN clean' = [clean EXCEPT ![l] =
              [session |-> s, batch |-> batch, full |-> Cardinality(batch) = Batch,
               owned |-> {k \in batch : owner[k] = s}, stale |-> FALSE]]
    /\ UNCHANGED <<open, ended, records, owner, rows, txn, lateEnds, foreign>>

\* The transaction clears the owned keys of the session and the rows. It
\* clears the end record if it read fewer than `Batch' rows. It does not
\* compare the term of the leader.
CleanCommit(l) ==
    /\ clean[l] # None
    /\ LET t == clean[l]
           cleared == IF CompareOwner THEN t.owned ELSE t.batch
           written == {OwnedKey(k) : k \in cleared} \cup {Row(t.session, k) : k \in t.batch}
       IN IF t.stale
          THEN /\ clean' = [clean EXCEPT ![l] = None]
               /\ UNCHANGED <<records, owner, rows, txn, foreign>>
          ELSE /\ owner' = [k \in Keys |-> IF k \in cleared THEN None ELSE owner[k]]
               /\ rows' = rows \ {<<t.session, k>> : k \in t.batch}
               /\ records' = IF t.full /\ KeepRecord THEN records ELSE records \ {t.session}
               /\ foreign' = (foreign \/ \E k \in cleared : owner[k] \notin {t.session, None})
               /\ txn' = TxnsAfter(written)
               /\ clean' = [CleansAfter(written) EXCEPT ![l] = None]
    /\ UNCHANGED <<open, ended, lateEnds>>

\* The process of the cleanup stops before the commit.
CleanLose(l) ==
    /\ clean[l] # None
    /\ clean' = [clean EXCEPT ![l] = None]
    /\ UNCHANGED <<open, ended, records, owner, rows, txn, lateEnds, foreign>>

Next ==
    \/ \E s \in Sessions : Open(s) \/ End(s) \/ EndAgain(s)
    \/ \E c \in Clients, s \in Sessions, k \in Keys : SetBegin(c, s, k) \/ ClearBegin(c, s, k)
    \/ \E c \in Clients : TxnCommit(c)
    \/ \E l \in Leaders, s \in Sessions : CleanBegin(l, s)
    \/ \E l \in Leaders : CleanCommit(l) \/ CleanLose(l)

\* One leader starts the cleanup of each session with an end record again and
\* again, and for each session, a transaction of that leader that is started
\* again and again reaches its commit again and again. The process of the
\* cleanup can still stop any number of times. Clients and the other leaders
\* have no fairness condition.
CleanCommitOf(l, s) == clean[l] # None /\ clean[l].session = s /\ CleanCommit(l)

Fairness ==
    \A s \in Sessions :
        /\ SF_vars(s \in records /\ CleanBegin(FairLeader, s))
        /\ SF_vars(CleanCommitOf(FairLeader, s))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

\* A session is the owner of a key exactly if the session has the ownership
\* row of the key.
RowsMatch == \A s \in Sessions, k \in Keys : owner[k] = s <=> <<s, k>> \in rows

\* A session with an ownership row is open or has an end record.
NoAbandonedKey == \A r \in rows : r[1] \in open \cup records

\* The cleanup of a session clears no key of another session.
ForeignKeyKept == ~foreign

\* Each owned key of an ended session is cleared or gets another owner.
CleanupEnds ==
    \A s \in Sessions, k \in Keys : (s \in ended /\ owner[k] = s) ~> (owner[k] # s)

\* Each end record is cleared.
RecordsEnd == \A s \in Sessions : (s \in records) ~> (s \notin records)

=============================================================================
