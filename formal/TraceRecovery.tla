---------------------------- MODULE TraceRecovery ----------------------------
(***************************************************************************)
(* Trace validation. This module checks whether one run of the code is a   *)
(* behaviour of Recovery.                                                  *)
(*                                                                         *)
(* dst/redwall_dst_trace.erl writes `TraceData` from a simulated run, and  *)
(* describes how the changes of the run are converted into the actions     *)
(* below. `Trace` is a sequence of actions. Each element names an action   *)
(* of Recovery and gives the arguments of the action. This spec has one    *)
(* behaviour, which takes the actions in order. If an action is not        *)
(* enabled when it is the next action of the sequence, the behaviour ends. *)
(* The run is therefore a behaviour of the model exactly when TLC reaches  *)
(* the end of `Trace`. In that case the depth of the search is             *)
(* Len(Trace) + 1. check_trace.sh compares the depth that TLC reports with *)
(* Len(Trace) + 1.                                                         *)
(*                                                                         *)
(* An action also carries `chk`: values that the code has after the        *)
(* action. The variables of the model must equal these values. It is       *)
(* therefore not sufficient that the model permits each action of the      *)
(* code. The code must also reach the same state as the model.             *)
(*                                                                         *)
(* An "Invalid" action is a change for which the derivation found no       *)
(* action. An "Invalid" action is never enabled.                           *)
(***************************************************************************)
EXTENDS Recovery, Sequences, TraceData

VARIABLE i      \* the position in Trace of the next action to take

Step(t) ==
    CASE t.act = "LockCState"  -> LockCState(t.e)
      [] t.act = "LockMember"  -> LockMember(t.e, t.s)
      [] t.act = "EndEpoch"    -> EndEpoch(t.e)
      [] t.act = "Join"        -> Join(t.e, t.s)
      [] t.act = "WriteCState" -> WriteCState(t.e)
      [] t.act = "RecoveryTxn" -> RecoveryTxn(t.e)
      [] t.act = "Accept"      -> Accept(t.e)
      [] t.act = "Assign"      -> Assign(t.e)
      [] t.act = "Persist"     -> Persist(t.e, t.s, t.v)
      [] t.act = "Ack"         -> Ack(t.e, t.v)
      [] t.act = "ReadStart"   -> ReadStart(t.q, t.e)
      [] t.act = "ReadConfirm" -> ReadConfirm(t.q, t.s)
      [] t.act = "ReadSeq"     -> ReadSeq(t.q)
      [] t.act = "ReadDone"    -> ReadDone(t.q)
      [] t.act = "Follow"      -> Follow(t.s, t.e)
      [] t.act = "Tail"        -> Tail(t.s, t.q)
      [] t.act = "Copy"        -> Copy(t.s, t.q)
      [] t.act = "StartAdd"     -> StartAdd(t.e, t.s)
      [] t.act = "SendAdd"      -> SendAdd(t.e)
      [] t.act = "AbortAdd"     -> AbortAdd(t.e)
      [] t.act = "StartRemove"  -> StartRemove(t.e, t.s)
      [] t.act = "WriteMembers" -> WriteMembers(t.e)
      [] t.act = "EndChange"    -> EndChange(t.e)
      [] t.act = "StepDown"     -> StepDown(t.s)
      \* The trace compares the state and has no action of the model.
      [] t.act = "Check"       -> UNCHANGED vars
      [] OTHER                 -> FALSE

\* c = <<variable, a, b, c, value>>. An argument that the variable does not
\* have is 0.
Holds(c) ==
    CASE c[1] = "csCount" -> csCount' = c[5]
      [] c[1] = "csCur"   -> csCur' = c[5]
      [] c[1] = "csEnd"   -> csEnd'[c[2]] = c[5]
      \* The StorageServer c[3] is a member of the epoch c[2] in the
      \* coordinated state, and in the process of the epoch.
      [] c[1] = "csMem"   -> (c[3] \in csMem'[c[2]]) = c[5]
      [] c[1] = "mem"     -> (c[3] \in mem'[c[2]]) = c[5]
      [] c[1] = "rv"      -> rv'[c[2]] = c[5]
      [] c[1] = "first"   -> first'[c[2]] = c[5]
      [] c[1] = "last"    -> last'[c[2]] = c[5]
      [] c[1] = "live"    -> live'[c[2]] = c[5]
      [] c[1] = "pkcv"    -> pkcv'[c[2]] = c[5]
      [] c[1] = "ver"     -> ver'[c[2]] = c[5]
      [] c[1] = "ep"      -> ep'[c[2]] = c[5]
      [] c[1] = "kcv"     -> kcv'[c[2]] = c[5]
      \* The StorageServer c[2] has the LSN c[3].
      [] c[1] = "has"     -> (\E a \in has'[c[2]] : a[2] = c[3]) = c[5]
      [] c[1] = "rSeq"    -> rSeq'[c[2]] = c[5]
      [] c[1] = "rVer"    -> rVer'[c[2]] = c[5]
      [] OTHER            -> FALSE

TraceInit == InitWith(TraceMembers) /\ i = 1

TraceNext ==
    /\ i <= Len(Trace)
    /\ Step(Trace[i])
    /\ \A k \in 1..Len(Trace[i].chk) : Holds(Trace[i].chk[k])
    /\ i' = i + 1

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, i>>

=============================================================================
