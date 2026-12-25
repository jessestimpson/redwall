---------------------------- MODULE TraceSession ----------------------------
(***************************************************************************)
(* Trace validation. This module checks whether one run of the code is a   *)
(* behaviour of Session.                                                   *)
(*                                                                         *)
(* dst/redwall_dst_session_trace.erl writes `TraceData' from a simulated   *)
(* run, and describes how the events of the run are converted into the     *)
(* actions below. `Trace' is a sequence of actions. Each element names an  *)
(* action of Session and gives the arguments of the action. This spec has  *)
(* one behaviour, which takes the actions in order. If an action is not    *)
(* enabled when it is the next action of the sequence, the behaviour ends. *)
(* The run is therefore a behaviour of the model exactly when TLC reaches  *)
(* the end of `Trace'. check_trace.sh compares the depth that TLC reports  *)
(* with Len(Trace) + 1.                                                    *)
(*                                                                         *)
(* An action also carries `chk': values that the code has after the        *)
(* action. The variables of the model must equal these values.             *)
(*                                                                         *)
(* An "Invalid" action is an event for which the derivation found no       *)
(* action. An "Invalid" action is never enabled.                           *)
(*                                                                         *)
(* A run has one clock for every node. A "Clock" element sets every clock  *)
(* of the model to the time `v'. The step is `v' minus the earlier time    *)
(* `Tick' steps of Session, each for every worker and every leader.        *)
(***************************************************************************)
EXTENDS Session, Sequences, TraceData

VARIABLES i  \* the position in Trace of the next action to take

\* TraceData has `<<>>' in the place of None.
Opt(x) == IF x = <<>> THEN None ELSE x

Msg(m) == [term |-> m.term, pid |-> m.pid, id |-> Opt(m.id), ls |-> m.ls]

\* A registration, which can ask for the end of a session.
Reg(m) == [term |-> m.term, pid |-> m.pid, id |-> Opt(m.id), ls |-> m.ls, close |-> m.close]

Clock(v) ==
    /\ \A w \in Workers : wclock[w] <= v
    /\ \A t \in Terms : lclock[t] <= v
    /\ wclock' = [w \in Workers |-> v]
    /\ lclock' = [t \in Terms |-> v]
    /\ UNCHANGED <<cstate, dbVars, leaderVars, workerVars, regs, answers, txn, closeds>>

Step(a) ==
    CASE a.act = "Clock"        -> Clock(a.v)
      [] a.act = "Elect"        -> Elect
      [] a.act = "ReadBegin"    -> ReadBegin(a.w)
      [] a.act = "ReadEnd"      -> ReadEnd(a.w, a.t)
      [] a.act = "ReadFail"     -> ReadFail(a.w)
      [] a.act = "Register"     -> Register(a.w)
      [] a.act = "Restart"      -> Restart(a.w)
      [] a.act = "Receive"      -> Receive(a.w, Msg(a.m), a.keep)
      [] a.act = "Close"        -> Close(a.w)
      [] a.act = "ReceiveClosed" -> ReceiveClosed(a.w)
      [] a.act = "Deliver"      -> Deliver(a.t, Reg(a.m), a.keep)
      [] a.act = "Forget"       -> Forget(a.t, a.p)
      [] a.act = "Answer"       -> Answer(a.t, a.p)
      [] a.act = "JobStart"     -> JobStartWith(a.t, a.creates)
      [] a.act = "JobCommit"    -> JobCommit(a.t)
      [] a.act = "JobReturn"    -> JobReturn(a.t)
      [] a.act = "JobLose"      -> JobLose(a.t)
      [] a.act = "ZombieCommit" -> ZombieCommit([term |-> a.t, ends |-> a.ends, creates |-> a.creates])
      [] a.act = "TxnBegin"     -> TxnBegin(TraceClient, a.s)
      [] a.act = "TxnCommit"    -> TxnCommit(TraceClient)
      [] OTHER                  -> FALSE

\* c = [k, a, b, v]: the kind of the check, two arguments and the value.
Holds(c) ==
    CASE c.k = "cstate"     -> cstate' = c.v
      [] c.k = "wread"      -> wread'[c.a].start = c.v
      [] c.k = "wctl"       -> wctl'[c.a] = c.v
      [] c.k = "wsid"       -> wsid'[c.a] = Opt(c.v)
      [] c.k = "wend"       -> wend'[c.a] = c.v
      [] c.k = "reg"        -> Reg(c.v) \in regs'
      [] c.k = "answer"     -> Msg(c.v) \in answers'
      [] c.k = "heard"      -> lsess'[c.a][c.b].heard = c.v
      [] c.k = "jobEnds"    -> ljob'[c.a].ends = c.v
      [] c.k = "jobCreates" -> ljob'[c.a].creates = c.v
      [] c.k = "jobCloses"  -> ljob'[c.a].closes = c.v
      \* The leader has answered the requests of these workers.
      [] c.k = "closed"     -> c.v \subseteq closeds' /\ c.v \cap DOMAIN lreg'[c.a] = {}
      [] c.k = "jobState"   -> ljob'[c.a].state = c.v
      [] c.k = "dbTerm"     -> dbTerm' = c.v
      [] c.k = "dbOpen"     -> dbOpen' = c.v
      [] c.k = "dbKeys"     -> dbKeys' = c.v
      \* The sessions of a leader: a set of <<id, heard, worker>>.
      [] c.k = "sessions"   ->
            /\ ldef'[c.a]
            /\ DOMAIN lsess'[c.a] = {x[1] : x \in c.v}
            /\ \A x \in c.v :
                /\ lsess'[c.a][x[1]].heard = x[2]
                /\ lsess'[c.a][x[1]].pid = Opt(x[3])
                /\ ~lsess'[c.a][x[1]].ending
      [] c.k = "noSessions" -> ~ldef'[c.a]
      [] OTHER              -> FALSE

TraceInit ==
    /\ Init
    /\ i = 1

TraceNext ==
    /\ i <= Len(Trace)
    /\ Step(Trace[i])
    /\ \A k \in 1..Len(Trace[i].chk) : Holds(Trace[i].chk[k])
    /\ i' = i + 1

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, i>>

=============================================================================
