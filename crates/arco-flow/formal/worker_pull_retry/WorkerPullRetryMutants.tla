---------------------- MODULE WorkerPullRetryMutants ----------------------
(*
Negative controls for WorkerPullRetry. The reference module is not edited. Each
spec below replaces one action of the reference with a deliberately wrong one,
and keeps every other action. Run each spec with the config named in README.md.

  MutReplaySpec          A completion replay returns the same accepted time as the
                         real replay, but advances the pointer version (a revision
                         change). ReplayNoOp must be violated.

  MutSuppressCompleteSpec  A completion replay that repeats the slot's previous
                         replay returns no outcome (out = NoOut) and leaves the
                         slot's memory (lastRep) at the earlier correct value. The
                         first replay of a slot is correct. ReplayNoOp must be
                         violated on the repeat.

  MutSuppressWakeSpec    The same suppression for a wake replay (the repeat returns
                         no observed revision). ReplayNoOp must be violated.

  MutWakeSpec            A retry wake dispatches before the persisted deadline, and
                         it also rewrites the selected deadline to the dispatch time.
                         NoEarlyRetry and DeadlineAnchored must be violated.
                         OldNoEarlyRetry, which compares the dispatch time with the
                         selected deadline, holds on this spec. It is blind to the
                         rewrite, which is why the anchor is needed.
*)
EXTENDS WorkerPullRetry

\* ---- Replay mutant: same receipt, changed revision ----

\* Same guard and accepted time as ReplayComplete, plus a revision change.
MutReplayComplete(s) ==
    /\ pc[s] = "idle"
    /\ auth.done1
    /\ ver < 6                       \* bounds the mutant so its state space is finite
    /\ ver' = ver + 1                \* MUTATION: a replay changes the revision
    /\ out' = auth.compAt
    /\ lastRep' = [lastRep EXCEPT ![s] = auth.compAt]
    /\ lbl' = <<"rC", s, "complete">>
    /\ UNCHANGED <<auth, anc, now, faults, reopens, pc, op, snap, prop,
                   uncKinds, staleCnt>>

MutReplayNext ==
    \/ Tick
    \/ Quiesce
    \/ \E s \in Slots :
         \/ BeginComplete(s) \/ BeginWake(s) \/ BeginClaim(s)
         \/ Settle(s) \/ MutReplayComplete(s) \/ ReplayWake(s) \/ Reopen(s)

MutReplaySpec == Init /\ [][MutReplayNext]_vars

\* ---- Reply-suppression mutants: the repeat of a slot's replay drops its reply ----

\* The first replay of the slot is answered. A repeat of the slot's own earlier
\* replay (lastRep[s] already holds the accepted time) returns NoOut, and the
\* slot's memory keeps the earlier correct value.
MutSuppressComplete(s) ==
    /\ pc[s] = "idle"
    /\ auth.done1
    /\ out' = IF lastRep[s] = auth.compAt THEN NoOut      \* MUTATION: repeat returns nothing
                                          ELSE auth.compAt
    /\ lastRep' = [lastRep EXCEPT ![s] =
                     IF lastRep[s] = auth.compAt THEN lastRep[s] ELSE auth.compAt]
    /\ lbl' = <<"rC", s, "complete">>
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, pc, op, snap, prop,
                   uncKinds, staleCnt>>

MutSuppressCompleteNext ==
    \/ Tick
    \/ Quiesce
    \/ \E s \in Slots :
         \/ BeginComplete(s) \/ BeginWake(s) \/ BeginClaim(s)
         \/ Settle(s) \/ MutSuppressComplete(s) \/ ReplayWake(s) \/ Reopen(s)

MutSuppressCompleteSpec == Init /\ [][MutSuppressCompleteNext]_vars

\* The same suppression for wake replays. The repeat returns NoOut instead of the
\* observed selected revision.
MutSuppressWake(s) ==
    /\ pc[s] = "idle"
    /\ auth.out2
    /\ out' = IF lastRep[s] = ver THEN NoOut             \* MUTATION: repeat returns nothing
                                  ELSE ver
    /\ lastRep' = [lastRep EXCEPT ![s] =
                     IF lastRep[s] = ver THEN lastRep[s] ELSE ver]
    /\ lbl' = <<"rW", s, "wake">>
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, pc, op, snap, prop,
                   uncKinds, staleCnt>>

MutSuppressWakeNext ==
    \/ Tick
    \/ Quiesce
    \/ \E s \in Slots :
         \/ BeginComplete(s) \/ BeginWake(s) \/ BeginClaim(s)
         \/ Settle(s) \/ ReplayComplete(s) \/ MutSuppressWake(s) \/ Reopen(s)

MutSuppressWakeSpec == Init /\ [][MutSuppressWakeNext]_vars

\* ---- Early wake mutant ----

\* The deadline guard is removed, and the proposal rewrites retryNB to now.
MutBeginWake(s) ==
    /\ pc[s] = "idle"
    /\ auth.st = "RetryWait"         \* MUTATION: no `now >= auth.retryNB` guard
    /\ pc' = [pc EXCEPT ![s] = "proposed"]
    /\ op' = [op EXCEPT ![s] = "wake"]
    /\ snap' = [snap EXCEPT ![s] = ver]
    /\ prop' = [prop EXCEPT ![s] =
                  [auth EXCEPT !.st = "Dispatched2", !.out2 = TRUE,
                               !.disAt = now,
                               !.retryNB = now]]     \* MUTATION: rewrites the selected deadline
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, lastRep, uncKinds,
                   staleCnt>>

MutWakeNext ==
    \/ Tick
    \/ Quiesce
    \/ \E s \in Slots :
         \/ BeginComplete(s) \/ MutBeginWake(s) \/ BeginClaim(s)
         \/ Settle(s) \/ ReplayComplete(s) \/ ReplayWake(s) \/ Reopen(s)

MutWakeSpec == Init /\ [][MutWakeNext]_vars

\* Blind control: the early-retry check against the selected deadline instead of
\* the anchor. It holds on MutWakeSpec, because the rewrite makes retryNB = disAt.
OldNoEarlyRetry ==
    /\ auth.out2 => auth.disAt >= auth.retryNB
    /\ auth.claimed2 => auth.claimAt >= auth.retryNB

=============================================================================
