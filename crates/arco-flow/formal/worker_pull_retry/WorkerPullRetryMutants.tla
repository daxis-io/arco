---------------------- MODULE WorkerPullRetryMutants ----------------------
(*
Negative controls for WorkerPullRetry. The reference module is not edited. Each
spec below replaces one action of the reference with a deliberately wrong one,
and keeps every other action. Run each spec with the config named in README.md.

  MutReplaySpec  A completion replay returns the same receipt (same accepted
                 time) but advances the pointer version, a revision change.
                 ReplayNoOp must be violated.

  MutWakeSpec    A retry wake dispatches before the persisted deadline, and it
                 also rewrites the selected deadline to the dispatch time.
                 NoEarlyRetry and DeadlineAnchored must be violated.
                 OldNoEarlyRetry, which compares the dispatch time with the
                 selected deadline, holds on this spec. It is blind to the
                 rewrite, which is why the anchor is needed.
*)
EXTENDS WorkerPullRetry

\* ---- Replay mutant ----

\* Same guard and receipt as ReplayComplete, plus a revision change (ver + 1).
MutReplayComplete(s) ==
    /\ pc[s] = "idle"
    /\ auth.done1
    /\ ver < 6                       \* bounds the mutant so its state space is finite
    /\ ver' = ver + 1                \* MUTATION: a replay changes the revision
    /\ lastReply' = [lastReply EXCEPT ![s] = auth.compAt]
    /\ lbl' = <<"rC", s, "complete">>
    /\ UNCHANGED <<auth, anc, now, faults, reopens, pc, op, snap, prop,
                   lastWake, uncKinds, staleCnt>>

MutReplayNext ==
    \/ Tick
    \/ Quiesce
    \/ \E s \in Slots :
         \/ BeginComplete(s) \/ BeginWake(s) \/ BeginClaim(s)
         \/ Settle(s) \/ MutReplayComplete(s) \/ ReplayWake(s) \/ Reopen(s)

MutReplaySpec == Init /\ [][MutReplayNext]_vars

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
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, lastReply, lastWake,
                   uncKinds, staleCnt>>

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
