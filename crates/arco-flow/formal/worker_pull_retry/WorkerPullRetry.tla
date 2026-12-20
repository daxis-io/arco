---------------------------- MODULE WorkerPullRetry ----------------------------
(*
Abstract model of the local worker-pull retry state machine in arco-flow.

Scope: one accepted frozen run, one task, one execution permit, two attempts,
and two overlapping invocation slots. Attempt 1 is already claimed and started
when the model begins. The model covers:
  - the attempt-1 retryable failed completion (the callback),
  - the retry wake that dispatches attempt 2 once the persisted deadline passes
    (the advance path),
  - the attempt-2 claim (the claim path),
  - replays of a completion or a wake after lost responses and cold reopens.

Every mutation of the selected authority is one commit of the selected pointer,
modeled as an atomic compare-and-swap on the pointer version `ver`. A slot takes
a snapshot of `ver` when it begins an operation. The CAS succeeds only if `ver`
still equals that snapshot; otherwise the proposal is stale and is discarded
(the real code's PULL_RECHECK loop re-decides from fresh state, which this
model reaches by starting a new operation). A committed CAS can still look like
a failure to its caller, in two ways:
  - lostResp:      the CAS took effect and the caller got the storage error
                   (Fault::After in tests.rs),
  - readbackFail:  the CAS took effect and the readback of the selected pointer
                   failed (Fault::ReadBack in tests.rs),
or nothing took effect and the caller got an error (lostBefore, Fault::Before).
A cold reopen (Reopen) drops a slot's in-flight proposal; authority lives only
in the selected state, so a reopen cannot change it.

Source map (crates/arco-flow/src/orchestration/):
  BeginComplete / ReplayComplete   worker_pull/callbacks.rs  completed()
                                   (completion replay line ~365-374;
                                   first completion line ~415-423)
  CommitOK / CommitLost* / Stale   worker_pull.rs transact() 1192 and
                                   transact_locked() 1281 (publish at 1340,
                                   selected readback at 1340-1347);
                                   compactor/service.rs compact_events_internal
                                   795 (stale/recheck at 862-871, 1488-1489) and
                                   publish_manifest 2325 (valid_before
                                   PULL_RECHECK at 2401, pointer CAS at 2386);
                                   readback function read_worker_pull_manifest
                                   at service.rs:1749
  BeginWake / ReplayWake           worker_pull/advance.rs advance() 17,
                                   prepare_advance() 109, dispatch_due() 211
                                   (RetryWait dispatch and outbox check 222-229);
                                   controllers/anti_entropy.rs due_retry_attempt
                                   ~493 (deadline gate); ReplayWake is the
                                   empty advance (dispatch row already present,
                                   advance.rs:226)
  BeginClaim                       worker_pull.rs prepare_claim() ~857-941 and
                                   eligible() ~943
  Retry deadline (RetryWait entry) compactor/fold.rs ~3003 (set at fold time from
                                   the server event; replay-stable)
  Authority fields                 worker_pull.rs Receipt 221, PullState 307

Abstractions (each one widens behavior, so safety results carry over; liveness
gaps are listed in README.md):
  - The distributed lock is not modeled. Proposals are checked only by the CAS
    snapshot. Real code also fences on the lock token, which can only reject
    more proposals, so the model's interleavings are a superset.
  - Lease deadlines, heartbeats, the start lease, the snapshot-hold fence and
    native Delta publication are out of scope. Their time bounds are assumed
    to be beyond MaxTime.
  - Replays are modeled only within retention (receipts are kept for
    DEDUP_HORIZON, 24h, which is beyond the bounded horizon).
  - The clock is a bounded counter (0..MaxTime). Completions are enabled only
    when their retry deadline falls inside the horizon, so liveness is not
    confounded by deadlines the clock cannot reach.
  - Two invocation slots are modeled. The claim and completion callbacks come
    from one worker session in the real test.
*)
EXTENDS Naturals, Integers

CONSTANTS
    MaxTime,       \* last clock tick; time is 0..MaxTime
    Backoff,       \* retry delay recorded at completion (30s in the real code)
    FaultBudget,   \* injected storage faults in one behavior
    ReopenBudget   \* cold reopens in one behavior

Slots == {1, 2}
NoTime == -1
NoSnap == -1
Ops == {"complete", "wake", "claim"}
Kinds == {"lostResp", "readbackFail"}

VARIABLES
    ver,          \* selected pointer version; bumped by every successful CAS
    auth,         \* selected authority record (see Init)
    now,          \* bounded clock
    faults,       \* injected faults so far
    reopens,      \* cold reopens so far
    pc,           \* [slot -> "idle" | "pending"]
    op,           \* [slot -> operation in flight]
    snap,         \* [slot -> pointer version the in-flight proposal was built on]
    prop,         \* [slot -> proposed authority, or "none"]
    lastReply,    \* [slot -> accepted time last returned for a completion replay]
    uncKinds,     \* committed-but-reported-as-error outcomes, as <<op, kind>>
    staleCnt      \* CAS losses to a moved pointer

vars == <<ver, auth, now, faults, reopens, pc, op, snap, prop, lastReply,
          uncKinds, staleCnt>>

States == {"Running1", "RetryWait", "Dispatched2", "Claimed2"}

\* Placeholder proposal for an idle slot (all fields typed like an authority).
NoProp == [st |-> "none", permit |-> 0,
           retryNB |-> NoTime, done1 |-> FALSE, compAt |-> NoTime,
           out2 |-> FALSE, disAt |-> NoTime,
           claimed2 |-> FALSE, claimAt |-> NoTime,
           nComp |-> 0, nDisp2 |-> 0, nClaim2 |-> 0]

TypeOK ==
    /\ ver \in 1..6
    /\ auth \in [st : States,
                 permit : {0, 1, 2},
                 retryNB : {NoTime} \cup (0..(MaxTime + Backoff)),
                 done1 : BOOLEAN,
                 compAt : {NoTime} \cup (0..MaxTime),
                 out2 : BOOLEAN,
                 disAt : {NoTime} \cup (0..MaxTime),
                 claimed2 : BOOLEAN,
                 claimAt : {NoTime} \cup (0..MaxTime),
                 nComp : 0..2,
                 nDisp2 : 0..2,
                 nClaim2 : 0..2]
    /\ now \in 0..MaxTime
    /\ faults \in 0..FaultBudget
    /\ reopens \in 0..ReopenBudget
    /\ pc \in [Slots -> {"idle", "pending"}]
    /\ op \in [Slots -> Ops \cup {"none"}]
    /\ snap \in [Slots -> {NoSnap} \cup (0..6)]
    /\ \A s \in Slots : prop[s].st \in States \cup {"none"}
    /\ lastReply \in [Slots -> {NoTime} \cup (0..MaxTime)]
    /\ uncKinds \subseteq ({<<o, k>> : o \in Ops, k \in Kinds})
    /\ staleCnt \in 0..12

Init ==
    /\ ver = 1
    /\ auth = [st |-> "Running1", permit |-> 1,
               retryNB |-> NoTime, done1 |-> FALSE, compAt |-> NoTime,
               out2 |-> FALSE, disAt |-> NoTime,
               claimed2 |-> FALSE, claimAt |-> NoTime,
               nComp |-> 0, nDisp2 |-> 0, nClaim2 |-> 0]
    /\ now = 0
    /\ faults = 0
    /\ reopens = 0
    /\ pc = [s \in Slots |-> "idle"]
    /\ op = [s \in Slots |-> "none"]
    /\ snap = [s \in Slots |-> NoSnap]
    /\ prop = [s \in Slots |-> NoProp]
    /\ lastReply = [s \in Slots |-> NoTime]
    /\ uncKinds = {}
    /\ staleCnt = 0

\* Return a slot to idle; its in-flight proposal and snapshot are discarded.
Reset(s) ==
    /\ pc' = [pc EXCEPT ![s] = "idle"]
    /\ op' = [op EXCEPT ![s] = "none"]
    /\ snap' = [snap EXCEPT ![s] = NoSnap]
    /\ prop' = [prop EXCEPT ![s] = NoProp]

\* The authority a commit installs. Each counter is bumped here, when the commit
\* takes effect, from the selected state the commit finds (auth), not from the
\* snapshot the proposal was built on. A proposal built on an older snapshot
\* therefore cannot record the same count as another proposal from that snapshot:
\* two committed attempt-2 dispatches are counted as 1 then 2.
Bump(s) ==
    [prop[s] EXCEPT
        !.nComp   = auth.nComp   + (IF op[s] = "complete" THEN 1 ELSE 0),
        !.nDisp2  = auth.nDisp2  + (IF op[s] = "wake" THEN 1 ELSE 0),
        !.nClaim2 = auth.nClaim2 + (IF op[s] = "claim" THEN 1 ELSE 0)]

\* ---- Begin: a slot builds a proposal from the selected state it sees now ----

\* Attempt 1 fails with a retryable error. The retry deadline is recorded at
\* this commit and is later read by the wake and by the claim gate.
BeginComplete(s) ==
    /\ pc[s] = "idle"
    /\ auth.st = "Running1"
    /\ ~auth.done1
    /\ now + Backoff <= MaxTime          \* retry deadline lies inside the horizon
    /\ pc' = [pc EXCEPT ![s] = "pending"]
    /\ op' = [op EXCEPT ![s] = "complete"]
    /\ snap' = [snap EXCEPT ![s] = ver]
    /\ prop' = [prop EXCEPT ![s] =
                  [auth EXCEPT !.st = "RetryWait", !.permit = 0,
                               !.retryNB = now + Backoff,
                               !.done1 = TRUE, !.compAt = now]]
    /\ UNCHANGED <<ver, auth, now, faults, reopens, lastReply, uncKinds, staleCnt>>

\* Retry wake: dispatch attempt 2 once the persisted deadline has passed.
BeginWake(s) ==
    /\ pc[s] = "idle"
    /\ auth.st = "RetryWait"
    /\ now >= auth.retryNB               \* DEADLINE-GUARD (mutation target)
    /\ pc' = [pc EXCEPT ![s] = "pending"]
    /\ op' = [op EXCEPT ![s] = "wake"]
    /\ snap' = [snap EXCEPT ![s] = ver]
    /\ prop' = [prop EXCEPT ![s] =
                  [auth EXCEPT !.st = "Dispatched2", !.out2 = TRUE,
                               !.disAt = now]]
    /\ UNCHANGED <<ver, auth, now, faults, reopens, lastReply, uncKinds, staleCnt>>

\* Attempt-2 claim: a worker takes the single permit for the dispatched attempt.
BeginClaim(s) ==
    /\ pc[s] = "idle"
    /\ auth.st = "Dispatched2"
    /\ pc' = [pc EXCEPT ![s] = "pending"]
    /\ op' = [op EXCEPT ![s] = "claim"]
    /\ snap' = [snap EXCEPT ![s] = ver]
    /\ prop' = [prop EXCEPT ![s] =
                  [auth EXCEPT !.st = "Claimed2", !.permit = 2,
                               !.claimed2 = TRUE, !.claimAt = now]]
    /\ UNCHANGED <<ver, auth, now, faults, reopens, lastReply, uncKinds, staleCnt>>

\* ---- Replays: answered from the selected state without a CAS ----

\* Identical completion replay within retention returns the stored reply.
ReplayComplete(s) ==
    /\ pc[s] = "idle"
    /\ auth.done1
    /\ lastReply' = [lastReply EXCEPT ![s] = auth.compAt]
    /\ UNCHANGED <<ver, auth, now, faults, reopens, pc, op, snap, prop,
                   uncKinds, staleCnt>>

\* An advance whose dispatch row already exists finds nothing due: no CAS.
ReplayWake(s) ==
    /\ pc[s] = "idle"
    /\ auth.out2
    /\ UNCHANGED vars

\* ---- Commit outcomes of an in-flight proposal ----

\* The pointer moved since the snapshot: the CAS is refused, no state changes.
StaleFail(s) ==
    /\ pc[s] = "pending"
    /\ ver /= snap[s]
    /\ Reset(s)
    /\ staleCnt' = staleCnt + 1
    /\ UNCHANGED <<ver, auth, now, faults, reopens, lastReply, uncKinds>>

\* The CAS succeeds and the caller sees success.
CommitOK(s) ==
    /\ pc[s] = "pending"
    /\ ver = snap[s]
    /\ ver' = ver + 1
    /\ auth' = Bump(s)
    /\ Reset(s)
    /\ UNCHANGED <<now, faults, reopens, lastReply, uncKinds, staleCnt>>

\* The CAS succeeds but the caller sees an error (storage error after commit).
CommitLostResp(s) ==
    /\ pc[s] = "pending"
    /\ ver = snap[s]
    /\ faults < FaultBudget
    /\ ver' = ver + 1
    /\ auth' = Bump(s)
    /\ faults' = faults + 1
    /\ uncKinds' = uncKinds \cup {<<op[s], "lostResp">>}
    /\ Reset(s)
    /\ UNCHANGED <<now, reopens, lastReply, staleCnt>>

\* The CAS succeeds but the readback of the selected pointer fails.
CommitReadbackFail(s) ==
    /\ pc[s] = "pending"
    /\ ver = snap[s]
    /\ faults < FaultBudget
    /\ ver' = ver + 1
    /\ auth' = Bump(s)
    /\ faults' = faults + 1
    /\ uncKinds' = uncKinds \cup {<<op[s], "readbackFail">>}
    /\ Reset(s)
    /\ UNCHANGED <<now, reopens, lastReply, staleCnt>>

\* The response is lost before the CAS: nothing is committed.
CommitLostBefore(s) ==
    /\ pc[s] = "pending"
    /\ faults < FaultBudget
    /\ faults' = faults + 1
    /\ Reset(s)
    /\ UNCHANGED <<ver, auth, now, reopens, lastReply, uncKinds, staleCnt>>

\* Cold reopen: the process dies, dropping its in-flight proposal.
Reopen(s) ==
    /\ pc[s] = "pending"
    /\ reopens < ReopenBudget
    /\ reopens' = reopens + 1
    /\ Reset(s)
    /\ UNCHANGED <<ver, auth, now, faults, lastReply, uncKinds, staleCnt>>

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<ver, auth, faults, reopens, pc, op, snap, prop, lastReply,
                   uncKinds, staleCnt>>

\* Horizon end: the bounded clock has run out and nothing else is enabled.
\* Only enabled at the last tick, so a deadlock anywhere earlier is still reported.
Quiesce ==
    /\ now = MaxTime
    /\ UNCHANGED vars

Settle(s) ==
    StaleFail(s) \/ CommitOK(s) \/ CommitLostResp(s)
        \/ CommitReadbackFail(s) \/ CommitLostBefore(s)

Next ==
    \/ Tick
    \/ Quiesce
    \/ \E s \in Slots :
         \/ BeginComplete(s) \/ BeginWake(s) \/ BeginClaim(s)
         \/ ReplayComplete(s) \/ ReplayWake(s)
         \/ Settle(s)
         \/ Reopen(s)

Spec == Init /\ [][Next]_vars

\* Fairness for liveness only. The clock advances; an enabled wake or claim is
\* eventually invoked; every pending proposal eventually settles; the fault and
\* reopen budgets are finite, so retries eventually run unhindered.
FairSpec ==
    /\ Spec
    /\ WF_vars(Tick)
    /\ WF_vars(\E s \in Slots : BeginWake(s))
    /\ WF_vars(\E s \in Slots : BeginClaim(s))
    /\ \A s \in Slots : WF_vars(Settle(s))

\* ---- Safety invariants ----

\* A permit is held exactly by the attempt that owns the claim.
PermitConsistent ==
    /\ (auth.permit = 1) <=> (auth.st = "Running1")
    /\ (auth.permit = 2) <=> (auth.st = "Claimed2")
    /\ (auth.permit = 0) <=> (auth.st \in {"RetryWait", "Dispatched2"})

StateShape ==
    /\ (auth.st = "Running1") <=> ~auth.done1
    /\ auth.done1 => auth.compAt /= NoTime
    /\ auth.out2 <=> (auth.st \in {"Dispatched2", "Claimed2"})
    /\ auth.claimed2 <=> (auth.st = "Claimed2")

\* No dispatch or claim of attempt 2 is committed before the persisted deadline.
NoEarlyRetry ==
    /\ auth.out2 => (auth.retryNB /= NoTime /\ auth.disAt >= auth.retryNB)
    /\ auth.claimed2 => (auth.retryNB /= NoTime /\ auth.claimAt >= auth.retryNB)

\* At most one logical completion, attempt-2 dispatch and attempt-2 claim.
\* Each count is bumped by a committed event (Bump), so a duplicate committed
\* event makes the count 2 and this invariant fails. The counter range in TypeOK
\* admits 2 so that a duplicate is reported here, not as a type error.
AtMostOnce ==
    /\ auth.nComp <= 1
    /\ auth.nDisp2 <= 1
    /\ auth.nClaim2 <= 1

\* Every completion reply equals the committed completion's accepted time.
ReceiptIdentity ==
    \A s \in Slots :
        lastReply[s] /= NoTime => (auth.done1 /\ lastReply[s] = auth.compAt)

\* ---- Action properties ----

\* The retry deadline is persisted at RetryWait entry and never changes while
\* the task waits.
RetryDeadlinePersistent ==
    /\ [][(auth.st = "RetryWait" /\ auth'.st = "RetryWait")
            => auth'.retryNB = auth.retryNB]_vars
    /\ [][(auth.st /= "RetryWait" /\ auth'.st = "RetryWait")
            => auth'.retryNB /= NoTime]_vars

\* Replays never change the selected authority or the pointer version.
ReplayNoOp ==
    [][(\E s \in Slots : ReplayComplete(s) \/ ReplayWake(s))
            => UNCHANGED <<ver, auth>>]_vars

\* ---- Liveness (checked under FairSpec only) ----

\* A retry wait always leads to attempt-2 dispatch.
EventualDispatch == [](auth.st = "RetryWait" => <>(auth.out2))

\* A dispatched attempt 2 is eventually claimed.
EventualClaim == [](auth.st = "Dispatched2" => <>(auth.claimed2))

\* ---- Reachability witnesses (each is expected to be VIOLATED) ----
\* A violated witness is a counterexample trace showing the target state is
\* reachable. The wording states what is expected to be impossible; a violation
\* is the evidence.

WitnessNoCompetingStale == staleCnt = 0
WitnessNoOverlap ==
    ~(pc[1] = "pending" /\ pc[2] = "pending")
WitnessNoUncertainComplete ==
    ~(<<"complete", "lostResp">> \in uncKinds
        \/ <<"complete", "readbackFail">> \in uncKinds)
WitnessNoUncertainWake ==
    ~(<<"wake", "lostResp">> \in uncKinds
        \/ <<"wake", "readbackFail">> \in uncKinds)
WitnessNoBothUncertain ==
    ~(<<"complete", "lostResp">> \in uncKinds
        /\ <<"wake", "readbackFail">> \in uncKinds)
WitnessNoRetryDue ==
    ~(auth.st = "RetryWait" /\ now >= auth.retryNB)
WitnessNoClaim2 == ~auth.claimed2
WitnessNoReplayAfterUncertain ==
    ~(uncKinds /= {} /\ \E s \in Slots : lastReply[s] /= NoTime)

=============================================================================
