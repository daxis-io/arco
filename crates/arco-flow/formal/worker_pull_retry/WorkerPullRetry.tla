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
  - replays of a completion or a wake, and cold reopens.

Commit phases (one invocation, one slot), in the order of the real code:
  proposed   the proposal is built from the selected state; its snapshot is the
             pointer version seen then. (transact_locked decide, under the lock)
  written    the immutable candidate manifest is durable at a new path. The
             pointer has NOT moved, so the candidate grants nothing.
             (publish_snapshot_pointer_transaction, put_raw DoesNotExist)
  selected   the pointer compare-and-swap took effect; the new authority is the
             selected state. (pointer put, MatchesVersion on the snapshot)
  readback   the caller reads the selected pointer back and answers. A cold
             reopen can happen between `selected` and the answer.
The pointer CAS is an atomic compare-and-swap on the pointer version `ver`. A
proposal is refused (Stale) when `ver` moved since its snapshot; the real
code's PULL_RECHECK loop re-decides from fresh state, which this model reaches
by starting a new operation. A committed CAS can still look like a failure to
its caller, in two ways:
  - lostResp:      the CAS took effect and the caller got the storage error
                   (Fault::After in tests.rs), so no readback happens,
  - readbackFail:  the CAS took effect and the readback of the selected pointer
                   failed (Fault::ReadBack in tests.rs),
or nothing took effect and the caller got an error (lostBefore, Fault::Before,
at the candidate write or at the pointer CAS).

Authority fields. `auth` is the selected authority. `anc` is the retry deadline
ANCHOR: it is written only by a selected completion (CAS of a complete
proposal), and no wake or claim proposal can change it. `auth.retryNB` is the
persisted deadline the wake reads; the DeadlineAnchored invariant requires it to
equal `anc` while the task waits and while attempt 2 is dispatched or claimed.
Two observed times, `auth.disAt` and `auth.claimAt`, are compared to `anc` by
NoEarlyRetry, so a wake that rewrites `auth.retryNB` is still compared against
the independent anchor.

Replay outcomes. A replay is identified by the label `lbl` that its own step sets,
not by the effect clauses it performs. Every other step sets `lbl' = NoLbl`.
Each step also sets `out`, the outcome that the current invocation returns:
  - a completion replay returns the stored completion's accepted time,
    `auth.compAt` (Completion.accepted_at in worker_pull.rs; the stored `digest`
    and `state` are constants of this model),
  - a wake replay returns the successful no-advance reply of advance(): the
    early return at advance.rs 34-42 with advanced = 0 and observed_revision =
    the selected manifest's revision, which is `ver` here. It is not a dispatch
    time.
  - every other step returns NoOut.
`out` is an independent variable, so a replay that returns nothing (or a wrong
value) is visible in ReplayNoOp, even when the slot's earlier replay returned the
right value. `lastRep[s]` is the slot's memory of the reply its last replay
returned. The reference model never reads it to decide an outcome. The
suppression control reads it to decide its mutation.

Selected authority and revision. `ver` changes exactly when `auth` changes:
every committed CAS changes both (SelectionByCASOnly, a biconditional). Replays,
reopens, and the other steps change neither.

Source map (crates/arco-flow/src/orchestration/, line numbers at 6ebdf873):
  Proposed   BeginComplete / ReplayComplete   worker_pull/callbacks.rs
                                   completed() 333; replay returns the stored
                                   Completion (Decision::unchanged) 365-374;
                                   first completion deadline cap 399, release 415,
                                   Decision::changed with valid_before 423
             BeginWake / ReplayWake  worker_pull/advance.rs advance() 17 (not-due
                                   early return 34-42 builds AdvanceReply with
                                   advanced 0 and the selected revision, no
                                   transact); prepare_advance() 109; dispatch_due()
                                   211 (RetryWait outbox check 222-228: an existing
                                   dispatch row returns None, so the replay advances
                                   nothing); controllers/anti_entropy.rs
                                   due_retry_attempt() 493 (deadline gate 501-502)
             BeginClaim              worker_pull.rs prepare_claim() 853, eligible() 939
  Written    worker_pull.rs transact() 1188 (PULL_RECHECK retry loop 1220-1223);
             transact_locked() 1277 (decide 1299); compact_worker_pull() call
             1327-1334; publish_manifest() compactor/service.rs 2318; candidate
             put and pointer CAS in arco-core/src/publish.rs
             publish_snapshot_pointer_transaction() 469 (candidate put_raw 484;
             pre-pointer hook 499, which carries the valid_before recheck at
             service.rs 2388-2403; pointer put_raw MatchesVersion 505-506)
  Selected   the same pointer put as Written (Visible durability; see README)
  Readback   compactor/service.rs read_worker_pull_manifest() 1742, called from
             transact_locked at worker_pull.rs 1335-1341; receipt check 1342-1357
  Retry deadline (anc, auth.retryNB)  compactor/fold.rs ~3003 (set at fold time
             from the server event id; replay-stable)
  Advance reply                    worker_pull.rs AdvanceReply 192 (observed_revision,
             advanced, immediate_work, next_deadline)
  Authority fields                 worker_pull.rs Receipt, PullState

Abstractions (each one widens behavior, so safety results carry over; liveness
gaps are listed in README.md):
  - The distributed lock is not modeled. Proposals are checked only by the CAS
    snapshot. Real code also fences on the lock token, which can only reject
    more proposals, so the model's interleavings are a superset.
  - Lease deadlines, heartbeats, the start lease, the snapshot-hold fence, the
    valid_before recheck (other than as a PULL_RECHECK retry, modeled by a fresh
    Begin) and native Delta publication are out of scope. Their time bounds are
    assumed to be beyond MaxTime.
  - Replays are modeled only within retention (receipts are kept for
    DEDUP_HORIZON, 24h, which is beyond the bounded horizon).
  - The clock is a bounded counter (0..MaxTime). Completions are enabled only
    when their retry deadline falls inside the horizon, so liveness is not
    confounded by deadlines the clock cannot reach.
  - Two invocation slots are modeled. The claim and completion callbacks come
    from one worker session in the real test.
  - The model always has a persisted deadline in RetryWait. The legacy
    missing-deadline bootstrap in due_retry_attempt (anti_entropy.rs 497-500) is
    out of scope.
  - Visible durability only. The Persisted mode (PersistedNotVisible on a lost
    CAS) is not modeled. Production compaction defaults to Visible
    (service.rs 396).
  - An orphaned candidate (written but never selected) is not a state
    variable. It is equivalent to the idle slot, because nothing reads an
    unselected candidate.
  - The legacy-mirror write after the CAS (arco-core publish.rs 513-514) is not
    modeled.
  - Reply payloads are scalars: the accepted time for a completion, the observed
    revision for a wake. The stored Completion's digest and state, and the
    AdvanceReply's advanced count, immediate_work and next_deadline, are fixed
    constants or not modeled (advanced = 0 and immediate_work = false on a replay).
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
NoOut == -2
Ops == {"complete", "wake", "claim"}
Kinds == {"lostResp", "readbackFail"}
Phases == {"idle", "proposed", "written", "selected"}
\* Step labels are all 3-tuples <<kind, slot, op>>, so the label set is homogeneous
\* (TLC cannot compare a string with a tuple in set membership). NoLbl means "not a
\* replay or a reopen". Every other step sets lbl' = NoLbl.
NoLbl == <<"none", 0, "none">>
Lbl == {NoLbl}
       \cup {<<"rC", s, "complete">> : s \in Slots}
       \cup {<<"rW", s, "wake">> : s \in Slots}
       \cup {<<"reopenSel", s, o>> : s \in Slots, o \in Ops}
\* Reply values are all integers: the accepted time (completion) or the observed
\* revision (wake). NoOut means the step returned no replay outcome.
Outcome == {NoOut} \cup (0..6)

VARIABLES
    ver,          \* selected pointer version; bumped by every successful CAS
    auth,         \* selected authority record (see Init)
    anc,          \* retry deadline anchor: set only by a selected completion
    now,          \* bounded clock
    faults,       \* injected faults so far
    reopens,      \* cold reopens so far
    pc,           \* [slot -> Phases]
    op,           \* [slot -> operation in flight]
    snap,         \* [slot -> pointer version the in-flight proposal was built on]
    prop,         \* [slot -> proposed authority, or "none"]
    out,          \* outcome returned by the current step (NoOut if none)
    lastRep,      \* [slot -> outcome its last replay returned]
    uncKinds,     \* committed-but-reported-as-error outcomes, as <<op, kind>>
    staleCnt,     \* CAS losses to a moved pointer
    lbl           \* label of the last step, if it was a replay or a wake-reopen

vars == <<ver, auth, anc, now, faults, reopens, pc, op, snap, prop,
          out, lastRep, uncKinds, staleCnt, lbl>>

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
    /\ anc \in {NoTime} \cup (0..MaxTime)
    /\ now \in 0..MaxTime
    /\ faults \in 0..FaultBudget
    /\ reopens \in 0..ReopenBudget
    /\ pc \in [Slots -> Phases]
    /\ op \in [Slots -> Ops \cup {"none"}]
    /\ snap \in [Slots -> {NoSnap} \cup (0..6)]
    /\ \A s \in Slots : prop[s].st \in States \cup {"none"}
    /\ out \in Outcome
    /\ lastRep \in [Slots -> Outcome]
    /\ uncKinds \subseteq ({<<o, k>> : o \in Ops, k \in Kinds})
    /\ staleCnt \in 0..12
    /\ lbl \in Lbl

Init ==
    /\ ver = 1
    /\ auth = [st |-> "Running1", permit |-> 1,
               retryNB |-> NoTime, done1 |-> FALSE, compAt |-> NoTime,
               out2 |-> FALSE, disAt |-> NoTime,
               claimed2 |-> FALSE, claimAt |-> NoTime,
               nComp |-> 0, nDisp2 |-> 0, nClaim2 |-> 0]
    /\ anc = NoTime
    /\ now = 0
    /\ faults = 0
    /\ reopens = 0
    /\ pc = [s \in Slots |-> "idle"]
    /\ op = [s \in Slots |-> "none"]
    /\ snap = [s \in Slots |-> NoSnap]
    /\ prop = [s \in Slots |-> NoProp]
    /\ out = NoOut
    /\ lastRep = [s \in Slots |-> NoOut]
    /\ uncKinds = {}
    /\ staleCnt = 0
    /\ lbl = NoLbl

\* Return a slot to idle; its in-flight proposal and snapshot are discarded.
Reset(s) ==
    /\ pc' = [pc EXCEPT ![s] = "idle"]
    /\ op' = [op EXCEPT ![s] = "none"]
    /\ snap' = [snap EXCEPT ![s] = NoSnap]
    /\ prop' = [prop EXCEPT ![s] = NoProp]

\* The authority a commit installs. Each counter is bumped here, when the commit
\* takes effect (the CAS), from the selected state the commit finds (auth), not
\* from the snapshot the proposal was built on. A proposal built on an older
\* snapshot therefore cannot record the same count as another proposal from that
\* snapshot: two committed attempt-2 dispatches are counted as 1 then 2.
Bump(s) ==
    [prop[s] EXCEPT
        !.nComp   = auth.nComp   + (IF op[s] = "complete" THEN 1 ELSE 0),
        !.nDisp2  = auth.nDisp2  + (IF op[s] = "wake" THEN 1 ELSE 0),
        !.nClaim2 = auth.nClaim2 + (IF op[s] = "claim" THEN 1 ELSE 0)]

\* ---- Proposed: a slot builds a proposal from the selected state it sees now ----

\* Attempt 1 fails with a retryable error. The proposal carries the retry
\* deadline; it becomes the selected deadline and the anchor only at CAS.
BeginComplete(s) ==
    /\ pc[s] = "idle"
    /\ auth.st = "Running1"
    /\ ~auth.done1
    /\ now + Backoff <= MaxTime          \* retry deadline lies inside the horizon
    /\ pc' = [pc EXCEPT ![s] = "proposed"]
    /\ op' = [op EXCEPT ![s] = "complete"]
    /\ snap' = [snap EXCEPT ![s] = ver]
    /\ prop' = [prop EXCEPT ![s] =
                  [auth EXCEPT !.st = "RetryWait", !.permit = 0,
                               !.retryNB = now + Backoff,
                               !.done1 = TRUE, !.compAt = now]]
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, lastRep, uncKinds,
                   staleCnt>>

\* Retry wake: dispatch attempt 2 once the persisted deadline has passed.
\* The proposal copies the selected deadline; it does not set the anchor.
BeginWake(s) ==
    /\ pc[s] = "idle"
    /\ auth.st = "RetryWait"
    /\ now >= auth.retryNB               \* DEADLINE-GUARD (mutation target)
    /\ pc' = [pc EXCEPT ![s] = "proposed"]
    /\ op' = [op EXCEPT ![s] = "wake"]
    /\ snap' = [snap EXCEPT ![s] = ver]
    /\ prop' = [prop EXCEPT ![s] =
                  [auth EXCEPT !.st = "Dispatched2", !.out2 = TRUE,
                               !.disAt = now]]
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, lastRep, uncKinds,
                   staleCnt>>

\* Attempt-2 claim: a worker takes the single permit for the dispatched attempt.
BeginClaim(s) ==
    /\ pc[s] = "idle"
    /\ auth.st = "Dispatched2"
    /\ pc' = [pc EXCEPT ![s] = "proposed"]
    /\ op' = [op EXCEPT ![s] = "claim"]
    /\ snap' = [snap EXCEPT ![s] = ver]
    /\ prop' = [prop EXCEPT ![s] =
                  [auth EXCEPT !.st = "Claimed2", !.permit = 2,
                               !.claimed2 = TRUE, !.claimAt = now]]
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, lastRep, uncKinds,
                   staleCnt>>

\* ---- Written: the immutable candidate is durable; the pointer has not moved ----

\* Candidate written (put_raw DoesNotExist). Grants nothing: see
\* CandidateGrantsNothing.
WriteOK(s) ==
    /\ pc[s] = "proposed"
    /\ pc' = [pc EXCEPT ![s] = "written"]
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, op, snap, prop,
                   lastRep, uncKinds, staleCnt>>

\* The candidate write fails: nothing is written and nothing is selected.
WriteLostBefore(s) ==
    /\ pc[s] = "proposed"
    /\ faults < FaultBudget
    /\ faults' = faults + 1
    /\ Reset(s)
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, reopens, lastRep, uncKinds, staleCnt>>

\* The pointer moved since the snapshot: the CAS is refused, no state changes.
Stale(s) ==
    /\ pc[s] = "written"
    /\ ver /= snap[s]
    /\ Reset(s)
    /\ staleCnt' = staleCnt + 1
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, lastRep, uncKinds>>

\* ---- Selected: the pointer CAS took effect ----

\* The CAS succeeds. The caller's readback is the next step.
CasOK(s) ==
    /\ pc[s] = "written"
    /\ ver = snap[s]
    /\ ver' = ver + 1
    /\ auth' = Bump(s)
    /\ anc' = IF op[s] = "complete" THEN prop[s].retryNB ELSE anc
    /\ pc' = [pc EXCEPT ![s] = "selected"]
    /\ snap' = [snap EXCEPT ![s] = NoSnap]
    /\ prop' = [prop EXCEPT ![s] = NoProp]
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<now, faults, reopens, op, lastRep, uncKinds, staleCnt>>

\* The CAS succeeds but the caller sees an error at the pointer response
\* (lostResp). No readback is attempted.
CasLostResp(s) ==
    /\ pc[s] = "written"
    /\ ver = snap[s]
    /\ faults < FaultBudget
    /\ ver' = ver + 1
    /\ auth' = Bump(s)
    /\ anc' = IF op[s] = "complete" THEN prop[s].retryNB ELSE anc
    /\ faults' = faults + 1
    /\ uncKinds' = uncKinds \cup {<<op[s], "lostResp">>}
    /\ Reset(s)
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<now, reopens, lastRep, staleCnt>>

\* The response is lost before the CAS: nothing is committed.
CasLostBefore(s) ==
    /\ pc[s] = "written"
    /\ faults < FaultBudget
    /\ faults' = faults + 1
    /\ Reset(s)
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, reopens, lastRep, uncKinds, staleCnt>>

\* ---- Readback: the caller reads the selected pointer and answers ----

\* Readback of the selected pointer succeeds; the caller gets the answer.
ReadOK(s) ==
    /\ pc[s] = "selected"
    /\ Reset(s)
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, lastRep, uncKinds,
                   staleCnt>>

\* The CAS took effect but the readback of the selected pointer fails
\* (readbackFail).
ReadFail(s) ==
    /\ pc[s] = "selected"
    /\ faults < FaultBudget
    /\ faults' = faults + 1
    /\ uncKinds' = uncKinds \cup {<<op[s], "readbackFail">>}
    /\ Reset(s)
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, now, reopens, lastRep, staleCnt>>

\* Cold reopen: the process dies, dropping its in-flight step. The label
\* records a reopen after a wake was selected and before its answer.
Reopen(s) ==
    /\ pc[s] /= "idle"
    /\ reopens < ReopenBudget
    /\ reopens' = reopens + 1
    /\ lbl' = IF pc[s] = "selected" THEN <<"reopenSel", s, op[s]>> ELSE NoLbl
    /\ out' = NoOut
    /\ Reset(s)
    /\ UNCHANGED <<ver, auth, anc, now, faults, lastRep, uncKinds, staleCnt>>

\* ---- Replays: answered from the selected state without a CAS ----

\* Identical completion replay within retention returns the stored accepted time.
ReplayComplete(s) ==
    /\ pc[s] = "idle"
    /\ auth.done1
    /\ out' = auth.compAt
    /\ lastRep' = [lastRep EXCEPT ![s] = auth.compAt]
    /\ lbl' = <<"rC", s, "complete">>
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, pc, op, snap, prop,
                   uncKinds, staleCnt>>

\* An advance whose dispatch row already exists finds nothing due. It returns the
\* successful no-advance reply: advanced = 0 and the observed selected revision
\* (advance.rs 34-42 with the dispatch row present, advance.rs 222-228). No CAS.
ReplayWake(s) ==
    /\ pc[s] = "idle"
    /\ auth.out2
    /\ out' = ver
    /\ lastRep' = [lastRep EXCEPT ![s] = ver]
    /\ lbl' = <<"rW", s, "wake">>
    /\ UNCHANGED <<ver, auth, anc, now, faults, reopens, pc, op, snap, prop,
                   uncKinds, staleCnt>>

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ lbl' = NoLbl
    /\ out' = NoOut
    /\ UNCHANGED <<ver, auth, anc, faults, reopens, pc, op, snap, prop,
                   lastRep, uncKinds, staleCnt>>

\* Horizon end: the bounded clock has run out and nothing else is enabled.
\* Only enabled at the last tick, so a deadlock anywhere earlier is still reported.
Quiesce ==
    /\ now = MaxTime
    /\ UNCHANGED vars

\* Every step that moves an in-flight proposal forward (fairness target).
Settle(s) ==
    WriteOK(s) \/ WriteLostBefore(s) \/ Stale(s)
        \/ CasOK(s) \/ CasLostResp(s) \/ CasLostBefore(s)
        \/ ReadOK(s) \/ ReadFail(s)

Next ==
    \/ Tick
    \/ Quiesce
    \/ \E s \in Slots :
         \/ BeginComplete(s) \/ BeginWake(s) \/ BeginClaim(s)
         \/ Settle(s)
         \/ ReplayComplete(s) \/ ReplayWake(s)
         \/ Reopen(s)

Spec == Init /\ [][Next]_vars

\* Fairness for liveness only. The clock advances; an enabled wake or claim is
\* eventually invoked; every in-flight proposal eventually moves forward; the
\* fault and reopen budgets are finite, so retries eventually run unhindered.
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

\* The persisted deadline is anchored from the selected completion, and it is
\* preserved through the wake and the claim. Both observed times are compared to
\* the anchor, so a wake that rewrites auth.retryNB cannot hide an early dispatch.
DeadlineAnchored ==
    /\ auth.done1 => anc = auth.compAt + Backoff
    /\ auth.st \in {"RetryWait", "Dispatched2", "Claimed2"} => auth.retryNB = anc

\* No dispatch or claim of attempt 2 is committed before the anchored deadline.
NoEarlyRetry ==
    /\ auth.out2 => (anc /= NoTime /\ auth.disAt >= anc)
    /\ auth.claimed2 => (anc /= NoTime /\ auth.claimAt >= anc)

\* At most one logical completion, attempt-2 dispatch and attempt-2 claim.
\* Each count is bumped by a committed event (Bump), so a duplicate committed
\* event makes the count 2 and this invariant fails. The counter range in TypeOK
\* admits 2 so that a duplicate is reported here, not as a type error.
AtMostOnce ==
    /\ auth.nComp <= 1
    /\ auth.nDisp2 <= 1
    /\ auth.nClaim2 <= 1

\* A completion replay's outcome is the committed completion's accepted time.
ReceiptIdentity ==
    \A s \in Slots :
        lbl = <<"rC", s, "complete">> => (auth.done1 /\ out = auth.compAt)

\* A wake replay's outcome is the successful no-advance reply: the selected
\* revision, with a dispatch already committed.
WakeReceiptIdentity ==
    \A s \in Slots :
        lbl = <<"rW", s, "wake">> => (auth.out2 /\ out = ver)

\* ---- Action properties ----

\* The retry deadline is persisted at RetryWait entry and never changes while
\* the task waits.
RetryDeadlinePersistent ==
    /\ [][(auth.st = "RetryWait" /\ auth'.st = "RetryWait")
            => auth'.retryNB = auth.retryNB]_vars
    /\ [][(auth.st /= "RetryWait" /\ auth'.st = "RetryWait")
            => auth'.retryNB /= NoTime]_vars

\* A replay (identified by its label) keeps the pointer version, the selected
\* authority (receipt, permit, and every counter) and the deadline anchor, and it
\* returns its outcome in this invocation: the accepted time for a completion,
\* the selected revision for a wake. The outcome is checked on every replay step,
\* including a repeat of the same replay in the same slot.
ReplayNoOp ==
    [][\A s \in Slots :
        /\ (lbl' = <<"rC", s, "complete">>) =>
              /\ ver' = ver
              /\ auth' = auth
              /\ anc' = anc
              /\ out' = auth.compAt
        /\ (lbl' = <<"rW", s, "wake">>) =>
              /\ ver' = ver
              /\ auth' = auth
              /\ anc' = anc
              /\ out' = ver
    ]_vars

\* The pointer version moves exactly when the selected authority changes, and
\* then by one. Every committed CAS changes auth (its state or counters always
\* differ from the state it replaces), so the two directions coincide with the
\* CAS steps. No other step moves either.
SelectionByCASOnly == [][(auth' /= auth) <=> (ver' = ver + 1)]_vars

\* A candidate write grants nothing: it neither moves the pointer nor changes
\* the selected authority. The step is identified by its phase change.
CandidateGrantsNothing ==
    [][\A s \in Slots :
        (pc[s] = "proposed" /\ pc'[s] = "written") =>
            (ver' = ver /\ auth' = auth)]_vars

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
    ~(pc[1] /= "idle" /\ pc[2] /= "idle")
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
\* A completion replay answered after an uncertain commit.
WitnessNoReplayAfterUncertain ==
    ~(uncKinds /= {} /\ \E s \in Slots : lbl = <<"rC", s, "complete">>)
\* A wake candidate is written (immutable) but not selected: the pointer still
\* names RetryWait, so the candidate carries no dispatch authority.
WitnessNoWakeCandidateWritten ==
    ~(\E s \in Slots : pc[s] = "written" /\ op[s] = "wake" /\ auth.st = "RetryWait")
\* A wake replay is answered from the selected state. Its label makes it visible.
WitnessNoWakeReplay == ~(\E s \in Slots : lbl = <<"rW", s, "wake">>)
\* A cold reopen after a wake was selected and before its answer.
WitnessNoWakeReopenedBeforeAnswer ==
    ~(\E s \in Slots : lbl = <<"reopenSel", s, "wake">>)
\* Recovery after a reopen of a selected wake: the same slot's next step is a wake
\* replay, answered from the selected state (no CAS). This is a step pair, so it
\* is an action property. It is expected to be VIOLATED (exit 13); the trace shows
\* Reopen then ReplayWake, with nDisp2 still 1 (AtMostOnce holds on the same graph).
WitnessNoWakeRecoveryAfterSelectedReopen ==
    [][~(\E s \in Slots :
            lbl = <<"reopenSel", s, "wake">> /\ lbl' = <<"rW", s, "wake">>)]_vars
\* Consecutive same-slot replay without additional selection. A completion replay
\* leaves the slot idle with the task done, so the same slot's next replay is enabled
\* in the state the first replay reached, and no selection can run in between (a
\* selection would change lbl). The repeat returns the same outcome and leaves the
\* state unchanged (ReplayNoOp holds on it), so this state predicate is the evidence
\* that the repeat is reachable. The suppression control shows the repeat is checked.
\* Expected to be VIOLATED (exit 12).
WitnessNoConsecutiveSameSlotCompletionReplay ==
    ~(\E s \in Slots :
        lbl = <<"rC", s, "complete">> /\ pc[s] = "idle" /\ auth.done1)
\* The same for wake replays: an advance after a wake replay, with the dispatch
\* committed and the slot idle, can replay the wake again.
WitnessNoConsecutiveSameSlotWakeReplay ==
    ~(\E s \in Slots :
        lbl = <<"rW", s, "wake">> /\ pc[s] = "idle" /\ auth.out2)

=============================================================================
