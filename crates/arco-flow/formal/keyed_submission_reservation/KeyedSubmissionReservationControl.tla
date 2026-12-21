---------------------- MODULE KeyedSubmissionReservationControl ----------------------
(*
CONTROL MODULE. Self-contained copy of KeyedSubmissionReservation.tla with one
altered action (Replay resolves against the current deployment). Not the reference.

Bounded model of one keyed worker-pull submission (a normal POST of a run with a
run key) when storage applies the run-key reservation write but the client loses
its acknowledgement. It is a consumer-side contract of the Arco HTTP surface, not
a model of any deployed system.

Scope: one workspace, one run key K, one request body, and the same body on every
retry. The deployment is A (static region dimension admits east) or B (the same
asset with the static region dimension admitting no east). The switch is one-way,
A to B. At most MaxAttempts plan identities are minted, and identity n names both
the plan and the run it creates.

Phases, in the order of the real code (base c303b2c5):
  freeze    persist_plan writes accepted_plans/<plan>.json and returns its digest
            (routes/orchestration.rs 4746). resolve_partition_key rejects east under
            B before any write (3194, called at 4499), so only A freezes.
  reserve   reserve_run_key PUTs run_keys/<sha(K)>.json with DoesNotExist
            (run_key.rs 168, called at routes/orchestration.rs 4771). The PUT can
            fail before it applies (before-write), apply and lose its reply (lost
            ack, reported as 500 by the mapping at 4772), or apply and be
            acknowledged.
  select    publish_accepted_plan (4810, 4213) calls WorkerPull::accept_plan (645),
            which selects the frozen plan by a pointer compare-and-swap. A
            reservation alone selects nothing.
  reply     201 for a created run, 200 for a replayed identity (the replay branch
            at 4549 and reconcile_reserved_plan 4264), 400 for a fresh intent that B
            rejects, and 500 when the reservation reply was lost.

Replay is the same key and body after a cold reopen. A replay resolves against the
committed reservation's frozen proof: the partition branch (routes/orchestration.rs
4466-4500) loads the accepted plan named by the reservation (load_reserved_plan, 4156)
and the reserved manifest it carries, not the current deployment, so it never reads
dep. The fingerprint check and reconcile_reserved_plan (4264) then answer the reply.

Authority. `sel` is the selected plan (0 = none). `ver` is the pointer revision.
`ver` is 1 exactly when `sel` is set. Application authority is the selected bound
proof, not the reservation: a reply that acknowledges a run (201 or 200) is sent only
when that run is selected (AckOnlyWhenSelected).
*)
EXTENDS Naturals

CONSTANTS
    MaxAttempts,   \* plan and run identities minted, 1..MaxAttempts
    MaxReopens     \* cold reopens of the client's process

ASSUME MaxAttempts \in Nat /\ MaxAttempts >= 1 /\ MaxReopens \in Nat

VARIABLES
    dep,        \* current deployment: "A" (east admitted) or "B" (east not admitted); A -> B only
    frozen,     \* SUBSET 1..MaxAttempts: plans whose accepted_plans blob was frozen (A only)
    resv,       \* 0, or the identity of the committed reservation (immutable once set)
    sel,        \* 0, or the identity of the plan selected by the accepted pointer
    ver,        \* pointer revision: 0 before a selection, 1 after the one selection
    reply,      \* last reply seen by the client: "none", "r500", "r201", "r200", "r400"
    replyRun,   \* identity carried by the reply (0 = none)
    nextId,     \* next identity to mint
    reopens,    \* cold reopens so far
    step        \* label of the last action, for trace reading

vars == <<dep, frozen, resv, sel, ver, reply, replyRun, nextId, reopens, step>>

Init ==
    /\ dep = "A"
    /\ frozen = {}
    /\ resv = 0
    /\ sel = 0
    /\ ver = 0
    /\ reply = "none"
    /\ replyRun = 0
    /\ nextId = 1
    /\ reopens = 0
    /\ step = "init"

(* Fresh submissions: allowed only while no reservation for K is committed. *)

\* B admits no east. Nothing is frozen, reserved or selected, and the client gets 400.
FreshRejectedB ==
    /\ resv = 0
    /\ dep = "B"
    /\ reply' = "r400"
    /\ replyRun' = 0
    /\ step' = "freshRejectedB"
    /\ UNCHANGED <<dep, frozen, resv, sel, ver, nextId, reopens>>

\* A freezes the plan, then the reservation PUT does not apply. The client gets 500.
\* No reservation is committed, so the next request resolves the current deployment.
FreshBeforeWriteA ==
    /\ resv = 0
    /\ dep = "A"
    /\ nextId <= MaxAttempts
    /\ frozen' = frozen \cup {nextId}
    /\ reply' = "r500"
    /\ replyRun' = 0
    /\ nextId' = nextId + 1
    /\ step' = "beforeWriteA"
    /\ UNCHANGED <<dep, resv, sel, ver, reopens>>

\* A freezes the plan, the reservation PUT applies, and its reply is lost. The client
\* gets 500 and no identity. The reservation is committed, but nothing is selected.
FreshCommitLostAckA ==
    /\ resv = 0
    /\ dep = "A"
    /\ nextId <= MaxAttempts
    /\ frozen' = frozen \cup {nextId}
    /\ resv' = nextId
    /\ reply' = "r500"
    /\ replyRun' = 0
    /\ nextId' = nextId + 1
    /\ step' = "commitLostAckA"
    /\ UNCHANGED <<dep, sel, ver, reopens>>

\* Reference path: the reservation applies and is acknowledged, the plan is selected,
\* and the client gets 201 with the new identity.
FreshCommitAckedA ==
    /\ resv = 0
    /\ dep = "A"
    /\ nextId <= MaxAttempts
    /\ frozen' = frozen \cup {nextId}
    /\ resv' = nextId
    /\ sel' = nextId
    /\ ver' = 1
    /\ reply' = "r201"
    /\ replyRun' = nextId
    /\ nextId' = nextId + 1
    /\ step' = "commitAckedA"
    /\ UNCHANGED <<dep, reopens>>

(* Environment and retries. *)

\* The current deployment moves from A to B. Stored state is untouched.
SwitchToB ==
    /\ dep = "A"
    /\ dep' = "B"
    /\ step' = "deployB"
    /\ UNCHANGED <<frozen, resv, sel, ver, reply, replyRun, nextId, reopens>>

\* A cold reopen drops the client's reply. Storage is untouched.
Reopen ==
    /\ reopens < MaxReopens
    /\ nextId > 1
    /\ reopens' = reopens + 1
    /\ reply' = "none"
    /\ replyRun' = 0
    /\ step' = "reopen"
    /\ UNCHANGED <<dep, frozen, resv, sel, ver, nextId>>

\* CONTROL (deliberately altered copy, not the reference). Replay resolves against the
\* CURRENT deployment instead of the committed frozen proof. Under B the retry is
\* refused with 400, which is the wrong answer for a committed reservation. The named
\* property CommittedNeverRejected must fail.
ReplayRefA ==
    /\ dep = "A"
    /\ resv # 0
    /\ reply' = "r200"
    /\ replyRun' = resv
    /\ sel' = resv
    /\ ver' = 1
    /\ step' = IF sel = 0 THEN "replaySelect" ELSE "replayStable"
    /\ UNCHANGED <<dep, frozen, resv, nextId, reopens>>

ReplayResolvesAgainstB ==
    /\ dep = "B"
    /\ resv # 0
    /\ reply' = "r400"
    /\ replyRun' = 0
    /\ step' = "replayRejectedB"
    /\ UNCHANGED <<dep, frozen, resv, sel, ver, nextId, reopens>>

Replay == ReplayRefA \/ ReplayResolvesAgainstB

Next ==
    \/ FreshRejectedB
    \/ FreshBeforeWriteA
    \/ FreshCommitLostAckA
    \/ FreshCommitAckedA
    \/ SwitchToB
    \/ Reopen
    \/ Replay

Spec == Init /\ [][Next]_vars

\* Fairness assumption for the liveness run: a retry of a committed reservation is
\* eventually sent and is not refused.
FairSpec == Spec /\ WF_vars(Replay)

(* Invariants. *)

TypeOK ==
    /\ dep \in {"A", "B"}
    /\ frozen \subseteq 1..MaxAttempts
    /\ resv \in 0..MaxAttempts
    /\ sel \in 0..MaxAttempts
    /\ ver \in {0, 1}
    /\ reply \in {"none", "r500", "r201", "r200", "r400"}
    /\ replyRun \in 0..MaxAttempts
    /\ nextId \in 1..(MaxAttempts + 1)
    /\ reopens \in 0..MaxReopens
    /\ step \in {"init", "freshRejectedB", "beforeWriteA", "commitLostAckA",
                 "commitAckedA", "deployB", "reopen", "replaySelect", "replayStable",
                 "replayRejectedB"}

\* Application authority is tied to the selected bound proof. Only the committed
\* reservation's frozen plan can be selected. A reservation alone selects nothing.
SelectionOnlyFromBoundProof ==
    sel # 0 => (sel = resv /\ sel \in frozen)

\* A reply that acknowledges a run (201 or 200) is sent only after that run is selected.
AckOnlyWhenSelected ==
    reply \in {"r201", "r200"} => (sel # 0 /\ replyRun = sel)

\* Every identity the client sees is the committed identity. No fresh identity is
\* reported after a commit.
StableIdentity ==
    replyRun # 0 => replyRun = resv

\* A committed reservation is never answered with a rejection. A replay is not
\* refused because the current deployment is B.
CommittedNeverRejected ==
    resv # 0 => reply # "r400"

\* The pointer revision moves exactly with the selection.
RevisionTracksSelection ==
    ver = IF sel = 0 THEN 0 ELSE 1

(* Action properties. *)

\* The committed reservation's identity is never rebound.
ReservationNeverRebound ==
    [][resv # 0 => resv' = resv]_vars

\* Once selected, the selection never changes, so replays are stable.
SelectionStable ==
    [][sel # 0 => sel' = sel]_vars

\* A fresh rejection under B changes no stored state.
RejectedFreshIsNoOp ==
    [][reply' = "r400" => UNCHANGED <<dep, frozen, resv, sel, ver, nextId>>]_vars

\* Once the deployment is B, no plan is frozen. B never admits east for a new plan.
BNeverFreezes ==
    [][dep = "B" => frozen' = frozen]_vars

(* Liveness, under FairSpec only. A committed reservation is eventually replayed with
   a 200 that carries its identity and has selected the frozen plan. The consequent
   needs the success reply and the selection, so a rejection does not satisfy it. *)
RecoveryUnderHealthyRetry ==
    (resv # 0) ~> (reply = "r200" /\ replyRun = resv /\ sel = resv)

=============================================================================
