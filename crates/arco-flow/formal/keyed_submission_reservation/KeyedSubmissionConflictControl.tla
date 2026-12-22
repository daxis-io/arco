---------------------- MODULE KeyedSubmissionConflictControl ----------------------
(*
Companion to KeyedSubmissionReservation. It models the loser race of two keyed
submissions that share one run key and one deployment but carry different bodies, so
their request fingerprints differ. It is a consumer-side contract of the Arco HTTP
surface, not a model of any deployed system.

Requests. Request 1 is A and request 2 is B. Their fingerprints are the two allowed
values in FP. A mismatch is the only outcome between distinct requests, because a
request matches a reservation only when both carry the same fingerprint.

Phases of one attempt, in the order of the real code (base e4dbb343):
  preflight  get_reservation reads the run key before any write (routes/orchestration.rs
             4466-4500). The read is separate from the write, so a request can see no
             reservation, be delayed past another request's commit, and still proceed.
  freeze     persist_plan writes accepted_plans/<plan>.json and returns its digest
             (routes/orchestration.rs 4746). A frozen plan is only a speculative blob
             until a selection binds it. Frozen plans are not selected.
  write      reserve_run_key PUTs the run-key reservation with DoesNotExist
             (crates/arco-flow/src/orchestration/run_key.rs 168, called at 4771). The
             write wins when no reservation exists. Otherwise it fails its precondition,
             reads the existing reservation, and compares fingerprints.
  select     publish_accepted_plan (4810, 4213) calls WorkerPull::accept_plan, which
             selects the frozen plan by a pointer write. SelectFails is the pointer write
             refused before it applies. The client gets 503 (pilot_acceptance_error).
  replay     a preflight that saw a committed reservation goes to the replay branch
             (4466-4500 and the top-of-handler check at 4517-4550). A matching
             fingerprint reconciles the bound plan and returns 200. A mismatching one
             returns 409 RUN_KEY_FINGERPRINT_MISMATCH (run_key_conflict_error, 3661).

Authority. resv is the committed reservation identity (0 = none, immutable once set).
sel is the selected plan (0 = none). ver is the pointer revision, and it is 1 exactly
when sel is set. A success reply (201 or 200) names a run only when that run is the
committed binding and is selected. A 409 changes no reservation, pointer or selection.
*)
EXTENDS Naturals

CONSTANTS
    MaxTries      \* attempts the client may send for one request (2 in the standard configs)

ASSUME MaxTries \in Nat /\ MaxTries >= 1

Reqs == {1, 2}                                        \* 1 = request A, 2 = request B
FP == [r \in Reqs |-> IF r = 1 THEN "fpA" ELSE "fpB"] \* the two allowed fingerprints

Phases == {"idle", "fresh", "seen", "frozen", "won", "done"}
Replies == {"none", "r201", "r200", "r409", "r503"}
Marks == {"parkedLoser", "selectFailed", "writeLostUnselected"}
Steps == {"init", "preflight", "freeze", "writeWon", "writeMismatch", "selectOK",
          "selectFailed", "replaySelect", "replayStable", "replayMismatch", "resend"}

VARIABLES
    resv,    \* 0, or the identity of the committed reservation (immutable once set)
    sel,     \* 0, or the identity of the plan selected by the pointer
    ver,     \* pointer revision: 0 before the one selection, 1 after
    frozen,  \* SUBSET Reqs: plans whose accepted_plans blob was frozen
    ph,      \* [Reqs -> Phases]: where each request is in its current attempt
    seen,    \* [Reqs -> 0..2]: the reservation its preflight read (0 = none)
    rep,     \* [Reqs -> Replies]: the reply the client last saw for each request
    tries,   \* [Reqs -> 0..MaxTries]: preflights sent for each request
    marks,   \* ghost: SUBSET Marks, which schedule events have happened
    step     \* label of the last action, for trace reading

vars == <<resv, sel, ver, frozen, ph, seen, rep, tries, marks, step>>

Init ==
    /\ resv = 0
    /\ sel = 0
    /\ ver = 0
    /\ frozen = {}
    /\ ph = [r \in Reqs |-> "idle"]
    /\ seen = [r \in Reqs |-> 0]
    /\ rep = [r \in Reqs |-> "none"]
    /\ tries = [r \in Reqs |-> 0]
    /\ marks = {}
    /\ step = "init"

\* Two requests match only when they carry the same fingerprint, which for distinct
\* requests happens only for the reservation's own request.
Matches(s, r) == s # 0 /\ FP[s] = FP[r]

\* The preflight read. It sees the reservation as it stands now and nothing else.
Preflight(r) ==
    /\ ph[r] = "idle"
    /\ tries[r] < MaxTries
    /\ ph' = [ph EXCEPT ![r] = IF resv = 0 THEN "fresh" ELSE "seen"]
    /\ seen' = [seen EXCEPT ![r] = resv]
    /\ tries' = [tries EXCEPT ![r] = tries[r] + 1]
    /\ step' = "preflight"
    /\ UNCHANGED <<resv, sel, ver, frozen, rep, marks>>

\* Freeze the plan on the fresh path. This is speculative until selected.
Freeze(r) ==
    /\ ph[r] = "fresh"
    /\ frozen' = frozen \cup {r}
    /\ ph' = [ph EXCEPT ![r] = "frozen"]
    /\ step' = "freeze"
    /\ UNCHANGED <<resv, sel, ver, seen, rep, tries, marks>>

\* The create-only reservation write applies. The request is the committed winner. The
\* ghost mark records that the other request was already parked at its write (frozen, with
\* a preflight that saw no reservation), which is the schedule the Rust test drives.
WriteWins(r) ==
    /\ ph[r] = "frozen"
    /\ resv = 0
    /\ resv' = r
    /\ ph' = [ph EXCEPT ![r] = "won"]
    /\ marks' = IF ph[3 - r] = "frozen" THEN marks \cup {"parkedLoser"} ELSE marks
    /\ step' = "writeWon"
    /\ UNCHANGED <<sel, ver, frozen, seen, rep, tries>>

\* CONTROL: this module is a self-contained copy of KeyedSubmissionConflict with one
\* altered action, WriteMismatch. The loser's 409 is routed through winner reconciliation:
\* it answers 200 with the committed identity and selects the committed binding. The
\* correct model answers 409 and changes nothing. SuccessOnlyBinding must be violated.
\* The create-only write loses to a committed reservation with another fingerprint.
\* The loser returns 409 and changes nothing: no reservation, pointer or selection.
WriteMismatch(r) ==
    /\ ph[r] = "frozen"
    /\ resv # 0
    /\ ~Matches(resv, r)
    /\ rep' = [rep EXCEPT ![r] = "r200"]
    /\ sel' = IF sel = 0 THEN resv ELSE sel
    /\ ver' = 1
    /\ ph' = [ph EXCEPT ![r] = "done"]
    /\ marks' = IF sel = 0 THEN marks \cup {"writeLostUnselected"} ELSE marks
    /\ step' = "writeMismatch"
    /\ UNCHANGED <<resv, frozen, seen, tries>>

\* The winner's pointer selection applies. The client gets 201 with its own identity.
Select(r) ==
    /\ ph[r] = "won"
    /\ sel = 0
    /\ sel' = r
    /\ ver' = 1
    /\ rep' = [rep EXCEPT ![r] = "r201"]
    /\ ph' = [ph EXCEPT ![r] = "done"]
    /\ step' = "selectOK"
    /\ UNCHANGED <<resv, frozen, seen, tries, marks>>

\* The winner's pointer write is refused before it applies: a durable reservation with
\* no selection, and the client gets 503.
SelectFails(r) ==
    /\ ph[r] = "won"
    /\ sel = 0
    /\ rep' = [rep EXCEPT ![r] = "r503"]
    /\ ph' = [ph EXCEPT ![r] = "done"]
    /\ marks' = marks \cup {"selectFailed"}
    /\ step' = "selectFailed"
    /\ UNCHANGED <<resv, sel, ver, frozen, seen, tries>>

\* Replay of the same key and body. The preflight saw the committed reservation and
\* its fingerprint matches, so the bound plan is selected (only if none is selected yet)
\* and the client gets 200 with the committed identity.
ReplaySame(r) ==
    /\ ph[r] = "seen"
    /\ Matches(seen[r], r)
    /\ step' = IF sel = 0 THEN "replaySelect" ELSE "replayStable"
    /\ sel' = IF sel = 0 THEN seen[r] ELSE sel
    /\ ver' = 1
    /\ rep' = [rep EXCEPT ![r] = "r200"]
    /\ ph' = [ph EXCEPT ![r] = "done"]
    /\ UNCHANGED <<resv, frozen, seen, tries, marks>>

\* Replay with a different body. It is refused with 409 and changes nothing.
ReplayMismatch(r) ==
    /\ ph[r] = "seen"
    /\ ~Matches(seen[r], r)
    /\ rep' = [rep EXCEPT ![r] = "r409"]
    /\ ph' = [ph EXCEPT ![r] = "done"]
    /\ step' = "replayMismatch"
    /\ UNCHANGED <<resv, sel, ver, frozen, seen, tries, marks>>

\* The client sends the same request again after a 503 (a cold reopen is included).
Resend(r) ==
    /\ ph[r] = "done"
    /\ rep[r] = "r503"
    /\ tries[r] < MaxTries
    /\ ph' = [ph EXCEPT ![r] = "idle"]
    /\ rep' = [rep EXCEPT ![r] = "none"]
    /\ step' = "resend"
    /\ UNCHANGED <<resv, sel, ver, frozen, seen, tries, marks>>

Next ==
    \E r \in Reqs:
        \/ Preflight(r)
        \/ Freeze(r)
        \/ WriteWins(r)
        \/ WriteMismatch(r)
        \/ Select(r)
        \/ SelectFails(r)
        \/ ReplaySame(r)
        \/ ReplayMismatch(r)
        \/ Resend(r)

Spec == Init /\ [][Next]_vars

(* Invariants. *)

TypeOK ==
    /\ resv \in 0..2
    /\ sel \in 0..2
    /\ ver \in {0, 1}
    /\ frozen \subseteq Reqs
    /\ ph \in [Reqs -> Phases]
    /\ seen \in [Reqs -> 0..2]
    /\ rep \in [Reqs -> Replies]
    /\ tries \in [Reqs -> 0..MaxTries]
    /\ marks \subseteq Marks
    /\ step \in Steps

\* A success reply (201 or 200) is sent only to the committed binding, and only once
\* that binding is selected. A losing request therefore never claims success.
SuccessOnlyBinding ==
    \A r \in Reqs:
        rep[r] \in {"r201", "r200"} => (r = resv /\ sel = resv)

\* The selection is always the committed reservation's plan, so the accepted plan
\* identity stays bound to the winner.
SelectionBoundToWinner == sel # 0 => sel = resv

\* The pointer revision moves exactly with the selection.
RevisionTracksSelection == ver = IF sel = 0 THEN 0 ELSE 1

(* Action properties. *)

\* The committed reservation identity is never rebound.
ReservationNeverRebound == [][resv # 0 => resv' = resv]_vars

\* Once selected, the selection never changes.
SelectionStable == [][sel # 0 => sel' = sel]_vars

\* A 409 changes no reservation, selection, pointer revision or frozen state. The
\* loser may have frozen its own speculative plan before the write, which is allowed.
MismatchIsNoOp ==
    [][\A r \in Reqs:
        (rep'[r] = "r409" /\ rep[r] # "r409")
            => (resv' = resv /\ sel' = sel /\ ver' = ver /\ frozen' = frozen)]_vars

=============================================================================
