# Keyed submission with a lost reservation reply: TLA+ model

`KeyedSubmissionReservation.tla` is a bounded model of one keyed worker-pull
submission (a normal POST of a run with a run key) when storage applies the
run-key reservation write but the client loses its acknowledgement. It is an Arco
consumer-side contract. It makes no claim about any other system, and it is not a
finding beyond what the evidence below shows.

It is a sibling of `crates/arco-flow/formal/worker_pull_retry/`. That model covers
the retry, completion and wake state machine. This one covers the submission
reservation and the deployment switch, and it does not repeat the pointer cuts
covered by `worker_pull_pilot_tests::keyed_recovery_uses_one_bound_plan_across_both_publication_boundaries`.

The Rust test for the same schedule is
`keyed_reservation_lost_reply_replays_frozen_east_plan_after_b_deploy` in
`crates/arco-api/src/worker_pull_pilot_tests.rs`.

## Scope

- One workspace, one run key, one request body, and the same body on every retry.
- Deployment A admits the static `region` value `east`. Deployment B is the same
  asset without `east`. The switch is one-way, A to B.
- Identities are minted up to `MaxAttempts = 2`. Identity `n` names both the plan and
  the run it creates.
- Cold reopens of the client process, up to `MaxReopens` (1 in the standard
  configs, 2 in `.reopen2.cfg`).

## Phases and source map (base c303b2c5)

| Phase | Model action | Real code |
|---|---|---|
| freeze the plan | `FreshBeforeWriteA`, `FreshCommitLostAckA`, `FreshCommitAckedA` | `persist_plan`, `crates/arco-api/src/routes/orchestration.rs` 4746 |
| partition resolved before any write | `FreshRejectedB` | `resolve_partition_key` 3194, called at 4499 |
| reservation write | the same three actions | `reserve_run_key`, `crates/arco-flow/src/orchestration/run_key.rs` 168, called at routes 4771 (error mapped to 500 at 4772) |
| acknowledged selection | `FreshCommitAckedA`, `Replay` | `publish_accepted_plan` 4213 and 4810, `WorkerPull::accept_plan` `crates/arco-flow/src/orchestration/worker_pull.rs` 645 |
| replay of a committed key | `Replay` | the partition branch 4466-4500 (`load_reserved_plan` 4156 loads the reserved plan and its manifest), `reconcile_reserved_plan` 4264 |
| deployment switch | `SwitchToB` | the pilot manifest deploy, which changes the latest manifest for fresh intents only |

The model separates the four outcomes of a submission that the task asks for:

- **Before-write** (`FreshBeforeWriteA`): the plan is frozen, the reservation PUT does
  not apply, the client gets 500, and no reservation exists. The next fresh request
  resolves the current deployment (`FreshRejectedB` under B).
- **Committed with lost acknowledgement** (`FreshCommitLostAckA`): the reservation
  applies, the client gets 500 and no identity, and nothing is selected.
- **Committed and acknowledged** (`FreshCommitAckedA`): the reference path. The plan
  is selected and the client gets 201.
- **Replay** (`Replay`): the same key and body resolves against the committed
  reservation's frozen proof. It never reads the current deployment.

## Authority

- `sel` is the selected plan (0 = none). `ver` is the pointer revision, 0 before the
  one selection and 1 after. `ver` is 1 exactly when `sel` is set.
- Application authority is the selected bound proof, not the reservation.
  `SelectionOnlyFromBoundProof` requires `sel = resv` and that the plan was frozen.
  `AckOnlyWhenSelected` requires every 201 or 200 reply to name a selected run.

## Checked properties

Safety invariants (`KeyedSubmissionReservation.cfg`):

- `TypeOK`
- `SelectionOnlyFromBoundProof`: only the committed reservation's frozen plan is selected.
- `AckOnlyWhenSelected`: a success reply is sent only after its run is selected.
- `StableIdentity`: every identity the client sees is the committed identity.
- `CommittedNeverRejected`: a committed reservation is never answered 400. A replay is
  not refused because the deployment is B.
- `RevisionTracksSelection`

Action properties (same cfg):

- `ReservationNeverRebound`: the committed identity never changes.
- `SelectionStable`: a selection never changes, so replays are stable.
- `RejectedFreshIsNoOp`: a fresh 400 under B changes no stored state.
- `BNeverFreezes`: no plan is frozen after the switch to B.

Liveness (`KeyedSubmissionReservation.live.cfg`, `FairSpec`):

- `RecoveryUnderHealthyRetry`: `(resv # 0) ~> (reply = "r200" /\ replyRun = resv /\ sel = resv)`.
  The consequent needs the success reply and the selection, so a rejection does not
  satisfy it, and the implication is not vacuous. The no-fairness control shows that
  it is violated when the retry is not assumed to run.

## Assumptions and limits

- **Healthy retry (explicit).** `FairSpec` adds `WF_vars(Replay)`. It assumes a
  committed reservation is eventually retried and that the retry is not refused for
  storage reasons. This is the only liveness assumption. Without it,
  `RecoveryUnderHealthyRetry` is violated (`.nofair.cfg`, exit 13).
- **One key, one body.** Other keys, other bodies, and concurrent submissions are not
  modelled. A replay is the same key with the same fingerprint, and the model does not
  check fingerprints separately.
- **Partition abstraction.** The model encodes only "A admits east, B does not". The
  canonical key is `region=s:ZWFzdA` (base64url of `east`). It is not represented
  as a value. `BNeverFreezes` and the freeze guard carry the east-only rule.
- **Digest abstraction.** The frozen digest is the plan identity. The model does not
  hash bytes. The Rust test checks the real SHA-256 of the accepted plan blob against
  the reservation's `accepted_plan_sha256`.
- **Pointer abstraction.** `sel` and `ver` model one selection on one pointer. The
  pointer compare-and-swap, its retries, and the other pointer-cut faults are the
  subject of other tests (see above) and are not repeated here.
- **Reply loss.** The model has one lost-reply outcome, after the reservation applies.
  The before-write outcome is the other fault. Faults on the plan blob write, the
  pointer write, and the readback are not modelled.
- **No wake or dispatch.** Immediate wake and task dispatch are out of scope.
- **Bounded.** `MaxAttempts = 2` and `MaxReopens` 1 or 2. The results are exhaustive
  for those bounds only.

## Running

Use the pinned tools in `arco-flow-retry-tlc-pilot-evidence/tools` (see
"Pinned tools"). The runner snapshots this directory into a scratch directory, so
TLC side files never enter the repository:

```bash
M=crates/arco-flow/formal/keyed_submission_reservation
# run NAME SRC_DIR CFG ROOT_MODULE  (receipts under the evidence directory)
$E/run_tlc.sh ksr-safety $PWD/$M KeyedSubmissionReservation.cfg KeyedSubmissionReservation.tla
```

| Config | Root module | Checks | Expected exit |
|---|---|---|---|
| `KeyedSubmissionReservation.cfg` | `KeyedSubmissionReservation.tla` | Exhaustive safety and action properties | 0 |
| `KeyedSubmissionReservation.reopen2.cfg` | `KeyedSubmissionReservation.tla` | Same, two reopens | 0 |
| `KeyedSubmissionReservation.live.cfg` | `KeyedSubmissionReservation.tla` | Liveness under `FairSpec` | 0 |
| `KeyedSubmissionReservation.nofair.cfg` | `KeyedSubmissionReservation.tla` | Control: liveness without fairness | 13 |
| `KeyedSubmissionReservation.witness-lost-ack-b-replay.cfg` | `KeyedSubmissionReservationWitness.tla` | Witness: the exact schedule | 12 |
| `KeyedSubmissionReservation.witness-before-write-b-fresh.cfg` | `KeyedSubmissionReservationWitness.tla` | Witness: before-write, then fresh rejected under B | 12 |
| `KeyedSubmissionReservation.witness-fresh-b-rejected.cfg` | `KeyedSubmissionReservationWitness.tla` | Witness: a fresh request under B is rejected | 12 |
| `KeyedSubmissionReservation.witness-acked-reference.cfg` | `KeyedSubmissionReservationWitness.tla` | Witness: the reference path | 12 |
| `KeyedSubmissionReservationControl.cfg` | `KeyedSubmissionReservationControl.tla` | Control: Replay resolves against B, `CommittedNeverRejected` must fail | 12 |
| `KeyedSubmissionReservationControl.live.cfg` | `KeyedSubmissionReservationControl.tla` | Control: the same altered Replay, `RecoveryUnderHealthyRetry` must fail | 13 |

`KeyedSubmissionReservationWitness.tla` extends the reference module, and each of its
invariants is the negation of one schedule. A violation is the witness.
`KeyedSubmissionReservationControl.tla` is a self-contained copy of the reference with
one altered action (`ReplayResolvesAgainstB`). It does not EXTEND the reference. The
only differences are the module name, a comment, that action, and one step label.

## Pinned tools

| Tool | Version / artifact | Verification |
|---|---|---|
| Java | Temurin OpenJDK `21.0.12.1+1` JRE, `tools/jre21` | archive SHA-256 `dec50fc6f9fcd4fe3ae8cabf5a5fa68f6afc48841f7698e468e9aa5d54beed84` |
| TLC | `tla2tools.jar` v1.8.0, reports `TLC2 Version 2026.12.16.022133 (rev: 7c00e6c)` | SHA-256 `b6cd3c359d6b9f5ee8af6699fb8e0e87606cbbff644954fbe79fd8f4b68da6f7` |
| CommunityModules | `202505152026` | SHA-256 `044e8ecdfbca92d51d7eb4469422c2a7da1fe25dc8ad39c4a90e6622d6da4d99` |

Same toolchain as `worker_pull_retry/README.md`. The runs used `-workers 1` and
`-Xmx4g`. TLC writes side files only in the scratch copy.

## Results

| Run | Exit | Result |
|---|---|---|
| `ksr-final-safety-b2-r1` | 0 | No error. 115 generated, 63 distinct, depth 6 |
| `ksr-final-safety-b2-reopen2` | 0 | No error. 200 generated, 99 distinct |
| `ksr-final-live-fair` | 0 | No error under `FairSpec`. 115 generated, 63 distinct |
| `ksr-final-nofair-control` | 13 | `RecoveryUnderHealthyRetry` violated without fairness (control, as expected) |
| `ksr-final-wit-lost-ack-b-replay` | 12 | Witness reached, shortest trace of 5 states (below) |
| `ksr-final-wit-before-write-b-fresh` | 12 | Witness reached: before-write, then B rejects the fresh request |
| `ksr-final-wit-fresh-b-rejected` | 12 | Witness reached: fresh request under B gets 400 |
| `ksr-final-wit-acked-reference` | 12 | Witness reached: acknowledged reference path with 201 |
| `ksr-final-control-b-replay` | 12 | Control: `CommittedNeverRejected` violated after 4 states (below) |
| `ksr-final-control-b-replay-live` | 13 | Control: `RecoveryUnderHealthyRetry` violated (every fair replay under B is refused) |

The exact-schedule witness (`ksr-final-wit-lost-ack-b-replay`) is:

1. `FreshCommitLostAckA`: plan 1 frozen, reservation 1 committed, reply 500, `sel = 0`.
2. `SwitchToB`: deployment B.
3. `Reopen`: the client's reply is dropped, `reopens = 1`.
4. `Replay`: reply 200, `replyRun = 1`, `sel = 1`, `ver = 1`. The selection is the frozen A plan.

The control trace (`ksr-final-control-b-replay`) is the same schedule with the altered
replay: after step 2, `ReplayResolvesAgainstB` gives `reply = r400` while `resv = 1`,
and `CommittedNeverRejected` is violated.

## Conclusions this evidence supports

- Under the modelled bounds, a committed reservation whose acknowledgement was lost is
  replayed to the same identity, selects the frozen plan, and replies 200. It does so
  after the deployment has changed to B, and it does not read the current deployment.
- The before-write outcome commits nothing, and the next fresh request resolves the
  current deployment. Under B that request is refused without writing.
- Selection stays the reservation's frozen plan in every reachable state. The reply
  identity never changes once a reservation is committed.
- The properties are not vacuous: each witness is reachable, the liveness control is
  violated without fairness, and the altered replay fails a named property.

These are facts about this model under these bounds. They are not a claim about any
deployed system.

## Companion: the loser race of two requests with one run key

`KeyedSubmissionConflict.tla` covers what the reference model does not: two keyed
submissions with the same run key and the same deployment, but different bodies. Request A
is `1` and request B is `2`. Their fingerprints are the two allowed values in `FP`, so the
two requests never match each other. The reference module stays unchanged. The companion
adds separate preflight reads, create-only reservation arbitration, and plan-pointer
selection with replay. It does not repeat the deployment switch, which the reference model
covers.

The Rust test for the same schedule is
`keyed_reservation_conflict_loser_is_fenced_before_selection` in
`crates/arco-api/src/worker_pull_pilot_tests.rs`. It parks B at the exact reservation write
with the test-only hold `PointerFaultBackend::hold_next_run_key_create`.

### Configs

| Config | Root module | Checks | Expected exit |
|---|---|---|---|
| `KeyedSubmissionConflict.cfg` | `KeyedSubmissionConflict.tla` | Exhaustive safety and action properties, `MaxTries = 2` | 0 |
| `KeyedSubmissionConflict.tries3.cfg` | `KeyedSubmissionConflict.tla` | Same, `MaxTries = 3` | 0 |
| `KeyedSubmissionConflict.witness.cfg` | `KeyedSubmissionConflictWitness.tla` | Witness: the labelled schedule below | 12 |
| `KeyedSubmissionConflictControl.cfg` | `KeyedSubmissionConflictControl.tla` | Control: wrong branch, `SuccessOnlyBinding` must be violated | 12 |

`KeyedSubmissionConflictWitness.tla` extends the companion. Its `NoWitness` is the negation
of the schedule, so the violation trace is the witness. `KeyedSubmissionConflictControl.tla`
is a self-contained copy with one altered action, `WriteMismatch`. In the control, a
loser's mismatch answers 200 with the committed identity and selects the committed binding.
The only difference from the companion is the module name, a comment, and that action.

The witness schedule, with `A = 1` and `B = 2`:

1. B preflights (no reservation), freezes its plan, and is parked at its create-only write
   (`parkedLoser`).
2. A preflights, freezes, and wins the write (reservation committed, nothing selected).
3. A's pointer write is refused before it applies: 503, `selectFailed`.
4. B's write loses to A's reservation: 409, with no plan selected
   (`writeLostUnselected`).
5. A resends. Its preflight sees its own reservation, and the replay selects A's binding and
   answers 200.

### Checked properties

Safety (`KeyedSubmissionConflict.cfg`):

- `TypeOK`
- `SuccessOnlyBinding`: a 201 or 200 reply names the committed reservation and only once it
  is selected. A losing request never claims success.
- `SelectionBoundToWinner`: a selection is always the committed reservation's plan.
- `RevisionTracksSelection`

Action properties (same cfg):

- `ReservationNeverRebound`
- `SelectionStable`
- `MismatchIsNoOp`: a 409 changes no reservation, selection, pointer revision or frozen set.
  The loser's speculative frozen blob is allowed, and it is added before the write.

### Bounds and assumptions

- Two requests, one run key, one deployment (`A` admits the body, `B` is the loser). A loser
  can only meet a different fingerprint, because two distinct requests never match in this
  model. The same-body AlreadyExists path is out of scope here.
- `MaxTries = 2` is the standard bound. `MaxTries = 3` gives the same 155 reachable states,
  because a second 503 cannot happen: a request can only be refused once at selection.
- Each request resends only after a 503. A cold reopen is folded into that resend. A lost
  acknowledgement with a committed reservation is the reference model's `FreshCommitLostAckA`.
- The reservation write is abstract: a write wins when no reservation exists, and otherwise
  it loses and compares fingerprints. Storage faults on the plan blob, the readback, or the
  write itself are not modelled.
- The pointer is abstract (`sel` and `ver`), and a selection is one pointer write. The
  pointer compare-and-swap and its retries are covered by other tests.
- Liveness is not checked here. The reference model's `FairSpec` covers the healthy retry.
- Ghost marks (`parkedLoser`, `selectFailed`, `writeLostUnselected`) only record which
  schedule events happened. They do not change any transition.

### Mapping to Rust (base e4dbb343)

| Model action | Real code |
|---|---|
| `Preflight` | `get_reservation` before any write, `crates/arco-api/src/routes/orchestration.rs` 4466-4500 and 4517-4550 |
| `Freeze` | `persist_plan`, routes 4746 (`accepted_plans/<plan>.json`, speculative until selected) |
| `WriteWins` | `reserve_run_key` create-only success, `crates/arco-flow/src/orchestration/run_key.rs` 168, called at routes 4771 |
| `WriteMismatch` | `reserve_run_key` precondition failure, existing reservation with another fingerprint, `FingerprintMismatch` at run_key.rs 241, then `run_key_conflict_error` (routes 3661, 4803) |
| `Select` / `SelectFails` | `publish_accepted_plan` 4213 and `WorkerPull::accept_plan` 645. A refused pointer write maps to 503 through `pilot_acceptance_error` |
| `ReplaySame` / `ReplayMismatch` | the top-of-handler fingerprint check and replay branch (4517-4550), `reconcile_reserved_plan` 4264 |
| `Resend` | the client's same-key retry after a 503 |

### Expected results

These are the TLC results on this model, not facts about a deployed system. Run paths
are local receipts. The inputs' SHA-256 values are recorded beside each run's log.

| Run | Exit | Result |
|---|---|---|
| `kc-safety-b2` | 0 | No error. 209 generated, 155 distinct, depth 11 |
| `kc-safety-b3` | 0 | No error. 209 generated, 155 distinct, depth 11 |
| `kc-witness` | 12 | Witness reached: `NoWitness` violated after 201 generated, 151 distinct. Trace is the schedule above |
| `kc-control-wrong-branch` | 12 | Control: `SuccessOnlyBinding` violated at B's 200 (state 7, depth 7) |

The existing reference configs were rerun with the same results, so earlier checks stay
green: `ksr-safety` 115/63, `ksr-reopen2` 200/99, `ksr-live` 0, `ksr-nofair-control` 13,
four reference witnesses 12, `ksr-control-b-replay` 12, and `ksr-control-b-replay-live` 13.
