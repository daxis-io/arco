# Evidence: selection proof for stamped durable-wake revisions

Status: **verified by hosted CI (`pull_request` event) on code head `3d99b507`, after the round-2 review blocker on the fence.** This is draft PR [#814](https://github.com/daxis-io/arco/pull/814), against `main`, and a follow-up to #762 (squash `42aeb319`). No cargo, rustc, clippy, xtask or test command ran locally. Standalone `rustfmt --edition 2024` was used for formatting only and is not a gate. All identifiers are synthetic. No keys, MAC values, tokens, account IDs or bucket names appear here.

## Pinned revisions

| Item | Value |
| --- | --- |
| Base | `origin/main` `14189bbfb624dfc4c31ea57c5b94bf4c53b642c4` |
| Fix commit | `e687379c9948f2f49f20d97e4a724652c21ccf9e` (tree `67a93be42c81020ddfd2557f4ff27d84084682de`) |
| Round-1 verified code head | `3d53bb3fdbc04e44f523d35f864c05d8f2a67f7f` (tree `061305bcc9df2747dbacdacc05db3ca203964bc5`), run [50986930125](https://github.com/daxis-io/arco/actions/runs/50986930125), success |
| Round-2 fence fix | `9db8754003e4284a5a5d7c92a7d2abc59471e19d` (tree `c40381b693d0245d7d4397a9cf9002900198ce6a`) |
| Verified code head | `3d99b507666c126076323df51f6428f30c1100a0` (tree `70ff2defcea0800f7f7cc7ff246566afc5e153c6`) |
| Verifying run | [50998019729](https://github.com/daxis-io/arco/actions/runs/50998019729), `pull_request`, attempt 1, success. It tested the merge ref `66f028d`, which merges `3d99b507` into the then-current `main` `b67aa71a`. |
| Evidence commit | The docs-only commit that adds this file. Its SHA is reported with the PR, not inside this file. |

## Finding verified against the code (confirmed)

The finding is correct. A valid MAC could authenticate a revision that was never selected.

1. `compactor/service.rs`, in the worker-pull branch of the publication loop, assigns `revision_ulid` and then calls `PullState::stamp_acceptance_revision`. That call writes `acceptance_revision` and `binding_mac` into the candidate before `publish_manifest` runs.
2. `publish_snapshot_pointer_transaction` (`crates/arco-core/src/publish.rs`) writes the immutable snapshot with `DoesNotExist` first, then runs the pre-pointer check, then the pointer CAS. If the pointer write fails, the stamped snapshot stays in storage.
3. A worker-pull candidate's `manifest_id` is `format_manifest_id(fence)`, with one proposal per lock acquisition. A retry under a new fence therefore writes a second snapshot, with a new `Ulid` revision.
4. `binding_mac` covers the run, plan, plan digest, trigger event ID, delivery ID, generation and revision. Every field except the revision is the same for the same frozen plan, so both candidates carry valid MACs.
5. `validate_wakes` (`crates/arco-flow/src/orchestration/worker_pull.rs`) recomputed the MAC with the stamped revision and accepted it. It did not check that the pointer had ever selected that revision.

The lost-reply proof test already builds this state. Fault 1 rejects the selection pointer write after the snapshot is written. Fault 2 selects a retry of the same frozen plan and drops its reply. The new test now asserts that the abandoned candidate exists and is stamped (see below).

## Design: selection proof bound to the pointer-selected manifest ID

The pointer is the only authority on selection, and it names a `manifest_id`. `manifest_for_pointer` already rejects a worker-pull manifest whose `manifest_id`, epoch or snapshot path differs from the pointer's. Each stamped wake now also needs a proof in the new map `PullState::wake_selections` (run ID to hex HMAC). The proof is keyed by the host claim key under two new domain labels.

- **Candidate proof.** It is minted together with the stamp: an HMAC (`.../immediate-wake-candidate/v1`) over the entry fields, the revision and the candidate's own `manifest_id`. It verifies only while the pointer selects that exact candidate. This covers the first selected revision, including the lost-reply case, where the CAS succeeded and only its reply was lost.
- **Selected proof.** A successor mints it: an HMAC (`.../immediate-wake-selected/v1`) over the entry fields and the revision. `stamp_acceptance_revision` upgrades a carried proof only if that proof is a valid candidate proof for the base `manifest_id`. The base ID comes from `previous_pointer`, the pointer this publication read. A pointer read that names the candidate shows that its revision crossed the CAS.
- **Abandoned stamps never gain a proof.** A carried proof that is not a candidate proof for the base is kept unchanged.
- **The entry is unchanged.** The proof lives outside the accepted entry, so the entry, with `acceptance_revision` and `binding_mac`, stays byte-identical across successors. The existing assertion `*successor_entry == identity` still holds.
- **Check order.** `validate_wakes` checks the proof last, after the existing binding check, so each existing corruption row keeps its own message. The new conflict is `selected worker-pull wake revision was never selected`. A non-empty `wake_selections` on a manifest without the wake capability returns the existing `selected worker-pull wake capability is absent`.

**Cost bound, per accepted run, by reading the code:**
- Validation adds up to two extra HMACs per `transact_locked`.
- A publication that upgrades a candidate proof adds up to two more: one to verify the candidate proof and one to mint the selected proof.
- An upgrading transaction therefore adds up to four HMACs per accepted run. A new stamp adds one HMAC beyond the existing binding MAC.
- No storage reads are added and no history is walked. The existing per-run accepted-plan read is unchanged.

**Not changed:**
- the pointer envelope;
- #642 pointer-fence and claim semantics;
- `ImmediateWake`'s fields and `deny_unknown_fields`;
- every existing guard, corruption row and assertion.

**Default off (`durableWakeDraft=false`).** With no wakes, the map is empty and is not serialized. Default-off manifests are therefore unchanged. `check_selected_acceptance_schema` still pins the exact `worker_pull` field set, and its test passed.

## Round 2 (review by a different vendor): durable wakes require the pointer takeover fence

The round-2 review, run by a different vendor, returned REQUEST CHANGES with one blocking finding, which I verified against the code (confirmed).

**The finding.** The candidate proof assumes that each manifest ID names exactly one proposal.
- A worker-pull manifest ID comes only from the lock fence: `manifest_id = format_manifest_id(fencing_token)` in `compactor/service.rs` (about L1412-1418).
- Without a pointer claim, `WorkerPull::transact` uses a plain `DistributedLock`, so the fence is the lock record's sequence. `arco-core/src/lock.rs` notes that "the sequence alone can recur after loss of the lock record" (about L366). It also notes that the sequence increases only "while the lock record is retained" (about L623).
- The snapshot's `DoesNotExist` write does not reserve an ID once that snapshot is gone.
- With claims on, `prepare_lock_floor` (`compactor/pointer/claim.rs:22`) recovers the floor from the pointer claim, and the next fence exceeds every claimed one.
- The API pilot enables both options (`worker_pull_pilot.rs:124`). The public `with_durable_wake_draft()` left claims optional for a direct Flow caller, so an abandoned candidate's proof could verify under a reissued ID.

**The fix.** `with_durable_wake_draft()` now also calls the existing `with_pointer_takeover_fence()`. I chose this over refusing the combination for three reasons:
1. The builders are infallible `Self -> Self` setters, so rejecting at construction would need a new fallible API.
2. No builder turns claims off, so a durable-wake host always takes the claim.
3. The only production caller, the API pilot, already enables both. Its explicit fence call stays as a harmless repeat.

The fence protocol, the claim semantics and the pointer envelope are unchanged. No caller in the repository built a durable-wake host without the fence: `with_durable_wake_draft` is called only by `worker_pull_pilot.rs:124`, and the Flow-side tests never called it before this round.

**New Flow test:** `orchestration::worker_pull::tests::pointer_takeover::durable_wake_draft_takes_pointer_claims_across_lock_record_loss`. A host built with only `with_durable_wake_draft()`:
- reports `pointer_claims_enabled()`;
- accepts a first plan under claim fence 41_001;
- after the lock record is deleted, accepts a second plan under a higher claim fence and a higher manifest ID;
- has both acceptances wake-marked, with two selection proofs, read through the claim-aware `manifest_for_pointer`.

**Non-blocking items applied:**
- The missing-capability corruption row now also removes `wake_selections`, so it still reaches the entry's capability guard. Its status and message are unchanged.
- A new row, `selection proofs without the wake capability`, removes the entry's wake fields but keeps the map, so only the map guard can reject it. It expects 409 `selected worker-pull wake capability is absent`.
- The cost bound below is corrected.

**Round-2 re-review.** A different vendor's review APPROVED code `3d99b507` with evidence `a4af8d56`, with no blockers. Its one non-blocking item, the threat-model wording in limitation 2, is applied in a docs-only commit.

## Regression test

The test is `durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim` in `crates/arco-api/src/worker_pull_pilot_tests.rs`.

- **Abandoned candidate captured.** After the failed selection write, the test lists `state/orchestration/manifests/`. It requires exactly one stored snapshot whose entry has a stamped wake. Once the retry is selected, it asserts that this abandoned candidate:
  - has a different `manifest_id` and revision from the selected manifest;
  - has `acceptance_revision` equal to its own revision;
  - has a `binding_mac` different from the selected one;
  - has an entry equal to the selected entry, apart from `acceptance_revision` and `binding_mac`;
  - has a candidate proof different from the selected manifest's.
- **Successor upgrade.** The successor's entry and wake are unchanged, and its proof differs from the first selected manifest's candidate proof (the upgrade to a selected proof).
- **Rows in the cases table.** The table now has 13 rows. That is the 12 rows from #762, all kept, with the missing-capability row also removing `wake_selections` (round 2), plus the round-2 map-guard row.
- **Splice rows.** They run after the table. Each splices the abandoned candidate's validly MAC'd `acceptance_revision` and `binding_mac` into the selected manifest:
  - (a) alone;
  - (b) together with the abandoned candidate's own proof.

  Each row asserts 409 with the exact message `selected worker-pull wake revision was never selected`, asserts that the logical pointer did not move, and then restores the manifest. The final same-key retry still returns `created:false`.

Honest note: no red run was made on the pre-fix code. The claim that the splice passed before this fix rests on the code reading above. Every check before the new one passes for the spliced entry, because its MAC verifies.

## Hosted gates (code head `3d99b507`)

**Run:** https://github.com/daxis-io/arco/actions/runs/50998019729, event `pull_request`, attempt 1, conclusion `success`. It tested the merge ref `66f028d` (`3d99b507` merged into `main` `b67aa71a`).

| Job | Conclusion | Job ID |
| --- | --- | --- |
| Format | success | 157444097719 |
| Clippy | success | 157444097972 |
| Check | success | 157444097655 |
| Core Tests | success | 157444098081 |
| API and Flow Tests | success | 157444098157 |
| Compile-Negative Tests | success | 157444097850 |
| Doc Tests | success | 157444098104 |
| Docs | success | 157444097846 |
| Gates | success | 157444097393 |
| Proto Compatibility | success | 157444097866 |
| Python Tests | success | 157444098211 |
| Cargo Deny | success | 157444097752 |
| Cargo Deny (Advisories) | success | 157444097740 |
| Dependency Review | success | 157444097701 |
| Test (aggregate) | success | 157453430365 |
| Release Tag Discipline | skipped (tag push only) | 157444099883 |

### Focused test results

From the API and Flow Tests step `cargo test -p arco-api --all-features --lib`:

- `test result: ok. 414 passed; 0 failed; 3 ignored; 0 measured; 0 filtered out; finished in 7.08s`
- `test worker_pull_pilot_tests::durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim ... ok`
- `test worker_pull_pilot_tests::selected_terminal::durable_wake_keyed_terminal_replay_survives_projection_expiry ... ok`

From the step `cargo test -p arco-flow --features test-utils --lib`:

- `test orchestration::worker_pull::tests::pointer_takeover::durable_wake_draft_takes_pointer_claims_across_lock_record_loss ... ok`
- `test result: ok. 897 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 41.44s`

From the step `cargo test -p arco-flow --features "test-utils,legacy-scheduler" --lib`, the same test was `... ok`, and the step printed `test result: ok. 925 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 42.67s`.

- The counts are test functions. Corruption rows are cases inside one test function.
- The arco-flow counts are higher than in run 50986930125 (888 and 916) by more than this round's one new test, because each `pull_request` run tests the merge with the `main` of the time. `main` had moved to `b67aa71a`.
- The job log has no `FAILED` test line.

## Earlier runs on this PR

| Run | Head | Result | Cause and fix |
| --- | --- | --- | --- |
| [50983796382](https://github.com/daxis-io/arco/actions/runs/50983796382) | `e687379c` | failure: Clippy only | `clippy::large_futures` at four existing calls to `assert_snapshot_cancelled` in `crates/arco-flow/src/orchestration/worker_pull/tests.rs` (16496 bytes). The new map grew `PullState`. `3d53bb3f` wraps those calls in `Box::pin`, as clippy suggests. No lint was allowed. API and Flow Tests passed on this head. |
| [50986930125](https://github.com/daxis-io/arco/actions/runs/50986930125) | `3d53bb3f` | success | Round-1 code head. `arco-api` lib: `test result: ok. 414 passed; 0 failed; 3 ignored; 0 measured; 0 filtered out; finished in 8.30s`, with both proof tests `... ok`. Superseded by round 2. |
| [50995114267](https://github.com/daxis-io/arco/actions/runs/50995114267) | `9db87540` | failure: API and Flow Tests only | The new Flow test panicked at its final read: ``called `Result::unwrap()` on an `Err` value: Core(PreconditionFailed { message: "legacy Flow operation cannot use a claimed orchestration pointer" })``. Both acceptances had already succeeded under claims. The helper `selected_worker_pull_manifest` uses a legacy read mode that refuses a claimed pointer. `3d99b507` reads through `manifest_for_pointer` instead. The test changed; production code did not. `arco-api` lib passed on this head (414 passed). |

## Gate relaxations

**None added.** The `Box::pin` change is the clippy-suggested fix, not an allow. The `#[allow(clippy::too_many_lines)]` on the proof test came with #762 and is unchanged.

## Limitations

1. **Key holder.** The MAC key is the operator-provisioned `host.claimKey`. The binding and selection MACs defend against storage-only writers and accidental corruption, not against a key holder, who can mint either proof.
2. **Pointer rewrites.** A writer who rewrites the pointer object itself redefines selection. This change binds a stamp to what the pointer selects; it does not authenticate the pointer. The #642 fence orders cooperating writers through conditional writes. Direct pointer rewrites are outside this threat model.
3. **Draft upgrade boundary.** Pre-MAC wakes deserialize with `binding_mac: None` and are rejected with 409 (`selected worker-pull wake revision is not bound to its acceptance`). Wakes stamped by #762 have no `wake_selections` entry and are rejected with 409 (`selected worker-pull wake revision was never selected`). Only opt-in draft workspaces are affected.
4. **Draft rollback boundary.**
   - Readers built before the #762 MAC fix (`9b923636`) reject `binding_mac`, because `ImmediateWake` is `deny_unknown_fields`. This was checked on `9b923636^`.
   - `PullState` is not `deny_unknown_fields`, so a #762 reader ignores `wake_selections` and applies only its binding check, which is weaker.
   - A #762 writer then drops the map. After that, this reader rejects those wakes with 409, which fails closed.
   - Only opt-in draft workspaces are affected.
5. **Cost not measured.** The bound above comes from reading the code, not from a measurement.
6. **Durable wakes always take pointer claims.** A host with the draft on now needs what the takeover fence needs: a backend with body-bound CAS reads for the pointer and lock, and only claim-aware writers for the scope. A backend without those fails closed when it acquires the claim. The pilot already ran with claims.
