# Evidence: selection proof for stamped durable-wake revisions

Status: **verified by hosted CI (`pull_request` event) on code head `3d53bb3f`.** This is draft PR [#814](https://github.com/daxis-io/arco/pull/814), against `main`, and a follow-up to #762 (squash `42aeb319`). No cargo, rustc, clippy, xtask or test command ran locally. Standalone `rustfmt --edition 2024` was used for formatting only and is not a gate. All identifiers are synthetic. No keys, MAC values, tokens, account IDs or bucket names appear here.

## Pinned revisions

| Item | Value |
| --- | --- |
| Base | `origin/main` `14189bbfb624dfc4c31ea57c5b94bf4c53b642c4` |
| Fix commit | `e687379c9948f2f49f20d97e4a724652c21ccf9e` (tree `67a93be42c81020ddfd2557f4ff27d84084682de`) |
| Verified code head | `3d53bb3fdbc04e44f523d35f864c05d8f2a67f7f` (tree `061305bcc9df2747dbacdacc05db3ca203964bc5`) |
| Verifying run | [50986930125](https://github.com/daxis-io/arco/actions/runs/50986930125), `pull_request`, attempt 1, success |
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

**Cost bound.** At most two extra HMAC computations per accepted run per `transact_locked`, with no storage reads and no history walk. The existing per-run accepted-plan read is unchanged. At publication, stamping adds at most two HMACs per accepted run.

**Not changed:**
- the pointer envelope;
- #642 pointer-fence and claim semantics;
- `ImmediateWake`'s fields and `deny_unknown_fields`;
- every existing guard, corruption row and assertion.

**Default off (`durableWakeDraft=false`).** With no wakes, the map is empty and is not serialized. Default-off manifests are therefore unchanged. `check_selected_acceptance_schema` still pins the exact `worker_pull` field set, and its test passed.

## Regression test

The test is `durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim` in `crates/arco-api/src/worker_pull_pilot_tests.rs`.

- **Abandoned candidate captured.** After the failed selection write, the test lists `state/orchestration/manifests/`. It requires exactly one stored snapshot whose entry has a stamped wake. Once the retry is selected, it asserts that this abandoned candidate:
  - has a different `manifest_id` and revision from the selected manifest;
  - has `acceptance_revision` equal to its own revision;
  - has a `binding_mac` different from the selected one;
  - has an entry equal to the selected entry, apart from `acceptance_revision` and `binding_mac`;
  - has a candidate proof different from the selected manifest's.
- **Successor upgrade.** The successor's entry and wake are unchanged, and its proof differs from the first selected manifest's candidate proof (the upgrade to a selected proof).
- **New corruption rows.** They run after the 12 existing rows, which are all kept. Each splices the abandoned candidate's validly MAC'd `acceptance_revision` and `binding_mac` into the selected manifest:
  - (a) alone;
  - (b) together with the abandoned candidate's own proof.

  Each row asserts 409 with the exact message `selected worker-pull wake revision was never selected`, asserts that the logical pointer did not move, and then restores the manifest. The final same-key retry still returns `created:false`.

Honest note: no red run was made on the pre-fix code. The claim that the splice passed before this fix rests on the code reading above. Every check before the new one passes for the spliced entry, because its MAC verifies.

## Hosted gates (code head `3d53bb3f`)

**Run:** https://github.com/daxis-io/arco/actions/runs/50986930125, event `pull_request`, attempt 1, conclusion `success`.

| Job | Conclusion | Job ID |
| --- | --- | --- |
| Format | success | 157408270300 |
| Clippy | success | 157408270479 |
| Check | success | 157408270244 |
| Core Tests | success | 157408270329 |
| API and Flow Tests | success | 157408270367 |
| Compile-Negative Tests | success | 157408270320 |
| Doc Tests | success | 157408270636 |
| Docs | success | 157408270481 |
| Gates | success | 157408270185 |
| Proto Compatibility | success | 157408270600 |
| Python Tests | success | 157408270365 |
| Cargo Deny | success | 157408270197 |
| Cargo Deny (Advisories) | success | 157408270484 |
| Dependency Review | success | 157408269765 |
| Test (aggregate) | success | 157418910270 |
| Release Tag Discipline | skipped (tag push only) | 157408271355 |

The other PR workflows on the same head also passed: engine quickstart, storage emulators, native catalog loopback, independent integration profile, container image and CodeQL.

### Focused test results

These are from the API and Flow Tests step `cargo test -p arco-api --all-features --lib`. Both tests compile into the `arco-api` library test binary.

- Verbatim result line:

  `test result: ok. 414 passed; 0 failed; 3 ignored; 0 measured; 0 filtered out; finished in 8.30s`

- Verbatim `... ok` lines:

  `test worker_pull_pilot_tests::durable_wake_draft_binds_one_keyed_acceptance_across_lost_reply_and_newer_claim ... ok`

  `test worker_pull_pilot_tests::selected_terminal::durable_wake_keyed_terminal_replay_survives_projection_expiry ... ok`

- The earlier `--tests` step in the same job printed the same counts for the library binary (`414 passed; 0 failed; 3 ignored`, `finished in 10.13s`). The arco-flow library steps printed `888 passed; 0 failed` (test-utils) and `916 passed; 0 failed` (test-utils with legacy-scheduler). The job log has no `FAILED` test line.
- The counts are test functions. The new splice rows are cases inside an existing test function, so the `arco-api` lib count is unchanged from #762's last run (414).

## Earlier run on this PR

| Run | Head | Result | Cause and fix |
| --- | --- | --- | --- |
| [50983796382](https://github.com/daxis-io/arco/actions/runs/50983796382) | `e687379c` | failure: Clippy only | `clippy::large_futures` at four existing calls to `assert_snapshot_cancelled` in `crates/arco-flow/src/orchestration/worker_pull/tests.rs` (16496 bytes). The new map grew `PullState`. `3d53bb3f` wraps those calls in `Box::pin`, as clippy suggests. No lint was allowed. API and Flow Tests passed on this head. |

## Gate relaxations

**None added.** The `Box::pin` change is the clippy-suggested fix, not an allow. The `#[allow(clippy::too_many_lines)]` on the proof test came with #762 and is unchanged.

## Limitations

1. **Key holder.** The MAC key is the operator-provisioned `host.claimKey`. The binding and selection MACs defend against storage-only writers and accidental corruption, not against a key holder, who can mint either proof.
2. **Pointer rewrites.** A writer who rewrites the pointer object itself redefines selection. This change binds a stamp to what the pointer selects; it does not authenticate the pointer. That remains with the #642 fence.
3. **Draft upgrade boundary.** Pre-MAC wakes deserialize with `binding_mac: None` and are rejected with 409 (`selected worker-pull wake revision is not bound to its acceptance`). Wakes stamped by #762 have no `wake_selections` entry and are rejected with 409 (`selected worker-pull wake revision was never selected`). Only opt-in draft workspaces are affected.
4. **Draft rollback boundary.**
   - Readers built before the #762 MAC fix (`9b923636`) reject `binding_mac`, because `ImmediateWake` is `deny_unknown_fields`. This was checked on `9b923636^`.
   - `PullState` is not `deny_unknown_fields`, so a #762 reader ignores `wake_selections` and applies only its binding check, which is weaker.
   - A #762 writer then drops the map. After that, this reader rejects those wakes with 409, which fails closed.
   - Only opt-in draft workspaces are affected.
5. **Cost not measured.** The bound above comes from reading the code, not from a measurement.
