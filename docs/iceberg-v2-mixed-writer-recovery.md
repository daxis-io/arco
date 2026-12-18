# Iceberg v2 mixed-writer recovery qualification

**Writer switch blocked.** An interrupted Arco REST commit with an open
publication permit can recover across a direct successor written by Arco.
A valid direct successor serialized by iceberg-rust 0.11.0 can leave the
same stale key returning HTTP 503 with `Retry-After: 600` across fresh
routers. The equal-sequence case reproduces a takeover availability defect.
Both retries record zero puts and deletes, leave the original marker in
progress, and preserve the visible successor. Exact retained evidence still
lets the retry recover an original commit that did publish.

Omitting an empty `properties` field previously caused a separate parse
failure. Before [PR #661](https://github.com/daxis-io/arco/pull/661), the REST
commit returned HTTP 500 (`missing field properties`) while parsing the
natural upstream bytes. With PR #661 applied, the commit path reads the same
bytes as an empty property map. The retry then reaches the same
equal-sequence takeover check and returns HTTP 503 with `Retry-After: 600`.
This qualification depends on PR #661 for that parse.

## Fixture and boundary

The [fixture](../crates/arco-iceberg/tests/commit_flow/mixed_writer.rs)
targets Arco `main` at `18ee9a3ad54443975df67c549dae4915027c0181`
with the reviewed runtime patch from
[PR #661](https://github.com/daxis-io/arco/pull/661) at
`e7ff54438c85ecca109b2800be8c4610241c23f8`. This base includes both
the [writer handoff fixture from #651](https://github.com/daxis-io/arco/pull/651)
and the [original recovery fixture from #659](https://github.com/daxis-io/arco/pull/659).
[ADR-047](adr/adr-047-table-format-protocol-libraries.md) keeps publication
and recovery with Arco when the metadata library changes.

- The fixture sends actual Axum requests through
  `POST /v1/arco/namespaces/sales/tables/orders` to seed a synthetic table,
  interrupt a property commit, and retry the same request and key. The
  existing race backend backdates the real marker and holds the REST
  task either just before the permit grant CAS or just after the pointer
  CAS and before receipt and marker finalization. The fixture cancels that
  task and builds fresh routers against the same scoped memory store.
- The alternative writer uses registry-pinned iceberg-rust 0.11.0
  to check the requirement, apply a property update, build v2 metadata,
  and serialize it directly. The fixture stores those exact bytes
  create-only and uses a version-matched pointer CAS in a fixture helper
  to install the upstream head. The REST handler executes the Arco seed,
  interrupted commit, control commits, and retries.
- The candidate round-trips through the pinned library and retains its
  history and exact predecessor location and timestamp. It keeps the UUID,
  table sequence, snapshot list, snapshot log and main ref. The fixture
  uses a placeholder manifest-list path for the seed snapshot. The
  interrupted and intervening commits change table properties only.
  The fixture covers metadata publication and recovery. Manifest and
  data-file reads and writes are outside the qualification.

## Results

| Interrupted attempt and intervening head | REST outcome and durable state |
| --- | --- |
| Unpublished, then Arco property commit (sequence 1 → 2) | HTTP 200. Retry retires the original permit, fences and publishes to an attempt-specific location at sequence 3, and commits a new marker identity. Replay returns the same response with zero recorded puts or deletes. |
| Unpublished, then natural upstream property commit (1 → 1) | Two HTTP 503 responses with `Retry-After: 600` and zero recorded puts or deletes. Pointer and storage version, marker identity and version, open permit, and exact metadata bytes are preserved. The retry reads the predecessor. An unrelated REST property commit with its own key succeeds on that same head. |
| Published before interruption, then natural upstream property commit (2 → 2) | HTTP 200 returns the original commit from its exact log entry. Recovery finalizes the original marker and writes its committed receipt, with zero recorded puts to the pointer or metadata objects. The pointer and its version stay on the upstream head. The next replay records zero puts or deletes. |
| Unpublished, then natural upstream removal of the sole property (1 → 1) | Two HTTP 503 responses with `Retry-After: 600` on fresh routers and zero recorded puts or deletes. The raw bytes omit `properties`, and parse as an empty map under PR #661. The failure is the equal-sequence check, not a parse error. Pointer and storage version, marker identity and version, open permit, exact metadata bytes and snapshot state are preserved. A REST property commit with its own key then succeeds on that head. Without PR #661 the same retry returns HTTP 500 with `missing field properties`. |
| Published once under K, then K's historical marker deleted and its publication proof pruned from the successor's log (synthetic), then K claimed afresh with an Open permit and an equal-sequence successor linking that claim's base (sequence 2 published, 3 unrelated, 3 pruned, 3 successor) | Two HTTP 503 responses with `Retry-After: 600` on fresh routers and zero recorded puts or deletes. The stale fresh claim keeps its marker identity, version and Open permit. The pointer, the successor bytes, snapshot state, and every stored object's path and version are unchanged. Setup steps are fixture-only, and the claim is backdated so the stale path is reached rather than the in-progress 503. |

The [direct-successor check](https://github.com/daxis-io/arco/blob/e7ff54438c85ecca109b2800be8c4610241c23f8/crates/arco-iceberg/src/commit.rs#L1176)
requires `predecessor.last_sequence_number < metadata.last_sequence_number`
even when both the pointer and retained log identify the same predecessor.
Sequence progress and metadata publication progress differ for this v2
property update. The exact-publication replay path resolves the original
attempt before the direct-successor check.

The equal-sequence HTTP 503 assertions characterize current behavior.
A change to successor validation that permits safe takeover in this schedule
must update those expectations and verify the new recovery outcome.

The pruned-history test guards the same sequence check from a different
history. Its setup deletes K's historical marker and removes the original
publication from the successor's metadata log. Those steps are synthetic
fixture writes, not a production path, and the fresh claim is backdated so
the retry reaches the stale-claim check. During fixture preparation, changing
only the sequence comparison from `>=` to `>` made the pruned-history and both
equal-sequence tests fail with HTTP 200.

The fixture covers one retained-history schedule per outcome on synthetic
memory storage. The omitted-properties row covers only removal of the sole
property from the natural iceberg-rust 0.11.0 serializer at sequence 1 → 1.
It does not cover other omitted fields, other library versions or other
writers. The pruned-history row covers one pruning shape, one dropped entry
and one equal-sequence successor. Its marker deletion, log pruning and claim
backdating are synthetic. Excluded: production retention and cleanup of
metadata logs and idempotency markers, and pruning schedules other than
dropping one non-head entry from one successor. Its 503 outcome
characterizes the current successor check. It does not show that takeover
is safe. The proven-replay and sequence-progress
controls are unchanged. Data-file writer handoff, provider recovery,
multi-table transactions and activation remain outside this qualification.

## Selected publication receipts

The internal `IcebergState::with_selected_publication_receipts` opt-in covers
fresh single-table REST commits. It defaults off and has no deployment setting.
The writer stages one create-only receipt after writing metadata. The metadata
pointer CAS selects the receipt's event ID and SHA-256 in the same write that
advances the metadata location. The receipt binds the table, permit and marker
attempt, key and request hashes, base and target locations, target bytes, and
the previous selected receipt reference.

The API accesses receipts through request-scoped storage at
`tenant={tenant}/workspace={workspace}/_catalog/iceberg_idempotency/{table_uuid}/publication/v1/{event_id}.receipt`.
The single-table route uses create-only PUT and direct versioned GET. Receipt
paths are derived from the scoped table UUID and typed event ID. The existing
marker GC processes `.json` markers and ignores these receipt objects. There is
no receipt cleanup or retention guarantee in this mode.

Replay starts from a pointer whose bytes and CAS version came from one backend
response. It follows at most 32 selected receipts, checking the table, digest
and metadata-location links. It skips the selected path while the pointer has a
pending transaction. The retry verifies the matching Publishing permit and
target metadata bytes, then uses a version-bound CAS to finalize the exact
in-progress marker. It returns the original metadata and projects the original
event ID. A fresh writer extends the selected suffix. An ordinary metadata
advance without participation, including a stale takeover, or committed
transaction finalization cuts coverage. A fence-only rewrite or an aborted
pending clear can preserve it.

Missing coverage provides no evidence of nonpublication. The existing
equal-sequence and stale-takeover rules still apply. The REST qualification
uses synthetic lost acknowledgements and a pruned metadata-log input to the
normal successor writer. It exercises Arco's route, scoped reads and writes,
and response recovery on test storage. Provider policy, recovery, and retention
remain separate qualification work.

## Reproduce

Run from the PR checkout with the repository's pinned Rust toolchain.
Use `cargo shared` in local worktrees that have the helper installed.

```sh
cargo test --locked -p arco-iceberg --all-features --test commit_flow mixed_writer
cargo test --locked -p arco-iceberg --all-features --test writer_switch_compat
cargo fmt --check -p arco-iceberg
git diff --check
```

The local refresh uses format and diff checks. The hosted Core Tests job
runs both fixture targets with
`cargo test --workspace --all-features --exclude arco-flow --exclude arco-api`
on GitHub's PR merge checkout. The run records the checked-out SHA. See
the [PR checks](https://github.com/daxis-io/arco/pull/661/checks) for outcomes.
