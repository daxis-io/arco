# Issue #360 stale-takeover reconciliation design

Status: implemented in `crates/arco-iceberg/src/commit.rs`, with the four
interleavings below in `crates/arco-iceberg/tests/commit_flow.rs`.

## Problem

An Iceberg commit attempt (W1) claims the idempotency marker for key K and
stalls past the 10-minute in-progress timeout. A retry with K (W2) takes the
marker over, but W1 still holds a pointer version that is valid. If W1 then
wins the pointer CAS, its commit is live, yet:

- W2 loses its own pointer CAS and caches `Failed{409}` for K, so every replay
  of K returns 409 for a commit that is visible in the table;
- W1's marker finalize conflicts with W2's marker and W1 returns 503.

## Decision

Treat stale-marker takeover as a two-object ownership handoff:

1. CAS the stale `InProgress` marker to the new attempt.
2. CAS the table pointer with the same table state and a strictly later
   `updated_at`, at the pointer version the takeover observed. Advancing the
   timestamp makes the serialized value distinct, so version tokens derived
   from the content (such as an `ETag`) change too. Stores that issue a new
   version on every write need no help, but an identical rewrite on a
   content-derived token would leave the old token valid and fence nothing.

If the pointer fence succeeds, its new object version becomes the takeover's
expected version for the eventual commit CAS. Every older writer still holds
the pre-fence version and is therefore fenced out.

If the pointer fence conflicts, reload and resolve the pointer. When it now
references the superseded marker attempt's exact metadata location, reconcile
the key to `Committed` and return that committed response. Otherwise the
pointer changed for an unrelated reason and the takeover caches the normal
commit conflict. A fence conflict increments `iceberg_cas_conflict_total` with
`operation="takeover_fence"`, and a reconcile logs a warning.

## Original-writer reconciliation

When an attempt's own pointer CAS has succeeded and its marker finalize then
conflicts, the attempt reloads the marker instead of returning 503. If the
marker records the same request and is not `Committed` (an in-progress marker
left by a takeover, or a failure a takeover cached), the attempt retries the
finalize at the reloaded version, recording its own landed location, for a
bounded number of attempts. A `Committed` marker is never replaced, and a
marker for a different request is left alone.

This finalize may only run once the commit is proven live: after the
attempt's own pointer CAS succeeded, or from the takeover's fence-conflict
reconcile after it saw the superseded location on the pointer. A `Failed`
verdict for a request whose commit landed is false by definition, so
overwriting it cannot report a commit that did not happen.

Effect: in the #360 race the original writer returns 200 instead of 503. A
takeover that crashes or errors between its marker CAS and its fence no longer
leaves an `InProgress` marker that hides the original writer's landed commit,
provided the original writer survives.

## How each reconcile meets the proof rule

The remediation ledger (`docs/reports/2026-08-01-open-issue-remediation-ledger.md`,
#360) requires more than a filename-hash match: success needs membership in
marker-owned candidate provenance plus readable metadata.

- Takeover fence-conflict reconcile. The candidate is the exact
  `metadata_location` of the superseded marker that the takeover read and
  then replaced with its marker CAS. It is held in memory from that marker,
  never derived from the key hash. The resolved pointer must name exactly that
  location, and the takeover reads the metadata file it names to build the
  committed response before it finalizes the marker.
- Original-writer reconcile. The candidate is the writer's own marker
  location, proven live by the writer's own successful pointer CAS. The writer
  wrote that metadata file create-only before the CAS, and returns the
  metadata it serialized.
- The existing pre-takeover reconcile (unchanged) compares the resolved
  pointer location with the existing marker's own location and reads that
  metadata.

## Relationship to the remediation ledger

The ledger proposed a backward-compatible, default-empty ordered set of
superseded candidate locations on `IdempotencyMarker`, appended on every
takeover, with a reconcile before every `Failed` write. The pointer fence
replaces that history: after a successful fence no earlier attempt can land,
so a takeover only has to recognize the one superseded location it replaced,
which it already holds. There is no marker schema change and no growing
history, and serialized markers decode exactly as before, which covers the
ledger's old-marker decode criterion.

## Rejected alternatives

- Re-reading the marker immediately before pointer CAS only narrows the race;
  takeover can still occur between that read and the pointer write.
- Recording every superseded metadata location would support failure-time
  reconciliation, but expands the durable marker schema with an unbounded
  attempt history. The pointer fence makes older locations unable to land, so
  no history is required.
- Reconciling only in the commit CAS conflict branch, with no fence, closes
  the reported interleaving with one fewer pointer write. It is weaker: every
  generation of attempts keeps the pre-fence version, so in a W1, W2, W3
  takeover chain W3 only knows W2's location, correctness depends on W1
  surviving to reconcile, and W2 writes an orphan metadata file before it
  finds out W1 landed.

## Invariants

1. After a successful takeover fence, no writer using an earlier marker epoch
   can publish its pointer.
2. If the superseded writer wins before the fence, the takeover recognizes its
   exact metadata location and finalizes the shared idempotency key as
   `Committed`, never `Failed`.
3. The marker-ownership CAS happens before the pointer fence. Therefore an old
   writer fenced at the pointer cannot cache `Failed` with its stale marker
   version.
4. The takeover uses the fence's returned pointer version for its later commit
   CAS; aside from `updated_at`, the fence does not change table metadata,
   snapshots, refs, pending state, or update source.
5. An attempt whose pointer CAS landed records `Committed` for its request,
   unless the marker is already `Committed`.
6. Replays of the idempotency key return the committed metadata response after
   either writer wins.

## Acceptance criteria and tests

The tests drive two `CommitService` calls through a gated memory backend that
backdates W1's claim, holds and releases writes in a fixed order, and records
each fence write with its outcome. Every wait is bounded, so a regression
fails with a named step instead of hanging.

| Ledger criterion | Test in `commit_flow.rs` |
|---|---|
| W2 takes over K, W1 wins the pointer, W1 loses marker finalization, W2 loses its pointer write, and the final marker and every replay of K return W1's committed location | Mode A, `test_stale_takeover_reconciles_original_writer_that_wins_pointer_race`: both W1 and W2 return W1's location, W2's fence is byte-distinct, keeps the table state and is rejected, and W2 writes no metadata file of its own |
| A control interleaving with an unrelated pointer winner remains a conflict | Mode C, `test_stale_takeover_keeps_conflict_when_unrelated_writer_wins_pointer`: W2 returns 409, K's marker caches 409, a replay returns the cached 409, and the pointer names the unrelated commit |
| Marker-finalization conflicts after a successful pointer CAS use the same reconciliation path | Mode D, `test_stale_takeover_original_writer_reconciles_when_takeover_fails_before_fence`: W2's fence fails with an injected storage error, W1's pointer CAS lands, and W1 reconciles the marker W2 left in progress. Mode A also requires W1's reconcile. |
| (Fence) once the fence lands, the superseded writer cannot publish or cache a verdict | Mode B, `test_stale_takeover_fence_blocks_superseded_writer_pointer_cas`: W1's pointer CAS fails, W1 returns 503 without writing the marker, and W2 commits its own attempt |
| Old serialized markers decode and follow the existing path | No schema change. The existing `test_stale_marker_takeover_uses_fresh_metadata_location_when_orphan_exists` also covers a successful fence followed by the commit CAS. |

Before the fix, modes A, B and D fail and mode C passes. With the fence alone
and no original-writer reconcile, modes A and D still fail on W1's 503.

## Residual risk

1. Double-failure window. If W1 dies after its pointer CAS and W2 dies or
   errors in its window between marker CAS and fence, nothing records W1's
   landed location, and a later takeover may re-apply the request or cache a
   failure. The same holds if a third commit lands on the pointer in that
   window and W1 does not survive: W2 sees an unrelated location and caches
   409. If W1 survives, its reconcile repairs the marker, but W2's client has
   already received 409.
2. Pre-existing single-crash variant, unchanged here and tracked separately:
   the original writer dies after its pointer CAS, another commit lands on top,
   and a retry after the timeout takes over. The pre-takeover reconcile only
   compares the current location, so the takeover re-applies the request, or
   caches a 409 if its requirements no longer hold. A fix needs ancestry
   detection: membership of the marker's location in the current metadata log
   plus readable metadata.
3. Marker-versus-response divergence when a takeover re-applies. In the
   variant above, if W1 is still alive but slow between its pointer CAS and
   its marker finalize, the takeover fences successfully (the pointer has
   moved on, so there is no conflict) and re-applies the request. If W1 then
   finalizes while the takeover's marker is still `InProgress`, the marker
   records W1's location while the takeover returns its own location to its
   client, and replays return W1's. The double application already happens
   without this change; the change only decides which of two landed locations
   the key records.
4. The fence depends on distinct bytes. A future pointer serialization change
   that drops `updated_at` or truncates its precision would silently disable
   the fence on stores with content-derived version tokens. The memory backend
   cannot catch a no-op fence because it bumps the version on every write, so
   the tests assert that the fence advances `updated_at` and preserves every
   other field.
5. Each stale takeover adds one pointer write. A concurrent unrelated writer
   that holds the pre-fence version loses with a 409, the same contention
   outcome as losing to any other commit, and `loadTable` clients see the
   pointer's version token change once and reload in full.

## Storage access

The fence is a version-match overwrite of the Iceberg table pointer by the
API, and both reconciles read the idempotency marker and overwrite it by
version match. The storage access contract already records these operations
for the API on both families, so it is unchanged.

## Verification

- `cargo test -p arco-iceberg --all-features --test commit_flow -- takeover`
  runs the four interleavings and the existing orphan takeover test; repeating
  it 25 times stays green.
- `cargo test -p arco-iceberg --all-features --test commit_flow`, plus the
  `reconciliation_tests`, `governed_locations` and `audit_wiring` targets.
- `cargo clippy -p arco-iceberg --all-targets --all-features -- -D warnings`
  and `cargo fmt --all --check`.
