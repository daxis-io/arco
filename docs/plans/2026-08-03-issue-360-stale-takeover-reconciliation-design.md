# Issue #360 stale-takeover reconciliation design

Status: implemented in `crates/arco-iceberg/src/commit.rs`, with the nine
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

If the pointer fence conflicts, reload and resolve the pointer:

- It names the superseded marker attempt's exact metadata location: that
  attempt landed before the fence. Reconcile the key to `Committed` and return
  that committed response.
- It keeps the table state the takeover loaded (every field but `updated_at`
  matches): only another fence, or another write that changed nothing else,
  moved it, so no commit landed. The attempt whose fence won may still commit,
  though. If the takeover still owns K's marker, it fences again from the
  reloaded pointer at its version, up to three fence attempts in all. A
  takeover that no longer owns the marker answers 503 and leaves the key to
  the newer owner. See "Takeover chains".
- It names a newer metadata location whose file name carries K's hash
  (`{seq}-{key_hash}.metadata.json` or
  `{seq}-{key_hash}-{event_id}.metadata.json`): an attempt under K may have
  landed, but not one whose location the takeover holds. The takeover answers
  503 without caching a verdict and leaves its in-progress marker for that
  attempt to overwrite.
- Otherwise an unrelated commit landed, and the takeover caches the normal
  commit conflict.

Every lost fence increments `iceberg_cas_conflict_total` with
`operation="takeover_fence"`. A reconcile, and a lost fence to a commit the
takeover cannot attribute, log a warning.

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

## Takeover chains

A takeover can itself stall past the timeout between its marker CAS and its
fence, so a later retry (W3) can take K over from it (W2). W3 then holds only
W2's location, and its own fence can lose to a write that W2 or W1 makes:

- W2's late fence lands first. It keeps the table state, so W3 cannot tell it
  from any other fence, but W2 now holds the newest pointer version and could
  still commit under K. Caching a conflict would answer 409 for a key whose
  commit may land. W3 instead confirms that it still owns K's marker and
  fences again, which shuts W2 out: W2's commit CAS fails, and its stale
  marker version stops it from caching a verdict.
- W1 lands between W3's pointer load and its fence, while W2's fence is still
  held. The pointer names W1's location, which W3 does not hold. The location
  carries K's hash, so W3 answers 503 and caches nothing. W1's own finalize
  then overwrites W3's in-progress marker with its commit, and W2's late fence
  loses to W1's commit and reconciles to it, since W1's location is the one
  W2 superseded.
- W3's fence lands first and W2's late fence loses to it. The table state is
  unchanged, but K's marker belongs to W3, so W2 gives up with 503 instead of
  fencing again. Fencing again would shut out the key's owner and let a
  superseded attempt commit.

Only an attempt that still owns the marker fences again, and it does so after
every fence it loses to, so the key's current owner ends up holding the newest
fenced version unless it runs out of fence attempts (see Residual risk).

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
- The key-hash check after a lost fence is not a reconcile and records
  nothing. A file name proves neither which attempt wrote the file nor that it
  carries this request, so the takeover never finalizes `Committed` from it.
  It only declines to cache `Failed`: it answers 503 and leaves the key for an
  attempt that holds the location as provenance (the landed attempt itself,
  or the takeover that superseded it) to record.

## Relationship to the remediation ledger

The ledger proposed a backward-compatible, default-empty ordered set of
superseded candidate locations on `IdempotencyMarker`, appended on every
takeover, with a reconcile before every `Failed` write. The pointer fence
replaces that history. Once the marker owner's fence lands, no earlier attempt
can land, so a takeover whose fence lands, or loses to the attempt it
superseded, only has to recognize the one superseded location it replaced,
which it already holds. In a stalled takeover chain the fence can also lose to
a write from an attempt the takeover did not supersede directly (see
"Takeover chains"): a fence that kept the table state, which the owner answers
by fencing again, or a commit under K that the takeover cannot attribute,
which it answers with an uncached 503 rather than a cached failure. Neither
path needs the history. There is no marker schema change and no growing
history, and serialized markers decode exactly as before, which covers the
ledger's old-marker decode criterion.

## Rejected alternatives

- Re-reading the marker immediately before pointer CAS only narrows the race;
  takeover can still occur between that read and the pointer write.
- Recording every superseded metadata location would support failure-time
  reconciliation, but expands the durable marker schema with an unbounded
  attempt history. Once the marker owner's fence lands, older locations cannot
  land, and a takeover that loses its fence to an earlier attempt it cannot
  attribute caches no verdict, so no history is required.
- Reconciling only in the commit CAS conflict branch, with no fence, closes
  the reported interleaving with one fewer pointer write. It is weaker: every
  generation of attempts keeps the pre-fence version, so in a W1, W2, W3
  takeover chain W3 only knows W2's location, correctness depends on W1
  surviving to reconcile, and W2 writes an orphan metadata file before it
  finds out W1 landed.

## Invariants

1. Once the current marker owner's fence lands, no attempt that has lost the
   marker can publish its pointer. A superseded attempt's own late fence can
   still land before the owner's; the owner's fence then loses, and the owner
   fences again while it still owns the marker. An attempt that no longer owns
   the marker never fences again.
2. If the superseded writer wins before the fence, the takeover recognizes its
   exact metadata location and finalizes the shared idempotency key as
   `Committed`, never `Failed`.
3. The marker-ownership CAS happens before the pointer fence. Therefore an old
   writer fenced at the pointer cannot cache `Failed` with its stale marker
   version.
4. The takeover uses its last fence's returned pointer version for its later
   commit CAS; aside from `updated_at`, a fence does not change table
   metadata, snapshots, refs, pending state, or update source. A takeover
   fences again only from a pointer that keeps the table state it loaded, so
   its base metadata and validated requirements still hold.
5. An attempt whose pointer CAS landed records `Committed` for its request,
   unless the marker is already `Committed`.
6. Replays of the idempotency key return the committed metadata response after
   any attempt under the key wins.
7. After a lost fence, a takeover caches `Failed` only when the table state
   changed and the pointer's location neither is the superseded attempt's nor
   carries K's hash. A lost fence to a write that kept the table state, or to
   a location that carries K's hash, answers 503 and caches nothing.

## Acceptance criteria and tests

The tests drive `CommitService` calls through a gated memory backend that
backdates the original claim (and, for a chain, the first takeover's marker),
holds and releases writes in a fixed order, and records each fence write with
its outcome. Every wait is bounded, so a regression fails with a named step
instead of hanging. Each row names the `RaceMode` and the test.

| Criterion | Test in `commit_flow.rs` |
|---|---|
| (Ledger) W2 takes over K, W1 wins the pointer, W1 loses marker finalization, W2 loses its pointer write, and the final marker and every replay of K return W1's committed location | `OriginalWinsBeforeFence`, `test_stale_takeover_reconciles_original_writer_that_wins_pointer_race`: both W1 and W2 return W1's location, W2's fence is byte-distinct, keeps the table state and is rejected, and W2 writes no metadata file of its own |
| (Ledger) A control interleaving with an unrelated pointer winner remains a conflict | `UnrelatedWriterWinsBeforeFence`, `test_stale_takeover_keeps_conflict_when_unrelated_writer_wins_pointer`: W2 returns 409, K's marker caches 409, a replay returns the cached 409, and the pointer names the unrelated commit |
| (Ledger) Marker-finalization conflicts after a successful pointer CAS use the same reconciliation path | `TakeoverFailsBeforeFence`, `test_stale_takeover_original_writer_reconciles_when_takeover_fails_before_fence`: W2's fence fails with an injected storage error, W1's pointer CAS lands, and W1 reconciles the marker W2 left in progress. `UnrelatedWriterLandsOnOriginal`, `test_stale_takeover_cached_conflict_is_replaced_by_landed_original_writer`: an unrelated commit lands on top of W1's before W2 fences, W2 caches 409 (residual risk 1), and W1 replaces that cached failure with its commit. `OriginalWinsBeforeFence` also requires W1's reconcile. |
| (Ledger) Old serialized markers decode and follow the existing path | No schema change. The existing `test_stale_marker_takeover_uses_fresh_metadata_location_when_orphan_exists` also covers a successful fence followed by the commit CAS. |
| Once the fence lands, the superseded writer cannot publish or cache a verdict | `FenceLandsFirst`, `test_stale_takeover_fence_blocks_superseded_writer_pointer_cas`: W1's pointer CAS fails, W1 returns 503 without writing the marker, and W2 commits its own attempt |
| A takeover whose fence loses to the landed commit records the key itself when the original writer never finalizes | `OriginalStallsAfterPointerCas`, `test_stale_takeover_records_landed_commit_while_original_writer_stalls`: while W1 is held after its pointer CAS, W2 returns W1's location and finalizes K as `Committed`, and a replay returns it; the released W1 returns its location and leaves the marker unchanged |
| A takeover that loses its fence to a superseded takeover's late fence fences again and commits | `SupersededTakeoverFencesLate`, `test_stale_takeover_fences_again_when_superseded_takeover_fences_late`: W3 commits its own attempt, the fences are applied, rejected and applied again, and W2 and W1 return 503 without caching a verdict |
| A superseded takeover does not fence again | `NewerTakeoverFencesFirst`, `test_superseded_stale_takeover_does_not_fence_again_after_losing_the_key`: W2's fence loses to W3's, W2 returns 503 without a second fence, and W3 commits |
| A takeover does not cache a conflict for a commit under its key that it cannot attribute | `OriginalLandsMidChain`, `test_stale_takeover_does_not_cache_conflict_when_original_lands_mid_chain`: W3 returns 503 and leaves K in progress, W1 records its commit, and W2's late fence reconciles to it |

Before the fix, `OriginalWinsBeforeFence`, `FenceLandsFirst` and
`TakeoverFailsBeforeFence` fail and `UnrelatedWriterWinsBeforeFence` passes.
With the fence alone and no original-writer reconcile, the first and last of
those still fail on W1's 503. If every lost fence caches the conflict (no
second fence and no key-hash check), `SupersededTakeoverFencesLate` and
`OriginalLandsMidChain` fail on W3's 409. The other three modes each fail when
the path they cover is removed: the takeover's own `Committed` write, the
original writer's overwrite of a cached `Failed` marker, and the ownership
check before fencing again.

## Residual risk

1. Double-failure window. If W1 dies after its pointer CAS and W2 dies or
   errors in its window between marker CAS and fence, nothing records W1's
   landed location, and a later takeover may re-apply the request or cache a
   failure. If a third commit lands on top of W1's in that window, W2 sees a
   location it cannot attribute and caches 409 whether or not W1 survives. A
   surviving W1 then repairs the marker (`UnrelatedWriterLandsOnOriginal`),
   but W2's client has already received 409. In a takeover chain, a landed
   location that carries K's hash leaves K in progress until an attempt that
   holds the location records it: the landed attempt itself, or the takeover
   that superseded it once its late fence loses. If all of them die, a later
   takeover re-applies the request, as in the next item.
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
4. Fence attempts are bounded. A takeover that loses three fences in a row to
   writes that keep the table state answers 503 without caching a verdict,
   and its in-progress marker answers replays with 503 until the attempt whose
   fence won records the key or the marker goes stale. This needs several
   stalled attempts racing on one table at once.
5. The fence depends on distinct bytes. A future pointer serialization change
   that drops `updated_at` or truncates its precision would silently disable
   the fence on stores with content-derived version tokens. The memory backend
   cannot catch a no-op fence because it bumps the version on every write, so
   the tests assert that every fence advances `updated_at` and preserves every
   other field.
6. Each stale takeover adds one pointer write, and one more each time it
   fences again. A concurrent unrelated writer that holds the pre-fence
   version loses with a 409, the same contention outcome as losing to any
   other commit, and `loadTable` clients see the pointer's version token
   change and reload in full.

## Storage access

Fences, including a takeover fencing again, are version-match overwrites of
the Iceberg table pointer by the API. Both reconciles, and the ownership check
before a takeover fences again, read the idempotency marker, and the
reconciles overwrite it by version match. The storage access contract already
records these operations for the API on both families, so it is unchanged.

## Verification

- `cargo test -p arco-iceberg --all-features --test commit_flow -- takeover`
  runs the nine interleavings and the existing orphan takeover test;
  repeating it 25 times stays green.
- `cargo test -p arco-iceberg --all-features --lib -- commit::` covers the
  key-hash file-name match and the table-state comparison.
- `cargo test -p arco-iceberg --all-features --test commit_flow`, plus the
  `reconciliation_tests`, `governed_locations` and `audit_wiring` targets.
- `cargo clippy -p arco-iceberg --all-targets --all-features -- -D warnings`
  and `cargo fmt --all --check`.
