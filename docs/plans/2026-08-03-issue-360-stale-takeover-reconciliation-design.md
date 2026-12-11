# Issue #360 stale-takeover reconciliation design

Status: implemented in `crates/arco-iceberg/src/commit.rs`, with the
interleavings below in `crates/arco-iceberg/tests/commit_flow.rs`. The
single-crash variant, issue #526, is covered in "Covered commits (#526)".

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

If the pointer fence conflicts, reload and resolve the pointer, and settle the
first of these that holds:

- It names the superseded marker attempt's exact metadata location. That
  attempt landed before the fence. Reconcile the key to `Committed` and return
  that committed response.
- It names a newer metadata location whose file name carries K's hash
  (`{seq}-{key_hash}.metadata.json` or
  `{seq}-{key_hash}-{event_id}.metadata.json`): an attempt under K may have
  landed, but not one whose location the takeover holds. The takeover answers
  503 without caching a verdict and leaves its in-progress marker for that
  attempt to overwrite.
- The metadata log of the metadata file it names lists the superseded
  location exactly (#526). Newer commits cover that attempt's commit, which
  landed before the fence. If a later entry of that log carries K's hash, a
  later attempt under K committed on top: answer 503 and leave K to it, as
  above. Otherwise reconcile the key as above. This comes after the key-hash
  check of the pointer and before the ownership check below (see "Covered
  commits (#526)").
- A later takeover owns K's marker, or K was settled: the takeover answers
  503 and leaves the key alone. A fence now would shut out the key's owner.
  See "Takeover chains".
- Otherwise the takeover fences again from the reloaded pointer at its
  version, up to three fence attempts in all. Either a write that kept the
  table state (every field but `updated_at` matches, as after another
  takeover's fence) or a commit moved the pointer. Once a fence lands, the
  takeover commits against it if the fenced pointer keeps the table state the
  takeover loaded, and otherwise caches the normal commit conflict.

A takeover never caches a conflict on a lost fence. Its first fence is at
the version it loaded, and a superseded attempt can hold a newer one (see
"Superseded attempts that hold a newer pointer"). Every earlier attempt
loaded its pointer before the takeover's marker CAS, and so before the
reload, so once a fence on the reloaded pointer lands none of them can land.
An earlier takeover's late fence can still land first; the next fence then
loses and is settled the same way (see "Takeover chains").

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
marker for a different request is left alone. A marker that is gone, as after
idempotency GC removed it, is created again, create-only, as `Committed`, so
that replays return the commit instead of applying the request again; if
another attempt claims K first, the create-only claim reads that marker, and
the attempt treats it as above (#526).

This finalize may only run once the commit is proven live: after the
attempt's own pointer CAS succeeded, or from a reconcile that found the
marker's location in the pointer's history, before a takeover or after its
lost fence (see "Covered commits (#526)"). A `Failed` verdict for a request
whose commit landed is false by definition, so overwriting it cannot report a
commit that did not happen.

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
- W1 lands while W2's fence is held, and W3 loads the pointer only after
  that. W3 holds only W2's location, so it takes K over and commits on top of
  W1's commit, applying the request again (residual risk 1). W2's late fence
  then loses. If the pointer names W3's location, which carries K's hash, W2
  answers 503 and leaves K to W3, although the metadata log of W3's metadata
  file lists W1's location. If another commit has landed on top of W3's, the
  metadata log of the file the pointer names lists W1's location and, after
  it, W3's, and W2 answers 503 the same way, whether or not W3 has recorded
  its commit yet. Either way K, W3 and every replay agree on W3's location.
- W1 lands while W2's fence is held, and W3 takes K over from W2 after that.
  If W2's late fence loses before W3 commits, nothing in the table's history
  shows W3's attempt. W2 finds W1's location on the pointer or in the
  metadata log and records W1's commit over W3's in-progress marker,
  although W3 owns K (see "Covered commits (#526)"). If W3 has died, K
  answers with W1's commit, as it should. If W3 lives, it may commit the
  request again and answer with its own location while K answers with W1's
  (residual risk 1).

Only an attempt that still owns the marker fences again, and it does so after
every lost fence that it does not settle by recording the superseded commit
or answering 503, so the key's current owner ends up holding the newest
fenced version unless it runs out of fence attempts (see Residual risk).

## Superseded attempts that hold a newer pointer

A takeover can load the pointer before the attempt it supersedes does. W2
loads the pointer and stalls before it claims K. An unrelated commit lands.
W1, a retry with K, loads the newer pointer, claims K and stalls before its
pointer CAS. W2 then finds W1's marker stale and takes it over. This needs
two stalls past the in-progress timeout, or that much clock skew between API
replicas, since staleness compares the claimer's `started_at` with the
takeover's clock.

W2's fence, at the version W2 loaded, loses to the unrelated commit while W1
still holds the current version. Caching a conflict at that point would let
W1 land under K beside a cached 409. W2 instead fences the reloaded pointer
while it still owns K. Once that fence lands, W1's pointer CAS fails, and W2
caches the conflict its own commit CAS would have hit. If W1 lands first,
W2's fence of the reloaded pointer loses to it, and W2 records W1's commit as
for any superseded attempt.

## Covered commits (#526)

W1 claims K, its pointer CAS lands, and it dies before it records K. Another
commit lands on top of W1's. A retry with K (W2) arrives after the
in-progress timeout. The pre-takeover reconcile used to compare only the
current pointer location with the marker's, so W2 did not see W1's commit. It
took K over and applied the request a second time, or cached a 409 when the
request's requirements no longer held, as they usually do once the request
itself has landed.

Both reconciles that compare a marker's location with the pointer now compare
it with the pointer's history: the effective metadata location, and the
metadata log of the metadata file at that location. Every commit, single-table
or multi-table, copies the log from its base metadata and appends the location
of the pointer it replaced, and Arco never trims the log. The log of the
current metadata file therefore lists every location a pointer published since
the table was created or registered, and reading that one file answers the
question; no earlier metadata file is walked. Only an exact entry for the
location the marker records counts.

- Pre-takeover reconcile. Before the staleness check and the marker CAS, an
  attempt that finds K's marker `InProgress` for its own request reloads the
  pointer. If the pointer's history includes the marker's location, it records
  that commit for K and returns it. A client that retries within seconds of a
  failed request, while the marker is still fresh, therefore gets the commit
  instead of a 503. The reconcile reuses the base metadata it already loaded
  when the reloaded pointer names the same file, and otherwise reads the one
  file the reloaded pointer names. The reload matters: a commit that lands
  between the attempt's pointer load and its claim is recognized here, before
  any marker CAS or fence.
- Fence-conflict reconcile. After a lost fence, the takeover checks whether
  the reloaded pointer names the superseded location, then whether it names a
  newer location that carries K's hash, and only then the metadata log, with
  the same reuse rule, before the ownership check and a second fence. The
  metadata log covers a third commit that lands on top of W1's between W2's
  pointer load and its fence, which used to make W2 fence that commit and
  cache a 409. A newer location that carries K's hash on top of W1's commit,
  on the pointer or in that log after W1's location, is a later attempt
  under K, so the request has landed twice (see residual risk 1). That
  attempt records its own location for K, and W2 recording W1's location as
  well would answer the request with two locations: W2 would overwrite the
  later attempt's in-progress marker, or return W1's location while K names
  the later one. So W2 answers 503 for such a location on the pointer before
  it reads the log, and for one listed after W1's location instead of
  recording W1's commit.
- The metadata log comes before the ownership check on purpose. A later
  takeover W3 that owns K holds only W2's location, so it cannot find W1's
  commit. If W3 dies, W2 is the only attempt left that can record that
  commit: with ownership checked first, W2 would answer 503, K would stay in
  progress under W3's marker, and a retry after the in-progress timeout would
  apply the request again. The cost falls on a W3 that lives and has not
  committed when W2 records W1's commit over its in-progress marker. Nothing
  in the table's history shows W3's attempt yet, so no check of W2's can
  leave K to it, and W3 may then commit the request again and answer with its
  own location while K answers with W1's (residual risk 1).

Ordering against the marker CAS and the fence:

- The pre-takeover reconcile runs while the marker still names W1's location.
  If W2 fails there, on a read error or a crash, the marker, and with it the
  provenance, is still in place for the next retry. A check that ran only
  after the marker CAS would lose the location if the takeover died before
  recording it.
- A check before the marker CAS can prove a landing but cannot rule one out,
  since W1 may still land after it. The fence covers that. A takeover commits
  its own attempt or caches a conflict only against a pointer state its own
  fence landed on, and it has checked the history of every such state. Its
  first fence lands at the version it loaded, so no pointer write happened
  after that load, and the state is the one the pre-takeover reconcile checked
  after the claim. A fence of a reloaded pointer lands on the state the
  fence-conflict reconcile checked just before it; if that fence loses too,
  the next reload is checked in turn. An attempt that had not landed by then
  can no longer land. A takeover therefore never applies the request again, or
  caches a conflict, while the history of the pointer state it fenced includes
  the superseded commit.

Recording: both reconciles record through one path. The response is read from
the metadata file at the marker's location, and the key is finalized
`Committed` to it with the bounded retry of the original-writer reconcile: a
`Committed` marker is kept, a marker for another request is left alone, an
in-progress or failed marker for the same request is replaced, and a marker
that is gone is created again, create-only; if another attempt claims K
first, its marker is treated the same way. The commit is proven live, so
neither the replacement nor the new marker can report a commit that did not
happen. The pre-takeover reconcile used to ignore a conflicting finalize and
return 200; it now retries, and answers 503 without a verdict when another
request holds the key and has not committed, as the original writer does.
When the marker was gone, as after idempotency GC removed it, it used to
return 200 and leave K without a marker, and the original writer and the
fence-conflict reconcile answered 503, so the client's next retry claimed K
afresh and applied the request again; all three now create the marker
again. The claim has already rejected a marker that records another request
before any reconcile runs.

The committed receipt names the location the commit's pointer CAS replaced as
its previous location, and the commit's snapshot. For a commit on the pointer
both come from the pointer, and for a covered commit the previous location is
the marker's base location, which is the pointer W1's CAS replaced, and the
snapshot comes from W1's metadata file. W1's own receipt (step 10) names the
same previous location and snapshot. Receipts are create-only, and each key
carries the UTC date of its write, so within a UTC day the first receipt
written for a commit stands; a reconcile on a later day adds a second
receipt for the same commit under that day, with the same previous location
and snapshot. Step 10 used to name the location before that one, so a
receipt W1 wrote before it died was wrong.

Cost: a retry whose pointer did not move since it loaded it reuses that base
metadata, so the check reads nothing extra. It reads one metadata file when
the pointer moved between the load and the reload, and one per lost fence,
at most three. Looking for a later attempt under K reads the same log.

This resolves the single-crash variant and the marker-versus-response
divergence that the residual risks listed before #526: a covered commit is
recorded instead of applied again, so a slow W1 and the retry both return
W1's location. The check's own limits are residual risk 2.

## How each reconcile meets the proof rule

The remediation ledger (`docs/reports/2026-08-01-open-issue-remediation-ledger.md`,
#360) requires more than a filename-hash match: success needs membership in
marker-owned candidate provenance plus readable metadata.

- Takeover fence-conflict reconcile. The candidate is the exact
  `metadata_location` of the superseded marker that the takeover read and
  then replaced with its marker CAS. It is held in memory from that marker,
  never derived from the key hash. The resolved pointer must name exactly that
  location, or, when it names no newer location that carries K's hash, the
  metadata log of the metadata file it names must list exactly that location
  and no later location that carries K's hash (#526). The takeover reads the
  metadata file at the candidate location to build the committed response
  before it finalizes the marker.
- Original-writer reconcile. The candidate is the writer's own marker
  location, proven live by the writer's own successful pointer CAS. The writer
  wrote that metadata file create-only before the CAS, and returns the
  metadata it serialized.
- Pre-takeover reconcile. The candidate is the exact location of the
  in-progress marker this attempt's claim read, for its own request. The
  resolved pointer must name it, or the metadata log of the metadata file it
  names must list it (#526), and the attempt reads the metadata file at the
  candidate location before it finalizes the marker.
- A metadata log entry counts as history because Arco's commits build the
  log: each copies the log of its base metadata and appends the location of
  the pointer it replaced, a location a pointer published. A registered table
  starts from the log of the file it imports (residual risk 2). Only the
  candidate's own attempt creates the candidate file: the claimer writes its
  `{seq}-{key_hash}` file create-only, and a takeover's file name carries its
  own event ID. Only that attempt publishes the location, so an entry naming
  the candidate means its pointer CAS landed.
- The key-hash checks after a lost fence, of the pointer and of the log
  entries after the superseded location, are not reconciles and record
  nothing. A file name proves neither which attempt wrote the file nor that
  it carries this request, so the takeover never finalizes `Committed` from
  it. It only declines to cache `Failed` or to record the superseded commit:
  it answers 503 and leaves the key for an attempt that holds the location
  as provenance (the landed attempt itself, the takeover that superseded it,
  or a retry that reads that takeover's marker) to record.

## Relationship to the remediation ledger

The ledger proposed a backward-compatible, default-empty ordered set of
superseded candidate locations on `IdempotencyMarker`, appended on every
takeover, with a reconcile before every `Failed` write. The pointer fence
replaces that history. Once a fence by the marker owner lands, no earlier
attempt can land, and the owner caches a failure only after such a fence, so
it only has to recognize the one superseded location it replaced, which it
already holds. A lost fence leaves four cases. The superseded attempt
landed, which the takeover recognizes on the pointer or in the metadata log
of the pointer's metadata file. A commit under K landed that the takeover
cannot attribute, on the pointer or in that log after the superseded
location (see "Takeover chains"), which it answers with an uncached 503
rather than a cached failure or a record of the superseded commit. A later
takeover owns K, and this one answers 503 and leaves K to it. Any other
write moved the pointer, and the owner fences again. None of them needs the
history. There is no marker
schema change and no growing history, and serialized markers decode exactly
as before, which covers the ledger's old-marker decode criterion.

## Rejected alternatives

- Re-reading the marker immediately before pointer CAS only narrows the race;
  takeover can still occur between that read and the pointer write.
- Recording every superseded metadata location would support failure-time
  reconciliation, but expands the durable marker schema with an unbounded
  attempt history. Once the marker owner's fence lands, older locations cannot
  land. A takeover caches a failure only after its own fence has landed, and
  one that loses its fence to an earlier attempt it cannot attribute caches
  no verdict, so no history is required.
- Reconciling only in the commit CAS conflict branch, with no fence, closes
  the reported interleaving with one fewer pointer write. It is weaker: every
  generation of attempts keeps the pre-fence version, so in a W1, W2, W3
  takeover chain W3 only knows W2's location, correctness depends on W1
  surviving to reconcile, and W2 writes an orphan metadata file before it
  finds out W1 landed.

## Invariants

1. Once the current marker owner's fence lands, no attempt that has lost the
   marker can publish its pointer. Before that, a superseded attempt's own
   late fence, or a commit after which a superseded attempt loaded the
   pointer, can move the pointer past the version the owner fences. The
   owner's fence then loses, and the owner fences the reloaded pointer while
   it still owns the marker. An attempt that no longer owns the marker never
   fences again.
2. If the superseded writer wins before the fence, the takeover recognizes its
   exact metadata location, on the pointer or in the metadata log of the
   pointer's metadata file, and finalizes the shared idempotency key as
   `Committed`, never `Failed`. The exceptions are a pointer that names a
   newer location carrying K's hash and a metadata log that lists one after
   the superseded location: a later attempt under K committed on top, and the
   takeover answers 503 and leaves K to that attempt.
3. The marker-ownership CAS happens before the pointer fence. Therefore an old
   writer fenced at the pointer cannot cache `Failed` with its stale marker
   version.
4. The takeover commits only against a fenced pointer that keeps the table
   state it loaded, using that fence's returned version for its commit CAS,
   so its base metadata and validated requirements still hold. Aside from
   `updated_at`, a fence does not change table metadata, snapshots, refs,
   pending state, or update source.
5. An attempt whose pointer CAS landed records `Committed` for its request,
   unless the marker is already `Committed` or records another request. A
   marker that is gone is created again, create-only.
6. Replays of the idempotency key return the committed metadata response after
   any attempt under the key wins.
7. A takeover never caches `Failed` on a lost fence. It caches the conflict
   only after a fence of its own has landed on the pointer it reloaded while
   it owned K, and only when that pointer's table state differs from the one
   it loaded. A lost fence to a location that carries K's hash, a lost fence
   to a pointer whose metadata log lists one after the superseded location, a
   lost fence after a later takeover won K when the history does not show the
   superseded commit, and running out of fence attempts answer 503 and cache
   nothing.
8. An attempt that finds K's marker in progress for its own request records
   that marker's commit, before the staleness check and any marker CAS, when
   the pointer it reloads after its claim, or the metadata log of the
   metadata file that pointer names, includes the marker's location. A
   takeover commits its own attempt or
   caches a conflict only against a pointer state its fence landed on and
   whose history it checked for the superseded location (#526).

## Acceptance criteria and tests

The tests drive `CommitService` calls through a gated memory backend that
backdates the original claim (and, for a chain, the first takeover's marker),
holds and releases writes (and, in three modes, the takeover's base-metadata
read) in a fixed order, and records each fence write with its outcome. The
fresh-marker tests rewrite the claim with a current start time, so the retry
finds it within the in-progress timeout. A
pointer write that republishes a location the table already held is a fence,
and it is compared with the pointer state stored at the version it expects.
Every wait is bounded, so a regression fails with a named step instead of
hanging. Each row names the `RaceMode` and the test.

| Criterion | Test in `commit_flow.rs` |
|---|---|
| (Ledger) W2 takes over K, W1 wins the pointer, W1 loses marker finalization, W2 loses its pointer write, and the final marker and every replay of K return W1's committed location | `OriginalWinsBeforeFence`, `test_stale_takeover_reconciles_original_writer_that_wins_pointer_race`: both W1 and W2 return W1's location, W2's fence is byte-distinct, keeps the table state and is rejected, and W2 writes no metadata file of its own |
| (Ledger) A control interleaving with an unrelated pointer winner remains a conflict | `UnrelatedWriterWinsBeforeFence`, `test_stale_takeover_keeps_conflict_when_unrelated_writer_wins_pointer`: W2's fence loses to the unrelated commit and its fence of the reloaded pointer lands, then W2 returns 409, K's marker caches 409, a replay returns the cached 409, and the pointer names the unrelated commit |
| (Ledger) Marker-finalization conflicts after a successful pointer CAS use the same reconciliation path | `TakeoverFailsBeforeFence`, `test_stale_takeover_original_writer_reconciles_when_takeover_fails_before_fence`: W2's fence fails with an injected storage error, W1's pointer CAS lands, and W1 reconciles the marker W2 left in progress. `OtherRequestReclaimsKey`, `test_landed_attempt_replaces_a_conflict_cached_for_its_request`: while W1 is held at its pointer CAS, a conflict is cached for K's own request, as a takeover in a chain can cache one; W1's commit lands and W1 replaces that cached failure with its commit. `OriginalWinsBeforeFence` also requires W1's reconcile. |
| (Ledger) Old serialized markers decode and follow the existing path | No schema change. The existing `test_stale_marker_takeover_uses_fresh_metadata_location_when_orphan_exists` also covers a successful fence followed by the commit CAS. |
| Once the fence lands, the superseded writer cannot publish or cache a verdict | `FenceLandsFirst`, `test_stale_takeover_fence_blocks_superseded_writer_pointer_cas`: W1's pointer CAS fails, W1 returns 503 without writing the marker, and W2 commits its own attempt |
| A takeover whose fence loses to the landed commit records the key itself when the original writer never finalizes | `OriginalStallsAfterPointerCas`, `test_stale_takeover_records_landed_commit_while_original_writer_stalls`: while W1 is held after its pointer CAS, W2 returns W1's location and finalizes K as `Committed`, and a replay returns it; the released W1 returns its location and leaves the marker unchanged |
| A takeover that loses its fence to a superseded takeover's late fence fences again and commits | `SupersededTakeoverFencesLate`, `test_stale_takeover_fences_again_when_superseded_takeover_fences_late`: W3 commits its own attempt, the fences are applied, rejected and applied again, and W2 and W1 return 503 without caching a verdict |
| A superseded takeover does not fence again | `NewerTakeoverFencesFirst`, `test_superseded_stale_takeover_does_not_fence_again_after_losing_the_key`: W2's fence loses to W3's, W2 returns 503 without a second fence, and W3 commits |
| A takeover does not cache a conflict for a commit under its key that it cannot attribute | `OriginalLandsMidChain`, `test_stale_takeover_does_not_cache_conflict_when_original_lands_mid_chain`: W3 returns 503 and leaves K in progress, W1 records its commit, and W2's late fence reconciles to it |
| A takeover does not cache a conflict while a superseded attempt that holds a newer pointer can still land | `OriginalHoldsNewerVersion`, `test_stale_takeover_fences_reloaded_pointer_before_caching_conflict`: W2's fence at the version it loaded loses to the unrelated commit, its fence of the reloaded pointer lands, and it caches 409; W1's pointer CAS then fails, W1 returns 503, and a replay returns the cached 409 |
| A takeover that keeps losing its fence while it owns K caches no verdict | `OwnerKeepsLosingFences`, `test_stale_takeover_caches_no_verdict_after_losing_every_fence`: three fences lose to writes that keep the table state, W2 returns 503, and K stays in progress under W2's marker |
| An attempt whose commit landed records it only for its own request | `OtherRequestReclaimsKey`, `test_landed_attempt_leaves_another_requests_marker_alone`: while W1 is held at its pointer CAS, K's marker is removed and a different request claims and settles K; W1's commit lands, W1 returns 503, and the other request's marker is unchanged |
| (#526) W1 lands and dies before it records K, nothing lands on top, and a retry after the timeout returns W1's commit without applying the request again | `OriginalCoveredBeforeRetry` with no unrelated write, `test_retry_records_original_commit_still_on_the_pointer`: the retry returns W1's location and metadata, writes no fence, no marker of its own and no metadata file, and K records W1's attempt. The committed receipt links W1's commit to the base commit and carries W1's snapshot, and a replay returns W1's location |
| (#526) The pre-takeover reconcile runs before the staleness check | `OriginalCoveredBeforeRetry`, `test_retry_records_original_commit_on_the_pointer_before_the_marker_is_stale` and `test_retry_records_covered_original_commit_before_the_marker_is_stale`: the retry finds the refreshed claim within the in-progress timeout, with the pointer on W1's commit and with an unrelated commit on top, and returns W1's commit instead of 503 |
| (#526) The pre-takeover reconcile reloads the pointer after the claim | `OriginalLandsWhileRetryLoads`, `test_retry_reloads_the_pointer_after_claiming_the_key`: the retry loads the pointer while W1 is held at its pointer CAS, and W1's commit lands before the retry claims K. The retry records W1's commit with no takeover and no fence |
| (#526) W1 lands and dies before it records K, an unrelated commit lands on top, and a retry after the timeout returns W1's commit without applying the request again | `OriginalCoveredBeforeRetry`, `test_retry_records_original_commit_covered_by_a_later_commit`: the retry returns W1's location and metadata, and K records W1's attempt. The committed receipt links W1's commit to the base commit. The retry writes no fence, no marker of its own and no metadata file, and a replay returns W1's location. The retry reads the metadata file the pointer names once, when it loads it: the log check reuses it |
| (#526) The same retry returns the committed response instead of 409 when the request's requirements no longer hold | `OriginalCoveredBeforeRetry`, `test_retry_returns_covered_original_commit_when_requirements_no_longer_hold`: the request asserts that `main` has no snapshot, which holds only at the base commit |
| (#526) The pre-takeover check reads the metadata file the reloaded pointer names, rather than reuse the base metadata it loaded | `OriginalCoveredWhileRetryLoads`, `test_retry_checks_the_reloaded_pointers_metadata_log`: the retry loads the pointer while it names W1's commit, and the unrelated commit lands before the retry claims K. The log of the file the retry loaded does not list W1's location |
| (#526) A takeover whose fence loses to a commit on top of the superseded commit records the superseded commit | `UnrelatedWriterLandsOnOriginal`, `test_stale_takeover_reconciles_original_commit_covered_before_its_fence`: one rejected fence and no second fence. K is `Committed` to W1's location while W1 is still held after its pointer CAS, and the committed receipt the takeover writes links W1's commit to the base commit and carries W1's snapshot. The released W1 leaves the marker alone |
| (#526 control) A location the metadata log does not list leaves the takeover as it was | `OriginalDiesBeforePointerCas`, `test_retry_takes_over_when_original_location_is_not_in_the_metadata_log`: W1 dies at its pointer CAS and an unrelated commit lands on the base commit. The retry takes K over, its fence lands, and it commits its own attempt, whose metadata log does not list W1's location |
| (#526) A listed location whose metadata file cannot be read records nothing and applies nothing | `OriginalCoveredBeforeRetry`, `test_retry_records_nothing_when_covered_original_metadata_is_unreadable`: W1's metadata file is removed before the retry, which fails with an internal error; K's marker, the pointer and the metadata files are unchanged |
| (#526) A metadata file the reloaded pointer names that cannot be read fails the retry, which records nothing and applies nothing | `OriginalCoveredWhileRetryLoads`, `test_retry_records_nothing_when_the_reloaded_pointers_metadata_is_unreadable`: the unrelated commit lands between the retry's pointer load and its claim, and its metadata file fails to read. The retry fails with an internal error; K's marker, the pointer and the metadata files are unchanged |
| (#526) Recording a covered commit leaves another request's marker alone | `OriginalLandsRecordHeld`, `test_retry_leaves_another_requests_marker_alone_when_recording_a_covered_commit`: while the retry's record is held, a different request reclaims and settles K; the retry answers 503 and the other request's marker is unchanged |
| (#526) Recording a landed commit creates a removed marker again | `OriginalLandsRecordHeld`, `test_retry_creates_a_removed_marker_again_when_recording_a_landed_commit`: K's marker is removed while the retry's record of W1's commit, still on the pointer, is held. The retry returns W1's location, K is `Committed` to it with W1's event ID, and a replay returns it without a new metadata file |
| (#526) The claim that creates a removed marker again treats a marker claimed first as a finalize conflict would | `OriginalLandsRecreateHeld`, `test_retry_leaves_another_requests_claim_alone_when_creating_a_removed_marker_again` and `test_retry_records_a_landed_commit_over_a_new_claim_for_its_request`: K's marker is removed while the retry records W1's commit, and K is claimed again between the retry's failed finalize and its create-only claim. The retry answers 503 and leaves a different request's marker alone, and records W1's commit over a new in-progress claim for its own request |
| (#526) A takeover whose fence loses to a later commit under K on top of the superseded commit leaves K to that commit | `LaterTakeoverCommitsOnOriginal`, `test_superseded_takeover_leaves_the_key_to_a_later_commit_under_it`: W1 lands while W2's fence is held, and W3 then loads the pointer, takes K over from W2 and commits on top of W1's commit (residual risk 1). W2's late fence loses, W2 answers 503 and leaves K's marker as W3 recorded it, and a replay returns W3's location |
| (#526) The same holds when another commit covers the later commit under K, so the metadata log lists W3's location after W1's | `LaterTakeoverCommitsOnOriginal`, `test_superseded_takeover_leaves_the_key_to_a_covered_later_commit_under_it`: an unrelated commit lands on top of W3's commit before W2's late fence loses. W2 answers 503 and leaves K's marker as W3 recorded it, and a replay returns W3's location |
| (#526) The same holds before the later attempt under K has recorded its commit | `LaterTakeoverRecordHeld`, `test_superseded_takeover_leaves_the_key_to_a_later_attempt_that_has_not_recorded_it`: W3 is held after its pointer CAS while the unrelated commit lands and W2's late fence loses. W2 answers 503 and leaves W3's in-progress marker alone; W3 then records its commit, and a replay returns it |
| (#526) A takeover that lost its fence checks the metadata log before ownership, so it records a covered commit although a later takeover, which died, owns K | `LaterTakeoverDiesAtFence`, `test_superseded_takeover_records_a_covered_commit_after_a_later_takeover_dies`: W1 lands while W2's fence is held, an unrelated commit lands on top, and W3 takes K over from W2 and dies at its fence. W2's late fence loses, and W2 records W1's commit over W3's in-progress marker and returns it. The receipt links W1's commit to the base commit, and a replay returns W1's location |
| Each committed receipt names the location its commit's pointer CAS replaced, so a receipt W1 wrote before it died agrees with a reconcile's | No race mode, `test_committed_receipts_link_each_commit_to_the_location_it_replaced`: two commits, each receipt naming the location the commit replaced |

Before the fix, `OriginalWinsBeforeFence`, `FenceLandsFirst` and
`TakeoverFailsBeforeFence` fail and `UnrelatedWriterWinsBeforeFence` passes.
With the fence alone and no original-writer reconcile, the first and last of
those still fail on W1's 503. If every lost fence caches the conflict (no
second fence and no key-hash check), `SupersededTakeoverFencesLate` and
`OriginalLandsMidChain` fail on W3's 409. If a lost fence to a commit caches
the conflict without a fence of the reloaded pointer,
`OriginalHoldsNewerVersion` fails: W1 lands under K beside the cached 409, and
`UnrelatedWriterWinsBeforeFence` sees only the first fence. The other modes
each fail when the path they cover is removed: the takeover's own `Committed`
write (`OriginalStallsAfterPointerCas`), the ownership check before fencing
again (`NewerTakeoverFencesFirst`), the 503 when fence attempts run out
(`OwnerKeepsLosingFences`), and the original writer's check that the marker
records its request (`OtherRequestReclaimsKey`).
`test_landed_attempt_replaces_a_conflict_cached_for_its_request` fails if the
original writer stops replacing a `Failed` marker for its request.

Before the #526 change, the six covered-commit tests that came with it fail:
the retry applies the request again in three of them, returning a takeover
location, and answers 409 in the other three. Without the pre-takeover check
of the metadata log, the six covered-commit `test_retry_*` tests fail.
Without the fence-conflict check of the log,
`test_stale_takeover_reconciles_original_commit_covered_before_its_fence`
fails. Reusing the loaded base metadata whatever file the reloaded pointer
names fails that test and `test_retry_checks_the_reloaded_pointers_metadata_log`.
Recording with a finalize that ignores a conflict, as the pre-takeover
reconcile did before, fails
`test_retry_leaves_another_requests_marker_alone_when_recording_a_covered_commit`
and the removed-marker test. The control passes before and after.

The tests added in review fail when the path they cover is removed. Skipping
the pre-takeover check of the pointer fails the four tests that find W1's
commit on the pointer: the stale retry and the removed-marker retry apply the
request again, the fresh retry answers 503, and the reloading retry takes K
over and loses a fence. Running the pre-takeover reconcile only for stale
markers fails both fresh-marker tests with 503, and running only its
metadata-log check for stale markers fails the covered one. Using the pointer
loaded before the claim fails
`test_retry_reloads_the_pointer_after_claiming_the_key` with a rejected
fence. Blanking the receipt fields of a commit found on the pointer fails the
same four pointer tests, and dropping a covered receipt's previous location
fails four covered-commit tests. Not creating a removed marker again fails
the removed-marker test with 503. Checking the metadata log before the key
hash after a lost fence fails
`test_superseded_takeover_leaves_the_key_to_a_later_commit_under_it`: W2
returns W1's location while K records W3's. Naming the loaded pointer's
previous location at step 10 again fails
`test_committed_receipts_link_each_commit_to_the_location_it_replaced`.

The same holds for the paths the later tests pin. Recording the superseded
commit whatever the metadata log lists after it fails
`test_superseded_takeover_leaves_the_key_to_a_covered_later_commit_under_it`
and
`test_superseded_takeover_leaves_the_key_to_a_later_attempt_that_has_not_recorded_it`:
W2 returns W1's location. Checking ownership before the metadata log fails
`test_superseded_takeover_records_a_covered_commit_after_a_later_takeover_dies`:
W2 answers 503 and leaves K in progress under the dead W3's marker. Building
the receipt of a covered commit that the fence-conflict reconcile records
from the pointer fails that test and
`test_stale_takeover_reconciles_original_commit_covered_before_its_fence`:
the receipt names W1's own location as the previous one. Taking a create-only
claim that finds a marker as success fails both claim tests: the retry
returns W1's commit over a different request's claim, and leaves a new claim
for its own request in progress. Taking a read error of the metadata file
the reloaded pointer names as an unlisted location fails
`test_retry_records_nothing_when_the_reloaded_pointers_metadata_is_unreadable`:
the retry takes K over and caches a 409. Reading that file again when the
reloaded pointer names the base metadata fails the read count in
`test_retry_records_original_commit_covered_by_a_later_commit`.

## Residual risk

1. Double-failure window. W1's pointer CAS lands after W2's pre-takeover
   reload, W1 dies before it records K, and W2 dies, errors or stalls past
   the in-progress timeout between its marker CAS and its fence. Nothing then
   records W1's landed location while W2 is gone: W2's marker replaced W1's,
   so a later takeover (W3) holds only W2's location. W3's pre-takeover
   reconcile looks for W2's location only, so a W3 that loads the pointer
   after W1's commit landed applies the request again, or caches a failure
   when the request's requirements no longer hold
   (`LaterTakeoverCommitsOnOriginal`). It does not answer 503 for a location
   that carries K's hash either: with no surviving attempt that holds the
   location, K would answer 503 until idempotency GC removed the marker, and
   the request would then be applied again anyway. If W2 resumes, its late
   fence loses. When W3 committed, the pointer names W3's location, which
   carries K's hash, or the metadata log of the file it names lists W3's
   location after W1's, so W2 answers 503 and leaves K to W3, and K, W3 and
   every replay agree on W3's location. When W3 cached a failure, W2 finds
   W1's location on the pointer or in its metadata log and records W1's
   commit over that failure, so replays return W1's commit after W3's client
   got the 409. When W3 owns K and has not committed yet, W2 finds W1's
   location the same way and records W1's commit over W3's in-progress
   marker, which is right if W3 has died (`LaterTakeoverDiesAtFence`). W2
   does not write the pointer, so a W3 that lives carries on. A request
   without a requirement that W1's commit broke is then committed a second
   time, and W3 keeps K's record but answers with its own location, while K
   and every replay answer with W1's. With such a requirement, W3 cannot
   cache its conflict over K's record and answers 503, and its client's next
   retry returns W1's commit. The same happens when the pointer still names
   W1's location, as it did before #526. While W2 survives and nothing takes
   K over from it, a third commit on top of W1's in that window no longer
   matters: W2 finds W1's location in the reloaded pointer's metadata log and
   records it (#526). In a takeover chain, a takeover whose fence loses to a
   location that carries K's hash, which landed after the takeover loaded the
   pointer, leaves K in progress until an attempt that holds the location
   records it: the landed attempt itself, or the takeover that superseded it
   once its late fence loses. If all of them die, a later takeover applies the
   request again.
2. Limits of the covered-commit check (#526). The check reads one metadata
   file, so it needs that file's log to list the location, and the metadata
   file at the location to be readable. Each case below needs a retry of K
   long after its commit was covered.
   - Arco never trims the metadata log. If a writer ever trims it, as other
     Iceberg writers do under `write.metadata.previous-versions-max`, a commit
     that has left the log is not recognized, and a retry falls back to the
     takeover: it applies the request again, or caches a 409 when the
     request's requirements no longer hold.
   - With `metadata.delete-after-commit` enabled, metadata GC can delete the
     files of log entries older than the newest
     `metadata.previous-versions-max` entries (100 by default). A listed
     location whose file is gone fails the reconcile with the read error. It
     records nothing and does not take K over, since the log shows the
     request landed, so every retry of K fails the same way until idempotency
     GC removes the in-progress marker. A retry after that applies the
     request again.
   - Idempotency GC still compares an in-progress marker only with the
     current location. When no retry has recorded a covered commit by the
     time its marker is older than the in-progress timeout plus the grace
     period (24 hours by default), GC deletes the marker instead of
     finalizing it, and a later retry of K applies the request again.
   - A registered table starts from the metadata log of the file it imports.
     An imported entry can name an attempt's location only if the client that
     registered the table predicted that attempt's key and sequence number,
     and it can then mislead only retries of that key.
3. Fence attempts are bounded. A takeover that loses three fences in a row
   while it still owns K, to other fences or to commits, answers 503 without
   caching a verdict (`OwnerKeepsLosingFences`). Its in-progress marker then
   answers replays with 503 until an attempt that landed records the key or
   the marker goes stale. This needs several stalled attempts, or a run of
   commits, racing on one table at once.
4. The fence depends on distinct bytes. A future pointer serialization change
   that drops `updated_at` or truncates its precision would silently disable
   the fence on stores with content-derived version tokens. The memory backend
   cannot catch a no-op fence because it bumps the version on every write, so
   the tests assert that every fence advances `updated_at` and preserves every
   other field.
5. Each stale takeover adds one pointer write, and one more each time it
   fences again. A concurrent unrelated writer that holds the pre-fence
   version loses with a 409, the same contention outcome as losing to any
   other commit, and `loadTable` clients see the pointer's version token
   change and reload in full.

## Storage access

Fences, including a takeover fencing again, are version-match overwrites of
the Iceberg table pointer by the API. Both reconciles, and the ownership check
before a takeover fences again, read the idempotency marker, and the
reconciles overwrite it by version match. When the marker is gone, step 11
and both reconciles create it again, create-only, through the same claim
that creates a new marker. The storage access contract already records
these operations for the API on both families, the last one as the API's
create on `iceberg-idempotency-markers`, so it is unchanged.

The #526 check reads at most one more Iceberg table metadata file per
reconcile, and a covered commit's reconcile writes the same create-only
committed receipt. The contract already records API reads of
`iceberg-table-metadata` and creates of `iceberg-commit-receipts`, so it is
unchanged too.

## Verification

- `cargo test -p arco-iceberg --all-features --test commit_flow -- takeover
  landed_attempt retry receipts` runs the #360 and #526 interleavings, the
  existing orphan takeover test and the committed-receipt test.
- `cargo test -p arco-iceberg --all-features --lib -- commit::` covers the
  key-hash file-name match, the exact metadata-log match, which later log
  entries count as an attempt under K, and the table-state comparison.
- `cargo test -p arco-iceberg --all-features --test commit_flow`, plus the
  `reconciliation_tests`, `governed_locations` and `audit_wiring` targets.
- `cargo clippy -p arco-iceberg --all-targets --all-features -- -D warnings`
  and `cargo fmt --all --check`.
