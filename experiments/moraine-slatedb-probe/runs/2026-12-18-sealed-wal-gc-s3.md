# Sealed WAL orphan GC fencing on staging S3

Date: 2026-12-18

This is the committed-source provider qualification of the experimental
sealed-slot WAL orphan reclamation lifecycle. It builds on the append,
takeover, recovery, and exact-read qualification and uses the existing Arco
`S3StorageBackend` with a fresh role-approved prefix.

## Identity

- Source commit: `14c079ab61d9c2bc557171a053a996514221cead`
- Actor SHA-256: `0adcedaa39e18ef144364cc9dc0193fff8311a04a08d1d2ddd8a86246a0aedbc`
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-sealed-wal-gc-14c079ab-r2`
- Workspace: `sealed-wal-staging`
- Private raw evidence: `/Users/ethanurbanski/arco-performance-evidence/20261218-sealed-wal-gc-s3-14c079ab-r2`

## Passed checks

The campaign passed all seven checks:

1. Fresh append and successor takeover.
2. Exact receipt replay.
3. Lost acknowledgment recovery without duplicate mutation.
4. Stale-owner fencing.
5. Same-HEAD single-winner race.
6. Exact historical reads at revisions 1, 2, and the lost-ack revision.
7. Persisted sealed-WAL GC fencing and orphan reclamation.

The campaign summary is `status: passed`, with
`gc_fence_and_orphan_reclamation: true` and two GC candidates.

## GC lifecycle exercised

The actor copied two selected slot bytes into explicitly unselected orphan
slot paths. The GC owner then:

- inventoried the two unselected candidates from a stable HEAD;
- armed a persisted HEAD reclamation fence;
- blocked a fresh writer with `backpressure: sealed WAL reclamation fence is active`;
- deleted one candidate and resumed through a fresh GC process;
- refused to release while one candidate remained;
- deleted the remaining candidate;
- released the fence; and
- preserved the selected slot and exact revision-1 read.

A fresh writer then appended successfully after release. The raw receipts show
real S3 `DELETE 204` responses for both orphan objects and no deletion of the
selected slot.

## Safety rules implemented

The sealed-WAL lifecycle capability now:

- inventories only the sealed-WAL slot prefix;
- derives selected slot objects from the active epoch and authenticated
  predecessor chain;
- fails closed if a selected slot is missing;
- persists the candidate set and monotonically increasing GC epoch in HEAD;
- revalidates HEAD identity and the complete candidate inventory before arm;
- blocks new appends and claims while the fence is selected;
- recovers a persisted lease after owner restart;
- refuses deletion of selected slots;
- refuses release while any candidate remains; and
- rejects malformed or duplicate persisted fence paths outside
  `sealed-wal/v1/slots/`.

The inventory equality check is necessary because normal sealed-WAL appends
write immutable slots without advancing HEAD. A HEAD version check alone would
not detect a new orphan appearing after planning.

## Local verification

The focused sealed-WAL suite has five passing tests, including the GC lifecycle
test. Focused Clippy passes with `-D warnings`, the actor builds, and the
staging runner compiles successfully.

## Boundaries

This is orphan reclamation qualification, not historical retention or
production GC. The implementation intentionally does not delete selected
historical epochs. It does not establish:

- token expiry or retention policy;
- checkpoint compaction;
- provider version-history reclamation;
- authorization freshness or public `StateToken` enforcement;
- outbox delivery and catalog scan qualification through the sealed reader;
- pause or crash during the provider DELETE or HEAD PUT; or
- sustained hot-root performance or a SlateDB comparison.

The next independent phase is the matched warm-writer performance comparison.
