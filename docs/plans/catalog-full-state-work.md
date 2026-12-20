# Removing full-catalog work from commits

The production-control phase diagnostic at source
`4736215d95ffe2f7836e1f5dd1d7db39a98ed58e` shows the remaining distinction:
cached immutable bytes reduce transfer, but format-9 commits still materialize
the selected state and serialize the complete candidate for its checksum.
This is an instrumented MemoryBackend diagnostic, not a provider latency result.

## Options

| Option | Work it removes | Remaining cost and contract |
|---|---|---|
| Consume the validated transaction-local state | One full `ReplayState` clone and the transaction-reference vector clone | Replay and complete checksum serialization remain linear. No format or authority change. |
| Revision-bound materialized cache | Repeated reconstruction when the same verified revision is reused | A cache must bind backend, root, scope, logical and physical evidence, and remain bounded. Publication liveness and current authorization still apply. Complete candidate checksums remain linear. |
| Indexed authoritative state with incremental updates | Unrelated-row replay and complete candidate serialization | Reuse the indexed experiment and established integrity primitives. Requires production retained-reader, token, layout admission and lifecycle integration. Paths and a bounded transaction tail still cost reads; request budgets matter. |
| Optional warm writer and group commit | Duplicate preparation and durability waits across concurrent requests | Does not by itself remove full-state work. Routing, eviction, fencing, backpressure and per-request retry semantics need qualification. |
| Embedded engine such as SlateDB | Reimplements less indexing, caching and compaction machinery in Arco | Changes writer ownership and operational integration. Must qualify exact historical reads, independent sleeping scopes, receipts, intents and retention; benchmark speed alone is insufficient. |

The bounded HEAD journal reduces publication waits and object count. It is
complementary to selective state preparation: a one-PUT writer can still replay
and serialize the entire catalog. Checkpointing bounds the tail, but does not
bound full-state replay as the live catalog grows.

## First implementation

`ControlMvpTxn::commit_inner` owns the newly materialized `ControlMvpBase`.
After read observations, preconditions, writer epoch and required base-state
verification pass, candidate application can consume `base.state` instead of
cloning it. Capture the owned child age anchor before the partial move, using
the parent's sequence and stamp. Move the owned transaction-reference vector
as well. A failure discards this request-local candidate; it cannot mutate a
shared reader or publish a partial candidate. No publication moves earlier.

The standard catalog tests cover conflicts, historical reads, receipts,
outbox and failure behavior. Run them with the existing protocol gate and
production schema profile. Compare allocations and work counters with the
pinned parent at the same cardinality and ordinal. All replay/checksum and
storage work should remain; allocation reduction is the expected benefit.
Different hosted runs do not establish a latency speedup.

## Main architectural implementation

Follow [indexed production admission](indexed-state-production-admission.md).
The initial integrated command should remain owned by CatalogAuthority, with
fresh authorization and selective checks of parent, name, receipt and required
policy inputs. Retain the existing receipt and projection-intent owners.
An experiment token cannot be relabelled as a production StateToken.

Before enabling that path, resolve retained indexed reference protection and
layout selection explicitly. Prove exact historical reads through packing,
checkpointing and restart; original-result replay after lost ACK; stale-writer
conflicts; revocation; missing/corrupt evidence rejection; and ACK-before-trim,
GC and restore fencing. A shadow indexed reader is useful for equivalence checks
but does not accelerate writes while the full legacy writer remains required.

Acceptance requires full command measurements at 100, 1,000 and 100,000 unrelated
schemas: no unrelated-row replay or full-state serialization; bounded index
misses, tail work, transferred bytes and sequential request depth. Repeat and
interleave uninstrumented controls before latency claims, then qualify matched
S3 workloads with all retries and drained maintenance charged. Keep the
existing end-to-end correctness gate alongside each optimization.

## Performance milestones and current implementation

Performance tuning is unfinished. The indexed selective/journal engine remains
experimental; it has not replaced production format-9 commit preparation.
Retained-reader/capture/dependency work supplies correctness integration for that
change, not a measured latency improvement. Fixed-memory checksum serialization
is a compatible near-term optimization and does not satisfy bounded commits.

| Milestone | Required result |
|---|---|
| Diagnose current command | Separate replay, render, reads, allocation and publication costs |
| Reduce compatible overhead | Consume owned candidate state and stream the identical checksum encoding |
| Admit indexed retained reads | Bind exact evidence, protected roots and GC/restore semantics |
| Integrate selective commands | Existing CatalogAuthority/authorizer, receipt and intent owners; no unrelated-row reconstruction |
| Qualify scaling and transport | Full command at 100/1,000/100,000 schemas; then matched maintained S3 |
| Meet competitive targets | Matched latency, throughput, tail, visibility and maintenance criteria |

The streaming checksum serializer borrows entries/outbox values in the existing
field and key order, emitting the same JSON bytes into SHA-256 through a 64 KiB
buffer. It avoids both cloned digest records and the complete JSON allocation.
Binary arrays, tombstones, empty values, expiry omission and outbox provenance
remain byte-identical to the legacy codec. The checksum-call and serialized-byte
counters remain comparable. Every row is still serialized and hashed; CPU work
remains linear. Require byte equivalence and bounded scratch allocation tests,
existing regression checks and complete command measurements before latency claims.


The ignored `paired_checksum_cpu` release diagnostic compares the complete
legacy owned-digest/JSON/hash calculation with the streaming calculation in
one process. Inputs include binary values, tombstones, expiry and outbox data.
Fixture construction and output checking stay outside timers; both lanes receive
ten warmups, then twenty paired blocks with alternating order at each cardinality.
Raw block timings and compiler/CPU/source receipts are retained. This isolates
checksum cost; it does not establish complete-command or provider latency.

Hosted paired timing runs without `test-utils` to avoid asymmetric counters.
Untimed native captures assert one hash call and identical serialized-byte work
for each lane; timing blocks run without active native captures.
