# Matched catalog journal S3 campaign

Date: 2026-12-15

This is the first matched provider pilot for Arco `control/v1` versus the
bounded journal-and-pack prototype. It is evidence for the next storage
experiment, not a production performance qualification and not a SlateDB
comparison. The two arms intentionally use different physical layouts; the
comparison is about the catalog sequence and total observed work in this
small workload.

## Source, actor, and target identity

- Source commit: `51d991515287d9e80c99b5b219121adfc6ecc49c`
- Actor SHA-256: `2134b6ceb00b306ece49eafdd7be6d9a57a2bb33d7882267a4df27f2af27600c`
- Bucket: `arco-030-q-452456948477-20261024`
- Passed target prefix: `conformance/s3/moraine-one-put-20261215-journal-campaign-pilot-4-clean-51d99151-b`
- Private evidence: `/Users/ethanurbanski/arco-performance-evidence/20261215-catalog-journal-campaign-pilot-4-clean-b`
- Runner: temporary role scoped to the fresh prefix; default regional S3 endpoint; 45-second actor bound

The campaign created separate `catalog-journal-hot` and
`catalog-stock-hot` workspaces under the same admitted prefix. Each arm was
initialized and seeded, then ran four sequential pairs. A pair registered a
unique table, renamed it while checking stable identity, and replayed the
original receipt. The journal arm also read the renamed revision exactly
before and after packing two revisions. The stock arm used the existing
`control/v1` create/rename/replay path. Each actor ran in a fresh process.

## Passed pilot

| Arm | Foreground mutations | Latency p50 | Latency p95 | HTTP attempts | Final objects | Final object bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Journal and pack | 8 | 1,358 ms | 1,633 ms | 229 | 5 | 19,342 |
| Stock `control/v1` | 8 | 11,596 ms | 18,355 ms | 1,964 | 45 | 192,518 |

The journal HTTP trace contained 18 PUT, 102 HEAD, and 109 GET attempts, all
successful with 200 responses. The stock trace contained 55 PUT, 1,597 HEAD,
and 312 GET attempts; its 17 HEAD 404 responses were expected probes in the
stock read/write path, and all 55 PUTs succeeded. The final object count and
bytes are scoped-listing observations after the run. They are not network
transfer totals and do not include future garbage collection or a fully
drained maintenance cycle.

The result supports the narrower claim that this journal shape can reduce
foreground request work and retained bytes for this small sequential workload.
It does not establish sustained throughput, p99 behavior, cost, or superiority
of Arco's storage implementation. The sample has only eight foreground
mutations per arm, no offered-load concurrency, no lost response, no real
same-HEAD race, no deletion/GC, and no SlateDB writer arm.

## Bound and failure evidence

A separate seven-pair pilot used the same sequence on source
`1b6ec99b8981668c69ed1f8e8dbbee74c569d44f`. It completed through the fourth
pack and rejected `journal-005-journal-pack` with:

```text
Backpressure("selected pack read path reached its bound")
```

The prototype currently sets `MAX_SELECTED_PACKS = 4`. The failed command's
receipt recorded two successful HEADs and one GET before the typed rejection;
the private evidence is
`/Users/ethanurbanski/arco-performance-evidence/20261215-catalog-journal-campaign-pilot`.
This is a useful bound/backpressure proof. It is also the clearest next
implementation gate: a production-shaped format needs pack consolidation,
checkpointing, or an indexed pack reference that keeps fresh reads and
retention bounded across repeated cycles.

The first three-pair smoke had a harness receipt-label collision on replay and
was discarded as campaign evidence. The corrected three-pair smoke passed and
is retained at
`/Users/ethanurbanski/arco-performance-evidence/20261215-catalog-journal-campaign-smoke-2`.
The final clean pilot supersedes it for quantitative reporting.

## Next gates

1. Keep the current journal and stock results as the matched baseline.
2. Implement and test pack consolidation/checkpointing, including exact reads,
   retained tokens, restart, and reclamation fences across repeated cycles.
3. Add real-S3 ambiguous-response and same-HEAD race exercises with structured
   receipts; the loopback fault rehearsal is not provider fault qualification.
4. Run a sustained matched workload with cold and warm clients, offered-load
   concurrency, background drain, p50/p95/p99, request and byte totals,
   orphan bytes, queue/backpressure lag, and explicit cost ceilings.
5. Add the fair on-demand SlateDB writer arm only when it can meet the same
   exact revision, receipt replay, fresh authorization, and outbox guarantees.

No customer cutover or ADR-043 change follows from this pilot.
