# Catalog journal sustained hot-root pilot

Date: 2026-12-17

This is a bounded concurrent hot-root pilot after the sequential journal and
real-S3 fault gates. It compares the stock `control/v1` arm and the journal
arm with cold actor processes, equal request-level conflict retries, and a
separate journal maintenance worker. It is not production performance
qualification and not a SlateDB comparison.

## Identity and profile

- Source commit: `4bf69a48065fe1ccda1b643d7f723a68b78046e7`
- Actor SHA-256: `3a7c4e0938611e8b5fb4ce710524160e450146b5b8d7d463b8da7ee8f80ecb17`
- Bucket: `arco-030-q-452456948477-20261024`
- Passed prefix: `conformance/s3/moraine-one-put-20261217-journal-sustained-2w-4bf69a48`
- Private evidence: `/Users/ethanurbanski/arco-performance-evidence/20261217-catalog-journal-sustained-2w-4bf69a48`
- Profile: 8 logical create/rename operations per arm, 2 concurrent cold actors, 16 total foreground mutations, 16 outer retries, 45-second actor bound

Each logical operation used a unique request ID and retried only definite
catalog conflicts or typed journal backpressure. The journal maintenance
worker packed while writes were offered, consolidated selected packs every
three successful packs, and drained before the run was accepted. The stock
arm used the same foreground workload and request-level retry budget but no
journal maintenance.

## Completed two-worker result

| Arm | Foreground p50 | Foreground p95/p99 | Foreground attempts | CAS conflicts | Backpressure retries | Maintenance | HTTP attempts | Final objects | Final bytes |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| Journal + pack | 1,924 ms | 5,821 / 5,821 ms | 35 | 19 | 0 | 9 packs, 3 consolidations | 649 | 14 | 123,667 |
| Stock `control/v1` | 17,858 ms | 298,068 / 298,068 ms | 31 | 15 | 0 | n/a | 9,843 | 137 | 688,268 |

The journal trace contained 56 PUT, 289 HEAD, and 304 GET attempts. It had two
`PUT 409` and eleven `PUT 412` conditional losses. The stock trace contained
170 PUT, 8,483 HEAD, and 1,190 GET attempts, with one `PUT 409`, fourteen
`PUT 412`, and 36 expected HEAD 404 probes. All completed foreground
operations and maintenance calls stayed within the actor bound.

The final object totals are separate scoped-listing observations after the
run. They include retained immutable packs and stock artifacts; they are not
transfer bytes, steady-state cost, or post-GC storage. The stock p99 is the
end-to-end logical operation time, including its request-level conflict retry
loop; it is not one individual S3 request latency.

The narrower result is useful: at this two-worker hot-root load, the journal
completed with substantially fewer observed HTTP attempts and lower foreground
tail latency, while its background pack/consolidation worker drained. This is
not evidence that the journal is generally superior; the sample is one root,
eight operations per arm, and no SlateDB writer arm.

## Four-worker stress gate

A higher offered-concurrency run used the same source and actor with 16
logical operations per arm and four workers:

- Prefix: `conformance/s3/moraine-one-put-20261217-journal-sustained-4bf69a48`
- Private evidence: `/Users/ethanurbanski/arco-performance-evidence/20261217-catalog-journal-sustained-4bf69a48`

The journal phase drained. The stock phase did not complete: the first
stock-rename operation timed out after 45 seconds on outer retry attempt 18.
Its structured timeout receipt includes stdout/stderr hashes and a scoped
post-timeout listing; the mutation outcome is unresolved. This is a failed
stress gate, not a stock latency datapoint and not permission to assume the
mutation was absent. It demonstrates that this hot-root offered load exceeds
the bounded retry/timeout envelope used by the pilot.

## Remaining gates

The next correctness phase is deletion/GC with retained tokens, selected and
unselected packs, stale publishers, and restart/provider version behavior.
After that, the fair on-demand SlateDB writer arm must use the same exact
revision, receipt replay, authorization freshness, and outbox guarantees. No
customer cutover or ADR-043 change follows from this pilot.
