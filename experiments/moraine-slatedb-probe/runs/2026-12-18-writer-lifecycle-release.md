# SlateDB writer lifecycle release comparison

Date: 2026-12-18

This is the refreshed local lifecycle comparison after the real-S3 journal GC
gate. It is diagnostic evidence for the ADR-043 alternative, not a live-S3
benchmark and not an Arco adapter qualification.

## Identity

- Source commit: `c9cba67522021542cb5fad22325201cc2607ef67`
- Test binary SHA-256: `84e9502dbf504590437e7f2e679cd29f8a6a9100360f20460fcccb12c24fa498`
- SlateDB: `0.16.0`, `default-features = false`
- Profile: release; 16 roots, 4 mutations per root, 64 samples per path
- Backend: `object_store::memory::InMemory` for SlateDB and `arco_core::MemoryBackend` for Arco
- Dedicated target: `experiments/moraine-slatedb-probe/target-writer-lifecycle-release`

## Results

Measurements are microseconds; p50 and p95 are nearest-rank samples.

| Path | Default 100 ms flush p50 / p95 | Diagnostic 1 ms flush p50 / p95 |
| --- | ---: | ---: |
| SlateDB warm submission | 59.5 / 138.7 | 35.6 / 90.5 |
| SlateDB warm durability wait | 19,229.1 / 102,250.8 | 2,290.3 / 2,338.5 |
| SlateDB warm request-to-durable ack | 19,307.4 / 102,332.3 | 2,329.5 / 2,396.9 |
| SlateDB cold open/fence | 250.2 / 520.9 | 165.9 / 229.8 |
| SlateDB cold durable acknowledgement | 1,486.4 / 102,318.8 | 1,283.0 / 2,475.4 |
| Arco fresh authority mutation | 1,471.7 / 1,916.7 | 1,345.9 / 1,720.7 |
| Arco warm mutation | 992.6 / 1,159.6 | 989.8 / 1,173.9 |

Both release runs passed the semantic checks for durable reopen, idempotent
request replay, and changed-payload rejection.

## Interpretation

The local result isolates the expected mechanism. SlateDB writer submission and
open/fence are small, but the default 100 ms WAL cadence dominates durable
acknowledgment tails. A 1 ms flush interval removes that cadence tail, leaving
roughly 2.3 ms warm durable acknowledgment in this in-memory fixture.

That is not enough to choose SlateDB. Arco and SlateDB write different mutation
bodies, the SlateDB revision is synthetic rather than an Arco `StateToken`, and
neither arm uses network storage. The result justifies the next experiment:
run the same writer contract over the same real S3 provider and fresh-prefix
discipline used by the Arco campaign.

## Remaining gate

The S3 writer arm must include open/fence, durable WAL acknowledgment, close,
request replay, exact revision recovery, and scoped HTTP request accounting.
It must compare cold mostly-idle roots and a hot-root burst against the existing
Arco authority campaign. No customer cutover or ADR-043 change follows from
this local result.
