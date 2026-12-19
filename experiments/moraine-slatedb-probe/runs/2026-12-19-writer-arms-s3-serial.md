# Four-arm writer comparison on staging S3

Date: 2026-12-19

This is the first committed-source serial warm-batch comparison of the
experimental Arco attached writer against the existing SlateDB writer probe.
It is a mechanism result, not the final catalog-equivalent or hot-root
performance decision.

## Identity

- Source commit: `67d047a43ced069efe50d4c8ee8ed826f636aa6c`
- Arco actor SHA-256: `125b6ad459048374ab0e468b514db8220e8326c00d97f9416fa8801793953860`
- SlateDB actor SHA-256: `41b8b196d2ac7cf9ef9cb90034896b46118b0938a1198509b7c7b478ab8b3e33`
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-writer-arms-67d047a4-r2`
- Private raw evidence: `/Users/ethanurbanski/arco-performance-evidence/20261218-writer-arms-s3-67d047a4-r2`
- Mutations per arm: 16

## Arms

- **A — Arco independent:** one fresh actor process and attach per mutation.
- **B — Arco attached:** one attached owner, serial batch of 16 mutations.
- **C — SlateDB 100 ms:** one writer, serial batch, 100 ms flush interval.
- **D — SlateDB 1 ms:** one writer, serial batch, 1 ms flush interval.

All arms used unique synthetic key/value mutations in separate workspaces
under the same scoped S3 prefix. The operation bodies are deliberately
synthetic; they are not format-9 catalog commands.

## Results

| Arm | p50 | p95 | p99 | Arco-observed HTTP attempts |
| --- | ---: | ---: | ---: | ---: |
| Arco independent | 1,826.4 ms | 2,907.5 ms | 2,907.5 ms | 429 |
| Arco attached | 221.5 ms | 294.6 ms | 294.6 ms | 68 |
| SlateDB, 100 ms flush | 101.5 ms | 177.3 ms | 177.3 ms | unavailable |
| SlateDB, 1 ms flush | 60.4 ms | 136.7 ms | 136.7 ms | unavailable |

The attached Arco arm reduced p50 latency by approximately 8.2x versus fresh
independent Arco writers and reduced observed Arco HTTP work from 26.8 to 4.25
attempts per mutation. Its 68 observed attempts were 34 HEAD, 17 GET, and 17
PUT; the batch includes one attach and 16 slot writes.

In this run, however, the attached Arco implementation was slower than both
SlateDB flush settings. The current attached append validates the active HEAD
before each slot write, and the run has no Arco group commit. The result is
therefore evidence for the value of writer attachment, not evidence that Arco
has yet matched SlateDB's warm durability path.

## Local mechanism control

The same four arms were run over in-memory stores with 16 mutations before the
provider campaign:

| Arm | p50 | p95 | p99 |
| --- | ---: | ---: | ---: |
| Arco independent | 991.5 us | 1,912.9 us | 1,912.9 us |
| Arco attached | 89.5 us | 97.5 us | 97.5 us |
| SlateDB, 100 ms flush | 101,987.7 us | 102,444.4 us | 102,444.4 us |
| SlateDB, 1 ms flush | 2,408.0 us | 2,486.8 us | 2,486.8 us |

This control confirms the harness distinguishes attachment from fresh
reopening and exposes SlateDB flush cadence. It is not provider evidence.

## What this establishes

- A warm Arco attachment is materially better than repeatedly attaching fresh
  independent writers for this workload.
- The existing Arco attached implementation has a measurable serial S3 path.
- SlateDB's flush interval materially changes durable acknowledgement latency.
- Request-count wins for Arco cannot yet be compared with SlateDB because the
  SlateDB actor uses `object_store` 0.14 while Arco's HTTP observer is attached
  to `object_store` 0.11.

## Boundaries and next work

This is not a fair final storage-engine comparison. The run lacks:

- format-9 catalog-equivalent mutations;
- exact historical reads, authorization freshness, and outbox parity on the
  SlateDB arm;
- SlateDB HTTP/request and byte accounting;
- concurrent hot-root offered load and queue delay;
- drained compaction/maintenance and reclamation cost; and
- repeated runs sufficient for stable tail estimates.

The immediate engineering question is now concrete: remove or amortize the
per-mutation Arco active-HEAD validation in the attached path—likely through
an owner-held frontier or group commit—then rerun B versus C/D with equivalent
request accounting. The current result does not justify replacing SlateDB,
and it does justify continuing the Arco attached-writer optimization.
