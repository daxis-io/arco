# Attached WAL frontier optimization on staging S3

Date: 2026-12-19

This run measures the hardened attached-WAL scheduler after replacing the
versioned HEAD-GET-HEAD validation used by every append with a single current
HEAD-body check. The exact next-slot create-only write remains the takeover
fence, and the post-write active-owner check remains in place. The run also
includes the lost-response recovery and duplicate/idempotency fixes committed
before the benchmark.

This is still mechanism evidence. The workload uses synthetic key/value puts,
not format-9 catalog commands, and the SlateDB actor uses serial durable calls
while Arco receives one concurrent 16-request burst.

## Identity

- Source commit: `282ccab5ff34a58c3634832a8c3160cc9a507b92`
- Arco actor SHA-256: `d891b3155bb54032a535e7dc74e8eb96ccab0545ab7bac507c7af3abd5db8aae`
- SlateDB actor SHA-256: `f12941dbc7765a928e462afebc46cb0fe31ff2f16d564788a85b46c1c57c3c84`
- Bucket: `arco-030-q-452456948477-20261024`
- Prefix: `conformance/s3/moraine-one-put-writer-arms-282ccab5-r1`
- Private raw evidence: `/Users/ethanurbanski/arco-performance-evidence/20261218-writer-arms-s3-282ccab5-r1`
- Mutations per arm: 16

## Results

| Arm | Per-request p50 | Per-request p95 | Total burst service | Amortized service/mutation |
| --- | ---: | ---: | ---: | ---: |
| Arco independent, fresh attach per mutation | 1,801.1 ms | 2,664.1 ms | not applicable | not applicable |
| Arco attached scheduler, 1 ms flush | 151.2 ms | 151.2 ms | 151.4 ms | 9.46 ms |
| SlateDB writer, serial calls, 100 ms flush | 99.8 ms | 169.6 ms | 2,138.2 ms | 133.6 ms |
| SlateDB writer, serial calls, 1 ms flush | 60.8 ms | 137.1 ms | 1,469.4 ms | 91.8 ms |

The previous attached run, before the frontier check optimization, took 347.7
ms total and used 11 observed Arco requests. This run took 151.4 ms and used
6 requests: 2 HEADs, 2 GETs, and 2 PUTs. The attached total service improved by
about 2.3x and the amortized service by about 2.3x.

The result supports the owner-held-frontier direction as a real optimization
target. It does not establish a general SlateDB performance win. The Arco
callers are grouped into one durable publication, while SlateDB acknowledges
16 serial calls. Arco's per-request p50 remains 151 ms because every caller in
the burst waits for the shared publication; SlateDB's 1 ms arm reports 60.8 ms
per serial acknowledgment. The total burst and per-request views answer
different questions and must remain separate.

SlateDB request and byte accounting remains unavailable because its actor uses
`object_store` 0.14 while Arco's HTTP observer is attached to the 0.11 graph.
No maintenance, compaction, GC, cost, or format-9 semantic parity claim is
made here.

## Correctness hardening included

- A lost response after a successful immutable slot PUT can be recovered by a
  reordered or narrower retry; the owner advances past the occupied slot and
  continues.
- Identical duplicate request IDs coalesce to one logical record and return
  the same token to each caller; changed-payload duplicates fail closed.
- The scheduler rejects oversized mutations before queue admission and bounds
  aggregate queued bytes in addition to queue count.

The focused sealed-WAL suite now has 13 passing tests, including the injected
lost-response recovery path. This remains an opt-in probe and is not wired into
production `control/v1`, format-9 `StateToken` resolution, runtime routing, or
production GC/retention.

## Next qualification gate

Run repeated, matched arrival traces rather than one burst: singleton/idle,
Poisson arrivals, short bursts, sustained saturation, multiple hot roots, and
mixed payload sizes. Use equivalent catalog commands and measure queue wait,
service time, end-to-end ACK p50/p95/p99/p99.9, completed operations per
second, request/byte/retry counts for both object-store graphs, memory, CPU,
backpressure, and fully drained maintenance. Keep takeover, lost-ACK,
authorization freshness, historical reads, outbox delivery, retention, and GC
as correctness gates.
