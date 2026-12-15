# Moraine performance qualification

The goal is to beat Moraine on matched durable catalog workloads, including
successor writes and maintenance. An experimental acknowledgement or a local
request count is not provider performance qualification.

## Reference and acceptance

Moraine's December 3 measurements identify runner revision
`3e4d8fb67f10c9b1c0cfda9919a6d9c359594417` and use an in-region
`c6i.2xlarge`, S3 Standard, and optionally an S3 Express WAL. Twenty serial
small inserts take 722 ms and 207 ms respectively. The timed connection sweep
reports 31/207/682 commits/s on Standard at 1/8/64 connections, and
90/415/736 with the Express WAL. These are same-process connections sharing
a writer; independent writer processes are fenced. The five-catalog fixed-count
run is a different workload and reports different throughput.

Source: [Moraine benchmark method and results](https://github.com/morainedb/moraine/blob/492e5776ca863115b9f38b15fdcbd3df32fbe59e/docs/benchmarks.md).
The documentation revision is distinct from the measured runner revision.

Use these published numbers to screen candidates. A claim that Arco beats
Moraine requires fresh, pinned, side-by-side runs on the same host and store:

- Match the metadata operation, initial cardinality, useful work, durability,
  cache state, client lifetime and storage class. Arco catalog creation and
  DuckLake inline row insertion are not equivalent operations.
- Separate attach, warm durable commit, exact independent readback, and derived
  Parquet visibility. Record process startup outside the warm commit timer.
- Run balanced base/candidate orders and retain all observations, failed
  attempts, executable/source hashes and transport counts.
- Sweep 1/2/4/8/16/32/64 same-process callers using timed windows, then measure
  independent processes separately. Count committed and verified useful work,
  not attempted work or a batch's number of logical members alone.
- Continue through layout and receipt-retention maintenance. Report canonical
  objects still owed at each ACK, maintenance requests/bytes and backlog growth.
- Target at least 20% lower median commit latency and 25% more successful
  throughput than the matched Moraine baseline, with
  no hidden failure-rate, tail-latency, visibility or maintenance regression.
  Report both systems' p50/p95/p99; do not compare Arco p99 with a Moraine median.

The existing 25-mutation/s independent-writer pilot gate remains a separate
minimum qualification. Passing it alone does not meet the Moraine target.

## First change: bind bytes and version in one GET

`StorageBackend::get_bounded_with_meta` returns a bounded complete object and
the opaque version identifying those bytes. `ObjectStoreBackend` consumes one
GET response, rejects oversized metadata before collecting the body, and uses
the existing bounded collector to reject short, oversized or mismatched bodies.
S3 and the scoped/root authority wrappers preserve that native operation.
Backends without a native binding reject this new operation: bracketing a GET
with HEADs cannot prove atomic identity on a store that reuses content ETags.
Their existing read methods are unchanged. A caller
must still CAS against the returned version; a concurrent successor can win
after the GET.

The inline qualification writer uses this operation to pin its current HEAD.
This removes two HEAD requests from each pin without changing its final CAS,
rendered-artifact validation, displaced canonical writes or retained cuts.
The original two-receipt one-object experiment retains its existing path.
Historical reports and traces are unchanged.

The shared control-store pointer loader also uses the native bounded read on
capable adapters. It validates the same format, scope, size and opaque version
before opening a manifest or publishing anything. Only the typed unsupported
operation selects the existing HEAD/range-GET/HEAD fallback; read failures and
invalid responses fail closed. Bounded recovery retains its original reads,
pre-I/O byte reservations and retry accounting. The final publication still
requires the observed CAS version. This changes neither the authority format
nor which scopes use the control authority. Current point reads and scans use
the pinned result directly instead of issuing a preliminary HEAD probe.

The staging build manifest now includes the shared adapter and core storage
sources as well as the qualification actors. Builds default to a dedicated
target under the evidence directory and honor an explicit `CARGO_TARGET_DIR`.
Each actor reports a compile-time digest of the pinned revision and source
inventory before any HTTP operation; execution and offline replay reject a
different or missing digest. The build queries this identity before provider
admission. A recorded source inventory alone cannot prove
that a shared target supplied the matching executable. Rehearse the warm-pair and combined
recovery/collection runners from committed source before a provider run:

```sh
python3 -B scripts/tests/catalog_inline_warm_s3.py --rehearse --blocks 6 --evidence "$warm_evidence"
python3 -B scripts/tests/catalog_inline_combined_s3.py --rehearse --evidence "$recovery_evidence"
```

Evidence directories must be new private paths outside the checkout. Existing
runner admission rules continue to apply. A provider run must use the corrected
source and account for warm successors; earlier staging timings cannot be
restamped as results for this change.

Reducing a pin to one GET is only the first step. The inline path still reads
canonical history and spills displaced objects. Approaching a one-PUT warm
commit requires a separately verified way to reuse an authenticated cut and
keep successor/maintenance work bounded. This change does not add that cache
or change the production authority format.

## Warm Catalog request baseline

The local baseline extends the matched warm runner at Arco main
`63b25bf6fe2fecdc6d14f71c7d6d135c1d39fb6b`. The workspace version is `0.3.0`.
The published `v0.3.0` tag points to `7eb60dcf1e8a3f3906b238d45ea66cf436ffd93b`.
The manifest in each rehearsal records its own clean source ref, actor build
profile, toolchain and executable digest. Use that ref to identify the result.

Each arm has one exact tenant/workspace root. It starts empty, seeds one
catalog, then creates `first` at sequence 2 and `second` at sequence 3 in one
process with the same S3 backend and clients. `first` is the first eligible
post-seed create. The stock arm uses `ControlCatalogAuthority::create_catalog`
with an idempotency key and the ordinary write gate under `control/v1` format 9.
The scope's ADR-045 format-capability marker is absent and every timed create
pays that probe. The native HTTP route also performs its own format gates and
exact-root authority resolution. Deployments default to the legacy authority
unless the root is explicitly bound to `control/v1`. This fixture exercises the
authority boundary directly, with no authenticated caller and an inert
projection notifier. It measures canonical publication and retains the durable
projection intents. Projection delivery, layout maintenance and GC are outside
the measured phases.

An independent cold process verifies the returned catalog rows, keyed receipts
and projection intents at both selected revisions. A third process then replays
`first` against that same root after `second` using the original key, name
`first`, and description `description of first`. It must return the original
catalog with zero PUTs. The staging actor enables `WARM_VERIFY` for both cold
readback and replay, rejecting PUTs before HTTP dispatch and requiring every
request to stay within the actor's tenant/workspace prefix.

Stock replay uses the same keyed create path and absent-marker gate. The
experimental arms use the common [warm receipt reader][warm-receipt-reader]
on their own format-9002 roots, with four inline objects required for the
inline arm and zero for the canonical arm. The original `inline-replay`
command in `inline::operation` also reads the selected receipt before render
or publish. Its `report_deferred` boolean only controls acknowledgement
reporting after publication. The warm reader now checks the selected layout
explicitly and invokes the same receipt lookup on the authenticated,
memory-hydrated cut. The verifier matches the observed revision and receipt
against independent cold readback and requires the exact remote GET set on
each experimental root. This replay path performs no format marker probe.

All non-seed creations use a version-conditional HEAD publication. Immutable
objects use create-only PUTs. The loopback server records actual application
separately from dispatch and response, and the verifier reconciles them per
phase. Canonical writes owed at each acknowledgement are tracked separately
from applied writes and projection delivery. The inline successor settles the
first slot's debt and leaves its own slot owed. The canonical successor settles
the first slot and publishes its own artifacts before returning.

Run the local rehearsal from a clean commit with a fresh evidence path outside
the checkout. The runner uses its dedicated target by default and honors an
explicit `CARGO_TARGET_DIR`. `summary.json` includes per-arm and per-phase
request count ranges, by object family as well as overall. A served GET is a
loopback 200 or 206. The separately identified injected retry remains in the
attempt count. The evidence directory includes synthetic receipts, traces and
the executable and should stay out of Git.

```sh
baseline_dir="$(mktemp -d)"
baseline_head="$(git rev-parse HEAD)"
ARCO_QUALIFICATION_PROFILE=dev python3 -B scripts/tests/catalog_inline_warm_s3.py \
  --rehearse --blocks 6 --evidence "$baseline_dir/evidence"
python3 -B scripts/tests/catalog_inline_warm_s3.py --verify \
  --blocks 6 --expect-head "$baseline_head" --evidence "$baseline_dir/evidence"
```

The single-slot comparison is a bounded experiment on the same synthetic
HTTP fixture, with a matched seed, marker probe and write-debt accounting.
The format-9002 layout and its private renderer are experimental. Use the
historical [#611 in-region release proof](https://github.com/daxis-io/arco/pull/611)
for its own S3 request and timing results, and the
[#594 recovery proof](https://github.com/daxis-io/arco/pull/594)
for its hosted lost-response and collection results. Those ran different
source refs and qualification phases. This request baseline adds local
transport evidence for the keyed Catalog authority and its replay.

### Observed loopback counts

Six balanced `dev` blocks ran 54 actor processes and observed 1,345 HTTP
attempts. The [PR run receipts](https://github.com/daxis-io/arco/pull/629)
identify the original measurement, the initial PR-head reproduction, and
the review-fix reproduction separately. Use each run's `build.json` for its
source commit and executable digest, and its verified `summary.json` for the
per-arm counts below.

The mutable HEAD GET column is included in total GETs. Stock first had one
injected 503 on that GET across six blocks. Its retry accounts for the range in
requested GETs. The seed HEAD-object GET received a 404 on each empty root.

| Arm and phase | HTTP HEAD requests (marker) | All GET requested / served | Mutable HEAD GET requested / served | PUT requested / applied | Create-only / version-conditional PUTs | Canonical PUTs owed at ACK |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stock seed | 1 (1) | 1 / 0 | 1 / 0 | 5 / 5 | 5 / 0 | 0 |
| Stock first | 15 (1) | 6–7 / 6 | 1–2 / 1 | 5 / 5 | 4 / 1 | 0 |
| Stock successor | 29 (1) | 9 / 9 | 1 / 1 | 5 / 5 | 4 / 1 | 0 |
| Stock cold exact readback | 0 (0) | 18 / 18 | 1 / 1 | 0 / 0 | 0 / 0 | — |
| Stock keyed replay | 15 (1) | 9 / 9 | 1 / 1 | 0 / 0 | 0 / 0 | — |
| Inline seed | 1 (1) | 1 / 0 | 1 / 0 | 5 / 5 | 5 / 0 | 0 |
| Inline first | 1 (1) | 5 / 5 | 1 / 1 | 1 / 1 | 0 / 1 | 4 |
| Inline successor | 1 (1) | 4 / 4 | 1 / 1 | 5 / 5 | 4 / 1 | 4 |
| Inline cold exact readback | 4 (0) | 14 / 14 | 1 / 1 | 0 / 0 | 0 / 0 | — |
| Inline format-9002 fixture replay | 0 (0) | 7 / 7 | 1 / 1 | 0 / 0 | 0 / 0 | — |
| Canonical seed | 1 (1) | 1 / 0 | 1 / 0 | 5 / 5 | 5 / 0 | 0 |
| Canonical first | 1 (1) | 5 / 5 | 1 / 1 | 1 / 1 | 0 / 1 | 4 |
| Canonical successor | 1 (1) | 4 / 4 | 1 / 1 | 9 / 9 | 8 / 1 | 0 |
| Canonical cold exact readback | 0 (0) | 18 / 18 | 1 / 1 | 0 / 0 | 0 / 0 | — |
| Canonical format-9002 fixture replay | 0 (0) | 11 / 11 | 1 / 1 | 0 / 0 | 0 / 0 | — |

The stock PUTs are one each for the transaction, segment, directory index,
manifest and mutable HEAD. Both inline layouts owe the four immutable objects
at their first acknowledgement. The four HEADs during inline exact readback
verify the final slot's canonical objects are still absent. Stock cold
readback opens the format-9 current and parent cuts. Canonical cold readback
opens those cuts through the format-9002 wrapper and validates parent
retention. Each makes one mutable HEAD GET, two manifest GETs, and five
transaction/segment/index triples. Inline cold readback uses the final slot
and makes one mutable HEAD GET, one parent manifest GET, and four triples.
Inline replay serves the selected manifest and latest triple from the slot,
leaving two triples plus the mutable HEAD GET. Canonical replay reads the
selected manifest and all three triples in addition to the mutable HEAD GET.

| Stock immutable family | First HEAD / served GET | Successor HEAD / served GET |
| --- | ---: | ---: |
| Directory indexes | 7 / 1 | 14 / 2 |
| Transaction metadata | 5 / 1 | 10 / 2 |
| Segments | 2 / 1 | 4 / 2 |
| Manifests | 0 / 2 | 0 / 2 |

The next candidate is transaction-local reuse of authenticated L0 directory
indexes. A stock create gets each selected directory once but probes its
metadata repeatedly across keyed point reads, the outbox check and commit
replay. Test carrying one exact version per directory through those reads in
the same pinned format-9 Catalog transaction, using the existing
[`cached_directory_with` version-bound path](../../crates/arco-catalog/src/state_store/control_mvp/read_cache.rs#L915).
Bound the candidate to that attempt, with the exact root, manifest digest,
directory reference identity, declared size, raw checksum and opaque version.
Require an exact post-use version check before publication and discard the
attempt's entries on retry. Keep the fresh commit-time manifest check,
complete replay and final HEAD CAS. On the same six-block fixture, require at
most six directory HEADs on every stock first create and twelve on every stock
successor, down from seven and fourteen. The immutable GET and PUT counts
must not grow. Exercise missing objects, version changes and scope isolation
before considering reuse beyond that attempt.

[warm-receipt-reader]: ../../crates/arco-storage-s3/examples/moraine/inline.rs
