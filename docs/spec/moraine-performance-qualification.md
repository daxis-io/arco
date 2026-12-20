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

## Concurrent immutable publication

The `experimental-parallel-publication` Cargo feature is opt-in. Production
defaults retain serial uploads: the initial matched loopback experiment proved
concurrency and correctness but regressed local ACK latency. Provider latency
qualification is required before considering default activation.

Format-9 commits validate and encode every candidate before starting storage
writes. With the feature enabled, transaction, L0 segment and directory upload as one fixed
batch of three concurrent requests. All three results settle before an error
is returned or publication continues. Optional inline anchor segments and
directories finish next, followed by the manifest and final conditional HEAD
write.

HEAD remains the authority. GC also treats young manifests as retention roots
and expands their dependencies, so a manifest must not upload before its
children succeed. A failed batch may leave successful members as orphans;
those objects cannot establish a committed revision or make a retry successful.
The commit owns the upload futures and does not spawn detached publication.
Canceling during child or manifest uploads prevents submission of the later
HEAD write, although storage may still accept an already submitted upload.
Cancellation during HEAD publication requires the normal response-loss recovery;
it does not prove the commit aborted. Existing retention and orphan collection
rules apply.

With the feature enabled, a commit without inline anchors has three upload
stages instead of five: the batch, manifest and HEAD. It still performs five
PUTs and retains complete state reconstruction,
integrity checks, retry receipts, projection intents and HEAD response-loss
reconciliation. A controlled concurrency test proves the publication ordering;
the warm S3 replay also checks transport responses precede manifest and HEAD
dispatches and reports the observed peak of outstanding PUTs. Provider latency
and throughput require separate matched measurements.

Set `ARCO_QUALIFICATION_PARALLEL_PUBLICATION=1` when running the qualification
scripts to enable the experimental feature. Its default is `0`. Build manifests
record the selected features and profile, and the actor build identity binds
both options as well as source. Offline replay verifies the selected mode's
observed concurrency. Use separate targets for the serial and experimental
builds; neither a lower stage count nor loopback concurrency establishes a
provider latency improvement.

## Transaction preparation observations

Format-9 transactions with an enabled read cache reuse successful immutable
version observations while preparing the mutation. Observations belong to the
transaction's private store clone, so backend, root, scope and pinned revision
cannot be mixed with another transaction. A separately charged 128 KiB budget
counts normalized path/version lengths plus 128 bytes per entry; this is bounded
logical ownership accounting, not an RSS measurement. Once full, uncached version
lookups continue normally. Failed, empty-version and wrong-size observations
are not retained. Cold cache fills still check storage after fetching payloads;
a failed post-read check invalidates the corresponding observation.

This extends transaction snapshot reuse across keys. A later preparation read
can reuse already authenticated cached bytes after an immutable object changes.
Before a new point, range, scan or outbox lookup reuses observations, one HEAD checks that the
authority version still matches the transaction's pinned version. A changed,
missing or uncheckable authority permanently clears and disables these
observations, restoring individual object probes. This preserves reclamation
fences without renewing retention. Already memoized point and range results
keep their existing behavior. Count this additional authority HEAD when
measuring request savings.
Commit drops all preparation observations before complete replay and retains
the existing publication-time availability, integrity, epoch and CAS checks.
Exact readers, maintenance, bounded recovery and authority-8 keep their existing
read behavior. This does not eliminate full-state replay or change the storage
format. Request savings require matched runs with identical initial cache state;
they do not establish a provider latency or throughput improvement.

The warm keyed-catalog-create rehearsal now constructs stock authorities through
the exact-root bindings, reusing the production read-cache ownership across
requests in one actor. Direct authority construction installs a default cache
but does not share it across separately constructed authorities. Apply the identical fixture change to
both revisions for a matched comparison; this workload is not a schema-create
or maintained steady-state qualification.

Use a separate Cargo target for each matched source revision. An actor's build
identity does not independently identify reused dependency artifacts; compiling
only the example can leave a library from another worktree in a shared target.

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
