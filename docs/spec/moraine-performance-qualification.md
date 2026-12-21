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

## Warm Catalog request baseline

The historical baseline extends the matched warm runner from Arco main
`63b25bf6fe2fecdc6d14f71c7d6d135c1d39fb6b`. The current bound-route fixture
integrates Arco main at `d83348fd2f1bc6656b110c89169715fd4c87d43c`, including
#628. The workspace version is `0.3.0`.
The published `v0.3.0` tag points to `7eb60dcf1e8a3f3906b238d45ea66cf436ffd93b`.
The manifest in each rehearsal records its own clean source ref, actor build
profile, toolchain and executable digest. Use that ref to identify the result.

Each arm has one exact tenant/workspace root. It starts empty, seeds one
catalog, then creates `first` at sequence 2 and `second` at sequence 3 in one
process with the same S3 backend and clients. `first` is the first eligible
post-seed create. The stock arm uses `ControlCatalogAuthority::create_catalog`
with an idempotency key and the ordinary write gate under `control/v1` format 9.
The current actor shares one exact-root binding registry across the seed and
timed creates, preserving the read-cache ownership introduced in #628. The
fresh stock replay actor creates its own registry and uses the same bound
create path.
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
catalog with zero HTTP PUTs. The staging actor enables `WARM_VERIFY` for
both cold readback and replay, rejecting PUTs before HTTP dispatch and
requiring every request to stay within the actor's tenant/workspace prefix.

Stock replay uses the same keyed create path and absent-marker gate. The
experimental arms use the common [warm receipt reader][warm-receipt-reader]
on their own format-9002 roots, with four inline objects required for the
inline arm and zero for the canonical arm. The
[original `inline-replay` branch][original-replay-branch] also returns the
receipt lookup before render or publish. Its `report_deferred` boolean only
controls acknowledgement reporting after publication. The warm reader checks
the selected layout and opens the authenticated cut.
[Cut hydration][warm-cut-hydration] writes the HEAD, manifest, and selected
artifacts into a private `MemoryBackend`. The warm reader constructs a
catalog authority over that store and calls the [replay helper][warm-keyed-replay].

The loopback fixture measures HTTP transport and excludes in-memory writes
from its counts. The verifier matches the returned revision and receipt
against independent cold readback and requires the exact HTTP GET set on each
experimental root. This replay path performs no format marker probe.

All non-seed creations use a version-conditional HEAD publication. Immutable
objects use create-only PUTs. The loopback server records actual application
separately from dispatch and response, and the verifier reconciles them per
phase. Canonical writes owed at each acknowledgement are tracked separately
from applied writes and projection delivery. The inline successor settles the
first slot's debt and leaves its own slot owed. The canonical successor settles
the first slot and publishes its own artifacts before returning.

For a new bound-route rehearsal, use a host with space for an isolated Cargo
target and a clean checkout. Choose a fresh evidence path outside the
checkout. The runner uses its dedicated target by default and honors an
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

### Historical direct-constructor loopback counts

The pre-integration runs used direct stock authority construction. The latest
of those runs pinned source `540aec50deabf19399b8c01f873ec292728fa014`. Six
balanced `dev` blocks ran 54 actor processes and observed 1,345 HTTP attempts.
The [PR run receipts](https://github.com/daxis-io/arco/pull/629) identify each
measured source commit and executable. The per-arm counts below describe that
historical fixture. The current bound route requires a fresh rehearsal with
its own isolated target and receipt. [#628's matched bound-route
measurements](https://github.com/daxis-io/arco/pull/628) cover its separate
transaction-observation experiment.

Set `ARCO_BASELINE_EVIDENCE_DIR` to the absolute path of the retained
review-fix evidence directory. Verify the receipt from a detached checkout
of the exact historical source below. Its runner verifies the historical
source inventory and retained executable. Offline verification performs no
build or rehearsal.

```sh
historical_head=540aec50deabf19399b8c01f873ec292728fa014
: "${ARCO_BASELINE_EVIDENCE_DIR:?Set an absolute path to the retained evidence directory}"
historical_checkout="$(mktemp -d)"
git worktree add --detach "$historical_checkout" "$historical_head"
(
  cd "$historical_checkout" || exit 1
  python3 -B scripts/tests/catalog_inline_warm_s3.py --verify \
    --blocks 6 --expect-head "$historical_head" --evidence "$ARCO_BASELINE_EVIDENCE_DIR"
)
```

The mutable HEAD GET column is included in total GETs. Stock first had one
injected 503 on that GET across six blocks. Its retry accounts for the range in
requested GETs. The seed HEAD-object GET received a 404 on each empty root.

| Arm and phase | HTTP HEAD requests (marker) | All GET requested / served | Mutable HEAD GET requested / served | HTTP PUT requested / applied | Create-only / version-conditional PUTs | Canonical PUTs owed at ACK |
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
The inline and canonical replay figures are seven and eleven GETs,
respectively, with zero observed transport PUTs in either arm.

| Stock immutable family | First HEAD / served GET | Successor HEAD / served GET |
| --- | ---: | ---: |
| Directory indexes | 7 / 1 | 14 / 2 |
| Transaction metadata | 5 / 1 | 10 / 2 |
| Segments | 2 / 1 | 4 / 2 |
| Manifests | 0 / 2 | 0 / 2 |

### Follow-up directory reuse

Establish a fresh, source-pinned matched baseline on the current bound route
before setting its acceptance thresholds. Count the authority HEADs added by
the observation fence as well as directory HEADs, immutable GETs, and PUTs
on the same six-block fixture. The proposed targets of at most six directory
HEADs for each stock first create and twelve for each successor came from the
historical direct-constructor counts of seven and fourteen. They remain
future targets for that historical comparison.

Limit reuse to one format-9 Catalog write attempt. Bind a reusable directory
to the exact storage backend and tenant/workspace root, the pinned HEAD
identity and opaque version, the selected manifest identity and authenticated
digest, and the owning L0 reference and directory object address. Require the
directory's expected byte length, authenticated digest, and exact opaque
object version. After using the directory and before accepting the result
for publication, recheck that directory's length and exact version at its
scoped object address. A missing, changed, or uncheckable object invalidates
the observation. Discard all attempt-local observations on retry and pin
again. Keep the authority fence, commit-time manifest check, complete replay,
and final HEAD CAS.

Test directory replacement, including a same-length rewrite, and deletion
between the initial read and the post-use check. Also test a HEAD change and
a coincident directory identity in another tenant/workspace. These tests
must show that a stale or cross-scope observation cannot authorize publication.

[warm-receipt-reader]: https://github.com/daxis-io/arco/blob/540aec50deabf19399b8c01f873ec292728fa014/crates/arco-storage-s3/examples/moraine/inline.rs#L361-L382
[warm-cut-hydration]: https://github.com/daxis-io/arco/blob/540aec50deabf19399b8c01f873ec292728fa014/crates/arco-storage-s3/examples/moraine/inline.rs#L112-L186
[warm-keyed-replay]: https://github.com/daxis-io/arco/blob/540aec50deabf19399b8c01f873ec292728fa014/crates/arco-storage-s3/examples/moraine/inline.rs#L341-L357
[original-replay-branch]: https://github.com/daxis-io/arco/blob/540aec50deabf19399b8c01f873ec292728fa014/crates/arco-storage-s3/examples/moraine/inline.rs#L481-L486
