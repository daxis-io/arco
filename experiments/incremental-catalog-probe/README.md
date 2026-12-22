# Incremental catalog state experiment

This is the first implementation milestone toward selective catalog writes:
create a schema-shaped record without replaying, cloning or hashing unrelated
catalog state, and publish its row, name index, receipt and intent in one HEAD
compare-and-swap. The harness is a standalone experimental workspace. Its engine is implemented
in `crates/arco-indexed-state` and re-exported through this crate, preserving
existing callers. Production format 9,
catalog APIs and default storage paths are unchanged.

## Ownership and invariants

`Authority` owns one backend- and scope-bound immutable page cache. Each operation
pins the authoritative HEAD bytes **and version from one native bounded GET**.
Backends without that primitive fail closed. A prepared mutation belongs to its
originating authority instance and can publish only against that exact version.
Independent authorities can prepare concurrently; at most one can replace a
given HEAD version. The loser must pin again and revalidate.

HEAD selects an authenticated, ordered copy-on-write B-tree root for each
retained revision. `CREATE SCHEMA` checks the receipt, parent catalog and name
through point lookups, then changes four keys. It hashes changed paths only.
Candidate pages reachable from the new root are embedded in the same conditional
HEAD PUT as the root. Intermediate pages are discarded. The immediate successor
can read acknowledged state without a projection or maintenance worker.

An exact token includes scope, revision and the complete root reference. A fresh
reader accepts it only if HEAD, a selected pack or the selected checkpoint
authenticates that token. Each
child reference commits its digest, encoded length, depth, entry count and key
bounds. Decoding verifies all of those fields against the actual page. Ordered
child intervals establish authenticated existence, absence and interval
exhaustion inductively from a valid initialized tree and validated successors.
This does not repair an arbitrary malformed tree injected by a writer with
authority to replace HEAD.

Receipts retain the original request payload, schema result and logical revision.
Retries with the same payload return the original result and token, including
after successors and packing. A payload mismatch fails. Lost publication
acknowledgments are resolved only by reading an authenticated matching receipt;
otherwise the result remains ambiguous. A read-only retry never issues a PUT.

`scan_at` reads a half-open ordered interval. `complete=true` means that interval
was exhausted. A row-limit truncation returns `complete=false`; missing,
corrupt or over-budget inputs fail rather than manufacture absence.

## Wire format and bounded resources

All objects are below `experiments/indexed-journal-v3/`. State pages and pack
indexes retain their V3 codec and pack-index tag `arco-indexed-journal-probe-v3`.
HEAD begins with that V3 tag and explicitly upgrades to
`arco-indexed-journal-probe-v4` on its first successful checkpoint. Existing token,
state-page and pack identities remain unchanged. These are experimental objects,
incompatible with production format9; no production path is migrated.
SHA-256 commitments frame the fixed prefix `arco/incremental-catalog-probe/v3`,
then the domain length, domain, scope length, UTF-8 scope, byte length and bytes.
Lengths are unsigned big-endian 64-bit integers. Domains distinguish pages,
pack indexes, packs and schema identities. Pages use compact serde JSON with
ordered fields and keys. Independent canonical page vectors in `../../crates/arco-indexed-state/vectors/`
cover live values, generations, tombstones, expiry and scope separation.
Tombstones and expiry are committed by the codec; mutation/deletion and expiry
policy are not implemented by this schema-only API.

| Resource | Bound |
| --- | --- |
| Page fanout / depth | 16 / 8 |
| Encoded page | 64 KiB |
| Key / value | 1,024 bytes / 2 KiB |
| HEAD bytes / recent roots | 256 KiB / 8 |
| Selected packs | 4 |
| Pack bytes / index bytes | 4 MiB / 128 KiB |
| Foreground immutable reads per operation | 32 ranges |
| Foreground selected read bytes, including HEAD | 512 KiB |
| Checkpoint input metadata | 128 ranges / 8 MiB, including pinned HEAD and pack index |
| New checkpoint metadata bundle | 4 MiB / 2,048 rendered pages |
| Checkpoint page fanout / depth / bytes | 16 / 8 / 64 KiB |
| Maintenance collision verification | One range, at most 4 MiB + 1 byte |
| Range result | 128 rows |
| Cache charged ownership | 2 MiB per authority |

Cache charging includes encoded page/directory bytes and reference overhead; it is not an
RSS limit. A session reuses authenticated pack directories and pages. It does
not issue remote metadata HEAD checks for cached immutable bytes. This is safe
here because there is **no reclamation**: a production cache needs explicit
retention/liveness and authorization freshness contracts before reuse.

The foreground read budget is checked before each range request. Page lengths
are committed, so a cold read does not first probe object metadata. `Work`
reports native HEAD-object GETs, range calls, returned bytes, attempted PUTs,
selected leaf entries, authenticated pages and candidate hashing. Candidate hash
counters are not total CPU/hash work. Independent backend counters in the tests
check the successful, recovery and retry paths. Failed test admissions also have
their backend request counts retained by the scaling runner.

## Packing and exact revisions

Packing writes one immutable binary object containing an authenticated JSON
directory, all recent roots and the inline page payloads. It selects that object
with a second HEAD CAS and clears the inline tail. Relocation changes no logical
revision or root commitment. Readers fetch the directory and required page
ranges rather than replay transaction history. Existing immutable base pages
remain selected transitively through their content-addressed references.

A packer losing its CAS leaves an unselected object; it does not remove input
pages. A retry encountering an identical previously uploaded pack verifies its
bytes and accounts for that read. This maintenance read has a separate bound:
the admitted pack length plus one byte, at most 4 MiB + 1, in addition to the
bounded HEAD read (and a second HEAD read if publication recovery is needed).
The extra byte detects a longer object. Fixture-page collision verification
uses the same helper with a page-sized request. It is not part of the foreground
32-range / 512-KiB budget. Current inline HEAD sizing further constrains generated
pack payloads to less than 192 KiB; the pack format's 4-MiB cap is an outer limit.
There is no reclamation of orphans.
Packing several revisions therefore costs two PUTs total, rather than emitting
four deferred objects per revision. This is not an unbounded maintenance system:
at four active packs it applies backpressure. `checkpoint()` can archive the
oldest pack's token/page directory and recover a slot without copying its data.
Larger cold-history/provider qualification, retention and GC remain open.

## Reproduce

From the repository root, using Rust 1.95+:

```sh
cargo shared test --locked --manifest-path experiments/incremental-catalog-probe/Cargo.toml
cargo shared clippy --locked --manifest-path experiments/incremental-catalog-probe/Cargo.toml --all-targets -- -D warnings
cargo shared fmt --manifest-path experiments/incremental-catalog-probe/Cargo.toml -- --check
```

Set `ARCO_INCREMENTAL_REPORT=/absolute/path/report.json` on the test command to
retain scaling samples. The memory backend loads 100, 1,000 and 100,000 unrelated
schemas before measuring cold and warm creates. Initialization constructs the
fixture in bulk and is excluded from mutation samples. At 100,000 schemas it
also fills the admitted tail, records backpressure, packs the tail and tests a
cold successor. Packing request counts and bytes are included separately.
These are work measurements, not remote latency comparisons against Moraine.

The actual S3 adapter can also be exercised against the existing localhost-only
HTTP fixture, with a 100-schema base:

```sh
cargo shared build --locked --manifest-path experiments/incremental-catalog-probe/Cargo.toml --example loopback
python3 experiments/incremental-catalog-probe/scripts/loopback.py --executable /absolute/resolved/target/debug/examples/loopback
```

Resolve the target with `cargo shared metadata --no-deps --format-version 1`
using the same manifest/target overrides as the build. The actor rejects remote
endpoints and unexpected AWS/proxy variables. Its runner supplies only dummy
credentials. It asserts actual HTTP method order, conditional headers, returned
byte counts, fresh exact readback, original-result retry and a post-pack write.
It is not AWS durability, fault or latency qualification.

## Production gates and remaining roadmap

This experiment establishes the data structure and publication slice, not the
full performance vision. In particular:

1. Adapt the production command interpreter and record codec to these authenticated
   point/range inputs. Preserve its policy inputs, revocation freshness, receipts
   and projection ownership; this API does not authorize callers.
2. Specify a new authoritative format, migration/admission rules, token retention,
   reclamation fences and rollback behavior. This experiment's tokens are not
   production `StateToken`s and it cannot open a format-9 metastore.
3. Add bounded checkpoint consolidation and prove recovery/GC interactions before
   removing pack backpressure. Repeated pack-directory misses must stay within an
   absolute request and serial round-trip budget, not just logarithmic complexity.
4. Qualify matched maintained S3 cold/warm latency, p99, sustained throughput,
   failed/conflicting work and total maintenance bytes/requests against Moraine.
   A one-PUT path and local work counts do not establish a 20 ms durable ACK.
5. Add optional coordinated writers and group commit only after the direct path
   is qualified. No resident writer, persistent read projection or group commit
   is implemented here.

## Production interpreter conformance bridge

With the dependent schema-point interpreter change (#656), this workspace now
runs the actual production interpreter through `PointTxn`. The bridge is exposed
only by `arco-catalog/test-utils`; normal builds keep it private. Binary production
keys are reversibly hex-encoded under `kv/` in the ordered index. This preserves
byte ordering; a 1,024-byte index key limit admits the production 255-byte name
boundary. Older experiment binaries with a 256-byte key limit cannot read those
larger keys; no production format admission or compatibility is implied.

A point transaction pins once, overlays staged writes, retains cell generations,
and checks absence against that base. Staged values report no committed generation, matching `ControlMvpTxn`; after publication their stored generation is available. Publication fences the base with the exact
HEAD version. Any point-operation failure poisons the transaction. An interpreter
error requires the caller to discard it. No change is externally visible before
publication. Transactions admit at most 32 point operations, in addition to the
existing byte/range/page/HEAD bounds.

The qualification tests compare response bytes and both staged records to the
same interpreter running over a real `ControlMvpTxn`. They exercise ownerless
and owned records, the 255-byte Unicode name bound, metadata, error parity for admitted inputs,
100/1,000/100,000 complete production-schema fixture entries, conflicting writers,
poisoned staging, exact reads after packing and lost publication acknowledgment.
The localhost actor uses the same adapter and verifies real HTTP work and fresh
exact production record reads after packing. Set `ARCO_PRODUCTION_SCHEMA_REPORT`
to retain the production-codec scaling samples.

The point-interpreter-only bridge above deliberately has **no authorization,
durable command receipt or projection-outbox integration**. The additional
complete-record qualification owner below stages receipt and outbox records. A point publication token proves indexed bytes
were selected, not that a production command can be acknowledged. A lost response
returns `Ambiguous`; it does not synthesize an original-result ACK. The earlier
schema-shaped receipt path remains separately tested. Production command retry,
policy freshness, audit/outbox atomicity and format migration must be integrated
before this can become a live catalog endpoint.

Production-valid records larger than 2 KiB remain deliberately unsupported by
this layout. The negative test proves production accepts such a record while
the indexed transaction returns `UnsupportedAuthorityFormat` and poisons it before any PUT. That case is an
eligibility difference, not validation-error parity.


## Complete-record qualification owner

The new qualification owner in `examples/support/commit.rs` stages a production
schema object, name index, receipt with expiry, and audit projection envelope in
one `PointTxn`. It uses production command freezing, request digests,
`WriteIdentity`, `StoredReceipt` admission and the shared receipt/audit encoder.
The production writer calls that same encoder; its publication path is unchanged.
No external code gains a StateToken constructor. `CommitSource` is codec metadata,
not a read capability. All four records are selected in the same conditional PUT.

V3 retains the stable logical ID introduced in V2 to every revision, selected by HEAD and pack
directories. Its identity commits to scope, the pinned HEAD version and next
revision, before hashing the new state. Receipts and intents can therefore refer
to the successful revision without a self-referential root hash. Bootstrap uses
a separate identity domain. V3 paths and wire tags are distinct from V1/V2;
there is no migration. V3 changes the commitment prefix and byte encoding; independent v3 vectors bind them.

Preparation reloads the real format marker, validates caller scope and applies
existing pre-marker/active-marker owner and replay rules. Release-1 ownership
is shadow metadata; these helpers make no new ACL authorization decision. The
provided owner in the old interpreter fixture is ignored here. A context/root
check prevents borrowing marker evidence from another backend or prefix.
Unsupported class-B policy decisions, decision sinks, snapshot preconditions
and participant writes are rejected before freezing; they are not silently lost.

A successful replay returns the original response only after the production
receipt admits the caller and its logical source resolves to a selected exact
root. A lost PUT reply gets one read-only recovery attempt; an absent, rejected
or unselected receipt remains ambiguous. Recovery never publishes a new candidate.
The retained projection-intent ID is checked for absence, so a future purged
receipt cannot silently overwrite a still-retained intent. Expiry is authenticated
in the cell and remains a purge hint, never a read filter. No GC is enabled.

`Work` covers indexed requests only. Total backend counters include the real
format marker's HEAD and GET. A warm complete-record write currently makes four
storage calls: authority GET, marker HEAD, marker GET, conditional authority PUT.
The marker checks are part of the measured bill. Set `ARCO_COMMIT_RECORD_REPORT`
to retain cold/warm complete-record samples. The loopback runner also verifies
four durable records, bound ownership and original-result replay after packing.
These are localhost protocol and work measurements, not maintained S3 latency.

A live catalog endpoint, actual policy/revocation decision evidence, class-B audit,
consumer delivery/ack/trim wiring, StateToken admission/migration, checkpoints,
retention/GC and sustained matched provider performance remain qualification gates.
The test owner does not activate the new layout or notify a production queue.


## Active-marker reuse and bounded regional diagnostic

`SchemaCommitContext` owns the exact backend/root binding and the same active
format-marker cache used by `ControlCatalogAuthority`. Both call one shared
loader. Only a successfully admitted active marker is retained; pre-marker roots
reload until activation. The cache concerns immutable format capability metadata,
not ACL or revocation decisions. A fresh context still rejects invalid markers.
An already-admitted marker follows the production writer's cache contract.

The complete-record fixture retains its uncached path as an A/B control. After
one seed admits the marker, cached warm writes make authority GET + conditional
PUT, with no marker HEAD/GET. Receipt caller binding and scope checks still run.
The localhost rehearsal verifies both paths, exact four-record reads, and bound
replay from a fresh process, which must admit the marker independently.

The `s3_diagnostic` example is opt-in qualification code: it requires temporary
credentials, the exact regional AWS endpoint, a reserved dated qualification prefix
and an embedded source SHA. The existing object-store HTTP observer rejects
requests outside that bucket/prefix or methods beyond GET/HEAD/PUT. It records
attempts, retries, statuses and response-header times without credentials,
headers, query strings or bodies. Operation timers include complete responses.

Each run bulk-loads 100 production-codec schemas, performs one untimed seed,
then six serial complete-record commits, packing after every two. Three packs
fit within the existing limit. A separate fresh process verifies all four
records at each exact revision. A floor mode measures 4-KiB and 64-KiB conditional
replacements using versions returned by PUT, without inserting a GET. This is a
bounded packing diagnostic, not sustained maintenance, concurrent throughput,
provider failure recovery or production activation qualification.

Diagnostic `Work.put_bytes` counts bodies submitted by logical PUT attempts.
Actual retry attempts remain in the HTTP trace; those bytes are not silently
counted as one transport upload if retries occur.

Build the diagnostic from a clean, committed checkout and verify its embedded
identity before supplying credentials. The environment variable is a compile-time
input; an ordinary build without it intentionally produces an ineligible binary.
For a retained provider run, also record the binary hash, lockfile hash, compiler
version and exact invocation.

```sh
test -z "$(git status --porcelain)"
export ARCO_INDEXED_BUILD_SHA="$(git rev-parse HEAD)"
cargo build --release --locked \
  --manifest-path experiments/incremental-catalog-probe/Cargo.toml \
  --example s3_diagnostic
probe_target="$(cargo metadata --locked --no-deps --format-version 1 \
  --manifest-path experiments/incremental-catalog-probe/Cargo.toml |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
"$probe_target/release/examples/s3_diagnostic" --build-id
```

The request guard admits the SDK's percent-encoded equals signs in authority
prefixes. It rejects dot segments, all other percent encoding and unexpected
path characters before dispatch.

`put-controls` isolates the adapter's scratch-object PUT costs at 4 and 64 KiB:
unconditional overwrite, create-only and version-conditional replacement, with
20 samples per mode/size and rotating order. All objects remain inside the
reserved prefix, away from journal authority. Unconditional scratch writes do not
relax the journal's conditional publication requirement. This compares adapter
paths (including their separate normal/conditional clients), not a pure server
precondition-cost experiment.


## Cache continuity across packing

Candidate pages admitted by the existing decoder enter the authority cache while
rendering reachable pending pages. They remain content-addressed observations:
a failed CAS cannot select their root, and each read still pins HEAD and admits
its revision before resolving pages. Caching candidates before publication avoids
adding a fallible cache operation after a successful durable PUT.

Authenticated pack directories are shared across sessions in the same authority.
The complete selected pack reference is compared on a shared hit; changed byte
extents, path or revision bounds fail closed. The packer also retains its generated
directory after immutable upload. Pages and directories share the existing 2 MiB
charged budget and are evicted together when full. There is still no reclamation;
this cache does not establish policy freshness or a production retention lease.

The six-create/three-pack complete-record test checks GET+PUT on every warmed
create, including successors after packing, and verifies all four historical
records through a fresh authority. A separate cold reader proves directory reuse
across requests and rejects changed pack-reference metadata. Existing conflict,
lost-ACK, corrupted-page, scope and scaling tests continue to apply. The localhost
cached pair now includes a pack and successor in the same process and asserts its
actual GET+conditional-PUT shape. These request counts are local evidence; rerun
the regional diagnostic on the new source before claiming an S3 latency gain.

## Speculative write continuation

A successful point publication can return a consumed `Successor` containing its
exact HEAD bytes and the version returned by PUT. `begin_successor` accepts it
only on the originating authority instance, and stages the next mutation without
an authority GET. The complete-record fixture's `prepare_successor` uses the same
interpreter, caller binding, marker context and receipt/intent encoders. An eligible
warm continuation can therefore publish with one conditional PUT and no reads.

All values from this preparation are speculative. Validation errors and receipt
replay refresh through the regular preparation path before returning an answer.
A competing writer or packer changes the version and makes publication conflict;
retry requires a new HEAD read and complete preparation. A transport error yields
ambiguity and no continuation; recover the receipt through fresh execution.
The value cannot be cloned, serialized, imported from a different authority or
used by current-read APIs. No production policy freshness is established.

The localhost `successor-pair` asserts cold preparation followed by a one-PUT
warm continuation, then packs and verifies the original four records and bound
receipt from a fresh process. Tests cover independent writers, packing conflicts,
foreign authority rejection, refreshed replay and lost-ACK recovery. This is an
opt-in qualification path, not routing, group commit or a WAL protocol. There is
no regional latency claim for this source. Failed speculative preparation's work
is visible in backend/HTTP counters; the fallback result's `Work` covers its fresh
preparation only. Use transport counters for the full failed-attempt bill.

The regional diagnostic accepts `run successor` alongside the cached/uncached
controls. The untimed seed returns the first continuation. Packing discards it,
so timed commits 0, 1, 3 and 5 can use PUT only; commits 2 and 4 pin fresh HEAD
after packing. Each sample records whether it used a continuation. All modes
retain the same six timed four-record writes, three packs and fresh exact reads.
The driver must count the refreshes and packing work as well as uninterrupted
continuation latency; these runs do not represent an unbounded warm service.


`paired-put-controls` is an opt-in transport diagnostic using one single-attempt
object-store S3 client for all modes. Six fresh pairs per size (4/64/256 KiB)
receive alternating unconditional and CAS replacements; create-only uses unique
keys. All six operation permutations rotate, with 36 samples per mode/size.
Every measured body is read back outside its timer. Each pair also requires a
stale-CAS refusal. The trace retains those expected 412s separately by phase.
No objects are deleted. These are scratch keys in the reserved diagnostic prefix,
not authority writes. The direct object-store client bypasses the Arco adapter to
isolate shared transport, and does not measure TLS/upload/service time separately.
The original adapter controls remain available for comparison.


## Compact journal v3 experiment

Values are canonical padded base64 strings inside JSON pages; complete inline
pages use the same encoding inside HEAD. Empty live bytes encode as an empty
string, while tombstones remain null. Decoders reject integer arrays, noncanonical
base64 and values/pages exceeding decoded bounds. Every page still validates its
digest, canonical encoding and parent reference. Logical KV keys remain hex.

V3 uses new object paths, a new format tag and a new commitment prefix; it does
not read, rewrite or migrate V2/production objects. Older vectors remain retained
as historical artifacts. V3 vectors are independently generated with Python JSON,
base64 and SHA-256, covering scope, generations, tombstones and expiry.

Set `ARCO_CODEC_CAPACITY_REPORT` when running the capacity ledger test to record
full HEAD bytes, encoded inline bytes, decoded page bytes, page count, nonpayload
metadata, new record bytes and packing work. It attempts eight complete writes
without intermediate packing, stops on byte backpressure before PUT, then verifies
every admitted record from fresh authorities before and after packing. This is
local memory-backend capacity evidence, not a latency or sustained-service claim.

Recompute the checked-in V3 vectors without Rust using the standard library:

```sh
python3 -B experiments/incremental-catalog-probe/vectors/check_v3.py
```

## Bounded adjacent-pack consolidation

`Authority::consolidate` selects one adjacent pair whose combined historical-root
count fits the existing eight-root pack bound. It fetches each complete pack with
one range request plus one sentinel byte, verifies exact extent, full pack digest,
index bounds and each retained page digest, then deduplicates identical pages.
All roots remain in order. It uploads one immutable replacement and selects it
with one exact-version HEAD CAS. The shared renderer and selector also serve
ordinary packing, preserving collision and lost-response recovery behavior.

The maximum input is two 4 MiB packs plus one byte each, separately accounted
from the 512 KiB foreground budget; output retains the 4 MiB / 128 KiB index caps.
An existing identical output can require the existing 4 MiB-plus-one collision
read; lost selection replies can require a second bounded HEAD GET. These are
additional maintenance work, retained in successful `Work` and transport counters.
No objects are deleted. A losing CAS cannot select the replacement; a lost reply
requires fresh selection readback. No logical revision/root is changed, and fresh
exact reads and bound receipts use the same authenticated cuts after relocation.

This operation can recover a selected-pack slot but cannot store indefinite
history. Four active packs and eight roots per pack remain hard limits. If no
adjacent pair fits, it backpressures before PUT. The optional indexed checkpoint
below archives older history; retention/GC remains a separate contract. Raising
limits or discarding old roots would not satisfy that contract. The tests exercise twelve mutations
and six pack publications with two consolidations, all historical tokens and
complete production records/retries, conflicts, corruption and lost replies.

The [performance work inventory](../../docs/spec/catalog-performance-inventory.md)
tracks known costs, completed experimental fixes and unmeasured qualification gaps.

`run maintenance` extends the regional fixture to twelve complete-record creates,
six packs and two consolidations, retaining the seed. Fresh `verify-maintenance`
checks all twelve exact tokens. `maintenance-race` prepares a new command, then
consolidates before its publication and requires the stale CAS to conflict. This
is a deterministic stale-publication ordering, not a concurrent throughput test.
`maintenance-lost` exits with code 75 immediately after S3 returns successful
selection PUT headers, before the SDK returns to the caller. It emits a safe
trace event and no command success. A fresh process must verify the prior tokens
and compare the emitted selected-pack inventory before and after maintenance;
The inventory is a separate validated HEAD cut, with its version emitted;
it is not the snapshot of the earlier point reads. This simulates loss of delivery to the caller, not an
S3 failure or an unconfirmed in-flight request. Use separate phases/prefixes and
retain the expected refused/injected outcome instead of counting them as writes.


## Indexed historical checkpoint and V4 HEAD

`Authority::checkpoint()` authenticates the oldest selected pack's directory,
then moves its exact token identities and page locations into a persistent ordered
index. It keeps the old pack unchanged. The selected partition is contiguous:
archive revisions `0..=through`, then at most four active packs, then at most eight
recent roots. Exact reads, native receipt recovery and caller-bound source-token
resolution share this selection logic. No historical token is dropped.

The index maps ordered revision keys to complete tokens, and page-digest keys to
pack references and bounded spans. A physical child pointer commits its scoped
node digest, logical bounds/depth/count, immutable path, offset and length.
Canonical metadata nodes use the separate `checkpoint-node-v1` hash domain under
the existing V3 framing. Decoders check exact returned length and digest before
JSON decoding, then canonical encoding and child metadata. A point lookup follows
only an authenticated path; it does not enumerate historical packs.

Changed metadata nodes are rendered children first into one bounded immutable
bundle. Its deterministic write ID commits the selected HEAD version and retired
pack reference, avoiding a content-address cycle with pointers inside the same
bundle. Individual node commitments authenticate every consumed byte; unrelated
bundle bytes are not read. Existing-object collisions compare the complete body.
The operation uploads that one metadata bundle and selects its root, archived
revision bound and active-pack removal in one exact-version HEAD CAS. It never
copies data-pack contents or deletes objects. A lost selection response succeeds
only after fresh validated HEAD readback of the exact archive root and bound.

The first selection changes only this isolated authority's HEAD protocol to V4.
A V3-tagged HEAD with an archive, or V4 without an archive, is rejected. Older V3
readers reject the new tag/field; prepared older writers lose their stale CAS.
There is no downgrade path or automatic production admission. V3 data codecs and
historical token identities stay unchanged. An isolated fixture must already have
its format/caller admission configured; this API does not supply live policy,
revocation, retention or reclamation authorization.

Successful work reports count all HEAD/range requests and submitted/returned body
bytes. Checkpoint construction has a separate bounded metadata-read budget;
foreground lookups retain the existing 32-range/512-KiB budget and fail closed
when exceeded. Sessions and the existing authority cache reuse verified immutable metadata
pages within the same shared2-MiB budget; checkpoint output warms that cache.
There is no process-global cache. Metadata hashing/staging is not included in the state-page hash counters;
those counters are not a complete CPU or resident-memory profile. Checkpoint COW
work and retained obsolete metadata objects still need maintained provider
measurement before any cost or latency improvement claim.

Local acceptance retains all81 revisions across80 schema-shaped writes and76
checkpoints; a second test retains48 complete-record writes and caller-bound
original-result retries. Fresh maintenance counters reconcile with actual backend
calls/bytes and assert data-pack reads are directory ranges only. Adverse tests
cover stale writers, corruption/missing metadata, scope/format mismatch, upload
collision retry, lost selection response and output-cap refusal. The localhost
S3-adapter rehearsal additionally checks immutable create/HEAD CAS headers followed
by fresh four-record reads and original-result recovery. This is not S3 provider,
indefinite-history, sustained-throughput or production qualification.

```sh
python3 -B experiments/incremental-catalog-probe/vectors/check_checkpoint.py
ARCO_CHECKPOINT_REPORT=/tmp/checkpoint.json cargo shared test --locked \
  --manifest-path experiments/incremental-catalog-probe/Cargo.toml \
  --test indexed_schema --test commit_records checkpoint
```

Regional diagnostic modes `run checkpoint` / `verify-checkpoint` retain48 timed
complete-record writes with24 packs and20 checkpoints. `checkpoint-race` tests
stale publication after archiving; its successful maintenance counters are emitted
as `maintenance_work` (also used by `maintenance-race`). `checkpoint-lost` uses
the same exit75-after-confirmed-selection injection as `maintenance-lost`. Keep
all older source-pinned diagnostic receipts separate; these modes do not declare
provider qualification until their actual run receipts pass.

`verify-checkpoint` also submits the original first caller-bound request through
the fresh interpreter and requires the exact original response bytes/token with
no PUT. The run plan retains those response bytes outside ACK timing.


## One selection for packing and checkpointing

`pack_with_checkpoint()` explicitly opts into the checkpoint-capable path. It
pins HEAD once and, if four active packs are already selected, stages retirement
of the oldest pack plus packing of the complete recent tail. The final candidate
HEAD includes both outputs and clears the inline tail. All format, partition and
byte bounds are checked before either immutable upload. It then writes the
checkpoint bundle, writes the data pack and selects both with one exact HEAD CAS.
With fewer than four active packs it uses the ordinary two-PUT pack shape. An
empty tail is a read-only no-op. The existing `pack()` remains V3-compatible and
still backpressures when the active-pack limit is full.

Neither immutable upload is an authority change. Conflicts and upload failures
may leave orphans; previous tokens and input objects remain selected. Lost HEAD
response recovery requires the exact new pack reference, exact archive root and
through bound, and absence of the retired active-pack path in a freshly validated
HEAD. A competing archive advance remains ambiguous even if the new data pack is
still present. No logical revision/token changes, data-pack copying, deletion,
policy cache or production admission is introduced.

The normal full-inventory maintenance bill is three PUTs (two immutable and one
HEAD) rather than four PUTs and two HEAD GETs across separate operations. Each
immutable output retains its4-MiB limit, for at most8 MiB of output. Existing
checkpoint metadata read limits apply before uploads. Each existing-output
collision can add its own4-MiB-plus-one verification read; lost selection can add
one bounded HEAD read. Count those separately from normal requests.

Authority cache capacity is now reclaimed by evicting the least recently used
entry across state pages, pack indexes and checkpoint pages, under the same
shared2-MiB charged budget. Full owner/pointer validation precedes reusable
content access; recency changes no selection, authorization or freshness rule.
Session-owned decoded values survive authority-cache eviction. Recency is updated
on shared-cache hits; eviction scans the bounded cached entries only on capacity
pressure. Candidate bytes never become authority merely by being cached.
`cache_stats()` exposes charged/peak bytes, pressure events, entries evicted and
whole-cache resets, without changing recency. This is not process RSS or a
sustained-cache guarantee.

The local regional-shape fixture records before/after cache counters around each
phase. The instrumented clear-all baseline resets during schema30, followed by
ten immutable reads at schema31. With gradual eviction, both separate and combined
flows retain warm reads under pressure without raising the charge budget. Local
combined accounting is48 foreground publications,24 maintenance selections and
68 maintenance PUTs (four ordinary pairs plus20 combined triples). Regional
before/after measurements remain separate source-bound receipts.

`run combined` exercises48 writes with the combined maintenance API, alongside
unchanged `run checkpoint` for isolating the cache-policy change. `fault-seed`
accepts only `race-seed` or `lost-seed` to prepare an untimed tail. `combined-race`
and `combined-lost` then exercise the joint selection. Fresh `verify-checkpoint`
can admit at most two additional seed revisions in its read plan, so it checks
both newly packed records and archived history. Original48 responses remain the
retry reference; setup writes and fault work are excluded from successful timed
write accounting. Cache snapshots are taken outside the ACK timer.

### Preparation after successful maintenance

`pack_with_checkpoint_successor()` returns `(Work, Option<Successor>)`. Only a
directly acknowledged CAS with a nonempty returned version creates a successor.
It owns the exact validated selected HEAD and that version, belongs to the same
authority instance, and is consumed by the existing `begin_successor` path. It
does not grant current-read or authorization authority. Another writer can make
it stale immediately; the next exact-version CAS still decides publication.
Speculative validation errors or duplicate results must refresh before returning.

A no-op, missing returned version or successful lost-response recovery returns
no successor. Conflicts and unresolved outcomes retain their existing errors.
Callers fall back to fresh preparation in these cases. The existing
`pack_with_checkpoint()` API keeps its Work-only result and discards the optional
continuation. Format, retained history, cache budget and maintenance request counts
are unchanged.

`run combined-successor` uses the same48-write fixture as `run combined`, while
passing each maintenance continuation into the next mutation. The regional-shape
local test records zero foreground HEAD reads rather than23, with the same24
maintenance HEAD reads and116 total PUTs. Set `ARCO_MAINTENANCE_SUCCESSOR_REPORT`
when running tests to retain its phase ledger. The actual-adapter localhost
rehearsal also checks maintenance selection followed by a mutation without another
authority read, while retaining a necessary immutable cache-miss range read,
then fresh historical/complete-record verification.
Provider latency, cold or multi-scope behavior, and production admission require
their own source-bound qualification.

### Paired transport controls at observed payload lengths

`paired-put-controls` accepts one optional JSON argument, for example
`'{"sizes":[50785,88383,173587]}'`. These must be three strictly increasing
lengths in16..=262144 bytes. Unknown fields, extra arguments, oversized plans and
invalid lengths are rejected before requests. Without the argument the existing
4/64/256 KiB lengths remain available.

The same single-attempt client performs overwrite, create-only and ETag CAS.
Each size gets six paired-key blocks, all six operation permutations in each
block, balanced overwrite/CAS key roles, a full-body readback after every timed
write, and one real stale-ETag refusal per block. The six payload-size orders
also each occur once: every size occupies each ordinal position twice. This
removes the former always-small-to-large time ordering. Each invocation retains
324 timed writes,324 readbacks,36 priming writes and18 expected refusals.

`result.sizes` and each sample's `size_position` make the requested lengths and
ordering independently checkable. Select observed lengths from source-bound
catalog receipts and retain that selection/provenance privately with the run.
The generated marker bodies match lengths only; they are not catalog records.
Allocation and readback remain outside PUT timers. These controls isolate
client/key/size differences; they do not decompose TLS/upload/service time or
prove catalog crash durability, production readiness or sustained throughput.

### Captured HEAD component ledger

`journal_bytes::inspect(&authority, &captured_bytes)` is pure: it reads neither
storage nor cache and changes no authority. It requires captured canonical
V3/V4 bytes under that authority's logical scope. It partitions exact wire bytes
into fixed metadata, current/recent tokens, pack/archive references, inline base64
characters and inline framing. The raw JSON field spans reconcile to the captured
body length; this is submitted-body accounting, not wire/billing accounting.

Canonical inline pages are decoded and checked against their references. Separate
counts expose raw cell values, inner value-base64 expansion, page metadata and
framing, and outer inline-base64 expansion. The current root and recent roots are
traversed only through inline pages. External references are counted as boundaries;
their object bytes are unknown. `recent_only_observed` and `unclassified_inline`
describe this partial traversal, not complete reachability or reclaimability.
Obsolete in-memory staged pages are not observable from a published HEAD.

Set `ARCO_JOURNAL_BYTES_REPORT` when running `--test journal_bytes` to retain the
48-write complete-record fixture and post-pack accounting. Its 72 explicit HEAD
captures occur after publication and outside mutation Work; there is no ACK timer
or S3 latency qualification. It reconciles every byte component and each revision's
four newly written values. The ledger changes no codec, state root or read token.

## Opt-in physical HEAD framing

An isolated fixture can use `Authority::new_framed_fixture` to replace outer
page-base64 with a versioned metadata/span directory followed by raw page bytes.
The default constructor remains JSON; readers reject codec mismatches without
fallback. Logical pages, roots, tokens, packs and checkpoints retain their existing
formats. This experiment eagerly reconstructs the legacy in-memory base64 map,
so it makes no CPU or latency improvement claim. See [the wire contract and
qualification boundaries](HEAD_FRAME.md).

Set `ARCO_HEAD_FRAME_REPORT` when running `--test head_frame` to retain two local
48-write complete-record lanes with all packing/checkpoint work charged and
supplemental captures/fresh reads/retries separately reconciled. Comparisons
include all frame overhead and compare both representations of each same HEAD.
Six independent Python/Rust vectors pin the physical bytes.

## Matched stock and inline fold cost

The driver builds both arms from one source tree. The fixture delta starts
at `e4dbb343c8543aaf39edbce2a166eac5d3388191`, the main base that incorporates
the stock loopback harness and the checkpoint-capable successor to #680.
The receipt identifies the executed commit and tree, actor SHA-256, and
SHA-256 of the binary Git diff from that base to the executed commit. The
workflow verifies the checkout against the event's head and uploads an archive
with the raw receipt, diff, checksums, and `rustc -vV` output.
#685 addresses retention separately.

Each arm writes the same 100-schema fixture and runs 16 serial keyed creates
with the same frozen identifiers, request fields, timestamps and principal
`alice`. `seed_generator_input_sha256` hashes the serialized generator rows
before storage and checks common input only. Every complete create response
must match. Stock loads through a format-9 transaction, which offsets its
sequence by one. Stock uses workspace alias `fold-stock` and indexed uses
`fold-index`, each in a fresh scope on the same loopback harness with identical
HTTP settings. Two blocks each run both arm orders in fresh fixtures. The driver
requires phase and admission-path counts, HTTP attempts and applied writes
to repeat for the corresponding arm order. Byte totals and timings are
observations.

### Admission and acknowledgement

- Both actors directly seed an active scope-bound marker with a synthetic
  attestation, bypassing the operational drain. Both validate the marker
  on first use and hold the active marker in process. The trace distinguishes
  the initial marker HEAD/GET from resident-marker calls.
- The stock test-utils `FrozenSchemaCommit::execute_stock` invokes the real
  format-9 mutation loop with a fixture timestamp override. The default
  Class B check takes its disabled/no-decision branch. Format-9 transactions
  stage the bound receipt and projection intent and invoke the injected
  no-op notifier after publication. The indexed fixture directly pins and
  prepares through `SchemaCommitContext`, using the production schema
  interpreter, write identity, receipt and intent codecs. It rejects Class B
  audit inputs and decision sinks at freeze, stores the intent in the indexed
  journal, and does not invoke a notifier. The benchmark excludes API
  authorization, production governance, and projection delivery. The fixture
  exercises owner derivation and records the resulting owner. Projection
  delivery backlog is unmeasured.
- Stock derives the owner from the active scope-bound marker and caller, then
  passes `owner` and `owners_allowed` to `apply_command`. The
  [CreateSchema dispatch](https://github.com/daxis-io/arco/blob/9dff7437bfb17ad308a99d9f7d23a71105708ed3/crates/arco-catalog/src/catalog_authority.rs#L4593-L4613)
  forwards only `owner` to the shared interpreter. The
  [indexed fixture](https://github.com/daxis-io/arco/blob/9dff7437bfb17ad308a99d9f7d23a71105708ed3/crates/arco-catalog/src/catalog_authority/commit_records/fixture.rs#L172-L190)
  invokes that interpreter directly and additionally refuses a nonempty owner
  without a format permit. That defensive refusal branch is unmeasured.
  Both use
  [`owner_for_create`](https://github.com/daxis-io/arco/blob/9dff7437bfb17ad308a99d9f7d23a71105708ed3/crates/arco-catalog/src/authz/ownership.rs#L103-L122),
  which requires both a principal and a format permit for the scope. The
  benchmark observes `ownerPrincipalId: alice` in the create responses and
  caller-bound receipt acceptance and refusal. The
  [v3 hosted receipt](https://github.com/daxis-io/arco/actions/runs/50828726302/artifacts/17451807557)
  records those observations at measurement head
  `42a57b33030eaf249dcab227262af7b54af78a43`. API authorization and
  production governance remain outside that scope.
- Each indexed first pin and post-maintenance pin uses a fresh HEAD GET.
  A genuinely continued create uses the predecessor capability. The driver
  distinguishes the actual suffix path from an offered continuation that
  fell back to pinning and requires the scheduled alternation to pass.
  Every indexed create must attempt and apply exactly one HEAD CAS with no
  other PUT. Each actual successor must issue only that CAS. The stock
  arm follows its ordinary format-9 pin and conditional publication loop.
  This qualifies result visibility after acknowledged conditional selection
  within the fixture. Conflicts and lost replies are outside the schedule.
- Foreground timing runs from request freeze through an encoded response.
  Stock serializes its fixture response after the writer returns. Indexed
  preparation encodes the response before its publication call. The driver
  accounts for both, including any repin and marker I/O. Parsing and packaging
  the receipt occur outside the timed operation.

### Maintenance and readback

Indexed packs every two creates, consolidates before packs five through seven,
and checkpoints before pack eight. This cadence is controlled by the test.
After the eighth pack, a charged terminal checkpoint leaves three selected
packs and zero inline pages. Stock uses its normal L0 threshold and runs one
admitted durable consolidation after create 16, leaving no L0 refs or
selected maintenance intent. This is the measured stopping rule. Active
indexed packs, archived roots, selectable older stock revisions and live
L1 segments represent distinct physical history and remain retained.

The receipt records selected inline bytes, active pack counts and pack/index
bytes, root counts, archive coverage and root object bytes. Separately, the
driver records its four-slot reference limit and counts adjacent pairs with
a revision span strictly below eight. These heuristics describe the selected
layout. The driver performs no follow-on admission probe or estimate of
remaining maintenance work. The stock view records selected pointer and manifest lengths,
L0 transaction references/bytes, L1 segment/index references/bytes and the
selected intent. These metrics describe the selected cut and do not enumerate
the full retained object closure. Exact-read samples report the transport
cost of reaching the first two revisions after maintenance. Those reads use
indexed point lookups and the stock authenticated manifest walk, respectively.

Fresh actors check row, name, receipt and intent at the first two revisions.
They then replay the original requests through the indexed receipt path and
the stock mutation loop and refuse both a changed digest and a changed
caller. Each arm must return its original complete response. The cold stock replay
runs through the stock mutation loop and compares its full response to the
original. Exact reads and all retries must attempt zero PUTs. Stock verification uses the test-utils
`verify_stock` helper and layout uses `DurableMaintenanceWorker::consolidate_fixture`,
which drives the existing bounded fixture orchestration of the durable worker.

### Reproduce

From the repository root on a clean tracked checkout:

```sh
manifest=experiments/incremental-catalog-probe/Cargo.toml
ARCO_FOLD_BUILD_SHA="$(git rev-parse HEAD)" cargo shared build --locked \
  --manifest-path "$manifest" --example loopback -j 2
target="$(cargo shared metadata --locked --manifest-path "$manifest" --no-deps --format-version 1 |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
python3 -B experiments/incremental-catalog-probe/scripts/fold_cost.py \
  --executable "$target/debug/examples/loopback" --fixture-diff fold-cost-fixture.patch > fold-cost.json
shasum -a 256 fold-cost.json fold-cost-fixture.patch
```

The **Incremental Catalog Probe** workflow archives the raw HTTP trace and
checksums. The request and response metrics count HTTP body bytes and retain
separate maxima for authority HEAD PUT request bodies and HEAD-object GET
response bodies. The receipt retains each selected HEAD length. Charged
mutations include every foreground and scheduled layout sample, including
terminal work. Whole-workload totals also include activation, exact reads,
and recovery. p50/p99 use nearest rank and include sample counts. Mixed
phases contain different operations. Summed actor time excludes process
launch overhead. Body byte and latency observations apply to this bounded schedule and
stopping rule, debug binaries, and process-memory S3 fixture. Provider durability, sustained
throughput, policy admission, and provider costs remain unmeasured.

The original `fold-cost-v1` run observed commit
`fa1b071a2d72fd10d44581a4d8d0202264ad5269` under the earlier stopping rule.
Its [immutable hosted receipt](https://github.com/daxis-io/arco/actions/runs/50816092362/artifacts/17444838163)
has JSON SHA-256 `582372f2b2448d236d49a1df4a565356d0f6ab5917890c3a936d68674c22741f`.


The historical `fold-cost-v2` run observed commit
`9dff7437bfb17ad308a99d9f7d23a71105708ed3`.
Its [immutable hosted receipt](https://github.com/daxis-io/arco/actions/runs/50822862446/artifacts/17447389286)
has JSON SHA-256 `30a72f74b02e6ea6e96bdbbd1b2bf6599a6d370e5bf1a3457267c01129fcafd1`.

## Advisory fold-retention reachability (simulated)

`Authority::plan_fold_retention(pins, intents)` is a read-only dry run in
`crates/arco-indexed-state/src/retention.rs`. It never writes, deletes or grants
reclamation authority. It pins HEAD, lists the `experiments/indexed-journal-v3`
inventory, and walks every page reachable from recent roots, selected-pack roots and
the supplied pins, protecting HEAD, selected packs and standalone pages. Each unselected
pack is reported in `reclaimable` only if its name matches its digest and all of its
roots and pages are already retained by the selection. Anything else lands in
`unverified`, including checkpoint archive objects. The plan re-pins HEAD last. It
returns no keys when HEAD is missing or unreadable, a pin is not retained, listing
fails or omits HEAD, a selected pack or a reachable page, HEAD moves during
determination, or a `FoldIntent` is open.

Limits: there is no durable pin or publisher registry. Pins and `FoldIntent` are
fixture-local, in-process evidence, not an authoritative registry. Only folds are
modelled, so `pack()` or fixture uploads in flight are not protected. A `FoldIntent` is
single-use across all clones and bound to one authority. `consolidate` atomically claims
`Running` before its first await and records the pinned HEAD version, input pair,
intended output and outcome once. Overlap and any later call are rejected without
storage effects, and a cancelled call stays open permanently. `release` works only for
the bound authority (including the idempotent closed answer), and only after the attempt
is recorded. It closes only on read-only HEAD evidence for an outcome the attempt itself
returned: a `Conflict` after HEAD moved, or `Ok` (including replay-acknowledged) with the
exact intended output selected and the inputs unselected. An unresolved
(`Ambiguous`/failed) intent never closes. A later, distinct fold can select the identical
content-addressed output, but that proves reachability only. It does not show whether the
original CAS applied or lost, and this fixture has no attempt-specific evidence. The
planner refuses whenever such an intent is supplied. An independent fresh intent closes
only on its own evidence and never clears the original.

Porting note: the reviewed behavior from #685 at `dd65c99a` is carried onto the moved
engine (`arco-indexed-state`) with one additive seam. `consolidate` delegates to a private
observed variant, and the planner's types are re-exported. No storage format, commit,
replay or production path changes. Checkpoint archive objects are never reported
reclaimable by construction, because they are not packs. No fixture exercises archived
history.

`tests/fold_retention.rs` covers: pre-fold tokens resolving exact results and receipts from
the folded pack without touching its inputs (and excluding newer schemas); a held-CAS
overlap; a staged-before-CAS barrier with a forced conflict whose revalidation preserves
the winner and receipt; replay-acknowledged lost ACKs with a single applied HEAD
publication; unrelated outcomes not releasing an unresolved fold; every refusal, including
omitted HEAD/page/pack listings and an unreadable selected payload; and zero PUT attempts
and deletes around every plan. Output is advisory and makes no latency or provider claim.

### Versioned loopback fold qualification

The Incremental Catalog Probe runs one stock/inline pair from the matched
fold-cost driver through the digest-pinned Compose MinIO lane. The same
100-schema seed and 16 schema commands exercise eight inline packs, three
folds, and two checkpoints, with stock terminal consolidation. The receipt
includes foreground and charged maintenance timings, attempted and applied
PUTs and body bytes, and terminal layouts. Timings include the loopback HTTP
recorder. Use the receipt to compare fixture work and storage effects.

After the measured pair the driver submits one extra inline create and
drops delivery of MinIO's successful conditional PUT response. A fresh
actor replays the create at the applied current token (revision 17). It
compares the replay response as parsed JSON to the prepared response and
checks the four stored values byte for byte at that token. Fields encoded
in those values are covered by the byte comparison. Expiry metadata is
outside the value comparison. The reopen phase must issue zero PUTs.

Both the normal full HEAD GETs during replay and a separate CLI GET by
explicit version ID must match the applied HEAD's body SHA-256, ETag and
version ID. The wire CAS uses the ETag as its precondition. The bucket
starts empty and the final inventory must account for every applied
write, exactly one additional version from the fault phase and zero
delete markers. The matched workload's separate readback checks still
exercise its earlier logical revisions.

The retention gate runs on revision 17 with the terminal checkpoint
archive preserved through revision 10. Revision 16 is supplied to the
planner as a fixture pin. A successful scoped LIST must accompany an
`InventoryIncomplete` refusal and zero reclaimable keys on this
checkpointed selection. A separate planner call with a synthetic open
`FoldIntent` must refuse with `FoldInFlight` and zero reclaimable keys.
The synthetic intent is introduced solely for that check. A durable retention proof requires a trusted owner
coordinating reader pins, in-flight publishers, retained versions, and
reclamation. Regional S3 measurements require a separately approved
versioned general-purpose bucket and fresh prefix, source-bound actor,
scoped writer session and independent owner inventory, with an explicit
resource and cleanup owner. The previous regional diagnostic used a
retired disposable stack. The shared-selector staging admission applies
to its own actor and workload.

To reproduce, use a dedicated Docker host with free loopback port 9000.
Start the repository's MinIO fixture under a fresh Compose project. Build
the loopback example from a clean checkout with Python assertions enabled
for the driver.

```sh
export COMPOSE_PROJECT_NAME=arco-inline-fold-proof-$(date +%s)-$$
docker compose up --detach --wait --wait-timeout 180 minio-init
docker compose exec -T minio-init mc mb emulator/moraine-loopback
docker compose exec -T minio-init mc version enable emulator/moraine-loopback
manifest=experiments/incremental-catalog-probe/Cargo.toml
ARCO_FOLD_BUILD_SHA="$(git rev-parse HEAD)" cargo shared build --locked --manifest-path "$manifest" --example loopback
target="$(cargo shared metadata --locked --manifest-path "$manifest" --no-deps --format-version 1 |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
python3 -B experiments/incremental-catalog-probe/scripts/fold_cost_versioned.py \
  --executable "$target/debug/examples/loopback" > fold-cost-versioned.json
```

The CI artifact includes the clean source commit and tree, lockfile and
toolchain hashes, compiler identity, executable digest, emulator image
identity, and per-file receipt checksums. Actions publishes a separate
SHA-256 for the downloadable ZIP.

### Regional AWS receipt contract and offline gate

The regional plan extends #800's matched workload to a versioned AWS
general-purpose bucket. #680's retired regional diagnostic measured a different
workload and provides historical context only. The existing versioned Compose
MinIO gate still qualifies loopback behavior. A synthetic receipt tests the
offline verifier's acceptance and refusal paths. A retained #800 MinIO receipt
can exercise the matching, HEAD-chain, fault-boundary, and version
reconciliation helpers with its recorded wire rows. It carries one pair and
lacks the regional plan, invocation-tagged rows, and independent inventory
before replay. Regional evidence requires a capture from the approved
regional run and the full verifier.

Run the offline verifier with Python 3.11 or newer and assertions enabled.
Both inputs are local JSON files. Start with an independently recorded plan,
then compare it with the captured receipt.

```sh
scripts=experiments/incremental-catalog-probe/scripts
python3 -B -m unittest discover -s "$scripts" -p test_fold_cost_regional.py
python3 -B "$scripts/fold_cost_regional.py" --plan approved-plan.json regional-receipt.json
```

#### Plan and receipt

- Both files carry an `identity` object. It pins `evidence_kind` (`regional-aws`
  for a provider capture or `synthetic` for tests), `source_sha`, `source_tree`,
  `binary_sha256`, `region`, `bucket`, `bucket_owner`, `allocation`,
  `allocation_prefix`, `writer_principal` and `inventory_principal`. Record the
  effective writer and independent inventory session identities and the
  allocation approval reference. The receipt uses protocol
  `fold-cost-regional-v1`.
- Each plan `pairs` entry supplies `order` and `prefixes` keyed by arm. Use an
  even number of pairs, starting stock/inline and alternating. Each object
  prefix has the form
  `<allocation_prefix><trial>/tenant=moraine/workspace=<fold-stock|fold-index>/`.
  Each arm prefix must be unique across the receipt. The regional adapter
  maps the physical trial prefix while preserving the logical tenant and
  workspace passed to Catalog.
- Each receipt pair repeats the plan fields and carries `arms`, `actors`,
  `inventory`, `lost_cas`, `reopen` and `explicit_version_get`. Use #800 phase
  samples and wire rows in `arms`, including all six historical readback and
  admission checks. Preserve the seed input hash, each complete create
  response, elapsed time, and all attempted requests, including failures and
  retries. `attempt_end` is cumulative per invocation. Trace rows use
  physical object keys, and their `phase` and `invocation` must match the
  originating actor role and its recorded process invocation. Keep attempts
  with no storage response in order with a null `storage_status` and null
  `response`. A null status or a missing response to the actor disqualifies
  the receipt, except for the deliberate `"dropped"` delivery after the
  fault's observed storage HTTP 200.
- The verifier requires the #800 seed, foreground, and maintenance phase
  order. Each arm creates its exact authority HEAD during activation with
  `If-None-Match: *`. Each later phase has one HEAD PUT attempt and uses the
  preceding successful HEAD PUT's returned ETag as its `If-Match`. This
  covers the stock authority's format-9 pointer and terminal consolidation
  and the inline authority's indexed HEAD, packs, folds, and checkpoints.
  The ETag chain comes from observed storage acknowledgements. Inline
  successors can use the previous acknowledgement without a new HEAD GET.
  The verifier checks actor-reported historical readback and refusal outcomes
  and matches the foreground responses. Inspection of object layouts, the
  placement of marker admissions, and timing analysis remain separate
  evidence checks. The MinIO advisory retention gate has its own scope.
- `actors` maps `stock-fold-run`, `stock-fold-verify`, `inline-fold-run`,
  `inline-fold-verify`, `inline-fold-lose` and `inline-fold-reopen` to the
  observed source SHA and tree, executable SHA-256 and writer principal using
  the identity field names. Each actor records a unique process `invocation`
  plus `started_ns` and `finished_ns` on a common recorder monotonic clock.
  Run and verify each arm in the planned order. After both arms, run the
  fault and start a fresh process for replay.
- `inventory[arm]` contains `before` and `after_workload` observations. The
  inline arm also has `after_fault` and `after_replay`, bracketing the fresh
  replay. Each observation carries `principal`, `captured_ns`, `versioning`
  and `page`. Use a single complete owner ListObjectVersions response for the
  exact arm prefix with `MaxKeys` 1000. Preserve the response `Name`, `Prefix`,
  `MaxKeys`, `IsTruncated`, `KeyMarker`, `VersionIdMarker`, `NextKeyMarker`,
  `NextVersionIdMarker`, `Delimiter`, `CommonPrefixes`, `DeleteMarkers` and
  `Versions`. Normalize absent cursors and delimiter to empty strings, and
  absent collections to empty lists only after parsing the complete response.
  Retain each version's `Key`, `ETag`, `VersionId`, `Size` and `IsLatest`.
  A partial response, a truncated page, a cursor, delimiter, or any delete
  marker fails v1. Each arm begins empty. Every following inventory must
  reconcile every applied write and latest version by key.
- `lost_cas` is a `lost-cas` phase sample with exactly one PUT attempt, the
  inline schema-create HEAD CAS at the terminal selection. Count failed PUT
  attempts too. The CAS must be the last request from the fault actor and
  must target the terminal inline HEAD key with `If-Match` set to the ETag
  returned by the terminal checkpoint. A retry, post-drop reread, or any
  other request after the drop fails this boundary. Record the provider's
  HTTP 200, returned ETag and version ID, and the dropped response.
  Record the application outcome
  `Ambiguous`, the full applied HEAD as `head_body_base64`, SHA-256 in the
  wire row, and the prepared `response` and `records` from #800. Add
  `result.request` with `operation` (`create_schema`), `principal` (`alice`),
  `idempotency_key` (`n16`) and the frozen request `digest`.
- `reopen` is a `reopened-receipt` sample. Capture the actual repeated
  `request`, `response`, duplicate flag `duplicate`, current revision 17
  `token`, `adapter_version` and four `records` as key and byte-vector pairs.
  The verifier checks the original receipt binding, matches its response
  and four stored values, and requires zero mutation attempts. It reconciles
  each inventory with the wire trace and directly compares all retained
  version entries before and after replay, independent of listing order.
  Coverage of record bytes
  follows #800's value comparison and excludes expiry metadata.
- For every current full HEAD GET during replay, include the raw response
  byte count and SHA-256 as `response_bytes` and `body_sha256`, the returned
  ETag and version ID, and a null `requested_version_id`. The independent
  `explicit_version_get` uses the same full GET fields plus `principal`,
  `bucket`, `captured_ns` and the actual `requested_version_id`. It must
  request the exact applied version between the fault and replay. Both
  reads match the applied HEAD by bytes, ETag and version ID.

The verifier compares the declared region, bucket owner, allocation and
session identities with the supplied plan. The bucket name and prefixes also
match the owner listing, and the declared inventory principal and bucket
match the version-specific GET. The source commit, tree and executable hash
match across the plan and attributed actor records. These checks bind fields
within the files. The allocation record and raw collector evidence must
independently establish AWS account, region, bucket ownership, role
separation, source and executable provenance, and capture completeness.
Preserve raw owner responses, wire logs without secrets, build provenance and
file checksums for that review.

#### Provider work still gated

The allocation owner must approve the exact account, region, versioned
general-purpose bucket, fresh reserved scope, writer and independent inventory
roles, run window and expected write envelope. A named operator must accept
the run and abort criteria. Record who owns the allocation and who can later
authorize cleanup. Scope the temporary writer to the trial prefixes and
required read/conditional write operations, use an independent read-only
owner session for versioning, ListObjectVersions and explicit-version GET,
and isolate the prefixes from other writers, lifecycle rules and cleanup
during capture. Preserve failed attempts and every version until reviewed.

A separate provider adapter must build and verify the clean source-pinned
actor, bind the approved regional endpoint and expected bucket owner, enforce
the physical prefix and role boundaries, and capture all wire attempts before
normalization. Use the real scoped S3 storage path for the matched phases.
For fault injection, observe and retain the real successful conditional PUT
response before dropping delivery to the actor. Capture the actor's ambiguous
outcome and prevent a transport retry from replacing the one-attempt fault
with a second write. Capture complete owner inventories at the specified
boundaries and a full version-qualified GET, then have the fresh actor replay
the same frozen request and emit its actual results. Retain the paired raw
evidence and the identity and checksum manifest. Provider qualification
remains blocked on that adapter, allocation-owner approval and a named
operator.
