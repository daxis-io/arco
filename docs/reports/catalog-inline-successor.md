# A one-PUT create and its next writer

This local experiment starts with one stock format-9 seed on a fresh loopback
S3 root. The next two keyed catalog creates are the measured pair. Only the
qualification example accepts the experimental commands, and only on
`inline-proof-*` workspaces. The first create conditionally replaces the seed's
HEAD with experimental version 9001. A stock reader, outbox scanner, epoch
claimer or writer that encounters that version refuses it.

## Matched measurements

Twelve blocks each used fresh workspace roots and the same three fresh UUIDv7
keys and catalog inputs across arms. All six arm orders ran twice. Each
commit used a new process and S3 client against numeric loopback. The actor
timer starts after client construction and includes the entire operation
through the conditional HEAD acknowledgement. It excludes process startup,
stdout, fixture setup, the stock seed, independent reads, and replay. The
pair is the sum of the two measured calls in that arm and block. The
fixture counted all HTTP attempts during each call.

| Pair | First HEAD / GET / PUT | Second HEAD / GET / PUT | Pair HEAD / GET / PUT | Immutable PUTs outstanding after first / second ack | Median first / second / pair (ms) |
| --- | --- | --- | --- | --- | --- |
| Stock + stock | 17–19 / 6–7 / 5 | 31 / 9 / 5 | 48–50 / 15–16 / 10 | 0 / 0 | 23.113 / 34.216 / 57.223 |
| Inline + inline | 2 / 5 / 1 | 2 / 4 / 5 | 4 / 9 / 6 | 4 / 4 | 14.578 / 20.733 / 35.379 |
| Inline + canonical | 2 / 5 / 1 | 2 / 4 / 9 | 4 / 9 / 10 | 4 / 0 | 14.745 / 22.554 / 37.278 |

The first inline create defers four immutable writes. Both successors pay those
four. The inline successor leaves four of its own outstanding, for ten
total if later materialized, before any separate fold CAS. The canonical
successor finishes both closures by its acknowledgement.

The stock authority reads and validates against the remote fixture. The
prototype fetches the pinned catalog closure and runs the authority's reads
and validation against a private MemoryBackend. That changes the number of
remote HEADs and GETs as well as PUTs. The acknowledgement timings include
both changes, so they cannot isolate the latency effect of eliminating PUTs.
They cover a debug binary, fixture ETags, a cold client and local HTTP.

<details>
<summary>Each paired sample in microseconds (first / second / sum)</summary>

| Block | Stock + stock | Inline + inline | Inline + canonical |
| ---: | ---: | ---: | ---: |
| 1 | 23220 / 34047 / 57267 | 14571 / 20112 / 34683 | 14615 / 22414 / 37029 |
| 2 | 22837 / 33450 / 56287 | 14476 / 20980 / 35456 | 14282 / 21817 / 36099 |
| 3 | 24039 / 34281 / 58320 | 14584 / 20281 / 34865 | 14928 / 22952 / 37880 |
| 4 | 23289 / 38489 / 61778 | 14737 / 20592 / 35329 | 14481 / 22390 / 36871 |
| 5 | 23474 / 33025 / 56499 | 15071 / 20357 / 35428 | 14720 / 22333 / 37053 |
| 6 | 22115 / 34666 / 56781 | 14344 / 20749 / 35093 | 14664 / 22948 / 37612 |
| 7 | 23027 / 34151 / 57178 | 14503 / 20717 / 35220 | 15057 / 22303 / 37360 |
| 8 | 23198 / 33888 / 57086 | 14756 / 20005 / 34761 | 14502 / 22694 / 37196 |
| 9 | 22803 / 35087 / 57890 | 14457 / 21117 / 35574 | 15131 / 22762 / 37893 |
| 10 | 22800 / 35250 / 58050 | 14566 / 20934 / 35500 | 15322 / 22834 / 38156 |
| 11 | 23430 / 34584 / 58014 | 15063 / 21669 / 36732 | 14769 / 21861 / 36630 |
| 12 | 22574 / 33496 / 56070 | 14792 / 21235 / 36027 | 15215 / 23026 / 38241 |

</details>

The 12-block run at `0ba50245` used 254 distinct processes and 3,837 HTTP
attempts including setup, inspection and fault phases. The unmodified #579 boundary runner passed
across 30 processes and 564 attempts. Its manual one-PUT assertion exited 1
on the transaction, segment, index, manifest and HEAD writes. The original
Moraine runner also passed (29 processes, 162 attempts).

| Retained artifact | SHA-256 |
| --- | --- |
| Dev qualification actor | `886f6a8be4c5c58b8e4ee8736a104f1a85e35446a6ac6ff58caa94898c53b6e9` |
| Raw successor trace | `8fd8b1639ba1b6fdb2a7d08e9a5dd6fb223fd58cdcacb0653f005aa9d1762d6f` |
| Per-sample results | `34409ea76c82eb2ecce9f14dd217d4505c48a7fcbf4789976211d2d95bf7f550` |

## What the writer acknowledges

The actor pins HEAD with a bounded range GET between matching size and version
observations. It hydrates a private MemoryBackend with the selected catalog
cut and calls the same `ControlCatalogAuthority::create_catalog` as the stock
arm. The returned catalog, name index, keyed receipt, outbox intent, manifest,
transaction, Arrow L0 segment and index come from Arco. The memory store has
its own version tokens. Only the final provider CAS against the **original
provider ETag** acknowledges a new cut to the caller. Projection delivery is
paused in all arms. This exercises unowned records and version-1 receipts on
a fixture with no format marker or caller binding.

The HEAD contains a format-9 pointer and at most one revision's four immutable
artifacts as base64. The cap is 64 KiB on the encoded HEAD and each individual
artifact. Readers use the pinned slot for its complete revision and canonical
objects for earlier data. The pointer digest authenticates the manifest, the
manifest authenticates the transaction, and the transaction authenticates the
segment and index. Paths are derived with ControlMvpPaths. The exact-read
ticket binds scope, sequence, manifest ID and digest. The reader supports the
current cut and its immediate parent in this three-revision fixture. It opens
Arco's retained reader and outbox at the resulting token.

Both successor commands reconstruct the first create and materialize its
original bytes using create-only PUTs. Segment and index precede transaction,
which precedes manifest. A refused or unacknowledged PUT requires an exact
byte comparison before proceeding. An inline successor puts its own closure
in the replacement HEAD. A canonical successor materializes its own four
objects first, then writes a version-9001 HEAD with an empty slot. Both CAS
the same address. The canonical successor is an upgraded writer too.

The renderer uses a test-utils-only opt-in identity prefix and a per-render
ULID. The manifest and transaction get disjoint IDs before Arco renders any
references, and the L0 and index derive their names from the transaction ID.
Stock IDs and receipt/intent key derivation retain their existing behavior.
A competing writer can leave orphan bytes on either path.

## Adverse cuts

- A stock request with the same base and caller key writes all four immutable
  objects and holds its HEAD CAS. The inline writer publishes. The held stock
  CAS receives 412. Its retry refuses the new format. All four stock objects
  survive and have different paths from the four spilled inline artifacts.
- A reader holds a request for the shared seed transaction after pinning the
  inline revision. Two successors pin that HEAD and race with the same key.
  The canonical writer wins. The inline writer's CAS receives 412. The reader
  resumes from its pinned view. The seed and winning create acknowledgements
  supply the expected catalog IDs and receipt results. Each key must have one
  matching intent. A fresh process checks the displaced revision through its
  canonical closure, then another checks the successor cut against all three
  acknowledged creates. Injecting a missing winning intent, a duplicate of that
  intent, or the wrong manifest ID in its receipt made the updated check fail.
- The canonical successor process is killed after two predecessor PUTs apply.
  HEAD still selects the complete inline cut. A mismatching object at an occupied
  canonical path stops a new writer before CAS. With the actual crash bytes
  restored, a fresh process retries the second create. It checks existing bytes,
  reconciles a dropped acknowledgement for a third predecessor PUT and commits
  the canonical successor. A separate process then replays the **first** create
  using its key and returns its original result with zero PUTs. The runner
  also rejects an altered ticket digest and an over-cap inline create.

## Limits

The writer admits exactly two experimental commits after the stock seed. It
accepts the first create on sequence 1 and one successor on sequence 2. At
sequence 3 it supports inspection and receipt replay. The closure covers only
the catalog domain's uncompacted small-create layout.

Publishing a new experimental cut requires an acknowledged final HEAD CAS. A
lost CAS reply can leave the caller uncertain even if HEAD advanced. The
explicit replay command can return an existing receipt. An absent receipt
cannot settle an in-flight CAS, and a CAS loser has no automatic rebase or
retry. The crash trial covers retry during predecessor materialization.

Stock GC cannot run against the experimental HEAD. The tested retention
horizon is the lifetime of an in-memory fixture through one successor, with
GC disabled. The provider returns a fixed Last-Modified
header. Reusing identical orphan bytes preserves their old modification time.
Stock historical token protection uses the manifest's object age and a 30-day
floor. An already-old orphan can therefore lose protection immediately upon
displacement. Production activation requires a retention contract and an
age-aware GC proof for the full closure and pinned readers. This run exercises
no time advancement, collection, checkpoint, restore, maintenance, epoch
migration, external retained references or projection delivery.

## Reproduce locally

Run from the experiment checkout with Python assertions enabled. The runner
requires a new output directory and keeps the raw HTTP trace, actor outcomes
and per-sample results. The intentionally red #579 invocation exits 1 when it
sees five stock PUTs.

```sh
df -h .
cargo shared build --locked --offline -j 1 -p arco-storage-s3 --features qualification --example moraine_one_put
catalog_target=$(cargo shared metadata --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
actor="$catalog_target/debug/examples/moraine_one_put"
run_dir=$(mktemp -d)
python3 -B scripts/tests/catalog_inline_successor.py "$actor" --samples 12 --output "$run_dir/paired" > "$run_dir/summary.json"
python3 -B scripts/tests/catalog_one_put_boundary.py "$actor" --trace "$run_dir/stock.json"
python3 -B scripts/tests/catalog_one_put_boundary.py "$actor" --red-stock-one-put
python3 -B scripts/tests/moraine_one_put_loopback.py "$actor" --trace "$run_dir/moraine.json"
```

## Follow-up gate 1 — lost final HEAD response

The qualification actor distinguishes an acknowledged final conditional PUT
(`returned`), a provider precondition rejection (`HEAD CAS lost`), and an
error awaiting the final PUT result (`unresolved`, boundary `final-head-put`).
Only a fresh observation can establish that the keyed create committed. After
an ambiguous send, use `inline-replay` with the original key and payload.
It opens the selected cut, looks up the authority's receipt key and checks the
stored request digest. A match returns the original catalog and receipt.
A changed request raises the authority's idempotency conflict. An absent
receipt returns `unresolved` at the `receipt-absent` boundary, including
when the stock seed still heads the workspace. This lookup never calls create.
The original writer command also takes this read-only path once HEAD has
advanced past its writable sequence. At its writable sequence it remains a
write command.

The loopback fixture records every HTTP attempt. For the faulted final PUT
it retains the entire request body and original If-Match. It either applies
the request and closes the connection before replying, or closes the
connection with the fully received request parked. Completing a parked
request runs the same conditional storage operation on the captured bytes.
Its completion status is recorded on the original attempt. In the stale
control a different key wins the same catalog name, and the parked request
receives a fixture-side 412 when released. The caller already lost contact
and can still observe only an absent receipt for its key.

The applied bytes supply the revision ticket. Before replay, a separate
exact reader scans that ticket for the receipt and catalog result. The
runner checks the independently computed request digest and compares the
complete receipt and catalog with both fresh retry paths. It checks all
catalogs, receipts and matching outbox intents against the applied cut and
the other writers' acknowledgements, immediately and after each successor
layout. Each recovery and changed-payload invocation allows only HEAD and
GET. The experiment covers one successor, unbound version-1 receipts and
paused projection delivery on loopback.

The six fault scenarios used 63 fresh processes and 538 HTTP attempts
(126 HEAD, 347 GET, 65 PUT). Fourteen successful replays, fourteen
changed-payload refusals and five absent-receipt observations made zero PUT
attempts. Three parked requests applied on release and one lost its CAS.

| Retained gate 1 artifact | SHA-256 |
| --- | --- |
| Qualification actor | `e3691855e7422abbf349516fbc119f6b74bf128389327475d00353efaba9947c` |
| Raw HTTP trace | `e57b92ca3da0c2e95c911ed232d0a29c479ec8d9c433ad1891a1d9eec7fcabb4` |

Run the gate with the freshly built `actor` and `run_dir` from the commands above.

```sh
python3 -B scripts/tests/catalog_inline_lost_ack.py "$actor" --output "$run_dir/lost-ack"
```

The new directory holds `trace.json` with the captured final requests,
`actors.json` with process outcomes and exact-read evidence, and
`summary.json` with the binary SHA-256 and per-phase method and response counts.
