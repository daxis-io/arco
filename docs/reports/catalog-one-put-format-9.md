# One-PUT keyed catalog creates on format 9

A new, visible catalog requires two distinct addresses even before accounting
for transaction data. A writer must replace `control/v1/domains/catalog/head/current.json`
with a conditional PUT, and the manifest authenticated by the new pointer
must already exist at its immutable address. The normal reader, same-key
replay, and durable outbox scan all depend on that second address. Reducing
the request to one name and a UUIDv7 key does not change either requirement.

The source links and recorded counts below refer to the original proof on
`994001fe`. The fixture uses an absent format-capability marker and supplies
no catalog caller. On `c697d154`, this exercises unowned catalog records
and version-1 receipts. Marked scopes with an admitted caller can instead
write owned records and caller-bound version-3 receipts (#534).

## Wire and admission

The native `POST /api/v1/catalogs` handler selects control/v1 only for the
bound tenant and workspace. It passes the actual `Idempotency-Key` from
`RequestContext` through `WriteOptions`. Each call in the probe uses a fresh
ULID request ID and the native actor string. The request ID enters the
transaction object's path. The idempotency key identifies the receipt and
intent across requests.
The legacy route has separate reservation and finalization logic. The probe
uses the public `ControlCatalogAuthority::create_catalog` entry point of the
selected authority and pauses projection at its post-commit notifier.

In `catalog_authority.rs`, `freeze_mutation` hashes the canonical command
without its freshly allocated catalog ID. The NUL-escaped, terminated receipt key
includes the operation family and SHA-256 of the caller's key. The intent ID
uses the first 32 hex digits of SHA-256 of `family || NUL || caller_key`.
`execute` checks the format gate and pins the current cut and writer epoch.
It checks the existing receipt before testing name availability and staging
the object, name index, expiring receipt with original result, and audit
outbox intent. A lost conditional race retries from a new pin within the
retry budget. A transport error during HEAD publication requires matching
pointer bytes or the candidate transaction in visible lineage to prove
commitment. An unproven outcome can propagate as ambiguous.

| Contract at the base revision | Source |
| --- | --- |
| Header and exact-root routing | [Native handler](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-api/src/routes/catalogs.rs#L349-L411), [authority write options](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-api/src/routes/catalogs.rs#L44-L53) |
| Digest, operation ID, receipt and keyed replay | [Freeze](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/catalog_authority.rs#L3846-L3884), [staging](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/catalog_authority.rs#L4104-L4155), [admission](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/catalog_authority.rs#L5593-L5665) |
| Immutable objects, optimistic publication and uncertain outcome | [Writer](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp.rs#L6763-L6894) |
| Fresh current cut, exact cut and source outbox | [Pointer pin and manifest check](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp.rs#L1239-L1321), [exact read](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp.rs#L1209-L1227), [outbox](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp.rs#L988-L1022) |
| Retention, layout publication and GC | [Token protection](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp.rs#L2779-L2847), [maintenance CAS](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp/maintenance.rs#L3205-L3229), [protected objects](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp.rs#L4895-L4923) |

## Executable boundary

Run these from the checkout with Python assertions enabled.

```sh
cargo shared build --locked --offline -j 2 -p arco-storage-s3 --features qualification --example moraine_one_put
catalog_target=$(cargo shared metadata --no-deps --format-version 1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
python3 -B scripts/tests/catalog_one_put_boundary.py "$catalog_target/debug/examples/moraine_one_put" --trace /tmp/catalog-format-9-new-trace.json
```

The trace path must be new. The normal proof expects the five stock PUTs.
`--red-stock-one-put` is an intentionally nonpassing manual experiment,
outside CI, that displays the counterexample to the one-PUT hypothesis.
Acceptance of an enabled integrated fast path remains untested.

The loopback provider retains its objects across process exits. Setup creates
one seed catalog on an empty root. The measured writer primes a point read
and uses the same authority and S3 adapter for the keyed create. All HTTP
attempts from that process through exit are recorded, including any writes
after the HEAD CAS. Fresh processes perform point read, same-key replay, and
durable outbox scan without running a projector. The stock control needs five
PUTs at setup and five at measurement. Four create-only PUTs publish the
transaction, Arrow L0 segment, segment index, and manifest. One If-Match PUT
selects the manifest. There is no subsequent finalization write.

In the captured warm run the actor made 30 HEADs, 11 GETs and 5 PUTs from
startup through exit. The warm-up accounted for 15 HEADs and 7 GETs. Starting
at the mutation's format-marker check, the create made 15 HEADs, 4 GETs and
5 PUTs. Reads are observed counts. The gate asserts every attempted PUT.

For the negative controls, the fixture reconstructs provider snapshots from
the actual wire bytes of the stock commit. These snapshots give an inline
proposal every candidate byte for free to test existing reader semantics.
They are never counted as successful one-PUT mutations.
The captured inline HEAD was 22,030 bytes, within the 65,536-byte stock
limit. The failing read was a manifest GET at its expected address (HTTP 404).

| Provider snapshot seen by a new process | Consequence |
| --- | --- |
| New immutable objects, old HEAD | The reader and outbox still select the seed. |
| New HEAD and all four artifacts in an extra JSON field, no new immutable addresses | The reader, same-key writer, and outbox request the missing selected manifest. |
| Old HEAD and the same extra field | Readers see the seed. A stock writer can commit the same name with another key, replacing HEAD and dropping the inline field. |
| Old HEAD with inline bytes, then a stock writer-epoch claim | One HEAD CAS advances the epoch at the same manifest and sequence. The reserialized pointer drops the inline field. |
| New HEAD with an unknown format number | Stock reader, scanner and writer refuse the version before writing. |

The pending-CAS control holds the stock conditional request at the provider,
drops the response, and lets the writer exit with `AmbiguousAuthorityOutcome`.
The old cut remains visible. With the original CAS still pending, a fresh
same-key create has a new request ID. It publishes its own transaction,
segment and index, then collides with the original create-only manifest
(HTTP 412, `PreconditionFailed`). The three new candidates remain unselected.
It never sends another HEAD CAS. Once the
fixture applies the original CAS, fresh replay and the point reader agree on
the full result and the outbox has exactly one intent for that key. This
behavior depends on the stock candidate objects and cannot be carried over
as evidence for a one-PUT format without candidate prewrites.

## Protocol decision

One-PUT eligibility on an existing format-9 root is empty for a **new**
catalog, at every payload size and retained count. A same-key replay can
already return with zero writes. On a warm root the stock path admits the
mutation under its existing limits or returns its existing error. No runtime
option or production wire format is introduced by this proof.

An isolated opt-in format would have to make a bounded inline revision a
first-class selected cut at the **same HEAD CAS** used by its general writer.
Provision the root once under exact scope with fail-closed reader and writer
minimums for every serving and maintenance binary. An older writer that cannot
interpret the inline revision must be fenced before it can publish. An upgraded
general writer must understand it even when writing an ordinary multi-PUT
successor. An independent cell beside stock HEAD cannot serialize name or key
admission.

The required decision is **where an exact revision remains addressable after
its HEAD is replaced**. A concrete opt-in contract for review would keep
bounded revisions in HEAD. Every successor either carries each still-required
revision forward or first spills it to a deterministic immutable address and
authenticates that closure before its own CAS. The successor pays for every
spill PUT. It can claim one PUT only when carrying forward the full required
history fits. Exact reads must resolve the same revision and witness on both
sides of a spill, including when a reader pins HEAD while a successor spills.
Moving work past acknowledgement is admissible only when the current
cut, receipt, and outbox are fully readable before that work. Before any CAS,
bound the full encoded bytes and retained entries, including every receipt,
intent and revision still owed. Full or unsupported state must refuse or use
the general writer *before* attempting the CAS. Recovery while a previous CAS
can still land needs a distinct unresolved result and must never switch roots.

Format-9 exact reads bind a StateToken to manifest ID, sequence and SHA-256.
The normal outbox replays the token's authenticated state. Successors verify
and retain predecessor history. Physical maintenance can change the layout at
a logical cut, and GC follows protected manifest, transaction, segment and
index references. Token protection includes a 30-day floor and external
references. Catalog receipt expiry is a purge hint and outbox trim identifies
an acknowledged event incarnation. A new format needs a contract for these
consumers, including checkpoints, restore, writer-epoch and reclamation
fences, and how a fresh process verifies the same revision across a spill.
The epoch-claim case above runs against the stock binary. The GC fence and
maintenance risks follow from the [fence serializer](https://github.com/daxis-io/arco/blob/994001fe65f3c2f042e06103e6e213b2adadc63d/crates/arco-catalog/src/state_store/control_mvp.rs#L4538-L4597)
and the maintenance publisher. The loopback probe does not run a GC sweep.

## Cost of the proposed protocol

These are object-write counts from the proposed rules. Only the five-PUT
stock create was measured. Assume a warm root, no races, no retries or
maintenance, four distinct immutable objects per spilled revision, and a
CAS on every publication. A fold means a separate CAS to switch HEAD from
inline to immutable references. Bootstrap and independent projection work
are outside this arithmetic.
The stock multiplier applies only while the observed small-create layout
continues to admit writes. Its default path schedules maintenance at 16 L0s
and applies backpressure at 32 until layout maintenance advances.

| Workload | PUTs through acknowledgement | Outstanding work |
| --- | --- | --- |
| N stock creates with the observed layout | 5N | All N revisions already materialized. |
| N eligible creates, one inline slot, predecessor spilled by its successor | 1 + 5(N−1) = 5N−4 | Materialize the last revision for 4 more. A final fold adds 1. |
| Same run, separate fold CAS for each displaced predecessor | 1 + 6(N−1) = 6N−5 | Materializing and folding the last revision brings the total to 6N. |
| One inline create, then a general writer that needs the stock layout | 1 + (4 + 5) = 10 | A required intervening fold brings the total to 11. The general writer's 5 includes its own HEAD CAS. |
| K inline revisions still fit, then admission would overflow | K for the first K | Refusal before CAS costs zero writes for that request. Spilling K revisions and admitting another inline create costs 4K + 1 more, plus 1 for a separate fold if required. |

A competing CAS or failed admission after immutable preparation can add
orphan candidates. A changed representation might coalesce artifacts, but
that would require its own history, GC and recovery proofs. A lower first
acknowledgement count supplies no measured steady-state saving.

This is a local storage-format boundary. It establishes no fast-path crash,
ambiguity, mixed-writer race, or capacity result for a new protocol. The
warm actor is a reusable logical catalog API control for a future matched
arm. The timer for a latency comparison would need to exclude client
initialization and the warm-up read in both arms. For a native HTTP comparison,
`crates/arco-api/tests/catalog_authority_protocols.rs` provides the exact
root binding, native router and `request_in_scope` with an actual
`Idempotency-Key` header. The loopback counts above cover the authority method.
