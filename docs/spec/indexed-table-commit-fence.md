# Indexed table identity and commit fence

Plan item 3.0 implements the rules in
[ADR-049 sections 7-9](../adr/adr-049-indexed-catalog-authority.md#7-restore).
Items 2.4 and 2.7 supply table rows, permissions and approved storage.
Items 3.1-3.3 and 3.7 use this protocol.

## Current behavior at `863c6fec`

- Delta reserves through coordinator CAS and selects data by creating the
  numbered log. Recovery can create a missing log after reservation expiry.
  **Inference:** closing coordinator state leaves an already reserved log
  PUT live. `crates/arco-delta/src/coordinator.rs:622-658,720-735,825-862,936-1034`.
- Native Delta checks table and MODIFY before staging, resolves separate
  catalog and data stores for managed placement, and can replay a completed
  outcome after drop. Unity Catalog preview also calls the coordinator.
  `crates/arco-api/src/routes/delta.rs:255-288,345-385,434-454,922-956`,
  `crates/arco-uc/src/routes/delta_commits.rs:848-869`.
- Managed placement binds UUID, URI, approved root, tenant and workspace.
  The resolver verifies placement against the table and configured backend.
  Catalog authority and storage-object workspace bindings are separate.
  `crates/arco-catalog/src/managed_delta.rs:195-253,393-415`,
  `crates/arco-catalog/src/catalog_authority.rs:445-490`,
  `crates/arco-catalog/src/storage_governance/bindings.rs:5-19`.
- Iceberg create/register publish the row before metadata and pointer.
  Single-table commit CASes the pointer. Drop removes the row, then tries to
  delete the pointer. **Inference:** a pointer fence alone cannot cover the
  transaction-record CAS that makes pending multi-table pointers visible.
  `crates/arco-iceberg/src/routes/tables.rs:295-314,354-424,929-955,1215-1279`,
  `crates/arco-iceberg/src/commit.rs:746-844,1619-1654`,
  `crates/arco-iceberg/src/coordinator.rs:414-426`,
  `crates/arco-iceberg/src/pointer.rs:288-308`.

Drafts [#787](https://github.com/daxis-io/arco/pull/787),
[#838](https://github.com/daxis-io/arco/pull/838) and
[#844](https://github.com/daxis-io/arco/pull/844) cover named Delta allocation,
Delta ownership at admission and ID/format-guarded Iceberg drop, respectively.

## Indexed records and authority

Within one authenticated metastore allocation and incarnation, HEAD selects
`name/<catalog-id>/<schema-id>/<name> -> table_id` and `table/<table_id> ->`
the following versioned record. These are logical keys.

| Field | Value |
| --- | --- |
| `table_id` | Immutable Arco UUID, never reassigned. |
| `placement` | Canonical provider/account/bucket or container and table prefix, approved root and storage binding IDs, and the owner locator (Delta coordinator key and exact log prefix, or Iceberg pointer key). The binding identifies the allocation and workspace and carries no credentials. |
| `lifecycle_epoch` | Monotonically increasing per ID, including through restore. |
| `format` | `delta` or `iceberg`. The owner object is the Delta coordinator state or Iceberg pointer respectively. |
| `expected_version` | Exact format cut at activation or the last explicit cut recorded in this row. Delta stores log number and immutable log identity. Iceberg stores immutable metadata object identity (location plus version or digest) and snapshot ID, which can be absent. |
| `state` | `creating`, `active`, `closing` or `dropped`, with the durable operation ID during transitions. |

Only active names resolve for new work. A creating record reserves the name
internally. Catalog HEAD selects identity, authorization and lifecycle. Only
the numbered Delta log create or the Iceberg pointer CAS selects a new data
version. An explicit cut can update the row's expected version through HEAD.
Ordinary data commits compare the request's expected version with the format
owner's current state and leave HEAD off the write path. Iceberg also binds
the coherent pointer token used to evaluate REST requirements.

Key durable attempts by allocation, caller, operation and idempotency key.
Bind the original table ID, placement, lifecycle epoch, restore generation,
identity and permission revisions, expected version, request fingerprint and
frozen publication predicate. Delta binds the slot via its reservation CAS.
Check the binding before treating a current name as a new target. Authorize
disclosure against the original ID under current policy. Require canonical
UUIDv7 for exact retries and apply the key window and retention rules in
ADR-049 section 7. A key outside the window without evidence returns outcome
unavailable.

Object creation uses immutable keys with `If-None-Match: *`. Replacement
uses CAS with the exact provider token (`If-Match`). Read bytes and token
coherently. Each mutable rewrite includes a fresh revision so an old
predicate can never match again. Disable automatic conditional-write retries.
After a lost reply, read the exact object or retained outcome. Absence is
inconclusive while the predicate can still match. A retry may repeat only
the frozen write on its original live predicate.

## Protocol and recovery

The catalog operation runner resumes durable lifecycle intents. The format
owner resumes attempts and writes receipts. A retry can drive the same
recovery. For every write below, a failure before it lands leaves the prior
durable phase, and a failure after it lands (including a lost reply) leaves
the stated new phase. Recover by reading the operation ID and the exact
object or selected history, then resume at the first incomplete phase.
Unprovable outcomes hold the operation closed. A reopen must CAS the exact
closed owner version for the operation selected by HEAD. Serialize lifecycle
operations on each affected binding through reopen. Privileged changes
require acknowledged audit before taking effect.

### Create a named managed Delta table

1. Authorize CREATE and verify the managed storage binding. GET HEAD and CAS
   a hidden name reservation and `creating` row with the new UUID, unique
   prefix, schema and keyed intent. Retry finds either no allocation or this
   same reservation.
2. Create-only PUT the closed coordinator and initial
   `_delta_log/00000000000000000000.json` with valid protocol and metadata
   and any initial data files already durable. Verify exact bytes on a
   collision or unclear reply. The files remain unreachable via the name
   until activation. The runner and format owner finish that same bootstrap.
   On cancellation, settle the issued creates using the frozen bootstrap
   bytes. Close the owner and tombstone the allocation before releasing the
   name.
3. Reauthorize, then CAS HEAD to publish the active row with expected version
   0 and the create receipt. Open the coordinator by CAS for that operation
   and epoch. A crash between writes leaves a readable table closed for
   writes. The runner completes
   the open before acknowledging. Retry replays the authorized allocation.

### Commit and replay a Delta version

1. Authorize MODIFY against current identity, HEAD and the storage binding.
   Verify that referenced data is in scope and immutable. Create-only PUT
   the staged actions or GET the immutable staged object. Abandoned staging
   is eligible for cleanup after its retry and retention window.
2. Create-only PUT the keyed attempt binding. GET coordinator state and CAS
   the one in-flight reservation for `N + 1` only with matching open epoch,
   placement and expected base `N`. Resume only in the bound open generation.
   A landed reservation freezes one slot and its bytes.
3. Create-only PUT `_delta_log/<N+1>.json`. The first winning PUT selects
   that version. On an unknown result or a conflict, GET the slot and compare
   exact identity with the staged commit and authorized seal. Commit bytes
   prove success and a seal proves refusal. While open, recovery can send
   the reserved PUT. During closure it resolves the slot at the
   barrier below.
4. Create-only PUT the outcome and CAS coordinator finalization. From a landed
   log the owner repairs the receipt and finalized version without publishing.
   On replay, authorize under current policy before looking up or disclosing
   the bound outcome. Match key, caller and fingerprint, then return the
   allowed stored result, proved refusal or unknown status. A changed request
   conflicts. An old epoch can recover an outcome only.

### Read an exact version

Given a governed descriptor, resolve the pinned catalog revision and exact
format version together. GET Delta logs/checkpoints and files for precisely
that log number, or GET the exact Iceberg metadata, manifests and files for
that cut. Verify identities. Never infer the requested cut from latest, an
Iceberg sequence number alone, or a name that may now point to another ID.
Hold dependencies through the read and any outstanding pin. Reauthorize
immediately before the response starts.

To issue a new retained cut, protect the dependencies from reclamation
starting before collection. Pin HEAD, read the settled format cut (wait for
Delta reservation resolution when capturing the current head), then CAS a
cut record with those references against the same HEAD. On conflict release
the attempt's hold and retry from a new pin. Before the CAS the retention owner can expire the attempt's hold. After
it the cut owns the hold and retry replays that cut under current permission.
An unavailable dependency fails the read. A lost streaming reply repeats
the same retained read after reauthorization.

### Revoke write, drop and recreate

1. Resolve all affected IDs and freeze them in a keyed intent. CAS HEAD to
   close admission for them, guard ID/format/placement and keep the intent
   across restarts. Cover indirect grants and managed storage binding
   revocations. Before this lands, old admissions can proceed. After it, new ones wait or
   are refused. Permission publishers cannot advance HEAD past an unsettled
   revoke. Tenant disable denies new admissions immediately and remains
   in progress until all affected owners settle.
2. **Delta:** CAS coordinator state closed with a fresh epoch and the exact
   reserved slot, if any. A racing reservation either won before this CAS and
   is captured or loses its predicate. If a slot is reserved, race a
   create-only PUT of a valid Delta `commitInfo`-only no-op seal at that
   exact slot. The seal carries the closure ID and obeys enabled timestamp
   rules. GET and verify the winner. A data winner is recorded as published
   before closure completes. A seal winner proves the old data PUT can never
   win and consumes the physical version. Finalize either winner before
   reopening. A crash after the close CAS leaves the captured slot for the
   owner to settle. A lost seal reply leaves that same slot for verification.
   Keep the slot occupied while a delayed PUT can arrive, including after drop.
3. **Iceberg:** GET pointer bytes and token coherently. CAS the same selected
   metadata to a closed pointer with a fresh epoch and revision. If a commit
   wins first, reconcile it from retained selected publication evidence and
   fence the new pointer. A verified closed pointer consumes every earlier
   open predicate. The owner proves landed attempts from the retained chain
   and settles the rest as refused after the fence. A lost CAS reply means
   read and verify the closed pointer and closure ID. Keep the tombstoned
   pointer and the evidence for each CAS that won before the fence.
4. CAS HEAD to select the settled permission prefix for revoke, or tombstone
   the exact ID and remove its name for drop. Record the new epoch and
   settled cut. Keep outcome, audit and retention references. A lost reply replays the selected operation. After
   revoke, open only still-writable placements under the new epoch. Callers
   need a fresh allow under the new prefix. Acknowledge after verifying the
   prefix and every affected fence. A drop leaves the binding closed. If a
   placement changes, close the old one before selecting the new binding
   and retain the old settlement evidence.
5. Recreate performs the create protocol with a fresh key, UUID and prefix.
   Reuse the name after the drop CAS. Recover the new create intent on a lost
   reply. Old attempts and drop retries stay bound to the old UUID.

### Restore the root

1. CAS HEAD to publish a keyed restore intent and close root admission. Freeze
   the source revision and all current or target format owners, including
   hidden creates and the old side of any transition. Keep their references.
   The runner resumes the same source after a lost reply. New writes wait.
2. Finish or cancel hidden bootstraps as above and settle every affected
   owner using the same format barriers. Keep all owners closed. A crash
   midway leaves the root closed and each completed barrier verifiable.
3. CAS the earlier catalog content as a new revision with a higher restore
   generation and fresh table epochs. Carry forward current permissions,
   ownership protections, audit, bindings and retained receipts. Restore
   catalog names and metadata with the latest settled data at each retained
   current placement. Derive format-owned schema and partition metadata from
   that cut. Keep historical cuts addressable through their pins. For a dropped ID, require the original tombstoned authority,
   retained dependencies and current placement approval before restoring
   it. Refuse if any required binding cannot be verified. Never roll back a
   format pointer, log number or write predicate. A lost reply resolves
   against the selected restore receipt. Reopen only restored active owners
   under the selected generation, using exact owner CASes. Retry resumes
   any missing reopen. Acknowledge after the required owners are verified.
   Abandoning a restore requires a durable decision and reopening under
   fresh epochs, after settling every owner already touched.

### Iceberg create, register, commit and drop

- **Create:** use the hidden reservation and activation steps above.
  Create-only PUT initial valid metadata at the allocated prefix, then the
  closed pointer with that exact metadata identity and no pending update.
  Verify both before the HEAD activation CAS. A crash or unclear reply is
  recovered from the frozen intent and exact objects. On cancellation,
  settle issued creates before releasing the name.
- **Register:** reserve the name and exclusively claim the canonical placement
  (CAS in HEAD for the approved, exclusively owned storage scope). GET a
  pinned source metadata object and validate its UUID and referenced locations.
  Freeze its identity in the intent. Preserve the native Iceberg UUID
  and use the Arco UUID as the catalog and pointer key. Create-only PUT the
  adopted immutable metadata and closed pointer, then activate as for create.
  Before adoption the old owner must prove it has stopped publishing. Refuse
  writable registration without that proof or on placement overlap. A retry
  finds the claim, verifies the exact source and resumes the same adoption.
  An abandoned claim stays closed until issued writes are settled. Register
  overwrite requires a distinct fenced drop of the observed ID.
- **Commit:** authorize and read the open pointer coherently. Validate REST
  requirements and freeze the exact pointer token, epoch and metadata
  identity in the durable attempt. Data and manifests must already exist.
  Create-only PUT the proposed metadata. CAS the pointer on that frozen
  token, selecting both the metadata and a reference to the attempt as
  publication evidence. Preserve a chain of selected attempts across commits
  and fences for replay. A crash before the CAS leaves staged metadata. One
  after it leaves authoritative selected evidence. The format owner repairs
  the outcome without moving the pointer. An unresolved CAS may compete only
  on its original open token. Known stale bases require a newly authorized
  request. Disable multi-table transaction publication for these bindings.
- **Drop:** use the common close, pointer barrier and ID/format-guarded
  tombstone. Retry finishes the original operation by ID. Purge requires
  separate retention proof.

## Fence choice and client impact

Recommend consuming the format's existing publication predicate. Delta
fills the one outstanding numbered slot with a seal if the data PUT has
yet to win. Iceberg changes the exact pointer token through a closing CAS.
The same rule protects both formats and preserves their current publication
points. A prepublication metadata recheck, lease expiry or staging token
leaves a delayed storage request able to land.

- **Existing predicates:** Delta keeps one log PUT and its reservation and
  finalization CASes. The durable binding and outcome are one create-only PUT
  each (reuse the keyed replay record and receipts where possible). Iceberg
  uses one attempt PUT, one metadata PUT, one pointer CAS and one outcome
  PUT. Both read current catalog/authorization evidence, the owner state and the
  staged input. The epoch check rides on those reads and writes. There is no
  catalog HEAD write per data commit. Counts exclude staging, audit,
  prerequisite fetches and conflict recovery. Delta closure adds a state CAS and, with an outstanding
  reservation, a competing log PUT plus settlement. Iceberg closure adds
  a pointer CAS, with retries if commits win first. Spark Delta and delta-rs path readers can in principle
  read ordinary logs with a valid no-op version, subject to their table
  features. Qualify the seal with both. Delta writes use Arco's staged commit
  route or an adapter to it. Iceberg Java RESTCatalog (including Spark) and
  PyIceberg REST can use server-side pointer publication with ordinary REST
  requirements and stage files in storage. Exact retries require a compatible
  caller key. Qualify each supported client and version.
- **Epoch checked at selection:** use the same epoch-bearing selector CAS
  for both formats. Iceberg keeps the pointer. Delta must use catalog-managed
  ratification: stage the commit, CAS a selector that carries the epoch and
  next ratified version, and materialize the numbered JSON after ratification.
  The selector then chooses visibility, even before materialization. This
  keeps one selection CAS and adds a post-selection log PUT per Delta commit
  if eagerly publishing, or defers that PUT to recovery/materialization.
  The ratification CAS can replace reservation and finalization in that
  design. Iceberg's request count stays the same. Delta clients need
  `catalogManaged` support and an integration with Arco's catalog. Ordinary
  Spark Delta and delta-rs path clients are outside that interface. Iceberg
  REST clients keep their existing interface. A plain create-only Delta PUT
  cannot match an epoch on another object.
  [Delta protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#catalog-managed-tables)
  and [Iceberg spec](https://iceberg.apache.org/spec/#optimistic-concurrency).

The guarantee covers publication through Arco. Writers with direct
publication credentials can bypass it: a Delta writer can create a later
log slot, and a writer able to modify the Iceberg pointer can replace it.
Credentials able to overwrite or delete selected dependencies can also
break exact reads. Previously issued credentials follow provider revocation
and expiry. Give clients only staging/data rights that exclude publication
objects and overwrite/delete of selected files. Uncontrolled external placements
are read-only for this contract.

## First milestone and verification

Implement one named managed Delta path over 2.4a and 2.7a/b: create with
version 0, append version 1, read exactly version 1, revoke MODIFY, then
refuse both a fresh write and a paused old publication. Include caller-bound
replay, one approved root, durable revoke recovery and an exact governed
descriptor through the retained files. Keep reclamation off for this
milestone. Defer drop/recreate, relocation, Delta preview and alternate
writers, Iceberg, public retained-cut tokens and restore. Keep other
publication paths disabled for these tables. Restore remains a default gate.

- Inject crash and lost reply immediately before and after the create
  reservation, each bootstrap PUT, activation, and open. Retry the same key
  and race different keys on the same name.
- Pause or lose replies at attempt binding, reservation, log PUT/pointer CAS,
  outcome write and finalization. Test both data and barrier winners,
  delayed delivery after acknowledged revoke/drop/restore, orphan staging,
  key/body/caller mismatch, and recovery after the owner moves.
- Interrupt closure before and after its root CAS, each format fence, policy
  selection/tombstone/restore CAS, and each reopen. Race an old reservation,
  a stale Iceberg retry, same-name recreation, an in-flight create and a
  pending identity disable. Verify old outcomes with current authorization.
- Read N after N+1, when a no-op wins, after drop or restore, and with a
  stale or missing dependency. Race authorization with response start and
  verify pins prevent reclamation. Verify actual clients parse the seal and
  REST clients distinguish commit conflict from an unknown outcome.
- Qualify coherent reads, conditional conflict, delayed/lost replies and
  non-reuse on the target provider before enabling it. Deny alternate
  publication paths and verify staging credentials cannot issue either
  publication request.

## Owner decisions and ADR follow-up

- **Delta seal interoperability.** Default to a valid no-op version on the
  native log. Require Spark Delta and delta-rs read proof before relying on
  it. If supported clients reject the seal, settle the captured commit
  before acknowledging closure until catalog-managed ratification is ready.
- **Restore semantics.** Restore catalog content with the latest settled
  format cut. Expose historical data through exact reads. Require a separate
  format operation for logical data rollback.
- **Iceberg registration and replay.** Start with exclusive handoff and no
  overwrite. Use Arco identity for routing and preserve the native UUID.
  Require canonical UUIDv7 on routes promising exact retries. Qualify clients
  that supply it before claiming exact retry interoperability.
- **Multi-table Iceberg.** Keep it disabled until the transaction record is
  also fenced or a separate ADR defines how it participates.

Clarify ADR-049 section 8 so acknowledgment of a data-write revoke requires
both HEAD coverage and verified format fences. Clarify section 7 that a root
restore preserves format publication history and needs a separate data
rollback operation. Clarify section 9 that a Delta fence may consume a
no-data log version before acknowledgment, and that enabling Iceberg
multi-table transactions would need a decision about the transaction record
as a publication authority. Update the ADR status from Proposed to Accepted
if the merge was the acceptance decision.
