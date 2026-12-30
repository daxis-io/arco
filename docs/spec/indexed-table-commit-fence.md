# Indexed table identity and commit fence

Plan item 3.0 applies [ADR-049 sections 7-9](../adr/adr-049-indexed-catalog-authority.md#7-restore).
See [Iceberg](indexed-iceberg-commit-fence.md) and [root restore](indexed-table-restore.md)
for the deferred operations.

## Identity and authority

Within the authenticated metastore allocation and incarnation, HEAD selects
the versioned rows below. Names use catalog and schema IDs. Recreating a
name allocates a new immutable Arco UUID and storage prefix.
[Indexed catalog format v1, row placement](https://github.com/daxis-io/arco/blob/0f0ebb103b983e8533fb416c8b302d8ad58325e4/docs/spec/indexed-catalog-format-v1.md#which-tree-holds-what).

| Row | Tree | Fields |
| --- | --- | --- |
| Catalog row and name | Catalog | Table ID, name, parent, comment, catalog properties |
| `guard/<kind>/<ID>` | Records | Owner, format, placement, lifecycle state and epoch, operation ID, release state |
| `table/<ID>` | Records | recorded_cut, columns, partitioning, always changed together |
| `intent/...` | Records | Target and bounded progress |

Restore rewinds only the catalog tree. A reservation writes the catalog
row, name, path, intent and a `creating` guard. A name resolves only when its
guard is `active`.

Placement binds the canonical provider, account, bucket or container and
prefix, approved root and storage binding IDs, and the exact owner keys.
Delta binds its coordinator and numbered log prefix. Iceberg binds its
pointer. The recorded cut names a Delta log version and object identity or
an Iceberg metadata object identity and optional snapshot ID.

Delta publishes by conditional create of the numbered log JSON. Iceberg
publishes by CAS of its pointer. HEAD selects the binding and policy. Ordinary
data commits check the expected base at the format owner and leave HEAD off
their write path. The recorded cut can lag data publication.

A format owner stores monotone permission and tenant identity floors alongside
the lifecycle epoch. Every attempt freezes its binding, decision revisions and
owner predicate. A decision below either floor, an old lifecycle epoch or a
stale restore generation requires fresh admission. Each admission and
disclosure uses current policy. Pin current HEAD again before disclosure,
then read tenant identity. If the tenant identity sequence equals one
observed before that pin, use the pair. Otherwise verify that HEAD still has
the pinned version after reading identity. On mismatch, repeat the check or
deny access. Admission follows the same rule. A missing or released current guard denies
access, including reads of an old revision. Recovery of an already reserved commit uses
the frozen reservation.

Use create-only PUT (`If-None-Match: *`) for immutable objects and exact
provider CAS (`If-Match`) for mutable state. Read state and token coherently,
change the token on every rewrite, and disable automatic conditional-write
retries. After a lost reply, inspect exact objects and retained outcomes. A
missing receipt alone leaves a live attempt unresolved. A keyed retry first
authorizes, then matches the original table, caller and request fingerprint.
Apply the key window and retention rules in ADR-049 section 7. For name-based
routes, a durable key binding must resolve the original ID even after name
reuse. The milestone commit route takes the immutable table ID.

Arco keeps publication rights and the access needed to settle until the
operation is acknowledged. Clients may stage data but must lack rights to
write publication objects or overwrite/delete selected files. Direct
publication credentials can bypass the fence. Their expiry and revocation
follow the provider.

## Revoke

### Disable without table owners

The [indexed tenant runner](indexed-tenant-identity-v1.md#disable-progress)
implements the case of a principal disable with zero table owners. On one
membership revision it checks the table and column key ranges, guards,
create and restore intents, table paths and table records. Any hit or
incomplete proof blocks completion. Selected permissions must also exclude
table securables, table objects and table grants. With an empty owner set,
one catalog HEAD CAS selects and completes the keyed barrier. A separate
tenant HEAD CAS records progress. No permission event is added.

These checks cover indexed evidence only. Legacy permission readers, the
Delta resume path and Iceberg authority resolution check the bootstrap
receipt. A receipt check cannot consume a previously admitted writer's
coordinator or pointer predicate. Drain those writers and exclude direct
storage publication before rollout. The owner protocol below remains
required before enabling indexed tables.

The barrier runs offline. Indexed admission and disclosure keep their
existing request counts. On a settled legacy permission cache hit, two
marker GETs, the event HEAD and a receipt GET replace five operations.
An empty ledger still needs reservation discovery and now checks the
receipt. A marked Iceberg or Delta resume check trades a separate marker
HEAD for the receipt GET on backends with bounded reads. An unmarked
scope or an adapter without this capability pays one extra receipt GET.
Rechecks after a concurrent refresh can also require an independent GET.

### Select policy

1. After privileged audit is acknowledged, CAS HEAD once to select the
   permission prefix with the revoke and its durable keyed intent. The
   intent records the target permission position, affected scope and the
   membership revision at the CAS's base. It protects that revision from
   trimming until completion, as a restore intent protects its source.
2. Apply the selected prefix to reads and new admissions immediately.
   After a lost reply, find the intent in selected history. SELECT-only
   revoke ends here.

A principal disable or group-membership removal is first selected at the
tenant authority. Each affected metastore then selects an intent by HEAD CAS
and pins membership at that CAS's base. The change stays in progress until
every such intent completes. The identity floor is the tenant-wide identity
event sequence, never a per-principal revision. Every admission pins HEAD
first, then reads tenant identity coherently at or after that point, by the
rule in the section above. A floor
never exceeds the position selected by HEAD or the tenant authority. An
ownership transfer that removes write access uses an intent and raises the
table's lifecycle epoch. Record the new owner in the current guard with the
intent and epoch before fencing the format owner. The tenant operation
durably tracks which metastore intents must complete. New allocations start
from the current tenant identity position.

### Fence owners

1. Walk affected IDs from the intent's pinned membership in batches of up
   to `B` owners, where `B` is a bounded runner parameter. Include writable
   tables in the affected scope for inherited revokes. Follow the original
   owner bindings or retained closure evidence through lifecycle changes.
2. Apply the intent's selected permission or identity floor, or its
   lifecycle epoch for an ownership transfer. Keep any higher floor already
   backed by authority. Delta advances the floor in one coordinator CAS
   that captures its outstanding reservation. New reservations on that owner
   wait for settlement. Iceberg consumes its pointer predicate.
3. After verifying every owner in the batch, CAS HEAD to advance the cursor.
   An intent is one row of at most 2,048 encoded bytes and stores a cursor,
   never an owner list. After a crash, repeat the batch and check the durable
   owner evidence. A held owner keeps that batch pending. Other revoke
   intents and later permission changes continue.

After every batch is verified, select the keyed completion in HEAD and
acknowledge. A lost reply replays it under current authorization. A newly
activated table requires admission under current policy.

For a policy revoke affecting `N` owners, the normal path writes no table
rows and uses one selection HEAD CAS, `ceil(N/B)` progress HEAD CASes and
one completion HEAD CAS. It also needs one uncontended fence CAS per owner,
plus reads and any settlement. Progress writes use one row each, within the
16-cell command limit. Bound and qualify fan-out before the default.

A pre-revoke decision can win the reservation CAS until the owner fence
wins. That reservation is captured and settled before acknowledgment.
A delayed CAS holding the old token loses after the fence. A stale process
that reloads owner state still fails the new floor. The guard stays active,
and anyone still allowed gets a fresh decision against the fenced owner.
Only drop and restore put active guards into `closing`. A HEAD publisher may
cross a revoke in ledger order only if its durable intent is already selected
or is selected in that same CAS. It need not wait for owner settlement.

## Restore preflight

After the freeze and before any owner is fenced, check the guard of every
table in the source revision. If one is released, reject the restore, name
the tables and reopen admission. A create that was still hidden in the
source and later cancelled is treated as absent. The guard check on each
access remains. Show table names only to a caller currently authorized to
see them.

## Managed Delta

At `863c6fec`, native stage checks table and MODIFY and binds separate
catalog and analytical storage for a verified managed placement. The
coordinator reserves, creates the log, writes a receipt and finalizes.
Recovery can create a missing log after expiry. The existing staged read
checks the object version, and the state decoder lacks the proposed
version/unknown-field checks. The indexed design requires validated actions
and a digest for every reservation.
`crates/arco-api/src/routes/delta.rs:255-288,922-956`,
`crates/arco-catalog/src/managed_delta.rs:195-253,393-415`,
`crates/arco-delta/src/coordinator.rs:530-538,622-658,849-862,1021-1037,1235-1243`.
Draft [#787](https://github.com/daxis-io/arco/pull/787) supplies the named
allocation shape. Draft [#838](https://github.com/daxis-io/arco/pull/838)
tightens Delta ownership at admission.

| Step | Storage and recovery |
| --- | --- |
| Create | Authorize CREATE, verify approved storage, and CAS HEAD to reserve the catalog row, name and path with a caller-bound intent and `creating` guard. Create-only PUT a valid version 0 log and versioned coordinator initialized open at the reserved epoch and version 0. Use an explicit coordinator encoding version. Refuse unknown versions and fields, including in nested reservation records. Keep older writers off these objects. Verify both objects and reauthorize before the HEAD CAS that activates the guard and writes the initial `table/<ID>` value and result. Before activation no writer can obtain admission. Before bootstrap PUTs land the catalog runner retries the frozen bytes. After either lands it verifies identity and completes the other. A lost activation reply replays the selected receipt. No extra open CAS. |
| Publish and replay | Verify the reserved digest and create-only PUT those bytes at the reserved slot. GET the slot on conflict or ambiguity and verify its identity. Create-only PUT the frozen receipt before the finalization CAS. A crash after log publication leaves the log as evidence. The format owner verifies the slot and finishes the receipt and finalization. A retry reauthorizes and matches the key, caller and fingerprint. Receipt lookup precedes a stale-base response. An old binding can recover its outcome only, and changed intent conflicts. |
| Drop and recreate | CAS HEAD with a keyed `closing` intent guarded by the observed ID, format and placement. Close the coordinator by CAS with a fresh lifecycle epoch and settle the captured reservation. CAS HEAD to tombstone that ID and remove its name. The runner resumes these phases by ID after a crash or lost reply. Recreate uses a fresh key, UUID and prefix. Keep old slots and owner state while old requests or retained reads can reach them. |
| Read exact version | Resolve the catalog revision, table ID and exact log version together. GET and verify the required logs/checkpoints and data objects, retaining them through the read and any pin. Reauthorize immediately before responding. Retry reads the same cut after reauthorization. A missing dependency fails the read. To issue a durable cut, establish a hold before collection, then CAS HEAD against the same pinned revision to select the exact cut and hold. A crash before selection leaves an expirable hold. After selection, replay the cut and retain its dependencies. |

### Stage and reserve

1. Authorize MODIFY under current policy. PUT the staged actions create-only,
   read them at their immutable identity and validate actions and referenced
   data.
2. GET the versioned coordinator and its token coherently. Look up the key's
   receipt before checking the base. Replay a matching outcome or recover a
   matching reservation after checking caller and fingerprint.
3. Check the expected base, binding, epochs and floors. CAS the sole
   reservation for base + 1, binding the table, placement, decision, caller,
   key, fingerprint, staged identity and payload SHA-256. If the CAS loses,
   reread the coordinator and look up the receipt again.

Before reservation only staging exists. After reservation the owner recovers
that exact slot. Retain staging from validation through settlement. Leave
cleanup off until it can prove it cannot race reservation.

### Settle during a fence

The closer's epoch or floor CAS captures the at-most-one reservation.

1. **Normal.** Verify the staged bytes against the reserved SHA-256.
   Create-only PUT those exact bytes, verify the slot winner, write the
   outcome and finalize. A paused recoverer writes identical bytes. After a
   crash or lost reply, resume from the reservation, occupied slot or receipt.
2. **Different winner.** Record refusal and hold for repair. The occupied
   slot consumes the original publication predicate.
3. **Missing or corrupt staging.** Hold the owner and acknowledgment. A
   paused writer may still have the bytes.

An audited operator repair may later compete with a seal whose bytes are
frozen before the PUT. The verified winner decides the outcome.

### Normal-path write cost

Successful native staged route at `863c6fec`, with caller-bound replay
enabled. Counts exclude authorization and other reads, audit, conflict
recovery and physical data uploads.

| Stage request | Today | Milestone |
| --- | ---: | ---: |
| Stage actions PUT | 1 | 1 |
| One-time lazy root bind CAS on an unbound owner | 0 or 1 | 0 |

The indexed create provisions the coordinator up front. Current staging
calls the coordinator's root binding before the payload PUT.
`crates/arco-delta/src/coordinator.rs:548-558,754-779`.

| Keyed commit request | Today | Milestone |
| --- | ---: | ---: |
| Replay-index reservation PUT | 1 | 0 |
| Coordinator reservation CAS, including the indexed caller binding | 1 | 1 |
| Numbered log PUT | 1 | 1 |
| Receipt PUT | 1 | 1 |
| Finalization CAS | 1 | 1 |
| Replay-index completion CAS | 1 | 0 |
| **Total** | **6** | **4** |

`crates/arco-api/src/routes/delta.rs:406-417,570-599,644-664`,
`crates/arco-catalog/src/delta_replay_index.rs:475-495,553-594`,
`crates/arco-delta/src/coordinator.rs:622-645`.
Forward settlement preserves the ordinary Delta log. It can serve Spark Delta
and delta-rs path readers for supported table features. Writers publish
through Arco. An alternative is to stage and CAS an epoch-bearing Delta
catalog-managed ratification, then PUT the numbered log at materialization.
That moves selection to the CAS and can replace reservation/finalization, but
requires a catalog-managed client integration. Iceberg already checks its
pointer epoch at selection.
[Delta protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#catalog-managed-tables).

Keep the reservation and retained receipts reachable by immutable table ID.
For the milestone, placement is fixed and reclamation is off. Establish
placement-independent replay before enabling relocation.

## First milestone

Create a named managed Delta table with version 0, append version 1 and read
exactly version 1. Revoke SELECT and verify the next read is refused. Revoke
MODIFY and verify a fresh request and an old decision paused before
reservation are refused after the fence. Settle a reservation captured by
the fence before acknowledging. Resume any stale process and verify it
selects no new version after acknowledgment.

| Item | Required slice |
| --- | --- |
| 1.1a | One revision can change the permission position and table rows together. Row values are versioned and unknown versions are refused. |
| 2.4a | Hidden catalog row and name, governed path and keyed create intent. Write the guard row with owner, placement, lifecycle epoch and release state. Write the separate `table/<ID>` row with recorded cut, columns and partitioning at activation. |
| 2.7a | Permission selection and durable revoke intent in one CAS, separate SELECT and MODIFY behavior, and per-owner settlement and acknowledgment. |
| 2.7b | One approved managed root, immutable placement binding, approved credential and external location for governed reads, and server access through settlement without client publication rights. |
| 3.1a | Open versioned coordinator at bootstrap, valid version 0, validated stage/reserve/publish with a durable caller binding, exact replay and settle-forward fencing. |

3.3a supplies the governed exact descriptor and read. Defer drop/recreate,
relocation, Delta preview, other writers, public retained-cut tokens,
Iceberg and restore. Keep alternative publication routes and reclamation
disabled for these tables. Restore remains a default gate.

Fault tests cover both sides of the hidden reservation, bootstrap PUTs and
activation CAS, then duplicate create and name reuse. Pause before and after
reservation, publication, receipt and finalization, including lost replies
at each write. Exercise a stale CAS, a stale decision against a freshly
loaded owner, a reservation winning before the closer, competing identical
PUTs, different winner bytes and missing/corrupt staging. Interrupt the
revoke after HEAD selection and each batched owner advance. Use a scope
larger than 16 cells and verify unrelated grants and revokes complete while
one owner is held. Exercise SELECT revocation during an exact read and
before replay disclosure. Race a tenant disable or group removal with HEAD
pinning across metastores, and a stale owner decision with ownership
transfer. Crash before and after saving the batch cursor, with its source
revision at the trimming boundary. Qualify coherent reads and conditional writes
on the target provider before enabling it.
