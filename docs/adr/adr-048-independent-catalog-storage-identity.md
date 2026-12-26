# ADR-048: Independent Catalog Storage Identity

## Status

Proposed

Initial allocation and explicit enrollment are implemented by the
on-demand `arco-api provision-catalog` command. `serve-enrolled` consumes that
allocation for one legacy catalog root. The offline
`advance-catalog-authorization` command confirms an authorization generation
advance after a fenced same-allocation workspace restore. Replacement remains
a requirement for later recovery work. No deployment or real-provider
qualification is claimed.

## Context

[PR #610](https://github.com/daxis-io/arco/pull/610) records catalog provisioning
and completion separately. It refuses to recreate missing initialized state
while known bootstrap evidence survives. Losing every known key, or selecting
an empty replacement backend, still looks like a new catalog. A second marker
inside that same failure boundary cannot distinguish those cases.

The following existing mechanisms do not establish an independent expectation:

| Mechanism | Current ownership and limit |
|---|---|
| [RequestContext::scoped_storage](../../crates/arco-api/src/context.rs) and [StorageConfig](../../crates/arco-api/src/config.rs) | Select the configured backend and authenticated scope; they do not load an external allocation receipt. |
| [StateStoreBindingIdentity](../../crates/arco-catalog/src/state_store.rs) | Proves that capabilities share an in-process backend handle. It is intentionally non-serializable. |
| [WorkspaceMetastoreBindingMetadataWriter](../../crates/arco-catalog/src/state_store/workspace_binding_metadata.rs) | Records logical bindings inside workspace storage; it does not survive loss of that root. |
| [BootstrapScopeEvidence](../../crates/arco-catalog/src/metastore/ledger/bootstrap/orphan.rs) | Gives deployment-owned closure evidence to the offline bootstrap role, but the evidence itself remains in scoped storage. |
| [Flow provision_workspace](../../crates/arco-flow/src/orchestration/compactor/bootstrap.rs) | Requires an independently allocated unused scope and excludes writers during provisioning. Its permanent reservation is inside that scope and is not an external allocation service. |

[ADR-044](adr-044-tenant-level-identity-authority.md) assigns principals to tenant
identity, catalog governance to metastores, and execution to workspaces. A
physical storage allocation must not become a principal-identity mutation.
The existing [offline bootstrap command](../../crates/arco-api/src/bootstrap.rs)
and [workspace restore service](../../crates/arco-catalog/src/workspace_restore.rs)
remain owners of their respective operations; this proposal does not create a
second restore coordinator.

## Decision

### Ownership and failure boundary

The deployment-owned `arco-api provision-catalog` command owns the expected allocation.
It durably binds an exact logical authority root to a non-recycled allocation
identity and a lifecycle state. The first implementation uses one non-recycled
operation UUID as its allocation identity. Same-allocation restore advances a
separate authorization generation in the registry. The future replacement
protocol additionally requires a monotonically
advancing generation and retained successor operation identities.
Bucket names, endpoints, prefixes, and backend pointers are
locators, not storage identities.

The proposed guarantee covers loss of the whole catalog prefix and accidental
selection of an empty or differently identified backend. To cover whole-bucket
loss or backend replacement, the expected allocation must survive independently
of that backend. A different prefix in the same bucket is insufficient for that
guarantee. The deployment must document and test this independence.

Arco receives the expectation through trusted host composition/configuration,
bound to the exact tenant and authority root, rather than from request headers
or a claim discovered in the selected bucket. A serving process cannot allocate,
reset, or remove its own expectation. Missing or unreadable deployment records
fail closed for enrolled scopes; they do not select legacy initialization.

The host distributes a durable allocation configuration to replicas; the registry
uses an independent object-storage bucket. No always-on Arco quorum or allocation
daemon is required. The initial implementation revalidates the external record,
local claim, completion marker, and root presence before each backend operation.
This adds metadata I/O and makes registry availability part of serving availability;
it is not a latency optimization and has not been performance-qualified.
Changing generations requires draining/fencing every old reader and writer,
including replicas that have not restarted. A cached expectation alone is not a
revocation or fencing mechanism. An independently operated deployment can satisfy
this contract without Turntable or a new mandatory service dependency.

### Provision, open, and retry

1. **Reserve externally.** While the scope is closed to serving and maintenance,
   the provisioner records one allocation operation before creating catalog
   state. Repeating a request reconciles this operation; it does not allocate a
   second identity after a timeout. Only explicit provisioning may start a new
   allocation. Empty storage is not proof of a new scope.
2. **Create the local claim.** The provisioning operation conditionally creates
   an identity claim in the selected catalog root. An existing claim must match
   the exact allocation and operation. A conflict, unknown outcome, or unrelated
   surviving state requires reconciliation or recovery, never overwrite.
3. **Complete provisioning.** The same operation resumes permitted scaffolding,
   validates required catalog state, and durably records completion externally
   before enabling serving. External pending state keeps ordinary traffic closed.
   A lost completion response is reconciled against that same record and claim.
4. **Open an enrolled root.** Arco compares the supplied completed allocation to
   the local claim and validates the required catalog heads. Missing, malformed,
   wrong-scope or wrong-instance claims fail before catalog
   access or mutation. A valid claim does not authorize resetting missing heads.

Ordinary opening must never recreate a claim. Privileged recovery must not use
absence as permission either. For pending operations, recreation/resumption is
allowed only under the provisioner's retained operation and exclusive fence;
the local provisioning marker alone is insufficient authority.

Validation must cover reopening and continuing processes, not just startup.
The implementation must bind all catalog entry points to the enrolled root and
retain existing fail-closed publication preconditions. A preflight check is not
atomic with arbitrary later deletion: concurrent destructive administration must
be fenced externally, and this contract does not claim atomicity against it.

### Restore, replacement, and retirement

Repair within the existing allocation retains its identity and uses the existing
fenced recovery protocol. Restoring a claim alone never marks missing data as
recovered; required heads and the selected restore contents must validate.

For a same-allocation workspace restore, drain, restore, confirm the offline
advance, then reopen. Finish the drain before restoring. Already-authorized
storage calls must settle or become impossible to complete because the registry
advance cannot cancel them. Exclude the registry from the restore set and upgrade
all registry readers before advancing. Older binaries cannot serve a stamped
allocation. The provisioner compares the exact ready allocation and original
claim, then conditionally writes a version-4 ready record with generation and
restore UUID. The version-1 claim remains permanent. The command confirms the
current successor before returning success. On uncertain authority, keep the
fence held and reconcile with the same predecessor and UUID.
Each new physical restore requires a fresh UUID and the explicit current
predecessor. The previous pair only replays the prior operation and does not
invalidate again. Only the current restore operation is retained in the record.
The command checks the existing enrollment preconditions. The operator still
owns the drain and recovery-point validation. A manual restore that skips the
advance is undetected, and saved-row disclosure remains closed.

Deliberate replacement reserves a successor allocation generation while the old
scope is closed. The operation binds the old allocation, exact destination, and
authorized restore source. It creates the destination claim conditionally,
restores and validates state, then conditionally activates the successor in the
external record and distributes the new expectation before reopening. An uncertain
activation result stays closed and reconciles the same operation. Old generations
and operation receipts remain retained; ordinary requests cannot roll them back
or recycle a retired identity.

A generation does not prove that a restore contains the latest acknowledged
transaction. Selecting an older recovery point and accepting its data loss remain
explicit restore decisions. Copying a claim with a stale backup, or cloning the
entire store with the same identity, cannot be detected by identity comparison
alone. Such rollback detection requires separately retained history evidence.

### Migration and scope of the first implementation

Start with the legacy catalog roots protected by #610. The claim must be separate
from the existing provisioning/completion marker; it binds an allocation, not a
new interpretation of the marker's JSON string. Register its exact path, grants,
conditional-write semantics, and retention/backup treatment in the storage-access
contract before shipping it. Runtime roles must not gain allocation-changing
permissions through the new path.

Enrolling an existing catalog requires a closed scope, validation of its existing
state, an external allocation record, and a conditional local claim. Do not infer
an allocation from an empty bucket or silently enroll through a normal mutation.
After enrollment, losing configuration must not downgrade that scope to legacy
behavior. The provisioner controls enrollment and supplies complete scope bindings
to all replicas; how this is enforced is part of the owner binding below.

Audit shared writer construction and every API, compactor, repair, and restore
caller before runtime changes. Enrollment must gate both reads and writes, with
no bypass through direct library construction. Control-v1, metastore, tenant
identity, and Flow roots require separate integration work and must not be claimed
as protected merely because they share a storage backend.

## Acceptance Cases

The initial implementation tests fresh allocation, explicit enrollment, lost
responses, conflicting operations, missing registry, wrong backend, and total
prefix loss through an already-open backend and the HTTP API. The same-allocation
advance adds coverage for lost acknowledgments, concurrent operations, stale retry,
and reopening a restored workspace with fresh authority. Replacement cases remain
future requirements.

| Scenario | Required result |
|---|---|
| Remove the entire enrolled catalog prefix; restart and mutate with the original expectation | Recovery error; no claim, marker, root, or head is recreated. |
| Remove the prefix while a process is already serving | Next catalog operation refuses missing state; it cannot bootstrap a replacement. |
| Point the same scope at an empty backend or another scope's populated backend | Refusal before catalog access or writes. |
| A live backend observes a different registry authorization generation | Refusal; reopen with fresh authority after confirmed advance. |
| External expectation is missing, stale, or unreadable | Enrolled scope remains closed; no legacy fallback. |
| Lose responses at reserve, claim creation, completion, or replacement activation | Reconcile the same operation; never create a second allocation or open pending state. |
| Concurrent provisioning or replacement attempts | One retained operation wins; the other cannot overwrite its claim or activation. |
| Restart an old replica during replacement | Deployment fence prevents it serving or mutating the old allocation. |
| Restore or clone a backup carrying an old claim | Require explicit restore authority and expected allocation; identity alone supplies no history-freshness proof. |
| Enroll a populated legacy root | Preserve all heads and data; partial enrollment resumes only under the same fenced operation. |

## Deployment and Replacement Gates

The reusable owner is [CatalogStorageProvisioner](../../crates/arco-catalog/src/storage_allocation.rs),
composed by [the offline command and enrolled server mode](../../crates/arco-api/src/catalog_storage.rs).
It reserves `admin/catalog-storage-allocation.json` in the independent registry,
creates `manifests/storage-identity.json` in the catalog, then completes the registry
record by version match. For the existing CLI/server mode all keys are relative to the exact tenant/workspace root.
Retries retain the same operation UUID. A ready allocation never runs initialization
again, and a surviving claim cannot recreate a lost registry record.

Before deploying, supply the independent registry bucket, runtime read-only registry
permissions, provisioner write permissions, and an exclusive deployment fence.
Pin `serve-enrolled CONFIG` as the entrypoint for every serving replica; dropping
that command intentionally selects the legacy server and is not an allowed rollout.
Missing configuration in enrolled mode is fatal. External compactors, control-v1
bindings, operator endpoints, and worker-pull pilots are refused by this first mode.
Other offline writers must remain fenced or use the same checked backend. Signed
URLs already issued retain their normal lifetime; this is not credential revocation.

Replacement remains unavailable until the deployment proves drain/fencing and
restore-source authority. Only the offline owner can advance the independent
authorization generation. Deployment-specific bindings and qualification
belong in the deployment's private repository; reusable Arco validation and generic
regression tests belong here.

## Consequences

Complete prefix loss becomes a recovery event for an enrolled root. Provisioning
and replacement require an explicit
deployment operation, and loss of the allocation authority sacrifices availability
instead of permitting silent reset. The existing #610 guarantee remains unchanged
for unenrolled roots. This proposal does not add Raft, change GC fencing, or establish
provider/deployment qualification.

## Library metastore-root extension

The same allocation owner exposes `new_metastore` for fresh exact tenant/metastore
roots. Version-2 records bind tenant, metastore, bucket and operation identity
independently of request workspace. Version-1 workspace encoding and current
CLI/server behavior remain unchanged. The independent registry, local claim,
pending/ready reconciliation, exclusive provisioning fence and runtime
credential restrictions remain required.

This library extension grants no deployed component metastore-root access.
Deployed permission tables still describe workspace enrollment; the
machine-readable access contract records this limitation. Metastore serving
and indexed layout activation require explicit reviewed composition. Rewriting
a version-1 record as version 2 is not migration. Ready roots are never
reinitialized.

The feature-gated `new_indexed_metastore` library constructor binds the framed
indexed journal in a version-3 allocation and claim. It retains the same operation,
fence, pending/ready reconciliation and runtime credential restrictions. It only
bootstraps unused metastore roots; existing Tier-1, catalog control-v1 or indexed
selection objects are not adopted. A pending retry can reconcile the original
genesis publication, while ready state is validated without reinitialization.
Older allocation versions retain their encoding, and incapable readers refuse
version 3. This is an opt-in bootstrap boundary, not production catalog dispatch,
token/retention admission, migration or a new deployed permission grant.
