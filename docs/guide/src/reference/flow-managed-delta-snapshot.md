# Local Flow tasks pinned to managed Delta

A keyed worker-pull run can opt one dependency-free task into a read-only
managed Delta input. Deploy an asset with `publishesOutput: false` and
`io.managedDeltaSnapshot` containing exactly `tableId`, `deltaVersion`, and
`expectedSnapshotId`. Obtain the latter from the existing authorized UC table
descriptor for that explicit version. The pin is a request for verification,
not proof. Flow does not resolve a missing version or pin by reading latest.

The local worker-pull pilot file must supply one `snapshotWorkspace` mapping
for its already configured Arco tenant and workspace. The operator supplies
the full Turntable workspace `Scope` (all four fields,
`organization_id`, `application_id`, `environment_id`, and `workspace_id`).
No field is inferred from the JWT or manifest. The mapping is not a tenant
authorization claim. Arco checks the authenticated pilot scope separately,
and refuses snapshot admission when the mapping is missing. This is a local
operator mapping, not a hosted cross-service identity authority.

Before creating the run reservation, Arco uses UC's table SELECT and governed
path checks, the registered table and catalog UUIDs, and the Delta
coordinator's finalized log digests. It authenticates every original log and
data object in the bounded append-only profile. It then rechecks the source
bytes while holding the workspace retention mutation epoch and selects a
five-minute reader hold. The run-key reservation binds the accepted plan
checksum. A replay recovers that plan even when the Delta head and deployed
manifest advance. It does not create or extend a reader hold.

The existing worker envelope carries the accepted
`payload.managedDeltaSnapshot` binding. The `key` contains exactly
`workspace`, `catalog_id`, `table_id`, `snapshot_id`, and unsigned
`delta_version`. The catalog and table strings are their registered Arco UC
UUIDs. Turntable derives the DO name itself. The Arco `descriptorSha256` and
opaque `readerLeaseRef` are separate fields outside the key. Neither
one is a credential. A claim requires its normal Flow session, current
attempt and permit generation, and a live hold for that exact plan and
descriptor. Missing, changed, expired or released evidence prevents a claim
from returning the binding. The keyed run can still replay its original plan.
There is no snapshot read, renewal or release
endpoint for workers. The existing UC read routes require independent current
authorization and do not accept Flow callback credentials or reader lease
references as authorization.

## What the hold retains

- `retention/managed-delta/{descriptor_sha256}.json` is a canonical,
  content-addressed descriptor. It binds the explicit registered table and
  catalog to the UC input identity and exact table log and data objects.
- The existing `retention/pins/{pin_id}/latest.json` selector chooses immutable
  revisions for the opaque reader hold, bound to the descriptor and Flow plan. A release selects one terminal successor and
  never changes the snapshot ID or reuses the hold for another snapshot. The
  Arco owner can release a hold internally. Otherwise it expires.
- Both catalog protection readers see the descriptor and exact object paths
  through the selected pin. Catalog GC and repair coordinate through the same
  workspace retention epoch. This hold is not a historical catalog-root pin
  and does not fence normal Delta appends or Flow publication. Canceled or
  failed admissions can leave a finite unused hold. This slice does not add
  reclamation of expired hold metadata. The selected-pin target and retention
  epoch kind are new enum values, so the local profile does not support
  handing its storage to older collectors.

## Unsupported profiles

Only co-located managed Delta on the process-local `MemoryBackend` is
admitted. It is exercised with an authenticated local API and synthetic
catalog data. Separately allocated analytical storage is refused even when the
registered table is managed. UC's managed placement resolver can open another
backend, but the workspace GC selector enumerates only the workspace storage
root. That selector cannot bind a different store's deletion authority.
UC table drop currently removes catalog metadata, and its physical pointer
delete is Iceberg-only. Delta commit cleanup removes staging payloads, not
the finalized table log or Parquet files.

Production provider lifecycle rules, external vacuum, hosted read-grant
authorization, a hosted owner-attested workspace mapping, and coordinated
protection of analytical storage are blocked
pending their owner contracts. Nothing here provisions or publishes data to
a provider. The intended hosted worker remains Axon on Cloudflare.
