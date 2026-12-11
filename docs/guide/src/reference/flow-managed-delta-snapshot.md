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
descriptor. A pull that observes an authenticated expiry or release, or the
definite absence of the selected pin on the local store, uses Flow cancellation
and settles the claim's permit. The same request ID then replays the selected
`expired` disposition without credentials. This also applies at first pickup
or retry. A lost response can still replay the original claim while both
leases are live at verification. The lifecycle envelope never authorizes
reads, including if a release happens after that verification. Corrupt, changed
or unavailable evidence denies the envelope
without treating an uncertain read as expiry. Existing claim expiry and cancel
recovery remain in force. No scheduler or lease renewal is added.

For a snapshot-bound attempt, Flow also checks the same hold on start,
heartbeat, and new completion. It authenticates the callback against the
selected attempt and rechecks that attempt before committing. The verified
absolute reader deadline caps the claim reply. Before start, the stored
provisional permit still has Flow's normal start lease. After verified start,
the stored execution deadline is capped by the hold, as are heartbeat renewal
and the final pre-publication check for new callbacks. Verification time does
not extend that deadline. An ended hold cancels a still-current attempt or,
once its capped permit has expired, refuses the callback and lets existing
Flow advance settle the permit. Unavailable or corrupt evidence refuses new
callbacks without recording expiry. A previously selected exact completion
still replays without checking the hold. If cancellation was already
selected, start is refused, heartbeat returns a cancellation instruction
without renewal, and a new completion can record only cancellation.

Active claim grants and new callbacks require the selected run's accepted
identity and matching plan digest. Classification comes from the immutable
task payload, not retry policy. Flow classifies a pre-upgrade plan with no
snapshot marker from its original accepted bytes and records that classification
with the next selected callback mutation. Missing or inconsistent identity or
classification evidence fails closed. Known ordinary tasks need no hold or
plan read.

This is cooperative endpoint fencing. An owner release can race the interval
between Flow's hold observation and its commit; the absolute TTL still fences
that commit. The next callback that verifies the hold observes the release.
Flow cannot stop a worker process or revoke direct provider access. Neither
the lifecycle envelope nor the callback token grants such access. A hosted
data path would need independent attempt-bound read authorization and
release/reclamation coordination.

A keyed replay returns its original accepted plan before resolving a new
snapshot and never touches retention metadata. Concurrent first submissions
can prepare more than one hold before the run-key CAS selects a winner. Only
the winner is accepted. A definitive loser releases its own hold. If reservation
or release is uncertain, the unused hold still expires within five minutes and
counts against the same persisted admission budget.

There is no snapshot read, renewal or release endpoint for workers. Existing
UC reads require independent current authorization. The hold records
protection for a snapshot authorized at admission. It does not carry the
submitter's SELECT right forward or grant one to the worker. Flow callback
credentials authorize only the existing attempt's lifecycle callbacks.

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
  and does not fence normal Delta appends or Flow publication. The durable
  maintenance reclaimer can collect its own job pins. It does not reclaim
  these reader records or shared descriptors.
- Before writing a descriptor or pin, admission inventories at most 128
  descriptor records and 384 workspace pin records under the retention epoch.
  It counts orphan records and reserves a possible release revision for every
  selected pin. This is a conservative storage ceiling, not a rolling quota.
  New snapshot opt-ins fail closed when it fills. Ordinary Flow plans do not
  take this path. The slice adds no deletion and never makes an expired hold
  a protection root. A descriptor shared by another live reader remains
  protected. If settlement is ambiguous after selection, admission returns no
  binding. The in-flight epoch can stall coordinated retention mutations and
  GC workspace-wide until existing operator recovery resolves it. Any selected
  hold still expires, but its metadata still counts against the lifetime
  ceiling. There is no automatic reclamation or quota reset.
- UC's existing initial bundle limit remains 8 MiB. Activation repeats that
  bounded exact read under the shared workspace I/O budget, which also charges
  the metadata inventory, pin/epoch operations, and source reads. The hold
  check uses the same workspace budget and the existing Flow invocation
  deadline. The selected-pin target and epoch kind are new enum values, so
  the local profile does not hand its storage to older collectors.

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
