# Flow tasks pinned to managed Delta

A keyed worker-pull run can opt one dependency-free task into a read-only
managed Delta input. Deploy an asset with `publishesOutput: false` and
`io.managedDeltaSnapshot` containing exactly `tableId`, `deltaVersion`, and
`expectedSnapshotId`. Obtain the latter from the existing authorized UC table
descriptor for that explicit version. The pin is a request for verification,
not proof. Flow does not resolve a missing version or pin by reading latest.

The worker-pull pilot file must supply one `snapshotWorkspace` mapping
for its already configured Arco tenant and workspace. The operator supplies
the full Turntable workspace `Scope` (all four fields,
`organization_id`, `application_id`, `environment_id`, and `workspace_id`).
No field is inferred from the JWT or manifest. The mapping is not a tenant
authorization claim. Arco checks the authenticated pilot scope separately,
and refuses snapshot admission when the mapping is missing. The operator owns
the mapping and must review all four IDs against the consumer workspace.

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
definite absence of the selected pin on the approved store, uses Flow cancellation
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
the lifecycle envelope nor the callback token grants such access. The buffered endpoint checks the selected hold and active attempt around each
read. Any future direct provider delivery or physical reclaim path requires its
own authorization and coordination contract.

A keyed replay returns its original accepted plan before resolving a new
snapshot and never touches retention metadata. Concurrent first submissions
can prepare more than one hold before the run-key CAS selects a winner. Only
the winner is accepted. A definitive loser releases its own hold. If reservation
or release is uncertain, the unused hold still expires within five minutes and
counts against the same persisted admission budget.

Workers use the existing attempt-bound buffered read endpoint. Only the Arco
owner can release a hold internally, and holds have a fixed deadline. UC reads
require independent current authorization. The hold records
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
  every GC or repair process for the workspace must understand both values.

## Co-located Cloudflare R2 pilot

The hosted profile defaults off. The existing process-local `MemoryBackend`
profile still uses its local configuration. Before opting in, obtain explicit
owner approval for **one fresh synthetic Arco tenant/workspace**, the exact
four-field consumer mapping, and a **dedicated private R2 bucket** in the named
account. Use a dedicated worker-pull deployment with authenticated ingress and
the existing UC table-read gate and table SELECT and path grants.

- Set `ARCO_STORAGE_BUCKET=s3://<approved-bucket>` and
  `AWS_ENDPOINT=https://<approved-account-id>.r2.cloudflarestorage.com`.
  Use the existing path-style, signed R2 S3 adapter with `AWS_REGION=auto` and
  bucket-scoped Arco credentials. Keep the same endpoint, bucket and scope
  for the API and every collector or repair process. The physical root is
  `s3://<bucket>/tenant=<tenant>/workspace=<workspace>/`. Leave
  `ARCO_MANAGED_DELTA_ROOT` and pilot `storagePrefix` unset.
- The bucket owner must record the exact account, bucket, workspace, mapping,
  and write/delete principal inventory in the approval evidence. Confirm that
  public access is disabled and that outside principals, including Workers,
  credentials, and operators, cannot independently delete or replace held
  objects. Exclude applicable completed-object lifecycle expiration,
  independent Delta vacuum, and checkpoint-driven log cleanup. Keep those
  controls in effect for the lifetime of the pilot and every extant hold.
- Run only matching Arco builds for every GC and repair writer that can reach
  the root. They must recognize the managed Delta pin target and epoch kind,
  and use the existing workspace retention lock and epoch. Before live use,
  the operator must verify the exact build and provider configuration can
  perform conditional PUT, stable reads and bounded ordered listing on the
  assigned bucket. The owner must also be able to freeze writers and verify
  terminal provider mutations before using stale epoch recovery.

Add `snapshotRetentionR2` to the existing worker-pull pilot JSON. The
`tenant`, `workspace` and complete `snapshotWorkspace` inside this object must
match their existing top-level counterparts exactly.

```json
{
  "snapshotRetentionR2": {
    "accountId": "0123456789abcdef0123456789abcdef",
    "bucket": "example-private-synthetic-bucket",
    "tenant": "synthetic-tenant",
    "workspace": "synthetic-workspace",
    "snapshotWorkspace": {
      "organization_id": "synthetic-org",
      "application_id": "synthetic-app",
      "environment_id": "pilot",
      "workspace_id": "synthetic-consumer-workspace"
    },
    "deletionBoundaryAttestation": {
      "privateIsolatedBucket": true,
      "evidenceRef": "operator-evidence-id"
    }
  }
}
```

`privateIsolatedBucket: true` affirms the owner controls above, including
exclusion of external deletion, completed-object expiry, vacuum and log
cleanup. `evidenceRef` is a non-secret reference to the owner's evidence.
At startup Arco requires both fields and compares the actual S3 adapter's
account endpoint and bucket with the approved identity. Remote policy and
principal verification are operator responsibilities. A mismatched profile
prevents startup. Omitting the profile disables hosted hold admission and
verification. Preserve the configuration and the underlying records until
draining or expiry is complete.

Flow owns the attempt lifecycle. Arco remains the authority for the hold,
table authorization and disclosed data. The pilot requires neither new
SnapshotCell permissions nor Axon storage credentials. Separately allocated
analytical storage and physical Delta reclamation remain outside this
profile. UC table drop removes catalog metadata, and Delta commit cleanup
removes only staged payloads. Live R2 qualification requires the approved
bucket, evidence, and matching deployment identified above.

### Loopback verification

Build the focused integration test and pass the executable path printed by
Cargo to the loopback runner. The runner requires MinIO, AWS CLI, OpenSSL,
and Python 3.

```sh
cargo shared test --locked -p arco-api --test unity_catalog_table_read_production --no-run
python3 crates/arco-api/tests/hosted_delta_reader_retention_minio.py <test-executable>
```

The runner starts a private local MinIO process and a loopback-only TLS
tunnel for a synthetic R2 hostname. It uses local fixture credentials and
the production S3 adapter. The test finalizes S1 and S2, rebuilds the API
router and S3 client in the same test process against the same MinIO
process, and reopens the exact S1 hold. It exercises GC pin recognition and
the existing buffered endpoint. This is an emulator and fresh-service-state
check. A real provider and a separate Arco process restart require their own
qualification.
