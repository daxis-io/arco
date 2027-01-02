# Storage Access Contract

This page states the object-storage access that each Arco component needs, so
that you can deploy Arco on any provider and give every component only the
access it uses.

The contract is derived from the code. The machine-readable fixture
[`storage-access-contract.v1.json`](./storage-access-contract.v1.json) is the
serialized form of a registry in `tools/xtask/tests/storage_access_contract.rs`,
and the tables on this page are rendered from that fixture. The test fails when
the registry, the fixture, this page, or the code they name drift apart.

The contract is provider-neutral. It names object families by key, not by
provider resource, and it contains no policy documents. The
[permission concepts](#permission-concepts-non-normative) section maps its
operations to the permission families of common providers as a starting point
only.

## Library metastore-root support

The enrollment rows below describe the current workspace CLI/server entry points.
The library's `CatalogStorageProvisioner::new_metastore` additionally supports
version-2 allocation and identity records at an exact tenant/metastore root.
For that library operation the allocation, identity claim, bootstrap record and
root manifest are metastore-relative, not workspace aliases. Their provisioning
and checked-backend conditions are unchanged. No deployed CLI/server selects
this entry point yet, so these tables do not grant metastore serving or
provisioning access. An explicit deployment contract is required before
activation. See [enrollment](catalog-storage-enrollment.md#metastore-root-library-provisioning)
for fresh-root restrictions, scope binding and version compatibility.

## Experimental indexed tenant identity

The generated tables and JSON fixture below cover the default deployment.
Their read-only tenant bootstrap rule applies to the legacy principal
authority. The opt-in `experimental-indexed-catalog` build also supports
[indexed tenant administration](tenant-identity.md). Scope every additional
grant to the chosen `tenant={tenant}/identity/` prefix in its bucket.

| Role | Independent registry bucket | Data bucket |
|---|---|---|
| Indexed server with `ARCO_INDEXED_TENANT_IDENTITY=true` | Read `admin/catalog-storage-allocation.json` | Read `manifests/storage-identity.json`, layout markers, `indexed/head`, packs and checkpoints |
| Offline bootstrap with an existing registration | Same reads as the server | Same tenant reads as the server |
| Offline bootstrap performing the first registration | Same reads as the server | Also create and verify audit attempts, create immutable packs and checkpoints, and update `indexed/head` by version match |

For a separate registration role, use the offline `tenant-identity` command
with `register_metastore` before `bootstrap-metastore`. Use the same metastore
ID and allocation operation ID for both commands. Bootstrap reuses that
registration even after a lost reply. Otherwise it performs registration
itself, using the bootstrap operator's credentials. The additional writes
are conditional creates under `decision-audit/v1/attempts/`, `indexed/packs/`
and `indexed/checkpoints/`, and conditional updates to the tenant HEAD.
Reserve allocation and claim creation for the tenant setup operator.
Never grant tenant write access to the serving process.

A fresh indexed bootstrap without the identity setting checks for a
preexisting registration before creating a legacy receipt. Allow it to
read the tenant allocation and claim, and to read the identity root if
present. A registered metastore cannot silently fall back to legacy
bootstrap after an interruption. Existing legacy receipts retain their mode.

## How to read the contract

Every object Arco stores belongs to one **family**. A family has:

- a **root**: where its keys start inside the bucket (see [Roots](#roots));
- a **prefix** below that root, and a **key template** that shows the full
  shape of a key;
- the **operations** each component performs on it, and, when an operation is
  not always on, the **gate** (configuration) that enables it;
- the **conditions** its creates and overwrites carry.

### Operations

<!-- generated:storage-access-contract:operations:begin -->

| Operation | Meaning | Normative |
|---|---|---|
| `read` | read an object or its metadata by exact key (get, ranged get, head); non-normative | no |
| `create` | write an object at a key that holds no object yet | yes |
| `overwrite` | replace an object that already exists | yes |
| `delete` | delete an object by exact key | yes |
| `list` | enumerate the keys under a prefix, in lexicographic order | yes |

<!-- generated:storage-access-contract:operations:end -->

Create, overwrite, delete and list are normative: a component that lacks one of
them fails at the code path that needs it. Reads are **non-normative**. The
registry records a read where a write protocol depends on it (lock fencing,
compare-and-swap, reading back a create conflict) and on a few known read
paths, but most read paths are not registered. Give each component read access
to every root and prefix it uses.

### Conditions

<!-- generated:storage-access-contract:conditions:begin -->

| Condition | Meaning |
|---|---|
| `if-absent` | the write succeeds only when no object exists at the key, and reports a conflict otherwise |
| `if-match` | the write succeeds only when the object's current version token equals the token the writer read, and returns the new token (compare-and-swap) |
| `unconditional` | the write carries no precondition |

<!-- generated:storage-access-contract:conditions:end -->

## What Arco needs from object storage

Arco's write protocols rely on two conditional writes:

- **Create-if-absent** (`if-absent`): the write succeeds only when no object
  exists at the key, and reports a conflict otherwise. Ledger events, immutable
  snapshots and manifests, idempotency claims and first lock acquisitions depend
  on it.
- **Compare-and-swap on a version token** (`if-match`): the write replaces an
  object only while its current version token still equals the token the writer
  read, and returns the new token. Pointer publication, lock takeover, renewal
  and release, and idempotency finalization depend on it. The token is opaque to
  Arco: an ETag, a generation number or another provider version.

Arco also needs exact-key read-after-write for these objects: after an
acknowledged conditional write, a read of the same key returns the written
object or fails closed. A provider or emulator that cannot honor
create-if-absent and compare-and-swap on a stable version token cannot host
Arco's writes. `docs/spec/object-store-contract.md` describes these primitives
in more detail.

A few families are written `unconditional`: the catalog root manifest, the
latest deploy-manifest index, the control-store worker's job records, the
anti-entropy cursors, the metadata file written when an Iceberg table is
registered, and a backfill idempotency record whose version is unknown. They
need ordinary write access only.

Listing is needed only by the components and families in [Listing](#listing).
Every other access is by exact key.

## Roots

<!-- generated:storage-access-contract:roots:begin -->

| Root | Keys start with | Scope |
|---|---|---|
| `allocation-registry` | `tenant={tenant}/workspace={workspace}/` | the separately configured registry bucket outside the catalog failure boundary; runtime can only read its allocation record |
| `workspace` | `tenant={tenant}/workspace={workspace}/` | every workspace-scoped object in the catalog bucket or container named by ARCO_STORAGE_BUCKET; a component that serves one workspace needs access only under that workspace's root |
| `metastore` | `tenant={tenant}/metastore={metastore}/` | only the named tenant and metastore authority root |
| `tenant-identity` | `tenant={tenant}/identity/` | the same tenant's identity root, read-only for offline bootstrap |
| `bucket` | (empty) | the top of the catalog bucket or container, outside every tenant and workspace; objects here are shared by every tenant and workspace in the bucket |
| `table` | `tenant={tenant}/workspace={workspace}/{table_location}/` | the workspace-relative location a table was registered with; a table registered without a location uses tables/{table_id} |
| `managed-delta` | `{managed_prefix}/tenant={tenant}/workspace={workspace}/` | the S3-compatible bucket and key prefix named by ARCO_MANAGED_DELTA_ROOT, used only when managed Delta is enabled |

<!-- generated:storage-access-contract:roots:end -->

The table root sits inside the workspace root at the table's registered
location, so its families appear under every location your deployment allows
tables to use. Bucket-root objects are shared by every tenant and workspace in
the bucket, so a component that uses one needs it regardless of the workspaces
it serves.

## Components

<!-- generated:storage-access-contract:components:begin -->

| Component | Binary | Role |
|---|---|---|
| `api` | `arco-api` | HTTP API: catalog, lineage, orchestration, control-plane transaction and native Delta routes, plus the optional Unity Catalog, Iceberg, event-stream and usage surfaces |
| `metastore-bootstrap` | `arco-api bootstrap-metastore` | offline operator only: bootstrap and forward-only orphan recovery; never grant these permissions to the serving API |
| `catalog-provisioner` | `arco-api provision-catalog / advance-catalog-authorization` | offline allocation, enrollment and restore authorization advance in an independently retained registry; runtime receives read-only registry credentials |
| `control-store-worker` | `arco_control_store_worker` | scheduled maintenance job for the bound control/v1 root: projection drain and trim, durable maintenance, retention, garbage collection and catalog audit expiry |
| `compactor` | `arco-compactor serve` | catalog compactor service: Tier-1 and executions compaction, sync compaction for the API, automatic anti-entropy and repair checks |
| `anti-entropy` | `arco-compactor anti-entropy` | one-shot anti-entropy pass that finds ledger events compaction missed and asks the compactor to reprocess them |
| `flow-compactor` | `arco_flow_compactor` | orchestration micro-compactor: folds orchestration events into state/orchestration/ and runs orchestration repair checks |
| `flow-dispatcher` | `arco_flow_dispatcher` | flow controller that dispatches ready tasks to workers |
| `flow-sweeper` | `arco_flow_sweeper` | flow controller that repairs stuck orchestration state (the anti-entropy sweeper) |
| `flow-automation-reconciler` | `arco_flow_automation_reconciler` | flow controller that reconciles orchestration automation into events |
| `flow-timer-ingest` | `arco_flow_timer_ingest` | receives timer callbacks and appends them to the orchestration ledger |
| `flow-worker` | `arco_flow_worker` | minimal reference worker for the pipeline smoke path; it writes smoke-table data files and calls the API for everything else |

<!-- generated:storage-access-contract:components:end -->

The dispatcher, sweeper and automation reconciler are the flow controllers.
Each component can run under its own identity; the contract does not require
any two components to share one.

## Gates

<!-- generated:storage-access-contract:gates:begin -->

| Gate | Enabled when |
|---|---|
| `catalog-enrollment` | arco-api is invoked as serve-enrolled with an allocation configuration file |
| `control-v1` | the API binds a control/v1 catalog root: ARCO_CATALOG_CONTROL_V1_TENANT_ID and ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID are set (with ARCO_CATALOG_CONTROL_V1_CURSOR_KEY) |
| `control-store-operator-endpoints` | ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS=true on the API (default off) |
| `api-local-tier1-compaction` | ARCO_COMPACTOR_URL is unset on the API, so the API compacts Tier-1 catalog domains in-process |
| `api-local-orchestration-compaction` | ARCO_ORCH_COMPACTOR_URL is unset on the API, so the API compacts orchestration events in-process |
| `flow-local-compaction` | ARCO_FLOW_COMPACTOR_URL is unset on a flow controller, so it compacts orchestration events in-process |
| `unity-catalog` | ARCO_UNITY_CATALOG_ENABLED=true on the API |
| `iceberg` | ARCO_ICEBERG_ENABLED=true on the API |
| `event-streams` | ARCO_EVENT_STREAM_BINDINGS or ARCO_ACTIVITY_TABLE_BINDINGS is set on the API |
| `usage` | ARCO_USAGE_TABLE_BINDINGS is set on the API |
| `managed-delta` | ARCO_MANAGED_DELTA_ROOT is set on the API |
| `catalog-repair` | Full-scope repair via ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce or the compactor's internal reconcile endpoint |
| `orchestration-repair` | ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce, or a repair request to the flow compactor's internal reconcile endpoint |

<!-- generated:storage-access-contract:gates:end -->

Leave a gate's access out when your deployment does not enable the gate.

Four gates move compaction into other components. Under
`api-local-tier1-compaction` (no `ARCO_COMPACTOR_URL`) and `unity-catalog`
(the facade always compacts in-process), the API writes the catalog snapshot
Parquet that ADR-018 (`docs/adr/adr-018-tier1-write-path.md`) otherwise leaves
to the compactor alone. Under `api-local-orchestration-compaction` and
`flow-local-compaction`, the API and the flow controllers write
`state/orchestration/` themselves: the flow compactor is its only writer only
when the API sets `ARCO_ORCH_COMPACTOR_URL` and every flow controller sets
`ARCO_FLOW_COMPACTOR_URL`.

## Families

<!-- generated:storage-access-contract:families:begin -->

| Family | Root | Key template | Create | Overwrite | Notes |
|---|---|---|---|---|---|
| `catalog-ledger-events` | `workspace` | `ledger/{domain}/{event_id}.json` | if-absent | - | legacy catalog DDL appends Tier-1 events and reads a conflicting event back; the compactor's automatic anti-entropy lists lineage and executions events, and its repair checks and the anti-entropy job list the events of the domain they check |
| `orchestration-ledger-events` | `workspace` | `ledger/orchestration/{date}/{event_id}.json` | if-absent | - | every orchestration append creates its event and reads it back on a conflict; exact restore can create byte-identical witnessed events before its fenced install; no component lists these events: the sweeper tells an idle workspace from a lagging one by reading the orchestration compaction lock instead |
| `metastore-ledger-events` | `workspace` | `ledger/metastore/{event_id}.json` | if-absent | - | native Delta writes compile catalog permissions by replaying the metastore ledger, so the API lists and reads it on every deployment; Unity Catalog governance routes and the native managed-root routes append events create-only, and an append whose event never landed is settled with a no-op abort event written create-only at that append's own event key, by the failing writer or, once the slot is idle past its bound, by a later read of the ledger head or by the next writer that collides with its reservation |
| `metastore-ledger-sequences` | `workspace` | `ledger/metastore-sequences/{sequence:020}.event_id` | if-absent | - | appends create an immutable sequence marker before raising the pending watermark. Settlement can restore reservations that older binaries deleted. Before a latest-watermark marker exists, permission compilation lists reservations to find the watermark. P3a retains the gated API delete grant solely for compatibility while legacy writers that require it can still run or restart. P3d withdraws it only after verifying the drain and preventing all such writers from restarting. Owned writers never delete reservations |
| `metastore-ledger-intents` | `workspace` | `ledger/metastore-intents/{sequence:020}.json` | if-absent | - | activated governance writers record exact event bytes before reserving a slot; settlement reads the intent by slot to adopt those bytes |
| `metastore-ledger-activation` | `workspace` | `ledger/metastore-latest/protocol-activation.json` | - | - | the scope's activation record selects the ledger protocol for this deployment; retirement invalidates its attested drain |
| `metastore-ledger-watermarks` | `workspace` | `ledger/metastore-latest/{watermark\|pending}.json` | if-absent | if-match | the permission compile reads the latest and pending watermarks; appends advance both by version match, and while the pending watermark is ahead any read of the ledger head settles it, as does a writer that collides with an idle reservation, advancing the latest watermark the same way and raising the pending watermark over a slot before it fences that slot |
| `catalog-domain-locks` | `workspace` | `locks/{domain}.lock.json` | if-absent | if-match | the legacy writer holds the domain lock; the compactor acquires it for notifications and reads it to validate a sync compaction's fencing token |
| `retention-gc-lock` | `workspace` | `locks/workspace-retention-gc.lock.json` | if-absent | if-match | control-store GC and maintenance hold the workspace retention lease; catalog repair takes it before it deletes |
| `control-store-worker-job-records` | `workspace` | `locks/control-store-worker/{domain}/selected-job.json` | unconditional | unconditional | the worker persists the selected maintenance job without a precondition and deletes it when the job finishes |
| `orchestration-compaction-lock` | `bucket` | `locks/orchestration.compaction.lock.json` | if-absent | if-match | every orchestration append, API cancel and manifest deploy hold this bucket-wide lock around compaction. The sweeper and backfill planner read it by exact key. The planner conditionally acquires it at the published epoch to admit work. Both take a fresh lease for a fenced empty repair after an unpublished acquisition, the sweeper only while a cancelled run waits. The flow compactor only reads it, to validate a caller's fence. Its two capability refresh endpoints try to acquire it when they have to publish, so under these grants such a refresh fails and writes nothing. The record also keeps evidence of each workspace's acquisitions, which is recorded and unused; see ADR-046 |
| `control-plane-root-lock` | `workspace` | `locks/root.lock.json` | if-absent | if-match | root control-plane transactions hold this lock; it is built over the request's scoped storage, so each workspace has its own |
| `orchestration-batch-repair-locks` | `workspace` | `locks/transactions/orchestration/{tx_id}.repair.lock.json` | if-absent | if-match | orchestration batch repair and clean resume hold one lock per prepared transaction; built over the request's scoped storage |
| `control-plane-commit-receipts` | `workspace` | `commits/{root\|orchestration}/{commit_id}.json` | if-absent | - | commit receipts are created once; a create conflict marks the transaction for repair |
| `catalog-idempotency-markers` | `workspace` | `_catalog/idempotency/{operation}/{key_hash}.json` | if-absent | if-match | legacy catalog DDL claims an Idempotency-Key create-only, then finalizes or takes the claim over by version match; the operator shadow import lists the markers |
| `control-plane-transactions` | `workspace` | `transactions/{idempotency/{domain}/{hash_prefix}/{key_hash}\|{domain}/{tx_id}\|root/{tx_id}.manifest\|handles/{handle_id}/...\|catalog/{intent_id}.intent}.json` | if-absent | if-match | transaction claims, records, root super-manifests, durable handles and legacy catalog intents are created once, then advanced by version match |
| `workspace-restore-journal` | `workspace` | `transactions/restores/{restore_id}/journal.json` | - | - | control-store GC lists restore journals and refuses to collect while one protects the workspace |
| `control-state-kernel` | `workspace` | `control/{v1/domains/{domain}/...\|directory/v1/domains/{domain}/...\|v1/projections/...}` | if-absent | if-match | the state kernel publishes immutable objects and advances its head by version match; only the control-store worker deletes (garbage collection, audit expiry) and lists (maintenance inventory, GC planning) |
| `format-capability-marker` | `workspace` | `manifests/format-capability-marker.json` | if-absent | - | the ADR-045 activation check reads the scope's format-capability marker on every catalog read and write path; a marker it cannot read fails closed with FORMAT_MARKER_UNREADABLE and is never treated as absent; the compactor reads it before it publishes a snapshot with owned rows |
| `catalog-allocation-registry` | `allocation-registry` | `admin/catalog-storage-allocation.json` | if-absent | if-match | the offline provisioner reserves an allocation create-only and uses version match to mark it ready or advance its authorization generation after a restore; enrolled runtime only reads the independent record |
| `catalog-storage-identity` | `workspace` | `manifests/storage-identity.json` | if-absent | - | the offline provisioner creates the claim once; runtime checks it and cannot create, replace, or delete it |
| `catalog-bootstrap-record` | `workspace` | `manifests/bootstrap.json` | if-absent | if-match | the legacy writer conditionally creates a provisioning record, completes it by version match, and validates initialized state without rewriting the record; validated legacy catalogs register completion with create-if-absent |
| `catalog-root-manifest` | `workspace` | `manifests/root.manifest.json` | unconditional | unconditional | provisioning and validated legacy migration publish the root manifest without a precondition under the domain lock; initialized catalogs validate it without rewriting it |
| `catalog-domain-pointers` | `workspace` | `manifests/{domain}.pointer.json` | if-absent | if-match | the legacy writer creates missing pointers and repairs the catalog pointer's history; each Tier-1 compaction publishes its pointer by version match |
| `catalog-executions-manifest` | `workspace` | `manifests/executions.manifest.json` | if-absent | if-match | the legacy writer creates the executions manifest during provisioning and validates it when reopening initialized state; the executions compactor advances it by version match |
| `catalog-manifest-snapshots` | `workspace` | `manifests/{domain}/{manifest_id}.json` | if-absent | - | immutable domain manifests: the legacy writer creates bootstrap snapshots and every Tier-1 compaction creates one |
| `orchestration-deploy-manifests` | `workspace` | `manifests/{manifest_id}.json` | if-absent | - | deploy_manifest creates each manifest once; the manifests route and the latest-manifest fallback list every key under manifests/; dispatch and sweep read an accepted run's frozen manifest |
| `orchestration-deploy-idempotency` | `workspace` | `manifests/idempotency/{encoded_key}.json` | if-absent | - | deploy_manifest records the Idempotency-Key create-only |
| `orchestration-deploy-manifest-index` | `workspace` | `manifests/_index.json` | if-absent | if-match | a deploy creates the latest-manifest index if absent or replaces it by version match; a deploy with an Idempotency-Key replaces only the version it started from and creates the index only if there was none then, and a deploy without one matches what it read under the orchestration compaction lock |
| `delta-coordinator-state` | `workspace` | `delta/coordinator/{table_id}.json` | if-absent | if-match | staging binds the coordinator state create-only; reserve, finalize and the operator root migration advance it by version match |
| `delta-staging` | `workspace` | `delta/staging/{table_id}/{stage_id}.json` | if-absent | - | native Delta commits stage payloads create-only |
| `delta-owner-batch-staging` | `workspace` | `delta/staging/owner-batches/{table_id}/{batch_id}.json` | if-absent | - | the API stages Event Stream batches create-only and reads the exact staged log while recovering a reservation |
| `delta-idempotency-markers` | `workspace` | `delta/idempotency/{table_id}/{hash_prefix}/{key_hash}.json` | if-absent | - | native Delta commits record their Idempotency-Key create-only |
| `delta-table-logs` | `table` | `_delta_log/{version:020}.json` | if-absent | - | coordinated commits create each log version create-only; before it binds a coordinator state without committed history to a registered location, the coordinator lists that location's log, and otherwise it reads the next log version by exact key, and also the `_last_checkpoint` pointer of a default location without committed history; it lists the default location when it adopts a coordinator state that predates root binding; the operator root migration lists the registered and default locations' logs page by page and copies versions that exist only at the default location create-only; and the Unity Catalog preview lists a table's log |
| `table-data-files` | `table` | `{data_file}` | if-absent | - | event-stream and usage ingest write Parquet data files directly under the bound table's location, create-only |
| `flow-worker-smoke-data` | `workspace` | `warehouse/pipeline_smoke/{run_id}/{task_key}/part-00000-{suffix}.parquet` | if-absent | - | the reference worker writes its smoke table's data file create-only; the API commits the table's log |
| `flow-task-outputs` | `workspace` | `outputs/{run_id}/{task_key}/attempt-{attempt}-{attempt_id}/part-00000.parquet` | if-absent | - | the task output upload route writes one attempt's Parquet output create-only at a key it derives from the task token's attempt scope, and reads an existing object back to answer an identical re-upload; the task input read route reads a verified output back, checked against its descriptor, for a downstream task in the same run. The sweeper reads the winning attempt's output to retry a pending verification |
| `orchestration-run-key-reservations` | `workspace` | `run_keys/{hex_run_key}.json` | if-absent | if-match | run-key reservations are created once; the fingerprint backfill updates them by version match |
| `orchestration-backfill-idempotency` | `workspace` | `orchestration/backfills/idempotency/{encoded_key}.json` | if-absent | if-match or unconditional | create_backfill claims the key create-only and finalizes it by version match, or without a precondition when it holds no version |
| `orchestration-accepted-plans` | `workspace` | `accepted_plans/{plan_id}.json` | if-absent | - | manual and automation runs freeze plans create-only; dispatch and sweep load them |
| `orchestration-backfill-manifests` | `workspace` | `backfill_planning/{backfill_id}.json` | if-absent | - | backfill admission pins the manifest defining range partitions; the reconciler reads the reference |
| `orchestration-automation-rejections` | `workspace` | `automation_rejections/{request_digest}.json` | if-absent | - | automation reserves a stable event identity for each rejected request or legacy backfill |
| `orchestration-task-logs` | `workspace` | `logs/{run_id}/{task_key}/attempt-{attempt}.log` | if-absent | - | only the active attempt's task-token callback stores logs, create-only; log reads page through a run's logs by listing |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/{l0/{delta_id}\|base/{snapshot_id}}/{table}.parquet, state/orchestration/manifests/{revision}.json` | if-absent | - | the flow compactor writes immutable L0, base and manifest objects create-only and lists them for on-demand checks or opt-in periodic repair checks; any controller or API without a remote compactor URL compacts in-process and writes them itself |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | if-absent | if-match | provisioning and exact fenced restore can create a pointer; live publishers must replace an existing pointer by version match |
| `orchestration-bootstrap-reservation` | `workspace` | `state/orchestration/bootstrap-reservation.v1` | if-absent | - | permanent create-only allocation record for operator provisioning and exact restore |
| `orchestration-retained-cuts` | `workspace` | `state/orchestration/recovery-cuts/{sealed-cut}.json` | - | - | an operator uploads a previously exported sealed cut in an independent recovery domain; the compactor only reads it after the request pins its trusted digest |
| `retention-mutation-epoch` | `workspace` | `retention/coordination/mutation-epoch.json` | if-absent | if-match | control-store GC, maintenance root publication and catalog repair claim the workspace retention epoch create-only, then by version match |
| `managed-delta-hold-enrollment` | `workspace` | `retention/managed-delta-holds/v1/enrollment.json` | - | - | a retention epoch claim without a hold set witness checks that the workspace is not enrolled, and every collector reads the record before it deletes; nothing writes it yet |
| `managed-delta-hold-set` | `workspace` | `retention/managed-delta-holds/v1/current.json` | - | - | every collector reads the selected hold set before its first delete; nothing writes it yet |
| `maintenance-retention-pins` | `workspace` | `retention/pins/{pin_id}/{latest\|revisions/{revision}}.json` | if-absent | - | maintenance activation publishes a source pin create-only under the retention epoch; GC lists pins to protect their targets and deletes expired ones; catalog repair lists them to build its protection set |
| `workspace-snapshot-records` | `workspace` | `retention/snapshots/{snapshot_id}.json` | - | - | workspace snapshot records that retention pins can target |
| `workspace-export-records` | `workspace` | `retention/exports/{export_id}.json` | - | - | workspace export records that retention pins can target |
| `catalog-tier1-snapshots` | `workspace` | `snapshots/{domain}/v{version}/{file}.parquet` | if-absent | - | Tier-1 compaction writes snapshot Parquet create-only. Repair checks list snapshots, and full repair retains versioned files and deletes eligible unversioned orphans. The API compacts in-process without a remote compactor URL and under the Unity Catalog facade. |
| `catalog-tier2-state` | `workspace` | `state/executions/snapshot_v{version}_{ulid}.parquet` | if-absent | - | The executions compactor writes Tier-2 Parquet create-only. Repair checks list it for the executions domain. Full repair retains versioned snapshots. A selected snapshot protects the entire state/executions/ prefix. Full repair can delete eligible unversioned orphans while the executions manifest selects no snapshot. |
| `catalog-quarantine` | `workspace` | `quarantine/{domain}/{event_file}` | if-absent | - | the executions compactor copies unknown-version and late events into quarantine create-only |
| `anti-entropy-cursors` | `workspace` | `state/anti_entropy/{domain}/cursor.json` | unconditional | unconditional | anti-entropy, run as a job or automatically by the compactor when idle, overwrites its scan cursor without a precondition |
| `uc-delta-preview-records` | `workspace` | `uc/delta_preview/{table_id}.json` | if-absent | if-match | Unity Catalog Delta preview backfill reports advance a per-table record by version match |
| `governance-projection-files` | `workspace` | `snapshots/metastore/v{sequence}/{file}.parquet` | if-absent | - | the API-side storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, writes projection Parquet create-only |
| `governance-projection-manifests` | `workspace` | `manifests/metastore_projection/{manifest_id}.json` | if-absent | - | the storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, writes each projection manifest create-only |
| `governance-projection-pointer` | `workspace` | `manifests/metastore_projection.pointer.json` | if-absent | if-match | the storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, advances its pointer by version match; managed Delta reads it to resolve governed roots |
| `event-stream-records` | `workspace` | `event-streams/v1/{tables/{table_id}.sha256\|{stream}.sha256\|pins/{pin_id}.json}` | if-absent | - | event-stream ingest records table, stream and pin digests create-only; native Delta stage and commit read the table marker on every deployment to refuse stream-owned tables |
| `usage-records` | `workspace` | `usage/v1/{tables/{table}.sha256\|destination.sha256\|indexes/{table}/{digest}.json}` | if-absent | - | usage ingest records digests and indexes create-only; native Delta stage and commit read the table marker on every deployment to refuse usage-owned tables |
| `iceberg-table-pointers` | `workspace` | `_catalog/iceberg_pointers/{table_uuid}.json` | if-absent | if-match | Iceberg table pointers are created once, advanced by version match and deleted when a table is dropped |
| `iceberg-idempotency-markers` | `workspace` | `_catalog/iceberg_idempotency/{table_uuid}/{hash_prefix}/{key_hash}.json` | if-absent | if-match | Iceberg commits claim an idempotency marker create-only and finalize it by version match |
| `iceberg-transaction-records` | `workspace` | `_catalog/iceberg_transactions/{tx_id}.json` | if-absent | if-match | Iceberg multi-table transactions record their state create-only and advance it by version match |
| `iceberg-commit-receipts` | `workspace` | `events/{date}/iceberg/{pending\|committed}/{commit_key}.json` | if-absent | - | Iceberg commits record pending and committed receipts create-only |
| `iceberg-table-metadata` | `table` | `metadata/{version}-{uuid}.metadata.json` | if-absent | - | Iceberg table creation and registration write the first metadata file create-only, and each removes its own file on rollback; commits create later metadata files create-only |
| `managed-delta-placements` | `workspace` | `delta/placements/{table_id}.json` | if-absent | - | placement markers sit in catalog storage and bind a table to the managed root create-only; native Delta stage and commit read the marker on every deployment |
| `managed-delta-probes` | `managed-delta` | `managed-delta/probes/{operation_id}` | if-absent | - | the managed storage probe writes, reads back and deletes one object under the managed root |
| `managed-delta-table-logs` | `managed-delta` | `tables/{table_id}/_delta_log/{version:020}.json` | if-absent | - | placed tables keep their Delta logs under the managed root; the coordinator writes them through its log storage, and the operator root migration lists them page by page |
| `tier2-sequence-counters` | `workspace` | `sequence/{domain}.sequence.json` | - | - | Tier-2 ingest sequence counters |
| `orchestration-inbox-bundles` | `workspace` | `_inbox/orchestration/{run}/{producer}/{attempt}/{bundle}` | - | - | ADR-041 L0 inbox bundles |
| `orchestration-receipt-segments` | `workspace` | `receipts/orchestration/{run}/{producer}/{receipt}` | - | - | ADR-041 receipt segments |
| `flow-execution-ledger` | `workspace` | `ledger/flow/{domain}/{date}/{event_id}.json` | - | - | legacy scheduler execution events |
| `identity-reference-records` | `workspace` | `retention/identity-references/{reference}.json` | - | - | identity-probe retention references |
| `deprecated-core-paths` | `workspace` | `core/{snapshots/v{version}/...\|commits/...}` | - | - | pre-ADR-003 core/ layout |
| `deprecated-governance-paths` | `workspace` | `governance/{tags\|owners}.parquet` | - | - | pre-ADR-003 governance/ layout, now the search domain |
| `metastore-ledger-events-offline-metastore` | `metastore` | `ledger/metastore/{event_id}.json` | if-absent | - | native Delta writes compile catalog permissions by replaying the metastore ledger, so the API lists and reads it on every deployment; Unity Catalog governance routes and the native managed-root routes append events create-only, and an append whose event never landed is settled with a no-op abort event written create-only at that append's own event key, by the failing writer or, once the slot is idle past its bound, by a later read of the ledger head or by the next writer that collides with its reservation |
| `metastore-ledger-sequences-offline-metastore` | `metastore` | `ledger/metastore-sequences/{sequence:020}.event_id` | if-absent | - | appends create an immutable sequence marker before raising the pending watermark. Settlement can restore reservations that older binaries deleted. Before a latest-watermark marker exists, permission compilation lists reservations to find the watermark. P3a retains the gated API delete grant solely for compatibility while legacy writers that require it can still run or restart. P3d withdraws it only after verifying the drain and preventing all such writers from restarting. Owned writers never delete reservations |
| `metastore-ledger-intents-offline-metastore` | `metastore` | `ledger/metastore-intents/{sequence:020}.json` | if-absent | - | activated governance writers record exact event bytes before reserving a slot; settlement reads the intent by slot to adopt those bytes |
| `metastore-ledger-activation-offline-metastore` | `metastore` | `ledger/metastore-latest/protocol-activation.json` | - | - | the scope's activation record selects the ledger protocol for this deployment; retirement invalidates its attested drain |
| `format-capability-marker-offline-metastore` | `metastore` | `manifests/format-capability-marker.json` | if-absent | - | the ADR-045 activation check reads the scope's format-capability marker on every catalog read and write path; a marker it cannot read fails closed with FORMAT_MARKER_UNREADABLE and is never treated as absent; the compactor reads it before it publishes a snapshot with owned rows |
| `governance-projection-files-offline-metastore` | `metastore` | `snapshots/metastore/v{sequence}/{file}.parquet` | if-absent | - | the API-side storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, writes projection Parquet create-only |
| `governance-projection-manifests-offline-metastore` | `metastore` | `manifests/metastore_projection/{manifest_id}.json` | if-absent | - | the storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, writes each projection manifest create-only |
| `governance-projection-pointer-offline-metastore` | `metastore` | `manifests/metastore_projection.pointer.json` | if-absent | if-match | the storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, advances its pointer by version match; managed Delta reads it to resolve governed roots |
| `bootstrap-watermark` | `workspace` | `ledger/metastore-latest/watermark.json` | if-absent | if-match | bootstrap advances only the monotonic pending and latest watermarks, never the protocol activation record |
| `bootstrap-pending` | `workspace` | `ledger/metastore-latest/pending.json` | if-absent | if-match | bootstrap advances only the monotonic pending and latest watermarks, never the protocol activation record |
| `bootstrap-receipts` | `workspace` | `admin/metastore-bootstrap/initial.json` | if-absent | if-match | offline operation receipts are created once and advance by version match; the API reads them to refuse the grants of an unfinished bootstrap |
| `bootstrap-orphan-receipts` | `workspace` | `admin/metastore-bootstrap/orphan-recovery.json` | if-absent | if-match | offline operation receipts are created once and advance by version match; the API reads them to refuse the grants of an unfinished bootstrap |
| `bootstrap-audit-attempts` | `workspace` | `decision-audit/v1/attempts/{id}.json` | if-absent | - | offline class A write-ahead and outcomes are create-only; only the temporary read-back probe is deleted |
| `bootstrap-audit-outcomes` | `workspace` | `decision-audit/v1/outcomes/{id}.json` | if-absent | - | offline class A write-ahead and outcomes are create-only; only the temporary read-back probe is deleted |
| `bootstrap-audit-probes` | `workspace` | `decision-audit/v1/probes/{id}.json` | if-absent | - | offline class A write-ahead and outcomes are create-only; only the temporary read-back probe is deleted |
| `metastore-bootstrap-watermark` | `metastore` | `ledger/metastore-latest/watermark.json` | if-absent | if-match | bootstrap advances only the monotonic pending and latest watermarks, never the protocol activation record |
| `metastore-bootstrap-pending` | `metastore` | `ledger/metastore-latest/pending.json` | if-absent | if-match | bootstrap advances only the monotonic pending and latest watermarks, never the protocol activation record |
| `metastore-bootstrap-receipts` | `metastore` | `admin/metastore-bootstrap/initial.json` | if-absent | if-match | offline operation receipts are created once and advance by version match; the API reads them to refuse the grants of an unfinished bootstrap |
| `metastore-bootstrap-orphan-receipts` | `metastore` | `admin/metastore-bootstrap/orphan-recovery.json` | if-absent | if-match | offline operation receipts are created once and advance by version match; the API reads them to refuse the grants of an unfinished bootstrap |
| `metastore-bootstrap-audit-attempts` | `metastore` | `decision-audit/v1/attempts/{id}.json` | if-absent | - | offline class A write-ahead and outcomes are create-only; only the temporary read-back probe is deleted |
| `metastore-bootstrap-audit-outcomes` | `metastore` | `decision-audit/v1/outcomes/{id}.json` | if-absent | - | offline class A write-ahead and outcomes are create-only; only the temporary read-back probe is deleted |
| `metastore-bootstrap-audit-probes` | `metastore` | `decision-audit/v1/probes/{id}.json` | if-absent | - | offline class A write-ahead and outcomes are create-only; only the temporary read-back probe is deleted |
| `bootstrap-scope-evidence` | `workspace` | `admin/metastore-bootstrap-scope.json` | - | - | the deployment authority owns the exact current identity and closure evidence; the offline bootstrap role never writes it |
| `metastore-bootstrap-scope-evidence` | `metastore` | `admin/metastore-bootstrap-scope.json` | - | - | the deployment authority owns the exact current identity and closure evidence; the offline bootstrap role never writes it |
| `bootstrap-tenant-principals` | `tenant-identity` | `control/v1/domains/principals/{head,manifests,transactions,checkpoints,segments,indexes}/...` | - | - | named cuts are authenticated using the tenant principal authority reader; bootstrap never writes tenant identity |
| `indexed-head` | `metastore` | `indexed/head` | - | - | before the metastore ledger or its projection is changed, and before a reader settles an unfinished append, the ledger checks whether the metastore has an indexed root and then refuses, because the change would have no effect there; the check must be able to tell a missing key from a denied one, which on S3 also needs s3:ListBucket for this prefix; the off-by-default indexed server, which writes this key, is not part of this contract |

<!-- generated:storage-access-contract:families:end -->

## Access by component

Each table lists the families a component touches. To derive a component's
access, take every row whose gate your deployment enables and allow the listed
operations on keys that start with the row's root followed by its prefix. An
empty prefix covers the whole root.

<!-- generated:storage-access-contract:access:begin -->

### `api` (`arco-api`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `catalog-ledger-events` | `workspace` | `ledger/` | read, create; no write to `ledger/metastore-latest/protocol-activation.json` | always |
| `orchestration-ledger-events` | `workspace` | `ledger/orchestration/` | read, create | always |
| `metastore-ledger-events` | `workspace` | `ledger/metastore/` | read, list | always |
| `metastore-ledger-events` | `workspace` | `ledger/metastore/` | create | `unity-catalog` or `managed-delta` |
| `metastore-ledger-sequences` | `workspace` | `ledger/metastore-sequences/` | read, list | always |
| `metastore-ledger-sequences` | `workspace` | `ledger/metastore-sequences/` | create, delete | `unity-catalog` or `managed-delta` |
| `metastore-ledger-intents` | `workspace` | `ledger/metastore-intents/` | read | always |
| `metastore-ledger-intents` | `workspace` | `ledger/metastore-intents/` | create | `unity-catalog` or `managed-delta` |
| `metastore-ledger-activation` | `workspace` | `ledger/metastore-latest/protocol-activation.json` | read | always |
| `metastore-ledger-watermarks` | `workspace` | `ledger/metastore-latest/` | read | always |
| `metastore-ledger-watermarks` | `workspace` | `ledger/metastore-latest/` | create, overwrite; no write to `ledger/metastore-latest/protocol-activation.json` | `unity-catalog` or `managed-delta` |
| `catalog-domain-locks` | `workspace` | `locks/` | read, create, overwrite | always |
| `orchestration-compaction-lock` | `bucket` | `locks/orchestration.compaction.lock.json` | read, create, overwrite | always |
| `control-plane-root-lock` | `workspace` | `locks/root.lock.json` | read, create, overwrite | always |
| `orchestration-batch-repair-locks` | `workspace` | `locks/transactions/orchestration/` | read, create, overwrite | always |
| `control-plane-commit-receipts` | `workspace` | `commits/` | read, create | always |
| `catalog-idempotency-markers` | `workspace` | `_catalog/idempotency/` | read, create, overwrite | always |
| `catalog-idempotency-markers` | `workspace` | `_catalog/idempotency/` | list | `control-store-operator-endpoints` |
| `control-plane-transactions` | `workspace` | `transactions/` | read, create, overwrite | always |
| `control-state-kernel` | `workspace` | `control/` | read, create, overwrite | `control-v1` or `control-store-operator-endpoints` |
| `format-capability-marker` | `workspace` | `manifests/format-capability-marker.json` | read | always |
| `catalog-allocation-registry` | `allocation-registry` | `admin/catalog-storage-allocation.json` | read | `catalog-enrollment` |
| `catalog-storage-identity` | `workspace` | `manifests/storage-identity.json` | read | `catalog-enrollment` |
| `catalog-bootstrap-record` | `workspace` | `manifests/bootstrap.json` | read, create, overwrite | always |
| `catalog-root-manifest` | `workspace` | `manifests/root.manifest.json` | read, create, overwrite | always |
| `catalog-domain-pointers` | `workspace` | `manifests/` | read, create, overwrite; no write to `manifests/format-capability-marker.json`, `manifests/storage-identity.json` | always |
| `catalog-executions-manifest` | `workspace` | `manifests/executions.manifest.json` | read, create | always |
| `catalog-manifest-snapshots` | `workspace` | `manifests/` | read, create; no write to `manifests/format-capability-marker.json`, `manifests/storage-identity.json` | always |
| `orchestration-deploy-manifests` | `workspace` | `manifests/` | read, create, list; no write to `manifests/format-capability-marker.json`, `manifests/storage-identity.json` | always |
| `orchestration-deploy-idempotency` | `workspace` | `manifests/idempotency/` | read, create | always |
| `orchestration-deploy-manifest-index` | `workspace` | `manifests/_index.json` | read, create, overwrite | always |
| `delta-coordinator-state` | `workspace` | `delta/coordinator/` | read, create, overwrite | always |
| `delta-staging` | `workspace` | `delta/staging/` | read, create | always |
| `delta-owner-batch-staging` | `workspace` | `delta/staging/owner-batches/` | read, create | `event-streams` |
| `delta-idempotency-markers` | `workspace` | `delta/idempotency/` | read, create | always |
| `delta-table-logs` | `table` | `_delta_log/` | read, create, list | always |
| `table-data-files` | `table` | (empty) | read, create | `event-streams` or `usage` |
| `flow-task-outputs` | `workspace` | `outputs/` | read, create | always |
| `orchestration-run-key-reservations` | `workspace` | `run_keys/` | read, create, overwrite | always |
| `orchestration-backfill-idempotency` | `workspace` | `orchestration/backfills/idempotency/` | read, create, overwrite | always |
| `orchestration-accepted-plans` | `workspace` | `accepted_plans/` | read, create | always |
| `orchestration-backfill-manifests` | `workspace` | `backfill_planning/` | read, create | always |
| `orchestration-task-logs` | `workspace` | `logs/` | read, create, list | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | read | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | create | `api-local-orchestration-compaction` |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | read | always |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | overwrite | `api-local-orchestration-compaction` |
| `catalog-tier1-snapshots` | `workspace` | `snapshots/` | read | always |
| `catalog-tier1-snapshots` | `workspace` | `snapshots/` | create | `api-local-tier1-compaction` or `unity-catalog` |
| `uc-delta-preview-records` | `workspace` | `uc/delta_preview/` | read, create, overwrite | `unity-catalog` |
| `governance-projection-files` | `workspace` | `snapshots/metastore/` | read, create | `unity-catalog` or `managed-delta` |
| `governance-projection-manifests` | `workspace` | `manifests/metastore_projection/` | read, create | `unity-catalog` or `managed-delta` |
| `governance-projection-pointer` | `workspace` | `manifests/metastore_projection.pointer.json` | read, create, overwrite | `unity-catalog` or `managed-delta` |
| `event-stream-records` | `workspace` | `event-streams/v1/` | read | always |
| `event-stream-records` | `workspace` | `event-streams/v1/` | create | `event-streams` |
| `usage-records` | `workspace` | `usage/v1/` | read | always |
| `usage-records` | `workspace` | `usage/v1/` | create | `usage` |
| `iceberg-table-pointers` | `workspace` | `_catalog/iceberg_pointers/` | read, create, overwrite, delete | `iceberg` |
| `iceberg-idempotency-markers` | `workspace` | `_catalog/iceberg_idempotency/` | read, create, overwrite | `iceberg` |
| `iceberg-transaction-records` | `workspace` | `_catalog/iceberg_transactions/` | read, create, overwrite | `iceberg` |
| `iceberg-commit-receipts` | `workspace` | `events/` | read, create | `iceberg` |
| `iceberg-table-metadata` | `table` | `metadata/` | read, create, delete | `iceberg` |
| `managed-delta-placements` | `workspace` | `delta/placements/` | read | always |
| `managed-delta-placements` | `workspace` | `delta/placements/` | create | `managed-delta` |
| `managed-delta-probes` | `managed-delta` | `managed-delta/probes/` | read, create, delete | `managed-delta` |
| `managed-delta-table-logs` | `managed-delta` | `tables/` | read, create, list | `managed-delta` |
| `bootstrap-receipts` | `workspace` | `admin/metastore-bootstrap/initial.json` | read | always |
| `bootstrap-orphan-receipts` | `workspace` | `admin/metastore-bootstrap/orphan-recovery.json` | read | always |
| `indexed-head` | `metastore` | `indexed/head` | read | always |

### `metastore-bootstrap` (`arco-api bootstrap-metastore`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `metastore-ledger-events` | `workspace` | `ledger/metastore/` | read, create, list | always |
| `metastore-ledger-sequences` | `workspace` | `ledger/metastore-sequences/` | read, create, list | always |
| `metastore-ledger-intents` | `workspace` | `ledger/metastore-intents/` | read, create | always |
| `metastore-ledger-activation` | `workspace` | `ledger/metastore-latest/protocol-activation.json` | read | always |
| `format-capability-marker` | `workspace` | `manifests/format-capability-marker.json` | read, create | always |
| `governance-projection-files` | `workspace` | `snapshots/metastore/` | read, create | always |
| `governance-projection-manifests` | `workspace` | `manifests/metastore_projection/` | read, create | always |
| `governance-projection-pointer` | `workspace` | `manifests/metastore_projection.pointer.json` | read, create, overwrite | always |
| `metastore-ledger-events-offline-metastore` | `metastore` | `ledger/metastore/` | read, create, list | always |
| `metastore-ledger-sequences-offline-metastore` | `metastore` | `ledger/metastore-sequences/` | read, create, list | always |
| `metastore-ledger-intents-offline-metastore` | `metastore` | `ledger/metastore-intents/` | read, create | always |
| `metastore-ledger-activation-offline-metastore` | `metastore` | `ledger/metastore-latest/protocol-activation.json` | read | always |
| `format-capability-marker-offline-metastore` | `metastore` | `manifests/format-capability-marker.json` | read, create | always |
| `governance-projection-files-offline-metastore` | `metastore` | `snapshots/metastore/` | read, create | always |
| `governance-projection-manifests-offline-metastore` | `metastore` | `manifests/metastore_projection/` | read, create | always |
| `governance-projection-pointer-offline-metastore` | `metastore` | `manifests/metastore_projection.pointer.json` | read, create, overwrite | always |
| `bootstrap-watermark` | `workspace` | `ledger/metastore-latest/watermark.json` | read, create, overwrite | always |
| `bootstrap-pending` | `workspace` | `ledger/metastore-latest/pending.json` | read, create, overwrite | always |
| `bootstrap-receipts` | `workspace` | `admin/metastore-bootstrap/initial.json` | read, create, overwrite | always |
| `bootstrap-orphan-receipts` | `workspace` | `admin/metastore-bootstrap/orphan-recovery.json` | read, create, overwrite | always |
| `bootstrap-audit-attempts` | `workspace` | `decision-audit/v1/attempts/` | read, create | always |
| `bootstrap-audit-outcomes` | `workspace` | `decision-audit/v1/outcomes/` | read, create | always |
| `bootstrap-audit-probes` | `workspace` | `decision-audit/v1/probes/` | read, create, delete | always |
| `metastore-bootstrap-watermark` | `metastore` | `ledger/metastore-latest/watermark.json` | read, create, overwrite | always |
| `metastore-bootstrap-pending` | `metastore` | `ledger/metastore-latest/pending.json` | read, create, overwrite | always |
| `metastore-bootstrap-receipts` | `metastore` | `admin/metastore-bootstrap/initial.json` | read, create, overwrite | always |
| `metastore-bootstrap-orphan-receipts` | `metastore` | `admin/metastore-bootstrap/orphan-recovery.json` | read, create, overwrite | always |
| `metastore-bootstrap-audit-attempts` | `metastore` | `decision-audit/v1/attempts/` | read, create | always |
| `metastore-bootstrap-audit-outcomes` | `metastore` | `decision-audit/v1/outcomes/` | read, create | always |
| `metastore-bootstrap-audit-probes` | `metastore` | `decision-audit/v1/probes/` | read, create, delete | always |
| `bootstrap-scope-evidence` | `workspace` | `admin/metastore-bootstrap-scope.json` | read | always |
| `metastore-bootstrap-scope-evidence` | `metastore` | `admin/metastore-bootstrap-scope.json` | read | always |
| `bootstrap-tenant-principals` | `tenant-identity` | `control/v1/domains/principals/` | read | always |
| `indexed-head` | `metastore` | `indexed/head` | read | always |

### `catalog-provisioner` (`arco-api provision-catalog / advance-catalog-authorization`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `catalog-domain-locks` | `workspace` | `locks/` | read, create, overwrite | always |
| `catalog-allocation-registry` | `allocation-registry` | `admin/catalog-storage-allocation.json` | read, create, overwrite | always |
| `catalog-storage-identity` | `workspace` | `manifests/storage-identity.json` | read, create | always |
| `catalog-bootstrap-record` | `workspace` | `manifests/bootstrap.json` | read, create, overwrite | always |
| `catalog-root-manifest` | `workspace` | `manifests/root.manifest.json` | read, create, overwrite | always |
| `catalog-domain-pointers` | `workspace` | `manifests/` | read, create, overwrite; no write to `manifests/format-capability-marker.json`, `manifests/storage-identity.json` | always |
| `catalog-executions-manifest` | `workspace` | `manifests/executions.manifest.json` | read, create | always |
| `catalog-manifest-snapshots` | `workspace` | `manifests/` | read, create; no write to `manifests/format-capability-marker.json`, `manifests/storage-identity.json` | always |

### `control-store-worker` (`arco_control_store_worker`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `retention-gc-lock` | `workspace` | `locks/workspace-retention-gc.lock.json` | read, create, overwrite | always |
| `control-store-worker-job-records` | `workspace` | `locks/control-store-worker/` | read, create, overwrite, delete | always |
| `workspace-restore-journal` | `workspace` | `transactions/restores/` | read, list | always |
| `control-state-kernel` | `workspace` | `control/` | read, create, overwrite, delete, list | always |
| `retention-mutation-epoch` | `workspace` | `retention/coordination/mutation-epoch.json` | read, create, overwrite | always |
| `managed-delta-hold-enrollment` | `workspace` | `retention/managed-delta-holds/v1/enrollment.json` | read | always |
| `managed-delta-hold-set` | `workspace` | `retention/managed-delta-holds/v1/current.json` | read | always |
| `maintenance-retention-pins` | `workspace` | `retention/pins/` | read, create, delete, list | always |
| `workspace-snapshot-records` | `workspace` | `retention/snapshots/` | read | always |
| `workspace-export-records` | `workspace` | `retention/exports/` | read | always |

### `compactor` (`arco-compactor serve`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `catalog-ledger-events` | `workspace` | `ledger/` | read, list | always |
| `catalog-domain-locks` | `workspace` | `locks/` | read, create, overwrite | always |
| `retention-gc-lock` | `workspace` | `locks/workspace-retention-gc.lock.json` | read, create, overwrite | `catalog-repair` |
| `format-capability-marker` | `workspace` | `manifests/format-capability-marker.json` | read | always |
| `catalog-root-manifest` | `workspace` | `manifests/root.manifest.json` | read | always |
| `catalog-domain-pointers` | `workspace` | `manifests/` | read, create, overwrite; no write to `manifests/format-capability-marker.json`, `manifests/storage-identity.json` | always |
| `catalog-executions-manifest` | `workspace` | `manifests/executions.manifest.json` | read, overwrite | always |
| `catalog-manifest-snapshots` | `workspace` | `manifests/` | read, create; no write to `manifests/format-capability-marker.json`, `manifests/storage-identity.json` | always |
| `retention-mutation-epoch` | `workspace` | `retention/coordination/mutation-epoch.json` | read, create, overwrite | `catalog-repair` |
| `managed-delta-hold-enrollment` | `workspace` | `retention/managed-delta-holds/v1/enrollment.json` | read | `catalog-repair` |
| `managed-delta-hold-set` | `workspace` | `retention/managed-delta-holds/v1/current.json` | read | `catalog-repair` |
| `maintenance-retention-pins` | `workspace` | `retention/pins/` | read, list | `catalog-repair` |
| `workspace-snapshot-records` | `workspace` | `retention/snapshots/` | read | `catalog-repair` |
| `workspace-export-records` | `workspace` | `retention/exports/` | read | `catalog-repair` |
| `catalog-tier1-snapshots` | `workspace` | `snapshots/` | read, create, list | always |
| `catalog-tier1-snapshots` | `workspace` | `snapshots/` | delete | `catalog-repair` |
| `catalog-tier2-state` | `workspace` | `state/executions/` | read, create, list | always |
| `catalog-tier2-state` | `workspace` | `state/executions/` | delete | `catalog-repair` |
| `catalog-quarantine` | `workspace` | `quarantine/` | create | always |
| `anti-entropy-cursors` | `workspace` | `state/anti_entropy/` | read, create, overwrite | always |

### `anti-entropy` (`arco-compactor anti-entropy`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `catalog-ledger-events` | `workspace` | `ledger/` | list | always |
| `catalog-root-manifest` | `workspace` | `manifests/root.manifest.json` | read | always |
| `catalog-domain-pointers` | `workspace` | `manifests/` | read | always |
| `catalog-executions-manifest` | `workspace` | `manifests/executions.manifest.json` | read | always |
| `catalog-manifest-snapshots` | `workspace` | `manifests/` | read | always |
| `anti-entropy-cursors` | `workspace` | `state/anti_entropy/` | read, create, overwrite | always |

### `flow-compactor` (`arco_flow_compactor`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `orchestration-ledger-events` | `workspace` | `ledger/orchestration/` | read, create | always |
| `orchestration-compaction-lock` | `bucket` | `locks/orchestration.compaction.lock.json` | read | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | read, create, list | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | delete | `orchestration-repair` |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | read, create, overwrite | always |
| `orchestration-bootstrap-reservation` | `workspace` | `state/orchestration/bootstrap-reservation.v1` | read, create | always |
| `orchestration-retained-cuts` | `workspace` | `state/orchestration/recovery-cuts/` | read | always |

### `flow-dispatcher` (`arco_flow_dispatcher`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `orchestration-ledger-events` | `workspace` | `ledger/orchestration/` | read, create | always |
| `orchestration-compaction-lock` | `bucket` | `locks/orchestration.compaction.lock.json` | read, create, overwrite | always |
| `orchestration-deploy-manifests` | `workspace` | `manifests/` | read | always |
| `orchestration-accepted-plans` | `workspace` | `accepted_plans/` | read | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | read | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | create | `flow-local-compaction` |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | read | always |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | overwrite | `flow-local-compaction` |

### `flow-sweeper` (`arco_flow_sweeper`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `orchestration-ledger-events` | `workspace` | `ledger/orchestration/` | read, create | always |
| `orchestration-compaction-lock` | `bucket` | `locks/orchestration.compaction.lock.json` | read, create, overwrite | always |
| `orchestration-deploy-manifests` | `workspace` | `manifests/` | read | always |
| `flow-task-outputs` | `workspace` | `outputs/` | read | always |
| `orchestration-accepted-plans` | `workspace` | `accepted_plans/` | read | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | read | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | create | `flow-local-compaction` |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | read | always |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | overwrite | `flow-local-compaction` |

### `flow-automation-reconciler` (`arco_flow_automation_reconciler`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `orchestration-ledger-events` | `workspace` | `ledger/orchestration/` | read, create | always |
| `orchestration-compaction-lock` | `bucket` | `locks/orchestration.compaction.lock.json` | read, create, overwrite | always |
| `orchestration-deploy-manifests` | `workspace` | `manifests/` | read | always |
| `orchestration-deploy-manifest-index` | `workspace` | `manifests/_index.json` | read | always |
| `orchestration-accepted-plans` | `workspace` | `accepted_plans/` | read, create | always |
| `orchestration-backfill-manifests` | `workspace` | `backfill_planning/` | read | always |
| `orchestration-automation-rejections` | `workspace` | `automation_rejections/` | read, create | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | read | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | create | `flow-local-compaction` |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | read | always |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | overwrite | `flow-local-compaction` |

### `flow-timer-ingest` (`arco_flow_timer_ingest`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `orchestration-ledger-events` | `workspace` | `ledger/orchestration/` | read, create | always |
| `orchestration-compaction-lock` | `bucket` | `locks/orchestration.compaction.lock.json` | read, create, overwrite | always |
| `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | read, create | `flow-local-compaction` |
| `orchestration-manifest-pointer` | `workspace` | `state/orchestration/manifest.pointer.json` | read, overwrite | `flow-local-compaction` |

### `flow-worker` (`arco_flow_worker`)

| Family | Root | Prefix | Operations | Enabled when |
|---|---|---|---|---|
| `flow-worker-smoke-data` | `workspace` | `warehouse/pipeline_smoke/` | create | always |

<!-- generated:storage-access-contract:access:end -->

## Listing

Listing is needed only by these components, on these families.

<!-- generated:storage-access-contract:listing:begin -->

| Component | Family | Root | Prefix | Enabled when |
|---|---|---|---|---|
| `api` | `metastore-ledger-events` | `workspace` | `ledger/metastore/` | always |
| `api` | `metastore-ledger-sequences` | `workspace` | `ledger/metastore-sequences/` | always |
| `api` | `catalog-idempotency-markers` | `workspace` | `_catalog/idempotency/` | `control-store-operator-endpoints` |
| `api` | `orchestration-deploy-manifests` | `workspace` | `manifests/` | always |
| `api` | `delta-table-logs` | `table` | `_delta_log/` | always |
| `api` | `orchestration-task-logs` | `workspace` | `logs/` | always |
| `api` | `managed-delta-table-logs` | `managed-delta` | `tables/` | `managed-delta` |
| `metastore-bootstrap` | `metastore-ledger-events` | `workspace` | `ledger/metastore/` | always |
| `metastore-bootstrap` | `metastore-ledger-sequences` | `workspace` | `ledger/metastore-sequences/` | always |
| `metastore-bootstrap` | `metastore-ledger-events-offline-metastore` | `metastore` | `ledger/metastore/` | always |
| `metastore-bootstrap` | `metastore-ledger-sequences-offline-metastore` | `metastore` | `ledger/metastore-sequences/` | always |
| `control-store-worker` | `workspace-restore-journal` | `workspace` | `transactions/restores/` | always |
| `control-store-worker` | `control-state-kernel` | `workspace` | `control/` | always |
| `control-store-worker` | `maintenance-retention-pins` | `workspace` | `retention/pins/` | always |
| `compactor` | `catalog-ledger-events` | `workspace` | `ledger/` | always |
| `compactor` | `maintenance-retention-pins` | `workspace` | `retention/pins/` | `catalog-repair` |
| `compactor` | `catalog-tier1-snapshots` | `workspace` | `snapshots/` | always |
| `compactor` | `catalog-tier2-state` | `workspace` | `state/executions/` | always |
| `anti-entropy` | `catalog-ledger-events` | `workspace` | `ledger/` | always |
| `flow-compactor` | `orchestration-state-artifacts` | `workspace` | `state/orchestration/` | always |

<!-- generated:storage-access-contract:listing:end -->

- The API lists `manifests/` when it lists deploy manifests and when it falls
  back from a missing latest-manifest index; the listing returns every key
  under `manifests/`, not only deploy manifests.
- The flow sweeper lists nothing. It tells an idle workspace from a lagging
  one by reading the bucket-root `orchestration-compaction-lock` record by
  exact key, so it needs read access to that object and no list permission.
  If the read fails, including a provider that answers 403 for a missing key,
  the sweep does not fail: the sweeper keeps its compaction-lag guard, which
  stops it from re-driving stuck tasks in an idle workspace.
- The compactor lists by default: its automatic anti-entropy pass covers the
  `lineage` and `executions` ledgers, not `catalog`, and runs when it is idle
  (`ARCO_ANTI_ENTROPY_MAX_OBJECTS_PER_RUN=0` turns it off), and its
  repair automation runs in `dry_run` mode unless
  `ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=disabled`. The flow compactor's repair
  automation defaults to `disabled`; an explicit `dry_run` or `enforce` mode
  lists `state/orchestration/` periodically. Both compactors also
  list when a caller of their internal reconcile endpoint asks for a check.
- The native Delta routes compile catalog permissions by replaying the
  metastore ledger, so the API lists `ledger/metastore/` and, before the first
  latest-watermark marker exists, `ledger/metastore-sequences/`, even when the
  Unity Catalog facade is off. A failed listing denies the Delta write.

## Shared prefixes

Within a root, a component's access to a key is governed by the family with the
longest prefix the key starts with among the families that component touches.
Families that tie on a prefix for some component are declared here, because a
grant scoped to their shared prefix also covers the other families' keys.

<!-- generated:storage-access-contract:shared-prefixes:begin -->

| Group | Root | Prefix | Families | Why |
|---|---|---|---|---|
| `workspace-manifests` | `workspace` | `manifests/` | `catalog-domain-pointers`, `catalog-manifest-snapshots`, `orchestration-deploy-manifests` | catalog domain pointers, immutable domain manifest snapshots and orchestration deploy manifests sit directly under manifests/ and differ only in their file names, so a grant scoped to the prefix gives every writer of one of them the same operations on the others |

<!-- generated:storage-access-contract:shared-prefixes:end -->

## Families with no deployed writer

These families exist in the code, but no deployed component writes them. They
need no write access. The test fails when production code starts to use their
builders outside the files that own the unreached writer.

<!-- generated:storage-access-contract:unreached:begin -->

| Family | Root | Prefix | Why no deployed component writes it |
|---|---|---|---|
| `metastore-ledger-activation` | `workspace` | `ledger/metastore-latest/protocol-activation.json` | only offline cutover tooling activates or retires a drained deployment |
| `workspace-restore-journal` | `workspace` | `transactions/restores/` | workspace restore has no caller in the deployed binaries |
| `workspace-snapshot-records` | `workspace` | `retention/snapshots/` | the workspace snapshot service has no caller in the deployed binaries; retention only reads the records a pin targets |
| `workspace-export-records` | `workspace` | `retention/exports/` | the workspace export service has no caller in the deployed binaries; retention only reads the records a pin targets |
| `tier2-sequence-counters` | `workspace` | `sequence/` | EventWriter, the only writer, is constructed only by tests |
| `orchestration-inbox-bundles` | `workspace` | `_inbox/orchestration/` | the ADR-041 event log that writes inbox bundles has no production caller |
| `orchestration-receipt-segments` | `workspace` | `receipts/orchestration/` | the ADR-041 event log that writes receipt segments has no production caller |
| `flow-execution-ledger` | `workspace` | `ledger/flow/` | written only by the arco-flow outbox LedgerWriter, which no deployed binary constructs |
| `identity-reference-records` | `workspace` | `retention/identity-references/` | identity references belong to the tenant identity root, which no deployed binary constructs |
| `deprecated-core-paths` | `workspace` | `core/` | deprecated ScopedStorage path helpers that no code calls |
| `deprecated-governance-paths` | `workspace` | `governance/` | deprecated ScopedStorage path helpers that no code calls |

<!-- generated:storage-access-contract:unreached:end -->

## Protected keys

A protected key sits under a prefix that some runtime component may write, yet
no runtime component may create, overwrite or delete it: only the named
offline tooling writes it. Every grant whose prefix covers a protected key says
so in its Operations cell ("no write to ..."), and the contract test fails when
a grant that can write under such a prefix does not exclude the key.

<!-- generated:storage-access-contract:write-exclusions:begin -->

| Key | Root | Denied operations | Excluded from these grants | Only writer | Why |
|---|---|---|---|---|---|
| `manifests/storage-identity.json` | `workspace` | create, overwrite, delete | `catalog-provisioner` (`catalog-domain-pointers`), `api` (`catalog-domain-pointers`), `compactor` (`catalog-domain-pointers`), `catalog-provisioner` (`catalog-manifest-snapshots`), `api` (`catalog-manifest-snapshots`), `compactor` (`catalog-manifest-snapshots`), `api` (`orchestration-deploy-manifests`) | the offline catalog provisioner | runtime must not recreate a lost storage identity or change the allocation it serves |
| `manifests/format-capability-marker.json` | `workspace` | create, overwrite, delete | `catalog-provisioner` (`catalog-domain-pointers`), `api` (`catalog-domain-pointers`), `compactor` (`catalog-domain-pointers`), `catalog-provisioner` (`catalog-manifest-snapshots`), `api` (`catalog-manifest-snapshots`), `compactor` (`catalog-manifest-snapshots`), `api` (`orchestration-deploy-manifests`) | the offline bootstrap and cutover tooling | the ADR-045 format-capability marker decides which formats every binary may write in the scope; a runtime component that could replace or delete it could switch formats without the drain attestation |
| `manifests/format-capability-marker.json` | `metastore` | create, overwrite, delete | `catalog-provisioner` (`catalog-domain-pointers`), `api` (`catalog-domain-pointers`), `compactor` (`catalog-domain-pointers`), `catalog-provisioner` (`catalog-manifest-snapshots`), `api` (`catalog-manifest-snapshots`), `compactor` (`catalog-manifest-snapshots`), `api` (`orchestration-deploy-manifests`) | the offline bootstrap operator | the dedicated recovery command can create the exact marker once; no runtime component may write it |
| `ledger/metastore-latest/protocol-activation.json` | `workspace` | create, overwrite, delete | `api` (`catalog-ledger-events`), `api` (`metastore-ledger-watermarks`) | the offline cutover tooling | only a drain attested for this deployment may switch the scope to slot ownership |

<!-- generated:storage-access-contract:write-exclusions:end -->

Express each exclusion as a write deny on the exact key in your object store's
access policy: deny the create, overwrite and delete permissions of the
runtime components' identities on that one object key, or give their write
grants a condition on the object name that leaves the key out. Read access
stays as granted, because runtime components read the key on every catalog
request.

If your provider cannot deny a single key under a granted prefix, the runtime
components keep write access to it, and that is a residual risk. Arco limits
it in code: no released binary contains a code path that writes a protected
key (the format-capability marker writer is compiled only with a feature that
neither the binary packages' normal builds nor the release image select,
which a test checks), so only a compromised component could use that access.

## Deriving least-privilege access

1. Give each component its own identity.
2. For each component, collect its rows from
   [Access by component](#access-by-component), keeping gated rows only for the
   gates your deployment enables.
3. Turn each row into a grant on keys that start with the root template
   followed by the prefix. For the workspace and table roots, the grant covers
   the tenants and workspaces the component serves. Leave out the write
   operations on every key in [Protected keys](#protected-keys).
4. Allow listing only for the rows in [Listing](#listing), restricted to the
   prefix where your provider supports that.
5. Add read access to every root and prefix the component uses, because read
   coverage is non-normative.
6. Exercise every enabled feature against your provider before you rely on the
   grants, as described in [Limits](#limits).

## Permission concepts (non-normative)

This table maps the contract's operations to the permission families of common
providers. It names permissions only: it is not a policy, and nothing on this
page claims that a particular provider configuration was verified.

| Operation | Amazon S3 | Google Cloud Storage | Azure Blob Storage |
|---|---|---|---|
| read | `s3:GetObject` (GET and HEAD) | `storage.objects.get` | Storage Blob Data Reader (blob read) |
| create, `if-absent` | `s3:PutObject` with `If-None-Match: *` | `storage.objects.create` with `ifGenerationMatch=0` | Storage Blob Data Contributor (blob write) with `If-None-Match: *` |
| overwrite, `if-match` | `s3:PutObject` with `If-Match` on the ETag | `storage.objects.create` and `storage.objects.delete`, with `ifGenerationMatch` | Storage Blob Data Contributor (blob write) with `If-Match` on the ETag |
| overwrite, `unconditional` | `s3:PutObject` | `storage.objects.create` and `storage.objects.delete` | Storage Blob Data Contributor (blob write) |
| delete | `s3:DeleteObject` | `storage.objects.delete` | Storage Blob Data Contributor (blob delete) |
| list | `s3:ListBucket` with an `s3:prefix` condition | `storage.objects.list` | Storage Blob Data Reader (list blobs) |
| narrowing to a prefix | resource ARNs on key prefixes; `s3:prefix` for listing | IAM conditions on `resource.name` | ABAC conditions on the blob path, and on the list prefix for listing |

Provider notes:

- **Amazon S3**: without `s3:ListBucket`, a GET or HEAD of a missing key
  returns 403 instead of 404. Arco probes for absent keys in many protocols
  (bootstrap checks, retention epochs, Delta log recovery), and a 403 there is
  an error, not an absent object, so a component that reads a family usually
  needs `s3:ListBucket` on that prefix as well.
- **Google Cloud Storage**: replacing an existing object needs
  `storage.objects.delete` as well as `storage.objects.create`, so a
  create-only role cannot perform `overwrite`. Listing permission is checked on
  the bucket; verify how your conditions on `resource.name` apply to listing.
- **Azure Blob Storage**: the conditional writes are `If-None-Match: *` and
  `If-Match` on blob writes. Verify that your ABAC conditions cover both the
  blob path of reads and writes and the prefix of list requests.
- **Managed Delta** roots are opened through the S3 adapter, so they need an
  S3-compatible endpoint whatever provider holds the catalog bucket.

## Limits

- **Code-derived, not exhaustive.** The registry is maintained from the code
  by hand and checked against it: every family names the code that builds its
  keys and performs its writes and listings, and the test checks that each
  anchor sits inside the named function. A call site that writes, deletes or
  lists a family the registry does not know is not detected. That is a known
  limitation until a call-site tripwire exists.
- **Anchors prove code, not reachability.** They show that the named code
  exists; the component that reaches it was assigned by reading the call paths.
- **Two endpoints cannot publish under these grants.** When the flow compactor's
  `/internal/refresh-fold-capability` or `/internal/refresh-verified-output` has
  to publish a marker, it tries to acquire `orchestration-compaction-lock`, which
  `flow-compactor` may only read. It then answers 500 and writes nothing. No
  other component takes over, so do not rely on them. An answer of 204 does not
  show that the endpoint can publish: both return it when the marker is already
  selected, and the first also when its setting is off. The next publication through a ready compactor selects
  `lease_expiry.v1`: see "Lease expiry rollout" in
  `docs/runbooks/split-services-cutover.md`. Until an API run submission
  publishes `dependency_release.verified_output.v1`, automation runs in the
  workspace keep the legacy dependency-release rule.
- **Reads are non-normative**, as described in [Operations](#operations).
- **Verify conditional permissions on the target provider.** Prefix, path and
  list-prefix conditions behave differently across providers. A condition
  template that matches nothing denies access, and one that matches too much
  grants it, so test every enabled feature against your provider before you
  rely on a template.
- **Components only.** Engines and clients that receive vended credentials are
  not components; their access is governed by the credential that vends it.
- **Not covered yet.** The metastore root (`tenant={tenant}/metastore={metastore}/`)
  and the tenant identity root (`tenant={tenant}/identity/`) have no production
  caller, and operator command-line tools are out of scope.
  The opt-in worker-pull pilot (`ARCO_FLOW_WORKER_PULL_PILOT_PATH` on the API)
  is not modeled either: with it the API writes orchestration state artifacts,
  the orchestration manifest pointer and native Delta data files itself, and its
  optional storage prefix shifts every root. Grant a pilot deployment its access
  separately until the pilot has a gate here.

## Maintaining the contract

When code adds, moves or changes access to an object family, update the
registry in `tools/xtask/tests/storage_access_contract.rs`, then regenerate the
fixture and the tables on this page:

```bash
ARCO_BLESS_STORAGE_ACCESS_CONTRACT=1 cargo test -p xtask --test storage_access_contract
cargo test -p xtask --test storage_access_contract
```

Review the fixture diff: it is the change a deployer's grants must follow.
