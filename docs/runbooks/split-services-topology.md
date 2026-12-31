# Split Services Topology

This runbook documents one split-services deployment. Operators may
choose another process and hosting layout while preserving the same catalog
API, compactor write ownership, dispatch contract, and callback validation.

## Services

### `arco-api`

Responsibility:
- Public API surface (`/api/v1/*`, `/iceberg/*`, UC facade when enabled)
- Task callback validation (`/api/v1/tasks/{task_id}/started|heartbeat|completed`)
- Worker protocol OpenAPI schemas from `arco-worker-contract`
- Sync compaction RPC clients (catalog and orchestration)

Required env:
- `ARCO_ENVIRONMENT`
- `ARCO_API_PUBLIC`
- `ARCO_DEBUG`
- `ARCO_STORAGE_BUCKET`
- Optional `ARCO_COMPACTOR_URL` (remote Tier1 compactor; when absent the API
  uses local Tier1 compaction, including Iceberg CRUD)
- `ARCO_ORCH_COMPACTOR_URL`
- User JWT auth config: `ARCO_JWT_*`
- Task callback token config: `ARCO_TASK_TOKEN_SECRET`, `ARCO_TASK_TOKEN_ISSUER`, `ARCO_TASK_TOKEN_AUDIENCE`, `ARCO_TASK_TOKEN_TTL_SECS`
- Optional `ARCO_ORCH_TERMINAL_RUN_RETENTION_DAYS` (default `90`; `0` disables): retention window for terminal orchestration runs in the folded projection. Applies to any process that performs orchestration compaction; set it consistently here and on `arco_flow_compactor`.

Health:
- `GET /health`
- `GET /ready`

### `arco-compactor`

Responsibility:
- Tier-1 catalog domain compaction ownership
- Sync compact endpoint for API write path

Required env (service mode):
- `ARCO_TENANT_ID`
- `ARCO_WORKSPACE_ID`
- `ARCO_STORAGE_BUCKET`
- `ARCO_COMPACTOR_PORT` (default `8081`)
- Optional internal OIDC for `/internal/reconcile`: `ARCO_INTERNAL_AUTH_ISSUER`, `ARCO_INTERNAL_AUTH_AUDIENCE`, `ARCO_INTERNAL_AUTH_ALLOWED_SUBS` and/or `ARCO_INTERNAL_AUTH_ALLOWED_EMAILS`, `ARCO_INTERNAL_AUTH_ENFORCE`

HTTP:
- `GET /health`
- `GET /ready`
- `POST /compact`
- `POST /internal/sync-compact`
- `POST /internal/reconcile`

### `arco_flow_compactor`

Responsibility:
- Orchestration projection compaction ownership

Required env:
- `ARCO_TENANT_ID`
- `ARCO_WORKSPACE_ID`
- `ARCO_STORAGE_BUCKET`
- Optional `ARCO_ORCH_DELTA_TOMBSTONES` (default off): enables L0 delta tombstone emission and, with it, orchestration retention. See "Delta tombstone rollout" below — this flag must not be turned on until every process that compacts the workspace understands tombstones, and turning it on does not repair pre-existing history.
- Optional `ARCO_ORCH_TERMINAL_RUN_RETENTION_DAYS` (default `90`; `0` disables): terminal runs (succeeded/failed/cancelled) older than this many days are expired from the orchestration projection via delta tombstones during compaction. Set it consistently on every process that performs orchestration compaction (this service and `arco-api`). Retention only runs when `ARCO_ORCH_DELTA_TOMBSTONES` is enabled, because an expiry that cannot be recorded as a tombstone would resurrect from the delta chain on the next load.
- Required internal OIDC for `/compact`, `/export`, `/restore`, `/legacy/salvage-rebuild`, and `/internal/reconcile`: `ARCO_INTERNAL_AUTH_ISSUER`, `ARCO_INTERNAL_AUTH_AUDIENCE`, `ARCO_INTERNAL_AUTH_ALLOWED_SUBS` and/or `ARCO_INTERNAL_AUTH_ALLOWED_EMAILS`, `ARCO_INTERNAL_AUTH_ENFORCE`

HTTP:
- `GET /health`
- `POST /compact`
- `POST /export`
- `POST /restore`
- `POST /legacy/salvage-rebuild`
- `POST /internal/reconcile`

### `arco_flow_dispatcher`

Responsibility:
- Reads orchestration dispatch outbox
- Emits canonical camelCase `WorkerDispatchEnvelope` with opaque `taskId` and semantic `taskKey`
- Enqueues work through Cloud Tasks by default or an operator HTTP ingress

Required env:
- `ARCO_TENANT_ID`
- `ARCO_WORKSPACE_ID`
- `ARCO_STORAGE_BUCKET`
- `ARCO_FLOW_DISPATCH_TARGET_URL` (worker dispatch endpoint)
- `ARCO_FLOW_CALLBACK_BASE_URL` (API base URL workers call back into)
- `ARCO_FLOW_TASK_TOKEN_SECRET`
- `ARCO_FLOW_TASK_TOKEN_ISSUER`
- `ARCO_FLOW_TASK_TOKEN_AUDIENCE`
- `ARCO_FLOW_TASK_TOKEN_TTL_SECS`
- `ARCO_FLOW_TASK_TIMEOUT_SECS` (default `1800`; token TTL must be >= timeout + 300s callback grace)
- Cloud Tasks mode: `ARCO_GCP_PROJECT_ID`, `ARCO_GCP_LOCATION`, and optional
  `ARCO_FLOW_QUEUE` (default `arco-flow-dispatch`)
- HTTP mode: `ARCO_FLOW_WORKER_TRANSPORT=http`, `ARCO_FLOW_HTTP_INGRESS_URL`,
  `ARCO_FLOW_HTTP_INGRESS_TOKEN` (no GCP settings; scheduled timers unsupported)

HTTP:
- `GET /health`
- `POST /run`

### `arco_flow_sweeper`

Responsibility:
- Anti-entropy redispatch for stuck orchestration tasks
- Uses same worker envelope contract as dispatcher

Required env:
- `ARCO_TENANT_ID`
- `ARCO_WORKSPACE_ID`
- `ARCO_STORAGE_BUCKET`
- `ARCO_FLOW_DISPATCH_TARGET_URL`
- `ARCO_FLOW_CALLBACK_BASE_URL`
- `ARCO_FLOW_TASK_TOKEN_SECRET`
- `ARCO_FLOW_TASK_TOKEN_ISSUER`
- `ARCO_FLOW_TASK_TOKEN_AUDIENCE`
- `ARCO_FLOW_TASK_TOKEN_TTL_SECS`
- `ARCO_FLOW_TASK_TIMEOUT_SECS` (default `1800`; token TTL must be >= timeout + 300s callback grace)
- Cloud Tasks mode: `ARCO_GCP_PROJECT_ID`, `ARCO_GCP_LOCATION`, and optional
  `ARCO_FLOW_QUEUE` (default `arco-flow-dispatch`)
- HTTP mode: `ARCO_FLOW_WORKER_TRANSPORT=http`, `ARCO_FLOW_HTTP_INGRESS_URL`,
  `ARCO_FLOW_HTTP_INGRESS_TOKEN` (no GCP settings)

HTTP:
- `GET /health`
- `POST /run`

Storage access:
- Reads `state/orchestration/`, `manifests/` and `accepted_plans/` under the
  workspace root and creates orchestration events under
  `ledger/orchestration/`. Without `ARCO_FLOW_COMPACTOR_URL` it also writes
  `state/orchestration/` itself.
- Reads, acquires and releases the orchestration compaction lock record,
  `locks/orchestration.compaction.lock.json`. The record sits at the root of
  the storage bucket, outside every tenant and workspace prefix, and every
  workspace in the bucket shares it.
- Reads metadata and byte ranges under the workspace’s `outputs/` prefix to
  verify pending task uploads. An unavailable owner read leaves the claim
  pending for the next activation. A successful `/run` returns HTTP 200 and
  counts these deferrals in `publication_verification_unavailable`. A failure
  to append or compact a verdict still fails the sweep.
- Never lists. To tell an idle workspace from a lagging one, the sweeper reads
  the lock record by exact key. The projection is current when the record's
  entry for this workspace is a confirmed publish at the `epoch` of its visible
  manifest pointer, or when the lock is free, its `sequenceNumber` equals that
  epoch and no open entry contradicts it. An unconditional lease expiry needs
  the second case. The entry counts only while none of the workspace's tasks is
  RUNNING or checked lease expiry is enabled. It then allows planning, and
  dispatch recovery and retries in an idle workspace. Otherwise only the
  sequence decides, and those repairs count in `skipped_due_to_lag` until the
  workspace publishes again. The sweeper needs
  read access to the lock object and no list permission.
- The optional `workspaces` field holds these entries: a SHA-256 of the tenant
  and workspace, the last `sequence` under which that workspace may have
  appended, and `published`. Taking the lock writes the entry as open, so a
  holder that dies leaves its own workspace stale and no other. Do not edit the
  field. Removing it is safe: a workspace without an entry uses the sequence
  comparison alone.
- The record keeps the 256 entries with the highest `sequence`. An acquisition
  that appended nothing does not move its workspace's entry. A workspace
  without an entry goes stale when any other workspace takes the lock, until it
  publishes again. Binaries from before this field remove all entries each time
  they take the lock. During a rolling upgrade, or after a rollback, workspaces
  can therefore go stale as they did before, but are never reported current
  because of the mix.
- If that read fails or finds no record, or this workspace may have an
  unpublished append, the sweeper keeps its compaction-lag guard: while
  compaction looks more than five minutes stale it skips dispatch repairs. An
  append whose compaction fails has this effect until the workspace publishes
  again. So does a holder, including a capability refresh, that publishes and
  then dies before it closes its entry, once another workspace takes the lock.
- Entries are confirmed only when the compactor reports `published` in its
  response, or after an explicit empty fence that became the manifest epoch.
  Upgrade compactors first to get confirmed entries early. Either order is
  safe: until then, workspaces mostly use the sequence comparison alone.
- Checked lease expiry does not protect a completion that no compaction has
  folded. Its row is unchanged, so the expiry applies.
- Once the sweeper can read the lock object, it re-drives due retries and stuck
  READY or DISPATCHED tasks in idle workspaces. It still force-fails a stale
  RUNNING task only while compaction is current by wall clock, so expect
  `heartbeat_timeout_anti_entropy` failures where a denied listing used to
  block that repair.
- Never delete `locks/orchestration.compaction.lock.json`, even when it shows
  as expired. Releasing the lock leaves an expired record on purpose, and its
  `sequenceNumber` is the fencing sequence every orchestration writer and the
  compactor rely on. A deleted record restarts at sequence 1 while every
  workspace keeps its published epoch, so each workspace stays stale until the
  shared sequence climbs back to that workspace's own epoch, which can take as
  many lock acquisitions as the bucket saw before the deletion. At exactly its
  epoch a workspace can be reported current before its next publish, and
  workspaces with lower epochs reach that point first. To clear a stuck
  holder, wait for its 30-second lease to expire, or expire the record in
  place with `DistributedLock::force_break`, which keeps the sequence. A lock
  built with `with_workspace_appends` also keeps the entries, if the storage
  supports body-bound reads. Any other lock removes them, which is safe.

Lock record recovery, after `locks/orchestration.compaction.lock.json` was
deleted or corrupted:
1. Read `epoch` from `state/orchestration/manifest.pointer.json` in every
   workspace of the bucket, and take the highest.
2. Prepare a complete, expired lock record whose `sequenceNumber` is one more
   than that epoch. If the record you are replacing shows a `sequenceNumber`
   above that epoch, use one more than the record's instead: the sequence
   must never go down. Do not use the highest epoch itself, which lets the
   workspace that published it be reported current before its next publish.
   For a highest epoch of 41:

   ```json
   {"holderId":"operator-recovery","acquiredAt":"2026-01-01T00:00:00Z","expiresAt":"2026-01-01T00:00:00Z","sequenceNumber":42}
   ```

   All four fields are required. A record without `holderId`, `acquiredAt` or
   `expiresAt` does not parse, and every acquisition then fails at once, which
   stops every orchestration append and fenced compaction in the bucket until
   the record is rewritten. Any `acquiredAt` and `expiresAt` in the past will
   do.
3. Write the record conditionally. When no record exists, create it only if
   it is still absent. When a record exists, replace it only once its
   `expiresAt` is in the past: if it is held, wait for the lease to end and
   read it again, then compare-and-swap on the version of that read. Nobody
   can acquire a record that does not parse or fence a compaction on it, so
   replace such a record by compare-and-swap on the version you read. Never
   replace a held record: that ends a live holder's lease while it appends and
   fences off its compaction, so its batch is never published. If the
   conditional write fails, read the record again and repeat steps 2 and 3.
4. Leave `workspaces` out, also when you restore a saved record. On a store with
   content ETags, identical restored bytes look like a record that never changed,
   so an old confirmed entry would count again. Each workspace then reports
   stale until it next publishes under the new record.

## Cross-Service Contracts

Catalog write path:
1. API appends ledger event.
2. API calls `arco-compactor` `POST /internal/sync-compact`.
3. Compactor is sole snapshot writer.
4. Operators call `POST /internal/reconcile` for current-head repair, and must attach internal OIDC bearer tokens when that gate is enabled.

Orchestration write path:
1. API appends orchestration event.
2. API calls `arco_flow_compactor` `POST /compact`.
3. Flow compactor is sole orchestration state writer.
4. Operators call `POST /internal/reconcile` for current-head legacy-manifest repair, and must attach internal OIDC bearer tokens when that gate is enabled.

Worker dispatch path:
1. Dispatcher/sweeper enqueue canonical `WorkerDispatchEnvelope` from `arco-worker-contract`.
2. Worker executes `taskKey` and calls API callbacks using envelope-provided `taskId`,
   `taskToken`, and `callbackBaseUrl`.
3. API validates task token against dedicated `task_token` config, not user JWT config.
4. API resolves opaque `taskId` back to `(run_id, task_key)` for orchestration state updates.

### In-process claimed push recovery

A caller that exclusively owns push effects for a workspace can use
`MicroCompactor::compact_events_claimed_recovering_requiring` for a selected, eventful
batch. Pass in the original push compaction lease. On ambiguity the call releases
the original lease and resolves the captured PUT under a fresh acquisition. The
caller receives and owns release of the lease that verified the acknowledgment.
On error the wrapper awaits release of any lease it still owns and returns the
compaction error. A release failure is logged.

Recovery uses body-bound reads and atomic, non-reusable CAS versions. The in-memory
backend supplies this contract. An exact selected proposal can be acknowledged under
the fresh claim. A single replacement requires a confirmed claim CAS on the original
predecessor version and proof that the batch is absent from the witnessed history.
The history check reads at most 64 snapshots and 4,096 witness entries.

The attempt lives in the request. A dropped request or lost process leaves no
operation record or reservation. Later work follows the normal pointer and lease
protocol. This entry point is in-process only. Keep restore, legacy effects, and
reclamation excluded throughout the request.

### Durable claimed push recovery for test workspaces

Keep a caller-owned operation ULID before passing it to
`MicroCompactor::start_durable_claimed_push`, which holds the workspace lease
through the result. Handle outcomes with the same scoped storage:

- A receipt acknowledges the selected publication. Start the next operation
  with a strictly greater ULID.
- `DurablePushNotStarted` confirms this request made no reservation. Correct the
  cause and retry startup if this was the only request for that ULID. This
  outcome leaves any earlier indeterminate request unresolved.
- After interruption or `DurablePushIndeterminate`, call
  `recover_durable_claimed_push` with the original ULID. If terminating a
  pre-admission reservation is acceptable, call `abandon_durable_claimed_push`
  with that ULID. The journal decides whether the operation can be abandoned.
  Success confirms a tombstone and permits a strictly greater ULID, including
  on a Pending workspace. Repeating abandonment succeeds while that tombstone
  is retained. If original admission won, continue using recovery for that
  operation. An absent, displaced, unreadable, corrupt, or incompatible record
  leaves the outcome indeterminate. Retry with the same scope and ULID when
  durable evidence becomes readable.

Each recovery or abandonment call acquires a fresh lease. This opt-in API and
its journal refusal checks require the concrete `MemoryBackend` dynamic type
outside unit tests. Unit tests also use exact-CAS fault wrappers, including the
single-owner disk backend used for the subprocess proof.

The journal lives at `state/orchestration/push-attempt.json` within the workspace.
Its conditional transitions reserve an operation, admit the original exact PUT,
record recovery claim owners, admit at most one replacement, and store the
verified receipt version. Abandonment competes with original admission on the
same journal CAS and keeps the operation ULID in the terminal record. After a
lost abandonment reply, the exact terminal bytes at a new journal version
under the live acquisition confirm the transition. Keep the fixed key and its
CAS version chain for the life of the scope. A new operation replaces the
terminal record by CAS and ends retention of the previous receipt or tombstone. Receipt recovery proves the candidate is
currently selected. Replacement admission and each new submission require a
freshness proof back to witnessed genesis, bounded to 64 predecessor snapshots
and 4,096 predecessor witness entries. Once a retained predecessor exceeds either
budget, new submissions stop even when all history is intact. The latest selected
receipt can still be recovered using its candidate witness. A journal is limited
to 256 KiB, each snapshot to 1 MiB, and each ledger entry to 64 KiB.

A lost takeover reply is recoverable when the pointer has a recorded takeover
acquisition and the exact unchanged predecessor. The journal retains up to 64
takeover identities so delayed claims remain attributable when a newer recovery
races them. After replacement admission, recovery either verifies the selected
replacement or seals its recorded condition and returns an indeterminate
outcome. If the original PUT was never admitted, abandonment can terminate the
reservation after a lost lease, a failed staging write, or an interrupted
start. Abandonment leaves the pointer and staged artifacts in storage. Readers
follow selected ancestry and ignore staged artifacts from the abandoned
attempt. A later start uses the existing immutable-snapshot collision handling.
If replacement staging succeeded before admission, an occupied immutable
snapshot key can still stop recovery.

Dedicate the workspace to this API. Keep all selected ancestry, journal evidence,
ledger inputs, and staged artifacts for the life of the experiment. Exclude
worker-pull and legacy effects already in flight when beginning durable push.
Also exclude restore, destructive reconciliation and storage-level reclamation,
direct object mutations, older binaries, and any handle that reaches the same
objects through a different backend wrapper. The journal checks on the concrete
memory backend refuse fresh worker-pull submission and publication, legacy
effects, restore, and reconciliation repair. They are separate from pointer
CAS and cannot revoke work that passed an earlier check. Read-only manifest and
reconciliation inspection may continue. Replay follows the selected manifest
and its canonical predecessors.

## Delta Tombstone Rollout (Two Phase)

The orchestration fold removes rows (consumed dispatch outbox entries, expired
terminal runs, expired run-key index entries). Those removals are durable only
when the producing L0 delta references a `deletions` artifact — the *delete
channel*. Enabling that channel changes the manifest in a way an older
compactor cannot honour: it parses `L0Delta` without the `deletions` fields,
drops every tombstone, and can republish a manifest — or a merged base snapshot
— in which every removed row has been resurrected. That is duplicate dispatch,
returning expired runs, and returning dedup keys, and it becomes irreversible
once such a writer wins the manifest CAS.

The rollout is therefore two-phase, gated by `ARCO_ORCH_DELTA_TOMBSTONES`.

### Phase 1 — understand only (default; `ARCO_ORCH_DELTA_TOMBSTONES` unset)

Deploy this build to **every** process that compacts the workspace:
`arco_flow_compactor` and `arco-api` (its sync-compaction path).

In this phase a process:

- reads, applies and preserves tombstones written by any other process;
- rejects a manifest that declares the delete channel but has lost its
  artifacts, instead of folding the stripped state forward;
- emits nothing, so no tombstone-bearing manifest exists for an older binary to
  strip;
- does **not** run retention, because an expiry with no tombstone resurrects.

Do not proceed until every compacting process runs a build with phase-1
support. Verify by rollout revision, not by traffic share: a single old
revision that still serves `/compact` is enough to corrupt the workspace in
phase 2.

### Phase 2 — emit (`ARCO_ORCH_DELTA_TOMBSTONES=1` everywhere)

Set the flag on every compacting process at the same time. From then on each
fold writes a `deletions` artifact for every delta (empty ones included),
stamps `schema_version = 2` on the manifest and a delete-channel marker on each
base snapshot, and runs retention.

The flag is effectively one-way per workspace. A process with the flag *off*
that reads a manifest declaring the channel refuses to compact rather than
appending tombstone-free deltas to it.

### Detection of a stripping writer

`schema_version` is a scalar an older compactor round-trips verbatim, while the
`deletions` references and the base-snapshot marker are fields it drops. A
manifest that declares the channel but lacks those artifacts is therefore
self-contradictory, and compaction fails closed with an error naming the strip
and demanding a rebuild. Restore the last intact selected cut into a clean destination. If only bare
ledger paths survive, the legacy salvage procedure can produce a different
projection. See the [recovery runbook](disaster-recovery-coordinator-orchestration.md).

### Pre-feature history requires a rebuild

Deltas written before this feature existed, and deltas written during phase 1,
carry no tombstones. State reconstructed from them can still contain rows a
fold removed in memory (the resurrection reported as issue #345). **Enabling
phase 2 does not repair that history.** Issue #345 is only closed for a
workspace once its projections have been rebuilt from the ledger with emission
enabled, so that every delta in the surviving chain carries its deletions.
Until that rebuild has run, treat the workspace as still exposed.

Worker protocol compatibility:
- Canonical writes use camelCase JSON.
- Runtime readers accept legacy snake_case dispatch envelopes during migration.
- Legacy callback paths using `taskKey` are accepted only when the key is unambiguous.
- The language-neutral schema lives in `arco.orchestration.v1` protobuf worker messages.

## Rollout Order: Partition-Scoped Dispatch Envelopes

Workers now hard-fail (deliberately loud) when a **partitioned** asset is
dispatched without a `partitionKey` in the envelope: executing a partitioned
asset unpartitioned while the catalog records a partition as materialized
would corrupt materialization identity (issue #339). This makes deploy order
matter:

1. **Deploy the control plane first**: `arco-api`, `arco_flow_dispatcher`, and
   `arco_flow_sweeper` at a version whose envelopes carry `partitionKey` (built
   via `dispatch_envelope_for_attempt` from the planned task row).
2. **Deploy workers second.** A partition-strict worker behind an old
   dispatcher/sweeper fails every dispatch of a partitioned asset until the
   control plane catches up.

The reverse order is safe for unpartitioned assets only; the safe universal
order is control plane/dispatcher before workers.

### Known degradation: repair dispatches racing state pruning

`dispatch_envelope_for_attempt` copies `partitionKey` and
`heartbeatTimeoutSec` from the planned task row. On repair/anti-entropy paths
(the sweeper redispatching a stuck attempt), the task row can be missing when
the repair races state pruning; the builder then degrades to the legacy
envelope shape **without** `partitionKey`. For a partitioned asset that repair
dispatch fails loudly at the worker and burns an attempt rather than
materializing under a corrupted (unpartitioned) identity. This is deliberate:
prefer a visible failed attempt over silent identity corruption. Operators
seeing repeated repair failures with
`asset ... is partitioned but the dispatch envelope carried no partition key`
should treat it as the repair path racing pruning, not as a worker bug.

## Non-goals (Current Cycle)

- No in-process ETL execution engine in API/orchestration services.
- No Spark/dbt/Flink adapter implementation.
- No query-engine runtime is required for Arco's signed-URL read path.
