# arco-worker-contract

Versioned worker dispatch and callback protocol types for embedded Arco deployments.

This crate owns the JSON/OpenAPI worker wire contract. Runtime crates can re-export these
types, but should not redefine dispatch or callback payloads locally.

## Compatibility

- New JSON writes use canonical `camelCase`.
- Dispatch readers accept the legacy snake_case envelope during migration.
- Workers use opaque `taskId` for callbacks and `taskKey` for work selection.
- Legacy task-key callback paths are accepted only when unambiguous.
- Completed callbacks accept legacy `result` as an alias for `output`.
- Heartbeat `progressPct` is an integer from `0` through `100`.
- Callback attempts are one-indexed.
- Successful output may include a version-1 `publication` descriptor with a
  scope-relative object path, exact opaque storage version, SHA-256 checksum,
  byte size, format, and immutable schema reference. The 0.3.0 profile accepts
  only Parquet and requires `schemaRef` to be
  `<manifestId>#parquet-schema`; bounded Parquet footer parsing and the
  whole-object checksum bind the embedded physical schema to that reference.
  Semantic engine compatibility remains a consumer check. Workers cannot establish visibility:
  Arco discards worker-supplied `ownerEvidence`, verifies the exact object from
  authenticated workspace storage, and mints owner evidence.
- Missing, changed, corrupt, or mismatched publication objects leave computation
  completed but publication unverified. Replaying the same successful attempt
  retries publication verification without rerunning computation. A verified
  descriptor is available from `GET /api/v1/tasks/{taskId}/publication` with the
  same task-scoped token.
- Version 1 accepts objects up to 256 MiB. Owner verification has a 30-second
  deadline and reads the object in bounded ranges. Arco durably records
  successful computation and a pending immutable descriptor before performing
  this I/O.
- The orchestration-owned `partitionKey` is the ADR-011 canonical partition key planned
  for the task; workers accept `partition_key` while old envelopes without either field remain
  unpartitioned.
- The orchestration-owned `heartbeatTimeoutSec` is the task's liveness budget; workers
  accept `heartbeat_timeout_sec` while old envelopes use the worker's documented fallback.
- The orchestration-owned `requiresVisibleOutput` says whether the attempt's success stays
  `RUNNING` in public run state until an owner-verified publication is recorded. When it is
  `true`, a successful attempt must send a publication descriptor, or report `FAILED`.
  Workers accept `requires_visible_output`. Envelopes from older control planes omit the
  field, and workers must not guess it.
- `PUT /api/v1/tasks/{taskId}/output?attempt=<n>&attemptId=<id>` accepts one Parquet object,
  up to the API's `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES` cap (default 4 MiB). Larger bodies get
  `413` with `limitBytes` in the error body. Each API process bounds concurrent uploads and
  answers excess ones with `503` and `Retry-After`. It is authenticated only by the task token
  and allowed when the completion callback would accept the resulting descriptor for the
  attempt: it is dispatched or running, it already succeeded with no publication bound (late
  publication), or it succeeded with that same publication bound (an identical re-upload, which returns the
  same immutable claim without owner evidence).
  An attempt in `RETRY_WAIT` or with no executing attempt is refused, a documented subset.
  The rule is checked before the body is read, immediately before the write, and after the
  write; when the last check fails the descriptor is withheld. A completion descriptor whose
  path resolves, as the object-store adapter resolves it, into the reserved
  `outputs/{run}/{task}/attempt-*/part-*.parquet` shape must be exactly the attempt's own key
  (400 for a non-canonical spelling, 409 for another key); other paths are unchanged. Arco chooses the key,
  `outputs/{runId}/{taskKey}/attempt-{attempt}-{attemptId}/part-00000.parquet` under the
  workspace root, writes it create-only through its own storage adapter, and returns
  `TaskOutputUploadResponse { created, publication }`. The worker sends `publication`
  unchanged in its completion callback, so a worker never needs storage credentials.
  Re-uploading identical bytes for the same attempt returns the same descriptor with
  `created: false`; different bytes conflict with `409`. Verification of the descriptor is
  unchanged.
- The orchestration-owned `inputs` lists the upstream inputs the run's accepted, frozen plan
  binds to the task: `{"version": 1, "bindings": [{"name", "assetKey", "taskKey"}]}`, one
  binding per planned dependency on an asset task in the same run, sorted by name. In
  version 1 `name` is the upstream asset's canonical key (`namespace.name`). Runs with an
  accepted plan carry the field even when it binds nothing; envelopes from older control
  planes and legacy runs omit it. Workers preserve unknown versions as opaque
  and reject only reads that need the unsupported bindings.
- `GET /api/v1/tasks/{taskId}/inputs/{name}?attempt=<n>&attemptId=<id>` returns one bound
  input: the upstream task's owner-verified Parquet publication, with its SHA-256 in
  `x-arco-input-checksum-sha256`. It is authenticated only by the task token and fenced like
  the callbacks: 404 outside the token's tenant and workspace, 401 for a superseded attempt,
  409 for a stale `attempt`/`attemptId` or an attempt that is not dispatched or running.
  Arco re-checks the object's version, size and checksum against the bound descriptor and
  sends nothing unless all of it matched. Temporary storage errors return retryable
  503 `input_storage_unavailable`, and identity mismatches return non-retryable
  500 `input_integrity_mismatch`. Neither discloses backend diagnostics.
  An upstream output that is not owner-verified yet is 409 `input_not_visible` with
  `Retry-After` and `upstreamState` (retryable). A publication outside the server-minted
  key for its attempt is 422 `input_not_servable`. An upstream that publishes no output is 422
  `input_not_published`; an upstream the task declares but the run did not select is 422
  `input_not_in_run`, since inputs outside the run are not served yet; any other name is 404
  `input_not_found`. A publication over the API's `ARCO_FLOW_TASK_INPUT_MAX_BYTES` cap
  (default 4 MiB) is 413 with `limitBytes`. Reads share the upload route's per-process
  permits (503 with `Retry-After` when exhausted). The worker-pull pilot blocks this route.
- Heartbeat cancellation is cooperative. The embedded synchronous Python worker stops publishing
  success after cancellation is observed, but it cannot preempt an asset function that has not
  returned.

## Embedded Orchestrator Sketch

```rust
use arco_worker_contract::{WorkerDispatchEnvelope, callback_task_id};

let run_id = "run-123";
let task_key = "analytics.daily_sales";
let task_id = callback_task_id(run_id, task_key);
let envelope = WorkerDispatchEnvelope {
    tenant_id: "tenant-a".to_string(),
    workspace_id: "workspace-b".to_string(),
    task_id,
    task_key: task_key.to_string(),
    run_id: run_id.to_string(),
    attempt: 1,
    attempt_id: "att-123".to_string(),
    dispatch_id: "dispatch:run-123:analytics.daily_sales:1".to_string(),
    execution_location_id: None,
    partition_key: Some("date=d:2026-01-01".to_string()),
    heartbeat_timeout_sec: Some(300),
    requires_visible_output: Some(true),
    inputs: None,
    worker_queue: "default-queue".to_string(),
    callback_base_url: "https://api.arco.dev".to_string(),
    task_token: "<task-scoped-jwt>".to_string(),
    token_expires_at: chrono::Utc::now(),
    traceparent: None,
    payload: serde_json::json!({}),
};

let body = envelope.to_json()?;
```

## Embedded Worker Sketch

```rust
use arco_worker_contract::{
    HeartbeatRequest, TaskCompletedRequest, TaskStartedRequest, WorkerDispatchEnvelope,
    WorkerOutcome,
};

let envelope = WorkerDispatchEnvelope::from_json(dispatch_body)?;
let started_url = format!(
    "{}/api/v1/tasks/{}/started",
    envelope.callback_base_url,
    envelope.task_id
);
let authorization = format!("Bearer {}", envelope.task_token);

// Reconstruct the partition from envelope.partition_key before executing the asset.
// Schedule heartbeats comfortably inside envelope.heartbeat_timeout_sec.

let started = TaskStartedRequest {
    attempt: envelope.attempt,
    attempt_id: envelope.attempt_id.clone(),
    worker_id: "worker-1".to_string(),
    traceparent: envelope.traceparent.clone(),
    started_at: None,
};

let heartbeat = HeartbeatRequest {
    attempt: envelope.attempt,
    attempt_id: envelope.attempt_id.clone(),
    worker_id: "worker-1".to_string(),
    traceparent: envelope.traceparent.clone(),
    heartbeat_at: None,
    progress_pct: Some(50),
    message: Some("running".to_string()),
};

let completed = TaskCompletedRequest {
    attempt: envelope.attempt,
    attempt_id: envelope.attempt_id.clone(),
    worker_id: "worker-1".to_string(),
    traceparent: envelope.traceparent.clone(),
    outcome: WorkerOutcome::Succeeded,
    completed_at: None,
    output: None,
    error: None,
    metrics: None,
    cancelled_during_phase: None,
    partial_progress: None,
};
```

Run the compiled example:

```sh
cargo run -p arco-worker-contract --example embedded_protocol
```
