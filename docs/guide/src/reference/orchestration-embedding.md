# Orchestration Embedding

`OrchestrationStateService` is the embeddable Rust API for reading run and task
state and for requesting run cancellation. It is owned by `arco-flow` so API
servers, CLIs, tests, and host applications use the same read-model mapping and
mutation semantics.

## State Authority

Authoritative orchestration state is the object-store ledger plus
pointer-published projections. Embedders should not rebuild a separate state
machine from raw events, write a mutable database mirror, or depend on the
legacy scheduler store for current run/task state.

Use the service methods for runtime reads:

- `load_snapshot()` reads the current pointer-published orchestration
  projection.
- `get_run(run_id)` returns a stable run detail read model.
- `list_runs(query)` returns a stable paged run list.
- `get_task(run_id, task_key)` looks up tasks by run id and task key together.
- `cancel_run(request)` appends `RunCancelRequested` and requires visible
  compaction before returning success.

The public read models intentionally do not expose raw `FoldState`. They map
internal projection rows into stable run/task states, task counts, retry and
skip attribution, output visibility, and rerun labels.

## Freshness

Published orchestration projections are read-only evidence for audit and
support workflows. They are not the low-latency runtime API and may lag raw event ingestion
until compaction publishes the projection.

Runtime control paths should use `OrchestrationStateService` directly and treat
visible projection publication as the consistency boundary for reads after
mutations.

## Cancellation

Cancellation is cooperative and state-machine guarded.

- A task that has been dispatched but has not started can be cancelled before
  the worker reports `/started`.
- Workers must call `/started` before executing user side effects.
- A `/started` callback for a task that is already terminal or has cancellation
  requested returns a conflict and must not be treated as permission to execute.
- Running workers learn cancellation through heartbeat responses and stop
  cooperatively.

`cancel_run` takes the canonical orchestration compaction lock, reloads state
while holding it, rejects terminal runs unless cancellation was already
requested, appends the cancel event, and requires the resulting projection to be
visible before reporting a requested outcome.

A run bound to `dependency_release.verified_output.v1` whose tasks have all
finished, and that is held open only by owner verification of a required
output, has stopped executing. `cancel_run` refuses it with
`StateServiceError::AwaitingPublication` and appends nothing; the API maps it to
`409` with code `run_awaiting_publication`. A caller that cancels many runs,
such as a backfill cancel, can skip it as it skips `TerminalRun`.
`FoldState::run_awaits_publication` reports the same condition from a loaded
projection.

## Attempt Identity

Task callbacks are scoped by task key, tenant, workspace, run id, attempt, and
attempt id. Dispatch-scoped task tokens include optional run and attempt claims;
validators reject mismatches when those claims are present while preserving
legacy token compatibility.

Retry, timeout, and repair decisions must validate the current projection and
active attempt identity before appending new lifecycle events. Stale callbacks
from older attempts must not reopen or overwrite terminal task state.

## Worker Outputs

When the dispatch envelope carries `requiresVisibleOutput: true`, public run
state holds a successful attempt as `RUNNING` until Arco has verified the
attempt's publication. A worker that cannot write the workspace storage itself
uploads its single Parquet output with `PUT /api/v1/tasks/{taskId}/output`.
Arco stores the object under a key bound to the attempt and returns the
descriptor to send in the completion callback. A worker with no output to
publish should report the attempt as failed. The
[Publication Contract](./publication-contract-030.md) describes the route.

## Worker Inputs

The dispatch envelope's optional `inputs` lists the upstream inputs the run's
accepted plan binds to the task, one per planned dependency on an asset task
in the same run. A worker reads each with
`GET /api/v1/tasks/{taskId}/inputs/{name}` and the task token. Arco serves the
upstream task's owner-verified publication only, re-checked against its
descriptor. Until it is verified the route answers 409 `input_not_visible`,
which is retryable. Runs whose downstream tasks start only after their
upstream outputs are verified rarely see it; runs that start a task as soon as
its upstream succeeds can, in the short window before verification is
recorded. The [Publication Contract](./publication-contract-030.md) describes
the route.

## Worker Logs

Before completing, the worker can send one create-only log upload to
`POST /api/v1/tasks/{taskId}/logs?attempt=<n>&attemptId=<id>` using its task
bearer token. The API checks the current attempt before reading the body and
again before writing it. A superseded token gets 401 and a terminal task with
a current token gets 410, as with heartbeat.

Send `application/octet-stream` containing a four-byte unsigned big-endian
stdout length, then UTF-8 stdout followed by UTF-8 stderr. The combined
streams may contain up to 2 MiB (2,097,156 bytes including the header).
Larger requests get 413. A second upload for the same attempt returns 409,
even if its bytes are identical. The Python worker preserves the tails of
oversized streams and marks truncation. Log delivery is best-effort and does
not change the task outcome. The existing authenticated
`GET /api/v1/workspaces/{workspaceId}/runs/{runId}/logs` reads the stored logs.

The former user-authenticated `POST /api/v1/workspaces/{workspaceId}/runs/{runId}/logs`
returns `410 Gone` for every attempt, including terminal attempts. Workers must
use the task-token callback above before completion. Previously stored logs
remain readable through the same GET endpoint.

## Boundaries

Embedders should keep these rules:

- Use `(run_id, task_key)` for task identity. Task keys are not globally unique.
- Do not treat system tables as a synchronous authorization, retry, dispatch, or
  cancellation decision path.
- Do not write projections directly. Append events and compact through the
  canonical orchestration compaction path.
- Append orchestration events only inside an acquisition of the canonical
  orchestration compaction lock, and compact them under that acquisition's
  fencing token, as `arco_flow::orchestration::flow_service::append_events_and_compact`
  does. The anti-entropy sweeper decides whether a projection is current by
  comparing that lock's fencing sequence with the published manifest epoch,
  so an append made outside an acquisition is invisible to it.
- Do not add broad worker privileges through `callback_base_url`, queue names,
  execution locations, or runtime references. Callback authority stays scoped to
  the token and active attempt.
