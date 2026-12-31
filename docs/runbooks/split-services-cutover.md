# Split Services Cutover (Worker Protocol Contract)

This runbook covers production cutover for the published worker protocol contract.
New dispatcher/sweeper writes use canonical camelCase `WorkerDispatchEnvelope` JSON with opaque
`taskId`. The envelope carries the ADR-011 canonical `partitionKey` and the
planned task's `heartbeatTimeoutSec`; readers remain compatible with legacy snake_case dispatch
payloads and envelopes that predate these members.

## Preconditions

- Staging CI is green for:
  - `cargo test -p arco-worker-contract`
  - `cargo test -p arco-proto --test worker_protocol_contract_tests --test worker_protocol_golden_json`
  - `cargo test -p arco-flow --test worker_dispatch_envelope_tests`
  - `cargo test -p arco-api --test task_token_contract_tests --test openapi_orchestration_routes`
  - `cargo xtask engine-boundary-check`
  - `uv run python -m pytest tests/unit/test_worker_dispatch_envelope.py tests/unit/test_worker_dispatch_heartbeat.py tests/unit/test_partition_key_vectors.py -v`
- External worker image accepts canonical camelCase dispatch envelopes and legacy snake_case
  dispatch envelopes.
- External worker reconstructs the dispatched partition scope before asset execution and treats a
  missing partition member as an unpartitioned legacy dispatch.
- External worker emits heartbeats inside the dispatched timeout budget. A synchronous worker's
  cancellation response is cooperative: it must withhold success after observing cancellation,
  but it cannot claim to preempt asset code that has not returned.
- API config includes dedicated `task_token` settings.

## Deploy Order (Strict)

1. Deploy `arco-api` with dedicated task-token config enabled.
- Ensure `ARCO_TASK_TOKEN_SECRET`, `ARCO_TASK_TOKEN_ISSUER`, `ARCO_TASK_TOKEN_AUDIENCE`, and `ARCO_TASK_TOKEN_TTL_SECS` are set.
- Verify callback endpoints still return `401` for invalid tokens and `200/409` for valid callback flows.

2. Deploy external worker runtimes with envelope support.
- Workers must parse `WorkerDispatchEnvelope`.
- Workers must reconstruct `partitionKey` and schedule heartbeats
  inside `heartbeatTimeoutSec`.
- Workers must send callbacks using envelope-provided `taskToken`, `callbackBaseUrl`, and `taskId`.
- Workers may fall back to `taskKey` for callbacks only when processing legacy envelopes that omit
  `taskId`.

3. Deploy `arco_flow_dispatcher` and `arco_flow_sweeper` emitting canonical envelope.
- Set `ARCO_FLOW_CALLBACK_BASE_URL` and `ARCO_FLOW_TASK_TOKEN_*` env vars.
- Ensure `ARCO_FLOW_TASK_TOKEN_TTL_SECS` is at least `ARCO_FLOW_TASK_TIMEOUT_SECS + 300` seconds.
- Verify `/run` dispatch cycles enqueue tasks successfully.
- Verify a missing compacted task row fails dispatch instead of executing without partition scope.

4. Enforce production gate for legacy scheduler path.
- Production artifacts should not include `legacy-scheduler` unless explicitly intended.

## Verification Checklist

- Trigger a run from API.
- Confirm dispatch body is canonical camelCase envelope shape with both `taskId` and `taskKey`.
- Confirm a partitioned task carries the task row's canonical `partitionKey` and that the
  worker's `AssetContext.partition_key` matches it.
- Confirm `heartbeatTimeoutSec` matches the task row and at least one heartbeat arrives
  before that budget expires for a long-running test asset.
- Confirm worker callbacks (`started`, `heartbeat`, `completed`) are accepted.
- Confirm `shouldCancel` produces a terminal `CANCELLED` callback without a success output after
  the synchronous asset returns; do not treat this as proof of mid-function preemption.
- Confirm duplicate `taskKey` values across runs still callback through opaque `taskId`.
- Confirm orchestration state progresses (`DISPATCHED -> RUNNING -> terminal`).
- Confirm `/api/v1/workspaces/{workspace}/runs` and task views reflect updated state.

## Backfill automation rollout

1. Upgrade every remote Flow compactor replica first. The compactor must
   publish the lock epoch on a fenced empty request (#548) and skip immutable
   snapshot IDs left behind by failed pointer writes on fenced empty and
   non-empty requests.
2. Upgrade the automation reconciler once all replicas support both
   behaviors. `ARCO_FLOW_BACKFILL_CAS_RETRIES` defaults to 3 retries in each
   of the chunk-planning and run-admission phases. Zero means one attempt per
   phase. Monitor `arco_flow_backfill_cas_total` by `outcome`. Repeated
   `exhausted` warnings indicate that planning could not publish within the
   retry budget.

## Lease expiry rollout

The setting is off by default, and turning it on cannot be undone for a
workspace that has the marker. It needs no storage access beyond the
[storage access contract](../guide/src/reference/storage-access-contract.md).

1. Upgrade every component that loads state, in the order ADR-046 gives
   ("Deployment order"): compactors, then the dispatcher, sweeper, timer ingest
   and other controllers, then the API (including callbacks and read routes)
   and the automation reconciler. **v0.3.0 and older releases do not support
   checked lease expiry.** Their compactors refuse a manifest that carries the
   marker, and their other readers do not check it and can misread the state.
2. Set `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY=true` on every remote compactor and
   wait until no replica without it is left. Only the value `true`, in any
   case, turns it on; `1` and `yes` do not. From here the next event compacted
   in a workspace publishes its marker.
3. Set the same variable on the sweeper and the automation reconciler. Their
   next activation publishes the marker in an idle workspace, so keep the
   sweeper's schedule running. They first ask the remote compactor. If it
   cannot take the compaction lock, which the contract lets it only read, they
   take the lock themselves and publish through its `/compact` route. A
   component without a remote compactor URL compacts in process: set the
   variable there too, including on the API, dispatcher and timer ingest.
4. Confirm the marker in every workspace. Read
   `state/orchestration/manifest.pointer.json` under the workspace root, then
   the object its `manifest_path` names, and check that `fold_capabilities`
   contains `lease_expiry.v1`. The service that publishes it also logs
   `checked lease expiry is active for this workspace`.

Until the marker is visible, writes and guarded reaps keep their legacy
behavior. Once it is visible, heartbeat writers emit server heartbeat version 2
and fold the maximum timestamp. Older heartbeat events retain overwrite
behavior on replay. A sweep then expires a silent worker's attempt. If its run
was cancelled, the same sweep settles the run.

If the marker does not appear, the sweeper or reconciler logs
`lease expiry refresh failed; continuing with legacy semantics` with the cause
and increments `arco_flow_lease_expiry_refresh_failed_total`. The rest of the
activation runs as before, and each process tries again at most once a minute.
`refreshed manifest does not advertise lease_expiry.v1` means that the compactor
which answered does not have the setting. A single failure while compactor
replicas are being replaced is harmless.

You can also call the compactor's authenticated
`POST /internal/refresh-fold-capability` endpoint. It takes the lock itself, so
under the contract's grants it answers 500 and names step 3 as the remedy. It
answers 204 without publishing when the compactor does not have the setting,
and 409 for a worker-pull workspace.

The marker is permanent. Clearing the variable stops only workspaces without
the marker from getting it: a workspace that has it keeps checked expiry,
whatever the variable says on any component.

The capability schema causes older compactors to halt on rollback. Other older
state readers do not fail closed. Restore a capable compactor before resuming
folding. Monitor refresh failures, unknown-event
folds, failed expiry preconditions, and the per-activation reap limit. A
precondition failure can mean a heartbeat or completion won the race; a later
activation checks the current row again. An old watermark by itself does not
mean that an idle workspace is behind.

Keep the reaper and callback clocks synchronized: the 30-second grace bounds
how far the reaper may be ahead of the heartbeat receiver. A retry can overlap
an expired worker, so external operations need stable run, task, and operation
idempotency keys rather than attempt IDs.

`ARCO_FLOW_MAX_REAPS_PER_ACTIVATION` and `ARCO_FLOW_DISPATCH_BURST_CAP` each
default to 100 and accept positive integers. The dispatch burst cap counts
successful or deduplicated worker creations. `ARCO_FLOW_DISPATCH_ATTEMPT_CAP`
limits worker dispatch candidates, including preparation failures and all
enqueue calls. It defaults to twice the burst cap and must be at least as
large. The dispatcher stops worker enqueue calls for this activation as soon
as the queue reports full. A row that cannot be prepared is reported in the
response and logged, and increments
`arco_flow_dispatch_preparation_failed_total`. The dispatcher still considers
other rows and reconciles timers.

The dispatcher sorts pending rows by ID, hashes the activation's UTC second
to pick a starting row, and wraps at the end of the pending list. This is
best-effort round-robin. Activations within the same second can start at the
same row. For a stable set of `N` pending rows, if distinct buckets distribute
starts independently and uniformly, the chance a given row has not started
first after `k` activations is about `(1 - 1/N)^k`. There is no hard
starvation deadline. The reap cap is a rate limit, not an outage detector.
Outage suppression is Stage 2.

## Rollback

Rollback must treat dispatcher/sweeper and worker images as a compatibility unit.

1. Roll back `arco_flow_dispatcher` and `arco_flow_sweeper` together.
2. Roll back worker image to the matching payload contract.
3. Keep API task-token config intact unless task callback auth itself regressed.

Do not roll back only one side of the dispatch/worker contract. The canonical writer is
backward-readable, but workers that only understand old dispatch payloads cannot safely consume
canonical `taskId` callbacks.
