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

The setting is off by default. It needs no storage access beyond the
[storage access contract](../guide/src/reference/storage-access-contract.md).
**The marker is permanent.** Once a workspace has it, checked expiry stays on
there, whatever the setting says on any component. Clearing the setting only
keeps other workspaces from getting the marker.

1. Upgrade every component that loads state, in the order ADR-046 gives
   ("Deployment order"): compactors, then the dispatcher, sweeper, timer ingest
   and other controllers, then the API (including callbacks and read routes)
   and the automation reconciler. **v0.3.0 and older releases do not support
   checked lease expiry.** Their compactors refuse a manifest that carries the
   marker, and their other readers do not check it and can misread the state.
2. Set `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY=true` on every remote compactor and
   wait until no replica without it is left. Only the value `true`, in any
   case, turns it on; `1` and `yes` do not. From here the next publication in
   any workspace that these compactors serve selects its marker.
3. Leave the setting off on every component that uses a remote compactor,
   including the sweeper and the automation reconciler. They follow the selected
   marker, not their own setting. With the setting, they only add a refresh
   request that fails under the contract's grants. A component without a remote
   compactor URL compacts in process: set it there. The sweeper then publishes
   the marker itself.
4. Confirm the marker in every workspace. Read
   `state/orchestration/manifest.pointer.json` under the workspace root, then
   the object its `manifest_path` names, and check that `fold_capabilities`
   contains `lease_expiry.v1`. A pointer without `manifest_path` is pending or
   claimed: see [Pending, claimed and missing pointers](#pending-claimed-and-missing-pointers).

### Workspaces that stay idle

A workspace without the marker keeps legacy expiry until something is published
there. In a provisioned push workspace, one of these activates it:

- **A new run.** Its submission is a publication.
- **A new manifest deploy**, even if no schedule changes. It also makes the
  deployed manifest the live one, and automation plans new runs from it. A range
  or filter backfill that is still running can be rejected if the new manifest drops
  its asset or changes that asset's partitioning in an incompatible way. Repeating
  a finished deploy with its idempotency key publishes nothing.

### Pending, claimed and missing pointers

Look at `state/orchestration/manifest.pointer.json` before you count on a run or
a deploy:

- **Pending:** the object is exactly `{"bootstrap":"pending-v1"}`. The workspace
  is provisioned and no manifest snapshot is selected yet. Legacy state may
  exist, so do not take the workspace for empty. The next publication keeps that
  state and selects the marker.
- **Claimed:** the object has the fields `envelope_version`,
  `logical_pointer_base64` and `claim`. The remote compactor refuses it, so this
  rollout does not apply there.
- **Missing:** the workspace is not provisioned, or its pointer was lost. A new
  run is refused. Follow
  [the missing-pointer procedure](control-plane-repair-and-dark-launch.md#missing-pointer-or-uncertain-provisioning).

A successful deploy is not proof of the marker. Two kinds of deploy update the
manifest index, return 201, and publish nothing in Flow:

- a deploy through an API that runs the worker-pull pilot;
- a deploy without schedules to a workspace whose Flow pointer is missing.

Confirm the marker as in step 4.

### Repeated cancellations

Repeating a run cancellation does not help. The first request is a publication;
a repeated one takes the compaction lock and publishes nothing. That leaves the
workspace stale until something else is published there, and meanwhile the
sweeper can withhold retries.

### What the marker changes

Until the marker is visible, writes and guarded reaps keep their legacy
behavior. Once it is visible, heartbeat writers emit server heartbeat version 2
and fold the maximum timestamp. Older heartbeat events retain overwrite
behavior on replay. A sweep then expires a silent worker's attempt. If its run
was cancelled, the same sweep settles the run, or the next one if the workspace
was stale.

Checked expiry compares the proposal with the published task state only. A
completion that was saved to the ledger but never published is not part of that
state, so its attempt can still be expired. A caller that did not get a success
for its completion should retry it promptly.

### The refresh endpoint

When `POST /internal/refresh-fold-capability` on the compactor has to publish the
marker, it takes the compaction lock itself. Under the contract's grants the
compactor may only read that lock, so the request fails with 500 and writes
nothing. Do not use it as a rollout
step, and do not widen the grant for it. A deployment whose compactor can write
the lock can still use it, with one caution: it does not check for an earlier
append that was never published, and its publication hides such an append from the
freshness check.

The response header `x-arco-lease-expiry-refresh` names how the request ended.
The compactor logs the same code. On failure it adds `cause`, the kind of error
in fixed words. The response body has the full error, which can quote stored state.

| Code | Status | Meaning |
|---|---|---|
| `disabled` | 204 | This compactor does not have the setting. Nothing was read or written |
| `already_selected` | 204 | The workspace has the marker |
| `published` | 204 | This request published the marker |
| `worker_pull` | 409 | Worker-pull workspaces have no refresh |
| `load_failed` | 400, 404, 409 or 500 | The selected manifest could not be loaded |
| `lock_contended` | 500 | All ten attempts to take the lock, over about 20 seconds, found it held or lost it to another writer. The holder can have changed in between |
| `lock_failed` | 404, 409 or 500 | Taking the lock failed for another reason. 500 is a storage error, such as a refused write, or an internal lock error, such as a lock record that cannot be parsed. Check `cause` in the compactor's log. 404 means that storage did not find the bucket or object. 409 means that the lock's fencing sequence is used up, so retrying does not help |
| `publish_unconfirmed` | 400, 404, 409 or 500 | The lock was taken and the publication returned an error. Read the selected manifest to see whether it is visible |
| `not_visible` | 500 | The publication did not become visible |

A sweeper or automation reconciler that has the setting and a remote compactor
asks at most once a minute per process. If the marker is still missing, it logs
`lease expiry refresh failed; continuing with legacy semantics` with the code and
the status, and increments `arco_flow_lease_expiry_refresh_failed_total`. The
rest of the activation runs as before. `unclassified` means that the answer had
no single known code, or a code with a status that is not in its row, for example
from an older compactor or a proxy. These callers wait six seconds, so they report
a contended lock as a timeout.

One kind of answer stops the activation: a 409 whose body has the code
`PROTECTED_WORKSPACE`, `WORKSPACE_REQUIRES_RECREATION` or
`PROTECTED_WORKSPACE_DAMAGED`. The caller then appends and enqueues nothing,
answers 409 itself, logs `lease expiry refresh refused; stopping this pass`, and increments
the same counter. For the next minute, each process answers its other activations
with the same 409 and sends no request. The message of such an answer ends with
`(repeated from a refusal in the last minute; the compactor was not asked again)`.
A message without these words is a fresh refusal. After you repair a workspace,
wait one minute before you judge the result, or restart the process.

### Refused protected workspaces

No released build serves protected workspaces yet. A component that does serve
them refuses every other workspace. The compactor, the API, the dispatcher, the
sweeper, timer ingest, the automation reconciler and worker pull answer 409 with
one of the codes below. Two kinds of repetition are different:

- **Application retries:** no Arco service sends the same request again because of
  such an answer.
- **Queue redelivery:** a queue or a scheduler can deliver the same task again after
  any unsuccessful answer, whatever its code. How often is the queue's own setting,
  and a queue that you operate can have no limit. Each redelivery is refused again
  until you repair the workspace. No user code runs while the workspace stays
  refused. After a repair, a running attempt can execute again under the
  at-least-once rules.

The code and the start of the message say what to do:

- `WORKSPACE_REQUIRES_RECREATION`, `orchestration workspace requires recreation`:
  the workspace was not protected from its start. Nothing can add the protection
  later.
- `PROTECTED_WORKSPACE_DAMAGED`, `protected orchestration state is damaged or
  incomplete`: stop the writers and **check whether recovery is possible**. It may
  not be. Create nothing until you know. This message does not prove that the
  workspace was ever protected. It says only that its stored parts are damaged,
  missing or contradict each other.

A damaged workspace stays refused at restore in these cases:

- its reservation is missing and the scope is not empty. A reservation is created
  again only in an empty scope;
- its reservation belongs to another workspace;
- its reservation has another origin than the cut.

Do not write or edit a reservation, a pointer or a manifest by hand. If a manifest
does not record a required capability, do not add the capability to it: that would
only relabel a history that was made without it. Recovery then needs a protected
cut that was verified separately.

`/internal/reconcile` only reports orphans of a protected workspace, and never deletes
one. It makes the report first, also for a request with `repair`. If the report fails,
the answer is the error of the report. Otherwise a request with `repair` gets 409
`PROTECTED_WORKSPACE`. Use the dry-run mode of repair automation, because enforcement
fails in each run that finds an orphan. The report reads the complete history first. There is no report if
the workspace is refused, if a manifest is missing or damaged, if the history has more
than 65,536 manifests, or if the pointer changes meanwhile. A longer history is not
damaged. A reported path is a candidate only, because a running publication has
written objects that no manifest refers to yet.

**Do not delete a reported path by hand.** Two conditions must be met before any
deletion is enabled. The age of a report replaces neither:

1. Every outstanding right to publish can be ended, and no publication can run during
   the deletion. Without this, a publisher that pauses before its pointer write can
   resume after the deletion and select objects that no longer exist.
2. Each deletion is bound to the version of the object that was judged. Manifest IDs
   are reused. Without this, a second cleanup with the same report can delete a
   manifest that was published again under the same path.

### After activation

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
