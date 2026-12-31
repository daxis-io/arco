# Flow worker-pull local qualification

The pull profile starts from Arco main `3dec5193208433bbd206e2cffacd0b7934be1007` and serves one fresh tenant/workspace. Flow owns admission, cancellation, dispatch identity, attempts, retry timing, and execution authorization. A permit limits current authorizations. Lease expiry cannot stop a process that is already running.

## Manifest migration

Worker-pull pilot operators must redeploy manifests with `publishesOutput: false`
on every asset without a native Delta `io`. Otherwise deployment and `POST /runs`
reject the asset with `worker-pull pilot assets without a native Delta output must
declare publishesOutput: false`. Re-posting an old pilot manifest with the same
idempotency key returns 400 because validation precedes the idempotency lookup;
redeploy the corrected manifest with a new idempotency key. Previously accepted runs keep their frozen
plans and are unaffected. A native Delta destination must retain the default output
requirement; opted-out upstream assets may run before it.

## Host and worker contract

- Configure `WorkerPull` with one workspace-rooted store, a stable claim key, a callback base URL, an operator credential, distinct worker session credentials, and one to eight permits. The selected manifest binds the claim key, URL, and permit count. Use the profile as the exclusive writer for that workspace.
- The operator submits the existing `AcceptedRunPlan` through `WorkerPull::accept_plan`. Flow preserves the original plan, execution payload, run key, and accepted event identities. The selected revision admits the plan before the dispatcher can publish a pending outbox row. The operator uses `WorkerPull::cancel_run` to order cancellation with the same authority.
- The worker posts `{"requestId":"..."}` to `/api/v1/tasks/claim` with its session credential. Generate one stable ID per pull intent. A selected grant binds the ID to that session for the claim lifetime and 24 hours after release. `busy` and `empty` are observations, so the same ID can be retried. A different session cannot replay an accepted ID.
- The grant includes the existing worker envelope, a permit slot, a generation, the original `startBefore`, and the current `leaseExpiresAt`. The generation identifies the claim within the workspace. Use the envelope's task token on the existing `started`, `heartbeat`, and `completed` paths, and use the authenticated session ID as `workerId`. An active replay preserves the envelope and reports the current lease. A completed replay includes the accepted outcome and time.
- Start before the 15-second lease expires. Starting changes the lease to the task's heartbeat timeout. Each accepted heartbeat can extend that lease within the capability's 24-hour lifetime. An unstarted expiry can reissue the same logical attempt at a higher generation. A running expiry records a regular Flow completion fact and uses Flow's existing retry policy. Completion and matched permit release are one selected revision.

## Recovery and limits

The existing fenced orchestration manifest pointer selects every pull transition. The new schema records the exact accepted facts inline with each immutable successor and carries live permits and bounded replay history forward. A snapshot prepared before a failed CAS is unreachable from the selected parent chain. The next pull proposal uses its new lock sequence as the canonical numeric manifest ID, so an abandoned snapshot cannot occupy the next candidate slot. The existing reconciler protects selected lineage and its artifacts. Frozen accepted plans remain in their immutable accepted-plan namespace.

Call operator-authenticated `POST /run` on the pull router for one control invocation. The push service keeps its own `POST /run` contract. The pull response reports `observedRevision`, how many dispatches or releases advanced, whether immediate work remains, and the earliest lease or retry deadline. Schedule recurring invocations outside the HTTP or worker process. Use a fixed cadence that can observe new work before an old deadline hint. Storage, lock, or uncertain publication errors return a retryable response.

### Accepted wake delivery (draft)

A pilot file with `durableWakeDraft: true` records one pending wake for each keyed acceptance. `GET /wakes` on the pull router lists the pending wakes in the selected revision. `POST /wakes/deliver` takes one listed wake unchanged. These routes need the operator credential, and none is served without the draft.

Delivery is off by default. To turn it on for a new or existing draft workspace:

1. Upgrade every process that reads or writes the workspace to a build that supports `worker_pull.wake_acknowledgement.v1`. Flow cannot detect an older process, so confirm this yourself.
2. Set `durableWakeDeliveryReady: true` in the pilot file and restart the API. The setting is not part of the configuration identity, so existing pending wakes stay valid. An earlier build refuses to start with a pilot file that contains it.
3. Send `POST /wakes/activate`. It publishes that fold capability alone, with no dispatch or acknowledgement, and returns the capability and the selected revision. Repeating it writes nothing.

Without readiness, or before activation, `POST /wakes/deliver` returns `409` and writes nothing. Pending wakes stay listed, and `POST /run` still dispatches their runs.

Flow checks the tenant, workspace, run, plan, delivery ID, generation and acceptance revision against the selected wake. Any difference returns `409` and publishes nothing. An unknown run returns `404`. A match selects the run's first dispatches and the acknowledgement in one revision. Repeating the same delivery returns the recorded result and dispatches nothing. If an earlier `POST /run` already dispatched the run, the delivery records an empty `dispatched` list.

Run `deliver_accepted_wakes.py` from the example directory on the operator's own schedule, with the control credential in `ARCO_PULL_BEARER`. It discovers pending wakes, delivers each one and repeats the same delivery after a `503` or a lost reply. It never activates delivery. It keeps no state, so start it again after a crash. A wake covers first attempts only. Retry deadlines and lease expiry still need the recurring `POST /run`.

Activation is a one-way step for the whole workspace. From that revision on, a build from #548 or later without the capability refuses to load Flow state there, for every run, and retrying does not help. It changes no selected state, and a build with the capability reads the workspace again. Activating while older processes still serve the workspace stops them at once; the gate moves that failure ahead of the first acknowledgement but does not make a mixed rollout safe. Clearing `durableWakeDeliveryReady` stops further deliveries and does not restore compatibility.

### Recover a missed activation or a lost delivery reply

A wake acknowledgement records a dispatch decision. The process that requested it
can die before starting any worker. In that case `GET /wakes` can return an empty
list even when work needs a worker. To recover from the selected state, run this
command from the repository root with the control credential in `ARCO_PULL_BEARER`.

```sh
python3 -B crates/arco-flow/examples/operator_owned_worker_pull/deliver_accepted_wakes.py \
  --endpoint "$ARCO_FLOW_API_URL" --repair-once
```

The command requires the draft, readiness and activation above. It calls
`GET /worker-pull/wakes/repair-plan`, delivers at most one listed wake with its
original identity, and invokes the pilot's owner-aware `POST /worker-pull/run` at
most once if due. It reads the selected state again after each effect. An idle
pass does one read-only inspection without a pointer claim. Inspection loads the
bounded projection and validates the retained plans, so a pass may involve many
storage reads. Keep the repair cadence independent of worker lifetime.

The HTTP response contains one selected `observedRevision` and a nullable
`nextWake` to return unchanged. The command's final JSON line, with
`event=repair`, omits the wake identity and reports the following hints from its
last successful inspection.

| Field | Action for the operator's scheduler |
| --- | --- |
| `pendingWakes`, `advanceDue` | Schedule another bounded pass when either is nonzero or true. |
| `waitingDispatches`, `pullSlots` | Unassigned eligible work and how many fresh pulls currently fit permits and receipt history. Offer up to `pullSlots` worker starts, coalescing duplicate hints. Each worker still needs a session, a fresh pull intent and its own selected grant. |
| `nextDeadline` | Reinspect by this UTC lease, retry or blocking receipt deadline. Null leaves the independent sweep and new-work trigger responsible for progress. |

A hint can go stale immediately. Only the existing claim and callback fences
authorize work. After an ambiguous delivery the command retries the identical
wake. After an ambiguous advance it exits nonzero. Start a fresh pass to
reconcile. Never use a failed inspection as an idle signal. An independent
scheduler and worker launcher are still required. The command neither schedules
itself nor starts a compute provider.

To exercise the driver over loopback against the real pull router, run
`cargo test --locked -p arco-flow --lib operator_repair_driver -- --ignored`.

### Start a pull worker from an independent sweep

Use `repair_and_launch.py` on an operator-owned timer independent of the process
that first delivered the wake. Give the parent the control bearer above and the
four worker variables under Packaged worker below. Use an absolute, trusted
worker binary and an origin for the same scope as the credentials. The launcher
sets the worker API URL from that validated origin.

```sh
python3 -B crates/arco-flow/examples/operator_owned_worker_pull/repair_and_launch.py \
  --endpoint "$ARCO_FLOW_API_URL" --worker "$PWD/target/debug/arco_flow_worker"
```

Each invocation inspects selected demand and starts at most one local
`pull-once` worker per pass. A multi-pass invocation can continue control
sweeps while its child runs. Use `--passes 30 --interval-seconds 8` for a
finite session. With no work, the sweep makes no claim and starts no child.
Every child gets a fresh request ID and only the worker configuration plus a
minimal PATH. A process exit does not prove a commit. The next sweep always
reads selected evidence. The default local child deadline is 120 seconds.
Use a service manager that cleans up children on parent termination. Coalesce
overlapping sweeps for one session and alert on missed sweeps or nonzero exit.
Retry a failed sweep by starting a fresh invocation with backoff. The timer
must outlive a failed invocation. No scheduler or provider is installed by
the script.

The packaged worker handles the managed Delta profile only. To verify the
scheduler separately, run
`cargo test --locked -p arco-flow --lib operator_repair_launches -- --ignored`.
The Unix drill starts a real pull router in a child process. It withholds
the successful HTTP delivery reply and kills both the operator and the
controller with SIGKILL. After confirming that no worker claimed the selected
dispatch, a new process opens the retained state and binds the same endpoint.
The operator's next sweep starts one computation-only fixture worker. It claims,
starts, heartbeats and completes over HTTP. The drill kills the replacement
controller and starts a third process to verify that no new worker starts. A
final disk read checks selected success, the original attempt and dispatch IDs,
a single completed receipt and a released permit. The `flow-restart` output
line gives the process IDs, observed revisions and dispatch identifiers.

Only the first controller provisions the workspace or submits the plan.
Recovery uses the existing single-owner `PersistentFlowBackend`, which syncs
a temporary file, renames it and syncs its directory. The drill holds an
exclusive file lock across each process's use of this backend. Side files
coordinate fault injection and record observations. Recovery never uses
them to reconstruct work. This is a local process-loss test. It does not
qualify shared-disk concurrency, power loss, provider CAS or hosted scheduling.

### Capacity refusals during submission

For the pilot, a `409` with `details.conflictType=WORKSPACE_TASK_BUDGET_EXHAUSTED`
describes the retained task budget. Free worker permits do not replenish it.

- `admissionStage=PREFLIGHT` means this invocation detected the limit before
  creating a reader hold, a frozen candidate plan or a run-key reservation.
  Another submission may be in flight. Reconcile uncertain work by the same key.
- `admissionStage=RESERVED_UNSELECTED` includes the frozen `runId` and `planId`.
  Concurrent submissions can pass preflight together. The final fenced selection
  still decides the winner. Repeating the losing key resolves the original
  reservation, including after a restart. Keep that binding until explicit
  retirement is supported. Do not launch work or delete the candidate on a 409.

A reservation lookup that races a winner at capacity can return a keyed-retry
503. Retry the same intent and key. The pilot still retains up to 128 selected
tasks across its history. This change prevents repeated new staging against a
visibly full workspace. It does not compact history or bound all racing candidates.

### Packaged worker

Run `arco_flow_worker pull-once <request-id>` for one managed Delta pilot task. Set `ARCO_FLOW_API_URL` to the Arco HTTP origin, `ARCO_FLOW_TENANT_ID` and `ARCO_FLOW_WORKSPACE_ID` to the pilot scope, and `ARCO_FLOW_WORKER_ID` and `ARCO_FLOW_WORKER_PULL_SESSION_TOKEN` to the configured worker session ID and credential. The pilot's callback base URL is that origin followed by `/worker-pull`.

The worker builds a small sample Parquet file in the managed fixture's `id` and `amount` schema and sends it through the claim-aware stage and commit endpoints. Catalog's commit selects the receipt and Flow releases the permit. A successful invocation prints `published` with the receipt or returns Flow's claim status. Reuse the request ID after an uncertain reply. A `completed` replay returns Flow's selected outcome.

The proof admits up to 128 tasks over the workspace lifetime and retains up to 1,024 claim receipts. One advance processes at most eight changes and selects at most one revision. Conflict retries reload the visible head and re-evaluate. Invocations have a five-second timeout. The work scan follows the scoped selected projection. Capacity checks first recover due current permits from the already selected callback facts.

### Exact managed Delta input

For the co-located managed reader with an explicit pilot workspace mapping, start
the claimed attempt, then send `POST /api/v1/tasks/{task_id}/managed-snapshot/read`
under the worker-pull callback base URL. Authenticate with the envelope's
`taskToken`. Send the claiming session as `workerId` and copy `attempt` and
`attemptId` from the envelope. Set `snapshotKey` to
`payload.managedDeltaSnapshot.key`. Arco resolves the version, table incarnation,
and reader hold from the selected plan. The supplied key must match in full.
The accepted key's workspace must match the pilot's configured mapping.

Admission requires an authenticated submitter and freezes that subject on the
server-authored trigger event. Older plans can use a nonempty manual subject
whose identity is unambiguous. A legacy event with the audit fallback `api`
cannot authorize a read. A verified subject whose actual identifier is `api`
can read through a new plan with the server-authored subject.

The submitter needs current table `SELECT` and governed read access to the
exact objects. The worker needs the live claim for this started, nonpublishing
attempt. The response is the UC exact-version JSON bundle
with `Cache-Control: no-store`. The request body is limited to 8 KiB. The bundle
contains at most 8 MiB of source bytes before base64 encoding, up to 16 Delta
log entries and 32 data files. The claim deadline observed when the read starts,
the hold expiry, and the five-second invocation limit bound the read.

Arco checks the attempt before fetching, buffers and verifies the complete
bundle, and revalidates the submitter's UC disclosure authority. UC records
its catalog allow decision when it verifies the snapshot. This audit precedes
the final UC revalidation and the final hold and Flow checks. The final UC
revalidation is the authorization point. The same live hold and settled
retention epoch must bracket that point. The final Flow fence must still see
the same active generation and accepted plan. A generation cannot become live
again after it has ended. These checks jointly establish read authority at the
UC revalidation. A release or catalog revocation after that point can race the
authorized response. A cancellation, replacement, or completion observed at
the final Flow fence discards the response. The server also discards the
response if a deadline has passed before returning it. Every request goes
through the same checks.

## Managed Delta root lifecycle

Use `PUT /api/v1/workspaces/{workspace}/storage-governance/managed-roots/{root_id}` with metastore `MANAGE` permission to register the workspace location derived from `ARCO_MANAGED_DELTA_ROOT`. Use a canonical UUIDv7 for the root ID. A new root returns `201`, and repeating the same request returns the existing active record with `200`. The UC-compatible PUT invokes the same Arco Catalog operation.

Use `DELETE /api/v1/workspaces/{workspace}/storage-governance/managed-roots/{root_id}` with metastore `MANAGE` permission to revoke a managed root, including when the UC API is disabled. The UC-compatible DELETE invokes the same Arco Catalog operation.

For an allocated pilot table, revocation closes native publication admission in the selected Flow manifest. If an intent is already selected, DELETE returns `409` with `managed_root_native_delta_draining` and leaves the root active. The recurring `/worker-pull/run` wake can complete the selected append and release its permit. Retry DELETE after the drain. A `200` response means the root is revoked, and a repeated DELETE returns the same tombstone.

Use this contract for the configured pilot table and route its managed-root revocation through replicas running the same pilot configuration. The gate orders Delta log publication and root revocation. It does not cover direct writers, other catalog mutations, or intents already stranded by a root revoked before this protocol.

## Reproduce

Run the Rust checks from the isolated checkout.

```sh
cargo shared test --locked --offline -j 1 -p arco-flow --lib
cargo shared build --locked --offline -j 1 -p arco-flow --example operator_owned_worker_pull
```

Copy the example executable from the target directory reported by `cargo shared metadata --locked --offline --format-version 1 --no-deps` into a new evidence directory. Run the supervisor against that copy with a fresh output directory.

```sh
python3 crates/arco-flow/examples/operator_owned_worker_pull/qualify.py \
  /path/to/copied/operator_owned_worker_pull /path/to/new/wake-proof
```

The supervisor invokes the pull router in a fresh process for each request. Each invocation reopens the same local disk fixture. The driver exercises backlog progress across multiple bounded calls, admission with no wake registration, a later deadline hint that would hide newly ready work, and an earlier hint made stale by a committed heartbeat. The file fixture supports sequential process ownership. Provider operation, live rollout, cross-attempt native writes, and native publication receipts remain outside this qualification.

The native lifecycle proof seeds fixture privileges, creates the root and table through Arco HTTP, commits Delta metadata, and exercises Flow recovery and revocation with the UC API disabled. Use copied AWS-feature `arco-api` and `worker_pull_delta_fixture` executables with local versioned MinIO. Place a matching `arco_flow_compactor` beside the API executable so the harness can provision its fresh bucket.

```sh
python3 crates/arco-api/tests/worker_pull_native_delta_recovery_proof.py \
  /path/to/arco-api /path/to/worker_pull_delta_fixture /path/to/new/lifecycle-proof \
  --api-sha256 <api-sha256> --seeder-sha256 <seeder-sha256> --native-provision
```

Add `--worker /path/to/arco_flow_worker --worker-sha256 <worker-sha256>` to run the workload in the packaged worker process. The driver interrupts the API before it returns the publication result, observes the independent wake recover it, and checks the Delta log, worker replay, and the released permit.

### Hosted qualification handoff

Hosted runs remain pending until the qualification owner approves the allocation and
provisioning workflow and attaches owner-side evidence that the exact physical scope has
never been used. This handoff does not authorize a live run, certify a production
allocator, or migrate legacy scopes.

The authorized qualification operator independently allocates and records a never-used physical scope in the approved fixture bucket, with tenant `proof` and workspace `wake`. Record the exact prefix without a trailing slash.
Use a unique `RUN` for each invocation and never share one between drivers.
Do not reuse an allocated prefix, its parent, or its children as another driver's scope.

| Driver | Physical prefix to reserve |
| --- | --- |
| `worker_pull_native_delta_recovery_proof.py --hosted-run RUN` | `conformance/s3/flow-worker-pull-RUN`, where RUN has form `YYYYMMDDtHHMMSSz-1234abcd` |
| `worker_pull_accepted_wake_s3_proof.py run --run RUN` | `conformance/s3/flow-worker-pull-RUN`, with the same RUN form |
| `qualify_hosted_s3.py --run RUN --case CASE` | `conformance/s3/flow-worker-pull-RUN/CASE`, one live case per run. Offline `--validate-only` defaults to `race` and `reply-loss`. |

The hosted S3 driver keeps its eight-request inventory cap. Each case uses a LIST
and two marker GETs before the scenario, then a LIST and two independent identity
HEADs afterwards. Two live cases require 12 requests and are
refused before S3 access. The native driver's hosted preflight uses one LIST and two
marker GETs. Its recovery and post-case checks are unchanged.

With all other writers and restore jobs stopped, the operator runs the matching `arco_flow_compactor provision-workspace "$PREFIX"` once per recorded prefix. Use the approved fixture bucket as `ARCO_STORAGE_BUCKET`, set `ARCO_TENANT_ID=proof` and `ARCO_WORKSPACE_ID=wake`, and use the operator's authorized credentials. Hand off the exact run and case identifiers only after provisioning succeeds. If the outcome is uncertain, quarantine the scope and allocate a different never-used one. Do not retry provisioning or delete its reservation. See the [provisioning runbook](../runbooks/control-plane-repair-and-dark-launch.md#provisioning-a-flow-workspace).

The hosted runner never provisions Flow or receives operator credentials. Before seeding each case or starting API writers, it checks that the exact prefix contains only the reservation and pending pointer under `tenant=proof/workspace=wake/state/orchestration/`, and checks both current bodies. The bodies carry no scope identity and a current-object listing cannot prove the prefix was never used. That evidence stays with the operator's allocation record. The native driver's `--native-provision` still controls Catalog managed-root and table creation with UC disabled. It does not authorize Flow provisioning.

### Accepted wake restart on versioned S3

`worker_pull_accepted_wake_s3_proof.py` runs the `--accepted-wake-delivery` case of `worker_pull_terminal_restart_proof.py` on the hosted fixture bucket. The scenario and its assertions are the same code as the loopback lane. The approval and allocation rules above apply. This section does not authorize a run.

The driver accepts only executables built from `dc519e646c71fee527c509042c2ec35d120d6ecf`, the merge of #832. The proof script can come from a later commit. It needs Linux, Python 3.11 or later, and AWS CLI v2.

**Get the executables.** The `Accepted Wake Hosted Rehearsal` workflow builds them with the release Dockerfile at that commit, runs this driver with them on MinIO, and keeps them for 90 days. Take the artifact and the `build.json` digest from the same successful run. The digest is in the run summary.

```sh
gh run download RUN_ID --repo daxis-io/arco --name accepted-wake-linux-amd64 --dir bundle
echo "BUILD_SHA256  bundle/build.json" | sha256sum --check --strict
chmod 500 bundle/arco-api bundle/arco_flow_compactor
```

If the artifact has expired, run the workflow again and use the new digest.

**Operator, before the run.**

1. Allocate a never-used `RUN` and record the evidence for it.
2. Provision the prefix once with `bundle/arco_flow_compactor provision-workspace "$PREFIX"`, as described above.
3. Print both session policies with `python3 -B crates/arco-api/tests/worker_pull_accepted_wake_s3_proof.py policies --run "$RUN"`. `runner` can read, list and write current objects under the prefix. `observer` can list and read versions there and read the bucket's versioning state. Neither can delete. If the bucket uses a customer-managed KMS key, the operator must add the matching key permissions.
4. Issue one STS session per role with its policy and `--duration-seconds 900`. Use different sessions, and preferably different roles. Each needs 600 to 3600 seconds left when the driver starts.

**Run.** Use a shell with no `AWS_*` variables. Pass both `assume-role` replies on stdin, so that no credential reaches a file or an argument list. `runner_session` and `observer_session` stand for the operator's own commands that print them.

```sh
{ runner_session; observer_session; } | jq -s '{runner: .[0], observer: .[1]}' |
  timeout --kill-after=60s 600s python3 -B crates/arco-api/tests/worker_pull_accepted_wake_s3_proof.py run \
    bundle /path/to/new/evidence --run "$RUN" --build-sha256 "$BUILD_SHA256"
```

Before it starts the API, the driver checks that:

- the prefix holds only the two provisioning markers, with one version each and no delete markers;
- the observer cannot write, and the runner can neither read the versioning state nor list versions;
- neither session can list the parent prefix;
- the runner gets `404` for a missing object. S3 returns `403` instead when it does not apply the session's list permission to that request, and Flow cannot run that way.

The write check targets the existing reservation with `If-None-Match: *`, so it cannot change the object even if the session is too broad. A refusal here has written nothing. Correct the session and use the same prefix.

The API processes receive only the runner session. The wake driver receives only its loopback bearer. The driver reads both environments back from `/proc` to confirm this. The proof runs in its own process group with a 540-second deadline, and no process of that group survives the driver's exit.

**Evidence.** Keep the output directory in the operator's private evidence store, not in the repository.

| File | Content |
| --- | --- |
| `receipt.json` | Verdict, scope, build manifest, harness digests, session expirations, exit state |
| `proof.log` | One JSON receipt per checkpoint, with pointer and manifest version IDs, ETags and digests |
| `inventory-final.json` | Every object version under the prefix after both API processes exited |
| `*-pointer.json`, `*-manifest.json`, `*-lock.json` | Exact object versions read at each checkpoint |
| `api-*.log` | Redacted API logs |

The run passed only if `receipt.json` has `"passed": true` and `"mode": "hosted"`. A rehearsal records `"mode": "rehearsal"`, and it skips the runner's version listing check because MinIO grants that with `s3:ListBucket`. The driver removes `pilot.json`, which holds the generated loopback bearers and claim key, and fails if a credential appears in any file other than a log. Attach the operator's allocation record, the provisioning output, both session policies and the workflow run ID to the evidence. After a failed or uncertain scenario, quarantine the prefix and allocate another one.

The API, the relay and the wake driver talk over loopback HTTP. The run covers Flow's recovery on real versioned S3. It does not cover deployed ingress, TLS to the API, or managed scheduling.
