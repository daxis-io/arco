# Configuration Reference

This page summarizes the main runtime configuration surfaces. Environment-variable specifics live with each service implementation.

## API Service

Canonical config source:

- `crates/arco-api/src/config.rs`
- `crates/arco-api/src/catalog_storage.rs` for the retained allocation JSON used by
  `arco-api provision-catalog CONFIG` and `arco-api serve-enrolled CONFIG`. Enrolled
  mode requires this file in addition to environment settings; its catalog bucket
  must match `ARCO_STORAGE_BUCKET`. See [Catalog Storage Enrollment](catalog-storage-enrollment.md)
  for fields, migration, supported topology, and deployment prerequisites.

Representative variables include:

- Core runtime: `ARCO_HTTP_PORT`, `ARCO_GRPC_PORT`, `ARCO_ENVIRONMENT`, `ARCO_API_PUBLIC`
- Auth/JWT: `ARCO_JWT_*`
- Storage and compaction wiring: `ARCO_STORAGE_BUCKET`, `ARCO_COMPACTOR_URL`, `ARCO_ORCH_COMPACTOR_URL`
- Catalog feature flags: `ARCO_ICEBERG_*`, `ARCO_UNITY_CATALOG_*`
- Task output uploads: `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES`, the largest body
  `PUT /api/v1/tasks/{taskId}/output` accepts, from 1 byte to 268435456
  (256 MiB). The default is 4194304 (4 MiB). Larger uploads get 413 with
  the limit as `limitBytes` (see the
  [Publication Contract](./publication-contract-030.md) and
  [request size limits](../operations/deploying.md#request-size-limits)).
- Task input reads: `ARCO_FLOW_TASK_INPUT_MAX_BYTES`, the largest verified
  upstream output `GET /api/v1/tasks/{taskId}/inputs/{inputName}` serves, from
  1 byte to 268435456 (256 MiB). The default is 4194304 (4 MiB). Larger inputs
  get 413 with the limit as `limitBytes`, before any of the object is read.
- `ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS` bounds the task output
  uploads and task input reads one API process serves at once, together,
  from 1 to 1024 (default 8). Further requests get 503 with `Retry-After`.
  Plan for roughly `(max(ARCO_FLOW_TASK_OUTPUT_MAX_BYTES,
  ARCO_FLOW_TASK_INPUT_MAX_BYTES) + 8 MiB)` times this value of memory per API process
  (96 MiB at the defaults). This is an approximate bound that buffers and
  adapter allocations add to.
- `ARCO_FLOW_TASK_LOG_MAX_CONCURRENT_UPLOADS` bounds concurrent task log uploads
  independently of task output uploads, from 1 to 32 (default 2). Further
  log uploads get 503 with `Retry-After`. See
  [request size limits](../operations/deploying.md#request-size-limits) for sizing.
- Lifecycle: `ARCO_SHUTDOWN_TIMEOUT_SECONDS`, `ARCO_METRICS_ADDR` (see [Service Lifecycle](#service-lifecycle))

`ARCO_JWT_SECRET_FILE` and `ARCO_TASK_TOKEN_SECRET_FILE` name a file that holds
`ARCO_JWT_SECRET` or `ARCO_TASK_TOKEN_SECRET`, for example a mounted container
secret, so the value stays out of the environment. A symbolic link is followed
to the file it names, as Kubernetes secret volumes need. Surrounding whitespace
is trimmed. Startup fails if both forms of one secret are set, or if the file is
unreadable or empty. The error names the variable and the path, never the
contents.

### Orchestration transactions

`CommitOrchestrationBatch` and the orchestration participant of
`CommitRootTransaction` accept only `RunCancelRequested`. To start a run, use
`POST /api/v1/workspaces/{workspace_id}/runs` or the automation APIs. Report
task lifecycle facts through task-token callbacks.

Newly submitted or staged cancellation events require a canonical ULID and
the event key `cancel_req:{run_id}`. The API records the authenticated principal
as `requested_by` and derives ledger time from the ULID, not the caller's
`timestamp`. Retain the same ID and transaction idempotency key on retries.

| Variable | Default | Range | Initial admission check |
|---|---:|---:|---|
| `ARCO_ORCHESTRATION_EVENT_ID_MAX_SKEW_SECS` | 300 | 1–300 | Maximum age of the ULID in seconds |
| `ARCO_ORCHESTRATION_EVENT_ID_MAX_FUTURE_SKEW_SECS` | 10 | 1–29 | Maximum number of seconds the ULID can lead the server clock |

Keep `ARCO_ORCHESTRATION_EVENT_ID_MAX_FUTURE_SKEW_SECS` strictly below the
Flow runtime's `ARCO_FLOW_ORCH_MAX_COMPACTION_LAG_SECS` (default 30 seconds).
Otherwise, a permitted future event can stall controllers that depend on the
compaction watermark.

New cancellation transactions return 404 for unknown runs and 409 for terminal
runs without writing a transaction. They also return 409, with code
`run_awaiting_publication`, for a run whose tasks have all finished and that
only awaits owner verification of a required output. Matching retries and replays of validated
staged cancellations do not reopen the clock window.

**Drain in-flight direct and root orchestration transactions before upgrading.**
The request hash now includes the ULID-derived timestamp and authenticated actor,
so pre-upgrade claims cannot reliably be retried or repaired. `RunTriggered` and
`RunRequested` now return 400, and reusing an idempotency key under a different
principal returns 409. Restage pending orchestration handles created under the
old rules in a new handle. Published ledger history is unchanged.

## Flow Services

Dispatcher/sweeper/compactor binaries consume environment-driven configuration under:

- `crates/arco-flow/src/bin/arco_flow_dispatcher.rs`
- `crates/arco-flow/src/bin/arco_flow_sweeper.rs`
- `crates/arco-flow/src/bin/arco_flow_compactor.rs`

Common required values include tenant/workspace IDs, storage bucket, target URLs, and cloud queue settings.
Set `ARCO_PARTITION_TIME_STRING_CUTOFF` to the same RFC 3339 timestamp on the
API and automation reconciler. For day and hour dimensions, after that time
both require tagged date or timestamp values; before it, they normalize legacy time strings.
Leaving it unset preserves the legacy normalization behavior.

The automation reconciler uses `ARCO_FLOW_ORPHAN_REQUEST_GRACE_SECONDS`
(default 30) to give a request's companion ledger event time to become visible.
The interval starts at the request event ID's server-minted time, independent
of the producer timestamp. A value of 0 rejects unresolved requests on the next activation.

`ARCO_FLOW_BACKFILL_CAS_RETRIES` sets the number of retries after contention
on a backfill publication (default 3, allowed 0 through 16). Each retry waits
with jitter and reads a fresh cut. Zero makes one attempt per batch.

The flow compactor defaults `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE` to
`disabled`, so it starts no periodic repair loop. Set it explicitly to
`dry_run` for periodic diagnostic checks, or `enforce` for the existing repair
attempts. `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS` sets the
interval (default 300 seconds); `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_SCOPE`
selects `full` (default) or `current_head_only`. Startup logs the effective mode.
See [deployment guidance](../operations/deploying.md#flow-compactor-reconciliation)
for the current orphan cleanup limitation and on-demand reporting.

## Service Lifecycle

Canonical config source:

- `crates/arco-core/src/lifecycle.rs`

These variables apply to every long-running service binary: `arco-api`,
`arco-compactor serve`, `arco_flow_dispatcher`, `arco_flow_sweeper`,
`arco_flow_timer_ingest`, `arco_flow_automation_reconciler`,
`arco_flow_compactor` and `arco_flow_worker`. All are validated at startup;
an invalid value stops the process before any listener binds.

| Variable | Default | Meaning |
|---|---|---|
| `ARCO_SHUTDOWN_TIMEOUT_SECONDS` | `30` | Drain deadline after `SIGTERM` or `SIGINT`, in whole seconds from 1 to 3600. |
| `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS` | `60` | Whole seconds from 1 to 3600 after the signal. The exit waits for durable-write critical sections (worker dispatches) until `max(ARCO_SHUTDOWN_TIMEOUT_SECONDS, ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS)` after the signal. A value below the drain timeout adds nothing. |
| `ARCO_METRICS_ADDR` | unset (off) | `IP:PORT` of the internal operations listener, for example `127.0.0.1:9464` or `[::1]:9464`. Host names are rejected. Port 0 binds an ephemeral port, which is logged as `ops_addr`. |

Shutdown sequence on `SIGTERM` or `SIGINT`:

1. One drain deadline starts when the signal arrives:
   `ARCO_SHUTDOWN_TIMEOUT_SECONDS` later. A signal during startup, for
   example while cloud credentials are being discovered, abandons the startup
   and the process exits 0 without serving.
2. The service listeners stop accepting connections, so new connections are
   refused. This covers the API's HTTP and gRPC listeners. In-flight HTTP
   requests and gRPC calls finish; idle keep-alive connections close.
3. Background loops start no new cycle, even when a tick is due at the same
   moment or a tick is already queued on the compaction lock. A compaction
   cycle or repair pass that is already running, and a `POST /compact` that
   was answered 202, finish first. New `POST /compact` and worker
   `/dispatch` requests get 503.
4. When everything has drained, the process exits 0.
5. If the deadline passes before the drain completes, that is a failure,
   and the outcome is fixed there: the process exits 1. That stays true when
   a critical section finishes during the grace wait below; it only
   shortens the wait. Before exiting, the process writes one best-effort
   line to stderr, waiting at most 100 ms. The line counts what was still
   running: in-flight requests per listener, background tasks and critical
   sections. Commit and publication paths use compare-and-swap and
   idempotent replay, so an interrupted request is safe to retry.
6. A second signal exits immediately with status 1, including during the
   wait for critical sections and the response linger that follows it.

A watchdog on its own OS thread enforces the deadline, so the deadline still
applies if the async runtime stalls after the signal. The clean exit and the
forced exit are settled by a single atomic claim, so exactly one of them ends
the process with one status. A clean exit can claim only before the
deadline. A `main` that finishes after the deadline exits 1 itself, even
when the watchdog has not acted yet.

Neither path does structured logging. A clean exit with an error and the
forced exit each write one best-effort stderr line with a bounded wait, and
the first signal's log line is written off the signal path. A blocked stdout
or stderr therefore never holds up an exit. Both paths end with
`std::process::exit`, so runtime teardown and destructors are skipped once
the drain is over.

When critical sections are active at the deadline, the exit waits for them.
The effective cap is therefore
`max(ARCO_SHUTDOWN_TIMEOUT_SECONDS, ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS)`
after the signal, plus up to 100 ms for the stderr report. During that
extension, other work in the process keeps running too, for example other
in-flight requests and background cycles.

Set both values below your platform's grace period, which is the time between
`SIGTERM` and a forced kill. Otherwise the platform kills the process before
the drain finishes.

The deadline clock starts when the service's async runtime handles the
signal. A runtime that is already stalled before the signal arrives never
starts it, and relies on the platform's forced kill after its grace period.

The service binaries arm this process exit. The library entry points
(`arco_api::server::Server::serve`, `arco_flow::service`) install the signal
handlers and drain, but never exit the process. An embedder that drains
cleanly is not killed later, and a second signal does not exit it.

| Exit status | Meaning |
|---|---|
| 0 | Drained, or a signal arrived during startup. |
| 1 | The drain deadline passed before the drain completed, even if a critical section then finished within the grace; a second signal; or a startup or listener error. |

### Worker dispatches

`arco_flow_worker` treats an admitted `/dispatch` as a durable-write critical
section from before its `started` callback through its completion callback.
The `started` callback (`TaskStarted`) marks the attempt Running and prunes
its outbox row. From then on, the attempt must reach its completion callback
or it is stranded.

- Once shutdown begins, new dispatches are refused with 503 before anything
  durable happens, so the dispatcher redelivers them.
- An admitted dispatch runs in its own task, so a dropped connection does not
  cancel it. It is counted before its admission is decided, so the deadline
  watchdog never misses it. The exit waits for it, up to
  `max(ARCO_SHUTDOWN_TIMEOUT_SECONDS, ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS)`
  after the signal, and then gives its response a moment to reach the
  dispatcher.
- Inside it, each API request has a 60-second timeout. The data-file write is
  bounded by the storage adapter's own request limits.

The critical-grace cap, `SIGKILL`, or the platform's grace period expiring can
still interrupt a dispatch. This hazard predates graceful shutdown. A
redelivered dispatch then fails at its `DoesNotExist` data write, and its
Delta commit would use a fresh idempotency key. Making redelivery resume the
interrupted dispatch is separate, tracked work.

### Control-store worker

`arco_control_store_worker` honours the same deadline. A run that finishes
before the deadline exits with its normal status. A run still going at the
deadline exits 1, so the scheduler records an incomplete run. This is safe
because the worker persists a maintenance job's identity under `locks/`
before it activates the job. The next run therefore resumes that exact job
first, or recovers it when it cannot resume directly, as it does after a kill
(`docs/runbooks/control-store-worker.md`). The job serves no listener and
ignores `ARCO_METRICS_ADDR`.

### Internal operations listener

When `ARCO_METRICS_ADDR` is set, each service also serves these routes on that
address:

- `GET /metrics`: Prometheus text. `arco-api` serves it in every posture,
  including `Posture::Public`, where the API listener keeps returning 404.
  Every service applies the `ARCO_METRICS_SECRET` gate when it is set, and
  accepts `X-Metrics-Secret: <secret>` or `Authorization: Bearer <secret>`.
  `arco-api` and the Flow binaries answer 401 without the secret, and
  `arco-compactor` keeps its existing 403.
- `GET /health`: liveness, always 200.
- `GET /ready`: the service's readiness check. It returns
  `503 {"ready":false,"message":"shutting down"}` once a shutdown signal has
  arrived. This listener never stops accepting, so probes and scrapes keep
  working until the process exits.

Bind it to an internal interface only: loopback, a pod or private network
address, or a port your ingress and load balancer do not expose. `/metrics` is
a high-cardinality, scrape-amplifiable surface. See
`docs/runbooks/metrics-access.md`.

The Flow service binaries also serve `GET /ready` on their main listener. It
returns 200 while serving and does not probe storage. During a drain the main
listener is closed, so readiness probes against it fail to connect. Point
readiness probes at the operations listener if they should see an explicit
`503 shutting down` for the whole drain.

### Container healthcheck

`arco-api` and `arco-compactor` include a `healthcheck` subcommand, so images
need no `curl`:

```bash
arco-api healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs N]
arco-compactor healthcheck [--ready] [--addr HOST:PORT | --port PORT] [--timeout-secs N]
```

It probes `GET /health`, or `GET /ready` with `--ready`. With neither
`--addr` nor `--port`, it targets `127.0.0.1` at the service port:
`ARCO_HTTP_PORT` (default 8080) for the API and `ARCO_COMPACTOR_PORT`
(default 8081) for the compactor. `--addr` and `--port` are mutually
exclusive. The default timeout is 3 seconds and may be 1 to 60. It reads no
other configuration.

| Exit code | Meaning |
|---|---|
| 0 | The endpoint answered 2xx. |
| 1 | Any other status, an unreachable endpoint, or a probe timeout. |
| 2 | Invalid arguments, the same code `clap` uses. |

## CLI

Canonical config source:

- `crates/arco-cli/src/lib.rs`

Primary variables:

- `ARCO_API_URL`
- `ARCO_WORKSPACE_ID`
- `ARCO_API_TOKEN`

## Compactor

Canonical config source:

- `crates/arco-compactor/src/main.rs`

Service mode and one-shot mode both support environment-based defaults for tenant/workspace scope, storage, cadence, and health thresholds. Service mode also honours the [service lifecycle](#service-lifecycle) variables.

## Repository Automation

- `tools/xtask/src/main.rs` contains repository checks, ADR/parity validation, and hygiene gates.

## Experimental indexed catalog server

A build with the default-off `arco-api/experimental-indexed-catalog` feature
can serve catalog create and get from one indexed metastore. Set
`ARCO_INDEXED_CATALOG` to a JSON object:

```json
{
  "tenant_id": "acme",
  "workspace_id": "analytics",
  "metastore_id": "analytics",
  "registry_bucket": "s3://allocation-registry",
  "operation_id": "00000000-0000-4000-8000-000000000001"
}
```

For a fresh metastore using [indexed tenant identity](tenant-identity.md),
set `ARCO_INDEXED_TENANT_IDENTITY=true` at bootstrap and on every serving
replica. Keep the issuer and principal claim identical to tenant setup.
The verified claim value identifies a subject. The tenant reservation
supplies its principal ID. The server requires an active administrator,
a matching tenant setup and registration for this metastore allocation.
A legacy receipt cannot enable this mode. Clearing the option on an
identity-bound metastore does not authorize access using the legacy path.

Optionally enable `ARCO_INDEXED_CATALOG_QUEUE=true` on a serving replica
to group catalog creates for its bound metastore. The default is `false`.
This option requires indexed tenant identity. GETs remain direct. Each
replica admits up to 64 outstanding creates, including the active group.
A group closes at 16 commands, 16 KiB of variable request data, or a 5 ms
formation deadline from the oldest queued arrival. A command too large
to fit alone is invalid. Waiting behind a previous publication, retrying
and proving a lost reply can take longer than the formation deadline.

A full queue returns 503 `CATALOG_WRITE_BUSY` before storage work. The
worker can discard disconnected requests until it seals their group.
After that it completes the work independently of the HTTP connection.
The queue is in memory and disappears on process loss. Reuse the original
key and body after a disconnection. Only selected receipts survive restart.

After an uncertain HEAD PUT, the binding reads HEAD once for proof. Without
proof the affected callers get 503 `CATALOG_AUTHORITY_UNKNOWN_OUTCOME` and
must retry with the original key and body. Later creates do not wait. The
next group reads HEAD again and writes on the condition of that version. If
it is the version that the uncertain write also needs, at most one of the two
writes takes effect. If the uncertain write takes effect first, the group
starts from its result, and both can succeed. A write that stays unproved
after that read is logged and counted once in
`arco_state_store_ambiguous_outcomes_total` with the domain `indexed_catalog`.
A write that the read proves is not counted. Never reset the HEAD to clear the queue. No idle
poller or distributed lease is installed. See the
[queue benchmark](../operations/indexed-tenant-benchmark.md#measure-the-optional-create-queue).

Upgrade all replicas and offline command runners together. Drain old
writers before binding a workspace. Updated legacy permission reads,
including cached reads, Delta resume and Iceberg authority checks refuse a
tenant-bound bootstrap receipt. They can add a receipt read on those legacy
paths. A request already past that check can still publish. Keep separate
table writers and direct storage writers off this deployment.

The metastore must already be provisioned with this operation ID in
`ARCO_STORAGE_BUCKET`. The metastore ID must equal the workspace ID. The server
also needs `ARCO_JWT_ISSUER`, `ARCO_JWT_AUDIENCE` and one token verification
key. It does not start in debug mode, with a wrong binding, or together with
another catalog, operator or worker surface. A value that is set but empty or
malformed also stops the server; it does not select the default catalog.

Recreate roots with incompatible formats. For a compatible HEAD that names a
long permission prefix without a checkpoint, run the permission publisher to
certify that prefix before serving. Backfill can keep the same ledger position.

The server compares the operation ID with the indexed HEAD on every request. A
HEAD of another allocation is refused, also when it was replaced under a running
server.

This server mounts only `POST /api/v1/catalogs`, `GET /api/v1/catalogs/{name}`
and the health checks. Every other path returns 501, and no gRPC listener
starts. The create body accepts only `name`. A caller who may not create
catalogs gets the same 403 whatever is stored, even when the indexed root has no
valid format marker. Do not run a server without this setting for the same
workspace: it would serve the separate legacy catalog.

A create checks permissions twice, and a failed check is not a denial:

- **At admission.** If the permission view cannot be established, also because
  permissions were never published, the answer is 503 with code
  `CATALOG_AUTHORITY_UNAVAILABLE`. This request wrote nothing. The answer does not
  settle an earlier request with the same key.
- **Before the answer,** after preparation or publication. If this final check
  fails, the result is withheld and the answer is 503 with code
  `CATALOG_AUTHORITY_UNKNOWN_OUTCOME`. The create may have happened. Retry with the
  original key and body.

If a get cannot establish the permission view, it answers 503 when the cause is
reported as a storage error, and 404 otherwise. The responses never have the
reason. The server log often has it. When a queued group fails with the general
storage error, the server logs the cause once for the group. Maintenance
backpressure, a failed identity read or a failed final check can leave only a
general message in the log.

A short storage failure ends by itself. If `CATALOG_AUTHORITY_UNAVAILABLE`
persists, retries alone do not help. Start with the server log. Typical causes are
a permission prefix that was never published or certified, an incompatible format
marker, a damaged ledger and an unsupported setup. They need the permission
publisher, a repair, a corrected server configuration or a new root.
`metastore-ledger-repair` can recreate a missing event from its surviving intent.
If HEAD covers the entry and both its intent and its event are lost, it refuses,
and the original objects must be restored.

Create requires an `Idempotency-Key` header with a canonical lowercase UUIDv7.
Send the same key and body again after a lost reply or a 503 to get the original
result. A key without a stored result starts a new create only from 5 minutes
before to 23 hours after the time in the key. Outside that window the answer is
409 with code `CATALOG_AUTHORITY_OUTCOME_UNAVAILABLE`. Check whether the catalog
exists, then send a new key.

No maintenance worker runs yet. A create packs recent revisions by itself when
HEAD is full, but only 16 packs have a place there. When all places are taken
and HEAD is full again, creates return a retryable 503 until a checkpoint has
run, with code `CATALOG_AUTHORITY_MAINTENANCE_BACKPRESSURE`. Reads and replays
continue to work. Use this for evaluation only.

The published OpenAPI document describes the default server, not this one. The
two routes are:

| Request | Success | Refusals |
|---|---|---|
| `POST /api/v1/catalogs`, body `{"name": "sales"}`, required `Idempotency-Key` | 201 | 400 or 422 invalid body, name or key; 401 no valid token; 403 not allowed; 409 name taken, or key outside its window; 412 key already used by this caller for another body; 503 retry with the same key |
| `GET /api/v1/catalogs/{name}` | 200 | 401 no valid token; 404 absent or hidden; 503 retry |

Both return `id`, `name`, `created_at` and `updated_at`. A 503 with code
`CATALOG_AUTHORITY_UNKNOWN_OUTCOME` means that the create may have happened.

Know these limits:

- A permission change takes effect when the indexed HEAD selects the ledger
  entry. A pending create on the previous HEAD must retry admission. A selected
  create keeps the authorization evidence of its commit. Creates, reads and
  replays check permissions again on a fresh pin before returning data. A
  revoke can therefore withhold the answer even when a create committed.
- No route or command grants or revokes on an indexed metastore yet. The existing
  ones of a default server answer 409, also to a retry, and change nothing. A read
  of a default server that would have to settle an unfinished ledger entry fails
  as well. `metastore-ledger-repair` settles the entry and publishes it in HEAD.
  It does not refresh the storage-governance projection, so credential vending and
  other reads that need a current projection can still fail after it. Create, get
  and replay of the indexed server work throughout. `bootstrap-metastore`
  and `metastore-ledger-repair` work when `ARCO_INDEXED_CATALOG` is set as for the
  server; they then also publish the permissions in HEAD.
- The allow decision is stored in the same HEAD write as the catalog and its
  receipt. Refusals are only logged.
- A caller who may create catalogs learns that a name is taken, even if the
  catalog is hidden from them, because names are unique.
- A key belongs to its caller. If two callers send the same key, neither sees
  the other's result or is stopped by it.
- The audit row on an identity-bound metastore records the admission revision.
  The server checks current identity again before disclosing a result, even
  on replay or recovery after a lost reply. A disablement can overlap a
  successful write. Retry an uncertain create with the same key and body.
  The operator must [finish the disable](tenant-identity.md#finish-a-disable)
  with `advance_disable` before re-enabling the principal. The offline
  barrier consumes the prior catalog write condition without changing the
  permission position or adding requests to indexed serving.
- The older pilot records `unchecked` and checks only metastore permissions.
  It cannot enforce tenant-wide disablement.
- Who may see a catalog depends on its current owner in a separate guard record.
  A catalog without an active guard answers like an absent one.
- A running server can reuse the indexed format marker and a proven permission
  projection. A cold server checks bootstrap evidence, the selected checkpoint
  and its anchor (or the first entry), and at most eight subsequent entries.
  Neither path verifies the continued presence of every earlier ledger object.
- **Never restore permission ledger objects under a live root.** Missing or
  inconsistent evidence needed for a cold read stops that read. A cached
  projection may continue to serve the state selected by HEAD.
- **Never put an older indexed HEAD back.** A running server refuses every request
  until the newest HEAD is back. A server that starts afterwards cannot notice, and
  the older HEAD names the older permissions.
- A GET must find a catalog before it can decide who may see it. If storage
  fails while it reads a hidden catalog, the caller gets a 503 where an absent
  name gives a 404.

## Experimental indexed capture (Rust library only)

The default-off `arco-catalog/experimental-indexed-capture` Cargo feature exposes
`state_store::indexed_capture::IndexedCaptureStore`. It saves and reopens exact
experimental indexed selections using the existing retention lock and durable
mutation epoch. Enabling it adds no HTTP route, catalog routing switch or
production `StateToken` issuer.

`capture` accepts an identifier and deadline. Reusing the identifier requires
the original deadline and returns the original source. The current prototype
supports future deadlines within the existing 30-day bounded source window;
longer requests fail instead of being truncated. It adds no minimum retention
window and does not replace configured production checkpoint retention.
`resolve` rejects expired, corrupt, wrong-scope or incompatible records. Reads
never renew a deadline or pin the referenced objects.

A saved record is **not a registered GC root or production retained reference**.
The prototype does not implement complete dependency protection or production
restore/cutover. Callers must continue using the existing production authority
for those guarantees, and must not convert experimental tokens into production
tokens. Fresh authorization remains the catalog command owner's responsibility.
An unresolved publication or cancellation leaves the durable epoch in flight;
lease expiry alone does not permit automatic recovery.

Run the focused synthetic tests with:

```sh
cargo test --locked -p arco-catalog \
  --features test-utils,experimental-indexed-capture --lib indexed_capture
```

The experimental capture adapter's `dependency_paths` operation returns a
conservative, sorted inventory for reads of the captured current revision.
It uses a fresh cache, fails on missing dependencies or exhausted budgets, and
creates no protection. Its limit of 256 pages deliberately rejects
larger inventories. For larger sources, `inventory(id)` starts an in-process
cursor; call `advance().await` until `paths()` returns the complete inventory.
Each step visits at most eight new pages within a budget of 64 range reads and
2,621,440 bytes, with a 100,000-page total limit. The adapter checks the original record
bytes/version and deadline between steps and rejects expiry before committing
progress. Reads never renew retention. Process death requires restarting this
preparation. Neither operation registers protection; the existing GC owner still
needs coordinated closure publication and revalidation before production
admission. Do not use an inventory to authorize deletion.

The same opt-in feature now supports `IndexedCaptureStore::protect(capture_id,
pin_id)` for experimental current-revision closures. Supply a canonical `pin_`
ULID as the retry identity. Preparation runs under the existing workspace
retention lock and mutation epoch, then selects an immutable pin only after
reading the complete captured closure. The descriptor records scope, capture
bytes, object versions, creation time and the capture's existing deadline.
Retries return the original source and deadline; a new capture cannot replace
an existing pin. Incomplete immutable revisions are reconciled before selection.

The catalog reconciler's protection loader and the streamed retained-root
inventory recognize these pins. Missing or replaced source objects fail root
resolution. Expiration uses the existing pin clock and does not renew the capture.
This pilot admits at most 256 dependency objects in a 64-KiB descriptor. The
bounded control-GC planner uses its existing I/O budget and records exact object
versions for revalidation, so indexed roots do not disable unrelated control
reclamation. Binaries without the feature reject the unknown target rather
than collecting through it. No production token, authority-layout selection,
permission decision, indexed reclamation policy or restore cutover is enabled.

Migration note for opt-in consumers: enabling this feature adds
`RetentionTarget::ExperimentalIndexedCapture(String)` to the public exhaustive
Rust enum and the `experimental_indexed_capture` JSON target kind. Existing
exhaustive matches must handle the new variant explicitly, usually by rejecting
it outside the experimental owner. Feature-disabled wire decoding continues to
reject it. Keep capable GC/readers deployed while any experimental pin metadata
exists, including expired selectors; disabling the feature is not a rollback or
a metadata migration. Retire that metadata under retention coordination before
removing the reader capability. Default feature consumers gain no new variant.

With that experimental feature, `get_many_protected(pin_id, keys).await` reads up
to 128 indexed keys from the selected pin's captured current revision. It checks
the pin before and after the read and verifies only the immutable objects used
by those point lookups. It works with live HEAD absent, does not renew retention,
and returns an error for expiry, changed evidence, missing data or a wrong codec.
The read remains bounded by the engine's normal range/byte limits plus the
workspace metadata budget. It grants no permission or production StateToken.
