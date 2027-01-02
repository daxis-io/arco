# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Parquet and Delta table descriptors can return top-level catalog column IDs
  when requested with `include_catalog_columns: true`. Physical bindings remain
  `unresolved`.

- The orchestration compaction lock record keeps a bounded map from hashed
  workspace identity to the last acquisition that may have appended there or
  fenced it, and whether its publish was confirmed. This is recorded and unused: freshness,
  planning, repairs and lease expiry do not change, and an idle workspace still
  waits after another workspace in the bucket takes the lock. The `workspaces`
  field is optional, and older binaries read the record and drop the field when
  they take the lock. These locks read the record in one body-bound request, so a
  store that fails that request but serves HEAD and GET now fails the lock
  operation. The compaction response has a new `published` field: the
  batch is visible at an epoch equal to the request's fence. In `arco-flow`,
  `fence_earlier_publishers` returns whether the compactor reported a publish at
  the fence. New in
  `arco-core`: `DistributedLock::with_workspace_appends`, `LockGuard::release_published` and `release_unappended`. Catalog and other lock
  records do not change. See
  [ADR-046](docs/adr/adr-046-flow-acceptance-frontier.md#workspace-evidence-on-the-shared-lock).

- A build with the default-off `experimental-indexed-catalog` feature can serve
  catalog create and get from one indexed metastore. See
  [configuration](docs/guide/src/reference/configuration.md#experimental-indexed-catalog-server).

- The server can build an enforcing catalog authorizer from the metastore
  ledger. Only the experimental indexed catalog server uses it, so other
  routes keep their decisions.
  `arco-api bootstrap-metastore` now requires `--issuer` and
  `--principal-claim` on every run. On a new root that already has its format
  marker it binds the administrator to that identity. **Breaking:** `--recover`
  only resumes the existing receipt and no longer replaces an administrator,
  and a receipt without an identity is refused, so its root must be created
  again. On a scope with its format marker, existing routes refuse permissions
  while a bootstrap is unfinished. See
  [catalog authorization operations](docs/guide/src/reference/catalog-authorization-operations.md).

- `MicroCompactor::compact_events_claimed_renewing_requiring` runs one ordinary
  claimed push compaction while renewing its original lease, so a batch can
  outlast the 30-second lock TTL under one acquisition. It is an opt-in
  in-process API. No service calls it, and existing entry points keep their
  fixed lease. `LockGuard::renew_confirmed` resolves a lost renewal reply by
  reading back the exact record, and requires storage whose version tokens are
  never reused. `LockGuard::extend` is unchanged.

- ADR-045 P3a ships the slot-ownership ledger APIs and audited offline `arco-api metastore-ledger-repair` for an already active scope. New deployments stay on legacy settlement. P3d owns the offline cutover command for activation and pre-marker retirement. P3b owns bootstrap recovery for a pre-marker orphan. Neither administrative command ships in P3a. The API needs intent read access on every deployment and intent create access for governance writers. Runtime roles cannot write the activation record. See [metastore ledger head recovery](docs/runbooks/metastore-ledger-head.md).

- Flow push workspaces with recorded replay inputs from genesis can export a
  selected cut and restore its original event batches, projection rows and
  manifest receipts. Exact recovery excludes pre-format and salvaged ancestry.
  See the [disaster recovery runbook](docs/runbooks/disaster-recovery-coordinator-orchestration.md).

- `POST /api/v1/workspaces/{workspace_id}/runs/preview-selection` reports the
  deployed manifest identity and the direct upstreams omitted by a fresh manual
  asset selection. Previewing a selection creates no run.

- Backfills support `POST .../backfills/{backfill_id}/pause` and `/cancel`.
  Pause lets in-flight runs continue. Resume picks up from existing chunks.
  Cancel immediately marks the parent `CANCELLED`, stops new admissions and
  requests cancellation of children still executing. Children that have finished
  computing may finish publication, and their chunks then settle normally.
  Cancelled children leave their chunks `FAILED`. Requested chunks with no started
  child stay `PLANNED`. A multi-partition chunk whose children were partly
  started and cancelled and partly never started stays `RUNNING`, because its
  never-started partitions get no run after the cancel. A child that only awaits
  publication is skipped, including one whose last task finishes while the cancel
  is in progress. If a child cancellation request fails, HTTP 503 means
  the parent is already cancelled and repeating cancel retries outstanding requests.

- Local Flow dogfood stack. `uv run scripts/flow_dogfood_stack.py --run-dag`
  starts an emulator, the packaged API and Flow controllers, and the SDK
  worker, then deploys and runs a two-step DAG. A resident driver calls the
  existing controller endpoints with bounded retries. The driver is local
  only, not zero-idle, and not a durable wake. The stack opts in to the new
  `ARCO_FLOW_BIND_IP` listener setting to keep the Flow endpoints on loopback.
  Ctrl-C cancels startup and lets the launcher finish stopping its children.
  Existing deployments keep their current bind address and need no migration.

- Assets read verified upstream inputs: `GET /api/v1/tasks/{taskId}/inputs/{inputName}?attempt=<n>&attemptId=<id>`, authenticated only by the task token and fenced to the current attempt like the callbacks (404 outside the token's tenant and workspace, 401 for a superseded attempt, 409 for a stale attempt identity or an attempt that is not dispatched or running). The run's accepted, frozen plan binds each input name, the upstream asset's canonical key in version 1, to an upstream task in the same run. Arco serves only that task's owner-verified (`Visible`) publication at the server-minted attempt key. An otherwise verified output at any other path is 422 `input_not_servable`. It checks the stored object's version, size and SHA-256 against the bound descriptor while reading it in bounded ranges, and sends nothing until all of it matched, with the checksum in `x-arco-input-checksum-sha256`. An upstream output that is not verified yet is 409 `input_not_visible` with `upstreamState` and `Retry-After` (retryable). An upstream that publishes no output (`publishes_output=False`) is 422 `input_not_published`. An upstream the task declares but the run did not select is 422 `input_not_in_run`; serving the latest verified materialization of an upstream outside the run is a follow-up. Any other name is 404 `input_not_found`. A publication over `ARCO_FLOW_TASK_INPUT_MAX_BYTES` (default 4 MiB, 1 byte to 256 MiB) is 413 with `limitBytes`, before any of it is read. A temporary storage failure is retryable 503 `input_storage_unavailable`. An object that no longer matches its verified descriptor is non-retryable 500 `input_integrity_mismatch`. Neither serves bytes or exposes backend diagnostics. Reads share the upload route's per-process permits (see Changed).
- The dispatch envelope carries the optional, versioned `inputs` (proto field 19, `WorkerTaskInputs`): `{"version": 1, "bindings": [{"name", "assetKey", "taskKey"}]}`, the accepted plan's bindings for the task. Runs with an accepted plan always carry it, even with no bindings; envelopes from older control planes and legacy runs omit it. Workers keep unknown binding versions opaque and only refuse them when the asset reads.
- The Python SDK worker runs assets with inputs. Each parameter after `ctx` typed `AssetIn["namespace.name"]` receives a lazy input whose `read()` fetches the upstream's verified output through the new route with the task token and returns a `pyarrow.Table` (`arco-flow[parquet]` extra); an unread input is never fetched. An unverified upstream output is tried up to five times, then fails the attempt as retryable. A 422 or 413 fails it as a non-retryable user error that names the input and the fix. `AssetIn["ns.name"].from_table(table)` builds inputs for local tests. The worker still holds no storage credentials. The SDK process proof (`crates/arco-flow/tests/sdk_worker_process_proof.py`) now runs two sources and a join that reads both, and an asset whose input publishes no output.

- `POST /api/v1/workspaces/{workspace_id}/backfills/{backfill_id}/resume` resumes supported paused backfills and rejects unsupported legacy shapes.

- Asset definitions can declare `publishes_output=False` for computation-only
  completion in manual, scheduled, sensor, and backfill runs and reruns.
  Worker-pull pilot assets without a native output must explicitly opt out; the
  default now retains the verified-output requirement instead of inferring an opt-out.
  Task responses expose `requiresVisibleOutput`.
- Automation runs freeze the deployed manifest and its task graph at acceptance.
- `POST /api/v1/tasks/{taskId}/logs` stores one active attempt's logs using its task token. The callback accepts 2 MiB of UTF-8 log content plus four framing bytes and returns 413 above that limit. Its concurrency limit is independent of output uploads (`ARCO_FLOW_TASK_LOG_MAX_CONCURRENT_UPLOADS`, default 2).
- Attempt-bound task output upload: `PUT /api/v1/tasks/{taskId}/output?attempt=<n>&attemptId=<id>` takes one Parquet file and is authenticated only by the task token. An upload is allowed when the completion callback would accept the resulting descriptor for the attempt: it is dispatched or running, it already succeeded with no publication bound (late publication), or it succeeded with that same publication bound (an identical re-upload returns the same immutable claim; owner evidence is not echoed). An attempt in `RETRY_WAIT` or with no executing attempt is refused, a documented subset of what completion records. Every refusal gets the callbacks' answer (401, 404 or 409). The rule is checked before the body is read, on fresh state immediately before the write, and after the write before the descriptor is returned. When the last check fails the descriptor is withheld, and the stored object is an orphan for collection (issue #532). Keys of the shape `outputs/{run}/{task}/attempt-*/part-*.parquet` (any ASCII case) are reserved for this route. Arco chooses the key `outputs/{runId}/{taskKey}/attempt-{attempt}-{attemptId}/part-00000.parquet` under the workspace root and writes it create-only through its own storage adapter. It returns the version-1 publication descriptor with the adapter's `objectVersion`, which the worker sends in its completion callback. The owner verifier is unchanged, and so is the completion callback except for publication paths that resolve into the reserved upload family (see the completion-callback entry under Changed). Identical re-uploads return the same descriptor, different bytes return 409, and storage errors return 500 without a descriptor. Bodies over `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES` get 413 with the limit in the error body (`limitBytes`). The default is 4 MiB, chosen to fit behind the narrowest common serverless front door. Each API process serves at most `ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS` uploads at once (default 8, 1 to 1024); further uploads get 503 with `Retry-After`. Plan for roughly `(cap + 8 MiB) x` that bound of memory per API process (96 MiB at the defaults). The maximum is 256 MiB, the verification limit, and values outside 1 byte to 256 MiB are rejected at startup. Raise the cap only as far as every proxy in front of the API accepts (`docs/guide/src/operations/deploying.md`). The storage access contract registers the new `flow-task-outputs` family, with read and create for the API.
- The dispatch envelope carries the optional `requiresVisibleOutput` (proto field 18, `requires_visible_output`), copied from the planned task. It tells workers whether success must carry a verified publication. Envelopes from older control planes omit it.
- The Python SDK worker publishes asset output. With the new `arco-flow[parquet]` extra (pyarrow), an asset that returns a `pyarrow.Table` or `pyarrow.RecordBatch`, directly or through `ctx.output(...)`, has its output written as Parquet, uploaded through the new route and reported with the returned descriptor. Runs of such assets now reach `SUCCEEDED`, and `arco-flow run --wait` exits 0. The worker holds no storage credentials. `crates/arco-flow/tests/sdk_worker_process_proof.py` covers this against the packaged API and dispatcher on a loopback S3 emulator, in the `Independent Integration Profile` workflow.

- ADR-045 phase P2 writers (no allow or deny decision changes). `WriteOptions::with_caller` carries the server-derived principal of every catalog create path: native routes (including the implicit `default` catalog a fresh-scope namespace create bootstraps), Unity Catalog, Iceberg, managed Delta allocation, and the legacy transaction service's `ApplyCatalogDdl` creates. Once a scope's format-capability marker is active and this binary meets its minimums (it writes format level 1), each of those creates records its principal as owner atomically with the object: in the same `control/v1` transaction as a version 2 record, or in the record of the single legacy ledger event (or transaction event) that creates it. After the marker, a request with a principal binds the replay record it creates to scope, principal, operation family and request digest: version 3 `control/v1` receipts (which record an audited `ReceiptLifetime`, never below 24 hours), legacy catalog idempotency markers (a stale-claim takeover keeps the binding), native adapter claims, legacy transaction-service claims, Iceberg multi-table transaction records (including a record lost to a create race), and native Delta commit keys in the placement-independent Delta replay index. Records written before the marker, durable-handle (frozen) transaction claims, Iceberg single-table commits and Unity Catalog Delta preview commits are not caller-bound; the last two have no caller-bound replay by design (ADR-045 section 7.2). A replay of a bound record by a different principal, or without one, gets the same `idempotency_conflict` as a reused key with another body. A native Delta commit validates the request and resolves the table's placement, then reserves its key, bound to its principal, before the coordinator commits or replays. It completes the reservation after a commit, or on retry when the durable receipt proves the same request committed. With the scope's new-format permit, a native Delta commit (whose client stages its own object) records the exact request fingerprint (idempotency key, read version, staged path and staged object version) with its reservation and in its receipt. Every request path that can recover such a commit left in flight holds the permit after the marker and writes the in-flight's own fingerprint into the receipt: native commits, Unity Catalog Delta preview commits, worker-pull publication and an applying operator root migration (Usage and event-stream tables refuse native client commits). Unity Catalog Delta preview commits stage on the server, so an identical retry re-stages the same bytes at a new object version: they record no exact fingerprint and replay through the payload hash. A present fingerprint must match and never falls back to a payload hash. A matching historical request hash that encodes the same exact fingerprint also lets the original caller settle the key after the staged object is deleted or recreated. Receipts without a fingerprint (written before this release or before the scope's marker) still require the staged payload and cannot settle the key without it. Otherwise it leaves the reservation pending: a refusal seen by one attempt is no proof that nothing commits under the key, and the Delta coordinator has no per-key terminal-failure state that could fence it, so no request aborts a key. A pending key is never reclaimed because of its age: the same principal's identical retry re-drives the coordinator, which is idempotent by key, and an identical retry that is refused again is 409 `DELTA_IDEMPOTENCY_KEY_UNSETTLED`, meaning a corrected request must use a new Idempotency-Key. Fenced cleanup of pending keys is follow-up work for ADR-045 P3 maintenance. A failed reservation or completion write is 503 `DELTA_REPLAY_INDEX_UNAVAILABLE`. When the table is gone, or its managed placement is gone while the catalog table remains, a completed key replays status only (`version` and `status: committed`, without `delta_log_path`), and a pending key is 409 `DELTA_COMMIT_OUTCOME_UNAVAILABLE`. Replay index failures are logged only through the diagnostic redactor. `ServerBuilder::managed_delta_storage` supplies an already-open managed Delta store instead of opening `storage.managed_delta_root`. While the table exists, the coordinator's receipt still answers the replay after the binding check; the index is not yet on the coordinator's own replay path. A create without a principal, including an implicit `default` bootstrap and a transaction create, stays unowned and records a best-effort `would_deny` (`owner_principal_missing`) through the decision-audit sink. A caller whose scope differs from the write's scope is refused as an invariant violation. **Rollback:** once a marker is published, objects, receipts and records written in the new formats are not understood by earlier binaries, so the scope is forward-only unless release 0 qualifies (ADR-045 D12).
- ADR-045 phase P2 reader formats (no decision changes). `arco_catalog::authz::formats` adds the per-scope format-capability marker (`manifests/format-capability-marker.json`, published with `DoesNotExist` and bound to the exact tenant and authority root plus minimum reader and writer levels) and the production activation check: no marker means old formats only, while a marker for another scope, an invalid marker or a binary below the minimums fails closed. A marker that cannot be read fails closed too, and is never treated as absent: the response is a 503 `FORMAT_MARKER_UNREADABLE` that names the key. A new-format write needs a `NewFormatPermit`: both an active marker for the exact scope and a binary whose compiled-in writer level is at least format level 1. Only the activation check issues a permit; it records the scope it was issued for, and code outside `arco-catalog` cannot construct one. Every consumer checks it against the scope it writes into, taken from the storage handle it writes: the snapshot writers and the ledger writers from their storage, and the legacy idempotency and Iceberg transaction stores from the `ScopedStorage` they are constructed over (`scoped`); a store without a scope refuses every write of a bound record. The Iceberg commit service and multi-table coordinator derive their governance and their transaction store from one scoped storage, so the two cannot disagree. So a binary that reads level 1 but writes level 0 writes no new format whatever the marker says, and refuses writes in a scope whose marker requires level 1 writers. The check runs on every catalog write path: `control/v1` mutations, legacy ledger appends, metastore governance appends, the legacy transaction service's claims, native Delta staging and commits, applying operator Delta root migrations, and UC Delta preview commits. It also runs when the native, UC and Iceberg request paths resolve the catalog authority, for reads and for writes. It runs before any durable effect: native keyed creates (catalogs, schemas, table registration) check it before their idempotency claim, write resolution and the lineage route check it before the legacy writer initializes (a lineage refusal is now the same 503, not a 500), and read paths use a constructor that never initializes or writes. A refusal is a 503 `CATALOG_AUTHORITY_UNSUPPORTED_FORMAT`. Iceberg keeps the spec `ServiceUnavailableException` type and status and starts the error message with the stable code (`CATALOG_AUTHORITY_UNSUPPORTED_FORMAT:` or `FORMAT_MARKER_UNREADABLE:`). Owned and bound state is new-format state, written only with that permit: an owned `control/v1` record is never rewritten, a ledger event that carries an owner is refused, neither the compactor nor the public snapshot writer publishes a snapshot with owned rows without a permit for its scope, and the public stores introduce a binding on a legacy idempotency marker or Iceberg transaction record only from a `PermittedBinding` whose permit covers the destination store's scope (the binding fields are private). A record a writer-level binary already bound is handled safely, with the store, not the caller, owning the binding: a store checks every caller-built replacement against the record it holds at the expected version, so a rewrite can only keep a binding byte for byte or introduce one with a permit, and never erases or changes one; a write that loses its race still reports the winner's version, or the empty version for a record deleted meanwhile (also between the store's read of its version and of its bytes). Every permit-free rewrite is built by the store from what it holds. The catalog idempotency store writes a finalize only as a named transition out of `InProgress` (committing the reserved entity, failing, or reserving an entity while none is reserved) and refuses any other edit, such as a reset start time or a swapped reservation. It takes a claim over only when the claim is stale and for the same request, and a bound one only for a claimant that shows the same binding with a permit for the store's scope; any other takeover gets a conflict that returns nothing about the claim, and a lost takeover race returns the winner only to a claim of the same request that may see it. An Iceberg stale `Preparing` transaction is aborted by `abort_stale_preparing`, which changes only its status; Iceberg's other rewrites of a bound record are the owning request's own transitions, with its permit. A create never writes a decoded binding, and nothing discloses one (a stale bound claim is never replaced by an unbound one, a bound stale transaction no longer wedges its tables, and the loser of a transaction create race gets the conflict instead of another request's result or progress). The Tier-1 ledger writers accept only payload types that declare their format level from their typed fields (`LedgerPayloadFormat`, sealed to this crate's event types), so an unclassified payload cannot be appended and an owned one needs a permit; the earlier owner-field name check is gone. The Tier-2 `EventWriter` admits each append the same way before it writes anything or allocates a sequence position, on the one serialization of the payload that it then hashes and publishes: the event type and version must be one this binary classifies (the Tier-1 DDL payloads and the materialization record), the payload is decoded into its typed form (a non-null field the typed form lacks is refused) and admitted at its level, and any other type or version is refused in every domain. Recovering a catalog transaction's event intent goes through the same typed admission at the publication point (and before the intent is rewritten): the stored event is decoded by its type and version, an unclassified type or non-null field is refused, and an intent this binary cannot write is left in place for a compatible writer. Mutation reads and scans inside `control/v1` transactions decode through the same version and owner checks as plain reads, so a future-version or inconsistent record is never read as current or rewritten. The bounded authority-8 receipt loader accepts only version 2. Readers now decode version 2 `control/v1` catalog, schema and table records with `ownerPrincipalId` (version 1 stays unowned, and any other owner and version combination fails closed), version 3 bound `control/v1` receipts, the nullable Parquet `owner_principal_id` column (written only when a row is owned, so pre-marker snapshots keep exactly their old columns; it is also added to the golden schemas), optional `binding` fields on legacy catalog idempotency markers, control-plane transaction claims and Iceberg multi-table transaction records, the placement-independent Delta replay index (`delta/replay-index/v1/`; pending, completed and aborted entries, with only completed entries reporting a committed version), and ledger-slot intents (`ledger/metastore-intents/`). Owners are carried through every legacy update and rename and through the `control/v1` Parquet projection. A bound record replays only for the same scope, principal, operation family and request digest. A request without a principal never matches a bound record, and every mismatch gets the existing idempotency conflict, which discloses no status. **Upgrade:** no new read grant is needed where the API and the compactor already read the workspace `manifests/` prefix, as the storage access contract requires for `catalog-domain-pointers`; otherwise grant them read access to each workspace's `manifests/format-capability-marker.json` before upgrading, or every catalog read and write fails with `FORMAT_MARKER_UNREADABLE`. Operators SHOULD also deny the runtime components create, overwrite and delete on that exact key: the contract now lists it under protected keys, excludes it from the API and compactor `manifests/` write grants, and its test fails when a write grant covering a protected key does not exclude it. The marker writer is compiled only with `arco-catalog`'s `format-marker-admin` feature (or in that crate's tests): only dev-dependencies enable it, and a contract test checks that the normal build of the binary packages, alone or together and with any of their own features, never selects it and that the release image builds only those packages with their own features. Test builds and a `--workspace --all-features` build (which turns on `arco-catalog`'s own features) do select it. Manifest listings skip the marker key. **Rollback:** binaries without these readers fail closed on version 2 records and version 3 receipts, and they ignore owners and bindings in the other stores, so a scope with a marker is forward-only unless release 0 qualifies (ADR-045 D12).
- Provider-neutral tenant-scoped decision-audit storage groundwork: acknowledged class A attempts, best-effort read and shadow batches with bounded priority shedding and loss counts, a read-back probe, and configurable retention defaulting to 400 days. Class B remains disabled; existing routes do not use this sink or change behavior.
- Decision-audit recovery and release-2 groundwork: linked attempt outcomes, effect reconciliation, bounded acknowledgement waits, best-effort shutdown and metrics, and scope-partitioned opt-in mutation decision group commit. Opt-in `control/v1` mutations commit their decision with the receipt and deliver it through the durable catalog projection intent. Version-2 decision payloads require deploying readers before enabling any writer. No existing route enables these paths.
- Root `docker-compose.yml` with digest-pinned S3 (MinIO-compatible), Azurite, and fake-gcs-server emulators, and a pull-request `Storage Emulators` workflow. It runs the S3 and Azure conformance suites and the fake-gcs-server subset with no cloud credentials. Live-cloud provider qualification runs in private operations tooling against the public `live_conformance` suites (`docs/guide/src/reference/storage-emulator-fidelity.md`).
- Container image `ghcr.io/daxis-io/arco`, published only from `daxis-io/arco` itself, for a signed `v*` tag push or a re-run dispatched from `main`, after the existing tag checks pass. Each job that can publish or sign carries that condition as a job-level `if:`.
  - **Build.** Each architecture (`linux/amd64`, `linux/arm64`) builds natively from exactly the commit whose tag signature verified, and refuses to run if the tag has since moved. Images are pushed with `GITHUB_TOKEN` and carry BuildKit `mode=max` provenance, and each is smoke-tested from the registry.
  - **Publish.** The multi-arch index is published only after both images' revision label and provenance name that commit. `scripts/release_image.sh publish-index` builds the index bytes itself and takes its digest from those exact bytes. It pushes the index by that digest, reads it back, pushes the tag and checks that the tag names it; only that computed digest is signed and recorded. An existing version tag is reused only when its bytes are identical, and is never moved. Re-running only the failed jobs reuses it; a full rebuild of a published tag fails closed. The release notes and the digests asset name the `ghcr.io/daxis-io/arco@sha256:…` reference to deploy, because the registry does not lock tags.
  - **Sign and attest.** The index and platform images are signed keyless through GitHub OIDC (cosign) and get GitHub build provenance and SPDX SBOM attestations. SPDX and CycloneDX image SBOMs, from a pinned and hash-checked Syft, are attached to the release with a digests file and a SHA-256 manifest.
  - **PR CI.** The `Container Image` pull-request workflow builds the image on both architectures without pushing. It proves the image runs as uid 65532 on a read-only root filesystem, answers `arco-api healthcheck`, refuses to start without its required settings, and yields SBOMs that list the Rust crates. It also runs the release's registry steps (`scripts/release_image.sh`) against a local registry (`docs/guide/src/getting-started/installation.md`).
- Opt-in `GOOGLE_*` configuration for the GCS adapter: with `ARCO_GCS_USE_ENV_CONFIG=true`, `GcsStorageBackend::new` reads the upstream builder's `GOOGLE_*` settings, such as `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT_KEY`, and `GOOGLE_PROXY_URL`. Without the opt-in, nothing changes: no `GOOGLE_*` variable is read, so an `external_account` `GOOGLE_APPLICATION_CREDENTIALS` file is still ignored in favor of the default discovery (the gcloud user credentials file, then instance metadata). With the opt-in, unauthenticated access (`disable_oauth`), `GOOGLE_ALLOW_INVALID_CERTIFICATES`, and plain HTTP fail construction unless the service-account key's `gcs_base_url` names a host outside `googleapis.com`, such as an emulator. `gcs_base_url` is validated at construction with the HTTP client's URL parser and must keep its meaning when a path is appended. It is refused if it contains control characters, surrounding whitespace, userinfo, a query or fragment, or an invalid port, or if it is not in canonical form apart from host case. One trailing `/` is removed, and a trailing root dot on the host is ignored for the production check. The key must be a JSON object with distinct field names, at most one key source may be set, and a key file is read once for every client. Non-UTF-8 values for the opt-in or a `GOOGLE_*` variable are refused. The bucket argument overrides `GOOGLE_BUCKET`, and the unprefixed `SERVICE_ACCOUNT` alias is not read.
- `arco_storage_object_store::ObjectStoreBackend` gains two opt-in builders for provider adapters (#499). `with_conditional_request_conflicts` reports a 409 Conflict on a compare-and-swap write as a failed precondition, and `S3StorageBackend` sets it. `with_generation_preconditions` answers a compare-and-swap token that holds no valid object generation as a failed precondition without sending the write, and `GcsStorageBackend` sets it.
- Graceful shutdown for every service binary (`arco-api`, `arco-compactor serve`, the Flow dispatcher, sweeper, timer ingest, automation reconciler and orchestration compactor, and `arco_flow_worker`):
  - On `SIGTERM` or `SIGINT`, one drain deadline starts, `ARCO_SHUTDOWN_TIMEOUT_SECONDS` later (default 30, 1 to 3600, validated at startup). A signal during startup abandons the startup.
  - Listeners stop accepting connections (`axum` and `tonic` graceful shutdown, including the API's gRPC listener), and in-flight HTTP requests and gRPC calls finish.
  - Background compaction and repair loops start no new cycle, including one whose tick is already queued on the compaction lock. A `POST /compact` that was answered 202 still runs.
  - A process that drains before the deadline exits 0. Crossing the deadline is a failure, and the status is fixed at 1 there, even if a critical section then finishes within the grace window. A watchdog thread exits the process after one best-effort stderr line (at most 100 ms of waiting) that counts in-flight requests per listener, background tasks and critical sections. One atomic, deadline-aware claim between the clean exit and the forced exit makes exactly one of them end the process. A `main` finishing after the deadline exits 1 even if the watchdog is late. A second signal exits immediately with status 1, also during the wait for critical sections and the response linger, and a blocked stdout or stderr never holds up any exit.
  - The service binaries arm this process exit. Library entry points (`Server::serve`, `arco_flow::service`) never exit the process.
  - `arco_flow_worker` treats an admitted dispatch as a critical section from before its `started` callback through its completion callback. The exit waits for it, up to `ARCO_SHUTDOWN_CRITICAL_GRACE_SECONDS` after the signal (default 60). New dispatches get 503 once shutdown begins. A hard kill still has the pre-existing partial-dispatch hazard.
  - `arco_control_store_worker` lets its current run finish before the same deadline. An abandoned run exits 1 and is resumed from its persisted job identity (`docs/guide/src/reference/configuration.md`).
- `arco-api healthcheck` and `arco-compactor healthcheck` subcommands probe the local `/health` (`--ready` for `/ready`) with a short timeout. They exit 0 when healthy, 1 otherwise, and 2 for invalid arguments, and need no `curl` in the image.
- Optional internal operations listener `ARCO_METRICS_ADDR` (off by default) in every service binary, serving `/metrics`, `/health` and `/ready`:
  - In `Posture::Public` it is the scrape path for API metrics, while the API listener keeps returning 404 for `/metrics`.
  - `ARCO_METRICS_SECRET` gates `/metrics` on it in every service, the Flow binaries included.
  - It answers until the process exits, with `/ready` at 503 during the drain.
  - Bind it to an internal interface only (`docs/runbooks/metrics-access.md`).
- `GET /ready` on the Flow service binaries: 200 while serving, 503 once shutdown has begun.
- `arco_api::server::Server::bind` and `BoundServer` bind listeners (port 0 allowed) and run under an explicit `arco_core::lifecycle::Lifecycle`.
- `arco_core::lifecycle` provides the shutdown token, the deadline watchdog, critical sections, tracked background tasks, in-flight request counters (a tower layer with the new `tower` feature) and the healthcheck probe. `arco_flow::service` wires the Flow binaries.
- `arco_flow::orchestration::compactor::OrchestrationManifestChainCycle`, `OrchestrationManifestChainLegacyRootLink` and `OrchestrationManifestPointerMissing`, the structured sources of the orchestration reconciler's manifest chain and missing pointer errors, each with `from_error` to recover it from an `arco_flow::error::Error`, plus `OrchestrationManifestChainCycle::revisited_hop_index` and `OrchestrationManifestChainHop` for each hop (#500).
- Alert rules for the metastore ledger head in `monitoring/alerts.yaml` (group `arco.metastore`), drilled by `monitoring/tests/metastore_ledger_alerts.test.yaml`. `ArcoMetastoreLedgerHeadBlocked` (critical) pages on one read of a ledger head refused with `slot_mismatch`, `age_unknown`, `settle_span_exceeded`, `reservation_unresolved` or `integrity_error` in the last 90 minutes, because these reasons do not clear on their own. It stays firing while refusals recur less than about 90 minutes apart, so a wedged workspace that is read rarely, for example by an hourly job, still pages, and it resolves about 90 minutes after the last refusal. `arco_catalog::metrics::register_metrics`, which the API calls when it starts, creates every `operation="latest_watermark"` series of `arco_metastore_ledger_rejections_total` at 0, because `increase()` cannot see the increment that creates a series: without them, each API replica's first refusal would go unseen, and a workspace read hourly across several replicas could take hours to page. A refusal that no scrape records, before Prometheus first scrapes a replica or after it last scrapes one (shutdown, crash or scale-in), is still missed, and the page then fires on the next refusal that a scrape records. Each API replica must be scraped as its own target with a unique `instance` label: `increase()` reads the drops of a series that alternates between replicas as counter resets and its rises as increases, so once any replica has refused, the page would fire with no new refusal and not resolve (`monitoring/README.md`). The runbook shows how to confirm that a repaired workspace has recovered while the page still fires, and why the page is not silenced: it has no workspace label, so a silence would also hide other wedged workspaces. `ArcoMetastoreLedgerHeadSettlementStalled` (warning) fires when `in_flight`, `settle_race` or `storage_error` refusals continue for 15 minutes at most about 4 minutes apart (the 5-minute window less one scrape interval, at a 1-minute scrape); occasional refusals, which clear on their own, raise nothing. `ArcoAuthzPermissionViewUnavailable` (warning) fires when Unity Catalog requests keep denying closed in the same way because their compiled permission view cannot be resolved. On Unity Catalog routes it also covers head reads that fail before settlement, which record no ledger refusal, but only while those denials continue at the same rate: a rarely read workspace whose watermark marker does not parse raises no alert. The native Delta and managed-root routes do not count those failures, so a deployment without the Unity Catalog facade has no alert for them. Each rule sums across workspaces and API replicas, and `docs/runbooks/metastore-ledger-head.md` names the logs that identify the workspace. `docs/runbooks/metrics-catalog.md` documents the three metastore ledger metrics, their label values and which alerts use them.
- The ADR-045 authorization model library in `arco_catalog::authz`: typed securable references and chains (`securable`), the V2 privilege model with classes, the applicability table and the new `CREATE_CATALOG` and `CREATE_SCHEMA` privileges (`privileges`; the previous rule stays as `Privilege::legacy_implies`), the typed permission index (`compiler`), principal admission with identity binding, the chain rule and the stale-deny re-read (`decision`), visibility and response classification (`visibility`), operation requirements with server-managed placement, placement and source admission (`access`), and `CatalogAuthorizer` with `Enforce`, `Shadow` and `Transition` modes (`enforce`). No route calls it yet. Only the typed index recognizes the two new privileges: today's compiled permissions still ignore grants that name them, so permission listings are unchanged.
- Add a provider-neutral storage access contract: the object families each deployed component reads, creates, overwrites, deletes or lists, by root and key prefix, with the configuration gates and the conditional writes (create-if-absent, compare-and-swap on a version token) it relies on. It ships as a guide page (`docs/guide/src/reference/storage-access-contract.md`) and a machine-readable fixture (`storage-access-contract.v1.json`), both rendered from a hand-maintained registry that an xtask test checks against code anchors, the longest-prefix ownership rule and every listing. Create, overwrite, delete and list are normative; call sites the registry does not list are a known limitation, and the opt-in worker-pull pilot is not modeled yet. Reads are non-normative, and the page maps operations to S3, GCS and Azure permission concepts without policies.
- Bounded owner table reads, enabled with `ARCO_UNITY_CATALOG_ENABLED=true` and `ARCO_UNITY_CATALOG_TABLE_READS_ENABLED=true`: `POST /api/2.1/unity-catalog/extensions/table-descriptors/{table_id}` and `POST /api/2.1/unity-catalog/extensions/table-reads/{table_id}` describe and return one cataloged Parquet object of at most 8 MiB or, with an explicit `delta_version`, a pinned snapshot of an Arco-managed Delta table as a verified JSON bundle. Snapshot IDs bind the authenticated tenant and workspace, the catalog table fingerprint and the exact content; current table `SELECT`, storage governance and the metastore watermark are rechecked before disclosure, and no storage credentials are issued. The Delta profile covers managed S3 tables with reader/writer protocol 1/2, versions 0 through 15 and committed `arco.content.sha256` data-file digests; other features fail closed. Pinned reads need coordinator log digests from version 0 onward, and only commits made after this change record them, so a table with versions committed before the upgrade returns 409 `delta_read_commit_identity_unavailable` (#464).
- Workspace event streams: `POST` and `GET /api/v1/event-streams/{streamId}/events` append and read events for operator-approved, versioned schemas that `ARCO_EVENT_STREAM_BINDINGS` binds to managed Delta tables. Each append commits one Delta version and returns its finalized `commitVersion`; replaying the same `sourceEventId` and body returns the original receipt, and a changed body returns 409. Producers need table `MODIFY` and readers table `SELECT`, and reads verify the finalized log and Parquet bytes at a published watermark. `ARCO_ACTIVITY_TABLE_BINDINGS` defines the `query-activity` stream (`logfood_v1` profile), which the Unity Catalog facade also serves at `/api/2.1/unity-catalog/extensions/activity-events` (#468).
- Event stream pins and hourly Usage: `POST /api/v1/event-streams/{streamId}/pins` issues a durable `pinId` for one published version, and `GET /api/v1/event-streams/{streamId}/events?pinId=<pin-id>` pages at that pin. With `ARCO_USAGE_TABLE_BINDINGS`, `POST /api/v1/usage/hourly` publishes a verified Flow attempt's Parquet artifact as one Delta replacement per workspace and UTC hour and returns the original receipt on replay; `GET /api/v1/usage/hourly` reads a fixed Usage version, and `GET /api/v1/usage/hourly/receipt` returns a finalized receipt. The publisher needs table `MODIFY` and readers table `SELECT` on the Usage table. Publication reads `streamPinId`, `hourStartMs` and `transformSha256` from the execution payload in the manual Flow run's accepted plan (#471).
- Managed Delta allocation: with `ARCO_MANAGED_DELTA_ROOT` set to an S3 bucket and prefix, `POST /api/v1/managed-delta/ensure` creates `turntable.verification.managed_delta_fixture` at an Arco-selected location under the workspace's approved managed root, records the provisioning fingerprint and binds the placement to the table incarnation. A retry with the same `operation_id`, `owner` and `provisioning_fingerprint` returns the same table; the owner must be the authenticated principal and needs `CREATE_TABLE` on the schema. Catalog and coordinator state stay in catalog storage, and Delta logs and data live under the analytical root (#475).
- Managed root approval: `PUT` and `DELETE /api/2.1/unity-catalog/storage-governance/managed-roots/{root_id}` (current metastore `MANAGE`) approve the configured workspace prefix under a canonical UUIDv7 root ID and revoke that exact root incarnation. Both record the change in the metastore ledger and publish the storage-governance projection before returning. A workspace has at most one active managed root, and tables bound to a revoked root stay blocked (#476).
- Managed storage probe: `POST /api/v1/managed-delta/storage` checks the approved analytical root with a conditional write, metadata read, payload read and cleanup under one key per UUIDv7 `operation_id`, behind the same `CREATE_TABLE` check. A read that misses because an overlapping probe removed the key is retried; after three misses the route returns 503 `MANAGED_STORAGE_PROBE_BUSY` with `Retry-After: 1`, and corrupt content or other storage errors fail immediately (#474).
- Governed catalog read profile: `ARCO_GOVERNED_CATALOG_READ` (one tenant, one workspace and 1 to 64 approved table UUIDs) runs the API as an HTTP-only reader. It serves `/health`, `/ready` and `/version` and, under the UC mount prefix, `GET /extensions/tables` discovery for current table `BROWSE` or `SELECT` plus the table-descriptor and table-read extensions; both extensions require `SELECT`, and a read returns bytes only for a matching `expected_snapshot_id` pin. Startup requires an S3 bucket on the legacy catalog authority, a JWT issuer and audience, and debug mode off. Every other route, including allocation, storage probes and credential vending, returns 404, and each disclosure emits an audit record linked to the returned pin. The profile adds the `BROWSE` table privilege (#473).
- Direct table `SELECT` administration: with the Unity Catalog facade enabled, `PUT` and `DELETE /api/2.1/unity-catalog/extensions/table-select-grants/{table_id}/{principal_id}` grant and revoke direct table `SELECT` for an active user, service-principal or workload principal in the workspace metastore. The caller needs current table `MANAGE`; both methods return 204 after the current metastore projection is published, an authorized repeat in the same grant state appends no second grant event, and concurrent changes or inconsistent direct grant records return 409. Granting to a group or external-subject principal returns 501, as does any request in a workspace on the `control/v1` catalog authority, and the governed read profile does not serve the route (#477).
- Operator root migration for Delta coordinator state written before root binding, including every table committed by 0.3.0: `POST /internal/delta/tables/{table_id}/root-migration`, mounted with the control-store operator routes (`ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS`, never in a public posture) and limited to callers in `ARCO_CONTROL_STORE_OPERATOR_GROUP`. It resolves the table's root as native commits do, then verifies every committed version from 0 with a paged listing (up to 1,000,000 versions per call), requires that no log exists beyond the head, and checks recorded log digests. With `relocate_legacy_logs` it copies versions that 0.3.0 Unity Catalog preview commits left only under `tables/{table_id}` to the registered root, create-only. It finalizes an expired reservation through normal recovery, and clears an unrecoverable one only with `abandon_unrecoverable_inflight` and only when no log or receipt exists for it. Then it binds `table_root` with one compare-and-swap. A dry run, the default, writes nothing, and a re-run continues after a partial apply; the runbook sizes the request timeout so that an apply that relocates logs finishes in one call. An apply emits a control-store mutation audit record immediately before its first write and a second one, naming what changed or that it failed, when it returns, so a call cut off by a timeout or a disconnect while it may have been writing is still recorded. Event-stream and Usage tables must resolve to `tables/{table_id}`. The migration never creates log digests, so tables committed without them, including every table committed by 0.3.0, stay ineligible for pinned reads. `docs/runbooks/delta-coordinator-root-migration.md` covers the drained cutover from 0.3.0, the operator token, the refusal codes and the known limits.

The table-read, event-stream, Usage, activity-event and governed-read surfaces stay off until they are configured through `ARCO_UNITY_CATALOG_TABLE_READS_ENABLED`, `ARCO_EVENT_STREAM_BINDINGS` or `ARCO_ACTIVITY_TABLE_BINDINGS`, `ARCO_USAGE_TABLE_BINDINGS` or `ARCO_GOVERNED_CATALOG_READ`, and event streams and Usage also stay off in debug mode. The managed-delta allocation and storage-probe routes are mounted by default and return 503 without `ARCO_MANAGED_DELTA_ROOT` (the probe checks `CREATE_TABLE` before the root); managed-root approval (`PUT`) also needs that root, while revocation (`DELETE`) does not. These surfaces authorize from metastore principal, catalog-object and grant records. The owner API above writes direct table `SELECT` grants for a caller that already holds table `MANAGE`, but no production API writes principal or catalog-object records or `MODIFY`, `CREATE_TABLE` or `MANAGE` grants yet (UC `PATCH /permissions/{securable_type}/{full_name}` still returns 501), so every one of these checks, including that API's own `MANAGE` check, denies every caller until those records exist. `docs/guide/src/reference/table-read-extension.md` documents the read, event stream, Usage, managed-root and table `SELECT` contracts.

### Changed

- The API now rejects uppercase letters in tenant and workspace IDs from JWT
  claims and debug headers. Send the canonical lowercase IDs when issuing
  tokens or setting headers.
- **Table authorization on native and Unity Catalog routes (ADR-045):** table
  reads, listings and table DDL are now enforced against the
  scope's compiled grants on both surfaces through one shared rule
  (`arco_catalog::authz::object_access`). A principal without the required grants gets
  `403` for DDL and `404` for a hidden table, which is the same answer as a
  missing one. Table DDL and reads now also require `USE_CATALOG` and
  `USE_SCHEMA`. A missing or stale permission view fails closed with `503`.
  Governed discovery (`/extensions/tables`) keeps its existing predicate in this
  slice.
  Clients that relied on authentication alone must receive grants, or metastore
  `MANAGE`, before they can read or change tables.
- **Browser snapshot URLs:** Workspace members who rely on membership or
  table grants alone can no longer mint URLs for `catalog`, `lineage` or
  `search`. Administrators must grant metastore `SELECT` to principals who
  need these workspace-wide snapshots. Metastore `MANAGE` satisfies this
  check under the current compiler, but ADR-045 section 10.4 will require
  explicit `SELECT` even for administrators. Access to `executions` is unchanged.
  This change does not affect `/api/v1/lineage/*` or `/api/v1/catalog/inventory`.
- **Table authorization on the transaction routes:** `ApplyCatalogDdl` and the
  catalog participants of `CommitRootTransaction`, over HTTP and gRPC, now apply
  the same rule as the native table routes. Registering a table needs
  `CREATE_TABLE` on its schema, and updating or dropping one needs `MANAGE` on
  the table, each with `USE_CATALOG` and `USE_SCHEMA`; metastore `MANAGE`
  satisfies them. The check runs before an idempotency key is claimed or an
  earlier outcome is returned, and a root checks every catalog operation before
  any participant runs. A retry is checked on the table its earlier attempt was
  for. A caller without the authority that a used key records gets the `403` of an
  unused key, or `409` as for any used key if they may make the change that they
  send. Neither tells them about the earlier transaction. A refusal is `403` (`PERMISSION_DENIED` on
  gRPC), and a catalog operation without a principal is refused. An update or
  drop binds the table ID it was authorized on, and gets `412`
  (`FAILED_PRECONDITION`) if the name refers to another table at commit.
  All transaction lookups require a canonical ULID. An empty ID now returns
  `404` instead of `400`, and a record that cannot be decoded returns `404`
  instead of `500`. `GetCatalogTransaction` and `GetRootTransaction` return
  `404` (`NOT_FOUND`) without a principal or the required grants. For catalog
  attempts, roots with a catalog operation, and root attempts without a
  receipt, callers without metastore `MANAGE` receive `404` if the claim is
  missing, lacks a recorded scope or has been replaced by a retry. This
  includes aborted orchestration-only roots whose claims were replaced and
  unfinished roots with legacy claims.
  An unavailable permission view returns `503` (`UNAVAILABLE`) for valid IDs
  with a principal, including missing transactions. Native and transaction
  update and drop denials and Unity Catalog table delete denials preserve the
  authorization reason without naming the required privilege or object type.
  Creating a catalog or schema and renaming a table need the grants listed in
  the next entry. A `control/v1` scope keeps
  its existing `503`, which a root with a catalog operation now returns before it
  claims its key. Durable transaction handles, which no route exposes, refuse
  catalog operations until they have a permission model and a caller.
  **Upgrade note:** the rule is enforced completely only once every older server
  replica is drained. After a rollback, older binaries can read the new records
  but do not enforce these grants or preserve `catalogScope`.
  An update or drop that an older version claimed, and whose table its recorded
  event does not identify, can be retried on that key only by a metastore
  administrator. Other callers use a new key.
- **Catalog and schema authorization on every route:** creating, updating,
  renaming and dropping catalogs and schemas is now enforced on the native,
  transaction, Unity Catalog and Iceberg REST routes, with the rule that the
  table routes use. Creating a catalog needs `CREATE_CATALOG` on the metastore;
  creating a schema needs `USE_CATALOG` and `CREATE_SCHEMA` on its catalog;
  changing or dropping either, also with `force`, needs `MANAGE` on it.
  Renaming a table needs `MANAGE` on the table and `CREATE_TABLE` on its schema.
  Setting a catalog or schema `storage_root` also needs metastore `MANAGE`.
  Renaming a catalog or schema also needs the right to create the new name,
  because grants stay on a name: revoke them when a name is given up.
  Metastore `MANAGE` satisfies every rule, and today only it can create a
  catalog, because compiled permissions do not read `CREATE_CATALOG` and
  `CREATE_SCHEMA` grants yet: such a grant is accepted and has no effect. The
  creator of an object gets no `MANAGE` on it unless a metastore ledger record
  names them as owner. Unity Catalog catalog and schema reads show
  `properties` and `storage_root` only to a caller with `MANAGE` on the object.
- **Schemas with a dot in a name:** schema `b.c` of catalog `a` and schema `c` of
  catalog `a.b` shared one object ID, so a grant on one applied to the other.
  **Upgrade note:** grants on a schema whose own name or catalog name has a dot
  stop working. Record them again under the
  [new ID](docs/guide/src/reference/catalog-privilege-matrix.md#principles).
  Other IDs do not change.
- **Delta commits need usage grants:** staging and committing through
  `/api/v1/delta`, allocating and probing managed Delta storage, and the Unity
  Catalog Delta preview routes use the same rule as other table routes.
  **Upgrade note:** before upgrading, grant `USE_CATALOG` and `USE_SCHEMA` to
  every principal that has only `MODIFY`, `SELECT` or `CREATE_TABLE` there,
  including the principals of worker-pull runs. A metastore administrator is now
  allowed. A caller without the grants gets `403` also for a table that does not
  exist or has another format.
- **Retries of Iceberg registration and of drops:** a failed registration rolls
  back only the table it registered, a keyed retry returns that table, and
  `overwrite` no longer replaces a table of another format. A key that the
  registration would refuse drops nothing. `overwrite` is still two commits, a
  drop and a registration: if the server stops or the registration is refused
  between them, the old catalog entry is gone. Its files stay and can be
  registered again with a new key. On `control/v1`
  scopes a keyed drop through the Unity Catalog and Iceberg routes, and a keyed
  Unity Catalog delete of a catalog or schema, succeeds again after a lost reply.
- **Iceberg REST authorization:** these routes checked only the workspace. They
  now apply the same grants. Listing and `HEAD` show visible tables, loading a
  table or its credentials needs `SELECT` or `MODIFY`, and a commit needs
  `MODIFY` on every table in it. A registration that overwrites also needs
  `MANAGE` on the table it replaces. **Breaking Rust API:** an `IcebergState`
  refuses catalog requests until `with_object_authorizer` is called.
- **Table locations are fixed at registration:** `UpdateTable` with a `location`
  is refused with `400` on the transaction routes, and `RegisterTable` there now
  validates its location against governed storage as the native routes do.
  Table grants follow the table ID, so a movable location let the owner of one
  table read the files of another.
- **Two tables cannot share files:** creating or registering a table whose
  location equals, contains or is inside the location of another table is
  refused with `409`, on every route, and so is an update that would have the
  same effect through a new format. For Delta and Iceberg the bucket does not
  count, because their services read the path inside the workspace. Tables that
  already overlap keep working, and
  `arco-api list-overlapping-tables TENANT WORKSPACE` lists them. **Upgrade
  note:** after an Iceberg table is renamed, a new table with its old name
  needs an explicit location, because the default one is still in use.
- **A new table location has one plain form:** `scheme://bucket/folder` or a
  path in the workspace. Unnecessary or invalid escapes, control characters,
  users, ports, queries, fragments, empty or dot segments, text that is not in
  Unicode form C, HTTP addresses, unknown schemes, the root of a bucket and
  another workspace's prefix are refused with `400`. Stored tables with such a
  location keep working and still count as owners of their files.
- **Iceberg path properties stay inside the table:** a commit can change a
  `write.*.path` property only to the table's location as it is stored, or to
  that text followed by a folder. Another spelling of the same folder is
  refused. The rule now includes `write.object-storage.path`,
  `write.folder-storage.path` and `write.files.path`. Declare a separate path
  when the table is created. File paths inside Iceberg metadata are not checked:
  isolating data files still needs storage credentials limited to one table.
- **First administrator:** `arco-api grant-first-admin TENANT WORKSPACE OPERATOR
  --principal ID` makes the first metastore administrator of a workspace whose
  ledger protocol is not active. It uses the server's own rule for who is an
  administrator, republishes storage governance where that is configured, and
  records success and refusal in the durable audit. **Upgrade note:** run it,
  or make sure that an administrator exists, before upgrading. Without one
  every catalog change is refused. Drain older replicas, which do not enforce
  these rules.
- **Breaking Rust API:** `BackfillController::reconcile` now takes
  `LedgerFreshness`, and `BackfillController::with_defaults` no longer accepts
  a compaction-lag argument. Update callers to supply the ledger-cut witness.
  Backfill automation admits at most one batch per published cut. A batch
  appended before compaction can be folded by repair after a newer cut admits
  another batch, so this is not a contiguous-frontier capacity bound. The
  compaction lock remains bucket-wide. Another workspace's writes can defer
  planning, so one workspace per bucket is the supported dogfood topology
  until the D1 per-workspace lock production gate lands.
  `ARCO_FLOW_BACKFILL_CAS_RETRIES` sets retries per planning or admission
  phase (default 3, range 0–16). For remote compaction, upgrade all Flow
  compactor replicas before the automation reconciler. Repair relies on the
  fenced-empty epoch stamp from #548 and on fenced writes skipping snapshot
  IDs left behind by a failed pointer publication. If a same-fence retry skips
  its twin's snapshot and loses the pointer CAS, it can acknowledge the
  selected batch as visible. Persisted mode retries a lost pointer CAS after a
  skip before falling back to a persisted-only acknowledgement. Backfill attempts that remain stale after the
  repair check increment `arco_flow_backfill_cas_total{outcome="stale_unrepaired"}`.
  Automation checks the verified-output barrier once before reading its planning cut.
  A remote compactor without the refresh route keeps new plans on legacy semantics
  until the marker is visible. Conditional appends carry the frozen events’ fold requirements.
  If backfill recovery is refused and releasing the compaction lock also fails,
  the reconciler returns the refusal and logs the release error.

- Lifecycle callbacks now distinguish a superseded or expired worker lease from
  an invalid task token. Workers can inspect the optional `reason` on 409/410.
  A completion dropped by expiry returns 409, including when expiry wins during
  the request. An exact replay of an accepted completion returns 200 even after
  a retry starts. A heartbeat on a finished attempt in retry wait returns 410.
  Existing workers should stop on lease loss. The Python push worker also stops
  publishing after cancellation or its local deadline and retries uncertain
  completion delivery with the original report. Rust callback error struct literals
  need `reason: None` for other errors. The protobuf mirror adds optional field 9.

- **Flow compactor migration:** replace `POST /rebuild` with
  `POST /legacy/salvage-rebuild`, rename `rebuild_manifest_path` to
  `salvage_manifest_path`, and update the request metric label from `rebuild`
  to `salvage_rebuild` for that endpoint.

- Raised the supported Rust toolchain and workspace MSRV to Rust 1.95.

- **BREAKING for orchestration transaction clients:** Standalone orchestration batches and root orchestration participants accept only `RunCancelRequested`. Use `POST /api/v1/workspaces/{workspace_id}/runs` or the automation APIs instead of submitting `RunTriggered` or `RunRequested`. Submit task lifecycle facts through the task-token callback routes. The event key must be `cancel_req:{run_id}`. The API sets `requested_by` from the authenticated principal and derives ledger time from the canonical ULID. At first admission the ULID may be up to 300 seconds old and up to 10 seconds ahead by default. These limits are configurable with `ARCO_ORCHESTRATION_EVENT_ID_MAX_SKEW_SECS` (1–300) and `ARCO_ORCHESTRATION_EVENT_ID_MAX_FUTURE_SKEW_SECS` (1–29). Matching retries and newly validated staged handles do not recheck the clock window. New cancellation transactions return 404 for unknown runs and 409 for terminal runs, without writing a transaction. **Drain in-flight direct and root orchestration transactions before upgrading.** The request hash now includes the ULID-derived timestamp and authenticated actor, so pre-upgrade claims cannot reliably be retried or repaired. `RunTriggered` and `RunRequested` now return 400, and reusing an idempotency key under a different principal returns 409. Restage pending orchestration handles created under older admission rules in a new handle. Previously published histories fold as before.

- **Rust API:** `WorkerDispatchEnvelope` now has a public `inputs` field. Rust callers constructing the envelope with a struct literal must set it (use `inputs: None` if there are no bindings).

- **Python SDK worker behavior:** an asset with parameters after `ctx` no longer fails with "assets with dependencies are not supported by the minimal worker". Each `AssetIn["ns.name"]` parameter is supplied as a lazy input. A parameter that is not an `AssetIn[...]` and has no default fails the attempt as a non-retryable `USER_CODE` error that names it. `AssetIn` still refuses direct instantiation.
- **Shared transfer permits:** `ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS` (default 8) now bounds task output uploads and task input reads together, so both stay within one memory budget per API process: roughly `(max(ARCO_FLOW_TASK_OUTPUT_MAX_BYTES, ARCO_FLOW_TASK_INPUT_MAX_BYTES) + 8 MiB) x` the bound (96 MiB at the defaults). A read over the bound gets 503 `input_capacity_exhausted` with `Retry-After`, which the Python worker retries. Migration: no default changes. If you raise `ARCO_FLOW_TASK_INPUT_MAX_BYTES` above `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES`, size API memory by the input cap; if many tasks read inputs at once, raise the bound so uploads are not starved.

- Flow lease expiry is checked against the observed running attempt and row
  version when folded. A heartbeat or completion accepted first wins; a retry
  can overlap an expired attempt, so execution is at least once.
  Callbacks from an expired attempt are acknowledged but ignored by the fold
  until Stage 1b; a late success after an accepted expiry no longer wins and
  the task re-runs. Use stable run + task + operation idempotency keys for
  side effects, never `attempt_id`. The 30-second clock-skew budget is one-sided:
  it limits how far the reaper clock may be ahead of the heartbeat receiver.
  Upgrade all state readers before setting `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY=true`
  on the compactors. Leave it off on controllers that use a remote compactor.
  The next publication through a ready compactor selects the permanent
  `lease_expiry.v1` marker, so a new run or a new manifest deploy activates an
  otherwise idle, provisioned push workspace. With in-process compaction, the sweeper can publish
  the marker itself after readers are upgraded. A completion that was saved but
  never published can still be expired. v0.3.0 and older releases do not support
  the marker. See the
  [split-services cutover runbook](docs/runbooks/split-services-cutover.md).
  Once the marker is visible, heartbeat writers emit server heartbeat version 2,
  which folds timestamps monotonically. Events without the version retain their
  original overwrite behavior on replay. Dispatch creations and expiry proposals
  default to at most 100 per activation, configurable through
  `ARCO_FLOW_DISPATCH_BURST_CAP` and `ARCO_FLOW_MAX_REAPS_PER_ACTIVATION`.
  New task-related deltas merge in selected-chain order, while older deltas
  retain row-version ordering. The marker is sticky, so an older compactor
  fails closed until a capable version is restored. The new counters are
  `arco_flow_lease_expiry_refresh_failed_total`,
  `arco_flow_lease_expiry_precondition_failed_total`,
  `arco_flow_lease_expiry_limit_total`, and
  `arco_flow_unknown_event_folds_total`.
- Retry timers wait until the task's persisted retry deadline before emitting
  a dispatch request. Late timer requests cannot shorten an expiry retry.
- **Behavior change for new Flow runs:** a run's selected partition key now
  reaches only partitioned assets that accept it. Manual runs no longer stamp
  the key on unpartitioned upstream or downstream tasks added by
  `includeUpstream` or `includeDownstream`. Those tasks are planned and
  dispatched without a key (no `partitionKey` in the envelope), and the run's
  key creates no `partition_status` row for them. A row can still appear if a
  worker reports a physical Delta partition (`deltaPartition`) in the task
  output; it is keyed by that reported value. **Breaking:** a plan with a
  partitioned asset that does not accept the key, such as a differently
  partitioned upstream, is now rejected with `400` (automation:
  `RunRequestRejected` for that request) instead of carrying a key that asset
  cannot name. Manual runs and automation share this planner. A new rerun
  validates every inherited key against the task's frozen partition
  declaration. It drops the key from unpartitioned assets and rejects, with
  `400`, a key a partitioned asset does not accept or a keyed task whose
  declaration cannot be recovered. A time string accepted before the cutoff
  stays valid. A retried rerun request with an existing reservation still
  returns its frozen rerun. Accepted plans are frozen, so runs and reruns
  accepted before this change recover and fold unchanged. **Migration:** a
  worker or `partition_status` reader that took a run's key from an
  unpartitioned upstream task must read it from the partitioned task instead.
  Requests that pull a differently partitioned asset into a partitioned run,
  or rerun a pre-upgrade run that stamped such a key, must select that asset
  in its own run.
- **BREAKING for Flow backfills and automation:** Pre-upgrade backfills with
  legacy chunks or unpinned range/filter selectors finish any in-flight runs,
  then fail once with `legacy_shape_unsupported/<reason>`. Inspect them using the
  workspace backfill list, get and chunks routes and recreate affected backfills.
  The API has no pause, cancel, or `retry_failed` routes. It lets already started
  legacy runs finish but never starts another legacy-chunk request.
  `RunRequestRejected`, `BackfillLegacyRejected`, and `BackfillPlanningFailed`
  record planning failures in the ledger. Backfill list/get and chunks responses
  expose optional `failureReason` fields on backfills, chunks, and partition runs.
  If a redeploy invalidates the asset or partitioning for an entire pinned
  range or filter, the backfill fails once instead of rejecting each partition.
  Unresolved automation requests use the server-minted event ID time for the
  grace period (`ARCO_FLOW_ORPHAN_REQUEST_GRACE_SECONDS`, default 30).
  Backfill creation returns 400 for invalid manifest metadata and 503 for
  storage failures.
  New backfills require a deployed manifest and canonical explicit partition keys.
  `maxConcurrentRuns` limits active partition runs rather than chunks. A chunk
  `runKey` is a versioned prefix, `runId` is absent, and `partitionRuns` lists
  the per-partition run keys and IDs. Automation uses the manual trigger default
  and does not include unselected upstream assets. `RunRequestProcessor::reconcile`
  was removed; Rust callers must await `reconcile_accepted` with scoped storage.
  Inspect backfill states and reasons through the workspace backfill API, deploy
  a manifest, and recreate affected backfills with canonical keys. Rollback to the
  previous release is unsupported while new-shape backfills remain active.
  Monthly and yearly time partitions use window-start `d:YYYY-MM-01` and
  `d:YYYY-01-01` keys, respectively.

- Catalog writes made with an authenticated principal now record that principal, rather than `api:{tenant}`, `api:{tenant}:transaction:{tx}`, `uc:{tenant}` or `iceberg-api:{tenant}`, as the `control/v1` audit actor and as the `source` of legacy ledger and transaction events, including the legacy transaction service's (ADR-045 section 4.4). The Iceberg request context gains a `user_id` that only the hosting server's authentication middleware sets.
- **BREAKING for worker-pull pilot operators:** redeploy pilot manifests with
  `publishesOutput: false` on every asset without a native Delta `io`. Previously
  accepted runs are unaffected. Re-posting an old pilot manifest with the same
  idempotency key returns 400 because validation precedes the idempotency lookup;
  redeploy the corrected manifest with a new idempotency key. Otherwise, manifest deployment and `POST /runs`
  reject the asset with `worker-pull pilot assets without a native Delta output
  must declare publishesOutput: false`. This declaration enables computation-only
  completion for manual runs and reruns. Non-pilot automation also honors this
  declaration; the worker-pull pilot does not support automation.
- **Python SDK worker behavior:** when the dispatch envelope says a task requires a verified output, an asset that returns `None`, a non-pyarrow value (pandas and polars frames included) or a table with no columns now fails its attempt. The failure is a non-retryable `USER_CODE` error whose message names the asset and the fix. Before this change, such a run was reported `RUNNING` forever and `arco-flow run --wait` never returned. An upload rejected for size (413) is also non-retryable, and its error gives the limit and the Parquet file's size. Other upload failures are retryable `INFRASTRUCTURE` errors. Migration: return a pyarrow Table or RecordBatch from these assets and install `arco-flow[parquet]` where the worker runs. When the envelope marks the output as not required, the worker never uploads or sends a descriptor, even for a returned table, and logs that the table is not published. An envelope that omits the field (an older control plane) publishes a returned table when it can and otherwise completes without one. Busy uploads (503 or 429 with `Retry-After`) are retried up to five times. A 409 saying this attempt can no longer publish (`publication_already_bound`, `task_already_terminal`, `attempt_already_completed`, `attempt_not_active`, or an attempt mismatch) is reported as non-retryable. Other 409s, such as `output_conflict`, stay retryable. `arco-flow run --wait` now prints a non-successful final state as an error.
- **Completion callback:** only publications whose `objectPath` resolves into the reserved task output keys are newly constrained. Resolution follows the object-store adapter's `object_store::path::Path::from` (locked object_store 0.11.2): empty segments are dropped, `.` and `..` are encoded, and control, non-ASCII and reserved characters are percent-encoded. The reserved keys are `outputs/{run}/{task}/attempt-*/part-*.parquet`, with the fixed literals matched in any ASCII case. Such a path must be written canonically (otherwise 400) and must be exactly the completing attempt's own key (otherwise 409); both checks run before verification. This means an upload orphaned by one attempt can never be bound by another, even through an alias spelling. Every other publication path, including non-ASCII or `~` paths and replays of already-accepted completions, is handled exactly as before, and the verifier is unchanged. Migration: workers must not publish their own outputs under keys that resolve into `outputs/{run}/{task}/attempt-*/part-*.parquet`. General path binding for every publication is deferred (A-2c).
- **Rust API:** `arco_worker_contract::WorkerDispatchEnvelope` gains `requires_visible_output: Option<bool>`, `arco_worker_contract::CallbackErrorResponse` and `arco_flow::orchestration::callbacks::CallbackError` gain `limit_bytes: Option<u64>` (proto `WorkerCallbackError` field 8), and `arco_api::config::Config` gains the serde-defaulted `task_output_max_bytes`, `task_output_max_concurrent_uploads`, `orchestration_event_id_max_skew_secs`, and `orchestration_event_id_max_future_skew_secs`. Update struct literals, for example with `requires_visible_output: None` and `limit_bytes: None`.
- For new runs, a downstream task waits for owner-verified upstream output.
  This covers manual runs, reruns and automation-created (scheduled, sensor and
  backfill) runs, whose plans are frozen through the same path. An upstream that
  requires a visible output releases its dependents only once that output is
  `Visible`, including when the publication is verified later through a
  completion replay. Computation-only upstreams still release on computation
  success. A definitive verification failure now fails the upstream task, skips
  its dependents with an `upstream_output_unverified` error message and fails
  the run, instead of letting them run. The run projection and catalog run index
  then report `FAILED` like the API, and rerun-from-failure plans the unverified
  upstream again. While verification is pending, dependents wait and the run
  stays `RUNNING`, in the run projection too. A run whose tasks have all
  finished and that only awaits verification is not cancellable: the run
  cancel route returns `409` with code `run_awaiting_publication`
  (`StateServiceError::AwaitingPublication` for embedders), and the fold
  ignores a cancel request for it, so the verification settles it as
  `SUCCEEDED` or `FAILED`. A run with a task still waiting or executing stays
  cancellable, and a finished run's state never changes on a later
  verification. There is no publication deadline yet, so a run whose last
  required output is never published stays `RUNNING`; the planned publication
  deadline is the follow-up that bounds it. Only `Visible` outputs record
  `last_materialization_*` in partition
  status. The rule is bound per run by the server-authored fold capability
  `dependency_release.verified_output.v1` on the frozen run and plan events,
  never by a run label. Both events carry the identical binding: a plan bound
  on only one of them is refused when frozen and fails closed when recovered.
  The task projection gains four nullable columns, and `partition_status`
  gains `last_materialization_version`, so attempts and materializations are
  ordered independently for bound facts and already-versioned rows.
  `partition_status.materialization_order.v1` extends that ordering to unbound
  facts in marked publications. Upgrade all manifest readers and compactors
  before setting `ARCO_FLOW_PARTITION_MATERIALIZATION_ORDER_READY=true`. An
  existing verified-output workspace can activate on an empty publication.
  Older unversioned materializations use the row version as an upper bound
  when a later attempt has already advanced it. `fold_capabilities` carries
  the plan's binding, so a replay that folds task events before their run
  event still holds dependents and materializations until verification.
  `materialization_code_version` and `materialization_event_id` keep the code
  version and the completion that a deferred materialization records once its
  output is verified, so it is versioned by that completion in any fold order
  and partition freshness still detects a code change. `held_output_visibility`
  holds a verdict or late claim that a ledger rebuild folds before its
  attempt's completion, and applies it when the completion folds. The server
  now mints each verdict and late claim with an event ID strictly after the
  completion or claim it follows and the latest facts it observed for the task
  and run, with fresh random bits and a bounded re-mint if the ledger reports
  the ID as taken, so a rebuild by event ID folds them in acceptance order.
  Held facts are bounded to the attempt in flight and the next one. A bound
  `SUCCEEDED` run completes at the latest of its tasks' completion times and
  verified outputs' publication times; a `FAILED` or `CANCELLED` one at its
  latest task completion, with cancelled tasks recording the cancel time. These
  hold in any fold order. Projections written without the columns read as
  unbound. Runs accepted before this release keep their previous behavior, as
  do runs whose writer could not establish the barrier below.
  Migration: before any workspace gets a capability marker, upgrade every
  compactor first, then the dispatcher, sweeper and other controllers, and last
  the API and the automation reconciler, which bind runs (ADR-046, "Deployment
  order"). Once a marker exists, never roll a reader back to a release before
  #548: it loads the projection without validating the schema. Before the
  first bound run in a
  workspace, the writer that freezes its plan publishes the shared
  fold-capability barrier (ADR-046) through the fenced compaction path: the
  orchestration manifest moves to schema version 4 and lists
  `dependency_release.verified_output.v1` in `fold_capabilities`, beside
  `lease_expiry.v1` when that is enabled, before any bound event exists. Older
  compactors refuse that manifest on `/compact` and `/rebuild` instead of
  folding bound runs under the old rules, so a compactor rollback halts that
  workspace's compaction until the compactor is upgraded again. If the barrier
  cannot be published, the run keeps the old rule. Remote compaction requests
  for the barrier and for bound runs carry `required_fold_capabilities`, which
  older compactors reject. Workers that report success before publishing now
  delay their dependents until they publish. In a workspace with any fold
  capability enabled, orchestration projection deltas keep acceptance order, so
  a late publication claim stays bound across a reload even when its event ID
  sorts below the completion it follows. While a workspace lacks the
  `lease_expiry.v1` marker, a compaction request naming it is refused (400) by
  a compactor without `ARCO_FLOW_LEASE_EXPIRY_FOLD_READY`. Once the marker
  exists, such a compactor accepts the request and keeps the marker. A
  published capability is never removed.
- Owner verification of a publication claim now separates a definitive
  rejection from an unavailable owner. A storage read error or a verification
  timeout no longer records `Failed`. The output stays `Pending`, and the
  completion callback returns a retryable 500, so the worker replays the
  completion and the same claim is verified again. A late publication, a
  completion replay for an attempt that succeeded without a claim, now binds
  the claim as `Pending` before verifying it. A transient failure therefore
  leaves it bound: a replay naming a different claim returns 409, and the task
  output upload route returns the bound claim for identical bytes. When two
  callbacks race to bind different claims for one attempt, only the claim the
  fold bound is verified and acknowledged; the other gets 409 before
  verification. The
  `PublicationVerifier` trait now returns
  `PublicationVerificationError::{Rejected, Unavailable}` instead of a `String`.

- The flow compactor no longer starts periodic repair automation by default. Deployments that need the previous diagnostic loop must set `ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=dry_run`; set `enforce` explicitly for the existing repair attempts. If the mode is unset while its interval or scope is set, startup warns that the loop is disabled. Without the loop, `arco_flow_orch_repair_backlog_count`, `arco_flow_orch_repair_backlog_age_seconds`, `arco_flow_orch_repair_automation_runs_total`, `arco_flow_orch_repair_automation_findings_total`, `arco_flow_orch_repair_completion_latency_seconds`, and `arco_flow_orch_repair_repeat_findings_total` receive no loop updates. The flow branches of `ArcoControlPlaneRepairAutomationFailures`, `ArcoControlPlaneRepairBacklogAgeHigh`, and `ArcoControlPlaneRepairBacklogCountHigh` consequently lose their input series. Orphans accumulate by default, and enforcement does not provide effective orphan GC because each fresh report is quarantined. Use the authenticated `/internal/reconcile` report to inspect findings.
- The control-plane root transaction lock and the orchestration batch repair locks now live under each workspace's key prefix instead of the bucket root, so workspaces no longer share one root lock. A deployment that grants lock access by key prefix needs that grant under the workspace prefix. The storage access contract records both families at the workspace root.
- The Flow sweeper no longer lists the orchestration ledger to tell an idle workspace from a lagging one. It reads the orchestration compaction lock record, `locks/orchestration.compaction.lock.json` at the root of the bucket, by exact key and compares its fencing sequence with the epoch of the workspace's visible manifest, so it needs read access to that object and no list permission; the storage access contract no longer lists the sweeper as a lister. Once that read is granted, an idle workspace's due retries run and its stuck READY and DISPATCHED tasks are re-driven instead of waiting for unrelated activity, and a stale RUNNING task can be force-failed as `heartbeat_timeout_anti_entropy` where a denied listing used to block that repair. Without the read the sweeper keeps its compaction-lag guard, as it did whenever its listing was denied. The record is shared by every workspace in the bucket, so another workspace's acquisition keeps an idle workspace stale until that workspace publishes again; where the old listing was allowed, a bucket with several orchestration workspaces loses idle-workspace retries this way until the lock is scoped to each workspace. Never delete the record: `docs/runbooks/split-services-topology.md` describes how to recover a deleted or corrupted one (#337).
- Deployment infrastructure (Terraform, Cloud Build, and the deploy, rollback, revision-refresh and repair scripts) and credentialed live-cloud qualification (the provider workflows that read cloud secrets, the deployed IAM smoke job and the deployed UAT modes) moved to private operations tooling. Arco is cloud-neutral: operators deploy it with their own infrastructure (`docs/guide/src/operations/deploying.md`), the live provider suites stay public as `#[ignore]`d tests that run against a bucket and credentials you supply (`docs/guide/src/operations/live-provider-suites.md`), and provider adapters are covered in CI by the emulator-backed lanes (#504). A repository-hygiene guard now rejects tracked Terraform, Cloud Build and `infra/` files, and workflows that read secrets other than `GITHUB_TOKEN`, read repository variables, declare deployment environments or request OIDC tokens outside the allowlist.
- `infra/monitoring/` moved to `monitoring/`, and its OpenTelemetry Collector config exports through a neutral `otlp` exporter (`OTLP_EXPORT_ENDPOINT`) instead of Google Cloud Monitoring. `Dockerfile.cloudrun` is now the generic `Dockerfile`. `scripts/run_user_acceptance_pipeline_uat.sh` keeps only its deterministic and hygiene modes.
- **Breaking for native Delta writers:** `POST /api/v1/delta/tables/{table_id}/commits/stage` and `POST /api/v1/delta/tables/{table_id}/commits` require current table `MODIFY` from the metastore permission source that the Unity Catalog routes use, and return 403 `delta_modify_required` otherwise. A revocation between stage and commit rejects publication without changing durable state. Flow workers and other native callers need the grant, but no production API writes `MODIFY` grants or the principal and catalog-object records they depend on (the new owner API writes only direct table `SELECT`), so native Delta writes fail closed after upgrading (#470).
- **Breaking for Unity Catalog Delta clients:** `GET /api/2.1/unity-catalog/delta/preview/commits` requires table `SELECT`, and commit and backfill requests require table `MODIFY`, both checked before any side effect (#469). History comes from finalized coordinator state, and a request covering more than 100 versions or 8 MiB of logs returns 400; commit and backfill no longer list the whole `_delta_log`, and a table with Delta logs but no coordinator state returns 409 `delta_preview_log_migration_required` (#470).
- **Upgrade impact for Delta coordinator state:** both commit surfaces bind the coordinator to the registered Delta root before publication or recovery. State written before this change, including by 0.3.0, is adopted on first use only when it has no inflight reservation and at most 64 contiguous commits from version 0 under the registered root and, for a root other than `tables/{table_id}`, no logs under that legacy root. Otherwise stage, commit, replay and UC history return 409 `delta_coordinator_root_migration_required` until an operator runs the root migration listed under Added. Because 0.3.0 UC preview commits always wrote under `tables/{table_id}`, a table committed that way and registered at any other location is blocked. A 0.3.0 replica rewrites coordinator state without the new root binding and log digests, so upgrade with a drained cutover: no 0.3.0 replica may serve once the new revision takes traffic (#464, #469).
- Native Delta stage and commit and the UC Delta preview routes reject a table that an event stream or Usage binding owns, with 403 `event_stream_table_requires_owner_api` or `usage_table_requires_owner_api` (#468, #471).
- Native Delta stage and commit, coordinator log recovery, pinned reads and UC temporary table credentials for an allocated table require its recorded placement under the approved managed root. Existing Parquet and legacy Delta tables keep their paths (#475).
- `GET /api/2.1/unity-catalog/permissions/{securable_type}/{full_name}` returns assignments from the workspace's current compiled permissions, covering direct grants and ownership but not inherited privileges; the production server previously returned an empty list to authorized callers (#477).
- Where a Unity Catalog audit emitter is configured (the governed read profile, or an embedder-supplied emitter), audit events record the actor as `user:` followed by the SHA-256 of the user ID instead of the raw ID, and credential-vending denials for storage URLs record `path:` followed by the SHA-256 of the URL. Both digests are unkeyed (`ARCO_AUDIT_ACTOR_HMAC_KEY` does not apply), and the actor differs from the one the API audit records for the same request (#473).
- The shared object-store adapter behind the S3/R2, GCS and Azure backends reads a non-empty range with one ranged GET instead of HEAD then GET. Empty ranges use HEAD only, and a ranged GET that fails with an error other than not-found falls back to HEAD, so empty and end-of-object ranges keep working; a response whose range or body length differs from the request is rejected (#463).
- The test-only authority-8 GC planner (`test-utils`; deletion stays disabled) verifies protected reachability once per root generation and process and reuses bounded membership state across a sweep. On the frozen benchmark workload the cold one-page workflow drops from 993,656 to 94,981 logical storage calls, and a complete 554-page sweep uses 106,041. CI adds a local HTTP transport and process-restart rehearsal (#463).
- **Rust API:** `arco_catalog::authz::privileges::Privilege` gains `Browse`; `arco_uc::UnityCatalogConfig` gains `table_reads_enabled`, `table_read_storage_root`, `event_streams`, `usage_bindings` and `activity_events_enabled`; and `arco_uc::UnityCatalogState` gains `managed_delta_storage`. The serde-defaulted `arco_api::config` fields `Config::event_streams`, `Config::usage_bindings`, `Config::governed_catalog_read`, `UnityCatalogApiConfig::table_reads_enabled`, `UnityCatalogApiConfig::activity_tables` and `StorageConfig::managed_delta_root` are also new. Update exhaustive matches and struct literals, for example with `..Default::default()` for the config structs (#464, #468, #471, #473, #475).
- `Server::serve` now reads the lifecycle settings, installs the signal handlers, and returns `Ok(())` after a drain instead of running until the process is killed. It never exits the process. gRPC is still served by `tonic` with its previous transport settings.
- Object listings and other storage provider XML responses keep leading and trailing whitespace in text values such as object keys and ETags. quick-xml 0.37 trimmed it, so a key that starts or ends with a space was listed under the trimmed name, which does not exist.
- Literal carriage returns and CRLF pairs in that text become line feeds, as XML 1.0 requires, while character references such as `&#13;` are kept. A listed key or prefix that contains a carriage return or line feed still fails as an invalid path, as before.
- **Breaking for custom image builds:** the repository `Dockerfile` builds one distroless image with every service binary and all storage providers, instead of one Debian image per `BIN`. `arco-api` runs by default; select another service by naming its binary as the command. The `BIN` and `FEATURES` build arguments are gone; `ARCO_BINARIES` selects a subset that must include `arco-api`. The image runs as uid 65532 with no shell or package manager, pins every base image by digest, carries OCI labels and the license, and its `HEALTHCHECK` runs `arco-api healthcheck`.
- `Dockerfile.local-uat` runs the local pipeline UAT as the unprivileged user 10001 instead of root, and the `Container Image` workflow runs that UAT in it. `release-sbom.yml` declares permissions per job instead of for the whole workflow.
- `arco-iceberg` depends on iceberg 0.11 for Iceberg table metadata (ADR-047). Nothing calls it at runtime yet: a corpus test checks every metadata shape Arco writes against it. iceberg, iceberg-catalog-rest and iceberg-property-macro 0.11.0 come straight from crates.io, unpatched, now that the toolchain is Rust 1.95. The Iceberg REST integration-test client moves from 0.8 to 0.11, which drops opendal, reqsign and every quick-xml below 0.41 from `Cargo.lock`, so the RUSTSEC-2026-0194 and RUSTSEC-2026-0195 exceptions, the test-only `[bans]` chain and the webpki-roots license exception are removed (#327). The tiny-keccak 2.0.2 license exception is removed too: that crate stays in `Cargo.lock`, but only wasm32 builds reach it (through ahash and const-random), and cargo-deny checks none. Arrow and Parquet 58.4.2 build alongside Arco's Arrow 54 until Arco upgrades Arrow.

- **Breaking for custom log uploaders:** User-authenticated `POST /api/v1/workspaces/{workspace_id}/runs/{run_id}/logs` returns 410 for all attempts, including terminal attempts. Migrate to `POST /api/v1/tasks/{task_id}/logs` with the active attempt's task token and send logs before completing the task. Python callers of `ArcoFlowApiClient.upload_logs` now get a `DeprecationWarning` and should switch to `upload_task_logs`. The current SDK worker already uses that callback. Existing logs and the GET endpoint are unchanged.

### Fixed

- A retried create of a catalog, schema or table through `/api/v1/catalogs` on
  the legacy authority never describes another object (ADR-054). The created object
  is found by its ID, also after it or a parent was renamed.
  - If the object was deleted or replaced, the retry gets `409` instead of `500` or
    the details of the object that has the name now. If its catalog or schema was
    dropped, it gets `409` instead of `404`.
  - The retry shows the object only to a caller who may see it now, and a table's
    `location` only to one who may load the table. Otherwise it gets the same `409`
    as for a deleted object, so a caller who may create tables but not read them no
    longer gets the created table back.
  - In a workspace with the format-capability marker, the caller who made the create
    can retry it after losing the create privilege, or after a parent in the request
    was renamed.
  - The `409` text, also of Unity Catalog and Iceberg creates, no longer advises to
    create the object again with a new key.

- **Catalog and schema grants apply to the object, not to its name** (ADR-054).
  They were looked up by name, so after a drop or rename they applied to whatever
  got the name next, and a renamed object lost them. They are now looked up by
  stable ID on the native, transaction, UC and Iceberg routes, and the commit of a
  create, update, rename or drop applies only to the catalog and schema that the
  request was authorized on. **Operators:** grants recorded on a catalog or schema
  name stop matching and are not converted. Grant them again by ID. See
  [granting again](docs/guide/src/reference/catalog-authorization-operations.md#grants-recorded-on-a-catalog-or-schema-name).
  On the `control/v1` authority, a caller's own retry of a finished create, update,
  rename or delete is answered from its receipt, also after a rename or drop. It
  shows the object only with current read access, and otherwise only
  `{"status": "committed", "replayed": true}`. A receipt that does not name its
  principal, or the object of a delete, answers only a metastore administrator. That
  is every receipt of a scope without the format marker. A retry of an Iceberg create
  or registration needs read access to the table, and without it does not tell
  whether the table still exists. The key of an Iceberg registration now admits only
  a request with the same table name and `metadata-location`, whose metadata file
  still has the recorded table location and properties. Any other request is checked
  like a new one. `overwrite` and the rest of the file are not compared. A retry that
  cannot read the file for a moment gets `503` instead of a final error. If the file
  was removed, it can get `AlreadyExistsException`. A retry of a namespace create shows the namespace only to a caller who may
  see it. A binary from before this change cannot read the new receipts of deletes. A legacy catalog snapshot in which
  a name leads to two objects is refused.

- The task-completed callback answer shows the state of the task. It had only
  `finalState`, which repeats the outcome that the worker reported, so it said
  `SUCCEEDED` even when a required output failed verification and the task failed.
  The new optional `taskState` and `outputVisibilityState` are read after the
  callback published everything, and are absent if the state cannot be read within
  five seconds or does not show how the attempt ended. `finalState` and the status
  codes do not change. Readers must ignore response fields they do not know; a
  reader that rejects them fails on this answer. In `arco-flow`,
  `TaskStateLookup::selected_task` supplies the state; its default omits both
  fields. Rust code that constructs `TaskCompletedResponse` must set two new public
  fields, and an exhaustive match on `CallbackReceipt` needs the new
  `AppliedWithVerdict`.
- The lease expiry rollout steps no longer prescribe a manual
  `POST /internal/refresh-fold-capability`. The remote Flow compactor takes the
  compaction lock there, which the storage access contract lets it only read, so
  the request fails under the documented grants. The endpoint now names the step
  that ended it in the `x-arco-lease-expiry-refresh` response header, and the
  compactor logs that code with the kind of error, in fixed words. Statuses and bodies are unchanged.
  The sweeper and the automation reconciler log only a known code, or
  `unclassified` if the code is unknown or does not fit the status, and the
  numeric status. No grant and no default changes.
- **Breaking for Unity Catalog Delta clients:** `POST /api/2.1/unity-catalog/delta/preview/commits`
  with a `commit_info` object returns 501 `delta_preview_commit_unsupported` and writes
  nothing. It used to return 200 after publishing a log version that Arco built
  itself, without the client's `add` and `remove` actions, and it rejected the
  UUID-based file names of the pinned contract. Retries of commits that
  earlier versions accepted also return 501. Backfill reports and
  `GET` are unchanged. Use the native Delta commit API to publish file actions.
  Log versions already written this way are not repaired: each is one JSON line
  with a top-level `tableUri` key (#894).
  **Upgrade impact:** if Unity Catalog was ever enabled or you cannot establish
  whether it was, pause writes and check for unfinished commit reservations
  before you upgrade. Only deployments known never to have enabled it may skip
  this and use the normal migration, which can finalize expired native
  reservations. A later native commit or root migration can publish Arco's own
  object for a reservation of this route, and a search of published logs can
  miss it.
  `scripts/find_unfinished_delta_reservations.py` lists every reservation,
  including those of native writers. Do not upgrade without a reviewed plan when
  it finds one or is incomplete. See
  [the runbook](docs/runbooks/delta-coordinator-root-migration.md#unfinished-reservations).
- Automated and explicit legacy catalog repair retain superseded snapshots,
  including versions outside the former ten-version window (#925). A signed
  URL can still be live when an old file's snapshot was replaced recently.
  Full repair continues to clean up eligible unversioned orphans.
- A catalog transaction whose reply was lost is no longer reported as
  `ABORTED`, and a retry with the same idempotency key no longer runs it again
  (#889). The transaction record now stores the exact event before it is
  appended. If the outcome is unknown, the record stays `PREPARED` with
  `repair_pending`, and a retry settles that same event: it returns the original
  receipt, publishes the event if it is still pending, or runs the change again
  only if the event can no longer be applied. If the catalog changed under a
  pending event, the retry returns `412` and the transaction stays `PREPARED`.
- Native table update and drop and UC table delete commit only against the table
  ID they authorized. A table dropped and recreated under the same name during
  the request is refused (412 native, 409 UC) and keeps its catalog state and
  Iceberg pointer. A keyed native drop retry on `control/v1` is authorized on the
  table the original drop removed, so a table-scoped caller gets its 204 again.
  This needs a receipt written after the scope's format-capability marker.
  Earlier receipts name no table, and their replay needs `MANAGE` on the schema.
- Flow backfill planning checks the published compaction epoch in place of the
  30-second watermark limit. A time-granularity change fails a pinned backfill
  before accepting a run under the new partitioning.
- The Flow sweeper retries verification of a successful attempt’s uploaded output
  after storage recovers, so waiting dependents can run without a worker replay.
- The Python worker no longer sends its task token to the user-authenticated log endpoint, which returned 401. It uploads before completion, keeps the tail of oversized logs, and makes at most three attempts on busy log uploads with at most 15 seconds of retry waiting. Log upload failures remain non-fatal. Deploy the API before upgrading workers to enable log delivery.
- A Delta coordinator without a root binding no longer binds its root over a log it never reserved. Stage, commit and owner appends return 409 `delta_coordinator_root_migration_required` before writing anything when the log version the coordinator would reserve next already exists. For a table with no committed history at a registered location other than `tables/{table_id}`, any object under that location's `_delta_log/` counts; at the default root, version 0 and the `_last_checkpoint` pointer, which a checkpointed log keeps after its cleanup removed version 0, are checked by exact key. A request that loses the first bind to a concurrent writer, which binds the root and then commits, is not refused: it reads the new state and goes ahead. Previously the coordinator bound such a root, and the first commit left a reservation that no later commit could recover. A log under `tables/{table_id}` that has no coordinator state is refused even when the new payload's bytes match it, for example an event-stream bootstrap log at version 0.
- The replay step of `docs/runbooks/disaster-recovery-coordinator-orchestration.md` sends the bearer token and the original `Idempotency-Key` header and takes `read_version` from the reservation. As written it returned 400 for the missing header, and with the header it returned 409 for any reservation after version 0.
- Dependency advisories: zstd 0.13.4, zstd-safe 7.4.0 and zstd-sys 2.1.2 (RUSTSEC-2026-0391, RUSTSEC-2026-0395 through RUSTSEC-2026-0406 and RUSTSEC-2026-0410) and pulldown-cmark 0.13.6 (RUSTSEC-2026-0414 and RUSTSEC-2026-0433), plus a vendored backport of the upstream Arrow run-end validation fix into arrow-data 54.3.1 (RUSTSEC-2026-0442), whose unit suite runs in CI. cargo-deny allows CC0-1.0 only for tiny-keccak 2.0.2, an existing Iceberg credential dependency (#463).
- Dependency advisories: url 2.5.9 (RUSTSEC-2026-0592) and rustix 1.1.6 (RUSTSEC-2026-0486). The Iceberg REST integration-test client moves to 0.8, which replaces its Arrow and Parquet 55.2.0 dependencies (RUSTSEC-2026-0595) with 57.3.3. New 30-day exceptions cover the Chrono and Chrono TZ maintenance notices (RUSTSEC-2026-0543 and RUSTSEC-2026-0555, tracking #465), and the quick-xml exceptions (RUSTSEC-2026-0194 and RUSTSEC-2026-0195, tracking #327) are renewed after fresh upgrade probes; all four were granted with a 2026-12-24 review-by date and are assessed in `docs/runbooks/advisory-exceptions.md` (#466).
- The orchestration reconciler no longer fails every check and repair on a manifest chain that v0.1.0 through v0.1.4 started. Those builds linked the snapshot they published while no pointer existed to the retired legacy root manifest, `state/orchestration/manifest.json`, and overwrote that object with each head they published, so the chain walk followed the copied link back into the chain and stopped with `cycle detected in orchestration manifest chain at <path>`, and repair automation counted every pass as `check_failed`. The walk now ends at the legacy root, still protecting what it references, and an absent legacy root no longer fails the check. It ends there only at the oldest snapshot: when storage lists an older snapshot outside the chain, the check fails with `orchestration manifest chain ends at the legacy root manifest ... while older manifest snapshots exist`, and a repair whose report lists one deletes nothing, because that history may be live. A first snapshot bootstrapped from the legacy root no longer copies that object's predecessor link. Any other revisit still fails the check and the repair closed, because it means a create-only snapshot was rewritten. Both errors name the current manifest and the hops with the manifest ids, revisions and epochs the manifests record (on chains longer than 16 hops, the first and last eight and, for a cycle, the revisited one). Metric names, statuses and alerts are unchanged; `docs/runbooks/control-plane-repair-and-dark-launch.md` covers both errors (#500).
- Without a manifest pointer, the orchestration reconciler no longer reports everything under the orchestration state prefixes as orphans. While no manifest snapshot exists, it protects what the legacy root manifest references, because the compactor bootstraps from that object: before, a workspace with only the legacy root, the layout v0.1.0-alpha.1 wrote, had that object's base and L0 directories reported as orphans, and a repair with an aged report deleted them, so the next compaction failed. When storage lists a manifest snapshot older than the one-hour delete quarantine, as after a lost pointer, the check fails with `orchestration manifest pointer ... is missing while manifest snapshots exist`. Without a pointer, a repair with an aged report deletes nothing while the report or storage lists any snapshot, settled or not: before, such a repair deleted every snapshot and directory. A younger snapshot, such as a first publish whose pointer has not landed yet, is still reported as an orphan, which the quarantine defers. A legacy root that cannot be read or does not parse fails the check and the repair. The repair runbook says how to restore the pointer (#500).
- The Unity Catalog facade and the native API commit a table to the same registered Delta root, so its `_delta_log` is no longer split between the legacy `tables/{table_id}` root and the registered location (#469).
- Storage-credential and external-location mutations reserve the ledger sequence that follows the replay they validated, so a mutation validated against an older ledger cut fails with 409 instead of committing (#476).
- When an Iceberg commit attempt stalls past the 10-minute in-progress timeout and a retry with the same `Idempotency-Key` takes its marker over, the retry now fences the table pointer. If the stalled attempt's commit landed first, the retry records that commit for the key and returns it, so replays return 200 instead of a cached 409. Otherwise the retry caches a 409 only after its own fence has landed, when the stalled attempt can no longer land. One narrow window remains: if the stalled attempt's commit lands after the retry has checked the pointer and before it fences, and both attempts then die or stall before either records the commit, a later retry may re-apply the request or cache a 409. The stalled attempt returns 200 instead of 503, and a retry that cannot attribute a landed commit under its key returns 503 without caching a verdict. Each stale takeover adds at least one pointer write that changes no table state, so `loadTable` ETags change without a new commit, and a lost fence counts toward `iceberg_cas_conflict_total` with `operation="takeover_fence"`. A 409 cached for such a key before this change is not repaired and replays until idempotency GC removes the marker (#360).
- A retry of an idempotent Iceberg commit no longer applies the request a second time, or caches a 409 because the request's requirements no longer hold, when the original attempt's commit landed, the attempt died before it recorded the `Idempotency-Key`, and another commit then landed on top. Before it checks whether the in-progress marker is stale, the retry also looks for the marker's exact metadata location in the metadata log of the table's current metadata file. When the log lists it and the metadata file there is readable, the retry records that commit for the key and returns it, so the retry and every replay get the original commit. A retry within the 10-minute in-progress timeout therefore now gets 200 and the original commit instead of 503 when newer commits cover that commit, as it already did when the pointer still named it. A takeover whose pointer fence loses checks the reloaded pointer the same way, which closes the window left open by #360 where a commit on top of the stalled attempt's made the retry cache a 409. When a later attempt under the same key committed on top, whether the pointer names that commit or the metadata log lists it after the original one, the takeover answers 503 and leaves the key to that attempt, so the key keeps one answer. A later attempt that holds the key but has not committed shows nowhere in the table, so the takeover records the original commit over its in-progress marker; if that attempt then commits the request a second time, as it does when the original commit left the request's requirements intact, it answers with its own commit while the key answers with the original one. The check reads at most one more metadata file per reconcile, and none when the pointer has not moved since the retry loaded it. If the log lists the location but its metadata file is gone, as after metadata GC with `metadata.delete-after-commit` enabled, the retry fails with 500 and records nothing rather than applying the request again. A retry that finds the in-progress attempt's commit on the pointer now answers 503 instead of 200 if another request has reclaimed the key, unless that request has already committed. If the key's marker is gone by the time an attempt records a commit that landed, as after idempotency GC removed it, the attempt now creates the marker again, create-only, and answers 200, so later replays return the commit instead of applying the request again. No marker, pointer or metadata schema, route or configuration changes, and the storage access contract is unchanged (#526).
- The committed receipt an Iceberg commit writes now names the metadata location that the commit replaced as its previous location. It named the location before that one, and none for a table's first commit, unlike the receipts that a reconcile of a landed commit writes and the reconciler backfills from the metadata log. Receipts are create-only and filed under the UTC date of their write, so within a UTC day the first one written for a commit stands, and a reconcile on a later day adds a second receipt for the same commit. Either way they now name the same previous location and snapshot, whether the attempt itself or a retry that records its commit writes them.
- The independent integration profile workflow installs Rust 1.88 with the `rust-toolchain.toml` components into a fresh Rustup home on each run, so a `cargo-clippy` component conflict on the runner no longer stops the packaged recovery job (#467).
- Governed disclosure rechecks tenant identity. A `CompiledPermissionSource` declares through the new `requires_tenant_identity_cut` method whether its views carry a tenant principal cut (`CompiledPermissionSet::with_tenant_identity_cut`), and a view is refused unless it carries a valid cut for the request tenant when the source requires one, and no cut otherwise. For views with a cut, table and path credential vending, table reads and descriptors, governed table discovery, event-stream appends, reads and pins, and Usage publication and reads recheck the cut together with the metastore watermark before writing or returning data or credentials, and fail closed when either has moved. The server's `MetastorePermissionSource` is not identity-aware, and its workspace compiler now refuses active grants that carry a tenant identity cut, so a workspace holding one denies every Unity Catalog and native Delta privilege check; no production API writes such grants (#495).
- Compiled permissions match a grant to a securable by object type as well as object ID (ports #481). A grant recorded for one securable type no longer compiles into an allow on a securable of another type that shares its ID, for example a schema and an external location. Parent references resolve over the typed chain, and missing, ambiguous or cyclic parents are rejected. The UC permission source always synthesizes the typed `METASTORE` root, so a catalog object that shares the metastore's ID no longer makes metastore grants inert.
- Compare-and-swap writes that lose a race in two more ways now return `WriteResult::PreconditionFailed` with the current version read back instead of a storage error (#499):
  - The S3 adapter, which also serves R2 and other S3-compatible endpoints, treats a 409 Conflict on a compare-and-swap write as a lost precondition, as it does a 412. S3 can send that 409 (`ConditionalRequestConflict`) to concurrent `If-Match` writers. The write was not applied and is still sent once; when every writer was refused, the version read back is the one the caller sent, and the caller can retry. Through the GCS and Azure adapters such a 409 stays a storage error, because Azure sends it when a blob refuses writes, for example under a lease or an immutability policy. When a provider refuses a conditional write, the shared adapter logs the provider's response at debug level before it reads the version back.
  - The GCS adapter answers a compare-and-swap token whose generation is missing, or is not a positive signed 64-bit integer in canonical decimal form, as a lost precondition, and does not send it. GCS is expected to answer a non-numeric generation with 400, and a generation of `0` made the write create-if-absent, so it could create a missing object.
- The vendored object_store, which parses S3, R2, Azure, GCS and HTTP storage XML, now resolves quick-xml 0.41.0, the release RustSec lists as patched for RUSTSEC-2026-0194 and RUSTSEC-2026-0195. A provider response with a start tag that declares more than 256 namespaces now fails as an invalid response. The duplicate-attribute check is much cheaper, but it is not resistant to attribute names crafted to collide, so a hostile provider can still make one start tag cost quadratic CPU; that residual RUSTSEC-2026-0194 risk stays open on #327. The older quick-xml copies remain only in the Iceberg REST test client. PR CI rejects any other dependency path to them: `cargo deny check bans` checks the edges cargo-deny resolves, and `.github/scripts/check_locked_bans.py` checks every edge in Cargo.lock, including ones that cargo-deny 0.18.9 leaves out.
- A failed or abandoned metastore ledger append no longer wedges its workspace. One storage error, lost response or dropped request after an append reserved its sequence used to leave the ledger head unsettled for good: either every Unity Catalog and native Delta authorization, storage-governance publication and credential vending decision in the workspace denied closed, or every later governance write at that sequence returned 409. The ledger now settles each reserved slot through its event key, which the original event and a new no-op `append_aborted` event race for create-if-absent, so exactly one of them lands. A writer whose own storage call fails commits if its byte-identical event landed and otherwise aborts its slot, so a failed append consumes its sequence and the retried request takes the next one. The next read rolls a landed event into the latest watermark at once and aborts the slot that the pending watermark names once it has been idle for 60 s (a lower reserved slot, which only writers that choose sequences ahead of the head leave, after 300 s), and the next writer that collides with a reservation idle for 300 s without a pending watermark aborts it; inside those bounds reads keep denying closed. After a slot settles, vending, managed Delta allocation and governed table-location checks stay deny-closed as stale until the storage-governance projection is republished by the next governance write or by an administrator: `POST {mount}/storage-governance/projection/republish` under the Unity Catalog mount prefix (default `/api/2.1/unity-catalog`), or, on a managed Delta deployment without the Unity Catalog facade, an identical replay of the native managed-root `PUT`. The counters `arco_metastore_ledger_rejections_total{operation,reason}`, `arco_metastore_ledger_repairs_total{action,trigger}` and `arco_authz_permission_view_unavailable_total{surface,reason}` and tenant- and workspace-scoped logs report the head (`docs/runbooks/metastore-ledger-head.md`). **Roll forward only:** a binary older than this change cannot replay a ledger that holds an `append_aborted` event and fails closed for that workspace, so do not roll back past this change once a workspace has settled a slot. A read of an unsettled head now writes: wherever Unity Catalog or managed Delta is enabled, the API needs create on `ledger/metastore/` and `ledger/metastore-sequences/`, delete on `ledger/metastore-sequences/`, and create and overwrite by version match on `ledger/metastore-latest/`, as the storage access contract now states. The contract also grants the storage-governance projection writes (`snapshots/metastore/`, `manifests/metastore_projection/` and the projection pointer), which it used to list for Unity Catalog only, wherever managed Delta is enabled, because the native managed-root routes publish the projection.
- `monitoring/alerts.yaml` defined `ArcoControlPlaneRepairAutomationFailures`, `ArcoControlPlaneRepairBacklogAgeHigh`, `ArcoControlPlaneRepairBacklogCountHigh` and `ArcoControlPlaneRepairCompletionLatencyHigh` twice. Prometheus evaluated both copies, so each firing produced two identical alerts, `promtool check rules` reported the duplicates, and the `control_plane_repair_alerts` drill failed. The second copies are removed.
- The Flow dispatcher stops worker enqueue calls on a full queue and caps
  worker dispatch attempts with `ARCO_FLOW_DISPATCH_ATTEMPT_CAP` (default twice
  the creation burst cap, minimum the burst cap). A failed row preparation is
  reported without stopping other dispatches or timers. The scan start varies
  across activations without storing a cursor. No migration or new storage
  permissions are needed.

### Fixed

- Redact authentication secrets in configuration, service state, and the debug output of credential and worker wire types.
- Redact worker-pull callback URLs, signing keys, bearer credentials, and managed Delta destination URLs in diagnostics.
- Native API conversions from `CoreError::Storage` and `CatalogError::Storage` return fixed public messages. Operator logs retain the cause with URL credentials and recognized credential fields masked, including dotted keys in compact and escaped JSON.

### Breaking (Rust API)

- `arco_catalog::authz::object_access::CatalogAccess` and `TableVisibility` take an
  `ObjectPath` with stable IDs in place of catalog and schema names. Resolve one
  with `CatalogReader::resolve_path` or `CatalogAuthority::resolve_path`, and pass
  it to the change with `WriteOptions::with_expected_path`.
  `CatalogReader::table_path` replaces `table_parents`, and the variants of
  `ClaimCatalogScope` have optional `catalog_id` and `schema_id` fields.

- Removed the public legacy catalog collector API (`arco_catalog::gc::GarbageCollector`,
  `GcReport`, and `GcResult`), including collection and dry-run methods and
  collector-only retention settings.
- `OrchestrationManifest` adds `fold_capabilities` and
  `fold_capability_base_schema_version`; `OrchestrationEvent` adds
  `server_heartbeat_version`; `MANIFEST_SCHEMA_VERSION_MAX` increases from 3 to 4;
  `L0Delta` adds `task_acceptance_ordered`, and
  `Repair::FailStaleRunningTask` adds the observed row version, heartbeat, and
  timeout. Dispatch controller lag constructor arguments remain accepted but
  no longer suppress dispatch; configure the burst cap instead.
- `Config` wraps `metrics_secret`, `compactor_url`, and `orchestration_compactor_url`. `JwtConfig` wraps `hs256_secret` and `rs256_public_key_pem`. `CompactorAuthConfig` wraps `static_bearer_token` and `metadata_url`. `AuditConfig` wraps `actor_hmac_key`. `ControlV1CursorKeyConfig` no longer implements `Serialize`.
- `TaskTokenConfig.hs256_secret`, `MintedTaskToken.token`, and `InternalOidcConfig.{hs256_secret,jwks_url}` now use `Redacted<String>`, within `Option` where applicable.
- `DispatcherServiceConfig` and `SweeperServiceConfig` wrap `worker_dispatch_headers` and `orch_compactor_url`. `OrchestrationStateServiceOptions` wraps `orchestration_compactor_url`. `FoldState` wraps `tenant_secret`.
- `AntiEntropyConfig` wraps `compactor_id_token` and `compactor_url`. `arco_cli::{Cli, Config}` wrap `api_url` and `api_token`.
- `WorkerPullConfig` wraps `callback_base_url`, `claim_key`, `control_token`, and each session credential. `NativeDeltaTarget` wraps `analytical_location` and preserves its persisted JSON representation.
- `Config`, `JwtConfig`, `CompactorAuthConfig`, `AuditConfig`, `TaskTokenConfig`, and `AntiEntropyConfig` omit their wrapped credential and URL fields when serialized. Supply those fields again when restoring a configuration from JSON.
- `CompactorClient::new_with_auth` and `OrchestrationStateService::with_orchestration_compactor_url` accept their URL as `impl Into<Redacted<String>>`. Use `.into()` or `Redacted::new` for wrapped struct fields.
- The native API conversion from `CoreError::Storage` returns HTTP 500 with the message `Storage operation failed`.
- `arco_flow::orchestration::flow_service::orchestration_ledger_freshness` takes `(&ScopedStorage, &OrchestrationManifest)` instead of `(&ScopedStorage, &Watermarks, DateTime<Utc>)`. Pass the manifest returned by the same `MicroCompactor::load_state` call that produced the projection being judged (#337).
- `arco_catalog::metastore::events::MetastoreMutation` gains the `AppendAborted` variant; update exhaustive matches. `MetastoreLedger::append_event` no longer releases the sequence of a failed append: the sequence is consumed and a retry must use the next one.

## [0.3.0] - 2026-10-21

### Integration interfaces
- Add operator-owned HTTP dispatch for packaged Flow dispatcher and sweeper, with durable acceptance, stable task identity, uncertain-response recovery, and explicit timer/priority refusal.
- Freeze accepted run plans, deployment identity, worker execution declarations and input references across response loss, partial event publication, concurrent replay, and later deployments. Incomplete legacy reservations without frozen proof now fail closed.
- Add versioned publication metadata with owner verification and a separate publication retry/inspection boundary; worker visibility claims alone do not establish a readable output.
- Add a typed manifest-pinned catalog read descriptor for the default-off operator route, with verified scope, exact Parquet files and authority/projection fencing.
- Allow standalone production API operation with local Tier1 compaction when no remote compactor is configured.
- Prepare Arco-owned deterministic and opt-in R2 provider conformance CI. Live provider qualification remains a separate gate.
- Record the owner-reviewed R2 static-S3/operator-HTTP campaign and its source-bound limits; require requalification after security dependency updates.
- Align the existing Python packages and CLI scaffolds to 0.3.0, and document adapter relocation and authority-format migration.

### Added
- Phase 3 state-store prototype gates: the `ArcoStateReader`/`ArcoStateStore`/`ArcoStateTxn` seam with capability-discovery-only current adapter, the deterministic `ModelStateStore` reference backend, the object-store control-store MVP (txlog + manifest + pointer-CAS), and the advisory prototype promotion gate (#316).
- Phase 4 shadow replay importer into an isolated `catalog-shadow` control-store domain plus opt-in internal comparison reads behind `ARCO_CATALOG_SHADOW_COMPARE_READS` (#317).
- Control-store projection outbox acknowledgements: first low-risk writable control-store domain with idempotent acks, token-pinned reads, and freshness/watermark-lag reporting (#319).
- Phase 6A path-governance metadata domain with canonical ancestor/descendant predicate model and deny-closed compiled-state readiness helpers (#318).
- External location and workspace/metastore binding metadata domains with atomic companion-path declarations and secret-free credential references (#320).
- Workspace snapshot export, roll-forward restore with REPAIR_REQUIRED journaling, and durable control-plane transaction handles with review-token workflow (#322).
- State-store metric emitters for the `arco_state_store_cas_publish_*`, replay, read-integrity, and projection-watermark series, plus new `arco_state_store_maintenance_backpressure_total`, `arco_state_store_ambiguous_outcomes_total`, and `arco_state_store_l0_segments`.
- Scheduled `arco-control-store-worker` Cloud Run job that runs the catalog projection drain, durable layout maintenance, and conservative GC for the `catalog` and `projection-outbox-acks` domains under the API service account (`docs/runbooks/control-store-worker.md`).
- State-store authority format 9: `committed_at_ms` stamps on manifests and transactions, monotone along ancestry, and restore plan 7 (plans 1 through 6 are supersession-only).
- Per-row expiry hint on state-store writes: segment format 2 adds a nullable `expires_at_ms` column set by `ArcoStateTxn::put_with_expiry`; reads, scans and witnesses ignore it.
- Age-anchor chain on every format-9 manifest, so the retention horizon reaches the 30-day floor in a bounded number of authenticated manifest reads.
- `RetentionHorizon` durable-maintenance job kind and `retention_horizon` manifest certificate: purges expired rows and tombstones no retained reader can observe without advancing logical sequence; the ancestry walker accepts it as a third transition. Control GC now holds `manifests/` for the token retention plus a one-hour clock-skew margin so the horizon's age walk never meets a collected anchor above its floor.
- Control-store worker retention: every run drives a `RetentionHorizon` job per domain after the consolidation slot, through the same persisted-identity path, and a `trim` phase after the catalog projection drain that removes acknowledged catalog outbox records through a fixed-consumer path (`CatalogProjectionMaterializer::trim_once`) that installs no binding metadata in the catalog root; the operator endpoint still refuses catalog trims (`docs/runbooks/control-store-worker.md`).
- Metric emitters `arco_state_store_maintenance_published_total{domain,kind}`, `arco_state_store_retention_purged_rows_total{domain,reason}` and `arco_control_store_outbox_trimmed_records_total{domain,consumer}`.
- Catalog audit projection: for every acknowledged `control/v1` catalog mutation the projection materializer writes one immutable single-row Parquet file under `control/v1/projections/catalog-audit/dt=YYYY-MM-DD/` before it acknowledges the intent, and the control-store worker's GC phase deletes day partitions older than the audit retention: `ARCO_CONTROL_STORE_AUDIT_RETENTION_DAYS` (default 400, at least 30) and at most `ARCO_CONTROL_STORE_AUDIT_SWEEP_MAX_OBJECTS` deletions per run (default 4096) (`docs/guide/src/reference/system-catalog.md`).
- Catalog idempotency receipts carry a 24-hour expiry hint (`CATALOG_RECEIPT_RETENTION_MS`), so the retention horizon purges a receipt strictly after `occurredAtMs + 25 h`.
- Restore key policies: `RestoreKeyPolicy` (at most 16 canonical excluded key prefixes with a `sha256:<hex>` digest) and `ControlMvpRestoreParticipant::with_key_policy`. The catalog's `catalog_restore_key_policy()` excludes idempotency receipts (key tag 3), and `catalog_restore_participant(store)` builds the catalog-domain restore participant with it; the S3 qualification binary restores the catalog through it.
- Catalog restore projection: the catalog projection materializer recognises a restore notice (record id `restore:{restore_id}:{attempt}:{domain}`), authenticates it against the committed restore (`ControlMvpStateStore::resolve_restore_notice_source`, `ControlMvpRestoreNoticeView`, `ControlMvpResolvedRestoreNotice`, `ControlMvpProjectionOutboxRecord::claims_restore_notice`), and publishes the restored catalog as a snapshot at the restore sequence plus one `system.catalog.audit` row (family `restore_domain`, actor `restore`, operation id = the notice record id). A malformed or lineage-refuted notice is quarantined `INVALID_RESTORE_NOTICE`. A restore wakes no post-commit drain, so its notice is materialized on the next drain (`docs/guide/src/reference/system-catalog.md`).

All state-store program surfaces above are landed with CI-run test suites but are deliberately non-authoritative: the `control/v1` catalog authority is route-wired for exactly one root configured through `ARCO_CATALOG_CONTROL_V1_*` (default-disabled; every other root stays legacy), it is not authoritative on any deployed root, and the control-store prototype has not passed its Phase 3C promotion gate (see `docs/guide/src/reference/control-plane-scope.md`).

### Changed
- **Breaking for Rust 0.3.0:** moved the published
  `arco_core::ObjectStoreBackend` adapter to
  `arco_storage_object_store::ObjectStoreBackend`. Runtime callers that used
  `ObjectStoreBackend::from_bucket` must use `arco_storage::from_bucket`;
  custom adapters must depend on `arco-storage-object-store` and provide an
  explicit single-attempt conditional-write client.
- deps(rust): bumped `serde_with` from 3.16.1 to 3.21.0 (#321).
- Catalog audit records are no longer stored in the `control/v1` authority KV; they ride the projection intent into the catalog audit projection. Key tag 4 is retired and reserved, and format-9 roots written before this change keep any tag-4 rows they hold.
- A keyed catalog request replays its original response for at least 24 hours. After its receipt is purged the request re-executes under the same operation id; while the earlier projection intent is still in the outbox it fails with a `projection intent` conflict (409) until the worker drains and trims that intent. A quarantined intent is never acknowledged or trimmed: a transient quarantine cause clears on a later drain, but a persistent one (for example divergent artifact bytes) keeps that operation family and idempotency key returning 409 until the quarantine is resolved; check the drain's `quarantined_records`.
- Restore plan version 8 replaces version 7 and binds `restore_key_policy_sha256`. Plans 1 through 7 are supersession-only, and a version-7 plan inspects `Superseded` even when its restore landed. A plan rendered under another key policy is superseded rather than applied, and a landed version-8 plan inspects `Visible` whatever the policy (plans 1 through 7 inspect `Superseded` before any lineage check). Bounded authority-8 restore planning and advance refuse a non-empty key policy.
- Catalog restores delete idempotency receipts instead of restoring them, so a keyed request replayed after a restore re-executes; while its earlier projection intent is still in the outbox, the re-execution fails with the 409 `projection intent` conflict (unless the command fails first) until the worker drains and trims that intent. Receipts no longer count against the restore source scan's 64 MiB budget (about 119k receipts filled it, so a pilot-rate restore failed planning); their deletes share the restore's single L0 segment, which holds roughly 390k live receipts, and an overflow fails planning with a `Validation` error naming the restore and its put, delete and excluded-key delete counts. The deletes are tombstones kept until the retention horizon passes the restore sequence (at least 30 days).
- Catalog audit file names replace every `:` of the operation id with `-`. Mutation operation ids contain none, so their names are unchanged; read `operation_id` from the row, never from the file name.
- **Breaking for `control/v1` roots:** authority format 9 is a hard cut from format 7. Every canonical digest frames the new format number, format-7 artifacts and eight-column format-1 segments fail closed, and there is no conversion or dual reader (no production root existed on format 7; format 8 remains the test-only bounded authority).

### Fixed
- Update certificate-validation/root dependencies and Python `anyio`, `certifi`, and `virtualenv` for current security advisories. Re-review the blocked quick-xml exceptions with a 2026-11-20 deadline and an explicit R2 reachability assessment.
- Writer-authority claims are fenced by claim id, so an ambiguous claim adopts only its exact claimed bytes.
- Catalog operation ids are family-qualified, so operations of different families can no longer share an id.
- Range-empty assertions ignore tombstoned rows, so a range holding only deletions counts as empty.
- Head-pin conflicts on control-bound catalog routes are retried within the conflict budget and return `Retry-After` on exhaustion.
- Projection drains are coalesced and acknowledgements retried, so overlapping wakes share one drain instead of duplicating or dropping work.
- A terminal projection quarantine status is retained across later successes and retryable failures; only a newer terminal state replaces it.
- Control-bound catalog routes reject `%` in request and scope identifiers with a 400 instead of failing later at the first artifact write.
- The Terraform sole-writer IAM grant (`api_write_state_store`) is conditioned on the `control/` prefix the kernel writes instead of the unused `state-store/` prefix.
- Restores no longer leave the catalog projection terminal. The restore notice was quarantined `INVALID_PROJECTION_INTENT`, never acknowledged or trimmed, and no snapshot was published at the restore sequence. Notices quarantined before this fix stay quarantined and need operator resolution (`docs/runbooks/control-store-worker.md`).
- Bounded checkpoint capture (`prepare_bounded_checkpoint`, used by the mixed workspace capture) carries the retention horizon certificate, so a capture no longer fails when a format-9 domain's HEAD is a horizon manifest. That path is reachable only with a synthetic authority-8 domain under `test-utils`.

## [0.2.1] - 2026-06-27
### Added
- ADR-041 tiered object-storage orchestration event-log implementation, deterministic local pipeline UAT, and deployed-UAT readiness/provenance guardrails.
- Batch 7 catalog I/O and Tier-1 write-amplification baselines, flow-boundary guardrails, and refreshed crate/architecture documentation.

### Changed
- Promoted workspace crates, Python packages, generated OpenAPI metadata, release notes, and release-prep validation to `0.2.1`.
- Hardened orchestration dispatch, callback, retry, compaction, pagination, and unknown-event handling across API, flow, worker, and Python surfaces.
- Strengthened public API contracts for enum policy, idempotency, JSON casing, pagination, OpenAPI coverage, and compactor lock-race behavior.

### Fixed
- Closed catalog and Iceberg correctness gaps around idempotency markers, stale-marker takeover, credential-vending scope, orphaned snapshot recovery, and public protocol compatibility.
- Applied shared public-route rate limiting, internal-error redaction, thrift allocation bounds, and JWT feature-provider compatibility for Iceberg and Unity Catalog protocol surfaces.
- Preserved deployed UAT as an explicit live-proof gate instead of claiming completion from local or readiness-only evidence.

### Removed
- Removed the server-side SQL query endpoints and DataFusion runtime from Arco.
- Removed the catalog inventory `query_handle` field; inventory response version is now 2.

### Changed
- Signed-URL tests now cover Arco's HTTP and Parquet publication contract without a query engine.

## [0.2.0] - 2026-05-31
### Added
- Catalog control-plane release surface covering scoped metastore mutations, catalog product APIs, Unity Catalog compatibility inventory, and system-table contracts.
- Orchestration control-plane contracts for root transactions, task-token callbacks, worker dispatch envelopes, and output visibility lifecycle coverage.
- Release gates for CI parity, repository hygiene, integrity checks, proto compatibility, and release-tag discipline.

### Changed
- Raised the supported Rust toolchain and local release-doctor expectation to Rust 1.88.
- Aligned the CI and local release-doctor Buf pin to 1.70.0.
- Promoted workspace crates, Python packages, generated OpenAPI metadata, and release inputs to `0.2.0`.
- Tightened release documentation around catalog governance, storage-governance compatibility, and release verification policy.

### Fixed
- Made Tier-1 catalog snapshot publication retry-safe by accepting byte-identical immutable snapshot collisions while rejecting divergent content.
- Reconciled repository hygiene checks with intentional legacy protobuf removal documentation and internal plan-to-plan references.
- Cleaned vendored Thrift whitespace so release diffs pass whitespace checks.

## [0.1.5] - 2026-04-11
### Added
- Server-side SQL query endpoint at `/api/v1/query` backed by DataFusion with Arrow IPC or JSON output.
- Control-plane transaction APIs and flow cutover wiring for orchestration callback workflows landed on `main`.
- Orchestration output visibility lifecycle coverage now spans the API, worker callbacks, and flow execution surfaces.
### Changed
- Promoted workspace, SDK, and release metadata to `0.1.5` while reserving planned protobuf-breaking contract changes for `2.0.0`.
- Refreshed `README.md`, `RELEASE.md`, and release-note templates to align with mdBook-first docs and CI/release artifact policy.
### Fixed
- Hardened orchestration compactor publication and control-plane repair publication paths on the release line.

## [0.1.4] - 2026-02-18
### Fixed
- Release SBOM now verifies signed release tags against repository-pinned SSH allowed signers (`.github/release-signers.allowed`) to avoid external GitHub-key registration dependency.

## [0.1.3] - 2026-02-18
### Fixed
- Release-tag signature verification now succeeds in GitHub-hosted SBOM workflow by using a verified tagger identity for signed release tags.

## [0.1.2] - 2026-02-18
### Fixed
- Release SBOM CI wait logic now polls commit check-runs for `Release Tag Discipline`, preventing false timeouts on tag releases.

## [0.1.1] - 2026-02-18
### Added
- Gate 1 release-discipline hardening: signed-tag checks, immutable release-evidence collection, and release-tag CI/SBOM enforcement artifacts.
## [0.1.0] - 2025-12-31
### Added
- Initial published baseline for the catalog MVP audit.
