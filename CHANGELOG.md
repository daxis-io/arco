# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Asset definitions can declare `publishes_output=False` for computation-only
  completion in manual, scheduled, sensor, and backfill runs and reruns.
  Worker-pull pilot assets without a native output must explicitly opt out; the
  default now retains the verified-output requirement instead of inferring an opt-out.
  Task responses expose `requiresVisibleOutput`.
- Automation runs freeze the deployed manifest and its task graph at acceptance.
  Backfill chunks now create one run per partition; existing chunk records retain
  their original single-run interpretation. Range and filter backfills resolve
  partition keys from the deployed manifest. New explicit backfills require
  canonical partition keys and `maxConcurrentRuns` limits active partition runs.
  Previously planned multi-partition chunks without a frozen plan and range or
  filter backfills without a pinned manifest cannot be reconstructed: recreate
  those backfills with canonical partition keys. Rust callers of
  `RunRequestProcessor` must await `reconcile_accepted` with scoped storage.
- Root `docker-compose.yml` with digest-pinned S3 (MinIO-compatible), Azurite, and fake-gcs-server emulators, and a pull-request `Storage Emulators` workflow. It runs the S3 and Azure conformance suites and the fake-gcs-server subset with no cloud credentials. Live-cloud provider qualification runs in private operations tooling against the public `live_conformance` suites (`docs/guide/src/reference/storage-emulator-fidelity.md`).
- Opt-in `GOOGLE_*` configuration for the GCS adapter: with `ARCO_GCS_USE_ENV_CONFIG=true`, `GcsStorageBackend::new` reads the upstream builder's `GOOGLE_*` settings, such as `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT_KEY`, and `GOOGLE_PROXY_URL`. Without the opt-in, nothing changes: no `GOOGLE_*` variable is read, so an `external_account` `GOOGLE_APPLICATION_CREDENTIALS` file is still ignored in favor of the default discovery (the gcloud user credentials file, then instance metadata). With the opt-in, unauthenticated access (`disable_oauth`), `GOOGLE_ALLOW_INVALID_CERTIFICATES`, and plain HTTP fail construction unless the service-account key's `gcs_base_url` names a host outside `googleapis.com`, such as an emulator. `gcs_base_url` is validated at construction with the HTTP client's URL parser and must keep its meaning when a path is appended. It is refused if it contains control characters, surrounding whitespace, userinfo, a query or fragment, or an invalid port, or if it is not in canonical form apart from host case. One trailing `/` is removed, and a trailing root dot on the host is ignored for the production check. The key must be a JSON object with distinct field names, at most one key source may be set, and a key file is read once for every client. Non-UTF-8 values for the opt-in or a `GOOGLE_*` variable are refused. The bucket argument overrides `GOOGLE_BUCKET`, and the unprefixed `SERVICE_ACCOUNT` alias is not read.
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

The table-read, event-stream, Usage, activity-event and governed-read surfaces stay off until they are configured through `ARCO_UNITY_CATALOG_TABLE_READS_ENABLED`, `ARCO_EVENT_STREAM_BINDINGS` or `ARCO_ACTIVITY_TABLE_BINDINGS`, `ARCO_USAGE_TABLE_BINDINGS` or `ARCO_GOVERNED_CATALOG_READ`, and event streams and Usage also stay off in debug mode. The managed-delta allocation and storage-probe routes are mounted by default and return 503 without `ARCO_MANAGED_DELTA_ROOT` (the probe checks `CREATE_TABLE` before the root); managed-root approval (`PUT`) also needs that root, while revocation (`DELETE`) does not. These surfaces authorize from metastore principal, catalog-object and grant records. The owner API above writes direct table `SELECT` grants for a caller that already holds table `MANAGE`, but no production API writes principal or catalog-object records or `MODIFY`, `CREATE_TABLE` or `MANAGE` grants yet (UC `PATCH /permissions/{securable_type}/{full_name}` still returns 501), so every one of these checks, including that API's own `MANAGE` check, denies every caller until those records exist. `docs/guide/src/reference/table-read-extension.md` documents the read, event stream, Usage, managed-root and table `SELECT` contracts.

### Changed

- **BREAKING for worker-pull pilot operators:** redeploy pilot manifests with
  `publishesOutput: false` on every asset without a native Delta `io`. Previously
  accepted runs are unaffected. Re-posting an old pilot manifest with the same
  idempotency key returns 400 because validation precedes the idempotency lookup;
  redeploy the corrected manifest with a new idempotency key. Otherwise, manifest deployment and `POST /runs`
  reject the asset with `worker-pull pilot assets without a native Delta output
  must declare publishesOutput: false`. This declaration enables computation-only
  completion for manual runs and reruns; automation still requires verified output.
- The control-plane root transaction lock and the orchestration batch repair locks now live under each workspace's key prefix instead of the bucket root, so workspaces no longer share one root lock. A deployment that grants lock access by key prefix needs that grant under the workspace prefix. The storage access contract records both families at the workspace root.
- Deployment infrastructure (Terraform, Cloud Build, and the deploy, rollback, revision-refresh and repair scripts) and credentialed live-cloud qualification (the provider workflows that read cloud secrets, the deployed IAM smoke job and the deployed UAT modes) moved to private operations tooling. Arco is cloud-neutral: operators deploy it with their own infrastructure (`docs/guide/src/operations/deploying.md`), the live provider suites stay public as `#[ignore]`d tests that run against a bucket and credentials you supply (`docs/guide/src/operations/live-provider-suites.md`), and provider adapters are covered in CI by the emulator-backed lanes (#504). A repository-hygiene guard now rejects tracked Terraform, Cloud Build and `infra/` files, and workflows that read secrets other than `GITHUB_TOKEN`, read repository variables, declare deployment environments or request OIDC tokens outside the allowlist.
- `infra/monitoring/` moved to `monitoring/`, and its OpenTelemetry Collector config exports through a neutral `otlp` exporter (`OTLP_EXPORT_ENDPOINT`) instead of Google Cloud Monitoring. `Dockerfile.cloudrun` is now the generic `Dockerfile`. `scripts/run_user_acceptance_pipeline_uat.sh` keeps only its deterministic and hygiene modes.
- **Breaking for native Delta writers:** `POST /api/v1/delta/tables/{table_id}/commits/stage` and `POST /api/v1/delta/tables/{table_id}/commits` require current table `MODIFY` from the metastore permission source that the Unity Catalog routes use, and return 403 `delta_modify_required` otherwise. A revocation between stage and commit rejects publication without changing durable state. Flow workers and other native callers need the grant, but no production API writes `MODIFY` grants or the principal and catalog-object records they depend on (the new owner API writes only direct table `SELECT`), so native Delta writes fail closed after upgrading (#470).
- **Breaking for Unity Catalog Delta clients:** `GET /api/2.1/unity-catalog/delta/preview/commits` requires table `SELECT`, and commit and backfill requests require table `MODIFY`, both checked before any side effect (#469). History comes from finalized coordinator state, and a request covering more than 100 versions or 8 MiB of logs returns 400; commit and backfill no longer list the whole `_delta_log`, and a table with Delta logs but no coordinator state returns 409 `delta_preview_log_migration_required` (#470).
- **Upgrade impact for Delta coordinator state:** both commit surfaces bind the coordinator to the registered Delta root before publication or recovery. State written before this change, including by 0.3.0, is adopted on first use only when it has no inflight reservation and at most 64 contiguous commits from version 0 under the registered root and, for a root other than `tables/{table_id}`, no logs under that legacy root. Otherwise stage, commit, replay and UC history return 409 `delta_coordinator_root_migration_required`, and no automated migration ships with this change. Because 0.3.0 UC preview commits always wrote under `tables/{table_id}`, a table committed that way and registered at any other location is blocked. A 0.3.0 replica rewrites coordinator state without the new root binding and log digests, so do not let 0.3.0 and newer replicas write the same tables during a rollout (#464, #469).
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

### Fixed
- Dependency advisories: zstd 0.13.4, zstd-safe 7.4.0 and zstd-sys 2.1.2 (RUSTSEC-2026-0391, RUSTSEC-2026-0395 through RUSTSEC-2026-0406 and RUSTSEC-2026-0410) and pulldown-cmark 0.13.6 (RUSTSEC-2026-0414 and RUSTSEC-2026-0433), plus a vendored backport of the upstream Arrow run-end validation fix into arrow-data 54.3.1 (RUSTSEC-2026-0442), whose unit suite runs in CI. cargo-deny allows CC0-1.0 only for tiny-keccak 2.0.2, an existing Iceberg credential dependency (#463).
- Dependency advisories: url 2.5.9 (RUSTSEC-2026-0592) and rustix 1.1.6 (RUSTSEC-2026-0486). The Iceberg REST integration-test client moves to 0.8, which replaces its Arrow and Parquet 55.2.0 dependencies (RUSTSEC-2026-0595) with 57.3.3. New 30-day exceptions cover the Chrono and Chrono TZ maintenance notices (RUSTSEC-2026-0543 and RUSTSEC-2026-0555, tracking #465), and the quick-xml exceptions (RUSTSEC-2026-0194 and RUSTSEC-2026-0195, tracking #327) are renewed after fresh upgrade probes; all four were granted with a 2026-12-24 review-by date and are assessed in `docs/runbooks/advisory-exceptions.md` (#466).
- The Unity Catalog facade and the native API commit a table to the same registered Delta root, so its `_delta_log` is no longer split between the legacy `tables/{table_id}` root and the registered location (#469).
- Storage-credential and external-location mutations reserve the ledger sequence that follows the replay they validated, so a mutation validated against an older ledger cut fails with 409 instead of committing (#476).
- The independent integration profile workflow installs Rust 1.88 with the `rust-toolchain.toml` components into a fresh Rustup home on each run, so a `cargo-clippy` component conflict on the runner no longer stops the packaged recovery job (#467).
- Governed disclosure rechecks tenant identity. A `CompiledPermissionSource` declares through the new `requires_tenant_identity_cut` method whether its views carry a tenant principal cut (`CompiledPermissionSet::with_tenant_identity_cut`), and a view is refused unless it carries a valid cut for the request tenant when the source requires one, and no cut otherwise. For views with a cut, table and path credential vending, table reads and descriptors, governed table discovery, event-stream appends, reads and pins, and Usage publication and reads recheck the cut together with the metastore watermark before writing or returning data or credentials, and fail closed when either has moved. The server's `MetastorePermissionSource` is not identity-aware, and its workspace compiler now refuses active grants that carry a tenant identity cut, so a workspace holding one denies every Unity Catalog and native Delta privilege check; no production API writes such grants (#495).
- Compiled permissions match a grant to a securable by object type as well as object ID (ports #481). A grant recorded for one securable type no longer compiles into an allow on a securable of another type that shares its ID, for example a schema and an external location. Parent references resolve over the typed chain, and missing, ambiguous or cyclic parents are rejected. The UC permission source always synthesizes the typed `METASTORE` root, so a catalog object that shares the metastore's ID no longer makes metastore grants inert.
- The vendored object_store, which parses S3, R2, Azure, GCS and HTTP storage XML, now resolves quick-xml 0.41.0, the release RustSec lists as patched for RUSTSEC-2026-0194 and RUSTSEC-2026-0195. A provider response with a start tag that declares more than 256 namespaces now fails as an invalid response. The duplicate-attribute check is much cheaper, but it is not resistant to attribute names crafted to collide, so a hostile provider can still make one start tag cost quadratic CPU; that residual RUSTSEC-2026-0194 risk stays open on #327. The older quick-xml copies remain only in the Iceberg REST test client. PR CI rejects any other dependency path to them: `cargo deny check bans` checks the edges cargo-deny resolves, and `.github/scripts/check_locked_bans.py` checks every edge in Cargo.lock, including ones that cargo-deny 0.18.9 leaves out.

### Fixed

- Redact authentication secrets in configuration, service state, and the debug output of credential and worker wire types.
- Redact worker-pull callback URLs, signing keys, bearer credentials, and managed Delta destination URLs in diagnostics.
- Native API conversions from `CoreError::Storage` and `CatalogError::Storage` return fixed public messages. Operator logs retain the cause with URL credentials and recognized credential fields masked, including dotted keys in compact and escaped JSON.

### Breaking (Rust API)

- `Config` wraps `metrics_secret`, `compactor_url`, and `orchestration_compactor_url`. `JwtConfig` wraps `hs256_secret` and `rs256_public_key_pem`. `CompactorAuthConfig` wraps `static_bearer_token` and `metadata_url`. `AuditConfig` wraps `actor_hmac_key`. `ControlV1CursorKeyConfig` no longer implements `Serialize`.
- `TaskTokenConfig.hs256_secret`, `MintedTaskToken.token`, and `InternalOidcConfig.{hs256_secret,jwks_url}` now use `Redacted<String>`, within `Option` where applicable.
- `DispatcherServiceConfig` and `SweeperServiceConfig` wrap `worker_dispatch_headers` and `orch_compactor_url`. `OrchestrationStateServiceOptions` wraps `orchestration_compactor_url`. `FoldState` wraps `tenant_secret`.
- `AntiEntropyConfig` wraps `compactor_id_token` and `compactor_url`. `arco_cli::{Cli, Config}` wrap `api_url` and `api_token`.
- `WorkerPullConfig` wraps `callback_base_url`, `claim_key`, `control_token`, and each session credential. `NativeDeltaTarget` wraps `analytical_location` and preserves its persisted JSON representation.
- `Config`, `JwtConfig`, `CompactorAuthConfig`, `AuditConfig`, `TaskTokenConfig`, and `AntiEntropyConfig` omit their wrapped credential and URL fields when serialized. Supply those fields again when restoring a configuration from JSON.
- `CompactorClient::new_with_auth` and `OrchestrationStateService::with_orchestration_compactor_url` accept their URL as `impl Into<Redacted<String>>`. Use `.into()` or `Redacted::new` for wrapped struct fields.
- The native API conversion from `CoreError::Storage` returns HTTP 500 with the message `Storage operation failed`.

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
