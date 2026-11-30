# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Root `docker-compose.yml` with digest-pinned S3 (MinIO-compatible), Azurite, and fake-gcs-server emulators, and a pull-request `Storage Emulators` workflow. It runs the S3 and Azure conformance suites and the fake-gcs-server subset with no cloud credentials. The live-cloud workflows remain the provider qualification gate (`docs/guide/src/reference/storage-emulator-fidelity.md`).
- Opt-in `GOOGLE_*` configuration for the GCS adapter: with `ARCO_GCS_USE_ENV_CONFIG=true`, `GcsStorageBackend::new` reads the upstream builder's `GOOGLE_*` settings, such as `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT_KEY`, and `GOOGLE_PROXY_URL`. Without the opt-in, nothing changes: no `GOOGLE_*` variable is read, so an `external_account` `GOOGLE_APPLICATION_CREDENTIALS` file is still ignored in favor of the default discovery (the gcloud user credentials file, then instance metadata). With the opt-in, unauthenticated access (`disable_oauth`), `GOOGLE_ALLOW_INVALID_CERTIFICATES`, and plain HTTP fail construction unless the service-account key's `gcs_base_url` names a host outside `googleapis.com`, such as an emulator. `gcs_base_url` is validated at construction with the HTTP client's URL parser and must keep its meaning when a path is appended. It is refused if it contains control characters, surrounding whitespace, userinfo, a query or fragment, or an invalid port, or if it is not in canonical form apart from host case. One trailing `/` is removed, and a trailing root dot on the host is ignored for the production check. The key must be a JSON object with distinct field names, at most one key source may be set, and a key file is read once for every client. Non-UTF-8 values for the opt-in or a `GOOGLE_*` variable are refused. The bucket argument overrides `GOOGLE_BUCKET`, and the unprefixed `SERVICE_ACCOUNT` alias is not read.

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
