//! Operator root migration for Delta coordinator state written before root
//! binding, through `POST /internal/delta/tables/{table_id}/root-migration`.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::too_many_lines,
    reason = "migration contract setup must fail immediately when a fixture or response is invalid"
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_api::config::{Config, Posture};
use arco_api::server::ServerBuilder;
use arco_core::audit::{AuditAction, AuditEmitter, TestAuditSink};
use arco_core::storage::{
    ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{DeltaPaths, ScopedStorage};
use arco_delta::{DeltaCoordinatorState, InflightCommit};
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, Request, StatusCode, header};
use bytes::Bytes;
use chrono::Utc;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const OPERATOR_GROUP: &str = "group:delta-operators";
const OPERATOR: &str = "delta-operator";
const WRITER: &str = "delta-writer";
const RESOURCE: &str = "delta/root-migration";

/// What an armed fault does to the next write of its key.
#[derive(Debug, Clone)]
enum Fault {
    /// The write fails before it reaches storage.
    Fail,
    /// The write never completes, as when the platform gives up on the call.
    Stall,
    /// Another writer rewrites this scope-relative key just before the write.
    RewriteFirst(String),
}

/// Memory storage with one armed fault for the next write of one exact key.
#[derive(Debug, Default)]
struct FaultyStorage {
    inner: MemoryBackend,
    armed: Mutex<Option<(String, Fault)>>,
}

fn scoped(path: &str) -> String {
    format!("tenant={TENANT}/workspace={WORKSPACE}/{path}")
}

impl FaultyStorage {
    /// Arms `fault` for the next write of the scope-relative `path`.
    fn arm(&self, path: &str, fault: Fault) {
        *self.armed.lock().expect("lock") = Some((scoped(path), fault));
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultyStorage {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let fault = {
            let mut armed = self.armed.lock().expect("lock");
            if armed.as_ref().is_some_and(|(key, _)| key == path) {
                armed.take().map(|(_, fault)| fault)
            } else {
                None
            }
        };
        match fault {
            None => self.inner.put(path, data, precondition).await,
            Some(Fault::Fail) => Err(arco_core::Error::storage(format!(
                "injected write failure: {path}"
            ))),
            Some(Fault::Stall) => std::future::pending().await,
            Some(Fault::RewriteFirst(other)) => {
                let other = scoped(&other);
                let current = self.inner.get(&other).await?;
                self.inner
                    .put(&other, current, WritePrecondition::None)
                    .await?;
                self.inner.put(path, data, precondition).await
            }
        }
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// Creates the catalog and schema, and nothing else.
const CATALOG_ADMIN: &str = "catalog-admin";

struct Harness {
    router: axum::Router,
    backend: Arc<FaultyStorage>,
    storage: ScopedStorage,
    audit: Arc<TestAuditSink>,
}

/// The server configuration of the harness, with or without the operator routes.
fn config(operator_endpoints: bool) -> Config {
    let mut config = Config {
        debug: true,
        posture: Posture::Dev,
        ..Config::default()
    };
    config.control_store_operator_endpoints = operator_endpoints;
    config.control_store_operator_group = operator_endpoints.then(|| OPERATOR_GROUP.to_string());
    config
}

impl Harness {
    async fn new(operator_endpoints: bool) -> Self {
        let backend = Arc::new(FaultyStorage::default());
        let audit = Arc::new(TestAuditSink::new());
        let shared: Arc<dyn StorageBackend> = backend.clone();
        let router = Self::router(&backend, &audit, config(operator_endpoints));
        let storage = ScopedStorage::new(shared, TENANT, WORKSPACE).expect("scoped storage");
        let harness = Self {
            router,
            backend,
            storage,
            audit,
        };
        arco_test_utils::seed_metastore_admin(&harness.storage, CATALOG_ADMIN).await;
        for (uri, name) in [
            ("/api/v1/catalogs", "analytics"),
            ("/api/v1/catalogs/analytics/schemas", "sales"),
        ] {
            let (status, _, body) = harness
                .post(
                    uri,
                    &json!({ "name": name }),
                    &[("X-User-Id", CATALOG_ADMIN)],
                )
                .await;
            assert_eq!(status, StatusCode::CREATED, "{body}");
        }
        harness
    }

    fn router(
        backend: &Arc<FaultyStorage>,
        audit: &Arc<TestAuditSink>,
        config: Config,
    ) -> axum::Router {
        let shared: Arc<dyn StorageBackend> = backend.clone();
        ServerBuilder::new()
            .config(config)
            .storage_backend(shared)
            .audit_emitter(Arc::new(AuditEmitter::with_test_sink(audit.clone())))
            .build()
            .test_router()
    }

    /// Serves the same storage and audit sink with `config`.
    fn reconfigure(&mut self, config: Config) {
        self.router = Self::router(&self.backend, &self.audit, config);
    }

    async fn post(
        &self,
        uri: &str,
        body: &Value,
        headers: &[(&str, &str)],
    ) -> (StatusCode, HeaderMap, Value) {
        let mut request = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .header("X-Tenant-Id", TENANT)
            .header("X-Workspace-Id", WORKSPACE);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = self
            .router
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("response body");
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, headers, body)
    }

    async fn migrate(
        &self,
        table_id: &str,
        body: &Value,
        groups: Option<&str>,
    ) -> (StatusCode, HeaderMap, Value) {
        let mut headers = vec![("X-User-Id", OPERATOR)];
        headers.extend(groups.map(|groups| ("X-Groups", groups)));
        self.post(
            &format!("/internal/delta/tables/{table_id}/root-migration"),
            body,
            &headers,
        )
        .await
    }

    /// Registers a Delta table, at `location` or at its default root, owned by
    /// the writer.
    async fn create_table(&self, name: &str, location: Option<&str>) -> Uuid {
        // The writer creates tables in analytics.sales (USE_CATALOG, USE_SCHEMA,
        // CREATE_TABLE), and the request carries that principal.
        arco_test_utils::seed_table_creator(&self.storage, "analytics", "sales", WRITER).await;
        let (status, _, body) = self
            .post(
                "/api/v1/catalogs/analytics/schemas/sales/tables",
                &json!({
                    "name": name,
                    "format": "delta",
                    "columns": [],
                    "description": null,
                    "location": location,
                }),
                &[("X-User-Id", WRITER)],
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let table_id = body["id"].as_str().expect("table id");
        arco_test_utils::seed_table_owner(&self.storage, table_id, WRITER).await;
        table_id.parse().expect("table UUID")
    }

    async fn put(&self, path: &str, bytes: Bytes) -> String {
        match self
            .storage
            .put_raw(path, bytes, WritePrecondition::DoesNotExist)
            .await
            .expect("seed object")
        {
            WriteResult::Success { version } => version,
            WriteResult::PreconditionFailed { .. } => panic!("{path} already exists"),
        }
    }

    /// Seeds history the way 0.3.0 left it: logs `0..=latest`, coordinator state
    /// without a root binding, and optionally an expired reservation of
    /// `latest + 1`, whose staged payload can be missing.
    async fn seed_v030(
        &self,
        log_root: &DeltaPaths,
        latest: i64,
        reservation: Option<bool>,
    ) -> Option<InflightCommit> {
        for version in 0..=latest {
            self.put(
                &log_root.delta_log_json(version).expect("log path"),
                log(version),
            )
            .await;
        }
        let inflight = match reservation {
            Some(staged) => {
                let staged_path = log_root.staging_payload(&Uuid::now_v7().to_string());
                let staged_version = self.put(&staged_path, log(latest + 1)).await;
                if !staged {
                    self.storage
                        .delete(&staged_path)
                        .await
                        .expect("lose the staged payload");
                }
                let now_ms = Utc::now().timestamp_millis();
                Some(InflightCommit {
                    commit_id: Uuid::now_v7().to_string(),
                    read_version: Some(latest),
                    version: latest + 1,
                    staged_path,
                    staged_version,
                    started_at_ms: now_ms - 600_000,
                    expires_at_ms: now_ms - 300_000,
                })
            }
            None => None,
        };
        let state = DeltaCoordinatorState {
            latest_version: latest,
            inflight: inflight.clone(),
        };
        self.put(
            &log_root.coordinator_state(),
            Bytes::from(serde_json::to_vec(&state).expect("serialize 0.3.0 state")),
        )
        .await;
        inflight
    }

    async fn objects(&self) -> BTreeMap<String, String> {
        self.storage
            .list_meta("")
            .await
            .expect("list scope")
            .into_iter()
            .map(|meta| (meta.path.as_str().to_string(), meta.version))
            .collect()
    }

    fn audits(&self, action: AuditAction) -> Vec<String> {
        self.audit
            .events()
            .into_iter()
            .filter(|event| event.action == action)
            .map(|event| event.resource)
            .collect()
    }

    async fn stage_and_commit(&self, table_id: Uuid, read_version: i64) -> Value {
        let (status, _, staged) = self
            .post(
                &format!("/api/v1/delta/tables/{table_id}/commits/stage"),
                &json!({ "payload": "{\"commitInfo\":{\"after\":\"migration\"}}\n" }),
                &[("X-User-Id", WRITER)],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{staged}");
        let key = Uuid::now_v7().to_string();
        let (status, _, committed) = self
            .post(
                &format!("/api/v1/delta/tables/{table_id}/commits"),
                &json!({
                    "read_version": read_version,
                    "staged_path": staged["staged_path"],
                    "staged_version": staged["staged_version"],
                }),
                &[("X-User-Id", WRITER), ("Idempotency-Key", &key)],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{committed}");
        committed
    }
}

fn log(seed: i64) -> Bytes {
    Bytes::from(format!("{{\"commitInfo\":{{\"seed\":{seed}}}}}\n"))
}

#[tokio::test]
async fn operator_root_migration_upgrades_a_v030_table() {
    let harness = Harness::new(true).await;
    let location = "warehouse/sales/legacy_orders";
    let table_id = harness.create_table("legacy_orders", Some(location)).await;
    let paths = DeltaPaths::new(table_id, location).expect("registered root");
    let reservation = harness
        .seed_v030(&paths, 64, Some(true))
        .await
        .expect("reservation");
    let id = table_id.to_string();

    let (status, _, body) = harness
        .post(
            &format!("/api/v1/delta/tables/{id}/commits/stage"),
            &json!({ "payload": "{}\n" }),
            &[("X-User-Id", WRITER)],
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["message"], "delta_coordinator_root_migration_required");

    // Operator authority is checked before the request is parsed.
    for target in [id.as_str(), "not-a-uuid"] {
        let (status, _, _) = harness.migrate(target, &json!({}), None).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    assert_eq!(
        harness.audits(AuditAction::ControlStoreDeny),
        vec![RESOURCE.to_string(), RESOURCE.to_string()]
    );
    let operator = Some(OPERATOR_GROUP);
    for (target, body, expected) in [
        ("not-a-uuid", json!({}), StatusCode::BAD_REQUEST),
        (
            id.as_str(),
            json!({ "apply": "yes" }),
            StatusCode::BAD_REQUEST,
        ),
        (
            id.as_str(),
            json!({ "unknown": true }),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, _, _) = harness.migrate(target, &body, operator).await;
        assert_eq!(status, expected, "{target} {body}");
    }
    let (status, _, _) = harness
        .migrate(&Uuid::now_v7().to_string(), &json!({}), operator)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let before = harness.objects().await;
    let (status, headers, plan) = harness.migrate(&id, &json!({}), operator).await;
    assert_eq!(status, StatusCode::OK, "{plan}");
    assert_eq!(
        headers
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(plan["table_root"], location);
    assert_eq!(plan["outcome"], "ready");
    assert_eq!(plan["latest_version"], 64);
    assert_eq!(plan["finalized_version"], 65);
    assert_eq!(plan["verified_versions"], 65);
    assert_eq!(plan["inflight"]["resolution"], "finalize");
    assert_eq!(plan["digests"], "absent");
    assert_eq!(harness.objects().await, before, "a dry run writes nothing");
    assert!(harness.audits(AuditAction::ControlStoreMutate).is_empty());

    let (status, _, report) = harness
        .migrate(&id, &json!({ "apply": true }), operator)
        .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["outcome"], "bound");
    assert_eq!(report["finalized_version"], 65);
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate),
        vec![
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:bind:finalize"),
        ]
    );

    // The reservation's original request replays its finalized version.
    let (status, _, replayed) = harness
        .post(
            &format!("/api/v1/delta/tables/{id}/commits"),
            &json!({
                "read_version": 64,
                "staged_path": reservation.staged_path,
                "staged_version": reservation.staged_version,
            }),
            &[
                ("X-User-Id", WRITER),
                ("Idempotency-Key", &reservation.commit_id),
            ],
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["version"], 65);

    let committed = harness.stage_and_commit(table_id, 65).await;
    assert_eq!(committed["version"], 66);
    assert_eq!(
        committed["delta_log_path"],
        paths.delta_log_json(66).expect("log path")
    );

    let (status, _, again) = harness
        .migrate(&id, &json!({ "apply": true }), operator)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again["outcome"], "already_bound");
    assert_eq!(harness.audits(AuditAction::ControlStoreMutate).len(), 2);
}

#[tokio::test]
async fn relocation_and_abandonment_are_named_in_the_audit_record() {
    let harness = Harness::new(true).await;
    let location = "warehouse/sales/preview_orders";
    let table_id = harness.create_table("preview_orders", Some(location)).await;
    // 0.3.0 Unity Catalog preview commits wrote under tables/{table_id}, and
    // the reservation's staged payload is gone.
    harness
        .seed_v030(&DeltaPaths::legacy(table_id), 0, Some(false))
        .await;
    let id = table_id.to_string();
    let operator = Some(OPERATOR_GROUP);

    for (body, code) in [
        (json!({}), "delta_root_migration_legacy_logs_present"),
        (
            json!({ "relocate_legacy_logs": true }),
            "delta_root_migration_inflight_unrecoverable",
        ),
    ] {
        let (status, _, refusal) = harness.migrate(&id, &body, operator).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(refusal["message"], code);
    }

    let (status, _, report) = harness
        .migrate(
            &id,
            &json!({
                "apply": true,
                "relocate_legacy_logs": true,
                "abandon_unrecoverable_inflight": true,
            }),
            operator,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["outcome"], "bound");
    assert_eq!(report["relocated_versions"], 1);
    assert_eq!(report["inflight"]["resolution"], "abandon");
    assert_eq!(report["finalized_version"], 0);
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate),
        vec![
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:relocate:bind:abandon"),
        ]
    );

    let committed = harness.stage_and_commit(table_id, 0).await;
    assert_eq!(committed["version"], 1);
    assert_eq!(
        committed["delta_log_path"],
        format!("{location}/_delta_log/00000000000000000001.json")
    );
}

#[tokio::test]
async fn a_failed_apply_is_audited_and_a_rerun_converges() {
    let harness = Harness::new(true).await;
    let location = "warehouse/sales/stuck_orders";
    let table_id = harness.create_table("stuck_orders", Some(location)).await;
    let paths = DeltaPaths::new(table_id, location).expect("registered root");
    let reservation = harness
        .seed_v030(&paths, 1, Some(true))
        .await
        .expect("reservation");
    let id = table_id.to_string();
    let operator = Some(OPERATOR_GROUP);

    // The root binds, then the recovered commit's receipt write fails.
    harness.backend.arm(
        &paths.idempotency_marker(&reservation.commit_id),
        Fault::Fail,
    );
    let (status, _, _) = harness
        .migrate(&id, &json!({ "apply": true }), operator)
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate),
        vec![
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:failed"),
        ]
    );

    let (status, _, report) = harness
        .migrate(&id, &json!({ "apply": true }), operator)
        .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["outcome"], "recovered");
    assert_eq!(report["finalized_version"], 2);
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate),
        vec![
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:failed"),
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:finalize"),
        ]
    );
    assert_eq!(harness.stage_and_commit(table_id, 2).await["version"], 3);
}

#[tokio::test]
async fn an_apply_cut_off_during_a_write_is_already_audited() {
    let harness = Harness::new(true).await;
    let location = "warehouse/sales/slow_orders";
    let table_id = harness.create_table("slow_orders", Some(location)).await;
    let paths = DeltaPaths::new(table_id, location).expect("registered root");
    harness.seed_v030(&paths, 1, None).await;
    let id = table_id.to_string();
    let operator = Some(OPERATOR_GROUP);
    let apply = json!({ "apply": true });

    // The binding write never returns, and the platform gives up on the call,
    // which drops the request while the write may still land.
    harness
        .backend
        .arm(&paths.coordinator_state(), Fault::Stall);
    let cut_off = tokio::time::timeout(
        Duration::from_millis(200),
        harness.migrate(&id, &apply, operator),
    )
    .await;
    assert!(cut_off.is_err(), "the apply was still writing");
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate),
        vec![format!("{RESOURCE}:{id}:apply")],
        "the apply is recorded before its first write"
    );

    let (status, _, report) = harness.migrate(&id, &apply, operator).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["outcome"], "bound");
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate),
        vec![
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:bind"),
        ]
    );
}

#[tokio::test]
async fn a_binding_lost_after_relocation_is_audited_as_failed() {
    let harness = Harness::new(true).await;
    let location = "warehouse/sales/raced_orders";
    let table_id = harness.create_table("raced_orders", Some(location)).await;
    let paths = DeltaPaths::new(table_id, location).expect("registered root");
    harness
        .seed_v030(&DeltaPaths::legacy(table_id), 1, None)
        .await;
    let id = table_id.to_string();
    let operator = Some(OPERATOR_GROUP);
    let relocate = json!({ "apply": true, "relocate_legacy_logs": true });

    // Another writer changes the coordinator state while the logs relocate.
    harness.backend.arm(
        &paths.delta_log_json(0).expect("log path"),
        Fault::RewriteFirst(paths.coordinator_state()),
    );
    let (status, _, refusal) = harness.migrate(&id, &relocate, operator).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refusal}");
    assert_eq!(refusal["message"], "delta_root_migration_state_changed");
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate),
        vec![
            format!("{RESOURCE}:{id}:apply"),
            format!("{RESOURCE}:{id}:failed"),
        ]
    );

    // The copies verify on a re-run, which binds without copying again.
    let (status, _, report) = harness.migrate(&id, &relocate, operator).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["outcome"], "bound");
    assert_eq!(report["relocated_versions"], 0);
    assert_eq!(
        harness.audits(AuditAction::ControlStoreMutate).last(),
        Some(&format!("{RESOURCE}:{id}:bind"))
    );
}

#[tokio::test]
async fn owner_tables_must_resolve_to_the_default_root() {
    let harness = Harness::new(true).await;
    let operator = Some(OPERATOR_GROUP);
    // Event-stream and Usage owners always commit at tables/{table_id}, so a
    // registered location elsewhere would bind a root they never use.
    for (name, marker) in [
        ("activity_events", "event-streams/v1/tables"),
        ("surface_usage_hourly", "usage/v1/tables"),
    ] {
        let table_id = harness
            .create_table(name, Some(&format!("warehouse/owners/{name}")))
            .await;
        harness
            .put(
                &format!("{marker}/{table_id}.sha256"),
                Bytes::from_static(b"00"),
            )
            .await;
        let before = harness.objects().await;
        let (status, _, refusal) = harness
            .migrate(&table_id.to_string(), &json!({ "apply": true }), operator)
            .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            refusal["message"],
            "delta_root_migration_owner_root_mismatch"
        );
        assert_eq!(harness.objects().await, before);
    }

    // At the default root the owner's history migrates like any other table.
    let table_id = harness.create_table("default_root_activity", None).await;
    harness
        .put(
            &format!("event-streams/v1/tables/{table_id}.sha256"),
            Bytes::from_static(b"00"),
        )
        .await;
    harness
        .seed_v030(&DeltaPaths::legacy(table_id), 69, None)
        .await;
    let (status, _, report) = harness
        .migrate(&table_id.to_string(), &json!({ "apply": true }), operator)
        .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["outcome"], "bound");
    assert_eq!(report["table_root"], format!("tables/{table_id}"));
    assert_eq!(report["verified_versions"], 70);
}

#[tokio::test]
async fn configured_owner_tables_must_resolve_to_the_default_root() {
    let mut harness = Harness::new(true).await;
    let activity = harness
        .create_table("configured_activity", Some("warehouse/owners/activity"))
        .await;
    let usage = harness
        .create_table("configured_usage", Some("warehouse/owners/usage"))
        .await;
    // Owner bindings in configuration, before either owner has written the
    // durable marker it leaves on first use.
    let mut configured = config(true);
    let mut activity_tables = serde_json::Map::new();
    activity_tables.insert(format!("{TENANT}/{WORKSPACE}"), json!(activity));
    configured.unity_catalog.activity_tables =
        serde_json::from_value(Value::Object(activity_tables)).expect("activity binding");
    configured.usage_bindings = serde_json::from_value(json!([{
        "tenant": TENANT,
        "workspace": WORKSPACE,
        "table_id": usage,
        "transform_sha256": "0".repeat(64),
    }]))
    .expect("usage binding");
    harness.reconfigure(configured);

    for table_id in [activity, usage] {
        let before = harness.objects().await;
        let (status, _, refusal) = harness
            .migrate(
                &table_id.to_string(),
                &json!({ "apply": true }),
                Some(OPERATOR_GROUP),
            )
            .await;
        assert_eq!(status, StatusCode::CONFLICT, "{refusal}");
        assert_eq!(
            refusal["message"],
            "delta_root_migration_owner_root_mismatch"
        );
        assert_eq!(harness.objects().await, before);
    }
}

/// ADR-045 section 14.3: an applying migration writes coordinator state, so a
/// scope whose format-capability marker requires a higher writer level than
/// this binary refuses it before any write; a dry run is still served.
#[tokio::test]
async fn an_applying_migration_is_refused_under_a_marker_above_this_writer() {
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, minimums_above_this_writer,
        publish_format_marker,
    };

    let harness = Harness::new(true).await;
    let location = "warehouse/sales/gated_orders";
    let table_id = harness.create_table("gated_orders", Some(location)).await;
    let paths = DeltaPaths::new(table_id, location).expect("registered root");
    harness.seed_v030(&paths, 2, None).await;
    let mut marker = FormatCapabilityMarkerV1::new(
        harness.storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    marker.minimum = minimums_above_this_writer();
    publish_format_marker(&harness.storage, &marker)
        .await
        .expect("publish marker");
    let before = harness.objects().await;
    let id = table_id.to_string();
    let operator = Some(OPERATOR_GROUP);

    let (status, _, body) = harness
        .migrate(&id, &json!({ "apply": true }), operator)
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        body["code"], "CATALOG_AUTHORITY_UNSUPPORTED_FORMAT",
        "{body}"
    );
    assert_eq!(harness.objects().await, before, "nothing is written");

    let (status, _, body) = harness.migrate(&id, &json!({}), operator).await;
    assert_eq!(status, StatusCode::OK, "a dry run only reads: {body}");
    assert_eq!(harness.objects().await, before);
}

/// ADR-045 P2b review round 6 (blocker): an applying migration recovers a
/// native client commit left in flight after the scope's marker with that
/// in-flight's own request fingerprint. The commit's receipt write fails
/// after its log is written, its reservation expires, and the operator's
/// apply finalizes it; once the staged object is deleted, the original
/// caller's identical retry still settles the key from the receipt.
#[tokio::test]
async fn a_migration_recovers_a_post_marker_native_commit_with_its_fingerprint() {
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };

    let harness = Harness::new(true).await;
    let marker = FormatCapabilityMarkerV1::new(
        harness.storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    publish_format_marker(&harness.storage, &marker)
        .await
        .expect("publish marker");
    let location = "warehouse/sales/recovered_orders";
    let table_id = harness
        .create_table("recovered_orders", Some(location))
        .await;
    let paths = DeltaPaths::new(table_id, location).expect("registered root");
    let id = table_id.to_string();

    let (status, _, staged) = harness
        .post(
            &format!("/api/v1/delta/tables/{id}/commits/stage"),
            &json!({ "payload": "{\"commitInfo\":{\"after\":\"marker\"}}\n" }),
            &[("X-User-Id", WRITER)],
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{staged}");
    let key = Uuid::now_v7().to_string();
    let request = json!({
        "read_version": -1,
        "staged_path": staged["staged_path"],
        "staged_version": staged["staged_version"],
    });
    let commit = || async {
        harness
            .post(
                &format!("/api/v1/delta/tables/{id}/commits"),
                &request,
                &[("X-User-Id", WRITER), ("Idempotency-Key", &key)],
            )
            .await
    };

    // The receipt write fails after the log is written: the commit stays in
    // flight, with its fingerprint recorded in the coordinator state.
    harness
        .backend
        .arm(&paths.idempotency_marker(&key), Fault::Fail);
    let (status, _, body) = commit().await;
    assert!(status.is_server_error(), "{status}: {body}");
    assert!(
        harness
            .storage
            .head_raw(&paths.delta_log_json(0).expect("log path"))
            .await
            .expect("head")
            .is_some()
    );
    let state_path = paths.coordinator_state();
    let state_version = harness
        .storage
        .head_raw(&state_path)
        .await
        .expect("head")
        .expect("state")
        .version;
    let mut state: Value =
        serde_json::from_slice(&harness.storage.get_raw(&state_path).await.expect("state"))
            .expect("state json");
    assert!(state["inflight"].is_object(), "{state}");
    let now_ms = Utc::now().timestamp_millis();
    state["inflight"]["started_at_ms"] = json!(now_ms - 600_000);
    state["inflight"]["expires_at_ms"] = json!(now_ms - 300_000);
    assert!(matches!(
        harness
            .storage
            .put_raw(
                &state_path,
                Bytes::from(serde_json::to_vec(&state).expect("state bytes")),
                WritePrecondition::MatchesVersion(state_version),
            )
            .await
            .expect("expire the reservation"),
        WriteResult::Success { .. }
    ));

    let (status, _, report) = harness
        .migrate(&id, &json!({ "apply": true }), Some(OPERATOR_GROUP))
        .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["outcome"], "recovered", "{report}");
    assert_eq!(report["finalized_version"], 0, "{report}");
    let receipt: Value = serde_json::from_slice(
        &harness
            .storage
            .get_raw(&paths.idempotency_marker(&key))
            .await
            .expect("receipt"),
    )
    .expect("receipt json");
    assert!(
        receipt["request_fingerprint"].is_string(),
        "the recovered receipt records the in-flight's fingerprint: {receipt}"
    );

    harness
        .storage
        .delete(staged["staged_path"].as_str().expect("staged path"))
        .await
        .expect("delete the staged object");
    for _ in 0..2 {
        let (status, _, replayed) = commit().await;
        assert_eq!(status, StatusCode::OK, "{replayed}");
        assert_eq!(replayed["version"], 0);
    }
}

#[tokio::test]
async fn the_route_is_not_mounted_without_the_operator_endpoints() {
    let harness = Harness::new(false).await;
    let table_id = harness.create_table("orders", None).await;
    let (status, _, _) = harness
        .migrate(&table_id.to_string(), &json!({}), Some(OPERATOR_GROUP))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
