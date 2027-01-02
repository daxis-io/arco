//! Integration tests for control-plane transaction commit and lookup APIs.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::expect_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::too_many_lines)]

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use prost::Message;
use tower::ServiceExt;

use arco_catalog::{CatalogReader, WriteOptions};
use arco_core::catalog_event::CatalogEvent;
use arco_core::catalog_paths::{CatalogDomain, CatalogPaths};
use arco_core::control_plane_transactions::{
    CatalogTxRecord, ControlPlaneIdempotencyRecord, ControlPlaneTxPaths, ControlPlaneTxStatus,
    OrchestrationTxRecord, RootTxManifest, RootTxReceipt,
};
use arco_core::orchestration_compaction::OrchestrationCompactRequest;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneTxDomain, ControlPlaneTxKind};
use arco_flow::orchestration::compactor::{CompactionVisibility, MicroCompactor};
use arco_proto::arco::catalog::v1::{
    CatalogControlPlaneScope, CatalogDdlOperation, CatalogObjectLifecycleState, ColumnDefinition,
    GrantMutation, MetastoreMutation, StorageCredential, TableFormat, UpdateTableOp,
    catalog_ddl_operation, metastore_mutation,
};
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, ApplyCatalogDdlResponse, CommitOrchestrationBatchRequest,
    CommitOrchestrationBatchResponse, CommitRootTransactionRequest, CommitRootTransactionResponse,
    DomainMutation, GetCatalogTransactionRequest, GetCatalogTransactionResponse,
    GetOrchestrationTransactionRequest, GetOrchestrationTransactionResponse,
    GetRootTransactionRequest, GetRootTransactionResponse, ScopedMetastoreMutation,
    TransactionDomain, TransactionStatus, domain_mutation,
};
use arco_proto::arco::orchestration::v1::orchestration_event_envelope;
use chrono::Utc;
#[path = "support/control_plane_transactions.rs"]
mod support;
#[path = "support/transaction_runs.rs"]
mod transaction_runs;
use transaction_runs::seed_runs as seed_transaction_runs;

use support::{
    SCHEMA, TENANT, USER, WORKSPACE, catalog_create_catalog_request,
    catalog_create_default_schema_request, catalog_create_schema_request,
    catalog_drop_table_request, catalog_grants, catalog_register_table_in_schema_request,
    catalog_register_table_in_schema_request_with_columns, catalog_register_table_request,
    catalog_rename_table_request, catalog_request, catalog_update_table_request,
    load_catalog_tx_record, load_idempotency_record, load_orchestration_tx_record,
    load_root_tx_record, orchestration_request, orchestration_request_with_event_id,
    post_error_json, post_protobuf, post_protobuf_without_idempotency, root_request,
    scoped_storage, seed_catalog, test_router, test_router_with_backend,
    test_router_with_config_backend,
};

async fn load_root_super_manifest(
    backend: Arc<dyn StorageBackend>,
    tx_id: &str,
) -> Result<RootTxManifest> {
    let storage = scoped_storage(backend);
    let bytes = storage
        .get_raw(&ControlPlaneTxPaths::root_super_manifest(tx_id))
        .await?;
    serde_json::from_slice(bytes.as_ref()).context("decode root super-manifest")
}

async fn load_root_commit_receipt(
    backend: Arc<dyn StorageBackend>,
    commit_id: &str,
) -> Result<Option<RootTxReceipt>> {
    let storage = scoped_storage(backend);
    match storage
        .get_raw(&ControlPlaneTxPaths::root_commit_receipt(commit_id))
        .await
    {
        Ok(bytes) => serde_json::from_slice(bytes.as_ref())
            .map(Some)
            .context("decode root commit receipt"),
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn load_orchestration_commit_receipt(
    backend: Arc<dyn StorageBackend>,
    commit_id: &str,
) -> Result<Option<arco_core::control_plane_transactions::OrchestrationTxReceipt>> {
    let storage = scoped_storage(backend);
    match storage
        .get_raw(&ControlPlaneTxPaths::orchestration_commit_receipt(
            commit_id,
        ))
        .await
    {
        Ok(bytes) => serde_json::from_slice(bytes.as_ref())
            .map(Some)
            .context("decode orchestration commit receipt"),
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn load_catalog_ledger_event_source(
    backend: Arc<dyn StorageBackend>,
    event_id: &str,
) -> Result<String> {
    let storage = scoped_storage(backend);
    let bytes = storage
        .get_raw(&CatalogPaths::ledger_event(
            CatalogDomain::Catalog,
            event_id,
        ))
        .await?;
    let envelope: CatalogEvent<serde_json::Value> =
        serde_json::from_slice(bytes.as_ref()).context("decode catalog ledger event")?;
    Ok(envelope.source)
}

async fn spawn_compacts_then_errors_server(backend: Arc<dyn StorageBackend>) -> String {
    let storage = scoped_storage(backend);
    let app = Router::new().route(
        "/compact",
        post(move |Json(request): Json<OrchestrationCompactRequest>| {
            let storage = storage.clone();
            async move {
                let result = MicroCompactor::new(storage)
                    .compact_events_fenced(
                        request.event_paths,
                        request.fencing_token,
                        &request.lock_path,
                    )
                    .await;
                match result {
                    Ok(result) if result.visibility_status == CompactionVisibility::Visible => {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({
                                "error": "compactor response lost after visible publish"
                            })),
                        )
                    }
                    Ok(result) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({
                            "error": format!("test compactor did not publish visibly: {:?}", result.visibility_status)
                        })),
                    ),
                    Err(error) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({
                            "error": format!("test compactor failed before injected response loss: {error}")
                        })),
                    ),
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ambiguous compactor server");
    let addr = listener.local_addr().expect("ambiguous compactor addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn http_protobuf_requests_require_current_contract_content_type() -> Result<()> {
    let router = test_router();
    let message = catalog_create_default_schema_request(
        "idem-http-contract-01",
        "req-http-contract-01",
        "legacy_wire_guard",
    );
    let request = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/transactions/applyCatalogDdl")
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-Request-Id", "req-http-contract-01")
        .header("Idempotency-Key", "idem-http-contract-01")
        .header(header::CONTENT_TYPE, "application/x-protobuf")
        .body(Body::from(message.encode_to_vec()))
        .context("build generic protobuf request")?;

    let response = router.oneshot(request).await.map_err(|err| match err {})?;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 256 * 1024)
        .await
        .context("read error response body")?;
    let error: serde_json::Value = serde_json::from_slice(&body).with_context(|| {
        format!(
            "parse JSON error response (status={status}): {}",
            String::from_utf8_lossy(&body)
        )
    })?;

    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(error["code"], "UNSUPPORTED_MEDIA_TYPE");
    assert!(
        error["message"]
            .as_str()
            .unwrap_or_default()
            .contains("proto=arco.controlplane.v1.ApplyCatalogDdlRequest")
    );

    Ok(())
}

fn metastore_storage_credential_root_request(name: &str) -> CommitRootTransactionRequest {
    CommitRootTransactionRequest {
        mutations: vec![DomainMutation {
            kind: Some(domain_mutation::Kind::Metastore(MetastoreMutation {
                op: Some(metastore_mutation::Op::StorageCredential(
                    StorageCredential {
                        credential_id: "cred_01".to_string(),
                        name: name.to_string(),
                        cloud: "aws".to_string(),
                        owner: "group:data-platform".to_string(),
                        lifecycle_state: CatalogObjectLifecycleState::Active as i32,
                        created_at: None,
                        updated_at: None,
                        ..Default::default()
                    },
                )),
            })),
        }],
    }
}

fn scoped_metastore_storage_credential_root_request(name: &str) -> CommitRootTransactionRequest {
    CommitRootTransactionRequest {
        mutations: vec![DomainMutation {
            kind: Some(domain_mutation::Kind::ScopedMetastore(
                ScopedMetastoreMutation {
                    scope: Some(CatalogControlPlaneScope {
                        tenant_id: TENANT.to_string(),
                        workspace_id: WORKSPACE.to_string(),
                        metastore_id: "metastore-a".to_string(),
                        request_id: "req-root-scoped-metastore-01".to_string(),
                    }),
                    mutation: Some(MetastoreMutation {
                        op: Some(metastore_mutation::Op::StorageCredential(
                            StorageCredential {
                                credential_id: "cred_01".to_string(),
                                name: name.to_string(),
                                cloud: "aws".to_string(),
                                owner: "group:data-platform".to_string(),
                                lifecycle_state: CatalogObjectLifecycleState::Active as i32,
                                created_at: None,
                                updated_at: None,
                                ..Default::default()
                            },
                        )),
                    }),
                },
            )),
        }],
    }
}

fn empty_metastore_grant_root_request() -> CommitRootTransactionRequest {
    CommitRootTransactionRequest {
        mutations: vec![DomainMutation {
            kind: Some(domain_mutation::Kind::Metastore(MetastoreMutation {
                op: Some(metastore_mutation::Op::Grant(GrantMutation { op: None })),
            })),
        }],
    }
}

#[derive(Debug)]
struct FailPrefixBackend {
    inner: MemoryBackend,
    fail_prefix: String,
    remaining_failures: std::sync::atomic::AtomicUsize,
}

impl FailPrefixBackend {
    fn new(fail_prefix: impl Into<String>, failures: usize) -> Self {
        Self {
            inner: MemoryBackend::new(),
            fail_prefix: fail_prefix.into(),
            remaining_failures: std::sync::atomic::AtomicUsize::new(failures),
        }
    }
}

#[async_trait]
impl StorageBackend for FailPrefixBackend {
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
        use std::sync::atomic::Ordering;

        if path.starts_with(&self.fail_prefix) {
            let remaining = self.remaining_failures.load(Ordering::SeqCst);
            if remaining > 0 {
                self.remaining_failures.fetch_sub(1, Ordering::SeqCst);
                return Err(arco_core::Error::storage(format!(
                    "injected failure for {path} with precondition {precondition:?}"
                )));
            }
        }

        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[derive(Debug)]
struct FailRootSuperManifestBackend {
    inner: MemoryBackend,
    remaining_failures: std::sync::atomic::AtomicUsize,
}

impl FailRootSuperManifestBackend {
    fn new(failures: usize) -> Self {
        Self {
            inner: MemoryBackend::new(),
            remaining_failures: std::sync::atomic::AtomicUsize::new(failures),
        }
    }
}

#[async_trait]
impl StorageBackend for FailRootSuperManifestBackend {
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
        use std::sync::atomic::Ordering;

        if path.contains("/transactions/root/") && path.ends_with(".manifest.json") {
            let remaining = self.remaining_failures.load(Ordering::SeqCst);
            if remaining > 0 {
                self.remaining_failures.fetch_sub(1, Ordering::SeqCst);
                return Err(arco_core::Error::storage(format!(
                    "injected failure for {path} with precondition {precondition:?}"
                )));
            }
        }

        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[derive(Debug)]
struct ReplaceIdempotencyBeforeFinalizeBackend {
    inner: MemoryBackend,
    full_idempotency_path: String,
    idempotency_key: String,
    request_hash: std::sync::Mutex<Option<String>>,
    replaced: std::sync::atomic::AtomicBool,
}

#[derive(Debug)]
struct VisibleCatalogRecordFaultBackend {
    inner: MemoryBackend,
    fault: std::sync::atomic::AtomicU8,
    triggered: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    pending_record: std::sync::Mutex<Option<(String, Bytes)>>,
    divergent_marker_key: std::sync::Mutex<Option<String>>,
}

impl VisibleCatalogRecordFaultBackend {
    const NONE: u8 = 0;
    const GATE_STALE_WINNER: u8 = 1;
    const LOSE_CATALOG_WRITE_RESPONSE: u8 = 2;
    const LOSE_ORCHESTRATION_WRITE_RESPONSE: u8 = 3;
    const DIVERGENT_CATALOG_MARKER_AFTER_RECORD: u8 = 4;
    const WINNER_POINTER_VERSION: &str = "competing-exact-winner";

    fn new() -> Self {
        Self {
            inner: MemoryBackend::new(),
            fault: std::sync::atomic::AtomicU8::new(Self::NONE),
            triggered: std::sync::atomic::AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            pending_record: std::sync::Mutex::new(None),
            divergent_marker_key: std::sync::Mutex::new(None),
        }
    }

    fn arm_stale_winner_gate(&self) {
        use std::sync::atomic::Ordering;

        self.triggered.store(false, Ordering::SeqCst);
        self.fault.store(Self::GATE_STALE_WINNER, Ordering::SeqCst);
    }

    fn arm_lost_write_response(&self) {
        use std::sync::atomic::Ordering;

        self.triggered.store(false, Ordering::SeqCst);
        self.fault
            .store(Self::LOSE_CATALOG_WRITE_RESPONSE, Ordering::SeqCst);
    }

    fn arm_lost_orchestration_write_response(&self) {
        use std::sync::atomic::Ordering;

        self.triggered.store(false, Ordering::SeqCst);
        self.fault
            .store(Self::LOSE_ORCHESTRATION_WRITE_RESPONSE, Ordering::SeqCst);
    }

    fn arm_divergent_catalog_marker(&self, idempotency_key: &str) {
        use std::sync::atomic::Ordering;

        self.triggered.store(false, Ordering::SeqCst);
        *self
            .divergent_marker_key
            .lock()
            .expect("divergent marker key lock") = Some(idempotency_key.to_string());
        self.fault.store(
            Self::DIVERGENT_CATALOG_MARKER_AFTER_RECORD,
            Ordering::SeqCst,
        );
    }

    async fn install_stale_repair_pending_winner(&self) -> Result<()> {
        self.entered.notified().await;
        let result = async {
            let (path, bytes) = self
                .pending_record
                .lock()
                .expect("pending visible record lock")
                .clone()
                .context("visible record write was not captured")?;
            let mut winner: CatalogTxRecord =
                serde_json::from_slice(bytes.as_ref()).context("decode pending visible record")?;
            winner.repair_pending = true;
            winner
                .result
                .as_mut()
                .context("pending visible record result missing")?
                .pointer_version = Self::WINNER_POINTER_VERSION.to_string();
            let outcome = self
                .inner
                .put(
                    &path,
                    Bytes::from(serde_json::to_vec(&winner)?),
                    WritePrecondition::None,
                )
                .await?;
            assert!(matches!(outcome, WriteResult::Success { .. }));
            Ok(())
        }
        .await;
        self.release.notify_one();
        result
    }

    fn is_visible_catalog_record_write(
        path: &str,
        data: &Bytes,
        precondition: &WritePrecondition,
    ) -> bool {
        path.contains("/transactions/catalog/")
            && matches!(
                precondition,
                WritePrecondition::DoesNotExist | WritePrecondition::MatchesVersion(_)
            )
            && serde_json::from_slice::<CatalogTxRecord>(data.as_ref())
                .is_ok_and(|record| record.status == ControlPlaneTxStatus::Visible)
    }

    fn is_visible_orchestration_record_write(
        path: &str,
        data: &Bytes,
        precondition: &WritePrecondition,
    ) -> bool {
        path.contains("/transactions/orchestration/")
            && matches!(
                precondition,
                WritePrecondition::DoesNotExist | WritePrecondition::MatchesVersion(_)
            )
            && serde_json::from_slice::<OrchestrationTxRecord>(data.as_ref())
                .is_ok_and(|record| record.status == ControlPlaneTxStatus::Visible)
    }

    async fn install_divergent_catalog_marker(
        &self,
        record_path: &str,
        record_bytes: &Bytes,
    ) -> arco_core::Result<()> {
        let idempotency_key = self
            .divergent_marker_key
            .lock()
            .expect("divergent marker key lock")
            .clone()
            .ok_or_else(|| arco_core::Error::storage("divergent marker key is missing"))?;
        let scope_prefix = record_path
            .split_once("/transactions/catalog/")
            .map(|(prefix, _)| prefix)
            .ok_or_else(|| arco_core::Error::storage("catalog record path is not scoped"))?;
        let marker_path = format!(
            "{scope_prefix}/{}",
            ControlPlaneTxPaths::idempotency(ControlPlaneTxDomain::Catalog, &idempotency_key)
        );
        let mut marker: ControlPlaneIdempotencyRecord =
            serde_json::from_slice(self.inner.get(&marker_path).await?.as_ref())
                .map_err(|error| arco_core::Error::storage(format!("decode marker: {error}")))?;
        let mut divergent: CatalogTxRecord = serde_json::from_slice(record_bytes.as_ref())
            .map_err(|error| arco_core::Error::storage(format!("decode record: {error}")))?;
        divergent
            .result
            .as_mut()
            .ok_or_else(|| arco_core::Error::storage("visible catalog result is missing"))?
            .pointer_version = "divergent-cached-marker".to_string();
        marker.visible_at = divergent.visible_at;
        marker.tx_record = Some(
            serde_json::to_value(&divergent)
                .map_err(|error| arco_core::Error::storage(format!("encode record: {error}")))?,
        );
        let outcome = self
            .inner
            .put(
                &marker_path,
                Bytes::from(serde_json::to_vec(&marker).map_err(|error| {
                    arco_core::Error::storage(format!("encode marker: {error}"))
                })?),
                WritePrecondition::None,
            )
            .await?;
        if !matches!(outcome, WriteResult::Success { .. }) {
            return Err(arco_core::Error::storage(
                "failed to install divergent marker",
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl StorageBackend for VisibleCatalogRecordFaultBackend {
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
        use std::sync::atomic::Ordering;

        let fault = self.fault.load(Ordering::SeqCst);
        let is_target = match fault {
            Self::GATE_STALE_WINNER
            | Self::LOSE_CATALOG_WRITE_RESPONSE
            | Self::DIVERGENT_CATALOG_MARKER_AFTER_RECORD => {
                Self::is_visible_catalog_record_write(path, &data, &precondition)
            }
            Self::LOSE_ORCHESTRATION_WRITE_RESPONSE => {
                Self::is_visible_orchestration_record_write(path, &data, &precondition)
            }
            _ => false,
        };
        let should_inject = is_target && !self.triggered.swap(true, Ordering::SeqCst);
        if should_inject && fault == Self::GATE_STALE_WINNER {
            *self
                .pending_record
                .lock()
                .expect("pending visible record lock") = Some((path.to_string(), data.clone()));
            self.entered.notify_one();
            self.release.notified().await;
            self.fault.store(Self::NONE, Ordering::SeqCst);
        }

        let divergent_record_bytes = (should_inject
            && fault == Self::DIVERGENT_CATALOG_MARKER_AFTER_RECORD)
            .then(|| data.clone());
        let outcome = self.inner.put(path, data, precondition).await?;
        if should_inject
            && fault == Self::DIVERGENT_CATALOG_MARKER_AFTER_RECORD
            && matches!(outcome, WriteResult::Success { .. })
        {
            self.install_divergent_catalog_marker(
                path,
                divergent_record_bytes
                    .as_ref()
                    .expect("divergent record bytes captured"),
            )
            .await?;
            self.fault.store(Self::NONE, Ordering::SeqCst);
        }
        if should_inject
            && matches!(
                fault,
                Self::LOSE_CATALOG_WRITE_RESPONSE | Self::LOSE_ORCHESTRATION_WRITE_RESPONSE
            )
            && matches!(outcome, WriteResult::Success { .. })
        {
            self.fault.store(Self::NONE, Ordering::SeqCst);
            return Err(arco_core::Error::storage(format!(
                "injected lost response after visible record write: {path}"
            )));
        }
        Ok(outcome)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

impl ReplaceIdempotencyBeforeFinalizeBackend {
    const REPLACEMENT_TX_ID: &'static str = "01K0STALECLAIMREPLACED0001";

    fn new(domain: ControlPlaneTxDomain, idempotency_key: impl Into<String>) -> Self {
        let idempotency_key = idempotency_key.into();
        let relative_path = ControlPlaneTxPaths::idempotency(domain, &idempotency_key);
        Self {
            inner: MemoryBackend::new(),
            full_idempotency_path: format!("tenant={TENANT}/workspace={WORKSPACE}/{relative_path}"),
            idempotency_key,
            request_hash: std::sync::Mutex::new(None),
            replaced: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl StorageBackend for ReplaceIdempotencyBeforeFinalizeBackend {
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
        use std::sync::atomic::Ordering;

        if path == self.full_idempotency_path {
            match &precondition {
                WritePrecondition::DoesNotExist => {
                    if let Ok(record) =
                        serde_json::from_slice::<ControlPlaneIdempotencyRecord>(data.as_ref())
                    {
                        *self.request_hash.lock().expect("request hash lock") =
                            Some(record.request_hash);
                    }
                }
                WritePrecondition::None | WritePrecondition::MatchesVersion(_) => {
                    if !self.replaced.swap(true, Ordering::SeqCst) {
                        let request_hash = self
                            .request_hash
                            .lock()
                            .expect("request hash lock")
                            .clone()
                            .unwrap_or_else(|| "sha256:unknown".to_string());
                        let replacement = ControlPlaneIdempotencyRecord {
                            tx_id: Self::REPLACEMENT_TX_ID.to_string(),
                            kind: ControlPlaneTxKind::CatalogDdl,
                            request_id: "req-replacement-owner".to_string(),
                            idempotency_key: self.idempotency_key.clone(),
                            request_hash,
                            created_at: Utc::now(),
                            visible_at: None,
                            tx_record: None,
                            binding: None,
                            catalog_scope: None,
                        };
                        self.inner
                            .put(
                                path,
                                Bytes::from(serde_json::to_vec(&replacement).map_err(|error| {
                                    arco_core::Error::storage(format!(
                                        "serialize replacement idempotency record: {error}"
                                    ))
                                })?),
                                WritePrecondition::None,
                            )
                            .await?;
                    }
                }
            }
        }

        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn apply_catalog_ddl_returns_visible_receipt_and_persists_lookup_record() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let request = catalog_request("idem-cat-01", "req-cat-01", "analytics");

    let (_status, response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        "idem-cat-01",
        "req-cat-01",
    )
    .await?;

    let receipt = response.receipt.context("catalog receipt missing")?;
    assert!(!receipt.tx_id.is_empty());
    assert!(!receipt.event_id.is_empty());
    assert!(!receipt.commit_id.is_empty());
    assert!(!receipt.manifest_id.is_empty());
    assert!(!receipt.pointer_version.is_empty());
    assert_eq!(
        receipt.read_token,
        format!("catalog:{}", receipt.manifest_id)
    );
    assert!(!response.repair_pending);

    let lookup = GetCatalogTransactionRequest {
        tx_id: receipt.tx_id.clone(),
    };
    let (_status, lookup_response): (_, GetCatalogTransactionResponse) =
        post_protobuf_without_idempotency(
            router,
            "/api/v1/transactions/getCatalogTransaction",
            &lookup,
            "req-cat-lookup-01",
        )
        .await?;
    let status = lookup_response.status.context("catalog status missing")?;
    assert_eq!(status.status, TransactionStatus::Visible as i32);
    assert!(status.request_hash.starts_with("sha256:"));
    assert!(!status.lock_path.is_empty());
    assert!(status.fencing_token > 0);
    assert!(status.prepared_at.is_some());
    assert!(status.visible_at.is_some());
    assert!(!status.repair_pending);
    assert_eq!(
        status.result.as_ref().map(|result| result.tx_id.as_str()),
        Some(receipt.tx_id.as_str())
    );

    let stored = load_catalog_tx_record(backend, &receipt.tx_id).await?;
    assert_eq!(stored.status, ControlPlaneTxStatus::Visible);
    assert_eq!(stored.request_id, "req-cat-01");
    assert_eq!(stored.idempotency_key, "idem-cat-01");
    assert_eq!(
        stored.result.as_ref().map(|result| result.tx_id.as_str()),
        Some(receipt.tx_id.as_str())
    );

    Ok(())
}

/// ADR-045 P2 review (blocker 1): a format-capability marker whose writer
/// minimum is above this binary's writer level makes the transaction service
/// refuse the claim before writing anything.
#[tokio::test]
async fn apply_catalog_ddl_is_refused_in_a_scope_whose_marker_needs_a_newer_writer() -> Result<()> {
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };

    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = test_router_with_backend(Arc::clone(&backend));
    let storage = arco_core::ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE)?;
    let mut marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )?;
    marker.minimum = arco_catalog::authz::formats::minimums_above_this_writer();
    publish_format_marker(&storage, &marker).await?;
    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &catalog_create_catalog_request("idem-gated-01", "req-gated-01", "gated"),
        "idem-gated-01",
        "req-gated-01",
    )
    .await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["code"], "CATALOG_AUTHORITY_UNSUPPORTED_FORMAT");
    assert!(
        storage.list("transactions/idempotency/").await?.is_empty(),
        "no claim is written"
    );
    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_replays_same_idempotency_key_and_rejects_hash_conflicts() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend);
    let first = catalog_request("idem-cat-replay-01", "req-cat-replay-01", "bronze");
    let second = catalog_request("idem-cat-replay-01", "req-cat-replay-02", "bronze");
    let conflicting = catalog_request("idem-cat-replay-01", "req-cat-replay-03", "silver");

    let (_status, first_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &first,
        "idem-cat-replay-01",
        "req-cat-replay-01",
    )
    .await?;
    let (_status, replay_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &second,
        "idem-cat-replay-01",
        "req-cat-replay-02",
    )
    .await?;

    let first_tx = first_response
        .receipt
        .context("first receipt missing")?
        .tx_id;
    let replay_tx = replay_response
        .receipt
        .context("replay receipt missing")?
        .tx_id;
    assert_eq!(first_tx, replay_tx, "idempotent replay must reuse tx_id");

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &conflicting,
        "idem-cat-replay-01",
        "req-cat-replay-03",
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["code"], "CONFLICT");

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_does_not_overwrite_replaced_idempotency_marker_on_finalize() -> Result<()>
{
    let idempotency_key = "idem-cat-finalize-race-01";
    let backend: Arc<dyn StorageBackend> = Arc::new(ReplaceIdempotencyBeforeFinalizeBackend::new(
        ControlPlaneTxDomain::Catalog,
        idempotency_key,
    ));
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let request = catalog_request(idempotency_key, "req-cat-finalize-race-01", "finalize_race");

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        idempotency_key,
        "req-cat-finalize-race-01",
    )
    .await?;

    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["code"], "CONFLICT");

    let idem =
        load_idempotency_record(backend, ControlPlaneTxDomain::Catalog, idempotency_key).await?;
    assert_eq!(
        idem.tx_id,
        ReplaceIdempotencyBeforeFinalizeBackend::REPLACEMENT_TX_ID
    );
    assert!(
        idem.tx_record.is_none(),
        "stale finalize must not cache its visible record under the replacement owner"
    );

    Ok(())
}

#[tokio::test]
async fn catalog_finalize_adopts_stale_exact_winner_before_repairing_marker() -> Result<()> {
    let backend = Arc::new(VisibleCatalogRecordFaultBackend::new());
    let erased: Arc<dyn StorageBackend> = backend.clone();
    seed_catalog(&erased).await?;
    let router = test_router_with_backend(erased.clone());
    let idempotency_key = "idem-cat-record-first-stale-winner-01";
    let request = catalog_request(
        idempotency_key,
        "req-cat-record-first-stale-winner-01",
        "record_first_stale_winner",
    );
    backend.arm_stale_winner_gate();

    let commit = post_protobuf::<_, ApplyCatalogDdlResponse>(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        idempotency_key,
        "req-cat-record-first-stale-winner-01",
    );
    let install_winner = backend.install_stale_repair_pending_winner();
    let (commit, install_winner) = tokio::join!(commit, install_winner);
    install_winner?;
    let (_status, response) = commit?;
    assert!(
        response.repair_pending,
        "the API must report the exact CAS winner's repair state"
    );
    let response_receipt = response.receipt.context("catalog receipt missing")?;
    assert_eq!(
        response_receipt.pointer_version,
        VisibleCatalogRecordFaultBackend::WINNER_POINTER_VERSION,
        "the caller must receive the exact CAS winner rather than its stale proposal"
    );
    let tx_id = response_receipt.tx_id.clone();

    let exact = load_catalog_tx_record(erased.clone(), &tx_id).await?;
    let marker =
        load_idempotency_record(erased, ControlPlaneTxDomain::Catalog, idempotency_key).await?;
    let cached: CatalogTxRecord = serde_json::from_value(
        marker
            .tx_record
            .context("visible marker cache must be repaired from exact winner")?,
    )?;
    assert!(exact.repair_pending, "the competing exact winner must win");
    assert_eq!(
        exact
            .result
            .as_ref()
            .context("exact winner result missing")?
            .pointer_version,
        response_receipt.pointer_version
    );
    assert_eq!(cached, exact, "marker must cache only the exact CAS winner");

    Ok(())
}

#[tokio::test]
async fn catalog_finalize_rejects_a_result_divergent_visible_marker_cache() -> Result<()> {
    let backend = Arc::new(VisibleCatalogRecordFaultBackend::new());
    let erased: Arc<dyn StorageBackend> = backend.clone();
    seed_catalog(&erased).await?;
    let router = test_router_with_backend(erased.clone());
    let idempotency_key = "idem-cat-record-first-divergent-marker-01";
    let request = catalog_request(
        idempotency_key,
        "req-cat-record-first-divergent-marker-01",
        "record_first_divergent_marker",
    );
    backend.arm_divergent_catalog_marker(idempotency_key);

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        idempotency_key,
        "req-cat-record-first-divergent-marker-01",
    )
    .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(error["code"], "INTERNAL");

    let marker = load_idempotency_record(
        erased.clone(),
        ControlPlaneTxDomain::Catalog,
        idempotency_key,
    )
    .await?;
    let cached: CatalogTxRecord = serde_json::from_value(
        marker
            .tx_record
            .context("injected divergent marker cache missing")?,
    )?;
    let exact = load_catalog_tx_record(erased, &marker.tx_id).await?;
    assert_eq!(exact.status, ControlPlaneTxStatus::Visible);
    assert_eq!(cached.status, ControlPlaneTxStatus::Visible);
    assert_ne!(cached, exact, "divergent evidence must not be overwritten");
    assert_eq!(
        cached
            .result
            .as_ref()
            .context("cached catalog result missing")?
            .pointer_version,
        "divergent-cached-marker"
    );
    assert_ne!(
        exact
            .result
            .as_ref()
            .context("exact catalog result missing")?
            .pointer_version,
        "divergent-cached-marker"
    );

    Ok(())
}

#[tokio::test]
async fn visible_reconciliation_recovers_lost_exact_record_write_response() -> Result<()> {
    let backend = Arc::new(VisibleCatalogRecordFaultBackend::new());
    let erased: Arc<dyn StorageBackend> = backend.clone();
    seed_catalog(&erased).await?;
    let router = test_router_with_backend(erased.clone());
    let idempotency_key = "idem-cat-record-first-lost-response-01";
    let request = catalog_request(
        idempotency_key,
        "req-cat-record-first-lost-response-01",
        "record_first_lost_response",
    );
    let (_status, first): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        idempotency_key,
        "req-cat-record-first-lost-response-01",
    )
    .await?;
    let tx_id = first
        .receipt
        .context("initial catalog receipt missing")?
        .tx_id;
    let mut predecessor = load_catalog_tx_record(erased.clone(), &tx_id).await?;
    predecessor.status = ControlPlaneTxStatus::Prepared;
    predecessor.repair_pending = false;
    predecessor.visible_at = None;
    predecessor.result = None;
    let record_path = ControlPlaneTxPaths::record(ControlPlaneTxDomain::Catalog, &tx_id);
    let rewrite = scoped_storage(erased.clone())
        .put_raw(
            &record_path,
            Bytes::from(serde_json::to_vec(&predecessor)?),
            WritePrecondition::None,
        )
        .await?;
    assert!(matches!(rewrite, WriteResult::Success { .. }));
    backend.arm_lost_write_response();

    let (_status, replay): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        idempotency_key,
        "req-cat-record-first-lost-response-01",
    )
    .await?;
    assert_eq!(
        replay
            .receipt
            .context("replay catalog receipt missing")?
            .tx_id,
        tx_id
    );

    let exact = load_catalog_tx_record(erased.clone(), &tx_id).await?;
    let marker =
        load_idempotency_record(erased, ControlPlaneTxDomain::Catalog, idempotency_key).await?;
    let cached: CatalogTxRecord = serde_json::from_value(
        marker
            .tx_record
            .context("visible marker cache must converge after lost response")?,
    )?;
    assert_eq!(exact.status, ControlPlaneTxStatus::Visible);
    assert_eq!(cached, exact);

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_registers_updates_and_drops_tables_via_transaction_layer() -> Result<()>
{
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    catalog_grants::seed_schema(&scoped_storage(backend.clone()), "ops").await?;
    let router = test_router_with_backend(backend.clone());

    let register = catalog_register_table_request(
        "idem-cat-table-reg-01",
        "req-cat-table-reg-01",
        "ops",
        "events",
    );
    let (_status, register_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &register,
        "idem-cat-table-reg-01",
        "req-cat-table-reg-01",
    )
    .await?;
    let register_receipt = register_response
        .receipt
        .context("register table receipt missing")?;
    let register_record = load_catalog_tx_record(backend.clone(), &register_receipt.tx_id).await?;
    assert_eq!(register_record.status, ControlPlaneTxStatus::Visible);

    let update = catalog_update_table_request(
        "idem-cat-table-alt-01",
        "req-cat-table-alt-01",
        "ops",
        "events",
        Some("updated description"),
    );
    let (_status, update_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &update,
        "idem-cat-table-alt-01",
        "req-cat-table-alt-01",
    )
    .await?;
    let update_receipt = update_response
        .receipt
        .context("update table receipt missing")?;
    let update_record = load_catalog_tx_record(backend.clone(), &update_receipt.tx_id).await?;
    assert_eq!(update_record.status, ControlPlaneTxStatus::Visible);

    let drop = catalog_drop_table_request(
        "idem-cat-table-drop-01",
        "req-cat-table-drop-01",
        "ops",
        "events",
    );
    let (_status, drop_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &drop,
        "idem-cat-table-drop-01",
        "req-cat-table-drop-01",
    )
    .await?;
    let drop_receipt = drop_response
        .receipt
        .context("drop table receipt missing")?;
    let drop_record = load_catalog_tx_record(backend, &drop_receipt.tx_id).await?;
    assert_eq!(drop_record.status, ControlPlaneTxStatus::Visible);

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_update_table_unspecified_format_clears_stored_format() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    catalog_grants::seed_schema(&scoped_storage(backend.clone()), "format_clear").await?;
    let router = test_router_with_backend(backend.clone());

    let register = catalog_register_table_request(
        "idem-cat-format-clear-reg-01",
        "req-cat-format-clear-reg-01",
        "format_clear",
        "events",
    );
    post_protobuf::<_, ApplyCatalogDdlResponse>(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &register,
        "idem-cat-format-clear-reg-01",
        "req-cat-format-clear-reg-01",
    )
    .await?;

    let update = ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation {
            op: Some(catalog_ddl_operation::Op::UpdateTable(UpdateTableOp {
                catalog: "default".to_string(),
                schema: "format_clear".to_string(),
                table: "events".to_string(),
                description: None,
                location: None,
                format: Some(TableFormat::Unspecified as i32),
            })),
        }),
    };
    let (_status, update_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &update,
        "idem-cat-format-clear-update-01",
        "req-cat-format-clear-update-01",
    )
    .await?;
    let update_receipt = update_response
        .receipt
        .context("update table receipt missing")?;
    let update_record = load_catalog_tx_record(backend.clone(), &update_receipt.tx_id).await?;
    assert_eq!(update_record.status, ControlPlaneTxStatus::Visible);

    let reader = CatalogReader::new(scoped_storage(backend));
    let table = reader
        .get_table_in_schema("default", "format_clear", "events")
        .await?
        .context("updated table missing from reader")?;
    assert_eq!(table.format, None);

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_creates_catalogs_and_renames_tables_via_transaction_layer() -> Result<()>
{
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    catalog_grants::seed_metastore_admin(&scoped_storage(backend.clone()), USER).await?;
    let router = test_router_with_backend(backend.clone());

    let create_catalog =
        catalog_create_catalog_request("idem-cat-uc-cat-01", "req-cat-uc-cat-01", "governed");
    let (_status, create_catalog_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &create_catalog,
        "idem-cat-uc-cat-01",
        "req-cat-uc-cat-01",
    )
    .await?;
    assert!(
        create_catalog_response.receipt.is_some(),
        "catalog receipt missing"
    );

    let create_schema = catalog_create_schema_request(
        "idem-cat-uc-schema-01",
        "req-cat-uc-schema-01",
        "governed",
        "bronze",
    );
    let (_status, create_schema_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &create_schema,
        "idem-cat-uc-schema-01",
        "req-cat-uc-schema-01",
    )
    .await?;
    assert!(
        create_schema_response.receipt.is_some(),
        "schema receipt missing"
    );

    let register = catalog_register_table_in_schema_request(
        "idem-cat-uc-reg-01",
        "req-cat-uc-reg-01",
        "governed",
        "bronze",
        "events",
    );
    let (_status, register_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &register,
        "idem-cat-uc-reg-01",
        "req-cat-uc-reg-01",
    )
    .await?;
    let register_receipt = register_response
        .receipt
        .context("register table receipt missing")?;

    let rename = catalog_rename_table_request(
        "idem-cat-uc-rename-01",
        "req-cat-uc-rename-01",
        "governed",
        "bronze",
        "events",
        "events_curated",
    );
    let (_status, rename_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &rename,
        "idem-cat-uc-rename-01",
        "req-cat-uc-rename-01",
    )
    .await?;
    let rename_receipt = rename_response
        .receipt
        .context("rename table receipt missing")?;

    let reader = CatalogReader::new(scoped_storage(backend.clone()));
    let catalog = reader
        .get_catalog("governed")
        .await?
        .context("created catalog missing from reader")?;
    assert_eq!(catalog.name, "governed");

    let old_table = reader
        .get_table_in_schema("governed", "bronze", "events")
        .await?;
    assert!(
        old_table.is_none(),
        "old table name should no longer resolve"
    );

    let renamed_table = reader
        .get_table_in_schema("governed", "bronze", "events_curated")
        .await?
        .context("renamed table missing from reader")?;
    assert_eq!(renamed_table.name, "events_curated");

    let register_record = load_catalog_tx_record(backend.clone(), &register_receipt.tx_id).await?;
    assert_eq!(register_record.status, ControlPlaneTxStatus::Visible);

    let rename_record = load_catalog_tx_record(backend, &rename_receipt.tx_id).await?;
    assert_eq!(rename_record.status, ControlPlaneTxStatus::Visible);

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_changes_tables_in_a_named_catalog() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let storage = scoped_storage(backend.clone());
    let writer = catalog_grants::catalog_writer(&storage).await?;
    writer
        .create_catalog("governed", None, WriteOptions::default())
        .await?;
    writer
        .create_schema("governed", "bronze", None, WriteOptions::default())
        .await?;
    let router = test_router_with_backend(backend.clone());

    let register = catalog_register_table_in_schema_request(
        "idem-cat-uc-reg-01",
        "req-cat-uc-reg-01",
        "governed",
        "bronze",
        "events",
    );
    let update = ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation {
            op: Some(catalog_ddl_operation::Op::UpdateTable(UpdateTableOp {
                catalog: "governed".to_string(),
                schema: "bronze".to_string(),
                table: "events".to_string(),
                description: Some("curated".to_string()),
                location: None,
                format: None,
            })),
        }),
    };
    for (key, request) in [("idem-uc-reg", register), ("idem-uc-update", update)] {
        let (_status, response): (_, ApplyCatalogDdlResponse) = post_protobuf(
            router.clone(),
            "/api/v1/transactions/applyCatalogDdl",
            &request,
            key,
            key,
        )
        .await?;
        let receipt = response.receipt.context("table receipt missing")?;
        let record = load_catalog_tx_record(backend.clone(), &receipt.tx_id).await?;
        assert_eq!(record.status, ControlPlaneTxStatus::Visible);
    }

    let table = CatalogReader::new(storage)
        .get_table_in_schema("governed", "bronze", "events")
        .await?
        .context("registered table missing from reader")?;
    assert_eq!(table.description.as_deref(), Some("curated"));
    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_preserves_proto_column_ordinals_via_transaction_layer() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    catalog_grants::seed_schema(&scoped_storage(backend.clone()), "ordinals").await?;
    let router = test_router_with_backend(backend.clone());

    let register = catalog_register_table_in_schema_request_with_columns(
        "idem-cat-ordinal-reg-01",
        "req-cat-ordinal-reg-01",
        "default",
        "ordinals",
        "events",
        vec![
            ColumnDefinition {
                name: "event_ts".to_string(),
                data_type: "TIMESTAMP".to_string(),
                is_nullable: false,
                ordinal: 10,
                description: Some("event time".to_string()),
            },
            ColumnDefinition {
                name: "event_id".to_string(),
                data_type: "STRING".to_string(),
                is_nullable: false,
                ordinal: 5,
                description: Some("event identifier".to_string()),
            },
        ],
    );
    let (_status, register_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &register,
        "idem-cat-ordinal-reg-01",
        "req-cat-ordinal-reg-01",
    )
    .await?;
    assert!(
        register_response.receipt.is_some(),
        "register table receipt missing"
    );

    let reader = CatalogReader::new(scoped_storage(backend));
    let table = reader
        .get_table_in_schema("default", "ordinals", "events")
        .await?
        .context("registered table missing from reader")?;
    let columns = reader.get_columns(&table.id).await?;
    let ordinals = columns
        .iter()
        .map(|column| (column.name.as_str(), column.ordinal))
        .collect::<Vec<_>>();
    assert_eq!(ordinals, vec![("event_id", 5), ("event_ts", 10)]);

    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_returns_visible_receipt_and_persists_lookup_record()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-orch-01"]).await?;
    let router = test_router_with_backend(backend.clone());
    let request = orchestration_request("idem-orch-01", "req-orch-01", "run-orch-01");

    let (_status, response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "idem-orch-01",
        "req-orch-01",
    )
    .await?;

    let receipt = response.receipt.context("orchestration receipt missing")?;
    assert!(!receipt.tx_id.is_empty());
    assert!(!receipt.commit_id.is_empty());
    assert!(!receipt.manifest_id.is_empty());
    assert!(!receipt.revision_ulid.is_empty());
    assert_ne!(receipt.commit_id, receipt.tx_id);
    assert_ne!(receipt.commit_id, receipt.revision_ulid);
    assert!(!receipt.pointer_version.is_empty());
    assert_eq!(receipt.events_processed, 1);
    assert_eq!(
        receipt.read_token,
        format!("orchestration:{}", receipt.manifest_id)
    );
    assert!(!response.repair_pending);

    let lookup = GetOrchestrationTransactionRequest {
        tx_id: receipt.tx_id.clone(),
    };
    let (_status, lookup_response): (_, GetOrchestrationTransactionResponse) =
        post_protobuf_without_idempotency(
            router,
            "/api/v1/transactions/getOrchestrationTransaction",
            &lookup,
            "req-orch-lookup-01",
        )
        .await?;
    let status = lookup_response
        .status
        .context("orchestration status missing")?;
    assert_eq!(status.status, TransactionStatus::Visible as i32);
    assert!(status.request_hash.starts_with("sha256:"));
    assert!(!status.lock_path.is_empty());
    assert!(status.fencing_token > 0);
    assert!(status.prepared_at.is_some());
    assert!(status.visible_at.is_some());
    assert!(!status.repair_pending);
    assert_eq!(
        status.result.as_ref().map(|result| result.tx_id.as_str()),
        Some(receipt.tx_id.as_str())
    );

    let stored = load_orchestration_tx_record(backend.clone(), &receipt.tx_id).await?;
    assert_eq!(stored.status, ControlPlaneTxStatus::Visible);
    assert_eq!(stored.request_id, "req-orch-01");
    assert_eq!(stored.idempotency_key, "idem-orch-01");
    assert_eq!(
        stored.result.as_ref().map(|result| result.tx_id.as_str()),
        Some(receipt.tx_id.as_str())
    );

    let commit_receipt = load_orchestration_commit_receipt(backend, &receipt.commit_id)
        .await?
        .context("orchestration commit receipt missing")?;
    assert_eq!(commit_receipt.tx_id, receipt.tx_id);
    assert_eq!(commit_receipt.commit_id, receipt.commit_id);
    assert_eq!(commit_receipt.revision_ulid, receipt.revision_ulid);

    Ok(())
}

#[tokio::test]
async fn orchestration_finalize_recovers_lost_exact_record_write_response() -> Result<()> {
    let backend = Arc::new(VisibleCatalogRecordFaultBackend::new());
    let erased: Arc<dyn StorageBackend> = backend.clone();
    seed_transaction_runs(
        &scoped_storage(erased.clone()),
        &["run-orch-record-first-lost-response-01"],
    )
    .await?;
    let router = test_router_with_backend(erased.clone());
    let idempotency_key = "idem-orch-record-first-lost-response-01";
    let request = orchestration_request(
        idempotency_key,
        "req-orch-record-first-lost-response-01",
        "run-orch-record-first-lost-response-01",
    );
    backend.arm_lost_orchestration_write_response();

    let (_status, response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        idempotency_key,
        "req-orch-record-first-lost-response-01",
    )
    .await?;
    assert!(!response.repair_pending);
    let receipt = response
        .receipt
        .context("orchestration receipt missing after lost write response")?;

    let exact = load_orchestration_tx_record(erased.clone(), &receipt.tx_id).await?;
    let marker = load_idempotency_record(
        erased.clone(),
        ControlPlaneTxDomain::Orchestration,
        idempotency_key,
    )
    .await?;
    let cached: OrchestrationTxRecord = serde_json::from_value(
        marker
            .tx_record
            .context("visible orchestration marker cache missing after recovery")?,
    )?;
    assert_eq!(exact.status, ControlPlaneTxStatus::Visible);
    let exact_receipt = exact
        .result
        .as_ref()
        .context("exact orchestration receipt missing after recovery")?;
    assert_eq!(exact_receipt.tx_id, receipt.tx_id);
    assert_eq!(exact_receipt.commit_id, receipt.commit_id);
    assert_eq!(exact_receipt.manifest_id, receipt.manifest_id);
    assert_eq!(cached, exact);
    let audit = load_orchestration_commit_receipt(erased, &receipt.commit_id)
        .await?
        .context("orchestration audit receipt missing after recovery")?;
    assert_eq!(&audit, exact_receipt);

    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_replays_same_idempotency_key_and_rejects_hash_conflicts()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-replay-01"]).await?;
    let router = test_router_with_backend(backend);
    let first = orchestration_request("idem-orch-replay-01", "req-orch-replay-01", "run-replay-01");
    let second =
        orchestration_request("idem-orch-replay-01", "req-orch-replay-02", "run-replay-01");
    let conflicting =
        orchestration_request("idem-orch-replay-01", "req-orch-replay-03", "run-replay-02");

    let (_status, first_response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &first,
        "idem-orch-replay-01",
        "req-orch-replay-01",
    )
    .await?;
    let (_status, replay_response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &second,
        "idem-orch-replay-01",
        "req-orch-replay-02",
    )
    .await?;

    let first_receipt = first_response
        .receipt
        .context("first orchestration receipt missing")?;
    let replay_receipt = replay_response
        .receipt
        .context("replay orchestration receipt missing")?;
    assert_eq!(
        first_receipt.tx_id, replay_receipt.tx_id,
        "idempotent replay must reuse tx_id"
    );
    assert_eq!(first_receipt.commit_id, replay_receipt.commit_id);
    assert_ne!(first_receipt.commit_id, first_receipt.revision_ulid);

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &conflicting,
        "idem-orch-replay-01",
        "req-orch-replay-03",
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["code"], "CONFLICT");

    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_marks_ambiguous_remote_compaction_repair_pending() -> Result<()>
{
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-orch-ambiguous-01"]).await?;
    let url = spawn_compacts_then_errors_server(backend.clone()).await;
    let mut config = arco_api::config::Config {
        orchestration_compactor_url: Some(url.into()),
        ..arco_api::config::Config::default()
    };
    config.idempotency_stale_timeout_secs = 0;
    let router = test_router_with_config_backend(config, backend.clone());

    let request = orchestration_request(
        "idem-orch-ambiguous-01",
        "req-orch-ambiguous-01",
        "run-orch-ambiguous-01",
    );
    let (status, error) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "idem-orch-ambiguous-01",
        "req-orch-ambiguous-01",
    )
    .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(error["code"], "INTERNAL");

    let idempotency = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-ambiguous-01",
    )
    .await?;
    let record = load_orchestration_tx_record(backend.clone(), &idempotency.tx_id).await?;
    assert_eq!(record.status, ControlPlaneTxStatus::Prepared);
    assert!(record.repair_pending);
    assert!(record.visible_at.is_none());
    assert!(record.result.is_none());
    assert!(idempotency.visible_at.is_none());
    assert!(idempotency.tx_record.is_none());

    let compactor = MicroCompactor::new(scoped_storage(backend.clone()));
    let (_manifest, state) = compactor.load_state().await?;
    assert!(state.runs["run-orch-ambiguous-01"].cancel_requested);

    let repair_router = test_router_with_config_backend(
        arco_api::config::Config {
            idempotency_stale_timeout_secs: 0,
            ..arco_api::config::Config::default()
        },
        backend.clone(),
    );
    let replay = orchestration_request(
        "idem-orch-ambiguous-01",
        "req-orch-ambiguous-02",
        "run-orch-ambiguous-01",
    );
    let (_replay_status, replay_response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        repair_router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &replay,
        "idem-orch-ambiguous-01",
        "req-orch-ambiguous-02",
    )
    .await?;
    assert!(!replay_response.repair_pending);
    let replay_receipt = replay_response.receipt.expect("repair receipt");
    assert_eq!(replay_receipt.tx_id, idempotency.tx_id);
    assert_eq!(replay_receipt.events_processed, 1);

    let after_retry = load_idempotency_record(
        backend,
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-ambiguous-01",
    )
    .await?;
    assert_eq!(after_retry.tx_id, idempotency.tx_id);
    assert!(after_retry.visible_at.is_some());
    assert!(after_retry.tx_record.is_some());

    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_rejects_repair_pending_replay_with_different_body() -> Result<()>
{
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(
        &scoped_storage(backend.clone()),
        &["run-orch-repair-body-mismatch"],
    )
    .await?;
    let url = spawn_compacts_then_errors_server(backend.clone()).await;
    let mut config = arco_api::config::Config {
        orchestration_compactor_url: Some(url.into()),
        ..arco_api::config::Config::default()
    };
    config.idempotency_stale_timeout_secs = 0;
    let router = test_router_with_config_backend(config, backend.clone());

    let request = orchestration_request_with_event_id(
        "idem-orch-repair-body-mismatch",
        "req-orch-repair-body-mismatch-01",
        "run-orch-repair-body-mismatch",
        "01JTXORCHREPAIRBODY000000001",
    );
    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "idem-orch-repair-body-mismatch",
        "req-orch-repair-body-mismatch-01",
    )
    .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(error["code"], "INTERNAL");

    let idempotency = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-repair-body-mismatch",
    )
    .await?;
    let record = load_orchestration_tx_record(backend.clone(), &idempotency.tx_id).await?;
    assert_eq!(record.status, ControlPlaneTxStatus::Prepared);
    assert!(record.repair_pending);

    let repair_router = test_router_with_config_backend(
        arco_api::config::Config {
            idempotency_stale_timeout_secs: 0,
            ..arco_api::config::Config::default()
        },
        backend.clone(),
    );
    let replay = orchestration_request_with_event_id(
        "idem-orch-repair-body-mismatch",
        "req-orch-repair-body-mismatch-02",
        "run-orch-repair-body-mismatch",
        "01JTXORCHREPAIRBODY000000002",
    );
    let (replay_status, replay_error) = post_error_json(
        repair_router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &replay,
        "idem-orch-repair-body-mismatch",
        "req-orch-repair-body-mismatch-02",
    )
    .await?;
    assert_eq!(replay_status, StatusCode::CONFLICT);
    assert_eq!(replay_error["code"], "CONFLICT");
    assert_eq!(
        replay_error["message"],
        "Idempotency-Key already used with different request body"
    );

    // The mismatched replay must not have been silently accepted: the predecessor stays
    // repair-pending and no receipt was published for the never-appended event.
    let after_retry = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-repair-body-mismatch",
    )
    .await?;
    assert_eq!(after_retry.tx_id, idempotency.tx_id);
    assert!(after_retry.visible_at.is_none());
    assert!(after_retry.tx_record.is_none());
    let after_record = load_orchestration_tx_record(backend.clone(), &idempotency.tx_id).await?;
    assert_eq!(after_record.status, ControlPlaneTxStatus::Prepared);
    assert!(after_record.repair_pending);
    assert!(after_record.result.is_none());

    // No-side-effect postconditions: the original append stays in the ledger for the repair,
    // the rejected event never reaches it, and no orchestration receipt exists yet.
    let ledger = scoped_storage(backend.clone())
        .list(arco_core::FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
        .await?;
    assert!(
        ledger.iter().any(|path| path
            .as_str()
            .ends_with(&format!("{}.json", request.events[0].event_id))),
        "the original appended event must stay in the ledger"
    );
    assert!(
        !ledger.iter().any(|path| path
            .as_str()
            .ends_with(&format!("{}.json", replay.events[0].event_id))),
        "the rejected replay event must not reach the ledger"
    );
    assert!(
        scoped_storage(backend.clone())
            .list("commits/orchestration")
            .await?
            .is_empty(),
        "no orchestration receipt may exist before the repair completes"
    );

    // Rejecting the mismatched body must not wedge the transaction: replaying the original
    // body still completes the repair under the original tx_id.
    let (_retry_status, retry_response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        repair_router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "idem-orch-repair-body-mismatch",
        "req-orch-repair-body-mismatch-03",
    )
    .await?;
    assert!(!retry_response.repair_pending);
    let retry_receipt = retry_response.receipt.expect("repair receipt");
    assert_eq!(retry_receipt.tx_id, idempotency.tx_id);
    assert_eq!(retry_receipt.events_processed, 1);

    let after_repair = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-repair-body-mismatch",
    )
    .await?;
    assert_eq!(after_repair.tx_id, idempotency.tx_id);
    assert!(after_repair.visible_at.is_some());
    assert!(after_repair.tx_record.is_some());
    let receipt_path = ControlPlaneTxPaths::orchestration_commit_receipt(&retry_receipt.commit_id);
    let receipts = scoped_storage(backend)
        .list("commits/orchestration")
        .await?;
    assert!(
        receipts.iter().any(|path| path.as_str() == receipt_path),
        "the completed repair must publish {receipt_path}"
    );

    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_repairs_ambiguous_append_from_stored_event_paths() -> Result<()>
{
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(
        &scoped_storage(backend.clone()),
        &["run-orch-ambiguous-stored-paths"],
    )
    .await?;
    let url = spawn_compacts_then_errors_server(backend.clone()).await;
    let mut config = arco_api::config::Config {
        orchestration_compactor_url: Some(url.into()),
        ..arco_api::config::Config::default()
    };
    config.idempotency_stale_timeout_secs = 0;
    let router = test_router_with_config_backend(config, backend.clone());

    let mut request = orchestration_request_with_event_id(
        "idem-orch-ambiguous-stored-paths",
        "req-orch-ambiguous-stored-paths-01",
        "run-orch-ambiguous-stored-paths",
        "01JTXORCHSTOREDPATHS00000001",
    );
    let timestamp = u64::try_from(Utc::now().timestamp_millis() - 10_000)?;
    request.events[0].event_id = ulid::Ulid::from_parts(timestamp, 77).to_string();
    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "idem-orch-ambiguous-stored-paths",
        "req-orch-ambiguous-stored-paths-01",
    )
    .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(error["code"], "INTERNAL");

    let idempotency = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-ambiguous-stored-paths",
    )
    .await?;
    let record = load_orchestration_tx_record(backend.clone(), &idempotency.tx_id).await?;
    assert_eq!(record.status, ControlPlaneTxStatus::Prepared);
    assert!(record.repair_pending);
    let durable_append = record
        .durable_append
        .as_ref()
        .expect("repair-pending record should retain appended event paths");
    assert_eq!(durable_append.event_paths.len(), 1);
    assert!(
        durable_append.event_paths[0].ends_with(&format!("{}.json", request.events[0].event_id)),
        "repair must use the original appended event path, got {}",
        durable_append.event_paths[0]
    );

    let repair_router = test_router_with_config_backend(
        arco_api::config::Config {
            idempotency_stale_timeout_secs: 0,
            orchestration_event_id_max_skew_secs: 1,
            ..arco_api::config::Config::default()
        },
        backend.clone(),
    );
    let replay = request.clone();
    let (_replay_status, replay_response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        repair_router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &replay,
        "idem-orch-ambiguous-stored-paths",
        "req-orch-ambiguous-stored-paths-02",
    )
    .await?;

    assert!(!replay_response.repair_pending);
    let replay_receipt = replay_response.receipt.expect("repair receipt");
    assert_eq!(replay_receipt.tx_id, idempotency.tx_id);
    assert_eq!(replay_receipt.events_processed, 1);

    let after_retry = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-ambiguous-stored-paths",
    )
    .await?;
    assert_eq!(after_retry.tx_id, idempotency.tx_id);
    assert!(after_retry.visible_at.is_some());
    assert!(after_retry.tx_record.is_some());

    // The repair lock lives inside the request scope, never at the bucket
    // root where every tenant and workspace would share it.
    let repair_lock_path = format!(
        "locks/transactions/orchestration/{}.repair.lock.json",
        idempotency.tx_id
    );
    assert!(
        scoped_storage(backend.clone())
            .head_raw(&repair_lock_path)
            .await?
            .is_some(),
        "orchestration repair must lock inside the request scope"
    );
    assert!(
        backend.head(&repair_lock_path).await?.is_none(),
        "orchestration repair must not lock at the bucket root"
    );

    Ok(())
}

/// A compactor that answers like the real one. Until `folds` is set it fails
/// before it reads anything, so the caller cannot know what happened.
async fn spawn_compactor_that_fails_first(
    backend: Arc<dyn StorageBackend>,
    folds: Arc<std::sync::atomic::AtomicBool>,
    folded: Arc<std::sync::atomic::AtomicUsize>,
) -> String {
    use std::sync::atomic::Ordering::SeqCst;

    let storage = scoped_storage(backend);
    let compact = move |Json(request): Json<OrchestrationCompactRequest>| {
        let (storage, folds, folded) = (storage.clone(), folds.clone(), folded.clone());
        async move {
            let lost = (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "no answer"})),
            );
            if !folds.load(SeqCst) {
                return lost;
            }
            folded.fetch_add(1, SeqCst);
            let result = MicroCompactor::new(storage)
                .compact_events_fenced(
                    request.event_paths,
                    request.fencing_token,
                    &request.lock_path,
                )
                .await;
            match result {
                Err(error @ arco_flow::error::Error::ProtectedWorkspace { .. }) => (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({
                        "code": arco_flow::error::PROTECTED_WORKSPACE_CODE,
                        "message": error.to_string(),
                        "error": error.to_string(),
                    })),
                ),
                _ => lost,
            }
        }
    };
    let app = Router::new().route("/compact", post(compact));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind compactor server");
    let address = listener.local_addr().expect("compactor address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{address}")
}

/// Gives the selected workspace its protected forms: reservation, manifest, pointer.
async fn protect_selected_workspace(storage: &arco_core::ScopedStorage) -> Result<()> {
    const ORIGIN_ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let pointer_path = arco_flow::orchestration_manifest_pointer_path();
    let pointer: serde_json::Value = serde_json::from_slice(&storage.get_raw(pointer_path).await?)?;
    let manifest_path = pointer
        .get("manifest_path")
        .and_then(serde_json::Value::as_str)
        .context("manifest path")?;
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&storage.get_raw(manifest_path).await?)?;
    manifest
        .as_object_mut()
        .context("manifest object")?
        .insert("protected_origin_id".into(), ORIGIN_ID.into());
    let reservation = serde_json::json!({
        "format_version": 2,
        "mode": "protected",
        "origin_id": ORIGIN_ID,
        "tenant_id": TENANT,
        "workspace_id": WORKSPACE,
    });
    let protected = serde_json::json!({
        "protected_pointer_version": 1,
        "origin_id": ORIGIN_ID,
        "history_id": "01ARZ3NDEKTSV4RRFFQ69G5FAW",
        "pointer": pointer,
    });
    for (path, value) in [
        ("state/orchestration/bootstrap-reservation.v1", &reservation),
        (manifest_path, &manifest),
        (pointer_path, &protected),
    ] {
        let bytes = arco_core::canonical_json::to_canonical_bytes(value)?;
        storage
            .put_raw(path, bytes.into(), WritePrecondition::None)
            .await?;
    }
    Ok(())
}

/// The events were appended while the workspace was an ordinary one. The repair
/// takes the compaction lock and is then refused, with either compactor.
#[tokio::test]
async fn orchestration_repair_is_refused_in_a_workspace_that_is_now_protected() -> Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    const RUN: &str = "run-repair-protected";
    const KEY: &str = "idem-repair-protected";
    let path = "/api/v1/transactions/commitOrchestrationBatch";
    for remote in [false, true] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = scoped_storage(backend.clone());
        seed_transaction_runs(&storage, &[RUN]).await?;
        let (folds, folded) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicUsize::new(0)),
        );
        let url =
            spawn_compactor_that_fails_first(backend.clone(), folds.clone(), folded.clone()).await;
        let with_url = arco_api::config::Config {
            orchestration_compactor_url: Some(url.into()),
            idempotency_stale_timeout_secs: 0,
            ..arco_api::config::Config::default()
        };
        let request = orchestration_request(KEY, "req-repair-protected-01", RUN);
        let (status, error) = post_error_json(
            test_router_with_config_backend(with_url.clone(), backend.clone()),
            path,
            &request,
            KEY,
            "req-repair-protected-01",
        )
        .await?;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{error}");
        let claim =
            load_idempotency_record(backend.clone(), ControlPlaneTxDomain::Orchestration, KEY)
                .await?;
        let before = load_orchestration_tx_record(backend.clone(), &claim.tx_id).await?;
        assert_eq!(before.status, ControlPlaneTxStatus::Prepared);
        assert!(before.repair_pending);

        protect_selected_workspace(&storage).await?;
        folds.store(true, SeqCst);
        let pointer_path = arco_flow::orchestration_manifest_pointer_path();
        let pointer = storage.get_raw(pointer_path).await?;
        let manifests = storage.list("state/orchestration/manifests/").await?;
        let lock = arco_core::DistributedLock::new(
            backend.clone(),
            arco_flow::orchestration_compaction_lock_path(),
        );
        let acquired = lock.read_lock_info().await?.context("lock record")?;

        let config = if remote {
            with_url
        } else {
            arco_api::config::Config {
                orchestration_compactor_url: None,
                ..with_url
            }
        };
        let (status, error) = post_error_json(
            test_router_with_config_backend(config, backend.clone()),
            path,
            &request,
            KEY,
            "req-repair-protected-02",
        )
        .await?;
        assert_eq!(status, StatusCode::CONFLICT, "remote {remote}: {error}");
        assert_eq!(error["code"], arco_flow::error::PROTECTED_WORKSPACE_CODE);

        // The repair itself was refused, not an earlier check of the request.
        let repaired = lock.read_lock_info().await?.context("lock record")?;
        assert!(repaired.sequence_number > acquired.sequence_number);
        assert_eq!(folded.load(SeqCst), usize::from(remote));
        assert_eq!(storage.get_raw(pointer_path).await?, pointer);
        assert_eq!(
            storage.list("state/orchestration/manifests/").await?,
            manifests
        );
        let after = load_orchestration_tx_record(backend.clone(), &claim.tx_id).await?;
        assert_eq!(after.status, ControlPlaneTxStatus::Prepared);
        assert!(after.repair_pending);
        assert!(after.visible_at.is_none() && after.result.is_none());
        let claim =
            load_idempotency_record(backend.clone(), ControlPlaneTxDomain::Orchestration, KEY)
                .await?;
        assert!(claim.visible_at.is_none());
        assert!(storage.list("commits/orchestration").await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_takes_its_lock_inside_the_request_scope() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(
        &scoped_storage(backend.clone()),
        &["run-root-lock-scope-01"],
    )
    .await?;
    let root_lock_path = ControlPlaneTxPaths::root_lock();
    // A live lock at the bucket-root key stands in for another workspace's
    // root transaction, or for a replica that still locks there. It must not
    // block a root commit in this workspace.
    let bucket_root_lock =
        arco_core::DistributedLock::new(backend.clone(), root_lock_path.as_str());
    let bucket_root_guard = bucket_root_lock
        .acquire(Duration::from_hours(1), 1)
        .await
        .context("hold the bucket-root root lock")?;

    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let request = root_request(
        "idem-root-lock-scope-01",
        "req-root-lock-scope-01",
        "root-lock-scope",
        "run-root-lock-scope-01",
    );
    let (_status, response): (_, CommitRootTransactionResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-lock-scope-01",
        "req-root-lock-scope-01",
    )
    .await?;
    let receipt = response.receipt.context("root receipt missing")?;

    // Only the physical lock object moves: the stored record keeps the
    // scope-relative lock path, like every other persisted path.
    let stored = load_root_tx_record(backend.clone(), &receipt.tx_id).await?;
    assert_eq!(stored.lock_path, root_lock_path);

    let scoped_lock_info = arco_core::DistributedLock::new(
        backend.clone(),
        format!("tenant={TENANT}/workspace={WORKSPACE}/{root_lock_path}"),
    )
    .read_lock_info()
    .await?
    .context("root lock must be written inside the request scope")?;
    assert_ne!(scoped_lock_info.holder_id, bucket_root_lock.holder_id());
    assert_eq!(scoped_lock_info.sequence_number, stored.fencing_token);

    let bucket_root_info = bucket_root_lock
        .read_lock_info()
        .await?
        .context("bucket-root lock disappeared")?;
    assert_eq!(bucket_root_info.holder_id, bucket_root_lock.holder_id());
    assert!(!bucket_root_info.is_expired());

    bucket_root_guard.release().await?;
    Ok(())
}

#[tokio::test]
async fn caller_supplied_keys_cannot_squat_root_child_idempotency_identities() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-root-squat-01"]).await?;
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    // Root transactions derive their participants' idempotency keys as
    // `root:{key}:{domain}` and share each domain's namespace with caller keys.
    let catalog_child_key = "root:idem-root-squat-01:catalog";
    let orchestration_child_key = "root:idem-root-squat-01:orchestration";
    let nested_root_key = "root:idem-root-squat-01";

    let (status, error) = post_error_json(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &catalog_request(catalog_child_key, "req-root-squat-01", "squatted-schema"),
        catalog_child_key,
        "req-root-squat-01",
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");

    let (status, error) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &orchestration_request_with_event_id(
            orchestration_child_key,
            "req-root-squat-02",
            "run-root-squat-squatter",
            "01JTXROOTSQUAT00000000000001",
        ),
        orchestration_child_key,
        "req-root-squat-02",
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");

    let (status, error) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &root_request(
            nested_root_key,
            "req-root-squat-03",
            "squatted-root-schema",
            "run-root-squat-nested",
        ),
        nested_root_key,
        "req-root-squat-03",
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");

    let storage = scoped_storage(backend.clone());
    for (domain, key) in [
        (ControlPlaneTxDomain::Catalog, catalog_child_key),
        (ControlPlaneTxDomain::Orchestration, orchestration_child_key),
        (ControlPlaneTxDomain::Root, nested_root_key),
    ] {
        assert!(
            storage
                .head_raw(&ControlPlaneTxPaths::idempotency(domain, key))
                .await?
                .is_none(),
            "a rejected caller key must not claim {key}"
        );
    }

    let request = root_request(
        "idem-root-squat-01",
        "req-root-squat-04",
        "squat-root",
        "run-root-squat-01",
    );
    let (_status, response): (_, CommitRootTransactionResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-squat-01",
        "req-root-squat-04",
    )
    .await?;
    let receipt = response.receipt.context("root receipt missing")?;
    for (domain, transaction_domain, key) in [
        (
            ControlPlaneTxDomain::Catalog,
            TransactionDomain::Catalog,
            catalog_child_key,
        ),
        (
            ControlPlaneTxDomain::Orchestration,
            TransactionDomain::Orchestration,
            orchestration_child_key,
        ),
    ] {
        let child = load_idempotency_record(backend.clone(), domain, key).await?;
        assert_eq!(child.request_id, "req-root-squat-04");
        let commit = receipt
            .domain_commits
            .iter()
            .find(|commit| commit.domain == transaction_domain as i32)
            .with_context(|| format!("root {domain} participant missing"))?;
        assert_eq!(commit.tx_id, child.tx_id);
    }

    Ok(())
}

#[tokio::test]
async fn transaction_batch_cannot_preclaim_controller_dispatch_key() -> Result<()> {
    use arco_flow::orchestration::events::{OrchestrationEvent, OrchestrationEventData};
    use arco_flow::orchestration::{flow_service::append_events_and_compact, ledger::LedgerWriter};
    use arco_proto::arco::orchestration::v1::RunCancelRequested;

    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    seed_transaction_runs(&storage, &["cancel-target"]).await?;
    let router = test_router_with_backend(backend);
    let dispatch = OrchestrationEvent::new(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::DispatchRequested {
            run_id: "R".into(),
            task_key: "T".into(),
            attempt: 1,
            attempt_id: "attempt-1".into(),
            worker_queue: "default-queue".into(),
            dispatch_id: "dispatch:R:T:1".into(),
        },
    );

    for (index, key) in ["finished:R:T:1", dispatch.idempotency_key.as_str()]
        .into_iter()
        .enumerate()
    {
        let request_key = format!("wrong-event-key-{index}");
        let mut request = orchestration_request(&request_key, &request_key, "cancel-target");
        request.events[0].event = Some(orchestration_event_envelope::Event::RunCancelRequested(
            RunCancelRequested {
                run_id: "cancel-target".into(),
                reason: None,
                requested_by: "caller".into(),
            },
        ));
        request.events[0].idempotency_key = key.into();
        let (status, error) = post_error_json(
            router.clone(),
            "/api/v1/transactions/commitOrchestrationBatch",
            &request,
            &request_key,
            &request_key,
        )
        .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            error["message"]
                .as_str()
                .is_some_and(|m| m.contains("idempotency_key"))
        );
    }

    append_events_and_compact(&LedgerWriter::new(storage.clone()), None, vec![dispatch]).await?;
    let (_, state) = MicroCompactor::new(storage).load_state().await?;
    assert!(state.dispatch_outbox.contains_key("dispatch:R:T:1"));
    assert!(!state.idempotency_keys.contains_key("finished:R:T:1"));
    assert!(!state.runs["cancel-target"].cancel_requested);
    Ok(())
}

#[tokio::test]
async fn cancellation_ledger_uses_authenticated_actor_and_bounded_timestamp() -> Result<()> {
    use arco_flow::orchestration::events::{OrchestrationEvent, OrchestrationEventData};
    use arco_proto::arco::orchestration::v1::RunCancelRequested;

    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    seed_transaction_runs(&storage, &["cancel-target"]).await?;
    let router = test_router_with_backend(backend);
    let mut request = orchestration_request("actor", "actor", "cancel-target");
    request.events[0].event = Some(orchestration_event_envelope::Event::RunCancelRequested(
        RunCancelRequested {
            run_id: "cancel-target".into(),
            reason: None,
            requested_by: "forged".into(),
        },
    ));
    request.events[0].idempotency_key = "cancel_req:cancel-target".into();
    request.events[0].timestamp = Some(prost_types::Timestamp {
        seconds: 4_102_444_800,
        nanos: 0,
    });
    let mut wire = support::protobuf_request(
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "actor",
        "actor",
    )?;
    wire.headers_mut()
        .insert("X-User-Id", "verified-user".parse()?);
    assert_eq!(router.oneshot(wire).await?.status(), StatusCode::OK);

    let (_, state) = MicroCompactor::new(storage.clone()).load_state().await?;
    let recorded = &state.idempotency_keys["cancel_req:cancel-target"];
    let paths = storage
        .list(arco_core::FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
        .await?;
    let suffix = format!("{}.json", recorded.event_id);
    let path = paths
        .iter()
        .find(|path| path.as_str().ends_with(&suffix))
        .context("cancellation ledger path")?;
    let event: OrchestrationEvent = serde_json::from_slice(&storage.get_raw(path.as_str()).await?)?;
    assert!(
        matches!(event.data, OrchestrationEventData::RunCancelRequested { requested_by, .. }
        if requested_by == "verified-user")
    );
    let timestamp = ulid::Ulid::from_string(&event.event_id)?.timestamp_ms();
    assert_eq!(
        recorded.recorded_at.timestamp_millis(),
        i64::try_from(timestamp)?
    );
    assert_eq!(recorded.recorded_at, event.timestamp);
    Ok(())
}

/// Seeds a run bound to the verified-output rule whose only task succeeded
/// and whose required output awaits owner verification.
async fn seed_run_awaiting_publication(
    storage: &arco_core::ScopedStorage,
    run_id: &str,
) -> Result<()> {
    use arco_flow::orchestration::events::{
        OrchestrationEvent, OrchestrationEventData, TaskDef, TaskOutcome, TriggerInfo,
    };
    use arco_flow::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
    use arco_flow::orchestration::{flow_service::append_events_and_compact, ledger::LedgerWriter};

    let timestamp = Utc::now() - chrono::Duration::minutes(1);
    let timestamp_ms = u64::try_from(timestamp.timestamp_millis())?;
    let attempt_id = format!("{run_id}-extract-1");
    let facts = vec![
        OrchestrationEventData::RunTriggered {
            run_id: run_id.into(),
            plan_id: format!("plan-{run_id}"),
            trigger: TriggerInfo::Manual {
                user_id: "trusted-producer".into(),
            },
            root_assets: Vec::new(),
            run_key: None,
            labels: std::collections::HashMap::new(),
            code_version: None,
        },
        OrchestrationEventData::PlanCreated {
            run_id: run_id.into(),
            plan_id: format!("plan-{run_id}"),
            tasks: vec![TaskDef {
                key: "extract".into(),
                depends_on: Vec::new(),
                asset_key: Some("asset.extract".into()),
                partition_key: None,
                max_attempts: 1,
                heartbeat_timeout_sec: 300,
                requires_visible_output: true,
            }],
        },
        OrchestrationEventData::TaskStarted {
            run_id: run_id.into(),
            task_key: "extract".into(),
            attempt: 1,
            attempt_id: attempt_id.clone(),
            worker_id: "worker".into(),
        },
        OrchestrationEventData::TaskFinished {
            run_id: run_id.into(),
            task_key: "extract".into(),
            attempt: 1,
            attempt_id,
            worker_id: "worker".into(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: None,
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some("asset.extract".into()),
            partition_key: None,
            code_version: None,
        },
    ];
    let mut events = Vec::new();
    for (offset, data) in (0_u64..).zip(facts) {
        let mut event = OrchestrationEvent::new(storage.tenant_id(), storage.workspace_id(), data);
        event.timestamp = timestamp;
        event.event_id = ulid::Ulid::from_parts(timestamp_ms + offset, 0).to_string();
        if matches!(event.data, OrchestrationEventData::RunTriggered { .. }) {
            // The server-authored binding on the frozen run event.
            event
                .fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
        }
        events.push(event);
    }
    append_events_and_compact(&LedgerWriter::new(storage.clone()), None, events).await?;
    Ok(())
}

/// A run that has finished executing and only awaits owner verification is not
/// cancellable through a transaction either: admission refuses it before any
/// write, with the same reason as the run cancel route.
#[tokio::test]
async fn transaction_cancellations_reject_a_run_awaiting_publication_without_writes() -> Result<()>
{
    for root in [false, true] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = scoped_storage(backend.clone());
        MicroCompactor::provision_workspace(&storage).await?;
        seed_run_awaiting_publication(&storage, "held-run").await?;
        let (_, state) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert!(state.run_awaits_publication("held-run"));
        seed_catalog(&backend).await?;
        let router = test_router_with_backend(backend.clone());

        let before = backend
            .list("")
            .await?
            .into_iter()
            .map(|object| (object.path, object.version))
            .collect::<std::collections::BTreeMap<_, _>>();
        let key = format!("held-{root}");
        let (status, body) = if root {
            let request = root_request(&key, &key, "must-not-be-created", "held-run");
            post_error_json(
                router.clone(),
                "/api/v1/transactions/commitRootTransaction",
                &request,
                &key,
                &key,
            )
            .await?
        } else {
            let batch = orchestration_request(&key, &key, "held-run");
            post_error_json(
                router.clone(),
                "/api/v1/transactions/commitOrchestrationBatch",
                &batch,
                &key,
                &key,
            )
            .await?
        };
        assert_eq!(status, StatusCode::CONFLICT, "root={root}: {body}");
        assert_eq!(
            body["code"], "run_awaiting_publication",
            "root={root}: {body}"
        );
        let after = backend
            .list("")
            .await?
            .into_iter()
            .map(|object| (object.path, object.version))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(after, before, "root={root}");
    }
    Ok(())
}

#[tokio::test]
async fn transaction_cancellations_reject_unknown_and_terminal_runs_without_writes() -> Result<()> {
    for root in [false, true] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = scoped_storage(backend.clone());
        seed_transaction_runs(&storage, &["terminal-run"]).await?;
        seed_catalog(&backend).await?;
        let router = test_router_with_backend(backend.clone());

        let cancel = orchestration_request("cancel-first", "cancel-first", "terminal-run");
        let (_, response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
            router.clone(),
            "/api/v1/transactions/commitOrchestrationBatch",
            &cancel,
            "cancel-first",
            "cancel-first",
        )
        .await?;
        assert!(response.receipt.is_some());
        let (_, state) = MicroCompactor::new(storage.clone()).load_state().await?;
        assert!(state.runs["terminal-run"].state.is_terminal());

        let snapshot = |objects: Vec<ObjectMeta>| {
            objects
                .into_iter()
                .map(|object| (object.path, object.version))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        for (run_id, expected) in [
            ("unknown-run", StatusCode::NOT_FOUND),
            ("terminal-run", StatusCode::CONFLICT),
            ("unreadable-state", StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            if expected == StatusCode::INTERNAL_SERVER_ERROR {
                storage
                    .put_raw(
                        arco_flow::orchestration_manifest_pointer_path(),
                        Bytes::from_static(b"invalid manifest pointer"),
                        WritePrecondition::None,
                    )
                    .await?;
            }
            let before = snapshot(backend.list("").await?);
            let key = format!("reject-{run_id}");
            let (status, body) = if root {
                // Include a catalog participant so a late check would write it.
                let request = root_request(&key, &key, "must-not-be-created", run_id);
                post_error_json(
                    router.clone(),
                    "/api/v1/transactions/commitRootTransaction",
                    &request,
                    &key,
                    &key,
                )
                .await?
            } else {
                let batch = orchestration_request(&key, &key, run_id);
                post_error_json(
                    router.clone(),
                    "/api/v1/transactions/commitOrchestrationBatch",
                    &batch,
                    &key,
                    &key,
                )
                .await?
            };
            assert_eq!(status, expected, "root={root}, run={run_id}: {body}");
            assert_eq!(
                snapshot(backend.list("").await?),
                before,
                "root={root}, run={run_id}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_accepts_run_cancel_requested() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-cancel"]).await?;
    let router = test_router_with_backend(backend);
    let request = orchestration_request("cancel", "cancel", "run-cancel");
    let (_, response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "cancel",
        "cancel",
    )
    .await?;
    assert!(response.receipt.is_some());
    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_replays_semantically_equivalent_typed_events() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-typed-01"]).await?;
    let router = test_router_with_backend(backend);
    let first = orchestration_request("idem-orch-typed-01", "req-orch-typed-01", "run-typed-01");
    let mut replay =
        orchestration_request("idem-orch-typed-01", "req-orch-typed-02", "run-typed-01");
    replay.events[0].correlation_id = None;

    let (_status, first_response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &first,
        "idem-orch-typed-01",
        "req-orch-typed-01",
    )
    .await?;
    let (_status, replay_response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &replay,
        "idem-orch-typed-01",
        "req-orch-typed-02",
    )
    .await?;

    let first_receipt = first_response
        .receipt
        .context("first typed orchestration receipt missing")?;
    let replay_receipt = replay_response
        .receipt
        .context("replay typed orchestration receipt missing")?;
    assert_eq!(first_receipt.tx_id, replay_receipt.tx_id);
    assert_eq!(first_receipt.commit_id, replay_receipt.commit_id);

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_returns_visible_receipt_and_persists_lookup_record() -> Result<()>
{
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-root-01"]).await?;
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let request = root_request(
        "idem-root-01",
        "req-root-01",
        "root-analytics",
        "run-root-01",
    );

    let (_status, response): (_, CommitRootTransactionResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-01",
        "req-root-01",
    )
    .await?;

    let receipt = response.receipt.context("root receipt missing")?;
    assert!(!receipt.tx_id.is_empty());
    assert!(!receipt.root_commit_id.is_empty());
    assert_eq!(receipt.read_token, format!("root:{}", receipt.tx_id));
    assert_eq!(
        receipt.super_manifest_path,
        format!("transactions/root/{}.manifest.json", receipt.tx_id)
    );
    assert!(receipt.visible_at.is_some());
    assert_eq!(receipt.domain_commits.len(), 2);
    assert!(!response.repair_pending);

    let catalog_commit = receipt
        .domain_commits
        .iter()
        .find(|commit| commit.domain == TransactionDomain::Catalog as i32)
        .context("catalog domain commit missing")?;
    assert!(!catalog_commit.tx_id.is_empty());
    assert!(!catalog_commit.commit_id.is_empty());
    assert_eq!(
        catalog_commit.manifest_path,
        format!("manifests/catalog/{}.json", catalog_commit.manifest_id)
    );
    assert_eq!(
        catalog_commit.read_token,
        format!("catalog:{}", catalog_commit.manifest_id)
    );

    let orchestration_commit = receipt
        .domain_commits
        .iter()
        .find(|commit| commit.domain == TransactionDomain::Orchestration as i32)
        .context("orchestration domain commit missing")?;
    assert!(!orchestration_commit.tx_id.is_empty());
    assert!(!orchestration_commit.commit_id.is_empty());
    assert_eq!(
        orchestration_commit.manifest_path,
        format!(
            "state/orchestration/manifests/{}.json",
            orchestration_commit.manifest_id
        )
    );
    assert_eq!(
        orchestration_commit.read_token,
        format!("orchestration:{}", orchestration_commit.manifest_id)
    );

    let lookup = GetRootTransactionRequest {
        tx_id: receipt.tx_id.clone(),
    };
    let (_status, lookup_response): (_, GetRootTransactionResponse) =
        post_protobuf_without_idempotency(
            router,
            "/api/v1/transactions/getRootTransaction",
            &lookup,
            "req-root-lookup-01",
        )
        .await?;

    let status = lookup_response.status.context("root status missing")?;
    assert_eq!(status.status, TransactionStatus::Visible as i32);
    assert!(status.request_hash.starts_with("sha256:"));
    assert_eq!(status.lock_path, "locks/root.lock.json");
    assert!(status.fencing_token > 0);
    assert!(status.prepared_at.is_some());
    assert!(status.visible_at.is_some());
    assert_eq!(status.super_manifest_path, receipt.super_manifest_path);
    assert_eq!(status.domains.len(), 2);
    assert!(!status.repair_pending);
    assert_eq!(
        status.result.as_ref().map(|result| result.tx_id.as_str()),
        Some(receipt.tx_id.as_str())
    );

    let stored = load_root_tx_record(backend.clone(), &receipt.tx_id).await?;
    assert_eq!(stored.status, ControlPlaneTxStatus::Visible);
    assert_eq!(stored.request_id, "req-root-01");
    assert_eq!(stored.idempotency_key, "idem-root-01");
    assert_eq!(
        stored
            .result
            .as_ref()
            .map(|result| result.read_token.as_str()),
        Some(receipt.read_token.as_str())
    );

    let super_manifest = load_root_super_manifest(backend.clone(), &receipt.tx_id).await?;
    assert_eq!(super_manifest.tx_id, receipt.tx_id);
    assert_eq!(super_manifest.fencing_token, stored.fencing_token);
    assert_eq!(
        super_manifest
            .domains
            .get(&ControlPlaneTxDomain::Catalog)
            .map(|domain| domain.manifest_path.as_str()),
        Some(catalog_commit.manifest_path.as_str())
    );
    assert_eq!(
        super_manifest
            .domains
            .get(&ControlPlaneTxDomain::Orchestration)
            .map(|domain| domain.manifest_path.as_str()),
        Some(orchestration_commit.manifest_path.as_str())
    );

    let root_commit_receipt = load_root_commit_receipt(backend, &receipt.root_commit_id)
        .await?
        .context("root commit receipt missing")?;
    assert_eq!(root_commit_receipt.tx_id, receipt.tx_id);
    assert_eq!(root_commit_receipt.root_commit_id, receipt.root_commit_id);
    assert_eq!(
        root_commit_receipt.super_manifest_path,
        receipt.super_manifest_path
    );
    assert_eq!(root_commit_receipt.read_token, receipt.read_token);

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_replays_same_idempotency_key_and_keeps_audit_receipt_stable()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-root-replay-01"]).await?;
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let first = root_request(
        "idem-root-replay-01",
        "req-root-replay-01",
        "replay-root",
        "run-root-replay-01",
    );
    let second = root_request(
        "idem-root-replay-01",
        "req-root-replay-02",
        "replay-root",
        "run-root-replay-01",
    );

    let (_status, first_response): (_, CommitRootTransactionResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &first,
        "idem-root-replay-01",
        "req-root-replay-01",
    )
    .await?;
    let (_status, replay_response): (_, CommitRootTransactionResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &second,
        "idem-root-replay-01",
        "req-root-replay-02",
    )
    .await?;

    let first_receipt = first_response
        .receipt
        .context("first root receipt missing")?;
    let replay_receipt = replay_response
        .receipt
        .context("replay root receipt missing")?;
    assert_eq!(
        first_receipt.tx_id, replay_receipt.tx_id,
        "idempotent replay must reuse root tx_id"
    );
    assert_eq!(first_receipt.root_commit_id, replay_receipt.root_commit_id);
    assert_eq!(first_receipt.read_token, replay_receipt.read_token);
    assert_eq!(
        first_receipt.super_manifest_path,
        replay_receipt.super_manifest_path
    );
    let first_audit_receipt =
        load_root_commit_receipt(backend.clone(), &first_receipt.root_commit_id)
            .await?
            .context("first replay audit receipt missing")?;
    let replay_audit_receipt =
        load_root_commit_receipt(backend.clone(), &replay_receipt.root_commit_id)
            .await?
            .context("replay audit receipt missing")?;
    assert_eq!(first_audit_receipt.tx_id, first_receipt.tx_id);
    assert_eq!(
        first_audit_receipt.root_commit_id,
        first_receipt.root_commit_id
    );
    assert_eq!(replay_audit_receipt.tx_id, replay_receipt.tx_id);
    assert_eq!(
        replay_audit_receipt.root_commit_id,
        replay_receipt.root_commit_id
    );
    assert_eq!(first_audit_receipt, replay_audit_receipt);

    let idem =
        load_idempotency_record(backend, ControlPlaneTxDomain::Root, "idem-root-replay-01").await?;
    assert_eq!(idem.tx_id, first_receipt.tx_id);
    assert!(idem.visible_at.is_some());
    assert!(idem.tx_record.is_some());

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_replays_semantically_equivalent_typed_orchestration_participants()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-root-typed-01"]).await?;
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend);
    let first = root_request(
        "idem-root-typed-01",
        "req-root-typed-01",
        "typed-root",
        "run-root-typed-01",
    );
    let mut replay = root_request(
        "idem-root-typed-01",
        "req-root-typed-02",
        "typed-root",
        "run-root-typed-01",
    );
    let orchestration = replay
        .mutations
        .get_mut(1)
        .and_then(|mutation| mutation.kind.as_mut())
        .and_then(|kind| match kind {
            domain_mutation::Kind::Orchestration(spec) => Some(spec),
            _ => None,
        })
        .context("root request orchestration mutation missing")?;
    orchestration.events[0].correlation_id = None;

    let (_status, first_response): (_, CommitRootTransactionResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &first,
        "idem-root-typed-01",
        "req-root-typed-01",
    )
    .await?;
    let (_status, replay_response): (_, CommitRootTransactionResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &replay,
        "idem-root-typed-01",
        "req-root-typed-02",
    )
    .await?;

    let first_receipt = first_response
        .receipt
        .context("first typed root receipt missing")?;
    let replay_receipt = replay_response
        .receipt
        .context("replay typed root receipt missing")?;
    assert_eq!(first_receipt.tx_id, replay_receipt.tx_id);
    assert_eq!(first_receipt.root_commit_id, replay_receipt.root_commit_id);

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_exposes_pinned_catalog_and_orchestration_reads() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    seed_transaction_runs(
        &scoped_storage(backend.clone()),
        &["run-root-read-01", "run-current-read-01"],
    )
    .await?;
    let request = root_request(
        "idem-root-read-01",
        "req-root-read-01",
        "root-pinned-table",
        "run-root-read-01",
    );

    let (_status, response): (_, CommitRootTransactionResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-read-01",
        "req-root-read-01",
    )
    .await?;

    let receipt = response
        .receipt
        .context("root pinned read receipt missing")?;
    let storage = scoped_storage(backend.clone());
    let reader = CatalogReader::new(storage.clone());
    let compactor = MicroCompactor::new(storage);

    let pinned_namespaces = reader
        .list_namespaces_for_root_token(&receipt.read_token)
        .await?;
    assert_eq!(
        pinned_namespaces
            .iter()
            .map(|namespace| namespace.name.as_str())
            .collect::<Vec<_>>(),
        vec![SCHEMA]
    );

    let (_pinned_manifest, pinned_state) = compactor
        .load_state_for_root_token(&receipt.read_token)
        .await?;
    assert!(pinned_state.runs["run-root-read-01"].cancel_requested);

    let pinned_table = reader
        .get_table_in_schema("default", SCHEMA, "root-pinned-table")
        .await?
        .context("root catalog participant is not visible")?;
    catalog_grants::seed_schema(&scoped_storage(backend.clone()), "current-only-schema").await?;
    let current_catalog = catalog_request(
        "idem-root-read-cat-current-01",
        "req-root-read-cat-current-01",
        "current-only-table",
    );
    let (_status, current_catalog_response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &current_catalog,
        "idem-root-read-cat-current-01",
        "req-root-read-cat-current-01",
    )
    .await?;
    assert!(current_catalog_response.receipt.is_some());

    let current_orchestration = CommitOrchestrationBatchRequest {
        events: orchestration_request_with_event_id(
            "idem-root-read-orch-current-01",
            "req-root-read-orch-current-01",
            "run-current-read-01",
            "01JTXORCH000000000000000002",
        )
        .events,
    };
    let (_status, current_orchestration_response): (_, CommitOrchestrationBatchResponse) =
        post_protobuf(
            router,
            "/api/v1/transactions/commitOrchestrationBatch",
            &current_orchestration,
            "idem-root-read-orch-current-01",
            "req-root-read-orch-current-01",
        )
        .await?;
    assert!(current_orchestration_response.receipt.is_some());

    let mut current_namespaces = reader.list_namespaces().await?;
    current_namespaces.sort_by(|left, right| left.name.cmp(&right.name));
    assert_eq!(
        current_namespaces
            .iter()
            .map(|namespace| namespace.name.as_str())
            .collect::<Vec<_>>(),
        vec!["current-only-schema", SCHEMA]
    );
    let current_table = reader
        .get_table_in_schema("default", SCHEMA, "current-only-table")
        .await?
        .context("current table missing from reader")?;
    assert_eq!(
        reader
            .get_table_by_id_for_root_token(&receipt.read_token, &pinned_table.id)
            .await?
            .map(|table| table.name)
            .as_deref(),
        Some("root-pinned-table")
    );
    assert!(
        reader
            .get_table_by_id_for_root_token(&receipt.read_token, &current_table.id)
            .await?
            .is_none(),
        "a table registered after the root is not in its pinned snapshot"
    );

    let (_current_manifest, current_state) = compactor.load_state().await?;
    assert!(current_state.runs["run-root-read-01"].cancel_requested);
    assert!(current_state.runs["run-current-read-01"].cancel_requested);

    let pinned_namespaces_after_current = reader
        .list_namespaces_for_root_token(&receipt.read_token)
        .await?;
    assert_eq!(
        pinned_namespaces_after_current
            .iter()
            .map(|namespace| namespace.name.as_str())
            .collect::<Vec<_>>(),
        vec![SCHEMA]
    );

    let (_pinned_manifest_after_current, pinned_state_after_current) = compactor
        .load_state_for_root_token(&receipt.read_token)
        .await?;
    assert!(pinned_state_after_current.runs["run-root-read-01"].cancel_requested);
    assert!(!pinned_state_after_current.runs["run-current-read-01"].cancel_requested);

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_propagates_repair_pending_when_root_commit_receipt_write_fails()
-> Result<()> {
    let fail_prefix = format!("tenant={TENANT}/workspace={WORKSPACE}/commits/root/");
    let backend: Arc<dyn StorageBackend> = Arc::new(FailPrefixBackend::new(fail_prefix, 1));
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-root-repair-01"]).await?;
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let request = root_request(
        "idem-root-repair-01",
        "req-root-repair-01",
        "repair-root",
        "run-root-repair-01",
    );

    let (_status, response): (_, CommitRootTransactionResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-repair-01",
        "req-root-repair-01",
    )
    .await?;

    let receipt = response
        .receipt
        .context("root repair-pending receipt missing")?;
    assert!(response.repair_pending);

    let stored = load_root_tx_record(backend.clone(), &receipt.tx_id).await?;
    assert_eq!(stored.status, ControlPlaneTxStatus::Visible);
    assert!(stored.repair_pending);

    let root_commit_receipt = load_root_commit_receipt(backend, &receipt.root_commit_id).await?;
    assert!(root_commit_receipt.is_none());

    Ok(())
}

#[tokio::test]
async fn superseded_orchestration_only_root_is_visible_only_to_an_administrator() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(FailRootSuperManifestBackend::new(1));
    let storage = scoped_storage(backend.clone());
    seed_transaction_runs(&storage, &["run-replaced"]).await?;
    catalog_grants::seed_metastore_admin(&storage, USER).await?;
    catalog_grants::seed_principal(&storage, "ordinary").await?;
    let router = test_router_with_backend(backend.clone());
    let commit = "/api/v1/transactions/commitRootTransaction";
    let poll = "/api/v1/transactions/getRootTransaction";
    let key = "replaced-root";
    let root = CommitRootTransactionRequest {
        mutations: vec![DomainMutation {
            kind: Some(domain_mutation::Kind::Orchestration(
                arco_proto::arco::controlplane::v1::OrchestrationBatchSpec {
                    events: orchestration_request(key, "first", "run-replaced").events,
                },
            )),
        }],
    };
    let (status, _) = post_error_json(router.clone(), commit, &root, key, "first").await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let first = load_idempotency_record(backend, ControlPlaneTxDomain::Root, key).await?;
    let lookup = GetRootTransactionRequest { tx_id: first.tx_id };
    let ordinary = || -> Result<_> {
        let mut request = support::protobuf_request_without_idempotency(poll, &lookup, "poll")?;
        request
            .headers_mut()
            .insert("X-User-Id", "ordinary".parse()?);
        Ok(request)
    };
    assert_eq!(
        router.clone().oneshot(ordinary()?).await?.status(),
        StatusCode::OK
    );

    let (_, retry): (_, CommitRootTransactionResponse) =
        post_protobuf(router.clone(), commit, &root, key, "retry").await?;
    assert_ne!(retry.receipt.context("retry receipt")?.tx_id, lookup.tx_id);
    assert_eq!(
        router.clone().oneshot(ordinary()?).await?.status(),
        StatusCode::NOT_FOUND
    );
    let (_, old): (_, GetRootTransactionResponse) =
        post_protobuf_without_idempotency(router, poll, &lookup, "admin-poll").await?;
    assert_eq!(
        old.status.context("old attempt")?.status,
        TransactionStatus::Aborted as i32
    );
    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_retries_with_fresh_tx_id_after_super_manifest_failure()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(FailRootSuperManifestBackend::new(1));
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-root-retry-01"]).await?;
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let first = root_request(
        "idem-root-retry-01",
        "req-root-retry-01",
        "retry-root",
        "run-root-retry-01",
    );

    let (status, _) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &first,
        "idem-root-retry-01",
        "req-root-retry-01",
    )
    .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    let first_root_idem = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Root,
        "idem-root-retry-01",
    )
    .await?;
    let first_root_record = load_root_tx_record(backend.clone(), &first_root_idem.tx_id).await?;
    assert_eq!(first_root_record.status, ControlPlaneTxStatus::Aborted);

    let first_catalog_participant = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Catalog,
        "root:idem-root-retry-01:catalog",
    )
    .await?;
    let first_orchestration_participant = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "root:idem-root-retry-01:orchestration",
    )
    .await?;
    assert!(first_catalog_participant.visible_at.is_some());
    assert!(first_orchestration_participant.visible_at.is_some());

    let second = root_request(
        "idem-root-retry-01",
        "req-root-retry-02",
        "retry-root",
        "run-root-retry-01",
    );
    let (_status, response): (_, CommitRootTransactionResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &second,
        "idem-root-retry-01",
        "req-root-retry-02",
    )
    .await?;

    let receipt = response.receipt.context("root retry receipt missing")?;
    assert_ne!(receipt.tx_id, first_root_idem.tx_id);

    let (_, old): (_, GetRootTransactionResponse) = post_protobuf_without_idempotency(
        router,
        "/api/v1/transactions/getRootTransaction",
        &GetRootTransactionRequest {
            tx_id: first_root_idem.tx_id,
        },
        "req-poll-superseded",
    )
    .await?;
    assert_eq!(
        old.status.context("superseded status")?.status,
        TransactionStatus::Aborted as i32
    );

    let catalog_commit = receipt
        .domain_commits
        .iter()
        .find(|commit| commit.domain == TransactionDomain::Catalog as i32)
        .context("retried catalog participant missing")?;
    assert_eq!(catalog_commit.tx_id, first_catalog_participant.tx_id);

    let orchestration_commit = receipt
        .domain_commits
        .iter()
        .find(|commit| commit.domain == TransactionDomain::Orchestration as i32)
        .context("retried orchestration participant missing")?;
    assert_eq!(
        orchestration_commit.tx_id,
        first_orchestration_participant.tx_id
    );

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_rejects_empty_orchestration_participant() -> Result<()> {
    let router = test_router();
    let mut request = root_request(
        "idem-root-empty-orch-01",
        "req-root-empty-orch-01",
        "empty-orch-root",
        "run-root-empty-orch-01",
    );
    let orchestration = request
        .mutations
        .get_mut(1)
        .and_then(|mutation| mutation.kind.as_mut())
        .and_then(|kind| match kind {
            domain_mutation::Kind::Orchestration(spec) => Some(spec),
            _ => None,
        })
        .context("root request orchestration mutation missing")?;
    orchestration.events.clear();

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-empty-orch-01",
        "req-root-empty-orch-01",
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_hashes_metastore_mutation_payloads() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = test_router_with_backend(backend.clone());
    let first = metastore_storage_credential_root_request("lakehouse-prod-a");
    let second = metastore_storage_credential_root_request("lakehouse-prod-b");

    let (first_status, first_error) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &first,
        "idem-root-metastore-hash-01",
        "req-root-metastore-hash-01",
    )
    .await?;
    assert_eq!(first_status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(first_error["code"], "NOT_IMPLEMENTED");

    let (second_status, second_error) = post_error_json(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &second,
        "idem-root-metastore-hash-02",
        "req-root-metastore-hash-02",
    )
    .await?;
    assert_eq!(second_status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(second_error["code"], "NOT_IMPLEMENTED");

    let first_record = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Root,
        "idem-root-metastore-hash-01",
    )
    .await?;
    let second_record = load_idempotency_record(
        backend,
        ControlPlaneTxDomain::Root,
        "idem-root-metastore-hash-02",
    )
    .await?;

    assert!(first_record.request_hash.starts_with("sha256:"));
    assert!(second_record.request_hash.starts_with("sha256:"));
    assert_ne!(first_record.request_hash, second_record.request_hash);

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_rejects_scoped_metastore_scope_mismatch_before_idempotency()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = test_router_with_backend(backend.clone());
    let mut request =
        scoped_metastore_storage_credential_root_request("lakehouse-prod-scoped-mismatch");
    let scoped = request
        .mutations
        .get_mut(0)
        .and_then(|mutation| mutation.kind.as_mut())
        .and_then(|kind| match kind {
            domain_mutation::Kind::ScopedMetastore(scoped) => Some(scoped),
            _ => None,
        })
        .context("scoped metastore mutation missing")?;
    scoped
        .scope
        .as_mut()
        .context("scoped metastore scope missing")?
        .tenant_id = "other-tenant".to_string();

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-scoped-metastore-mismatch-01",
        "req-root-scoped-metastore-01",
    )
    .await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");
    assert!(
        load_idempotency_record(
            backend,
            ControlPlaneTxDomain::Root,
            "idem-root-scoped-metastore-mismatch-01",
        )
        .await
        .is_err(),
        "scope mismatches must fail before idempotency capture"
    );

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_scoped_metastore_uses_not_implemented_contract() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = test_router_with_backend(backend.clone());
    let request = scoped_metastore_storage_credential_root_request("lakehouse-prod-scoped");

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-scoped-metastore-01",
        "req-root-scoped-metastore-01",
    )
    .await?;

    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(error["code"], "NOT_IMPLEMENTED");

    let idempotency_record = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Root,
        "idem-root-scoped-metastore-01",
    )
    .await?;
    let root_record = load_root_tx_record(backend, &idempotency_record.tx_id).await?;

    assert!(idempotency_record.request_hash.starts_with("sha256:"));
    assert_eq!(root_record.status, ControlPlaneTxStatus::Aborted);

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_rejects_empty_nested_metastore_grant_before_idempotency()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = test_router_with_backend(backend.clone());
    let request = empty_metastore_grant_root_request();

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-empty-metastore-grant-01",
        "req-root-empty-metastore-grant-01",
    )
    .await?;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");
    assert!(
        load_idempotency_record(
            backend,
            ControlPlaneTxDomain::Root,
            "idem-root-empty-metastore-grant-01",
        )
        .await
        .is_err(),
        "invalid metastore requests must fail before idempotency capture"
    );

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_retries_same_metastore_key_and_rejects_body_conflicts()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = test_router_with_backend(backend.clone());
    let first = metastore_storage_credential_root_request("lakehouse-prod-a");
    let replay = metastore_storage_credential_root_request("lakehouse-prod-a");
    let conflicting = metastore_storage_credential_root_request("lakehouse-prod-b");

    let (first_status, first_error) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &first,
        "idem-root-metastore-retry-01",
        "req-root-metastore-retry-01",
    )
    .await?;
    assert_eq!(first_status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(first_error["code"], "NOT_IMPLEMENTED");
    let first_idem = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Root,
        "idem-root-metastore-retry-01",
    )
    .await?;
    let first_record = load_root_tx_record(backend.clone(), &first_idem.tx_id).await?;
    assert_eq!(first_record.status, ControlPlaneTxStatus::Aborted);

    let (replay_status, replay_error) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitRootTransaction",
        &replay,
        "idem-root-metastore-retry-01",
        "req-root-metastore-retry-02",
    )
    .await?;
    assert_eq!(replay_status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(replay_error["code"], "NOT_IMPLEMENTED");
    let replay_idem = load_idempotency_record(
        backend,
        ControlPlaneTxDomain::Root,
        "idem-root-metastore-retry-01",
    )
    .await?;
    assert_ne!(first_idem.tx_id, replay_idem.tx_id);

    let (conflict_status, conflict_error) = post_error_json(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &conflicting,
        "idem-root-metastore-retry-01",
        "req-root-metastore-retry-03",
    )
    .await?;
    assert_eq!(conflict_status, StatusCode::CONFLICT);
    assert_eq!(conflict_error["code"], "CONFLICT");

    Ok(())
}

#[tokio::test]
async fn commit_root_transaction_captures_mixed_metastore_hash_before_not_implemented() -> Result<()>
{
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(
        &scoped_storage(backend.clone()),
        &["run-root-metastore-mixed-01"],
    )
    .await?;
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let mut request = root_request(
        "idem-root-metastore-mixed-01",
        "req-root-metastore-mixed-01",
        "mixed-metastore-root",
        "run-root-metastore-mixed-01",
    );
    let mut metastore_request = metastore_storage_credential_root_request("lakehouse-prod-mixed");
    request.mutations.push(
        metastore_request
            .mutations
            .pop()
            .context("metastore mutation missing")?,
    );

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitRootTransaction",
        &request,
        "idem-root-metastore-mixed-01",
        "req-root-metastore-mixed-01",
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(error["code"], "NOT_IMPLEMENTED");

    let idempotency_record = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Root,
        "idem-root-metastore-mixed-01",
    )
    .await?;
    let root_record = load_root_tx_record(backend, &idempotency_record.tx_id).await?;

    assert!(idempotency_record.request_hash.starts_with("sha256:"));
    assert_eq!(root_record.status, ControlPlaneTxStatus::Aborted);

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_retries_same_key_after_missing_tx_record_is_stale() -> Result<()> {
    let fail_prefix = format!("tenant={TENANT}/workspace={WORKSPACE}/transactions/catalog/");
    let backend: Arc<dyn StorageBackend> = Arc::new(FailPrefixBackend::new(fail_prefix, 1));
    let config = arco_api::config::Config {
        idempotency_stale_timeout_secs: 0,
        ..Default::default()
    };
    seed_catalog(&backend).await?;
    let router = test_router_with_config_backend(config, backend.clone());

    let first = catalog_request(
        "idem-cat-stale-missing-01",
        "req-cat-stale-missing-01",
        "stale-missing",
    );
    let (status, _) = post_error_json(
        router.clone(),
        "/api/v1/transactions/applyCatalogDdl",
        &first,
        "idem-cat-stale-missing-01",
        "req-cat-stale-missing-01",
    )
    .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    let second = catalog_request(
        "idem-cat-stale-missing-01",
        "req-cat-stale-missing-02",
        "stale-missing",
    );
    let (_status, response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &second,
        "idem-cat-stale-missing-01",
        "req-cat-stale-missing-02",
    )
    .await?;

    assert!(response.receipt.is_some());

    let idem = load_idempotency_record(
        backend,
        ControlPlaneTxDomain::Catalog,
        "idem-cat-stale-missing-01",
    )
    .await?;
    assert!(idem.visible_at.is_some());

    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_marks_failed_attempt_aborted_and_retries_same_key() -> Result<()>
{
    let fail_prefix = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/orchestration/");
    let fault = Arc::new(FailPrefixBackend::new(fail_prefix, 0));
    let backend: Arc<dyn StorageBackend> = fault.clone();
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-stale-prepared-01"]).await?;
    fault
        .remaining_failures
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let config = arco_api::config::Config {
        idempotency_stale_timeout_secs: 0,
        ..Default::default()
    };
    let router = test_router_with_config_backend(config, backend.clone());

    let first = orchestration_request(
        "idem-orch-stale-prepared-01",
        "req-orch-stale-prepared-01",
        "run-stale-prepared-01",
    );
    let (status, _) = post_error_json(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &first,
        "idem-orch-stale-prepared-01",
        "req-orch-stale-prepared-01",
    )
    .await?;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    let first_idem = load_idempotency_record(
        backend.clone(),
        ControlPlaneTxDomain::Orchestration,
        "idem-orch-stale-prepared-01",
    )
    .await?;
    let aborted = load_orchestration_tx_record(backend.clone(), &first_idem.tx_id).await?;
    assert_eq!(aborted.status, ControlPlaneTxStatus::Aborted);

    let second = orchestration_request(
        "idem-orch-stale-prepared-01",
        "req-orch-stale-prepared-02",
        "run-stale-prepared-01",
    );
    let (_status, response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &second,
        "idem-orch-stale-prepared-01",
        "req-orch-stale-prepared-02",
    )
    .await?;

    let receipt = response
        .receipt
        .context("orchestration retry receipt missing")?;
    assert_ne!(receipt.tx_id, first_idem.tx_id);
    assert!(!receipt.tx_id.is_empty());

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_rejects_missing_catalog_operation() -> Result<()> {
    let router = test_router();
    let request = ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation { op: None }),
    };
    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        "idem-cat-props-01",
        "req-cat-props-01",
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");

    Ok(())
}

#[tokio::test]
async fn transaction_surfaces_reject_forged_owner_publication() -> Result<()> {
    use arco_proto::arco::controlplane::v1::OrchestrationBatchSpec;
    use arco_proto::arco::orchestration::v1::{
        OutputVisibilityState, PublicationDescriptor, PublicationOwnerEvidence,
        TaskOutputVisibilityChanged,
    };
    for root in [false, true] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let router = test_router_with_backend(backend.clone());
        let mut batch =
            orchestration_request("forged-publication", "forged-publication", "run-forged");
        batch.events[0].event = Some(
            orchestration_event_envelope::Event::TaskOutputVisibilityChanged(
                TaskOutputVisibilityChanged {
                    run_id: "run-forged".into(),
                    task_key: "analytics.daily".into(),
                    attempt: 1,
                    attempt_id: "attempt-forged".into(),
                    visibility_state: OutputVisibilityState::Visible as i32,
                    published_at: Some(prost_types::Timestamp {
                        seconds: 1,
                        nanos: 0,
                    }),
                    publish_error: None,
                    publication: Some(PublicationDescriptor {
                        version: 1,
                        manifest_id: format!("sha256:{}", "a".repeat(64)),
                        object_path: "missing.parquet".into(),
                        object_version: "invented-version".into(),
                        checksum_sha256: "a".repeat(64),
                        byte_size: 100,
                        format: "parquet".into(),
                        schema_ref: format!("sha256:{}#parquet-schema", "a".repeat(64)),
                        owner_evidence: Some(PublicationOwnerEvidence {
                            verified_at: Some(prost_types::Timestamp {
                                seconds: 1,
                                nanos: 0,
                            }),
                            object_version: "invented-version".into(),
                            etag: None,
                        }),
                    }),
                },
            ),
        );
        let response = if root {
            let request = CommitRootTransactionRequest {
                mutations: vec![DomainMutation {
                    kind: Some(domain_mutation::Kind::Orchestration(
                        OrchestrationBatchSpec {
                            events: batch.events,
                        },
                    )),
                }],
            };
            router
                .oneshot(support::protobuf_request(
                    "/api/v1/transactions/commitRootTransaction",
                    &request,
                    "forged-publication",
                    "forged-publication",
                )?)
                .await?
        } else {
            router
                .oneshot(support::protobuf_request(
                    "/api/v1/transactions/commitOrchestrationBatch",
                    &batch,
                    "forged-publication",
                    "forged-publication",
                )?)
                .await?
        };
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "root={root} must refuse caller-owned visibility evidence"
        );
        assert!(
            scoped_storage(backend)
                .head_raw(&ControlPlaneTxPaths::idempotency(
                    if root {
                        ControlPlaneTxDomain::Root
                    } else {
                        ControlPlaneTxDomain::Orchestration
                    },
                    "forged-publication"
                ))
                .await?
                .is_none()
        );
    }
    Ok(())
}

#[tokio::test]
async fn transaction_event_ids_cannot_advance_compaction_frontier_outside_skew() -> Result<()> {
    use arco_flow::orchestration::compactor::{
        OrchestrationManifest, OrchestrationManifestPointer,
    };
    use arco_proto::arco::controlplane::v1::OrchestrationBatchSpec;

    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["good-run", "next-run"]).await?;
    let router = test_router_with_backend(backend.clone());
    let mut good = orchestration_request("good-event", "good-event", "good-run");
    good.events[0].event_id = ulid::Ulid::new().to_string();
    let (_, receipt): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router.clone(),
        "/api/v1/transactions/commitOrchestrationBatch",
        &good,
        "good-event",
        "good-event",
    )
    .await?;
    assert!(receipt.receipt.is_some());

    let now_ms = u64::try_from(Utc::now().timestamp_millis())?;
    let future = ulid::Ulid::from_parts(now_ms + 86_400_000, 0).to_string();
    let past = ulid::Ulid::from_parts(now_ms - 86_400_000, 0).to_string();
    for (index, event_id) in [
        future,
        past,
        good.events[0].event_id.to_lowercase(),
        "not-a-ulid".into(),
    ]
    .into_iter()
    .enumerate()
    {
        for root in [false, true] {
            let mut request = good.clone();
            request.events[0].event_id = event_id.clone();
            let key = format!("invalid-event-{index}-{root}");
            let response = if root {
                let root_request = CommitRootTransactionRequest {
                    mutations: vec![DomainMutation {
                        kind: Some(domain_mutation::Kind::Orchestration(
                            OrchestrationBatchSpec {
                                events: request.events,
                            },
                        )),
                    }],
                };
                router
                    .clone()
                    .oneshot(support::protobuf_request(
                        "/api/v1/transactions/commitRootTransaction",
                        &root_request,
                        &key,
                        &key,
                    )?)
                    .await?
            } else {
                router
                    .clone()
                    .oneshot(support::protobuf_request(
                        "/api/v1/transactions/commitOrchestrationBatch",
                        &request,
                        &key,
                        &key,
                    )?)
                    .await?
            };
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "root={root}, event_id={event_id}"
            );
            let domain = if root {
                ControlPlaneTxDomain::Root
            } else {
                ControlPlaneTxDomain::Orchestration
            };
            assert!(
                scoped_storage(backend.clone())
                    .head_raw(&ControlPlaneTxPaths::idempotency(domain, &key))
                    .await?
                    .is_none()
            );
        }
    }

    let mut next = orchestration_request("next-event", "next-event", "next-run");
    next.events[0].event_id = ulid::Ulid::from_parts(now_ms + 1, 0).to_string();
    let (_, receipt): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &next,
        "next-event",
        "next-event",
    )
    .await?;
    assert!(receipt.receipt.is_some());
    let storage = scoped_storage(backend);
    let pointer: OrchestrationManifestPointer = serde_json::from_slice(
        &storage
            .get_raw(arco_flow::orchestration_manifest_pointer_path())
            .await?,
    )?;
    let manifest: OrchestrationManifest =
        serde_json::from_slice(&storage.get_raw(&pointer.manifest_path).await?)?;
    assert_eq!(
        manifest.watermarks.last_committed_event_id.as_deref(),
        Some(next.events[0].event_id.as_str())
    );
    Ok(())
}

#[tokio::test]
async fn pre_upgrade_idempotency_marker_does_not_exempt_ulid_format() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    let router = test_router_with_backend(backend);
    let key = "pre-upgrade-marker";
    let marker = ControlPlaneIdempotencyRecord {
        tx_id: ulid::Ulid::new().to_string(),
        kind: ControlPlaneTxKind::OrchestrationBatch,
        request_id: key.into(),
        idempotency_key: key.into(),
        request_hash: "sha256:pre-upgrade".into(),
        created_at: Utc::now(),
        visible_at: None,
        tx_record: None,
        binding: None,
        catalog_scope: None,
    };
    let path = ControlPlaneTxPaths::idempotency(ControlPlaneTxDomain::Orchestration, key);
    let bytes = Bytes::from(serde_json::to_vec(&marker)?);
    storage
        .put_raw(&path, bytes.clone(), WritePrecondition::DoesNotExist)
        .await?;
    let mut request = orchestration_request(key, key, "cancel-target");
    request.events[0].event_id = "pre-upgrade-id".into();
    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        key,
        key,
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|m| m.contains("canonical ULID"))
    );
    assert_eq!(storage.get_raw(&path).await?, bytes);
    Ok(())
}

#[tokio::test]
async fn admitted_orchestration_and_root_retries_survive_event_id_skew_window() -> Result<()> {
    use arco_proto::arco::controlplane::v1::OrchestrationBatchSpec;
    for root in [false, true] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        seed_transaction_runs(&scoped_storage(backend.clone()), &["retry-window"]).await?;
        let initial = test_router_with_backend(backend.clone());
        let strict = test_router_with_config_backend(
            arco_api::config::Config {
                orchestration_event_id_max_skew_secs: 1,
                ..Default::default()
            },
            backend,
        );
        let mut batch = orchestration_request("retry-window", "retry-window", "retry-window");
        let timestamp = u64::try_from(Utc::now().timestamp_millis() - 10_000)?;
        batch.events[0].event_id = ulid::Ulid::from_parts(timestamp, 7).to_string();
        if root {
            let request = CommitRootTransactionRequest {
                mutations: vec![DomainMutation {
                    kind: Some(domain_mutation::Kind::Orchestration(
                        OrchestrationBatchSpec {
                            events: batch.events,
                        },
                    )),
                }],
            };
            let (_, first): (_, CommitRootTransactionResponse) = post_protobuf(
                initial,
                "/api/v1/transactions/commitRootTransaction",
                &request,
                "retry-window",
                "retry-window",
            )
            .await?;
            let (_, replay): (_, CommitRootTransactionResponse) = post_protobuf(
                strict,
                "/api/v1/transactions/commitRootTransaction",
                &request,
                "retry-window",
                "retry-window",
            )
            .await?;
            assert_eq!(first.receipt.unwrap().tx_id, replay.receipt.unwrap().tx_id);
        } else {
            let (_, first): (_, CommitOrchestrationBatchResponse) = post_protobuf(
                initial,
                "/api/v1/transactions/commitOrchestrationBatch",
                &batch,
                "retry-window",
                "retry-window",
            )
            .await?;
            let (_, replay): (_, CommitOrchestrationBatchResponse) = post_protobuf(
                strict,
                "/api/v1/transactions/commitOrchestrationBatch",
                &batch,
                "retry-window",
                "retry-window",
            )
            .await?;
            assert_eq!(first.receipt.unwrap().tx_id, replay.receipt.unwrap().tx_id);
        }
    }
    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_rejects_missing_event_payload() -> Result<()> {
    let router = test_router();
    let mut request =
        orchestration_request("idem-orch-inline-01", "req-orch-inline-01", "run-inline-01");
    request.events[0].event = None;

    let (status, error) = post_error_json(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "idem-orch-inline-01",
        "req-orch-inline-01",
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["code"], "BAD_REQUEST");

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_propagates_actor_to_catalog_ledger_events() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let request = catalog_request("idem-cat-actor-01", "req-cat-actor-01", "actor");

    let (_status, response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        "idem-cat-actor-01",
        "req-cat-actor-01",
    )
    .await?;

    let receipt = response.receipt.context("catalog actor receipt missing")?;
    let source = load_catalog_ledger_event_source(backend, &receipt.event_id).await?;
    assert_eq!(source, USER);

    Ok(())
}

#[tokio::test]
async fn apply_catalog_ddl_does_not_create_legacy_catalog_manifest_mirror() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(backend.clone());
    let request = catalog_request("idem-cat-repair-01", "req-cat-repair-01", "repairing");

    let (_status, response): (_, ApplyCatalogDdlResponse) = post_protobuf(
        router,
        "/api/v1/transactions/applyCatalogDdl",
        &request,
        "idem-cat-repair-01",
        "req-cat-repair-01",
    )
    .await?;

    let receipt = response.receipt.context("catalog repair receipt missing")?;
    assert!(
        !response.repair_pending,
        "catalog visible commits should not report repair_pending after legacy side-effect removal"
    );

    let stored = load_catalog_tx_record(backend.clone(), &receipt.tx_id).await?;
    assert_eq!(stored.status, ControlPlaneTxStatus::Visible);
    assert!(!stored.repair_pending);
    assert!(
        backend
            .head(&format!(
                "tenant={TENANT}/workspace={WORKSPACE}/{}",
                CatalogPaths::domain_manifest(CatalogDomain::Catalog)
            ))
            .await?
            .is_none(),
        "catalog legacy mutable manifest should not be created"
    );

    Ok(())
}

#[tokio::test]
async fn commit_orchestration_batch_does_not_create_legacy_orchestration_manifest_mirror()
-> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_transaction_runs(&scoped_storage(backend.clone()), &["run-repair-01"]).await?;
    let router = test_router_with_backend(backend.clone());
    let request =
        orchestration_request("idem-orch-repair-01", "req-orch-repair-01", "run-repair-01");

    let (_status, response): (_, CommitOrchestrationBatchResponse) = post_protobuf(
        router,
        "/api/v1/transactions/commitOrchestrationBatch",
        &request,
        "idem-orch-repair-01",
        "req-orch-repair-01",
    )
    .await?;

    let receipt = response
        .receipt
        .context("orchestration repair receipt missing")?;
    assert!(
        !response.repair_pending,
        "orchestration visible commits should not report repair_pending after legacy side-effect removal"
    );

    let stored = load_orchestration_tx_record(backend.clone(), &receipt.tx_id).await?;
    assert_eq!(stored.status, ControlPlaneTxStatus::Visible);
    assert!(!stored.repair_pending);
    assert!(
        backend
            .head(&format!(
                "tenant={TENANT}/workspace={WORKSPACE}/state/orchestration/manifest.json"
            ))
            .await?
            .is_none(),
        "orchestration legacy mutable manifest should not be created"
    );

    Ok(())
}

/// ADR-045 P2, legacy transaction service: after the scope's format-capability
/// marker an `ApplyCatalogDdl` claim is bound to its principal, and a replay by
/// another authorized principal gets the same conflict as a reused key with
/// another body. Before the marker claims stay unbound and replay as
/// before.
#[tokio::test]
async fn apply_catalog_ddl_claims_are_bound_to_their_principal_after_the_marker() -> Result<()> {
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };

    const PATH: &str = "/api/v1/transactions/applyCatalogDdl";
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(Arc::clone(&backend));
    let storage = arco_core::ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE)?;
    for principal in ["alice", "bob"] {
        catalog_grants::seed_metastore_admin(&storage, principal).await?;
    }
    let send = |key: &'static str, name: &'static str, principal: Option<&'static str>| {
        let router = router.clone();
        async move {
            let mut request = support::protobuf_request(
                PATH,
                &catalog_request(key, "req", name),
                key,
                &format!("req-{}", ulid::Ulid::new()),
            )?;
            request.headers_mut().remove("X-User-Id");
            if let Some(principal) = principal {
                request
                    .headers_mut()
                    .insert("X-User-Id", principal.parse().context("principal header")?);
            }
            let response = router.oneshot(request).await.map_err(|err| match err {})?;
            anyhow::Ok(response.status())
        }
    };
    let claim = |key: &'static str| {
        let storage = storage.clone();
        async move {
            let bytes = storage
                .get_raw(&ControlPlaneTxPaths::idempotency(
                    ControlPlaneTxDomain::Catalog,
                    key,
                ))
                .await?;
            anyhow::Ok(serde_json::from_slice::<serde_json::Value>(&bytes)?)
        }
    };

    // Before the marker: unbound, and a replay by another principal succeeds.
    assert_eq!(
        send("idem-unbound-01", "unbound", Some("alice")).await?,
        StatusCode::OK
    );
    assert!(claim("idem-unbound-01").await?.get("binding").is_none());
    assert_eq!(
        send("idem-unbound-01", "unbound", Some("bob")).await?,
        StatusCode::OK
    );

    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )?;
    publish_format_marker(&storage, &marker).await?;

    assert_eq!(
        send("idem-bound-01", "bound", Some("alice")).await?,
        StatusCode::OK
    );
    let bound = claim("idem-bound-01").await?;
    assert_eq!(bound["binding"]["principalId"], "alice");
    assert_eq!(bound["binding"]["operationFamily"], "catalog_ddl");
    assert_eq!(
        send("idem-bound-01", "bound", Some("alice")).await?,
        StatusCode::OK
    );
    assert_eq!(
        send("idem-bound-01", "bound", Some("bob")).await?,
        StatusCode::CONFLICT
    );
    // The fixture user is a third principal.
    let (status, error) = post_error_json(
        router.clone(),
        PATH,
        &catalog_request("idem-bound-01", "req", "bound"),
        "idem-bound-01",
        "req-mismatch",
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["code"], "CONFLICT");
    assert_eq!(
        error["message"],
        "Idempotency-Key already used with different request body"
    );
    // A request without a principal is refused before its key is looked up.
    assert_eq!(
        send("idem-bound-01", "bound", None).await?,
        StatusCode::FORBIDDEN
    );
    Ok(())
}

/// ADR-045 P2 (writer commit review, blocker 1): legacy transaction creates
/// carry the request's caller. After the marker the catalog, schema and table
/// a principal creates through `ApplyCatalogDdl` are owned by it, the owner
/// rides inside each transaction's create event, and the event source is the
/// principal. Before the marker nothing is owned, and a create without a
/// principal is refused and writes no event.
#[tokio::test]
async fn apply_catalog_ddl_creates_record_their_principal_after_the_marker() -> Result<()> {
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };

    const PATH: &str = "/api/v1/transactions/applyCatalogDdl";
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let router = test_router_with_backend(Arc::clone(&backend));
    let storage = arco_core::ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE)?;
    catalog_grants::seed_metastore_admin(&storage, "alice").await?;
    let apply = |request: ApplyCatalogDdlRequest,
                 key: &'static str,
                 principal: Option<&'static str>| {
        let router = router.clone();
        async move {
            let mut http = support::protobuf_request(PATH, &request, key, &format!("req-{key}"))?;
            http.headers_mut().remove("X-User-Id");
            if let Some(principal) = principal {
                http.headers_mut()
                    .insert("X-User-Id", principal.parse().context("principal header")?);
            }
            let response = router.oneshot(http).await.map_err(|err| match err {})?;
            anyhow::Ok(response.status())
        }
    };
    // A catalog, a schema in it and a table in that, all named after `name`.
    let creates = |name: &'static str| {
        [
            catalog_create_catalog_request("", "", name),
            catalog_create_schema_request("", "", name, name),
            catalog_register_table_in_schema_request("", "", name, name, name),
        ]
    };

    // Before the marker: unowned, but the principal is the actor.
    for (request, key) in creates("pre").into_iter().zip(["pre-c", "pre-s", "pre-t"]) {
        assert_eq!(apply(request, key, Some("alice")).await?, StatusCode::OK);
    }
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )?;
    publish_format_marker(&storage, &marker).await?;
    for (request, key) in creates("owned")
        .into_iter()
        .zip(["own-c", "own-s", "own-t"])
    {
        assert_eq!(apply(request, key, Some("alice")).await?, StatusCode::OK);
    }
    for (request, key) in creates("anon")
        .into_iter()
        .zip(["anon-c", "anon-s", "anon-t"])
    {
        assert_eq!(apply(request, key, None).await?, StatusCode::FORBIDDEN);
    }

    let reader = CatalogReader::new(storage.clone());
    for (name, owner) in [("pre", None), ("owned", Some("alice"))] {
        let catalog = reader.get_catalog(name).await?.context("catalog")?;
        assert_eq!(catalog.owner_principal_id.as_deref(), owner, "{name}");
        let table = reader.get_table_in_schema(name, name, name).await?;
        let table = table.context("table")?;
        assert_eq!(table.owner_principal_id.as_deref(), owner, "{name}");
    }
    assert!(reader.get_catalog("anon").await?.is_none());

    // The owner and source of each record's create event.
    let mut events = Vec::new();
    for path in storage.list("ledger/catalog/").await? {
        let event: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(path.as_str()).await?)?;
        for kind in ["catalog", "namespace", "table"] {
            let record = &event["payload"][kind];
            let Some(name @ ("pre" | "owned" | "anon")) = record["name"].as_str() else {
                continue;
            };
            let owner = record["owner_principal_id"].as_str().map(str::to_string);
            let source = event["source"].as_str().unwrap_or_default().to_string();
            events.push((name.to_string(), kind, owner, source));
        }
    }
    events.sort();
    let mut expected = Vec::new();
    for (name, owner) in [("owned", Some("alice".to_string())), ("pre", None)] {
        for kind in ["catalog", "namespace", "table"] {
            expected.push((name.to_string(), kind, owner.clone(), "alice".to_string()));
        }
    }
    assert_eq!(events, expected);
    Ok(())
}
