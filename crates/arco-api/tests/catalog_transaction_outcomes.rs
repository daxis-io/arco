//! Outcomes of catalog transactions whose first attempt loses its reply.

// Test-target lint scope (#331): tests and their helpers signal failure by
// panicking. clippy.toml scopes the restriction lints out of #[test] fns;
// this header extends the same policy to this file's shared helpers.
#![allow(clippy::expect_used, clippy::panic)]

use std::ops::Range;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use arco_catalog::lock::DistributedLock;
use arco_catalog::{CatalogReader, Tier1Compactor};
use arco_core::ControlPlaneTxDomain;
use arco_core::catalog_paths::{CatalogDomain, CatalogPaths};
use arco_core::control_plane_transactions::{
    CatalogTxRecord, ControlPlaneTxPaths, ControlPlaneTxStatus,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::sync_compact::SyncCompactRequest;
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, ApplyCatalogDdlResponse, CatalogTxReceipt,
    CommitRootTransactionResponse, GetCatalogTransactionRequest, GetCatalogTransactionResponse,
    TransactionStatus,
};
use async_trait::async_trait;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use tower::ServiceExt;

#[path = "support/control_plane_transactions.rs"]
mod support;
#[path = "support/transaction_runs.rs"]
mod transaction_runs;

use support::{
    catalog_create_catalog_request, catalog_create_default_schema_request,
    catalog_drop_table_request, catalog_register_table_request, catalog_rename_table_request,
    catalog_update_table_request, load_catalog_tx_record, load_idempotency_record, post_error_json,
    post_protobuf, root_request, scoped_storage, test_router_with_config_backend,
};

const APPLY: &str = "/api/v1/transactions/applyCatalogDdl";

/// Compacts and replies normally.
const HEALTHY: u8 = 0;
/// Publishes the change, then loses the reply.
const LOSE_REPLY: u8 = 1;
/// Fails before publishing anything.
const DOWN: u8 = 2;
/// Publishes the change, then never replies.
const HANG: u8 = 3;

/// An API server in front of a real compactor with switchable faults.
struct Harness {
    backend: Arc<dyn StorageBackend>,
    router: Router,
    fault: Arc<AtomicU8>,
}

impl Harness {
    async fn new() -> Result<Self> {
        Self::with_backend(Arc::new(MemoryBackend::new()), 300).await
    }

    async fn with_backend(
        backend: Arc<dyn StorageBackend>,
        stale_timeout_secs: u64,
    ) -> Result<Self> {
        let fault = Arc::new(AtomicU8::new(HEALTHY));
        let compactor = Arc::new(Tier1Compactor::new(scoped_storage(Arc::clone(&backend))));
        let mode = Arc::clone(&fault);
        let app = Router::new().route(
            "/internal/sync-compact",
            post(move |Json(request): Json<SyncCompactRequest>| {
                let compactor = compactor.clone();
                let mode = mode.load(Ordering::SeqCst);
                async move {
                    if mode == DOWN {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(serde_json::json!({"message": "compactor is down"})),
                        );
                    }
                    let result =
                        arco_catalog::SyncCompactor::sync_compact(&*compactor, request).await;
                    match (mode, result) {
                        (HANG, Ok(_)) => std::future::pending().await,
                        (LOSE_REPLY, Ok(_)) => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({"message": "reply lost after publish"})),
                        ),
                        (_, Ok(response)) => (StatusCode::OK, Json(serde_json::json!(response))),
                        (_, Err(error)) => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({"message": error.to_string()})),
                        ),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let config = arco_api::config::Config {
            compactor_url: Some(url.into()),
            idempotency_stale_timeout_secs: stale_timeout_secs,
            ..arco_api::config::Config::default()
        };
        let router = test_router_with_config_backend(config, Arc::clone(&backend));
        Ok(Self {
            backend,
            router,
            fault,
        })
    }

    fn set(&self, fault: u8) {
        self.fault.store(fault, Ordering::SeqCst);
    }

    async fn apply(&self, key: &str, request: &ApplyCatalogDdlRequest) -> Result<CatalogTxReceipt> {
        let request_id = format!("req-{}", ulid::Ulid::new());
        let (_, response): (_, ApplyCatalogDdlResponse) =
            post_protobuf(self.router.clone(), APPLY, request, key, &request_id).await?;
        response.receipt.context("receipt")
    }

    async fn apply_error(&self, key: &str, request: &ApplyCatalogDdlRequest) -> Result<StatusCode> {
        let request_id = format!("req-{}", ulid::Ulid::new());
        Ok(
            post_error_json(self.router.clone(), APPLY, request, key, &request_id)
                .await?
                .0,
        )
    }

    async fn record(&self, key: &str) -> Result<CatalogTxRecord> {
        let marker =
            load_idempotency_record(self.backend.clone(), ControlPlaneTxDomain::Catalog, key)
                .await?;
        load_catalog_tx_record(self.backend.clone(), &marker.tx_id).await
    }

    async fn put(&self, path: &str, bytes: Vec<u8>) -> Result<()> {
        scoped_storage(self.backend.clone())
            .put_raw(path, Bytes::from(bytes), WritePrecondition::None)
            .await?;
        Ok(())
    }

    async fn replace_record(&self, record: &CatalogTxRecord) -> Result<()> {
        let path = ControlPlaneTxPaths::record(ControlPlaneTxDomain::Catalog, &record.tx_id);
        self.put(&path, serde_json::to_vec(record)?).await
    }

    async fn head(&self) -> Result<serde_json::Value> {
        let storage = scoped_storage(self.backend.clone());
        let pointer: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(&CatalogPaths::domain_manifest_pointer(
                    CatalogDomain::Catalog,
                ))
                .await?,
        )?;
        let path = pointer
            .get("manifestPath")
            .or_else(|| pointer.get("manifest_path"))
            .and_then(serde_json::Value::as_str)
            .context("manifest path")?;
        Ok(serde_json::from_slice(&storage.get_raw(path).await?)?)
    }

    async fn version(&self) -> Result<u64> {
        let head = self.head().await?;
        head.get("snapshotVersion")
            .or_else(|| head.get("snapshot_version"))
            .and_then(serde_json::Value::as_u64)
            .context("snapshot version")
    }

    /// Table names in `default.sales`, each with its description.
    async fn tables(&self) -> Result<Vec<(String, Option<String>)>> {
        let mut tables = CatalogReader::new(scoped_storage(self.backend.clone()))
            .list_tables("sales")
            .await?
            .into_iter()
            .map(|table| (table.name, table.description))
            .collect::<Vec<_>>();
        tables.sort();
        Ok(tables)
    }

    /// Republishes every ledger event, as an anti-entropy pass does.
    async fn repair_pass(&self) -> Result<()> {
        let storage = scoped_storage(self.backend.clone());
        let mut paths = storage
            .list("ledger/catalog/")
            .await?
            .iter()
            .map(|path| path.as_str().to_string())
            .collect::<Vec<_>>();
        paths.sort();
        let lock = DistributedLock::new(
            storage.backend().clone(),
            storage.lock(CatalogDomain::Catalog),
        );
        let guard = lock.acquire(Duration::from_secs(30), 5).await?;
        Tier1Compactor::new(storage)
            .sync_compact("catalog", paths, guard.fencing_token().sequence())
            .await?;
        guard.release().await?;
        Ok(())
    }

    async fn seed(&self) -> Result<()> {
        support::seed_catalog(&self.backend).await?;
        let storage = scoped_storage(self.backend.clone());
        support::catalog_grants::seed_schema(&storage, "sales").await?;
        for table in ["orders", "returns", "refunds"] {
            self.apply(
                &format!("seed-{table}"),
                &catalog_register_table_request("", "", "sales", table),
            )
            .await?;
        }
        Ok(())
    }
}

/// Fails writes under `target`, before or after the object is written.
#[derive(Debug)]
struct PutFaultBackend {
    inner: MemoryBackend,
    target: &'static str,
    fault: AtomicU8,
    race: Mutex<Option<Race>>,
}

/// Writes made by another request just after `path` is next read.
#[derive(Debug)]
struct Race {
    path: String,
    writes: Vec<(String, Bytes)>,
}

impl PutFaultBackend {
    const REJECT: u8 = 1;
    const LOSE_REPLY: u8 = 2;

    fn new(target: &'static str) -> Self {
        Self {
            inner: MemoryBackend::new(),
            target,
            fault: AtomicU8::new(0),
            race: Mutex::new(None),
        }
    }

    fn race(&self, path: &str, writes: Vec<(String, Vec<u8>)>) {
        let scoped = |path: &str| {
            format!(
                "tenant={}/workspace={}/{path}",
                support::TENANT,
                support::WORKSPACE
            )
        };
        *self.race.lock().expect("race") = Some(Race {
            path: scoped(path),
            writes: writes
                .into_iter()
                .map(|(path, bytes)| (scoped(&path), Bytes::from(bytes)))
                .collect(),
        });
    }
}

#[async_trait]
impl StorageBackend for PutFaultBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let result = self.inner.get(path).await;
        let race = self
            .race
            .lock()
            .expect("race")
            .take_if(|race| race.path == path);
        for (path, bytes) in race.into_iter().flat_map(|race| race.writes) {
            self.inner
                .put(&path, bytes, WritePrecondition::None)
                .await?;
        }
        result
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
        let fault = if path.contains(self.target) {
            self.fault.load(Ordering::SeqCst)
        } else {
            0
        };
        if fault == Self::REJECT {
            return Err(arco_core::Error::storage("append rejected"));
        }
        let result = self.inner.put(path, data, precondition).await;
        if fault == Self::LOSE_REPLY {
            return Err(arco_core::Error::storage("append reply lost"));
        }
        result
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

fn update(table: &str, description: &str) -> ApplyCatalogDdlRequest {
    catalog_update_table_request("", "", "sales", table, Some(description))
}

/// One request of every catalog operation, valid on the seeded catalog.
fn every_operation() -> Vec<(&'static str, ApplyCatalogDdlRequest)> {
    vec![
        (
            "op-create-catalog",
            catalog_create_catalog_request("", "", "lake"),
        ),
        (
            "op-create-schema",
            catalog_create_default_schema_request("", "", "ops"),
        ),
        (
            "op-register",
            catalog_register_table_request("", "", "sales", "invoices"),
        ),
        ("op-update", update("orders", "first")),
        (
            "op-rename",
            catalog_rename_table_request("", "", "default", "sales", "returns", "returned"),
        ),
        (
            "op-drop",
            catalog_drop_table_request("", "", "sales", "refunds"),
        ),
    ]
}

fn assert_open(record: &CatalogTxRecord) {
    assert_eq!(record.status, ControlPlaneTxStatus::Prepared);
    assert!(record.repair_pending);
    assert!(record.durable_append.is_some());
    assert!(record.visible_at.is_none());
}

fn recorded_event(record: &CatalogTxRecord) -> String {
    let append = record.durable_append.as_ref().expect("recorded append");
    let [path] = append.event_paths.as_slice() else {
        panic!("one recorded event expected: {append:?}");
    };
    path.trim_start_matches("ledger/catalog/")
        .trim_end_matches(".json")
        .to_string()
}

#[tokio::test]
async fn retry_after_a_lost_reply_returns_the_original_commit() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    for (key, request) in every_operation() {
        let before = harness.version().await?;
        harness.set(LOSE_REPLY);
        assert!(
            harness.apply_error(key, &request).await?.is_server_error(),
            "{key}"
        );
        assert_eq!(harness.version().await?, before + 1, "{key} was published");
        let open = harness.record(key).await?;
        assert_open(&open);

        let (_, polled): (_, GetCatalogTransactionResponse) =
            support::post_protobuf_without_idempotency(
                harness.router.clone(),
                "/api/v1/transactions/getCatalogTransaction",
                &GetCatalogTransactionRequest {
                    tx_id: open.tx_id.clone(),
                },
                "req-poll",
            )
            .await?;
        let polled = polled.status.context("status")?;
        assert_eq!(polled.status, TransactionStatus::Prepared as i32, "{key}");
        assert!(polled.repair_pending, "{key}");

        harness.set(HEALTHY);
        let receipt = harness.apply(key, &request).await?;
        assert_eq!(receipt.tx_id, open.tx_id, "{key}");
        assert_eq!(receipt.event_id, recorded_event(&open), "{key}");
        assert_eq!(receipt.snapshot_version, before + 1, "{key}");
        assert_eq!(harness.version().await?, before + 1, "{key} ran once");

        let settled = harness.record(key).await?;
        assert_eq!(settled.status, ControlPlaneTxStatus::Visible, "{key}");
        assert!(!settled.repair_pending, "{key}");
        assert!(settled.durable_append.is_none(), "{key}");
        assert_eq!(harness.apply(key, &request).await?, receipt, "{key}");
    }
    Ok(())
}

#[tokio::test]
async fn retry_publishes_a_pending_event_once() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    for (key, request) in every_operation() {
        let before = harness.version().await?;
        harness.set(DOWN);
        assert!(harness.apply_error(key, &request).await?.is_server_error());
        let open = harness.record(key).await?;
        assert_open(&open);
        // Still down: the transaction stays open with the same event.
        assert!(harness.apply_error(key, &request).await?.is_server_error());
        assert_eq!(harness.record(key).await?, open, "{key}");
        assert_eq!(harness.version().await?, before, "{key}");

        harness.set(HEALTHY);
        let receipt = harness.apply(key, &request).await?;
        assert_eq!(receipt.tx_id, open.tx_id, "{key}");
        assert_eq!(receipt.event_id, recorded_event(&open), "{key}");
        assert_eq!(harness.version().await?, before + 1, "{key}");
        harness.repair_pass().await?;
        assert_eq!(harness.version().await?, before + 1, "{key}");
    }
    Ok(())
}

#[tokio::test]
async fn retry_keeps_a_newer_change_by_another_writer() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    let register = |table| catalog_register_table_request("", "", "sales", table);
    let registered = Some("control-plane transaction table".to_string());
    let cases = [
        (
            "late-create",
            register("invoices"),
            catalog_drop_table_request("", "", "sales", "invoices"),
        ),
        (
            "late-update",
            update("orders", "first"),
            update("orders", "newer"),
        ),
        (
            "late-rename",
            catalog_rename_table_request("", "", "default", "sales", "returns", "returned"),
            register("returns"),
        ),
        (
            "late-drop",
            catalog_drop_table_request("", "", "sales", "refunds"),
            register("refunds"),
        ),
    ];
    for (key, request, newer) in cases {
        let before = harness.version().await?;
        harness.set(LOSE_REPLY);
        assert!(harness.apply_error(key, &request).await?.is_server_error());
        let open = harness.record(key).await?;
        harness.set(HEALTHY);
        harness.apply(&format!("{key}-newer"), &newer).await?;
        let tables = harness.tables().await?;

        let receipt = harness.apply(key, &request).await?;
        assert_eq!(receipt.tx_id, open.tx_id, "{key}");
        assert_eq!(receipt.event_id, recorded_event(&open), "{key}");
        assert_eq!(receipt.snapshot_version, before + 1, "{key}");
        assert_eq!(harness.version().await?, before + 2, "{key}");
        assert_eq!(harness.tables().await?, tables, "{key}");
    }
    assert_eq!(
        harness.tables().await?,
        [
            ("orders".to_string(), Some("newer".to_string())),
            ("refunds".to_string(), registered.clone()),
            ("returned".to_string(), registered.clone()),
            ("returns".to_string(), registered),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn a_change_published_by_a_repair_pass_is_never_reported_aborted() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    let before = harness.version().await?;
    harness.set(DOWN);
    let request = update("orders", "first");
    assert!(
        harness
            .apply_error("repaired", &request)
            .await?
            .is_server_error()
    );
    harness.repair_pass().await?;
    assert_eq!(harness.version().await?, before + 1);
    let open = harness.record("repaired").await?;
    assert_open(&open);

    // The commit is already in history, so no compactor is needed.
    let receipt = harness.apply("repaired", &request).await?;
    assert_eq!(receipt.event_id, recorded_event(&open));
    assert_eq!(receipt.snapshot_version, before + 1);
    assert_eq!(harness.version().await?, before + 1);
    Ok(())
}

#[tokio::test]
async fn a_superseded_event_is_aborted_and_the_retry_runs_again() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    harness.set(DOWN);
    let request = update("orders", "first");
    assert!(
        harness
            .apply_error("passed", &request)
            .await?
            .is_server_error()
    );
    let open = harness.record("passed").await?;
    harness.set(HEALTHY);
    // Moves the watermark past the event without applying it.
    harness
        .apply("other", &update("returns", "unrelated"))
        .await?;
    let before = harness.version().await?;

    let receipt = harness.apply("passed", &request).await?;
    assert_ne!(receipt.tx_id, open.tx_id);
    assert_ne!(receipt.event_id, recorded_event(&open));
    assert_eq!(harness.version().await?, before + 1);
    let first = load_catalog_tx_record(harness.backend.clone(), &open.tx_id).await?;
    assert_eq!(first.status, ControlPlaneTxStatus::Aborted);
    assert!(!first.repair_pending);

    // The aborted event can never come back.
    harness.apply("last", &update("orders", "last")).await?;
    let settled = harness.version().await?;
    harness.repair_pass().await?;
    assert_eq!(harness.version().await?, settled);
    assert!(
        harness
            .tables()
            .await?
            .contains(&("orders".to_string(), Some("last".to_string())))
    );
    Ok(())
}

#[tokio::test]
async fn a_pending_event_never_overwrites_a_change_it_did_not_see() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    harness.set(DOWN);
    let request = update("orders", "first");
    assert!(
        harness
            .apply_error("ahead", &request)
            .await?
            .is_server_error()
    );
    // Give the event an ID from a host whose clock runs ahead, so the next
    // writer's event sorts before it.
    let storage = scoped_storage(harness.backend.clone());
    let mut open = harness.record("ahead").await?;
    let ahead = ulid::Ulid::from_parts(ulid::Ulid::new().timestamp_ms() + 3_600_000, 1).to_string();
    let append = open.durable_append.as_mut().context("recorded append")?;
    let event = storage.get_raw(&append.event_paths[0]).await?;
    append.event_paths[0] = CatalogPaths::ledger_event(CatalogDomain::Catalog, &ahead);
    storage
        .put_raw(&append.event_paths[0], event, WritePrecondition::None)
        .await?;
    harness.replace_record(&open).await?;
    harness.set(HEALTHY);
    harness.apply("newer", &update("orders", "newer")).await?;
    let before = harness.version().await?;

    let status = harness.apply_error("ahead", &request).await?;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(harness.version().await?, before);
    assert_open(&harness.record("ahead").await?);
    assert!(
        harness
            .tables()
            .await?
            .contains(&("orders".to_string(), Some("newer".to_string())))
    );
    Ok(())
}

#[tokio::test]
async fn a_failed_append_is_finished_by_the_retry() -> Result<()> {
    for fault in [PutFaultBackend::REJECT, PutFaultBackend::LOSE_REPLY] {
        let backend = Arc::new(PutFaultBackend::new("/ledger/catalog/"));
        let harness = Harness::with_backend(backend.clone(), 300).await?;
        harness.seed().await?;
        let before = harness.version().await?;
        backend.fault.store(fault, Ordering::SeqCst);
        let request = update("orders", "first");
        assert!(
            harness
                .apply_error("append", &request)
                .await?
                .is_server_error()
        );
        let open = harness.record("append").await?;
        assert_open(&open);
        backend.fault.store(0, Ordering::SeqCst);

        let receipt = harness.apply("append", &request).await?;
        assert_eq!(receipt.tx_id, open.tx_id);
        assert_eq!(receipt.event_id, recorded_event(&open));
        assert_eq!(harness.version().await?, before + 1);
    }
    Ok(())
}

#[tokio::test]
async fn retry_publishes_a_pending_owned_create() -> Result<()> {
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };

    let harness = Harness::new().await?;
    harness.seed().await?;
    let storage = scoped_storage(harness.backend.clone());
    support::catalog_grants::seed_metastore_admin(&storage, "alice").await?;
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )?;
    publish_format_marker(&storage, &marker).await?;
    for (key, request) in every_operation() {
        let call = |request_id: &str| -> Result<_> {
            let mut call = support::protobuf_request(APPLY, &request, key, request_id)?;
            call.headers_mut().insert("X-User-Id", "alice".parse()?);
            Ok(harness.router.clone().oneshot(call))
        };
        let before = harness.version().await?;
        harness.set(DOWN);
        let first = call("req-owned-1")?.await.expect("infallible").status();
        assert!(first.is_server_error(), "{key}: {first}");
        let open = harness.record(key).await?;
        assert_open(&open);
        harness.set(HEALTHY);
        let second = call("req-owned-2")?.await.expect("infallible").status();
        assert_eq!(second, StatusCode::OK, "{key}");
        assert_eq!(harness.version().await?, before + 1, "{key}");
        let settled = harness.record(key).await?;
        assert_eq!(settled.tx_id, open.tx_id, "{key}");
    }
    Ok(())
}

#[tokio::test]
async fn retry_settles_an_attempt_that_stopped_after_publishing() -> Result<()> {
    let harness = Harness::with_backend(Arc::new(MemoryBackend::new()), 0).await?;
    harness.seed().await?;
    let before = harness.version().await?;
    harness.set(HANG);
    let request = update("orders", "first");
    let call = support::protobuf_request(APPLY, &request, "stopped", "req-stopped")?;
    let attempt = tokio::spawn(harness.router.clone().oneshot(call));
    while harness.version().await? == before {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    attempt.abort();
    let _ = attempt.await;
    let open = harness.record("stopped").await?;
    assert_eq!(open.status, ControlPlaneTxStatus::Prepared);
    assert!(!open.repair_pending);

    let receipt = harness.apply("stopped", &request).await?;
    assert_eq!(receipt.tx_id, open.tx_id);
    assert_eq!(receipt.event_id, recorded_event(&open));
    assert_eq!(harness.version().await?, before + 1);
    Ok(())
}

#[tokio::test]
async fn a_replaced_attempt_cannot_append() -> Result<()> {
    let harness = Harness::with_backend(Arc::new(MemoryBackend::new()), 0).await?;
    harness.seed().await?;
    let before = harness.version().await?;
    let storage = scoped_storage(harness.backend.clone());
    let lock = DistributedLock::new(
        storage.backend().clone(),
        storage.lock(CatalogDomain::Catalog),
    );
    let guard = lock.acquire(Duration::from_secs(30), 5).await?;

    let request = update("orders", "first");
    let send = |request_id: &str| -> Result<_> {
        let call = support::protobuf_request(APPLY, &request, "replaced", request_id)?;
        Ok(tokio::spawn(harness.router.clone().oneshot(call)))
    };
    let first = send("req-first")?;
    let first_tx = loop {
        if let Ok(record) = harness.record("replaced").await {
            break record.tx_id;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let second = send("req-second")?;
    loop {
        if matches!(harness.record("replaced").await, Ok(record) if record.tx_id != first_tx) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    guard.release().await?;

    let first = first.await?.expect("infallible").status();
    let second = second.await?.expect("infallible").status();
    assert!(!first.is_success(), "{first}");
    assert_eq!(second, StatusCode::OK);
    assert_eq!(harness.version().await?, before + 1);
    let fenced = load_catalog_tx_record(harness.backend.clone(), &first_tx).await?;
    assert_eq!(fenced.status, ControlPlaneTxStatus::Aborted);
    assert!(fenced.durable_append.is_none());
    Ok(())
}

#[tokio::test]
async fn a_rejected_change_is_still_aborted() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    let status = harness
        .apply_error("missing", &update("absent", "first"))
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let record = harness.record("missing").await?;
    assert_eq!(record.status, ControlPlaneTxStatus::Aborted);
    assert!(record.durable_append.is_none());
    Ok(())
}

#[tokio::test]
async fn root_retry_reuses_the_original_catalog_commit() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    transaction_runs::seed_runs(&scoped_storage(harness.backend.clone()), &["run-root"]).await?;
    let before = harness.version().await?;
    let path = "/api/v1/transactions/commitRootTransaction";
    let request = root_request("root-lost", "req-root", "ops", "run-root");
    harness.set(LOSE_REPLY);
    let (status, _) = post_error_json(
        harness.router.clone(),
        path,
        &request,
        "root-lost",
        "req-root-1",
    )
    .await?;
    assert!(status.is_server_error());

    harness.set(HEALTHY);
    let (_, response): (_, CommitRootTransactionResponse) = post_protobuf(
        harness.router.clone(),
        path,
        &request,
        "root-lost",
        "req-root-2",
    )
    .await?;
    assert!(response.receipt.is_some());
    assert_eq!(harness.version().await?, before + 1);
    let child = harness.record("root:root-lost:catalog").await?;
    assert_eq!(child.status, ControlPlaneTxStatus::Visible);
    assert_eq!(
        child.result.context("receipt")?.snapshot_version,
        before + 1
    );
    Ok(())
}

#[tokio::test]
async fn retry_settles_when_the_compactor_clock_runs_behind() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    harness.set(LOSE_REPLY);
    let request = update("orders", "first");
    assert!(
        harness
            .apply_error("skewed", &request)
            .await?
            .is_server_error()
    );
    let mut open = harness.record("skewed").await?;
    open.prepared_at += chrono::Duration::hours(1);
    harness.replace_record(&open).await?;

    let receipt = harness.apply("skewed", &request).await?;
    assert_eq!(receipt.tx_id, open.tx_id);
    assert_eq!(harness.apply("skewed", &request).await?, receipt);
    let settled = harness.record("skewed").await?;
    assert_eq!(settled.visible_at, Some(open.prepared_at));
    Ok(())
}

#[tokio::test]
async fn retry_publishes_over_a_table_written_by_a_faster_clock() -> Result<()> {
    let harness = Harness::new().await?;
    harness.seed().await?;
    // Publish a table row whose timestamp is an hour ahead.
    harness.set(DOWN);
    assert!(
        harness
            .apply_error("fast", &update("orders", "fast"))
            .await?
            .is_server_error()
    );
    let fast = harness.record("fast").await?;
    let path = &fast.durable_append.context("recorded append")?.event_paths[0];
    let storage = scoped_storage(harness.backend.clone());
    let mut event: serde_json::Value = serde_json::from_slice(&storage.get_raw(path).await?)?;
    let updated_at = &mut event["payload"]["table"]["updated_at"];
    *updated_at = (updated_at.as_i64().context("updated_at")? + 3_600_000).into();
    harness.put(path, serde_json::to_vec(&event)?).await?;
    harness.repair_pass().await?;

    for (key, request) in [
        ("slow-update", update("orders", "slow")),
        (
            "slow-rename",
            catalog_rename_table_request("", "", "default", "sales", "orders", "renamed"),
        ),
    ] {
        harness.set(DOWN);
        assert!(harness.apply_error(key, &request).await?.is_server_error());
        let open = harness.record(key).await?;
        harness.set(HEALTHY);
        assert_eq!(harness.apply(key, &request).await?.tx_id, open.tx_id);
    }
    Ok(())
}

#[tokio::test]
async fn an_event_that_lost_its_path_is_not_mistaken_for_another_writers() -> Result<()> {
    for published in [false, true] {
        let harness = Harness::new().await?;
        harness.seed().await?;
        harness.set(DOWN);
        let request = update("orders", "first");
        assert!(
            harness
                .apply_error("lost", &request)
                .await?
                .is_server_error()
        );
        // Another writer's event holds the recorded path.
        let open = harness.record("lost").await?;
        let append = open.durable_append.as_ref().context("recorded append")?;
        let mut event: serde_json::Value =
            serde_json::from_str(append.event_json.as_deref().context("event")?)?;
        event["source"] = "another-writer".into();
        harness
            .put(&append.event_paths[0], serde_json::to_vec(&event)?)
            .await?;
        if published {
            harness.repair_pass().await?;
        }
        harness.set(HEALTHY);

        let receipt = harness.apply("lost", &request).await?;
        assert_ne!(receipt.tx_id, open.tx_id);
        assert_ne!(receipt.event_id, recorded_event(&open));
        let first = load_catalog_tx_record(harness.backend.clone(), &open.tx_id).await?;
        assert_eq!(first.status, ControlPlaneTxStatus::Aborted);
    }
    Ok(())
}

#[tokio::test]
async fn an_attempt_replaced_before_storing_its_record_cannot_store_it() -> Result<()> {
    let backend = Arc::new(PutFaultBackend::new("/transactions/catalog/"));
    let harness = Harness::with_backend(backend.clone(), 0).await?;
    harness.seed().await?;
    backend
        .fault
        .store(PutFaultBackend::REJECT, Ordering::SeqCst);
    let request = update("orders", "first");
    assert!(
        harness
            .apply_error("early", &request)
            .await?
            .is_server_error()
    );
    backend.fault.store(0, Ordering::SeqCst);
    let marker = load_idempotency_record(
        harness.backend.clone(),
        ControlPlaneTxDomain::Catalog,
        "early",
    )
    .await?;

    let receipt = harness.apply("early", &request).await?;
    assert_ne!(receipt.tx_id, marker.tx_id);
    // The replaced attempt stores its record create-only, so this blocks it.
    let fenced = load_catalog_tx_record(harness.backend.clone(), &marker.tx_id).await?;
    assert_eq!(fenced.status, ControlPlaneTxStatus::Aborted);
    Ok(())
}

#[tokio::test]
async fn a_retry_does_not_abort_an_event_it_did_not_judge() -> Result<()> {
    let backend = Arc::new(PutFaultBackend::new("/ledger/catalog/"));
    let harness = Harness::with_backend(backend.clone(), 300).await?;
    harness.seed().await?;
    harness.set(DOWN);
    let request = update("orders", "first");
    assert!(
        harness
            .apply_error("slow", &request)
            .await?
            .is_server_error()
    );
    let mut open = harness.record("slow").await?;
    let append = open.durable_append.clone().context("recorded append")?;
    let [path] = append.event_paths.as_slice() else {
        panic!("one recorded event expected");
    };
    let event = append.event_json.clone().context("event")?;
    // The recorded path belongs to another writer's event, so the slow first
    // attempt moves on to its next event ID while the retry looks at this one.
    let mut other: serde_json::Value = serde_json::from_str(&event)?;
    other["source"] = "another-writer".into();
    harness.put(path, serde_json::to_vec(&other)?).await?;
    let next = format!("ledger/catalog/{}.json", ulid::Ulid::new());
    assert_ne!(&next, path);
    let moved = open.durable_append.as_mut().context("recorded append")?;
    moved.event_paths = vec![next.clone()];
    moved.event_json = Some(event);
    backend.race(
        path,
        vec![(
            ControlPlaneTxPaths::record(ControlPlaneTxDomain::Catalog, &open.tx_id),
            serde_json::to_vec(&open)?,
        )],
    );
    harness.set(HEALTHY);

    // The retry must not decide the new event from what it saw of the old one.
    assert!(
        harness
            .apply_error("slow", &request)
            .await?
            .is_client_error()
    );
    assert_eq!(harness.record("slow").await?, open);
    Ok(())
}

#[tokio::test]
async fn the_second_of_two_finishers_adopts_the_first_receipt() -> Result<()> {
    let backend = Arc::new(PutFaultBackend::new("/ledger/catalog/"));
    let harness = Harness::with_backend(backend.clone(), 300).await?;
    harness.seed().await?;
    harness.set(LOSE_REPLY);
    let request = update("orders", "first");
    assert!(
        harness
            .apply_error("twice", &request)
            .await?
            .is_server_error()
    );
    let open = harness.record("twice").await?;
    let event_path = open
        .durable_append
        .as_ref()
        .and_then(|append| append.event_paths.first())
        .context("recorded append")?
        .clone();

    // What another finisher of the same commit stores in the marker.
    let mut winner = open.clone();
    winner.status = ControlPlaneTxStatus::Visible;
    winner.repair_pending = false;
    winner.durable_append = None;
    winner.visible_at = Some(open.prepared_at + chrono::Duration::seconds(5));
    winner.result = Some(arco_core::control_plane_transactions::CatalogTxReceipt {
        tx_id: open.tx_id.clone(),
        event_id: recorded_event(&open),
        commit_id: "commit".to_string(),
        manifest_id: "manifest".to_string(),
        snapshot_version: harness.version().await?,
        pointer_version: "first-finisher".to_string(),
        read_token: "catalog:manifest".to_string(),
        visible_at: open.prepared_at + chrono::Duration::seconds(5),
    });
    let mut marker = load_idempotency_record(
        harness.backend.clone(),
        ControlPlaneTxDomain::Catalog,
        "twice",
    )
    .await?;
    marker.visible_at = winner.visible_at;
    marker.tx_record = Some(serde_json::to_value(&winner)?);
    backend.race(
        &event_path,
        vec![(
            ControlPlaneTxPaths::idempotency(ControlPlaneTxDomain::Catalog, "twice"),
            serde_json::to_vec(&marker)?,
        )],
    );

    let receipt = harness.apply("twice", &request).await?;
    assert_eq!(receipt.pointer_version, "first-finisher");
    assert_eq!(harness.record("twice").await?, winner);
    assert_eq!(harness.apply("twice", &request).await?, receipt);
    Ok(())
}
