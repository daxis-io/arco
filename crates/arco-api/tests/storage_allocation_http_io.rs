//! Storage enrollment and backend-call attribution through the native namespace API.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use arco_api::config::Config;
use arco_api::server::Server;
use arco_catalog::metastore::events::LifecycleState;
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::reader::CatalogReader;
use arco_catalog::storage_allocation::{
    ALLOCATION_RECORD, CatalogAllocation, CatalogStorageProvisioner, IDENTITY_CLAIM,
    MAX_RECORD_BYTES,
};
use arco_catalog::{CatalogWriter, RegisterTableRequest, Tier1Compactor, WriteOptions};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, Error, Result, ScopedStorage};
use arco_indexed_state::{Allocation, Authority, FIRST_INCARNATION};
use async_trait::async_trait;
use axum::http::{Method, StatusCode};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower::ServiceExt;

#[allow(dead_code)]
#[path = "support/catalog_inventory.rs"]
mod support;

type Calls = BTreeMap<(String, String), usize>;

/// The indexed HEAD of the metastore whose permission ledger the enrolled workspace has.
const INDEXED_HEAD: &str = "tenant=test-tenant/metastore=test-workspace/indexed/head";

#[derive(Default)]
struct ObservedBackend {
    inner: tokio::sync::Mutex<MemoryBackend>,
    calls: Mutex<Calls>,
    audit_records_written: AtomicUsize,
    audit_written: tokio::sync::Notify,
    /// The answer to a metadata request for [`INDEXED_HEAD`] in place of the real one.
    indexed_head_error: Mutex<Option<&'static str>>,
}

impl ObservedBackend {
    fn record(&self, operation: &str, path: &str) {
        let relative = path
            .strip_prefix("tenant=test-tenant/workspace=test-workspace/")
            .or_else(|| path.strip_prefix("tenant=test-tenant/"))
            .unwrap();
        // Keep fixed manifest paths distinct; generated object names vary between arms.
        let category = if relative.starts_with("manifests/") || relative.starts_with("admin/") {
            relative
        } else {
            relative.split('/').next().unwrap()
        };
        *self
            .calls
            .lock()
            .unwrap()
            .entry((operation.into(), category.into()))
            .or_default() += 1;
    }

    fn take_calls(&self) -> Calls {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    /// Every object and its version, without the audit records of requests.
    async fn unaudited_objects(&self) -> BTreeMap<String, String> {
        let objects = self.inner.lock().await.list("").await.unwrap();
        objects
            .into_iter()
            .map(|meta| (meta.path, meta.version))
            .filter(|(path, _)| !path.contains("/decision-audit/"))
            .collect()
    }
}
#[async_trait]
impl StorageBackend for ObservedBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.record("get", path);
        self.inner.lock().await.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        self.record("snapshot", path);
        let inner = self.inner.lock().await;
        let bytes = inner.get(path).await?;
        if bytes.len() > max_bytes {
            return Err(Error::storage("object exceeds bounded read limit"));
        }
        let meta = inner
            .head(path)
            .await?
            .ok_or_else(|| Error::NotFound(path.into()))?;
        drop(inner);
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.record("range", path);
        self.inner.lock().await.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.record("put", path);
        let audit_records = if path.contains("/decision-audit/v1/records/") {
            serde_json::from_slice::<Vec<serde::de::IgnoredAny>>(&bytes)
                .unwrap()
                .len()
        } else {
            0
        };
        let result = self.inner.lock().await.put(path, bytes, condition).await;
        if audit_records > 0 && matches!(&result, Ok(WriteResult::Success { .. })) {
            self.audit_records_written
                .fetch_add(audit_records, Ordering::Relaxed);
            self.audit_written.notify_one();
        }
        result
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.record("delete", path);
        self.inner.lock().await.delete(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.record("list", prefix);
        self.inner.lock().await.list(prefix).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.record("head", path);
        if path == INDEXED_HEAD
            && let Some(message) = *self.indexed_head_error.lock().unwrap()
        {
            return Err(Error::storage(message));
        }
        self.inner.lock().await.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.record("signed_url", path);
        self.inner.lock().await.signed_url(path, expiry).await
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn namespace_http_trace_separates_enrollment_from_catalog_work() -> anyhow::Result<()> {
    let mut baseline = BTreeMap::new();
    for guarded in [false, true] {
        let registry = Arc::new(ObservedBackend::default());
        let data = Arc::new(ObservedBackend::default());
        let owner = CatalogStorageProvisioner::new(
            registry.clone(),
            data.clone(),
            CatalogAllocation {
                tenant: "test-tenant".into(),
                workspace: "test-workspace".into(),
                storage_bucket: "s3://catalog".into(),
                operation_id: uuid::Uuid::new_v4(),
                adopt_existing: false,
            },
        )?;
        owner.provision().await?;
        arco_test_utils::seed_metastore_admin(
            &ScopedStorage::new(data.clone(), "test-tenant", "test-workspace")?,
            support::ADMIN_PRINCIPAL,
        )
        .await;
        let backend: Arc<dyn StorageBackend> = if guarded {
            owner.open().await?
        } else {
            data.clone()
        };
        let router = arco_api::server::ServerBuilder::new()
            .debug(true)
            .storage_backend(backend)
            .build()
            .test_router();
        let mut created = Vec::new();
        let mut expected_audit_records = 0;
        for (phase, method, name) in [
            ("seed", Method::POST, Some("seed")),
            ("create", Method::POST, Some("first")),
            ("list", Method::GET, None),
            ("successor", Method::POST, Some("second")),
            ("list_again", Method::GET, None),
        ] {
            data.take_calls();
            registry.take_calls();
            let request = support::helpers::make_request(
                method,
                "/api/v1/namespaces",
                name.map(|name| serde_json::json!({"name": name})),
            )?;
            let response = router.clone().oneshot(request).await?;
            assert_eq!(
                response.status(),
                if name.is_some() {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                }
            );
            let bytes = axum::body::to_bytes(response.into_body(), 65_536).await?;
            let body: serde_json::Value = serde_json::from_slice(&bytes)?;
            if let Some(name) = name {
                assert_eq!(body["name"], name);
                created.push(body);
                // The seed creates both the default catalog and schema. Their audit
                // records may share a PUT or arrive in separate batches.
                expected_audit_records += if phase == "seed" { 2 } else { 1 };
                tokio::time::timeout(Duration::from_secs(5), async {
                    while data.audit_records_written.load(Ordering::Relaxed)
                        < expected_audit_records
                    {
                        data.audit_written.notified().await;
                    }
                })
                .await?;
            } else {
                let mut actual = body["namespaces"].as_array().unwrap().clone();
                let mut expected = created.clone();
                actual.sort_by_key(|v| v["name"].as_str().unwrap().to_owned());
                expected.sort_by_key(|v| v["name"].as_str().unwrap().to_owned());
                assert_eq!(
                    actual, expected,
                    "listing must preserve acknowledged identities"
                );
            }
            if phase == "seed" {
                continue;
            }
            let mut calls = data.take_calls();
            assert_eq!(
                calls.get(&("put".into(), "decision-audit".into())).copied(),
                name.map(|_| 1),
                "audit PUTs for {phase}"
            );
            let registry_calls = registry.take_calls();
            let guards: usize = registry_calls.values().sum();
            let total = guards + calls.values().sum::<usize>();
            if guarded {
                assert!(guards > 0);
                assert_eq!(
                    registry_calls,
                    BTreeMap::from([(
                        (
                            "snapshot".into(),
                            "admin/catalog-storage-allocation.json".into()
                        ),
                        guards
                    )])
                );
                for (operation, path) in [
                    ("snapshot", "manifests/storage-identity.json"),
                    ("range", "manifests/bootstrap.json"),
                    ("head", "manifests/root.manifest.json"),
                ] {
                    let key = (operation.into(), path.into());
                    let count = calls.get_mut(&key).unwrap();
                    *count = count.checked_sub(guards).unwrap();
                    if *count == 0 {
                        calls.remove(&key);
                    }
                }
                assert_eq!(guards, calls.values().sum::<usize>());
                assert_eq!(total, 5 * guards);
                assert_eq!(Some(&calls), baseline.get(phase));
            } else {
                assert_eq!(guards, 0);
                baseline.insert(phase, calls.clone());
            }
            println!(
                "enrollment_http_trace guarded={guarded} phase={phase} backend_calls={total} guards={guards} delegated={calls:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn restore_advance_cli_requires_configuration_and_explicit_predecessor() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let config = directory.path().join("missing.json");
    let operation = uuid::Uuid::new_v4().to_string();
    for (args, error) in [
        (vec!["--operation-id", &operation], "usage:"),
        (
            vec!["--operation-id", &operation, "--from-generation", "0"],
            "open catalog allocation configuration",
        ),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_arco-api"))
            .arg("advance-catalog-authorization")
            .arg(&config)
            .args(args)
            .output()?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8(output.stderr)?.contains(error));
    }
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn enrolled_restore_advance_fences_open_backends_and_reopens_the_older_cut()
-> anyhow::Result<()> {
    let registry = Arc::new(MemoryBackend::new());
    let live = Arc::new(MemoryBackend::new());
    let restored = Arc::new(MemoryBackend::new());
    let allocation = CatalogAllocation {
        tenant: "test-tenant".into(),
        workspace: "test-workspace".into(),
        storage_bucket: "s3://catalog".into(),
        operation_id: uuid::Uuid::new_v4(),
        adopt_existing: false,
    };
    let owner = CatalogStorageProvisioner::new(registry.clone(), live.clone(), allocation.clone())?;
    owner.provision().await?;

    let scope = |backend: Arc<dyn StorageBackend>| {
        ScopedStorage::new(backend, &allocation.tenant, &allocation.workspace)
    };
    let prefix = scope(live.clone())?.scope().prefix();
    arco_test_utils::seed_metastore_admin(&scope(live.clone())?, support::ADMIN_PRINCIPAL).await;
    let claim_key = format!("{prefix}/{IDENTITY_CLAIM}");
    let registry_key = format!("{prefix}/{ALLOCATION_RECORD}");
    let (ready, ready_meta) = registry
        .get_bounded_with_meta(&registry_key, MAX_RECORD_BYTES)
        .await?;
    let claim = live.get(&claim_key).await?;
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.storage.bucket = Some(allocation.storage_bucket.clone());

    let checked_live = owner.open().await?;
    let live_reader = CatalogReader::new(scope(checked_live.clone())?);
    let live_router = Server::with_storage_backend(config.clone(), checked_live).test_router();
    let original = namespace_request(&live_router, Some("original")).await?;
    let before = namespace_request(&live_router, None).await?;
    assert_eq!(before, serde_json::json!({ "namespaces": [original] }));
    let old_cut = live_reader.get_catalog_snapshot_descriptor().await?;

    // Copy the data backend at the acknowledged cut, including its original claim.
    // Provider version tokens are deliberately outside this logical copy.
    for object in live.list("").await? {
        let bytes = live.get(&object.path).await?;
        assert!(matches!(
            restored
                .put(&object.path, bytes.clone(), WritePrecondition::DoesNotExist)
                .await?,
            WriteResult::Success { .. }
        ));
        assert_eq!(restored.get(&object.path).await?, bytes);
    }
    assert_eq!(restored.get(&claim_key).await?, claim);

    let successor = namespace_request(&live_router, Some("successor")).await?;
    let advanced = namespace_request(&live_router, None).await?;
    assert_eq!(
        advanced,
        serde_json::json!({ "namespaces": [original, successor] })
    );
    let live_cut = live_reader.get_catalog_snapshot_descriptor().await?;
    assert_ne!(live_cut.manifest_id, old_cut.manifest_id);

    let restore_owner =
        || CatalogStorageProvisioner::new(registry.clone(), restored.clone(), allocation.clone());
    let checked_restore = restore_owner()?.open().await?;
    let restored_reader = CatalogReader::new(scope(checked_restore.clone())?);
    let restored_router =
        Server::with_storage_backend(config.clone(), checked_restore.clone()).test_router();
    assert_eq!(namespace_request(&restored_router, None).await?, before);
    let restored_cut = restored_reader.get_catalog_snapshot_descriptor().await?;
    assert_eq!(restored_cut.manifest_id, old_cut.manifest_id);
    assert_eq!(restored_cut.snapshot_version, old_cut.snapshot_version);
    assert_ne!(restored_cut.manifest_id, live_cut.manifest_id);

    // Opening a manual rollback with the original claim still works before the
    // offline advance. After it, both pre-advance backends refuse new checked operations.
    let restore_operation = uuid::Uuid::new_v4();
    assert_eq!(
        restore_owner()?
            .advance_authorization(restore_operation, 0)
            .await?,
        1
    );
    assert!(live_reader.get_catalog_snapshot_descriptor().await.is_err());
    assert!(
        restored_reader
            .get_catalog_snapshot_descriptor()
            .await
            .is_err()
    );
    let denied = restored_router
        .oneshot(support::helpers::make_anonymous_request(
            Method::GET,
            "/api/v1/namespaces",
            None,
        )?)
        .await?;
    assert!(denied.status().is_server_error());
    let checked_reopen = restore_owner()?.open().await?;
    let reopened_reader = CatalogReader::new(scope(checked_reopen.clone())?);
    let reopened_router = Server::with_storage_backend(config, checked_reopen).test_router();
    assert_eq!(namespace_request(&reopened_router, None).await?, before);
    assert_eq!(
        reopened_reader
            .get_catalog_snapshot_descriptor()
            .await?
            .manifest_id,
        old_cut.manifest_id
    );
    assert_eq!(restored.get(&claim_key).await?, claim);
    let (stamped, stamped_meta) = registry
        .get_bounded_with_meta(&registry_key, MAX_RECORD_BYTES)
        .await?;
    assert_ne!(stamped, ready);
    assert_ne!(stamped_meta.version, ready_meta.version);
    let record: serde_json::Value = serde_json::from_slice(&stamped)?;
    assert_eq!(
        record.get("authorization"),
        Some(&serde_json::json!({
            "generation": 1,
            "restore_operation_id": restore_operation
        }))
    );

    let wrong_registry = Arc::new(MemoryBackend::new());
    let wrong_data = Arc::new(MemoryBackend::new());
    let wrong_owner = CatalogStorageProvisioner::new(
        wrong_registry,
        wrong_data.clone(),
        CatalogAllocation {
            operation_id: uuid::Uuid::new_v4(),
            ..allocation.clone()
        },
    )?;
    wrong_owner.provision().await?;
    assert!(matches!(
        restored
            .put(
                &claim_key,
                wrong_data.get(&claim_key).await?,
                WritePrecondition::None,
            )
            .await?,
        WriteResult::Success { .. }
    ));
    assert!(matches!(
        restore_owner()?.open().await,
        Err(Error::Storage { message, .. }) if message.contains("validate_ready_identity_claim")
    ));
    restored.delete(&claim_key).await?;
    assert!(matches!(
        restore_owner()?.open().await,
        Err(Error::Storage { message, .. }) if message.contains("read_ready_identity_claim")
    ));

    let (registry_after, meta_after) = registry
        .get_bounded_with_meta(&registry_key, MAX_RECORD_BYTES)
        .await?;
    assert_eq!(registry_after, stamped);
    assert_eq!(meta_after.version, stamped_meta.version);
    Ok(())
}

async fn namespace_request(
    router: &axum::Router,
    name: Option<&str>,
) -> anyhow::Result<serde_json::Value> {
    let (method, status) = if name.is_some() {
        (Method::POST, StatusCode::CREATED)
    } else {
        (Method::GET, StatusCode::OK)
    };
    let request = support::helpers::make_request(
        method,
        "/api/v1/namespaces",
        name.map(|name| serde_json::json!({ "name": name })),
    )?;
    let response = router.clone().oneshot(request).await?;
    let actual_status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 65_536).await?;
    let body: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(actual_status, status, "{body}");
    if let Some(name) = name {
        assert_eq!(
            body.get("name").and_then(serde_json::Value::as_str),
            Some(name)
        );
    }
    Ok(body)
}

/// An enrolled server with one table. `ADMIN_PRINCIPAL` may grant on it, `bob` exists.
struct EnrolledGrants {
    data: Arc<ObservedBackend>,
    router: axum::Router,
    path: String,
}

impl EnrolledGrants {
    async fn new() -> anyhow::Result<Self> {
        let data = Arc::new(ObservedBackend::default());
        let owner = CatalogStorageProvisioner::new(
            Arc::new(ObservedBackend::default()),
            data.clone(),
            CatalogAllocation {
                tenant: "test-tenant".into(),
                workspace: "test-workspace".into(),
                storage_bucket: "s3://catalog".into(),
                operation_id: uuid::Uuid::new_v4(),
                adopt_existing: false,
            },
        )?;
        owner.provision().await?;
        let raw = ScopedStorage::new(data.clone(), "test-tenant", "test-workspace")?;
        let writer = CatalogWriter::new(raw.clone())
            .with_sync_compactor(Arc::new(Tier1Compactor::new(raw.clone())));
        writer.initialize().await?;
        writer
            .create_namespace("analytics", None, WriteOptions::default())
            .await?;
        let request = RegisterTableRequest {
            namespace: "analytics".into(),
            name: "orders".into(),
            description: None,
            location: None,
            format: None,
            columns: Vec::new(),
        };
        let table = writer
            .register_table(request, WriteOptions::default())
            .await?
            .id;
        let admin = support::ADMIN_PRINCIPAL;
        arco_test_utils::seed_principal(&raw, admin).await;
        arco_test_utils::seed_principal(&raw, "bob").await;
        arco_test_utils::seed_securable_owner(&raw, &table, "TABLE", admin).await;
        arco_test_utils::seed_grant(&raw, &table, "TABLE", admin, "MANAGE").await;

        let mut config = Config {
            debug: true,
            ..Config::default()
        };
        config.storage.bucket = Some("s3://catalog".into());
        config.unity_catalog.enabled = true;
        let router = Server::with_storage_backend(config, owner.open().await?).test_router();
        Ok(Self {
            data,
            router,
            path: format!("/api/2.1/unity-catalog/extensions/table-select-grants/{table}/bob"),
        })
    }

    async fn send(&self, method: Method) -> anyhow::Result<(StatusCode, String)> {
        let request = support::helpers::make_request(method, &self.path, None)?;
        let response = self.router.clone().oneshot(request).await?;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 65_536).await?;
        Ok((status, String::from_utf8(bytes.to_vec())?))
    }

    /// The last ledger entry, and whether bob has an active SELECT grant.
    async fn ledger(&self) -> anyhow::Result<(u64, bool)> {
        let raw = ScopedStorage::new(self.data.clone(), "test-tenant", "test-workspace")?;
        let ledger = MetastoreLedger::new(raw)?;
        let latest = ledger.latest_watermark().await?.unwrap();
        let granted = ledger.replay().await?.grants.values().any(|grant| {
            grant.principal_id == "bob"
                && grant.privilege == "SELECT"
                && grant.lifecycle_state == LifecycleState::Active
        });
        Ok((latest.sequence, granted))
    }
}

/// Every change of the ledger asks for an indexed root, which is outside the
/// enrolled workspace root.
#[tokio::test]
async fn an_enrolled_server_grants_and_revokes() -> anyhow::Result<()> {
    let enrolled = EnrolledGrants::new().await?;
    let (first, granted) = enrolled.ledger().await?;
    assert!(!granted);
    for (method, sequence, granted) in [
        (Method::PUT, first + 1, true),
        (Method::DELETE, first + 2, false),
    ] {
        let (status, body) = enrolled.send(method.clone()).await?;
        assert_eq!(status, StatusCode::NO_CONTENT, "{method}: {body}");
        assert_eq!(enrolled.ledger().await?, (sequence, granted), "{method}");
    }
    Ok(())
}

#[tokio::test]
async fn an_enrolled_server_changes_no_grant_if_an_indexed_root_exists_or_may_exist()
-> anyhow::Result<()> {
    let enrolled = EnrolledGrants::new().await?;
    let (status, body) = enrolled.send(Method::PUT).await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let probe = ("head".to_string(), "metastore=test-workspace".to_string());

    // The answer is an error, so it is not known whether an indexed root exists.
    let before = enrolled.data.unaudited_objects().await;
    for error in ["permission denied", "connection reset"] {
        *enrolled.data.indexed_head_error.lock().unwrap() = Some(error);
        enrolled.data.take_calls();
        let (status, body) = enrolled.send(Method::DELETE).await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{error}: {body}");
        assert_eq!(enrolled.data.take_calls().get(&probe), Some(&1), "{error}");
        assert_eq!(enrolled.data.unaudited_objects().await, before, "{error}");
    }
    *enrolled.data.indexed_head_error.lock().unwrap() = None;

    let scope = ControlPlaneScope::workspace_alias("test-tenant", "test-workspace")?;
    let indexed = ScopedStorage::new_metastore_scoped(enrolled.data.clone(), &scope)?;
    Authority::new(
        indexed.clone(),
        Allocation::new(uuid::Uuid::new_v4(), FIRST_INCARNATION),
    )
    .initialize_empty()
    .await?;
    let before = enrolled.data.unaudited_objects().await;
    assert!(before.contains_key(INDEXED_HEAD));
    // The grant exists, so the PUT would have nothing to write.
    for method in [Method::DELETE, Method::PUT] {
        let (status, body) = enrolled.send(method.clone()).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{method}: {body}");
        assert!(body.contains("indexed root"), "{method}: {body}");
        assert_eq!(enrolled.data.unaudited_objects().await, before, "{method}");
    }

    indexed.delete(arco_indexed_state::HEAD).await?;
    let (status, body) = enrolled.send(Method::DELETE).await?;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert!(!enrolled.ledger().await?.1);
    Ok(())
}
