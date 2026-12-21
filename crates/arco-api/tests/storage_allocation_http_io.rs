//! Backend-call attribution through the HTTP router, not provider request billing.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use arco_catalog::storage_allocation::{CatalogAllocation, CatalogStorageProvisioner};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Error, Result};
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

#[derive(Default)]
struct ObservedBackend {
    inner: tokio::sync::Mutex<MemoryBackend>,
    calls: Mutex<Calls>,
    audit_records_written: AtomicUsize,
    audit_written: tokio::sync::Notify,
}

impl ObservedBackend {
    fn record(&self, operation: &str, path: &str) {
        let relative = path
            .strip_prefix("tenant=test-tenant/workspace=test-workspace/")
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
            let request = support::helpers::make_anonymous_request(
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
