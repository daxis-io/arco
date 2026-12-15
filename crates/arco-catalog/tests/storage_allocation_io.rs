//! Enrollment request budget and fail-closed checks against a snapshot-capable backend.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use arco_catalog::storage_allocation::{CatalogAllocation, CatalogStorageProvisioner};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Error, Result};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Mutex;

const ROOT: &str = "tenant=acme/workspace=production/manifests/root.manifest.json";
const OUTPUT: &str = "tenant=acme/workspace=production/ledger/catalog/probe.json";

/// Serializes all access so bounded reads return bytes and metadata from one snapshot.
#[derive(Default)]
struct ObservedBackend {
    inner: Mutex<MemoryBackend>,
    reads: AtomicUsize,
    writes: AtomicUsize,
    unavailable: AtomicBool,
    unsupported: AtomicBool,
    calls: StdMutex<BTreeMap<(String, String), usize>>,
}

impl ObservedBackend {
    fn record(&self, operation: &str, path: &str) {
        let relative = path
            .strip_prefix("tenant=acme/workspace=production/")
            .unwrap();
        // Keep authority reads distinct; group generated object names by directory.
        let category = if matches!(
            relative,
            "manifests/storage-identity.json"
                | "manifests/bootstrap.json"
                | "manifests/root.manifest.json"
                | "admin/catalog-storage-allocation.json"
        ) {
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

    fn take_calls(&self) -> BTreeMap<(String, String), usize> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    fn read(&self, operation: &str, path: &str) -> Result<()> {
        self.record(operation, path);
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Error::storage("registry unavailable"));
        }
        Ok(())
    }
}

#[async_trait]
impl StorageBackend for ObservedBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.read("get", path)?;
        self.inner.lock().await.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        if self.unsupported.load(Ordering::SeqCst) {
            return Err(Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            });
        }
        self.read("snapshot", path)?;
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
        self.read("range", path)?;
        self.inner.lock().await.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.record("put", path);
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.lock().await.put(path, bytes, condition).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.record("delete", path);
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.lock().await.delete(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.read("list", prefix)?;
        self.inner.lock().await.list(prefix).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.read("head", path)?;
        self.inner.lock().await.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.lock().await.signed_url(path, expiry).await
    }
}

async fn enrolled(
    registry: Arc<ObservedBackend>,
    data: Arc<ObservedBackend>,
) -> Arc<dyn StorageBackend> {
    let allocation = CatalogAllocation {
        tenant: "acme".into(),
        workspace: "production".into(),
        storage_bucket: "s3://catalog".into(),
        operation_id: uuid::Uuid::new_v4(),
        adopt_existing: false,
    };
    let owner = CatalogStorageProvisioner::new(registry, data, allocation).unwrap();
    owner.provision().await.unwrap();
    owner.open().await.unwrap()
}

#[tokio::test]
async fn enrollment_reads_identity_records_once_per_operation() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry.clone(), data.clone()).await;
    for _ in 0..2 {
        registry.reads.store(0, Ordering::SeqCst);
        data.reads.store(0, Ordering::SeqCst);
        assert!(checked.head(ROOT).await.unwrap().is_some());
        assert_eq!(
            registry.reads.load(Ordering::SeqCst),
            1,
            "one fresh registry snapshot per operation"
        );
        assert_eq!(
            data.reads.load(Ordering::SeqCst),
            4,
            "claim, bootstrap, root, delegated HEAD"
        );
    }
}

#[tokio::test]
async fn registry_failure_does_not_fall_back_or_mutate_and_same_handle_recovers() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry.clone(), data.clone()).await;
    registry.unavailable.store(true, Ordering::SeqCst);
    registry.reads.store(0, Ordering::SeqCst);
    data.writes.store(0, Ordering::SeqCst);
    assert!(
        checked
            .put(OUTPUT, Bytes::new(), WritePrecondition::DoesNotExist)
            .await
            .is_err()
    );
    assert_eq!(registry.reads.load(Ordering::SeqCst), 1);
    assert_eq!(data.writes.load(Ordering::SeqCst), 0);
    registry.unavailable.store(false, Ordering::SeqCst);
    registry.reads.store(0, Ordering::SeqCst);
    assert!(matches!(
        checked
            .put(OUTPUT, Bytes::new(), WritePrecondition::DoesNotExist)
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
    assert_eq!(registry.reads.load(Ordering::SeqCst), 1);
    assert_eq!(data.writes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unsupported_snapshot_read_retains_legacy_backend_compatibility() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    registry.unsupported.store(true, Ordering::SeqCst);
    data.unsupported.store(true, Ordering::SeqCst);
    let checked = enrolled(registry.clone(), data).await;
    registry.reads.store(0, Ordering::SeqCst);
    assert!(checked.head(ROOT).await.unwrap().is_some());
    assert_eq!(registry.reads.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn missing_registry_is_authority_failure_not_missing_requested_object() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry.clone(), data).await;
    registry
        .delete("tenant=acme/workspace=production/admin/catalog-storage-allocation.json")
        .await
        .unwrap();
    assert!(
        matches!(checked.head(ROOT).await, Err(Error::Storage { .. })),
        "callers must not interpret missing allocation evidence as an absent catalog object"
    );
}

// The qualification command captures this deterministic operation breakdown.
#[allow(clippy::print_stdout)]
#[tokio::test]
async fn namespace_trace_separates_guard_reads_from_catalog_operations() {
    use arco_catalog::write_options::WriteOptions;
    use arco_catalog::{CatalogReader, CatalogWriter, Tier1Compactor};
    use arco_core::ScopedStorage;

    let mut baseline = Vec::new();
    for guarded in [false, true] {
        let registry = Arc::new(ObservedBackend::default());
        let data = Arc::new(ObservedBackend::default());
        let backend: Arc<dyn StorageBackend> = if guarded {
            enrolled(registry.clone(), data.clone()).await
        } else {
            data.clone()
        };
        let storage = ScopedStorage::new(backend, "acme", "production").unwrap();
        let writer = CatalogWriter::new(storage.clone())
            .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
        writer.initialize().await.unwrap();
        data.take_calls();
        registry.take_calls();
        for phase in ["create", "list"] {
            if phase == "create" {
                writer
                    .create_namespace("trace", None, WriteOptions::default())
                    .await
                    .unwrap();
            } else {
                let namespaces = CatalogReader::new(storage.clone())
                    .list_namespaces()
                    .await
                    .unwrap();
                assert_eq!(namespaces.len(), 1);
                assert_eq!(namespaces.first().unwrap().name, "trace");
            }
            let mut calls = data.take_calls();
            let registry_calls = registry.take_calls();
            let guards: usize = registry_calls.values().sum();
            let backend_calls = guards + calls.values().sum::<usize>();
            if guarded {
                assert_eq!(registry_calls.len(), 1);
                assert_eq!(
                    registry_calls.get(&(
                        "snapshot".into(),
                        "admin/catalog-storage-allocation.json".into()
                    )),
                    Some(&guards)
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
                let delegated: usize = calls.values().sum();
                assert_eq!(guards, delegated, "one fresh guard per delegated operation");
                assert_eq!(backend_calls, 5 * delegated);
                let (_, expected) = baseline.iter().find(|(name, _)| *name == phase).unwrap();
                assert_eq!(
                    &calls, expected,
                    "guard must not add delegated catalog work"
                );
            } else {
                assert_eq!(guards, 0);
                baseline.push((phase, calls.clone()));
            }
            println!(
                "enrollment_trace guarded={guarded} phase={phase} backend_calls={backend_calls} guards={guards} delegated={calls:?}"
            );
        }
    }
}
