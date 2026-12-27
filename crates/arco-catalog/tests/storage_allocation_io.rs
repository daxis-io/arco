//! Enrollment request budget and fail-closed checks against a snapshot-capable backend.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::task::{Context, Waker};
use std::time::Duration;

use arco_catalog::storage_allocation::{CatalogAllocation, CatalogStorageProvisioner};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Error, Result};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{Barrier, Mutex, Semaphore};

#[path = "support/restore_advance.rs"]
mod restore_advance;

const ROOT: &str = "tenant=acme/workspace=production/manifests/root.manifest.json";
const OUTPUT: &str = "tenant=acme/workspace=production/ledger/catalog/probe.json";

const CLAIM: &str = "tenant=acme/workspace=production/manifests/storage-identity.json";
const BOOTSTRAP: &str = "tenant=acme/workspace=production/manifests/bootstrap.json";
const REGISTRY: &str = "tenant=acme/workspace=production/admin/catalog-storage-allocation.json";

struct ReadGate {
    release: Semaphore,
    started: AtomicUsize,
    waiting: AtomicUsize,
}

enum WriteFault {
    Drop,
    Conflict,
    Delay,
    ApplyThenReadUnavailable,
}

struct WaitingRead<'a>(&'a AtomicUsize);

impl Drop for WaitingRead<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl ReadGate {
    async fn wait(&self) {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let _waiting = WaitingRead(&self.waiting);
        self.release.acquire().await.unwrap().forget();
    }
}

/// The name under which the object-store adapter finds `path`.
fn stored(path: &str) -> String {
    object_store::path::Path::from(path).to_string()
}

/// Repeated, leading and trailing separators in the relative part of a path.
fn separator_variants(root: &str, relative: &str) -> [String; 3] {
    [
        format!("{root}/{}", relative.replacen('/', "//", 1)),
        format!("{root}//{relative}"),
        format!("{root}/{relative}/"),
    ]
}

/// Serializes all access so bounded reads return bytes and metadata from one snapshot.
#[derive(Default)]
struct ObservedBackend {
    inner: Mutex<MemoryBackend>,
    gates: StdMutex<BTreeMap<String, Arc<ReadGate>>>,
    reads: AtomicUsize,
    writes: AtomicUsize,
    unavailable: AtomicBool,
    unsupported: AtomicBool,
    calls: StdMutex<BTreeMap<(String, String), usize>>,
    lost_response_path: StdMutex<Option<String>>,
    /// Stored in place of an object just after the next snapshot of it was taken.
    replace_after_snapshot: StdMutex<Option<(String, Bytes)>>,
    restore_writes: StdMutex<VecDeque<WriteFault>>,
    restore_gate: StdMutex<Option<Arc<Barrier>>>,
    delayed_restore: StdMutex<Option<(Bytes, WritePrecondition)>>,
}

impl ObservedBackend {
    fn hold(&self, path: &str) -> Arc<ReadGate> {
        let gate = Arc::new(ReadGate {
            release: Semaphore::new(0),
            started: AtomicUsize::new(0),
            waiting: AtomicUsize::new(0),
        });
        self.gates.lock().unwrap().insert(path.into(), gate.clone());
        gate
    }

    fn record(&self, operation: &str, path: &str) {
        let relative = path.splitn(3, '/').nth(2).unwrap();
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

    async fn read(&self, operation: &str, path: &str) -> Result<()> {
        self.record(operation, path);
        self.reads.fetch_add(1, Ordering::SeqCst);
        let gate = self.gates.lock().unwrap().get(path).cloned();
        if let Some(gate) = gate {
            gate.wait().await;
        }
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Error::storage("registry unavailable"));
        }
        Ok(())
    }
}

#[async_trait]
impl StorageBackend for ObservedBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.read("get", path).await?;
        self.inner.lock().await.get(&stored(path)).await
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
        self.read("snapshot", path).await?;
        let inner = self.inner.lock().await;
        let bytes = inner.get(&stored(path)).await?;
        if bytes.len() > max_bytes {
            return Err(Error::storage("object exceeds bounded read limit"));
        }
        let meta = inner
            .head(&stored(path))
            .await?
            .ok_or_else(|| Error::NotFound(path.into()))?;
        let next = self
            .replace_after_snapshot
            .lock()
            .unwrap()
            .take_if(|next| next.0 == path);
        if let Some((_, next)) = next {
            inner
                .put(&stored(path), next, WritePrecondition::None)
                .await?;
        }
        drop(inner);
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.read("range", path).await?;
        self.inner
            .lock()
            .await
            .get_range(&stored(path), range)
            .await
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.record("put", path);
        self.writes.fetch_add(1, Ordering::SeqCst);
        if path == REGISTRY
            && let WritePrecondition::MatchesVersion(version) = &condition
        {
            let gate = self.restore_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.wait().await;
            }
            let fault = self.restore_writes.lock().unwrap().pop_front();
            match fault {
                Some(WriteFault::Drop) => {
                    return Err(Error::storage("timed out before apply"));
                }
                Some(WriteFault::Conflict) => {
                    return Ok(WriteResult::PreconditionFailed {
                        current_version: version.clone(),
                    });
                }
                Some(WriteFault::Delay) => {
                    *self.delayed_restore.lock().unwrap() = Some((bytes, condition));
                    return Err(Error::storage("timed out with write still in flight"));
                }
                Some(WriteFault::ApplyThenReadUnavailable) => {
                    let result = self
                        .inner
                        .lock()
                        .await
                        .put(&stored(path), bytes, condition)
                        .await?;
                    if matches!(result, WriteResult::Success { .. }) {
                        self.unavailable.store(true, Ordering::SeqCst);
                    }
                    return Ok(result);
                }
                None => {}
            }
        }
        let result = self
            .inner
            .lock()
            .await
            .put(&stored(path), bytes, condition)
            .await?;
        let lose = {
            let mut selected = self.lost_response_path.lock().unwrap();
            if selected.as_deref() == Some(path) {
                selected.take();
                true
            } else {
                false
            }
        };
        if lose {
            return Err(Error::storage(
                "lost PUT response after storage accepted it",
            ));
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.record("delete", path);
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.lock().await.delete(&stored(path)).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.read("list", prefix).await?;
        self.inner.lock().await.list(prefix).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.read("head", path).await?;
        self.inner.lock().await.head(&stored(path)).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner
            .lock()
            .await
            .signed_url(&stored(path), expiry)
            .await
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
async fn protected_records_have_no_second_name_in_an_object_store() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry, data.clone()).await;
    let root = "tenant=acme/workspace=production";
    for relative in [
        "manifests/storage-identity.json",
        "manifests/bootstrap.json",
    ] {
        for path in separator_variants(root, relative) {
            let before = data.head(&path).await.unwrap().unwrap().version;
            let write = checked.put(&path, Bytes::new(), WritePrecondition::None);
            assert!(write.await.is_err(), "{path}");
            assert!(checked.delete(&path).await.is_err(), "{path}");
            assert!(checked.get(&path).await.is_err(), "{path}");
            let after = data.head(&path).await.unwrap().unwrap().version;
            assert_eq!(after, before, "{path}");
        }
    }
}

/// The permission ledger must know whether its metastore has an indexed root. That
/// one key is outside the enrolled root, and only its metadata can be requested.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn only_the_metadata_of_the_paired_indexed_head_is_visible_outside_the_root() {
    const PAIRED: &str = "tenant=acme/metastore=production/indexed/head";
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry.clone(), data.clone()).await;
    let mut others = vec![
        "tenant=acme/metastore=other/indexed/head".to_string(),
        "tenant=other/metastore=production/indexed/head".to_string(),
        "tenant=acme/workspace=other/indexed/head".to_string(),
        "tenant=acme/metastore=production/".to_string(),
        "tenant=acme/metastore=production/indexed".to_string(),
        "tenant=acme/metastore=production/indexed/head.json".to_string(),
        "tenant=acme/metastore=production/indexed/packs/one".to_string(),
        "tenant=acme/metastore=production/manifests/storage-identity.json".to_string(),
        "tenant=acme/workspace=production/../metastore=production/indexed/head".to_string(),
    ];
    others.extend(separator_variants(
        "tenant=acme/metastore=production",
        "indexed/head",
    ));

    for stored in [false, true] {
        if stored {
            for path in others.iter().map(String::as_str).chain([PAIRED]) {
                data.put(path, Bytes::from_static(b"head"), WritePrecondition::None)
                    .await
                    .unwrap();
            }
        }
        registry.take_calls();
        data.take_calls();
        assert_eq!(checked.head(PAIRED).await.unwrap().is_some(), stored);
        assert_eq!(registry.take_calls().values().sum::<usize>(), 1);
        // Claim, bootstrap and root as for every operation, then the request itself.
        let calls = data.take_calls();
        assert_eq!(calls.values().sum::<usize>(), 4, "{calls:?}");
        assert_eq!(calls.get(&("head".into(), "indexed".into())), Some(&1));

        data.writes.store(0, Ordering::SeqCst);
        for path in &others {
            assert!(checked.head(path).await.is_err(), "{path}");
        }
        for path in others.iter().map(String::as_str).chain([PAIRED]) {
            assert!(checked.get(path).await.is_err(), "{path}");
            assert!(
                checked.get_bounded_with_meta(path, 64).await.is_err(),
                "{path}"
            );
            assert!(checked.get_range(path, 0..1).await.is_err(), "{path}");
            assert!(
                checked.get_range_with_ownership(path, 0..1).await.is_err(),
                "{path}"
            );
            for precondition in [WritePrecondition::None, WritePrecondition::DoesNotExist] {
                let put = checked.put(path, Bytes::new(), precondition);
                assert!(put.await.is_err(), "{path}");
            }
            assert!(checked.delete(path).await.is_err(), "{path}");
            assert!(checked.list(path).await.is_err(), "{path}");
            assert!(checked.list_page(path, None, 1).await.is_err(), "{path}");
            assert!(
                checked
                    .signed_url(path, Duration::from_secs(1))
                    .await
                    .is_err(),
                "{path}"
            );
        }
        let calls = data.take_calls();
        assert!(calls.is_empty(), "a refusal reached the data: {calls:?}");
        assert_eq!(data.writes.load(Ordering::SeqCst), 0);
    }

    // Without a valid allocation or root there is no answer, so it is never "absent".
    data.delete(PAIRED).await.unwrap();
    registry.unavailable.store(true, Ordering::SeqCst);
    data.take_calls();
    assert!(checked.head(PAIRED).await.is_err());
    assert!(data.take_calls().is_empty());
    registry.unavailable.store(false, Ordering::SeqCst);
    let claim = data.get(CLAIM).await.unwrap();
    data.delete(CLAIM).await.unwrap();
    data.take_calls();
    assert!(checked.head(PAIRED).await.is_err());
    assert_eq!(
        data.take_calls().get(&("head".into(), "indexed".into())),
        None
    );
    data.put(CLAIM, claim, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    assert!(checked.head(PAIRED).await.unwrap().is_none());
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

#[tokio::test]
async fn local_validation_reads_overlap_after_registry_and_gate_every_operation() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry.clone(), data.clone()).await;
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..2 {
        let authority = registry.hold(REGISTRY);
        let gates = [CLAIM, BOOTSTRAP, ROOT].map(|path| data.hold(path));
        data.reads.store(0, Ordering::SeqCst);
        data.writes.store(0, Ordering::SeqCst);
        let mut operation = Box::pin(checked.put(OUTPUT, Bytes::new(), WritePrecondition::None));
        assert!(operation.as_mut().poll(&mut context).is_pending());
        assert_eq!(authority.started.load(Ordering::SeqCst), 1);
        assert_eq!(
            data.reads.load(Ordering::SeqCst),
            0,
            "registry must finish first"
        );
        authority.release.add_permits(1);
        assert!(operation.as_mut().poll(&mut context).is_pending());
        for gate in &gates {
            assert_eq!(
                gate.started.load(Ordering::SeqCst),
                1,
                "all local checks must overlap"
            );
        }
        assert_eq!(data.writes.load(Ordering::SeqCst), 0);
        for gate in &gates[..2] {
            gate.release.add_permits(1);
            assert!(operation.as_mut().poll(&mut context).is_pending());
            assert_eq!(data.writes.load(Ordering::SeqCst), 0);
        }
        gates[2].release.add_permits(1);
        assert!(matches!(
            operation.await.unwrap(),
            WriteResult::Success { .. }
        ));
        assert_eq!(data.writes.load(Ordering::SeqCst), 1);
        assert_eq!(
            data.reads.load(Ordering::SeqCst),
            3,
            "fresh reads on every call"
        );
    }
}

#[tokio::test]
async fn cancelling_local_validation_drops_all_reads_without_delegating() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry, data.clone()).await;
    let gates = [CLAIM, BOOTSTRAP, ROOT].map(|path| data.hold(path));
    data.writes.store(0, Ordering::SeqCst);
    let mut operation = Box::pin(checked.put(OUTPUT, Bytes::new(), WritePrecondition::None));
    assert!(
        operation
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    for gate in &gates {
        assert_eq!(gate.waiting.load(Ordering::SeqCst), 1);
    }
    drop(operation);
    for gate in &gates {
        assert_eq!(gate.waiting.load(Ordering::SeqCst), 0, "no detached reads");
        gate.release.add_permits(1);
    }
    assert_eq!(data.writes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn local_validation_failures_refuse_read_and_write_and_same_handle_recovers() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry, data.clone()).await;
    for path in [CLAIM, BOOTSTRAP, ROOT] {
        let saved = data.get(path).await.unwrap();
        data.delete(path).await.unwrap();
        data.writes.store(0, Ordering::SeqCst);
        data.take_calls();
        assert!(checked.get(OUTPUT).await.is_err());
        assert!(
            checked
                .put(OUTPUT, Bytes::new(), WritePrecondition::None)
                .await
                .is_err()
        );
        assert_eq!(data.writes.load(Ordering::SeqCst), 0);
        assert!(
            !data
                .take_calls()
                .keys()
                .any(|(_, category)| category == "ledger")
        );
        data.put(path, saved, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        assert!(matches!(
            checked
                .put(OUTPUT, Bytes::new(), WritePrecondition::None)
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
    }
}

#[tokio::test]
async fn local_validation_retains_claim_error_precedence_and_waits_for_all_reads() {
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let checked = enrolled(registry, data.clone()).await;
    data.delete(CLAIM).await.unwrap();
    data.delete(BOOTSTRAP).await.unwrap();
    let root = data.hold(ROOT);
    data.reads.store(0, Ordering::SeqCst);
    data.writes.store(0, Ordering::SeqCst);
    let mut operation = Box::pin(checked.put(OUTPUT, Bytes::new(), WritePrecondition::None));
    assert!(
        operation
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(data.reads.load(Ordering::SeqCst), 3);
    assert_eq!(data.writes.load(Ordering::SeqCst), 0);
    root.release.add_permits(1);
    assert!(
        matches!(operation.await, Err(Error::Storage { .. })),
        "missing claim is an authority refusal, ahead of bootstrap NotFound"
    );
    assert_eq!(data.writes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn metastore_allocation_binds_root_and_retries_across_workspace_contexts() {
    use arco_core::{CatalogPaths, ControlPlaneScope, ScopedStorage};
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let operation = uuid::Uuid::new_v4();
    let scope = ControlPlaneScope::new("acme", "request-a", "catalog-one").unwrap();
    let owner = || {
        CatalogStorageProvisioner::new_metastore(
            registry.clone(),
            data.clone(),
            &scope,
            "s3://catalog",
            operation,
        )
        .unwrap()
    };
    owner().provision().await.unwrap();
    let scoped = ScopedStorage::new_metastore_scoped(registry.clone(), &scope).unwrap();
    let before = scoped
        .get_raw(arco_catalog::storage_allocation::ALLOCATION_RECORD)
        .await
        .unwrap();
    let record: serde_json::Value = serde_json::from_slice(&before).unwrap();
    assert_eq!(record["version"], 2);
    assert_eq!(record["allocation"]["metastore"], "catalog-one");
    assert!(record["allocation"].get("workspace").is_none());
    let context = ControlPlaneScope::new("acme", "request-b", "catalog-one").unwrap();
    let retry = CatalogStorageProvisioner::new_metastore(
        registry.clone(),
        data.clone(),
        &context,
        "s3://catalog",
        operation,
    )
    .unwrap();
    retry.provision().await.unwrap();
    let checked = retry.open().await.unwrap();
    assert_eq!(
        scoped
            .get_raw(arco_catalog::storage_allocation::ALLOCATION_RECORD)
            .await
            .unwrap(),
        before
    );
    let root = format!(
        "{}{}",
        scope.metastore_prefix(),
        CatalogPaths::ROOT_MANIFEST
    );
    assert!(checked.head(&root).await.unwrap().is_some());
    assert!(checked.head(ROOT).await.is_err());
    // Only a workspace root has a paired metastore outside itself.
    for metastore in ["request-a", "request-b", "other"] {
        let path = format!("tenant=acme/metastore={metastore}/indexed/head");
        assert!(checked.head(&path).await.is_err(), "{path}");
    }
    assert!(
        checked
            .head("tenant=acme/metastore=other/manifests/root.manifest.json")
            .await
            .is_err()
    );
    assert!(
        checked
            .head("tenant=other/metastore=catalog-one/manifests/root.manifest.json")
            .await
            .is_err()
    );
    assert!(
        CatalogStorageProvisioner::new_metastore(
            registry.clone(),
            data.clone(),
            &scope,
            "s3://other",
            operation
        )
        .unwrap()
        .provision()
        .await
        .is_err()
    );
    assert!(
        CatalogStorageProvisioner::new_metastore(
            registry.clone(),
            data.clone(),
            &scope,
            "s3://catalog",
            uuid::Uuid::new_v4()
        )
        .unwrap()
        .provision()
        .await
        .is_err()
    );
    let claim = format!(
        "{}{}",
        scope.metastore_prefix(),
        arco_catalog::storage_allocation::IDENTITY_CLAIM
    );
    assert!(checked.delete(&claim).await.is_err());
    registry.unavailable.store(true, Ordering::SeqCst);
    assert!(checked.head(&root).await.is_err());
}

#[tokio::test]
async fn metastore_allocation_rejects_existing_state_and_does_not_recreate_ready_data() {
    use arco_core::{CatalogPaths, ControlPlaneScope, ScopedStorage};
    let registry = Arc::new(MemoryBackend::new());
    let data = Arc::new(MemoryBackend::new());
    let scope = ControlPlaneScope::new("acme", "request", "catalog-one").unwrap();
    let scoped = ScopedStorage::new_metastore_scoped(data.clone(), &scope).unwrap();
    arco_catalog::Tier1Writer::new(scoped.clone())
        .initialize()
        .await
        .unwrap();
    let operation = uuid::Uuid::new_v4();
    let owner = || {
        CatalogStorageProvisioner::new_metastore(
            registry.clone(),
            data.clone(),
            &scope,
            "s3://catalog",
            operation,
        )
        .unwrap()
    };
    assert!(owner().provision().await.is_err());
    assert!(registry.list("").await.unwrap().is_empty());
    assert!(
        scoped
            .head_raw(arco_catalog::storage_allocation::IDENTITY_CLAIM)
            .await
            .unwrap()
            .is_none()
    );
    // Use a separate empty root; a ready allocation may never recreate lost data.
    let fresh = ControlPlaneScope::new("acme", "request", "fresh").unwrap();
    let fresh_owner = || {
        CatalogStorageProvisioner::new_metastore(
            registry.clone(),
            data.clone(),
            &fresh,
            "s3://catalog",
            operation,
        )
        .unwrap()
    };
    fresh_owner().provision().await.unwrap();
    let fresh_storage = ScopedStorage::new_metastore_scoped(data.clone(), &fresh).unwrap();
    fresh_storage
        .delete(CatalogPaths::ROOT_MANIFEST)
        .await
        .unwrap();
    assert!(fresh_owner().provision().await.is_err());
    assert!(fresh_owner().open().await.is_err());
    assert!(
        fresh_storage
            .head_raw(CatalogPaths::ROOT_MANIFEST)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn metastore_pending_retry_and_workspace_record_compatibility() {
    use arco_catalog::storage_allocation::{ALLOCATION_RECORD, IDENTITY_CLAIM};
    use arco_core::{ControlPlaneScope, ScopedStorage};
    let registry = Arc::new(MemoryBackend::new());
    let data = Arc::new(MemoryBackend::new());
    let scope = ControlPlaneScope::new("acme", "request", "catalog-one").unwrap();
    let operation = uuid::Uuid::new_v4();
    let owner = || {
        CatalogStorageProvisioner::new_metastore(
            registry.clone(),
            data.clone(),
            &scope,
            "s3://catalog",
            operation,
        )
        .unwrap()
    };
    owner().provision().await.unwrap();
    let registry_scope = ScopedStorage::new_metastore_scoped(registry.clone(), &scope).unwrap();
    let data_scope = ScopedStorage::new_metastore_scoped(data.clone(), &scope).unwrap();
    let ready = registry_scope.get_raw(ALLOCATION_RECORD).await.unwrap();
    let pending = data_scope.get_raw(IDENTITY_CLAIM).await.unwrap();
    assert!(arco_catalog::storage_allocation::verify_ready_claim(&ready, &pending).is_err());
    // Rehearse retry after initialization but before ready selection.
    registry_scope
        .put_raw(ALLOCATION_RECORD, pending, WritePrecondition::None)
        .await
        .unwrap();
    owner().provision().await.unwrap();
    assert_eq!(
        registry_scope.get_raw(ALLOCATION_RECORD).await.unwrap(),
        ready
    );
    let workspace_registry = Arc::new(ObservedBackend::default());
    let workspace_data = Arc::new(ObservedBackend::default());
    enrolled(workspace_registry.clone(), workspace_data).await;
    let bytes = workspace_registry.get(REGISTRY).await.unwrap();
    let record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(record["version"], 1);
    let original: CatalogAllocation = serde_json::from_value(record["allocation"].clone()).unwrap();
    assert_eq!(original.workspace, "production");
    assert_eq!(record.as_object().unwrap().len(), 3);
    // Old workspace-only record readers reject the metastore shape.
    let new: serde_json::Value = serde_json::from_slice(&ready).unwrap();
    assert!(serde_json::from_value::<CatalogAllocation>(new["allocation"].clone()).is_err());
}

#[cfg(feature = "experimental-indexed-capture")]
mod indexed {
    use super::*;
    use arco_catalog::state_store::indexed_capture::IndexedCaptureStore;
    use arco_catalog::storage_allocation::{ALLOCATION_RECORD, IDENTITY_CLAIM};
    use arco_core::{CatalogPaths, ControlPlaneScope, ScopedStorage};
    use arco_indexed_state::{Allocation, Authority, FIRST_INCARNATION, HEAD};

    struct Fixture {
        registry: Arc<ObservedBackend>,
        data: Arc<ObservedBackend>,
        scope: ControlPlaneScope,
        operation: uuid::Uuid,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                registry: Arc::default(),
                data: Arc::default(),
                scope: ControlPlaneScope::new("acme", "request", "indexed").unwrap(),
                operation: uuid::Uuid::new_v4(),
            }
        }

        fn allocation(&self) -> Allocation {
            Allocation::new(self.operation, FIRST_INCARNATION)
        }

        fn owner(&self) -> CatalogStorageProvisioner {
            CatalogStorageProvisioner::new_indexed_metastore(
                self.registry.clone(),
                self.data.clone(),
                &self.scope,
                "s3://catalog",
                self.operation,
            )
            .unwrap()
        }

        fn storage(&self, registry: bool) -> ScopedStorage {
            let backend: Arc<dyn StorageBackend> = if registry {
                self.registry.clone()
            } else {
                self.data.clone()
            };
            ScopedStorage::new_metastore_scoped(backend, &self.scope).unwrap()
        }
    }

    #[tokio::test]
    async fn allocated_metastore_protects_an_archived_revision_across_reopen() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let storage = ScopedStorage::new_metastore_scoped(
            fixture.owner().open().await.unwrap(),
            &fixture.scope,
        )
        .unwrap();
        let authority = Authority::new(storage.clone(), fixture.allocation());
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("schema", b"before".to_vec()).await.unwrap();
        let (before, _) = txn.publish().await.unwrap();
        authority.pack().await.unwrap();
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("schema", b"after".to_vec()).await.unwrap();
        txn.put("new", b"later".to_vec()).await.unwrap();
        let (after, _) = txn.publish().await.unwrap();
        authority.checkpoint().await.unwrap();

        let store = IndexedCaptureStore::new(storage, authority).unwrap();
        let deadline = chrono::Utc::now() + chrono::Duration::hours(1);
        let capture = store
            .capture_at("earlier", &before, deadline)
            .await
            .unwrap();
        assert_eq!(capture.token(), &before);
        assert!(store.capture_at("earlier", &after, deadline).await.is_err());
        assert!(store.capture("earlier", deadline).await.is_err());
        let saved = store
            .capture_at("earlier", &before, deadline)
            .await
            .unwrap();
        assert_eq!(saved.encoded(), capture.encoded());
        let pin = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAV";
        store.protect("earlier", pin).await.unwrap();
        let (dependencies, _) = store.dependency_paths("earlier").await.unwrap();
        let checkpoint = dependencies
            .iter()
            .find(|p| p.contains("/checkpoints/"))
            .unwrap();
        assert!(dependencies.iter().any(|p| p.contains("/packs/")));
        drop(store);

        let reopened = ScopedStorage::new_metastore_scoped(
            fixture.owner().open().await.unwrap(),
            &fixture.scope,
        )
        .unwrap();
        let store = IndexedCaptureStore::new(
            reopened.clone(),
            Authority::new(reopened, fixture.allocation()),
        )
        .unwrap();
        assert_eq!(
            store
                .get_many_protected(pin, &["schema", "new"])
                .await
                .unwrap(),
            vec![Some(b"before".to_vec()), None]
        );
        fixture.storage(false).delete(checkpoint).await.unwrap();
        assert!(store.get_many_protected(pin, &["schema"]).await.is_err());
    }

    #[tokio::test]
    async fn indexed_claim_and_layout_reads_overlap_before_reading_head() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let checked = ScopedStorage::new_metastore_scoped(
            fixture.owner().open().await.unwrap(),
            &fixture.scope,
        )
        .unwrap();
        let prefix = checked.scope().prefix();
        let registry = fixture
            .registry
            .hold(&format!("{prefix}/{ALLOCATION_RECORD}"));
        let control = arco_catalog::state_store::control_mvp::ControlMvpPaths::new("catalog")
            .current_pointer();
        let gates = [
            IDENTITY_CLAIM,
            CatalogPaths::ROOT_MANIFEST,
            CatalogPaths::BOOTSTRAP,
            &control,
        ]
        .map(|path| fixture.data.hold(&format!("{prefix}/{path}")));
        let head = fixture.data.hold(&format!("{prefix}/{HEAD}"));

        let mut read = Box::pin(checked.get_bounded_with_meta(HEAD, 256 * 1024));
        let mut context = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut context).is_pending());
        assert_eq!(registry.started.load(Ordering::SeqCst), 1);
        assert!(
            gates
                .iter()
                .all(|gate| gate.started.load(Ordering::SeqCst) == 0)
        );

        registry.release.add_permits(1);
        assert!(read.as_mut().poll(&mut context).is_pending());
        assert!(
            gates
                .iter()
                .all(|gate| gate.started.load(Ordering::SeqCst) == 1)
        );
        for gate in &gates[..3] {
            gate.release.add_permits(1);
        }
        assert!(read.as_mut().poll(&mut context).is_pending());
        assert_eq!(head.started.load(Ordering::SeqCst), 0);

        gates[3].release.add_permits(1);
        assert!(read.as_mut().poll(&mut context).is_pending());
        assert_eq!(head.started.load(Ordering::SeqCst), 1);
        head.release.add_permits(1);
        assert!(read.await.is_ok());
    }

    #[tokio::test]
    async fn checked_head_returns_one_verified_snapshot_with_its_cas_version() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let raw = fixture.storage(false);
        let checked = ScopedStorage::new_metastore_scoped(
            fixture.owner().open().await.unwrap(),
            &fixture.scope,
        )
        .unwrap();
        let (original, original_meta) = raw.get_bounded_with_meta(HEAD, 256 * 1024).await.unwrap();
        fixture.data.take_calls();
        fixture.registry.take_calls();
        let (selected, meta) = checked
            .get_bounded_with_meta(HEAD, original.len())
            .await
            .unwrap();
        assert_eq!(selected, original);
        assert_eq!(meta.version, original_meta.version);
        let calls = fixture.data.take_calls();
        assert_eq!(calls.get(&("snapshot".into(), "indexed".into())), Some(&1));
        assert_eq!(
            calls.values().sum::<usize>() + fixture.registry.take_calls().values().sum::<usize>(),
            6
        );
        assert!(
            checked
                .get_bounded_with_meta(HEAD, selected.len() - 1)
                .await
                .is_err()
        );

        let authority = Authority::new(raw.clone(), fixture.allocation());
        let mut writer = authority.begin_points().await.unwrap();
        writer.put("key", b"new head".to_vec()).await.unwrap();
        writer.publish().await.unwrap();
        assert!(matches!(
            checked
                .put_raw(
                    HEAD,
                    selected,
                    WritePrecondition::MatchesVersion(meta.version)
                )
                .await
                .unwrap(),
            WriteResult::PreconditionFailed { .. }
        ));

        fixture.data.take_calls();
        fixture.registry.unavailable.store(true, Ordering::SeqCst);
        assert!(
            checked
                .get_bounded_with_meta(HEAD, 256 * 1024)
                .await
                .is_err()
        );
        assert!(
            fixture.data.take_calls().is_empty(),
            "registry refusal precedes data reads"
        );
        fixture.registry.unavailable.store(false, Ordering::SeqCst);

        authority.pack().await.unwrap();
        let packs = raw.list("indexed/packs/").await.unwrap();
        assert_eq!(packs.len(), 1);
        for pack in packs {
            raw.delete(pack.as_str()).await.unwrap();
        }
        assert!(
            checked
                .get_bounded_with_meta(HEAD, 256 * 1024)
                .await
                .is_err(),
            "the selected root must be readable"
        );
    }

    #[tokio::test]
    async fn allocation_binds_layout_and_checked_runtime_preserves_history() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let raw = fixture.storage(false);
        assert!(
            raw.head_raw(CatalogPaths::ROOT_MANIFEST)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            raw.head_raw(CatalogPaths::BOOTSTRAP)
                .await
                .unwrap()
                .is_none()
        );
        let record: serde_json::Value = serde_json::from_slice(
            &fixture
                .storage(true)
                .get_raw(ALLOCATION_RECORD)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(record["version"], 3);
        assert_eq!(record["layout"], "indexed_framed_v3");
        let checked = fixture.owner().open().await.unwrap();
        let authority = Authority::new(
            ScopedStorage::new_metastore_scoped(checked.clone(), &fixture.scope).unwrap(),
            fixture.allocation(),
        );
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("key", b"value".to_vec()).await.unwrap();
        fixture.data.take_calls();
        let (token, work) = txn.publish().await.unwrap();
        assert_eq!(work.put_attempts, 1);
        assert_eq!(
            fixture
                .data
                .take_calls()
                .get(&("put".into(), "indexed".into())),
            Some(&1)
        );
        fixture.owner().provision().await.unwrap();
        let cold = Authority::new(fixture.storage(false), fixture.allocation());
        assert_eq!(
            cold.get_at(&token, "key").await.unwrap().0,
            Some(b"value".to_vec())
        );
        for path in [
            CatalogPaths::ROOT_MANIFEST,
            "control/v1/domains/catalog/head/current.json",
        ] {
            assert!(
                checked
                    .put(
                        &format!("{}/{path}", raw.scope().prefix()),
                        Bytes::from_static(b"legacy"),
                        WritePrecondition::None,
                    )
                    .await
                    .is_err()
            );
        }
        assert!(
            checked
                .head("tenant=acme/metastore=other/key")
                .await
                .is_err()
        );
        let legacy = || {
            CatalogStorageProvisioner::new_metastore(
                fixture.registry.clone(),
                fixture.data.clone(),
                &fixture.scope,
                "s3://catalog",
                fixture.operation,
            )
            .unwrap()
        };
        assert!(legacy().open().await.is_err());
        assert!(legacy().provision().await.is_err());
        let other_workspace = ControlPlaneScope::new("acme", "other", "indexed").unwrap();
        assert!(
            CatalogStorageProvisioner::new_indexed_metastore(
                fixture.registry.clone(),
                fixture.data.clone(),
                &other_workspace,
                "s3://catalog",
                fixture.operation,
            )
            .unwrap()
            .open()
            .await
            .is_ok()
        );
    }

    #[tokio::test]
    async fn lost_genesis_response_reuses_original_head_and_ready_loss_refuses_recreation() {
        let fixture = Fixture::new();
        let raw = fixture.storage(false);
        *fixture.data.lost_response_path.lock().unwrap() =
            Some(format!("{}/{HEAD}", raw.scope().prefix()));
        assert!(fixture.owner().provision().await.is_err());
        let original = raw.get_raw(HEAD).await.unwrap();
        assert!(
            fixture.owner().open().await.is_err(),
            "pending allocation cannot serve"
        );
        fixture.owner().provision().await.unwrap();
        assert_eq!(raw.get_raw(HEAD).await.unwrap(), original);
        let checked = fixture.owner().open().await.unwrap();
        raw.delete(HEAD).await.unwrap();
        assert!(fixture.owner().provision().await.is_err());
        assert!(fixture.owner().open().await.is_err());
        assert!(
            checked
                .head(&format!("{}/{HEAD}", raw.scope().prefix()))
                .await
                .is_err()
        );
        assert!(raw.head_raw(HEAD).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_pending_allocation_refuses_the_head_of_another_allocation() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let raw = fixture.storage(false);
        let own = raw.get_raw(HEAD).await.unwrap();
        // The state after a crash between the first HEAD and the ready record.
        let pending = raw.get_raw(IDENTITY_CLAIM).await.unwrap();
        let registry = fixture.storage(true);
        registry
            .put_raw(ALLOCATION_RECORD, pending.clone(), WritePrecondition::None)
            .await
            .unwrap();
        raw.delete(HEAD).await.unwrap();
        let other = Allocation::new(uuid::Uuid::new_v4(), FIRST_INCARNATION);
        Authority::new(raw.clone(), other)
            .initialize_empty()
            .await
            .unwrap();
        let foreign = raw.get_raw(HEAD).await.unwrap();
        // The same ID in a later incarnation is another allocation too.
        let later =
            String::from_utf8_lossy(&own).replacen("\"incarnation\":1", "\"incarnation\":2", 1);
        assert_ne!(later.as_bytes(), own.as_ref());
        for head in [foreign, Bytes::from(later.into_bytes())] {
            raw.put_raw(HEAD, head.clone(), WritePrecondition::None)
                .await
                .unwrap();
            assert!(fixture.owner().provision().await.is_err());
            assert!(fixture.owner().open().await.is_err());
            assert_eq!(raw.get_raw(HEAD).await.unwrap(), head);
            assert_eq!(registry.get_raw(ALLOCATION_RECORD).await.unwrap(), pending);
        }
        raw.put_raw(HEAD, own.clone(), WritePrecondition::None)
            .await
            .unwrap();
        fixture.owner().provision().await.unwrap();
        fixture.owner().open().await.unwrap();
        assert_eq!(raw.get_raw(HEAD).await.unwrap(), own);
    }

    #[tokio::test]
    async fn a_ready_allocation_refuses_a_root_replaced_under_its_clients() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let raw = fixture.storage(false);
        let checked = ScopedStorage::new_metastore_scoped(
            fixture.owner().open().await.unwrap(),
            &fixture.scope,
        )
        .unwrap();
        let running = Authority::new(checked.clone(), fixture.allocation());
        let mut txn = running.begin_points().await.unwrap();
        txn.put("key", b"value".to_vec()).await.unwrap();
        let (token, _) = txn.publish().await.unwrap();
        let own = raw.get_raw(HEAD).await.unwrap();
        for other in [
            Allocation::new(uuid::Uuid::new_v4(), FIRST_INCARNATION),
            Allocation::new(fixture.operation, FIRST_INCARNATION + 1),
        ] {
            let mut staged = running.begin_points().await.unwrap();
            staged.put("key", b"later".to_vec()).await.unwrap();
            raw.delete(HEAD).await.unwrap();
            Authority::new(raw.clone(), other)
                .initialize_empty()
                .await
                .unwrap();
            let foreign = raw.get_raw(HEAD).await.unwrap();

            assert!(fixture.owner().provision().await.is_err());
            assert!(fixture.owner().open().await.is_err());
            assert!(fixture.owner().open_indexed_catalog().await.is_err());
            assert!(fixture.owner().open_indexed_schema_writer().await.is_err());
            let read = checked.get_bounded_with_meta(HEAD, 256 * 1024).await;
            assert!(read.is_err());
            assert!(checked.head_raw("indexed/packs/any").await.is_err());
            assert!(running.get_at(&token, "key").await.is_err());
            // The checked backend refused during preflight. The foreign HEAD
            // cannot settle a submitted write, but none was sent here.
            let writes = fixture.data.writes.load(Ordering::SeqCst);
            let (outcome, work) = staged.publish_tracked().await;
            assert!(matches!(
                outcome,
                Err(arco_indexed_state::Error::Storage(_))
            ));
            assert_eq!((work.put_attempts, work.put_bytes), (0, 0));
            assert_eq!(fixture.data.writes.load(Ordering::SeqCst), writes);
            // Someone who knows the other identity gets no access to this root either.
            let stranger = Authority::new(checked.clone(), other);
            assert!(stranger.verify_current_root().await.is_err());
            assert_eq!(raw.get_raw(HEAD).await.unwrap(), foreign);

            raw.put_raw(HEAD, own.clone(), WritePrecondition::None)
                .await
                .unwrap();
            fixture.owner().open().await.unwrap();
            assert_eq!(
                running.get_at(&token, "key").await.unwrap().0,
                Some(b"value".to_vec())
            );
        }
    }

    #[tokio::test]
    async fn the_indexed_head_has_no_second_name_in_an_object_store() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let checked = fixture.owner().open().await.unwrap();
        let raw = fixture.storage(false);
        let root = raw.scope().prefix();
        let own = raw.get_raw(HEAD).await.unwrap();
        let version = raw.head_raw(HEAD).await.unwrap().unwrap().version;
        let mut paths = separator_variants(&root, HEAD).to_vec();
        paths.push(format!("/{root}/{HEAD}"));
        for path in paths {
            let reached = fixture.data.head(&path).await.unwrap().unwrap();
            assert_eq!(reached.version, version, "{path} is HEAD to the store");
            assert!(checked.get(&path).await.is_err());
            assert!(checked.get_bounded_with_meta(&path, 1 << 20).await.is_err());
            assert!(checked.get_range(&path, 0..8).await.is_err());
            assert!(checked.get_range_with_ownership(&path, 0..8).await.is_err());
            assert!(checked.head(&path).await.is_err());
            let expiry = Duration::from_secs(1);
            assert!(checked.signed_url(&path, expiry).await.is_err());
            assert!(checked.delete(&path).await.is_err());
            for condition in [
                WritePrecondition::None,
                WritePrecondition::MatchesVersion(version.clone()),
            ] {
                let write = checked.put(&path, own.clone(), condition).await;
                assert!(write.is_err(), "{path}");
            }
            let kept = raw.head_raw(HEAD).await.unwrap().unwrap().version;
            assert_eq!(kept, version, "{path}");
        }
        // A listing prefix keeps its trailing separator.
        let prefix = format!("{root}/indexed/");
        let listed = checked.list(&prefix).await.unwrap();
        assert_eq!(listed.len(), 1);
    }

    #[tokio::test]
    async fn the_general_handle_installs_only_a_head_of_its_own_allocation() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let checked = ScopedStorage::new_metastore_scoped(
            fixture.owner().open().await.unwrap(),
            &fixture.scope,
        )
        .unwrap();
        let raw = fixture.storage(false);
        let own = raw.get_raw(HEAD).await.unwrap();
        let version = raw.head_raw(HEAD).await.unwrap().unwrap().version;
        let mut refused = vec![Bytes::from_static(b"{}")];
        for other in [
            Allocation::new(uuid::Uuid::new_v4(), FIRST_INCARNATION),
            Allocation::new(fixture.operation, FIRST_INCARNATION + 1),
        ] {
            // The same scope in another store, so that only the allocation differs.
            let elsewhere = Fixture::new().storage(false);
            assert_eq!(elsewhere.scope().prefix(), raw.scope().prefix());
            let foreign = Authority::new(elsewhere.clone(), other);
            foreign.initialize_empty().await.unwrap();
            refused.push(elsewhere.get_raw(HEAD).await.unwrap());
        }
        fixture.data.take_calls();
        for bytes in refused {
            let current = WritePrecondition::MatchesVersion(version.clone());
            assert!(checked.put_raw(HEAD, bytes, current).await.is_err());
        }
        let calls = fixture.data.take_calls();
        assert!(calls.keys().all(|(verb, _)| verb != "put"), "{calls:?}");
        assert_eq!(raw.get_raw(HEAD).await.unwrap(), own);

        // A commit on a copy of this root makes a real successor of its HEAD.
        let copy = Fixture::new().storage(false);
        let create = WritePrecondition::DoesNotExist;
        copy.put_raw(HEAD, own, create).await.unwrap();
        let writer = Authority::new(copy.clone(), fixture.allocation());
        let mut txn = writer.begin_points().await.unwrap();
        txn.put("key", b"value".to_vec()).await.unwrap();
        let (token, _) = txn.publish().await.unwrap();
        let successor = copy.get_raw(HEAD).await.unwrap();
        let current = WritePrecondition::MatchesVersion(version);
        let write = checked.put_raw(HEAD, successor, current).await.unwrap();
        assert!(matches!(write, WriteResult::Success { .. }));
        let reader = Authority::new(checked, fixture.allocation());
        let (value, _) = reader.get_at(&token, "key").await.unwrap();
        assert_eq!(value, Some(b"value".to_vec()));
    }

    enum HeadRefusal {
        /// By the checked handle of another allocation, which sends nothing.
        BeforeWrite(Arc<dyn StorageBackend>),
        /// By the check of another allocation, after the write landed.
        AfterWrite(Authority),
    }

    /// One root whose HEAD writes are answered with a refusal.
    struct RefusedHead {
        root: Arc<ObservedBackend>,
        refusal: HeadRefusal,
    }

    #[async_trait]
    impl StorageBackend for RefusedHead {
        async fn get(&self, path: &str) -> Result<Bytes> {
            self.root.get(path).await
        }
        async fn get_bounded_with_meta(
            &self,
            path: &str,
            max_bytes: usize,
        ) -> Result<(Bytes, ObjectMeta)> {
            self.root.get_bounded_with_meta(path, max_bytes).await
        }
        async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
            self.root.get_range(path, range).await
        }
        async fn put(
            &self,
            path: &str,
            bytes: Bytes,
            condition: WritePrecondition,
        ) -> Result<WriteResult> {
            if !path.ends_with(HEAD) {
                return self.root.put(path, bytes, condition).await;
            }
            match &self.refusal {
                HeadRefusal::BeforeWrite(checked) => checked.put(path, bytes, condition).await,
                HeadRefusal::AfterWrite(other) => {
                    let refusal = other.check_proposed_head(&bytes).unwrap_err();
                    let landed = self.root.put(path, bytes, condition).await?;
                    assert!(matches!(landed, WriteResult::Success { .. }));
                    Err(Error::storage_with_source("refused", refusal))
                }
            }
        }
        async fn delete(&self, path: &str) -> Result<()> {
            self.root.delete(path).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
            self.root.list(prefix).await
        }
        async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
            self.root.head(path).await
        }
        async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
            self.root.signed_url(path, expiry).await
        }
    }

    fn assert_unknown<T>(result: &std::result::Result<T, arco_indexed_state::Error>) {
        let error = result.as_ref().err();
        assert!(
            matches!(error, Some(arco_indexed_state::Error::Ambiguous)),
            "{error:?}"
        );
    }

    /// The error comes back from a write call, so it cannot prove that nothing was sent.
    #[tokio::test]
    async fn a_refused_head_proposal_writes_nothing_and_stays_unknown() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let checked = fixture.owner().open().await.unwrap();
        for other in [
            Allocation::new(uuid::Uuid::new_v4(), FIRST_INCARNATION),
            Allocation::new(fixture.operation, FIRST_INCARNATION + 1),
        ] {
            let elsewhere = Fixture::new();
            let root = Authority::new(elsewhere.storage(false), other);
            root.initialize_empty().await.unwrap();
            let backend = Arc::new(RefusedHead {
                root: elsewhere.data.clone(),
                refusal: HeadRefusal::BeforeWrite(checked.clone()),
            });
            let storage = ScopedStorage::new_metastore_scoped(backend, &fixture.scope).unwrap();
            let writer = Authority::new(storage, other);
            fixture.data.take_calls();

            assert_unknown(&writer.initialize_empty().await);
            let mut txn = writer.begin_points().await.unwrap();
            txn.put("key", b"value".to_vec()).await.unwrap();
            assert_unknown(&txn.publish().await);
            assert_unknown(&writer.pack().await);

            let calls = fixture.data.take_calls();
            assert!(calls.keys().all(|(verb, _)| verb != "put"), "{calls:?}");
        }
    }

    /// A genuine refusal by another allocation can also hide a write that landed.
    #[tokio::test]
    async fn a_refusal_after_the_head_write_landed_is_never_definite() {
        let fixture = Fixture::new();
        let raw = fixture.storage(false);
        for other in [
            Allocation::new(uuid::Uuid::new_v4(), FIRST_INCARNATION),
            Allocation::new(fixture.operation, FIRST_INCARNATION + 1),
        ] {
            let backend = Arc::new(RefusedHead {
                root: fixture.data.clone(),
                refusal: HeadRefusal::AfterWrite(Authority::new(raw.clone(), other)),
            });
            let storage = ScopedStorage::new_metastore_scoped(backend, &fixture.scope).unwrap();
            let writer = Authority::new(storage, fixture.allocation());

            assert_unknown(&writer.initialize_empty().await);
            assert!(raw.head_raw(HEAD).await.unwrap().is_some());
            let mut txn = writer.begin_points().await.unwrap();
            txn.put("key", b"value".to_vec()).await.unwrap();
            let attempt = txn.attempt();
            assert_unknown(&txn.publish().await);
            let (found, _) = writer.resolve(&attempt).await.unwrap();
            assert!(matches!(
                found,
                arco_indexed_state::Resolution::Published(_)
            ));
            // Maintenance looks for its own write and finds it.
            writer.pack().await.unwrap();
            assert_eq!(writer.selected_pack_paths().await.unwrap().1.len(), 1);
            raw.delete(HEAD).await.unwrap();
        }
    }

    /// A HEAD that is replaced between its check and the operation is neither
    /// returned nor overwritten.
    #[tokio::test]
    async fn the_general_handle_uses_only_the_head_that_it_verified() {
        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let raw = fixture.storage(false);
        let checked = ScopedStorage::new_metastore_scoped(
            fixture.owner().open().await.unwrap(),
            &fixture.scope,
        )
        .unwrap();
        let own = raw.get_raw(HEAD).await.unwrap();
        raw.delete(HEAD).await.unwrap();
        let other = Allocation::new(uuid::Uuid::new_v4(), FIRST_INCARNATION);
        let foreign = Authority::new(raw.clone(), other);
        foreign.initialize_empty().await.unwrap();
        let foreign_head = raw.get_raw(HEAD).await.unwrap();
        let foreign_version = raw.head_raw(HEAD).await.unwrap().unwrap().version;
        let restore = async || {
            let put = raw.put_raw(HEAD, own.clone(), WritePrecondition::None);
            put.await.unwrap();
            raw.head_raw(HEAD).await.unwrap().unwrap().version
        };
        let replace_after_check = || {
            let path = format!("{}/{HEAD}", raw.scope().prefix());
            *fixture.data.replace_after_snapshot.lock().unwrap() =
                Some((path, foreign_head.clone()));
        };

        let version = restore().await;
        replace_after_check();
        let read = checked.get_bounded_with_meta(HEAD, 256 * 1024).await;
        let (bytes, meta) = read.unwrap();
        assert_eq!((bytes, meta.version), (own.clone(), version));
        assert_eq!(raw.get_raw(HEAD).await.unwrap(), foreign_head);

        let version = restore().await;
        replace_after_check();
        let exact = WritePrecondition::MatchesVersion(version);
        let write = checked.put_raw(HEAD, own.clone(), exact).await.unwrap();
        assert!(matches!(write, WriteResult::PreconditionFailed { .. }));
        assert_eq!(raw.get_raw(HEAD).await.unwrap(), foreign_head);

        // The other operations cannot bind their answer to the check.
        let version = restore().await;
        let expiry = Duration::from_secs(1);
        assert!(checked.get_raw(HEAD).await.is_err());
        assert!(checked.get_range(HEAD, 0..8).await.is_err());
        assert!(checked.get_range_with_ownership(HEAD, 0..8).await.is_err());
        assert!(checked.head_raw(HEAD).await.is_err());
        assert!(checked.signed_url_raw(HEAD, expiry).await.is_err());
        assert!(checked.delete(HEAD).await.is_err());
        let blind = checked.put_raw(HEAD, own.clone(), WritePrecondition::None);
        assert!(blind.await.is_err());
        for stale in [
            WritePrecondition::MatchesVersion(foreign_version),
            WritePrecondition::DoesNotExist,
        ] {
            let write = checked.put_raw(HEAD, own.clone(), stale).await.unwrap();
            assert!(matches!(write, WriteResult::PreconditionFailed { .. }));
        }
        let kept = raw.head_raw(HEAD).await.unwrap().unwrap().version;
        assert_eq!(kept, version);
    }

    #[tokio::test]
    async fn existing_authorities_are_rejected_before_registry_reservation() {
        let control = arco_catalog::state_store::control_mvp::ControlMvpPaths::new("catalog")
            .current_pointer();
        for path in [
            CatalogPaths::ROOT_MANIFEST,
            CatalogPaths::BOOTSTRAP,
            HEAD,
            &control,
        ] {
            let fixture = Fixture::new();
            let raw = fixture.storage(false);
            raw.put_raw(
                path,
                Bytes::from_static(b"existing"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
            assert!(fixture.owner().provision().await.is_err());
            assert!(
                fixture
                    .storage(true)
                    .head_raw(ALLOCATION_RECORD)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(raw.head_raw(IDENTITY_CLAIM).await.unwrap().is_none());
            assert_eq!(
                raw.get_raw(path).await.unwrap(),
                Bytes::from_static(b"existing")
            );
        }
    }

    #[tokio::test]
    async fn pending_retry_and_ready_open_reject_mixed_or_corrupt_state() {
        for pending in [false, true] {
            for corrupt in [false, true] {
                let fixture = Fixture::new();
                fixture.owner().provision().await.unwrap();
                let raw = fixture.storage(false);
                if pending {
                    fixture
                        .storage(true)
                        .put_raw(
                            ALLOCATION_RECORD,
                            raw.get_raw(IDENTITY_CLAIM).await.unwrap(),
                            WritePrecondition::None,
                        )
                        .await
                        .unwrap();
                }
                if corrupt {
                    raw.put_raw(HEAD, Bytes::from_static(b"{}"), WritePrecondition::None)
                        .await
                        .unwrap();
                } else {
                    let control =
                        arco_catalog::state_store::control_mvp::ControlMvpPaths::new("catalog")
                            .current_pointer();
                    raw.put_raw(
                        &control,
                        Bytes::from_static(b"mixed"),
                        WritePrecondition::None,
                    )
                    .await
                    .unwrap();
                }
                let before = raw.get_raw(HEAD).await.unwrap();
                assert!(fixture.owner().provision().await.is_err());
                assert!(fixture.owner().open().await.is_err());
                assert_eq!(raw.get_raw(HEAD).await.unwrap(), before);
            }
        }
    }

    #[tokio::test]
    async fn timed_revisions_need_no_pin_and_keep_their_time_after_checkpoint() {
        use arco_catalog::state_store::indexed_capture::IndexedCaptureStore;

        let fixture = Fixture::new();
        fixture.owner().provision().await.unwrap();
        let checked_storage = || async {
            ScopedStorage::new_metastore_scoped(
                fixture.owner().open().await.unwrap(),
                &fixture.scope,
            )
            .unwrap()
        };
        let authority = Authority::new(checked_storage().await, fixture.allocation());
        let genesis = authority.capture_current().await.unwrap().token().clone();
        let mut first = authority.begin_points().await.unwrap();
        first.put("key", b"before".to_vec()).await.unwrap();
        let mut stale = authority.begin_points().await.unwrap();
        stale.put("key", b"stale".to_vec()).await.unwrap();
        let time = chrono::Utc::now().timestamp_millis();
        fixture.data.take_calls();
        let (before, work, successor) = first.publish_successor_at(time).await.unwrap();
        assert_eq!(before.committed_at_ms(), time);
        assert_eq!(work.put_attempts, 1);
        let writes: Vec<_> = fixture
            .data
            .take_calls()
            .into_iter()
            .filter(|((verb, _), _)| verb == "put")
            .collect();
        assert_eq!(writes, vec![(("put".into(), "indexed".into()), 1)]);
        assert!(matches!(
            stale.publish_successor_at(time).await,
            Err(arco_indexed_state::Error::Conflict)
        ));

        let mut next = authority.begin_successor(successor.unwrap()).unwrap();
        next.put("key", b"after".to_vec()).await.unwrap();
        next.publish_successor_at(time).await.unwrap();
        authority.pack().await.unwrap();
        authority.checkpoint().await.unwrap();
        drop(authority);

        let reopened = checked_storage().await;
        let reader = IndexedCaptureStore::new(
            reopened.clone(),
            Authority::new(reopened, fixture.allocation()),
        )
        .unwrap();
        fixture.data.take_calls();
        let (values, work) = reader
            .get_many_in_token_window(&before, &["key"])
            .await
            .unwrap();
        assert_eq!(values, vec![Some(b"before".to_vec())]);
        assert_eq!(work.head_reads, 1);
        assert_eq!(work.put_attempts, 0);
        let mut altered = serde_json::to_value(&before).unwrap();
        *altered.pointer_mut("/root/committed_at_ms").unwrap() = (time - 1).into();
        let altered = serde_json::from_value(altered).unwrap();
        assert!(
            reader
                .get_many_in_token_window(&altered, &["key"])
                .await
                .is_err()
        );
        // Every revision has a time now, also the first one.
        let (values, _) = reader
            .get_many_in_token_window(&genesis, &["key"])
            .await
            .unwrap();
        assert_eq!(values, vec![None]);
        assert!(
            fixture
                .data
                .take_calls()
                .keys()
                .all(|(verb, _)| verb != "put")
        );
    }
}

#[cfg(not(feature = "experimental-indexed-capture"))]
#[tokio::test]
async fn indexed_allocation_requires_feature_and_existing_head_is_never_adopted() {
    use arco_catalog::storage_allocation::ALLOCATION_RECORD;
    use arco_core::{ControlPlaneScope, ScopedStorage};
    let registry = Arc::new(ObservedBackend::default());
    let data = Arc::new(ObservedBackend::default());
    let scope = ControlPlaneScope::new("acme", "request", "indexed").unwrap();
    let operation = uuid::Uuid::new_v4();
    let owner = || {
        CatalogStorageProvisioner::new_metastore(
            registry.clone(),
            data.clone(),
            &scope,
            "s3://catalog",
            operation,
        )
        .unwrap()
    };
    let registry_scope = ScopedStorage::new_metastore_scoped(registry.clone(), &scope).unwrap();
    let data_scope = ScopedStorage::new_metastore_scoped(data.clone(), &scope).unwrap();
    data_scope
        .put_raw(
            "indexed/head",
            Bytes::from_static(b"existing"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(owner().provision().await.is_err());
    assert!(
        registry_scope
            .head_raw(ALLOCATION_RECORD)
            .await
            .unwrap()
            .is_none()
    );
    registry_scope.put_raw(ALLOCATION_RECORD, Bytes::from(serde_json::to_vec(&serde_json::json!({
        "version":3, "allocation":{"tenant":"acme","metastore":"indexed","storage_bucket":"s3://catalog","operation_id":operation},
        "ready":true,"layout":"indexed_framed_v3",
    })).unwrap()), WritePrecondition::None).await.unwrap();
    assert!(owner().open().await.is_err());
    assert!(owner().provision().await.is_err());
}
