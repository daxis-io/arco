//! Tier-1 Atomic Publish Failure Injection Tests per Task 3.7.
//!
//! These tests verify that the two-phase commit (snapshot write + manifest CAS)
//! maintains consistency even when failures occur between phases.
//!
//! # Invariants Tested
//!
//! 1. **Snapshot invisibility after CAS failure**: If CAS fails, snapshot MUST NOT
//!    be visible to readers (orphaned files may exist for GC)
//! 2. **Atomic visibility**: A snapshot is either fully visible or not at all
//! 3. **No partial state**: Readers never see partially-committed state

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashSet;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;

use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::storage_keys::StateKey;
use arco_core::{Error as CoreError, Result as CoreResult, ScopedStorage};

use arco_catalog::manifest::{CatalogDomainManifest, DomainManifestPointer, RootManifest};
use arco_catalog::parquet_util::NamespaceRecord;
use arco_catalog::storage_allocation::{
    ALLOCATION_RECORD, CatalogAllocation, CatalogStorageProvisioner, IDENTITY_CLAIM,
};
use arco_catalog::tier1_events::CatalogDdlEvent;
use arco_catalog::write_options::WriteOptions;
use arco_catalog::{CatalogWriter, Tier1Compactor, Tier1Writer};
use arco_core::{CatalogDomain, CatalogPaths};

fn allocation() -> CatalogAllocation {
    CatalogAllocation {
        tenant: "acme".into(),
        workspace: "production".into(),
        storage_bucket: "s3://catalog".into(),
        operation_id: uuid::Uuid::new_v4(),
        adopt_existing: false,
    }
}

fn assert_allocation_diagnostic(error: &CoreError, stage: &str, cause: &str) {
    use std::error::Error;

    assert!(error.to_string().contains(stage), "{error:?}");
    let mut source = error.source();
    while let Some(error) = source {
        if error.to_string().contains(cause) {
            return;
        }
        source = error.source();
    }
    panic!("missing cause {cause:?}: {error:?}");
}

#[tokio::test]
async fn allocation_diagnostic_identifies_adoption_precheck_before_reservation() {
    let registry = Arc::new(MemoryBackend::new());
    let data = Arc::new(FailingBackend::new());
    let storage = ScopedStorage::new(data.clone(), "acme", "production").unwrap();
    Tier1Writer::new(storage).initialize().await.unwrap();
    let mut allocation = allocation();
    allocation.adopt_existing = true;
    let owner = || {
        CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone()).unwrap()
    };
    data.fail_on_read("tenant=acme/workspace=production/manifests/root.manifest.json");
    let error = owner().provision().await.unwrap_err();
    assert!(registry.list("").await.unwrap().is_empty());
    assert!(owner().open().await.is_err());
    owner().provision().await.unwrap();
    assert!(owner().open().await.is_ok());
    assert_allocation_diagnostic(&error, "validate_existing_catalog", "Injected read failure");
}

#[tokio::test]
async fn allocation_diagnostic_distinguishes_claim_read_from_initialization() {
    for (stage, fault, write) in [
        ("read_identity_claim", IDENTITY_CLAIM, false),
        ("initialize_catalog", "locks/catalog.lock.json", true),
        (
            "validate_pending_adoption",
            CatalogPaths::ROOT_MANIFEST,
            false,
        ),
    ] {
        let registry = Arc::new(FailingBackend::new());
        let data = Arc::new(FailingBackend::new());
        let storage = ScopedStorage::new(data.clone(), "acme", "production").unwrap();
        Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .unwrap();
        let mut before = Vec::new();
        for object in data.list("").await.unwrap() {
            if !object.path.contains("/locks/") {
                let bytes = data.get(&object.path).await.unwrap();
                before.push((object.path, object.version, bytes));
            }
        }
        let mut allocation = allocation();
        allocation.adopt_existing = true;
        let owner = || {
            CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone())
                .unwrap()
        };
        // Retain a pending allocation so a claim-read fault cannot be consumed
        // by the initial preflight HEAD. Retry always uses the same operation.
        data.fail_on_write(&format!(
            "tenant=acme/workspace=production/{IDENTITY_CLAIM}"
        ));
        assert!(owner().provision().await.is_err());
        let path = format!("tenant=acme/workspace=production/{fault}");
        if write {
            data.fail_on_write(&path);
        } else {
            data.fail_on_read(&path);
        }
        let error = owner().provision().await.unwrap_err();
        let record_path = format!("tenant=acme/workspace=production/{ALLOCATION_RECORD}");
        let pending: serde_json::Value =
            serde_json::from_slice(&registry.get(&record_path).await.unwrap()).unwrap();
        assert_eq!(pending["ready"], false);
        assert!(owner().open().await.is_err());
        owner().provision().await.unwrap();
        assert!(owner().open().await.is_ok());
        for (path, version, bytes) in before {
            assert_eq!(data.get(&path).await.unwrap(), bytes, "{stage}: {path}");
            assert_eq!(data.head(&path).await.unwrap().unwrap().version, version);
        }
        assert_allocation_diagnostic(&error, stage, "Injected");
    }
}

#[tokio::test]
async fn allocation_diagnostic_preserves_ready_state_after_validation_failure() {
    let registry = Arc::new(MemoryBackend::new());
    let data = Arc::new(FailingBackend::new());
    let allocation = allocation();
    let owner = || {
        CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone()).unwrap()
    };
    owner().provision().await.unwrap();
    let record_path = format!("tenant=acme/workspace=production/{ALLOCATION_RECORD}");
    let before = registry.head(&record_path).await.unwrap().unwrap();
    data.fail_on_read("tenant=acme/workspace=production/manifests/root.manifest.json");
    let error = owner().provision().await.unwrap_err();
    assert_eq!(
        registry.head(&record_path).await.unwrap().unwrap().version,
        before.version
    );
    owner().provision().await.unwrap();
    assert!(owner().open().await.is_ok());
    assert_allocation_diagnostic(&error, "validate_ready_catalog", "Injected read failure");
}

#[tokio::test]
async fn allocation_survives_complete_catalog_loss() {
    let registry = Arc::new(MemoryBackend::new());
    let data = Arc::new(MemoryBackend::new());
    let allocation = allocation();
    let owner = || {
        CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone()).unwrap()
    };
    assert!(owner().open().await.is_err());
    owner().provision().await.unwrap();
    let checked = owner().open().await.unwrap();
    let scoped = ScopedStorage::new(checked.clone(), "acme", "production").unwrap();
    assert!(Tier1Writer::new(scoped.clone()).initialize().await.is_ok());
    assert!(scoped.delete(IDENTITY_CLAIM).await.is_err());
    assert!(
        checked
            .head("tenant=other/workspace=production/manifests/root.manifest.json")
            .await
            .is_err()
    );
    for object in data.list("").await.unwrap() {
        data.delete(&object.path).await.unwrap();
    }
    assert!(Tier1Writer::new(scoped).initialize().await.is_err());
    assert!(owner().open().await.is_err());
    assert!(owner().provision().await.is_err());
    assert!(data.list("").await.unwrap().is_empty());
    assert_eq!(registry.list("").await.unwrap().len(), 1);
}

#[tokio::test]
async fn allocation_refuses_conflicting_operation_and_wrong_backend() {
    let registry = Arc::new(MemoryBackend::new());
    let data = Arc::new(MemoryBackend::new());
    let allocation = allocation();
    CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone())
        .unwrap()
        .provision()
        .await
        .unwrap();
    let mut other = allocation.clone();
    other.operation_id = uuid::Uuid::new_v4();
    assert!(
        CatalogStorageProvisioner::new(registry.clone(), data, other)
            .unwrap()
            .provision()
            .await
            .is_err()
    );
    let empty = Arc::new(MemoryBackend::new());
    assert!(
        CatalogStorageProvisioner::new(registry, empty.clone(), allocation)
            .unwrap()
            .open()
            .await
            .is_err()
    );
    assert!(empty.list("").await.unwrap().is_empty());
}

#[tokio::test]
async fn allocation_reconciles_lost_reserve_claim_and_completion_responses() {
    for phase in ["reserve", "claim", "complete"] {
        let registry = Arc::new(FailingBackend::new());
        let data = Arc::new(FailingBackend::new());
        let allocation = allocation();
        let owner = || {
            CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone())
                .unwrap()
        };
        let record = format!("tenant=acme/workspace=production/{ALLOCATION_RECORD}");
        let claim = format!("tenant=acme/workspace=production/{IDENTITY_CLAIM}");
        if phase == "complete" {
            data.fail_on_write.write().unwrap().insert(claim.clone());
            assert!(owner().provision().await.is_err());
        }
        if phase == "claim" {
            data.fail_after_write.write().unwrap().insert(claim);
        } else {
            registry.fail_after_write.write().unwrap().insert(record);
        }
        let error = owner().provision().await.unwrap_err();
        owner().provision().await.unwrap();
        assert!(owner().open().await.is_ok(), "{phase}");
        let stage = match phase {
            "reserve" => "reserve_allocation",
            "claim" => "write_identity_claim",
            "complete" => "publish_ready_allocation",
            _ => unreachable!(),
        };
        assert_allocation_diagnostic(&error, stage, "Injected lost write response");
    }
}

#[tokio::test]
async fn allocation_pending_or_missing_external_record_never_serves() {
    let registry = Arc::new(FailingBackend::new());
    let data = Arc::new(FailingBackend::new());
    let allocation = allocation();
    let owner = || {
        CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone()).unwrap()
    };
    data.fail_on_write
        .write()
        .unwrap()
        .insert(format!("tenant=acme/workspace=production/{IDENTITY_CLAIM}"));
    assert!(owner().provision().await.is_err());
    assert!(owner().open().await.is_err());
    owner().provision().await.unwrap();
    let checked = owner().open().await.unwrap();
    registry
        .delete(&format!(
            "tenant=acme/workspace=production/{ALLOCATION_RECORD}"
        ))
        .await
        .unwrap();
    assert!(
        checked
            .get("tenant=acme/workspace=production/manifests/root.manifest.json")
            .await
            .is_err()
    );
    assert!(owner().provision().await.is_err());
}

#[tokio::test]
async fn allocation_enrollment_preserves_existing_heads() {
    let registry = Arc::new(MemoryBackend::new());
    let data = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(data.clone(), "acme", "production").unwrap();
    Tier1Writer::new(storage.clone())
        .initialize()
        .await
        .unwrap();
    let before = storage.get_raw(CatalogPaths::ROOT_MANIFEST).await.unwrap();
    let mut allocation = allocation();
    assert!(
        CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone())
            .unwrap()
            .provision()
            .await
            .is_err()
    );
    allocation.adopt_existing = true;
    CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone())
        .unwrap()
        .provision()
        .await
        .unwrap();
    assert_eq!(
        storage.get_raw(CatalogPaths::ROOT_MANIFEST).await.unwrap(),
        before
    );
    assert!(
        CatalogStorageProvisioner::new(registry, data, allocation)
            .unwrap()
            .open()
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn allocation_pending_adoption_refuses_lost_original_state() {
    let registry = Arc::new(FailingBackend::new());
    let data = Arc::new(MemoryBackend::new());
    let scoped = ScopedStorage::new(data.clone(), "acme", "production").unwrap();
    Tier1Writer::new(scoped).initialize().await.unwrap();
    let mut allocation = allocation();
    allocation.adopt_existing = true;
    let owner = || {
        CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone()).unwrap()
    };
    registry.fail_after_write.write().unwrap().insert(format!(
        "tenant=acme/workspace=production/{ALLOCATION_RECORD}"
    ));
    assert!(owner().provision().await.is_err());
    for object in data.list("").await.unwrap() {
        data.delete(&object.path).await.unwrap();
    }
    assert!(owner().provision().await.is_err());
    assert!(owner().open().await.is_err());
    assert!(data.list("").await.unwrap().is_empty());
}

#[tokio::test]
async fn allocation_rejects_corrupt_claim_and_unavailable_registry() {
    for bytes in [
        Bytes::from_static(b"invalid"),
        Bytes::from(vec![b' '; 4097]),
    ] {
        let registry = Arc::new(FailingBackend::new());
        let data = Arc::new(MemoryBackend::new());
        let allocation = allocation();
        let owner = || {
            CatalogStorageProvisioner::new(registry.clone(), data.clone(), allocation.clone())
                .unwrap()
        };
        owner().provision().await.unwrap();
        let checked = owner().open().await.unwrap();
        let root = "tenant=acme/workspace=production/manifests/root.manifest.json";
        assert!(checked.head(root).await.is_ok());
        registry.fail_on_read(&format!(
            "tenant=acme/workspace=production/{ALLOCATION_RECORD}"
        ));
        let uncommitted = "tenant=acme/workspace=production/ledger/catalog/uncommitted.json";
        assert!(
            checked
                .put(uncommitted, Bytes::new(), WritePrecondition::DoesNotExist)
                .await
                .is_err()
        );
        assert!(data.head(uncommitted).await.unwrap().is_none());
        assert!(
            checked
                .head("tenant=acme/workspace=production-other/x")
                .await
                .is_err()
        );
        assert!(
            checked
                .head("tenant=acme/workspace=production/../x")
                .await
                .is_err()
        );
        let claim = format!("tenant=acme/workspace=production/{IDENTITY_CLAIM}");
        assert!(
            checked
                .put(&claim, bytes.clone(), WritePrecondition::None)
                .await
                .is_err()
        );
        data.put(&claim, bytes, WritePrecondition::None)
            .await
            .unwrap();
        assert!(checked.head(root).await.is_err());
        assert!(owner().open().await.is_err());
        assert!(owner().provision().await.is_err());
        registry.fail_all();
        assert!(checked.head(root).await.is_err());
        assert!(owner().open().await.is_err());
    }
}

// ============================================================================
// FailingBackend - Configurable failure injection
// ============================================================================

/// Backend wrapper that injects failures at configurable paths.
///
/// Used for testing crash recovery and atomic publish guarantees.
#[derive(Debug)]
pub struct FailingBackend {
    inner: MemoryBackend,
    /// Paths that should fail on next write (exact match).
    fail_on_write: Arc<RwLock<HashSet<String>>>,
    /// Paths whose next successful write loses its response.
    fail_after_write: Arc<RwLock<HashSet<String>>>,
    /// Paths that should return a synthetic precondition failure on next write.
    fail_precondition_on_write: Arc<RwLock<HashSet<String>>>,
    /// Paths that should fail on next read (exact match).
    fail_on_read: Arc<RwLock<HashSet<String>>>,
    /// If true, fail all operations (simulates total backend failure).
    fail_all: AtomicBool,
    /// Simulates a role without prefix-list permission.
    deny_list: AtomicBool,
}

impl FailingBackend {
    /// Creates a new `FailingBackend` wrapping an empty `MemoryBackend`.
    pub fn new() -> Self {
        Self {
            inner: MemoryBackend::new(),
            fail_on_write: Arc::new(RwLock::new(HashSet::new())),
            fail_after_write: Arc::new(RwLock::new(HashSet::new())),
            fail_precondition_on_write: Arc::new(RwLock::new(HashSet::new())),
            fail_on_read: Arc::new(RwLock::new(HashSet::new())),
            fail_all: AtomicBool::new(false),
            deny_list: AtomicBool::new(false),
        }
    }

    /// Configure the backend to fail writes to the specified path.
    ///
    /// The failure is consumed after one use (single-shot).
    pub fn fail_on_write(&self, path: &str) {
        self.fail_on_write.write().unwrap().insert(path.to_string());
    }

    /// Configure the backend to return a single-shot precondition failure.
    pub fn fail_precondition_on_write(&self, path: &str) {
        self.fail_precondition_on_write
            .write()
            .unwrap()
            .insert(path.to_string());
    }

    /// Configure the backend to fail reads from the specified path.
    pub fn fail_on_read(&self, path: &str) {
        self.fail_on_read.write().unwrap().insert(path.to_string());
    }

    /// Configure the backend to fail all operations.
    pub fn fail_all(&self) {
        self.fail_all.store(true, Ordering::SeqCst);
    }

    /// Check if a write should fail (and consume the failure if so).
    fn should_fail_write(&self, path: &str) -> bool {
        if self.fail_all.load(Ordering::SeqCst) {
            return true;
        }
        self.fail_on_write.write().unwrap().remove(path)
    }

    /// Check if a write should return a precondition failure.
    fn should_fail_precondition_write(&self, path: &str) -> bool {
        if self.fail_all.load(Ordering::SeqCst) {
            return false;
        }
        self.fail_precondition_on_write
            .write()
            .unwrap()
            .remove(path)
    }

    /// Check if a read should fail (and consume the failure if so).
    fn should_fail_read(&self, path: &str) -> bool {
        if self.fail_all.load(Ordering::SeqCst) {
            return true;
        }
        self.fail_on_read.write().unwrap().remove(path)
    }
}

impl Default for FailingBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl StorageBackend for FailingBackend {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        if self.should_fail_read(path) {
            return Err(CoreError::Storage {
                message: format!("Injected read failure: {path}"),
                source: None,
            });
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        if self.should_fail_read(path) {
            return Err(CoreError::Storage {
                message: format!("Injected read failure: {path}"),
                source: None,
            });
        }
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        if self.should_fail_write(path) {
            return Err(CoreError::Storage {
                message: format!("Injected write failure: {path}"),
                source: None,
            });
        }
        if self.should_fail_precondition_write(path) {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let current_version = self
                .inner
                .head(path)
                .await?
                .map_or_else(|| "0".to_string(), |meta| meta.version);
            return Ok(WriteResult::PreconditionFailed { current_version });
        }
        let result = self.inner.put(path, data, precondition).await?;
        if matches!(result, WriteResult::Success { .. })
            && self.fail_after_write.write().unwrap().remove(path)
        {
            return Err(CoreError::Storage {
                message: format!("Injected lost write response: {path}"),
                source: None,
            });
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        if self.should_fail_write(path) {
            return Err(CoreError::Storage {
                message: format!("Injected delete failure: {path}"),
                source: None,
            });
        }
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> CoreResult<Vec<ObjectMeta>> {
        if self.fail_all.load(Ordering::SeqCst) || self.deny_list.load(Ordering::SeqCst) {
            return Err(CoreError::Storage {
                message: format!("Injected list failure: {prefix}"),
                source: None,
            });
        }
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        if self.should_fail_read(path) {
            return Err(CoreError::Storage {
                message: format!("Injected head failure: {path}"),
                source: None,
            });
        }
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Build the scoped path for a tenant/workspace.
fn scoped_path(tenant: &str, workspace: &str, path: &str) -> String {
    format!("tenant={tenant}/workspace={workspace}/{path}")
}

/// Read the catalog manifest version from storage.
async fn read_catalog_manifest_version(storage: &ScopedStorage) -> u64 {
    read_catalog_manifest(storage).await.snapshot_version
}

/// Read the visible catalog manifest from storage.
async fn read_catalog_manifest(storage: &ScopedStorage) -> CatalogDomainManifest {
    let root_bytes = storage
        .get_raw("manifests/root.manifest.json")
        .await
        .expect("read root manifest");
    let mut root: RootManifest = serde_json::from_slice(&root_bytes).expect("parse root manifest");
    root.normalize_paths();

    let catalog_bytes = match storage.get_raw("manifests/catalog.pointer.json").await {
        Ok(pointer_bytes) => {
            let pointer: DomainManifestPointer =
                serde_json::from_slice(&pointer_bytes).expect("parse catalog pointer");
            storage
                .get_raw(&pointer.manifest_path)
                .await
                .expect("read pointed catalog manifest")
        }
        Err(_) => storage
            .get_raw(&root.catalog_manifest_path)
            .await
            .expect("read catalog manifest"),
    };
    serde_json::from_slice(&catalog_bytes).expect("parse catalog manifest")
}

/// List all files under a prefix in the storage.
async fn list_files_under(storage: &ScopedStorage, prefix: &str) -> Vec<String> {
    storage
        .list(prefix)
        .await
        .expect("list objects")
        .into_iter()
        .map(|p| p.to_string())
        .collect()
}

// Test constants
const TEST_TENANT: &str = "test-tenant";
const TEST_WORKSPACE: &str = "test-workspace";

// ============================================================================
// Failure Injection Tests
// ============================================================================

/// Test that a CAS failure during manifest update leaves snapshot invisible.
///
/// Scenario:
/// 1. Initialize catalog (creates v0 manifest)
/// 2. Configure backend to fail on manifest write
/// 3. Attempt `create_namespace` (writes snapshot, then fails on CAS)
/// 4. Verify: manifest still shows old version (snapshot invisible)
/// 5. Verify: orphaned snapshot files may exist (GC will clean)
#[tokio::test]
async fn tier1_crash_between_snapshot_and_cas() {
    let backend = Arc::new(FailingBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);

    // Initialize catalog (this should succeed)
    writer
        .initialize()
        .await
        .expect("initialize should succeed");

    // Get initial manifest version
    let initial_version = read_catalog_manifest_version(&storage).await;

    // Configure failure on the catalog manifest CAS (using scoped path)
    let manifest_path = scoped_path(
        TEST_TENANT,
        TEST_WORKSPACE,
        "manifests/catalog.pointer.json",
    );
    backend.fail_on_write(&manifest_path);

    // Attempt to create namespace (should fail during CAS)
    let result = writer
        .create_namespace("test-namespace", Some("Test"), WriteOptions::default())
        .await;

    // The operation should fail
    assert!(
        result.is_err(),
        "create_namespace should fail due to injected CAS failure"
    );

    // CRITICAL INVARIANT: Manifest should NOT have been updated
    // (snapshot should be invisible)
    let final_version = read_catalog_manifest_version(&storage).await;
    assert_eq!(
        initial_version, final_version,
        "Manifest version should NOT change after failed CAS. \
         Initial: {initial_version}, Final: {final_version}. Snapshot must remain invisible."
    );

    // Verify: orphaned snapshot files MAY exist (they will be GC'd later)
    // This is acceptable - the key invariant is that they're not visible via manifest
    let snapshots = list_files_under(&storage, "snapshots/catalog/").await;
    assert!(
        !snapshots.is_empty(),
        "Expected orphaned snapshot files after failed CAS"
    );
}

/// Test that read operations don't see uncommitted state.
#[tokio::test]
async fn tier1_reader_sees_only_committed_state() {
    let backend = Arc::new(FailingBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);

    // Initialize
    writer.initialize().await.expect("initialize");

    // Create a namespace successfully
    writer
        .create_namespace("committed-ns", None, WriteOptions::default())
        .await
        .expect("create namespace");

    // Configure failure for next namespace creation (using scoped path)
    let manifest_path = scoped_path(
        TEST_TENANT,
        TEST_WORKSPACE,
        "manifests/catalog.pointer.json",
    );
    backend.fail_on_write(&manifest_path);

    // Attempt another namespace creation (will fail)
    let result = writer
        .create_namespace("uncommitted-ns", None, WriteOptions::default())
        .await;
    assert!(
        result.is_err(),
        "Second create_namespace should fail due to injected CAS failure"
    );

    // Create a reader to verify state
    let reader = arco_catalog::CatalogReader::new(storage);

    // Reader should see only the committed namespace
    let namespaces = reader.list_namespaces().await.expect("list namespaces");
    assert_eq!(
        namespaces.len(),
        1,
        "Reader should see exactly 1 committed namespace"
    );
    let first = namespaces.first().expect("committed namespace");
    assert_eq!(first.name, "committed-ns");

    // Uncommitted namespace should NOT be visible
    let uncommitted = reader.get_namespace("uncommitted-ns").await;
    assert!(
        uncommitted.is_err() || uncommitted.unwrap().is_none(),
        "Uncommitted namespace should not be visible"
    );
}

/// Test that same-head retries keep `commits.parquet` aligned with the visible head.
#[tokio::test]
async fn tier1_retry_keeps_visible_commit_projection_in_sync() {
    let backend = Arc::new(FailingBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);

    writer.initialize().await.expect("initialize");
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await
        .expect("create default catalog");

    let first_snapshot_manifest = scoped_path(
        TEST_TENANT,
        TEST_WORKSPACE,
        "manifests/catalog/00000000000000000002.json",
    );
    backend.fail_precondition_on_write(&first_snapshot_manifest);

    let commit = writer
        .create_namespace_transaction("retry-safe", None, WriteOptions::default())
        .await
        .expect("create namespace transaction after retry");

    let pointer_bytes = storage
        .get_raw("manifests/catalog.pointer.json")
        .await
        .expect("catalog pointer bytes");
    let pointer: DomainManifestPointer =
        serde_json::from_slice(&pointer_bytes).expect("parse catalog pointer");
    let manifest_bytes = storage
        .get_raw(&pointer.manifest_path)
        .await
        .expect("catalog manifest bytes");
    let manifest: CatalogDomainManifest =
        serde_json::from_slice(&manifest_bytes).expect("parse catalog manifest");
    let commits_path = StateKey::snapshot_file_in_dir(&manifest.snapshot_path, "commits.parquet");
    let commits_bytes = storage
        .get_raw(commits_path.as_ref())
        .await
        .expect("catalog commits bytes");
    let commit_rows = arco_catalog::parquet_util::read_commits(&commits_bytes)
        .expect("parse catalog commits parquet");
    let latest = commit_rows
        .last()
        .expect("latest visible commit row must exist");

    assert_eq!(latest.commit_ulid, commit.commit_id);
    assert_eq!(
        latest.commit_ulid,
        manifest.last_commit_id.expect("manifest commit id")
    );
    assert_eq!(latest.published_at, manifest.updated_at.timestamp_millis());
}

/// A transient catalogs projection read failure must fail compaction closed.
///
/// Treating every read error as "catalogs.parquet is absent" publishes a new
/// snapshot with the complete catalog set silently erased. Only a genuine
/// not-found response is compatible with snapshots created before the catalog
/// projection existed.
#[tokio::test]
async fn tier1_catalog_projection_read_failure_preserves_visible_catalogs() {
    let backend = Arc::new(FailingBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);

    writer.initialize().await.expect("initialize");
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await
        .expect("create default catalog");

    let visible_before = read_catalog_manifest(&storage).await;
    let catalogs_path =
        StateKey::snapshot_file_in_dir(&visible_before.snapshot_path, "catalogs.parquet");
    backend.fail_on_read(&scoped_path(
        TEST_TENANT,
        TEST_WORKSPACE,
        catalogs_path.as_ref(),
    ));

    let result = writer
        .create_catalog("must-not-publish", None, WriteOptions::default())
        .await;
    assert!(
        result
            .as_ref()
            .is_err_and(|error| error.to_string().contains("Injected read failure")),
        "compaction must surface the transient catalogs projection read error, got {result:?}"
    );

    let visible_after = read_catalog_manifest(&storage).await;
    assert_eq!(
        visible_after.manifest_id, visible_before.manifest_id,
        "the visible manifest must not advance after the projection read fails"
    );
    assert_eq!(
        visible_after.snapshot_path, visible_before.snapshot_path,
        "the visible snapshot must remain unchanged"
    );

    let reader = arco_catalog::CatalogReader::new(storage);
    let catalogs = reader.list_catalogs().await.expect("list catalogs");
    assert_eq!(
        catalogs.len(),
        1,
        "the committed catalog must remain visible"
    );
    assert_eq!(catalogs[0].name, "default");
}

/// Known-key storage permissions suffice for provisioning and recovery refusal.
#[tokio::test]
async fn tier1_initialize_does_not_require_list_permission() {
    let backend = Arc::new(FailingBackend::new());
    backend.deny_list.store(true, Ordering::SeqCst);
    let storage = ScopedStorage::new(backend, TEST_TENANT, TEST_WORKSPACE).expect("scope");
    let writer = CatalogWriter::new(storage.clone());
    writer.initialize().await.expect("provision without LIST");
    writer.initialize().await.expect("open without LIST");
    storage
        .delete(CatalogPaths::BOOTSTRAP)
        .await
        .expect("simulate legacy catalog");
    writer.initialize().await.expect("adopt without LIST");
    storage
        .delete(CatalogPaths::BOOTSTRAP)
        .await
        .expect("remove marker");
    storage
        .delete(CatalogPaths::ROOT_MANIFEST)
        .await
        .expect("remove root");
    assert!(matches!(
        writer.initialize().await,
        Err(arco_catalog::CatalogError::InvariantViolation { .. })
    ));
    assert!(
        storage
            .head_raw(CatalogPaths::ROOT_MANIFEST)
            .await
            .expect("head")
            .is_none()
    );
}

/// Every interrupted scaffolding write can be resumed by a new writer.
#[tokio::test]
async fn tier1_initialize_resumes_interrupted_provisioning() {
    let mut paths = vec![
        CatalogPaths::BOOTSTRAP.to_string(),
        CatalogPaths::ROOT_MANIFEST.to_string(),
        CatalogPaths::domain_manifest(CatalogDomain::Executions),
    ];
    for domain in [
        CatalogDomain::Catalog,
        CatalogDomain::Lineage,
        CatalogDomain::Search,
    ] {
        paths.push(CatalogPaths::domain_manifest_pointer(domain));
        paths.push(CatalogPaths::domain_manifest_snapshot(
            domain,
            arco_catalog::manifest::INITIAL_MANIFEST_ID,
        ));
    }
    for path in paths {
        let backend = Arc::new(FailingBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scope");
        backend.fail_on_write(&scoped_path(TEST_TENANT, TEST_WORKSPACE, &path));
        assert!(
            CatalogWriter::new(storage.clone())
                .initialize()
                .await
                .is_err(),
            "expected failure at {path}"
        );

        CatalogWriter::new(storage.clone())
            .initialize()
            .await
            .expect("resume with a new writer");
        let manifest = Tier1Writer::new(storage.clone())
            .read_manifest()
            .await
            .expect("complete catalog");
        assert_eq!(manifest.catalog.snapshot_version, 0);
        assert_eq!(
            storage
                .get_raw(CatalogPaths::BOOTSTRAP)
                .await
                .expect("bootstrap")
                .as_ref(),
            b"\"initialized\""
        );
    }
}

/// Completion errors, conflicts, and lost responses never authorize a fresh bootstrap.
#[tokio::test]
async fn tier1_initialize_reconciles_completion_failures() {
    for fault in ["error", "conflict", "lost_response"] {
        let backend = Arc::new(FailingBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scope");
        backend.fail_on_write(&scoped_path(
            TEST_TENANT,
            TEST_WORKSPACE,
            CatalogPaths::ROOT_MANIFEST,
        ));
        assert!(
            CatalogWriter::new(storage.clone())
                .initialize()
                .await
                .is_err()
        );
        let marker_path = scoped_path(TEST_TENANT, TEST_WORKSPACE, CatalogPaths::BOOTSTRAP);
        match fault {
            "error" => backend.fail_on_write(&marker_path),
            "conflict" => backend.fail_precondition_on_write(&marker_path),
            _ => {
                backend
                    .fail_after_write
                    .write()
                    .unwrap()
                    .insert(marker_path);
            }
        }
        assert!(
            CatalogWriter::new(storage.clone())
                .initialize()
                .await
                .is_err()
        );
        let pointer_path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
        let pointer = storage.get_raw(&pointer_path).await.expect("pointer");
        CatalogWriter::new(storage.clone())
            .initialize()
            .await
            .expect("reconcile completion");
        assert_eq!(
            storage.get_raw(&pointer_path).await.expect("pointer"),
            pointer
        );
        Tier1Writer::new(storage)
            .read_manifest()
            .await
            .expect("complete catalog");
    }
}

/// A transient read failure must not turn an initialized catalog into empty state.
#[tokio::test]
async fn tier1_initialize_preserves_state_on_read_failure() {
    let backend = Arc::new(FailingBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scope");
    let writer = CatalogWriter::new(storage.clone());
    writer.initialize().await.expect("initialize");
    let root = storage
        .get_raw(CatalogPaths::ROOT_MANIFEST)
        .await
        .expect("root");
    for path in [
        CatalogPaths::BOOTSTRAP.to_string(),
        CatalogPaths::ROOT_MANIFEST.to_string(),
        CatalogPaths::domain_manifest_pointer(CatalogDomain::Lineage),
    ] {
        backend.fail_on_read(&scoped_path(TEST_TENANT, TEST_WORKSPACE, &path));
        assert!(matches!(
            writer.initialize().await,
            Err(arco_catalog::CatalogError::Storage { .. })
        ));
        assert_eq!(
            storage
                .get_raw(CatalogPaths::ROOT_MANIFEST)
                .await
                .expect("root"),
            root
        );
        writer.initialize().await.expect("retry read");

        let before = backend.list("").await.expect("inventory");
        backend.fail_on_read(&scoped_path(TEST_TENANT, TEST_WORKSPACE, &path));
        let open = || {
            arco_catalog::CatalogAuthority::legacy(
                storage.clone(),
                Arc::new(Tier1Compactor::new(storage.clone())),
            )
        };
        assert!(
            open().await.is_err(),
            "authority must refuse read failure at {path}"
        );
        let after = backend.list("").await.expect("inventory");
        assert_eq!(
            before
                .iter()
                .map(|o| (&o.path, &o.version))
                .collect::<Vec<_>>(),
            after
                .iter()
                .map(|o| (&o.path, &o.version))
                .collect::<Vec<_>>(),
            "authority refusal must not mutate storage"
        );
        assert!(open().await.is_ok(), "fresh retry recovers");
    }
}

/// Test idempotent initialization survives backend hiccups.
#[tokio::test]
async fn tier1_initialize_idempotent_after_failure() {
    let backend = Arc::new(FailingBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);

    // First initialization succeeds
    writer.initialize().await.expect("first init");

    // Second initialization (idempotent) should also succeed
    writer.initialize().await.expect("second init (idempotent)");

    // Configure temporary failure (using scoped path)
    let manifest_path = scoped_path(
        TEST_TENANT,
        TEST_WORKSPACE,
        "manifests/catalog.manifest.json",
    );
    backend.fail_on_write(&manifest_path);

    // Third init with failure should not corrupt state
    // (because it checks if already initialized first)
    let result = writer.initialize().await;
    // This might succeed (already initialized) or fail (backend error)
    // Either way, state should be consistent
    let _ = result;

    // Remove failure and verify state is still good
    let reader = arco_catalog::CatalogReader::new(storage);
    let freshness = reader.get_freshness(CatalogDomain::Catalog).await;
    assert!(
        freshness.is_ok(),
        "Catalog should be readable after init failures"
    );
}

/// Test that lock acquisition failure is handled gracefully.
#[tokio::test]
async fn tier1_lock_failure_does_not_corrupt_state() {
    let backend = Arc::new(FailingBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);

    // Initialize
    writer.initialize().await.expect("initialize");

    // Configure failure on lock file write (using scoped path)
    let lock_path = scoped_path(TEST_TENANT, TEST_WORKSPACE, "locks/catalog.lock.json");
    backend.fail_on_write(&lock_path);

    // Attempt operation - should fail during lock acquisition
    let result = writer
        .create_namespace("test", None, WriteOptions::default())
        .await;

    assert!(result.is_err(), "Should fail when lock cannot be acquired");

    // State should remain consistent - no partial changes
    let reader = arco_catalog::CatalogReader::new(storage);
    let namespaces = reader.list_namespaces().await.expect("list");
    assert!(
        namespaces.is_empty(),
        "No namespaces should exist after failed lock"
    );
}

/// Adversarial regression for the crashed-attempt-directory wedge (#368).
///
/// Scenario:
/// 1. Commit one namespace normally (visible head advances).
/// 2. Crash the next DDL after the snapshot attempt directory is fully written
///    but before the immutable manifest JSON is put (single-shot write failure
///    on the manifest path simulates the process dying in that window).
/// 3. A fresh writer/compactor (simulating a restarted process, which loses the
///    in-memory `reserved_commit` and mints a fresh commit ULID) must be able
///    to commit subsequent DDL: the crashed attempt's immutable snapshot files
///    must never collide with the new attempt.
/// 4. No committed state may be lost.
#[tokio::test]
async fn tier1_crashed_attempt_directory_does_not_wedge_subsequent_ddl() {
    let backend = Arc::new(FailingBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);

    writer.initialize().await.expect("initialize");
    writer
        .create_namespace("committed-before-crash", None, WriteOptions::default())
        .await
        .expect("first namespace commit");
    let committed_version = read_catalog_manifest_version(&storage).await;

    // The next compaction will claim manifest id ...0003. Fail its immutable
    // manifest JSON put: the snapshot attempt directory is already fully
    // written at that point, which is exactly the crash window.
    let crashed_manifest_path = scoped_path(
        TEST_TENANT,
        TEST_WORKSPACE,
        "manifests/catalog/00000000000000000003.json",
    );
    backend.fail_on_write(&crashed_manifest_path);

    let crashed = writer
        .create_namespace("crashed-ddl", None, WriteOptions::default())
        .await;
    assert!(
        crashed.is_err(),
        "create_namespace must fail when the manifest put is injected to fail"
    );

    // The poison artifact exists: snapshot files above the visible head.
    let orphaned_attempt_files = list_files_under(
        &storage,
        &format!("snapshots/catalog/v{}/", committed_version + 1),
    )
    .await;
    assert!(
        !orphaned_attempt_files.is_empty(),
        "crashed attempt must leave snapshot files above the visible head"
    );

    // A restarted process starts with a fresh writer and compactor (no
    // in-memory reserved commit). Subsequent DDL must commit.
    let restarted_compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let restarted_writer =
        CatalogWriter::new(storage.clone()).with_sync_compactor(restarted_compactor);
    restarted_writer
        .create_namespace("after-crash", None, WriteOptions::default())
        .await
        .expect("DDL after a crashed attempt must succeed, not wedge permanently");
    restarted_writer
        .create_namespace("after-crash-2", None, WriteOptions::default())
        .await
        .expect("further DDL must also succeed");

    // No committed state was lost, and the new commits are visible.
    let reader = arco_catalog::CatalogReader::new(storage.clone());
    let namespaces = reader.list_namespaces().await.expect("list namespaces");
    let names: Vec<&str> = namespaces.iter().map(|n| n.name.as_str()).collect();
    assert!(
        names.contains(&"committed-before-crash"),
        "previously committed namespace must survive: {names:?}"
    );
    assert!(
        names.contains(&"after-crash") && names.contains(&"after-crash-2"),
        "post-crash namespaces must be visible: {names:?}"
    );

    let final_version = read_catalog_manifest_version(&storage).await;
    assert!(
        final_version > committed_version,
        "visible head must advance past the crashed attempt \
         (committed: {committed_version}, final: {final_version})"
    );
}

/// Test that visible sync compaction no longer writes the legacy mutable manifest mirror.
#[tokio::test]
async fn sync_compact_does_not_create_legacy_manifest_mirror_or_report_repair_pending() {
    let backend = Arc::new(MemoryBackend::new());
    let storage =
        ScopedStorage::new(backend.clone(), TEST_TENANT, TEST_WORKSPACE).expect("scoped storage");
    let tier1_writer = Tier1Writer::new(storage.clone());
    tier1_writer.initialize().await.expect("initialize");

    let guard = tier1_writer
        .acquire_lock(Duration::from_secs(30), 1)
        .await
        .expect("catalog lock");

    let namespace = NamespaceRecord {
        id: "018f0000-0000-7000-8000-000000000001".to_string(),
        catalog_id: None,
        name: "repair-pending-ns".to_string(),
        description: Some("repair pending".to_string()),
        properties_json: None,
        storage_root: None,
        created_at: 1_710_000_000_000,
        updated_at: 1_710_000_000_000,
        owner_principal_id: None,
    };
    let event = CatalogDdlEvent::NamespaceCreated { namespace };
    let event_id = tier1_writer
        .append_ledger_event(&guard, CatalogDomain::Catalog, &event, "test")
        .await
        .expect("append event");
    let event_path = format!("ledger/catalog/{event_id}.json");

    let compactor = Tier1Compactor::new(storage.clone());
    let result = compactor
        .sync_compact(
            "catalog",
            vec![event_path],
            guard.fencing_token().sequence(),
        )
        .await;

    guard.release().await.expect("release catalog lock");
    let result = result.expect("sync compact should succeed");

    assert!(
        !result.repair_pending,
        "removed legacy side effects must not surface repair_pending"
    );
    assert!(
        storage
            .head_raw("manifests/catalog.manifest.json")
            .await
            .expect("head legacy manifest")
            .is_none(),
        "legacy mutable catalog manifest should not be created"
    );
    assert!(
        storage
            .head_raw(&format!("commits/catalog/{}.json", result.commit_ulid))
            .await
            .expect("head catalog commit record")
            .is_none(),
        "legacy catalog commit record should not be created"
    );

    let reader = arco_catalog::CatalogReader::new(storage);
    let namespace = reader
        .get_namespace("repair-pending-ns")
        .await
        .expect("read namespace")
        .expect("namespace visible");
    assert_eq!(namespace.name, "repair-pending-ns");
}

// ============================================================================
// FailingBackend Unit Tests
// ============================================================================

#[tokio::test]
async fn failing_backend_single_shot_failure() {
    let backend = FailingBackend::new();

    // Configure single-shot failure
    backend.fail_on_write("test.txt");

    // First write fails
    let result = backend
        .put("test.txt", Bytes::from("data"), WritePrecondition::None)
        .await;
    assert!(result.is_err(), "First write should fail");

    // Second write succeeds (failure consumed)
    let result = backend
        .put("test.txt", Bytes::from("data"), WritePrecondition::None)
        .await;
    assert!(result.is_ok(), "Second write should succeed");
}

#[tokio::test]
async fn failing_backend_fail_all_mode() {
    let backend = FailingBackend::new();

    // Write some data first
    backend
        .put("test.txt", Bytes::from("data"), WritePrecondition::None)
        .await
        .expect("initial write");

    // Enable fail-all mode
    backend.fail_all();

    // All operations fail
    assert!(backend.get("test.txt").await.is_err());
    assert!(backend.list("").await.is_err());
    assert!(
        backend
            .put("new.txt", Bytes::from("x"), WritePrecondition::None)
            .await
            .is_err()
    );
}
