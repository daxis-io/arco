//! Reads current manifest heads and retention evidence for catalog repair.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};

use arco_core::scoped_storage::ScopedStorage;
use arco_core::{CatalogDomain, CatalogPaths, RootStorage};

use crate::error::{CatalogError, Result};
#[cfg(test)]
use crate::gc::reachability::sha256_digest;
use crate::gc::reachability::{
    ProtectionSet, ReachabilityInventory, build_protection_set, export_record_path,
    load_selected_retention_pin, snapshot_record_path, validate_inventory_path,
};
#[cfg(test)]
use crate::gc::reachability::{pin_latest_path, pin_revision_path};
use crate::managed_delta_holds::load::load_hold_set;
use crate::managed_delta_holds::time::{ClockReading, current_reading};
use crate::manifest::{
    CatalogDomainManifest, DomainManifestPointer, ExecutionsManifest, LineageManifest,
    RootManifest, SearchManifest,
};
use crate::workspace_io_budget::WorkspaceIoBudget;
use crate::workspace_snapshot::{
    RetentionStatus, RetentionTarget, decode_export_manifest, decode_workspace_snapshot,
};

/// Loads current manifest heads and validated retention pins for catalog repair.
///
/// # Errors
///
/// Returns an error when required manifests or retention evidence cannot be read
/// or validated.
pub async fn load_protection_set(
    storage: &ScopedStorage,
    now: DateTime<Utc>,
) -> Result<ProtectionSet> {
    load_protection_set_at(storage, now, current_reading()).await
}

/// Like [`load_protection_set`], with a monitored clock for the deadlines of holds.
pub(crate) async fn load_protection_set_at(
    storage: &ScopedStorage,
    now: DateTime<Utc>,
    clock: Option<ClockReading>,
) -> Result<ProtectionSet> {
    let hold_set = load_hold_set(storage, &mut WorkspaceIoBudget::new()).await?;
    let retention = RootStorage::from(storage.clone());
    let current_heads = get_referenced_snapshots(storage)
        .await?
        .into_iter()
        .collect();
    let mut pin_objects = retention
        .list_meta("retention/pins/")
        .await
        .map_err(|error| CatalogError::Storage {
            message: format!("failed to list retention pin selectors: {error}"),
        })?;
    pin_objects.sort_by(|left, right| left.path.as_str().cmp(right.path.as_str()));

    let mut selected_pins = Vec::new();
    for object in pin_objects {
        let path = object.path.as_str();
        if !path.ends_with("/latest.json") {
            continue;
        }
        let Some(pin_id) = path
            .strip_prefix("retention/pins/")
            .and_then(|value| value.strip_suffix("/latest.json"))
        else {
            return Err(CatalogError::Validation {
                message: "retention pin selector path is not canonical".to_string(),
            });
        };
        selected_pins.push(load_selected_retention_pin(&retention, pin_id).await?);
    }

    // No retained target is read until every selected pin has passed full
    // selector, raw-byte digest, predecessor-chain, and transition validation.
    let mut snapshots = Vec::new();
    let mut exports = Vec::new();
    let mut loaded_targets = BTreeSet::new();
    let mut delta_paths = match &hold_set {
        Some(hold_set) => hold_set.protected_paths(clock, storage)?,
        None => BTreeSet::new(),
    };
    for selected in &selected_pins {
        let target = selected.latest_revision()?.target().clone();
        if selected.status_at(now)? != RetentionStatus::Active
            || (!matches!(target, RetentionTarget::ManagedDeltaSnapshot { .. })
                && !loaded_targets.insert(target.id().to_string()))
        {
            continue;
        }
        match &target {
            RetentionTarget::Snapshot(snapshot_id) => {
                let snapshot_path = snapshot_record_path(snapshot_id)?;
                let bytes = retention.get_raw(&snapshot_path).await?;
                snapshots.push(decode_workspace_snapshot(&bytes)?);
            }
            RetentionTarget::Export(export_id) => {
                let export_path = export_record_path(export_id)?;
                let bytes = retention.get_raw(&export_path).await?;
                exports.push(decode_export_manifest(&bytes)?);
            }
            RetentionTarget::ManagedDeltaSnapshot { .. } => {
                let (paths, _) = crate::managed_delta_snapshot::protection(
                    storage,
                    selected.initial_revision()?,
                    selected.latest_revision()?,
                    &mut WorkspaceIoBudget::new(),
                )
                .await?;
                delta_paths.extend(paths);
            }
            #[cfg(feature = "experimental-indexed-capture")]
            RetentionTarget::ExperimentalIndexedCapture(_) => {
                let root = crate::state_store::indexed_capture::protection::retention_root(
                    &retention, selected,
                )
                .await?;
                delta_paths.extend(root.required_paths);
            }
            RetentionTarget::Maintenance(id) => {
                // Validate control closures for fail-closed repair without
                // adding their paths to the legacy protection set.
                crate::state_store::control_mvp::maintenance::retention_root(
                    &retention, id, selected,
                )
                .await?;
            }
        }
    }

    let mut protection = build_protection_set(
        now,
        ReachabilityInventory {
            current_heads,
            snapshots,
            exports,
            selected_pins,
        },
    )?;
    for path in delta_paths {
        protection.protect_exact(path);
    }
    Ok(protection)
}

/// Gets all snapshot paths referenced by current manifests.
async fn get_referenced_snapshots(storage: &ScopedStorage) -> Result<BTreeSet<String>> {
    let mut referenced = BTreeSet::new();

    // Read root manifest to find domain manifests
    let root = read_root_manifest(storage).await?;
    let catalog_manifest_path =
        current_tier1_manifest_path(storage, CatalogDomain::Catalog).await?;
    let lineage_manifest_path =
        current_tier1_manifest_path(storage, CatalogDomain::Lineage).await?;
    let search_manifest_path = current_tier1_manifest_path(storage, CatalogDomain::Search).await?;

    // Catalog domain
    let manifest = read_catalog_manifest(storage, &catalog_manifest_path).await?;
    if let Some(path) = selected_manifest_snapshot_path(
        "catalog",
        &manifest.snapshot_path,
        manifest.snapshot_version,
        manifest.snapshot.as_ref(),
    )? {
        referenced.insert(normalize_directory_path(&path));
    }

    // Lineage domain
    let manifest = read_lineage_manifest(storage, &lineage_manifest_path).await?;
    if let Some(path) = selected_manifest_snapshot_path(
        "lineage",
        &manifest.edges_path,
        manifest.snapshot_version,
        manifest.snapshot.as_ref(),
    )? {
        referenced.insert(normalize_directory_path(&path));
    }

    // Executions domain
    let manifest = read_executions_manifest(storage, &root.executions_manifest_path).await?;
    if let Some(path) = manifest.snapshot_path {
        validate_inventory_path(&path)?;
        // For state snapshots, extract the directory portion.
        if let Some((prefix, _)) = path.rsplit_once('/') {
            referenced.insert(format!("{prefix}/"));
        }
        referenced.insert(path);
    }

    // Search domain
    let manifest = read_search_manifest(storage, &search_manifest_path).await?;
    if let Some(path) = selected_manifest_snapshot_path(
        "search",
        &manifest.base_path,
        manifest.snapshot_version,
        manifest.snapshot.as_ref(),
    )? {
        referenced.insert(normalize_directory_path(&path));
    }

    Ok(referenced)
}

async fn read_root_manifest(storage: &ScopedStorage) -> Result<RootManifest> {
    let data = storage
        .get_raw(CatalogPaths::ROOT_MANIFEST)
        .await
        .map_err(|e| CatalogError::Storage {
            message: format!("failed to read root manifest: {e}"),
        })?;

    let mut manifest: RootManifest =
        serde_json::from_slice(&data).map_err(|e| CatalogError::Serialization {
            message: format!("failed to parse root manifest: {e}"),
        })?;

    manifest.normalize_paths();
    Ok(manifest)
}

async fn read_catalog_manifest(
    storage: &ScopedStorage,
    path: &str,
) -> Result<CatalogDomainManifest> {
    let data = storage
        .get_raw(path)
        .await
        .map_err(|e| CatalogError::Storage {
            message: format!("failed to read catalog manifest: {e}"),
        })?;

    serde_json::from_slice(&data).map_err(|e| CatalogError::Serialization {
        message: format!("failed to parse catalog manifest: {e}"),
    })
}

async fn read_lineage_manifest(storage: &ScopedStorage, path: &str) -> Result<LineageManifest> {
    let data = storage
        .get_raw(path)
        .await
        .map_err(|e| CatalogError::Storage {
            message: format!("failed to read lineage manifest: {e}"),
        })?;

    serde_json::from_slice(&data).map_err(|e| CatalogError::Serialization {
        message: format!("failed to parse lineage manifest: {e}"),
    })
}

async fn read_executions_manifest(
    storage: &ScopedStorage,
    path: &str,
) -> Result<ExecutionsManifest> {
    let data = storage
        .get_raw(path)
        .await
        .map_err(|e| CatalogError::Storage {
            message: format!("failed to read executions manifest: {e}"),
        })?;

    serde_json::from_slice(&data).map_err(|e| CatalogError::Serialization {
        message: format!("failed to parse executions manifest: {e}"),
    })
}

async fn read_search_manifest(storage: &ScopedStorage, path: &str) -> Result<SearchManifest> {
    let data = storage
        .get_raw(path)
        .await
        .map_err(|e| CatalogError::Storage {
            message: format!("failed to read search manifest: {e}"),
        })?;

    serde_json::from_slice(&data).map_err(|e| CatalogError::Serialization {
        message: format!("failed to parse search manifest: {e}"),
    })
}

async fn current_tier1_manifest_path(
    storage: &ScopedStorage,
    domain: CatalogDomain,
) -> Result<String> {
    let pointer_path = CatalogPaths::domain_manifest_pointer(domain);
    let pointer_bytes = storage.get_raw(&pointer_path).await?;
    let pointer: DomainManifestPointer =
        serde_json::from_slice(&pointer_bytes).map_err(|e| CatalogError::Serialization {
            message: format!("failed to parse JSON at {pointer_path}: {e}"),
        })?;
    Ok(pointer.manifest_path)
}

fn normalize_directory_path(path: &str) -> String {
    if path.ends_with('/') {
        path.to_string()
    } else {
        format!("{path}/")
    }
}

fn selected_manifest_snapshot_path(
    domain: &str,
    legacy_path: &str,
    legacy_version: u64,
    enhanced: Option<&crate::manifest::SnapshotInfo>,
) -> Result<Option<String>> {
    let path = if let Some(enhanced) = enhanced {
        if legacy_path != enhanced.path || legacy_version != enhanced.version {
            return Err(CatalogError::Validation {
                message: format!("{domain} manifest legacy and enhanced snapshot fields disagree"),
            });
        }
        enhanced.path.as_str()
    } else {
        legacy_path
    };
    if path.is_empty() {
        return Ok(None);
    }
    validate_inventory_path(path)?;
    Ok(Some(path.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_core::storage::{
        MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
    };
    use async_trait::async_trait;
    use bytes::Bytes;
    use chrono::{Duration as ChronoDuration, Utc};
    use std::ops::Range;
    use std::sync::{Arc, Mutex};
    use std::time::Duration as StdDuration;

    use crate::state_store::{PersistedAuthorityKind, PersistedAuthorityReference, StateScope};
    use crate::workspace_snapshot::{
        DomainAuthorityReference, DomainEventArchive, RequiredObject, RequiredObjectKind,
        RetentionPinLatest, RetentionPinRevision, RetentionTarget, WorkspaceScope,
        WorkspaceSnapshot, encode_retention_pin_latest, encode_retention_pin_revision,
        encode_workspace_snapshot,
    };

    const TEST_SNAPSHOT_ID: &str = "snap_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TEST_PIN_ID: &str = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAY";

    #[derive(Debug)]
    struct RecordingBackend {
        inner: MemoryBackend,
        get_paths: Mutex<Vec<String>>,
        reverse_lists: bool,
    }

    impl RecordingBackend {
        fn new(reverse_lists: bool) -> Self {
            Self {
                inner: MemoryBackend::new(),
                get_paths: Mutex::new(Vec::new()),
                reverse_lists,
            }
        }

        fn read_path_suffix(&self, suffix: &str) -> bool {
            self.get_paths
                .lock()
                .expect("get paths lock")
                .iter()
                .any(|path| path.ends_with(suffix))
        }
    }

    #[async_trait]
    impl StorageBackend for RecordingBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.get_paths
                .lock()
                .expect("get paths lock")
                .push(path.to_string());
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
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, _path: &str) -> arco_core::Result<()> {
            Err(arco_core::Error::InvalidInput(
                "protection loading only reads storage".to_string(),
            ))
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            let mut objects = self.inner.list(prefix).await?;
            if self.reverse_lists {
                objects.reverse();
            }
            Ok(objects)
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: StdDuration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn maintenance_closures_are_validated_and_discarded() {
        use crate::{
            ControlMvpStateStore, DurableAuthorityBinding, DurableMaintenanceWorker, TxnOptions,
        };
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "many-jobs").unwrap();
        crate::Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .unwrap();
        let scope = StateScope::new("acme", "many-jobs", "catalog");
        let store = ControlMvpStateStore::new(storage.clone(), scope.clone()).unwrap();
        for _ in 0..16 {
            store
                .begin_control_txn(TxnOptions::default())
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
        }
        let worker = DurableMaintenanceWorker::new(
            storage.clone(),
            scope,
            DurableAuthorityBinding::new([9; 32]),
        )
        .unwrap();
        let mut last_descriptor = String::new();
        for _ in 0..24 {
            let now = Utc::now();
            let plan = worker.prepare_at(now).await.unwrap().unwrap();
            worker.start_at(&plan, now).await.unwrap();
            last_descriptor = format!(
                "control/v1/domains/catalog/maintenance/{}/descriptor.json",
                plan.job_id().as_str()
            );
        }
        let protection = load_protection_set(&storage, Utc::now()).await.unwrap();
        assert!(
            !protection.protects_object(&last_descriptor),
            "legacy reachability must discard control-store closures"
        );
        // Corrupt the final target after every earlier target has validated.
        let selectors = storage.list_meta("retention/pins/").await.unwrap();
        let last = selectors
            .iter()
            .filter(|o| o.path.as_str().ends_with("/latest.json"))
            .max_by_key(|o| o.path.as_str())
            .unwrap();
        let pin_id = last
            .path
            .as_str()
            .strip_prefix("retention/pins/")
            .unwrap()
            .strip_suffix("/latest.json")
            .unwrap();
        let retention = RootStorage::from(storage.clone());
        let pin = load_selected_retention_pin(&retention, pin_id)
            .await
            .unwrap();
        let root = crate::state_store::control_mvp::maintenance::retention_root(
            &retention,
            pin.latest_revision().unwrap().target().id(),
            &pin,
        )
        .await
        .unwrap();
        let descriptor = format!(
            "{}descriptor.json",
            root.protected_prefixes.first().unwrap()
        );
        storage
            .put_raw(
                &descriptor,
                Bytes::from_static(b"corrupt"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(load_protection_set(&storage, Utc::now()).await.is_err());
    }

    fn catalog_manifest_for_version(
        version: u64,
        manifest_id: u64,
        file_name: &str,
        epoch: u64,
    ) -> CatalogDomainManifest {
        let snapshot_path = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, version);
        let mut snapshot = crate::manifest::SnapshotInfo::new(version, snapshot_path.clone());
        snapshot.add_file(crate::manifest::SnapshotFile {
            path: file_name.to_string(),
            checksum_sha256: "11".repeat(32),
            byte_size: 1,
            row_count: 1,
            position_range: None,
        });

        CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(manifest_id),
            epoch,
            previous_manifest_path: None,
            writer_session_id: Some(format!("gc-test-{manifest_id}")),
            snapshot_version: version,
            snapshot_path,
            snapshot: Some(snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(epoch),
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        }
    }

    async fn seed_old_and_current_catalog_snapshots(storage: &ScopedStorage) -> String {
        let legacy_manifest = catalog_manifest_for_version(1, 1, "legacy.parquet", 1);
        storage
            .put_raw(
                &CatalogPaths::domain_manifest(CatalogDomain::Catalog),
                Bytes::from(serde_json::to_vec(&legacy_manifest).expect("serialize legacy")),
                WritePrecondition::None,
            )
            .await
            .expect("write legacy manifest");

        let pointed_manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, "00000000000000000002");
        let pointed_manifest = catalog_manifest_for_version(2, 2, "current.parquet", 2);
        storage
            .put_raw(
                &pointed_manifest_path,
                Bytes::from(serde_json::to_vec(&pointed_manifest).expect("serialize pointed")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write pointed manifest");
        let pointer = DomainManifestPointer {
            manifest_id: "00000000000000000002".to_string(),
            manifest_path: pointed_manifest_path,
            epoch: 2,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::None,
            )
            .await
            .expect("write pointer");

        let old_path = CatalogPaths::snapshot_file(CatalogDomain::Catalog, 1, "legacy.parquet");
        storage
            .put_raw(
                &old_path,
                Bytes::from_static(b"old"),
                WritePrecondition::None,
            )
            .await
            .expect("write old object");
        storage
            .put_raw(
                &CatalogPaths::snapshot_file(CatalogDomain::Catalog, 2, "current.parquet"),
                Bytes::from_static(b"new"),
                WritePrecondition::None,
            )
            .await
            .expect("write current object");
        old_path
    }

    async fn seed_retained_snapshot_record(
        storage: &ScopedStorage,
        required_objects: Vec<RequiredObject>,
    ) -> (DateTime<Utc>, DateTime<Utc>) {
        let created_at = Utc::now() - ChronoDuration::hours(1);
        let deadline = Utc::now() + ChronoDuration::days(1);
        let digest = format!("sha256:{}", "1".repeat(64));
        let workspace_scope = WorkspaceScope::new(storage.tenant_id(), storage.workspace_id())
            .expect("workspace scope");
        let authority = PersistedAuthorityReference::new(
            "arco-state-control-mvp",
            StateScope::from_authority_scope(storage.scope(), "catalog").expect("state scope"),
            PersistedAuthorityKind::StateToken,
            "manifest-1",
            1,
            "state-store/control-mvp/catalog/manifests/manifest-1.json",
            &digest,
            None,
            None,
            deadline,
        )
        .expect("authority reference");
        let snapshot = WorkspaceSnapshot::new(
            TEST_SNAPSHOT_ID,
            TEST_PIN_ID,
            workspace_scope.clone(),
            created_at,
            deadline,
            None,
            vec![
                DomainAuthorityReference::new("catalog", workspace_scope, authority)
                    .expect("domain authority"),
            ],
            vec![],
            vec![DomainEventArchive::empty("catalog").expect("archive")],
            required_objects,
            vec![],
        )
        .expect("snapshot");
        storage
            .put_raw(
                &snapshot_record_path(TEST_SNAPSHOT_ID).expect("snapshot record path"),
                Bytes::from(encode_workspace_snapshot(&snapshot).expect("snapshot bytes")),
                WritePrecondition::None,
            )
            .await
            .expect("write snapshot record");
        (created_at, deadline)
    }

    async fn seed_active_snapshot_pin(storage: &ScopedStorage, required_paths: &[(&str, u64)]) {
        let digest = format!("sha256:{}", "1".repeat(64));
        let required_objects = required_paths
            .iter()
            .map(|(path, size)| {
                RequiredObject::new(*path, *size, RequiredObjectKind::Other, &digest)
                    .expect("required retained object")
            })
            .collect();
        let (created_at, deadline) = seed_retained_snapshot_record(storage, required_objects).await;

        let revision = RetentionPinRevision::new(
            TEST_PIN_ID,
            1,
            RetentionTarget::snapshot(TEST_SNAPSHOT_ID).expect("target"),
            created_at,
            deadline,
            None,
        )
        .expect("pin revision");
        let revision_bytes = encode_retention_pin_revision(&revision).expect("revision bytes");
        let revision_digest = sha256_digest(&revision_bytes);
        let revision_path = pin_revision_path(TEST_PIN_ID, 1).expect("pin revision path");
        storage
            .put_raw(
                &revision_path,
                Bytes::from(revision_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("write revision");
        let selector = RetentionPinLatest::new(TEST_PIN_ID, 1, revision_path, revision_digest)
            .expect("selector");
        storage
            .put_raw(
                &pin_latest_path(TEST_PIN_ID).expect("pin latest path"),
                Bytes::from(encode_retention_pin_latest(&selector).expect("selector bytes")),
                WritePrecondition::None,
            )
            .await
            .expect("write selector");
    }

    async fn seed_old_execution_ledger_event(storage: &ScopedStorage) -> String {
        let root: RootManifest = serde_json::from_slice(
            &storage
                .get_raw(CatalogPaths::ROOT_MANIFEST)
                .await
                .expect("root manifest bytes"),
        )
        .expect("root manifest");
        let mut executions: ExecutionsManifest = serde_json::from_slice(
            &storage
                .get_raw(&root.executions_manifest_path)
                .await
                .expect("executions manifest bytes"),
        )
        .expect("executions manifest");
        executions.last_compaction_at = Some(Utc::now() + ChronoDuration::days(1));
        storage
            .put_raw(
                &root.executions_manifest_path,
                Bytes::from(serde_json::to_vec(&executions).expect("executions manifest json")),
                WritePrecondition::None,
            )
            .await
            .expect("advance executions watermark");

        let path = CatalogPaths::ledger_event(CatalogDomain::Executions, "retained-old-event");
        storage
            .put_raw(
                &path,
                Bytes::from_static(b"old-event"),
                WritePrecondition::None,
            )
            .await
            .expect("write old ledger event");
        path
    }

    async fn move_current_catalog_head_to_version_one(storage: &ScopedStorage) {
        let manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, "00000000000000000003");
        let manifest = catalog_manifest_for_version(1, 3, "legacy.parquet", 3);
        storage
            .put_raw(
                &manifest_path,
                Bytes::from(serde_json::to_vec(&manifest).expect("moved manifest json")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write moved manifest");
        let pointer = DomainManifestPointer {
            manifest_id: "00000000000000000003".to_string(),
            manifest_path,
            epoch: 3,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
                Bytes::from(serde_json::to_vec(&pointer).expect("moved pointer json")),
                WritePrecondition::None,
            )
            .await
            .expect("move current catalog head");
    }

    #[tokio::test]
    async fn malformed_retention_inventory_fails_closed() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        crate::Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .expect("init");
        let pin_id = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAY";
        storage
            .put_raw(
                &format!("retention/pins/{pin_id}/latest.json"),
                Bytes::from_static(
                    br#"{"record_type":"retention_pin_latest","version":2,"pin_id":"pin_01ARZ3NDEKTSV4RRFFQ69G5FAY"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .expect("write malformed pin");

        assert!(load_protection_set(&storage, Utc::now()).await.is_err());
    }

    async fn write_selected_pin(
        storage: &ScopedStorage,
        revision: &RetentionPinRevision,
        revision_bytes: Vec<u8>,
    ) {
        let revision_path =
            pin_revision_path(revision.pin_id(), revision.revision()).expect("pin revision path");
        let digest = sha256_digest(&revision_bytes);
        storage
            .put_raw(
                &revision_path,
                Bytes::from(revision_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("write selected revision");
        let selector = RetentionPinLatest::new(
            revision.pin_id(),
            revision.revision(),
            revision_path,
            digest,
        )
        .expect("selector");
        storage
            .put_raw(
                &pin_latest_path(revision.pin_id()).expect("pin latest path"),
                Bytes::from(encode_retention_pin_latest(&selector).expect("selector bytes")),
                WritePrecondition::None,
            )
            .await
            .expect("write selector");
    }

    #[tokio::test]
    async fn future_dated_release_keeps_snapshot_protected_until_effective_time() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        crate::Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .expect("init");
        let old_path = seed_old_and_current_catalog_snapshots(&storage).await;
        let digest = format!("sha256:{}", "1".repeat(64));
        let (created_at, deadline) = seed_retained_snapshot_record(
            &storage,
            vec![
                RequiredObject::new(&old_path, 3, RequiredObjectKind::Other, &digest)
                    .expect("required object"),
            ],
        )
        .await;
        let initial = RetentionPinRevision::new(
            TEST_PIN_ID,
            1,
            RetentionTarget::snapshot(TEST_SNAPSHOT_ID).expect("target"),
            created_at,
            deadline,
            None,
        )
        .expect("initial revision");
        let initial_bytes = encode_retention_pin_revision(&initial).expect("initial bytes");
        storage
            .put_raw(
                &pin_revision_path(TEST_PIN_ID, 1).expect("pin revision path"),
                Bytes::from(initial_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("write initial revision");
        let scheduled = initial
            .release(2, Utc::now() + ChronoDuration::hours(1))
            .expect("schedule active release");
        let scheduled_bytes =
            encode_retention_pin_revision(&scheduled).expect("scheduled release bytes");
        write_selected_pin(&storage, &scheduled, scheduled_bytes).await;

        let protection = load_protection_set(&storage, Utc::now())
            .await
            .expect("scheduled release is still active");
        assert!(protection.protects_object(&old_path));
    }

    #[tokio::test]
    async fn additive_v1_pin_fields_preserve_raw_selector_digest_semantics() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        crate::Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .expect("init");
        let old_path = seed_old_and_current_catalog_snapshots(&storage).await;
        let digest = format!("sha256:{}", "1".repeat(64));
        let (created_at, deadline) = seed_retained_snapshot_record(
            &storage,
            vec![
                RequiredObject::new(&old_path, 3, RequiredObjectKind::Other, &digest)
                    .expect("required object"),
            ],
        )
        .await;
        let revision = RetentionPinRevision::new(
            TEST_PIN_ID,
            1,
            RetentionTarget::snapshot(TEST_SNAPSHOT_ID).expect("target"),
            created_at,
            deadline,
            None,
        )
        .expect("revision");
        let mut value = serde_json::to_value(&revision).expect("revision json");
        value.as_object_mut().expect("revision json object").insert(
            "future_v1_hint".to_string(),
            serde_json::Value::String("preserved in raw bytes".to_string()),
        );
        let raw = serde_jcs::to_vec(&value).expect("canonical additive revision");
        write_selected_pin(&storage, &revision, raw).await;

        let protection = load_protection_set(&storage, Utc::now())
            .await
            .expect("additive v1 pin");
        assert!(protection.protects_object(&old_path));
    }

    #[tokio::test]
    async fn selector_validation_precedes_target_read() {
        let backend = Arc::new(RecordingBackend::new(false));
        let storage = ScopedStorage::new(backend.clone(), "acme", "prod").expect("storage");
        crate::Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .expect("init");
        seed_old_and_current_catalog_snapshots(&storage).await;
        let (created_at, deadline) = seed_retained_snapshot_record(&storage, vec![]).await;
        let earlier_valid = RetentionPinRevision::new(
            "pin_01ARZ3NDEKTSV4RRFFQ69G5FAX",
            1,
            RetentionTarget::snapshot(TEST_SNAPSHOT_ID).expect("valid target"),
            created_at,
            deadline,
            None,
        )
        .expect("earlier valid pin");
        write_selected_pin(
            &storage,
            &earlier_valid,
            encode_retention_pin_revision(&earlier_valid).expect("earlier revision bytes"),
        )
        .await;
        let revision = RetentionPinRevision::new(
            TEST_PIN_ID,
            1,
            RetentionTarget::snapshot(TEST_SNAPSHOT_ID).expect("target"),
            created_at,
            deadline,
            None,
        )
        .expect("revision");
        let revision_bytes = encode_retention_pin_revision(&revision).expect("revision bytes");
        let revision_path = pin_revision_path(TEST_PIN_ID, 1).expect("pin revision path");
        storage
            .put_raw(
                &revision_path,
                Bytes::from(revision_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("write revision");
        let corrupt_selector = RetentionPinLatest::new(
            TEST_PIN_ID,
            1,
            revision_path,
            format!("sha256:{}", "f".repeat(64)),
        )
        .expect("selector shape");
        storage
            .put_raw(
                &pin_latest_path(TEST_PIN_ID).expect("pin latest path"),
                Bytes::from(
                    encode_retention_pin_latest(&corrupt_selector).expect("selector bytes"),
                ),
                WritePrecondition::None,
            )
            .await
            .expect("write corrupt selector");

        assert!(load_protection_set(&storage, Utc::now()).await.is_err());
        assert!(
            !backend.read_path_suffix(
                &snapshot_record_path(TEST_SNAPSHOT_ID).expect("snapshot record path")
            ),
            "no target may be read until every selected pin validates"
        );
    }

    async fn corrupt_selected_enhanced_snapshot_path(
        storage: &ScopedStorage,
        domain: CatalogDomain,
    ) {
        let pointer_path = CatalogPaths::domain_manifest_pointer(domain);
        let pointer: DomainManifestPointer =
            serde_json::from_slice(&storage.get_raw(&pointer_path).await.expect("pointer bytes"))
                .expect("pointer json");
        let bytes = storage
            .get_raw(&pointer.manifest_path)
            .await
            .expect("manifest bytes");
        let corrupt = match domain {
            CatalogDomain::Catalog => {
                let mut manifest: CatalogDomainManifest =
                    serde_json::from_slice(&bytes).expect("catalog manifest");
                manifest.snapshot = Some(crate::manifest::SnapshotInfo::new(
                    manifest.snapshot_version,
                    "snapshots/catalog/v99/".to_string(),
                ));
                serde_json::to_vec(&manifest).expect("catalog json")
            }
            CatalogDomain::Lineage => {
                let mut manifest: LineageManifest =
                    serde_json::from_slice(&bytes).expect("lineage manifest");
                manifest.snapshot = Some(crate::manifest::SnapshotInfo::new(
                    manifest.snapshot_version,
                    "snapshots/lineage/v99/".to_string(),
                ));
                serde_json::to_vec(&manifest).expect("lineage json")
            }
            CatalogDomain::Search => {
                let mut manifest: SearchManifest =
                    serde_json::from_slice(&bytes).expect("search manifest");
                manifest.snapshot = Some(crate::manifest::SnapshotInfo::new(
                    manifest.snapshot_version,
                    "snapshots/search/v99/".to_string(),
                ));
                serde_json::to_vec(&manifest).expect("search json")
            }
            CatalogDomain::Executions => panic!("executions has no enhanced snapshot path"),
        };
        storage
            .put_raw(
                &pointer.manifest_path,
                Bytes::from(corrupt),
                WritePrecondition::None,
            )
            .await
            .expect("overwrite selected manifest");
    }

    #[tokio::test]
    async fn mixed_legacy_and_enhanced_current_head_paths_fail_closed() {
        for domain in [
            CatalogDomain::Catalog,
            CatalogDomain::Lineage,
            CatalogDomain::Search,
        ] {
            let backend = Arc::new(MemoryBackend::new());
            let storage = ScopedStorage::new(backend, "acme", domain.as_str()).expect("storage");
            crate::Tier1Writer::new(storage.clone())
                .initialize()
                .await
                .expect("init");
            corrupt_selected_enhanced_snapshot_path(&storage, domain).await;
            assert!(
                load_protection_set(&storage, Utc::now()).await.is_err(),
                "mixed {domain} manifest must fail closed"
            );
        }
    }

    #[tokio::test]
    async fn protection_is_invariant_to_inventory_list_order() {
        let mut inventories = Vec::new();
        for reverse in [false, true] {
            let backend = Arc::new(RecordingBackend::new(reverse));
            let storage = ScopedStorage::new(backend, "acme", "list-order").expect("storage");
            crate::Tier1Writer::new(storage.clone())
                .initialize()
                .await
                .expect("init");
            let old_path = seed_old_and_current_catalog_snapshots(&storage).await;
            let old_ledger_path = seed_old_execution_ledger_event(&storage).await;
            let orphan = "snapshots/catalog/v3/attempts/00000000000000000009/tables.parquet";
            seed_active_snapshot_pin(
                &storage,
                &[(&old_path, 3), (&old_ledger_path, 9), (orphan, 6)],
            )
            .await;

            let protection = load_protection_set(&storage, Utc::now())
                .await
                .expect("protection");
            assert!(protection.protects_object(&old_path));
            assert!(protection.protects_object(&old_ledger_path));
            assert!(protection.protects_object(orphan));
            inventories.push(protection);
        }
        assert_eq!(inventories[0], inventories[1]);
    }

    #[tokio::test]
    async fn protection_follows_the_selected_catalog_head() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "moving-head").expect("storage");
        crate::Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .expect("init");
        let old_path = seed_old_and_current_catalog_snapshots(&storage).await;
        let current_path =
            CatalogPaths::snapshot_file(CatalogDomain::Catalog, 2, "current.parquet");
        let protection = load_protection_set(&storage, Utc::now())
            .await
            .expect("initial protection");
        assert!(protection.protects_object(&current_path));
        assert!(!protection.protects_object(&old_path));

        move_current_catalog_head_to_version_one(&storage).await;
        let protection = load_protection_set(&storage, Utc::now())
            .await
            .expect("updated protection");
        assert!(protection.protects_object(&old_path));
        assert!(!protection.protects_object(&current_path));
    }
}
