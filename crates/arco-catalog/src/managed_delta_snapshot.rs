//! Selected, finite reader holds for the co-located managed Delta read profile.

use arco_core::canonical_json::to_canonical_bytes;
use arco_core::lock::LockGuard;
use arco_core::managed_delta_snapshot::{
    ManagedDeltaSnapshotObject, ManagedDeltaSnapshotRef, is_snapshot_digest,
};
use arco_core::storage::MemoryBackend;
use arco_core::{DeltaPaths, ScopedStorage, WritePrecondition, WriteResult};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use ulid::Ulid;

use crate::error::{CatalogError, Result};
use crate::retention_coordination::{RetentionMutationEpoch, RetentionMutationKind};
use crate::workspace_io_budget::{SELECTOR_BYTES, WorkspaceIoBudget};
use crate::workspace_snapshot::{
    RetentionPinLatest, RetentionPinRevision, RetentionStatus, RetentionTarget,
    encode_retention_pin_latest, encode_retention_pin_revision, retention_pin_latest_path,
    retention_pin_revision_path,
};

const MAX_DESCRIPTOR_BYTES: usize = 16 * 1024;
const MAX_SOURCE_BYTES: usize = 8 * 1024 * 1024;
const HOLD_TTL: TimeDelta = TimeDelta::minutes(5);

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    catalog_id: uuid::Uuid,
    input_identity: Value,
    objects: Vec<ManagedDeltaSnapshotObject>,
}

fn invalid() -> CatalogError {
    CatalogError::Validation {
        message: "invalid managed Delta snapshot descriptor or reader hold".into(),
    }
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn record_path(id: &str) -> String {
    format!("retention/managed-delta/{id}.json")
}

/// Returns whether this exact workspace store has no external deletion authority.
#[must_use]
pub fn supports_local_reader_holds(storage: &ScopedStorage) -> bool {
    let backend: &dyn std::any::Any = storage.backend().as_ref();
    storage.scope().workspace_id().is_some() && backend.is::<MemoryBackend>()
}

fn delta_target(id: &str, plan_id: &str) -> RetentionTarget {
    RetentionTarget::ManagedDeltaSnapshot {
        descriptor_sha256: id.into(),
        plan_id: plan_id.into(),
    }
}

impl Descriptor {
    fn reference(
        &self,
        storage: &ScopedStorage,
        descriptor_sha256: String,
    ) -> Result<ManagedDeltaSnapshotRef> {
        let mut identity = self
            .input_identity
            .as_object()
            .cloned()
            .ok_or_else(invalid)?;
        let snapshot_id = identity
            .remove("snapshot_id")
            .and_then(|value| value.as_str().map(str::to_owned))
            .ok_or_else(invalid)?;
        let reference = ManagedDeltaSnapshotRef {
            catalog_id: self.catalog_id,
            tenant: identity
                .get("tenant")
                .and_then(Value::as_str)
                .ok_or_else(invalid)?
                .into(),
            workspace: identity
                .get("workspace")
                .and_then(Value::as_str)
                .ok_or_else(invalid)?
                .into(),
            table_id: serde_json::from_value(
                identity.get("table_id").cloned().ok_or_else(invalid)?,
            )
            .map_err(CatalogError::storage)?,
            delta_version: identity
                .get("delta_version")
                .and_then(Value::as_i64)
                .ok_or_else(invalid)?,
            snapshot_id,
            descriptor_sha256,
        };
        let manifest = to_canonical_bytes(&self.objects).map_err(CatalogError::storage)?;
        let identity_bytes = to_canonical_bytes(&identity).map_err(CatalogError::storage)?;
        if !reference.matches_scope(storage)
            || identity.get("format").and_then(Value::as_str) != Some("delta")
            || identity.get("bundle_version").and_then(Value::as_u64) != Some(1)
            || identity.get("manifest_sha256").and_then(Value::as_str) != Some(&digest(&manifest))
            || reference.snapshot_id != digest(&identity_bytes)
        {
            return Err(invalid());
        }
        let total = self.objects.iter().try_fold(0_u64, |sum, object| {
            sum.checked_add(object.byte_size).ok_or_else(invalid)
        })?;
        if total == 0
            || total > MAX_SOURCE_BYTES as u64
            || identity.get("byte_size").and_then(Value::as_u64) != Some(total)
        {
            return Err(invalid());
        }
        Ok(reference)
    }

    fn source_paths(&self, reference: &ManagedDeltaSnapshotRef) -> Result<Vec<String>> {
        let paths = DeltaPaths::legacy(reference.table_id);
        let root = paths.table_root();
        let logs = usize::try_from(reference.delta_version + 1).map_err(CatalogError::storage)?;
        if self.objects.len() < logs || self.objects.len() > logs + 32 {
            return Err(invalid());
        }
        let mut previous_data = None;
        self.objects
            .iter()
            .enumerate()
            .map(|(index, object)| {
                let path = format!("{root}/{}", object.path);
                if index < logs {
                    if path
                        != paths
                            .delta_log_json(i64::try_from(index).map_err(CatalogError::storage)?)?
                    {
                        return Err(invalid());
                    }
                } else {
                    if object.path.contains('/')
                        || !object.path.ends_with(".parquet")
                        || previous_data.is_some_and(|prior| prior >= object.path.as_str())
                    {
                        return Err(invalid());
                    }
                    previous_data = Some(object.path.as_str());
                }
                ScopedStorage::validate_path(&path)?;
                if !is_snapshot_digest(&object.sha256) || object.byte_size == 0 {
                    return Err(invalid());
                }
                Ok(path)
            })
            .collect()
    }

    async fn verify_source(
        &self,
        storage: &ScopedStorage,
        reference: &ManagedDeltaSnapshotRef,
        budget: &mut WorkspaceIoBudget,
    ) -> Result<()> {
        for (path, object) in self.source_paths(reference)?.iter().zip(&self.objects) {
            let size = usize::try_from(object.byte_size).map_err(CatalogError::storage)?;
            budget
                .read_immutable(storage, path, Some(size), &object.sha256, MAX_SOURCE_BYTES)
                .await?;
        }
        Ok(())
    }
}

async fn read_descriptor(
    storage: &ScopedStorage,
    id: &str,
    budget: &mut WorkspaceIoBudget,
) -> Result<(Descriptor, ManagedDeltaSnapshotRef, String, u64)> {
    if !is_snapshot_digest(id) {
        return Err(invalid());
    }
    let (bytes, version) = budget
        .read_exact_stable_record(storage, &record_path(id), MAX_DESCRIPTOR_BYTES)
        .await?;
    let descriptor: Descriptor = serde_json::from_slice(&bytes).map_err(CatalogError::storage)?;
    if digest(&bytes) != id
        || to_canonical_bytes(&descriptor).map_err(CatalogError::storage)? != bytes.as_ref()
    {
        return Err(invalid());
    }
    let reference = descriptor.reference(storage, id.to_owned())?;
    Ok((descriptor, reference, version, bytes.len() as u64))
}

fn validate_pin(
    initial: &RetentionPinRevision,
    latest: &RetentionPinRevision,
    target: &RetentionTarget,
) -> Result<()> {
    if initial.target() != target
        || initial.retained_until() - initial.created_at() != HOLD_TTL
        || latest.retained_until() != initial.retained_until()
        || (latest.revision() != 1 && (latest.revision() != 2 || latest.released_at().is_none()))
    {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) async fn protection(
    storage: &ScopedStorage,
    initial: &RetentionPinRevision,
    latest: &RetentionPinRevision,
    budget: &mut WorkspaceIoBudget,
) -> Result<(Vec<String>, (String, String, u64))> {
    let target @ RetentionTarget::ManagedDeltaSnapshot {
        descriptor_sha256: id,
        ..
    } = latest.target()
    else {
        return Err(invalid());
    };
    validate_pin(initial, latest, target)?;
    let (descriptor, reference, version, size) = read_descriptor(storage, id, budget).await?;
    let record = record_path(id);
    let mut paths = descriptor.source_paths(&reference)?;
    paths.push(record.clone());
    Ok((paths, (record, version, size)))
}

async fn coordinate(
    storage: &ScopedStorage,
    pin: &str,
    budget: &mut WorkspaceIoBudget,
) -> Result<(LockGuard<ScopedStorage>, RetentionMutationEpoch)> {
    if !supports_local_reader_holds(storage) {
        return Err(CatalogError::UnsupportedOperation {
            message: "managed Delta reader holds require a co-located process-local store".into(),
        });
    }
    let mut guard = budget
        .acquire_retention_lock(storage.clone(), "managed-delta-reader-hold")
        .await?;
    match RetentionMutationEpoch::claim_bounded(
        storage.clone(),
        &mut guard,
        RetentionMutationKind::ManagedDeltaReaderHold,
        pin,
        budget,
    )
    .await
    {
        Ok(epoch) => Ok((guard, epoch)),
        Err(error) => {
            let _ = budget.release_retention_lock(guard).await;
            Err(error)
        }
    }
}

async fn finish<T>(
    mut guard: LockGuard<ScopedStorage>,
    epoch: RetentionMutationEpoch,
    budget: &mut WorkspaceIoBudget,
    result: Result<T>,
) -> Result<T> {
    let settled = epoch.settle_bounded(&mut guard, budget).await;
    let released = budget.release_retention_lock(guard).await;
    settled?;
    released?;
    result
}

async fn write_revision(
    epoch: &mut RetentionMutationEpoch,
    pin: &RetentionPinRevision,
    budget: &mut WorkspaceIoBudget,
) -> Result<Bytes> {
    let revision_path = retention_pin_revision_path(pin.pin_id(), pin.revision())?;
    let bytes = encode_retention_pin_revision(pin)?;
    let selector = RetentionPinLatest::new(
        pin.pin_id(),
        pin.revision(),
        &revision_path,
        format!("sha256:{}", digest(&bytes)),
    )?;
    epoch
        .put_immutable_bounded(&revision_path, bytes.into(), budget)
        .await?;
    Ok(encode_retention_pin_latest(&selector)?.into())
}

/// Selects a reader hold after UC has authorized and verified the exact input.
///
/// Callers must supply the reader's original verified identity and complete object
/// list, never a request-provided descriptor. This does not grant read access.
///
/// # Errors
///
/// Rejects unavailable source objects and unsupported storage.
pub async fn retain_verified_snapshot(
    storage: &ScopedStorage,
    plan_id: &str,
    catalog_id: uuid::Uuid,
    input_identity: Value,
    objects: Vec<ManagedDeltaSnapshotObject>,
) -> Result<(ManagedDeltaSnapshotRef, String)> {
    let descriptor = Descriptor {
        catalog_id,
        input_identity,
        objects,
    };
    let bytes = to_canonical_bytes(&descriptor).map_err(CatalogError::storage)?;
    let reference = descriptor.reference(storage, digest(&bytes))?;
    let pin = format!("pin_{}", Ulid::new());
    let target = delta_target(&reference.descriptor_sha256, plan_id);
    target.validate()?;
    let mut budget = WorkspaceIoBudget::new();
    let (mut guard, mut epoch) = coordinate(storage, &pin, &mut budget).await?;
    let result = async {
        descriptor
            .verify_source(storage, &reference, &mut budget)
            .await?;
        let now = Utc::now();
        let revision = RetentionPinRevision::new(&pin, 1, target, now, now + HOLD_TTL, None)?;
        epoch.refence_bounded(&mut guard, &mut budget).await?;
        epoch
            .put_immutable_bounded_with_limit(
                &record_path(&reference.descriptor_sha256),
                bytes.into(),
                MAX_DESCRIPTOR_BYTES,
                &mut budget,
            )
            .await?;
        let selector = write_revision(&mut epoch, &revision, &mut budget).await?;
        epoch
            .put_immutable_bounded(&retention_pin_latest_path(&pin)?, selector, &mut budget)
            .await?;
        Ok((reference, pin))
    }
    .await;
    finish(guard, epoch, &mut budget, result).await
}

/// Confirms that a plan's immutable reference still has its live selected hold.
/// This validates the exact source objects without authorizing or disclosing them.
///
/// # Errors
///
/// Rejects a missing, changed, expired, released, or out-of-scope hold.
pub async fn verify_reader_hold(
    storage: &ScopedStorage,
    plan_id: &str,
    reader_lease_ref: &str,
    reference: &ManagedDeltaSnapshotRef,
    now: DateTime<Utc>,
) -> Result<()> {
    if !supports_local_reader_holds(storage) || !reference.matches_scope(storage) {
        return Err(invalid());
    }
    let mut budget = WorkspaceIoBudget::new();
    let (descriptor, bound, _, _) =
        read_descriptor(storage, &reference.descriptor_sha256, &mut budget).await?;
    if &bound != reference {
        return Err(invalid());
    }
    descriptor
        .verify_source(storage, reference, &mut budget)
        .await?;
    let (initial, latest) = budget.read_pin(storage, reader_lease_ref).await?;
    validate_pin(
        &initial,
        &latest,
        &delta_target(&reference.descriptor_sha256, plan_id),
    )?;
    if latest.status_at(now.max(Utc::now()))? != RetentionStatus::Active {
        return Err(invalid());
    }
    Ok(())
}

/// Releases a specific selected hold for the trusted Arco owner. No worker route
/// calls this operation. A subsequent lease must use a different plan identity.
///
/// # Errors
///
/// Rejects an unknown or foreign hold and lost selector CAS.
pub async fn release_reader_hold(
    storage: &ScopedStorage,
    plan_id: &str,
    reader_lease_ref: &str,
    reference: &ManagedDeltaSnapshotRef,
) -> Result<()> {
    if !reference.matches_scope(storage) {
        return Err(invalid());
    }
    let path = retention_pin_latest_path(reader_lease_ref)?;
    let mut budget = WorkspaceIoBudget::new();
    let (mut guard, mut epoch) = coordinate(storage, reader_lease_ref, &mut budget).await?;
    let result = async {
        let (_, bound, _, _) =
            read_descriptor(storage, &reference.descriptor_sha256, &mut budget).await?;
        if &bound != reference {
            return Err(invalid());
        }
        let (_, version) = budget
            .read_exact_stable_record(storage, &path, SELECTOR_BYTES)
            .await?;
        let (initial, latest) = budget.read_pin(storage, reader_lease_ref).await?;
        validate_pin(
            &initial,
            &latest,
            &delta_target(&reference.descriptor_sha256, plan_id),
        )?;
        let now = Utc::now();
        if latest.status_at(now)? != RetentionStatus::Active {
            return Ok(());
        }
        let release = latest.release(2, now)?;
        epoch.refence_bounded(&mut guard, &mut budget).await?;
        let selector = write_revision(&mut epoch, &release, &mut budget).await?;
        let result = epoch
            .run_bounded_mutation(async {
                Ok(storage
                    .put_raw(&path, selector, WritePrecondition::MatchesVersion(version))
                    .await?)
            })
            .await?;
        if !matches!(result, WriteResult::Success { .. }) {
            return Err(CatalogError::CasFailed {
                message: "managed Delta hold selection changed".into(),
            });
        }
        Ok(())
    }
    .await;
    finish(guard, epoch, &mut budget, result).await
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "fixture setup and exact assertions")]
mod tests {
    use std::sync::Arc;

    use arco_core::RootStorage;
    use serde_json::json;

    use super::*;
    use crate::gc::reachability::RetainedAuthorityRoots;

    const PLAN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const OTHER_PLAN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    async fn fixture() -> (ScopedStorage, Descriptor, Vec<String>) {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        crate::CatalogWriter::new(storage.clone())
            .initialize()
            .await
            .unwrap();
        let table = uuid::Uuid::from_u128(1);
        let catalog = uuid::Uuid::from_u128(2);
        let root = DeltaPaths::legacy(table);
        let mut objects = Vec::new();
        let mut paths = Vec::new();
        for (path, bytes) in [
            ("_delta_log/00000000000000000000.json", b"log".as_slice()),
            ("part-000.parquet", b"data".as_slice()),
        ] {
            let key = format!("{}/{path}", root.table_root());
            storage
                .put_raw(
                    &key,
                    Bytes::copy_from_slice(bytes),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
            objects.push(ManagedDeltaSnapshotObject {
                path: path.into(),
                byte_size: bytes.len() as u64,
                sha256: digest(bytes),
            });
            paths.push(key);
        }
        let manifest_digest = digest(&to_canonical_bytes(&objects).unwrap());
        let mut identity = json!({
            "tenant": "tenant", "workspace": "workspace", "table_id": table, "format": "delta",
            "bundle_version": 1, "delta_version": 0, "byte_size": 7, "manifest_sha256": manifest_digest,
        });
        let snapshot_id = digest(&to_canonical_bytes(&identity).unwrap());
        identity
            .as_object_mut()
            .unwrap()
            .insert("snapshot_id".into(), json!(snapshot_id));
        (
            storage,
            Descriptor {
                catalog_id: catalog,
                input_identity: identity,
                objects,
            },
            paths,
        )
    }

    #[tokio::test]
    async fn selected_hold_protects_exact_paths_until_expiry_or_release() {
        let (storage, descriptor, paths) = fixture().await;
        let root = RootStorage::from(storage.clone());
        let (reference, hold) = retain_verified_snapshot(
            &storage,
            PLAN,
            descriptor.catalog_id,
            descriptor.input_identity.clone(),
            descriptor.objects.clone(),
        )
        .await
        .unwrap();
        let now = Utc::now();
        verify_reader_hold(&storage, PLAN, &hold, &reference, now)
            .await
            .unwrap();

        let mut roots = RetainedAuthorityRoots::new(&root, now);
        let selected = roots.next().await.unwrap().unwrap();
        assert!(selected.authorities.is_empty());
        assert!(selected.protected_prefixes.is_empty());
        assert_eq!(
            selected.required_paths,
            paths
                .iter()
                .cloned()
                .chain([record_path(&reference.descriptor_sha256)])
                .collect()
        );
        let mut bounded = RetainedAuthorityRoots::new(&root, now);
        assert_eq!(
            bounded
                .next_bounded(&mut WorkspaceIoBudget::new())
                .await
                .unwrap()
                .unwrap()
                .required_paths,
            selected.required_paths
        );
        assert!(
            crate::gc::load_protection_set(&storage, now)
                .await
                .unwrap()
                .protects_object(&paths[0])
        );
        let future = now + HOLD_TTL + TimeDelta::seconds(1);
        assert!(
            RetainedAuthorityRoots::new(&root, future)
                .next()
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            verify_reader_hold(&storage, PLAN, &hold, &reference, future)
                .await
                .is_err()
        );

        let mut wrong_table = reference.clone();
        wrong_table.catalog_id = uuid::Uuid::from_u128(3);
        assert!(
            verify_reader_hold(&storage, PLAN, &hold, &wrong_table, now)
                .await
                .is_err()
        );
        let foreign =
            ScopedStorage::new(storage.backend().clone(), "foreign", "workspace").unwrap();
        assert!(
            verify_reader_hold(&foreign, PLAN, &hold, &reference, now)
                .await
                .is_err()
        );
        assert!(
            verify_reader_hold(&storage, OTHER_PLAN, &hold, &reference, now)
                .await
                .is_err()
        );

        release_reader_hold(&storage, PLAN, &hold, &reference)
            .await
            .unwrap();
        assert!(
            RetainedAuthorityRoots::new(&root, Utc::now())
                .next()
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            verify_reader_hold(&storage, PLAN, &hold, &reference, Utc::now())
                .await
                .is_err()
        );
        let (same_snapshot, new_hold) = retain_verified_snapshot(
            &storage,
            OTHER_PLAN,
            descriptor.catalog_id,
            descriptor.input_identity,
            descriptor.objects,
        )
        .await
        .unwrap();
        assert_eq!(same_snapshot, reference);
        assert_ne!(new_hold, hold);
        assert!(
            verify_reader_hold(&storage, PLAN, &new_hold, &reference, Utc::now())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn source_is_checked_inside_the_retention_epoch_before_selection() {
        let (storage, descriptor, _) = fixture().await;
        let root = RootStorage::from(storage.clone());
        let mut budget = WorkspaceIoBudget::new();
        let mut guard = budget
            .acquire_retention_lock(storage.clone(), "gc-negative-control")
            .await
            .unwrap();
        let epoch = RetentionMutationEpoch::claim_bounded(
            storage.clone(),
            &mut guard,
            RetentionMutationKind::ControlGc,
            "gc-negative-control",
            &mut budget,
        )
        .await
        .unwrap();
        // A lease may expire independently of an unresolved mutation epoch.
        // Release the lock without settling and prove publication still refuses it.
        budget.release_retention_lock(guard).await.unwrap();
        assert!(
            retain_verified_snapshot(
                &storage,
                PLAN,
                descriptor.catalog_id,
                descriptor.input_identity.clone(),
                descriptor.objects.clone(),
            )
            .await
            .is_err()
        );
        assert!(
            RetainedAuthorityRoots::new(&root, Utc::now())
                .next()
                .await
                .unwrap()
                .is_none()
        );
        drop(epoch);
        // A fresh fixture isolates a corrupt source from the intentionally in-flight epoch.
        let (storage, descriptor, paths) = fixture().await;
        storage
            .put_raw(
                &paths[0],
                Bytes::from_static(b"bad"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(
            retain_verified_snapshot(
                &storage,
                PLAN,
                descriptor.catalog_id,
                descriptor.input_identity,
                descriptor.objects,
            )
            .await
            .is_err()
        );
        assert!(
            storage
                .list_meta("retention/pins/")
                .await
                .unwrap()
                .is_empty()
        );
    }
}
