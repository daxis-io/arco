//! Selected, finite reader holds for the co-located managed Delta read profile.

mod reclamation;
pub use reclamation::reclaim_expired_reader_hold;

use std::sync::Arc;

use arco_core::canonical_json::to_canonical_bytes;
use arco_core::lock::LockGuard;
use arco_core::managed_delta_snapshot::{
    ManagedDeltaSnapshotObject, ManagedDeltaSnapshotRef, is_snapshot_digest,
};
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_core::{DeltaPaths, ScopedStorage, WritePrecondition, WriteResult};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use ulid::Ulid;

use crate::error::{CatalogError, Result};
use crate::retention_coordination::{
    RetentionMutationEpoch, RetentionMutationKind, settled_epoch_version, wall_clock,
};
use crate::workspace_io_budget::{SELECTOR_BYTES, WorkspaceIoBudget};
use crate::workspace_snapshot::{
    RetentionPinLatest, RetentionPinRevision, RetentionStatus, RetentionTarget,
    encode_retention_pin_latest, encode_retention_pin_revision, retention_pin_latest_path,
    retention_pin_revision_path,
};

pub(crate) const MAX_DESCRIPTOR_BYTES: usize = 16 * 1024;
const MAX_SOURCE_BYTES: usize = 8 * 1024 * 1024;
const DESCRIPTOR_PREFIX: &str = "retention/managed-delta/";
const MAX_DESCRIPTOR_RECORDS: usize = 128;
const MAX_PIN_RECORDS: usize = 384;
const HOLD_TTL: TimeDelta = TimeDelta::minutes(5);

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Descriptor {
    pub(crate) catalog_id: uuid::Uuid,
    pub(crate) input_identity: Value,
    pub(crate) objects: Vec<ManagedDeltaSnapshotObject>,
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
    format!("{DESCRIPTOR_PREFIX}{id}.json")
}

/// Returns whether this exact workspace store has no external deletion authority.
#[must_use]
pub fn supports_local_reader_holds(storage: &ScopedStorage) -> bool {
    let backend: &dyn std::any::Any = storage.backend().as_ref();
    storage.scope().workspace_id().is_some() && backend.is::<MemoryBackend>()
}

/// Operator evidence for the private bucket's deletion boundary.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct R2DeletionBoundaryAttestation {
    /// Affirms isolation from outside deleters, object expiry, vacuum and log cleanup.
    pub private_isolated_bucket: bool,
    /// Non-secret reference to the operator's supporting evidence.
    pub evidence_ref: String,
}

/// Deployment approval for reader holds on one co-located R2 workspace.
pub struct R2ReaderHoldProfile(ScopedStorage);

impl R2ReaderHoldProfile {
    /// Binds an operator-attested workspace to the exact co-located R2 store.
    ///
    /// The caller verifies the deployment mapping and obtains the attestation
    /// from the operator. This checks the attestation is present and affirmative.
    /// The backend must independently match the approved R2 endpoint and bucket.
    ///
    /// # Errors
    ///
    /// Rejects missing attestation, unsupported adapters, mismatched R2 identity and invalid scopes.
    pub fn from_operator_attestation(
        backend: Arc<dyn StorageBackend>,
        endpoint: &str,
        bucket: &str,
        tenant: &str,
        workspace: &str,
        attestation: &R2DeletionBoundaryAttestation,
    ) -> arco_core::Result<Self> {
        if !attestation.private_isolated_bucket
            || attestation.evidence_ref.trim().is_empty()
            || attestation.evidence_ref.len() > 256
            || attestation.evidence_ref.chars().any(char::is_control)
            || !backend.matches_r2_authority(endpoint, bucket)
        {
            return Err(arco_core::Error::InvalidInput(
                "managed Delta reader retention requires an attested R2 authority".into(),
            ));
        }
        ScopedStorage::new(backend, tenant, workspace).map(Self)
    }
}

/// Checks the process-local profile or the exact root approved by the deployment.
#[must_use]
pub fn supports_reader_holds(
    storage: &ScopedStorage,
    profile: Option<&R2ReaderHoldProfile>,
) -> bool {
    profile.map_or_else(
        || supports_local_reader_holds(storage),
        |profile| storage.same_root(&profile.0),
    )
}

fn delta_target(id: &str, plan_id: &str) -> RetentionTarget {
    RetentionTarget::ManagedDeltaSnapshot {
        descriptor_sha256: id.into(),
        plan_id: plan_id.into(),
    }
}

impl Descriptor {
    pub(crate) fn reference(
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

    pub(crate) fn source_paths(&self, reference: &ManagedDeltaSnapshotRef) -> Result<Vec<String>> {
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
    profile: Option<&R2ReaderHoldProfile>,
    budget: &mut WorkspaceIoBudget,
) -> Result<(LockGuard<ScopedStorage>, RetentionMutationEpoch)> {
    if !supports_reader_holds(storage, profile) {
        return Err(CatalogError::UnsupportedOperation {
            message: "managed Delta reader holds require an approved co-located workspace store"
                .into(),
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

async fn admit_hold_metadata(
    storage: &ScopedStorage,
    budget: &mut WorkspaceIoBudget,
) -> Result<()> {
    let full = || CatalogError::MaintenanceBackpressure {
        message: "local managed Delta reader hold metadata budget exhausted".into(),
    };
    let descriptors = budget
        .list_page(storage, DESCRIPTOR_PREFIX, None, MAX_DESCRIPTOR_RECORDS)
        .await?;
    if descriptors.objects.len() >= MAX_DESCRIPTOR_RECORDS || descriptors.next_start_after.is_some()
    {
        return Err(full());
    }
    let pins = budget
        .list_page(storage, "retention/pins/", None, MAX_PIN_RECORDS)
        .await?;
    // Reserve one possible release per selector and all three records for this hold.
    let release_slots = pins
        .objects
        .iter()
        .filter(|object| object.path.ends_with("/latest.json"))
        .count();
    if pins.next_start_after.is_some() || pins.objects.len() + release_slots + 3 > MAX_PIN_RECORDS {
        return Err(full());
    }
    Ok(())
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
    profile: Option<&R2ReaderHoldProfile>,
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
    let (mut guard, mut epoch) = coordinate(storage, &pin, profile, &mut budget).await?;
    let result = async {
        admit_hold_metadata(storage, &mut budget).await?;
        descriptor
            .verify_source(storage, &reference, &mut budget)
            .await?;
        let now = wall_clock();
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

/// Checks the live, selected hold for an already accepted plan. Does not grant access.
///
/// Returns no deadline only for a definitively absent selector, expired hold or verified
/// release. A hold cannot be reselected under the same reference in this profile.
///
/// # Errors
///
/// Changed, corrupt, unstable or unavailable evidence is an error, not expiry.
pub async fn reader_hold_deadline(
    storage: &ScopedStorage,
    plan_id: &str,
    reader_lease_ref: &str,
    reference: &ManagedDeltaSnapshotRef,
    now: DateTime<Utc>,
    profile: Option<&R2ReaderHoldProfile>,
) -> Result<Option<DateTime<Utc>>> {
    require_reader_scope(storage, reference, profile)?;
    let mut budget = WorkspaceIoBudget::new();
    check_reader_hold(
        storage,
        plan_id,
        reader_lease_ref,
        reference,
        now,
        true,
        &mut budget,
    )
    .await
}

/// Observes the live hold and settled retention epoch for an exact reader.
///
/// The reader independently verifies every byte against the accepted snapshot digest.
/// The reader must see the same epoch on both sides of the buffered read.
///
/// # Errors
/// Rejects unstable, missing or unsettled retention authority and invalid hold evidence.
pub async fn reader_hold_for_disclosure(
    storage: &ScopedStorage,
    plan_id: &str,
    reader_lease_ref: &str,
    reference: &ManagedDeltaSnapshotRef,
    profile: Option<&R2ReaderHoldProfile>,
) -> Result<Option<(DateTime<Utc>, String)>> {
    require_reader_scope(storage, reference, profile)?;
    let mut budget = WorkspaceIoBudget::new();
    let epoch = settled_epoch_version(storage, &mut budget).await?;
    let until = check_reader_hold(
        storage,
        plan_id,
        reader_lease_ref,
        reference,
        Utc::now(),
        false,
        &mut budget,
    )
    .await?;
    if settled_epoch_version(storage, &mut budget).await? != epoch {
        return Err(invalid());
    }
    Ok(until
        .filter(|until| *until > Utc::now())
        .map(|until| (until, epoch)))
}

fn require_reader_scope(
    storage: &ScopedStorage,
    reference: &ManagedDeltaSnapshotRef,
    profile: Option<&R2ReaderHoldProfile>,
) -> Result<()> {
    if supports_reader_holds(storage, profile) && reference.matches_scope(storage) {
        return Ok(());
    }
    Err(invalid())
}

async fn check_reader_hold(
    storage: &ScopedStorage,
    plan_id: &str,
    reader_lease_ref: &str,
    reference: &ManagedDeltaSnapshotRef,
    now: DateTime<Utc>,
    verify_source: bool,
    budget: &mut WorkspaceIoBudget,
) -> Result<Option<DateTime<Utc>>> {
    let path = retention_pin_latest_path(reader_lease_ref)?;
    let Some(selector) = budget.head(storage, &path).await? else {
        return Ok(None);
    };
    let (initial, latest) = budget.read_pin(storage, reader_lease_ref).await?;
    validate_pin(
        &initial,
        &latest,
        &delta_target(&reference.descriptor_sha256, plan_id),
    )?;
    if latest.status_at(now.max(Utc::now()))? != RetentionStatus::Active {
        return Ok(None);
    }
    let (descriptor, bound, _, _) =
        read_descriptor(storage, &reference.descriptor_sha256, budget).await?;
    if &bound != reference {
        return Err(invalid());
    }
    if verify_source {
        descriptor.verify_source(storage, reference, budget).await?;
    }
    if budget
        .head(storage, &path)
        .await?
        .is_none_or(|current| current.version != selector.version)
    {
        return Err(invalid());
    }
    Ok(
        (latest.status_at(now.max(Utc::now()))? == RetentionStatus::Active)
            .then(|| latest.retained_until()),
    )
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
    profile: Option<&R2ReaderHoldProfile>,
) -> Result<()> {
    require_reader_scope(storage, reference, profile)?;
    let path = retention_pin_latest_path(reader_lease_ref)?;
    let mut budget = WorkspaceIoBudget::new();
    let (mut guard, mut epoch) =
        coordinate(storage, reader_lease_ref, profile, &mut budget).await?;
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
        let now = wall_clock();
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
    use std::collections::BTreeSet;

    use arco_core::RootStorage;
    use serde_json::json;

    use super::*;
    use crate::gc::reachability::RetainedAuthorityRoots;

    mod capacity;

    pub(super) const PLAN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    pub(super) const OTHER_PLAN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    pub(super) async fn fixture() -> (ScopedStorage, Descriptor, Vec<String>) {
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
        (
            storage,
            fixture_descriptor(catalog, table, 0, objects),
            paths,
        )
    }

    fn fixture_descriptor(
        catalog_id: uuid::Uuid,
        table: uuid::Uuid,
        version: i64,
        objects: Vec<ManagedDeltaSnapshotObject>,
    ) -> Descriptor {
        let manifest_digest = digest(&to_canonical_bytes(&objects).unwrap());
        let byte_size = objects.iter().map(|object| object.byte_size).sum::<u64>();
        let mut identity = json!({
            "tenant": "tenant", "workspace": "workspace", "table_id": table, "format": "delta",
            "bundle_version": 1, "delta_version": version, "byte_size": byte_size,
            "manifest_sha256": manifest_digest,
        });
        let snapshot_id = digest(&to_canonical_bytes(&identity).unwrap());
        identity
            .as_object_mut()
            .unwrap()
            .insert("snapshot_id".into(), json!(snapshot_id));
        Descriptor {
            catalog_id,
            input_identity: identity,
            objects,
        }
    }

    /// A `pin_` hold keeps working after the workspace is enrolled. Only an unresolved
    /// publication of the hold set stops it, until recovery settles that publication.
    #[tokio::test]
    async fn a_pin_hold_keeps_working_in_an_enrolled_workspace() {
        use crate::managed_delta_holds::tests::workspace::{enrolled, put, root_vector};
        use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;

        let (storage, descriptor, _) = fixture().await;
        let (reference, pin) = retain_verified_snapshot(
            &storage,
            PLAN,
            descriptor.catalog_id,
            descriptor.input_identity,
            descriptor.objects,
            None,
        )
        .await
        .unwrap();
        let state = enrolled(root_vector("03-renewed.json"));
        state.install(&storage).await;
        let epoch = async || {
            let bytes = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await;
            serde_json::from_slice::<Value>(&bytes.unwrap()).unwrap()
        };
        let disclose = async |hold: &str| {
            reader_hold_for_disclosure(&storage, PLAN, hold, &reference, None).await
        };
        let deadline = async |hold: &str| {
            reader_hold_deadline(&storage, PLAN, hold, &reference, Utc::now(), None).await
        };
        let release =
            async |hold: &str| release_reader_hold(&storage, PLAN, hold, &reference, None).await;
        let witness = epoch().await["hold_set_witness"].clone();
        assert!(witness.is_object());

        // No reader accepts an ID of the new kind before PR 4.
        let hold = pin.replace("pin_", "hold_");
        assert!(disclose(&hold).await.is_err());
        assert!(deadline(&hold).await.is_err());
        assert!(release(&hold).await.is_err());

        let armed = root_vector("epoch-v4-armed-hold.json");
        put(&storage, RETENTION_MUTATION_EPOCH_PATH, armed.clone()).await;
        assert!(disclose(&pin).await.is_err());
        assert!(release(&pin).await.is_err());
        let after = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await;
        assert_eq!(after.unwrap(), armed, "the attempt is unchanged");

        state.install(&storage).await;
        assert!(disclose(&pin).await.unwrap().is_some());
        assert!(deadline(&pin).await.unwrap().is_some());
        release(&pin).await.unwrap();
        assert!(disclose(&pin).await.unwrap().is_none());
        let settled = epoch().await;
        assert_eq!(settled["state"], "IDLE");
        assert_eq!(settled["hold_set_witness"], witness);
    }

    /// The reclamation of an old pin deletes only while the hold state is sound.
    #[tokio::test]
    async fn pin_reclamation_deletes_nothing_in_any_block_state() {
        use crate::managed_delta_holds::tests::workspace::{block_states, enrolled, root_vector};

        let (storage, descriptor, _) = fixture().await;
        let (reference, pin) = retain_fixture_snapshot(&storage, &descriptor, PLAN)
            .await
            .unwrap();
        release_reader_hold(&storage, PLAN, &pin, &reference, None)
            .await
            .unwrap();
        let later = Utc::now() + HOLD_TTL;
        let pins = stored_paths(&storage, "retention/pins/").await;
        for state in block_states() {
            state.install(&storage).await;
            let Err(error) = reclamation::reclaim_at(&storage, PLAN, &pin, &reference, later).await
            else {
                panic!("{}: reclaimed", state.name);
            };
            // These rows have an epoch that the claim accepts.
            if [2, 11, 12].contains(&state.row) {
                let error = error.to_string();
                assert!(error.contains(state.refusal), "{}: {error}", state.name);
            }
            let after = stored_paths(&storage, "retention/pins/").await;
            assert_eq!(after, pins, "{}", state.name);
        }
        enrolled(root_vector("03-renewed.json"))
            .install(&storage)
            .await;
        let deleted = reclamation::reclaim_at(&storage, PLAN, &pin, &reference, later)
            .await
            .unwrap();
        assert_eq!(deleted, 3, "the selector and both revisions");
    }

    async fn assert_hold_identity_fences(
        storage: &ScopedStorage,
        reference: &ManagedDeltaSnapshotRef,
        hold: &str,
        now: DateTime<Utc>,
    ) {
        let absent_hold = format!("pin_{}", Ulid::new());
        assert!(
            reader_hold_deadline(storage, PLAN, &absent_hold, reference, now, None)
                .await
                .unwrap()
                .is_none()
        );

        let mut wrong_catalog = reference.clone();
        wrong_catalog.catalog_id = uuid::Uuid::from_u128(3);
        assert!(
            reader_hold_deadline(storage, PLAN, hold, &wrong_catalog, now, None)
                .await
                .is_err()
        );
        let foreign =
            ScopedStorage::new(storage.backend().clone(), "foreign", "workspace").unwrap();
        assert!(
            reader_hold_deadline(&foreign, PLAN, hold, reference, now, None)
                .await
                .is_err()
        );
        assert!(
            reader_hold_deadline(storage, OTHER_PLAN, hold, reference, now, None)
                .await
                .is_err()
        );
    }

    #[test]
    fn reader_profile_is_bound_to_one_backend_and_physical_workspace_root() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        assert!(
            R2ReaderHoldProfile::from_operator_attestation(
                backend.clone(),
                "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
                "test-bucket",
                "tenant",
                "workspace",
                &R2DeletionBoundaryAttestation {
                    private_isolated_bucket: true,
                    evidence_ref: "synthetic-evidence".into(),
                },
            )
            .is_err()
        );
        let profile = R2ReaderHoldProfile(storage.clone());
        assert!(supports_reader_holds(&storage, Some(&profile)));
        let other_workspace = ScopedStorage::new(backend, "tenant", "elsewhere").unwrap();
        let other_backend =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let extra_prefix = storage.with_storage_prefix("extra").unwrap();
        for drift in [other_workspace, other_backend, extra_prefix] {
            assert!(!supports_reader_holds(&drift, Some(&profile)));
        }
    }

    async fn assert_hold_expires(
        storage: &ScopedStorage,
        root: &RootStorage,
        reference: &ManagedDeltaSnapshotRef,
        hold: &str,
        path: &str,
        now: DateTime<Utc>,
    ) {
        let future = now + HOLD_TTL + TimeDelta::seconds(1);
        assert!(
            RetainedAuthorityRoots::new(root, future)
                .next()
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            reader_hold_deadline(storage, PLAN, hold, reference, future, None)
                .await
                .unwrap()
                .is_none()
        );

        assert!(
            !crate::gc::load_protection_set(storage, future)
                .await
                .unwrap()
                .protects_object(path)
        );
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
            None,
        )
        .await
        .unwrap();
        let now = Utc::now();
        assert!(
            reader_hold_deadline(&storage, PLAN, &hold, &reference, now, None)
                .await
                .unwrap()
                .is_some()
        );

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
        assert_hold_expires(&storage, &root, &reference, &hold, &paths[0], now).await;
        assert_hold_identity_fences(&storage, &reference, &hold, now).await;

        release_reader_hold(&storage, PLAN, &hold, &reference, None)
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
            reader_hold_deadline(&storage, PLAN, &hold, &reference, Utc::now(), None)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !crate::gc::load_protection_set(&storage, Utc::now())
                .await
                .unwrap()
                .protects_object(&paths[0])
        );
        let (same_snapshot, new_hold) = retain_verified_snapshot(
            &storage,
            OTHER_PLAN,
            descriptor.catalog_id,
            descriptor.input_identity,
            descriptor.objects,
            None,
        )
        .await
        .unwrap();
        assert_eq!(same_snapshot, reference);
        assert_ne!(new_hold, hold);
        let mut remaining = RetainedAuthorityRoots::new(&root, Utc::now());
        assert_eq!(
            remaining.next().await.unwrap().unwrap().required_paths,
            selected.required_paths
        );
        assert!(remaining.next().await.unwrap().is_none());
        assert!(
            reader_hold_deadline(&storage, PLAN, &new_hold, &reference, Utc::now(), None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn selected_hold_after_failed_epoch_settlement_never_outlives_deadline() {
        use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;

        let (storage, descriptor, _) = fixture().await;
        let root = RootStorage::from(storage.clone());
        let bytes = to_canonical_bytes(&descriptor).unwrap();
        let id = digest(&bytes);
        let pin = format!("pin_{}", Ulid::new());
        let now = Utc::now();
        let mut budget = WorkspaceIoBudget::new();
        let (mut guard, mut epoch) = coordinate(&storage, &pin, None, &mut budget).await.unwrap();
        admit_hold_metadata(&storage, &mut budget).await.unwrap();
        epoch
            .refence_bounded(&mut guard, &mut budget)
            .await
            .unwrap();
        epoch
            .put_immutable_bounded(&record_path(&id), bytes.into(), &mut budget)
            .await
            .unwrap();
        let revision =
            RetentionPinRevision::new(&pin, 1, delta_target(&id, PLAN), now, now + HOLD_TTL, None)
                .unwrap();
        let selector = write_revision(&mut epoch, &revision, &mut budget)
            .await
            .unwrap();
        epoch
            .put_immutable_bounded(
                &retention_pin_latest_path(&pin).unwrap(),
                selector,
                &mut budget,
            )
            .await
            .unwrap();

        // A competing epoch version makes settlement unprovable after selection.
        let old_epoch = storage
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .unwrap();
        storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                old_epoch,
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(finish(guard, epoch, &mut budget, Ok(())).await.is_err());
        assert!(
            RetainedAuthorityRoots::new(&root, now)
                .next()
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            RetainedAuthorityRoots::new(&root, now + HOLD_TTL)
                .next()
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            coordinate(&storage, &pin, None, &mut WorkspaceIoBudget::new())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn persisted_hold_limits_include_partial_publications_and_reserve_release() {
        for prefix in [DESCRIPTOR_PREFIX, "retention/pins/"] {
            let (storage, descriptor, _) = fixture().await;
            let cap = if prefix == DESCRIPTOR_PREFIX {
                MAX_DESCRIPTOR_RECORDS
            } else {
                MAX_PIN_RECORDS
            };
            // Interrupted publications may have no selector at all.
            for index in 0..cap {
                storage
                    .put_raw(
                        &format!("{prefix}orphan-{index:04}.json"),
                        Bytes::from_static(b"orphan"),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
                    .unwrap();
            }
            for _ in 0..2 {
                assert!(matches!(
                    retain_verified_snapshot(
                        &storage,
                        PLAN,
                        descriptor.catalog_id,
                        descriptor.input_identity.clone(),
                        descriptor.objects.clone(),
                        None,
                    )
                    .await,
                    Err(CatalogError::MaintenanceBackpressure { .. })
                ));
                assert_eq!(storage.list_meta(prefix).await.unwrap().len(), cap);
            }
        }
        let (storage, descriptor, _) = fixture().await;
        for index in 0..MAX_PIN_RECORDS - 3 {
            storage
                .put_raw(
                    &format!("retention/pins/orphan-{index:04}.json"),
                    Bytes::from_static(b"orphan"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        let (reference, hold) = retain_verified_snapshot(
            &storage,
            PLAN,
            descriptor.catalog_id,
            descriptor.input_identity.clone(),
            descriptor.objects.clone(),
            None,
        )
        .await
        .unwrap();
        let result = retain_verified_snapshot(
            &storage,
            OTHER_PLAN,
            descriptor.catalog_id,
            descriptor.input_identity,
            descriptor.objects,
            None,
        )
        .await;
        assert!(matches!(
            result,
            Err(CatalogError::MaintenanceBackpressure { .. })
        ));
        release_reader_hold(&storage, PLAN, &hold, &reference, None)
            .await
            .unwrap();
        assert_eq!(
            storage.list_meta("retention/pins/").await.unwrap().len(),
            MAX_PIN_RECORDS
        );
    }

    async fn stored_paths(storage: &ScopedStorage, prefix: &str) -> BTreeSet<String> {
        storage
            .list(prefix)
            .await
            .unwrap()
            .into_iter()
            .map(|path| path.as_str().to_owned())
            .collect()
    }

    async fn advance_fixture_snapshot(
        storage: &ScopedStorage,
        descriptor: &Descriptor,
        s1: &ManagedDeltaSnapshotRef,
    ) -> ManagedDeltaSnapshotRef {
        let version = s1.delta_version + 1;
        let log = format!("_delta_log/{version:020}.json");
        let path = DeltaPaths::legacy(s1.table_id)
            .delta_log_json(version)
            .unwrap();
        let bytes = b"next log";
        let written = storage
            .put_raw(
                &path,
                Bytes::from_static(bytes),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert!(matches!(written, WriteResult::Success { .. }));
        let mut objects = descriptor.objects.clone();
        objects.insert(
            1,
            ManagedDeltaSnapshotObject {
                path: log,
                byte_size: bytes.len() as u64,
                sha256: digest(bytes),
            },
        );
        let descriptor = fixture_descriptor(s1.catalog_id, s1.table_id, version, objects);
        let sha256 = digest(&to_canonical_bytes(&descriptor).unwrap());
        let s2 = descriptor.reference(storage, sha256).unwrap();
        descriptor
            .verify_source(storage, &s2, &mut WorkspaceIoBudget::new())
            .await
            .unwrap();
        s2
    }

    async fn count_exact_protections(
        root: &RootStorage,
        now: DateTime<Utc>,
        snapshot: &ManagedDeltaSnapshotRef,
        paths: &BTreeSet<String>,
    ) -> usize {
        let mut roots = RetainedAuthorityRoots::new(root, now);
        let mut count = 0;
        while let Some(selected) = roots.next().await.unwrap() {
            assert_eq!(selected.id, snapshot.descriptor_sha256);
            assert_eq!(&selected.required_paths, paths);
            count += 1;
        }
        count
    }

    async fn assert_expiry_observation(
        storage: &ScopedStorage,
        unreleased: &[(String, String, DateTime<Utc>)],
        s1: &ManagedDeltaSnapshotRef,
        s2: &ManagedDeltaSnapshotRef,
        protected_paths: &BTreeSet<String>,
    ) {
        let (expiring_plan, expiring_hold, expires_at) = unreleased
            .iter()
            .min_by_key(|(_, _, until)| *until)
            .unwrap();
        let (live_plan, live_hold, live_until) = unreleased
            .iter()
            .max_by_key(|(_, _, until)| *until)
            .unwrap();
        assert!(live_until > expires_at);
        let expected_active = unreleased
            .iter()
            .filter(|(_, _, until)| until > expires_at)
            .count();
        let root = RootStorage::from(storage.clone());
        assert_eq!(
            reader_hold_deadline(storage, expiring_plan, expiring_hold, s1, *expires_at, None)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            count_exact_protections(&root, *expires_at, s1, protected_paths).await,
            expected_active
        );
        assert_eq!(
            reader_hold_deadline(storage, live_plan, live_hold, s1, *expires_at, None)
                .await
                .unwrap(),
            Some(*live_until)
        );
        assert!(matches!(
            reader_hold_deadline(storage, live_plan, live_hold, s2, *expires_at, None).await,
            Err(CatalogError::Validation { message })
                if message == "invalid managed Delta snapshot descriptor or reader hold"
        ));
    }

    type ReaderHold = (String, String, DateTime<Utc>);

    async fn retain_fixture_snapshot(
        storage: &ScopedStorage,
        descriptor: &Descriptor,
        plan: &str,
    ) -> Result<(ManagedDeltaSnapshotRef, String)> {
        retain_verified_snapshot(
            storage,
            plan,
            descriptor.catalog_id,
            descriptor.input_identity.clone(),
            descriptor.objects.clone(),
            None,
        )
        .await
    }

    async fn assert_reader_hold_metadata_full(
        storage: &ScopedStorage,
        descriptor: &Descriptor,
        expected_pins: &BTreeSet<String>,
        descriptors: &BTreeSet<String>,
    ) {
        let plan_129 = Ulid::from(129_u128).to_string();
        assert!(matches!(
            retain_fixture_snapshot(storage, descriptor, &plan_129).await,
            Err(CatalogError::MaintenanceBackpressure { message })
                if message == "local managed Delta reader hold metadata budget exhausted"
        ));
        assert_eq!(
            &stored_paths(storage, "retention/pins/").await,
            expected_pins
        );
        assert_eq!(&stored_paths(storage, DESCRIPTOR_PREFIX).await, descriptors);
    }

    async fn stored_identities(storage: &ScopedStorage, paths: &[String]) -> Vec<(String, Bytes)> {
        let mut versions = Vec::new();
        for path in paths {
            let meta = storage.head_raw(path).await.unwrap().unwrap();
            versions.push((meta.version, storage.get_raw(path).await.unwrap()));
        }
        versions
    }

    async fn assert_reclamation_preserves_live_hold(
        storage: &ScopedStorage,
        descriptor: &Descriptor,
        (s1, s2): (&ManagedDeltaSnapshotRef, &ManagedDeltaSnapshotRef),
        holds: &[ReaderHold],
        (released_plan, released_hold, released_until): &ReaderHold,
        protected_paths: &BTreeSet<String>,
        expected_pins: &mut BTreeSet<String>,
    ) {
        let root = RootStorage::from(storage.clone());
        let descriptors = BTreeSet::from([record_path(&s1.descriptor_sha256)]);
        let (expired_plan, expired_hold, expired_until) =
            holds.iter().min_by_key(|(_, _, until)| *until).unwrap();
        let (live_plan, live_hold, live_until) =
            holds.iter().max_by_key(|(_, _, until)| *until).unwrap();
        let reclaim_at = (*expired_until).max(*released_until) + TimeDelta::nanoseconds(1);
        assert!(reclaim_at < *live_until);
        let reclaim = async |plan: &str, hold: &str, at| {
            reclamation::reclaim_at(storage, plan, hold, s1, at).await
        };
        for (plan, hold, deadline) in [
            (
                released_plan.as_str(),
                released_hold.as_str(),
                *released_until,
            ),
            (expired_plan.as_str(), expired_hold.as_str(), *expired_until),
        ] {
            assert!(matches!(
                reclaim(plan, hold, deadline).await,
                Err(CatalogError::Validation { .. })
            ));
        }
        assert_reader_hold_metadata_full(storage, descriptor, expected_pins, &descriptors).await;

        let live_paths = protected_paths
            .iter()
            .cloned()
            .chain([
                retention_pin_latest_path(live_hold).unwrap(),
                retention_pin_revision_path(live_hold, 1).unwrap(),
            ])
            .collect::<Vec<_>>();
        let live_records = stored_identities(storage, &live_paths).await;
        assert_eq!(
            reclaim(expired_plan, expired_hold, reclaim_at)
                .await
                .unwrap(),
            2
        );
        assert!(expected_pins.remove(&retention_pin_latest_path(expired_hold).unwrap()));
        assert!(expected_pins.remove(&retention_pin_revision_path(expired_hold, 1).unwrap()));
        assert_eq!(
            stored_paths(storage, "retention/pins/").await,
            *expected_pins
        );
        assert_eq!(
            reclaim(released_plan, released_hold, reclaim_at)
                .await
                .unwrap(),
            3
        );
        assert!(expected_pins.remove(&retention_pin_latest_path(released_hold).unwrap()));
        assert!(expected_pins.remove(&retention_pin_revision_path(released_hold, 1).unwrap()));
        assert!(expected_pins.remove(&retention_pin_revision_path(released_hold, 2).unwrap()));
        assert_eq!(
            stored_paths(storage, "retention/pins/").await,
            *expected_pins
        );
        assert_eq!(stored_paths(storage, DESCRIPTOR_PREFIX).await, descriptors);
        assert_eq!(stored_identities(storage, &live_paths).await, live_records);
        assert_eq!(
            count_exact_protections(&root, reclaim_at, s1, protected_paths).await,
            holds
                .iter()
                .filter(|(_, _, until)| *until > reclaim_at)
                .count()
        );
        assert_eq!(
            reader_hold_deadline(storage, live_plan, live_hold, s1, reclaim_at, None)
                .await
                .unwrap(),
            Some(*live_until)
        );
        assert!(
            reader_hold_deadline(storage, live_plan, live_hold, s2, reclaim_at, None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn admitted_reader_holds_keep_metadata_charged_after_release_and_expiry() {
        let (storage, descriptor, paths) = fixture().await;
        let pin_prefix = "retention/pins/";
        assert!(stored_paths(&storage, pin_prefix).await.is_empty());
        assert!(stored_paths(&storage, DESCRIPTOR_PREFIX).await.is_empty());

        let s1 = descriptor
            .reference(&storage, digest(&to_canonical_bytes(&descriptor).unwrap()))
            .unwrap();
        let mut expected_pins = BTreeSet::new();
        let mut holds = Vec::new();
        for index in 1..=128_u128 {
            let plan = Ulid::from(index).to_string();
            let (reference, hold) = retain_fixture_snapshot(&storage, &descriptor, &plan)
                .await
                .unwrap();
            assert_eq!(reference, s1);
            assert!(expected_pins.insert(retention_pin_latest_path(&hold).unwrap()));
            assert!(expected_pins.insert(retention_pin_revision_path(&hold, 1).unwrap()));
            let (_, selected) = WorkspaceIoBudget::new()
                .read_pin(&storage, &hold)
                .await
                .unwrap();
            holds.push((plan, hold, selected.retained_until()));
        }
        let descriptors = BTreeSet::from([record_path(&s1.descriptor_sha256)]);
        assert_eq!(expected_pins.len(), 256);
        assert_eq!(stored_paths(&storage, pin_prefix).await, expected_pins);
        assert_eq!(stored_paths(&storage, DESCRIPTOR_PREFIX).await, descriptors);

        let plan_129 = Ulid::from(129_u128).to_string();
        assert_reader_hold_metadata_full(&storage, &descriptor, &expected_pins, &descriptors).await;

        let root = RootStorage::from(storage.clone());
        let protected_paths = paths
            .into_iter()
            .chain(descriptors.iter().cloned())
            .collect();
        let before_release = Utc::now();
        assert_eq!(
            count_exact_protections(&root, before_release, &s1, &protected_paths).await,
            128
        );
        let released = holds.swap_remove(1);
        let (released_plan, released_hold, released_until) = &released;
        let released_deadline = async |at| {
            reader_hold_deadline(&storage, released_plan, released_hold, &s1, at, None)
                .await
                .unwrap()
        };
        assert_eq!(
            released_deadline(before_release).await,
            Some(*released_until)
        );
        release_reader_hold(&storage, released_plan, released_hold, &s1, None)
            .await
            .unwrap();
        let after_release = Utc::now();
        assert_eq!(released_deadline(after_release).await, None);
        assert_eq!(
            count_exact_protections(&root, after_release, &s1, &protected_paths).await,
            127
        );
        assert!(expected_pins.insert(retention_pin_revision_path(released_hold, 2).unwrap()));
        assert_eq!(expected_pins.len(), 257);
        assert_reader_hold_metadata_full(&storage, &descriptor, &expected_pins, &descriptors).await;

        let s2 = advance_fixture_snapshot(&storage, &descriptor, &s1).await;
        assert_eq!((s1.delta_version, s2.delta_version), (0, 1));
        assert_ne!(s1.snapshot_id, s2.snapshot_id);
        assert_ne!(s1.descriptor_sha256, s2.descriptor_sha256);
        let fresh_storage =
            ScopedStorage::new(storage.backend().clone(), &s1.tenant, &s1.workspace).unwrap();
        assert_expiry_observation(&fresh_storage, &holds, &s1, &s2, &protected_paths).await;
        assert_reader_hold_metadata_full(&fresh_storage, &descriptor, &expected_pins, &descriptors)
            .await;

        assert_reclamation_preserves_live_hold(
            &fresh_storage,
            &descriptor,
            (&s1, &s2),
            &holds,
            &released,
            &protected_paths,
            &mut expected_pins,
        )
        .await;
        let (admitted, hold) = retain_fixture_snapshot(&fresh_storage, &descriptor, &plan_129)
            .await
            .unwrap();
        assert_eq!(admitted, s1);
        assert!(expected_pins.insert(retention_pin_latest_path(&hold).unwrap()));
        assert!(expected_pins.insert(retention_pin_revision_path(&hold, 1).unwrap()));
        assert_eq!(
            stored_paths(&fresh_storage, pin_prefix).await,
            expected_pins
        );
    }

    async fn admit_pressure_holds(
        storage: &ScopedStorage,
        descriptor: &Descriptor,
        snapshot: &ManagedDeltaSnapshotRef,
        plans: std::ops::RangeInclusive<u128>,
    ) -> Vec<ReaderHold> {
        let mut holds = Vec::new();
        for index in plans {
            let plan = Ulid::from(index).to_string();
            let (reference, pin) = retain_fixture_snapshot(storage, descriptor, &plan)
                .await
                .unwrap();
            assert_eq!(&reference, snapshot);
            let (_, selected) = WorkspaceIoBudget::new()
                .read_pin(storage, &pin)
                .await
                .unwrap();
            holds.push((plan, pin, selected.retained_until()));
        }
        holds
    }

    async fn admit_first_pressure_wave(
        storage: &ScopedStorage,
        descriptor: &Descriptor,
        s1: &ManagedDeltaSnapshotRef,
    ) -> Vec<ReaderHold> {
        let mut first = admit_pressure_holds(storage, descriptor, s1, 1..=99).await;
        // Hold creation uses wall-clock time. Give the survivor a later deadline.
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        first.extend(admit_pressure_holds(storage, descriptor, s1, 100..=100).await);
        first
    }

    fn pressure_expiry_observation(
        eligible: &[ReaderHold],
        survivor: &ReaderHold,
    ) -> DateTime<Utc> {
        // Inject observation time beyond the original deadlines while the survivor is active.
        let at =
            eligible.iter().map(|(_, _, until)| *until).max().unwrap() + TimeDelta::nanoseconds(1);
        assert!(at < survivor.2);
        at
    }

    async fn assert_pressure_hold_inventory(
        storage: &ScopedStorage,
        s1: &ManagedDeltaSnapshotRef,
        source_paths: &[String],
        holds: &[ReaderHold],
        released: Option<&ReaderHold>,
        at: DateTime<Utc>,
        active: usize,
    ) {
        let descriptor = record_path(&s1.descriptor_sha256);
        assert_eq!(
            stored_paths(storage, DESCRIPTOR_PREFIX).await,
            BTreeSet::from([descriptor.clone()])
        );
        let mut pins = BTreeSet::new();
        for (_, pin, _) in holds {
            assert!(pins.insert(retention_pin_latest_path(pin).unwrap()));
            assert!(pins.insert(retention_pin_revision_path(pin, 1).unwrap()));
        }
        if let Some((_, pin, _)) = released {
            assert!(pins.insert(retention_pin_revision_path(pin, 2).unwrap()));
        }
        assert_eq!(stored_paths(storage, "retention/pins/").await, pins);
        let paths = source_paths.iter().cloned().chain([descriptor]).collect();
        let root = RootStorage::from(storage.clone());
        assert_eq!(count_exact_protections(&root, at, s1, &paths).await, active);
    }

    async fn reclaim_pressure_holds(
        storage: &ScopedStorage,
        s1: &ManagedDeltaSnapshotRef,
        eligible: &[ReaderHold],
        at: DateTime<Utc>,
    ) {
        for (index, (plan, pin, until)) in eligible.iter().enumerate() {
            if index < 2 {
                // Reclamation waits past the original deadline even after explicit release.
                assert!(matches!(
                    reclamation::reclaim_at(storage, plan, pin, s1, *until).await,
                    Err(CatalogError::Validation { .. })
                ));
            }
            let records = stored_paths(storage, &format!("retention/pins/{pin}/")).await;
            assert_eq!(records.len(), if index == 0 { 3 } else { 2 });
            assert_eq!(
                reclamation::reclaim_at(storage, plan, pin, s1, at)
                    .await
                    .unwrap(),
                records.len()
            );
        }
    }

    async fn assert_surviving_pressure_reader(
        storage: &ScopedStorage,
        s1: &ManagedDeltaSnapshotRef,
        s2: &ManagedDeltaSnapshotRef,
        (plan, pin, until): &ReaderHold,
        at: DateTime<Utc>,
    ) {
        // Check hold reachability and source identity through a fresh handle on the same memory store.
        let fresh =
            ScopedStorage::new(storage.backend().clone(), &s1.tenant, &s1.workspace).unwrap();
        let catalog = crate::CatalogWriter::new(fresh);
        assert_eq!(
            reader_hold_deadline(catalog.storage(), plan, pin, s1, at, None)
                .await
                .unwrap(),
            Some(*until)
        );
        assert!(matches!(
            reader_hold_deadline(catalog.storage(), plan, pin, s2, at, None).await,
            Err(CatalogError::Validation { message })
                if message == "invalid managed Delta snapshot descriptor or reader hold"
        ));
    }

    #[tokio::test]
    async fn reclaimed_reader_hold_metadata_admits_a_second_wave_while_s1_stays_pinned() {
        let (storage, descriptor, paths) = fixture().await;
        let s1 = descriptor
            .reference(&storage, digest(&to_canonical_bytes(&descriptor).unwrap()))
            .unwrap();
        assert!(stored_paths(&storage, DESCRIPTOR_PREFIX).await.is_empty());
        assert!(stored_paths(&storage, "retention/pins/").await.is_empty());
        let first = admit_first_pressure_wave(&storage, &descriptor, &s1).await;
        assert_pressure_hold_inventory(&storage, &s1, &paths, &first, None, Utc::now(), 100).await;

        let (survivor, eligible) = first.split_last().unwrap();
        let released @ (plan, pin, _) = &eligible[0];
        release_reader_hold(&storage, plan, pin, &s1, None)
            .await
            .unwrap();
        assert_pressure_hold_inventory(
            &storage,
            &s1,
            &paths,
            &first,
            Some(released),
            Utc::now(),
            99,
        )
        .await;
        let retained_paths: Vec<_> = paths
            .iter()
            .cloned()
            .chain([
                record_path(&s1.descriptor_sha256),
                retention_pin_latest_path(&survivor.1).unwrap(),
                retention_pin_revision_path(&survivor.1, 1).unwrap(),
            ])
            .collect();
        let before = stored_identities(&storage, &retained_paths).await;
        let s2 = advance_fixture_snapshot(&storage, &descriptor, &s1).await;
        assert_eq!((s1.delta_version, s2.delta_version), (0, 1));
        assert_ne!(s1.descriptor_sha256, s2.descriptor_sha256);
        let reclaim_at = pressure_expiry_observation(eligible, survivor);
        assert_pressure_hold_inventory(
            &storage,
            &s1,
            &paths,
            &first,
            Some(released),
            reclaim_at,
            1,
        )
        .await;

        Box::pin(reclaim_pressure_holds(&storage, &s1, eligible, reclaim_at)).await;
        let live = std::slice::from_ref(survivor);
        assert_pressure_hold_inventory(&storage, &s1, &paths, live, None, reclaim_at, 1).await;
        let mut second = admit_pressure_holds(&storage, &descriptor, &s1, 101..=200).await;
        second.push(survivor.clone());
        assert_pressure_hold_inventory(&storage, &s1, &paths, &second, None, reclaim_at, 101).await;
        assert_eq!(stored_identities(&storage, &retained_paths).await, before);
        Box::pin(assert_surviving_pressure_reader(
            &storage, &s1, &s2, survivor, reclaim_at,
        ))
        .await;
    }

    #[tokio::test]
    async fn unreclaimed_reader_hold_metadata_caps_the_second_wave_after_observed_expiry() {
        let (storage, descriptor, paths) = fixture().await;
        let s1 = descriptor
            .reference(&storage, digest(&to_canonical_bytes(&descriptor).unwrap()))
            .unwrap();
        let mut holds = admit_first_pressure_wave(&storage, &descriptor, &s1).await;
        let (survivor, eligible) = holds.split_last().unwrap();
        let released @ (plan, pin, _) = &eligible[0];
        release_reader_hold(&storage, plan, pin, &s1, None)
            .await
            .unwrap();
        let s2 = advance_fixture_snapshot(&storage, &descriptor, &s1).await;
        assert_eq!((s1.delta_version, s2.delta_version), (0, 1));
        let at = pressure_expiry_observation(eligible, survivor);
        assert_pressure_hold_inventory(&storage, &s1, &paths, &holds, Some(released), at, 1).await;

        holds.extend(admit_pressure_holds(&storage, &descriptor, &s1, 101..=127).await);
        // The released hold still charges its release revision and selector reservation.
        let refused = Ulid::from(128_u128).to_string();
        assert!(matches!(
            retain_fixture_snapshot(&storage, &descriptor, &refused).await,
            Err(CatalogError::MaintenanceBackpressure { message })
                if message == "local managed Delta reader hold metadata budget exhausted"
        ));
        assert_pressure_hold_inventory(&storage, &s1, &paths, &holds, holds.first(), at, 28).await;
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
                None,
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
                None,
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
