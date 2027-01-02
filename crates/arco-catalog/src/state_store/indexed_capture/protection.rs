//! Experimental indexed revision roots selected by the existing retention owner.
use super::{
    Arc, CatalogError, DateTime, Deserialize, Digest, DistributedLock, Duration,
    IndexedCaptureStore, RECORD_LIMIT, RETENTION_GC_LOCK_MAX_RETRIES, RETENTION_GC_LOCK_PATH,
    RETENTION_GC_LOCK_TTL, Record, Result, RetentionMutationEpoch, RetentionMutationKind,
    RootStorage, ScopedStorage, Serialize, Sha256, Utc, invalid, path,
};
use crate::gc::reachability::{
    RetainedAuthorityRoot, RetainedRootKind, SelectedRetentionPin, load_selected_retention_pin,
};
use crate::workspace_io_budget::WorkspaceIoBudget;
use crate::workspace_snapshot::decode_retention_pin_revision;
use crate::workspace_snapshot::{
    RetentionPinLatest, RetentionPinRevision, RetentionTarget, encode_retention_pin_latest,
    encode_retention_pin_revision, retention_pin_latest_path, retention_pin_revision_path,
};
use std::collections::BTreeSet;

const LIMIT: usize = 64 * 1024;
const OBJECTS: usize = 256;
const PREFIX: &str = "indexed/protected/";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Object {
    path: String,
    version: String,
    size: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    version: u32,
    scope: String,
    capture_id: String,
    capture_sha256: String,
    created_at: DateTime<Utc>,
    deadline: DateTime<Utc>,
    objects: Vec<Object>,
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn descriptor_path(id: &str) -> String {
    format!("{PREFIX}{id}")
}

type ObjectVersions = Vec<(String, String, u64)>;

async fn load_descriptor(
    storage: &RootStorage,
    initial: &RetentionPinRevision,
    latest: &RetentionPinRevision,
    budget: &mut WorkspaceIoBudget,
) -> Result<(Descriptor, ObjectVersions)> {
    let RetentionTarget::ExperimentalIndexedCapture(id) = latest.target() else {
        return Err(invalid("indexed root target differs"));
    };
    if initial != latest || latest.revision() != 1 || latest.released_at().is_some() {
        return Err(invalid("indexed protection pins are immutable"));
    }
    let descriptor_key = descriptor_path(id);
    let (bytes, version) = budget
        .read_exact_stable_record(storage, &descriptor_key, LIMIT)
        .await?;
    if digest(&bytes) != *id {
        return Err(invalid("indexed descriptor byte/version binding"));
    }
    budget.reserve_bytes(descriptor_key.len() + version.len() + 128)?;
    let versions = vec![(descriptor_key, version, bytes.len() as u64)];
    let descriptor: Descriptor =
        serde_json::from_slice(&bytes).map_err(|e| invalid(e.to_string()))?;
    if descriptor.version != 1
        || descriptor.scope != storage.scope().prefix()
        || descriptor.created_at != initial.created_at()
        || descriptor.deadline != initial.retained_until()
        || descriptor.objects.is_empty()
        || descriptor.objects.len() > OBJECTS
    {
        return Err(invalid(
            "indexed descriptor scope, lifecycle or object bound",
        ));
    }
    let mut paths = BTreeSet::new();
    for object in &descriptor.objects {
        ScopedStorage::validate_path(&object.path)?;
        if !object.path.starts_with("indexed/")
            || object.path == arco_indexed_state::HEAD
            || object.version.is_empty()
            || !paths.insert(object.path.clone())
        {
            return Err(invalid("indexed descriptor object identity"));
        }
    }
    Ok((descriptor, versions))
}

async fn load_root(
    storage: &RootStorage,
    initial: &RetentionPinRevision,
    latest: &RetentionPinRevision,
    budget: &mut WorkspaceIoBudget,
) -> Result<(Descriptor, BTreeSet<String>, ObjectVersions, Record)> {
    let (descriptor, mut versions) = load_descriptor(storage, initial, latest, budget).await?;
    let RetentionTarget::ExperimentalIndexedCapture(id) = latest.target() else {
        return Err(invalid("indexed root target differs"));
    };
    let capture_path = path(&descriptor.capture_id)?;
    let mut paths = BTreeSet::new();
    for object in &descriptor.objects {
        paths.insert(object.path.clone());
        let current = budget
            .head(storage, &object.path)
            .await?
            .ok_or_else(|| invalid("indexed dependency missing"))?;
        if current.version != object.version || current.size != object.size {
            return Err(invalid("indexed dependency changed"));
        }
        budget.reserve_bytes(object.path.len() + current.version.len() + 128)?;
        versions.push((object.path.clone(), current.version, current.size));
    }
    if !paths.contains(&capture_path) {
        return Err(invalid("indexed closure omits its capture"));
    }
    let (bytes, capture_version) = budget
        .read_exact_stable_record(storage, &capture_path, RECORD_LIMIT)
        .await?;
    let expected_capture = descriptor
        .objects
        .iter()
        .find(|object| object.path == capture_path)
        .ok_or_else(|| invalid("indexed closure omits its capture"))?;
    if capture_version != expected_capture.version || bytes.len() as u64 != expected_capture.size {
        return Err(invalid("indexed capture changed during root validation"));
    }
    let record: Record = serde_json::from_slice(&bytes).map_err(|e| invalid(e.to_string()))?;
    if digest(&bytes) != descriptor.capture_sha256
        || record.capture_id != descriptor.capture_id
        || record.scope != descriptor.scope
        || record.deadline != descriptor.deadline
        || !record.valid_revision_encoding()
        || record.epoch == 0
    {
        return Err(invalid("indexed capture and protected source differ"));
    }
    paths.insert(descriptor_path(id));
    paths.insert(retention_pin_latest_path(initial.pin_id())?);
    paths.insert(retention_pin_revision_path(initial.pin_id(), 1)?);
    Ok((descriptor, paths, versions, record))
}

/// Validates a selected indexed pin for background root enumeration.
pub async fn retention_root(
    storage: &RootStorage,
    selected: &SelectedRetentionPin,
) -> Result<RetainedAuthorityRoot> {
    retention_root_bounded(
        storage,
        selected.initial_revision()?,
        selected.latest_revision()?,
        &mut WorkspaceIoBudget::new(),
    )
    .await
    .map(|(root, _)| root)
}

/// Validates a selected indexed pin within the caller's GC budget.
pub async fn retention_root_bounded(
    storage: &RootStorage,
    initial: &RetentionPinRevision,
    latest: &RetentionPinRevision,
    budget: &mut WorkspaceIoBudget,
) -> Result<(RetainedAuthorityRoot, ObjectVersions)> {
    let (descriptor, required_paths, versions, _) =
        load_root(storage, initial, latest, budget).await?;
    Ok((
        RetainedAuthorityRoot {
            kind: RetainedRootKind::ExperimentalIndexedCapture,
            id: descriptor.capture_id,
            authorities: Vec::new(),
            required_paths,
            protected_prefixes: Vec::new(),
        },
        versions,
    ))
}

impl IndexedCaptureStore {
    /// Reads 1..=128 keys from the exact revision of a selected protection pin.
    /// Checks only consulted dependencies, never live HEAD or the complete closure.
    /// Returns no data if the pin changes or expires during the read. This grants
    /// no authorization and issues no production `StateToken`.
    ///
    /// # Errors
    /// Rejects invalid inputs, inactive/replaced pins, wrong codecs, unprotected
    /// dependencies, missing or corrupt records and exhausted read budgets.
    pub async fn get_many_protected(
        &self,
        pin_id: &str,
        keys: &[&str],
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let root: RootStorage = self.storage.clone().into();
        let mut budget = WorkspaceIoBudget::new();
        let (initial, latest) = budget.read_pin(&self.storage, pin_id).await?;
        if latest.status_at(Utc::now())? != crate::workspace_snapshot::RetentionStatus::Active {
            return Err(invalid("indexed protection pin is inactive"));
        }
        let (descriptor, _) = load_descriptor(&root, &initial, &latest, &mut budget).await?;
        let capture_path = path(&descriptor.capture_id)?;
        let (bytes, version) = budget
            .read_exact_stable_record(&root, &capture_path, RECORD_LIMIT)
            .await?;
        let record = self.decode_record(&descriptor.capture_id, Utc::now(), &bytes)?;
        let capture = descriptor
            .objects
            .iter()
            .find(|object| object.path == capture_path)
            .ok_or_else(|| invalid("indexed closure omits its capture"))?;
        if digest(&bytes) != descriptor.capture_sha256
            || record.deadline != descriptor.deadline
            || version != capture.version
            || bytes.len() as u64 != capture.size
        {
            return Err(invalid("indexed protected capture differs"));
        }
        let observed = self
            .decode(&record)?
            .get_many_cold(keys)
            .await
            .map_err(super::engine_error)?;
        for used in &observed.paths {
            let expected = descriptor
                .objects
                .iter()
                .find(|object| &object.path == used)
                .ok_or_else(|| invalid("indexed read used an unprotected object"))?;
            let current = budget
                .head(&root, used)
                .await?
                .ok_or_else(|| invalid("indexed read dependency disappeared"))?;
            if current.version != expected.version || current.size != expected.size {
                return Err(invalid("indexed read dependency changed"));
            }
        }
        let current_capture = budget
            .head(&root, &capture_path)
            .await?
            .ok_or_else(|| invalid("indexed protected capture disappeared"))?;
        if current_capture.version != capture.version || current_capture.size != capture.size {
            return Err(invalid("indexed protected capture changed during read"));
        }
        let (_, after) = budget.read_pin(&self.storage, pin_id).await?;
        if after != latest || descriptor.deadline <= Utc::now() {
            return Err(invalid("indexed protection changed or expired during read"));
        }
        Ok(observed.values)
    }
}

impl IndexedCaptureStore {
    /// Validates a selected root and the allocation of the HEAD that it captured.
    /// The HEAD comes from the bytes that the validation already read.
    async fn read_own_root(
        &self,
        root: &RootStorage,
        selected: &SelectedRetentionPin,
    ) -> Result<Descriptor> {
        let (descriptor, _, _, record) = load_root(
            root,
            selected.initial_revision()?,
            selected.latest_revision()?,
            &mut WorkspaceIoBudget::new(),
        )
        .await?;
        self.decode(&record)?;
        Ok(descriptor)
    }

    /// Publishes fixed-deadline experimental closure protection through the retention owner.
    /// Reusing a pin ID returns the original source; reads never renew its deadline.
    /// This issues no token and grants no permission to reclaim other indexed objects.
    ///
    /// # Errors
    /// Rejects unfinished epochs, changed sources, expired captures, oversized closures and conflicting pins.
    #[allow(
        clippy::too_many_lines,
        reason = "Publication and partial-retry settlement share one retention epoch"
    )]
    pub async fn protect(&self, id: &str, pin_id: &str) -> Result<()> {
        // Validate the caller-owned operation identifier before acquiring coordination.
        let now = Utc::now();
        RetentionPinRevision::new(
            pin_id,
            1,
            RetentionTarget::ExperimentalIndexedCapture("0".repeat(64)),
            now,
            now.checked_add_signed(Duration::seconds(1))
                .ok_or_else(|| invalid("clock overflow"))?,
            None,
        )?;
        let root: RootStorage = self.storage.clone().into();
        let mut guard = DistributedLock::new(Arc::new(root.clone()), RETENTION_GC_LOCK_PATH)
            .acquire_with_operation(
                RETENTION_GC_LOCK_TTL,
                RETENTION_GC_LOCK_MAX_RETRIES,
                Some(pin_id.into()),
            )
            .await?;
        let mut epoch = match RetentionMutationEpoch::claim(
            root.clone(),
            &mut guard,
            RetentionMutationKind::CatalogCheckpointPublish,
            pin_id,
        )
        .await
        {
            Ok(epoch) => epoch,
            Err(error) => {
                let _ = guard.release().await;
                return Err(error);
            }
        };
        let result = async {
            let selector_path = retention_pin_latest_path(pin_id)?;
            if root.head_raw(&selector_path).await?.is_some() {
                let selected = load_selected_retention_pin(&root, pin_id).await?;
                let descriptor = self.read_own_root(&root, &selected).await?;
                if descriptor.capture_id != id || descriptor.deadline <= Utc::now() {
                    return Err(invalid("indexed pin retry source or deadline differs"));
                }
                return Ok(descriptor.deadline);
            }
            let revision_path = retention_pin_revision_path(pin_id, 1)?;
            if root.head_raw(&revision_path).await?.is_some() {
                let bytes = root.get_raw(&revision_path).await?;
                let pin = decode_retention_pin_revision(&bytes)?;
                let selector = RetentionPinLatest::new(
                    pin_id,
                    1,
                    &revision_path,
                    format!("sha256:{}", digest(&bytes)),
                )?;
                let mut selected =
                    SelectedRetentionPin::from_revision_bytes(selector.clone(), &[bytes.to_vec()])?;
                selected.validate()?;
                let descriptor = self.read_own_root(&root, &selected).await?;
                if descriptor.capture_id != id
                    || descriptor.deadline <= Utc::now()
                    || pin.pin_id() != pin_id
                {
                    return Err(invalid("indexed partial pin source differs"));
                }
                guard.extend(RETENTION_GC_LOCK_TTL).await?;
                epoch
                    .put_immutable_reconciled(
                        &selector_path,
                        encode_retention_pin_latest(&selector)?.into(),
                    )
                    .await?;
                return Ok(descriptor.deadline);
            }
            let (record, bytes, version) = self.read_record_bound(id, Utc::now()).await?;
            let mut inventory = self.inventory(id).await?;
            while inventory.paths().is_none() {
                guard.extend(RETENTION_GC_LOCK_TTL).await?;
                inventory.advance().await?;
            }
            let paths = inventory
                .paths()
                .ok_or_else(|| invalid("capture expired during protection"))?;
            if paths.len() > OBJECTS {
                return Err(invalid("indexed protection object bound"));
            }
            let mut objects = Vec::new();
            for path in paths {
                let meta = root
                    .head_raw(&path)
                    .await?
                    .ok_or_else(|| invalid("indexed dependency missing"))?;
                if meta.version.is_empty() {
                    return Err(invalid("indexed dependency lacks version"));
                }
                objects.push(Object {
                    path,
                    version: meta.version,
                    size: meta.size,
                });
            }
            let (_, current, current_version) = self.read_record_bound(id, Utc::now()).await?;
            if current != bytes || current_version != version {
                return Err(invalid("indexed capture changed before protection"));
            }
            let descriptor = Descriptor {
                version: 1,
                scope: root.scope().prefix(),
                capture_id: id.into(),
                capture_sha256: digest(&bytes),
                created_at: Utc::now(),
                deadline: record.deadline,
                objects,
            };
            let bytes = serde_json::to_vec(&descriptor).map_err(|e| invalid(e.to_string()))?;
            if bytes.len() > LIMIT {
                return Err(invalid("indexed protection descriptor bound"));
            }
            let key = digest(&bytes);
            let pin = RetentionPinRevision::new(
                pin_id,
                1,
                RetentionTarget::ExperimentalIndexedCapture(key.clone()),
                descriptor.created_at,
                descriptor.deadline,
                None,
            )?;
            let bytes_pin = encode_retention_pin_revision(&pin)?;
            let revision_path = retention_pin_revision_path(pin_id, 1)?;
            let selector = RetentionPinLatest::new(
                pin_id,
                1,
                &revision_path,
                format!("sha256:{}", digest(&bytes_pin)),
            )?;
            guard.extend(RETENTION_GC_LOCK_TTL).await?;
            epoch
                .put_immutable_reconciled(&descriptor_path(&key), bytes.into())
                .await?;
            epoch
                .put_immutable_reconciled(&revision_path, bytes_pin.into())
                .await?;
            if record.deadline <= Utc::now() {
                return Err(invalid("capture expired before pin selection"));
            }
            epoch
                .put_immutable_reconciled(
                    &selector_path,
                    encode_retention_pin_latest(&selector)?.into(),
                )
                .await?;
            // Acknowledgment requires the selected immutable descriptor and complete source.
            let selected = load_selected_retention_pin(&root, pin_id).await?;
            self.read_own_root(&root, &selected).await?;
            if record.deadline <= Utc::now() {
                return Err(invalid("capture expired during protection publication"));
            }
            Ok(record.deadline)
        }
        .await;
        let settlement = epoch.settle().await;
        let release = guard.release().await.map_err(CatalogError::from);
        match (result, settlement, release) {
            (Ok(deadline), Ok(()), Ok(())) if deadline > Utc::now() => Ok(()),
            (Ok(_), Ok(()), Ok(())) => Err(invalid("capture expired during protection settlement")),
            (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gc::reachability::RetainedAuthorityRoots;
    use crate::state_store::indexed_capture::test_support::Backend;
    use arco_core::WritePrecondition;
    use arco_indexed_state::{Allocation, Authority, FIXTURE_ALLOCATION, HEAD};

    const PIN: &str = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const OTHER_PIN: &str = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAW";
    const OTHER_ALLOCATIONS: [Allocation; 2] = [
        Allocation::new(uuid::Uuid::from_u128(7), 1),
        Allocation::new(FIXTURE_ALLOCATION.operation_id(), 2),
    ];

    fn cold(storage: &ScopedStorage, allocation: Allocation) -> IndexedCaptureStore {
        let authority = Authority::new(storage.clone(), allocation);
        IndexedCaptureStore::new(storage.clone(), authority).unwrap()
    }

    async fn read_root(
        storage: &RootStorage,
        selected: &SelectedRetentionPin,
    ) -> Result<(Descriptor, BTreeSet<String>)> {
        let (descriptor, paths, _, _) = load_root(
            storage,
            selected.initial_revision()?,
            selected.latest_revision()?,
            &mut WorkspaceIoBudget::new(),
        )
        .await?;
        Ok((descriptor, paths))
    }

    async fn fixture() -> (Arc<Backend>, ScopedStorage, IndexedCaptureStore) {
        fixture_in("protected").await
    }

    async fn fixture_in(workspace: &str) -> (Arc<Backend>, ScopedStorage, IndexedCaptureStore) {
        let backend = Arc::new(Backend::default());
        let storage = backend.storage(workspace);
        crate::CatalogWriter::new(storage.clone())
            .initialize()
            .await
            .unwrap();
        let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        authority.initialize_fixture("catalog", 100).await.unwrap();
        let store = IndexedCaptureStore::new(storage.clone(), authority).unwrap();
        store
            .capture("saved", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        (backend, storage, store)
    }

    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "Keep cardinality and rejection checks on the same selected protected source"
    )]
    async fn protected_point_reads_are_cold_bounded_and_leave_retention_unchanged() {
        for schemas in [100, 1_000] {
            let backend = Arc::new(Backend::default());
            let storage = backend.storage("point-read");
            let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
            authority
                .initialize_fixture("catalog", schemas)
                .await
                .unwrap();
            let store = IndexedCaptureStore::new(storage.clone(), authority).unwrap();
            store
                .capture("point", Utc::now() + Duration::hours(1))
                .await
                .unwrap();
            store.protect("point", PIN).await.unwrap();
            let selector = storage
                .get_raw(&retention_pin_latest_path(PIN).unwrap())
                .await
                .unwrap();
            let epoch = storage
                .get_raw(crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap();
            store
                .authority
                .create_schema("catalog", "later", "later")
                .await
                .unwrap();
            storage.delete("indexed/head").await.unwrap();
            backend.counts.reset();
            let values = store
                .get_many_protected(
                    PIN,
                    &[
                        "kv/schema/name/catalog/existing_000000",
                        "kv/schema/name/catalog/later",
                        "kv/schema/name/catalog/existing_000000",
                    ],
                )
                .await
                .unwrap();
            assert!(values[0].is_some() && values[1].is_none());
            assert_eq!(values[0], values[2]);
            let counts = backend.counts.snapshot();
            assert_eq!(counts[4], 0);
            // Metadata plus a few indexed paths, independent of unrelated object count.
            assert!(counts[3] < 20 && counts[1] < 20, "{schemas}: {counts:?}");
            assert_eq!(
                storage
                    .get_raw(&retention_pin_latest_path(PIN).unwrap())
                    .await
                    .unwrap(),
                selector
            );
            assert_eq!(
                storage
                    .get_raw(crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH)
                    .await
                    .unwrap(),
                epoch
            );
            assert!(store.get_many_protected(PIN, &[]).await.is_err());
            assert!(
                store
                    .get_many_protected(PIN, &vec!["kv/catalog/catalog"; 33])
                    .await
                    .is_err()
            );
            assert!(
                store
                    .get_many_protected(PIN, &[&"x".repeat(641)])
                    .await
                    .is_err()
            );
            assert!(
                store
                    .get_many_protected(OTHER_PIN, &["kv/catalog/catalog"])
                    .await
                    .is_err()
            );
            let drift = backend.storage("different-workspace");
            let other_authority = Authority::new(drift.clone(), FIXTURE_ALLOCATION);
            let other_store = IndexedCaptureStore::new(drift.clone(), other_authority).unwrap();
            for object in storage.list("retention/pins/").await.unwrap() {
                drift
                    .put_raw(
                        object.as_str(),
                        storage.get_raw(object.as_str()).await.unwrap(),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
                    .unwrap();
            }
            let root: RootStorage = storage.clone().into();
            let selected = load_selected_retention_pin(&root, PIN).await.unwrap();
            let RetentionTarget::ExperimentalIndexedCapture(id) =
                selected.latest_revision().unwrap().target()
            else {
                unreachable!()
            };
            let descriptor_key = descriptor_path(id);
            drift
                .put_raw(
                    &descriptor_key,
                    storage.get_raw(&descriptor_key).await.unwrap(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
            assert!(
                other_store
                    .get_many_protected(PIN, &["kv/catalog/catalog"])
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn a_cold_protected_read_uses_the_path_and_allocation_of_the_format() {
        let (_, storage, store) = fixture().await;
        store.protect("saved", PIN).await.unwrap();
        for kind in ["captures", "protected"] {
            let prefix = format!("indexed/{kind}/");
            let stored = storage.list(&prefix).await.unwrap();
            assert_eq!(stored.len(), 1);
            for object in stored {
                let name = object.as_str().strip_prefix(&prefix).unwrap();
                assert_eq!(name.len(), 64, "{name}");
                assert!(name.bytes().all(|b| b.is_ascii_hexdigit()), "{name}");
            }
        }
        // The reclamation report knows only the names of the format.
        let plan = store.authority.plan_retention().await;
        assert_eq!(plan.refusal, None);
        storage.delete(HEAD).await.unwrap();
        let keys = ["kv/catalog/catalog"];
        let own = cold(&storage, FIXTURE_ALLOCATION);
        assert_eq!(
            own.get_many_protected(PIN, &keys).await.unwrap(),
            [Some(b"catalog".to_vec())]
        );
        for other in OTHER_ALLOCATIONS {
            let foreign = cold(&storage, other);
            assert!(foreign.get_many_protected(PIN, &keys).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_descriptor_at_the_old_path_is_never_used() {
        let (_, storage, store) = fixture().await;
        store.protect("saved", PIN).await.unwrap();
        let root: RootStorage = storage.clone().into();
        let selected = load_selected_retention_pin(&root, PIN).await.unwrap();
        let RetentionTarget::ExperimentalIndexedCapture(id) =
            selected.latest_revision().unwrap().target()
        else {
            unreachable!()
        };
        let descriptor = descriptor_path(id);
        let bytes = storage.get_raw(&descriptor).await.unwrap();
        let create = WritePrecondition::DoesNotExist;
        storage
            .put_raw(&format!("{descriptor}.json"), bytes.clone(), create.clone())
            .await
            .unwrap();
        storage.delete(&descriptor).await.unwrap();
        let keys = ["kv/catalog/catalog"];
        assert!(store.get_many_protected(PIN, &keys).await.is_err());
        assert!(store.protect("saved", PIN).await.is_err());
        let now = Utc::now();
        let mut roots = RetainedAuthorityRoots::new(&root, now);
        assert!(roots.next().await.is_err());
        assert!(crate::gc::load_protection_set(&storage, now).await.is_err());

        // A retry that finds only the pin revision does not select it either.
        let selector_path = retention_pin_latest_path(PIN).unwrap();
        storage.delete(&selector_path).await.unwrap();
        assert!(store.protect("saved", PIN).await.is_err());
        assert!(storage.head_raw(&selector_path).await.unwrap().is_none());
        assert!(storage.head_raw(&descriptor).await.unwrap().is_none());

        // Nothing but the path was wrong.
        storage.put_raw(&descriptor, bytes, create).await.unwrap();
        store.protect("saved", PIN).await.unwrap();
        assert!(store.get_many_protected(PIN, &keys).await.is_ok());
    }

    #[tokio::test]
    async fn protected_reads_reject_replaced_or_missing_consulted_objects_after_warming() {
        let (_, storage, store) = fixture().await;
        store.protect("saved", PIN).await.unwrap();
        let keys = ["kv/schema/name/catalog/existing_000000"];
        store.get_many_protected(PIN, &keys).await.unwrap();
        let record = store.read_record("saved", Utc::now()).await.unwrap();
        let observed = store
            .decode(&record)
            .unwrap()
            .get_many_cold(&keys)
            .await
            .unwrap();
        let used = observed.paths.last().unwrap();
        let bytes = storage.get_raw(used).await.unwrap();
        storage.delete(used).await.unwrap();
        assert!(store.get_many_protected(PIN, &keys).await.is_err());
        storage
            .put_raw(used, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        assert!(store.get_many_protected(PIN, &keys).await.is_err());
    }

    #[tokio::test]
    async fn protected_read_rechecks_capture_pin_and_deadline_after_point_io() {
        for changed in ["capture", "pin", "deadline"] {
            let (backend, storage, store) = fixture().await;
            let source = if changed == "deadline" {
                store
                    .capture("brief", Utc::now() + Duration::seconds(2))
                    .await
                    .unwrap();
                "brief"
            } else {
                "saved"
            };
            store.protect(source, PIN).await.unwrap();
            let (reached, resume) = backend.arm("read:/packs/", false);
            let mut read = Box::pin(
                store.get_many_protected(PIN, &["kv/schema/name/catalog/existing_000000"]),
            );
            tokio::select! {
                result = &mut read => panic!("point read did not pause: {result:?}"),
                _ = reached => {}
            }
            match changed {
                "capture" => {
                    let object = path(source).unwrap();
                    let bytes = storage.get_raw(&object).await.unwrap();
                    storage
                        .put_raw(&object, bytes, WritePrecondition::None)
                        .await
                        .unwrap();
                }
                "pin" => storage
                    .delete(&retention_pin_latest_path(PIN).unwrap())
                    .await
                    .unwrap(),
                _ => tokio::time::sleep(std::time::Duration::from_secs(3)).await,
            }
            resume.send(()).unwrap();
            assert!(read.await.is_err(), "{changed}");
        }
    }

    #[tokio::test]
    async fn indexed_pin_protects_complete_closure_and_expires_without_renewal() {
        let (_, storage, store) = fixture().await;
        let before = store
            .authority
            .create_schema("catalog", "before", "before")
            .await
            .unwrap()
            .token;
        store.authority.pack().await.unwrap();
        store.authority.checkpoint().await.unwrap();
        store
            .capture_at("packed", &before, Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        store.protect("packed", PIN).await.unwrap();
        let root: RootStorage = storage.clone().into();
        let selected = load_selected_retention_pin(&root, PIN).await.unwrap();
        let (descriptor, paths) = read_root(&root, &selected).await.unwrap();
        let protection = crate::gc::load_protection_set(&storage, Utc::now())
            .await
            .unwrap();
        assert!(paths.iter().all(|path| protection.protects_object(path)));
        let mut roots = RetainedAuthorityRoots::new(&root, Utc::now());
        assert_eq!(roots.next().await.unwrap().unwrap().required_paths, paths);
        assert!(roots.next().await.unwrap().is_none());
        let mut bounded = RetainedAuthorityRoots::new(&root, Utc::now());
        let mut budget = WorkspaceIoBudget::new();
        let bounded_root = bounded.next_bounded(&mut budget).await.unwrap().unwrap();
        assert_eq!(bounded_root.required_paths, paths);
        let versions = bounded.take_record_versions();
        assert!(descriptor.objects.iter().all(|object| versions.iter().any(
            |(path, version, size)| path == &object.path
                && version == &object.version
                && size == &object.size
        )));
        let mut exhausted = WorkspaceIoBudget::new();
        exhausted
            .charge_operations(crate::workspace_io_budget::OPERATIONS)
            .unwrap();
        assert!(
            retention_root_bounded(
                &root,
                selected.initial_revision().unwrap(),
                selected.latest_revision().unwrap(),
                &mut exhausted
            )
            .await
            .is_err()
        );
        let selector_path = retention_pin_latest_path(PIN).unwrap();
        let original = storage.get_raw(&selector_path).await.unwrap();
        store
            .authority
            .create_schema("catalog", "later", "later")
            .await
            .unwrap();
        store.protect("packed", PIN).await.unwrap();
        assert_eq!(storage.get_raw(&selector_path).await.unwrap(), original);
        assert!(store.protect("saved", PIN).await.is_err());
        // Isolated memory reclamation: retain exactly the registered indexed closure.
        for object in storage.list("indexed/").await.unwrap() {
            if !protection.protects_object(object.as_str()) {
                storage.delete(object.as_str()).await.unwrap();
            }
        }
        let cold_authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        let cold = IndexedCaptureStore::new(storage.clone(), cold_authority).unwrap();
        let rows = cold
            .get_many_protected(
                PIN,
                &[
                    "kv/schema/name/catalog/before",
                    "kv/schema/name/catalog/later",
                ],
            )
            .await
            .unwrap();
        assert!(rows[0].is_some() && rows[1].is_none());
        let future = descriptor.deadline + Duration::seconds(1);
        assert!(
            RetainedAuthorityRoots::new(&root, future)
                .next()
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !crate::gc::load_protection_set(&storage, future)
                .await
                .unwrap()
                .protects_object(&path("packed").unwrap())
        );
    }

    #[tokio::test]
    async fn missing_and_replaced_dependencies_block_root_resolution() {
        let (_, storage, store) = fixture().await;
        store.protect("saved", PIN).await.unwrap();
        let root: RootStorage = storage.clone().into();
        let selected = load_selected_retention_pin(&root, PIN).await.unwrap();
        let (descriptor, _) = read_root(&root, &selected).await.unwrap();
        let object = descriptor
            .objects
            .iter()
            .find(|object| object.path != path("saved").unwrap())
            .unwrap();
        let bytes = storage.get_raw(&object.path).await.unwrap();
        storage.delete(&object.path).await.unwrap();
        assert!(
            crate::gc::load_protection_set(&storage, Utc::now())
                .await
                .is_err()
        );
        storage
            .put_raw(&object.path, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        assert!(read_root(&root, &selected).await.is_err());
    }

    #[tokio::test]
    async fn lost_selector_response_reconciles_but_cancellation_keeps_epoch_in_flight() {
        for lose in [false, true] {
            let (backend, storage, store) = fixture().await;
            let (reached, release) = backend.arm("/latest.json", lose);
            let mut publication = Box::pin(store.protect("saved", PIN));
            tokio::select! {
                result = &mut publication => panic!("publication did not pause: {result:?}"),
                _ = reached => {}
            }
            if lose {
                release.send(()).unwrap();
                publication.await.unwrap();
                store.protect("saved", PIN).await.unwrap();
            } else {
                drop(publication);
                drop(release);
                let bytes = storage
                    .get_raw(crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH)
                    .await
                    .unwrap();
                let epoch: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(epoch["state"], "IN_FLIGHT");
                assert!(store.protect("saved", PIN).await.is_err());
            }
        }
    }

    #[tokio::test]
    async fn expiry_during_settlement_is_not_acknowledged_as_protection() {
        let (backend, storage, store) = fixture().await;
        store
            .capture("short", Utc::now() + Duration::seconds(2))
            .await
            .unwrap();
        let (selected, release_selector) = backend.arm("/latest.json", false);
        let mut publication = Box::pin(store.protect("short", PIN));
        tokio::select! {
            result = &mut publication => panic!("selector did not pause: {result:?}"),
            _ = selected => {}
        }
        let (settling, release_settlement) = backend.arm("mutation-epoch.json", false);
        release_selector.send(()).unwrap();
        tokio::select! {
            result = &mut publication => panic!("settlement did not pause: {result:?}"),
            _ = settling => {}
        }
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        release_settlement.send(()).unwrap();
        assert!(publication.await.is_err());
        let root: RootStorage = storage.into();
        assert!(
            RetainedAuthorityRoots::new(&root, Utc::now())
                .next()
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn partial_revision_reselects_original_descriptor_and_deadline() {
        let (_, storage, store) = fixture().await;
        store.protect("saved", PIN).await.unwrap();
        let root: RootStorage = storage.clone().into();
        let selected = load_selected_retention_pin(&root, PIN).await.unwrap();
        let target = selected.latest_revision().unwrap().target().clone();
        let selector_path = retention_pin_latest_path(PIN).unwrap();
        for other in OTHER_ALLOCATIONS {
            let foreign = cold(&storage, other);
            assert!(foreign.protect("saved", PIN).await.is_err(), "selected");
        }
        storage.delete(&selector_path).await.unwrap();
        for other in OTHER_ALLOCATIONS {
            let foreign = cold(&storage, other);
            assert!(foreign.protect("saved", PIN).await.is_err(), "partial");
            assert!(storage.head_raw(&selector_path).await.unwrap().is_none());
        }
        store
            .authority
            .create_schema("catalog", "later", "later")
            .await
            .unwrap();
        store.protect("saved", PIN).await.unwrap();
        assert_eq!(
            load_selected_retention_pin(&root, PIN)
                .await
                .unwrap()
                .latest_revision()
                .unwrap()
                .target(),
            &target
        );
        let drift = ScopedStorage::new(storage.backend().clone(), "tenant", "other").unwrap();
        let RetentionTarget::ExperimentalIndexedCapture(id) = &target else {
            unreachable!()
        };
        let descriptor_key = descriptor_path(id);
        drift
            .put_raw(
                &descriptor_key,
                storage.get_raw(&descriptor_key).await.unwrap(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let drift_root: RootStorage = drift.into();
        assert!(read_root(&drift_root, &selected).await.is_err());
        // Unsupported source and malformed operation IDs never select another root.
        assert!(store.protect("missing", OTHER_PIN).await.is_err());
        assert!(store.protect("saved", "invalid").await.is_err());
    }

    /// Indexed captures and holds protect their own files and keep each other's records.
    #[tokio::test]
    async fn indexed_pins_and_holds_are_protected_together() {
        use crate::managed_delta_holds::tests::workspace::{enrolled_r2, root_vector};
        use crate::managed_delta_holds::{ENROLLMENT_PATH, HOLD_SET_PATH};

        let (_, storage, store) = fixture_in("workspace").await;
        enrolled_r2(root_vector("03-renewed.json"))
            .install(&storage)
            .await;
        let epoch = async || {
            let path = crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
            serde_json::from_slice::<serde_json::Value>(&storage.get_raw(path).await.unwrap())
                .unwrap()
        };
        let before = epoch().await;
        store.protect("saved", PIN).await.unwrap();
        let after = epoch().await;
        assert_eq!(after["hold_set_witness"], before["hold_set_witness"]);
        assert!(after["epoch"].as_u64() > before["epoch"].as_u64());

        let root: RootStorage = storage.clone().into();
        let mut roots = RetainedAuthorityRoots::new(&root, Utc::now());
        let holds = roots.next().await.unwrap().unwrap().required_paths;
        let indexed = roots.next().await.unwrap().unwrap().required_paths;
        assert!(roots.next().await.unwrap().is_none());
        assert!(holds.contains(ENROLLMENT_PATH) && holds.contains(HOLD_SET_PATH));
        assert_eq!(holds.len(), 2 + 3, "one version with three files");
        assert!(holds.is_disjoint(&indexed));
        let protection = crate::gc::load_protection_set(&storage, Utc::now())
            .await
            .unwrap();
        let mut all = holds.iter().chain(&indexed);
        assert!(all.all(|path| protection.protects_object(path)));
    }
}
