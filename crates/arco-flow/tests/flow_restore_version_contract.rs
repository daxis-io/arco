//! Offline contract tests for Flow's restore and pointer version identities.
//!
//! These tests use a dedicated, test-only [`ContentVersionedBackend`] rather
//! than `MemoryBackend`. Its version tokens are content-derived:
//!
//! `cv1:<allocation>:<sha256(allocation, physical key, exact raw bytes)>`
//!
//! The fixture deliberately reports `has_non_reusable_version_cas() == false`,
//! because replacing or deleting an object and later restoring the exact same
//! raw bytes at the same physical key under the same allocation reproduces the
//! same version token. This models a reusable content-ETag-like store contract,
//! not a live AWS, R2, or GCS observation. Its explicit store assumptions are:
//!
//! - `put` checks its precondition and mutates atomically under one write lock.
//! - `get_bounded_with_meta` returns bytes and metadata from one read snapshot.
//! - `MatchesVersion` on a missing object fails with an empty `current_version`;
//!   `DoesNotExist` on an existing object fails with that object's version.
//! - A fresh physical allocation has the same logical tenant/workspace key
//!   layout but a distinct version namespace, so old allocation tokens do not
//!   authorize writes or matches in the fresh allocation.
//! - Each distinct allocation is modeled by a separate backend instance. A
//!   `ScopedStorage` handle retains the backend instance it was created with,
//!   so the retained old handle routes writes only to the old allocation. This
//!   models handle/backend affinity but not a provider-side shared namespace or
//!   object-store routing layer; production routing is outside this fixture.
//! - The mutation log records every successful `put` (including a rewrite of
//!   identical bytes, which leaves a content-derived version unchanged) and
//!   every successful `delete`, so negative tests can distinguish a rejected
//!   restore from an in-place rewrite that preserves bytes and version.
//!
//! Flow's public restore and provisioning entry points have no explicit
//! physical-allocation parameter. `restore_selected_cut` only accepts a
//! caller-supplied `expected_pointer_version`, while allocation is established
//! outside those APIs by the storage backend/scope. These tests therefore
//! verify the observable Flow version fence and separately verify the
//! lower-layer allocation-binding invariant directly on the fixture backend;
//! they do not claim that Flow's public installer binds a physical allocation
//! identity itself.

#![allow(clippy::expect_used, clippy::indexing_slicing, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arco_core::{
    DistributedLock, Error as CoreError, Result as CoreResult, ScopedStorage, WritePrecondition,
    WriteResult,
    storage::{ObjectMeta, StorageBackend},
};
use arco_flow::error::Result;
use arco_flow::orchestration::compactor::{CompactionResult, MicroCompactor};
use arco_flow::orchestration::events::{OrchestrationEvent, OrchestrationEventData, TriggerInfo};
use arco_flow::orchestration::ledger::LedgerWriter;
use arco_flow::orchestration_compaction_lock_path;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};

const TENANT: &str = "flow-restore-contract-tenant";
const WORKSPACE: &str = "flow-restore-contract-workspace";
const POINTER_PATH: &str = "state/orchestration/manifest.pointer.json";
const RESERVATION_PATH: &str = "state/orchestration/bootstrap-reservation.v1";
const PENDING_BYTES: &[u8] = br#"{"bootstrap":"pending-v1"}"#;

#[derive(Debug, Clone)]
struct RecordedWrite {
    path: String,
    data: Bytes,
    precondition: WritePrecondition,
}

#[derive(Debug, Clone)]
enum RecordedMutation {
    Put(RecordedWrite),
    Delete { path: String },
}

impl RecordedMutation {
    fn path(&self) -> &str {
        match self {
            Self::Put(write) => &write.path,
            Self::Delete { path } => path,
        }
    }
}

#[derive(Debug, Clone)]
struct StoredObject {
    data: Bytes,
    version: String,
    last_modified: DateTime<Utc>,
}

#[derive(Debug)]
struct ContentVersionedBackend {
    allocation: String,
    objects: RwLock<BTreeMap<String, StoredObject>>,
    mutations: Mutex<Vec<RecordedMutation>>,
}

impl ContentVersionedBackend {
    fn new(allocation: &str) -> Self {
        Self {
            allocation: allocation.to_owned(),
            objects: RwLock::new(BTreeMap::new()),
            mutations: Mutex::new(Vec::new()),
        }
    }

    fn version_for(&self, path: &str, data: &[u8]) -> String {
        let mut hasher = Sha256::new();
        for field in [self.allocation.as_bytes(), path.as_bytes(), data] {
            hasher.update((field.len() as u64).to_be_bytes());
            hasher.update(field);
        }
        format!("cv1:{}:{}", self.allocation, hex::encode(hasher.finalize()))
    }

    fn recorded_writes(&self) -> Vec<RecordedWrite> {
        self.mutations
            .lock()
            .expect("mutation log")
            .iter()
            .filter_map(|mutation| match mutation {
                RecordedMutation::Put(write) => Some(write.clone()),
                RecordedMutation::Delete { .. } => None,
            })
            .collect()
    }

    fn mutation_count(&self) -> usize {
        self.mutations.lock().expect("mutation log").len()
    }

    fn mutations_since(&self, start: usize) -> Vec<RecordedMutation> {
        self.mutations
            .lock()
            .expect("mutation log")
            .iter()
            .skip(start)
            .cloned()
            .collect()
    }

    fn destination_scope_mutations_since(&self, start: usize) -> Vec<RecordedMutation> {
        let scope_prefix = scope_prefix();
        let mut destination = Vec::new();
        for mutation in self.mutations_since(start) {
            let path = mutation.path();
            if path == orchestration_compaction_lock_path() {
                continue;
            }
            assert!(
                path.starts_with(&scope_prefix),
                "unexpected mutation outside destination scope: {path}"
            );
            destination.push(mutation);
        }
        destination
    }

    fn assert_no_destination_mutations_since(&self, start: usize, context: &str) {
        let mutations = self.destination_scope_mutations_since(start);
        assert!(
            mutations.is_empty(),
            "{context}: unexpected successful destination-scope mutations: {mutations:?}"
        );
    }
}

#[async_trait]
impl StorageBackend for ContentVersionedBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        // Exact raw-byte restoration under the same allocation reproduces the
        // content-derived version token, so tokens are reusable.
        false
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> CoreResult<(Bytes, ObjectMeta)> {
        let object = {
            let objects = self.objects.read().map_err(|_| lock_poisoned())?;
            objects.get(path).cloned()
        }
        .ok_or_else(|| CoreError::NotFound(format!("object not found: {path}")))?;
        if object.data.len() > max_bytes {
            return Err(CoreError::storage("object exceeds bounded read limit"));
        }
        let metadata = object_meta(path, &object);
        Ok((object.data, metadata))
    }

    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        let objects = self.objects.read().map_err(|_| lock_poisoned())?;
        objects
            .get(path)
            .map(|object| object.data.clone())
            .ok_or_else(|| CoreError::NotFound(format!("object not found: {path}")))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        let data = self.get(path).await?;
        let len = data.len();
        let start = usize::try_from(range.start).unwrap_or(usize::MAX);
        if start > len {
            return Err(CoreError::InvalidInput(format!(
                "range start {start} exceeds object length {len}"
            )));
        }
        let end = usize::try_from(range.end).unwrap_or(usize::MAX).min(len);
        if end < start {
            return Err(CoreError::InvalidInput(format!(
                "range end {end} is before start {start}"
            )));
        }
        Ok(data.slice(start..end))
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        let mut objects = self.objects.write().map_err(|_| lock_poisoned())?;
        let current_version = objects.get(path).map(|object| object.version.as_str());
        if let Some(failed_version) = rejected_version(&precondition, current_version) {
            return Ok(WriteResult::PreconditionFailed {
                current_version: failed_version,
            });
        }
        let version = self.version_for(path, &data);
        let stored_data = data.clone();
        objects.insert(
            path.to_owned(),
            StoredObject {
                data: stored_data,
                version: version.clone(),
                last_modified: Utc::now(),
            },
        );
        drop(objects);
        self.mutations
            .lock()
            .map_err(|_| lock_poisoned())?
            .push(RecordedMutation::Put(RecordedWrite {
                path: path.to_owned(),
                data,
                precondition,
            }));
        Ok(WriteResult::Success { version })
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        self.objects
            .write()
            .map_err(|_| lock_poisoned())?
            .remove(path);
        self.mutations
            .lock()
            .map_err(|_| lock_poisoned())?
            .push(RecordedMutation::Delete {
                path: path.to_owned(),
            });
        Ok(())
    }

    async fn list(&self, prefix: &str) -> CoreResult<Vec<ObjectMeta>> {
        let objects = self.objects.read().map_err(|_| lock_poisoned())?;
        Ok(objects
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(|(path, object)| object_meta(path, object))
            .collect())
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        let objects = self.objects.read().map_err(|_| lock_poisoned())?;
        Ok(objects.get(path).map(|object| object_meta(path, object)))
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        Ok(format!(
            "content-versioned://localhost/{path}?expires={}&signature=mock",
            expiry.as_secs()
        ))
    }
}

fn lock_poisoned() -> CoreError {
    CoreError::Internal {
        message: "lock poisoned".into(),
    }
}

fn object_meta(path: &str, object: &StoredObject) -> ObjectMeta {
    ObjectMeta {
        path: path.to_owned(),
        size: object.data.len() as u64,
        version: object.version.clone(),
        last_modified: Some(object.last_modified),
        etag: Some(format!("\"{}\"", object.version)),
    }
}

fn rejected_version(
    precondition: &WritePrecondition,
    current_version: Option<&str>,
) -> Option<String> {
    match precondition {
        WritePrecondition::DoesNotExist => current_version.map(str::to_owned),
        WritePrecondition::MatchesVersion(expected) => match current_version {
            Some(current) if current != expected.as_str() => Some(current.to_owned()),
            None => Some(String::new()),
            Some(_) => None,
        },
        WritePrecondition::None => None,
    }
}

fn scope_prefix() -> String {
    format!("tenant={TENANT}/workspace={WORKSPACE}/")
}

fn physical_key(path: &str) -> String {
    format!("{}{path}", scope_prefix())
}

fn run_event(run_id: &str) -> OrchestrationEvent {
    OrchestrationEvent::new_with_timestamp(
        TENANT,
        WORKSPACE,
        OrchestrationEventData::RunTriggered {
            run_id: run_id.into(),
            plan_id: format!("{run_id}-plan"),
            trigger: TriggerInfo::Manual {
                user_id: "restore-contract".into(),
            },
            root_assets: Vec::new(),
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        },
        Utc::now(),
    )
}

async fn append_event(storage: &ScopedStorage, event: &OrchestrationEvent) -> Result<String> {
    let path = LedgerWriter::event_path(event);
    let bytes = Bytes::from(serde_json::to_vec(event).expect("event serializes"));
    success_version(
        storage
            .put_raw(&path, bytes, WritePrecondition::DoesNotExist)
            .await?,
        "event append with DoesNotExist",
    )?;
    Ok(path)
}

async fn restore_fenced(
    destination: &MicroCompactor,
    storage: &ScopedStorage,
    cut: &[u8],
    expected_pointer_version: Option<&str>,
) -> Result<CompactionResult> {
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    let guard = lock.acquire(Duration::from_secs(30), 1).await?;
    let result = destination
        .restore_selected_cut(
            cut,
            expected_pointer_version,
            guard.fencing_token().sequence(),
            orchestration_compaction_lock_path(),
        )
        .await;
    guard.release().await?;
    result
}

async fn scoped_snapshot(storage: &ScopedStorage) -> Result<BTreeMap<String, (String, Bytes)>> {
    let mut snapshot = BTreeMap::new();
    for meta in storage.list_meta("").await? {
        let path = meta.path.to_string();
        let bytes = storage.get_raw(&path).await?;
        snapshot.insert(path, (meta.version, bytes));
    }
    Ok(snapshot)
}

fn cut_pointer_bytes(cut: &[u8]) -> Bytes {
    let cut: serde_json::Value = serde_json::from_slice(cut).expect("cut JSON");
    let encoded = cut["pointer"].as_str().expect("cut pointer");
    Bytes::from(STANDARD.decode(encoded).expect("cut pointer base64"))
}

fn decode_claim_envelope(bytes: &[u8]) -> (Bytes, u64, String) {
    let value: serde_json::Value = serde_json::from_slice(bytes).expect("envelope JSON");
    assert_eq!(value["envelope_version"].as_u64(), Some(1));
    let logical = value["logical_pointer_base64"]
        .as_str()
        .expect("logical pointer base64");
    let logical = Bytes::from(STANDARD.decode(logical).expect("logical pointer bytes"));
    let sequence = value["claim"]["lease_sequence"]
        .as_u64()
        .expect("lease sequence");
    let acquisition = value["claim"]["acquisition_id"]
        .as_str()
        .expect("acquisition identity")
        .to_owned();
    (logical, sequence, acquisition)
}

fn success_version(result: WriteResult, context: &str) -> Result<String> {
    match result {
        WriteResult::Success { version } => Ok(version),
        WriteResult::PreconditionFailed { current_version } => Err(CoreError::storage(format!(
            "{context}: expected success, precondition failed at '{current_version}'"
        ))
        .into()),
    }
}

fn precondition_version(result: WriteResult, context: &str) -> Result<String> {
    match result {
        WriteResult::PreconditionFailed { current_version } => Ok(current_version),
        WriteResult::Success { version } => Err(CoreError::storage(format!(
            "{context}: expected precondition failure, wrote version '{version}'"
        ))
        .into()),
    }
}

#[tokio::test]
async fn provisioning_and_exact_restore_repeat_content_derived_version() -> Result<()> {
    let backend = Arc::new(ContentVersionedBackend::new("alloc-restore"));
    assert!(!backend.has_non_reusable_version_cas());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    let compactor = MicroCompactor::new(storage.clone());

    MicroCompactor::provision_workspace(&storage).await?;
    let pending = storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(pending.0.as_ref(), PENDING_BYTES);
    let expected_pending = backend.version_for(&physical_key(POINTER_PATH), PENDING_BYTES);
    assert_eq!(pending.1.version, expected_pending);
    assert_eq!(pending.1.size, PENDING_BYTES.len() as u64);
    let reservation = storage
        .get_bounded_with_meta(RESERVATION_PATH, usize::MAX)
        .await?;
    assert_eq!(reservation.0.as_ref(), b"v1");
    let pending_version = pending.1.version;

    let event = run_event("restore-contract-run");
    let event_path = append_event(&storage, &event).await?;
    let event_write = backend
        .recorded_writes()
        .into_iter()
        .find(|write| write.path == physical_key(&event_path))
        .expect("recorded event append");
    assert!(matches!(
        event_write.precondition,
        WritePrecondition::DoesNotExist
    ));
    let before_duplicate_event = scoped_snapshot(&storage).await?;
    let duplicate_append_start = backend.mutation_count();
    assert!(
        append_event(&storage, &event).await.is_err(),
        "event append must require DoesNotExist"
    );
    assert_eq!(scoped_snapshot(&storage).await?, before_duplicate_event);
    backend.assert_no_destination_mutations_since(
        duplicate_append_start,
        "duplicate event append rejection",
    );

    compactor.compact_events(vec![event_path]).await?;
    let selected = storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_ne!(selected.0.as_ref(), PENDING_BYTES);
    assert_ne!(selected.1.version, pending_version);
    assert_eq!(
        selected.1.version,
        backend.version_for(&physical_key(POINTER_PATH), &selected.0)
    );
    let selected_version = selected.1.version;
    let selected_bytes = selected.0;

    let cut = compactor.export_selected_cut().await?;
    assert_eq!(cut_pointer_bytes(&cut), selected_bytes);
    let reservation_version = storage
        .head_raw(RESERVATION_PATH)
        .await?
        .expect("provisioned reservation")
        .version;

    storage.delete(POINTER_PATH).await?;
    assert!(storage.head_raw(POINTER_PATH).await?.is_none());
    assert_eq!(storage.get_raw(RESERVATION_PATH).await?.as_ref(), b"v1");

    let restored = restore_fenced(&compactor, &storage, &cut, None).await?;
    let restored_pointer = storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(
        restored_pointer.0, selected_bytes,
        "restore must write the exact raw selected pointer bytes"
    );
    assert_eq!(
        restored_pointer.1.version, selected_version,
        "exact raw-byte restoration must reproduce the content-derived version token"
    );
    assert_eq!(
        restored_pointer.1.version,
        backend.version_for(&physical_key(POINTER_PATH), &selected_bytes)
    );
    assert_eq!(restored.pointer_version, selected_version);
    assert_eq!(
        storage
            .get_bounded_with_meta(RESERVATION_PATH, usize::MAX)
            .await?
            .1
            .version,
        reservation_version
    );
    Ok(())
}

#[tokio::test]
async fn two_claimed_lease_identities_change_pointer_bytes_and_versions() -> Result<()> {
    let backend = Arc::new(ContentVersionedBackend::new("alloc-claims"));
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    let compactor = MicroCompactor::new(storage.clone());
    MicroCompactor::provision_workspace(&storage).await?;
    let event_path = append_event(&storage, &run_event("claims-run")).await?;
    compactor.compact_events(vec![event_path]).await?;

    let baseline_bytes = storage.get_raw(POINTER_PATH).await?;
    let baseline_version = storage
        .head_raw(POINTER_PATH)
        .await?
        .expect("baseline pointer")
        .version;
    let baseline_manifest = compactor.load_current_manifest_only().await?;
    let no_capabilities = BTreeSet::new();

    let first_guard = compactor.acquire_push_compaction_lease().await?;
    let first_sequence = first_guard.fencing_token().sequence();
    let first_acquisition = first_guard
        .acquisition_id()
        .expect("first acquisition identity")
        .to_string();
    assert_eq!(first_sequence, 1);
    let first_result = compactor
        .compact_events_claimed_requiring(Vec::new(), &no_capabilities, &first_guard)
        .await?;
    let first_bytes = storage.get_raw(POINTER_PATH).await?;
    let first_meta = storage
        .head_raw(POINTER_PATH)
        .await?
        .expect("first claimed pointer");
    let first_version = first_meta.version;
    first_guard.release().await?;

    let (first_logical, first_seen_sequence, first_seen_acquisition) =
        decode_claim_envelope(&first_bytes);
    assert_eq!(first_logical, baseline_bytes);
    assert_eq!(first_seen_sequence, first_sequence);
    assert_eq!(first_seen_acquisition, first_acquisition);
    assert_ne!(first_bytes, baseline_bytes);
    assert_ne!(first_version, baseline_version);
    assert_eq!(
        first_version,
        backend.version_for(&physical_key(POINTER_PATH), &first_bytes)
    );
    assert_eq!(first_result.pointer_version, first_version);
    assert_eq!(first_result.manifest_id, baseline_manifest.manifest_id);
    assert_eq!(
        first_result.manifest_revision,
        baseline_manifest.revision_ulid
    );

    let second_guard = compactor.acquire_push_compaction_lease().await?;
    let second_sequence = second_guard.fencing_token().sequence();
    let second_acquisition = second_guard
        .acquisition_id()
        .expect("second acquisition identity")
        .to_string();
    assert_eq!(second_sequence, 2);
    assert_ne!(second_acquisition, first_acquisition);
    let second_result = compactor
        .compact_events_claimed_requiring(Vec::new(), &no_capabilities, &second_guard)
        .await?;
    let second_bytes = storage.get_raw(POINTER_PATH).await?;
    let second_meta = storage
        .head_raw(POINTER_PATH)
        .await?
        .expect("second claimed pointer");
    let second_version = second_meta.version;
    second_guard.release().await?;

    let (second_logical, second_seen_sequence, second_seen_acquisition) =
        decode_claim_envelope(&second_bytes);
    assert_eq!(second_logical, baseline_bytes);
    assert_eq!(second_seen_sequence, second_sequence);
    assert_eq!(second_seen_acquisition, second_acquisition);
    assert_ne!(second_bytes, first_bytes);
    assert_ne!(second_version, first_version);
    assert_eq!(
        second_version,
        backend.version_for(&physical_key(POINTER_PATH), &second_bytes)
    );
    assert_eq!(second_result.pointer_version, second_version);
    assert_eq!(second_result.manifest_id, baseline_manifest.manifest_id);
    assert_eq!(
        second_result.manifest_revision,
        baseline_manifest.revision_ulid
    );
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn stale_expected_version_rejects_before_recreating_pointer_bytes_or_version() -> Result<()> {
    let source_backend = Arc::new(ContentVersionedBackend::new("alloc-history-source"));
    let source_storage = ScopedStorage::new(source_backend, TENANT, WORKSPACE)?;
    let source = MicroCompactor::new(source_storage.clone());
    MicroCompactor::provision_workspace(&source_storage).await?;
    let mut cuts = Vec::new();
    for index in 1..=3 {
        let event_path =
            append_event(&source_storage, &run_event(&format!("history-run-{index}"))).await?;
        source.compact_events(vec![event_path]).await?;
        cuts.push(source.export_selected_cut().await?);
    }

    let destination_backend = Arc::new(ContentVersionedBackend::new("alloc-history-dest"));
    let destination_storage = ScopedStorage::new(destination_backend.clone(), TENANT, WORKSPACE)?;
    let destination = MicroCompactor::new(destination_storage.clone());

    restore_fenced(&destination, &destination_storage, &cuts[0], None).await?;
    let cut1_pointer = destination_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(cut1_pointer.0, cut_pointer_bytes(&cuts[0]));
    let cut1_version = cut1_pointer.1.version;

    restore_fenced(
        &destination,
        &destination_storage,
        &cuts[1],
        Some(&cut1_version),
    )
    .await?;
    let cut2_pointer = destination_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(cut2_pointer.0, cut_pointer_bytes(&cuts[1]));
    let cut2_version = cut2_pointer.1.version;
    let cut2_bytes = cut2_pointer.0;

    let before_stale = scoped_snapshot(&destination_storage).await?;
    let stale_restore_start = destination_backend.mutation_count();
    let stale_error = restore_fenced(
        &destination,
        &destination_storage,
        &cuts[2],
        Some(&cut1_version),
    )
    .await
    .expect_err("stale cut1 version must reject cut3 install");
    assert!(
        stale_error.to_string().contains("destination head changed"),
        "{stale_error}"
    );
    destination_backend
        .assert_no_destination_mutations_since(stale_restore_start, "stale restore rejection");
    assert_eq!(scoped_snapshot(&destination_storage).await?, before_stale);
    assert_eq!(destination_storage.get_raw(POINTER_PATH).await?, cut2_bytes);
    assert_eq!(
        destination_storage
            .head_raw(POINTER_PATH)
            .await?
            .expect("destination pointer")
            .version,
        cut2_version
    );

    let physical_pointer = physical_key(POINTER_PATH);
    let stale_lower_start = destination_backend.mutation_count();
    let stale_lower = destination_backend
        .put(
            physical_pointer.as_str(),
            cut_pointer_bytes(&cuts[0]),
            WritePrecondition::MatchesVersion(cut1_version.clone()),
        )
        .await?;
    assert_eq!(
        precondition_version(stale_lower, "stale lower-layer pointer CAS")?,
        cut2_version
    );
    destination_backend.assert_no_destination_mutations_since(
        stale_lower_start,
        "stale lower-layer pointer CAS rejection",
    );
    let still_cut2 = destination_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(still_cut2.0, cut2_bytes);
    assert_eq!(still_cut2.1.version, cut2_version);

    let recreated = success_version(
        destination_backend
            .put(
                physical_pointer.as_str(),
                cut_pointer_bytes(&cuts[0]),
                WritePrecondition::MatchesVersion(cut2_version),
            )
            .await?,
        "current-version lower-layer pointer CAS",
    )?;
    assert_eq!(recreated, cut1_version);
    let recreated_pointer = destination_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(recreated_pointer.0, cut_pointer_bytes(&cuts[0]));
    assert_eq!(recreated_pointer.1.version, cut1_version);
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn fresh_physical_allocation_cannot_be_addressed_by_old_scope_write() -> Result<()> {
    let old_backend = Arc::new(ContentVersionedBackend::new("alloc-old"));
    let old_storage = ScopedStorage::new(old_backend.clone(), TENANT, WORKSPACE)?;
    let old_compactor = MicroCompactor::new(old_storage.clone());
    MicroCompactor::provision_workspace(&old_storage).await?;
    let old_pending = old_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(old_pending.0.as_ref(), PENDING_BYTES);
    let old_pending_version = old_pending.1.version;

    let old_event1 = append_event(&old_storage, &run_event("old-run-1")).await?;
    old_compactor.compact_events(vec![old_event1]).await?;
    let old_cut1 = old_compactor.export_selected_cut().await?;
    let old_selected1 = old_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(old_selected1.0, cut_pointer_bytes(&old_cut1));
    let old_selected1_version = old_selected1.1.version;
    let old_selected1_bytes = old_selected1.0;
    assert_ne!(old_selected1_version, old_pending_version);

    let old_event2 = append_event(&old_storage, &run_event("old-run-2")).await?;
    old_compactor.compact_events(vec![old_event2]).await?;
    let old_cut2 = old_compactor.export_selected_cut().await?;
    let old_selected2 = old_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(old_selected2.0, cut_pointer_bytes(&old_cut2));
    let old_selected2_version = old_selected2.1.version;
    let old_selected2_bytes = old_selected2.0;

    let physical_pointer = physical_key(POINTER_PATH);
    let old_pointer_write = old_backend
        .recorded_writes()
        .into_iter()
        .find(|write| {
            write.path == physical_pointer
                && write.data == old_selected1_bytes
                && matches!(
                    &write.precondition,
                    WritePrecondition::MatchesVersion(version) if version == &old_pending_version
                )
        })
        .expect("source recorded selected pointer CAS replacing pending");

    // Model limit: allocations are distinct fixture backend instances. A
    // retained ScopedStorage handle stays bound to its original backend, so
    // the old-handle write below cannot reach the fresh backend by
    // construction; this does not model a shared provider routing layer.
    // Direct cross-allocation precondition probes below submit the old write
    // explicitly to fresh_backend to show old-scope version tokens cannot
    // authorize fresh allocation state; the retained old-handle write after
    // fresh state is installed separately checks handle routing.
    let fresh_backend = Arc::new(ContentVersionedBackend::new("alloc-fresh"));
    let fresh_storage = ScopedStorage::new(fresh_backend.clone(), TENANT, WORKSPACE)?;
    let fresh_compactor = MicroCompactor::new(fresh_storage.clone());

    let empty_replay_start = fresh_backend.mutation_count();
    let empty_replay = precondition_version(
        fresh_backend
            .put(
                &old_pointer_write.path,
                old_pointer_write.data.clone(),
                old_pointer_write.precondition.clone(),
            )
            .await?,
        "old pointer write against empty fresh allocation",
    )?;
    assert!(empty_replay.is_empty());
    assert!(fresh_storage.list_meta("").await?.is_empty());
    assert!(fresh_backend.recorded_writes().is_empty());
    fresh_backend.assert_no_destination_mutations_since(
        empty_replay_start,
        "old pointer write against empty fresh allocation",
    );

    MicroCompactor::provision_workspace(&fresh_storage).await?;
    let fresh_pending = fresh_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(fresh_pending.0, old_pending.0);
    assert_eq!(fresh_pending.0.as_ref(), PENDING_BYTES);
    let fresh_pending_version = fresh_pending.1.version;
    assert_ne!(fresh_pending_version, old_pending_version);
    assert_eq!(
        fresh_pending_version,
        fresh_backend.version_for(&physical_key(POINTER_PATH), PENDING_BYTES)
    );

    let fresh_after_provision = scoped_snapshot(&fresh_storage).await?;
    let fresh_mutations_after_provision = fresh_backend.mutation_count();
    let provisioned_replay = precondition_version(
        fresh_backend
            .put(
                &old_pointer_write.path,
                old_pointer_write.data.clone(),
                old_pointer_write.precondition.clone(),
            )
            .await?,
        "old pointer write against provisioned fresh allocation",
    )?;
    assert_eq!(provisioned_replay, fresh_pending_version);
    assert_eq!(
        scoped_snapshot(&fresh_storage).await?,
        fresh_after_provision
    );
    assert_eq!(
        fresh_backend.mutation_count(),
        fresh_mutations_after_provision
    );
    fresh_backend.assert_no_destination_mutations_since(
        fresh_mutations_after_provision,
        "old pointer write against provisioned fresh allocation",
    );

    let stale_pending_start = fresh_backend.mutation_count();
    let stale_pending_error = restore_fenced(
        &fresh_compactor,
        &fresh_storage,
        &old_cut1,
        Some(&old_pending_version),
    )
    .await
    .expect_err("old pending token must reject fresh-allocation restore");
    assert!(
        stale_pending_error
            .to_string()
            .contains("destination head changed"),
        "{stale_pending_error}"
    );
    fresh_backend.assert_no_destination_mutations_since(
        stale_pending_start,
        "stale pending-token restore rejection",
    );
    assert_eq!(
        scoped_snapshot(&fresh_storage).await?,
        fresh_after_provision
    );

    let restored1 = restore_fenced(&fresh_compactor, &fresh_storage, &old_cut1, None).await?;
    let fresh_selected1 = fresh_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(fresh_selected1.0, old_selected1_bytes);
    let fresh_selected1_version = fresh_selected1.1.version;
    assert_ne!(fresh_selected1_version, old_selected1_version);
    assert_eq!(
        fresh_selected1_version,
        fresh_backend.version_for(&physical_key(POINTER_PATH), &old_selected1_bytes)
    );
    assert_eq!(restored1.pointer_version, fresh_selected1_version);

    let before_stale_cut2 = scoped_snapshot(&fresh_storage).await?;
    let stale_cut2_start = fresh_backend.mutation_count();
    let stale_cut2_error = restore_fenced(
        &fresh_compactor,
        &fresh_storage,
        &old_cut2,
        Some(&old_selected1_version),
    )
    .await
    .expect_err("old allocation selected token must reject fresh-allocation restore");
    assert!(
        stale_cut2_error
            .to_string()
            .contains("destination head changed"),
        "{stale_cut2_error}"
    );
    fresh_backend.assert_no_destination_mutations_since(
        stale_cut2_start,
        "stale selected-token restore rejection",
    );
    assert_eq!(scoped_snapshot(&fresh_storage).await?, before_stale_cut2);

    let restored2 = restore_fenced(
        &fresh_compactor,
        &fresh_storage,
        &old_cut2,
        Some(&fresh_selected1_version),
    )
    .await?;
    let fresh_selected2 = fresh_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(fresh_selected2.0, old_selected2_bytes);
    let fresh_selected2_version = fresh_selected2.1.version;
    assert_ne!(fresh_selected2_version, old_selected2_version);
    assert_eq!(
        fresh_selected2_version,
        fresh_backend.version_for(&physical_key(POINTER_PATH), &old_selected2_bytes)
    );
    assert_eq!(restored2.pointer_version, fresh_selected2_version);

    // A write through the retained old ScopedStorage handle, using a valid
    // precondition for the old allocation's current pointer, must succeed in
    // the old scope and leave the fresh scope byte-for-byte and version-for-
    // version unchanged without a successful fresh-scope mutation (including a
    // same-byte rewrite that would preserve the content-derived version).
    let fresh_selected_snapshot = scoped_snapshot(&fresh_storage).await?;
    let fresh_mutation_start = fresh_backend.mutation_count();
    let old_scope_bytes = Bytes::from_static(br#"{"old-scope":"post-fresh-write"}"#);
    let old_scope_start = old_backend.mutation_count();
    let old_scope_version = success_version(
        old_storage
            .put_raw(
                POINTER_PATH,
                old_scope_bytes.clone(),
                WritePrecondition::MatchesVersion(old_selected2_version.clone()),
            )
            .await?,
        "retained old-scope pointer write",
    )?;
    assert_ne!(old_scope_version, old_selected2_version);
    assert_eq!(
        old_scope_version,
        old_backend.version_for(&physical_key(POINTER_PATH), &old_scope_bytes)
    );
    let old_after = old_storage
        .get_bounded_with_meta(POINTER_PATH, usize::MAX)
        .await?;
    assert_eq!(old_after.0, old_scope_bytes);
    assert_eq!(old_after.1.version, old_scope_version);
    assert!(
        old_backend
            .destination_scope_mutations_since(old_scope_start)
            .iter()
            .any(|mutation| matches!(
                mutation,
                RecordedMutation::Put(write)
                    if write.path == physical_pointer
                        && write.data == old_scope_bytes
                        && matches!(
                            &write.precondition,
                            WritePrecondition::MatchesVersion(version)
                                if version == &old_selected2_version
                        )
            )),
        "retained old handle write must be recorded in the old allocation"
    );
    assert_eq!(
        fresh_backend.mutation_count(),
        fresh_mutation_start,
        "retained old handle must not mutate the fresh allocation"
    );
    fresh_backend.assert_no_destination_mutations_since(
        fresh_mutation_start,
        "retained old-scope handle write",
    );
    assert_eq!(
        scoped_snapshot(&fresh_storage).await?,
        fresh_selected_snapshot,
        "fresh-scope snapshot must be unchanged by an old-scope write"
    );
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn lower_layer_version_tokens_bind_physical_allocation_and_raw_bytes() -> Result<()> {
    let allocation_a = Arc::new(ContentVersionedBackend::new("alloc-a"));
    let allocation_b = Arc::new(ContentVersionedBackend::new("alloc-b"));
    let key = physical_key(POINTER_PATH);
    let first_bytes = Bytes::from_static(PENDING_BYTES);
    let second_bytes = Bytes::from_static(br#"{"bootstrap":"pending-v2"}"#);
    let third_bytes = Bytes::from_static(br#"{"bootstrap":"pending-v3"}"#);

    let first_version = success_version(
        allocation_a
            .put(
                key.as_str(),
                first_bytes.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await?,
        "allocation A first write",
    )?;
    assert_eq!(first_version, allocation_a.version_for(&key, &first_bytes));
    assert!(first_version.starts_with("cv1:alloc-a:"));
    let fresh_version = success_version(
        allocation_b
            .put(
                key.as_str(),
                first_bytes.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await?,
        "allocation B first write",
    )?;
    assert_eq!(fresh_version, allocation_b.version_for(&key, &first_bytes));
    assert!(fresh_version.starts_with("cv1:alloc-b:"));
    assert_ne!(first_version, fresh_version);

    let rejected_on_fresh_start = allocation_b.mutation_count();
    let rejected_on_fresh = precondition_version(
        allocation_b
            .put(
                key.as_str(),
                second_bytes.clone(),
                WritePrecondition::MatchesVersion(first_version.clone()),
            )
            .await?,
        "old allocation token on fresh allocation",
    )?;
    assert_eq!(rejected_on_fresh, fresh_version);
    allocation_b.assert_no_destination_mutations_since(
        rejected_on_fresh_start,
        "old allocation token on fresh allocation",
    );
    assert_eq!(allocation_b.get(&key).await?, first_bytes);
    assert_eq!(
        allocation_b
            .head(&key)
            .await?
            .expect("fresh allocation object")
            .version,
        fresh_version
    );

    let second_version = success_version(
        allocation_a
            .put(
                key.as_str(),
                second_bytes.clone(),
                WritePrecondition::MatchesVersion(first_version.clone()),
            )
            .await?,
        "allocation A second write",
    )?;
    assert_ne!(second_version, first_version);

    let stale_rejection_start = allocation_a.mutation_count();
    let stale_rejection = precondition_version(
        allocation_a
            .put(
                key.as_str(),
                third_bytes.clone(),
                WritePrecondition::MatchesVersion(first_version.clone()),
            )
            .await?,
        "stale allocation A token",
    )?;
    assert_eq!(stale_rejection, second_version);
    allocation_a
        .assert_no_destination_mutations_since(stale_rejection_start, "stale allocation A token");
    assert_eq!(allocation_a.get(&key).await?, second_bytes);
    assert_eq!(
        allocation_a
            .head(&key)
            .await?
            .expect("allocation A object")
            .version,
        second_version
    );

    let repeated_version = success_version(
        allocation_a
            .put(
                key.as_str(),
                first_bytes.clone(),
                WritePrecondition::MatchesVersion(second_version.clone()),
            )
            .await?,
        "allocation A exact raw-byte restore",
    )?;
    assert_eq!(repeated_version, first_version);
    assert_eq!(allocation_a.get(&key).await?, first_bytes);

    let recorded_original = allocation_a
        .recorded_writes()
        .into_iter()
        .find(|write| {
            write.path == key
                && write.data == second_bytes
                && matches!(
                    &write.precondition,
                    WritePrecondition::MatchesVersion(version) if version == &first_version
                )
        })
        .expect("recorded original allocation A write");
    let replayed_on_fresh_start = allocation_b.mutation_count();
    let replayed_on_fresh = precondition_version(
        allocation_b
            .put(
                &recorded_original.path,
                recorded_original.data,
                recorded_original.precondition,
            )
            .await?,
        "replayed original allocation A write on allocation B",
    )?;
    assert_eq!(replayed_on_fresh, fresh_version);
    allocation_b.assert_no_destination_mutations_since(
        replayed_on_fresh_start,
        "replayed original allocation A write on allocation B",
    );
    assert_eq!(allocation_b.get(&key).await?, first_bytes);
    Ok(())
}
