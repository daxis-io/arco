//! Experimental coordinated captures, without production retained-root admission.
pub(crate) mod protection;

use std::sync::Arc;

use arco_core::lock::DistributedLock;
use arco_core::{RootStorage, ScopedAuthorityStore, ScopedStorage};
use arco_indexed_state::{Authority, CapturedRevision, Token};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{CatalogError, Result};
use crate::retention_coordination::{RetentionMutationEpoch, RetentionMutationKind};
use crate::workspace_snapshot::{
    RETENTION_GC_LOCK_MAX_RETRIES, RETENTION_GC_LOCK_PATH, RETENTION_GC_LOCK_TTL,
};

const RECORD_LIMIT: usize = 384 * 1024;
const HEAD_LIMIT: usize = 256 * 1024;

/// Experimental immutable capture publisher using the existing retention epoch.
/// Its records are not registered GC roots or production authority references.
#[derive(Clone)]
pub struct IndexedCaptureStore {
    storage: ScopedStorage,
    authority: Authority,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    capture_id: String,
    scope: String,
    deadline: DateTime<Utc>,
    epoch: u64,
    head_base64: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    selected: Option<Token>,
}

impl Record {
    fn valid_revision_encoding(&self) -> bool {
        matches!((self.version, &self.selected), (1, None) | (2, Some(_)))
    }
}

/// Deadline-checked, in-process preparation of a captured revision's closure.
/// This is not a registered root and must not authorize garbage collection.
pub struct IndexedCaptureInventory {
    store: IndexedCaptureStore,
    record: Record,
    record_bytes: bytes::Bytes,
    record_version: String,
    inventory: arco_indexed_state::DependencyInventory,
}

impl IndexedCaptureInventory {
    /// Advances a bounded traversal after rereading the exact unexpired record.
    ///
    /// # Errors
    /// Rejects changed/expired records, missing dependencies or exhausted budgets.
    pub async fn advance(&mut self) -> Result<arco_indexed_state::Work> {
        let (_, bytes, version) = self
            .store
            .read_record_bound(&self.record.capture_id, Utc::now())
            .await?;
        if bytes != self.record_bytes || version != self.record_version {
            return Err(invalid("capture record changed during inventory"));
        }
        let deadline = self.record.deadline;
        let store = &self.store;
        let id = &self.record.capture_id;
        let expected_bytes = &self.record_bytes;
        let expected_version = &self.record_version;
        self.inventory
            .advance(|| async {
                let (_, bytes, version) = store
                    .read_record_bound(id, Utc::now())
                    .await
                    .map_err(admission_error)?;
                if bytes != expected_bytes || &version != expected_version || deadline <= Utc::now()
                {
                    return Err(arco_indexed_state::Error::Invalid(
                        "capture changed or expired during inventory",
                    ));
                }
                Ok(())
            })
            .await
            .map_err(engine_error)
    }

    /// Returns complete paths while the capture deadline remains valid.
    /// This does not revalidate liveness or extend retention.
    #[must_use]
    pub fn paths(&self) -> Option<Vec<String>> {
        if self.record.deadline <= Utc::now() {
            return None;
        }
        let mut paths = self.inventory.paths()?;
        // The identifier was validated when the record was loaded.
        paths.push(path(&self.record.capture_id).ok()?);
        paths.sort();
        paths.dedup();
        Some(paths)
    }
}

fn invalid(message: impl Into<String>) -> CatalogError {
    CatalogError::Validation {
        message: message.into(),
    }
}

fn engine_error(error: arco_indexed_state::Error) -> CatalogError {
    match error {
        arco_indexed_state::Error::Storage(error) => error.into(),
        other => invalid(other.to_string()),
    }
}

fn admission_error(error: CatalogError) -> arco_indexed_state::Error {
    match error {
        CatalogError::Storage { message } => {
            arco_indexed_state::Error::Storage(arco_core::Error::storage(message))
        }
        _ => arco_indexed_state::Error::Invalid("capture record unavailable during inventory"),
    }
}

fn path(id: &str) -> Result<String> {
    if id.is_empty() || id.len() > 128 {
        return Err(invalid("capture identifier byte bound"));
    }
    Ok(format!(
        "indexed/captures/{}",
        hex::encode(Sha256::digest(id.as_bytes()))
    ))
}

impl IndexedCaptureStore {
    /// Binds one exact backend/scope and explicitly selected experimental codec.
    ///
    /// # Errors
    /// Rejects an authority configured for a different storage root.
    pub fn new(storage: ScopedStorage, authority: Authority) -> Result<Self> {
        if !authority.matches_storage(&storage) {
            return Err(invalid("indexed capture authority root differs"));
        }
        Ok(Self { storage, authority })
    }

    /// Reads the selected revision or a historical revision within the existing
    /// control token window. Historical revisions require a trusted publication time.
    ///
    /// The indexed journal currently retains its history during packing and
    /// checkpointing. This check creates no pin and grants no reclamation authority.
    ///
    /// # Errors
    /// Rejects unselected, expired and untimed historical revisions and missing data.
    pub async fn get_many_in_token_window(
        &self,
        token: &Token,
        keys: &[&str],
    ) -> Result<(Vec<Option<Vec<u8>>>, arco_indexed_state::Work)> {
        self.get_many_in_token_window_with_clock(token, keys, Utc::now)
            .await
    }

    async fn get_many_in_token_window_with_clock(
        &self,
        token: &Token,
        keys: &[&str],
        mut now: impl FnMut() -> DateTime<Utc> + Send,
    ) -> Result<(Vec<Option<Vec<u8>>>, arco_indexed_state::Work)> {
        self.authority
            .get_many_at_with(token, keys, move |is_current| {
                if is_current {
                    return Ok(());
                }
                let now = now().timestamp_millis();
                let window = Duration::days(super::control_mvp::CONTROL_MVP_TOKEN_RETENTION_DAYS);
                let cutoff = now.saturating_sub(window.num_milliseconds());
                let time = token.committed_at_ms();
                if time > cutoff && time <= now {
                    Ok(())
                } else {
                    Err(arco_indexed_state::Error::Invalid(
                        "indexed revision has no live token-window evidence",
                    ))
                }
            })
            .await
            .map_err(engine_error)
    }

    async fn read_record(&self, id: &str, now: DateTime<Utc>) -> Result<Record> {
        self.read_record_bound(id, now)
            .await
            .map(|(record, _, _)| record)
    }

    async fn read_record_bound(
        &self,
        id: &str,
        now: DateTime<Utc>,
    ) -> Result<(Record, bytes::Bytes, String)> {
        let store = ScopedAuthorityStore::new(self.storage.clone().into());
        let (bytes, meta) = store
            .get_bounded_with_meta(&path(id)?, RECORD_LIMIT)
            .await?;
        if bytes.len() as u64 != meta.size || meta.version.is_empty() {
            return Err(invalid("capture record byte/version binding"));
        }
        let record = self.decode_record(id, now, &bytes)?;
        Ok((record, bytes, meta.version))
    }

    fn decode_record(&self, id: &str, now: DateTime<Utc>, bytes: &[u8]) -> Result<Record> {
        let record: Record = serde_json::from_slice(bytes).map_err(|e| invalid(e.to_string()))?;
        if !record.valid_revision_encoding()
            || record.epoch == 0
            || record.capture_id != id
            || record.scope != self.storage.scope().prefix()
            || record.deadline <= now.max(Utc::now())
        {
            return Err(invalid("capture record identity, scope or expiry"));
        }
        Ok(record)
    }

    fn decode(&self, record: &Record) -> Result<CapturedRevision> {
        if record.head_base64.len() > HEAD_LIMIT.div_ceil(3) * 4 {
            return Err(invalid("capture HEAD byte bound"));
        }
        let bytes = STANDARD
            .decode(&record.head_base64)
            .map_err(|e| invalid(e.to_string()))?;
        if STANDARD.encode(&bytes) != record.head_base64 {
            return Err(invalid("capture HEAD encoding"));
        }
        self.authority
            .decode_capture_at(&bytes, record.selected.as_ref())
            .map_err(engine_error)
    }

    /// Resolves an unexpired capture without selecting live HEAD or renewing it.
    ///
    /// # Errors
    /// Rejects missing, malformed, expired, wrong-scope or incompatible records.
    pub async fn resolve(&self, id: &str) -> Result<CapturedRevision> {
        let record = self.read_record(id, Utc::now()).await?;
        let mut selected = self.decode(&record)?;
        if record.selected.is_some() {
            selected
                .verify_selected_root()
                .await
                .map_err(engine_error)?;
        }
        if record.deadline <= Utc::now() {
            return Err(invalid("capture expired during resolution"));
        }
        Ok(selected)
    }

    /// Inventories the capture record and dependencies for its exact revision.
    ///
    /// Uses a cold engine traversal, returns sorted scope-relative object paths,
    /// and never publishes a root or authorizes deletion. The caller must hold
    /// retention coordination and bind these observations before protecting objects.
    ///
    /// # Errors
    /// Rejects expired/malformed records, missing dependencies or exhausted budgets.
    pub async fn dependency_paths(
        &self,
        id: &str,
    ) -> Result<(Vec<String>, arco_indexed_state::Work)> {
        let record = self.read_record(id, Utc::now()).await?;
        let selected = self.decode(&record)?;
        let (mut paths, work) = selected.dependency_paths().await.map_err(engine_error)?;
        if record.deadline <= Utc::now() {
            return Err(invalid("capture expired during inventory"));
        }
        paths.push(path(id)?);
        paths.sort();
        paths.dedup();
        Ok((paths, work))
    }

    /// Starts bounded resumable preparation of the exact captured revision.
    /// The cursor is process-local; process death requires restarting preparation.
    ///
    /// # Errors
    /// Rejects missing, malformed, expired or incompatible capture records.
    pub async fn inventory(&self, id: &str) -> Result<IndexedCaptureInventory> {
        let (record, record_bytes, record_version) = self.read_record_bound(id, Utc::now()).await?;
        let inventory = self.decode(&record)?.inventory();
        Ok(IndexedCaptureInventory {
            store: self.clone(),
            record,
            record_bytes,
            record_version,
            inventory,
        })
    }

    /// Captures one exact source under the existing durable retention epoch.
    /// Reusing an ID returns its original source and requires the same deadline.
    /// This publishes a capture record, not GC protection or a production token.
    ///
    /// # Errors
    /// Rejects invalid deadlines/IDs, conflicts, unfinished epochs and storage errors.
    pub async fn capture(&self, id: &str, deadline: DateTime<Utc>) -> Result<CapturedRevision> {
        self.capture_selection(id, deadline, None).await
    }

    /// Captures an exact committed indexed revision, using the same retention window
    /// and coordinator as current capture. Packing and checkpointing preserve its identity.
    /// Use `protect` to register dependencies before relying on the capture for GC protection.
    ///
    /// # Errors
    /// Rejects missing or mismatched revisions, conflicting retries and invalid deadlines.
    pub async fn capture_at(
        &self,
        id: &str,
        token: &Token,
        deadline: DateTime<Utc>,
    ) -> Result<CapturedRevision> {
        self.capture_selection(id, deadline, Some(token)).await
    }

    async fn capture_selection(
        &self,
        id: &str,
        deadline: DateTime<Utc>,
        token: Option<&Token>,
    ) -> Result<CapturedRevision> {
        let object = path(id)?;
        let now = Utc::now();
        let maximum = now
            .checked_add_signed(Duration::days(
                super::control_mvp::CONTROL_MVP_TOKEN_RETENTION_DAYS,
            ))
            .ok_or_else(|| invalid("capture deadline overflow"))?;
        if deadline <= now || deadline > maximum {
            return Err(invalid(
                "capture deadline exceeds the existing source window",
            ));
        }
        let operation_id = format!(
            "indexed-capture-{}",
            hex::encode(Sha256::digest(id.as_bytes()))
        );
        let root: RootStorage = self.storage.clone().into();
        let mut guard = DistributedLock::new(Arc::new(root.clone()), RETENTION_GC_LOCK_PATH)
            .acquire_with_operation(
                RETENTION_GC_LOCK_TTL,
                RETENTION_GC_LOCK_MAX_RETRIES,
                Some(operation_id.clone()),
            )
            .await?;
        let mut epoch = match RetentionMutationEpoch::claim(
            root,
            &mut guard,
            RetentionMutationKind::CatalogCheckpointPublish,
            operation_id,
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
            if self.storage.head_raw(&object).await?.is_some() {
                let record = self.read_record(id, Utc::now()).await?;
                if record.deadline != deadline || record.selected.as_ref() != token {
                    return Err(invalid("capture retry revision or deadline differs"));
                }
                let mut selected = self.decode(&record)?;
                if token.is_some() {
                    selected
                        .verify_selected_root()
                        .await
                        .map_err(engine_error)?;
                }
                return Ok(selected);
            }
            let selected = match token {
                Some(token) => self.authority.capture_at(token).await,
                None => self.authority.capture_current().await,
            }
            .map_err(engine_error)?;
            let record = Record {
                version: if token.is_some() { 2 } else { 1 },
                capture_id: id.into(),
                scope: self.storage.scope().prefix(),
                deadline,
                epoch: epoch.epoch(),
                head_base64: STANDARD.encode(selected.encoded()),
                selected: token.cloned(),
            };
            let bytes = serde_json::to_vec(&record).map_err(|e| invalid(e.to_string()))?;
            if bytes.len() > RECORD_LIMIT {
                return Err(invalid("capture record byte bound"));
            }
            if deadline <= Utc::now() {
                return Err(invalid("capture deadline expired before publication"));
            }
            epoch
                .put_immutable_reconciled(&object, bytes.into())
                .await?;
            if deadline <= Utc::now() {
                return Err(invalid("capture deadline expired during publication"));
            }
            Ok(selected)
        }
        .await;
        let settlement = epoch.settle().await;
        let release = guard.release().await.map_err(CatalogError::from);
        match (result, settlement, release) {
            (Ok(selected), Ok(()), Ok(())) if deadline > Utc::now() => Ok(selected),
            (Ok(_), Ok(()), Ok(())) => Err(invalid("capture expired during coordination")),
            (Err(error), _, _) | (Ok(_), Err(error), _) | (Ok(_), Ok(()), Err(error)) => Err(error),
        }
    }
}

#[cfg(test)]
#[path = "../../../arco-indexed-state/tests/support/mod.rs"]
pub(crate) mod test_support;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
    use arco_core::storage::WritePrecondition;
    use arco_indexed_state::{Allocation, FIXTURE_ALLOCATION};
    use test_support::Backend;

    #[tokio::test]
    async fn historical_window_rechecks_expiry_before_releasing_values() {
        let (backend, _, authority, store) = fixture().await;
        let time = Utc::now();
        let mut first = authority.begin_points().await.unwrap();
        first.put("key", b"before".to_vec()).await.unwrap();
        let (before, _, next) = first
            .publish_successor_at(time.timestamp_millis())
            .await
            .unwrap();
        let mut next = authority.begin_successor(next.unwrap()).unwrap();
        next.put("key", b"after".to_vec()).await.unwrap();
        let (current, _, _) = next
            .publish_successor_at(time.timestamp_millis())
            .await
            .unwrap();
        let expiry =
            time + Duration::days(super::super::control_mvp::CONTROL_MVP_TOKEN_RETENTION_DAYS);
        let just_before = expiry - Duration::milliseconds(1);
        let mut samples = [just_before, expiry].into_iter();
        backend.counts.reset();
        assert!(
            store
                .get_many_in_token_window_with_clock(&before, &["key"], || samples.next().unwrap())
                .await
                .is_err()
        );
        assert!(samples.next().is_none());
        let (values, _) = store
            .get_many_in_token_window_with_clock(&before, &["key"], || just_before)
            .await
            .unwrap();
        assert_eq!(values, vec![Some(b"before".to_vec())]);
        assert!(
            store
                .get_many_in_token_window_with_clock(&before, &["key"], || expiry)
                .await
                .is_err()
        );
        let (values, _) = store
            .get_many_in_token_window_with_clock(&current, &["key"], || expiry)
            .await
            .unwrap();
        assert_eq!(values, vec![Some(b"after".to_vec())]);
        assert_eq!(backend.counts.snapshot()[4], 0);
    }

    #[tokio::test]
    async fn inventory_keeps_cold_exact_reads_after_unlisted_objects_are_removed() {
        let (backend, storage, authority, store) = fixture().await;
        for i in 0..4 {
            authority
                .create_schema("catalog", &format!("n{i}"), &format!("r{i}"))
                .await
                .unwrap();
            authority.pack().await.unwrap();
        }
        authority.checkpoint().await.unwrap();
        let expected = store
            .capture("closure", Utc::now() + Duration::hours(1))
            .await
            .unwrap()
            .token()
            .clone();
        // Warm the original authority; inventory must still observe dependencies cold.
        store
            .resolve("closure")
            .await
            .unwrap()
            .get_many(&["kv/catalog/catalog"])
            .await
            .unwrap();
        backend.counts.reset();
        let (paths, work) = store.dependency_paths("closure").await.unwrap();
        assert!(paths.windows(2).all(|p| p[0] < p[1]));
        assert!(paths.contains(&path("closure").unwrap()));
        assert!(paths.iter().any(|p| p.contains("/checkpoints/")));
        assert!(paths.iter().any(|p| p.contains("/packs/")));
        assert!(work.range_reads > 0 && work.range_reads <= 4);
        assert_eq!(work.head_reads, 0);
        assert_eq!(backend.counts.snapshot()[0], 1);
        assert_eq!(backend.counts.snapshot()[4], 0);
        // This is destructive only inside the isolated in-memory fixture.
        for object in storage.list("indexed/").await.unwrap() {
            if !paths.iter().any(|p| p == object.as_str()) {
                storage.delete(object.as_str()).await.unwrap();
            }
        }
        let cold = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        let reader = IndexedCaptureStore::new(storage, cold).unwrap();
        let mut exact = reader.resolve("closure").await.unwrap();
        assert_eq!(exact.token(), &expected);
        let mut keys: Vec<String> = (0..100)
            .map(|i| format!("kv/schema/name/catalog/existing_{i:06}"))
            .collect();
        keys.extend((0..4).map(|i| format!("kv/schema/name/catalog/n{i}")));
        keys.push("missing".into());
        let refs: Vec<_> = keys.iter().map(String::as_str).collect();
        let mut values = Vec::new();
        for refs in refs.chunks(32) {
            values.extend(exact.get_many(refs).await.unwrap());
        }
        for (i, value) in values[..100].iter().enumerate() {
            assert_eq!(value.as_deref(), Some(format!("seed_{i:06}").as_bytes()));
        }
        assert!(values[100..104].iter().all(Option::is_some));
        assert!(values[104].is_none());
    }

    #[tokio::test]
    async fn inventory_fails_for_missing_dependencies_even_with_a_warm_reader() {
        let (_, storage, authority, store) = fixture().await;
        authority.pack().await.unwrap();
        store
            .capture("lost", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        let warm = store.resolve("lost").await.unwrap();
        let (paths, _) = warm.dependency_paths().await.unwrap();
        assert!(!paths.is_empty());
        for object in paths {
            storage.delete(&object).await.unwrap();
        }
        assert!(warm.dependency_paths().await.is_err());
        assert!(store.dependency_paths("lost").await.is_err());
    }

    #[tokio::test]
    async fn inventory_rejects_large_sources_instead_of_returning_partial_paths() {
        let backend = Arc::new(Backend::default());
        let storage = backend.storage("large");
        let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        authority
            .initialize_fixture("catalog", 10_000)
            .await
            .unwrap();
        let store = IndexedCaptureStore::new(storage, authority).unwrap();
        store
            .capture("large", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        backend.counts.reset();
        assert!(store.dependency_paths("large").await.is_err());
        // One pack index, and one read for each of the 256 pages that the engine
        // visits before it refuses. No page is in HEAD after a bulk load.
        let counts = backend.counts.snapshot();
        assert_eq!(counts[1], 257, "{counts:?}");
        assert_eq!(backend.counts.snapshot()[4], 0);
    }

    #[test]
    fn admission_storage_failure_remains_retryable() {
        let error = engine_error(admission_error(CatalogError::Storage {
            message: "temporary backend failure".into(),
        }));
        assert!(
            matches!(error, CatalogError::Storage { ref message } if message.contains("temporary backend failure"))
        );
        assert!(matches!(
            engine_error(admission_error(invalid("expired"))),
            CatalogError::Validation { .. }
        ));
    }

    #[tokio::test]
    async fn resumable_inventory_checks_record_and_deadline_between_steps() {
        let (_, storage, _, store) = fixture().await;
        store
            .capture("steps", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        let mut inventory = store.inventory("steps").await.unwrap();
        assert!(inventory.paths().is_none());
        while inventory.paths().is_none() {
            let work = inventory.advance().await.unwrap();
            assert!(work.range_reads <= 1 && work.bytes_read <= 40_000);
        }
        assert!(inventory.paths().unwrap().contains(&path("steps").unwrap()));
        let object = path("steps").unwrap();
        let original = storage.get_raw(&object).await.unwrap();
        let record: Record = serde_json::from_slice(&original).unwrap();
        let replacement = serde_json::to_vec_pretty(&record).unwrap();
        storage
            .put_raw(&object, replacement.into(), WritePrecondition::None)
            .await
            .unwrap();
        assert!(inventory.advance().await.is_err());
        inventory.record.deadline = Utc::now() - Duration::seconds(1);
        assert!(inventory.paths().is_none());
        assert!(inventory.advance().await.is_err());
    }

    async fn fixture() -> (Arc<Backend>, ScopedStorage, Authority, IndexedCaptureStore) {
        let backend = Arc::new(Backend::default());
        let storage = backend.storage("workspace");
        let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        authority.initialize_fixture("catalog", 100).await.unwrap();
        let store = IndexedCaptureStore::new(storage.clone(), authority.clone()).unwrap();
        (backend, storage, authority, store)
    }

    #[tokio::test]
    async fn frozen_capture_reopens_after_packing_and_live_head_removal() {
        let (backend, storage, authority, store) = fixture().await;
        let first = authority
            .create_schema("catalog", "first", "first")
            .await
            .unwrap();
        let deadline = Utc::now() + Duration::hours(1);
        let captured = store.capture("snapshot", deadline).await.unwrap();
        assert_eq!(captured.token(), &first.token);
        assert_eq!(captured.work().head_reads, 1);
        assert_eq!(captured.work().range_reads, 0);
        assert_eq!(captured.work().rows_examined, 0);
        assert_eq!(captured.work().nodes_hashed, 0);
        let saved = storage.get_raw(&path("snapshot").unwrap()).await.unwrap();
        authority.pack().await.unwrap();
        authority
            .create_schema("catalog", "later", "later")
            .await
            .unwrap();
        assert_eq!(
            store.capture("snapshot", deadline).await.unwrap().token(),
            &first.token
        );
        assert_eq!(
            storage.get_raw(&path("snapshot").unwrap()).await.unwrap(),
            saved
        );
        assert!(
            store
                .capture("snapshot", deadline + Duration::minutes(1))
                .await
                .is_err()
        );
        storage.delete("indexed/head").await.unwrap();
        let reader = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        let reopened = IndexedCaptureStore::new(storage, reader).unwrap();
        backend.counts.reset();
        let mut resolved = reopened.resolve("snapshot").await.unwrap();
        assert_eq!(resolved.token(), &first.token);
        assert_eq!(
            resolved
                .get_many(&[
                    "kv/schema/name/catalog/first",
                    "kv/schema/name/catalog/later"
                ])
                .await
                .unwrap(),
            vec![Some(first.schema.id.into_bytes()), None]
        );
        assert_eq!(resolved.work().head_reads, 0);
        assert_eq!(backend.counts.snapshot()[0], 1);
        assert_eq!(backend.counts.snapshot()[4], 0);
    }

    #[tokio::test]
    async fn packed_capture_survives_checkpoint_and_cold_reopen() {
        let (backend, storage, authority, store) = fixture().await;
        let first = authority
            .create_schema("catalog", "first", "first")
            .await
            .unwrap();
        authority.pack().await.unwrap();
        store
            .capture("packed", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        for i in 0..3 {
            authority
                .create_schema("catalog", &format!("later_{i}"), &format!("later_{i}"))
                .await
                .unwrap();
            authority.pack().await.unwrap();
        }
        authority.checkpoint().await.unwrap();
        let archived = store
            .capture("archived", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        let archived_token = archived.token().clone();
        storage.delete("indexed/head").await.unwrap();
        let reader = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        let reopened = IndexedCaptureStore::new(storage, reader).unwrap();
        let mut resolved = reopened.resolve("packed").await.unwrap();
        assert_eq!(resolved.token(), &first.token);
        assert_eq!(
            resolved
                .get_many(&[
                    "kv/schema/name/catalog/first",
                    "kv/schema/name/catalog/later_0"
                ])
                .await
                .unwrap(),
            vec![Some(first.schema.id.into_bytes()), None]
        );
        assert!(resolved.work().range_reads > 0);
        assert!(resolved.work().nodes_authenticated > 0);
        assert_eq!(resolved.work().head_reads, 0);
        backend.paths.lock().unwrap().clear();
        let mut archived = reopened.resolve("archived").await.unwrap();
        assert_eq!(archived.token(), &archived_token);
        assert_eq!(
            archived
                .get_many(&["kv/schema/name/catalog/existing_000050"])
                .await
                .unwrap(),
            vec![Some(b"seed_000050".to_vec())]
        );
        assert_eq!(archived.work().head_reads, 0);
        assert!(
            backend
                .paths
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.contains("/checkpoints/"))
        );
    }

    #[tokio::test]
    async fn missing_packed_capture_dependency_fails_instead_of_proving_absence() {
        let (backend, storage, authority, store) = fixture().await;
        authority.pack().await.unwrap();
        // Initialization has one recent root, so packing selects its inventory.
        store
            .capture("missing-input", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        let (_, packs) = authority.selected_pack_paths().await.unwrap();
        assert!(!packs.is_empty());
        for object in packs {
            storage.delete(&object).await.unwrap();
        }
        let reopened =
            IndexedCaptureStore::new(storage.clone(), Authority::new(storage, FIXTURE_ALLOCATION))
                .unwrap();
        let mut resolved = reopened.resolve("missing-input").await.unwrap();
        backend.counts.reset();
        assert!(
            resolved
                .get_many(&["kv/catalog/catalog", "missing"])
                .await
                .is_err()
        );
        assert_eq!(backend.counts.snapshot()[4], 0);
    }

    #[tokio::test]
    async fn a_capture_of_another_allocation_is_refused_and_never_replaced() {
        let (_, storage, _, store) = fixture().await;
        let deadline = Utc::now() + Duration::hours(1);
        store.capture("saved", deadline).await.unwrap();
        let saved = storage.get_raw(&path("saved").unwrap()).await.unwrap();
        for other in [
            Allocation::new(uuid::Uuid::from_u128(7), 1),
            Allocation::new(FIXTURE_ALLOCATION.operation_id(), 2),
        ] {
            storage.delete("indexed/head").await.unwrap();
            let foreign = Authority::new(storage.clone(), other);
            foreign.initialize_fixture("catalog", 1).await.unwrap();
            let foreign = IndexedCaptureStore::new(storage.clone(), foreign).unwrap();
            assert!(foreign.resolve("saved").await.is_err());
            assert!(foreign.dependency_paths("saved").await.is_err());
            assert!(foreign.capture("saved", deadline).await.is_err());
            assert_eq!(
                storage.get_raw(&path("saved").unwrap()).await.unwrap(),
                saved
            );
            // The owner of the old root keeps its record but cannot capture this HEAD.
            assert!(store.resolve("saved").await.is_ok());
            assert!(store.capture("new", deadline).await.is_err());
            let new = storage.head_raw(&path("new").unwrap()).await.unwrap();
            assert!(new.is_none());
        }
    }

    #[tokio::test]
    async fn captured_lookup_bounds_and_foreign_heads_fail_closed() {
        let (backend, storage, _, store) = fixture().await;
        store
            .capture("bounds", Utc::now() + Duration::hours(1))
            .await
            .unwrap();
        let mut resolved = store.resolve("bounds").await.unwrap();
        let oversized = "x".repeat(641);
        backend.counts.reset();
        for keys in [
            vec![],
            vec!["key"; 33],
            vec!["kv/catalog/catalog", &oversized],
        ] {
            assert!(resolved.get_many(&keys).await.is_err());
        }
        assert_eq!(backend.counts.snapshot(), [0; 7]);
        assert_eq!(
            resolved
                .get_many(&vec!["kv/catalog/catalog"; 32])
                .await
                .unwrap(),
            vec![Some(b"catalog".to_vec()); 32]
        );
        let mut record: Record =
            serde_json::from_slice(&storage.get_raw(&path("bounds").unwrap()).await.unwrap())
                .unwrap();
        let head = STANDARD.decode(&record.head_base64).unwrap();
        let scope = b"workspace=workspace";
        let at = head.windows(scope.len()).position(|w| w == scope).unwrap();
        let mut foreign = head;
        foreign.splice(at..at + scope.len(), *b"workspace=elsewhere");
        record.head_base64 = STANDARD.encode(&foreign);
        storage
            .put_raw(
                &path("bounds").unwrap(),
                serde_json::to_vec(&record).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(store.resolve("bounds").await.is_err());
        record.head_base64 = "A".repeat(HEAD_LIMIT.div_ceil(3) * 4 + 4);
        storage
            .put_raw(
                &path("bounds").unwrap(),
                serde_json::to_vec(&record).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(store.resolve("bounds").await.is_err());
    }

    #[tokio::test]
    async fn capture_rejects_bad_inputs_expiry_and_corrupt_records() {
        let (backend, storage, authority, store) = fixture().await;
        let deadline = Utc::now() + Duration::hours(1);
        backend.counts.reset();
        assert!(IndexedCaptureStore::new(backend.storage("other"), authority).is_err());
        for id in ["", &"x".repeat(129)] {
            assert!(store.capture(id, deadline).await.is_err());
        }
        for deadline in [Utc::now(), Utc::now() + Duration::days(31)] {
            assert!(store.capture("bad", deadline).await.is_err());
        }
        assert_eq!(backend.counts.snapshot(), [0; 7]);
        store.capture("valid", deadline).await.unwrap();
        assert!(store.read_record("valid", deadline).await.is_err());
        let saved = storage.get_raw(&path("valid").unwrap()).await.unwrap();
        let mut expired: Record = serde_json::from_slice(&saved).unwrap();
        expired.deadline = Utc::now() - Duration::minutes(1);
        storage
            .put_raw(
                &path("valid").unwrap(),
                serde_json::to_vec(&expired).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(
            store
                .read_record("valid", Utc::now() - Duration::hours(1))
                .await
                .is_err()
        );
        for field in ["version", "capture_id", "scope", "head_base64"] {
            let mut record: serde_json::Value = serde_json::from_slice(&saved).unwrap();
            record[field] = if field == "version" {
                2.into()
            } else {
                "invalid".into()
            };
            storage
                .put_raw(
                    &path("valid").unwrap(),
                    serde_json::to_vec(&record).unwrap().into(),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
            assert!(store.resolve("valid").await.is_err());
        }
    }

    #[tokio::test]
    async fn accepted_capture_lost_response_reconciles_and_settles_existing_epoch() {
        let (backend, storage, _, store) = fixture().await;
        let (reached, release) = backend.arm("captures/", true);
        let operation = tokio::spawn(async move {
            store
                .capture("lost-response", Utc::now() + Duration::hours(1))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), reached)
            .await
            .unwrap()
            .unwrap();
        release.send(()).unwrap();
        operation.await.unwrap().unwrap();
        let record: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(record["state"], "IDLE");
    }

    #[tokio::test]
    async fn cancelled_capture_leaves_durable_epoch_in_flight() {
        let (backend, storage, _, store) = fixture().await;
        let (reached, _release) = backend.arm("captures/", false);
        let operation = tokio::spawn(async move {
            store
                .capture("cancelled", Utc::now() + Duration::hours(1))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), reached)
            .await
            .unwrap()
            .unwrap();
        operation.abort();
        assert!(matches!(operation.await, Err(error) if error.is_cancelled()));
        let record: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(record["state"], "IN_FLIGHT");
    }

    #[tokio::test]
    async fn unfinished_epoch_blocks_new_capture_before_record_publication() {
        let (_, storage, _, store) = fixture().await;
        let root: RootStorage = storage.clone().into();
        let mut guard = DistributedLock::new(Arc::new(root.clone()), RETENTION_GC_LOCK_PATH)
            .acquire_with_operation(
                RETENTION_GC_LOCK_TTL,
                RETENTION_GC_LOCK_MAX_RETRIES,
                Some("prior".into()),
            )
            .await
            .unwrap();
        let _epoch = RetentionMutationEpoch::claim(
            root,
            &mut guard,
            RetentionMutationKind::CatalogGc,
            "prior",
        )
        .await
        .unwrap();
        guard.release().await.unwrap();
        assert!(
            store
                .capture("blocked", Utc::now() + Duration::hours(1))
                .await
                .is_err()
        );
        assert!(
            storage
                .head_raw(&path("blocked").unwrap())
                .await
                .unwrap()
                .is_none()
        );
    }
}
