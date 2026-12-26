//! Tier 2 event writer for append-only ledger persistence.
//!
//! INVARIANT 1: Ingest is append-only + ack. `EventWriter` must NEVER overwrite
//! existing events. Uses `DoesNotExist` precondition for true append-only semantics.
//!
//! Events are written as individual JSON files to the ledger path:
//! `ledger/{domain}/{event_id}.json`
//!
//! File naming uses ULID `event_id` ONLY (no timestamp prefix) for idempotent writes.
//! ULID's embedded timestamp ensures lexicographic ordering = chronological ordering.
//! NOTE: Production should use micro-batched segments to avoid "too many small files".
//!
//! Ledger payloads are wrapped in the [`arco_core::CatalogEvent`] envelope (ADR-004) to
//! support schema evolution and deduplication during compaction.
//!
//! Every append goes through the same ADR-045 format admission as the Tier-1
//! writer (section 14.3), before anything is written or a sequence position
//! is allocated. The payload is serialized once, and that one value is
//! classified, hashed into the idempotency key and published. It must be a
//! type and version this binary classifies (the Tier-1 DDL payloads and the
//! Tier-2 materialization record), decoded from that value into its typed
//! form with no field left over, and it is admitted at its format level, so
//! an owned payload needs a `NewFormatPermit` for the storage's scope. Any
//! other type or version is refused in every domain.

use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize};

use arco_core::scoped_storage::ScopedStorage;
use arco_core::storage::WritePrecondition;
use arco_core::{CatalogDomain, CatalogEvent, CatalogEventPayload, CatalogPaths, EventId};

use crate::error::{CatalogError, Result};
use crate::metrics;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SequenceCounter {
    next: u64,
}

impl SequenceCounter {
    const fn new(next: u64) -> Self {
        Self { next }
    }

    fn allocate(&mut self) -> Result<u64> {
        let allocated = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: "sequence counter overflowed u64".to_string(),
            })?;
        Ok(allocated)
    }
}

/// Writes events to the Tier 2 append-only ledger.
///
/// INVARIANT: This writer is append-only. It uses `DoesNotExist` precondition
/// to ensure events are never overwritten (true audit log semantics).
///
/// Events are stored as individual JSON files at:
/// `ledger/{domain}/{event_id}.json`
///
/// Using `event_id` only (no timestamp prefix) ensures:
/// 1. Idempotent writes: same `event_id` always maps to same path
/// 2. `DoesNotExist` precondition prevents overwrites on replay
/// 3. ULID's embedded timestamp maintains lexicographic = chronological ordering
pub struct EventWriter {
    storage: ScopedStorage,
    source: String,
}

impl EventWriter {
    const SEQUENCE_CAS_MAX_RETRIES: u32 = 10;

    /// Creates a new event writer.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self {
            storage,
            source: "arco-catalog".to_string(),
        }
    }

    /// Sets the `source` field written into the event envelope (ADR-004).
    #[must_use]
    pub fn with_source(mut self, source: impl Into<String>) -> Self {
        self.source = source.into();
        self
    }

    /// Appends an event to the ledger with an auto-generated ID.
    ///
    /// Returns the generated event ID.
    ///
    /// `Ok` means the event is stored in the ledger, not published. The ID is
    /// generated without reading the catalog watermark, so it can sort at or
    /// below it, and compaction then skips the event. See
    /// [`Self::append_with_id`] for publishing catalog events.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization or storage fails.
    pub async fn append<T: CatalogEventPayload + Serialize + Sync>(
        &self,
        domain: CatalogDomain,
        event: &T,
    ) -> Result<EventId> {
        let event_id = EventId::generate();
        self.append_with_id(domain, event, &event_id).await?;
        Ok(event_id)
    }

    /// Appends an event with a specific ID (for idempotent replays).
    ///
    /// INVARIANT: Uses `DoesNotExist` precondition - true append-only.
    /// If an event with this ID already exists, returns Ok (duplicate delivery).
    /// The ledger is immutable; duplicates are handled at compaction time.
    ///
    /// IDEMPOTENCY: Path is deterministic based on `event_id` only.
    /// Same `event_id` always maps to same path, enabling `DoesNotExist` to prevent duplicates.
    ///
    /// # Publication
    ///
    /// `Ok` means the event is stored in the ledger, not published. Readers do
    /// not see it until it is compacted, and no automatic pass publishes
    /// [`CatalogDomain::Catalog`] events. Use [`crate::CatalogWriter`] for
    /// catalog changes.
    ///
    /// To publish a catalog event appended here, take the catalog lock first.
    /// While holding it, allocate `event_id` above the current catalog
    /// watermark with [`EventId::generate_after`], append, and pass the exact
    /// event path and the lock's fencing token to
    /// [`crate::Tier1Compactor::sync_compact`]. Then check `events_processed`:
    /// the call skips an event at or below the watermark and still returns
    /// `Ok`. [`crate::Tier1Writer::append_ledger_event`] allocates such an ID
    /// itself; this method and [`Self::append`] do not check the watermark.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization or storage fails (NOT for duplicates).
    pub async fn append_with_id<T: CatalogEventPayload + Serialize + Sync>(
        &self,
        domain: CatalogDomain,
        event: &T,
        event_id: &EventId,
    ) -> Result<()> {
        let event_type = T::EVENT_TYPE;
        let event_version = T::EVENT_VERSION;
        // Serialized once: this value is what is admitted, hashed and
        // published, so the stored event is the admitted one.
        let payload = serde_json::to_value(event).map_err(|e| CatalogError::Serialization {
            message: format!("failed to serialize event: {e}"),
        })?;
        self.admit(event_type, event_version, &payload).await?;

        // CRITICAL: Use event_id ONLY (no timestamp prefix) for idempotent writes
        // ULID's embedded timestamp ensures lexicographic = chronological ordering
        let path = CatalogPaths::ledger_event(domain, &event_id.to_string());

        // Fast-path duplicates to avoid wasting sequence positions.
        if self
            .storage
            .head_raw(&path)
            .await
            .map_err(|e| CatalogError::Storage {
                message: format!("failed to check event existence: {e}"),
            })?
            .is_some()
        {
            tracing::debug!(event_id = %event_id, "duplicate event delivery (already exists)");
            metrics::inc_event_writer_written(domain, "duplicate");
            return Ok(());
        }

        let idempotency_key =
            CatalogEvent::<()>::generate_idempotency_key(event_type, event_version, &payload)
                .map_err(|e| CatalogError::Serialization {
                    message: format!("failed to generate idempotency key: {e}"),
                })?;

        let sequence_position = self.allocate_sequence_position(domain).await?;

        let envelope = CatalogEvent {
            event_type: event_type.to_string(),
            event_version,
            idempotency_key,
            occurred_at: Utc::now(),
            source: self.source.clone(),
            trace_id: None,
            sequence_position: Some(sequence_position),
            payload: &payload,
        };

        envelope
            .validate()
            .map_err(|e| CatalogError::InvariantViolation {
                message: format!("invalid event envelope: {e}"),
            })?;

        let json =
            serde_json::to_vec_pretty(&envelope).map_err(|e| CatalogError::Serialization {
                message: format!("failed to serialize event: {e}"),
            })?;
        let json_len = u64::try_from(json.len()).unwrap_or(u64::MAX);

        // CRITICAL: Use DoesNotExist for true append-only semantics
        let result = self
            .storage
            .put_raw(&path, Bytes::from(json), WritePrecondition::DoesNotExist)
            .await
            .map_err(|e| CatalogError::Storage {
                message: format!("failed to write event: {e}"),
            })?;

        // Handle duplicate delivery gracefully (idempotent behavior)
        match result {
            arco_core::storage::WriteResult::Success { .. } => {
                metrics::inc_event_writer_written(domain, "success");
                metrics::add_event_writer_bytes_written(domain, json_len);
                Ok(())
            }
            arco_core::storage::WriteResult::PreconditionFailed { .. } => {
                // Duplicate delivery - this is OK, compactor will dedupe
                tracing::debug!(event_id = %event_id, "duplicate event delivery (already exists)");
                metrics::inc_event_writer_written(domain, "duplicate");
                metrics::inc_event_writer_sequence_allocation("wasted_duplicate");
                Ok(())
            }
        }
    }

    /// The ADR-045 format admission of an append (section 14.3), the Tier-1
    /// writer's own, on the serialized `payload` that is then published: the
    /// event type and version must be one this binary classifies
    /// ([`crate::tier1_events::ledger_classifier`]), the payload is decoded
    /// into that typed form with no field left over, and it is admitted at
    /// its level by [`crate::authz::formats::admit_write_level`], so a level
    /// 1 payload (an owner) needs a `NewFormatPermit` for this storage's
    /// scope. An unclassified type or version is refused in every domain.
    async fn admit(
        &self,
        event_type: &str,
        event_version: u32,
        payload: &serde_json::Value,
    ) -> Result<()> {
        let classify = crate::tier1_events::ledger_classifier(event_type, event_version)
            .ok_or_else(|| CatalogError::UnsupportedAuthorityFormat {
                message: format!(
                    "ledger event {event_type} version {event_version} is not classified by this binary, so it is not appended"
                ),
            })?;
        let level = classify(payload)?;
        crate::authz::formats::admit_write_level(&self.storage, level).await
    }

    /// Lists all event files in a domain.
    ///
    /// Returns file paths sorted lexicographically (ULID ensures chronological).
    /// NOTE: Object store `list()` ordering is NOT guaranteed - we sort explicitly.
    ///
    /// # Errors
    ///
    /// Returns an error if listing fails.
    pub async fn list_events(&self, domain: CatalogDomain) -> Result<Vec<String>> {
        let prefix = CatalogPaths::ledger_dir(domain);
        // ScopedStorage.list() returns Vec<ScopedPath> - relative paths
        let mut files: Vec<_> = self
            .storage
            .list(&prefix)
            .await
            .map_err(|e| CatalogError::Storage {
                message: format!("failed to list events: {e}"),
            })?
            .into_iter()
            .map(|p| p.to_string()) // ScopedPath -> String
            .collect();

        // CRITICAL: Sort explicitly - object store list() order is not guaranteed
        files.sort();
        Ok(files)
    }

    /// Reads a specific event file by path.
    ///
    /// # Errors
    ///
    /// Returns an error if reading fails.
    pub async fn read_event_file(&self, path: &str) -> Result<Bytes> {
        self.storage
            .get_raw(path)
            .await
            .map_err(|e| CatalogError::Storage {
                message: format!("failed to read event: {e}"),
            })
    }

    async fn allocate_sequence_position(&self, domain: CatalogDomain) -> Result<u64> {
        let path = CatalogPaths::sequence_counter(domain);

        for attempt in 1..=Self::SEQUENCE_CAS_MAX_RETRIES {
            let meta = self
                .storage
                .head_raw(&path)
                .await
                .map_err(|e| CatalogError::Storage {
                    message: format!("failed to read sequence counter metadata: {e}"),
                })?;

            match meta {
                None => {
                    let counter = SequenceCounter::new(2);
                    let json = serde_json::to_vec_pretty(&counter).map_err(|e| {
                        CatalogError::Serialization {
                            message: format!("failed to serialize sequence counter: {e}"),
                        }
                    })?;

                    let result = self
                        .storage
                        .put_raw(&path, Bytes::from(json), WritePrecondition::DoesNotExist)
                        .await
                        .map_err(|e| CatalogError::Storage {
                            message: format!("failed to create sequence counter: {e}"),
                        })?;

                    match result {
                        arco_core::storage::WriteResult::Success { .. } => {
                            metrics::inc_event_writer_sequence_allocation("success");
                            return Ok(1);
                        }
                        arco_core::storage::WriteResult::PreconditionFailed { .. } => {
                            metrics::inc_event_writer_sequence_allocation("cas_retry");
                            metrics::record_cas_retry("sequence_counter");
                            if attempt == Self::SEQUENCE_CAS_MAX_RETRIES {
                                break;
                            }
                        }
                    }
                }
                Some(meta) => {
                    let data =
                        self.storage
                            .get_raw(&path)
                            .await
                            .map_err(|e| CatalogError::Storage {
                                message: format!("failed to read sequence counter: {e}"),
                            })?;

                    let mut counter: SequenceCounter =
                        serde_json::from_slice(&data).map_err(|e| CatalogError::Serialization {
                            message: format!("failed to parse sequence counter: {e}"),
                        })?;

                    let allocated = counter.allocate()?;
                    let json = serde_json::to_vec_pretty(&counter).map_err(|e| {
                        CatalogError::Serialization {
                            message: format!("failed to serialize sequence counter: {e}"),
                        }
                    })?;

                    let result = self
                        .storage
                        .put_raw(
                            &path,
                            Bytes::from(json),
                            WritePrecondition::MatchesVersion(meta.version.clone()),
                        )
                        .await
                        .map_err(|e| CatalogError::Storage {
                            message: format!("failed to update sequence counter: {e}"),
                        })?;

                    match result {
                        arco_core::storage::WriteResult::Success { .. } => {
                            metrics::inc_event_writer_sequence_allocation("success");
                            return Ok(allocated);
                        }
                        arco_core::storage::WriteResult::PreconditionFailed { .. } => {
                            metrics::inc_event_writer_sequence_allocation("cas_retry");
                            metrics::record_cas_retry("sequence_counter");
                            if attempt == Self::SEQUENCE_CAS_MAX_RETRIES {
                                break;
                            }
                        }
                    }
                }
            }
        }

        metrics::inc_event_writer_sequence_allocation("cas_exhausted");
        Err(CatalogError::CasFailed {
            message: format!(
                "sequence counter CAS failed after {} retries for domain '{domain}'",
                Self::SEQUENCE_CAS_MAX_RETRIES
            ),
        })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use arco_core::storage::MemoryBackend;
    use serde::{Deserialize, Serialize};
    use std::sync::Arc;
    use tokio::sync::Barrier;

    /// The Tier-2 executions payload these tests append.
    type TestEvent = crate::compactor::MaterializationRecord;

    fn test_event(value: i32) -> TestEvent {
        TestEvent {
            materialization_id: format!("mat-{value}"),
            asset_id: "asset".into(),
            row_count: value.into(),
            byte_size: 0,
        }
    }

    /// An event type and version this binary does not classify.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct UnclassifiedEvent {
        value: i32,
    }

    impl CatalogEventPayload for UnclassifiedEvent {
        const EVENT_TYPE: &'static str = "test.event";
        const EVENT_VERSION: u32 = 1;
    }

    fn catalog_created(owner: Option<&str>) -> crate::tier1_events::CatalogDdlEventV2 {
        crate::tier1_events::CatalogDdlEventV2::CatalogCreated {
            catalog: crate::parquet_util::CatalogRecord {
                id: "cat-1".into(),
                name: "sales".into(),
                description: None,
                created_at: 1,
                updated_at: 1,
                properties_json: None,
                storage_root: None,
                owner_principal_id: owner.map(Into::into),
            },
        }
    }

    /// A payload with the event type and version of `CatalogDdlEventV2` and
    /// a field the typed payload does not have.
    #[derive(Serialize)]
    struct BoundCatalogCreated {
        kind: &'static str,
        catalog: crate::parquet_util::CatalogRecord,
        binding: &'static str,
    }

    impl CatalogEventPayload for BoundCatalogCreated {
        const EVENT_TYPE: &'static str = "catalog.ddl";
        const EVENT_VERSION: u32 = 2;
    }

    /// ADR-045 P2a review round 6 (blocker 3), on this writer-level-1
    /// binary: `EventWriter` appends go through the Tier-1 writer's typed
    /// format admission. Without the scope's marker there is no permit, so
    /// an owner-bearing `CatalogDdlEventV2` is refused, as are a look-alike
    /// carrying a field the typed payload does not have and an unclassified
    /// event type in a Tier-1 domain; nothing is written and no sequence
    /// position is allocated. The unowned event is appended, and under the
    /// marker the owned one is too.
    #[tokio::test]
    async fn an_owned_ledger_payload_is_appended_only_under_the_marker() {
        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "acme", "production").expect("valid storage");
        let writer = EventWriter::new(storage.clone());
        assert_eq!(
            crate::authz::formats::BINARY_FORMAT_CAPABILITIES.writer,
            crate::authz::formats::ADR045_FORMAT_LEVEL_1
        );

        let refused = [
            writer
                .append(CatalogDomain::Catalog, &catalog_created(Some("alice")))
                .await,
            writer
                .append(CatalogDomain::Executions, &catalog_created(Some("alice")))
                .await,
            writer
                .append(
                    CatalogDomain::Catalog,
                    &BoundCatalogCreated {
                        kind: "catalog_created",
                        catalog: match catalog_created(None) {
                            crate::tier1_events::CatalogDdlEventV2::CatalogCreated { catalog } => {
                                catalog
                            }
                        },
                        binding: "alice",
                    },
                )
                .await,
            writer
                .append(CatalogDomain::Catalog, &UnclassifiedEvent { value: 1 })
                .await,
        ];
        for result in refused {
            assert!(
                matches!(result, Err(CatalogError::UnsupportedAuthorityFormat { .. })),
                "{result:?}"
            );
        }
        assert!(
            storage.list("").await.expect("list").is_empty(),
            "nothing is written and no sequence position is allocated"
        );

        writer
            .append(CatalogDomain::Catalog, &catalog_created(None))
            .await
            .expect("an unowned event needs no permit");

        // Under the scope's marker this writer holds the permit.
        let mut marker = crate::authz::formats::FormatCapabilityMarkerV1::new(
            storage.scope(),
            crate::authz::formats::MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )
        .expect("marker");
        marker.minimum = crate::authz::formats::FormatCapabilities::new(1, 0);
        crate::authz::formats::publish_format_marker(&storage, &marker)
            .await
            .expect("publish");
        writer
            .append(CatalogDomain::Catalog, &catalog_created(Some("alice")))
            .await
            .expect("an owned event under the marker");
        assert_eq!(
            writer
                .list_events(CatalogDomain::Catalog)
                .await
                .expect("list")
                .len(),
            2
        );
    }

    /// An executions payload of an event type this binary does not
    /// classify, carrying a binding or an owner.
    #[derive(Serialize)]
    struct UnclassifiedExecution {
        run_id: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        binding: Option<&'static str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        owner_principal_id: Option<&'static str>,
    }

    impl CatalogEventPayload for UnclassifiedExecution {
        const EVENT_TYPE: &'static str = "execution.unclassified";
        const EVENT_VERSION: u32 = 1;
    }

    /// A materialization record carrying a field its typed form lacks.
    #[derive(Serialize)]
    struct MaterializationWith {
        #[serde(flatten)]
        record: TestEvent,
        #[serde(skip_serializing_if = "Option::is_none")]
        binding: Option<&'static str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        owner_principal_id: Option<&'static str>,
    }

    impl CatalogEventPayload for MaterializationWith {
        const EVENT_TYPE: &'static str = "materialization.completed";
        const EVENT_VERSION: u32 = 1;
    }

    /// ADR-045 P2a review round 7 (blocker 2): the executions domain has no
    /// exception. An executions payload of an unclassified type, carrying a
    /// binding or an owner, is refused, and so is a materialization record
    /// carrying either field; nothing is written and no sequence position is
    /// allocated. A materialization record, the executions payload Arco
    /// writes, is appended.
    #[tokio::test]
    async fn an_unclassified_executions_payload_is_never_appended() {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "production")
            .expect("valid storage");
        let writer = EventWriter::new(storage.clone());
        let unclassified = |binding, owner_principal_id| UnclassifiedExecution {
            run_id: "run-1",
            binding,
            owner_principal_id,
        };
        let materialization = |binding, owner_principal_id| MaterializationWith {
            record: test_event(1),
            binding,
            owner_principal_id,
        };
        let refused = [
            writer
                .append(
                    CatalogDomain::Executions,
                    &unclassified(Some("alice"), None),
                )
                .await,
            writer
                .append(
                    CatalogDomain::Executions,
                    &unclassified(None, Some("alice")),
                )
                .await,
            writer
                .append(CatalogDomain::Executions, &unclassified(None, None))
                .await,
            writer
                .append(
                    CatalogDomain::Executions,
                    &materialization(Some("alice"), None),
                )
                .await,
            writer
                .append(
                    CatalogDomain::Executions,
                    &materialization(None, Some("alice")),
                )
                .await,
        ];
        for result in refused {
            assert!(
                matches!(result, Err(CatalogError::UnsupportedAuthorityFormat { .. })),
                "{result:?}"
            );
        }
        assert!(
            storage.list("").await.expect("list").is_empty(),
            "nothing is written and no sequence position is allocated"
        );

        writer
            .append(CatalogDomain::Executions, &materialization(None, None))
            .await
            .expect("a materialization record is appended");
        assert_eq!(
            writer
                .list_events(CatalogDomain::Executions)
                .await
                .expect("list")
                .len(),
            1
        );
    }

    /// A payload whose serialized form changes after its first
    /// serialization: unowned at first, owned afterwards.
    struct ShiftingCatalogCreated {
        serializations: std::sync::atomic::AtomicUsize,
    }

    impl Serialize for ShiftingCatalogCreated {
        fn serialize<S: serde::Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            let first = self
                .serializations
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                == 0;
            catalog_created(if first { None } else { Some("alice") }).serialize(serializer)
        }
    }

    impl CatalogEventPayload for ShiftingCatalogCreated {
        const EVENT_TYPE: &'static str = "catalog.ddl";
        const EVENT_VERSION: u32 = 2;
    }

    /// ADR-045 P2a review round 7 (blocker 3): the payload is serialized
    /// once, and the event published is exactly the payload admitted. A
    /// payload that serializes unowned the first time and owned afterwards
    /// is admitted unowned, and the stored envelope carries that unowned
    /// payload, not a later serialization.
    #[tokio::test]
    async fn the_published_event_is_the_admitted_payload() {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "production")
            .expect("valid storage");
        let writer = EventWriter::new(storage.clone());
        let event = ShiftingCatalogCreated {
            serializations: std::sync::atomic::AtomicUsize::new(0),
        };
        let event_id = writer
            .append(CatalogDomain::Catalog, &event)
            .await
            .expect("the unowned payload is admitted");
        let stored: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(&CatalogPaths::ledger_event(
                    CatalogDomain::Catalog,
                    &event_id.to_string(),
                ))
                .await
                .expect("event"),
        )
        .expect("json");
        assert_eq!(
            stored["payload"],
            serde_json::to_value(catalog_created(None)).expect("encode"),
            "the stored event is the admitted, unowned payload"
        );
        assert_eq!(
            event
                .serializations
                .load(std::sync::atomic::Ordering::SeqCst),
            1,
            "serialized once"
        );
    }

    #[tokio::test]
    async fn append_event_creates_ledger_file() {
        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "acme", "production").expect("valid storage");

        let writer = EventWriter::new(storage.clone());
        let event = test_event(42);

        let event_id = writer
            .append(CatalogDomain::Executions, &event)
            .await
            .expect("append");

        // Verify file exists in ledger
        let files = writer
            .list_events(CatalogDomain::Executions)
            .await
            .expect("list");
        assert_eq!(files.len(), 1);
        let file = files.first().expect("exactly one file");
        assert!(
            file.contains(&event_id.to_string()),
            "file should contain event ID"
        );

        let data = storage.get_raw(file).await.expect("read event");
        let stored: CatalogEvent<TestEvent> = serde_json::from_slice(&data).expect("parse");
        stored.validate().expect("valid envelope");
        assert_eq!(stored.event_type, "materialization.completed");
        assert_eq!(stored.event_version, 1);
        assert!(!stored.idempotency_key.is_empty());
        assert_eq!(stored.source, "arco-catalog");
        assert!(
            stored.sequence_position.is_some(),
            "writer should assign sequence_position at ingest"
        );
        assert_eq!(stored.payload.row_count, 42);
    }

    #[tokio::test]
    async fn append_is_truly_append_only() {
        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "acme", "production").expect("valid storage");

        let writer = EventWriter::new(storage.clone());
        let event1 = test_event(42);
        let event2 = test_event(99);
        let fixed_id: EventId = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
            .parse()
            .expect("valid event id");

        // First write succeeds
        writer
            .append_with_id(CatalogDomain::Executions, &event1, &fixed_id)
            .await
            .expect("first");

        // Second write with same ID returns Ok but doesn't overwrite
        // (DoesNotExist precondition fails, but we handle gracefully)
        writer
            .append_with_id(CatalogDomain::Executions, &event2, &fixed_id)
            .await
            .expect("second should succeed (duplicate handled)");

        // Should still only have one file (DoesNotExist prevented overwrite)
        let files = storage
            .list(&CatalogPaths::ledger_dir(CatalogDomain::Executions))
            .await
            .expect("list");
        assert_eq!(files.len(), 1, "append-only: no duplicates created");

        // Original value preserved (not overwritten)
        let file = files.first().expect("exactly one file");
        let data = storage.get_raw(file.as_str()).await.expect("read");
        let stored: CatalogEvent<TestEvent> = serde_json::from_slice(&data).expect("parse");
        assert_eq!(
            stored.payload.row_count, 42,
            "original event preserved, not overwritten"
        );
    }

    #[tokio::test]
    async fn events_are_ordered_chronologically() {
        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "acme", "production").expect("valid storage");

        let writer = EventWriter::new(storage.clone());

        // Write 5 events
        for i in 0..5 {
            let event = test_event(i);
            let _id = writer
                .append(CatalogDomain::Executions, &event)
                .await
                .expect("append");
        }

        // List files - EventWriter.list_events() sorts explicitly
        let files = writer
            .list_events(CatalogDomain::Executions)
            .await
            .expect("list");

        // Verify ordering is maintained
        assert_eq!(files.len(), 5);
        // Files should already be sorted (list_events does this)
        let mut sorted = files.clone();
        sorted.sort();
        assert_eq!(
            files, sorted,
            "ULID ensures lexicographic = chronological ordering"
        );
    }

    #[tokio::test]
    async fn sequence_positions_are_monotonic() {
        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "acme", "production").expect("valid storage");

        let writer = EventWriter::new(storage.clone());

        for i in 0..5 {
            let event = test_event(i);
            writer
                .append(CatalogDomain::Executions, &event)
                .await
                .expect("append");
        }

        let files = writer
            .list_events(CatalogDomain::Executions)
            .await
            .expect("list");

        let mut positions: Vec<u64> = Vec::new();
        for file in files {
            let data = storage.get_raw(file.as_str()).await.expect("read");
            let stored: CatalogEvent<TestEvent> = serde_json::from_slice(&data).expect("parse");
            positions.push(stored.sequence_position.expect("sequence"));
        }

        positions.sort_unstable();
        assert_eq!(positions, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn concurrent_appends_allocate_unique_sequence_positions() {
        const N: usize = 20;

        let backend = Arc::new(MemoryBackend::new());
        let storage =
            ScopedStorage::new(backend.clone(), "acme", "production").expect("valid storage");

        let writer = Arc::new(EventWriter::new(storage.clone()));
        let barrier = Arc::new(Barrier::new(N));

        let mut handles = Vec::new();
        for i in 0..N {
            let writer = Arc::clone(&writer);
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let value = i32::try_from(i).expect("i fits in i32");
                let event = test_event(value);
                writer
                    .append(CatalogDomain::Executions, &event)
                    .await
                    .expect("append");
            }));
        }

        for handle in handles {
            handle.await.expect("task");
        }

        let files = writer
            .list_events(CatalogDomain::Executions)
            .await
            .expect("list");
        assert_eq!(files.len(), N);

        let mut positions: Vec<u64> = Vec::new();
        for file in files {
            let data = storage.get_raw(file.as_str()).await.expect("read");
            let stored: CatalogEvent<TestEvent> = serde_json::from_slice(&data).expect("parse");
            positions.push(stored.sequence_position.expect("sequence"));
        }

        positions.sort_unstable();
        positions.dedup();
        assert_eq!(positions.len(), N, "sequence positions must be unique");
    }
}
