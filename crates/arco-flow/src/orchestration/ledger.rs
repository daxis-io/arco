//! Orchestration ledger writer for appending events.
//!
//! Events are written to `ledger/orchestration/{date}/{event_id}.json` where:
//! - `date` is `YYYY-MM-DD` (UTC), derived from the event timestamp
//! - `event_id` is the event's ULID identifier
//!
//! The ledger is the source of truth. The compactor processes ledger events
//! and produces Parquet projections that controllers read.

use std::future::Future;

use bytes::Bytes;
use chrono::Utc;
use futures::TryStreamExt;
use futures::stream;
use ulid::Ulid;

use arco_core::canonical_json::to_canonical_bytes;
use arco_core::{ScopedStorage, WritePrecondition, WriteResult};

use super::compactor::protection::{Admission, WorkspaceMode};
use super::events::OrchestrationEvent;
use crate::error::{Error, Result};
use crate::paths::orchestration_event_path;

/// Trait for writing orchestration events to the ledger.
///
/// This trait is used by callback handlers and other components that need
/// to emit events. A production implementation must append each batch inside
/// an acquisition of the orchestration compaction lock and compact it under
/// that acquisition's fencing token, as
/// [`crate::orchestration::flow_service::append_events_and_compact`] does:
/// the sweeper's freshness witness cannot see an append made outside one.
/// The API's callback routes use such a locked, compacting writer.
///
/// The [`LedgerWriter`] implementation appends without taking the lock, so
/// production callback handlers must not use it directly; it suits tests and
/// tools that fold what they append themselves.
pub trait OrchestrationLedgerWriter: Send + Sync {
    /// Writes an event to the ledger.
    fn write_event(
        &self,
        event: &OrchestrationEvent,
    ) -> impl Future<Output = std::result::Result<(), String>> + Send;

    /// Writes a callback while preserving absence reported by a compacting writer.
    fn write_callback_event(
        &self,
        event: &OrchestrationEvent,
    ) -> impl Future<Output = std::result::Result<(), super::callbacks::CallbackStorageError>> + Send
    {
        async { self.write_event(event).await.map_err(Into::into) }
    }

    /// Writes a caller-visible batch of related events to the ledger.
    fn write_events(
        &self,
        events: Vec<OrchestrationEvent>,
    ) -> impl Future<Output = std::result::Result<(), String>> + Send;
}

/// Error text the ledger reports when an event ID is already taken by a
/// different payload. A writer that minted the ID itself may mint another and
/// retry.
pub const EVENT_ID_TAKEN: &str = "already exists with a different payload";

/// Largest forward clock slack accepted in an appended event id.
///
/// Event ids are the fold's replay order, and the compactor advances the
/// manifest watermarks only when a batch ends on an id larger than the last
/// committed one. A folded id whose ULID timestamp is far in the future would
/// sort above every correctly clocked event appended after it, so
/// `events_processed_through` and `last_processed_at` would stop moving until
/// real time caught up with that id, and the wall-clock compaction-lag guard
/// would read a healthy workspace as lagging. Rejecting out-of-policy ids at
/// append keeps the watermark monotone in practice.
///
/// The bound is generous enough to absorb real clock skew between control
/// plane replicas.
pub const MAX_EVENT_ID_FUTURE_SKEW: chrono::Duration = chrono::Duration::minutes(5);

/// Writes orchestration events to the ledger (append-only JSON files).
///
/// Events are written idempotently - duplicate writes are no-ops.
///
/// Production appends must run inside an acquisition of the orchestration
/// compaction lock and be compacted under its fencing token, as
/// [`crate::orchestration::flow_service::append_events_and_compact`] does.
/// The sweeper's freshness witness counts lock acquisitions against published
/// epochs, so an append made outside an acquisition is invisible to it.
#[derive(Clone)]
pub struct LedgerWriter {
    storage: ScopedStorage,
    workspace: WorkspaceMode,
}

impl LedgerWriter {
    /// Creates a new ledger writer.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self {
            storage,
            workspace: WorkspaceMode::UNPROTECTED,
        }
    }

    /// Sets which workspaces this writer serves.
    #[cfg(test)]
    #[must_use]
    pub(in crate::orchestration) const fn with_workspace_mode(
        mut self,
        workspace: WorkspaceMode,
    ) -> Self {
        self.workspace = workspace;
        self
    }

    /// Returns which workspaces this writer serves.
    pub(in crate::orchestration) const fn workspace_mode(&self) -> WorkspaceMode {
        self.workspace
    }

    /// Returns the scoped storage used by this ledger writer.
    #[must_use]
    pub fn storage(&self) -> ScopedStorage {
        self.storage.clone()
    }

    /// Rejects event ids whose ULID timestamp is beyond the append horizon.
    ///
    /// See [`MAX_EVENT_ID_FUTURE_SKEW`]: once folded, an id further in the
    /// future than the tolerated skew would stop the fold watermark from
    /// advancing for every correctly clocked event appended after it.
    ///
    /// Ids that are not ULIDs are left to the existing path-derivation
    /// fallback; only a parseable, out-of-policy ULID is rejected.
    ///
    /// # Errors
    ///
    /// Returns an error when the id's ULID timestamp exceeds
    /// `now + MAX_EVENT_ID_FUTURE_SKEW`.
    fn validate_event_id_horizon(event_id: &str, now: chrono::DateTime<Utc>) -> Result<()> {
        let Ok(ulid) = Ulid::from_string(event_id) else {
            return Ok(());
        };
        let event_time = i64::try_from(ulid.timestamp_ms())
            .ok()
            .and_then(chrono::DateTime::from_timestamp_millis);
        let Some(event_time) = event_time else {
            return Err(Error::from(arco_core::Error::InvalidInput(format!(
                "orchestration event id '{event_id}' has an unrepresentable ULID timestamp"
            ))));
        };
        let Some(horizon) = now.checked_add_signed(MAX_EVENT_ID_FUTURE_SKEW) else {
            return Ok(());
        };
        if event_time > horizon {
            return Err(Error::from(arco_core::Error::InvalidInput(format!(
                "orchestration event id '{event_id}' is {}s beyond the append horizon; \
                 ledger event ids must be minted within {}s of server time",
                event_time.signed_duration_since(now).num_seconds(),
                MAX_EVENT_ID_FUTURE_SKEW.num_seconds()
            ))));
        }
        Ok(())
    }

    /// Appends an event to the ledger.
    ///
    /// Events are written to `ledger/orchestration/{date}/{event_id}.json`.
    /// Writes use `DoesNotExist` precondition for idempotency.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization fails or the storage write fails. A
    /// writer for protected workspaces always fails here.
    #[tracing::instrument(
        skip(self, event),
        fields(
            event_id = %event.event_id,
            event_type = %event.event_type,
            tenant_id = %event.tenant_id,
            workspace_id = %event.workspace_id,
            correlation_id = ?event.correlation_id,
            path = tracing::field::Empty
        )
    )]
    pub async fn append(&self, event: OrchestrationEvent) -> Result<()> {
        if self.workspace.is_protected() {
            return Err(Error::configuration(
                "a protected workspace accepts ledger events only after admission",
            ));
        }
        Self::validate_event_id_horizon(&event.event_id, Utc::now())?;

        // Derive date from event timestamp (or fallback to event_id ULID)
        let date = Ulid::from_string(&event.event_id).map_or_else(
            |_| event.timestamp.format("%Y-%m-%d").to_string(),
            |ulid| {
                let ms_i64 = i64::try_from(ulid.timestamp_ms()).unwrap_or(i64::MAX);
                chrono::DateTime::from_timestamp_millis(ms_i64)
                    .unwrap_or_else(Utc::now)
                    .format("%Y-%m-%d")
                    .to_string()
            },
        );

        let path = orchestration_event_path(&date, &event.event_id);
        tracing::Span::current().record("path", tracing::field::display(&path));

        let json = to_canonical_bytes(&event).map_err(|e| Error::Serialization {
            message: format!("failed to serialize orchestration event: {e}"),
        })?;
        let payload = Bytes::from(json);

        let result = self
            .storage
            .put_raw(&path, payload.clone(), WritePrecondition::DoesNotExist)
            .await?;

        match result {
            WriteResult::Success { .. } => {
                tracing::debug!("orchestration event written");
                Ok(())
            }
            WriteResult::PreconditionFailed { .. } => {
                let existing = self.storage.get_raw(&path).await?;
                let canonically_equivalent_legacy =
                    serde_json::from_slice::<serde_json::Value>(existing.as_ref())
                        .ok()
                        .and_then(|value| to_canonical_bytes(&value).ok())
                        .is_some_and(|canonical| canonical.as_slice() == payload.as_ref());
                if existing == payload || canonically_equivalent_legacy {
                    tracing::debug!("duplicate orchestration event delivery - no-op");
                    Ok(())
                } else {
                    Err(Error::Storage {
                        message: format!(
                            "orchestration event '{}' {EVENT_ID_TAKEN}",
                            event.event_id
                        ),
                        source: None,
                    })
                }
            }
        }
    }

    /// Appends a batch of events to the ledger.
    ///
    /// Writes are performed with bounded concurrency for throughput.
    ///
    /// # Errors
    ///
    /// Returns the first error encountered while writing the batch.
    #[tracing::instrument(skip(self, events))]
    pub async fn append_all(
        &self,
        events: impl IntoIterator<Item = OrchestrationEvent>,
    ) -> Result<()> {
        const MAX_IN_FLIGHT_WRITES: usize = 16;

        let writer = self.clone();
        stream::iter(events.into_iter().map(Ok))
            .try_for_each_concurrent(MAX_IN_FLIGHT_WRITES, move |event| {
                let writer = writer.clone();
                async move { writer.append(event).await }
            })
            .await
    }

    /// Appends a batch that was admitted under the compaction lock.
    ///
    /// This is the only way to append to a protected workspace.
    ///
    /// # Errors
    ///
    /// Returns the first error encountered while writing the batch. Refuses an
    /// admission by a component that serves the other kind of workspace.
    pub(in crate::orchestration) async fn append_admitted(
        &self,
        events: Vec<OrchestrationEvent>,
        admission: &Admission,
    ) -> Result<()> {
        if admission.workspace() != self.workspace {
            return Err(Error::configuration(
                "the ledger writer and the compactor serve different kinds of workspace",
            ));
        }
        let admitted = Self {
            storage: self.storage.clone(),
            workspace: WorkspaceMode::UNPROTECTED,
        };
        admitted.append_all(events).await
    }

    /// Returns the path where an event would be written.
    ///
    /// Useful for testing and debugging.
    #[must_use]
    pub fn event_path(event: &OrchestrationEvent) -> String {
        Self::event_path_for_id(&event.event_id, event.timestamp)
    }

    /// Returns the canonical ledger path for a persisted event identity.
    #[must_use]
    pub fn event_path_for_id(event_id: &str, recorded_at: chrono::DateTime<Utc>) -> String {
        let date = Ulid::from_string(event_id).map_or_else(
            |_| recorded_at.format("%Y-%m-%d").to_string(),
            |ulid| {
                let ms_i64 = i64::try_from(ulid.timestamp_ms()).unwrap_or(i64::MAX);
                chrono::DateTime::from_timestamp_millis(ms_i64)
                    .unwrap_or(recorded_at)
                    .format("%Y-%m-%d")
                    .to_string()
            },
        );
        orchestration_event_path(&date, event_id)
    }
}

/// Appends without taking the orchestration compaction lock; see
/// [`OrchestrationLedgerWriter`] for why production handlers need a locked
/// writer.
impl OrchestrationLedgerWriter for LedgerWriter {
    async fn write_event(&self, event: &OrchestrationEvent) -> std::result::Result<(), String> {
        self.append(event.clone()).await.map_err(|e| format!("{e}"))
    }

    async fn write_events(
        &self,
        events: Vec<OrchestrationEvent>,
    ) -> std::result::Result<(), String> {
        self.append_all(events).await.map_err(|e| format!("{e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::events::{OrchestrationEventData, TriggerInfo};
    use arco_core::MemoryBackend;
    use std::sync::Arc;

    fn make_test_event(tenant: &str, workspace: &str) -> OrchestrationEvent {
        OrchestrationEvent::new(
            tenant,
            workspace,
            OrchestrationEventData::RunTriggered {
                run_id: "run_01".to_string(),
                plan_id: "plan_01".to_string(),
                trigger: TriggerInfo::Manual {
                    user_id: "user@example.com".to_string(),
                },
                root_assets: vec!["analytics.daily_report".to_string()],
                run_key: None,
                labels: std::collections::HashMap::new(),
                code_version: None,
            },
        )
    }

    #[tokio::test]
    async fn writes_event_to_ledger_path() -> Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        let writer = LedgerWriter::new(storage.clone());

        let event = make_test_event("tenant", "workspace");
        let expected_path = LedgerWriter::event_path(&event);

        writer.append(event.clone()).await?;

        // Verify the event was written
        let data = storage.get_raw(&expected_path).await?;
        let parsed: OrchestrationEvent =
            serde_json::from_slice(&data).map_err(|e| Error::Serialization {
                message: format!("failed to parse stored event: {e}"),
            })?;

        assert_eq!(parsed.event_id, event.event_id);
        assert_eq!(parsed.event_type, "RunTriggered");
        assert_eq!(parsed.tenant_id, "tenant");
        assert_eq!(parsed.workspace_id, "workspace");

        Ok(())
    }

    #[tokio::test]
    async fn duplicate_writes_are_idempotent() -> Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        let writer = LedgerWriter::new(storage);

        let event = make_test_event("tenant", "workspace");

        // First write should succeed
        writer.append(event.clone()).await?;

        // Duplicate write should also succeed (no-op)
        writer.append(event).await?;

        Ok(())
    }

    #[tokio::test]
    async fn event_bytes_are_canonical_across_multi_entry_label_maps() -> Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        let writer = LedgerWriter::new(storage.clone());
        let mut event = make_test_event("tenant", "workspace");
        let OrchestrationEventData::RunTriggered { labels, .. } = &mut event.data else {
            panic!("run-triggered fixture");
        };
        labels.extend([
            ("zeta".to_string(), "last".to_string()),
            ("alpha".to_string(), "first".to_string()),
            ("middle".to_string(), "between".to_string()),
        ]);
        let expected = to_canonical_bytes(&event).expect("canonical orchestration event");
        let path = LedgerWriter::event_path(&event);

        writer.append(event).await?;

        assert_eq!(
            storage.get_raw(&path).await?.as_ref(),
            expected.as_slice(),
            "durable same-ID comparisons require one canonical event encoding"
        );
        Ok(())
    }

    #[tokio::test]
    async fn canonical_retry_accepts_an_equivalent_legacy_json_encoding() -> Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        let writer = LedgerWriter::new(storage.clone());
        let mut event = make_test_event("tenant", "workspace");
        let OrchestrationEventData::RunTriggered { labels, .. } = &mut event.data else {
            panic!("run-triggered fixture");
        };
        labels.extend([
            ("zeta".to_string(), "last".to_string()),
            ("alpha".to_string(), "first".to_string()),
            ("middle".to_string(), "between".to_string()),
        ]);
        let legacy = serde_json::to_vec(&event).expect("legacy orchestration event JSON");
        let canonical = to_canonical_bytes(&event).expect("canonical orchestration event");
        assert_ne!(
            legacy, canonical,
            "fixture must exercise legacy key ordering"
        );
        let path = LedgerWriter::event_path(&event);
        storage
            .put_raw(
                &path,
                Bytes::from(legacy.clone()),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        writer.append(event).await?;

        assert_eq!(
            storage.get_raw(&path).await?.as_ref(),
            legacy.as_slice(),
            "an equivalent legacy winner remains immutable"
        );
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_event_id_with_different_bytes_fails_closed() -> Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        let writer = LedgerWriter::new(storage);

        let event = make_test_event("tenant", "workspace");
        writer.append(event.clone()).await?;

        let mut conflicting = event;
        conflicting.correlation_id = Some("different-reviewed-correlation".to_string());
        let error = writer
            .append(conflicting)
            .await
            .expect_err("same event ID with different bytes must fail");
        assert!(error.to_string().contains("different payload"));

        Ok(())
    }

    #[tokio::test]
    async fn batch_writes_multiple_events() -> Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        let writer = LedgerWriter::new(storage);

        let events: Vec<_> = (0..5)
            .map(|_| make_test_event("tenant", "workspace"))
            .collect();

        writer.append_all(events.clone()).await?;

        Ok(())
    }
}
