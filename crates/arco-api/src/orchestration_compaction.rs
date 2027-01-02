//! Orchestration compaction helpers (sync or remote).

use arco_core::control_plane_transactions::ControlPlaneDurableAppend;
use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock, LockGuard};
use arco_core::storage::StorageBackend;
use arco_core::{ScopedStorage, VisibilityStatus};
use chrono::{DateTime, Utc};
use std::collections::BTreeSet;

use arco_flow::error::{Error as FlowError, WorkspaceRefusal};
use arco_flow::orchestration::OrchestrationLedgerWriter;
use arco_flow::orchestration::callbacks::CallbackStorageError;
use arco_flow::orchestration::compactor::MicroCompactor;
use arco_flow::orchestration::events::OrchestrationEvent;
use arco_flow::orchestration::flow_service::{AdmittedWorkspace, admit_workspace};
use arco_flow::orchestration::fold_capabilities;
use arco_flow::orchestration::ledger::LedgerWriter;
use arco_flow::orchestration::state::{
    OrchestrationPublicationWitness, validate_selected_orchestration_publication,
};
use arco_flow::orchestration_compaction_lock_path;
use arco_proto::arco::orchestration::v1::{
    OrchestrationEventEnvelope, orchestration_event_envelope::Event as ProtoEvent,
};

use crate::config::Config;
use crate::error::ApiError;

/// Checks cancellation targets against one committed snapshot before transaction admission.
///
/// # Errors
///
/// Returns an error if the snapshot cannot be read or a cancellation target is missing, terminal,
/// or awaiting publication (code `run_awaiting_publication`).
pub async fn validate_cancellable_runs(
    storage: ScopedStorage,
    events: &[OrchestrationEventEnvelope],
) -> Result<(), ApiError> {
    let (_, state) = MicroCompactor::new(storage)
        .load_state_for_legacy_effects()
        .await
        .map_err(|error| map_flow_state_load_error(error, |error| {
            tracing::warn!(%error, "failed to load orchestration state for transaction admission");
            ApiError::internal("could not load orchestration state")
        }))?;
    for envelope in events {
        let Some(ProtoEvent::RunCancelRequested(cancel)) = &envelope.event else {
            return Err(ApiError::internal(
                "expected a cancellation event at admission",
            ));
        };
        let run_id = &cancel.run_id;
        let run = state
            .runs
            .get(run_id)
            .ok_or_else(|| ApiError::not_found(format!("run not found: {run_id}")))?;
        if run.state.is_terminal() {
            return Err(ApiError::conflict(format!(
                "run is already terminal: {run_id}"
            )));
        }
        // A run that only awaits owner verification has stopped executing;
        // the fold would ignore the cancel, so admission refuses it as the
        // run cancel route does.
        if state.run_awaits_publication(run_id) {
            return Err(ApiError::run_awaiting_publication(format!(
                "run is awaiting publication: {run_id}"
            )));
        }
    }
    Ok(())
}

/// Appends an orchestration event and compacts it while holding the shared lock.
///
/// # Errors
///
/// Returns an error if the event append, compaction request, or visibility check fails.
pub async fn append_event_and_compact(
    config: &Config,
    storage: ScopedStorage,
    event: OrchestrationEvent,
    request_id: Option<&str>,
) -> Result<String, ApiError> {
    let mut event_paths =
        append_events_and_compact(config, storage, vec![event], request_id).await?;
    Ok(event_paths.pop().unwrap_or_default())
}

/// Visible commit metadata for one orchestration batch publish.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct OrchestrationCommitOutcome {
    /// Event paths appended before compaction.
    pub event_paths: Vec<String>,
    /// Canonical lock path used to fence the append+compact flow.
    pub lock_path: String,
    /// Fencing token held for this publish.
    pub fencing_token: u64,
    /// Visible immutable manifest identifier.
    pub manifest_id: String,
    /// Visible manifest revision ULID.
    pub manifest_revision: String,
    /// Pointer object version returned by the visible CAS publish.
    pub pointer_version: String,
    /// Delta identifier written by this batch, if any.
    pub delta_id: Option<String>,
    /// Number of events processed by compaction.
    pub events_processed: u32,
    /// Whether post-commit side effects still require repair.
    pub repair_pending: bool,
}

/// Failure mode from append-plus-compact orchestration writes.
#[derive(Debug)]
pub enum OrchestrationCommitError {
    /// The operation failed before any event was durably appended.
    Definite(ApiError),
    /// Events were durably appended, but compaction visibility could not be confirmed.
    AmbiguousAfterAppend {
        /// API error returned to the caller.
        error: ApiError,
        /// Durable append metadata that can be used to repair visibility.
        durable_append: ControlPlaneDurableAppend,
    },
}

impl OrchestrationCommitError {
    /// Converts the classified failure back into the API error returned to callers.
    pub fn into_api_error(self) -> ApiError {
        match self {
            Self::Definite(error) | Self::AmbiguousAfterAppend { error, .. } => error,
        }
    }
}

/// Appends orchestration events and compacts them with the same fencing token.
///
/// This is the PI-1 API write helper for routes that must ensure the append and
/// compaction share a single lock acquisition.
///
/// # Errors
///
/// Returns an error if lock acquisition, event append, compaction, or visibility
/// validation fails.
pub async fn append_events_and_compact(
    config: &Config,
    storage: ScopedStorage,
    events: Vec<OrchestrationEvent>,
    request_id: Option<&str>,
) -> Result<Vec<String>, ApiError> {
    Ok(
        append_events_and_compact_with_result(config, storage, events, request_id)
            .await
            .map_err(OrchestrationCommitError::into_api_error)?
            .event_paths,
    )
}

/// Appends orchestration events, waits for visible publication, and returns commit metadata.
///
/// # Errors
///
/// Returns an error if lock acquisition, event append, compaction, or visibility
/// validation fails.
pub async fn append_events_and_compact_with_result(
    config: &Config,
    storage: ScopedStorage,
    events: Vec<OrchestrationEvent>,
    request_id: Option<&str>,
) -> Result<OrchestrationCommitOutcome, OrchestrationCommitError> {
    crate::worker_pull_pilot::require_legacy_flow_writes(config)
        .map_err(OrchestrationCommitError::Definite)?;
    if events.is_empty() {
        return Err(OrchestrationCommitError::Definite(ApiError::bad_request(
            "orchestration batch must include at least one event",
        )));
    }

    let mut lease = acquire_compaction_lease(config, storage)
        .await
        .map_err(OrchestrationCommitError::Definite)?;
    let outcome = lease.append_and_compact(events, request_id).await;
    lease.release().await;
    outcome
}

/// One held acquisition of the bucket-wide orchestration compaction lock.
///
/// The lease is not renewed. A holder that outlives it cannot publish once
/// another holder has called [`Self::fence_earlier_publishers`] or published.
pub struct CompactionLease<'a> {
    config: &'a Config,
    compactor: MicroCompactor,
    guard: LockGuard<dyn StorageBackend>,
    appends: Appends,
}

/// What a lease did to its workspace so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Appends {
    /// It appended and published nothing.
    Untouched,
    /// It published a manifest that carries its fence, and everything it appended is
    /// published.
    Published,
    /// It appended something that it does not know to be published, or its fence is not
    /// the epoch of the manifest. A later batch or fence does not change that, so this
    /// state is final.
    Unpublished,
}

/// Only a lock that stays held is a conflict. A lock that cannot be read or
/// written is an internal error.
fn map_lock_acquisition_error(error: arco_core::Error) -> ApiError {
    match error {
        arco_core::Error::LockContended { .. } => ApiError::conflict(format!(
            "failed to acquire orchestration compaction lock: {error}"
        )),
        arco_core::Error::Storage { .. } => error.into(),
        _ => ApiError::internal(format!(
            "failed to acquire orchestration compaction lock: {error}"
        )),
    }
}

/// Takes the orchestration compaction lock. Release the lease when done.
///
/// # Errors
///
/// Returns a conflict if the lock stays held, or an internal error if it cannot
/// be read or written.
pub async fn acquire_compaction_lease(
    config: &Config,
    storage: ScopedStorage,
) -> Result<CompactionLease<'_>, ApiError> {
    let lock_path = orchestration_compaction_lock_path();
    let lock = DistributedLock::new(storage.backend().clone(), lock_path)
        .with_workspace_appends(storage.tenant_id(), storage.workspace_id());
    let guard = lock
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .map_err(map_lock_acquisition_error)?;
    Ok(CompactionLease {
        config,
        compactor: MicroCompactor::new(storage),
        guard,
        appends: Appends::Untouched,
    })
}

impl CompactionLease<'_> {
    /// Stops every earlier holder from publishing orchestration state.
    ///
    /// # Errors
    ///
    /// Returns an error if the workspace is refused, this lease has ended or the
    /// publication fails.
    pub async fn fence_earlier_publishers(&mut self) -> Result<(), ApiError> {
        let confirmed = arco_flow::orchestration::flow_service::fence_earlier_publishers(
            &self.compactor,
            self.config
                .orchestration_compactor_url
                .as_ref()
                .map(arco_core::Redacted::expose_str),
            self.guard.fencing_token().sequence(),
        )
        .await
        .map_err(map_flow_compaction_error)?;
        if self.appends == Appends::Untouched {
            self.appends = if confirmed {
                Appends::Published
            } else {
                Appends::Unpublished
            };
        }
        Ok(())
    }

    /// Appends events and compacts them under this lease.
    ///
    /// # Errors
    ///
    /// Returns an error if the workspace is refused at admission, and then it
    /// appended nothing. Also returns an error if the append, the compaction or its
    /// visibility fails. Then the ledger can hold events that no manifest selects.
    ///
    /// That includes a lease that ends after the admission. The append is not
    /// fenced, but the publication is: it cannot select the events under a lease
    /// that another holder has taken over.
    pub async fn append_and_compact(
        &mut self,
        events: Vec<OrchestrationEvent>,
        request_id: Option<&str>,
    ) -> Result<OrchestrationCommitOutcome, OrchestrationCommitError> {
        let workspace = admit_workspace(&self.compactor).await.map_err(|error| {
            OrchestrationCommitError::Definite(map_flow_compaction_error(error))
        })?;
        let lock_path = orchestration_compaction_lock_path();
        let fencing_token = self.guard.fencing_token().sequence();
        let required_fold_capabilities = fold_capabilities::required_by(&events);
        let event_paths: Vec<String> = events.iter().map(LedgerWriter::event_path).collect();
        // Set first, so that a failed or cancelled call leaves the batch unpublished.
        let earlier = self.appends;
        if !event_paths.is_empty() {
            self.appends = Appends::Unpublished;
        }
        workspace.append(events).await.map_err(|e| {
            OrchestrationCommitError::Definite(ApiError::internal(format!(
                "failed to append orchestration events: {e}"
            )))
        })?;

        let publish_result = compact_orchestration_events_requiring(
            self.config,
            &workspace,
            event_paths.clone(),
            fencing_token,
            request_id,
            &required_fold_capabilities,
        )
        .await
        .map_err(|error| OrchestrationCommitError::AmbiguousAfterAppend {
            error,
            durable_append: ControlPlaneDurableAppend {
                event_paths: event_paths.clone(),
                lock_path: lock_path.to_string(),
                fencing_token,
                event_json: None,
            },
        })?;
        if earlier == Appends::Published
            || (earlier == Appends::Untouched && publish_result.published)
        {
            self.appends = Appends::Published;
        }

        Ok(OrchestrationCommitOutcome {
            event_paths,
            lock_path: lock_path.to_string(),
            fencing_token,
            manifest_id: publish_result.manifest_id,
            manifest_revision: publish_result.manifest_revision,
            pointer_version: publish_result.pointer_version,
            delta_id: publish_result.delta_id,
            events_processed: publish_result.events_processed,
            repair_pending: publish_result.repair_pending,
        })
    }

    /// Releases the lock, or leaves it to expire if that fails.
    pub async fn release(self) {
        let released = match self.appends {
            Appends::Untouched => self.guard.release_unappended().await,
            Appends::Published => self.guard.release_published().await,
            Appends::Unpublished => self.guard.release().await,
        };
        if let Err(error) = released {
            tracing::warn!(
                error = %error,
                "failed to release orchestration compaction lock after compaction; relying on TTL cleanup"
            );
        }
    }
}

/// Proves that a commit of this API belongs to the selected history, and returns
/// when it was published.
///
/// It uses the same kind of compactor as the commit itself, so both serve the same
/// workspaces.
///
/// # Errors
///
/// Returns an error if the workspace is refused, or if the selected history does not
/// contain the commit with exactly this event batch.
pub async fn validate_selected_commit(
    storage: ScopedStorage,
    commit: &OrchestrationCommitOutcome,
    witness: &OrchestrationPublicationWitness,
) -> arco_flow::error::Result<DateTime<Utc>> {
    validate_selected_orchestration_publication(
        &MicroCompactor::new(storage),
        &commit.manifest_id,
        &commit.manifest_revision,
        commit.fencing_token,
        commit.delta_id.as_deref(),
        witness,
    )
    .await
}

/// Compacts already-appended orchestration event paths and returns commit metadata.
///
/// # Errors
///
/// Returns an error if the workspace is refused, or if lock acquisition, compaction,
/// or visibility validation fails.
pub async fn compact_event_paths_with_result(
    config: &Config,
    storage: ScopedStorage,
    event_paths: Vec<String>,
    request_id: Option<&str>,
) -> Result<OrchestrationCommitOutcome, ApiError> {
    crate::worker_pull_pilot::require_legacy_flow_writes(config)?;
    if event_paths.is_empty() {
        return Err(ApiError::bad_request(
            "orchestration repair must include at least one event path",
        ));
    }

    let lock_path = orchestration_compaction_lock_path();
    let lock = DistributedLock::new(storage.backend().clone(), lock_path)
        .with_workspace_appends(storage.tenant_id(), storage.workspace_id());
    let guard = lock
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .map_err(map_lock_acquisition_error)?;
    let fencing_token = guard.fencing_token().sequence();

    let compactor = MicroCompactor::new(storage.clone());
    let publish_result = async {
        let workspace = admit_workspace(&compactor)
            .await
            .map_err(map_flow_compaction_error)?;
        // A remote compactor must see the fold capabilities the repaired events
        // depend on, so one that predates them refuses instead of mis-folding.
        let required_fold_capabilities =
            repaired_fold_capabilities(config, &storage, &event_paths).await?;
        compact_orchestration_events_requiring(
            config,
            &workspace,
            event_paths.clone(),
            fencing_token,
            request_id,
            &required_fold_capabilities,
        )
        .await
    }
    .await;

    let published = publish_result.as_ref().is_ok_and(|result| result.published);
    let released = if published {
        guard.release_published().await
    } else {
        guard.release().await
    };
    if let Err(error) = released {
        tracing::warn!(
            error = %error,
            "failed to release orchestration compaction lock after repair compaction; relying on TTL cleanup"
        );
    }

    let publish_result = publish_result?;

    Ok(OrchestrationCommitOutcome {
        event_paths,
        lock_path: lock_path.to_string(),
        fencing_token,
        manifest_id: publish_result.manifest_id,
        manifest_revision: publish_result.manifest_revision,
        pointer_version: publish_result.pointer_version,
        delta_id: publish_result.delta_id,
        events_processed: publish_result.events_processed,
        repair_pending: publish_result.repair_pending,
    })
}

/// Reads the fold capabilities that already-appended events depend on, when a
/// remote compactor will fold them. The in-process compactor reads them itself.
async fn repaired_fold_capabilities(
    config: &Config,
    storage: &ScopedStorage,
    event_paths: &[String],
) -> Result<BTreeSet<String>, ApiError> {
    if config.orchestration_compactor_url.is_none() {
        return Ok(BTreeSet::new());
    }
    let mut required = BTreeSet::new();
    for path in event_paths {
        let bytes = storage.get_raw(path).await.map_err(|e| {
            ApiError::internal(format!("failed to read orchestration event {path}: {e}"))
        })?;
        let event: OrchestrationEvent = serde_json::from_slice(&bytes).map_err(|e| {
            ApiError::internal(format!("failed to parse orchestration event {path}: {e}"))
        })?;
        required.extend(event.fold_capabilities);
    }
    Ok(required)
}

#[cfg(test)]
async fn compact_orchestration_events_with_fencing(
    config: &Config,
    storage: ScopedStorage,
    event_paths: Vec<String>,
    fencing_token: u64,
    request_id: Option<&str>,
) -> Result<OrchestrationCompactionResult, ApiError> {
    let compactor = MicroCompactor::new(storage);
    let workspace = admit_workspace(&compactor)
        .await
        .map_err(map_flow_compaction_error)?;
    compact_orchestration_events_requiring(
        config,
        &workspace,
        event_paths,
        fencing_token,
        request_id,
        &BTreeSet::new(),
    )
    .await
}

async fn compact_orchestration_events_requiring(
    config: &Config,
    workspace: &AdmittedWorkspace<'_>,
    event_paths: Vec<String>,
    fencing_token: u64,
    request_id: Option<&str>,
    required_fold_capabilities: &BTreeSet<String>,
) -> Result<OrchestrationCompactionResult, ApiError> {
    if event_paths.is_empty() && required_fold_capabilities.is_empty() {
        return Ok(OrchestrationCompactionResult {
            events_processed: 0,
            delta_id: None,
            manifest_id: String::new(),
            manifest_revision: String::new(),
            pointer_version: String::new(),
            repair_pending: false,
            visibility_status: VisibilityStatus::Visible,
            published: false,
        });
    }

    let url = config.orchestration_compactor_url.as_ref();
    let compaction = workspace.compact_fenced(
        url.map(arco_core::Redacted::expose_str),
        event_paths,
        required_fold_capabilities,
        fencing_token,
        request_id,
    );
    require_visible_compaction(compaction.await.map_err(map_flow_compaction_error)?)
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
struct OrchestrationCompactionResult {
    events_processed: u32,
    delta_id: Option<String>,
    manifest_id: String,
    manifest_revision: String,
    pointer_version: String,
    repair_pending: bool,
    visibility_status: VisibilityStatus,
    published: bool,
}

impl From<arco_core::orchestration_compaction::OrchestrationCompactionResponse>
    for OrchestrationCompactionResult
{
    fn from(value: arco_core::orchestration_compaction::OrchestrationCompactionResponse) -> Self {
        Self {
            events_processed: value.events_processed,
            delta_id: value.delta_id,
            manifest_id: value.manifest_id,
            manifest_revision: value.manifest_revision,
            pointer_version: value.pointer_version,
            repair_pending: value.repair_pending,
            visibility_status: value.visibility_status,
            published: value.published,
        }
    }
}

fn require_visible_compaction(
    result: impl Into<OrchestrationCompactionResult>,
) -> Result<OrchestrationCompactionResult, ApiError> {
    let result = result.into();
    if result.visibility_status == VisibilityStatus::Visible {
        return Ok(result);
    }

    Err(ApiError::internal(format!(
        "orchestration compaction did not become visible: {}",
        result.visibility_status.as_str()
    )))
}

#[allow(clippy::needless_pass_by_value)]
fn map_flow_compaction_error(error: FlowError) -> ApiError {
    if let Some(message) = error.missing_manifest_pointer_message() {
        return ApiError::missing_flow_pointer(message);
    }
    if let Some(refused) = ApiError::from_flow_refusal(&error) {
        return refused;
    }
    match error {
        FlowError::StaleFencingToken { .. }
        | FlowError::FencingLockUnavailable { .. }
        | FlowError::ConcurrentPublish
        | FlowError::Core(arco_core::Error::PreconditionFailed { .. }) => {
            ApiError::conflict(error.to_string())
        }
        FlowError::Core(
            arco_core::Error::InvalidInput(_)
            | arco_core::Error::InvalidId { .. }
            | arco_core::Error::Validation { .. },
        ) => ApiError::bad_request(error.to_string()),
        _ => ApiError::internal(format!("orchestration compaction failed: {error}")),
    }
}

/// Preserve the bootstrap refusal and let the caller map its other load failures.
pub fn map_flow_state_load_error(
    error: FlowError,
    fallback: impl FnOnce(FlowError) -> ApiError,
) -> ApiError {
    if let Some(refused) = ApiError::from_flow_refusal(&error) {
        return refused;
    }
    error.missing_manifest_pointer_message().map_or_else(
        || {
            if error.refuses_legacy_pointer_effects() {
                ApiError::conflict(error.to_string())
            } else {
                fallback(error)
            }
        },
        ApiError::missing_flow_pointer,
    )
}

/// Keeps pointer loss and a refused workspace distinct from other callback storage errors.
pub fn callback_storage_error(
    error: ApiError,
    fallback: impl FnOnce(ApiError) -> String,
) -> CallbackStorageError {
    if let Some(refusal) = WorkspaceRefusal::from_code(error.code()) {
        return CallbackStorageError::RefusedWorkspace(refusal, error.message().to_owned());
    }
    match error.into_missing_flow_pointer() {
        Ok(message) => CallbackStorageError::MissingManifestPointer(message),
        Err(error) => CallbackStorageError::Other(fallback(error)),
    }
}

/// Ledger writer that triggers orchestration compaction after each event append.
pub struct CompactingLedgerWriter {
    storage: ScopedStorage,
    config: Config,
}

impl CompactingLedgerWriter {
    /// Creates a new compacting ledger writer.
    #[must_use]
    pub fn new(storage: ScopedStorage, config: Config) -> Self {
        Self { storage, config }
    }
}

impl OrchestrationLedgerWriter for CompactingLedgerWriter {
    async fn write_event(&self, event: &OrchestrationEvent) -> Result<(), String> {
        self.write_callback_event(event)
            .await
            .map_err(|error| error.to_string())
    }

    async fn write_callback_event(
        &self,
        event: &OrchestrationEvent,
    ) -> Result<(), CallbackStorageError> {
        append_event_and_compact(&self.config, self.storage.clone(), event.clone(), None)
            .await
            .map_err(|error| callback_storage_error(error, |error| format!("{error:?}")))
            .map(|_| ())
    }

    async fn write_events(&self, events: Vec<OrchestrationEvent>) -> Result<(), String> {
        append_events_and_compact(&self.config, self.storage.clone(), events, None)
            .await
            .map_err(|e| format!("{e:?}"))
            .map(|_| ())
    }
}

#[cfg(test)]
pub fn provision_test_workspace(storage: &ScopedStorage) -> Result<(), FlowError> {
    futures::executor::block_on(MicroCompactor::provision_workspace(storage))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ops::Range;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arco_core::orchestration_compaction::{
        OrchestrationCompactRequest, OrchestrationCompactionResponse,
    };
    use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
    use arco_flow::orchestration::events::{
        OrchestrationEvent, OrchestrationEventData, TriggerInfo,
    };
    use async_trait::async_trait;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::post;
    use axum::{Json, Router};
    use bytes::Bytes;

    #[derive(Debug)]
    struct LockReleaseFailureBackend {
        inner: arco_core::MemoryBackend,
    }

    impl LockReleaseFailureBackend {
        fn new() -> Self {
            Self {
                inner: arco_core::MemoryBackend::new(),
            }
        }
    }

    #[async_trait]
    impl StorageBackend for LockReleaseFailureBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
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
            if path == orchestration_compaction_lock_path()
                && matches!(precondition, WritePrecondition::MatchesVersion(_))
            {
                return Err(arco_core::Error::storage(
                    "injected lock release failure for test",
                ));
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    async fn spawn_error_server(status: StatusCode, body: serde_json::Value) -> String {
        let app = Router::new().route(
            "/compact",
            post(move || {
                let status = status;
                let body = body.clone();
                async move { (status, Json(body)) }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    async fn spawn_bearer_server(expected_auth: &'static str) -> String {
        let app = Router::new().route(
            "/compact",
            post(
                move |headers: HeaderMap, Json(request): Json<OrchestrationCompactRequest>| {
                    async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|value| value.to_str().ok());
                        if auth != Some(expected_auth) {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(serde_json::json!({ "error": "missing bearer auth" })),
                            );
                        }

                        let _ = request;
                        (
                            StatusCode::OK,
                            Json(serde_json::json!(OrchestrationCompactionResponse {
                                events_processed: 1,
                                delta_id: None,
                                manifest_id: "00000000000000000001".to_string(),
                                manifest_revision: "manifest-rev".to_string(),
                                pointer_version: "ptr-1".to_string(),
                                visibility_status: VisibilityStatus::Visible,
                                repair_pending: false,
                                published: true,
                            })),
                        )
                    }
                },
            ),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    async fn spawn_capture_server(
        captured_request: Arc<Mutex<Option<OrchestrationCompactRequest>>>,
    ) -> String {
        let app = Router::new().route(
            "/compact",
            post(move |Json(request): Json<OrchestrationCompactRequest>| {
                let captured_request = Arc::clone(&captured_request);
                async move {
                    *captured_request.lock().expect("capture lock") = Some(request.clone());
                    (
                        StatusCode::OK,
                        Json(serde_json::json!(OrchestrationCompactionResponse {
                            events_processed: 1,
                            delta_id: None,
                            manifest_id: "00000000000000000001".to_string(),
                            manifest_revision: "manifest-rev".to_string(),
                            pointer_version: "ptr-1".to_string(),
                            visibility_status: VisibilityStatus::Visible,
                            repair_pending: false,
                            published: true,
                        })),
                    )
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    fn sample_storage() -> ScopedStorage {
        sample_storage_with_backend(Arc::new(arco_core::MemoryBackend::new()))
    }

    fn sample_storage_with_backend<B: StorageBackend>(backend: Arc<B>) -> ScopedStorage {
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("scoped storage");
        provision_test_workspace(&storage).unwrap();
        storage
    }

    #[test]
    fn only_a_lost_publish_race_maps_to_conflict() {
        let lost = map_flow_compaction_error(FlowError::ConcurrentPublish);
        assert_eq!(lost.status(), StatusCode::CONFLICT);
        for failure in [
            FlowError::storage("disk unavailable"),
            FlowError::Core(arco_core::Error::storage("disk unavailable")),
        ] {
            assert_eq!(
                map_flow_compaction_error(failure).status(),
                StatusCode::INTERNAL_SERVER_ERROR
            );
        }
    }

    #[test]
    fn only_a_held_lock_maps_to_conflict() {
        let held = || arco_core::Error::LockContended {
            holder: "other".to_string(),
            retries: 10,
        };
        assert_eq!(
            map_lock_acquisition_error(held()).status(),
            StatusCode::CONFLICT
        );
        for failure in [
            arco_core::Error::storage("disk unavailable"),
            arco_core::Error::Internal {
                message: "parse lock".to_string(),
            },
            arco_core::Error::PreconditionFailed {
                message: "lock fencing sequence exhausted".to_string(),
            },
        ] {
            assert_eq!(
                map_lock_acquisition_error(failure).status(),
                StatusCode::INTERNAL_SERVER_ERROR
            );
        }

        // Workers retry a 500 from a task callback but treat a 409 as final.
        let callback = callback_storage_error(map_lock_acquisition_error(held()), |error| {
            format!("{error:?}")
        });
        assert!(
            matches!(callback, CallbackStorageError::Other(_)),
            "{callback:?}"
        );
    }

    #[tokio::test]
    async fn append_events_and_compact_rejects_empty_batch() {
        let result = append_events_and_compact(
            &Config::default(),
            sample_storage(),
            Vec::<OrchestrationEvent>::new(),
            None,
        )
        .await;
        let err = result.expect_err("empty append must fail");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            err.message(),
            "orchestration batch must include at least one event"
        );
    }

    #[tokio::test]
    async fn append_events_and_compact_makes_inline_writes_visible_without_remote_compactor() {
        let storage = sample_storage();
        let compactor = MicroCompactor::new(storage.clone());

        append_events_and_compact(
            &Config::default(),
            storage,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: "run_inline_visible".to_string(),
                    plan_id: "plan_inline_visible".to_string(),
                    trigger: TriggerInfo::Manual {
                        user_id: "tester".to_string(),
                    },
                    root_assets: vec![],
                    run_key: None,
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            )],
            Some("req_inline_visible"),
        )
        .await
        .expect("append and compact");

        let (_manifest, state) = compactor.load_state().await.expect("load state");
        assert!(
            state.runs.contains_key("run_inline_visible"),
            "default API append+compact must leave the emitted event visible to readers"
        );
    }

    fn run_triggered(run_id: &str) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: run_id.to_string(),
                plan_id: format!("plan_{run_id}"),
                trigger: TriggerInfo::Manual {
                    user_id: "tester".to_string(),
                },
                root_assets: vec![],
                run_key: None,
                labels: std::collections::HashMap::new(),
                code_version: None,
            },
        )
    }

    #[tokio::test]
    async fn a_lease_confirms_its_workspace_only_if_every_batch_was_published() {
        let config = Config::default();
        let storage = sample_storage();
        let lock = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .with_workspace_appends("tenant", "workspace");
        for (first_batch_fails, published) in [(false, true), (true, false)] {
            let mut lease = acquire_compaction_lease(&config, storage.clone())
                .await
                .expect("lease");
            if first_batch_fails {
                let mut refused = run_triggered("refused");
                refused.event_id = "7ZZZZZZZZZZZZZZZZZZZZZZZZZ".to_string();
                let result = lease.append_and_compact(vec![refused], None).await;
                assert!(result.is_err(), "beyond the append horizon");
            }
            lease
                .append_and_compact(vec![run_triggered("later")], None)
                .await
                .expect("publish");
            lease.release().await;
            let append = lock.read_workspace_append().await.expect("read");
            let append = append.expect("entry");
            assert_eq!(append.published, published);
        }
    }

    /// The lock record is lost after an append at 6 was. When the new record reaches
    /// this workspace's epoch again, a lease that publishes nothing must not confirm it.
    #[tokio::test]
    async fn a_lease_that_published_nothing_never_confirms_a_reached_epoch() {
        let config = Config::default();
        for case in ["untouched", "empty batch", "already folded repair"] {
            let storage = sample_storage();
            let lock_of = |workspace: &str| {
                DistributedLock::new(
                    storage.backend().clone(),
                    orchestration_compaction_lock_path(),
                )
                .with_workspace_appends("tenant", workspace)
            };
            let mut paths = Vec::new();
            for index in 0..5 {
                let event = run_triggered(&format!("run_{index}"));
                paths = append_events_and_compact(&config, storage.clone(), vec![event], None)
                    .await
                    .expect("publish");
            }
            std::mem::forget(lock_of("workspace").acquire(DEFAULT_LOCK_TTL, 1).await);
            storage
                .backend()
                .delete(orchestration_compaction_lock_path())
                .await
                .expect("lose the record");
            for _ in 0..4 {
                let guard = lock_of("other").acquire(DEFAULT_LOCK_TTL, 1).await;
                guard.expect("acquire").release().await.expect("release");
            }

            if case == "already folded repair" {
                compact_event_paths_with_result(&config, storage.clone(), paths, None)
                    .await
                    .expect("repair");
            } else {
                let mut lease = acquire_compaction_lease(&config, storage.clone())
                    .await
                    .expect("lease");
                assert_eq!(lease.guard.fencing_token().sequence(), 5);
                if case == "empty batch" {
                    let batch = lease.append_and_compact(Vec::new(), None).await;
                    batch.expect("nothing to do");
                }
                lease.release().await;
            }
            let guard = lock_of("other").acquire(DEFAULT_LOCK_TTL, 1).await;
            guard.expect("acquire").release().await.expect("release");

            let compactor = MicroCompactor::new(storage.clone());
            let (manifest, _) = compactor.load_state().await.expect("state");
            assert_eq!(manifest.epoch, 5);
            let append = lock_of("workspace").read_workspace_append().await;
            let append = append.expect("read");
            assert!(
                append.is_none_or(|append| !append.published || append.sequence != 5),
                "{case}: {append:?}"
            );
        }
    }

    /// A new lock record restarts below the manifest epoch, so the fence does not become
    /// the epoch and proves nothing. A later batch under the lease does not change that.
    #[tokio::test]
    async fn a_fence_below_the_epoch_confirms_nothing() {
        let config = Config::default();
        let storage = sample_storage();
        for run in ["one", "two", "three"] {
            append_events_and_compact(&config, storage.clone(), vec![run_triggered(run)], None)
                .await
                .expect("publish");
        }
        let path = orchestration_compaction_lock_path();
        storage.backend().delete(path).await.expect("lose it");
        for appends in [false, true] {
            let mut lease = acquire_compaction_lease(&config, storage.clone())
                .await
                .expect("lease");
            lease.fence_earlier_publishers().await.expect("fence");
            if appends {
                let batch = vec![run_triggered("later")];
                lease.append_and_compact(batch, None).await.expect("batch");
            }
            let fence = lease.guard.fencing_token().sequence();
            lease.release().await;
            let lock = DistributedLock::new(storage.backend().clone(), path)
                .with_workspace_appends("tenant", "workspace");
            let append = lock.read_workspace_append().await.expect("read");
            let append = append.expect("entry");
            assert_eq!((append.sequence, append.published), (fence, false));
        }
    }

    #[tokio::test]
    async fn an_untouched_lease_restores_the_entry_and_a_fence_confirms_it() {
        let config = Config::default();
        let storage = sample_storage();
        let lock = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .with_workspace_appends("tenant", "workspace");
        let append = async || {
            let append = lock.read_workspace_append().await.expect("read");
            append.map(|append| (append.sequence, append.published))
        };
        append_events_and_compact(&config, storage.clone(), vec![run_triggered("first")], None)
            .await
            .expect("publish");
        for (fences, expected) in [(false, (1, true)), (true, (3, true)), (false, (3, true))] {
            let mut lease = acquire_compaction_lease(&config, storage.clone())
                .await
                .expect("lease");
            if fences {
                lease.fence_earlier_publishers().await.expect("fence");
            }
            lease.release().await;
            assert_eq!(append().await, Some(expected));
        }
    }

    #[tokio::test]
    async fn a_protected_workspace_is_the_same_conflict_from_either_compactor() {
        let storage = sample_storage();
        let embedded = Config::default();
        append_events_and_compact(
            &embedded,
            storage.clone(),
            vec![run_triggered("first")],
            None,
        )
        .await
        .expect("publish");
        let pointer = storage
            .get_raw(arco_flow::orchestration_manifest_pointer_path())
            .await
            .expect("pointer");
        let selected: serde_json::Value = serde_json::from_slice(&pointer).expect("pointer JSON");
        let path = selected["manifest_path"].as_str().expect("manifest path");
        let stored = storage.get_raw(path).await.expect("manifest");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&stored).expect("manifest JSON");
        manifest["protected_origin_id"] = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
        storage
            .put_raw(path, manifest.to_string().into(), WritePrecondition::None)
            .await
            .expect("protect it");

        let refusal =
            "this build does not support protected orchestration workspaces: refused its manifest";
        let url = spawn_error_server(
            StatusCode::CONFLICT,
            serde_json::json!({
                "code": arco_flow::error::PROTECTED_WORKSPACE_CODE,
                "message": refusal,
                "error": refusal,
            }),
        )
        .await;
        let remote = Config {
            orchestration_compactor_url: Some(url.into()),
            ..Config::default()
        };
        // The remote compactor answers for a workspace that looks ordinary here.
        for (config, storage) in [(&embedded, storage), (&remote, sample_storage())] {
            let error =
                append_events_and_compact(config, storage, vec![run_triggered("later")], None)
                    .await
                    .expect_err("published to a protected workspace");
            assert_eq!(error.status(), StatusCode::CONFLICT);
            assert_eq!(error.code(), arco_flow::error::PROTECTED_WORKSPACE_CODE);
            assert_eq!(error.message(), refusal);
            // A worker retries a 500 from a callback for ever.
            let callback = callback_storage_error(error, |error| format!("{error:?}"));
            assert!(
                matches!(
                    &callback,
                    CallbackStorageError::RefusedWorkspace(WorkspaceRefusal::Unsupported, message)
                        if message == refusal
                ),
                "{callback:?}"
            );
        }
    }

    /// Every way from a remote answer to an API answer keeps the reason.
    #[tokio::test]
    async fn each_workspace_refusal_keeps_its_code_from_the_remote_compactor() {
        for refusal in WorkspaceRefusal::ALL {
            let url = spawn_error_server(
                StatusCode::CONFLICT,
                serde_json::json!({
                    "code": refusal.code(),
                    "message": "refused",
                    "error": "refused",
                }),
            )
            .await;
            let config = Config {
                orchestration_compactor_url: Some(url.into()),
                ..Config::default()
            };
            let appended = append_events_and_compact(
                &config,
                sample_storage(),
                vec![run_triggered("refused")],
                None,
            )
            .await
            .expect_err("a refused workspace");
            let loaded = map_flow_state_load_error(refusal.received("refused".into()), |error| {
                ApiError::internal(error.to_string())
            });
            for error in [appended, loaded] {
                assert_eq!(error.status(), StatusCode::CONFLICT);
                assert_eq!(error.code(), refusal.code());
                assert_eq!(error.message(), "refused");
                let callback = callback_storage_error(error, |error| format!("{error:?}"));
                assert!(
                    matches!(&callback, CallbackStorageError::RefusedWorkspace(kept, message)
                        if *kept == refusal && message == "refused"),
                    "{callback:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn append_events_and_compact_maps_remote_error_message() {
        let url = spawn_error_server(
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({ "error": "compactor unavailable" }),
        )
        .await;

        let config = Config {
            debug: false,
            orchestration_compactor_url: Some(url.into()),
            ..Config::default()
        };

        let result = append_events_and_compact(
            &config,
            sample_storage(),
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: "run_remote_error".to_string(),
                    plan_id: "plan_remote_error".to_string(),
                    trigger: TriggerInfo::Manual {
                        user_id: "tester".to_string(),
                    },
                    root_assets: vec![],
                    run_key: None,
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            )],
            Some("req_remote_error"),
        )
        .await;
        let err = result.expect_err("must fail");
        assert_eq!(err.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(err.message().contains("compactor unavailable"));
    }

    /// The compaction request exactly as compactors released before the
    /// fold-capability barrier deserialize it.
    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct DeployedCompactRequest {
        event_paths: Vec<String>,
        fencing_token: u64,
        lock_path: String,
        #[serde(default)]
        request_id: Option<String>,
    }

    /// A remote compactor released before the barrier: it parses requests
    /// with its own request shape and compacts whatever it accepts.
    async fn spawn_deployed_compactor(accepted: Arc<Mutex<usize>>) -> String {
        let app = Router::new().route(
            "/compact",
            post(move |Json(raw): Json<serde_json::Value>| {
                let accepted = Arc::clone(&accepted);
                async move {
                    match serde_json::from_value::<DeployedCompactRequest>(raw) {
                        Ok(_) => {
                            *accepted.lock().expect("accepted lock") += 1;
                            (
                                StatusCode::OK,
                                Json(serde_json::json!(OrchestrationCompactionResponse {
                                    events_processed: 0,
                                    delta_id: None,
                                    manifest_id: "00000000000000000001".to_string(),
                                    manifest_revision: "manifest-rev".to_string(),
                                    pointer_version: "ptr-1".to_string(),
                                    visibility_status: VisibilityStatus::Visible,
                                    repair_pending: false,
                                    published: true,
                                })),
                            )
                        }
                        Err(error) => (
                            StatusCode::BAD_REQUEST,
                            Json(serde_json::json!({ "error": error.to_string() })),
                        ),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn barrier_request_to_a_compactor_without_the_capability_fails_closed() {
        let accepted = Arc::new(Mutex::new(0));
        let url = spawn_deployed_compactor(Arc::clone(&accepted)).await;
        let config = Config {
            debug: false,
            orchestration_compactor_url: Some(url.into()),
            ..Config::default()
        };
        let capabilities =
            BTreeSet::from([fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string()]);

        let storage = sample_storage();
        let url = config
            .orchestration_compactor_url
            .as_ref()
            .map(arco_core::Redacted::expose_str);
        let result = arco_flow::orchestration::flow_service::establish_fold_capability_barrier(
            &storage,
            &MicroCompactor::new(storage.clone()),
            url,
            &capabilities,
        )
        .await;
        assert!(
            result.is_err(),
            "the deployed compactor must refuse the barrier"
        );
        assert_eq!(*accepted.lock().expect("accepted lock"), 0);

        // Requests that carry no capability-dependent work stay compatible.
        compact_orchestration_events_with_fencing(
            &config,
            sample_storage(),
            vec!["ledger/orchestration/2026-11-30/01JLEGACY.json".to_string()],
            3,
            None,
        )
        .await
        .expect("legacy compaction request is accepted");
        assert_eq!(*accepted.lock().expect("accepted lock"), 1);
    }

    #[tokio::test]
    async fn append_events_and_compact_sends_canonical_fencing_request() {
        let captured_request = Arc::new(Mutex::new(None));
        let url = spawn_capture_server(Arc::clone(&captured_request)).await;
        let config = Config {
            debug: false,
            orchestration_compactor_url: Some(url.into()),
            ..Config::default()
        };

        let result = compact_orchestration_events_with_fencing(
            &config,
            sample_storage(),
            vec!["ledger/orchestration/2026-03-28/01JREMOTEFENCED.json".to_string()],
            7,
            Some("req_remote_fenced"),
        )
        .await;
        assert!(
            result.is_ok(),
            "remote fenced request must succeed: {result:?}"
        );

        let request = captured_request
            .lock()
            .expect("capture lock")
            .clone()
            .expect("captured request");
        assert_eq!(request.request_id.as_deref(), Some("req_remote_fenced"));
        assert_eq!(
            request.lock_path,
            "locks/orchestration.compaction.lock.json".to_string()
        );
        assert!(request.fencing_token > 0);
    }

    #[tokio::test]
    async fn append_events_and_compact_sends_bearer_auth_to_remote_compactor() {
        let base_url = spawn_bearer_server("Bearer test-token").await;
        let authed_url = format!(
            "http://bearer:test-token@{}",
            base_url.trim_start_matches("http://")
        );
        let config = Config {
            debug: false,
            orchestration_compactor_url: Some(authed_url.into()),
            ..Config::default()
        };

        let result = compact_orchestration_events_with_fencing(
            &config,
            sample_storage(),
            vec!["ledger/orchestration/2026-03-28/01JREMOTEAUTH.json".to_string()],
            11,
            Some("req_remote_auth"),
        )
        .await;

        assert!(result.is_ok(), "expected bearer-auth compaction to succeed");
    }

    // Workers retry a 500 from a task callback but treat a 409 as final.
    #[tokio::test]
    async fn callback_writer_does_not_report_a_lost_publish_race_as_a_conflict() {
        let url = spawn_error_server(
            StatusCode::CONFLICT,
            serde_json::json!({
                "code": arco_flow::error::CONCURRENT_PUBLISH_CODE,
                "message": "lost",
            }),
        )
        .await;
        let config = Config {
            debug: false,
            orchestration_compactor_url: Some(url.into()),
            ..Config::default()
        };
        let event = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: "run_callback_race".to_string(),
                plan_id: "plan_callback_race".to_string(),
                trigger: TriggerInfo::Manual {
                    user_id: "tester".to_string(),
                },
                root_assets: vec![],
                run_key: None,
                labels: std::collections::HashMap::new(),
                code_version: None,
            },
        );

        let error = append_event_and_compact(&config, sample_storage(), event.clone(), None)
            .await
            .expect_err("a lost race must fail");
        assert_eq!(error.status(), StatusCode::CONFLICT);

        let result = CompactingLedgerWriter::new(sample_storage(), config)
            .write_callback_event(&event)
            .await;
        assert!(
            matches!(result, Err(CallbackStorageError::Other(_))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn append_events_and_compact_maps_remote_conflict_to_conflict() {
        let url = spawn_error_server(
            StatusCode::CONFLICT,
            serde_json::json!({ "error": "stale_fencing_token" }),
        )
        .await;
        let config = Config {
            debug: false,
            orchestration_compactor_url: Some(url.into()),
            ..Config::default()
        };

        let result = append_events_and_compact(
            &config,
            sample_storage(),
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: "run_remote_conflict".to_string(),
                    plan_id: "plan_remote_conflict".to_string(),
                    trigger: TriggerInfo::Manual {
                        user_id: "tester".to_string(),
                    },
                    root_assets: vec![],
                    run_key: None,
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            )],
            Some("req_remote_conflict"),
        )
        .await;

        let err = result.expect_err("remote conflict must fail");
        assert_eq!(err.status(), StatusCode::CONFLICT);
    }

    #[tokio::test(start_paused = true)]
    async fn append_events_and_compact_times_out_remote_compactor_requests() {
        let (received, receipt) = std::sync::mpsc::channel();
        let app = Router::new().route(
            "/compact",
            post(move |Json(_): Json<OrchestrationCompactRequest>| {
                let _ = received.send(());
                std::future::pending::<StatusCode>()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        // A blocking task inhibits Tokio's automatic time advance during real
        // socket I/O. Bound the handshake separately so a missing POST fails too.
        let request_received = tokio::task::spawn_blocking(move || {
            receipt
                .recv_timeout(Duration::from_mins(1))
                .expect("compactor received the POST");
            receipt
        });
        let config = Config {
            debug: false,
            orchestration_compactor_url: Some(url.into()),
            ..Config::default()
        };

        let result = tokio::time::timeout(
            Duration::from_secs(8),
            append_events_and_compact(
                &config,
                sample_storage(),
                vec![OrchestrationEvent::new(
                    "tenant",
                    "workspace",
                    OrchestrationEventData::RunTriggered {
                        run_id: "run_remote_timeout".to_string(),
                        plan_id: "plan_remote_timeout".to_string(),
                        trigger: TriggerInfo::Manual {
                            user_id: "tester".to_string(),
                        },
                        root_assets: vec![],
                        run_key: None,
                        labels: std::collections::HashMap::new(),
                        code_version: None,
                    },
                )],
                Some("req_remote_timeout"),
            ),
        )
        .await;

        server.abort();
        let receipt = request_received.await.unwrap();
        assert!(
            receipt.try_recv().is_err(),
            "unexpected second POST /compact"
        );
        let err = result
            .expect("the client timeout must fire within eight virtual seconds")
            .expect_err("timed out compaction must fail");
        assert_eq!(err.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            err.message()
                .contains("orchestration compaction request timed out"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn append_events_and_compact_succeeds_when_lock_release_fails_after_visible_compaction() {
        let backend = Arc::new(LockReleaseFailureBackend::new());
        let storage = sample_storage_with_backend(backend);
        let compactor = MicroCompactor::new(storage.clone());

        let result = append_events_and_compact(
            &Config::default(),
            storage,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: "run_release_failure".to_string(),
                    plan_id: "plan_release_failure".to_string(),
                    trigger: TriggerInfo::Manual {
                        user_id: "tester".to_string(),
                    },
                    root_assets: vec![],
                    run_key: None,
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            )],
            Some("req_release_failure"),
        )
        .await;

        assert!(
            result.is_ok(),
            "post-commit lock release failures should not fail the caller"
        );

        let (_manifest, state) = compactor.load_state().await.expect("load state");
        assert!(state.runs.contains_key("run_release_failure"));
    }

    #[test]
    fn require_visible_compaction_rejects_persisted_not_visible_results() {
        let error = require_visible_compaction(OrchestrationCompactionResult {
            events_processed: 1,
            delta_id: None,
            manifest_id: "00000000000000000001".to_string(),
            manifest_revision: "manifest-rev".to_string(),
            pointer_version: "ptr-1".to_string(),
            repair_pending: false,
            published: true,
            visibility_status: VisibilityStatus::PersistedNotVisible,
        })
        .expect_err("non-visible orchestration compaction must fail the API contract");

        assert!(
            error
                .message()
                .contains("orchestration compaction did not become visible"),
            "unexpected visible-contract error: {error:?}"
        );
    }
}
