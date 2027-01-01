//! Callback handler implementations per ADR-023.
//!
//! These handlers are framework-agnostic - they take parsed requests and return
//! response types. HTTP routing and serialization is handled by the API layer.

use std::future::Future;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use arco_worker_contract::{PublicationDescriptor, callback_task_id};

use super::types::{
    CallbackError, CallbackResult, CallbackStorageError, HeartbeatRequest, HeartbeatResponse,
    LeaseLostReason, TaskCompletedRequest, TaskCompletedResponse, TaskOutputVisibilityState,
    TaskStartedRequest, TaskStartedResponse, WorkerOutcome,
};
use crate::metrics::{labels as metrics_labels, names as metrics_names};
use crate::orchestration::OrchestrationLedgerWriter;
use crate::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, OutputVisibilityUpdate,
    TaskOutcome,
};

/// Largest difference tolerated between a worker-reported timestamp and the
/// server's receipt time before the report is flagged as clock skew.
///
/// Reports outside this band are still accepted — a callback must never fail
/// because a worker's clock drifted — but they are recorded as skew and never
/// become the event's time.
const MAX_WORKER_CLOCK_SKEW: chrono::Duration = chrono::Duration::minutes(5);

/// Returns the server receipt time for a callback and records observed skew.
///
/// Worker-reported timestamps (`startedAt`, `heartbeatAt`, `completedAt`) are
/// *observations*, not authority. Copying them into `OrchestrationEvent::timestamp`
/// let a skewed or hostile worker steer server-side scheduling and retention:
/// a completion stamped years in the future pushed `retry_not_before` past any
/// horizon so the attempt never retried, and one stamped years in the past made
/// the just-finished run look older than the retention window so the merged
/// retention sweep tombstoned fresh terminal evidence. Both are avoided by
/// timing events from the server's own clock at the moment the callback is
/// accepted.
///
/// The reported value is kept as span metadata so operators can still see and
/// diagnose worker clock drift.
fn server_receipt_time(handler: &str, reported: Option<DateTime<Utc>>) -> DateTime<Utc> {
    let server_now = Utc::now();
    if let Some(reported) = reported {
        let skew = reported.signed_duration_since(server_now);
        if skew.abs() > MAX_WORKER_CLOCK_SKEW {
            tracing::Span::current().record("worker_clock_skew_secs", skew.num_seconds());
            tracing::warn!(
                handler,
                reported = %reported,
                server_now = %server_now,
                skew_secs = skew.num_seconds(),
                "worker-reported timestamp is outside the tolerated skew band; \
                 using server receipt time for the event"
            );
            metrics::counter!(
                metrics_names::ORCH_CALLBACKS_TOTAL,
                metrics_labels::HANDLER => handler.to_string(),
                metrics_labels::STATUS => "worker_clock_skew".to_string(),
            )
            .increment(1);
        }
    }
    server_now
}

/// Context for callback handlers.
pub struct CallbackContext<W: OrchestrationLedgerWriter, V: TaskTokenValidator> {
    /// Ledger writer for emitting events.
    pub ledger: Arc<W>,
    /// Token validator for task callbacks.
    pub token_validator: Arc<V>,
    /// Tenant ID from request context.
    pub tenant_id: String,
    /// Workspace ID from request context.
    pub workspace_id: String,
    /// Owner-controlled publication verifier. Absence fails publication closed.
    pub publication_verifier: Option<Arc<dyn super::PublicationVerifier>>,
}

impl<W: OrchestrationLedgerWriter, V: TaskTokenValidator> CallbackContext<W, V> {
    /// Creates a new callback context.
    #[must_use]
    pub fn new(
        ledger: Arc<W>,
        token_validator: Arc<V>,
        tenant_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Self {
        Self {
            ledger,
            token_validator,
            tenant_id: tenant_id.into(),
            workspace_id: workspace_id.into(),
            publication_verifier: None,
        }
    }

    /// Adds owner-controlled publication verification for this callback scope.
    #[must_use]
    pub fn with_publication_verifier(
        mut self,
        verifier: Arc<dyn super::PublicationVerifier>,
    ) -> Self {
        self.publication_verifier = Some(verifier);
        self
    }
}

/// State of a task for callback validation.
#[derive(Debug, Clone)]
pub struct TaskState {
    /// Current task state.
    pub state: String,
    /// Current attempt number.
    pub attempt: u32,
    /// Current attempt ID.
    pub attempt_id: String,
    /// Run ID this task belongs to.
    pub run_id: String,
    /// Semantic task key for event emission.
    pub task_key: String,
    /// Asset key for this task (if any).
    pub asset_key: Option<String>,
    /// Partition key for this task (if any).
    pub partition_key: Option<String>,
    /// Code version for the run (if available).
    pub code_version: Option<String>,
    /// Whether cancellation has been requested.
    pub cancel_requested: bool,
    /// Whether downstream progress requires a verified readable output.
    pub requires_visible_output: bool,
}

impl TaskState {
    /// Returns true if the task is in a terminal state.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.state.as_str(),
            "SUCCEEDED" | "FAILED" | "SKIPPED" | "CANCELLED"
        )
    }
}

/// Gives a server-authored visibility fact an event ID strictly after every
/// fact in `after`: the completion or claim it follows and the latest facts
/// the projection had folded for its task and run.
///
/// A ledger rebuild folds events in event-ID order, while live compaction
/// folds them in acceptance order. Minting a verdict or a late claim after the
/// facts it causally follows makes the two orders agree for it, even when this
/// replica's clock lags the one that minted those facts. IDs that are not
/// ULIDs set no floor.
pub(in crate::orchestration) fn mint_after(event: &mut OrchestrationEvent, after: &[String]) {
    let Some(floor) = after
        .iter()
        .filter_map(|id| ulid::Ulid::from_string(id).ok())
        .max()
    else {
        return;
    };
    if ulid::Ulid::from_string(&event.event_id).is_ok_and(|minted| minted > floor) {
        return;
    }
    event.event_id = fresh_ulid_above(floor).to_string();
}

/// A ULID strictly above `floor` with fresh random bits, following ULID
/// monotonic semantics: the floor's millisecond with a random component drawn
/// uniformly above the floor's, or the next millisecond when none is left.
///
/// Callbacks that mint above the same floor draw independently, so they do
/// not mint the same ID, as a deterministic increment would.
fn fresh_ulid_above(floor: ulid::Ulid) -> ulid::Ulid {
    const RANDOM_MAX: u128 = (1 << 80) - 1;
    let entropy = ulid::Ulid::new().random();
    let headroom = RANDOM_MAX - floor.random();
    if headroom == 0 {
        return ulid::Ulid::from_parts(floor.timestamp_ms().saturating_add(1), entropy);
    }
    ulid::Ulid::from_parts(
        floor.timestamp_ms(),
        floor.random() + 1 + entropy % headroom,
    )
}

/// How many times a handler mints a fact again when the ledger reports its ID
/// as taken by another payload.
const MINT_ATTEMPTS: usize = 4;

/// Appends a visibility fact minted above `after`. When the create-only ledger
/// reports the ID as taken by a different payload, the fact is minted again
/// above the same facts and the taken ID, and the append is retried a bounded
/// number of times.
async fn write_minted<L: OrchestrationLedgerWriter>(
    ledger: &L,
    event: &mut OrchestrationEvent,
    after: &[String],
) -> Result<(), CallbackStorageError> {
    mint_after(event, after);
    let mut attempt = 1;
    loop {
        match ledger.write_callback_event(event).await {
            Err(CallbackStorageError::Other(error))
                if attempt < MINT_ATTEMPTS
                    && error.contains(crate::orchestration::ledger::EVENT_ID_TAKEN) =>
            {
                attempt += 1;
                let mut floor = after.to_vec();
                floor.push(event.event_id.clone());
                mint_after(event, &floor);
            }
            result => return result,
        }
    }
}

/// Trait for looking up task state.
///
/// This is implemented by the state store (Parquet-based or in-memory for tests).
pub trait TaskStateLookup: Send + Sync {
    /// Whether the selected manifest advertises the requested fold capability.
    fn supports_fold_capability(&self, _capability: &str) -> bool {
        false
    }

    /// Looks up the current state of a task.
    ///
    /// Returns `None` if the task doesn't exist.
    fn get_task_state(
        &self,
        task_id: &str,
    ) -> impl Future<Output = Result<Option<TaskState>, String>> + Send;

    /// Checks the selected fold's receipt for this callback. After writing,
    /// `reload` requires the result of a fresh authoritative read. Storage-backed
    /// implementations must override this method. The default supports
    /// append-only embedded callers without a selected projection.
    fn callback_receipt(
        &self,
        _task_id: &str,
        _event: &OrchestrationEvent,
        _reload: bool,
    ) -> impl Future<Output = Result<CallbackReceipt, CallbackStorageError>> + Send {
        async { Ok(CallbackReceipt::Untracked) }
    }

    /// Looks up a publication claim already bound to the current attempt.
    ///
    /// Legacy stores may return `None`; a later publication may then establish
    /// the first immutable identity for an already successful attempt.
    fn get_task_publication(
        &self,
        _task_id: &str,
    ) -> impl Future<Output = Result<Option<PublicationDescriptor>, String>> + Send {
        async { Ok(None) }
    }

    /// Reads the claim bound to the task's current attempt from current
    /// authoritative state, after the caller's own binding fact is durable.
    ///
    /// Two callbacks for one attempt can each see no binding and each record
    /// a different claim. The fold binds the first and ignores the rest, so a
    /// handler confirms the binding here before it verifies or acknowledges
    /// its claim. A lookup backed by a snapshot must reload. The default,
    /// [`BoundPublication::Untracked`], is for stores that do not track
    /// bindings at all.
    fn current_task_publication(
        &self,
        _task_id: &str,
    ) -> impl Future<Output = Result<BoundPublication, CallbackStorageError>> + Send {
        async { Ok(BoundPublication::Untracked) }
    }

    /// Reads the task from current authoritative state, after everything this
    /// request published. A lookup backed by a snapshot must reload.
    ///
    /// The completion answer reports this state. `None`, the default, means that
    /// the store has no such task or no selected projection to read.
    fn selected_task(
        &self,
        _task_id: &str,
    ) -> impl Future<Output = Result<Option<SelectedTask>, CallbackStorageError>> + Send {
        async { Ok(None) }
    }

    /// The latest event ID the projection has folded for the task's row and
    /// its run's row.
    ///
    /// A visibility fact the server records for the task is minted strictly
    /// after it, so a ledger rebuild, which folds in event-ID order, folds the
    /// fact after everything the server had observed when it recorded it. The
    /// default, `None`, sets no floor beyond the facts a handler writes itself.
    fn causal_floor(
        &self,
        _task_id: &str,
    ) -> impl Future<Output = Result<Option<String>, String>> + Send {
        async { Ok(None) }
    }
}

/// What the selected orchestration projection can prove about a callback.
pub enum CallbackReceipt {
    /// Compatibility for embedded stores without a compactor.
    Untracked,
    /// The fold accepted this report.
    Applied,
    /// The fold accepted this report, and the lookup saw that the attempt's output
    /// already has a verdict: it is visible or failed.
    AppliedWithVerdict,
    /// Computation succeeded and this claim still needs publication reconciliation.
    PublicationOnly,
    /// The successful attempt already bound a different immutable publication claim.
    ConflictingPublication,
    /// No matching receipt. The selected task state explains a lost lease.
    Unapplied {
        /// Current task in the same selected projection as the receipt lookup.
        state: Option<Box<TaskState>>,
        /// The selected attempt was closed by an applied expiry.
        expired: bool,
    },
}

impl CallbackReceipt {
    /// Whether the fold accepted the report and, if so, whether the lookup saw a
    /// verdict on the attempt's output. Every path that accepts a report asks here.
    const fn accepted(&self) -> Option<VerdictSeen> {
        match self {
            Self::Untracked | Self::Applied => Some(VerdictSeen(false)),
            Self::AppliedWithVerdict => Some(VerdictSeen(true)),
            Self::PublicationOnly | Self::ConflictingPublication | Self::Unapplied { .. } => None,
        }
    }
}

/// Whether the receipt of an accepted report showed a verdict on its output.
#[derive(Debug, Clone, Copy)]
struct VerdictSeen(bool);

/// The publication binding that current authoritative state reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundPublication {
    /// The store does not track publication bindings.
    Untracked,
    /// No claim is bound to the current attempt.
    Unbound,
    /// The immutable claim bound to the current attempt.
    Bound(Box<PublicationDescriptor>),
}

/// The task as current authoritative state reports it.
#[derive(Debug, Clone)]
pub struct SelectedTask {
    /// Current task state.
    pub state: TaskState,
    /// Visibility of the current attempt's output, if it has one.
    pub output_visibility: Option<OutputVisibilityState>,
}

impl SelectedTask {
    /// Whether the task is still at this attempt and shows how it ended,
    /// including the verdict on its output if there was one.
    fn shows_end_of(&self, (attempt, attempt_id): (u32, &str), judged: bool) -> bool {
        let ended = self.state.is_terminal() || self.state.state == "RETRY_WAIT";
        let awaits_verdict = matches!(
            self.output_visibility,
            None | Some(OutputVisibilityState::Pending)
        );
        (self.state.attempt, self.state.attempt_id.as_str()) == (attempt, attempt_id)
            && ended
            && !(judged && awaits_verdict)
    }
}

/// Trait for validating task tokens.
pub trait TaskTokenValidator: Send + Sync {
    /// Validates the task token for the given task ID.
    fn validate_task_token(
        &self,
        task_id: &str,
        run_id: &str,
        attempt: u32,
        attempt_id: &str,
        token: &str,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

fn record_callback_metrics<T>(handler: &str, result: &CallbackResult<T>) {
    let status = result.status_code().to_string();
    metrics::counter!(
        metrics_names::ORCH_CALLBACKS_TOTAL,
        metrics_labels::HANDLER => handler.to_string(),
        metrics_labels::RESULT => status.clone(),
    )
    .increment(1);

    if !matches!(result, CallbackResult::Ok(_)) {
        metrics::counter!(
            metrics_names::ORCH_CALLBACK_ERRORS_TOTAL,
            metrics_labels::HANDLER => handler.to_string(),
            metrics_labels::RESULT => status,
        )
        .increment(1);
    }
}

pub(super) fn finish_callback<T>(handler: &str, result: CallbackResult<T>) -> CallbackResult<T> {
    record_callback_metrics(handler, &result);
    result
}

fn lookup_failure<T>(task_id: &str, error: String) -> CallbackResult<T> {
    if error.starts_with("task_id_ambiguous:") {
        CallbackResult::BadRequest(CallbackError::task_id_ambiguous(task_id))
    } else {
        CallbackResult::InternalError(error)
    }
}

pub(super) fn lookup_error<T>(handler: &str, task_id: &str, error: String) -> CallbackResult<T> {
    finish_callback(handler, lookup_failure(task_id, error))
}

fn callback_write_failure<T>(error: CallbackStorageError) -> CallbackResult<T> {
    CallbackResult::from_storage_error(error, |message| {
        CallbackResult::InternalError(format!("Failed to write event: {message}"))
    })
}

pub(super) async fn validate_task_token_for_attempt<T, V>(
    handler: &str,
    validator: &V,
    path_task_id: &str,
    state: &TaskState,
    (attempt, attempt_id): (u32, &str),
    task_token: &str,
) -> Option<CallbackResult<T>>
where
    V: TaskTokenValidator,
{
    validate_callback_token(
        validator,
        path_task_id,
        state,
        (attempt, attempt_id),
        task_token,
    )
    .await
    .err()
    .map(|reason| {
        finish_callback(
            handler,
            CallbackResult::Unauthorized(CallbackError::invalid_token(&reason)),
        )
    })
}

async fn validate_callback_token<V: TaskTokenValidator>(
    validator: &V,
    path_task_id: &str,
    state: &TaskState,
    (attempt, attempt_id): (u32, &str),
    task_token: &str,
) -> Result<(), String> {
    let canonical_task_id = callback_task_id(&state.run_id, &state.task_key);
    let result = validator
        .validate_task_token(
            &canonical_task_id,
            &state.run_id,
            attempt,
            attempt_id,
            task_token,
        )
        .await;
    match result {
        Err(reason) if reason == "task_id_mismatch" && path_task_id != canonical_task_id => {
            validator
                .validate_task_token(path_task_id, &state.run_id, attempt, attempt_id, task_token)
                .await
        }
        result => result,
    }
}

fn lease_rejection<T>(
    handler: &str,
    state: Option<&TaskState>,
    (attempt, attempt_id): (u32, &str),
    expired: bool,
) -> Option<CallbackResult<T>> {
    use LeaseLostReason::{AttemptSuperseded, LeaseExpired, NotRunning};

    let mut gone = false;
    let state = state.filter(|current| attempt <= current.attempt);
    let (mut error, reason) = match state {
        None => {
            gone = true;
            let mut error = CallbackError::task_expired();
            error.error = "attempt_not_found".into();
            error.message = "No such attempt for this task".into();
            (error, Some(NotRunning))
        }
        Some(state) if attempt != state.attempt => (
            CallbackError::attempt_mismatch(state.attempt, attempt),
            Some(AttemptSuperseded),
        ),
        Some(state) if attempt_id != state.attempt_id => (
            CallbackError::attempt_id_mismatch(&state.attempt_id, attempt_id),
            Some(AttemptSuperseded),
        ),
        Some(state) if expired || state.is_terminal() || state.state == "RETRY_WAIT" => {
            gone = handler == "heartbeat";
            let mut error = if gone {
                CallbackError::task_expired()
            } else if state.is_terminal() {
                CallbackError::task_already_terminal(&state.state)
            } else {
                CallbackError::attempt_already_completed(&state.state, attempt)
            };
            error.state = Some(state.state.clone());
            if expired {
                if !gone {
                    error.error = "lease_expired".into();
                }
                error.message = "The lease for this attempt expired".into();
            }
            (
                error,
                if expired {
                    Some(LeaseExpired)
                } else if gone {
                    Some(NotRunning)
                } else {
                    None
                },
            )
        }
        Some(state) if handler == "task_started" && state.cancel_requested => (
            CallbackError::task_already_terminal("CANCELLED"),
            Some(NotRunning),
        ),
        Some(state) if !matches!(state.state.as_str(), "RUNNING" | "DISPATCHED" | "QUEUED") => {
            gone = handler == "heartbeat";
            (
                CallbackError::attempt_not_active(&state.state),
                Some(NotRunning),
            )
        }
        Some(_) => return None,
    };
    error.reason = reason;
    Some(if gone {
        CallbackResult::Gone(error)
    } else {
        CallbackResult::Conflict(error)
    })
}

async fn inactive_lifecycle_callback<T, L: TaskStateLookup>(
    handler: &str,
    lookup: &L,
    task_id: &str,
    state: &TaskState,
    identity: (u32, &str),
    event: &OrchestrationEvent,
) -> Option<CallbackResult<T>> {
    let refusal = lease_rejection(handler, Some(state), identity, false)?;
    let refusal = match lookup.callback_receipt(task_id, event, false).await {
        Ok(CallbackReceipt::Unapplied { state, expired }) => {
            lease_rejection(handler, state.as_deref(), identity, expired).unwrap_or(refusal)
        }
        Ok(_) => refusal,
        Err(error) => CallbackResult::from_storage_error(error, CallbackResult::InternalError),
    };
    Some(finish_callback(handler, refusal))
}

/// Append only after fencing the request's snapshot, then check what the fold
/// selected. Expiry can acquire the compaction lock between the two steps.
///
/// Breaks with the refusal, or continues with what the receipt showed.
async fn write_callback<T, W: OrchestrationLedgerWriter, L: TaskStateLookup>(
    handler: &str,
    writer: &W,
    lookup: &L,
    task_id: &str,
    identity: (u32, &str),
    event: &OrchestrationEvent,
) -> ControlFlow<CallbackResult<T>, VerdictSeen> {
    if let Err(error) = writer.write_callback_event(event).await {
        return ControlFlow::Break(finish_callback(handler, callback_write_failure(error)));
    }
    let receipt = lookup.callback_receipt(task_id, event, true).await;
    if let Some(seen) = receipt.as_ref().ok().and_then(CallbackReceipt::accepted) {
        return ControlFlow::Continue(seen);
    }
    let failure = match receipt {
        Ok(CallbackReceipt::Unapplied { state, expired }) => {
            lease_rejection(handler, state.as_deref(), identity, expired).unwrap_or_else(|| {
                CallbackResult::InternalError("callback acceptance is unconfirmed".into())
            })
        }
        Ok(CallbackReceipt::ConflictingPublication) => {
            return ControlFlow::Break(bound_claim_conflict());
        }
        Ok(_) => CallbackResult::InternalError("callback acceptance is unconfirmed".into()),
        Err(error) => CallbackResult::from_storage_error(error, CallbackResult::InternalError),
    };
    ControlFlow::Break(finish_callback(handler, failure))
}

fn bound_claim_conflict<T>() -> CallbackResult<T> {
    finish_callback(
        "task_completed",
        CallbackResult::Conflict(CallbackError::invalid_argument(
            "output.publication",
            "does not match the publication already bound to this attempt",
        )),
    )
}

/// Confirms, after this handler's binding fact is durable, that `claim` is the
/// claim bound to the attempt. Returns the response to send instead of
/// verifying when it is not: a conflict when another claim won the binding,
/// or a retryable error when no binding is visible yet.
async fn confirm_bound_claim<L: TaskStateLookup>(
    lookup: &L,
    task_id: &str,
    claim: &PublicationDescriptor,
) -> Option<CallbackResult<TaskCompletedResponse>> {
    match lookup.current_task_publication(task_id).await {
        Ok(BoundPublication::Bound(bound)) if bound.same_immutable_claim(claim) => None,
        Ok(BoundPublication::Untracked) => None,
        Ok(BoundPublication::Bound(_)) => Some(bound_claim_conflict()),
        Ok(BoundPublication::Unbound) => Some(finish_callback(
            "task_completed",
            CallbackResult::InternalError(
                "the publication binding is not visible yet; replay this completion".to_string(),
            ),
        )),
        Err(error) => Some(finish_callback(
            "task_completed",
            CallbackResult::from_storage_error(error, |message| lookup_failure(task_id, message)),
        )),
    }
}

fn verification_unavailable(error: &str) -> CallbackResult<TaskCompletedResponse> {
    finish_callback(
        "task_completed",
        CallbackResult::InternalError(format!(
            "publication verification unavailable: {error}; replay this completion to verify \
             the same publication"
        )),
    )
}

/// Handles the `/v1/tasks/{task_id}/started` callback.
///
/// Validates the attempt number and emits a `TaskStarted` event.
#[tracing::instrument(
    skip(ctx, request, lookup, task_token),
    fields(
        tenant_id = %ctx.tenant_id,
        workspace_id = %ctx.workspace_id,
        task_id = %task_id,
        run_id = tracing::field::Empty,
        attempt = tracing::field::Empty,
        attempt_id = tracing::field::Empty,
        worker_id = tracing::field::Empty,
        traceparent = tracing::field::Empty,
    )
)]
#[allow(clippy::too_many_lines)]
pub async fn handle_task_started<W, V, L>(
    ctx: &CallbackContext<W, V>,
    task_id: &str,
    task_token: &str,
    request: TaskStartedRequest,
    lookup: &L,
) -> CallbackResult<TaskStartedResponse>
where
    W: OrchestrationLedgerWriter,
    V: TaskTokenValidator,
    L: TaskStateLookup,
{
    let _guard = crate::metrics::TimingGuard::new(|duration| {
        metrics::histogram!(
            metrics_names::ORCH_CALLBACK_DURATION_SECONDS,
            metrics_labels::HANDLER => "task_started".to_string(),
        )
        .record(duration.as_secs_f64());
    });

    let TaskStartedRequest {
        attempt,
        attempt_id,
        worker_id,
        traceparent,
        started_at,
    } = request;

    if attempt == 0 {
        return finish_callback(
            "task_started",
            CallbackResult::BadRequest(CallbackError::invalid_argument("attempt", "must be >= 1")),
        );
    }

    // Look up current task state
    let state = match lookup.get_task_state(task_id).await {
        Ok(Some(s)) => s,
        Ok(None) => {
            return finish_callback(
                "task_started",
                CallbackResult::NotFound(CallbackError::task_not_found(task_id)),
            );
        }
        Err(e) => {
            return lookup_error("task_started", task_id, e);
        }
    };

    tracing::Span::current().record("run_id", tracing::field::display(&state.run_id));
    tracing::Span::current().record("attempt", tracing::field::display(attempt));
    tracing::Span::current().record("attempt_id", tracing::field::display(&attempt_id));
    tracing::Span::current().record("worker_id", tracing::field::display(&worker_id));
    if let Some(traceparent) = &traceparent {
        tracing::Span::current().record("traceparent", tracing::field::display(traceparent));
    }

    if let Some(result) = validate_task_token_for_attempt(
        "task_started",
        ctx.token_validator.as_ref(),
        task_id,
        &state,
        (attempt, &attempt_id),
        task_token,
    )
    .await
    {
        return result;
    }

    // Emit TaskStarted event
    let mut event = OrchestrationEvent::new(
        &ctx.tenant_id,
        &ctx.workspace_id,
        OrchestrationEventData::TaskStarted {
            run_id: state.run_id.clone(),
            task_key: state.task_key.clone(),
            attempt,
            attempt_id: attempt_id.clone(),
            worker_id,
        },
    );
    // The worker's `startedAt` is observation metadata only; the event is timed
    // from the server's receipt of the callback (see `server_receipt_time`).
    event.timestamp = server_receipt_time("task_started", started_at);

    if let Some(result) = inactive_lifecycle_callback(
        "task_started",
        lookup,
        task_id,
        &state,
        (attempt, &attempt_id),
        &event,
    )
    .await
    {
        return result;
    }
    if let ControlFlow::Break(result) = write_callback(
        "task_started",
        ctx.ledger.as_ref(),
        lookup,
        task_id,
        (attempt, &attempt_id),
        &event,
    )
    .await
    {
        return result;
    }

    finish_callback(
        "task_started",
        CallbackResult::Ok(TaskStartedResponse {
            acknowledged: true,
            server_time: Utc::now(),
        }),
    )
}

/// Handles the `/v1/tasks/{task_id}/heartbeat` callback.
///
/// Updates the last heartbeat time and checks for cancellation signals.
#[tracing::instrument(
    skip(ctx, request, lookup, task_token),
    fields(
        tenant_id = %ctx.tenant_id,
        workspace_id = %ctx.workspace_id,
        task_id = %task_id,
        run_id = tracing::field::Empty,
        attempt = tracing::field::Empty,
        attempt_id = tracing::field::Empty,
        worker_id = tracing::field::Empty,
        traceparent = tracing::field::Empty,
    )
)]
#[allow(clippy::too_many_lines)]
pub async fn handle_heartbeat<W, V, L>(
    ctx: &CallbackContext<W, V>,
    task_id: &str,
    task_token: &str,
    request: HeartbeatRequest,
    lookup: &L,
) -> CallbackResult<HeartbeatResponse>
where
    W: OrchestrationLedgerWriter,
    V: TaskTokenValidator,
    L: TaskStateLookup,
{
    let _guard = crate::metrics::TimingGuard::new(|duration| {
        metrics::histogram!(
            metrics_names::ORCH_CALLBACK_DURATION_SECONDS,
            metrics_labels::HANDLER => "heartbeat".to_string(),
        )
        .record(duration.as_secs_f64());
    });

    let HeartbeatRequest {
        attempt,
        attempt_id,
        worker_id,
        traceparent,
        heartbeat_at,
        progress_pct,
        message,
    } = request;

    // A heartbeat is proof that the server heard from the worker *now*. Taking
    // the recorded liveness time from the worker let a skewed clock either push
    // `last_heartbeat_at` far into the future (making a dead worker's task
    // permanently un-reapable) or far into the past (making a live worker's
    // task look stale). Both are avoided by recording server receipt time.
    let event_timestamp = server_receipt_time("heartbeat", heartbeat_at);
    let heartbeat_at = Some(event_timestamp);

    if attempt == 0 {
        return finish_callback(
            "heartbeat",
            CallbackResult::BadRequest(CallbackError::invalid_argument("attempt", "must be >= 1")),
        );
    }

    if let Some(progress_pct) = progress_pct
        && progress_pct > 100
    {
        return finish_callback(
            "heartbeat",
            CallbackResult::BadRequest(CallbackError::invalid_argument(
                "progressPct",
                "must be between 0 and 100",
            )),
        );
    }

    // Look up current task state
    let state = match lookup.get_task_state(task_id).await {
        Ok(Some(s)) => s,
        Ok(None) => {
            return finish_callback(
                "heartbeat",
                CallbackResult::NotFound(CallbackError::task_not_found(task_id)),
            );
        }
        Err(e) => {
            return lookup_error("heartbeat", task_id, e);
        }
    };

    tracing::Span::current().record("run_id", tracing::field::display(&state.run_id));
    tracing::Span::current().record("attempt", tracing::field::display(attempt));
    tracing::Span::current().record("attempt_id", tracing::field::display(&attempt_id));
    tracing::Span::current().record("worker_id", tracing::field::display(&worker_id));
    if let Some(traceparent) = &traceparent {
        tracing::Span::current().record("traceparent", tracing::field::display(traceparent));
    }

    let validator = ctx.token_validator.as_ref();
    if let Err(reason) = validate_callback_token(
        validator,
        task_id,
        &state,
        (attempt, &attempt_id),
        task_token,
    )
    .await
    {
        // A current token can receive the legacy body conflict. Its expected
        // identity was already supplied by the caller in the signed token.
        if matches!(reason.as_str(), "attempt_mismatch" | "attempt_id_mismatch")
            && validate_callback_token(
                validator,
                task_id,
                &state,
                (state.attempt, &state.attempt_id),
                task_token,
            )
            .await
            .is_ok()
        {
            let conflict = if attempt == state.attempt {
                CallbackError::attempt_id_mismatch(&state.attempt_id, &attempt_id)
            } else {
                CallbackError::attempt_mismatch(state.attempt, attempt)
            };
            return finish_callback("heartbeat", CallbackResult::Conflict(conflict));
        }
        return finish_callback(
            "heartbeat",
            CallbackResult::Unauthorized(CallbackError::invalid_token(&reason)),
        );
    }

    // Emit TaskHeartbeat event
    let mut event = OrchestrationEvent::new(
        &ctx.tenant_id,
        &ctx.workspace_id,
        OrchestrationEventData::TaskHeartbeat {
            run_id: state.run_id.clone(),
            task_key: state.task_key.clone(),
            attempt,
            attempt_id: attempt_id.clone(),
            worker_id,
            heartbeat_at,
            progress_pct,
            message,
        },
    );
    event.timestamp = event_timestamp;
    if lookup.supports_fold_capability(crate::orchestration::compactor::LEASE_EXPIRY_V1) {
        event.server_heartbeat_version = Some(2);
    }

    if let Some(result) = inactive_lifecycle_callback(
        "heartbeat",
        lookup,
        task_id,
        &state,
        (attempt, &attempt_id),
        &event,
    )
    .await
    {
        return result;
    }
    if let ControlFlow::Break(result) = write_callback(
        "heartbeat",
        ctx.ledger.as_ref(),
        lookup,
        task_id,
        (attempt, &attempt_id),
        &event,
    )
    .await
    {
        return result;
    }

    // Check if cancellation was requested
    let (should_cancel, cancel_reason) = if state.cancel_requested {
        (true, Some("user_requested".to_string()))
    } else {
        (false, None)
    };

    finish_callback(
        "heartbeat",
        CallbackResult::Ok(HeartbeatResponse {
            acknowledged: true,
            should_cancel,
            cancel_reason,
            server_time: Utc::now(),
        }),
    )
}

async fn reconcile_publication<
    W: OrchestrationLedgerWriter,
    V: TaskTokenValidator,
    L: TaskStateLookup,
>(
    ctx: &CallbackContext<W, V>,
    lookup: &L,
    task_id: &str,
    state: &TaskState,
    publication: &mut PublicationDescriptor,
) -> CallbackResult<TaskCompletedResponse> {
    let already_bound = match lookup.get_task_publication(task_id).await {
        Ok(Some(existing)) if !existing.same_immutable_claim(publication) => {
            return bound_claim_conflict();
        }
        Ok(existing) => existing.is_some(),
        Err(error) => return lookup_error("task_completed", task_id, error),
    };
    // A late publication binds its immutable claim, pending, before
    // any owner I/O. If the owner is unavailable the claim stays
    // bound, so a replay must present the same claim (a changed one
    // conflicts) and the upload route sees it as bound.
    let floor = match lookup.causal_floor(task_id).await {
        Ok(floor) => floor,
        Err(error) => return lookup_error("task_completed", task_id, error),
    };
    let mut after = floor.into_iter().collect::<Vec<_>>();
    if !already_bound {
        publication.owner_evidence = None;
        let mut pending = OrchestrationEvent::new(
            &ctx.tenant_id,
            &ctx.workspace_id,
            OrchestrationEventData::TaskOutputVisibilityChanged {
                run_id: state.run_id.clone(),
                task_key: state.task_key.clone(),
                attempt: state.attempt,
                attempt_id: state.attempt_id.clone(),
                visibility_state: OutputVisibilityState::Pending,
                published_at: None,
                publish_error: None,
                publication: Some(publication.clone()),
            },
        );
        if let Err(error) = write_minted(ctx.ledger.as_ref(), &mut pending, &after).await {
            return finish_callback("task_completed", callback_write_failure(error));
        }
        after.push(pending.event_id.clone());
        // A concurrent late publication may have bound another claim
        // first; only the bound claim is verified or acknowledged.
        if let Some(rejection) = confirm_bound_claim(lookup, task_id, publication).await {
            return rejection;
        }
    }
    let verdict = match super::publication_verdict(
        ctx.publication_verifier.as_deref(),
        &state.run_id,
        &state.task_key,
        state.attempt,
        &state.attempt_id,
        publication.clone(),
    )
    .await
    {
        Ok(verdict) => verdict,
        Err(error) => return verification_unavailable(&error),
    };
    let mut event = OrchestrationEvent::new(&ctx.tenant_id, &ctx.workspace_id, verdict);
    if let Err(error) = write_minted(ctx.ledger.as_ref(), &mut event, &after).await {
        return finish_callback("task_completed", callback_write_failure(error));
    }
    let identity = (state.attempt, state.attempt_id.as_str());
    completed_response(lookup, task_id, identity, WorkerOutcome::Succeeded, true).await
}

/// How long an accepted completion waits for its task to be read back.
///
/// The answer is complete without the task, so a slow store must not use up the
/// time that the worker allows for the whole callback (30 seconds by default).
const SELECTED_TASK_TIMEOUT: Duration = Duration::from_secs(5);

/// Answers an accepted completion.
///
/// `finalState` acknowledges the outcome that the worker reported, as the
/// published contract says. `taskState` is an observation of the task, read after
/// everything this request published. Another request can have changed it since.
///
/// The completion is already accepted, so a failed or slow read does not change
/// the status; the answer then has no `taskState`. `judged` tells that this
/// request published or saw a verdict on the output, so a selected state without
/// one is behind.
async fn completed_response<L: TaskStateLookup>(
    lookup: &L,
    task_id: &str,
    identity: (u32, &str),
    outcome: WorkerOutcome,
    judged: bool,
) -> CallbackResult<TaskCompletedResponse> {
    let read = tokio::time::timeout(SELECTED_TASK_TIMEOUT, lookup.selected_task(task_id)).await;
    let selected = match read {
        Ok(Ok(selected)) => selected,
        Ok(Err(error)) => {
            tracing::warn!(%error, "completion accepted, but the task could not be read back");
            None
        }
        Err(_) => {
            tracing::warn!("completion accepted, but reading the task back took too long");
            None
        }
    };
    let recorded = selected.filter(|selected| selected.shows_end_of(identity, judged));
    let final_state = match outcome {
        WorkerOutcome::Succeeded => "SUCCEEDED",
        WorkerOutcome::Failed => "FAILED",
        WorkerOutcome::Cancelled => "CANCELLED",
    };
    finish_callback(
        "task_completed",
        CallbackResult::Ok(TaskCompletedResponse {
            acknowledged: true,
            final_state: final_state.to_owned(),
            output_visibility_state: recorded
                .as_ref()
                .and_then(|selected| selected.output_visibility)
                .map(|visibility| match visibility {
                    OutputVisibilityState::Pending => TaskOutputVisibilityState::Pending,
                    OutputVisibilityState::Visible => TaskOutputVisibilityState::Visible,
                    OutputVisibilityState::Failed => TaskOutputVisibilityState::Failed,
                }),
            task_state: recorded.map(|selected| selected.state.state),
            server_time: Utc::now(),
        }),
    )
}

/// Handles the `/v1/tasks/{task_id}/completed` callback.
///
/// Records the task result and transitions the task to a terminal state.
#[tracing::instrument(
    skip(ctx, request, lookup, task_token),
    fields(
        tenant_id = %ctx.tenant_id,
        workspace_id = %ctx.workspace_id,
        task_id = %task_id,
        run_id = tracing::field::Empty,
        attempt = tracing::field::Empty,
        attempt_id = tracing::field::Empty,
        worker_id = tracing::field::Empty,
        traceparent = tracing::field::Empty,
    )
)]
#[allow(clippy::too_many_lines)]
pub async fn handle_task_completed<W, V, L>(
    ctx: &CallbackContext<W, V>,
    task_id: &str,
    task_token: &str,
    request: TaskCompletedRequest,
    lookup: &L,
) -> CallbackResult<TaskCompletedResponse>
where
    W: OrchestrationLedgerWriter,
    V: TaskTokenValidator,
    L: TaskStateLookup,
{
    let _guard = crate::metrics::TimingGuard::new(|duration| {
        metrics::histogram!(
            metrics_names::ORCH_CALLBACK_DURATION_SECONDS,
            metrics_labels::HANDLER => "task_completed".to_string(),
        )
        .record(duration.as_secs_f64());
    });

    let TaskCompletedRequest {
        attempt,
        attempt_id,
        worker_id,
        traceparent,
        outcome: worker_outcome,
        completed_at,
        output: mut request_output,
        error: request_error,
        metrics: request_metrics,
        cancelled_during_phase,
        partial_progress,
    } = request;

    if attempt == 0 {
        return finish_callback(
            "task_completed",
            CallbackResult::BadRequest(CallbackError::invalid_argument("attempt", "must be >= 1")),
        );
    }

    // Look up current task state
    let state = match lookup.get_task_state(task_id).await {
        Ok(Some(s)) => s,
        Ok(None) => {
            return finish_callback(
                "task_completed",
                CallbackResult::NotFound(CallbackError::task_not_found(task_id)),
            );
        }
        Err(e) => {
            return lookup_error("task_completed", task_id, e);
        }
    };

    tracing::Span::current().record("run_id", tracing::field::display(&state.run_id));
    tracing::Span::current().record("attempt", tracing::field::display(attempt));
    tracing::Span::current().record("attempt_id", tracing::field::display(&attempt_id));
    tracing::Span::current().record("worker_id", tracing::field::display(&worker_id));
    if let Some(traceparent) = &traceparent {
        tracing::Span::current().record("traceparent", tracing::field::display(traceparent));
    }

    if let Some(result) = validate_task_token_for_attempt(
        "task_completed",
        ctx.token_validator.as_ref(),
        task_id,
        &state,
        (attempt, &attempt_id),
        task_token,
    )
    .await
    {
        return result;
    }

    // Only a descriptor path whose object_store-resolved form falls in the
    // reserved task output keys is constrained: it must be written canonically
    // and be exactly this attempt's own key, so an object left by an attempt
    // that can no longer publish (issue #532 collects those orphans) is never
    // bound to a different attempt, even through an alias spelling. Every
    // other path keeps the existing behaviour. This runs before verification.
    if attempt == state.attempt
        && attempt_id == state.attempt_id
        && worker_outcome == WorkerOutcome::Succeeded
        && let Some(refusal) = request_output
            .as_ref()
            .and_then(|output| output.publication.as_ref())
            .and_then(|publication| {
                super::output_upload::publication_path_refusal(publication, &state)
            })
    {
        return finish_callback("task_completed", refusal);
    }

    // Map worker outcome to task outcome
    let outcome = match worker_outcome {
        WorkerOutcome::Succeeded => TaskOutcome::Succeeded,
        WorkerOutcome::Failed => TaskOutcome::Failed,
        WorkerOutcome::Cancelled => TaskOutcome::Cancelled,
    };

    // Extract materialization ID and error message
    let materialization_id = request_output
        .as_ref()
        .and_then(|o| o.materialization_id.clone());
    let error_message = request_error.as_ref().map(|e| e.message.clone());
    if let Some(output) = request_output.as_mut() {
        // Worker visibility and owner evidence are claims, never authority.
        output.output_visibility_state = None;
        output.published_at = None;
        output.publish_error = None;
        if let Some(publication) = output.publication.as_mut() {
            publication.owner_evidence = None;
            if worker_outcome == WorkerOutcome::Succeeded {
                output.output_visibility_state = Some(TaskOutputVisibilityState::Pending);
            }
        }
    }
    let publication = request_output
        .as_ref()
        .and_then(|output| output.publication.clone());
    let output = request_output;
    let error_payload = request_error.as_ref().map(|value| {
        let mut normalized = value.clone();
        if normalized.retryable.is_none() {
            normalized.retryable = Some(normalized.effective_retryable());
        }
        normalized
    });
    let error = error_payload;
    let metrics = request_metrics;
    let partial_progress_json = match &partial_progress {
        Some(value) => match serde_json::to_string(value) {
            Ok(payload) => Some(payload),
            Err(e) => {
                return finish_callback(
                    "task_completed",
                    CallbackResult::InternalError(format!(
                        "Failed to serialize partial progress JSON: {e}"
                    )),
                );
            }
        },
        None => None,
    };

    // Persist computation success and the immutable, unverified publication
    // identity before any potentially slow owner I/O. A lost response or
    // process interruption can then retry publication without rerunning work.
    // `completedAt` is worker-reported observation metadata. Timing the
    // completion event from it let a skewed worker both defer its own retry
    // past any horizon and, on the final attempt, make its just-terminal run
    // look older than the retention window so retention erased it.
    let finished_at = server_receipt_time("task_completed", completed_at);
    let output_visibility = (outcome == TaskOutcome::Succeeded
        && (publication.is_some() || state.requires_visible_output))
        .then(|| OutputVisibilityUpdate {
            visibility_state: OutputVisibilityState::Pending,
            published_at: None,
            publish_error: None,
            publication: publication.clone(),
        });

    let mut event = OrchestrationEvent::new(
        &ctx.tenant_id,
        &ctx.workspace_id,
        OrchestrationEventData::TaskCompletionRecorded {
            run_id: state.run_id.clone(),
            task_key: state.task_key.clone(),
            attempt,
            attempt_id: attempt_id.clone(),
            worker_id,
            outcome,
            materialization_id,
            error_message,
            output,
            error,
            metrics,
            cancelled_during_phase,
            partial_progress_json,
            asset_key: state.asset_key.clone(),
            partition_key: state.partition_key.clone(),
            code_version: state.code_version.clone(),
            output_visibility,
        },
    );
    event.timestamp = finished_at;

    let identity = (attempt, attempt_id.as_str());
    if let Some(rejection) = lease_rejection("task_completed", Some(&state), identity, false) {
        let receipt = match lookup.callback_receipt(task_id, &event, false).await {
            Ok(receipt) => receipt,
            Err(error) => {
                return finish_callback(
                    "task_completed",
                    CallbackResult::from_storage_error(error, |message| {
                        lookup_failure(task_id, message)
                    }),
                );
            }
        };
        match receipt {
            CallbackReceipt::Applied | CallbackReceipt::AppliedWithVerdict => {
                let judged = receipt.accepted().is_some_and(|seen| seen.0);
                return completed_response(lookup, task_id, identity, worker_outcome, judged).await;
            }
            CallbackReceipt::ConflictingPublication => return bound_claim_conflict(),
            CallbackReceipt::Untracked | CallbackReceipt::PublicationOnly
                if state.state == "SUCCEEDED"
                    && identity == (state.attempt, state.attempt_id.as_str())
                    && worker_outcome == WorkerOutcome::Succeeded =>
            {
                if let Some(mut claim) = publication {
                    return reconcile_publication(ctx, lookup, task_id, &state, &mut claim).await;
                }
            }
            CallbackReceipt::Unapplied { state, expired } => {
                return finish_callback(
                    "task_completed",
                    lease_rejection("task_completed", state.as_deref(), identity, expired)
                        .unwrap_or(rejection),
                );
            }
            _ => {}
        }
        return finish_callback("task_completed", rejection);
    }
    let seen = match write_callback(
        "task_completed",
        ctx.ledger.as_ref(),
        lookup,
        task_id,
        identity,
        &event,
    )
    .await
    {
        ControlFlow::Continue(seen) => seen,
        ControlFlow::Break(result) => return result,
    };

    // Another callback can have obtained a verdict for this attempt already.
    let judged = seen.0 || (outcome == TaskOutcome::Succeeded && publication.is_some());
    if outcome == TaskOutcome::Succeeded
        && let Some(publication) = publication
    {
        // A concurrent completion of this attempt may have bound another
        // claim first; only the bound claim is verified or acknowledged.
        if let Some(rejection) = confirm_bound_claim(lookup, task_id, &publication).await {
            return rejection;
        }
        let verdict = match super::publication_verdict(
            ctx.publication_verifier.as_deref(),
            &state.run_id,
            &state.task_key,
            attempt,
            &state.attempt_id,
            publication,
        )
        .await
        {
            Ok(verdict) => verdict,
            Err(error) => return verification_unavailable(&error),
        };
        let floor = match lookup.causal_floor(task_id).await {
            Ok(floor) => floor,
            Err(error) => return lookup_error("task_completed", task_id, error),
        };
        let mut visibility_event =
            OrchestrationEvent::new(&ctx.tenant_id, &ctx.workspace_id, verdict);
        let mut after = floor.into_iter().collect::<Vec<_>>();
        after.push(event.event_id.clone());
        if let Err(error) = write_minted(ctx.ledger.as_ref(), &mut visibility_event, &after).await {
            return finish_callback("task_completed", callback_write_failure(error));
        }
    }

    completed_response(lookup, task_id, identity, worker_outcome, judged).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    /// Models the selected projection changing between validation and the locked append.
    struct DroppedCallback {
        after_append: &'static str,
    }

    impl TaskStateLookup for DroppedCallback {
        async fn get_task_state(&self, _: &str) -> Result<Option<TaskState>, String> {
            Ok(Some(upload_task_state("RUNNING")))
        }

        async fn callback_receipt(
            &self,
            _: &str,
            _: &OrchestrationEvent,
            reload: bool,
        ) -> Result<CallbackReceipt, CallbackStorageError> {
            assert!(reload, "an active attempt needs its post-write projection");
            Ok(CallbackReceipt::Unapplied {
                state: Some(Box::new(upload_task_state(self.after_append))),
                expired: self.after_append != "RUNNING",
            })
        }
    }

    #[test]
    fn failed_callback_writes_stay_retryable() {
        let failed = callback_write_failure::<()>(CallbackStorageError::Other("lost race".into()));
        assert_eq!(failed.status_code(), 500);
    }

    #[tokio::test]
    async fn dropped_completion_needs_a_fold_receipt_even_after_a_successful_append() {
        for after_append in ["RETRY_WAIT", "FAILED", "RUNNING"] {
            let ledger = Arc::new(MockLedger::default());
            let ctx = CallbackContext::new(
                ledger.clone(),
                Arc::new(MockTokenValidator::allow_all()),
                "tenant",
                "ws",
            );
            let request = serde_json::from_value(serde_json::json!({
                "attempt": 1, "attemptId": "att-1", "workerId": "worker", "outcome": "SUCCEEDED"
            }))
            .expect("completion");
            let result = handle_task_completed(
                &ctx,
                "task",
                "token",
                request,
                &DroppedCallback { after_append },
            )
            .await;
            assert_eq!(ledger.events.lock().unwrap().len(), 1);
            if after_append == "RUNNING" {
                assert!(
                    matches!(result, CallbackResult::InternalError(_)),
                    "{result:?}"
                );
            } else {
                let CallbackResult::Conflict(error) = result else {
                    panic!("expected lease loss: {result:?}")
                };
                assert_eq!(error.reason, Some(LeaseLostReason::LeaseExpired));
            }
        }
    }

    /// Mock ledger writer for testing.
    #[derive(Default)]
    struct MockLedger {
        events: Mutex<Vec<OrchestrationEvent>>,
        fail_after_writes: Mutex<Option<usize>>,
        /// IDs to report as already taken by a different payload.
        taken: Mutex<Vec<String>>,
        /// Number of writes still to refuse as an ID collision, recording the
        /// refused ID in `taken`.
        collide_writes: Mutex<usize>,
    }

    impl MockLedger {
        fn fail_after_writes(writes: usize) -> Self {
            Self {
                fail_after_writes: Mutex::new(Some(writes)),
                ..Self::default()
            }
        }

        fn colliding_writes(writes: usize) -> Self {
            Self {
                collide_writes: Mutex::new(writes),
                ..Self::default()
            }
        }
    }

    impl OrchestrationLedgerWriter for MockLedger {
        async fn write_event(&self, event: &OrchestrationEvent) -> Result<(), String> {
            {
                let mut collide = self.collide_writes.lock().unwrap();
                if *collide > 0 {
                    *collide -= 1;
                    self.taken.lock().unwrap().push(event.event_id.clone());
                    return Err(format!(
                        "orchestration event '{}' {}",
                        event.event_id,
                        crate::orchestration::ledger::EVENT_ID_TAKEN
                    ));
                }
            }
            let mut events = self.events.lock().unwrap();
            if self
                .fail_after_writes
                .lock()
                .unwrap()
                .is_some_and(|limit| events.len() >= limit)
            {
                return Err("injected ledger write failure".to_string());
            }
            events.push(event.clone());
            Ok(())
        }

        async fn write_events(&self, batch: Vec<OrchestrationEvent>) -> Result<(), String> {
            let mut events = self.events.lock().unwrap();
            if self
                .fail_after_writes
                .lock()
                .unwrap()
                .is_some_and(|limit| events.len() + batch.len() > limit)
            {
                return Err("injected ledger write failure".to_string());
            }
            events.extend(batch);
            Ok(())
        }
    }

    /// Mock token validator for testing.
    #[derive(Default)]
    struct MockTokenValidator {
        allow: bool,
    }

    impl MockTokenValidator {
        fn allow_all() -> Self {
            Self { allow: true }
        }
    }

    impl TaskTokenValidator for MockTokenValidator {
        async fn validate_task_token(
            &self,
            _task_id: &str,
            _run_id: &str,
            _attempt: u32,
            _attempt_id: &str,
            _token: &str,
        ) -> Result<(), String> {
            if self.allow {
                Ok(())
            } else {
                Err("invalid token".to_string())
            }
        }
    }

    #[derive(Default)]
    struct MockPublicationVerifier {
        calls: AtomicUsize,
    }

    impl super::super::PublicationVerifier for MockPublicationVerifier {
        fn verify<'a>(
            &'a self,
            descriptor: &'a PublicationDescriptor,
        ) -> std::pin::Pin<
            Box<
                dyn Future<
                        Output = super::super::VerificationResult<
                            super::super::types::PublicationOwnerEvidence,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(super::super::types::PublicationOwnerEvidence {
                    verified_at: Utc::now(),
                    object_version: descriptor.object_version.clone(),
                    etag: None,
                })
            })
        }
    }

    struct BlockingPublicationVerifier {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl super::super::PublicationVerifier for BlockingPublicationVerifier {
        fn verify<'a>(
            &'a self,
            _descriptor: &'a PublicationDescriptor,
        ) -> std::pin::Pin<
            Box<
                dyn Future<
                        Output = super::super::VerificationResult<
                            super::super::types::PublicationOwnerEvidence,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                self.entered.notify_one();
                self.release.notified().await;
                Err("released without publication".to_string().into())
            })
        }
    }

    fn publication_descriptor() -> PublicationDescriptor {
        let checksum = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        PublicationDescriptor {
            version: 1,
            manifest_id: format!("sha256:{checksum}"),
            object_path: "outputs/result.parquet".to_string(),
            object_version: "1".to_string(),
            checksum_sha256: checksum.to_string(),
            byte_size: 4,
            format: "parquet".to_string(),
            schema_ref: format!("sha256:{checksum}#parquet-schema"),
            owner_evidence: None,
        }
    }

    struct RequiredTaskIdTokenValidator {
        accepted_task_ids: Vec<String>,
        seen_task_ids: Mutex<Vec<String>>,
    }

    impl RequiredTaskIdTokenValidator {
        fn accepting(accepted_task_ids: Vec<String>) -> Self {
            Self {
                accepted_task_ids,
                seen_task_ids: Mutex::new(Vec::new()),
            }
        }
    }

    impl TaskTokenValidator for RequiredTaskIdTokenValidator {
        async fn validate_task_token(
            &self,
            task_id: &str,
            _run_id: &str,
            _attempt: u32,
            _attempt_id: &str,
            _token: &str,
        ) -> Result<(), String> {
            self.seen_task_ids.lock().unwrap().push(task_id.to_string());
            if self
                .accepted_task_ids
                .iter()
                .any(|accepted| accepted == task_id)
            {
                Ok(())
            } else {
                Err("task_id_mismatch".to_string())
            }
        }
    }

    /// Mock task state lookup for testing.
    struct MockTaskLookup {
        tasks: HashMap<String, TaskState>,
        publications: HashMap<String, PublicationDescriptor>,
        /// Binding current state reports after a handler's write; `None`
        /// models a store that does not track bindings.
        current: HashMap<String, BoundPublication>,
        /// What a read after the last write returns.
        selected: Result<Option<SelectedTask>, String>,
        /// That read never returns.
        selected_stalls: bool,
        /// The receipt lookup that sees a verdict on the output: the one before
        /// the write (`false`) or the one that reloads after it (`true`).
        verdict_seen_on_reload: Option<bool>,
        lease_expiry_supported: bool,
        causal_floor: Option<String>,
    }

    impl MockTaskLookup {
        fn new() -> Self {
            Self {
                tasks: HashMap::new(),
                publications: HashMap::new(),
                current: HashMap::new(),
                selected: Ok(None),
                selected_stalls: false,
                verdict_seen_on_reload: None,
                lease_expiry_supported: false,
                causal_floor: None,
            }
        }

        fn set_current(&mut self, task_id: &str, bound: BoundPublication) {
            self.current.insert(task_id.to_string(), bound);
        }

        fn add_task(&mut self, task_id: &str, state: TaskState) {
            self.tasks.insert(task_id.to_string(), state);
        }

        fn bind_publication(&mut self, task_id: &str, publication: PublicationDescriptor) {
            self.publications.insert(task_id.to_string(), publication);
        }
    }

    impl TaskStateLookup for MockTaskLookup {
        fn supports_fold_capability(&self, capability: &str) -> bool {
            self.lease_expiry_supported
                && capability == crate::orchestration::compactor::LEASE_EXPIRY_V1
        }

        async fn get_task_state(&self, task_id: &str) -> Result<Option<TaskState>, String> {
            Ok(self.tasks.get(task_id).cloned())
        }

        async fn get_task_publication(
            &self,
            task_id: &str,
        ) -> Result<Option<PublicationDescriptor>, String> {
            Ok(self.publications.get(task_id).cloned())
        }

        async fn current_task_publication(
            &self,
            task_id: &str,
        ) -> Result<BoundPublication, CallbackStorageError> {
            Ok(self
                .current
                .get(task_id)
                .cloned()
                .unwrap_or(BoundPublication::Untracked))
        }

        async fn selected_task(
            &self,
            _task_id: &str,
        ) -> Result<Option<SelectedTask>, CallbackStorageError> {
            if self.selected_stalls {
                std::future::pending::<()>().await;
            }
            self.selected.clone().map_err(Into::into)
        }

        async fn callback_receipt(
            &self,
            _task_id: &str,
            _event: &OrchestrationEvent,
            reload: bool,
        ) -> Result<CallbackReceipt, CallbackStorageError> {
            Ok(if self.verdict_seen_on_reload == Some(reload) {
                CallbackReceipt::AppliedWithVerdict
            } else {
                CallbackReceipt::Untracked
            })
        }

        async fn causal_floor(&self, _task_id: &str) -> Result<Option<String>, String> {
            Ok(self.causal_floor.clone())
        }
    }

    struct ErrorTaskLookup;

    impl TaskStateLookup for ErrorTaskLookup {
        async fn get_task_state(&self, task_id: &str) -> Result<Option<TaskState>, String> {
            Err(format!("task_id_ambiguous: {task_id}"))
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_success() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: Some("analytics.daily".to_string()),
                partition_key: Some("2025-01-15".to_string()),
                code_version: Some("v1.2.3".to_string()),
                cancel_requested: false,
                requires_visible_output: false,
            },
        );
        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: Some(Utc::now()),
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Ok(response) => {
                assert!(response.acknowledged);
            }
            other => panic!("Expected Ok, got {:?}", other),
        }

        // Verify event was written
        let events = ledger.events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "TaskStarted");
    }

    #[tokio::test]
    async fn test_handle_task_started_not_found() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");
        let lookup = MockTaskLookup::new();

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "nonexistent", "token", request, &lookup).await;

        match result {
            CallbackResult::NotFound(err) => {
                assert_eq!(err.error, "task_not_found");
            }
            other => panic!("Expected NotFound, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_ambiguous_legacy_task_id_is_bad_request() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");
        let lookup = ErrorTaskLookup;

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "extract", "token", request, &lookup).await;

        match result {
            CallbackResult::BadRequest(err) => {
                assert_eq!(err.error, "task_id_ambiguous");
                assert!(err.message.contains("opaque taskId"));
            }
            other => panic!("Expected BadRequest, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_legacy_path_validates_canonical_callback_task_id() {
        let ledger = Arc::new(MockLedger::default());
        let canonical_task_id = callback_task_id("run-1", "extract");
        let validator = Arc::new(RequiredTaskIdTokenValidator::accepting(vec![
            canonical_task_id.clone(),
        ]));
        let ctx = CallbackContext::new(
            ledger.clone(),
            Arc::clone(&validator),
            "tenant-1",
            "workspace-1",
        );

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "extract",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "extract".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "extract", "token", request, &lookup).await;

        match result {
            CallbackResult::Ok(response) => assert!(response.acknowledged),
            other => panic!("Expected Ok, got {:?}", other),
        }
        assert_eq!(
            validator.seen_task_ids.lock().unwrap().as_slice(),
            &[canonical_task_id]
        );
    }

    #[tokio::test]
    async fn test_handle_task_started_legacy_path_accepts_legacy_task_key_token() {
        let ledger = Arc::new(MockLedger::default());
        let canonical_task_id = callback_task_id("run-1", "extract");
        let validator = Arc::new(RequiredTaskIdTokenValidator::accepting(vec![
            "extract".to_string(),
        ]));
        let ctx = CallbackContext::new(
            ledger.clone(),
            Arc::clone(&validator),
            "tenant-1",
            "workspace-1",
        );

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "extract",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "extract".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "extract", "token", request, &lookup).await;

        match result {
            CallbackResult::Ok(response) => assert!(response.acknowledged),
            other => panic!("Expected Ok, got {:?}", other),
        }
        assert_eq!(
            validator.seen_task_ids.lock().unwrap().as_slice(),
            &[canonical_task_id, "extract".to_string()]
        );
    }

    #[tokio::test]
    async fn test_handle_task_started_terminal() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "SUCCEEDED".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "task_already_terminal");
            }
            other => panic!("Expected Conflict, got {:?}", other),
        }
    }

    /// H5: a failed attempt with retries left leaves the task in RETRY_WAIT
    /// with `attempt` still naming the finished attempt. A redelivered dispatch
    /// for that attempt must be suppressed by durable control-plane state, not
    /// by the worker's process-local memory — the worker that reported the
    /// completion may not exist any more.
    #[tokio::test]
    async fn task_started_reports_attempt_already_completed_for_a_redelivered_retry_wait_attempt() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RETRY_WAIT".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-replacement".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "attempt_already_completed");
                assert_eq!(err.state.as_deref(), Some("RETRY_WAIT"));
                assert_eq!(err.received_attempt, Some(1));
            }
            other => panic!("Expected Conflict, got {other:?}"),
        }
    }

    /// The suppression must be scoped to the finished attempt: the retry's own
    /// attempt must still be allowed to start.
    #[tokio::test]
    async fn task_started_allows_the_next_attempt_after_a_retry_wait_completion() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "DISPATCHED".to_string(),
                attempt: 2,
                attempt_id: "att-2".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 2,
            attempt_id: "att-2".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;
        assert!(
            matches!(result, CallbackResult::Ok(_)),
            "the retry attempt must be allowed to start: {result:?}"
        );
    }

    /// H3: a worker-reported timestamp never becomes the event's time.
    #[tokio::test]
    async fn callback_events_are_timed_from_server_receipt_not_worker_clocks() {
        for skew_days in [-3650_i64, 3650_i64] {
            let ledger = Arc::new(MockLedger::default());
            let validator = Arc::new(MockTokenValidator::allow_all());
            let ctx =
                CallbackContext::new(Arc::clone(&ledger), validator, "tenant-1", "workspace-1");

            let mut lookup = MockTaskLookup::new();
            lookup.add_task(
                "task-1",
                TaskState {
                    state: "RUNNING".to_string(),
                    attempt: 1,
                    attempt_id: "att-1".to_string(),
                    run_id: "run-1".to_string(),
                    task_key: "task-1".to_string(),
                    asset_key: None,
                    partition_key: None,
                    code_version: None,
                    cancel_requested: false,
                    requires_visible_output: false,
                },
            );

            let skewed = Utc::now() + chrono::Duration::days(skew_days);
            let before = Utc::now();
            let result = handle_task_completed(
                &ctx,
                "task-1",
                "token",
                TaskCompletedRequest {
                    attempt: 1,
                    attempt_id: "att-1".to_string(),
                    worker_id: "worker-abc".to_string(),
                    traceparent: None,
                    outcome: WorkerOutcome::Failed,
                    completed_at: Some(skewed),
                    output: None,
                    error: None,
                    metrics: None,
                    cancelled_during_phase: None,
                    partial_progress: None,
                },
                &lookup,
            )
            .await;
            assert!(matches!(result, CallbackResult::Ok(_)), "{result:?}");

            let events = ledger.events.lock().expect("ledger events");
            let event = events.first().expect("a completion event was written");
            let after = Utc::now();
            assert!(
                event.timestamp >= before && event.timestamp <= after,
                "event time must be the server's receipt time, not the worker's \
                 {skew_days}-day skewed clock: {}",
                event.timestamp
            );
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_attempt_mismatch() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 2,
                attempt_id: "att-2".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1, // Old attempt
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "attempt_mismatch");
                assert_eq!(err.expected_attempt, Some(2));
                assert_eq!(err.received_attempt, Some(1));
            }
            other => panic!("Expected Conflict, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_attempt_id_mismatch() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: Some("analytics.daily".to_string()),
                partition_key: Some("2025-01-15".to_string()),
                code_version: Some("v1.2.3".to_string()),
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-2".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "attempt_id_mismatch");
                assert_eq!(err.expected_attempt_id.as_deref(), Some("att-1"));
                assert_eq!(err.received_attempt_id.as_deref(), Some("att-2"));
            }
            other => panic!("Expected Conflict, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_cancel_requested() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "QUEUED".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: true,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "task_already_terminal");
                assert_eq!(err.state.as_deref(), Some("CANCELLED"));
            }
            other => panic!("Expected Conflict, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_cancelled_task_conflicts() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "CANCELLED".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "task_already_terminal");
                assert_eq!(err.state.as_deref(), Some("CANCELLED"));
            }
            other => panic!("Expected Conflict, got {:?}", other),
        }
        assert!(ledger.events.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_handle_heartbeat_with_cancel() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: true, // Cancellation requested
                requires_visible_output: false,
            },
        );

        let request = HeartbeatRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            heartbeat_at: None,
            progress_pct: Some(50),
            message: Some("Processing...".to_string()),
        };

        let result = handle_heartbeat(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Ok(response) => {
                assert!(response.acknowledged);
                assert!(response.should_cancel);
                assert_eq!(response.cancel_reason, Some("user_requested".to_string()));
            }
            other => panic!("Expected Ok, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_heartbeat_attempt_id_mismatch() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = HeartbeatRequest {
            attempt: 1,
            attempt_id: "att-2".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            heartbeat_at: None,
            progress_pct: None,
            message: None,
        };

        let result = handle_heartbeat(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "attempt_id_mismatch");
            }
            other => panic!("Expected Conflict, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_heartbeat_invalid_progress_pct() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = HeartbeatRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            heartbeat_at: None,
            progress_pct: Some(200),
            message: None,
        };

        let result = handle_heartbeat(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::BadRequest(err) => {
                assert_eq!(err.error, "invalid_argument");
            }
            other => panic!("Expected BadRequest, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_heartbeat_terminal_returns_gone() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "SUCCEEDED".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = HeartbeatRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            heartbeat_at: None,
            progress_pct: None,
            message: None,
        };

        let result = handle_heartbeat(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Gone(err) => {
                assert_eq!(err.error, "task_expired");
                assert_eq!(err.state.as_deref(), Some("SUCCEEDED"));
            }
            other => panic!("Expected Gone, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_heartbeat_sets_server_timestamp() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = HeartbeatRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            heartbeat_at: None,
            progress_pct: None,
            message: None,
        };

        let result = handle_heartbeat(&ctx, "task-1", "token", request.clone(), &lookup).await;
        assert!(matches!(result, CallbackResult::Ok(_)));
        assert_eq!(
            ledger.events.lock().unwrap()[0].server_heartbeat_version,
            None
        );
        lookup.lease_expiry_supported = true;
        let result = handle_heartbeat(&ctx, "task-1", "token", request, &lookup).await;
        assert!(matches!(result, CallbackResult::Ok(_)));

        let events = ledger.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].server_heartbeat_version, Some(2));
        if let OrchestrationEventData::TaskHeartbeat { heartbeat_at, .. } = &events[0].data {
            let heartbeat_at = heartbeat_at.expect("heartbeat_at should be set");
            assert_eq!(heartbeat_at, events[0].timestamp);
        } else {
            panic!("Expected TaskHeartbeat event");
        }
    }

    #[tokio::test]
    async fn test_handle_task_completed_success() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: Some("analytics.daily".to_string()),
                partition_key: Some("2025-01-15".to_string()),
                code_version: Some("v1.2.3".to_string()),
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: Some(Utc::now()),
            output: Some(super::super::types::TaskOutput {
                materialization_id: Some("mat-123".to_string()),
                row_count: Some(1000),
                byte_size: Some(1024),
                output_path: None,
                delta_table: Some("analytics.daily".to_string()),
                delta_version: Some(17),
                delta_partition: Some("2025-01-15".to_string()),
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: None,
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Ok(response) => {
                assert!(response.acknowledged);
                assert_eq!(response.final_state, "SUCCEEDED");
            }
            other => panic!("Expected Ok, got {:?}", other),
        }

        // Verify event was written
        let events = ledger.events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "TaskCompletionRecorded");
        if let OrchestrationEventData::TaskCompletionRecorded {
            asset_key,
            partition_key,
            code_version,
            output,
            ..
        } = &events[0].data
        {
            assert_eq!(asset_key.as_deref(), Some("analytics.daily"));
            assert_eq!(partition_key.as_deref(), Some("2025-01-15"));
            assert_eq!(code_version.as_deref(), Some("v1.2.3"));

            let output = output.as_ref().expect("expected task output payload");
            assert_eq!(output.delta_table.as_deref(), Some("analytics.daily"));
            assert_eq!(output.delta_version, Some(17));
            assert_eq!(output.delta_partition.as_deref(), Some("2025-01-15"));
        } else {
            panic!("Expected TaskCompletionRecorded event");
        }
    }

    #[tokio::test]
    async fn worker_visibility_claim_does_not_establish_verified_visibility() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: Some("analytics.daily".to_string()),
                partition_key: Some("2025-01-15".to_string()),
                code_version: Some("v1.2.3".to_string()),
                cancel_requested: false,
                requires_visible_output: true,
            },
        );

        let published_at = Utc::now();
        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: Some(Utc::now()),
            output: Some(super::super::types::TaskOutput {
                materialization_id: Some("mat-123".to_string()),
                row_count: Some(1000),
                byte_size: Some(1024),
                output_path: None,
                delta_table: Some("analytics.daily".to_string()),
                delta_version: Some(17),
                delta_partition: Some("2025-01-15".to_string()),
                output_visibility_state: Some(TaskOutputVisibilityState::Visible),
                published_at: Some(published_at),
                publish_error: None,
                publication: None,
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
        match result {
            CallbackResult::Ok(response) => {
                assert!(response.acknowledged);
                assert_eq!(response.final_state, "SUCCEEDED");
            }
            other => panic!("Expected Ok, got {:?}", other),
        }

        let events = ledger.events.lock().unwrap();
        assert_eq!(
            events.len(),
            1,
            "required output must remain pending without an owner-verifiable descriptor"
        );
        assert_eq!(events[0].event_type, "TaskCompletionRecorded");
        if let OrchestrationEventData::TaskCompletionRecorded {
            output_visibility, ..
        } = &events[0].data
        {
            assert_eq!(
                output_visibility
                    .as_ref()
                    .map(|update| update.visibility_state),
                Some(OutputVisibilityState::Pending)
            );
        } else {
            panic!("Expected TaskCompletionRecorded event");
        }
    }

    #[tokio::test]
    async fn test_handle_task_completed_emits_legacy_compatible_completion_without_visibility() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: Some("analytics.daily".to_string()),
                partition_key: Some("2025-01-15".to_string()),
                code_version: Some("v1.2.3".to_string()),
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: Some(Utc::now()),
            output: Some(super::super::types::TaskOutput {
                materialization_id: Some("mat-123".to_string()),
                row_count: Some(1000),
                byte_size: Some(1024),
                output_path: None,
                delta_table: Some("analytics.daily".to_string()),
                delta_version: Some(17),
                delta_partition: Some("2025-01-15".to_string()),
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: None,
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
        assert!(matches!(result, CallbackResult::Ok(_)));

        let events = ledger.events.lock().unwrap();
        assert_eq!(events.len(), 1);
        if let OrchestrationEventData::TaskCompletionRecorded {
            output_visibility,
            code_version,
            ..
        } = &events[0].data
        {
            assert!(output_visibility.is_none());
            assert_eq!(code_version.as_deref(), Some("v1.2.3"));
        } else {
            panic!("Expected TaskCompletionRecorded event");
        }
    }

    fn publication_request(publication: PublicationDescriptor) -> TaskCompletedRequest {
        TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: Some(Utc::now()),
            output: Some(super::super::types::TaskOutput {
                materialization_id: None,
                row_count: Some(3),
                byte_size: Some(publication.byte_size),
                output_path: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: Some(publication),
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        }
    }

    fn upload_task_state(state: &str) -> TaskState {
        TaskState {
            state: state.to_string(),
            attempt: 1,
            attempt_id: "att-1".to_string(),
            run_id: "run-1".to_string(),
            task_key: "analytics.daily".to_string(),
            asset_key: Some("analytics.daily".to_string()),
            partition_key: None,
            code_version: None,
            cancel_requested: false,
            requires_visible_output: true,
        }
    }

    /// What the completion callback does with a successful completion
    /// carrying `descriptor`: whether it accepted, verified and bound it.
    async fn completion_binds(
        state: TaskState,
        bound: Option<&PublicationDescriptor>,
        descriptor: &PublicationDescriptor,
    ) -> (u16, bool) {
        let ledger = Arc::new(MockLedger::default());
        let verifier = Arc::new(MockPublicationVerifier::default());
        let ctx = CallbackContext::new(
            ledger.clone(),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(verifier.clone());
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", state);
        if let Some(bound) = bound {
            lookup.bind_publication("task-1", bound.clone());
        }
        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            publication_request(descriptor.clone()),
            &lookup,
        )
        .await;
        let events = ledger.events.lock().expect("events");
        let verified_and_bound = verifier.calls.load(Ordering::SeqCst) == 1
            && events.iter().any(|event| {
                matches!(
                    &event.data,
                    OrchestrationEventData::TaskOutputVisibilityChanged {
                        visibility_state: OutputVisibilityState::Visible,
                        publication: Some(publication),
                        ..
                    } if publication.same_immutable_claim(descriptor)
                )
            });
        (result.status_code(), verified_and_bound)
    }

    /// The report below is accepted and its output is verified. The answer then
    /// has the task's state only if the selected state shows how the attempt ended.
    #[tokio::test]
    async fn completion_answer_never_invents_a_task_state() {
        use OutputVisibilityState::{Failed, Pending, Visible};
        let selected = |state: &str, attempt: u32, attempt_id: &str, output_visibility| {
            let mut state = upload_task_state(state);
            state.attempt = attempt;
            state.attempt_id = attempt_id.to_string();
            Ok(Some(SelectedTask {
                state,
                output_visibility,
            }))
        };
        let cases = [
            ("unreadable", Err("store down".to_string()), None),
            ("no row", Ok(None), None),
            (
                "completion not folded",
                selected("RUNNING", 1, "att-1", None),
                None,
            ),
            (
                "verdict not folded",
                selected("SUCCEEDED", 1, "att-1", Some(Pending)),
                None,
            ),
            (
                "another attempt with the same number",
                selected("SUCCEEDED", 1, "att-other", Some(Visible)),
                None,
            ),
            (
                "a later attempt",
                selected("SUCCEEDED", 2, "att-2", Some(Visible)),
                None,
            ),
            (
                "accepted",
                selected("SUCCEEDED", 1, "att-1", Some(Visible)),
                Some(("SUCCEEDED", TaskOutputVisibilityState::Visible)),
            ),
            (
                "rejected",
                selected("FAILED", 1, "att-1", Some(Failed)),
                Some(("FAILED", TaskOutputVisibilityState::Failed)),
            ),
        ];
        for (name, selected, recorded) in cases {
            let ctx = CallbackContext::new(
                Arc::new(MockLedger::default()),
                Arc::new(MockTokenValidator::allow_all()),
                "tenant-1",
                "workspace-1",
            )
            .with_publication_verifier(Arc::new(MockPublicationVerifier::default()));
            let mut lookup = MockTaskLookup::new();
            lookup.add_task("task-1", upload_task_state("RUNNING"));
            lookup.selected = selected;
            let request = publication_request(publication_descriptor());
            let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
            let CallbackResult::Ok(response) = result else {
                panic!("{name}: the accepted completion stays a 200, got {result:?}");
            };
            assert!(response.acknowledged, "{name}");
            assert_eq!(response.final_state, "SUCCEEDED", "{name}");
            assert_eq!(
                (
                    response.task_state.as_deref(),
                    response.output_visibility_state
                ),
                recorded.map_or((None, None), |(state, visibility)| {
                    (Some(state), Some(visibility))
                }),
                "{name}"
            );
        }
    }

    /// The receipt of a report showed a verdict that this callback did not publish.
    /// A later read without one is behind.
    async fn answers_after_a_seen_verdict(
        state: &str,
        seen_on_reload: bool,
        publication: Option<&PublicationDescriptor>,
        appended: usize,
    ) {
        use OutputVisibilityState::{Pending, Visible};
        for (read_back, recorded) in [
            (None, (None, None)),
            (Some(Pending), (None, None)),
            (
                Some(Visible),
                (Some("SUCCEEDED"), Some(TaskOutputVisibilityState::Visible)),
            ),
        ] {
            let ledger = Arc::new(MockLedger::default());
            let ctx = CallbackContext::new(
                ledger.clone(),
                Arc::new(MockTokenValidator::allow_all()),
                "tenant-1",
                "workspace-1",
            );
            let mut lookup = MockTaskLookup::new();
            lookup.add_task("task-1", upload_task_state(state));
            lookup.verdict_seen_on_reload = Some(seen_on_reload);
            lookup.selected = Ok(Some(SelectedTask {
                state: upload_task_state("SUCCEEDED"),
                output_visibility: read_back,
            }));
            let mut request = publication_request(publication_descriptor());
            request.output.as_mut().unwrap().publication = publication.cloned();
            let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
            let CallbackResult::Ok(response) = result else {
                panic!("{read_back:?}: an accepted report stays a 200, got {result:?}");
            };
            assert!(response.acknowledged, "{read_back:?}");
            assert_eq!(response.final_state, "SUCCEEDED", "{read_back:?}");
            assert_eq!(
                (
                    response.task_state.as_deref(),
                    response.output_visibility_state
                ),
                recorded,
                "{read_back:?}"
            );
            assert_eq!(
                ledger.events.lock().unwrap().len(),
                appended,
                "{read_back:?}"
            );
        }
    }

    #[tokio::test]
    async fn repeat_of_a_judged_report_ignores_a_read_without_the_verdict() {
        answers_after_a_seen_verdict("SUCCEEDED", false, Some(&publication_descriptor()), 0).await;
    }

    /// Another callback obtained the verdict while this one, which has no
    /// publication, was being written. Only the reloaded receipt shows it.
    #[tokio::test]
    async fn verdict_seen_after_the_write_ignores_a_read_without_it() {
        answers_after_a_seen_verdict("RUNNING", true, None, 1).await;
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_read_back_does_not_hold_the_completion_answer() {
        let ctx = CallbackContext::new(
            Arc::new(MockLedger::default()),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(Arc::new(MockPublicationVerifier::default()));
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", upload_task_state("RUNNING"));
        lookup.selected_stalls = true;
        let started = tokio::time::Instant::now();
        let request = publication_request(publication_descriptor());
        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
        assert_eq!(started.elapsed().as_secs(), SELECTED_TASK_TIMEOUT.as_secs());
        let CallbackResult::Ok(response) = result else {
            panic!("the accepted completion stays a 200, got {result:?}");
        };
        assert!(response.acknowledged);
        assert_eq!(response.final_state, "SUCCEEDED");
        assert_eq!(response.task_state, None);
        assert_eq!(response.output_visibility_state, None);
    }

    /// A fresh output can bind only where the upload route permits it.
    #[tokio::test]
    async fn upload_authority_matches_completion_publication_acceptance() {
        let own_key = super::super::task_output_path("run-1", "analytics.daily", 1, "att-1");
        let uploaded = PublicationDescriptor::parquet_v1(&own_key, "7", "ab".repeat(32), 10);
        let other_claim = PublicationDescriptor::parquet_v1(&own_key, "6", "cd".repeat(32), 12);
        let elsewhere = PublicationDescriptor::parquet_v1(
            "outputs/run-1/result.parquet",
            "5",
            "ef".repeat(32),
            14,
        );
        for (state_name, bound) in [
            ("DISPATCHED", None),
            ("RUNNING", None),
            ("SUCCEEDED", None),
            ("SUCCEEDED", Some(&uploaded)),
            ("SUCCEEDED", Some(&other_claim)),
            ("SUCCEEDED", Some(&elsewhere)),
            ("FAILED", None),
            ("CANCELLED", None),
            ("SKIPPED", None),
            ("RETRY_WAIT", None),
            ("READY", None),
            ("PLANNED", None),
            ("BLOCKED", None),
        ] {
            let state = upload_task_state(state_name);
            let upload = super::super::task_output_publication_authority(
                &state,
                1,
                "att-1",
                bound,
                Some(&uploaded),
            );
            let (status, binds) = completion_binds(state, bound, &uploaded).await;
            let label = format!("{state_name} bound={:?}", bound.map(|b| &b.object_version));
            match upload {
                Ok(_) => {
                    assert_eq!(status, 200, "{label}");
                    assert!(binds, "{label}: completion must verify and bind it");
                }
                Err(refusal) => {
                    assert_eq!(status, 409, "{label}: {refusal:?}");
                    assert!(!binds, "{label}: nothing may bind");
                }
            }
        }
    }

    async fn complete_with_path(state_name: &str, path: &str, bound: bool) -> (u16, usize) {
        let descriptor = PublicationDescriptor::parquet_v1(path, "7", "ab".repeat(32), 10);
        let ledger = Arc::new(MockLedger::default());
        let verifier = Arc::new(MockPublicationVerifier::default());
        let ctx = CallbackContext::new(
            ledger.clone(),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(verifier.clone());
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", upload_task_state(state_name));
        if bound {
            lookup.bind_publication("task-1", descriptor.clone());
        }
        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            publication_request(descriptor),
            &lookup,
        )
        .await;
        (result.status_code(), verifier.calls.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn completion_refuses_aliases_of_the_reserved_keys_before_verification() {
        let own_key = super::super::task_output_path("run-1", "analytics.daily", 1, "att-1");
        // Each of these resolves, through the object-store adapter, into the
        // reserved task output keys without being written canonically.
        let aliases = [
            own_key.replacen("outputs/", "outputs//", 1),
            format!("/{own_key}"),
            format!("{own_key}/"),
            own_key.replacen("/attempt-", "//attempt-", 1),
            own_key.replacen("run-1", "~run-1", 1),
            own_key.replacen("run-1", "r\u{fc}n-1", 1),
        ];
        for state_name in ["RUNNING", "SUCCEEDED"] {
            for alias in &aliases {
                let (status, verified) = complete_with_path(state_name, alias, false).await;
                assert_eq!(status, 400, "{state_name} {alias}");
                assert_eq!(verified, 0, "{state_name} {alias}");
            }
        }
    }

    /// Publications that do not resolve into the reserved task output keys
    /// keep the completion callback's behaviour from before the upload route:
    /// accepted and verified, including a terminal replay of a bound claim.
    #[tokio::test]
    async fn completion_accepts_paths_outside_the_reserved_keys_as_before() {
        let own_key = super::super::task_output_path("run-1", "analytics.daily", 1, "att-1");
        let external = [
            "outputs/caf\u{e9}/result.parquet".to_string(),
            "outputs/~customer/result.parquet".to_string(),
            "outputs/with space/result.parquet".to_string(),
            "outputs//external/result.parquet".to_string(),
            // Dot segments are kept by the adapter as literal `%2E` segments,
            // so these name other objects, outside the reserved keys.
            own_key.replacen("outputs/", "outputs/./", 1),
            own_key.replacen("outputs/", "outputs/x/../", 1),
        ];
        for path in &external {
            assert_eq!(
                complete_with_path("RUNNING", path, false).await,
                (200, 1),
                "{path}"
            );
            assert_eq!(
                complete_with_path("SUCCEEDED", path, true).await,
                (200, 1),
                "terminal replay of a bound {path}"
            );
        }
    }

    #[tokio::test]
    async fn completion_refuses_another_attempts_uploaded_output() {
        let earlier_key = super::super::task_output_path("run-1", "analytics.daily", 1, "att-0");
        for state_name in ["RUNNING", "SUCCEEDED"] {
            let ledger = Arc::new(MockLedger::default());
            let verifier = Arc::new(MockPublicationVerifier::default());
            let ctx = CallbackContext::new(
                ledger.clone(),
                Arc::new(MockTokenValidator::allow_all()),
                "tenant-1",
                "workspace-1",
            )
            .with_publication_verifier(verifier.clone());
            let mut lookup = MockTaskLookup::new();
            lookup.add_task("task-1", upload_task_state(state_name));

            let result = handle_task_completed(
                &ctx,
                "task-1",
                "token",
                publication_request(PublicationDescriptor::parquet_v1(
                    &earlier_key,
                    "7",
                    "ab".repeat(32),
                    10,
                )),
                &lookup,
            )
            .await;
            let CallbackResult::Conflict(error) = result else {
                panic!("{state_name}: expected a conflict");
            };
            assert!(error.message.contains("another attempt"), "{state_name}");
            assert_eq!(verifier.calls.load(Ordering::SeqCst), 0, "{state_name}");
            assert!(
                ledger.events.lock().expect("events").is_empty(),
                "{state_name}"
            );
        }
    }

    #[tokio::test]
    async fn computation_completion_precedes_visibility_write() {
        let ledger = Arc::new(MockLedger::fail_after_writes(1));
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1")
            .with_publication_verifier(Arc::new(MockPublicationVerifier::default()));

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: Some("analytics.daily".to_string()),
                partition_key: Some("2025-01-15".to_string()),
                code_version: Some("v1.2.3".to_string()),
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let published_at = Utc::now();
        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: Some(Utc::now()),
            output: Some(super::super::types::TaskOutput {
                materialization_id: Some("mat-123".to_string()),
                row_count: Some(1000),
                byte_size: Some(12),
                output_path: None,
                delta_table: Some("analytics.daily".to_string()),
                delta_version: Some(17),
                delta_partition: Some("2025-01-15".to_string()),
                output_visibility_state: Some(TaskOutputVisibilityState::Pending),
                published_at: Some(published_at),
                publish_error: None,
                publication: Some(publication_descriptor()),
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
        assert!(matches!(result, CallbackResult::InternalError(_)));

        let events = ledger.events.lock().unwrap();
        assert_eq!(
            events.len(),
            1,
            "computation completion must survive a later visibility write failure"
        );
        if let OrchestrationEventData::TaskCompletionRecorded {
            output_visibility, ..
        } = &events[0].data
        {
            let output_visibility = output_visibility.as_ref().expect("expected visibility");
            assert_eq!(
                output_visibility.visibility_state,
                OutputVisibilityState::Pending
            );
            assert!(
                output_visibility
                    .publication
                    .as_ref()
                    .and_then(|publication| publication.owner_evidence.as_ref())
                    .is_none(),
                "completion must persist the unverified descriptor first"
            );
            assert!(output_visibility.published_at.is_none());
        } else {
            panic!("Expected TaskCompletionRecorded event");
        }
    }

    #[tokio::test]
    async fn cancellation_during_owner_verification_preserves_pending_completion() {
        let ledger = Arc::new(MockLedger::default());
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(Arc::new(BlockingPublicationVerifier {
            entered: Arc::clone(&entered),
            release,
        }));
        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: true,
            },
        );
        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-1".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: None,
            output: Some(super::super::types::TaskOutput {
                materialization_id: Some("mat-1".to_string()),
                row_count: None,
                byte_size: Some(4),
                output_path: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: Some(publication_descriptor()),
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let callback = tokio::spawn(async move {
            handle_task_completed(&ctx, "task-1", "token", request, &lookup).await
        });
        entered.notified().await;

        {
            let events = ledger.events.lock().expect("events");
            assert_eq!(events.len(), 1);
            assert!(matches!(
                &events[0].data,
                OrchestrationEventData::TaskCompletionRecorded {
                    outcome: TaskOutcome::Succeeded,
                    output_visibility: Some(OutputVisibilityUpdate {
                        visibility_state: OutputVisibilityState::Pending,
                        ..
                    }),
                    ..
                }
            ));
        }

        callback.abort();
        assert!(
            callback
                .await
                .expect_err("callback must be cancelled")
                .is_cancelled()
        );
        assert_eq!(ledger.events.lock().expect("events").len(), 1);
    }

    #[tokio::test]
    async fn test_handle_task_completed_attempt_id_mismatch() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-2".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Failed,
            completed_at: Some(Utc::now()),
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Conflict(err) => {
                assert_eq!(err.error, "attempt_id_mismatch");
            }
            other => panic!("Expected Conflict, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn terminal_success_replay_verifies_publication_without_repeating_computation() {
        let ledger = Arc::new(MockLedger::default());
        let verifier = Arc::new(MockPublicationVerifier::default());
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(verifier.clone());
        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "SUCCEEDED".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );
        lookup.bind_publication("task-1", publication_descriptor());
        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-1".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: None,
            output: Some(super::super::types::TaskOutput {
                materialization_id: Some("mat-1".to_string()),
                row_count: None,
                byte_size: Some(4),
                output_path: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                output_visibility_state: Some(TaskOutputVisibilityState::Visible),
                published_at: None,
                publish_error: None,
                publication: Some(publication_descriptor()),
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let mut changed_request = request.clone();
        changed_request
            .output
            .as_mut()
            .and_then(|output| output.publication.as_mut())
            .expect("publication")
            .object_path = "outputs/different.parquet".to_string();
        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
        assert!(matches!(result, CallbackResult::Ok(_)));
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 1);
        {
            let events = ledger.events.lock().expect("events");
            assert_eq!(events.len(), 1);
            assert!(matches!(
                events[0].data,
                OrchestrationEventData::TaskOutputVisibilityChanged {
                    visibility_state: OutputVisibilityState::Visible,
                    ..
                }
            ));
        }

        let changed =
            handle_task_completed(&ctx, "task-1", "token", changed_request, &lookup).await;
        assert!(matches!(changed, CallbackResult::Conflict(_)));
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 1);
        assert_eq!(ledger.events.lock().expect("events").len(), 1);
    }

    /// Owner verification that cannot reach storage.
    #[derive(Default)]
    struct UnavailablePublicationVerifier {
        calls: AtomicUsize,
    }

    impl super::super::PublicationVerifier for UnavailablePublicationVerifier {
        fn verify<'a>(
            &'a self,
            _descriptor: &'a PublicationDescriptor,
        ) -> std::pin::Pin<
            Box<
                dyn Future<
                        Output = super::super::VerificationResult<
                            super::super::types::PublicationOwnerEvidence,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Err(super::super::PublicationVerificationError::Unavailable(
                    "injected storage outage".to_string(),
                ))
            })
        }
    }

    #[tokio::test]
    async fn late_publication_binds_a_pending_claim_before_owner_io() {
        let ledger = Arc::new(MockLedger::default());
        let verifier = Arc::new(UnavailablePublicationVerifier::default());
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(verifier.clone());
        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "SUCCEEDED".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: true,
            },
        );
        let mut claimed = publication_descriptor();
        claimed.owner_evidence = Some(super::super::types::PublicationOwnerEvidence {
            verified_at: Utc::now(),
            object_version: claimed.object_version.clone(),
            etag: None,
        });
        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-1".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: None,
            output: Some(super::super::types::TaskOutput {
                materialization_id: None,
                row_count: None,
                byte_size: Some(4),
                output_path: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: Some(claimed),
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request.clone(), &lookup).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "{result:?}"
        );
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 1);
        {
            let events = ledger.events.lock().expect("events");
            assert_eq!(events.len(), 1, "only the pending binding is recorded");
            let OrchestrationEventData::TaskOutputVisibilityChanged {
                visibility_state,
                publication,
                ..
            } = &events[0].data
            else {
                panic!("expected a visibility fact, got {:?}", events[0].data);
            };
            assert_eq!(*visibility_state, OutputVisibilityState::Pending);
            let bound = publication.as_ref().expect("claim bound");
            assert!(bound.same_immutable_claim(&publication_descriptor()));
            assert!(
                bound.owner_evidence.is_none(),
                "worker evidence is never bound"
            );
        }

        // Once the claim is bound, a replay verifies it again without rebinding.
        lookup.bind_publication("task-1", publication_descriptor());
        let replay = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;
        assert!(matches!(replay, CallbackResult::InternalError(_)));
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 2);
        assert_eq!(ledger.events.lock().expect("events").len(), 1);
    }

    fn succeeded_attempt(requires_visible_output: bool, state: &str) -> TaskState {
        TaskState {
            state: state.to_string(),
            attempt: 1,
            attempt_id: "att-1".to_string(),
            run_id: "run-1".to_string(),
            task_key: "task-1".to_string(),
            asset_key: None,
            partition_key: None,
            code_version: None,
            cancel_requested: false,
            requires_visible_output,
        }
    }

    /// Every visibility fact the server records is minted strictly after the
    /// facts it observed for the task and its run, and after the completion or
    /// claim it follows, so a ledger rebuild in event-ID order folds it after
    /// them however far this replica's clock lags.
    #[tokio::test]
    async fn visibility_facts_are_minted_after_the_facts_they_follow() {
        // A projection folded by a replica whose clock is far ahead.
        let floor = ulid::Ulid::from_parts(1 << 46, 7).to_string();
        let visibility_ids = |events: &[OrchestrationEvent]| {
            events
                .iter()
                .filter(|event| {
                    matches!(
                        event.data,
                        OrchestrationEventData::TaskOutputVisibilityChanged { .. }
                    )
                })
                .map(|event| event.event_id.clone())
                .collect::<Vec<_>>()
        };

        // A late claim: bound pending, then verified.
        let ledger = Arc::new(MockLedger::default());
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(Arc::new(MockPublicationVerifier::default()));
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", succeeded_attempt(true, "SUCCEEDED"));
        lookup.set_current(
            "task-1",
            BoundPublication::Bound(Box::new(publication_descriptor())),
        );
        lookup.causal_floor = Some(floor.clone());
        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            completion_with(publication_descriptor()),
            &lookup,
        )
        .await;
        assert!(matches!(result, CallbackResult::Ok(_)), "{result:?}");
        let ids = visibility_ids(&ledger.events.lock().expect("events"));
        assert_eq!(ids.len(), 2, "the pending claim and its verdict");
        assert!(ids[0] > floor, "claim {} after floor {floor}", ids[0]);
        assert!(ids[1] > ids[0], "verdict {} after claim {}", ids[1], ids[0]);

        // A completion that carries its claim, verified in the same callback.
        let ledger = Arc::new(MockLedger::default());
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(Arc::new(MockPublicationVerifier::default()));
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", succeeded_attempt(true, "RUNNING"));
        lookup.set_current(
            "task-1",
            BoundPublication::Bound(Box::new(publication_descriptor())),
        );
        lookup.causal_floor = Some(floor.clone());
        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            completion_with(publication_descriptor()),
            &lookup,
        )
        .await;
        assert!(matches!(result, CallbackResult::Ok(_)), "{result:?}");
        let events = ledger.events.lock().expect("events");
        let completion = events
            .iter()
            .find(|event| {
                matches!(
                    event.data,
                    OrchestrationEventData::TaskCompletionRecorded { .. }
                )
            })
            .expect("completion")
            .event_id
            .clone();
        let ids = visibility_ids(&events);
        assert_eq!(ids.len(), 1, "the verdict");
        assert!(ids[0] > floor, "verdict {} after floor {floor}", ids[0]);
        assert!(
            ids[0] > completion,
            "verdict {} after completion {completion}",
            ids[0]
        );
    }

    /// Two late claims for different tasks of one run, minted against the same
    /// projection floor while this replica's clock lags it, get distinct event
    /// IDs above the floor: both append to the create-only ledger, and both
    /// fold.
    #[tokio::test]
    async fn late_claims_minted_against_one_floor_both_append_and_fold() {
        use crate::orchestration::compactor::FoldState;
        use crate::orchestration::dependency_release::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
        use crate::orchestration::events::{TaskDef, TriggerInfo};
        use crate::orchestration::ledger::LedgerWriter;
        use arco_core::{MemoryBackend, ScopedStorage};

        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant-1", "workspace-1")
            .expect("storage");
        let ctx = CallbackContext::new(
            Arc::new(LedgerWriter::new(storage.clone())),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(Arc::new(MockPublicationVerifier::default()));
        // A floor two minutes ahead of this replica's clock, within the
        // ledger's append horizon.
        let ahead = u64::try_from((Utc::now() + chrono::Duration::minutes(2)).timestamp_millis())
            .expect("millis");
        let floor = ulid::Ulid::from_parts(ahead, 42).to_string();
        let mut lookup = MockTaskLookup::new();
        for task in ["task-1", "task-2"] {
            lookup.add_task(
                task,
                TaskState {
                    task_key: task.to_string(),
                    ..succeeded_attempt(true, "SUCCEEDED")
                },
            );
            lookup.set_current(
                task,
                BoundPublication::Bound(Box::new(publication_descriptor())),
            );
        }
        lookup.causal_floor = Some(floor.clone());
        for task in ["task-1", "task-2"] {
            let result = handle_task_completed(
                &ctx,
                task,
                "token",
                completion_with(publication_descriptor()),
                &lookup,
            )
            .await;
            assert!(
                matches!(result, CallbackResult::Ok(_)),
                "{task}: {result:?}"
            );
        }

        let mut appended = Vec::new();
        for path in storage.list("ledger/orchestration").await.expect("list") {
            let bytes = storage.get_raw(path.as_str()).await.expect("read");
            appended.push(serde_json::from_slice::<OrchestrationEvent>(&bytes).expect("event"));
        }
        assert_eq!(appended.len(), 4, "two claims and two verdicts");
        let ids: std::collections::BTreeSet<_> = appended
            .iter()
            .map(|event| event.event_id.clone())
            .collect();
        assert_eq!(ids.len(), 4, "distinct event IDs");
        assert!(ids.iter().all(|id| *id > floor), "{ids:?} above {floor}");

        // Both tasks' facts fold: each output becomes visible.
        let event = |data| OrchestrationEvent::new("tenant-1", "workspace-1", data);
        let mut fold = FoldState::new();
        let mut triggered = event(OrchestrationEventData::RunTriggered {
            run_id: "run-1".into(),
            plan_id: "plan-1".into(),
            trigger: TriggerInfo::Manual {
                user_id: "user".into(),
            },
            root_assets: vec![],
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
        });
        triggered
            .fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
        fold.fold_event(&triggered);
        fold.fold_event(&event(OrchestrationEventData::PlanCreated {
            run_id: "run-1".into(),
            plan_id: "plan-1".into(),
            tasks: ["task-1", "task-2"]
                .into_iter()
                .map(|key| TaskDef {
                    key: key.into(),
                    depends_on: vec![],
                    asset_key: None,
                    partition_key: None,
                    max_attempts: 1,
                    heartbeat_timeout_sec: 300,
                    requires_visible_output: true,
                })
                .collect(),
        }));
        for task in ["task-1", "task-2"] {
            fold.fold_event(&event(OrchestrationEventData::DispatchRequested {
                run_id: "run-1".into(),
                task_key: task.into(),
                attempt: 1,
                attempt_id: "att-1".into(),
                worker_queue: "default".into(),
                dispatch_id: format!("dispatch:{task}"),
            }));
            fold.fold_event(&event(OrchestrationEventData::TaskStarted {
                run_id: "run-1".into(),
                task_key: task.into(),
                attempt: 1,
                attempt_id: "att-1".into(),
                worker_id: "worker-1".into(),
            }));
            fold.fold_event(&event(OrchestrationEventData::TaskFinished {
                run_id: "run-1".into(),
                task_key: task.into(),
                attempt: 1,
                attempt_id: "att-1".into(),
                worker_id: "worker-1".into(),
                outcome: TaskOutcome::Succeeded,
                materialization_id: None,
                error_message: None,
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress_json: None,
                asset_key: None,
                partition_key: None,
                code_version: None,
            }));
        }
        appended.sort_by(|left, right| left.event_id.cmp(&right.event_id));
        for fact in &appended {
            fold.fold_event(fact);
        }
        for task in ["task-1", "task-2"] {
            assert_eq!(
                fold.tasks[&("run-1".to_string(), task.to_string())].output_visibility_state,
                Some(OutputVisibilityState::Visible),
                "{task}"
            );
        }
    }

    /// IDs minted above one floor are strictly above it and draw fresh random
    /// bits, so independent callers do not mint the same ID; a floor with no
    /// random headroom moves to the next millisecond.
    #[test]
    fn ids_minted_above_one_floor_are_distinct() {
        let floor = ulid::Ulid::from_parts(1_800_000_000_000, 5);
        let minted: std::collections::BTreeSet<_> =
            (0..64).map(|_| fresh_ulid_above(floor)).collect();
        assert_eq!(minted.len(), 64);
        assert!(minted.iter().all(|id| *id > floor));
        assert!(
            minted
                .iter()
                .all(|id| id.timestamp_ms() == floor.timestamp_ms())
        );

        let full = ulid::Ulid::from_parts(1_800_000_000_000, (1 << 80) - 1);
        let next = fresh_ulid_above(full);
        assert!(next > full);
        assert_eq!(next.timestamp_ms(), full.timestamp_ms() + 1);
    }

    /// A minted fact whose ID the ledger reports as already taken by another
    /// payload is minted again above the same floor and appended.
    #[tokio::test]
    async fn a_minted_fact_whose_id_is_taken_is_minted_again() {
        let ledger = Arc::new(MockLedger::colliding_writes(1));
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(Arc::new(MockPublicationVerifier::default()));
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", succeeded_attempt(true, "SUCCEEDED"));
        lookup.set_current(
            "task-1",
            BoundPublication::Bound(Box::new(publication_descriptor())),
        );
        let floor = ulid::Ulid::from_parts(1 << 46, 7).to_string();
        lookup.causal_floor = Some(floor.clone());
        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            completion_with(publication_descriptor()),
            &lookup,
        )
        .await;
        assert!(matches!(result, CallbackResult::Ok(_)), "{result:?}");
        let taken = ledger.taken.lock().expect("taken").clone();
        assert_eq!(taken.len(), 1);
        let events = ledger.events.lock().expect("events");
        assert_eq!(events.len(), 2, "the claim, minted again, and its verdict");
        assert_ne!(events[0].event_id, taken[0]);
        assert!(events[0].event_id > floor);
        assert!(events[1].event_id > events[0].event_id);
    }

    fn completion_with(publication: PublicationDescriptor) -> TaskCompletedRequest {
        TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-1".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Succeeded,
            completed_at: None,
            output: Some(super::super::types::TaskOutput {
                materialization_id: None,
                row_count: None,
                byte_size: Some(4),
                output_path: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: Some(publication),
            }),
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        }
    }

    fn other_claim() -> PublicationDescriptor {
        let mut other = publication_descriptor();
        other.object_path = "outputs/other.parquet".to_string();
        other
    }

    fn verdicts(ledger: &MockLedger) -> usize {
        ledger
            .events
            .lock()
            .expect("events")
            .iter()
            .filter(|event| {
                matches!(
                    event.data,
                    OrchestrationEventData::TaskOutputVisibilityChanged {
                        visibility_state: OutputVisibilityState::Visible
                            | OutputVisibilityState::Failed,
                        ..
                    }
                )
            })
            .count()
    }

    /// A late publication that loses the binding race to another claim is
    /// refused before verification and records no verdict.
    #[tokio::test]
    async fn late_publication_that_loses_the_binding_race_conflicts_before_verification() {
        let ledger = Arc::new(MockLedger::default());
        let verifier = Arc::new(MockPublicationVerifier::default());
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(verifier.clone());
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", succeeded_attempt(true, "SUCCEEDED"));
        lookup.set_current("task-1", BoundPublication::Bound(Box::new(other_claim())));

        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            completion_with(publication_descriptor()),
            &lookup,
        )
        .await;
        let CallbackResult::Conflict(error) = result else {
            panic!("expected a conflict, got {result:?}");
        };
        assert!(error.message.contains("already bound"), "{error:?}");
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 0);
        assert_eq!(verdicts(&ledger), 0);
        assert_eq!(
            ledger.events.lock().expect("events").len(),
            1,
            "only the bind attempt"
        );

        // When this claim won, it is verified and acknowledged.
        lookup.set_current(
            "task-1",
            BoundPublication::Bound(Box::new(publication_descriptor())),
        );
        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            completion_with(publication_descriptor()),
            &lookup,
        )
        .await;
        assert!(matches!(result, CallbackResult::Ok(_)), "{result:?}");
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 1);
        assert_eq!(verdicts(&ledger), 1);

        // A binding that is not yet visible is never acknowledged.
        lookup.set_current("task-1", BoundPublication::Unbound);
        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            completion_with(publication_descriptor()),
            &lookup,
        )
        .await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "{result:?}"
        );
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 1);
    }

    /// A first completion that loses the binding race to a concurrent
    /// completion of the same attempt is refused before verification.
    #[tokio::test]
    async fn completion_that_loses_the_binding_race_conflicts_before_verification() {
        let ledger = Arc::new(MockLedger::default());
        let verifier = Arc::new(MockPublicationVerifier::default());
        let ctx = CallbackContext::new(
            Arc::clone(&ledger),
            Arc::new(MockTokenValidator::allow_all()),
            "tenant-1",
            "workspace-1",
        )
        .with_publication_verifier(verifier.clone());
        let mut lookup = MockTaskLookup::new();
        lookup.add_task("task-1", succeeded_attempt(true, "RUNNING"));
        lookup.set_current("task-1", BoundPublication::Bound(Box::new(other_claim())));

        let result = handle_task_completed(
            &ctx,
            "task-1",
            "token",
            completion_with(publication_descriptor()),
            &lookup,
        )
        .await;
        assert!(matches!(result, CallbackResult::Conflict(_)), "{result:?}");
        assert_eq!(verifier.calls.load(Ordering::SeqCst), 0);
        assert_eq!(verdicts(&ledger), 0);
    }

    #[tokio::test]
    async fn test_handle_task_completed_failure() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger.clone(), validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Failed,
            completed_at: Some(Utc::now()),
            output: None,
            error: Some(super::super::types::TaskError {
                category: super::super::types::ErrorCategory::UserCode,
                message: "KeyError: 'missing_col'".to_string(),
                stack_trace: Some("...".to_string()),
                retryable: Some(true),
            }),
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Ok(response) => {
                assert!(response.acknowledged);
                assert_eq!(response.final_state, "FAILED");
            }
            other => panic!("Expected Ok, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_task_completed_allows_partial_output_on_failure() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator::allow_all());
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );

        let request = TaskCompletedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            outcome: WorkerOutcome::Failed,
            completed_at: Some(Utc::now()),
            output: Some(super::super::types::TaskOutput {
                materialization_id: Some("mat-123".to_string()),
                row_count: Some(100),
                byte_size: Some(2048),
                output_path: None,
                delta_table: None,
                delta_version: None,
                delta_partition: None,
                output_visibility_state: None,
                published_at: None,
                publish_error: None,
                publication: None,
            }),
            error: Some(super::super::types::TaskError {
                category: super::super::types::ErrorCategory::Infrastructure,
                message: "transient failure".to_string(),
                stack_trace: None,
                retryable: None,
            }),
            metrics: None,
            cancelled_during_phase: None,
            partial_progress: None,
        };

        let result = handle_task_completed(&ctx, "task-1", "token", request, &lookup).await;

        match result {
            CallbackResult::Ok(response) => {
                assert!(response.acknowledged);
                assert_eq!(response.final_state, "FAILED");
            }
            other => panic!("Expected Ok, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_handle_task_started_invalid_token() {
        let ledger = Arc::new(MockLedger::default());
        let validator = Arc::new(MockTokenValidator { allow: false });
        let ctx = CallbackContext::new(ledger, validator, "tenant-1", "workspace-1");

        let mut lookup = MockTaskLookup::new();
        lookup.add_task(
            "task-1",
            TaskState {
                state: "RUNNING".to_string(),
                attempt: 1,
                attempt_id: "att-1".to_string(),
                run_id: "run-1".to_string(),
                task_key: "task-1".to_string(),
                asset_key: None,
                partition_key: None,
                code_version: None,
                cancel_requested: false,
                requires_visible_output: false,
            },
        );
        let request = TaskStartedRequest {
            attempt: 1,
            attempt_id: "att-1".to_string(),
            worker_id: "worker-abc".to_string(),
            traceparent: None,
            started_at: None,
        };

        let result = handle_task_started(&ctx, "task-1", "bad-token", request, &lookup).await;

        match result {
            CallbackResult::Unauthorized(err) => {
                assert_eq!(err.error, "invalid_token");
            }
            other => panic!("Expected Unauthorized, got {:?}", other),
        }
    }
}
