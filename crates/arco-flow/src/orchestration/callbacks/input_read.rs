//! Attempt-bound task input read (`GET /api/v1/tasks/{task_id}/inputs/{input_name}`).
//!
//! A worker that holds no storage credentials reads each upstream input of
//! its task through Arco. The run's accepted, frozen plan binds every input
//! name to an upstream task in the same run ([`task_inputs_for_plan`], carried
//! by the dispatch envelope, and [`task_inputs_for_state`], the same plan as
//! folded into orchestration state). Arco serves only the upstream's
//! owner-verified publication, and only after checking that the stored object
//! is still exactly the one that was verified. Nothing here writes storage,
//! appends events or changes visibility.
//!
//! The order of checks is:
//! 1. the task exists in the token's tenant and workspace (404), the token is
//!    for the current attempt (401), and that attempt is executing
//!    ([`task_input_read_authority`], 409 otherwise), exactly as for the
//!    other attempt-bound routes;
//! 2. the input name is bound in this run ([`resolve_task_input`]); a name the
//!    task's accepted plan declares but whose upstream is not in the run is
//!    422, any other name 404;
//! 3. the upstream publishes an output (422 otherwise), it succeeded with an
//!    owner-verified (`Visible`) publication (409, retryable, otherwise), the
//!    publication uses the upstream's server-minted attempt key (422 otherwise),
//!    and it fits the read limit (413);
//! 4. [`read_task_input`] re-checks the object's version, size and SHA-256
//!    against the bound descriptor while reading it in bounded ranges, and
//!    returns the bytes only when all of it matched. Any storage error or
//!    mismatch fails closed with no bytes.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bytes::{Bytes, BytesMut};
use serde_json::Value;
use sha2::{Digest, Sha256};

use arco_core::ScopedStorage;
use arco_worker_contract::{
    PublicationDescriptor, TaskInputBinding, TaskInputReadQuery, TaskInputs,
};

use super::handlers::{
    TaskState, TaskStateLookup, TaskTokenValidator, finish_callback, lookup_error,
    validate_task_token_for_attempt,
};
use super::task_output_path;
use super::types::{CallbackError, CallbackResult};
use crate::metrics::{labels as metrics_labels, names as metrics_names};
use crate::orchestration::accepted_plan::{ACCEPTED_PLAN_SHA256_LABEL, load_accepted_run_plan};
use crate::orchestration::compactor::fold::{FoldState, TaskRow, TaskState as FoldTaskState};
use crate::orchestration::events::{OutputVisibilityState, TaskDef};
use crate::planning::canonicalize_asset_key;

/// Default read cap: 4 MiB.
///
/// The route buffers and verifies the whole object before it answers, so the
/// response carries the full object in one body. The default matches the
/// task output upload cap
/// ([`DEFAULT_TASK_OUTPUT_MAX_BYTES`](super::DEFAULT_TASK_OUTPUT_MAX_BYTES)):
/// it fits the narrowest common serverless front door, whose response limit
/// is about 6 MB and which may base64-encode a binary body (4 MiB becomes
/// about 5.6 MB). Operators raise it with `ARCO_FLOW_TASK_INPUT_MAX_BYTES` as
/// far as every proxy in front of the API returns larger responses.
pub const DEFAULT_TASK_INPUT_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Largest configurable read cap: 256 MiB, the version-1 publication
/// verification limit. No larger publication can be `Visible`.
pub const MAX_TASK_INPUT_BYTES: u64 = 256 * 1024 * 1024;

const HANDLER: &str = "task_input_read";

/// Range size for reading an input, so one storage request returns at most
/// this many bytes.
const READ_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// Builds the version-1 input bindings of `task_key` from the plan's tasks.
///
/// There is one binding per planned dependency on an upstream asset task, named
/// by the upstream's canonical asset key. Returns `None` when `task_key` is not
/// planned. A name that two upstream tasks would share is ambiguous and is not
/// bound.
#[must_use]
pub fn task_inputs_for_plan(tasks: &[TaskDef], task_key: &str) -> Option<TaskInputs> {
    let task = tasks.iter().find(|task| task.key == task_key)?;
    let asset_keys: HashMap<&str, &str> = tasks
        .iter()
        .filter_map(|task| Some((task.key.as_str(), task.asset_key.as_deref()?)))
        .collect();
    Some(bindings(task.depends_on.iter().map(|upstream| {
        (
            upstream.as_str(),
            asset_keys.get(upstream.as_str()).copied(),
        )
    })))
}

/// Builds the input bindings of `task_key` in `run_id` from folded state.
///
/// The fold creates the dependency edges from the plan's tasks when the plan
/// is created and never changes them, so this is [`task_inputs_for_plan`] for
/// the same plan. It also serves runs whose plan predates the accepted plan.
#[must_use]
pub fn task_inputs_for_state(state: &FoldState, run_id: &str, task_key: &str) -> TaskInputs {
    bindings(
        state
            .dep_satisfaction
            .values()
            .filter(|edge| edge.run_id == run_id && edge.downstream_task_key == task_key)
            .map(|edge| {
                let asset_key = state
                    .tasks
                    .get(&(run_id.to_string(), edge.upstream_task_key.clone()))
                    .and_then(|row| row.asset_key.as_deref());
                (edge.upstream_task_key.as_str(), asset_key)
            }),
    )
}

fn bindings<'a>(upstreams: impl Iterator<Item = (&'a str, Option<&'a str>)>) -> TaskInputs {
    let mut by_name: BTreeMap<String, Option<TaskInputBinding>> = BTreeMap::new();
    for (task_key, asset_key) in upstreams {
        let Some(asset_key) = asset_key else {
            continue;
        };
        let binding = TaskInputBinding {
            name: asset_key.to_string(),
            asset_key: asset_key.to_string(),
            task_key: task_key.to_string(),
        };
        by_name
            .entry(binding.name.clone())
            .and_modify(|existing| {
                if existing.as_ref() != Some(&binding) {
                    *existing = None;
                }
            })
            .or_insert(Some(binding));
    }
    TaskInputs::v1(by_name.into_values().flatten().collect())
}

/// Returns the canonical upstream asset keys an accepted task payload declares.
///
/// The payload is the frozen `{"version": 1, "manifest": ..., "asset": ...}`
/// declaration; each `asset.dependencies[].upstreamKey` is canonicalized as the
/// planner canonicalizes it. Entries that are malformed are skipped.
#[must_use]
pub fn declared_input_names(payload: &Value) -> BTreeSet<String> {
    payload
        .pointer("/asset/dependencies")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|dependency| {
            let key = dependency.get("upstreamKey")?;
            let namespace = key.get("namespace")?.as_str()?;
            let name = key.get("name")?.as_str()?;
            canonicalize_asset_key(&format!("{namespace}/{name}")).ok()
        })
        .collect()
}

/// The rule for whether an attempt may read its inputs now.
///
/// Applied after the task token has been checked against the current attempt
/// (401 otherwise):
///
/// | State | Input read |
/// |---|---|
/// | `attempt` or `attemptId` not current | 409 mismatch |
/// | `DISPATCHED`, `RUNNING` | allowed |
/// | `RETRY_WAIT` | 409 `attempt_already_completed` |
/// | `SUCCEEDED`, `FAILED`, `CANCELLED`, `SKIPPED` | 409 `task_already_terminal` |
/// | `PLANNED`, `BLOCKED`, `READY` | 409 `attempt_not_active` |
///
/// The refusals are the task output upload's for the same states, except
/// that a succeeded attempt has nothing left to read.
///
/// # Errors
///
/// Returns the refusal to send, every one a 409 conflict.
pub fn task_input_read_authority(
    state: &TaskState,
    attempt: u32,
    attempt_id: &str,
) -> Result<(), Box<CallbackError>> {
    if attempt != state.attempt {
        return Err(Box::new(CallbackError::attempt_mismatch(
            state.attempt,
            attempt,
        )));
    }
    if attempt_id != state.attempt_id {
        return Err(Box::new(CallbackError::attempt_id_mismatch(
            &state.attempt_id,
            attempt_id,
        )));
    }
    match state.state.as_str() {
        "DISPATCHED" | "RUNNING" => Ok(()),
        "RETRY_WAIT" => Err(Box::new(CallbackError::attempt_already_completed(
            &state.state,
            state.attempt,
        ))),
        terminal if state.is_terminal() => {
            Err(Box::new(CallbackError::task_already_terminal(terminal)))
        }
        other => Err(Box::new(CallbackError::attempt_not_active(other))),
    }
}

/// The executing attempt an input read was authorized for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedTaskInputRead {
    /// Run identifier from current orchestration state.
    pub run_id: String,
    /// Semantic task key from current orchestration state.
    pub task_key: String,
    /// Current attempt number.
    pub attempt: u32,
    /// Current attempt identifier.
    pub attempt_id: String,
}

/// Checks that the current attempt of a task may read its inputs.
///
/// The task must exist (404) and the task token must match the current
/// attempt scope (401, so a token for a superseded attempt fails here), as in
/// every callback. The rest is [`task_input_read_authority`].
#[tracing::instrument(
    skip(validator, task_token, lookup),
    fields(task_id = %task_id, attempt = query.attempt, attempt_id = %query.attempt_id)
)]
pub async fn authorize_task_input_read<V, L>(
    validator: &V,
    task_id: &str,
    task_token: &str,
    query: &TaskInputReadQuery,
    lookup: &L,
) -> CallbackResult<AuthorizedTaskInputRead>
where
    V: TaskTokenValidator,
    L: TaskStateLookup,
{
    if query.attempt == 0 {
        return finish_callback(
            HANDLER,
            CallbackResult::BadRequest(CallbackError::invalid_argument("attempt", "must be >= 1")),
        );
    }

    let state = match lookup.get_task_state(task_id).await {
        Ok(Some(state)) => state,
        Ok(None) => {
            return finish_callback(
                HANDLER,
                CallbackResult::NotFound(CallbackError::task_not_found(task_id)),
            );
        }
        Err(error) => return lookup_error(HANDLER, task_id, error),
    };

    if let Some(result) = validate_task_token_for_attempt(
        HANDLER,
        validator,
        task_id,
        &state,
        (state.attempt, &state.attempt_id),
        task_token,
    )
    .await
    {
        return result;
    }

    if let Err(refusal) = task_input_read_authority(&state, query.attempt, &query.attempt_id) {
        return finish_callback(HANDLER, CallbackResult::Conflict(*refusal));
    }

    CallbackResult::Ok(AuthorizedTaskInputRead {
        run_id: state.run_id,
        task_key: state.task_key,
        attempt: state.attempt,
        attempt_id: state.attempt_id,
    })
}

/// Why an input cannot be served, with the HTTP status class it maps to.
#[derive(Debug, Clone)]
pub enum TaskInputError {
    /// 404: no such input is bound to the task.
    NotFound(CallbackError),
    /// 409: the upstream output is not owner-verified yet; retryable.
    NotVisible(CallbackError, &'static str),
    /// 413: the upstream output exceeds the read limit.
    TooLarge(CallbackError),
    /// 422: the input cannot be served for this run or upstream.
    Unprocessable(CallbackError),
    /// 500: the object no longer matches its verified descriptor.
    IntegrityMismatch,
    /// 503: storage failed; retryable.
    StorageUnavailable,
    /// 503: the shared transfer pool is full; retryable.
    CapacityExhausted(CallbackError),
}

impl TaskInputError {
    /// HTTP status code of the refusal.
    #[must_use]
    pub const fn status_code(&self) -> u16 {
        match self {
            Self::NotFound(_) => 404,
            Self::NotVisible(..) => 409,
            Self::TooLarge(_) => 413,
            Self::Unprocessable(_) => 422,
            Self::IntegrityMismatch => 500,
            Self::StorageUnavailable | Self::CapacityExhausted(_) => 503,
        }
    }

    /// Records an input rejection generated outside resolution or object reading.
    pub fn record_refusal(&self) {
        record_status(self.status_code());
        if matches!(self, Self::CapacityExhausted(_)) {
            metrics::counter!(metrics_names::TASK_INPUT_CAPACITY_EXHAUSTED_TOTAL).increment(1);
        }
    }

    /// Returns the public error and, for visibility conflicts, the upstream task state.
    #[must_use]
    pub fn into_response_parts(self) -> (CallbackError, Option<&'static str>) {
        let body = match self {
            Self::NotVisible(error, upstream_state) => return (error, Some(upstream_state)),
            Self::NotFound(error)
            | Self::TooLarge(error)
            | Self::Unprocessable(error)
            | Self::CapacityExhausted(error) => error,
            Self::IntegrityMismatch => error(
                "input_integrity_mismatch",
                "The upstream output does not match its verified descriptor. Run the upstream again."
                    .to_string(),
            ),
            Self::StorageUnavailable => error(
                "input_storage_unavailable",
                "Task input storage is temporarily unavailable. Retry after the Retry-After interval."
                    .to_string(),
            ),
        };
        (body, None)
    }

    fn not_found(input_name: &str) -> Self {
        Self::NotFound(error(
            "input_not_found",
            format!(
                "No input named {input_name} is bound to this task. Input names are the upstream \
                 asset keys this task depends on in the run's plan"
            ),
        ))
    }

    fn not_in_run(input_name: &str) -> Self {
        Self::Unprocessable(error(
            "input_not_in_run",
            format!(
                "Upstream asset {input_name} is not part of this run, so its output cannot be \
                 read. Inputs are served only from upstream tasks selected in the same run: \
                 trigger the run with its upstream assets included. Reading the latest verified \
                 materialization of an upstream outside the run is not supported yet"
            ),
        ))
    }

    fn not_published(binding: &TaskInputBinding) -> Self {
        Self::Unprocessable(error(
            "input_not_published",
            format!(
                "Upstream asset {} declares no verified output (publishes_output=False), so \
                 there is nothing to read. Publish its output, or do not read it as an input",
                binding.asset_key
            ),
        ))
    }

    fn not_servable(binding: &TaskInputBinding) -> Self {
        Self::Unprocessable(error(
            "input_not_servable",
            format!(
                "Upstream asset {} published outside its attempt's server-minted output key. \
                 Publish through the task output upload route to use it as an input.",
                binding.asset_key
            ),
        ))
    }

    fn not_visible(binding: &TaskInputBinding, upstream: &TaskRow) -> Self {
        let state = fold_state_label(upstream.state);
        let visibility = match upstream.output_visibility_state {
            Some(OutputVisibilityState::Visible) => "visible",
            Some(OutputVisibilityState::Pending) | None => "pending",
            Some(OutputVisibilityState::Failed) => "unverified",
        };
        Self::NotVisible(
            error(
                "input_not_visible",
                format!(
                    "The output of upstream task {} is not owner-verified yet (task {state}, \
                     output {visibility}); retry after Retry-After",
                    binding.task_key
                ),
            ),
            state,
        )
    }

    fn too_large(binding: &TaskInputBinding, byte_size: u64, limit_bytes: u64) -> Self {
        let mut refusal = error(
            "payload_too_large",
            format!(
                "The output of upstream asset {} is {byte_size} bytes, over the input read \
                 limit of {limit_bytes} bytes; have the upstream publish a smaller output, or \
                 raise ARCO_FLOW_TASK_INPUT_MAX_BYTES on the API (at most 268435456) if every \
                 proxy in front of the API returns larger responses",
                binding.asset_key
            ),
        );
        refusal.limit_bytes = Some(limit_bytes);
        Self::TooLarge(refusal)
    }
}

fn error(code: &str, message: String) -> CallbackError {
    CallbackError {
        error: code.to_string(),
        message,
        state: None,
        expected_attempt: None,
        received_attempt: None,
        expected_attempt_id: None,
        received_attempt_id: None,
        reason: None,
        limit_bytes: None,
    }
}

const fn fold_state_label(state: FoldTaskState) -> &'static str {
    match state {
        FoldTaskState::Planned => "PLANNED",
        FoldTaskState::Blocked => "BLOCKED",
        FoldTaskState::Ready => "READY",
        FoldTaskState::Dispatched => "DISPATCHED",
        FoldTaskState::Running => "RUNNING",
        FoldTaskState::RetryWait => "RETRY_WAIT",
        FoldTaskState::Skipped => "SKIPPED",
        FoldTaskState::Cancelled => "CANCELLED",
        FoldTaskState::Failed => "FAILED",
        FoldTaskState::Succeeded => "SUCCEEDED",
    }
}

/// One bound input whose verified publication may be served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTaskInput {
    /// The binding the input name resolved to.
    pub binding: TaskInputBinding,
    /// The upstream attempt's owner-verified descriptor.
    pub publication: PublicationDescriptor,
}

/// Resolves `input_name` for an authorized attempt against current state.
///
/// `state` must be the orchestration state the attempt was authorized on.
/// The binding comes from the frozen plan's dependency edges. Only when the
/// name is not bound is the run's accepted plan read, to tell an upstream
/// that the task declares but the run did not select (422) from an unknown
/// name (404); a run without an accepted plan answers 404.
///
/// # Errors
///
/// Returns the refusal to send. A storage error while reading the accepted
/// plan fails closed.
pub async fn resolve_task_input(
    storage: &ScopedStorage,
    state: &FoldState,
    authorized: &AuthorizedTaskInputRead,
    input_name: &str,
    limit_bytes: u64,
) -> Result<ResolvedTaskInput, TaskInputError> {
    let result = resolve(storage, state, authorized, input_name, limit_bytes).await;
    // A resolved input is not an answer yet; the read records the outcome.
    if let Err(error) = &result {
        error.record_refusal();
    }
    result
}

async fn resolve(
    storage: &ScopedStorage,
    state: &FoldState,
    authorized: &AuthorizedTaskInputRead,
    input_name: &str,
    limit_bytes: u64,
) -> Result<ResolvedTaskInput, TaskInputError> {
    let inputs = task_inputs_for_state(state, &authorized.run_id, &authorized.task_key);
    let Some(binding) = inputs.binding(input_name).cloned() else {
        return Err(
            if declared_outside_run(storage, state, authorized, input_name).await? {
                TaskInputError::not_in_run(input_name)
            } else {
                TaskInputError::not_found(input_name)
            },
        );
    };
    let upstream = state
        .tasks
        .get(&(authorized.run_id.clone(), binding.task_key.clone()))
        .ok_or_else(|| TaskInputError::not_found(input_name))?;
    if !upstream.requires_visible_output {
        return Err(TaskInputError::not_published(&binding));
    }
    let publication = upstream
        .publication
        .as_ref()
        .filter(|publication| {
            upstream.state == FoldTaskState::Succeeded
                && upstream.output_visibility_state == Some(OutputVisibilityState::Visible)
                && publication
                    .owner_evidence
                    .as_ref()
                    .is_some_and(|evidence| evidence.object_version == publication.object_version)
        })
        .cloned()
        .ok_or_else(|| TaskInputError::not_visible(&binding, upstream))?;
    // Completion can verify other workspace paths. Until A-2c binds them, do not delegate
    // access to those objects to downstream workers.
    let own_key = upstream.attempt_id.as_deref().is_some_and(|attempt_id| {
        publication.object_path
            == task_output_path(
                &authorized.run_id,
                &upstream.task_key,
                upstream.attempt,
                attempt_id,
            )
    });
    if !own_key {
        return Err(TaskInputError::not_servable(&binding));
    }
    if publication.byte_size > limit_bytes {
        return Err(TaskInputError::too_large(
            &binding,
            publication.byte_size,
            limit_bytes,
        ));
    }
    Ok(ResolvedTaskInput {
        binding,
        publication,
    })
}

/// Whether the task's accepted plan declares `input_name` as an upstream.
///
/// Called only for a name the run does not bind, so a declared name names an
/// upstream that is not in the run.
async fn declared_outside_run(
    storage: &ScopedStorage,
    state: &FoldState,
    authorized: &AuthorizedTaskInputRead,
    input_name: &str,
) -> Result<bool, TaskInputError> {
    let Some(run) = state.runs.get(&authorized.run_id) else {
        return Ok(false);
    };
    let Some(sha256) = run.labels.get(ACCEPTED_PLAN_SHA256_LABEL) else {
        return Ok(false);
    };
    let plan = load_accepted_run_plan(storage, &run.run_id, &run.plan_id, sha256)
        .await
        .map_err(|error| match error {
            crate::error::Error::Core(error) => storage_read_error(&error),
            _ => TaskInputError::IntegrityMismatch,
        })?;
    Ok(plan
        .task_payloads
        .get(&authorized.task_key)
        .is_some_and(|payload| declared_input_names(payload).contains(input_name)))
}

/// Reads a resolved input's object and returns it only if it is exactly the
/// verified publication.
///
/// The object's version and size must equal the descriptor's before the read,
/// every bounded range must have the expected length, the SHA-256 of all the
/// bytes must equal the descriptor's checksum, and the version and size must
/// be unchanged after the read. The bytes are buffered (at most the read
/// limit, which [`resolve_task_input`] enforced) so that nothing is returned
/// until every check passed.
///
/// # Errors
///
/// Storage errors are retryable. Integrity mismatches are not. Neither returns bytes.
#[tracing::instrument(
    skip(storage, input),
    fields(
        upstream_task_key = %input.binding.task_key,
        byte_size = input.publication.byte_size,
    )
)]
pub async fn read_task_input(
    storage: &ScopedStorage,
    input: &ResolvedTaskInput,
) -> Result<Bytes, TaskInputError> {
    let result = read(storage, &input.publication).await;
    record_status(
        result
            .as_ref()
            .map_or_else(TaskInputError::status_code, |_| 200),
    );
    result
}

async fn read(
    storage: &ScopedStorage,
    publication: &PublicationDescriptor,
) -> Result<Bytes, TaskInputError> {
    let path = publication.object_path.as_str();
    let byte_size = publication.byte_size;
    let capacity = usize::try_from(byte_size).map_err(|_| TaskInputError::IntegrityMismatch)?;
    let before = storage
        .head_raw(path)
        .await
        .map_err(|error| storage_read_error(&error))?
        .ok_or(TaskInputError::IntegrityMismatch)?;
    if before.version != publication.object_version || before.size != byte_size {
        return Err(TaskInputError::IntegrityMismatch);
    }

    let mut hasher = Sha256::new();
    let mut buffer = BytesMut::with_capacity(capacity);
    let mut offset = 0_u64;
    while offset < byte_size {
        let end = offset.saturating_add(READ_CHUNK_BYTES).min(byte_size);
        let chunk = storage
            .get_range_with_ownership(path, offset..end)
            .await
            .map_err(|error| storage_read_error(&error))?;
        if chunk.bytes.len() as u64 != end - offset {
            return Err(TaskInputError::IntegrityMismatch);
        }
        hasher.update(&chunk.bytes);
        buffer.extend_from_slice(&chunk.bytes);
        offset = end;
    }
    if hex::encode(hasher.finalize()) != publication.checksum_sha256 {
        return Err(TaskInputError::IntegrityMismatch);
    }

    let after = storage
        .head_raw(path)
        .await
        .map_err(|error| storage_read_error(&error))?
        .ok_or(TaskInputError::IntegrityMismatch)?;
    if after.version != before.version || after.size != before.size {
        return Err(TaskInputError::IntegrityMismatch);
    }
    Ok(buffer.freeze())
}

fn storage_read_error(error: &arco_core::Error) -> TaskInputError {
    if matches!(
        error,
        arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }
    ) {
        TaskInputError::IntegrityMismatch
    } else {
        tracing::warn!(error = %error, "task input storage read failed");
        TaskInputError::StorageUnavailable
    }
}

fn record_status(status: u16) {
    let label = status.to_string();
    metrics::counter!(
        metrics_names::ORCH_CALLBACKS_TOTAL,
        metrics_labels::HANDLER => HANDLER.to_string(),
        metrics_labels::RESULT => label.clone(),
    )
    .increment(1);
    if status >= 400 {
        metrics::counter!(
            metrics_names::ORCH_CALLBACK_ERRORS_TOTAL,
            metrics_labels::HANDLER => HANDLER.to_string(),
            metrics_labels::RESULT => label,
        )
        .increment(1);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use arco_core::{MemoryBackend, StorageBackend, WritePrecondition};
    use arco_worker_contract::TASK_INPUTS_VERSION;
    use chrono::Utc;
    use serde_json::json;

    use super::*;
    use crate::orchestration::compactor::fold::FoldState;
    use crate::orchestration::events::{OrchestrationEvent, OrchestrationEventData};

    fn task_def(key: &str, depends_on: &[&str], asset: bool) -> TaskDef {
        TaskDef {
            key: key.to_string(),
            depends_on: depends_on.iter().map(ToString::to_string).collect(),
            asset_key: asset.then(|| key.to_string()),
            partition_key: None,
            max_attempts: 3,
            heartbeat_timeout_sec: 300,
            requires_visible_output: true,
        }
    }

    fn binding(name: &str) -> TaskInputBinding {
        TaskInputBinding {
            name: name.to_string(),
            asset_key: name.to_string(),
            task_key: name.to_string(),
        }
    }

    fn plan() -> Vec<TaskDef> {
        vec![
            task_def("raw.orders", &[], true),
            task_def("raw.customers", &[], true),
            task_def("materialize", &[], false),
            task_def(
                "mart.joined",
                &["raw.orders", "raw.customers", "materialize"],
                true,
            ),
        ]
    }

    #[test]
    fn plan_binds_each_upstream_asset_by_its_canonical_key() {
        let inputs = task_inputs_for_plan(&plan(), "mart.joined").expect("planned");
        assert_eq!(inputs.version, TASK_INPUTS_VERSION);
        // Sorted by name; the non-asset upstream is not an input.
        assert_eq!(
            inputs.bindings,
            vec![binding("raw.customers"), binding("raw.orders")]
        );
        assert!(
            task_inputs_for_plan(&plan(), "raw.orders")
                .expect("planned")
                .bindings
                .is_empty()
        );
        assert_eq!(task_inputs_for_plan(&plan(), "not.planned"), None);
    }

    #[test]
    fn a_name_two_upstream_tasks_share_is_not_bound() {
        let mut tasks = plan();
        let mut alias = task_def("raw.orders.copy", &[], true);
        alias.asset_key = Some("raw.orders".to_string());
        tasks.push(alias);
        tasks.push(task_def(
            "mart.ambiguous",
            &["raw.orders", "raw.orders.copy"],
            true,
        ));
        let inputs = task_inputs_for_plan(&tasks, "mart.ambiguous").expect("planned");
        assert!(inputs.bindings.is_empty(), "{inputs:?}");
    }

    #[test]
    fn folded_state_binds_exactly_what_the_plan_binds() {
        let mut state = FoldState::new();
        let event = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::PlanCreated {
                run_id: "run-1".to_string(),
                plan_id: "plan-1".to_string(),
                tasks: plan(),
            },
        );
        state.fold_event(&event);
        for task in plan() {
            assert_eq!(
                Some(task_inputs_for_state(&state, "run-1", &task.key)),
                task_inputs_for_plan(&plan(), &task.key),
                "{}",
                task.key
            );
        }
        assert!(
            task_inputs_for_state(&state, "run-2", "mart.joined")
                .bindings
                .is_empty()
        );
    }

    #[test]
    fn declared_inputs_are_the_canonical_upstream_keys_of_the_payload() {
        let payload = json!({
            "version": 1,
            "asset": {
                "dependencies": [
                    {"upstreamKey": {"namespace": "raw", "name": "orders"}, "parameterName": "orders"},
                    {"upstreamKey": {"namespace": "raw", "name": "customers"}},
                    {"upstreamKey": {"namespace": "Not Valid", "name": "x"}},
                    {"parameterName": "missing_key"},
                ],
            },
        });
        assert_eq!(
            declared_input_names(&payload),
            BTreeSet::from(["raw.customers".to_string(), "raw.orders".to_string()])
        );
        assert!(declared_input_names(&json!({"version": 1})).is_empty());
    }

    fn task_state(state: &str) -> TaskState {
        TaskState {
            state: state.to_string(),
            attempt: 2,
            attempt_id: "att-2".to_string(),
            run_id: "run-1".to_string(),
            task_key: "mart.joined".to_string(),
            asset_key: Some("mart.joined".to_string()),
            partition_key: None,
            code_version: None,
            cancel_requested: false,
            requires_visible_output: true,
        }
    }

    #[test]
    fn only_the_current_executing_attempt_may_read_inputs() {
        for state in ["DISPATCHED", "RUNNING"] {
            assert!(task_input_read_authority(&task_state(state), 2, "att-2").is_ok());
        }
        let refusal = |state: &str, attempt: u32, attempt_id: &str| {
            task_input_read_authority(&task_state(state), attempt, attempt_id)
                .expect_err("refused")
                .error
        };
        assert_eq!(refusal("RUNNING", 1, "att-2"), "attempt_mismatch");
        assert_eq!(refusal("RUNNING", 2, "att-1"), "attempt_id_mismatch");
        assert_eq!(
            refusal("RETRY_WAIT", 2, "att-2"),
            "attempt_already_completed"
        );
        for terminal in ["SUCCEEDED", "FAILED", "CANCELLED", "SKIPPED"] {
            assert_eq!(refusal(terminal, 2, "att-2"), "task_already_terminal");
        }
        for idle in ["PLANNED", "BLOCKED", "READY"] {
            assert_eq!(refusal(idle, 2, "att-2"), "attempt_not_active");
        }
    }

    async fn stored_input(bytes: &'static [u8]) -> (ScopedStorage, ResolvedTaskInput) {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("storage");
        let path = "outputs/run-1/raw.orders/attempt-1-att-1/part-00000.parquet";
        storage
            .put_raw(
                path,
                Bytes::from_static(bytes),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("put");
        let meta = storage.head_raw(path).await.expect("head").expect("meta");
        let mut publication = PublicationDescriptor::parquet_v1(
            path,
            meta.version.clone(),
            hex::encode(Sha256::digest(bytes)),
            bytes.len() as u64,
        );
        publication.owner_evidence = Some(arco_worker_contract::PublicationOwnerEvidence {
            verified_at: Utc::now(),
            object_version: meta.version,
            etag: None,
        });
        (
            storage,
            ResolvedTaskInput {
                binding: binding("raw.orders"),
                publication,
            },
        )
    }

    const BODY: &[u8] = b"PAR1-twenty-bytes-PAR1";

    #[test]
    fn only_capacity_refusals_increment_the_capacity_counter() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            TaskInputError::StorageUnavailable.record_refusal();
            TaskInputError::CapacityExhausted(CallbackError::input_read_capacity_exhausted(1))
                .record_refusal();
        });
        assert!(handle.render().contains(&format!(
            "{} 1",
            metrics_names::TASK_INPUT_CAPACITY_EXHAUSTED_TOTAL
        )));
    }

    #[tokio::test]
    async fn read_returns_exactly_the_verified_bytes() {
        let (storage, input) = stored_input(BODY).await;
        let bytes = read_task_input(&storage, &input).await.expect("read");
        assert_eq!(bytes.as_ref(), BODY);
    }

    #[tokio::test]
    async fn read_fails_closed_on_any_identity_mismatch() {
        let (storage, input) = stored_input(BODY).await;

        let mut wrong_checksum = input.clone();
        wrong_checksum.publication.checksum_sha256 = "0".repeat(64);
        let mut wrong_version = input.clone();
        wrong_version.publication.object_version = "another-version".to_string();
        let mut wrong_size = input.clone();
        wrong_size.publication.byte_size += 1;
        let mut missing = input.clone();
        missing.publication.object_path =
            "outputs/run-1/raw.orders/attempt-9-att-9/part-00000.parquet".to_string();

        for (name, candidate) in [
            ("checksum", wrong_checksum),
            ("version", wrong_version),
            ("size", wrong_size),
            ("missing object", missing),
        ] {
            let error = read_task_input(&storage, &candidate).await.expect_err(name);
            assert!(
                matches!(error, TaskInputError::IntegrityMismatch),
                "{name}: {error:?}"
            );
            assert_eq!(error.status_code(), 500, "{name}");
        }

        // The object is replaced after verification: a new version.
        storage
            .put_raw(
                &input.publication.object_path,
                Bytes::from_static(b"PAR1-other-bytes-PAR1"),
                WritePrecondition::None,
            )
            .await
            .expect("overwrite");
        assert!(matches!(
            read_task_input(&storage, &input).await,
            Err(TaskInputError::IntegrityMismatch)
        ));
    }
}
