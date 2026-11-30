//! Attempt-bound task output upload (`PUT /api/v1/tasks/{task_id}/output`).
//!
//! A worker that holds no storage credentials hands its single Parquet output
//! to Arco. Arco chooses the object key from the authenticated attempt scope,
//! writes the bytes create-only through the workspace storage adapter, and
//! returns a version-1 publication descriptor carrying the adapter's own
//! object version. The worker sends that descriptor unchanged in its
//! completion callback, where the existing owner verifier checks it exactly
//! like any other publication claim. Nothing here mints owner evidence or
//! marks an output visible.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use sha2::{Digest, Sha256};

use arco_core::{ObjectMeta, ScopedStorage, WritePrecondition, WriteResult};
use arco_worker_contract::{
    PublicationDescriptor, TaskOutputUploadQuery, TaskOutputUploadResponse,
};

use super::handlers::{
    TaskState, TaskStateLookup, TaskTokenValidator, finish_callback, lookup_error,
    validate_task_token_for_state,
};
use super::types::{CallbackError, CallbackResult};

/// Key prefix of the attempt-bound task output family under the workspace root.
pub const TASK_OUTPUT_PREFIX: &str = "outputs/";

/// Object name of the single Parquet output one attempt may upload.
pub const TASK_OUTPUT_OBJECT_NAME: &str = "part-00000.parquet";

/// Default upload cap: 4 MiB.
///
/// The default fits behind the narrowest common serverless front door: a
/// synchronous function invocation that accepts about 6 MB per request, where
/// a binary body is often base64-encoded into the invocation event and grows
/// by 4/3 (4 MiB becomes about 5.6 MB). It is also below the 10 MB of common
/// API gateways and the 32 MiB of HTTP/1 container ingress. Operators raise
/// it with `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES` when their front door allows.
/// The route buffers the whole body before its create-only write, so the cap
/// also bounds per-request memory: an API process holds roughly at most
/// `(cap + 8 MiB) x concurrent uploads` (the body plus one comparison range),
/// before adapter and buffer overheads.
pub const DEFAULT_TASK_OUTPUT_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Largest configurable upload cap: 256 MiB, the version-1 publication
/// verification limit. A larger object could be stored but never verified.
pub const MAX_TASK_OUTPUT_BYTES: u64 = 256 * 1024 * 1024;

/// Default bound on concurrent task output uploads per API process.
pub const DEFAULT_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS: usize = 8;

/// Largest configurable bound on concurrent task output uploads per process.
pub const MAX_TASK_OUTPUT_CONCURRENT_UPLOADS: usize = 1024;

const HANDLER: &str = "task_output_upload";
const PARQUET_MAGIC: &[u8; 4] = b"PAR1";
const MIN_PARQUET_BYTES: usize = 12;
/// Range size for hashing an existing object during a duplicate check, so the
/// comparison holds at most one chunk of it in memory.
const COMPARE_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// Returns the scope-relative key Arco assigns to one attempt's task output.
///
/// The key is a pure function of the attempt scope taken from current
/// orchestration state after the task token was checked, so a worker cannot
/// choose where its bytes land. Every key is canonical (see
/// [`is_canonical_object_path`]): an identifier that is not a canonical path
/// segment, or that starts with `@`, is encoded injectively as
/// `@<base64url>`.
#[must_use]
pub fn task_output_path(run_id: &str, task_key: &str, attempt: u32, attempt_id: &str) -> String {
    let run = key_segment(run_id);
    let task = key_segment(task_key);
    let attempt_id = key_segment(attempt_id);
    format!("outputs/{run}/{task}/attempt-{attempt}-{attempt_id}/part-00000.parquet")
}

fn key_segment(value: &str) -> String {
    if is_canonical_segment(value) && !value.starts_with(KEY_ESCAPE) {
        value.to_string()
    } else {
        format!("{KEY_ESCAPE}{}", URL_SAFE_NO_PAD.encode(value.as_bytes()))
    }
}

/// Marks an encoded key segment. It is canonical and is never the first
/// byte of a segment kept as-is, so the encoding is injective.
const KEY_ESCAPE: char = '@';

/// The object key the object-store storage adapter resolves `path` to.
///
/// `ObjectStoreBackend` converts every scope-relative path with
/// `object_store::path::Path::from`, from the locked `object_store` 0.11.2. That
/// conversion splits on `/`, drops empty segments, turns `.` and `..` segments
/// into `%2E` and `%2E%2E`, and percent-encodes control bytes, non-ASCII bytes
/// and a fixed set of reserved characters. This function is that conversion,
/// called directly, so it cannot drift from the adapter.
#[must_use]
pub fn object_store_resolved_path(path: &str) -> String {
    object_store::path::Path::from(path).as_ref().to_string()
}

/// Whether `path` is canonical: non-empty, and resolved by the locked
/// object-store conversion ([`object_store_resolved_path`]) to exactly itself.
///
/// A canonical path has no empty, `.` or `..` segments (so no leading,
/// trailing or doubled `/`), and no byte that conversion rewrites. That
/// matches the locked `object_store` conversion only. Provider-specific
/// behaviour beyond it, such as case-folding stores or filesystems that trim
/// trailing spaces, is not established by the in-memory tests. The reserved
/// task output shape is therefore matched without regard to ASCII case as a
/// precaution. Task output keys are always canonical.
#[must_use]
pub fn is_canonical_object_path(path: &str) -> bool {
    !path.is_empty() && object_store::path::Path::from(path).as_ref() == path
}

fn is_canonical_segment(segment: &str) -> bool {
    !segment.contains('/') && is_canonical_object_path(segment)
}

/// Why an attempt may still publish an output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationAuthority {
    /// The attempt is dispatched or running. Its successful completion binds
    /// the descriptor.
    ActiveAttempt,
    /// The same attempt already succeeded without a publication. A completion
    /// replay of that attempt binds the descriptor (late publication).
    LatePublication,
    /// The same attempt already succeeded with a publication at its own task
    /// output key. Only an identical re-upload is allowed; it yields the same
    /// immutable claim (owner evidence is not echoed), which a completion
    /// replay accepts.
    BoundReplay,
}

/// The rule for whether an attempt may publish a task output now.
///
/// Applied after the task token has been checked against the current attempt
/// (401 otherwise), it matches the completion callback's acceptance of a
/// successful completion carrying `candidate`, a canonical descriptor for this
/// attempt's own task output key. `candidate` is `None` before the bytes are
/// stored, when the question is whether any such descriptor could be
/// accepted.
///
/// | State | Upload | Completion with the descriptor |
/// |---|---|---|
/// | `attempt` or `attemptId` not current | 409 mismatch | 409 mismatch |
/// | `DISPATCHED`, `RUNNING` | allowed | accepted |
/// | `SUCCEEDED`, nothing bound | allowed (late publication) | accepted |
/// | `SUCCEEDED`, same claim bound at this key | allowed (replay) | accepted |
/// | `SUCCEEDED`, another claim bound | 409 `publication_already_bound` | 409 |
/// | `FAILED`, `CANCELLED`, `SKIPPED` | 409 `task_already_terminal` | 409 `task_already_terminal` |
/// | `RETRY_WAIT` | 409 `attempt_already_completed` | recorded |
/// | `PLANNED`, `BLOCKED`, `READY` | 409 `attempt_not_active` | recorded |
///
/// The last two rows are a deliberate subset. In `RETRY_WAIT` the attempt has
/// already reported its result: the started callback refuses it, and whether
/// a second completion is folded depends on the retry profile (the Rivers
/// profile ignores it; the legacy fold would overwrite the recorded failure).
/// A task that is not dispatched or running has no executing attempt to
/// produce an output. Uploads for either could only race a retry, so they are
/// refused.
///
/// A pending cancellation does not stop a running attempt from publishing,
/// just as its successful completion is still accepted.
///
/// # Errors
///
/// Returns the refusal to send, every one a 409 conflict.
pub fn task_output_publication_authority(
    state: &TaskState,
    attempt: u32,
    attempt_id: &str,
    bound_publication: Option<&PublicationDescriptor>,
    candidate: Option<&PublicationDescriptor>,
) -> Result<PublicationAuthority, Box<CallbackError>> {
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
        "DISPATCHED" | "RUNNING" => Ok(PublicationAuthority::ActiveAttempt),
        "SUCCEEDED" => {
            bound_publication.map_or(Ok(PublicationAuthority::LatePublication), |bound| {
                let own_key = task_output_path(
                    &state.run_id,
                    &state.task_key,
                    state.attempt,
                    &state.attempt_id,
                );
                let replay = bound.object_path == own_key
                    && candidate.is_none_or(|candidate| candidate.same_immutable_claim(bound));
                if replay {
                    Ok(PublicationAuthority::BoundReplay)
                } else {
                    Err(Box::new(CallbackError::publication_already_bound()))
                }
            })
        }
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

/// Refuses a publication path the completion callback must not bind.
///
/// Only paths that the object-store adapter resolves into the reserved task
/// output shape, `outputs/{run}/{task}/attempt-*/part-*.parquet` (fixed
/// literals matched without regard to ASCII case), are constrained. Such a
/// path must be written exactly as the completing attempt's own key:
/// - a non-canonical spelling ([`is_canonical_object_path`]) is a 400, since
///   it aliases a key of the family;
/// - any other key of the family is a 409.
///
/// Every other path gets no new check and keeps the completion callback's
/// existing behaviour, so publications outside the family are accepted
/// exactly as before.
#[must_use]
pub fn publication_path_refusal<T>(
    publication: &PublicationDescriptor,
    state: &TaskState,
) -> Option<CallbackResult<T>> {
    if !resolves_into_task_output_family(&publication.object_path) {
        return None;
    }
    if !is_canonical_object_path(&publication.object_path) {
        return Some(CallbackResult::BadRequest(CallbackError::invalid_argument(
            "output.publication.objectPath",
            "resolves into the reserved task output keys but is not written canonically",
        )));
    }
    if publication_names_another_attempt(publication, state) {
        return Some(CallbackResult::Conflict(CallbackError::invalid_argument(
            "output.publication.objectPath",
            "names another attempt's task output",
        )));
    }
    None
}

/// Whether the object-store adapter resolves `path` into the reserved task
/// output shape.
fn resolves_into_task_output_family(path: &str) -> bool {
    is_task_output_key(&object_store_resolved_path(path))
}

/// Whether `publication` resolves into the reserved task output shape but
/// is not written exactly as the completing attempt's own key.
///
/// Keys of this shape are reserved for the upload route, which writes each
/// at the key of the attempt that uploaded it. Refusing every other spelling
/// or key of the shape at completion means an object left behind by an
/// attempt that can no longer publish is never bound by another attempt.
/// This is a family-specific binding; general path binding for every
/// publication is deferred (A-2c).
#[must_use]
pub fn publication_names_another_attempt(
    publication: &PublicationDescriptor,
    state: &TaskState,
) -> bool {
    resolves_into_task_output_family(&publication.object_path)
        && publication.object_path
            != task_output_path(
                &state.run_id,
                &state.task_key,
                state.attempt,
                &state.attempt_id,
            )
}

/// Whether `path` has the reserved task output key shape,
/// `outputs/{run}/{task}/attempt-*/part-*.parquet`, compared without regard
/// to ASCII case so that a case-folding store cannot alias it.
fn is_task_output_key(path: &str) -> bool {
    let path = path.to_ascii_lowercase();
    let Some(rest) = path.strip_prefix(TASK_OUTPUT_PREFIX) else {
        return false;
    };
    let segments: Vec<&str> = rest.split('/').collect();
    matches!(
        segments.as_slice(),
        [run, task, attempt, object]
            if !run.is_empty()
                && !task.is_empty()
                && attempt.starts_with("attempt-")
                && object.starts_with("part-")
                && object.ends_with(".parquet")
    )
}

/// The current attempt an upload was authorized for, and the key it writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedTaskOutput {
    /// Run identifier from current orchestration state.
    pub run_id: String,
    /// Semantic task key from current orchestration state.
    pub task_key: String,
    /// Current attempt number.
    pub attempt: u32,
    /// Current attempt identifier.
    pub attempt_id: String,
    /// Server-chosen, scope-relative object key.
    pub object_path: String,
    /// Why the attempt may publish.
    pub authority: PublicationAuthority,
}

/// Checks that a task output upload may publish for the current attempt.
///
/// The task must exist (404) and the task token must match the current
/// attempt scope (401, so a token for a superseded attempt fails here), as in
/// every callback. The rest is [`task_output_publication_authority`], with
/// `candidate` the stored object's descriptor once it exists.
#[tracing::instrument(
    skip(validator, task_token, lookup),
    fields(task_id = %task_id, attempt = query.attempt, attempt_id = %query.attempt_id)
)]
pub async fn authorize_task_output_upload<V, L>(
    validator: &V,
    task_id: &str,
    task_token: &str,
    query: &TaskOutputUploadQuery,
    lookup: &L,
    candidate: Option<&PublicationDescriptor>,
) -> CallbackResult<AuthorizedTaskOutput>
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

    if let Some(result) = validate_task_token_for_state(
        HANDLER,
        validator,
        task_id,
        &state,
        state.attempt,
        task_token,
    )
    .await
    {
        return result;
    }

    // Only a succeeded attempt's binding matters to the rule; skip the read
    // for every other state.
    let bound_publication = if state.state == "SUCCEEDED" {
        match lookup.get_task_publication(task_id).await {
            Ok(bound) => bound,
            Err(error) => return lookup_error(HANDLER, task_id, error),
        }
    } else {
        None
    };

    let authority = match task_output_publication_authority(
        &state,
        query.attempt,
        &query.attempt_id,
        bound_publication.as_ref(),
        candidate,
    ) {
        Ok(authority) => authority,
        Err(refusal) => return finish_callback(HANDLER, CallbackResult::Conflict(*refusal)),
    };

    let object_path = task_output_path(
        &state.run_id,
        &state.task_key,
        state.attempt,
        &state.attempt_id,
    );
    CallbackResult::Ok(AuthorizedTaskOutput {
        run_id: state.run_id,
        task_key: state.task_key,
        attempt: state.attempt,
        attempt_id: state.attempt_id,
        object_path,
        authority,
    })
}

/// A validated task output body and its identity, ready for the write.
#[derive(Debug, Clone)]
pub struct PreparedTaskOutput {
    body: Bytes,
    byte_size: u64,
    checksum_sha256: String,
}

impl PreparedTaskOutput {
    /// Exact size of the body in bytes.
    #[must_use]
    pub const fn byte_size(&self) -> u64 {
        self.byte_size
    }

    /// Lowercase hex SHA-256 of the body.
    #[must_use]
    pub fn checksum_sha256(&self) -> &str {
        &self.checksum_sha256
    }
}

/// Validates an upload body and computes its identity.
///
/// The body must be one Parquet file (leading and trailing `PAR1`) within the
/// version-1 size limit. Routes call this before the final attempt check, so
/// hashing does not widen the window between that check and the write.
pub fn prepare_task_output(body: Bytes) -> CallbackResult<PreparedTaskOutput> {
    if let Some(reason) = invalid_parquet_body(&body) {
        return finish_callback(
            HANDLER,
            CallbackResult::BadRequest(CallbackError::invalid_argument("body", reason)),
        );
    }
    CallbackResult::Ok(PreparedTaskOutput {
        byte_size: body.len() as u64,
        checksum_sha256: hex::encode(Sha256::digest(&body)),
        body,
    })
}

/// Stores one authorized attempt's Parquet output and describes it.
///
/// `authorized` must come from [`authorize_task_output_upload`] on state
/// loaded after the body was read, immediately before this call, and the
/// caller must check again after this returns and withhold the descriptor if
/// [`task_output_publication_authority`] no longer holds. An object stored
/// for an attempt that lost its authority meanwhile is then never handed out,
/// cannot be bound by any other attempt, and is an orphan for the output
/// family's collection (issue #532).
///
/// The write is create-only. When the key already holds an object, an
/// identical byte sequence (same size and SHA-256, hashed in bounded ranges)
/// is answered with the same descriptor and `created: false`; different bytes
/// are a 409 conflict. Every storage error, and metadata that disagrees with
/// the bytes or changes while they are compared, fails closed as an internal
/// error with no descriptor.
#[tracing::instrument(
    skip(storage, authorized, prepared),
    fields(
        run_id = %authorized.run_id,
        task_key = %authorized.task_key,
        attempt = authorized.attempt,
        byte_size = prepared.byte_size,
    )
)]
pub async fn store_task_output(
    storage: &ScopedStorage,
    authorized: &AuthorizedTaskOutput,
    prepared: PreparedTaskOutput,
) -> CallbackResult<TaskOutputUploadResponse> {
    let result = store(storage, authorized, prepared).await;
    finish_callback(HANDLER, result)
}

async fn store(
    storage: &ScopedStorage,
    authorized: &AuthorizedTaskOutput,
    prepared: PreparedTaskOutput,
) -> CallbackResult<TaskOutputUploadResponse> {
    let PreparedTaskOutput {
        body,
        byte_size,
        checksum_sha256,
    } = prepared;
    let path = authorized.object_path.as_str();

    let (created, meta) = match storage
        .put_raw(path, body, WritePrecondition::DoesNotExist)
        .await
    {
        Ok(WriteResult::Success { .. }) => match written_output_meta(storage, path).await {
            Ok(meta) => (true, meta),
            Err(message) => return CallbackResult::InternalError(message),
        },
        Ok(WriteResult::PreconditionFailed { .. }) => {
            match stored_output_matches(storage, path, byte_size, &checksum_sha256).await {
                Ok(Some(meta)) => (false, meta),
                Ok(None) => return CallbackResult::Conflict(CallbackError::output_conflict()),
                Err(message) => return CallbackResult::InternalError(message),
            }
        }
        Err(error) => {
            return CallbackResult::InternalError(format!("task output write failed: {error}"));
        }
    };
    if meta.size != byte_size || meta.version.is_empty() {
        return CallbackResult::InternalError(
            "task output metadata does not match the uploaded bytes".to_string(),
        );
    }

    CallbackResult::Ok(TaskOutputUploadResponse {
        created,
        publication: PublicationDescriptor::parquet_v1(
            path,
            meta.version,
            checksum_sha256,
            byte_size,
        ),
    })
}

async fn written_output_meta(storage: &ScopedStorage, path: &str) -> Result<ObjectMeta, String> {
    storage
        .head_raw(path)
        .await
        .map_err(|error| format!("task output metadata read failed: {error}"))?
        .ok_or_else(|| "task output metadata is unavailable after the write".to_string())
}

/// Compares the object already stored at `path` with the uploaded bytes.
///
/// Returns the object's metadata when it holds exactly the uploaded bytes and
/// `None` for a definite mismatch. The object is hashed in bounded ranges, and
/// its version must be the same before and after the comparison, so the
/// returned version names the bytes that were compared. The family is
/// create-only and no Arco component overwrites it, so a changed version is
/// unexpected; it fails closed like a missing object or any read error.
async fn stored_output_matches(
    storage: &ScopedStorage,
    path: &str,
    byte_size: u64,
    checksum_sha256: &str,
) -> Result<Option<ObjectMeta>, String> {
    let before = storage
        .head_raw(path)
        .await
        .map_err(|error| format!("existing task output metadata read failed: {error}"))?
        .ok_or_else(|| "existing task output is unavailable after a create conflict".to_string())?;
    if before.size != byte_size {
        return Ok(None);
    }
    let mut hasher = Sha256::new();
    let mut offset = 0_u64;
    while offset < byte_size {
        let end = offset.saturating_add(COMPARE_CHUNK_BYTES).min(byte_size);
        let chunk = storage
            .get_range_with_ownership(path, offset..end)
            .await
            .map_err(|error| format!("existing task output read failed: {error}"))?;
        if chunk.bytes.len() as u64 != end - offset {
            return Err("existing task output changed while it was read".to_string());
        }
        hasher.update(&chunk.bytes);
        offset = end;
    }
    let after = storage
        .head_raw(path)
        .await
        .map_err(|error| format!("existing task output metadata read failed: {error}"))?
        .ok_or_else(|| "existing task output disappeared while it was read".to_string())?;
    if after.version != before.version || after.size != before.size {
        return Err("existing task output changed while it was read".to_string());
    }
    Ok((hex::encode(hasher.finalize()) == checksum_sha256).then_some(after))
}

/// Returns why `body` cannot be a task output, if it cannot.
fn invalid_parquet_body(body: &[u8]) -> Option<&'static str> {
    if body.is_empty() {
        return Some("the task output must be one non-empty Parquet file");
    }
    if body.len() as u64 > MAX_TASK_OUTPUT_BYTES {
        return Some("the task output exceeds the version-1 publication size limit");
    }
    if body.len() < MIN_PARQUET_BYTES
        || !body.starts_with(PARQUET_MAGIC)
        || !body.ends_with(PARQUET_MAGIC)
    {
        return Some("the task output must be a Parquet file (PAR1 header and footer)");
    }
    None
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use arco_core::{Error as CoreError, MemoryBackend, ObjectMeta, StorageBackend};
    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use async_trait::async_trait;
    use parquet::arrow::ArrowWriter;

    use super::super::handlers::TaskState;
    use super::super::publication::{PublicationVerifier, ScopedStoragePublicationVerifier};
    use super::*;

    const TASK_ID: &str = "ct1_task";

    fn parquet_bytes(values: &[i64]) -> Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values.to_vec()))],
        )
        .expect("batch");
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");
        Bytes::from(bytes)
    }

    fn task_state(state: &str) -> TaskState {
        TaskState {
            state: state.to_string(),
            attempt: 2,
            attempt_id: "att-2".to_string(),
            run_id: "run-1".to_string(),
            task_key: "analytics.daily".to_string(),
            asset_key: Some("analytics.daily".to_string()),
            partition_key: None,
            code_version: None,
            cancel_requested: false,
            requires_visible_output: true,
        }
    }

    struct Lookup {
        tasks: HashMap<String, TaskState>,
        publication: Option<PublicationDescriptor>,
        fail: bool,
    }

    impl Lookup {
        fn with(state: TaskState) -> Self {
            Self {
                tasks: HashMap::from([(TASK_ID.to_string(), state)]),
                publication: None,
                fail: false,
            }
        }

        fn bound(mut self, publication: PublicationDescriptor) -> Self {
            self.publication = Some(publication);
            self
        }
    }

    impl TaskStateLookup for Lookup {
        async fn get_task_state(&self, task_id: &str) -> Result<Option<TaskState>, String> {
            if self.fail {
                return Err("state unavailable".to_string());
            }
            Ok(self.tasks.get(task_id).cloned())
        }

        async fn get_task_publication(
            &self,
            _task_id: &str,
        ) -> Result<Option<PublicationDescriptor>, String> {
            Ok(self.publication.clone())
        }
    }

    /// Accepts only a token scoped to the current attempt identity it is asked about.
    struct Validator {
        token_attempt_id: &'static str,
    }

    impl TaskTokenValidator for Validator {
        async fn validate_task_token(
            &self,
            _task_id: &str,
            _run_id: &str,
            _attempt: u32,
            attempt_id: &str,
            token: &str,
        ) -> Result<(), String> {
            if token.is_empty() {
                return Err("missing token".to_string());
            }
            if attempt_id == self.token_attempt_id {
                Ok(())
            } else {
                Err("attempt_id_mismatch".to_string())
            }
        }
    }

    const VALID: Validator = Validator {
        token_attempt_id: "att-2",
    };

    fn query(attempt: u32, attempt_id: &str) -> TaskOutputUploadQuery {
        TaskOutputUploadQuery {
            attempt,
            attempt_id: attempt_id.to_string(),
        }
    }

    fn authorized() -> AuthorizedTaskOutput {
        AuthorizedTaskOutput {
            run_id: "run-1".to_string(),
            task_key: "analytics.daily".to_string(),
            attempt: 2,
            attempt_id: "att-2".to_string(),
            object_path: task_output_path("run-1", "analytics.daily", 2, "att-2"),
            authority: PublicationAuthority::ActiveAttempt,
        }
    }

    fn storage(backend: Arc<dyn StorageBackend>) -> ScopedStorage {
        ScopedStorage::new(backend, "tenant", "workspace").expect("scope")
    }

    /// Prepares `body` and stores it for the default authorized attempt.
    async fn upload(
        storage: &ScopedStorage,
        body: Bytes,
    ) -> CallbackResult<TaskOutputUploadResponse> {
        match prepare_task_output(body) {
            CallbackResult::Ok(prepared) => {
                store_task_output(storage, &authorized(), prepared).await
            }
            CallbackResult::BadRequest(error) => CallbackResult::BadRequest(error),
            other => panic!("unexpected prepare result {}", other.status_code()),
        }
    }

    #[test]
    fn output_key_is_bound_to_the_attempt_scope() {
        assert_eq!(
            task_output_path("01JRUN", "analytics.daily", 3, "att_0a1b"),
            "outputs/01JRUN/analytics.daily/attempt-3-att_0a1b/part-00000.parquet"
        );
        let encoded = task_output_path("run/../x", "..", 1, "a b%");
        assert!(encoded.starts_with(TASK_OUTPUT_PREFIX));
        assert!(encoded.ends_with(TASK_OUTPUT_OBJECT_NAME));
        ScopedStorage::validate_path(&encoded).expect("encoded key is a valid scoped path");
        assert_eq!(encoded.matches('/').count(), 4, "{encoded}");
        assert_ne!(
            task_output_path("r", "a.b", 1, "x"),
            task_output_path("r", &format!("~{}", URL_SAFE_NO_PAD.encode("a.b")), 1, "x"),
            "encoding must stay injective"
        );
    }

    #[tokio::test]
    async fn authorization_accepts_the_current_active_attempt() {
        let result = authorize_task_output_upload(
            &VALID,
            TASK_ID,
            "token",
            &query(2, "att-2"),
            &Lookup::with(task_state("RUNNING")),
            None,
        )
        .await;
        let CallbackResult::Ok(authorized) = result else {
            panic!("expected authorization, got {}", result.status_code());
        };
        assert_eq!(authorized, self::authorized());
    }

    #[tokio::test]
    async fn authorization_rejects_like_the_callbacks() {
        let running = || Lookup::with(task_state("RUNNING"));
        let cases: Vec<(&str, u16, CallbackResult<AuthorizedTaskOutput>)> = vec![
            (
                "zero attempt",
                400,
                authorize_task_output_upload(
                    &VALID,
                    TASK_ID,
                    "t",
                    &query(0, "att-2"),
                    &running(),
                    None,
                )
                .await,
            ),
            (
                "unknown task",
                404,
                authorize_task_output_upload(
                    &VALID,
                    "ct1_other",
                    "t",
                    &query(2, "att-2"),
                    &running(),
                    None,
                )
                .await,
            ),
            (
                "token for a superseded attempt",
                401,
                authorize_task_output_upload(
                    &Validator {
                        token_attempt_id: "att-1",
                    },
                    TASK_ID,
                    "t",
                    &query(2, "att-2"),
                    &running(),
                    None,
                )
                .await,
            ),
            (
                "failed task",
                409,
                authorize_task_output_upload(
                    &VALID,
                    TASK_ID,
                    "t",
                    &query(2, "att-2"),
                    &Lookup::with(task_state("FAILED")),
                    None,
                )
                .await,
            ),
            (
                "stale attempt number",
                409,
                authorize_task_output_upload(
                    &VALID,
                    TASK_ID,
                    "t",
                    &query(1, "att-2"),
                    &running(),
                    None,
                )
                .await,
            ),
            (
                "stale attempt id",
                409,
                authorize_task_output_upload(
                    &VALID,
                    TASK_ID,
                    "t",
                    &query(2, "att-1"),
                    &running(),
                    None,
                )
                .await,
            ),
            (
                "state read error",
                500,
                authorize_task_output_upload(
                    &VALID,
                    TASK_ID,
                    "t",
                    &query(2, "att-2"),
                    &Lookup {
                        tasks: HashMap::new(),
                        publication: None,
                        fail: true,
                    },
                    None,
                )
                .await,
            ),
        ];
        for (name, status, result) in cases {
            assert_eq!(result.status_code(), status, "{name}");
        }
    }

    fn descriptor_at(path: &str) -> PublicationDescriptor {
        PublicationDescriptor::parquet_v1(path, "v1", "ab".repeat(32), 10)
    }

    #[tokio::test]
    async fn only_an_attempt_that_can_still_publish_may_upload() {
        let own_key = task_output_path("run-1", "analytics.daily", 2, "att-2");
        let elsewhere = "outputs/run-1/result.parquet";
        for (state, bound, expected, code) in [
            ("DISPATCHED", None, 200, ""),
            ("RUNNING", None, 200, ""),
            ("SUCCEEDED", None, 200, ""),
            ("SUCCEEDED", Some(own_key.as_str()), 200, ""),
            (
                "SUCCEEDED",
                Some(elsewhere),
                409,
                "publication_already_bound",
            ),
            ("FAILED", None, 409, "task_already_terminal"),
            ("CANCELLED", None, 409, "task_already_terminal"),
            ("SKIPPED", None, 409, "task_already_terminal"),
            ("RETRY_WAIT", None, 409, "attempt_already_completed"),
            ("READY", None, 409, "attempt_not_active"),
            ("PLANNED", None, 409, "attempt_not_active"),
            ("BLOCKED", None, 409, "attempt_not_active"),
        ] {
            let mut lookup = Lookup::with(task_state(state));
            if let Some(path) = bound {
                lookup = lookup.bound(descriptor_at(path));
            }
            let result = authorize_task_output_upload(
                &VALID,
                TASK_ID,
                "t",
                &query(2, "att-2"),
                &lookup,
                None,
            )
            .await;
            assert_eq!(result.status_code(), expected, "{state} bound={bound:?}");
            match result {
                CallbackResult::Ok(authorized) => {
                    let authority = match (state, bound) {
                        ("SUCCEEDED", None) => PublicationAuthority::LatePublication,
                        ("SUCCEEDED", Some(_)) => PublicationAuthority::BoundReplay,
                        _ => PublicationAuthority::ActiveAttempt,
                    };
                    assert_eq!(authorized.authority, authority, "{state}");
                }
                CallbackResult::Conflict(error) => assert_eq!(error.error, code, "{state}"),
                _ => panic!("{state}: unexpected result"),
            }
        }

        // With a bound publication, only the identical claim may be returned.
        let bound = descriptor_at(&own_key);
        let state = task_state("SUCCEEDED");
        assert_eq!(
            task_output_publication_authority(&state, 2, "att-2", Some(&bound), Some(&bound))
                .expect("identical replay"),
            PublicationAuthority::BoundReplay
        );
        let different = PublicationDescriptor::parquet_v1(&own_key, "v2", "cd".repeat(32), 10);
        let refusal =
            task_output_publication_authority(&state, 2, "att-2", Some(&bound), Some(&different))
                .expect_err("a different claim");
        assert_eq!(refusal.error, "publication_already_bound");

        // A pending cancellation does not stop a running attempt, just as its
        // successful completion is still accepted.
        let mut cancelling = task_state("RUNNING");
        cancelling.cancel_requested = true;
        let result = authorize_task_output_upload(
            &VALID,
            TASK_ID,
            "t",
            &query(2, "att-2"),
            &Lookup::with(cancelling),
            None,
        )
        .await;
        assert_eq!(result.status_code(), 200);
    }

    #[test]
    fn only_canonical_paths_are_canonical() {
        for canonical in [
            "outputs/run-1/analytics.daily/attempt-1-att_1/part-00000.parquet",
            "warehouse/pipeline_smoke/run/extract/part-00000-run.parquet",
            "a",
            "date=2026-01-01/file.parquet",
            "with space/@at/plus+comma,colon:/file.parquet",
        ] {
            assert!(is_canonical_object_path(canonical), "{canonical}");
        }
        for alias in [
            "",
            "/outputs/run/task/attempt-1-a/part-00000.parquet",
            "outputs//run/task/attempt-1-a/part-00000.parquet",
            "outputs/run//task/attempt-1-a/part-00000.parquet",
            "outputs/run/task//attempt-1-a/part-00000.parquet",
            "outputs/run/task/attempt-1-a//part-00000.parquet",
            "outputs/run/task/attempt-1-a/part-00000.parquet/",
            "outputs/./run/task/attempt-1-a/part-00000.parquet",
            "outputs/run/../run/task/attempt-1-a/part-00000.parquet",
            "outputs/~run/task/attempt-1-a/part-00000.parquet",
            "outputs/%7Erun/task/attempt-1-a/part-00000.parquet",
            "outputs/run/task\\x/attempt-1-a/part-00000.parquet",
            "outputs/r\u{e9}n/task/attempt-1-a/part-00000.parquet",
            "outputs/run/ta\tsk/attempt-1-a/part-00000.parquet",
            "outputs/run/task#/attempt-1-a/part-00000.parquet",
        ] {
            assert!(!is_canonical_object_path(alias), "{alias:?}");
        }
    }

    #[test]
    fn task_output_keys_are_canonical_and_injective() {
        let weird = [
            "", ".", "..", "a/b", "~x", "@x", "100%", "r\u{e9}", "a b", "x#y",
        ];
        let mut keys = std::collections::HashSet::new();
        for run in weird {
            for task in ["analytics.daily", "@analytics.daily"] {
                let key = task_output_path(run, task, 1, "att 1");
                assert!(is_canonical_object_path(&key), "{key}");
                assert!(is_task_output_key(&key), "{key}");
                assert!(keys.insert(key), "duplicate key for {run:?}/{task:?}");
            }
        }
    }

    /// Whether a resolved object key has the reserved shape, stated
    /// independently of the implementation under test.
    fn in_reserved_family(resolved: &str) -> bool {
        let parts: Vec<&str> = resolved.split('/').collect();
        let [prefix, run, task, attempt, object] = parts.as_slice() else {
            return false;
        };
        let starts = |text: &str, prefix: &str| {
            text.get(..prefix.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        };
        let ends = |text: &str, suffix: &str| {
            text.len()
                .checked_sub(suffix.len())
                .and_then(|start| text.get(start..))
                .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix))
        };
        prefix.eq_ignore_ascii_case("outputs")
            && !run.is_empty()
            && !task.is_empty()
            && starts(attempt, "attempt-")
            && starts(object, "part-")
            && ends(object, ".parquet")
    }

    /// Over generated paths: whenever the object-store conversion lands a raw
    /// path in the reserved family, completion accepts it only if the raw path
    /// is exactly the completing attempt's canonical own key; every other raw
    /// path keeps the previous behaviour (no refusal).
    #[test]
    fn reserved_family_paths_must_be_the_exact_own_key() {
        let state = task_state("RUNNING");
        let own_key = task_output_path("run-1", "analytics.daily", 2, "att-2");
        let segments = [
            "outputs",
            "OUTPUTS",
            "Outputs",
            "run-1",
            "RUN-1",
            "run-2",
            "analytics.daily",
            "attempt-2-att-2",
            "ATTEMPT-2-att-2",
            "attempt-1-att-1",
            "part-00000.parquet",
            "PART-00000.PARQUET",
            "part-00001.parquet",
            "result.parquet",
            "",
            ".",
            "..",
            "~run-1",
            "%7Erun-1",
            "r\u{fc}n-1",
            "run-1 ",
            " run-1",
            "a b",
            "x#y",
        ];
        let mut generated: Vec<String> = Vec::new();
        // Every single-segment edit of the own key: insert, replace or drop.
        let own: Vec<&str> = own_key.split('/').collect();
        for position in 0..=own.len() {
            for segment in segments {
                let mut inserted = own.clone();
                inserted.insert(position, segment);
                generated.push(inserted.join("/"));
                if position < own.len() {
                    let mut replaced = own.clone();
                    replaced[position] = segment;
                    generated.push(replaced.join("/"));
                    let mut dropped = own.clone();
                    dropped.remove(position);
                    generated.push(dropped.join("/"));
                }
            }
        }
        // Pseudo-random paths of one to seven segments.
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |bound: usize| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            usize::try_from(seed >> 33).expect("fits") % bound
        };
        for _ in 0..20_000 {
            let count = 1 + next(7);
            let mut path: Vec<&str> = (0..count).map(|_| segments[next(segments.len())]).collect();
            if next(5) == 0 {
                path.insert(0, "");
            }
            if next(5) == 0 {
                path.push("");
            }
            generated.push(path.join("/"));
        }
        // Family-shaped paths: each slot drawn from its variants, with empty
        // segments inserted at random.
        let slots: [&[&str]; 5] = [
            &["outputs", "OUTPUTS", "Outputs", "output", "~outputs"],
            &[
                "run-1",
                "RUN-1",
                "run-2",
                "~run-1",
                "r\u{fc}n-1",
                "run-1 ",
                "%7Erun-1",
                ".",
                "..",
            ],
            &["analytics.daily", "analytics.other", "a b", "x#y", ""],
            &[
                "attempt-2-att-2",
                "ATTEMPT-2-att-2",
                "attempt-1-att-1",
                "attempt-2-att-3",
                "attempts",
            ],
            &[
                "part-00000.parquet",
                "PART-00000.PARQUET",
                "part-00001.parquet",
                "part-.parquet",
                "result.parquet",
            ],
        ];
        for _ in 0..20_000 {
            let mut path: Vec<&str> = slots
                .iter()
                .map(|variants| variants[next(variants.len())])
                .collect();
            for _ in 0..next(3) {
                let position = next(path.len() + 1);
                path.insert(position, "");
            }
            generated.push(path.join("/"));
        }
        generated.push(own_key.clone());

        let mut in_family = 0;
        for raw in &generated {
            let descriptor = descriptor_at(raw);
            let refusal: Option<CallbackResult<()>> = publication_path_refusal(&descriptor, &state);
            let resolved = object_store::path::Path::from(raw.as_str());
            assert_eq!(
                object_store_resolved_path(raw),
                resolved.as_ref(),
                "{raw:?}"
            );
            if in_reserved_family(resolved.as_ref()) {
                in_family += 1;
                assert_eq!(refusal.is_none(), *raw == own_key, "{raw:?} -> {resolved}");
                if let Some(refusal) = refusal {
                    let expected = if is_canonical_object_path(raw) {
                        409
                    } else {
                        400
                    };
                    assert_eq!(refusal.status_code(), expected, "{raw:?}");
                }
            } else {
                assert!(
                    refusal.is_none(),
                    "outside the family: {raw:?} -> {resolved}"
                );
            }
        }
        assert!(
            in_family > 1_000,
            "the generator must reach the family ({in_family})"
        );
    }

    #[test]
    fn completion_refuses_another_attempts_task_output_key() {
        let state = task_state("RUNNING");
        let own = task_output_path("run-1", "analytics.daily", 2, "att-2");
        let earlier = task_output_path("run-1", "analytics.daily", 1, "att-1");
        let other_task = task_output_path("run-1", "analytics.other", 2, "att-2");
        assert!(!publication_names_another_attempt(
            &descriptor_at(&own),
            &state
        ));
        assert!(publication_names_another_attempt(
            &descriptor_at(&earlier),
            &state
        ));
        assert!(publication_names_another_attempt(
            &descriptor_at(&other_task),
            &state
        ));
        // The reserved shape is matched without regard to ASCII case.
        let upper = own.replacen("outputs/", "OUTPUTS/", 1);
        assert!(publication_names_another_attempt(
            &descriptor_at(&upper),
            &state
        ));
        let part = own.replace("part-00000.parquet", "part-00001.parquet");
        assert!(publication_names_another_attempt(
            &descriptor_at(&part),
            &state
        ));
        // Paths outside the family's key shape are not this rule's concern.
        for unrelated in [
            "outputs/run-1/result.parquet",
            "outputs/result.parquet",
            "warehouse/pipeline_smoke/run/extract/part-00000-run.parquet",
        ] {
            assert!(!publication_names_another_attempt(
                &descriptor_at(unrelated),
                &state
            ));
        }
    }

    #[tokio::test]
    async fn stored_output_descriptor_passes_the_unchanged_owner_verifier() {
        let storage = storage(Arc::new(MemoryBackend::new()));
        let body = parquet_bytes(&[1, 2, 3]);

        let CallbackResult::Ok(response) = upload(&storage, body.clone()).await else {
            panic!("expected stored output");
        };

        assert!(response.created);
        let publication = response.publication;
        assert_eq!(publication.object_path, authorized().object_path);
        assert_eq!(publication.byte_size, body.len() as u64);
        assert_eq!(
            publication.checksum_sha256,
            hex::encode(Sha256::digest(&body))
        );
        assert_eq!(
            publication.object_version,
            storage
                .head_raw(&publication.object_path)
                .await
                .unwrap()
                .unwrap()
                .version
        );
        assert!(publication.owner_evidence.is_none());
        ScopedStoragePublicationVerifier::new(storage.clone())
            .verify(&publication)
            .await
            .expect("owner verification accepts the server-built descriptor");
    }

    #[tokio::test]
    async fn identical_reupload_is_idempotent_and_different_bytes_conflict() {
        let storage = storage(Arc::new(MemoryBackend::new()));
        let body = parquet_bytes(&[7]);
        let CallbackResult::Ok(first) = upload(&storage, body.clone()).await else {
            panic!("first upload");
        };
        let CallbackResult::Ok(second) = upload(&storage, body).await else {
            panic!("identical re-upload");
        };
        assert!(first.created);
        assert!(!second.created);
        assert_eq!(second.publication, first.publication);

        let conflict = upload(&storage, parquet_bytes(&[8])).await;
        let CallbackResult::Conflict(error) = conflict else {
            panic!("expected conflict, got {}", conflict.status_code());
        };
        assert_eq!(error.error, "output_conflict");
        let stored = storage.get_raw(&authorized().object_path).await.unwrap();
        assert_eq!(
            hex::encode(Sha256::digest(&stored)),
            first.publication.checksum_sha256
        );
    }

    #[tokio::test]
    async fn non_parquet_bodies_are_rejected_before_any_write() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = storage(backend.clone());
        for body in [
            Bytes::new(),
            Bytes::from_static(b"PAR1"),
            Bytes::from_static(b"not a parquet file at all"),
        ] {
            let result = upload(&storage, body).await;
            assert_eq!(result.status_code(), 400);
        }
        assert!(
            storage
                .head_raw(&authorized().object_path)
                .await
                .unwrap()
                .is_none()
        );
    }

    /// Memory storage whose individual operations can be made to fail.
    #[derive(Default)]
    struct FaultyBackend {
        inner: MemoryBackend,
        fail_put: AtomicBool,
        fail_head: AtomicBool,
        fail_get: AtomicBool,
        hide_objects: AtomicBool,
    }

    fn injected() -> CoreError {
        CoreError::storage("injected storage failure")
    }

    #[async_trait]
    impl StorageBackend for FaultyBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            if self.fail_get.load(Ordering::SeqCst) {
                return Err(injected());
            }
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            if self.fail_get.load(Ordering::SeqCst) {
                return Err(injected());
            }
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            if self.fail_put.load(Ordering::SeqCst) {
                return Err(injected());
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
            if self.fail_head.load(Ordering::SeqCst) {
                return Err(injected());
            }
            if self.hide_objects.load(Ordering::SeqCst) {
                return Ok(None);
            }
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[tokio::test]
    async fn storage_errors_fail_closed_without_a_descriptor() {
        let body = parquet_bytes(&[1]);

        let backend = Arc::new(FaultyBackend::default());
        backend.fail_put.store(true, Ordering::SeqCst);
        let result = upload(&storage(backend), body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "write error"
        );

        let backend = Arc::new(FaultyBackend::default());
        backend.fail_head.store(true, Ordering::SeqCst);
        let result = upload(&storage(backend), body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "metadata read error after the write"
        );

        let backend = Arc::new(FaultyBackend::default());
        backend.hide_objects.store(true, Ordering::SeqCst);
        let result = upload(&storage(backend), body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "metadata missing after the write is not an empty success"
        );

        // A create conflict whose existing object cannot be read is neither a
        // match nor a conflict.
        let backend = Arc::new(FaultyBackend::default());
        let scoped = storage(backend.clone());
        assert!(matches!(
            upload(&scoped, body.clone()).await,
            CallbackResult::Ok(_)
        ));
        backend.fail_get.store(true, Ordering::SeqCst);
        let result = upload(&scoped, body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "existing-object read error"
        );
        backend.fail_get.store(false, Ordering::SeqCst);
        backend.hide_objects.store(true, Ordering::SeqCst);
        let result = upload(&scoped, body).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "existing object vanished during the conflict check"
        );
    }
}
