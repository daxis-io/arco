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

use arco_core::{ScopedStorage, WritePrecondition, WriteResult};
use arco_worker_contract::{
    PublicationDescriptor, TaskOutputUploadQuery, TaskOutputUploadResponse,
};

use super::handlers::{
    TaskStateLookup, TaskTokenValidator, finish_callback, lookup_error,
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
/// also bounds per-request memory.
pub const DEFAULT_TASK_OUTPUT_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Largest configurable upload cap: 256 MiB, the version-1 publication
/// verification limit. A larger object could be stored but never verified.
pub const MAX_TASK_OUTPUT_BYTES: u64 = 256 * 1024 * 1024;

const HANDLER: &str = "task_output_upload";
const PARQUET_MAGIC: &[u8; 4] = b"PAR1";
const MIN_PARQUET_BYTES: usize = 12;

/// Returns the scope-relative key Arco assigns to one attempt's task output.
///
/// The key is a pure function of the attempt scope taken from current
/// orchestration state after the task token was checked, so a worker cannot
/// choose where its bytes land. Identifier segments that are not plain
/// path-safe text are encoded injectively as `~<base64url>`.
#[must_use]
pub fn task_output_path(run_id: &str, task_key: &str, attempt: u32, attempt_id: &str) -> String {
    let run = key_segment(run_id);
    let task = key_segment(task_key);
    let attempt_id = key_segment(attempt_id);
    format!("outputs/{run}/{task}/attempt-{attempt}-{attempt_id}/part-00000.parquet")
}

fn key_segment(value: &str) -> String {
    let plain = !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'='));
    if plain {
        value.to_string()
    } else {
        format!("~{}", URL_SAFE_NO_PAD.encode(value.as_bytes()))
    }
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
}

/// Fences a task output upload to the task's current, active attempt.
///
/// The checks and their order match the heartbeat callback: the task must
/// exist (404), the task token must match the current attempt scope (401),
/// the task must still be active (410), and the requested attempt and attempt
/// identifier must be the current ones (409). Callers must run this before
/// reading the request body, so a stale worker never uploads bytes.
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

    if state.is_terminal() {
        let mut error = CallbackError::task_expired();
        error.state = Some(state.state.clone());
        return finish_callback(HANDLER, CallbackResult::Gone(error));
    }

    if query.attempt != state.attempt {
        return finish_callback(
            HANDLER,
            CallbackResult::Conflict(CallbackError::attempt_mismatch(
                state.attempt,
                query.attempt,
            )),
        );
    }

    if query.attempt_id != state.attempt_id {
        return finish_callback(
            HANDLER,
            CallbackResult::Conflict(CallbackError::attempt_id_mismatch(
                &state.attempt_id,
                &query.attempt_id,
            )),
        );
    }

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
    })
}

/// Stores one authorized attempt's Parquet output and describes it.
///
/// The write is create-only. When the key already holds an object, an
/// identical byte sequence (same size and SHA-256) is answered with the same
/// descriptor and `created: false`; different bytes are a 409 conflict. Every
/// storage error, and metadata that disagrees with the bytes just written,
/// fails closed as an internal error with no descriptor.
#[tracing::instrument(
    skip(storage, authorized, body),
    fields(
        run_id = %authorized.run_id,
        task_key = %authorized.task_key,
        attempt = authorized.attempt,
        byte_size = body.len(),
    )
)]
pub async fn store_task_output(
    storage: &ScopedStorage,
    authorized: &AuthorizedTaskOutput,
    body: Bytes,
) -> CallbackResult<TaskOutputUploadResponse> {
    let result = store(storage, authorized, body).await;
    finish_callback(HANDLER, result)
}

async fn store(
    storage: &ScopedStorage,
    authorized: &AuthorizedTaskOutput,
    body: Bytes,
) -> CallbackResult<TaskOutputUploadResponse> {
    if let Some(reason) = invalid_parquet_body(&body) {
        return CallbackResult::BadRequest(CallbackError::invalid_argument("body", reason));
    }
    let byte_size = body.len() as u64;
    let checksum_sha256 = hex::encode(Sha256::digest(&body));
    let path = authorized.object_path.as_str();

    let created = match storage
        .put_raw(path, body, WritePrecondition::DoesNotExist)
        .await
    {
        Ok(WriteResult::Success { .. }) => true,
        Ok(WriteResult::PreconditionFailed { .. }) => {
            match stored_output_matches(storage, path, byte_size, &checksum_sha256).await {
                Ok(true) => false,
                Ok(false) => return CallbackResult::Conflict(CallbackError::output_conflict()),
                Err(message) => return CallbackResult::InternalError(message),
            }
        }
        Err(error) => {
            return CallbackResult::InternalError(format!("task output write failed: {error}"));
        }
    };

    let meta = match storage.head_raw(path).await {
        Ok(Some(meta)) => meta,
        Ok(None) => {
            return CallbackResult::InternalError(
                "task output metadata is unavailable after the write".to_string(),
            );
        }
        Err(error) => {
            return CallbackResult::InternalError(format!(
                "task output metadata read failed: {error}"
            ));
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

/// Compares the object already stored at `path` with the uploaded bytes.
///
/// Returns `Ok(false)` only for a definite mismatch. A missing object or any
/// read error is an `Err`, never a match or a mismatch.
async fn stored_output_matches(
    storage: &ScopedStorage,
    path: &str,
    byte_size: u64,
    checksum_sha256: &str,
) -> Result<bool, String> {
    let existing = storage
        .head_raw(path)
        .await
        .map_err(|error| format!("existing task output metadata read failed: {error}"))?
        .ok_or_else(|| "existing task output is unavailable after a create conflict".to_string())?;
    if existing.size != byte_size {
        return Ok(false);
    }
    let bytes = storage
        .get_raw(path)
        .await
        .map_err(|error| format!("existing task output read failed: {error}"))?;
    if bytes.len() as u64 != byte_size {
        return Err("existing task output changed while it was read".to_string());
    }
    Ok(hex::encode(Sha256::digest(&bytes)) == checksum_sha256)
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
        fail: bool,
    }

    impl Lookup {
        fn with(state: TaskState) -> Self {
            Self {
                tasks: HashMap::from([(TASK_ID.to_string(), state)]),
                fail: false,
            }
        }
    }

    impl TaskStateLookup for Lookup {
        async fn get_task_state(&self, task_id: &str) -> Result<Option<TaskState>, String> {
            if self.fail {
                return Err("state unavailable".to_string());
            }
            Ok(self.tasks.get(task_id).cloned())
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
        }
    }

    fn storage(backend: Arc<dyn StorageBackend>) -> ScopedStorage {
        ScopedStorage::new(backend, "tenant", "workspace").expect("scope")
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
                authorize_task_output_upload(&VALID, TASK_ID, "t", &query(0, "att-2"), &running())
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
                )
                .await,
            ),
            (
                "terminal task",
                410,
                authorize_task_output_upload(
                    &VALID,
                    TASK_ID,
                    "t",
                    &query(2, "att-2"),
                    &Lookup::with(task_state("SUCCEEDED")),
                )
                .await,
            ),
            (
                "stale attempt number",
                409,
                authorize_task_output_upload(&VALID, TASK_ID, "t", &query(1, "att-2"), &running())
                    .await,
            ),
            (
                "stale attempt id",
                409,
                authorize_task_output_upload(&VALID, TASK_ID, "t", &query(2, "att-1"), &running())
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
                        fail: true,
                    },
                )
                .await,
            ),
        ];
        for (name, status, result) in cases {
            assert_eq!(result.status_code(), status, "{name}");
        }
    }

    #[tokio::test]
    async fn stored_output_descriptor_passes_the_unchanged_owner_verifier() {
        let storage = storage(Arc::new(MemoryBackend::new()));
        let body = parquet_bytes(&[1, 2, 3]);

        let CallbackResult::Ok(response) =
            store_task_output(&storage, &authorized(), body.clone()).await
        else {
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
        let CallbackResult::Ok(first) =
            store_task_output(&storage, &authorized(), body.clone()).await
        else {
            panic!("first upload");
        };
        let CallbackResult::Ok(second) = store_task_output(&storage, &authorized(), body).await
        else {
            panic!("identical re-upload");
        };
        assert!(first.created);
        assert!(!second.created);
        assert_eq!(second.publication, first.publication);

        let conflict = store_task_output(&storage, &authorized(), parquet_bytes(&[8])).await;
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
            let result = store_task_output(&storage, &authorized(), body).await;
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
        let result = store_task_output(&storage(backend), &authorized(), body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "write error"
        );

        let backend = Arc::new(FaultyBackend::default());
        backend.fail_head.store(true, Ordering::SeqCst);
        let result = store_task_output(&storage(backend), &authorized(), body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "metadata read error after the write"
        );

        let backend = Arc::new(FaultyBackend::default());
        backend.hide_objects.store(true, Ordering::SeqCst);
        let result = store_task_output(&storage(backend), &authorized(), body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "metadata missing after the write is not an empty success"
        );

        // A create conflict whose existing object cannot be read is neither a
        // match nor a conflict.
        let backend = Arc::new(FaultyBackend::default());
        let scoped = storage(backend.clone());
        assert!(matches!(
            store_task_output(&scoped, &authorized(), body.clone()).await,
            CallbackResult::Ok(_)
        ));
        backend.fail_get.store(true, Ordering::SeqCst);
        let result = store_task_output(&scoped, &authorized(), body.clone()).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "existing-object read error"
        );
        backend.fail_get.store(false, Ordering::SeqCst);
        backend.hide_objects.store(true, Ordering::SeqCst);
        let result = store_task_output(&scoped, &authorized(), body).await;
        assert!(
            matches!(result, CallbackResult::InternalError(_)),
            "existing object vanished during the conflict check"
        );
    }
}
