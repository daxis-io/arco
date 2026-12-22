//! Scoped HTTP and object payload accounting for the S3 rename fixture.
use super::rename;
use arco_core::storage::{
    ClassifiedBytes, ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Result as StorageResult, ScopedStorage};
use arco_incremental_catalog_probe::Authority;
use arco_storage_s3::S3StorageBackend;
use bytes::Bytes;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

#[derive(Serialize)]
struct Request {
    method: String,
    path: String,
    if_match: bool,
    if_none_match: bool,
}

struct Limits {
    attempts: usize,
    submitted: usize,
    read_only: bool,
}
static LIMITS: OnceLock<Limits> = OnceLock::new();
static REQUESTS: Mutex<Vec<Request>> = Mutex::new(Vec::new());
static RESPONSES: Mutex<BTreeMap<(String, u16), usize>> = Mutex::new(BTreeMap::new());
static RETRIES: AtomicUsize = AtomicUsize::new(0);
static SUBMITTED: AtomicUsize = AtomicUsize::new(0);
static READ: AtomicUsize = AtomicUsize::new(0);

fn before(method: &str, host: &str, path: &str, list: Option<&str>, matched: bool, absent: bool) {
    let limits = LIMITS.get().unwrap_or_else(|| abort("missing_limits"));
    if !super::admitted(method, host, path, list)
        || !permits_method(method, limits.read_only, matched, absent)
    {
        abort("request_outside_scope");
    }
    let mut requests = REQUESTS.lock().unwrap_or_else(|_| std::process::exit(2));
    if !can_dispatch(requests.len(), limits.attempts) {
        drop(requests);
        abort("attempt_limit");
    }
    requests.push(Request {
        method: method.into(),
        path: path.into(),
        if_match: matched,
        if_none_match: absent,
    });
}

fn can_dispatch(attempts: usize, limit: usize) -> bool {
    attempts < limit
}

fn submitted_within_limit(previous: usize, bytes: usize, limit: usize) -> Option<usize> {
    previous.checked_add(bytes).filter(|&total| total <= limit)
}

fn permits_method(method: &str, read_only: bool, matched: bool, absent: bool) -> bool {
    match method {
        "GET" | "HEAD" => true,
        "PUT" => !read_only && matched != absent,
        _ => false,
    }
}

fn abort(error: &'static str) -> ! {
    use std::io::Write;
    let mode = if LIMITS.get().is_some_and(|limits| limits.read_only) {
        "rename-verify"
    } else {
        "rename-run"
    };
    super::emit(json!({
        "source_sha": option_env!("ARCO_INDEXED_BUILD_SHA"),
        "mode": mode,
        "wire": trace(None, Some(error), mode == "rename-verify"),
    }));
    let _ = std::io::stdout().flush();
    std::process::exit(2);
}

fn after(method: &str, retry: usize, status: Option<u16>, deleted: bool) {
    if deleted {
        abort("unexpected_delete_marker");
    }
    RETRIES.fetch_add(usize::from(retry != 0), Relaxed);
    *RESPONSES
        .lock()
        .unwrap_or_else(|_| std::process::exit(2))
        .entry((method.into(), status.unwrap_or(0)))
        .or_default() += 1;
}

fn measurement() -> rename::Measurement {
    rename::Measurement {
        attempt_end: REQUESTS
            .lock()
            .unwrap_or_else(|_| std::process::exit(2))
            .len(),
        object_bytes_submitted: Some(SUBMITTED.load(Relaxed)),
        object_bytes_read: Some(READ.load(Relaxed)),
    }
}

struct MeteredS3<T>(T);

#[async_trait::async_trait]
impl<T: StorageBackend> StorageBackend for MeteredS3<T> {
    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        self.0.matches_r2_authority(endpoint, bucket)
    }

    async fn get(&self, path: &str) -> StorageResult<Bytes> {
        let bytes = self.0.get(path).await?;
        READ.fetch_add(bytes.len(), Relaxed);
        Ok(bytes)
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        limit: usize,
    ) -> StorageResult<(Bytes, ObjectMeta)> {
        let (bytes, meta) = self.0.get_bounded_with_meta(path, limit).await?;
        READ.fetch_add(bytes.len(), Relaxed);
        Ok((bytes, meta))
    }

    async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        limit: usize,
    ) -> StorageResult<(Bytes, ObjectMeta)> {
        let (bytes, meta) = self
            .0
            .get_bounded_for_conditional_range(path, limit)
            .await?;
        READ.fetch_add(bytes.len(), Relaxed);
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> StorageResult<Bytes> {
        let bytes = self.0.get_range(path, range).await?;
        READ.fetch_add(bytes.len(), Relaxed);
        Ok(bytes)
    }

    async fn get_range_if_match(
        &self,
        path: &str,
        range: Range<u64>,
        expected: &ObjectMeta,
    ) -> StorageResult<Bytes> {
        let bytes = self.0.get_range_if_match(path, range, expected).await?;
        READ.fetch_add(bytes.len(), Relaxed);
        Ok(bytes)
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> StorageResult<ClassifiedBytes> {
        let result = self.0.get_range_with_ownership(path, range).await?;
        READ.fetch_add(result.bytes.len(), Relaxed);
        Ok(result)
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        precondition: WritePrecondition,
    ) -> StorageResult<WriteResult> {
        let limit = LIMITS
            .get()
            .unwrap_or_else(|| abort("missing_limits"))
            .submitted;
        if SUBMITTED
            .fetch_update(Relaxed, Relaxed, |previous| {
                submitted_within_limit(previous, bytes.len(), limit)
            })
            .is_err()
        {
            abort("submitted_payload_limit");
        }
        self.0.put(path, bytes, precondition).await
    }

    async fn delete(&self, path: &str) -> StorageResult<()> {
        self.0.delete(path).await
    }

    async fn list(&self, prefix: &str) -> StorageResult<Vec<ObjectMeta>> {
        self.0.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> StorageResult<ListPage> {
        self.0.list_page(prefix, after, limit).await
    }

    async fn head(&self, path: &str) -> StorageResult<Option<ObjectMeta>> {
        self.0.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> StorageResult<String> {
        self.0.signed_url(path, expiry).await
    }
}

fn valid_trial_prefix(prefix: &str, arm: &str, count: usize) -> bool {
    const ROOT: &str = "conformance/s3/moraine-one-put-arco-indexed-renames-";
    let Some((run, trial)) = prefix
        .strip_prefix(ROOT)
        .and_then(|suffix| suffix.split_once('/'))
    else {
        return false;
    };
    (1..=64).contains(&run.len())
        && run
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && matches!(arm, "stock" | "repin" | "continuation")
        && matches!(count, 6 | 12)
        && (1..=3).any(|repeat| trial == format!("n{count:02}-r{repeat}-{arm}"))
}

pub(super) async fn run(
    bucket: &str,
    prefix: &str,
    mode: &str,
    args: &[String],
) -> std::result::Result<Value, Box<dyn std::error::Error>> {
    let (read_only, arm, count, plan) = match (mode, args) {
        ("rename-run", [arm, count]) => (false, arm, count, None),
        ("rename-verify", [arm, count, plan]) => (true, arm, count, Some(plan.as_str())),
        _ => {
            return Err("rename-run ARM COUNT or rename-verify ARM COUNT ACK_FILE required".into());
        }
    };
    let count = count.parse()?;
    if !valid_trial_prefix(prefix, arm, count) {
        return Err("rename trial prefix differs from the selected arm and count".into());
    }
    let attempts = std::env::var("ARCO_Q_MAX_ATTEMPTS")?.parse()?;
    let submitted = std::env::var("ARCO_Q_MAX_SUBMITTED_BYTES")?.parse()?;
    if attempts == 0 {
        return Err("positive HTTP attempt limit required".into());
    }
    LIMITS
        .set(Limits {
            attempts,
            submitted,
            read_only,
        })
        .map_err(|_| "duplicate rename observer")?;
    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver { before, after })
        .map_err(|_| "duplicate observer")?;
    let storage = ScopedStorage::new(
        Arc::new(MeteredS3(S3StorageBackend::new(bucket)?)),
        "moraine",
        "rename-fixture",
    )?
    .with_storage_prefix(prefix)?;
    let authority = Authority::new_framed_fixture(storage.clone());
    let result = rename::run(
        storage,
        &authority,
        mode,
        arm,
        count,
        plan,
        rename::Instrumentation {
            measure: measurement,
            warm_read: true,
        },
    )
    .await;
    Ok(match result {
        Ok(value) => trace(Some(value), None, read_only),
        Err(_) => trace(None, Some("rename_fixture_failed"), read_only),
    })
}

pub(super) fn trace(result: Option<Value>, error: Option<&str>, read_only: bool) -> Value {
    let measurement = measurement();
    let responses = RESPONSES.lock().unwrap_or_else(|_| std::process::exit(2));
    let retries = RETRIES.load(Relaxed);
    let valid_statuses = read_only
        || responses
            .iter()
            .all(|((method, status), _)| match method.as_str() {
                "PUT" => *status == 200,
                "GET" | "HEAD" => matches!(*status, 200 | 206 | 404),
                _ => false,
            });
    let complete = result.is_some()
        && error.is_none()
        && (read_only || retries == 0)
        && valid_statuses
        && responses.values().sum::<usize>() == measurement.attempt_end;
    let responses: Vec<_> = responses
        .iter()
        .map(
            |((method, status), count)| json!({"method": method, "status": status, "count": count}),
        )
        .collect();
    json!({
        "complete": complete,
        "error": error.or((!complete).then_some("incomplete_http_observations")),
        "result": result,
        "requests": *REQUESTS.lock().unwrap_or_else(|_| std::process::exit(2)),
        "responses": responses,
        "retries": retries,
        "measurement": measurement,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verification_allows_reads_and_refuses_all_writes() {
        assert!(permits_method("GET", true, false, false));
        assert!(permits_method("HEAD", true, false, false));
        assert!(!permits_method("PUT", true, true, false));
        assert!(!permits_method("PUT", true, false, true));
        assert!(!permits_method("PUT", false, false, false));
        assert!(!permits_method("PUT", false, true, true));
        assert!(!permits_method("DELETE", false, true, false));
        assert!(permits_method("PUT", false, true, false));
    }

    #[test]
    fn budgets_refuse_the_next_attempt_and_excess_payload() {
        assert!(can_dispatch(4, 5));
        assert!(!can_dispatch(5, 5));
        assert!(!can_dispatch(6, 5));
        assert_eq!(submitted_within_limit(2, 2, 5), Some(4));
        assert_eq!(submitted_within_limit(2, 3, 5), Some(5));
        assert_eq!(submitted_within_limit(2, 4, 5), None);
        assert_eq!(submitted_within_limit(usize::MAX, 1, usize::MAX), None);
    }

    #[test]
    fn qualification_guard_binds_the_arm_and_encoded_workspace_boundary() {
        let trial = "conformance/s3/moraine-one-put-arco-indexed-renames-test/n12-r1-stock";
        assert!(valid_trial_prefix(trial, "stock", 12));
        assert!(!valid_trial_prefix(trial, "repin", 12));
        assert!(!valid_trial_prefix(trial, "stock", 6));
        assert!(!valid_trial_prefix(&format!("{trial}/other"), "stock", 12));
        for invalid in [
            trial.replace("-r1-", "-r0-"),
            trial.replace("-r1-", "-r4-"),
            trial.replace("renames-test/", "renames-/"),
            trial.replace("renames-test/", "renames-Test/"),
            trial.replace("renames-test/", &format!("renames-{}/", "x".repeat(65))),
            trial.replace("conformance/", "other/"),
        ] {
            assert!(!valid_trial_prefix(&invalid, "stock", 12));
        }
        let host = "s3.us-east-2.amazonaws.com";
        let root = format!("/bucket/{trial}/tenant=moraine/workspace=rename-fixture/");
        let key = format!("{root}head.json");
        assert!(crate::admitted_target(
            host,
            &root,
            "GET",
            host,
            &key.replace('=', "%3D"),
            None
        ));
        for escaped in [
            key.replace("n12-r1-stock", "n12-r1-repin"),
            key.replace("tenant=moraine", "tenant=other"),
            key.replace("rename-fixture/", "rename-fixture-x/"),
            format!("{root}../head.json"),
            format!("{root}%2e%2e/head.json"),
        ] {
            assert!(!crate::admitted_target(
                host, &root, "GET", host, &escaped, None
            ));
        }
    }

    #[tokio::test]
    async fn payload_meter_counts_exact_bytes() -> StorageResult<()> {
        assert!(
            LIMITS
                .set(Limits {
                    attempts: 10,
                    submitted: 5,
                    read_only: false
                })
                .is_ok()
        );
        let store = MeteredS3(arco_core::MemoryBackend::new());
        assert!(matches!(
            store
                .put(
                    "row",
                    Bytes::from_static(b"hello"),
                    WritePrecondition::DoesNotExist
                )
                .await?,
            WriteResult::Success { .. }
        ));
        assert_eq!(store.get("row").await?.as_ref(), b"hello");
        assert_eq!(store.get_range("row", 1..3).await?.as_ref(), b"el");
        assert_eq!(measurement().object_bytes_submitted, Some(5));
        let (bounded, meta) = store.get_bounded_with_meta("row", 5).await?;
        assert_eq!(bounded.as_ref(), b"hello");
        assert_eq!(
            store
                .get_range_with_ownership("row", 2..4)
                .await?
                .bytes
                .as_ref(),
            b"ll"
        );
        // MemoryBackend declines provider-specific conditional ranges.
        assert!(matches!(
            store.get_bounded_for_conditional_range("row", 5).await,
            Err(arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_for_conditional_range"
            })
        ));
        assert!(matches!(
            store.get_range_if_match("row", 1..3, &meta).await,
            Err(arco_core::Error::UnsupportedOperation {
                operation: "get_range_if_match"
            })
        ));
        assert_eq!(measurement().object_bytes_read, Some(14));
        Ok(())
    }
}
