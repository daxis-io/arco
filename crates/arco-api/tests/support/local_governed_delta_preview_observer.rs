//! Recorder handoff for the opt-in benchmark fixture.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arco_core::storage::qualification_range::{CONDITIONAL_GET, Phase, RANGE_PHASE};
use axum::extract::Request;
use axum::http::{HeaderMap, Method, header, uri::Authority};
use axum::middleware::Next;
use axum::response::Response;
use object_store::QualificationHttpAttempt;
use serde_json::{Value, json};
use uuid::Uuid;

#[path = "local_governed_delta_preview_phases.rs"]
mod phases;
use phases::{ProviderSpan, RangePhases};

struct Capture {
    authority: Authority,
    journal: Mutex<File>,
    owner_ids: Mutex<HashSet<Uuid>>,
}

static CAPTURE: OnceLock<Capture> = OnceLock::new();

struct OwnerCall {
    id: String,
    attempts: AtomicUsize,
    incomplete: AtomicBool,
    phases: Mutex<RangePhases>,
}

tokio::task_local! {
    static OWNER_CALL: Arc<OwnerCall>;
}

fn mark_phase(phase: Phase) {
    let _ = OWNER_CALL.try_with(|call| call.phases.lock().unwrap().mark(phase, monotonic_ns()));
}

fn observer_authority(origin: &str, upstream: &str) -> Option<Authority> {
    let authority = origin.strip_prefix("http://")?;
    let port: u16 = authority.strip_prefix("127.0.0.1:")?.parse().ok()?;
    (port > 1024 && authority == format!("127.0.0.1:{port}") && origin != upstream)
        .then(|| authority.parse().unwrap())
}

fn unique_loopback_listener<'a>(tcp: &'a str, tcp6: &'a str, port: u16) -> Option<&'a str> {
    let loopback = format!(
        "{:08X}",
        u32::from_ne_bytes(std::net::Ipv4Addr::LOCALHOST.octets())
    );
    let mut listener = None;
    for (ipv4, table) in [(true, tcp), (false, tcp6)] {
        let mut lines = table.lines();
        if lines.next()?.split_ascii_whitespace().nth(1)? != "local_address" {
            return None;
        }
        for line in lines {
            let mut fields = line.split_ascii_whitespace().skip(1);
            let (address, local_port) = fields.next()?.rsplit_once(':')?;
            let state = u8::from_str_radix(fields.nth(1)?, 16).ok()?;
            if u16::from_str_radix(local_port, 16).ok()? != port || state != 0x0a {
                continue;
            }
            // Reject every other listener on the port, regardless of bind or reuse options.
            if !ipv4 || address != loopback || listener.is_some() {
                return None;
            }
            let inode = fields.nth(5)?;
            if inode.parse::<u64>().ok()? == 0 {
                return None;
            }
            listener = Some(inode);
        }
    }
    listener
}

fn recorder_owns_listener(pid: u32, port: u16) -> Option<()> {
    let process = std::path::PathBuf::from(format!("/proc/{pid}"));
    for namespace in ["net", "time"] {
        let name = format!("ns/{namespace}");
        if fs::read_link(process.join(&name)).ok()?
            != fs::read_link(Path::new("/proc/self").join(name)).ok()?
        {
            return None;
        }
    }
    let tcp = fs::read_to_string("/proc/self/net/tcp").ok()?;
    let tcp6 = fs::read_to_string("/proc/self/net/tcp6").ok()?;
    let socket = format!("socket:[{}]", unique_loopback_listener(&tcp, &tcp6, port)?);
    fs::read_dir(process.join("fd"))
        .ok()?
        .flatten()
        .any(|fd| fs::read_link(fd.path()).is_ok_and(|target| target == Path::new(&socket)))
        .then_some(())
}

pub(super) fn activate_command(command: &str, upstream: &str, journal: &Path) -> bool {
    let Some((origin, pid)) = command
        .strip_suffix('\n')
        .and_then(|s| s.strip_prefix("observe "))
        .and_then(|s| s.split_once(' '))
    else {
        return false;
    };
    let Ok(pid) = pid.parse::<u32>() else {
        return false;
    };
    if pid <= 1 || pid > i32::MAX.unsigned_abs() {
        return false;
    }
    let marker = journal.with_file_name("observer-admitted");
    if !fs::symlink_metadata(marker)
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o777 == 0o600)
    {
        return false;
    }
    activate(origin, upstream, pid, journal)
}

fn activate(origin: &str, upstream: &str, pid: u32, journal: &Path) -> bool {
    let Some(authority) = observer_authority(origin, upstream) else {
        return false;
    };
    if recorder_owns_listener(pid, authority.port_u16().unwrap()).is_none() {
        return false;
    }
    if CAPTURE.get().is_some() {
        return false;
    }
    let Ok(file) = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(journal)
    else {
        return false;
    };
    CAPTURE
        .set(Capture {
            authority,
            journal: Mutex::new(file),
            owner_ids: Mutex::new(HashSet::new()),
        })
        .is_ok()
}

pub(super) fn monotonic_ns() -> u64 {
    let time = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    u64::try_from(time.tv_sec).unwrap() * 1_000_000_000 + u64::try_from(time.tv_nsec).unwrap()
}

pub(super) fn campaign_identity(nonce: &str) -> Value {
    assert!(
        nonce.len() == 32
            && nonce
                .bytes()
                .all(|byte| { byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte) })
    );
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap();
    let boot_id = Uuid::parse_str(boot_id.trim()).unwrap();
    let time_namespace = fs::read_link("/proc/self/ns/time").unwrap();
    json!({
        "nonce":nonce, "clock":"CLOCK_MONOTONIC", "unit":"ns",
        "boot_id":boot_id, "time_namespace":time_namespace
    })
}

pub(super) fn preparation_ttl_ns(prepared: &Value) -> u64 {
    let seconds = prepared
        .get("expires_in_seconds")
        .and_then(Value::as_u64)
        .unwrap();
    assert_eq!(seconds, 60);
    seconds * 1_000_000_000
}

pub(super) fn write_setup_handoff(directory: &Path, handoff: &Value) {
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(directory.join("benchmark-setup.json"))
        .unwrap();
    serde_json::to_writer(file, handoff).unwrap();
}

fn record(event: &Value) {
    let mut row = serde_json::to_vec(event).unwrap();
    row.push(b'\n');
    if CAPTURE
        .get()
        .unwrap()
        .journal
        .lock()
        .unwrap()
        .write_all(&row)
        .is_err()
    {
        std::process::exit(1);
    }
}

fn owner_id(capture: &Capture, headers: &HeaderMap, name: &header::HeaderName) -> String {
    let supplied = headers.get_all(name);
    let mut supplied = supplied.iter();
    let mut used = capture.owner_ids.lock().unwrap();
    if let Some(raw) = supplied.next().and_then(|value| value.to_str().ok())
        && supplied.next().is_none()
        && let Ok(id) = Uuid::parse_str(raw)
        && id.get_version_num() == 4
        && (raw == id.simple().to_string() || raw == id.hyphenated().to_string())
        && used.insert(id)
    {
        return raw.to_owned();
    }
    loop {
        let id = Uuid::new_v4();
        if used.insert(id) {
            return id.simple().to_string();
        }
    }
}

pub(super) async fn owner_request(mut request: Request, next: Next) -> Response {
    let Some(capture) = CAPTURE.get() else {
        return next.run(request).await;
    };
    let name = header::HeaderName::from_static("x-request-id");
    let call = Arc::new(OwnerCall {
        id: owner_id(capture, request.headers(), &name),
        attempts: AtomicUsize::new(0),
        incomplete: AtomicBool::new(false),
        phases: Mutex::default(),
    });
    let value = header::HeaderValue::from_str(&call.id).unwrap();
    request.headers_mut().insert(name.clone(), value.clone());
    let start_ns = monotonic_ns();
    let mut response = OWNER_CALL
        .scope(
            call.clone(),
            RANGE_PHASE.scope(mark_phase, next.run(request)),
        )
        .await;
    let end_ns = monotonic_ns();
    let attempts = call.attempts.load(Ordering::Relaxed);
    let complete = !call.incomplete.load(Ordering::Relaxed);
    record(&json!({
        "schema_version":1,"event":"owner_response","clock":"host-monotonic",
        "owner_request_id":call.id, "status":response.status().as_u16(),
        "attempt_count":attempts, "evidence_complete":complete,
        "start_ns":start_ns, "end_ns":end_ns
    }));
    if response.status().is_success()
        && complete
        && let Some(row) = call
            .phases
            .lock()
            .unwrap()
            .row(&call.id, attempts, start_ns..end_ns)
    {
        record(&row);
    }
    response.headers_mut().insert(name, value);
    response
}

struct Attempt {
    call: Arc<OwnerCall>,
    logical_request_id: u64,
    retry_index: usize,
    method: Method,
    start_ns: u64,
    conditional_get: bool,
    finished: bool,
}

impl Attempt {
    fn record(&mut self, status: Option<u16>, provider_request_id: Option<&str>) {
        let end_ns = monotonic_ns();
        self.finished = true;
        if provider_request_id.is_none() {
            self.call.incomplete.store(true, Ordering::Relaxed);
        }
        if self.conditional_get
            && let Some(status) = status
        {
            self.call.phases.lock().unwrap().provider(ProviderSpan {
                logical_request_id: self.logical_request_id,
                retry_index: self.retry_index,
                status,
                start_ns: self.start_ns,
                headers_ns: end_ns,
            });
        }
        record(&json!({
            "schema_version":1,"event":"provider_attempt","clock":"host-monotonic",
            "owner_request_id":self.call.id, "logical_request_id":self.logical_request_id,
            "retry_index":self.retry_index, "method":self.method.as_str(), "status":status,
            "provider_request_id":provider_request_id, "start_ns":self.start_ns, "end_ns":end_ns
        }));
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if !self.finished {
            self.record(None, None);
        }
    }
}

pub(super) fn select_attempt(
    method: &Method,
    path: &str,
    prefix: Option<&str>,
    logical_request_id: u64,
    retry_index: usize,
) -> Option<QualificationHttpAttempt> {
    let capture = CAPTURE.get()?;
    if !matches!(*method, Method::GET | Method::HEAD)
        || !super::analytical_request(method.as_str(), path, prefix)
    {
        return None;
    }
    let Ok(call) = OWNER_CALL.try_with(Arc::clone) else {
        // A read outside the owner call cannot be attributed to a measured arm.
        std::process::exit(1);
    };
    call.attempts.fetch_add(1, Ordering::Relaxed);
    let mut attempt = Attempt {
        call,
        logical_request_id,
        retry_index,
        method: method.clone(),
        start_ns: monotonic_ns(),
        conditional_get: *method == Method::GET && CONDITIONAL_GET.try_with(|()| ()).is_ok(),
        finished: false,
    };
    Some(QualificationHttpAttempt {
        authority: capture.authority.clone(),
        finish: Box::new(move |status, id| attempt.record(status, id)),
    })
}

#[test]
fn observer_requires_one_loopback_listener_across_socket_tables() {
    let header = "sl local_address rem_address st tx_queue tr retrnsmt uid timeout inode\n";
    let row = |local, state, inode| {
        format!(
            "0: {local} 00000000:0000 {state} 00000000:00000000 00:00000000 00000000 1000 0 {inode}\n"
        )
    };
    let loopback = row("0100007F:2329", "0A", "123");
    let tcp = format!("{header}{loopback}");
    let tcp6 = format!(
        "{header}{}{}",
        row("00000000000000000000000000000000:232A", "0A", "124"),
        row("00000000000000000000000000000000:2329", "01", "125")
    );
    assert_eq!(unique_loopback_listener(&tcp, &tcp6, 9001), Some("123"));
    assert_eq!(unique_loopback_listener(header, &tcp6, 9001), None);

    for address in ["0100007F:2329", "00000000:2329", "0200007F:2329"] {
        let competing = row(address, "0A", "126");
        assert_eq!(
            unique_loopback_listener(&format!("{tcp}{competing}"), &tcp6, 9001),
            None
        );
    }
    for address in [
        "00000000000000000000000000000000:2329", // wildcard
        "0000000000000000FFFF00000100007F:2329", // IPv4-mapped loopback
        "00000000000000000000000001000000:2329", // IPv6 loopback
    ] {
        let competing = row(address, "0A", "127");
        assert_eq!(
            unique_loopback_listener(&tcp, &format!("{tcp6}{competing}"), 9001),
            None
        );
    }
    assert_eq!(unique_loopback_listener(&tcp, "", 9001), None);
    let malformed = row("00000000:2329", "invalid", "128");
    assert_eq!(
        unique_loopback_listener(&format!("{tcp}{malformed}"), &tcp6, 9001),
        None
    );
    assert_eq!(
        unique_loopback_listener(&tcp, &format!("{tcp6}bad row\n"), 9001),
        None
    );
    for inode in ["0", "invalid", ""] {
        let malformed = row("0100007F:2329", "0A", inode);
        assert_eq!(
            unique_loopback_listener(&format!("{header}{malformed}"), &tcp6, 9001),
            None
        );
    }
}

#[test]
fn observer_requires_a_distinct_canonical_loopback_origin() {
    let upstream = "http://127.0.0.1:9000";
    assert_eq!(
        observer_authority("http://127.0.0.1:9001", upstream)
            .as_ref()
            .map(Authority::as_str),
        Some("127.0.0.1:9001")
    );
    for invalid in [
        upstream,
        "",
        "http://localhost:9001",
        "https://127.0.0.1:9001",
        "http://127.0.0.1:09001",
        "http://127.0.0.1:1024",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:9001/",
        "http://127.0.0.1:9001?x=y",
        "http://127.0.0.1:9001#f",
        "http://user:secret@127.0.0.1:9001",
    ] {
        assert!(observer_authority(invalid, upstream).is_none());
    }
}

#[test]
fn observer_is_inactive_by_default() {
    assert!(select_attempt(&Method::GET, "/bucket/tables/probe", None, 1, 0).is_none());
}

#[tokio::test]
#[ignore = "starts loopback mocks and installs process-wide hooks; run alone"]
#[allow(clippy::indexing_slicing, clippy::too_many_lines)]
async fn observed_owner_wire_correlation() {
    use arco_core::storage::qualification_range::mark;
    use axum::{Router, response::IntoResponse as _, routing::get};
    use object_store::aws::AmazonS3Builder;
    use object_store::{ClientOptions, GetOptions, ObjectStore, RetryConfig};
    use tokio::net::TcpListener;

    let direct = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let direct_host = direct.local_addr().unwrap().to_string();
    let upstream = format!("http://{direct_host}");
    let direct = tokio::spawn(async move {
        axum::serve(
            direct,
            Router::new().fallback(|| async { axum::http::StatusCode::NOT_FOUND }),
        )
        .await
        .unwrap();
    });
    let observed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let observer_origin = format!("http://{}", observed.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let wire_calls = calls.clone();
    let observed = tokio::spawn(async move {
        let app = Router::new().route(
            "/bucket/tables/probe",
            get(move |request: Request| {
                let index = wire_calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(request.headers()[header::HOST], direct_host);
                assert_eq!(request.headers()[header::IF_MATCH], "\"probe\"");
                assert_eq!(request.headers()[header::RANGE], "bytes=0-0");
                assert_eq!(request.uri().query(), Some("versionId=probe-v1"));
                async move {
                    match index {
                        0 => (
                            axum::http::StatusCode::SERVICE_UNAVAILABLE,
                            [("x-amz-request-id", "A000000000000000")],
                            "",
                        )
                            .into_response(),
                        1 => (
                            axum::http::StatusCode::PARTIAL_CONTENT,
                            [
                                ("x-amz-request-id", "A000000000000001"),
                                ("etag", "\"probe\""),
                                ("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
                                ("content-range", "bytes 0-0/1"),
                            ],
                            "x",
                        )
                            .into_response(),
                        // A final failure with no usable correlation header.
                        _ => {
                            let mut response =
                                axum::http::StatusCode::PRECONDITION_FAILED.into_response();
                            for id in ["A000000000000002", "A000000000000003"] {
                                response.headers_mut().append(
                                    "x-amz-request-id",
                                    header::HeaderValue::from_static(id),
                                );
                            }
                            response
                        }
                    }
                }
            }),
        );
        axum::serve(observed, app).await.unwrap();
    });

    super::BUCKET_PATH.set("/bucket".into()).unwrap();
    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver {
            before: super::observe_request,
            after: super::observe_response,
        })
        .unwrap();
    object_store::QUALIFICATION_LOOPBACK_ATTEMPT
        .set(select_attempt)
        .unwrap();
    let store = AmazonS3Builder::new()
        .with_bucket_name("bucket")
        .with_region("us-east-1")
        .with_endpoint(&upstream)
        .with_access_key_id("synthetic-access")
        .with_secret_access_key("synthetic-key")
        .with_retry(RetryConfig {
            max_retries: 1,
            ..Default::default()
        })
        .with_client_options(ClientOptions::new().with_allow_http(true))
        .build()
        .unwrap();
    let app = Router::new()
        .route(
            "/denied",
            get(|| async { axum::http::StatusCode::FORBIDDEN }),
        )
        .route(
            "/read",
            get(move || {
                let store = store.clone();
                async move {
                    mark(Phase::RangeBegin);
                    tokio::spawn(async { mark(Phase::FinalAuthorizationEnd) })
                        .await
                        .unwrap();
                    let result = CONDITIONAL_GET
                        .scope(
                            (),
                            store.get_opts(
                                &object_store::path::Path::from("tables/probe"),
                                GetOptions {
                                    if_match: Some("\"probe\"".into()),
                                    range: Some((0..1).into()),
                                    version: Some("probe-v1".into()),
                                    ..Default::default()
                                },
                            ),
                        )
                        .await;
                    match result {
                        Ok(result) => {
                            mark(Phase::BodyBegin);
                            assert_eq!(result.bytes().await.unwrap().as_ref(), b"x");
                            mark(Phase::BodyEnd);
                            mark(Phase::EncodeBegin);
                            mark(Phase::EncodeEnd);
                            mark(Phase::FinalAuthorizationEnd);
                            axum::http::StatusCode::OK
                        }
                        Err(_) => axum::http::StatusCode::BAD_GATEWAY,
                    }
                }
            }),
        )
        .layer(axum::middleware::from_fn(owner_request));
    let caller_id = "11111111111141118111111111111111";
    let pre_admission = call_owner(&app, "/read", caller_id).await;
    assert_eq!(pre_admission.status(), 502);
    assert!(!pre_admission.headers().contains_key("x-request-id"));
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let directory = tempfile::tempdir().unwrap();
    let journal = directory.path().join("attempts.jsonl");
    let pid = std::process::id();
    let command = format!("observe {observer_origin} {pid}\n");
    assert!(!activate_command(&command, &upstream, &journal));
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(directory.path().join("observer-admitted"))
        .unwrap();
    assert!(!activate_command(
        &format!("observe {upstream} {pid}\n"),
        &upstream,
        &journal
    ));
    assert!(!activate_command(
        &format!("observe {observer_origin} 2147483647\n"),
        &upstream,
        &journal
    ));
    assert!(!journal.exists());
    assert!(activate_command(&command, &upstream, &journal));
    assert!(!activate_command(&command, &upstream, &journal));
    assert!(select_attempt(&Method::PUT, "/bucket/tables/probe", None, 1, 0).is_none());
    let denied_id = "22222222222242228222222222222222";
    let read = call_owner(&app, "/read", caller_id).await;
    let failed = call_owner(&app, "/read", caller_id).await;
    let denied = call_owner(&app, "/denied", denied_id).await;
    assert_eq!(read.headers()["x-request-id"], caller_id);
    assert_ne!(failed.headers()["x-request-id"], caller_id);
    assert_eq!(denied.headers()["x-request-id"], denied_id);
    assert_eq!(
        [read.status(), failed.status(), denied.status()],
        [200, 502, 403]
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);

    let contents = fs::read_to_string(journal).unwrap();
    let rows = contents
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let [
        retry,
        success,
        read_row,
        phase_row,
        failure,
        failed_row,
        denied_row,
    ] = rows.as_slice()
    else {
        unreachable!("unexpected observation count");
    };
    assert_eq!(retry["logical_request_id"], success["logical_request_id"]);
    assert_ne!(success["logical_request_id"], failure["logical_request_id"]);
    for (row, index, status, provider_id) in [
        (retry, 0, 503, json!("A000000000000000")),
        (success, 1, 206, json!("A000000000000001")),
        (failure, 0, 412, Value::Null),
    ] {
        assert_eq!(row["event"], "provider_attempt");
        assert_eq!(row["retry_index"], index);
        assert_eq!(row["status"], status);
        assert_eq!(row["provider_request_id"], provider_id);
        assert!(row["start_ns"].as_u64().unwrap() <= row["end_ns"].as_u64().unwrap());
    }
    for (reply, row, attempts, complete) in [
        (read, read_row, 2, true),
        (failed, failed_row, 1, false),
        (denied, denied_row, 0, true),
    ] {
        let id = reply.headers()["x-request-id"].to_str().unwrap();
        assert_eq!(row["event"], "owner_response");
        assert_eq!(row["owner_request_id"], id);
        assert_eq!(row["attempt_count"], attempts);
        assert_eq!(row["evidence_complete"], complete);
    }
    assert_eq!(retry["owner_request_id"], read_row["owner_request_id"]);
    assert_eq!(success["owner_request_id"], read_row["owner_request_id"]);
    assert_eq!(phase_row["event"], "range_phases");
    for key in ["owner_request_id", "logical_request_id", "retry_index"] {
        assert_eq!(phase_row[key], success[key]);
    }
    assert!(success["end_ns"].as_u64().unwrap() <= phase_row["body_begin_ns"].as_u64().unwrap());
    assert!(
        phase_row["final_authorization_end_ns"].as_u64().unwrap()
            <= read_row["end_ns"].as_u64().unwrap()
    );
    assert_eq!(failure["owner_request_id"], failed_row["owner_request_id"]);
    assert_ne!(read_row["owner_request_id"], failed_row["owner_request_id"]);
    assert_ne!(
        failed_row["owner_request_id"],
        denied_row["owner_request_id"]
    );
    let cancelled = Arc::new(OwnerCall {
        id: "cancelled-head".into(),
        attempts: AtomicUsize::new(0),
        incomplete: AtomicBool::new(false),
        phases: Mutex::default(),
    });
    OWNER_CALL
        .scope(cancelled.clone(), async {
            let attempt =
                select_attempt(&Method::HEAD, "/bucket/tables/probe", None, 99, 0).unwrap();
            drop(attempt);
        })
        .await;
    assert!(cancelled.incomplete.load(Ordering::Relaxed));
    let contents = fs::read_to_string(directory.path().join("attempts.jsonl")).unwrap();
    let row: Value = serde_json::from_str(contents.lines().last().unwrap()).unwrap();
    assert_eq!(row["event"], "provider_attempt");
    assert_eq!(row["method"], "HEAD");
    assert!(row["status"].is_null());
    assert!(row["provider_request_id"].is_null());
    direct.abort();
    observed.abort();
}

async fn call_owner(app: &axum::Router, path: &str, id: &str) -> Response {
    use tower::ServiceExt as _;

    app.clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("x-request-id", id)
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
}

#[test]
fn setup_handoff_is_private_and_uses_the_reported_ttl() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().unwrap();
    let ttl_ns = preparation_ttl_ns(&json!({"expires_in_seconds":60}));
    assert_eq!(ttl_ns, 60_000_000_000);
    let handoff = json!({"reader_a":{"preparation_id":"fixture-handle","ttl_ns":ttl_ns}});
    write_setup_handoff(directory.path(), &handoff);
    let file = directory.path().join("benchmark-setup.json");
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(file).unwrap()).unwrap(),
        handoff
    );
}
