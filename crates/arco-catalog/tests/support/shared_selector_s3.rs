//! Versioned S3 transport and OS-process actors for the shared selector.

use std::fs;
use std::io::Write as _;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use arco_core::storage::{ListPage, ObjectMeta, StorageBackend};
use arco_storage_s3::S3StorageBackend;
use object_store::{
    QUALIFICATION_HTTP_CONDITIONS, QUALIFICATION_HTTP_OBSERVER, QualificationHttpConditions,
    QualificationHttpObserver,
};
use shared_selector::Cas;
use tokio::process::Command;

use super::*;

const BUCKET: &str = "arco-conformance";
const ENDPOINT: &str = "http://127.0.0.1:9000";
const PREFIX: &str = "ARCO_SELECTOR_EMULATOR_PREFIX";
const DIRECTORY: &str = "ARCO_SELECTOR_ACTOR_DIRECTORY";
const PHASE: &str = "ARCO_SELECTOR_ACTOR_PHASE";
const AFTER_ACK: i32 = 73;
const ADMISSION: &str = "ARCO_SELECTOR_AWS_ADMISSION";
const WORKSPACES: [&str; 3] = ["direct-wins", "attachment-wins", "process-gap"];

#[path = "shared_selector_aws.rs"]
mod aws;

#[derive(Clone, Copy)]
enum Mode {
    Loopback,
    Aws,
}

struct Target {
    host: String,
    bucket: String,
    prefix: String,
    staged: bool,
    put: Mutex<WirePut>,
    serialize_http: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct WirePut {
    requests: Vec<(String, bool, bool)>,
    responses: Vec<(usize, Option<u16>)>,
    attempts: usize,
    budget: Vec<&'static str>,
    write_scope: String,
}

static TARGET: OnceLock<Target> = OnceLock::new();

fn target() -> &'static Target {
    TARGET.get().unwrap()
}

fn init(mode: Mode) {
    let staged = matches!(mode, Mode::Aws);
    let (host, bucket, prefix) = match mode {
        Mode::Aws => aws::admit(),
        Mode::Loopback => {
            assert_eq!(std::env::var("AWS_ENDPOINT").as_deref(), Ok(ENDPOINT));
            assert_eq!(
                std::env::var("AWS_ACCESS_KEY_ID").as_deref(),
                Ok("arco-emulator")
            );
            assert_eq!(
                std::env::var("AWS_SECRET_ACCESS_KEY").as_deref(),
                Ok("arco-emulator-password")
            );
            assert!(std::env::var_os("AWS_SESSION_TOKEN").is_none());
            assert!(std::env::var_os("AWS_TOKEN").is_none());
            let prefix = std::env::var(PREFIX).unwrap();
            let run = prefix.strip_prefix("selector-").unwrap();
            let (id, attempt) = run.split_once('-').unwrap();
            assert!(id.parse::<u64>().is_ok() && attempt.parse::<u32>().is_ok());
            ("127.0.0.1".into(), BUCKET.into(), prefix)
        }
    };
    assert!(
        TARGET
            .set(Target {
                host,
                bucket,
                prefix,
                staged,
                put: Mutex::default(),
                serialize_http: tokio::sync::Mutex::const_new(()),
            })
            .is_ok()
    );
    QUALIFICATION_HTTP_CONDITIONS.set(before).unwrap();
    QUALIFICATION_HTTP_OBSERVER
        .set(QualificationHttpObserver {
            before: |_, _, _, _, _, _| {},
            after,
        })
        .unwrap();
}

fn before(
    method: &str,
    host: &str,
    path: &str,
    list_prefix: Option<&str>,
    conditions: QualificationHttpConditions,
) {
    let (if_match, if_none_match) = validate_conditions(method, conditions);
    let target = target();
    assert_eq!(host, target.host);
    assert!(matches!(method, "GET" | "HEAD" | "PUT"));
    assert!(list_prefix.is_none(), "fixture does not use SDK LIST");
    let object = path
        .strip_prefix(&format!("/{}/{}/", target.bucket, target.prefix))
        .unwrap();
    let key = object_store::path::Path::from_url_path(object).unwrap();
    let phase = std::env::var(PHASE).ok();
    assert!(aws::scoped_key(key.as_ref(), phase.as_deref()));
    if method == "PUT" {
        let mut put = target.put.lock().unwrap();
        let key_in_scope = key
            .as_ref()
            .strip_prefix(&put.write_scope)
            .unwrap_or_else(|| panic!("PUT workspace"));
        let class = aws::write_class(key_in_scope, if_match, if_none_match)
            .unwrap_or_else(|| panic!("PUT key class"));
        let index = put
            .budget
            .iter()
            .position(|item| *item == class)
            .unwrap_or_else(|| panic!("PUT outside phase budget"));
        put.budget.swap_remove(index);
        put.attempts += 1;
        put.requests
            .push((key.to_string(), if_match, if_none_match));
    }
    emit(
        "http-send",
        &json!({"pid": std::process::id(), "method": method, "key": key.as_ref(),
                "if_match_sha256": conditions.if_match_sha256.map(hex::encode),
                "if_none_match_star": if_none_match}),
    );
}

fn validate_conditions(method: &str, conditions: QualificationHttpConditions) -> (bool, bool) {
    let matched = conditions.if_match_sha256.is_some();
    let create = conditions.if_none_match_star;
    assert!(!conditions.other, "unexpected conditional request header");
    assert_eq!(
        matched || create,
        method == "PUT",
        "conditions are permitted only on PUT"
    );
    (matched, create)
}

#[test]
fn conditional_reads_are_rejected_before_transport() {
    let plain = QualificationHttpConditions {
        if_match_sha256: None,
        if_none_match_star: false,
        other: false,
    };
    for method in ["GET", "HEAD"] {
        assert_eq!(validate_conditions(method, plain), (false, false));
        for conditions in [
            QualificationHttpConditions {
                if_match_sha256: Some([0; 32]),
                ..plain
            },
            QualificationHttpConditions {
                if_none_match_star: true,
                ..plain
            },
            QualificationHttpConditions {
                other: true,
                ..plain
            },
        ] {
            assert!(std::panic::catch_unwind(|| validate_conditions(method, conditions)).is_err());
        }
    }
}

fn after(method: &str, retry: usize, status: Option<u16>, _: bool) {
    emit(
        "http-response",
        &json!({"pid": std::process::id(), "method": method, "retry": retry, "status": status}),
    );
    if method == "PUT" {
        target().put.lock().unwrap().responses.push((retry, status));
    }
}

fn wire_puts() -> usize {
    target().put.lock().unwrap().attempts
}

fn emit(kind: &str, data: &Value) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "selector-s3-{kind} {data}").unwrap();
    stdout.flush().unwrap();
}

pub fn active() -> bool {
    TARGET.get().is_some()
}

pub fn checkpoint(fixture: &Fixture, phase: &str, parked: &[&Cas]) {
    if let Some(target) = TARGET.get() {
        let wire_puts = {
            let mut wire = target.put.lock().unwrap();
            assert!(wire.requests.is_empty() && wire.responses.is_empty());
            assert!(
                wire.budget.is_empty(),
                "phase did not spend its planned PUTs"
            );
            wire.write_scope = fixture
                .key
                .strip_suffix(shared_selector::HEAD)
                .unwrap()
                .into();
            wire.budget = aws::budget(&fixture.key, phase, std::env::var(PHASE).ok().as_deref());
            wire.attempts
        };
        emit(
            "boundary",
            &json!({
                "pid": std::process::id(), "key": fixture.key, "phase": phase,
                "wire_puts": wire_puts, "trace_puts": fixture.trace.puts(), "parked": parked,
            }),
        );
    }
}

fn provider_version(token: &str) -> Value {
    let version: Value = serde_json::from_str(token).unwrap();
    assert!(version["e_tag"].as_str().is_some_and(|tag| !tag.is_empty()));
    assert!(
        version["version"]
            .as_str()
            .is_some_and(|id| !id.is_empty() && id != "null")
    );
    version
}

struct ObservedS3(S3StorageBackend);

impl ObservedS3 {
    fn key(path: &str) -> String {
        format!("{}/{path}", target().prefix)
    }
}

#[async_trait::async_trait]
impl StorageBackend for ObservedS3 {
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let target = target();
        // The observer's response carries the method only. Serialize physical
        // PUTs so each status belongs to exactly one request and adapter result.
        let _write = target.serialize_http.lock().await;
        let (expected, if_match, create_only) = match &condition {
            WritePrecondition::MatchesVersion(token) => {
                assert!(path.ends_with(shared_selector::HEAD));
                (Some(provider_version(token)), true, false)
            }
            WritePrecondition::DoesNotExist => (None, false, true),
            WritePrecondition::None => panic!("fixture PUT must be conditional"),
        };
        let sha256 = digest(&data);
        let result = self.0.put(&Self::key(path), data, condition).await;
        let mut wire = target.put.lock().unwrap();
        let requests = std::mem::take(&mut wire.requests);
        let responses = std::mem::take(&mut wire.responses);
        assert!(!requests.is_empty());
        assert_eq!(requests.len(), responses.len());
        let first = wire.attempts - requests.len() + 1;
        drop(wire);
        let attempts: Vec<Value> = requests
            .into_iter()
            .zip(responses)
            .enumerate()
            .map(|(index, ((key, matched, create), (retry, status)))| {
                assert_eq!(
                    (key.as_str(), matched, create),
                    (path, if_match, create_only)
                );
                json!({"sequence": first + index, "retry": retry, "status": status})
            })
            .collect();
        let (status, version) = match result.as_ref().unwrap() {
            WriteResult::Success { version } => (200, provider_version(version)),
            WriteResult::PreconditionFailed { current_version } => {
                (412, provider_version(current_version))
            }
        };
        emit(
            "put",
            &json!({
                "pid": std::process::id(), "attempts": attempts,
                "key": path, "if_match": if_match, "create_only": create_only,
                "status": status, "expected": expected, "observed": version, "body_sha256": sha256,
            }),
        );
        result
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let _request = target().serialize_http.lock().await;
        self.0.get(&Self::key(path)).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let _request = target().serialize_http.lock().await;
        let (bytes, mut meta) = self.0.get_bounded_with_meta(&Self::key(path), max).await?;
        path.clone_into(&mut meta.path);
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        let _request = target().serialize_http.lock().await;
        self.0.get_range(&Self::key(path), range).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let _request = target().serialize_http.lock().await;
        Ok(self.0.head(&Self::key(path)).await?.map(|mut meta| {
            path.clone_into(&mut meta.path);
            meta
        }))
    }

    async fn list(&self, _: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        Err(arco_core::Error::storage(
            "fixture inventory uses the separate runner",
        ))
    }

    async fn list_page(&self, _: &str, _: Option<&str>, _: usize) -> arco_core::Result<ListPage> {
        Err(arco_core::Error::storage(
            "fixture inventory uses the separate runner",
        ))
    }

    async fn delete(&self, _: &str) -> arco_core::Result<()> {
        Err(arco_core::Error::storage("fixture deletion disabled"))
    }

    async fn signed_url(&self, _: &str, _: Duration) -> arco_core::Result<String> {
        Err(arco_core::Error::storage("fixture signing disabled"))
    }
}

fn fixture(workspace: &'static str) -> Fixture {
    Fixture::with_backend(
        workspace,
        Arc::new(ObservedS3(S3StorageBackend::new(&target().bucket).unwrap())),
    )
}

#[tokio::test]
#[ignore = "requires the versioned loopback emulator"]
async fn versioned_s3_shared_selector() {
    init(Mode::Loopback);
    run_selector().await;
}

#[tokio::test]
#[ignore = "requires the independently admitted AWS staging launcher"]
async fn aws_staging_shared_selector() {
    assert!(std::env::var_os(PHASE).is_none());
    init(Mode::Aws);
    run_selector().await;
}

async fn run_selector() {
    direct_wins(fixture("direct-wins")).await;
    attachment_wins(fixture("attachment-wins")).await;
    timeout(Duration::from_secs(90), process_gap())
        .await
        .unwrap();
}

fn write_json(path: &Path, value: &impl serde::Serialize) {
    let mut file = fs::File::create_new(path).unwrap();
    serde_json::to_writer(&mut file, value).unwrap();
    file.sync_all().unwrap();
}

async fn run_actor(dir: &Path, phase: &str, expected_exit: i32) -> u32 {
    let test = if target().staged {
        "s3::aws_route_actor"
    } else {
        "s3::route_actor"
    };
    let actor = std::env::current_exe().unwrap();
    if target().staged {
        aws::verify_binary(&actor);
    }
    let mut child = Command::new(actor)
        .args(["--ignored", "--exact", test, "--nocapture"])
        .env(DIRECTORY, dir)
        .env(PHASE, phase)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert_eq!(child.wait().await.unwrap().code(), Some(expected_exit));
    emit(
        "exit",
        &json!({"phase": phase, "pid": pid, "code": expected_exit}),
    );
    pid
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ExpectedRoute {
    claim: Selection,
    seed_id: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AttachAck {
    nonce: uuid::Uuid,
    version: String,
}

async fn process_gap() {
    let dir = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
    let fixture = fixture("process-gap");
    let (seed_mutation, seed_row, seed_token) = seed(&fixture, &fixture.raw).await;
    let before = read_cut(&shared_selector::store(fixture.raw.clone()), seed_token).await;
    let initial = fixture.pin().await;
    let claim = fixture.prepare(&initial, &before.token).await.unwrap();
    let wrong = fixture.prepare(&initial, &before.token).await.unwrap();
    checkpoint(&fixture, "process-prepared", &[]);
    write_json(
        &dir.join("plan.json"),
        &ExpectedRoute {
            claim: claim.clone(),
            seed_id: seed_row.id.clone(),
        },
    );
    let mut pids = vec![run_actor(&dir, "attach", AFTER_ACK).await];
    let selected = fixture.confirm(&claim).await.unwrap();
    let ack: AttachAck = serde_json::from_slice(&fs::read(dir.join("ack.json")).unwrap()).unwrap();
    assert_eq!(ack.nonce, claim.head.nonce);
    assert_eq!(ack.version, selected.version);
    assert!(!dir.join("attach.hint").exists());

    let stale = RouteHint {
        claim: claim.clone(),
        version: initial.version.clone(),
    };
    let wrong = RouteHint {
        claim: wrong,
        version: selected.version.clone(),
    };
    write_json(&dir.join("stale.hint"), &stale);
    write_json(&dir.join("wrong.hint"), &wrong);
    for phase in ["absent", "stale", "wrong"] {
        pids.push(run_actor(&dir, phase, 0).await);
        assert_eq!(fixture.pin().await, selected);
        assert_eq!(current_cut(&fixture.selected_reader().await).await, before);
    }

    let fresh = fixture.selected_reader().await;
    let seed_record = verify_mutation(&fixture, &fresh, &before, &seed_mutation, &seed_row).await;
    let verified = RouteHint {
        claim,
        version: fixture.pin().await.version,
    };
    assert_eq!(fixture.confirm(&verified.claim).await.unwrap(), selected);
    write_json(&dir.join("verified.hint"), &verified);
    pids.push(run_actor(&dir, "verified", 0).await);
    pids.sort_unstable();
    assert!(pids.windows(2).all(|pair| pair[0] != pair[1]));
    let fresh = fixture.selected_reader().await;
    let after = current_cut(&fresh).await;
    assert_eq!(after.token.logical_sequence(), 2);
    assert_eq!((after.receipts.len(), after.intents.len()), (2, 2));
    assert_eq!(
        read_cut(&shared_selector::store(fresh), before.token.clone()).await,
        before
    );
    assert_eq!(fixture.pin().await, selected);
    checkpoint(&fixture, "process-complete", &[]);
    emit(
        "recovery",
        &json!({
            "seed": seed_record, "sequence": after.token.logical_sequence(),
            "selector_key": fixture.key,
            "selected_sha256": digest(&selected.bytes), "selected": provider_version(&selected.version),
        }),
    );
}

#[tokio::test]
#[ignore = "invoked as a child of the versioned shared-selector gate"]
async fn route_actor() {
    init(Mode::Loopback);
    run_route_actor().await;
}

#[tokio::test]
#[ignore = "invoked as a child of the admitted AWS staging launcher"]
async fn aws_route_actor() {
    init(Mode::Aws);
    run_route_actor().await;
}

async fn run_route_actor() {
    timeout(Duration::from_secs(30), async {
        let dir = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
        let phase = std::env::var(PHASE).unwrap();
        assert!(matches!(phase.as_str(), "attach" | "absent" | "stale" | "wrong" | "verified"));
        let plan: ExpectedRoute = serde_json::from_slice(&fs::read(dir.join("plan.json")).unwrap()).unwrap();
        let fixture = fixture("process-gap");
        if phase == "attach" {
            checkpoint(&fixture, "attach-start", &[]);
            let WriteResult::Success { version } = plan.claim.select(&fixture.raw).await else {
                panic!("fixture attachment must be acknowledged");
            };
            checkpoint(&fixture, "attach-complete", &[]);
            let hint = RouteHint { claim: plan.claim, version };
            let ack = AttachAck { nonce: hint.claim.head.nonce, version: hint.version.clone() };
            write_json(&dir.join("ack.json"), &ack);
            // This process owns publication of the hint, after the acknowledged CAS.
            attach_exit_cut(&phase, &ack);
            write_json(&dir.join("attach.hint"), &hint);
            return;
        }

        let initial_puts = wire_puts();
        let fresh = fixture.selected_reader().await;
        let cut = current_cut(&fresh).await;
        assert_eq!(cut.token.logical_sequence(), 1);
        let row = shared_selector::catalog(fresh).get_catalog("seed").await.unwrap().unwrap();
        assert_eq!(row.id, plan.seed_id);
        let hint_file = dir.join(format!("{phase}.hint"));
        let hint = if phase == "absent" {
            assert!(!hint_file.exists());
            None
        } else {
            Some(serde_json::from_slice::<RouteHint>(&fs::read(hint_file).unwrap()).unwrap())
        };
        let mut dispatches = Dispatches::default();
        let mutation = Mutation::new(&fixture.raw, "process-gap-write");
        checkpoint(&fixture, "route-start", &[]);
        let response = route_mutation(&fixture, hint.as_ref(), &mutation, &mut dispatches)
            .await.unwrap();
        checkpoint(&fixture, "route-complete", &[]);
        let counts = dispatches.observe(&fixture);
        let wire = wire_puts() - initial_puts;
        let recovered = match response {
            RoutedMutation::RetryableUnavailable => {
                assert_ne!(phase, "verified");
                assert_eq!(counts, Boundary::default());
                assert_eq!(wire, 0);
                None
            }
            RoutedMutation::Acknowledged(row) => {
                assert_eq!(phase, "verified");
                assert_eq!((counts.attached_dispatches, counts.direct_dispatches), (1, 0));
                assert_eq!(wire, counts.puts);
                assert!(wire > 0);
                let reader = fixture.selected_reader().await;
                let after = current_cut(&reader).await;
                assert_eq!(after.token.logical_sequence(), 2);
                Some(verify_mutation(&fixture, &reader, &after, &mutation, &row).await)
            }
        };
        assert_eq!(wire_puts() - initial_puts, wire);
        checkpoint(&fixture, "route-finished", &[]);
        emit("route", &json!({
            "phase": phase, "pid": std::process::id(), "read_sequence": cut.token.logical_sequence(),
            "boundary": counts, "wire_puts": wire, "mutation": recovered,
            "status": if recovered.is_some() { "acknowledged" } else { "retryable_unavailable" },
        }));
    }).await.unwrap();
}

fn attach_exit_cut(phase: &str, ack: &AttachAck) {
    if phase == "attach" {
        emit(
            "ack",
            &json!({
                "pid": std::process::id(), "cut": "after-attach-before-route",
                "nonce": ack.nonce, "version": provider_version(&ack.version),
            }),
        );
        std::process::exit(AFTER_ACK);
    }
}
