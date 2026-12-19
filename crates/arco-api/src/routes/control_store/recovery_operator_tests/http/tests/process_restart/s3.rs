//! Versioned S3 mode for the existing recovery process scenarios.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use arco_storage_s3::S3StorageBackend;
use object_store::aws::{
    AmazonS3Builder, AmazonS3ConfigKey, QUALIFICATION_PUT_FAULT, QualificationPutFault,
};
use object_store::{ClientConfigKey, QUALIFICATION_HTTP_OBSERVER, QualificationHttpObserver};
use reqwest::Url;

use super::*;

pub(super) const WIRE_ENDPOINT: &str = "ARCO_RECOVERY_WIRE_ENDPOINT";

pub(super) fn transport_enabled() -> bool {
    std::env::var("ARCO_RECOVERY_S3_TRANSPORT_FAULT").is_ok_and(|value| value == "1")
}

pub(super) fn is_transport_phase(phase: &str) -> bool {
    matches!(phase, "transport-applied" | "transport-unforwarded")
}

pub(super) fn is_wire_phase(phase: &str) -> bool {
    matches!(phase, "wire-applied" | "wire-unforwarded")
}

pub(super) fn wire_endpoint() -> String {
    let endpoint = std::env::var(WIRE_ENDPOINT).unwrap();
    let port = endpoint
        .strip_prefix("http://127.0.0.1:")
        .and_then(|port| port.parse::<u16>().ok())
        .expect("wire bridge must bind to loopback");
    assert_ne!(port, 0);
    assert_ne!(
        Some(endpoint.as_str()),
        std::env::var("AWS_ENDPOINT").ok().as_deref()
    );
    endpoint
}

pub(super) struct Target {
    bucket: String,
    pub(super) prefix: String,
    host: String,
}

impl Target {
    pub(super) fn from_env() -> Option<Self> {
        let bucket = std::env::var("ARCO_RECOVERY_S3_BUCKET").ok()?;
        let prefix = std::env::var("ARCO_RECOVERY_S3_PREFIX").unwrap();
        let host = std::env::var("ARCO_RECOVERY_S3_HOST").unwrap();
        assert!((3..=63).contains(&bucket.len()));
        assert!(
            bucket
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'-'))
        );
        assert!(!host.is_empty());
        assert!(prefix.split('/').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        }));
        Some(Self {
            bucket,
            prefix,
            host,
        })
    }

    pub(super) fn case_prefix(&self, dir: &Path) -> String {
        format!(
            "{}/{}",
            self.prefix,
            dir.file_name().unwrap().to_str().unwrap()
        )
    }

    pub(super) fn backend(&self) -> S3StorageBackend {
        S3StorageBackend::new(&self.bucket).unwrap()
    }

    pub(super) fn loopback_transport_endpoint(&self) -> Url {
        let builder = AmazonS3Builder::from_env();
        let endpoint = Url::parse(
            &builder
                .get_config_value(&AmazonS3ConfigKey::Endpoint)
                .expect("explicit admitted S3 endpoint"),
        )
        .expect("valid S3 endpoint");
        assert!(
            endpoint.as_str() == "http://127.0.0.1:9000/"
                && self.host == "127.0.0.1"
                && self.bucket == "arco-conformance"
                && builder
                    .get_config_value(&AmazonS3ConfigKey::Region)
                    .as_deref()
                    == Some("us-east-1"),
            "transport cases require the disposable S3 emulator"
        );
        assert!(
            self.prefix
                .strip_prefix("recovery-")
                .and_then(|prefix| prefix.split_once('-'))
                .is_some_and(|parts| <[&str; 2]>::from(parts).into_iter().all(|part| {
                    !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit())
                })),
            "transport cases require a disposable CI prefix"
        );
        for key in [
            AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
            AmazonS3ConfigKey::SkipSignature,
            AmazonS3ConfigKey::VirtualHostedStyleRequest,
            AmazonS3ConfigKey::S3Express,
        ] {
            assert_eq!(
                builder.get_config_value(&key).as_deref(),
                Some("false"),
                "transport fault requires signed path-style S3 and standard certificate verification"
            );
        }
        assert!(
            builder
                .get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::ProxyUrl))
                .is_none()
                && builder
                    .get_config_value(&AmazonS3ConfigKey::Client(
                        ClientConfigKey::ProxyCaCertificate
                    ))
                    .is_none()
                && !std::env::vars_os().any(|(name, _)| matches!(
                    name.to_ascii_uppercase().to_str(),
                    Some("HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY")
                )),
            "transport cases require direct loopback access"
        );
        endpoint
    }

    pub(super) fn observe(
        &self,
        prefix: &str,
        trace: Option<File>,
        staged_writes: Option<StagedWrites>,
    ) {
        assert!(
            HTTP.set(HttpScope {
                host: self.host.clone(),
                bucket_path: format!("/{}", self.bucket),
                prefix: format!("{prefix}/"),
                object_root: format!("/{}/{prefix}/", self.bucket),
                trace,
                writes: staged_writes.map(Mutex::new),
            })
            .is_ok(),
            "duplicate HTTP scope"
        );
        QUALIFICATION_HTTP_OBSERVER
            .set(QualificationHttpObserver { before, after })
            .unwrap();
    }
}

pub(super) fn install_transport_fault(
    dir: &Path,
    phase: &str,
    request: &RecoveryRequest,
    endpoint: &Url,
    staged: bool,
) {
    assert!(dir.file_name().and_then(|name| name.to_str()) == Some(phase));
    let target = Target::from_env().expect("admitted S3 target");
    let prefix = target.case_prefix(dir);
    let scope = AuthorityScope::workspace(TENANT, WORKSPACE).unwrap();
    let path = object_store::path::Path::parse(format!(
        "{}/{prefix}/{}/{HEAD}",
        target.bucket,
        scope.prefix()
    ))
    .unwrap();
    exact_version(&request.expected_version);
    let original: Value = serde_json::from_str(&request.expected_version).unwrap();
    let if_match = original["e_tag"].as_str().unwrap().parse().unwrap();
    let body = fs::read(dir.join("proposed-head")).unwrap();
    assert!(!body.is_empty() && body.len() <= CAP);
    QUALIFICATION_PUT_FAULT
        .set(
            QualificationPutFault::new(
                endpoint,
                &path,
                if_match,
                body.into(),
                phase == "transport-applied",
            )
            .require_exact_request(staged),
        )
        .unwrap();
}

pub(super) fn retain_transport_receipt(dir: &Path) {
    let receipt = QUALIFICATION_PUT_FAULT
        .get()
        .unwrap()
        .receipt()
        .expect("selected PUT must reach the injected cut before dispatch or after upstream HTTP response receipt");
    serde_json::to_writer(
        File::create_new(dir.join("transport.receipt.json")).unwrap(),
        &json!({
            "cut": receipt.cut,
            "injected": receipt.injected,
            "sdk_authorization_present": receipt.sdk_authorization_present,
            "if_none_match_present": receipt.if_none_match_present,
            "precondition_etag_sha256": receipt.precondition_etag_sha256,
            "request_sha256": receipt.request_sha256,
            "forwarded": receipt.forwarded,
            "upstream_status": receipt.upstream_status,
            "upstream_etag_sha256": receipt.upstream_etag_sha256,
            "upstream_version_id_sha256": receipt.upstream_version_id_sha256,
        }),
    )
    .unwrap();
}

struct HttpScope {
    host: String,
    bucket_path: String,
    prefix: String,
    object_root: String,
    trace: Option<File>,
    writes: Option<Mutex<StagedWrites>>,
}

static HTTP: OnceLock<HttpScope> = OnceLock::new();

pub(super) enum StagedWrites {
    ReadOnly,
    Seed {
        remaining: HashSet<String>,
        trace: File,
    },
    Fault {
        head: String,
        claim: String,
        attempts: String,
        used: [bool; 3],
    },
}

impl StagedWrites {
    pub(super) fn actor(phase: &str, request: &RecoveryRequest) -> Self {
        if !is_transport_phase(phase) {
            return Self::ReadOnly;
        }
        let scope = AuthorityScope::workspace(TENANT, WORKSPACE).unwrap();
        let prefix = scope.prefix();
        Self::Fault {
            head: format!("{prefix}/{HEAD}"),
            claim: format!("{prefix}/{}", claim_path(request)),
            attempts: format!("{prefix}/decision-audit/v1/attempts/"),
            used: [false; 3],
        }
    }

    fn take(&mut self, object: &str, if_match: bool, if_none_match_star: bool) -> bool {
        match self {
            Self::ReadOnly => false,
            Self::Seed { remaining, .. } => {
                !if_match && if_none_match_star && remaining.remove(object)
            }
            Self::Fault {
                head,
                claim,
                attempts,
                used: [used_claim, used_attempt, used_head],
            } => {
                let unused = if object == head.as_str() && if_match && !if_none_match_star {
                    used_head
                } else if object == claim.as_str() && !if_match && if_none_match_star {
                    used_claim
                } else if !if_match
                    && if_none_match_star
                    && object
                        .strip_prefix(attempts.as_str())
                        .and_then(|name| name.strip_suffix(".json"))
                        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
                {
                    used_attempt
                } else {
                    return false;
                };
                !std::mem::replace(unused, true)
            }
        }
    }
}

fn emit(event: &Value) {
    let scope = HTTP.get().unwrap();
    if let Some(mut trace) = scope.trace.as_ref() {
        writeln!(trace, "{event}").unwrap();
    } else if let Some(writes) = &scope.writes
        && let StagedWrites::Seed { trace, .. } = &mut *writes.lock().unwrap()
    {
        writeln!(trace, "{event}").unwrap();
    }
}

fn before(
    method: &str,
    host: &str,
    path: &str,
    list_prefix: Option<&str>,
    if_match: bool,
    if_none_match_star: bool,
) {
    let scope = HTTP.get().unwrap();
    assert_eq!(host, scope.host);
    assert!(matches!(method, "GET" | "HEAD" | "PUT"));
    if let Some(prefix) = list_prefix {
        assert_eq!(method, "GET");
        assert_eq!(path.trim_end_matches('/'), scope.bucket_path);
        assert!(prefix.starts_with(&scope.prefix));
        assert!(scope.trace.is_none(), "actor must only address objects");
        return;
    }
    let object = path
        .strip_prefix(&scope.object_root)
        .expect("request inside admitted S3 prefix");
    let object = object_store::path::Path::from_url_path(object).unwrap();
    if method == "PUT"
        && let Some(writes) = &scope.writes
    {
        assert!(
            writes
                .lock()
                .unwrap()
                .take(object.as_ref(), if_match, if_none_match_star),
            "PUT outside the staged phase budget"
        );
    }
    emit(&json!({
        "send": method, "object": object.as_ref(), "if_match": if_match,
        "if_none_match_star": if_none_match_star,
    }));
}

fn after(method: &str, retry: usize, status: Option<u16>, _: bool) {
    emit(&json!({"method": method, "retry": retry, "status": status}));
}

pub(super) fn witness_read(path: &str, bytes: &[u8], version: &str) -> Value {
    exact_version(version);
    json!({"read_witness": path, "version": version, "sha256": sha256(bytes)})
}

pub(super) fn exact_version(token: &str) {
    assert!(arco_storage_object_store::exact_provider_version(token).is_some());
    let token: Value = serde_json::from_str(token).unwrap();
    assert!(token["e_tag"].as_str().is_some_and(|etag| !etag.is_empty()));
}

pub(super) async fn seed(store: Arc<ActorStore>) -> Seed {
    // Construct the existing fixture in memory so its scratch deletes never reach S3.
    let memory = Arc::new(TracingMemoryBackend::new());
    seed_from(store, &Seed::new(memory).await, None).await
}

pub(super) async fn seed_from(
    store: Arc<ActorStore>,
    fixture: &Seed,
    staged_dir: Option<&Path>,
) -> Seed {
    let memory = fixture.storage.backend();
    let prefix = fixture.storage.scope().prefix();
    let objects = memory.list(&prefix).await.unwrap();
    let staged = staged_dir.map(|dir| {
        let case = dir.file_name().unwrap().to_str().unwrap();
        let keys: HashSet<_> = objects.iter().map(|entry| entry.path.as_str()).collect();
        assert_eq!(keys.len(), objects.len());
        assert!(keys.len() <= 64 && keys.contains(fixture.head.as_str()));
        serde_json::to_writer(File::create_new(dir.join("seed.keys.json")).unwrap(), &keys)
            .unwrap();
        let writes = HTTP.get().unwrap().writes.as_ref().unwrap();
        let mut budget = writes.lock().unwrap();
        assert!(matches!(*budget, StagedWrites::ReadOnly));
        *budget = StagedWrites::Seed {
            remaining: keys.iter().map(|key| format!("{case}/{key}")).collect(),
            trace: File::create_new(dir.join("seed.http.jsonl")).unwrap(),
        };
        writes
    });
    for object in objects {
        let path = object.path;
        if path != fixture.head {
            let result = store
                .put(
                    &path,
                    memory.get(&path).await.unwrap(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
            assert!(matches!(result, WriteResult::Success { .. }));
        }
    }
    let mut fence = fixture.fence.clone();
    fence.expected_version = put_head(
        store.as_ref(),
        &fixture.head,
        fixture.original.clone(),
        WritePrecondition::DoesNotExist,
    )
    .await;
    if let Some(writes) = staged {
        assert!(
            matches!(std::mem::replace(&mut *writes.lock().unwrap(), StagedWrites::ReadOnly),
                         StagedWrites::Seed { remaining, .. } if remaining.is_empty())
        );
    }
    exact_version(&fence.expected_version);
    Seed {
        storage: ScopedStorage::new(store, TENANT, WORKSPACE).unwrap(),
        head: fixture.head.clone(),
        original: fixture.original.clone(),
        winner: fixture.winner.clone(),
        fence,
    }
}

const LEFT: &str = "reconcile-race-left";
const RIGHT: &str = "reconcile-race-right";

pub(super) async fn park_at_outcome(dir: &Path, phase: &str) {
    // The handler reached its append, so its absence and exact witness reads have finished.
    let peer = if phase == LEFT { RIGHT } else { LEFT };
    File::create_new(dir.join(format!("{phase}.ready"))).unwrap();
    // Both decisions are stale together. Order dispatch to get a deterministic
    // precondition refusal without depending on concurrent arrival at S3.
    let gate = if phase == LEFT {
        format!("{peer}.ready")
    } else {
        format!("{peer}.result.json")
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while !dir.join(&gate).is_file() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("both fresh actors must independently reach the outcome append");
}

fn exchanges(dir: &Path, phase: &str) -> Vec<(Value, Value)> {
    let trace = fs::read_to_string(dir.join(format!("{phase}.http.jsonl"))).unwrap();
    let rows: Vec<Value> = trace
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(!rows.is_empty() && rows.len().is_multiple_of(2));
    rows.chunks_exact(2)
        .map(|pair| {
            let [request, response] = pair else {
                unreachable!("HTTP trace is paired");
            };
            assert_eq!(request["send"], response["method"]);
            (request.clone(), response.clone())
        })
        .collect()
}

pub(super) fn verify_http(dir: &Path, phase: &str, events: &[Value]) {
    let exchanges = exchanges(dir, phase);
    let sent: Vec<_> = exchanges
        .iter()
        .filter(|(req, _)| req["send"] == "PUT")
        .collect();
    let attempted: Vec<_> = events
        .iter()
        .filter(|row| row.get("put").is_some())
        .filter(|row| !(phase == "head-unapplied" && row["put"].as_str().unwrap().ends_with(HEAD)))
        .filter(|row| !(phase == "witness" && row["put"].as_str().unwrap().contains("/outcomes/")))
        .collect();
    let loses_reply = is_wire_phase(phase) || is_transport_phase(phase);
    if loses_reply {
        let (head_attempt, attempts) = attempted.split_last().unwrap();
        let (_, head_exchanges) = sent.split_at(attempts.len());
        assert!(head_attempt["put"].as_str().unwrap().ends_with(HEAD));
        let [(req, res)] = head_exchanges else {
            panic!("conditional SDK PUT must be single-attempt")
        };
        assert_eq!(req["object"], head_attempt["put"]);
        assert_eq!(req["if_match"], true);
        assert_eq!(req["if_none_match_star"], false);
        assert_eq!(res["retry"], 0);
        assert!(
            res["status"].is_null(),
            "no HEAD PUT status reached the SDK"
        );
    } else {
        assert_eq!(sent.len(), attempted.len());
    }
    for ((req, res), attempt) in sent.iter().zip(
        attempted
            .iter()
            .filter(|row| !(loses_reply && row["put"].as_str().unwrap().ends_with(HEAD))),
    ) {
        assert_eq!(req["object"], attempt["put"]);
        assert_eq!(res["retry"], 0);
        assert_eq!(
            req["if_match"],
            attempt["condition"]
                .as_str()
                .unwrap()
                .starts_with("MatchesVersion(")
        );
        assert_eq!(
            req["if_none_match_star"],
            attempt["condition"] == "DoesNotExist"
        );
        if !phase.starts_with("reconcile-race-") {
            assert_eq!(
                res["status"],
                if phase == "retry-claim" { 412 } else { 200 }
            );
        }
    }
}

pub(super) fn retain_race_result(dir: &Path, phase: &str, result: &WriteResult) {
    let (applied, version) = match result {
        WriteResult::Success { version } => (true, version),
        WriteResult::PreconditionFailed { current_version } => (false, current_version),
    };
    exact_version(version);
    fs::write(
        dir.join(format!("{phase}.result.json")),
        json!({"applied": applied, "version": version}).to_string(),
    )
    .unwrap();
}

pub(super) async fn race(
    dir: &Path,
    key: &str,
    reply: &Value,
    witness: &Value,
) -> ([u32; 2], String) {
    let (left, right) = tokio::join!(actor(dir, LEFT, 0), actor(dir, RIGHT, 0));
    let pids = [left.0, right.0];
    let mut versions = Vec::new();
    let mut proof = Vec::new();
    for (phase, (_, events), expected_status) in [(LEFT, left, 200), (RIGHT, right, 412)] {
        assert_eq!(
            events,
            [
                witness.clone(),
                put_event(key, &WritePrecondition::DoesNotExist),
                json!({"status": 200, "reply": reply}),
            ],
        );
        assert!(dir.join(format!("{phase}.ready")).is_file());
        let exchanges = exchanges(dir, phase);
        let put = exchanges
            .iter()
            .position(|(req, _)| req["send"] == "PUT")
            .unwrap();
        let (reads, writes) = exchanges.split_at(put);
        let ((request, response), later) = writes.split_first().unwrap();
        let absent = reads
            .iter()
            .position(|(req, res)| {
                req["send"] == "GET" && req["object"] == key && res["status"] == 404
            })
            .unwrap();
        let witness_read = reads
            .iter()
            .position(|(req, res)| {
                req["send"] == "GET"
                    && req["object"] == witness["read_witness"]
                    && res["status"] == 200
            })
            .unwrap();
        let head = reads
            .iter()
            .position(|(req, res)| {
                req["send"] == "GET"
                    && req["object"].as_str().unwrap().ends_with(HEAD)
                    && matches!(res["status"].as_u64(), Some(200 | 206))
            })
            .unwrap();
        assert!(absent < witness_read && witness_read < head);
        assert_eq!(request["if_none_match_star"].as_bool(), Some(true));
        assert_eq!(response["status"], expected_status);
        let matching_readback = later
            .iter()
            .any(|(req, res)| req["send"] == "GET" && req["object"] == key && res["status"] == 200);
        assert_eq!(matching_readback, expected_status == 412);
        let result: Value =
            serde_json::from_slice(&fs::read(dir.join(format!("{phase}.result.json"))).unwrap())
                .unwrap();
        assert_eq!(result["applied"], expected_status == 200);
        versions.push(result["version"].as_str().unwrap().to_owned());
        proof.push(json!({
            "phase": phase,
            "outcome_get_status": 404,
            "witness_get_status": 200,
            "witness_bytes_match": true,
            "witness_version_matches": true,
            "if_none_match": "*",
            "put_status": expected_status,
            "loser_reread_matching_outcome": matching_readback,
        }));
    }
    let [winner, loser] = versions.as_slice() else {
        unreachable!("two race result versions");
    };
    assert_eq!(winner, loser);
    fs::write(
        dir.join("race.verified.json"),
        json!({"both_ready_before_first_dispatch": true, "actors": proof}).to_string(),
    )
    .unwrap();
    (pids, winner.clone())
}

#[tokio::test]
async fn staging_offline_write_budget() {
    let fixture = Seed::new(Arc::new(TracingMemoryBackend::new())).await;
    let scope = fixture.storage.scope().prefix();
    let objects = fixture.storage.backend().list(&scope).await.unwrap();
    let mut seed = StagedWrites::Seed {
        remaining: objects.iter().map(|entry| entry.path.clone()).collect(),
        trace: tempfile::tempfile().unwrap(),
    };
    assert!(objects.iter().any(|entry| entry.path == fixture.head));
    assert!(!seed.take(&fixture.head, true, false));
    assert!(!seed.take("unplanned-object", false, true));
    for entry in objects {
        assert!(seed.take(&entry.path, false, true));
        assert!(!seed.take(&entry.path, false, true));
    }
    assert!(matches!(seed, StagedWrites::Seed { remaining, .. } if remaining.is_empty()));

    let mut cut = StagedWrites::actor("transport-applied", &fixture.fence);
    let claim = format!("{scope}/{}", claim_path(&fixture.fence));
    let attempt = format!("{scope}/decision-audit/v1/attempts/first.json");
    assert!(cut.take(&claim, false, true));
    assert!(cut.take(&attempt, false, true));
    assert!(!cut.take(&fixture.head, false, true));
    assert!(cut.take(&fixture.head, true, false));
    assert!(!cut.take(&fixture.head, true, false));
    assert!(!cut.take(&claim, false, true));
    assert!(!cut.take(&attempt, false, true));
    assert!(!StagedWrites::ReadOnly.take(&fixture.head, true, false));
}
