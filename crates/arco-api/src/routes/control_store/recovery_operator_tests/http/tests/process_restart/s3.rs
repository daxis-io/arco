//! Versioned S3 mode for the existing recovery process scenarios.

use std::sync::OnceLock;

use arco_storage_s3::S3StorageBackend;
use object_store::{QUALIFICATION_HTTP_OBSERVER, QualificationHttpObserver};

use super::*;

pub(super) struct Target {
    bucket: String,
    prefix: String,
    host: String,
}

impl Target {
    pub(super) fn from_env() -> Option<Self> {
        let bucket = std::env::var("ARCO_RECOVERY_S3_BUCKET").ok()?;
        let prefix = std::env::var("ARCO_RECOVERY_S3_PREFIX").unwrap();
        let host = std::env::var("ARCO_RECOVERY_S3_HOST").unwrap();
        assert!(!bucket.is_empty() && !host.is_empty());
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

    pub(super) fn observe(&self, dir: &Path, phase: &str, prefix: &str) {
        let trace = File::create_new(dir.join(format!("{phase}.http.jsonl"))).unwrap();
        HTTP.set((
            self.host.clone(),
            format!("/{}/{prefix}/", self.bucket),
            trace,
        ))
        .unwrap();
        QUALIFICATION_HTTP_OBSERVER
            .set(QualificationHttpObserver { before, after })
            .unwrap();
    }
}

static HTTP: OnceLock<(String, String, File)> = OnceLock::new();

fn emit(event: &Value) {
    let mut trace = &HTTP.get().unwrap().2;
    writeln!(trace, "{event}").unwrap();
}

fn before(method: &str, host: &str, path: &str, _: Option<&str>, if_match: bool) {
    let (expected, root, _) = HTTP.get().unwrap();
    assert_eq!(host, expected);
    assert!(matches!(method, "GET" | "HEAD" | "PUT"));
    let object = path
        .strip_prefix(root)
        .expect("request inside admitted S3 case");
    let object = object_store::path::Path::from_url_path(object).unwrap();
    emit(&json!({"send": method, "object": object.as_ref(), "if_match": if_match}));
}

fn after(method: &str, retry: usize, status: Option<u16>, _: bool) {
    emit(&json!({"method": method, "retry": retry, "status": status}));
}

pub(super) fn exact_version(token: &str) {
    assert!(arco_storage_object_store::exact_provider_version(token).is_some());
    let token: Value = serde_json::from_str(token).unwrap();
    assert!(token["e_tag"].as_str().is_some_and(|etag| !etag.is_empty()));
}

pub(super) async fn seed(store: Arc<ActorStore>) -> Seed {
    // Construct the existing fixture in memory so its scratch deletes never reach S3.
    let memory = Arc::new(TracingMemoryBackend::new());
    let mut seed = Seed::new(memory.clone()).await;
    let prefix = seed.storage.scope().prefix();
    for object in memory.list(&prefix).await.unwrap() {
        let path = object.path;
        if path != seed.head {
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
    seed.fence.expected_version = put_head(
        store.as_ref(),
        &seed.head,
        seed.original.clone(),
        WritePrecondition::DoesNotExist,
    )
    .await;
    exact_version(&seed.fence.expected_version);
    seed.storage = ScopedStorage::new(store, TENANT, WORKSPACE).unwrap();
    seed
}

const LEFT: &str = "reconcile-race-left";
const RIGHT: &str = "reconcile-race-right";

pub(super) async fn park_at_outcome(dir: &Path, phase: &str) {
    // Reaching this point means the handler read absence and validated the witness.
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
    assert_eq!(sent.len(), attempted.len());
    for ((req, res), attempt) in sent.iter().zip(attempted) {
        assert_eq!(req["object"], attempt["put"]);
        assert_eq!(res["retry"], 0);
        assert_eq!(
            req["if_match"],
            attempt["condition"]
                .as_str()
                .unwrap()
                .starts_with("MatchesVersion(")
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

pub(super) async fn race(dir: &Path, key: &str, reply: &Value) -> ([u32; 2], String) {
    let (left, right) = tokio::join!(actor(dir, LEFT, 0), actor(dir, RIGHT, 0));
    let mut dispositions = Vec::new();
    let pids = [left.0, right.0];
    let mut versions = Vec::new();
    for (phase, (_, events)) in [(LEFT, left), (RIGHT, right)] {
        assert_eq!(
            events,
            [
                put_event(key, &WritePrecondition::DoesNotExist),
                json!({"status": 200, "reply": reply}),
            ],
        );
        let exchanges = exchanges(dir, phase);
        let put = exchanges
            .iter()
            .position(|(req, _)| req["send"] == "PUT")
            .unwrap();
        let (reads, writes) = exchanges.split_at(put);
        let ((_, response), later) = writes.split_first().unwrap();
        assert!(reads.iter().any(|(req, res)| {
            req["send"] == "GET" && req["object"] == key && res["status"] == 404
        }));
        assert!(reads.iter().any(|(req, res)| {
            req["send"] == "GET"
                && req["object"].as_str().unwrap().ends_with(HEAD)
                && matches!(res["status"].as_u64(), Some(200 | 206))
        }));
        let disposition = response["status"].as_u64().unwrap();
        if disposition != 200 {
            assert!(later.iter().any(|(req, res)| {
                req["send"] == "GET" && req["object"] == key && res["status"] == 200
            }));
        }
        let result: Value =
            serde_json::from_slice(&fs::read(dir.join(format!("{phase}.result.json"))).unwrap())
                .unwrap();
        assert_eq!(result["applied"], disposition == 200);
        versions.push(result["version"].as_str().unwrap().to_owned());
        dispositions.push(disposition);
    }
    assert_eq!(dispositions, [200, 412]);
    let [winner, loser] = versions.as_slice() else {
        unreachable!("two race result versions");
    };
    assert_eq!(winner, loser);
    (pids, winner.clone())
}
