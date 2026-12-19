//! Run the recovery router in disposable OS processes over disk or opt-in versioned S3.
//! Closed, renamed files survive actor exit. The fixture makes no power-loss claim.

use std::fs::{self, File};
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use std::process;
use std::time::Duration;

use arco_core::storage::ObjectMeta;
use arco_storage_object_store::ObjectStoreBackend;
use object_store::local::LocalFileSystem;
use tokio::process::Command;

use super::*;

mod s3;
mod staging;

const ACTOR_DIR: &str = "ARCO_RECOVERY_PROCESS_ACTOR_DIR";
const ACTOR_PHASE: &str = "ARCO_RECOVERY_PROCESS_ACTOR_PHASE";
const TRACE_DIR: &str = "ARCO_RECOVERY_PROCESS_TRACE_DIR";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Cut {
    Claim,
    HeadUnapplied,
    HeadAdapterSucceeded,
    WireApplied,
    WireUnforwarded,
    TransportApplied,
    TransportUnforwarded,
    Witness,
}

impl Cut {
    const fn loses_reply(self) -> bool {
        matches!(
            self,
            Self::WireApplied
                | Self::WireUnforwarded
                | Self::TransportApplied
                | Self::TransportUnforwarded
        )
    }

    const fn exit_code(self) -> i32 {
        match self {
            Self::Claim => 71,
            Self::HeadUnapplied => 72,
            Self::HeadAdapterSucceeded => 73,
            Self::Witness => 74,
            Self::WireApplied
            | Self::WireUnforwarded
            | Self::TransportApplied
            | Self::TransportUnforwarded => 0,
        }
    }
}

struct ActorStore {
    inner: Box<dyn StorageBackend>,
    s3_prefix: Option<String>,
    // Actors issue one request at a time. LocalFileSystem has no CAS, so hold a
    // process-wide file lock across version checks and atomic replacements.
    _owner: Option<File>,
    trace: Option<File>,
    cut: Option<Cut>,
    race: Option<(std::path::PathBuf, String)>,
}

impl ActorStore {
    fn open(
        dir: &Path,
        trace: Option<File>,
        cut: Option<Cut>,
        phase: Option<&str>,
        staged_writes: Option<s3::StagedWrites>,
    ) -> Arc<Self> {
        let race = phase
            .filter(|phase| phase.starts_with("reconcile-race-"))
            .map(|phase| (dir.to_owned(), phase.to_owned()));
        let (inner, owner, s3_prefix) = s3::Target::from_env().map_or_else(
            || {
                let owner = File::options()
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(dir.join("owner.lock"))
                    .unwrap();
                owner.try_lock().expect("one disk fixture owner at a time");
                let local =
                    Arc::new(LocalFileSystem::new_with_prefix(dir.join("objects")).unwrap());
                let inner: Box<dyn StorageBackend> =
                    Box::new(ObjectStoreBackend::new_with_conditional_write_store(
                        local.clone(),
                        local,
                        None,
                    ));
                (inner, Some(owner), None)
            },
            |target| {
                let prefix = target.case_prefix(dir);
                if let Some(phase) = phase {
                    let http = File::create_new(dir.join(format!("{phase}.http.jsonl"))).unwrap();
                    target.observe(&prefix, Some(http), staged_writes);
                }
                (Box::new(target.backend()), None, Some(prefix))
            },
        );
        Arc::new(Self {
            inner,
            _owner: owner,
            s3_prefix,
            trace,
            cut,
            race,
        })
    }

    fn key<'a>(&self, path: &'a str) -> std::borrow::Cow<'a, str> {
        self.s3_prefix
            .as_ref()
            .map_or_else(|| path.into(), |prefix| format!("{prefix}/{path}").into())
    }

    fn log(&self, event: &Value) {
        if let Some(mut file) = self.trace.as_ref() {
            writeln!(file, "{event}").unwrap();
        }
    }

    fn cut_at(&self, cut: Cut, path: &str) {
        if self.cut == Some(cut) {
            self.log(&json!({"cut": cut.exit_code(), "path": path}));
            process::exit(cut.exit_code());
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for ActorStore {
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.log(&put_event(path, &condition));
        let head = path.ends_with(HEAD);
        if head {
            self.cut_at(Cut::HeadUnapplied, path);
        }
        if self.cut == Some(Cut::Witness) && path.contains("/decision-audit/v1/outcomes/") {
            self.log(&json!({"fault": "outcome_append_failed", "path": path}));
            return Err(arco_core::Error::storage("injected outcome append failure"));
        }
        if let Some((dir, phase)) = &self.race {
            assert!(path.contains("/decision-audit/v1/outcomes/"));
            assert!(matches!(condition, WritePrecondition::DoesNotExist));
            s3::park_at_outcome(dir, phase).await;
        }
        let key = self.key(path);
        let condition = match condition {
            WritePrecondition::MatchesVersion(expected) if self.s3_prefix.is_none() => {
                let current = self.inner.head(&key).await?.map(|meta| meta.version);
                if current.as_deref() != Some(expected.as_str()) {
                    return Ok(WriteResult::PreconditionFailed {
                        current_version: current.unwrap_or_default(),
                    });
                }
                WritePrecondition::None
            }
            other => other,
        };
        let result = self.inner.put(&key, data, condition).await;
        if head && self.cut.is_some_and(Cut::loses_reply) && result.is_err() {
            self.log(&json!({"adapter_storage_error": true}));
        }
        let result = result?;
        if let Some((dir, phase)) = &self.race {
            s3::retain_race_result(dir, phase, &result);
        }
        if let WriteResult::Success { version } = &result {
            if head {
                if self
                    .cut
                    .is_some_and(|cut| cut == Cut::HeadAdapterSucceeded || cut.loses_reply())
                {
                    self.log(&json!({"adapter_success_version": version}));
                }
                if self.cut == Some(Cut::HeadAdapterSucceeded) {
                    // Retire before the handler can observe adapter success.
                    self.cut_at(Cut::HeadAdapterSucceeded, path);
                }
            } else if path.contains("/test-recovery/approvals/") {
                self.cut_at(Cut::Claim, path);
            } else if path.contains("/test-recovery/acknowledged-effects/") {
                self.cut_at(Cut::Witness, path);
            }
        }
        Ok(result)
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(&self.key(path)).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let (bytes, meta) = self
            .inner
            .get_bounded_with_meta(&self.key(path), max)
            .await?;
        if self.race.is_some() && path.contains("/test-recovery/acknowledged-effects/") {
            self.log(&s3::witness_read(path, &bytes, &meta.version));
        }
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(&self.key(path), range).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(&self.key(path)).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(&self.key(prefix)).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.log(&json!({"delete": path}));
        assert!(self.s3_prefix.is_none(), "S3 fixture does not delete");
        self.inner.delete(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(&self.key(path), expiry).await
    }
}

fn put_event(path: &str, condition: &WritePrecondition) -> Value {
    json!({"put": path, "condition": format!("{condition:?}")})
}

#[tokio::test]
#[ignore = "child entry point for recovery_across_os_processes"]
async fn recovery_actor() {
    let dir = std::env::var_os(ACTOR_DIR).expect("actor fixture directory");
    let dir = Path::new(&dir);
    let phase = std::env::var(ACTOR_PHASE).unwrap();
    let staged = std::env::var_os(staging::ADMISSION).is_some();
    let endpoint = if staged {
        Some(staging::admit(Some((dir, &phase))).1)
    } else if dir
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(s3::is_transport_phase)
        || s3::is_transport_phase(&phase)
    {
        assert!(s3::transport_enabled());
        Some(
            s3::Target::from_env()
                .expect("admitted emulator")
                .loopback_transport_endpoint(),
        )
    } else {
        None
    };
    let cut = match phase.as_str() {
        "claim" => Some(Cut::Claim),
        "head-unapplied" => Some(Cut::HeadUnapplied),
        "head-handler-interrupted" => Some(Cut::HeadAdapterSucceeded),
        "witness" => Some(Cut::Witness),
        "wire-applied" => Some(Cut::WireApplied),
        "wire-unforwarded" => Some(Cut::WireUnforwarded),
        "transport-applied" => Some(Cut::TransportApplied),
        "transport-unforwarded" => Some(Cut::TransportUnforwarded),
        "reconcile"
        | "reconcile-replay"
        | "reconcile-race-left"
        | "reconcile-race-right"
        | "retry-claim" => None,
        _ => panic!("unknown actor phase {phase}"),
    };
    let request: RecoveryRequest =
        serde_json::from_slice(&fs::read(dir.join("approval.json")).unwrap()).unwrap();
    if s3::is_transport_phase(&phase) {
        s3::install_transport_fault(dir, &phase, &request, &endpoint.unwrap(), staged);
    }
    let trace = File::create_new(dir.join(format!("{phase}.jsonl"))).unwrap();
    let writes = staged.then(|| s3::StagedWrites::actor(&phase, &request));
    let disk = ActorStore::open(dir, Some(trace), cut, Some(&phase), writes);
    disk.log(&json!({"pid": process::id(), "phase": phase}));
    let scope = AuthorityScope::workspace(TENANT, WORKSPACE).unwrap();
    let router = operator_router(disk.clone(), &scope, std::slice::from_ref(&request));
    let uri = if phase.starts_with("reconcile") {
        RECONCILE_URI
    } else {
        URI
    };
    let response = post_as(
        router,
        uri,
        json!(request),
        WORKSPACE,
        OPERATOR_GROUP,
        OPERATOR,
    )
    .await;
    let status = response.status();
    disk.log(&json!({"status": status.as_u16(), "reply": body(response).await}));
    if s3::is_transport_phase(&phase) {
        s3::retain_transport_receipt(dir);
    }
}

async fn actor(dir: &Path, phase: &str, exit_code: i32) -> (u32, Vec<Value>) {
    let module = module_path!().split_once("::").unwrap().1;
    let mut command = Command::new(std::env::current_exe().unwrap());
    if s3::is_wire_phase(phase) {
        command.env("AWS_ENDPOINT", s3::wire_endpoint());
    }
    let child = command
        .args(["--ignored", "--exact", &format!("{module}::recovery_actor")])
        .env(ACTOR_DIR, dir)
        .env(ACTOR_PHASE, phase)
        .stdout(process::Stdio::piped())
        .stderr(process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert_ne!(pid, process::id());
    let output = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .expect("actor must exit")
        .unwrap();
    let exit = json!({"pid": pid, "parent_pid": process::id(), "phase": phase, "os_exit": output.status.code()});
    fs::write(dir.join(format!("{phase}.exit.json")), exit.to_string()).unwrap();
    assert_eq!(
        output.status.code(),
        Some(exit_code),
        "{exit}\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let trace = fs::read_to_string(dir.join(format!("{phase}.jsonl"))).unwrap();
    let mut events = trace
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    assert_eq!(events.next(), Some(json!({"pid": pid, "phase": phase})));
    let events: Vec<Value> = events.collect();
    if s3::Target::from_env().is_some() {
        s3::verify_http(dir, phase, &events);
    } else {
        report(dir, phase, &json!({"exit": exit, "events": events}));
    }
    (pid, events)
}

#[allow(clippy::print_stdout, reason = "show trace records with --nocapture")]
fn report(dir: &Path, phase: &str, event: &Value) {
    let case = dir.file_name().unwrap().to_string_lossy();
    if std::env::var_os("GITHUB_ACTIONS").is_some() {
        // The existing CI job captures passing libtest stdout.
        writeln!(
            std::io::stdout().lock(),
            "catalog-recovery {case}/{phase} {event}"
        )
        .unwrap();
    } else {
        println!("catalog-recovery {case}/{phase} {event}");
    }
}

async fn selected(disk: &ActorStore, key: &str) -> (Bytes, String) {
    let (bytes, meta) = disk.get_bounded_with_meta(key, CAP).await.unwrap();
    if disk.s3_prefix.is_some() {
        s3::exact_version(&meta.version);
    }
    (bytes, meta.version)
}

#[tokio::test]
async fn recovery_across_os_processes() {
    assert!(std::env::var_os(staging::ADMISSION).is_none());
    let retained = std::env::var_os(TRACE_DIR);
    if s3::Target::from_env().is_some() {
        assert!(
            retained.is_some(),
            "S3 qualification requires private retained evidence"
        );
    }
    let temp = retained
        .as_ref()
        .map_or_else(tempfile::tempdir, tempfile::tempdir_in)
        .unwrap();
    if retained.is_some() {
        run_process_cases(&temp.keep(), false).await;
    } else {
        run_process_cases(temp.path(), false).await;
    }
}

#[tokio::test]
#[ignore = "requires the private versioned S3 staging admission and verified actor"]
async fn recovery_transport_staging() {
    let (trace, _) = staging::admit(None);
    let root = tempfile::tempdir_in(trace).unwrap().keep();
    run_process_cases(&root, true).await;
}

#[allow(
    clippy::print_stdout,
    clippy::too_many_lines,
    reason = "retain the evidence path and keep each scenario’s cut and replay assertions together"
)]
async fn run_process_cases(root: &Path, staged: bool) {
    println!("catalog recovery process traces: {}", root.display());
    let target = s3::Target::from_env();
    if let Some(target) = &target {
        target.observe(
            &target.prefix,
            None,
            staged.then_some(s3::StagedWrites::ReadOnly),
        );
    }
    let s3_enabled = target.is_some();
    let mut pids = std::collections::HashSet::new();
    let mut cases = if staged {
        Vec::new()
    } else {
        vec![
            ("claim-only", "claim", Cut::Claim),
            ("unapplied-cas", "head-unapplied", Cut::HeadUnapplied),
            (
                "applied-handler-interrupted",
                "head-handler-interrupted",
                Cut::HeadAdapterSucceeded,
            ),
            ("exact-witness", "witness", Cut::Witness),
            ("superseded-witness", "witness", Cut::Witness),
        ]
    };
    let wire_enabled = std::env::var_os(s3::WIRE_ENDPOINT).is_some();
    let transport_enabled = s3::transport_enabled();
    if wire_enabled {
        assert!(s3_enabled, "wire cuts require versioned loopback S3");
        cases.extend([
            ("wire-applied", "wire-applied", Cut::WireApplied),
            ("wire-unforwarded", "wire-unforwarded", Cut::WireUnforwarded),
        ]);
    }
    if transport_enabled {
        target
            .as_ref()
            .expect("transport fault requires an admitted S3 target")
            .loopback_transport_endpoint();
    }
    if transport_enabled || staged {
        cases.extend([
            (
                "transport-applied",
                "transport-applied",
                Cut::TransportApplied,
            ),
            (
                "transport-unforwarded",
                "transport-unforwarded",
                Cut::TransportUnforwarded,
            ),
        ]);
    }
    let matched_seed = if wire_enabled || transport_enabled || staged {
        Some(Seed::new(Arc::new(TracingMemoryBackend::new())).await)
    } else {
        None
    };
    for (scenario, phase, cut) in cases {
        let dir = root.join(scenario);
        fs::create_dir_all(dir.join("objects")).unwrap();
        let seed = ActorStore::open(&dir, None, None, None, None);
        let Seed {
            storage,
            head,
            original,
            winner,
            fence: request,
        } = if s3_enabled {
            assert!(seed.list("").await.unwrap().is_empty(), "occupied S3 case");
            if cut.loses_reply() {
                s3::seed_from(
                    seed,
                    matched_seed.as_ref().unwrap(),
                    staged.then_some(dir.as_path()),
                )
                .await
            } else {
                s3::seed(seed).await
            }
        } else {
            Seed::new(seed).await
        };
        let scope = storage.scope().clone();
        if cut.loses_reply() {
            assert_eq!(
                storage
                    .backend()
                    .get_bounded_with_meta(&head, CAP)
                    .await
                    .map(|(bytes, meta)| (bytes, meta.version))
                    .unwrap(),
                (original.clone(), request.expected_version.clone())
            );
        }
        drop(storage);
        let prefix = scope.prefix();
        let audit_scope = DecisionAuditScope::new(&scope);
        let claim_key = format!("{prefix}/{}", claim_path(&request));
        fs::write(
            dir.join("approval.json"),
            serde_json::to_vec(&request).unwrap(),
        )
        .unwrap();
        let mut effect: Head = serde_json::from_slice(&original).unwrap();
        effect.native_create_retry = Some(CreateRetry::Fenced {
            pointer_sha256: request.pointer_sha256.clone(),
            request: request.create.clone(),
            generation: 3,
            decision: request.decision.clone(),
        });
        let effect = encode(&effect);
        if s3::is_transport_phase(phase) {
            fs::write(dir.join("proposed-head"), &effect).unwrap();
        }

        let (interrupted_pid, events) = actor(&dir, phase, cut.exit_code()).await;
        assert!(pids.insert(interrupted_pid));
        let disk = ActorStore::open(&dir, None, None, None, None);
        let claim_record = selected(&disk, &claim_key).await;
        let claim: ApprovalClaim = serde_json::from_slice(&claim_record.0).unwrap();
        let id = &claim.attempt_id;
        assert_eq!(
            claim.binding,
            request_binding(&audit_scope, OPERATOR, &request).unwrap()
        );
        let attempt_key = format!("{prefix}/decision-audit/v1/attempts/{id}.json");
        let outcome_key = format!("{prefix}/decision-audit/v1/outcomes/{id}.json");
        let witness_key = format!("{prefix}/{}", effect_path(id));
        let mut expected = vec![put_event(&claim_key, &WritePrecondition::DoesNotExist)];
        if cut != Cut::Claim {
            expected.push(put_event(&attempt_key, &WritePrecondition::DoesNotExist));
            expected.push(put_event(
                &head,
                &WritePrecondition::MatchesVersion(request.expected_version.clone()),
            ));
        }
        if cut == Cut::Witness {
            expected.push(put_event(&outcome_key, &WritePrecondition::DoesNotExist));
            expected.push(json!({"fault": "outcome_append_failed", "path": outcome_key}));
            expected.push(put_event(&witness_key, &WritePrecondition::DoesNotExist));
        }
        let selected_head = selected(&disk, &head).await;
        if cut.loses_reply() {
            expected.push(json!({"adapter_storage_error": true}));
            expected.push(
                json!({"status": 503, "reply": {"disposition": "unresolved", "attemptId": id}}),
            );
        } else {
            let cut_key = match cut {
                Cut::Claim => &claim_key,
                Cut::HeadUnapplied | Cut::HeadAdapterSucceeded => &head,
                Cut::Witness => &witness_key,
                Cut::WireApplied
                | Cut::WireUnforwarded
                | Cut::TransportApplied
                | Cut::TransportUnforwarded => unreachable!(),
            };
            if cut == Cut::HeadAdapterSucceeded {
                expected.push(json!({"adapter_success_version": selected_head.1}));
            }
            expected.push(json!({"cut": cut.exit_code(), "path": cut_key}));
        }
        assert_eq!(events, expected, "{scenario}");

        if matches!(
            cut,
            Cut::HeadAdapterSucceeded | Cut::Witness | Cut::WireApplied | Cut::TransportApplied
        ) {
            assert_eq!(selected_head.0, effect);
            assert_ne!(selected_head.1, request.expected_version);
        } else {
            assert_eq!(selected_head.0, original);
            assert_eq!(selected_head.1, request.expected_version);
        }
        let attempt_record = if cut == Cut::Claim {
            assert!(disk.head(&attempt_key).await.unwrap().is_none());
            None
        } else {
            let sink = DurableAuditSink::new(disk.clone());
            let attempt = sink.load_attempt(&audit_scope, id).await.unwrap();
            assert_eq!(
                attempt.fields().reason,
                attempt_reason(&request, &claim.binding)
            );
            assert_eq!(attempt.fields().operation, OPERATION);
            assert_eq!(attempt.fields().principal, OPERATOR);
            assert_eq!(attempt.fields().watermark, request.expected_version);
            Some(selected(&disk, &attempt_key).await)
        };
        assert!(disk.head(&outcome_key).await.unwrap().is_none());
        let witness_record = if cut == Cut::Witness {
            let record = selected(&disk, &witness_key).await;
            let witness: AcknowledgedEffect = serde_json::from_slice(&record.0).unwrap();
            assert!(witness.claim == claim);
            assert_eq!(witness.version, selected_head.1);
            assert_eq!(witness.image_sha256, sha256(&selected_head.0));
            Some(record)
        } else {
            assert!(disk.head(&witness_key).await.unwrap().is_none());
            None
        };
        fs::write(
            dir.join(format!("{phase}.verified.json")),
            json!({
                "claim_key": claim_key,
                "attempt_key": attempt_key,
                "outcome_version": Value::Null,
                "head_version": selected_head.1,
                "head_sha256": sha256(&selected_head.0),
                "original_head_sha256": sha256(&original),
                "proposed_head_sha256": sha256(&effect),
                "claim_version": claim_record.1,
                "attempt_version": attempt_record.as_ref().map(|(_, version)| version),
                "witness_version": witness_record.as_ref().map(|(_, version)| version),
            })
            .to_string(),
        )
        .unwrap();
        let selected_head = if scenario == "superseded-witness" {
            let version = put_head(
                disk.as_ref(),
                &head,
                winner.clone(),
                WritePrecondition::MatchesVersion(selected_head.1.clone()),
            )
            .await;
            assert_ne!(version, selected_head.1);
            assert_eq!(
                selected(&disk, &head).await,
                (winner.clone(), version.clone())
            );
            (winner, version)
        } else {
            selected_head
        };
        let (status, reply) = if cut == Cut::Claim {
            (503, json!({"disposition": "claimed_attempt_missing"}))
        } else if scenario == "exact-witness" {
            (200, json!({"disposition": "committed", "attemptId": id}))
        } else {
            (503, json!({"disposition": "unresolved", "attemptId": id}))
        };
        let mut outcome_record = None;
        drop(disk);
        for phase in ["reconcile", "reconcile-replay"] {
            let race_version = if s3_enabled && status == 200 && phase == "reconcile" {
                let (bytes, version) = witness_record.as_ref().unwrap();
                let witness = s3::witness_read(&witness_key, bytes, version);
                let (pids_in_race, version) = s3::race(&dir, &outcome_key, &reply, &witness).await;
                for pid in pids_in_race {
                    assert!(pids.insert(pid));
                }
                Some(version)
            } else {
                let (pid, events) = actor(&dir, phase, 0).await;
                assert!(pids.insert(pid));
                let mut expected = Vec::new();
                if status == 200 && phase == "reconcile" {
                    expected.push(put_event(&outcome_key, &WritePrecondition::DoesNotExist));
                }
                expected.push(json!({"status": status, "reply": reply}));
                assert_eq!(events, expected, "{scenario}/{phase}");
                None
            };

            let disk = ActorStore::open(&dir, None, None, None, None);
            let observed_head = selected(&disk, &head).await;
            assert_eq!(observed_head, selected_head);
            assert_eq!(selected(&disk, &claim_key).await, claim_record);
            for (key, record) in [
                (&attempt_key, &attempt_record),
                (&witness_key, &witness_record),
            ] {
                if let Some(record) = record {
                    assert_eq!(&selected(&disk, key).await, record);
                } else {
                    assert!(disk.head(key).await.unwrap().is_none());
                }
            }
            if status == 200 {
                let sink = DurableAuditSink::new(disk.clone());
                let attempt = sink.load_attempt(&audit_scope, id).await.unwrap();
                assert_eq!(
                    sink.attempt_outcome(&attempt).await.unwrap(),
                    Some(DecisionAuditOutcome::Committed)
                );
                let stored = selected(&disk, &outcome_key).await;
                if let Some(version) = race_version {
                    assert_eq!(stored.1, version);
                }
                if let Some(record) = outcome_record.as_ref() {
                    assert_eq!(&stored, record);
                }
                outcome_record = Some(stored);
            } else {
                assert!(disk.head(&outcome_key).await.unwrap().is_none());
            }
            let evidence = json!({
                "head_key": head,
                "outcome_key": outcome_key,
                "head_before_version": selected_head.1,
                "head_before_sha256": sha256(&selected_head.0),
                "head_version": observed_head.1,
                "head_sha256": sha256(&observed_head.0),
                "claim_version": claim_record.1,
                "attempt_version": attempt_record.as_ref().map(|(_, version)| version),
                "witness_version": witness_record.as_ref().map(|(_, version)| version),
                "outcome_version": outcome_record.as_ref().map(|(_, version)| version),
            });
            if !s3_enabled {
                report(&dir, phase, &evidence);
            }
            fs::write(
                dir.join(format!("{phase}.verified.json")),
                evidence.to_string(),
            )
            .unwrap();
        }
        if cut == Cut::Claim {
            let (pid, events) = actor(&dir, "retry-claim", 0).await;
            assert!(pids.insert(pid));
            let [put, response] = events.as_slice() else {
                panic!("unexpected claim retry: {events:?}")
            };
            assert_eq!(
                put,
                &put_event(&claim_key, &WritePrecondition::DoesNotExist)
            );
            assert_eq!(response["status"], 409);
            assert_eq!(
                response["reply"]["message"],
                "recovery approval was already consumed"
            );
            let disk = ActorStore::open(&dir, None, None, None, None);
            assert_eq!(selected(&disk, &claim_key).await, claim_record);
            assert_eq!(selected(&disk, &head).await, selected_head);
            assert!(
                disk.list(&format!("{prefix}/decision-audit/v1"))
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(disk.head(&witness_key).await.unwrap().is_none());
        }
    }
    if s3_enabled {
        println!(
            "versioned S3 reconciliation passed: {} retired actors; two conditional outcome PUTs, one acknowledged; zero reconciliation or replay authority PUTs",
            pids.len()
        );
    }
}
