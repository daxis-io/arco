#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use super::callbacks::Callback;
use super::*;
use crate::error::MissingPointerReason;
use crate::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskDef, TriggerInfo,
};
use arco_core::storage::MemoryBackend;
use std::sync::Arc;

pub(super) mod pending_admission;
mod retry_recovery;
mod selected_terminal;
mod settled_history;
mod wake_delivery;

#[test]
fn worker_pull_credentials_are_redacted_in_diagnostics() {
    let key = *b"worker-pull-claim-key-sentinel!!";
    let url =
        "https://user:url-password-sentinel@worker.example/worker-pull?sig=url-query-sentinel";
    let control = "operator-control-token-sentinel-0000";
    let session = "worker-session-token-sentinel-0000";
    let callback_token = "worker-callback-token-sentinel";
    let config: WorkerPullConfig = serde_json::from_value(serde_json::json!({
        "permits": 1,
        "callbackBaseUrl": url,
        "claimKey": key,
        "controlToken": control,
        "sessions": {"left": session},
    }))
    .unwrap();
    assert_eq!(config.claim_key.expose(), &key);
    assert_eq!(config.callback_base_url.expose_str(), url);
    assert_eq!(config.control_token.expose_str(), control);
    assert_eq!(config.sessions["left"].expose_str(), session);
    let callback = Callback {
        task_id: "test-task",
        session: "left",
        attempt: 1,
        attempt_id: "test-attempt",
        token: callback_token.into(),
    };
    let debug = format!("{config:?} {callback:?}");
    let key_debug = format!("{key:?}");
    let display = format!(
        "{} {} {} {} {}",
        config.claim_key,
        config.callback_base_url,
        config.control_token,
        config.sessions["left"],
        callback.token,
    );
    let error = WorkerPull::new(storage(), config)
        .err()
        .unwrap()
        .to_string();
    for (field, sentinel) in [
        ("claim_key", key_debug.as_str()),
        ("callback_base_url password", "url-password-sentinel"),
        ("callback_base_url query", "url-query-sentinel"),
        ("control_token", control),
        ("sessions", session),
        ("callback token", callback_token),
    ] {
        for (format, text) in [
            ("Debug", &debug),
            ("Display", &display),
            ("validation", &error),
        ] {
            assert!(!text.contains(sentinel), "{field} leaked in {format}");
        }
    }
    assert!(debug.contains("[REDACTED]"));
    assert_eq!(error, "invalid worker-pull host configuration");
}

#[test]
fn worker_pull_analytical_location_stays_opaque_in_debug_and_round_trips() {
    let location = "s3://warehouse/tables/demo?sig=analytical-location-sentinel";
    let raw = serde_json::json!({
        "tableId": "demo",
        "tableRoot": "tables/demo",
        "analyticalLocation": location,
        "principal": "operator",
    });
    let target: NativeDeltaTarget = serde_json::from_value(raw.clone()).unwrap();
    assert!(!format!("{target:?}").contains("analytical-location-sentinel"));
    assert_eq!(
        target.analytical_location.as_ref().unwrap().to_string(),
        "[REDACTED]"
    );
    assert_eq!(serde_json::to_value(&target).unwrap(), raw);
}

fn storage() -> ScopedStorage {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "pull").unwrap();
    futures::executor::block_on(MicroCompactor::provision_workspace(&storage)).unwrap();
    storage
}

fn plan(run_id: &str, tasks: usize) -> AcceptedRunPlan {
    let plan_id = format!("plan-{run_id}");
    let tasks: Vec<_> = (0..tasks)
        .map(|index| TaskDef {
            key: format!("task-{index:03}"),
            depends_on: Vec::new(),
            asset_key: None,
            partition_key: None,
            max_attempts: 2,
            heartbeat_timeout_sec: 12,
            requires_visible_output: false,
        })
        .collect();
    AcceptedRunPlan {
        version: 1,
        manifest: None,
        native_delta: None,
        task_payloads: tasks
            .iter()
            .map(|task| (task.key.clone(), serde_json::json!({"work": task.key})))
            .collect(),
        events: vec![
            OrchestrationEvent::new(
                "tenant",
                "pull",
                OrchestrationEventData::RunTriggered {
                    run_id: run_id.into(),
                    plan_id: plan_id.clone(),
                    trigger: TriggerInfo::Manual {
                        user_id: "operator".into(),
                    },
                    root_assets: vec![],
                    run_key: Some(run_id.into()),
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            ),
            OrchestrationEvent::new(
                "tenant",
                "pull",
                OrchestrationEventData::PlanCreated {
                    run_id: run_id.into(),
                    plan_id,
                    tasks,
                },
            ),
        ],
    }
}

fn config() -> WorkerPullConfig {
    WorkerPullConfig {
        permits: 1,
        callback_base_url: "http://127.0.0.1:8090".into(),
        claim_key: [42; 32].into(),
        control_token: "operator-control-credential-123456".into(),
        sessions: BTreeMap::from([
            (
                "left".into(),
                "first-worker-session-credential-123456".into(),
            ),
            (
                "right".into(),
                "second-worker-session-credential-123456".into(),
            ),
        ]),
    }
}

fn native_plan(run: &str, table: &str) -> AcceptedRunPlan {
    let mut accepted = plan(run, 1);
    let OrchestrationEventData::PlanCreated { tasks, .. } = &mut accepted.events[1].data else {
        panic!("expected plan");
    };
    tasks[0].requires_visible_output = true;
    accepted.native_delta = Some(NativeDeltaTarget {
        table_id: table.into(),
        table_root: format!("tables/{table}"),
        analytical_location: Some(
            format!("s3://analytical/approved/tenant=proof/workspace=wake/tables/{table}/").into(),
        ),
        principal: "operator".into(),
    });
    accepted.with_rivers_retry_policy().unwrap()
}

#[tokio::test]
async fn native_output_plan_accepts_computation_only_upstream() {
    let table = "00000000-0000-4000-8000-000000000010";
    let mut accepted = native_plan("mixed", table);
    let OrchestrationEventData::PlanCreated { tasks, .. } = &mut accepted.events[1].data else {
        panic!("expected plan");
    };
    let mut upstream = tasks[0].clone();
    upstream.key = "upstream".into();
    upstream.asset_key = Some("upstream".into());
    upstream.requires_visible_output = false;
    tasks[0].depends_on.push(upstream.key.clone());
    tasks.push(upstream);
    accepted
        .task_payloads
        .insert("upstream".into(), serde_json::json!({"work":"upstream"}));
    WorkerPull::validate_plan(&accepted).unwrap();
    let host = WorkerPull::new(storage(), config())
        .unwrap()
        .with_native_delta_table(table.into());
    host.accept_plan(&accepted).await.unwrap();
}

async fn select_replacement_native_intent(
    host: &WorkerPull,
    clock: &ManualClock,
    table: &str,
) -> (Box<ClaimGrant>, NativeDeltaIntent) {
    host.accept_plan(&native_plan("native", table))
        .await
        .unwrap();
    let a = grant(host.claim("left", "attempt-a").await.unwrap());
    let a_start = started_request(&a, "left");
    assert_eq!(
        callback(host, &a, "started", &a_start).await.0,
        StatusCode::OK
    );
    let stage = NativeDeltaStage {
        object_version: "stage-version".into(),
        sha256: "a".repeat(64),
        byte_size: 50,
    };
    assert_eq!(
        host.native_delta_claim(&a.envelope.task_id, &a.envelope.task_token, &a_start)
            .await
            .unwrap()
            .generation,
        a.generation
    );
    clock.jump(13);
    host.advance().await.unwrap();
    clock.jump(31);
    host.advance().await.unwrap();
    let b = grant(host.claim("right", "attempt-b").await.unwrap());
    assert_eq!(b.envelope.attempt, 2);
    assert!(matches!(
        host.authorize_native_delta(
            &a.envelope.task_id,
            &a.envelope.task_token,
            &a_start,
            &stage,
            "abandoned"
        )
        .await,
        Err(PullError::Conflict(_))
    ));
    assert!(host.pending_native_delta().await.unwrap().is_none());
    let b_start = started_request(&b, "right");
    assert_eq!(
        callback(host, &b, "started", &b_start).await.0,
        StatusCode::OK
    );
    let intent = host
        .authorize_native_delta(
            &b.envelope.task_id,
            &b.envelope.task_token,
            &b_start,
            &stage,
            "owner-key",
        )
        .await
        .unwrap();
    (b, intent)
}

#[tokio::test]
async fn native_delta_intent_orders_with_reassignment_and_keeps_the_permit_until_receipt() {
    let storage = storage();
    let clock = ManualClock::new();
    let table = "9122e377-55dd-4a31-9e54-3e37bb2e5a0b";
    let reopen = || {
        clock.attach(
            WorkerPull::new(storage.clone(), config())
                .unwrap()
                .with_native_delta_table(table.into()),
        )
    };
    let host = reopen();
    let (b, intent) = Box::pin(select_replacement_native_intent(&host, &clock, table)).await;
    assert!(!host.close_native_delta_admission().await.unwrap());
    drop(host);
    let restarted = reopen();
    assert!(!restarted.close_native_delta_admission().await.unwrap());
    clock.jump(13);
    restarted
        .cancel_run(CancelRunRequest {
            run_id: b.envelope.run_id.clone(),
            reason: None,
            requested_by: "operator".into(),
        })
        .await
        .unwrap();
    restarted.advance().await.unwrap();
    assert!(matches!(
        restarted.claim("left", "after-cancel").await.unwrap(),
        ClaimReply::Busy
    ));
    assert_eq!(
        restarted.pending_native_delta().await.unwrap(),
        Some(intent.clone())
    );
    let log = DeltaLogIdentity {
        version: 1,
        path: "delta/1.json".into(),
        object_version: "log-version".into(),
        etag: Some("log-etag".into()),
        sha256: "b".repeat(64),
    };
    let receipt = restarted.finish_native_delta(&intent, &log).await.unwrap();
    assert_eq!(receipt.attempt, 2);
    assert_eq!(receipt.generation, b.generation);
    assert_eq!(
        reopen().finish_native_delta(&intent, &log).await.unwrap(),
        receipt
    );
    assert!(restarted.pending_native_delta().await.unwrap().is_none());
    assert!(restarted.close_native_delta_admission().await.unwrap());
    let (selected, _) = restarted.compactor.load_state().await.unwrap();
    assert_eq!(selected.worker_pull.unwrap().permits, [None]);
}

#[tokio::test]
async fn native_delta_closure_fences_a_previously_read_claim_and_survives_restart() {
    let storage = storage();
    let clock = ManualClock::new();
    let table = "9122e377-55dd-4a31-9e54-3e37bb2e5a0b";
    let reopen = || {
        clock.attach(
            WorkerPull::new(storage.clone(), config())
                .unwrap()
                .with_native_delta_table(table.into()),
        )
    };
    let host = reopen();
    let accepted = native_plan("native", table);
    host.accept_plan(&accepted).await.unwrap();
    let claim = grant(host.claim("left", "preparing").await.unwrap());
    let start = started_request(&claim, "left");
    assert_eq!(
        callback(&host, &claim, "started", &start).await.0,
        StatusCode::OK
    );
    let task = &claim.envelope;
    host.native_delta_claim(&task.task_id, &task.task_token, &start)
        .await
        .unwrap();
    assert!(reopen().close_native_delta_admission().await.unwrap());
    let stage = NativeDeltaStage {
        object_version: "stage-version".into(),
        sha256: "a".repeat(64),
        byte_size: 50,
    };
    assert!(matches!(
        host.authorize_native_delta(&task.task_id, &task.task_token, &start, &stage, "late")
            .await,
        Err(PullError::Conflict(
            "native Delta publication admission is closed"
        ))
    ));
    let restarted = reopen();
    assert!(restarted.close_native_delta_admission().await.unwrap());
    assert!(restarted.pending_native_delta().await.unwrap().is_none());
    let revision = restarted
        .compactor
        .selected_worker_pull_manifest()
        .await
        .unwrap()
        .unwrap()
        .revision_ulid;
    assert_eq!(restarted.accept_plan(&accepted).await.unwrap(), revision);
    assert!(matches!(
        restarted.accept_plan(&native_plan("late", table)).await,
        Err(PullError::Conflict(
            "native Delta publication admission is closed"
        ))
    ));
    restarted.accept_plan(&plan("synthetic", 1)).await.unwrap();
}

#[tokio::test]
async fn idle_wake_observes_selected_deadline_while_a_writer_holds_the_lock() {
    let storage = storage();
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
    host.accept_plan(&plan("held", 1)).await.unwrap();
    let ClaimReply::Granted { grant } = host.claim("left", "held").await.unwrap() else {
        panic!("claim missing");
    };
    let (selected, _) = host.compactor.load_state().await.unwrap();
    let path = orchestration_compaction_lock_path();
    let lock = DistributedLock::new(storage.backend().clone(), path);
    let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
    let held = storage.backend().get(path).await.unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(1), host.advance()).await;
    let after = storage.backend().get(path).await.unwrap();
    guard.release().await.unwrap();

    let reply = reply
        .expect("an idle wake must not wait for the writer")
        .unwrap();
    assert_eq!(after, held);
    assert_eq!(reply.observed_revision, selected.revision_ulid);
    assert_eq!(reply.advanced, 0);
    assert!(!reply.immediate_work);
    assert_eq!(reply.next_deadline, Some(grant.start_before));
}

#[tokio::test]
async fn competing_workers_recover_only_the_visible_winner_at_capacity() {
    let host = WorkerPull::new(storage(), config()).unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let (left, right) = tokio::join!(host.claim("left", "one"), host.claim("right", "two"));
    let (left, right) = (left.unwrap(), right.unwrap());
    let (generation, session, request, other) = match (left, right) {
        (ClaimReply::Granted { grant }, ClaimReply::Busy) => (grant, "left", "one", "right"),
        (ClaimReply::Busy, ClaimReply::Granted { grant }) => (grant, "right", "two", "left"),
        results => panic!("exactly one worker must win: {results:?}"),
    };
    let ClaimReply::Granted { grant: replay } = host.claim(session, request).await.unwrap() else {
        panic!("missing replayed grant");
    };
    assert_eq!(generation.generation, replay.generation);
    assert_eq!(generation.envelope, replay.envelope);
    assert!(host.claim(other, request).await.is_err());
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(fold.runs.len(), 1);
    assert_eq!(fold.dispatch_outbox.len(), 1);
}

use crate::orchestration::persistent_flow_backend;

use std::{
    ops::Range,
    sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicUsize, Ordering},
};

use arco_core::LockInfo;
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_worker_contract::{
    ErrorCategory, HeartbeatRequest, TaskCompletedRequest, TaskError, TaskStartedRequest,
    WorkerOutcome,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use bytes::Bytes;
use serde_json::Value;
use tokio::sync::Notify;
use tower::ServiceExt;

struct ManualClock(Arc<AtomicI64>);

impl ManualClock {
    fn new() -> Self {
        Self(Arc::new(AtomicI64::new(Utc::now().timestamp_millis())))
    }

    fn attach(&self, mut host: WorkerPull) -> WorkerPull {
        let clock = self.0.clone();
        host.clock = Arc::new(move || {
            DateTime::from_timestamp_millis(clock.load(Ordering::SeqCst)).unwrap()
        });
        host
    }

    fn jump(&self, seconds: i64) {
        self.0.fetch_add(seconds * 1_000, Ordering::SeqCst);
    }
}

#[repr(u8)]
#[derive(Clone, Copy)]
enum Fault {
    None,
    Before,
    After,
    Pause,
    Read,
    ReadBack,
    Recheck,
    TimeoutAfter,
    TimeoutReadBack,
    PauseProjection,
    PauseFirstL0Read,
    FirstL0ReadPaused,
    ArmPauseHead,
    PauseHead,
    ChangeReceiptAfter,
    ReadChangedReceipt,
    OmitSnapshots,
    PauseSnapshotHold,
    PausePreparedSnapshot,
    ArmPausePublication,
    PausePublication,
    ArmPublicationReadBack,
    ArmPausePublicationAck,
    PausePublicationAck,
    PauseLostClaimReply,
    UnchangedClaimToken,
    LoseLockAcquisitionReply,
    PauseLockFloor,
    BumpPointerBeforeCas,
}

struct FaultBackend {
    inner: Arc<dyn StorageBackend>,
    armed: AtomicU8,
    bind_pointer_reads: bool,
    blank_pointer_token: bool,
    delayed_put: std::sync::Mutex<Option<(String, Bytes, WritePrecondition)>>,
    pointer_writes: std::sync::Mutex<Vec<(WritePrecondition, WriteResult)>>,
    projection_reads: AtomicUsize,
    lock_acquisitions: AtomicUsize,
    hold_release: AtomicBool,
    arrived: Notify,
    resume: Notify,
    later_l0_read: Notify,
}

impl FaultBackend {
    fn new(inner: Arc<dyn StorageBackend>) -> Self {
        let storage = ScopedStorage::new(inner.clone(), "tenant", "pull").unwrap();
        futures::executor::block_on(MicroCompactor::provision_workspace(&storage)).unwrap();
        Self::unprovisioned(inner)
    }

    fn unprovisioned(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            armed: AtomicU8::new(0),
            bind_pointer_reads: false,
            blank_pointer_token: false,
            delayed_put: std::sync::Mutex::default(),
            pointer_writes: std::sync::Mutex::default(),
            projection_reads: AtomicUsize::new(0),
            lock_acquisitions: AtomicUsize::new(0),
            hold_release: AtomicBool::new(false),
            arrived: Notify::new(),
            resume: Notify::new(),
            later_l0_read: Notify::new(),
        }
    }

    fn with_bound_pointer_reads(mut self) -> Self {
        self.bind_pointer_reads = true;
        self
    }

    fn arm(&self, fault: Fault) {
        assert_eq!(self.armed.swap(fault as u8, Ordering::SeqCst), 0);
    }

    fn move_fault(&self, current: Fault, next: Fault) -> bool {
        self.armed
            .compare_exchange(
                current as u8,
                next as u8,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
    }

    fn take_projection_reads(&self) -> usize {
        self.projection_reads.swap(0, Ordering::SeqCst)
    }

    fn take_lock_acquisitions(&self) -> usize {
        self.lock_acquisitions.swap(0, Ordering::SeqCst)
    }

    fn pointer(path: &str) -> bool {
        path.ends_with(crate::paths::orchestration_manifest_pointer_path())
    }

    fn scope(self: &Arc<Self>) -> ScopedStorage {
        ScopedStorage::new(self.clone(), "tenant", "pull").unwrap()
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultBackend {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        if !self.bind_pointer_reads
            || (!Self::pointer(path) && path != orchestration_compaction_lock_path())
        {
            return Err(arco_core::Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            });
        }
        if Self::pointer(path) && self.move_fault(Fault::Read, Fault::None) {
            return Err(arco_core::Error::storage(
                "fixture: selected pointer read failed",
            ));
        }
        let (body, mut meta) = self.inner.get_bounded_with_meta(path, max_bytes).await?;
        if self.blank_pointer_token {
            meta.version.clear();
        }
        Ok((body, meta))
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let l0 = path.contains("/state/orchestration/l0/");
        if l0 || path.contains("/state/orchestration/base/") {
            self.projection_reads.fetch_add(1, Ordering::SeqCst);
            if self.move_fault(Fault::PauseProjection, Fault::None) {
                self.arrived.notify_one();
                self.resume.notified().await;
            }
        }
        if l0 {
            if self.move_fault(Fault::PauseFirstL0Read, Fault::FirstL0ReadPaused) {
                self.arrived.notify_one();
                self.resume.notified().await;
                assert!(self.move_fault(Fault::FirstL0ReadPaused, Fault::None));
            } else if self.armed.load(Ordering::SeqCst) == Fault::FirstL0ReadPaused as u8 {
                self.later_l0_read.notify_one();
            }
        }
        if Self::pointer(path) {
            if self.move_fault(Fault::Read, Fault::None) {
                return Err(arco_core::Error::storage(
                    "fixture: selected pointer read failed",
                ));
            }
            if self.move_fault(Fault::TimeoutReadBack, Fault::None) {
                std::future::pending::<()>().await;
            }
            self.move_fault(Fault::ArmPauseHead, Fault::PauseHead);
        }
        let bytes = self.inner.get(path).await?;
        if path.ends_with("/fixture/snapshot-hold")
            && self.move_fault(Fault::PauseSnapshotHold, Fault::None)
        {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
        if path.contains("/state/orchestration/manifests/")
            && self.move_fault(Fault::ReadChangedReceipt, Fault::None)
        {
            let mut manifest: OrchestrationManifest = serde_json::from_slice(&bytes).unwrap();
            let receipt = manifest
                .worker_pull
                .as_mut()
                .unwrap()
                .receipts
                .get_mut("first")
                .unwrap();
            receipt.completion.as_mut().unwrap().accepted_at -= TimeDelta::seconds(1);
            return Ok(serde_json::to_vec(&manifest).unwrap().into());
        }
        Ok(bytes)
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if path.contains("/state/orchestration/manifests/") {
            self.move_fault(Fault::ArmPausePublication, Fault::PausePublication);
            self.move_fault(Fault::ArmPublicationReadBack, Fault::ReadBack);
            self.move_fault(Fault::ArmPausePublicationAck, Fault::PausePublicationAck);
            if self.move_fault(Fault::PausePreparedSnapshot, Fault::None) {
                self.arrived.notify_one();
                self.resume.notified().await;
            }
        }
        let lock = (path == orchestration_compaction_lock_path())
            .then(|| serde_json::from_slice::<LockInfo>(&data).unwrap());
        if lock
            .as_ref()
            .is_some_and(|info| info.expires_at == DateTime::<Utc>::UNIX_EPOCH)
            && self.move_fault(Fault::PauseLockFloor, Fault::None)
        {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
        if lock.as_ref().is_some_and(LockInfo::is_expired)
            && self.hold_release.swap(false, Ordering::SeqCst)
        {
            assert!(matches!(
                &precondition,
                WritePrecondition::MatchesVersion(_)
            ));
            self.arrived.notify_one();
            self.resume.notified().await;
        }
        let armed = self.armed.load(Ordering::SeqCst);
        let fault = if Self::pointer(path)
            && armed != Fault::ArmPausePublication as u8
            && armed != Fault::ArmPublicationReadBack as u8
            && armed != Fault::ArmPausePublicationAck as u8
            && armed != Fault::PausePreparedSnapshot as u8
        {
            self.armed.swap(Fault::None as u8, Ordering::SeqCst)
        } else {
            Fault::None as u8
        };
        if fault == Fault::Before as u8 {
            return Err(arco_core::Error::storage(
                "fixture: response lost before pointer CAS",
            ));
        }
        if fault == Fault::Pause as u8 {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
        if fault == Fault::PausePublication as u8 {
            *self.delayed_put.lock().unwrap() =
                Some((path.to_owned(), data.clone(), precondition.clone()));
            self.arrived.notify_one();
            self.resume.notified().await;
        }
        if fault == Fault::Recheck as u8 {
            return Ok(WriteResult::PreconditionFailed {
                current_version: "fixture-conflict".into(),
            });
        }
        let unchanged_token = if fault == Fault::UnchangedClaimToken as u8 {
            let WritePrecondition::MatchesVersion(version) = &precondition else {
                panic!("claim did not use pointer CAS");
            };
            Some(version.clone())
        } else {
            None
        };
        if fault == Fault::BumpPointerBeforeCas as u8 {
            assert!(matches!(
                &precondition,
                WritePrecondition::MatchesVersion(_)
            ));
            let unchanged = self.inner.get(path).await?;
            assert!(matches!(
                self.inner
                    .put(path, unchanged, precondition.clone())
                    .await?,
                WriteResult::Success { .. }
            ));
        }
        let pointer_condition = Self::pointer(path).then(|| precondition.clone());
        let result = self.inner.put(path, data, precondition).await?;
        if let Some(condition) = pointer_condition {
            self.pointer_writes
                .lock()
                .unwrap()
                .push((condition, result.clone()));
        }
        if matches!(result, WriteResult::Success { .. })
            && lock.is_some_and(|info| !info.is_expired())
        {
            self.lock_acquisitions.fetch_add(1, Ordering::SeqCst);
            if self.move_fault(Fault::LoseLockAcquisitionReply, Fault::None) {
                return Err(arco_core::Error::storage(
                    "fixture: lost lock acquisition reply",
                ));
            }
        }
        if fault == Fault::PausePublicationAck as u8 || fault == Fault::PauseLostClaimReply as u8 {
            assert!(matches!(result, WriteResult::Success { .. }));
            self.arrived.notify_one();
            self.resume.notified().await;
            if fault == Fault::PauseLostClaimReply as u8 {
                return Err(arco_core::Error::storage("fixture: lost claim reply"));
            }
        }
        if let Some(version) = unchanged_token {
            assert!(matches!(result, WriteResult::Success { .. }));
            return Ok(WriteResult::Success { version });
        }
        if fault == Fault::ReadBack as u8 {
            assert!(matches!(result, WriteResult::Success { .. }));
            self.armed.store(Fault::Read as u8, Ordering::SeqCst);
        }
        if fault == Fault::TimeoutAfter as u8 {
            assert!(matches!(result, WriteResult::Success { .. }));
            self.hold_release.store(true, Ordering::SeqCst);
            self.armed
                .store(Fault::TimeoutReadBack as u8, Ordering::SeqCst);
        }
        if fault == Fault::ChangeReceiptAfter as u8 {
            assert!(matches!(result, WriteResult::Success { .. }));
            self.armed
                .store(Fault::ReadChangedReceipt as u8, Ordering::SeqCst);
        }
        if fault == Fault::After as u8 {
            assert!(matches!(result, WriteResult::Success { .. }));
            return Err(arco_core::Error::storage(
                "fixture: response lost after pointer CAS",
            ));
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        let mut objects = self.inner.list(prefix).await?;
        if prefix.contains("/state/orchestration/")
            && self.armed.load(Ordering::SeqCst) == Fault::OmitSnapshots as u8
        {
            objects.retain(|object| !object.path.contains("/state/orchestration/manifests/"));
        }
        Ok(objects)
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        if Self::pointer(path) && self.move_fault(Fault::PauseHead, Fault::None) {
            self.arrived.notify_one();
            self.resume.notified().await;
        }
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn missing_pointer_refuses_push_and_idle_pull_even_when_list_omits_history() {
    use crate::orchestration::compactor::OrchestrationReconciler;
    use crate::paths::{orchestration_manifest_pointer_path, orchestration_manifest_snapshot_path};

    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    host.accept_plan(&plan("retained", 1)).await.unwrap();
    host.advance().await.unwrap();
    let high = orchestration_manifest_snapshot_path("00000000000000009000");
    storage
        .put_raw(
            &high,
            Bytes::from_static(b"unselected"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    storage
        .delete(orchestration_manifest_pointer_path())
        .await
        .unwrap();
    let inventory = || async {
        storage
            .list_meta("")
            .await
            .unwrap()
            .into_iter()
            .map(|m| (m.path.to_string(), m.version))
            .collect::<BTreeMap<_, _>>()
    };
    let before = inventory().await;
    let compactor = MicroCompactor::new(storage.clone());
    for hidden in [false, true] {
        if hidden {
            backend.arm(Fault::OmitSnapshots);
        }
        let assert_refused = |err| {
            let Error::MissingManifestPointer {
                reason: MissingPointerReason::CanonicalSnapshots(snapshots),
            } = err
            else {
                panic!("unexpected refusal: {err}");
            };
            assert_eq!(snapshots.contains(&high), !hidden);
        };
        let paths = vec!["ledger/orchestration/ignored.json".to_owned()];
        assert_refused(compactor.compact_events(vec![]).await.unwrap_err());
        assert_refused(compactor.compact_events(paths.clone()).await.unwrap_err());
        let lock = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        );
        let guard = lock.acquire(DEFAULT_LOCK_TTL, 1).await.unwrap();
        assert_refused(
            compactor
                .compact_events_fenced(
                    paths,
                    guard.fencing_token().sequence(),
                    orchestration_compaction_lock_path(),
                )
                .await
                .unwrap_err(),
        );
        guard.release().await.unwrap();
        let cold = WorkerPull::new(storage.clone(), config()).unwrap();
        let Err(PullError::Authority(err)) = cold.claim("left", "poll").await else {
            panic!("idle claim must refuse missing selection");
        };
        assert_refused(err);
        let refusal = MicroCompactor::provision_workspace(&storage)
            .await
            .unwrap_err();
        if hidden {
            let expected: Vec<_> = before
                .keys()
                .filter(|key| {
                    key.starts_with("state/orchestration/")
                        && !key.starts_with("state/orchestration/manifests/")
                })
                .cloned()
                .collect();
            assert!(
                expected
                    .iter()
                    .any(|key| key == "state/orchestration/bootstrap-reservation.v1")
            );
            assert!(matches!(refusal, Error::MissingManifestPointer {
                reason: MissingPointerReason::RetainedKeys { keys, total }
            } if total == expected.len() && keys == expected[..total.min(8)]));
        } else {
            assert_refused(refusal);
        }
        assert_eq!(inventory().await, before);
    }
    // Even a report aged before a listing omission cannot delete this history.
    backend.armed.store(Fault::None as u8, Ordering::SeqCst);
    let reconciler = OrchestrationReconciler::new(storage.clone());
    let mut report = reconciler.check().await.unwrap();
    assert!(report.orphan_manifest_snapshots.contains(&high));
    report.checked_at -= chrono::Duration::days(1);
    assert!(matches!(
        reconciler.repair(&report).await,
        Err(Error::MissingManifestPointer {
            reason: MissingPointerReason::CanonicalSnapshots(keys),
        }) if keys.contains(&high)
    ));
    assert_eq!(inventory().await, before);
}

#[tokio::test]
async fn cold_reader_of_pre_upgrade_scope_refuses_an_omitted_high_snapshot() {
    let backend = Arc::new(FaultBackend::unprovisioned(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let high = crate::paths::orchestration_manifest_snapshot_path("18446744073709551615");
    storage
        .put_raw(
            &high,
            Bytes::from_static(b"staged or previously selected"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(
        matches!(MicroCompactor::provision_workspace(&storage).await, Err(Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(snapshots) }) if snapshots.as_slice() == std::slice::from_ref(&high))
    );
    backend.arm(Fault::OmitSnapshots);
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    assert!(
        matches!(host.claim("left", "idle").await, Err(PullError::Authority(Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(snapshots) })) if snapshots.is_empty())
    );
    assert!(matches!(
        host.compactor.compact_events(vec![]).await,
        Err(Error::MissingManifestPointer { .. })
    ));
    backend.armed.store(Fault::None as u8, Ordering::SeqCst);
    let paths = storage.list("").await.unwrap();
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].as_str(), high);
}

#[tokio::test]
async fn pending_pointer_cas_loser_retries_from_the_winning_publication() {
    use crate::orchestration::ledger::LedgerWriter;

    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let pointer = crate::orchestration_manifest_pointer_path();
    let pending = storage.head_raw(pointer).await.unwrap().unwrap().version;
    let winner = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
    let loser = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
    let event = plan("winning-run", 1).events.remove(0);
    let path = LedgerWriter::event_path(&event);
    LedgerWriter::new(storage.clone())
        .append(event)
        .await
        .unwrap();

    // Pause the empty publication at its pointer CAS so the event publication selects first.
    backend.arm(Fault::Pause);
    let (first_attempt, selected) = tokio::join!(loser.compact_events(vec![]), async {
        tokio::time::timeout(Duration::from_secs(5), backend.arrived.notified())
            .await
            .unwrap();
        let selected = winner.compact_events(vec![path]).await.unwrap();
        backend.resume.notify_one();
        selected
    });
    assert!(matches!(first_attempt, Err(Error::Storage { message, .. })
        if message == "manifest publish failed - concurrent write"));
    let retry = loser.compact_events(vec![]).await.unwrap();
    assert_eq!(retry.pointer_version, selected.pointer_version);
    assert_eq!(retry.manifest_revision, selected.manifest_revision);
    assert!(
        loser
            .load_state()
            .await
            .unwrap()
            .1
            .runs
            .contains_key("winning-run")
    );
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [
            (WritePrecondition::MatchesVersion(a), WriteResult::Success { version }),
            (WritePrecondition::MatchesVersion(b), WriteResult::PreconditionFailed { current_version }),
        ] if a == &pending && b == &pending && version == &selected.pointer_version && current_version == version
    ));
}

#[tokio::test]
async fn uncertain_provisioning_never_reissues_a_pending_pointer() {
    for (fault, pending_exists, diagnostic) in [
        (
            Fault::Before,
            false,
            "fixture: response lost before pointer CAS",
        ),
        (
            Fault::After,
            true,
            "fixture: response lost after pointer CAS",
        ),
    ] {
        let backend = Arc::new(FaultBackend::unprovisioned(Arc::new(MemoryBackend::new())));
        let storage = backend.scope();
        backend.arm(fault);
        let initial = MicroCompactor::provision_workspace(&storage)
            .await
            .unwrap_err();
        assert!(
            matches!(initial, Error::Core(arco_core::Error::Storage { message, .. })
            if message == diagnostic)
        );
        let retry = MicroCompactor::provision_workspace(&storage)
            .await
            .unwrap_err();
        if pending_exists {
            assert!(matches!(retry, Error::Configuration { message }
                if message == "workspace already has an orchestration pointer"));
        } else {
            assert!(matches!(retry, Error::MissingManifestPointer {
                reason: MissingPointerReason::RetainedKeys { keys, total: 1 }
            } if keys == ["state/orchestration/bootstrap-reservation.v1"]));
        }
        let cold = MicroCompactor::new(storage.clone());
        if pending_exists {
            cold.compact_events(vec![]).await.unwrap();
            storage
                .delete(crate::orchestration_manifest_pointer_path())
                .await
                .unwrap();
            backend.arm(Fault::OmitSnapshots);
        }
        assert!(matches!(cold.compact_events(vec![]).await,
            Err(Error::MissingManifestPointer { reason: MissingPointerReason::CanonicalSnapshots(keys) })
                if keys.is_empty()));
        assert!(
            matches!(MicroCompactor::provision_workspace(&storage).await,
            Err(Error::MissingManifestPointer {
                reason: MissingPointerReason::RetainedKeys { keys, total: 1 }
            }) if keys == ["state/orchestration/bootstrap-reservation.v1"])
        );
    }
}

#[tokio::test]
async fn new_workspace_requires_provisioning_and_only_one_provisioner_can_win() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "pull").unwrap();
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    assert!(matches!(
        host.claim("left", "poll").await,
        Err(PullError::Authority(Error::MissingManifestPointer { .. }))
    ));
    let (left, right) = tokio::join!(
        MicroCompactor::provision_workspace(&storage),
        MicroCompactor::provision_workspace(&storage)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    assert!(matches!(
        host.claim("left", "poll").await.unwrap(),
        ClaimReply::Empty
    ));
    let selected = host
        .compactor
        .selected_worker_pull_manifest()
        .await
        .unwrap()
        .unwrap();
    assert!(selected.previous_manifest_path.is_none());
}

#[tokio::test]
async fn due_wake_reads_only_the_predecessor_and_matches_the_cold_successor() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host = WorkerPull::new(backend.scope(), config()).unwrap();
    host.accept_plan(&plan("ready", 1)).await.unwrap();
    backend.take_projection_reads();
    host.compactor.load_state().await.unwrap();
    let predecessor_reads = backend.take_projection_reads();
    backend.take_lock_acquisitions();

    let reply = host.advance().await.unwrap();
    let advance_reads = backend.take_projection_reads();
    let reopened = WorkerPull::new(backend.scope(), config()).unwrap();
    let cold = reopened.advance().await.unwrap();
    let successor_reads = backend.take_projection_reads();
    let (_, fold) = reopened.compactor.load_state().await.unwrap();

    assert_eq!(reply.advanced, 1);
    assert_eq!(cold.advanced, 0);
    assert_eq!(reply.observed_revision, cold.observed_revision);
    assert_eq!(reply.next_deadline, cold.next_deadline);
    assert_eq!(reply.immediate_work, cold.immediate_work);
    assert_eq!(fold.dispatch_outbox.len(), 1);
    assert_eq!(backend.take_lock_acquisitions(), 1);
    assert!(predecessor_reads > 0 && successor_reads > 0);
    assert_eq!(
        advance_reads, predecessor_reads,
        "due wake repeated a projection read after selection ({successor_reads} cold successor reads)"
    );
}

#[tokio::test]
async fn due_wake_requires_selected_readback_even_with_the_folded_successor() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host = WorkerPull::new(backend.scope(), config()).unwrap();
    host.accept_plan(&plan("due", 1)).await.unwrap();
    backend.arm(Fault::ReadBack);

    let (status, _) = post(
        &host.router(),
        "/run",
        config().control_token.expose_str(),
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let reopened = WorkerPull::new(backend.scope(), config()).unwrap();
    let (selected, fold) = reopened.compactor.load_state().await.unwrap();
    assert_eq!(fold.dispatch_outbox.len(), 1);
    let retry = manual_advance(&reopened).await;
    assert_eq!(retry.observed_revision, selected.revision_ulid);
    assert_eq!(retry.advanced, 0);
    assert!(!retry.immediate_work);
}

#[tokio::test]
async fn due_wake_reloads_when_the_selected_predecessor_changes() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host = WorkerPull::new(backend.scope(), config()).unwrap();
    host.accept_plan(&plan("first", 1)).await.unwrap();
    backend.arm(Fault::PauseProjection);
    let wake_host = WorkerPull::new(backend.scope(), config()).unwrap();
    let wake = tokio::spawn(async move { wake_host.advance().await });
    tokio::time::timeout(Duration::from_secs(1), backend.arrived.notified())
        .await
        .expect("wake reached its preloaded projection");

    host.accept_plan(&plan("concurrent", 1)).await.unwrap();
    backend.resume.notify_one();
    let reply = wake.await.unwrap().unwrap();
    let (selected, fold) = host.compactor.load_state().await.unwrap();

    assert_eq!(reply.advanced, 2);
    assert_eq!(reply.observed_revision, selected.revision_ulid);
    let dispatched: BTreeSet<_> = fold
        .dispatch_outbox
        .values()
        .map(|row| row.run_id.as_str())
        .collect();
    assert_eq!(dispatched, BTreeSet::from(["concurrent", "first"]));
}

/// Expires the fixture compaction lock and returns its sequence, so the next acquisition takes
/// sequence + 1.
async fn expire_compaction_lock(backend: &FaultBackend) -> u64 {
    let path = orchestration_compaction_lock_path();
    let held = backend.inner.head(path).await.unwrap().unwrap();
    let mut info: LockInfo =
        serde_json::from_slice(&backend.inner.get(path).await.unwrap()).unwrap();
    info.expires_at = DateTime::from_timestamp_millis(0).unwrap();
    let expired = backend
        .inner
        .put(
            path,
            serde_json::to_vec(&info).unwrap().into(),
            WritePrecondition::MatchesVersion(held.version),
        )
        .await
        .unwrap();
    assert!(matches!(expired, WriteResult::Success { .. }));
    info.sequence_number
}

async fn manifest_snapshot_paths(backend: &FaultBackend) -> Vec<String> {
    backend
        .inner
        .list("")
        .await
        .unwrap()
        .into_iter()
        .map(|object| object.path)
        .filter(|path| path.contains("/state/orchestration/manifests/"))
        .collect()
}

// Historical characterization, not the target contract. Writer A validates its fenced lock and
// parks at the underlying pointer PUT. The fixture expires A's lock, and B takes the next sequence,
// replaces the pointer, and releases. A's conditional pointer write loses its CAS. On the pull path
// that loss becomes a PULL_RECHECK, so A re-acquires the lock under a fresh sequence, re-decides on
// B's selected pointer, and publishes on top of it. A's pre-pause snapshot stays an unselected orphan.
// DO NOT MERGE until the claim-writer fix lands: that fix must make B's claim alone invalidate A's
// conditional pointer write.
#[tokio::test]
async fn takeover_claim_replacing_pointer_makes_the_paused_writer_reevaluate() {
    use crate::paths::orchestration_manifest_snapshot_path;

    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host_a = WorkerPull::new(backend.scope(), config()).unwrap();
    host_a.accept_plan(&plan("ready", 1)).await.unwrap();
    let host_b = WorkerPull::new(backend.scope(), config()).unwrap();
    let storage = backend.scope();
    let pointer = crate::orchestration_manifest_pointer_path();
    let pre = storage.head_raw(pointer).await.unwrap().unwrap().version;
    backend.pointer_writes.lock().unwrap().clear();
    let snapshots_before = manifest_snapshot_paths(&backend).await;
    let lock_path = orchestration_compaction_lock_path();

    backend.arm(Fault::Pause);
    let (advance_a, selected_b) = tokio::join!(host_a.advance(), async {
        tokio::time::timeout(Duration::from_secs(5), backend.arrived.notified())
            .await
            .unwrap();
        let writer_a_sequence = expire_compaction_lock(&backend).await;
        let claim = DistributedLock::new(backend.clone(), lock_path)
            .acquire(DEFAULT_LOCK_TTL, 1)
            .await
            .unwrap();
        assert_eq!(claim.fencing_token().sequence(), writer_a_sequence + 1);
        claim.release().await.unwrap();
        host_b.accept_plan(&plan("other", 1)).await.unwrap();
        let (selected, _) = host_b.compactor.load_state().await.unwrap();
        backend.resume.notify_one();
        selected.manifest_id
    });

    // A's re-decision runs over B's accepted state, so it advances both due runs.
    assert_eq!(advance_a.map(|reply| reply.advanced).unwrap(), 2);
    let (selected, fold) = host_b.compactor.load_state().await.unwrap();
    assert_ne!(selected.manifest_id, selected_b);
    assert!(fold.runs.contains_key("ready"));
    assert!(fold.runs.contains_key("other"));
    assert_eq!(fold.dispatch_outbox.len(), 2);
    let published = storage.head_raw(pointer).await.unwrap().unwrap().version;
    // B's publish succeeds, A's first CAS loses to it, and A's re-evaluated publish succeeds
    // against B's version.
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [
            (WritePrecondition::MatchesVersion(a), WriteResult::Success { version: first }),
            (WritePrecondition::MatchesVersion(b), WriteResult::PreconditionFailed { current_version }),
            (WritePrecondition::MatchesVersion(c), WriteResult::Success { version }),
        ] if a == &pre && b == &pre && current_version == first && c == first && version == &published
    ));
    // Control: the unselected snapshots written during the race are B's superseded publish and
    // A's first-attempt orphan. Neither is named by the pointer.
    let snapshot = orchestration_manifest_snapshot_path(&selected.manifest_id);
    let orphans: Vec<String> = manifest_snapshot_paths(&backend)
        .await
        .into_iter()
        .filter(|path| !snapshots_before.contains(path))
        .collect();
    assert_eq!(orphans.len(), 3);
    assert_eq!(
        orphans
            .iter()
            .filter(|path| !path.ends_with(snapshot.as_str()))
            .count(),
        2
    );
}

// Historical characterization, not the target contract. Writer A validates its fenced lock and
// parks at the underlying pointer PUT. The fixture expires A's lock, and B takes the next sequence
// and holds it without replacing the pointer. A's conditional pointer write still succeeds.
// DO NOT MERGE until the claim-writer fix lands: that fix must make B's claim alone invalidate A's
// conditional pointer write, and this test should then assert the refusal instead.
#[tokio::test]
async fn takeover_claim_alone_leaves_the_paused_writer_pointer_cas_selectable() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host_a = WorkerPull::new(backend.scope(), config()).unwrap();
    host_a.accept_plan(&plan("ready", 1)).await.unwrap();
    let storage = backend.scope();
    let pointer = crate::orchestration_manifest_pointer_path();
    let pre = storage.head_raw(pointer).await.unwrap().unwrap().version;
    backend.pointer_writes.lock().unwrap().clear();
    let lock_path = orchestration_compaction_lock_path();

    backend.arm(Fault::Pause);
    let (advance_a, claim) = tokio::join!(host_a.advance(), async {
        tokio::time::timeout(Duration::from_secs(5), backend.arrived.notified())
            .await
            .unwrap();
        let writer_a_sequence = expire_compaction_lock(&backend).await;
        let claim = DistributedLock::new(backend.clone(), lock_path)
            .acquire(DEFAULT_LOCK_TTL, 1)
            .await
            .unwrap();
        assert_eq!(claim.fencing_token().sequence(), writer_a_sequence + 1);
        backend.resume.notify_one();
        claim
    });

    assert_eq!(advance_a.unwrap().advanced, 1);
    claim.release().await.unwrap();
    let (_, fold) = host_a.compactor.load_state().await.unwrap();
    assert_eq!(fold.dispatch_outbox.len(), 1);
    let published = storage.head_raw(pointer).await.unwrap().unwrap().version;
    assert!(matches!(
        backend.pointer_writes.lock().unwrap().as_slice(),
        [(WritePrecondition::MatchesVersion(a), WriteResult::Success { version })]
            if a == &pre && version == &published
    ));
}

#[tokio::test]
async fn claim_http_returns_typed_conflict_when_pointer_is_missing() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "pull").unwrap();
    let settings = config();
    let credential = settings.sessions.get("left").unwrap().clone();
    let host = WorkerPull::new(storage, settings).unwrap();
    let (status, body) = post(
        &host.router(),
        "/api/v1/tasks/claim",
        credential.expose_str(),
        &serde_json::json!({"requestId": "missing"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "CONFLICT");
    assert_eq!(
        body["message"],
        "orchestration manifest pointer is missing; bootstrap refused (observed canonical snapshots: [])"
    );
}

fn grant(reply: ClaimReply) -> Box<ClaimGrant> {
    match reply {
        ClaimReply::Granted { grant } => grant,
        reply => panic!("expected a claim grant, got {reply:?}"),
    }
}

async fn post(
    router: &Router,
    route: &str,
    token: &str,
    body: &(impl Serialize + Sync),
) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::post(route)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(serde_json::to_vec(body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            panic!(
                "expected JSON from {route} ({status}): {}",
                String::from_utf8_lossy(&bytes)
            );
        }),
    )
}

fn started_request(grant: &ClaimGrant, worker: &str) -> TaskStartedRequest {
    TaskStartedRequest {
        attempt: grant.envelope.attempt,
        attempt_id: grant.envelope.attempt_id.clone(),
        worker_id: worker.into(),
        traceparent: None,
        started_at: None,
    }
}

fn heartbeat_request(grant: &ClaimGrant, worker: &str) -> HeartbeatRequest {
    HeartbeatRequest {
        attempt: grant.envelope.attempt,
        attempt_id: grant.envelope.attempt_id.clone(),
        worker_id: worker.into(),
        traceparent: None,
        heartbeat_at: None,
        progress_pct: Some(40),
        message: None,
    }
}

fn completed_request(grant: &ClaimGrant, worker: &str) -> TaskCompletedRequest {
    serde_json::from_value(serde_json::json!({
        "attempt": grant.envelope.attempt, "attemptId": grant.envelope.attempt_id,
        "workerId": worker, "outcome": WorkerOutcome::Succeeded,
    }))
    .unwrap()
}

async fn callback(
    host: &WorkerPull,
    grant: &ClaimGrant,
    kind: &str,
    body: &(impl Serialize + Sync),
) -> (StatusCode, Value) {
    post(
        &host.router(),
        &format!("/api/v1/tasks/{}/{kind}", grant.envelope.task_id),
        &grant.envelope.task_token,
        body,
    )
    .await
}

async fn manual_advance(host: &WorkerPull) -> AdvanceReply {
    let (status, body) = post(
        &host.router(),
        "/run",
        config().control_token.expose_str(),
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    serde_json::from_value(body).unwrap()
}

#[tokio::test]
async fn prepared_claim_carries_no_authority_and_retry_skips_its_manifest_slot() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let visible = manual_advance(&host).await;

    backend.arm(Fault::Before);
    let (status, _) = post(
        &host.router(),
        "/api/v1/tasks/claim",
        config().sessions["left"].expose_str(),
        &serde_json::json!({"requestId": "first"}),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (selected, _) = host.compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, visible.observed_revision);
    assert!(selected.worker_pull.as_ref().unwrap().receipts.is_empty());

    let paths = backend.list("").await.unwrap();
    let mut prepared = None;
    for entry in paths
        .into_iter()
        .filter(|entry| entry.path.contains("state/orchestration/manifests/"))
    {
        let bytes = backend.get(&entry.path).await.unwrap();
        let candidate: OrchestrationManifest = serde_json::from_slice(&bytes).unwrap();
        if let Some(authority) = candidate.worker_pull.as_ref()
            && authority.receipts.contains_key("first")
        {
            prepared = Some(candidate);
        }
    }
    let prepared = prepared.expect("the immutable snapshot was persisted before CAS");
    let receipt = &prepared.worker_pull.as_ref().unwrap().receipts["first"];
    let callback_id = arco_worker_contract::callback_task_id(
        &receipt.dispatch.run_id,
        &receipt.dispatch.task_key,
    );
    let (status, _) = post(&host.router(), &format!("/api/v1/tasks/{callback_id}/started"),
        &host.capability(receipt), &serde_json::json!({
            "attempt": receipt.dispatch.attempt, "attemptId": receipt.dispatch.attempt_id, "workerId": "left",
        })).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    backend.arm(Fault::Recheck);
    let winner = grant(host.claim("left", "second").await.unwrap());
    assert!(winner.generation > receipt.generation);
    assert_eq!(
        winner.envelope.payload,
        serde_json::json!({"work": "task-000"})
    );
    let (after, _) = host.compactor.load_state().await.unwrap();
    assert!(after.manifest_id > prepared.manifest_id);
    assert_eq!(
        after.previous_manifest_path,
        Some(crate::paths::orchestration_manifest_snapshot_path(
            &selected.manifest_id
        ))
    );
    assert!(matches!(
        host.claim("left", "first").await.unwrap(),
        ClaimReply::Busy
    ));
    let replay = grant(host.claim("left", "second").await.unwrap());
    assert_eq!(winner.envelope, replay.envelope);
    let report = crate::orchestration::compactor::OrchestrationReconciler::new(storage)
        .check()
        .await
        .unwrap();
    assert!(
        report
            .orphan_manifest_snapshots
            .iter()
            .any(|path| path.ends_with(&format!("{}.json", prepared.manifest_id)))
    );
    assert!(
        !report
            .orphan_manifest_snapshots
            .iter()
            .any(|path| path.ends_with(&format!("{}.json", after.manifest_id)))
    );
}

#[tokio::test]
async fn expired_before_start_reissues_the_same_attempt_and_fences_all_old_callbacks() {
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(storage(), config()).unwrap());
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let old = grant(host.claim("left", "first").await.unwrap());
    clock.jump(16);
    assert_eq!(
        callback(&host, &old, "started", &started_request(&old, "left"))
            .await
            .0,
        StatusCode::CONFLICT
    );
    let new = grant(host.claim("right", "next").await.unwrap());
    assert_eq!(new.envelope.dispatch_id, old.envelope.dispatch_id);
    assert_eq!(new.envelope.attempt_id, old.envelope.attempt_id);
    assert_eq!(new.permit, old.permit);
    assert!(new.generation > old.generation);
    assert!(matches!(
        host.claim("left", "first").await.unwrap(),
        ClaimReply::Superseded
    ));
    assert_eq!(
        callback(&host, &new, "started", &started_request(&new, "left"))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        callback(&host, &new, "started", &started_request(&new, "right"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        callback(&host, &old, "heartbeat", &heartbeat_request(&old, "left"))
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        callback(&host, &old, "completed", &completed_request(&old, "left"))
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert!(matches!(
        host.claim("left", "third").await.unwrap(),
        ClaimReply::Busy
    ));
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert!(fold.dispatch_outbox.is_empty());
    assert_eq!(fold.runs["run"].tasks_completed, 0);
}

#[tokio::test]
async fn accepted_callbacks_win_over_expiry_after_response_loss() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
    host.accept_plan(&plan("run", 2)).await.unwrap();
    manual_advance(&host).await;
    backend.arm(Fault::After);
    let (status, _) = post(
        &host.router(),
        "/api/v1/tasks/claim",
        config().sessions["left"].expose_str(),
        &serde_json::json!({"requestId": "first"}),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let restarted = clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
    assert!(matches!(
        restarted.claim("right", "loser").await.unwrap(),
        ClaimReply::Busy
    ));
    let original = grant(restarted.claim("left", "first").await.unwrap());
    let (manifest, _) = restarted.compactor.load_state().await.unwrap();
    assert_eq!(
        manifest.worker_pull.unwrap().receipts["first"].generation,
        original.generation
    );

    backend.arm(Fault::After);
    let started = started_request(&original, "left");
    assert_eq!(
        callback(&restarted, &original, "started", &started).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let start_time = (restarted.clock)();
    clock.jump(2);
    let (status, body) = callback(&restarted, &original, "started", &started).await;
    assert_eq!(status, StatusCode::OK);
    let body: arco_worker_contract::TaskStartedResponse = serde_json::from_value(body).unwrap();
    assert_eq!(body.server_time, start_time);
    let old_deadline = manual_advance(&restarted).await.next_deadline.unwrap();

    clock.jump(7);
    backend.arm(Fault::After);
    assert_eq!(
        callback(
            &restarted,
            &original,
            "heartbeat",
            &heartbeat_request(&original, "left")
        )
        .await
        .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    clock.jump(4);
    assert!((restarted.clock)() > old_deadline);
    let reply = manual_advance(&restarted).await;
    assert_eq!(reply.advanced, 0);
    assert!(reply.next_deadline.unwrap() > old_deadline);
    let renewed_grant = grant(restarted.claim("left", "first").await.unwrap());
    assert_eq!(renewed_grant.start_before, original.start_before);
    assert_eq!(renewed_grant.envelope, original.envelope);
    assert_eq!(Some(renewed_grant.lease_expires_at), reply.next_deadline);
    assert!(matches!(
        restarted.claim("right", "loser").await.unwrap(),
        ClaimReply::Busy
    ));

    let completed_request = completed_request(&original, "left");
    backend.arm(Fault::After);
    assert_eq!(
        callback(&restarted, &original, "completed", &completed_request)
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    clock.jump(20);
    let fresh = grant(restarted.claim("right", "loser").await.unwrap());
    assert!(fresh.generation > original.generation);
    assert_eq!(fresh.permit, original.permit);
    assert_ne!(fresh.envelope.task_id, original.envelope.task_id);
    let (status, body) = callback(&restarted, &original, "completed", &completed_request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["finalState"], "SUCCEEDED");
    let completed: arco_worker_contract::TaskCompletedResponse =
        serde_json::from_value(body).unwrap();
    let ClaimReply::Completed {
        generation,
        final_state,
        accepted_at,
    } = restarted.claim("left", "first").await.unwrap()
    else {
        panic!("missing completed claim outcome");
    };
    assert_eq!(generation, original.generation);
    assert_eq!(final_state, completed.final_state);
    assert_eq!(accepted_at, completed.server_time);
    assert!(matches!(
        restarted.claim("left", "another").await.unwrap(),
        ClaimReply::Busy
    ));
    let (_, fold) = restarted.compactor.load_state().await.unwrap();
    assert_eq!(fold.runs["run"].tasks_completed, 1);
    assert_eq!(fold.runs["run"].tasks_succeeded, 1);
}

#[tokio::test]
async fn late_renewal_and_completion_lose_to_visible_reclamation() {
    for callback_kind in ["heartbeat", "completed"] {
        let clock = ManualClock::new();
        let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
        let host = clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
        host.accept_plan(&plan("run", 2)).await.unwrap();
        let original = grant(host.claim("left", "original").await.unwrap());
        assert_eq!(
            callback(
                &host,
                &original,
                "started",
                &started_request(&original, "left")
            )
            .await
            .0,
            StatusCode::OK
        );
        clock.jump(10);
        backend.arm(Fault::Pause);
        let contender = clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
        let payload = if callback_kind == "heartbeat" {
            serde_json::to_value(heartbeat_request(&original, "left")).unwrap()
        } else {
            serde_json::to_value(completed_request(&original, "left")).unwrap()
        };
        let (late, winner) =
            tokio::join!(callback(&host, &original, callback_kind, &payload), async {
                backend.arrived.notified().await;
                // A local fixture models lease loss after pre-CAS validation.
                DistributedLock::new(backend.clone(), orchestration_compaction_lock_path())
                    .force_break()
                    .await
                    .unwrap();
                clock.jump(3);
                let result = contender.claim("right", "replacement").await;
                backend.resume.notify_one();
                grant(result.unwrap())
            });
        assert_eq!(late.0, StatusCode::CONFLICT, "{callback_kind}: {}", late.1);
        assert!(winner.generation > original.generation);
        assert_ne!(winner.envelope.task_id, original.envelope.task_id);
        assert!(matches!(
            contender.claim("left", "original").await.unwrap(),
            ClaimReply::Expired
        ));
        let (manifest, fold) = contender.compactor.load_state().await.unwrap();
        assert_eq!(
            manifest.worker_pull.unwrap().permits,
            vec![Some(winner.generation)]
        );
        let old_task = &fold.tasks[&("run".into(), original.envelope.task_key.clone())];
        assert_eq!(old_task.state, TaskState::RetryWait);
        assert!(old_task.last_heartbeat_at.is_none());
        assert_eq!(fold.runs["run"].tasks_completed, 0);
    }
}

#[tokio::test]
async fn running_expiry_reopens_full_disk_authority_then_uses_existing_retry_policy() {
    let path = std::env::temp_dir().join(format!("arco-pull-{}.json", Ulid::new()));
    let clock = ManualClock::new();
    let reopen = || {
        let backend = persistent_flow_backend::PersistentFlowBackend::open(&path).unwrap();
        let storage = ScopedStorage::new(Arc::new(backend), "tenant", "pull").unwrap();
        clock.attach(WorkerPull::new(storage, config()).unwrap())
    };
    let host = reopen();
    MicroCompactor::provision_workspace(&host.storage)
        .await
        .unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let original = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(
        callback(
            &host,
            &original,
            "started",
            &started_request(&original, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    drop(host);
    let host = reopen();
    assert!(matches!(
        host.claim("right", "next").await.unwrap(),
        ClaimReply::Busy
    ));
    let replayed = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(original.envelope, replayed.envelope);
    clock.jump(13);
    assert!(matches!(
        host.claim("right", "next").await.unwrap(),
        ClaimReply::Empty
    ));
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    let task = &fold.tasks[&("run".into(), original.envelope.task_key.clone())];
    assert_eq!(task.state, TaskState::RetryWait);
    assert_eq!(task.attempt, 1);
    let deadline = task.retry_not_before.unwrap();
    assert_eq!(deadline, (host.clock)() + TimeDelta::seconds(30));
    assert_eq!(manifest.worker_pull.unwrap().permits, vec![None]);
    clock.jump(29);
    assert_eq!(manual_advance(&host).await.next_deadline, Some(deadline));
    assert!(matches!(
        host.claim("right", "next").await.unwrap(),
        ClaimReply::Empty
    ));
    clock.jump(1);
    let retry = grant(host.claim("right", "next").await.unwrap());
    assert_eq!(retry.envelope.attempt, 2);
    assert_ne!(retry.envelope.attempt_id, original.envelope.attempt_id);
    assert!(retry.generation > original.generation);
    assert_eq!(
        callback(&host, &retry, "started", &started_request(&retry, "right"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        callback(
            &host,
            &retry,
            "completed",
            &completed_request(&retry, "right")
        )
        .await
        .0,
        StatusCode::OK
    );
    drop(host);
    let host = reopen();
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(manifest.worker_pull.unwrap().permits, vec![None]);
    assert_eq!(
        fold.runs["run"].state,
        crate::orchestration::compactor::RunState::Succeeded
    );
    assert_eq!(fold.runs["run"].tasks_completed, 1);
    assert!(matches!(
        host.claim("right", "next").await.unwrap(),
        ClaimReply::Completed { .. }
    ));
}

const RETRY_LABEL: &str = "arco.retry_policy";
const COMPAT_PROFILE: &str = "rivers-d7cbc206-compat-v1";

fn run_labels(plan: &mut AcceptedRunPlan) -> &mut std::collections::HashMap<String, String> {
    let OrchestrationEventData::RunTriggered { labels, .. } = &mut plan.events[0].data else {
        panic!("fixture starts with a run trigger");
    };
    labels
}

async fn assert_rivers_admission(host: &WorkerPull, accepted: &AcceptedRunPlan) -> String {
    let revision = host.accept_plan(accepted).await.unwrap();
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.unwrap();
    let identity = &authority.accepted_runs["run"];
    assert!(authority.uses_rivers_retry("run"));
    assert_eq!(fold.runs["run"].labels[RETRY_LABEL], COMPAT_PROFILE);
    let frozen = load_accepted_run_plan(&host.storage, "run", &identity.plan_id, &identity.sha256)
        .await
        .unwrap();
    assert_eq!(frozen.version, 2);
    assert_eq!(
        arco_core::canonical_json::to_canonical_bytes(&frozen).unwrap(),
        arco_core::canonical_json::to_canonical_bytes(accepted).unwrap()
    );
    assert_eq!(
        authority
            .events
            .iter()
            .map(|event| &event.event_id)
            .collect::<Vec<_>>(),
        accepted
            .events
            .iter()
            .map(|event| &event.event_id)
            .collect::<Vec<_>>()
    );
    assert_eq!(host.accept_plan(accepted).await.unwrap(), revision);
    identity.sha256.clone()
}

#[tokio::test]
async fn rivers_retry_replays_a_lost_completion_and_dispatches_only_when_due() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let scope = backend.scope();
    let clock = ManualClock::new();
    let reopen = || clock.attach(WorkerPull::new(scope.clone(), config()).unwrap());
    let host = reopen();
    let mut accepted = plan("run", 1);
    accepted.version = 2;
    run_labels(&mut accepted).insert(RETRY_LABEL.into(), COMPAT_PROFILE.into());
    let hash = assert_rivers_admission(&host, &accepted).await;
    clock.jump(1);
    let original = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(
        callback(
            &host,
            &original,
            "started",
            &started_request(&original, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    clock.jump(1);
    let now = (host.clock)();
    let mut failed = completed_request(&original, "left");
    failed.outcome = WorkerOutcome::Failed;
    failed.completed_at = Some(now - TimeDelta::days(1));
    failed.error = Some(TaskError {
        category: ErrorCategory::Infrastructure,
        message: "retry this attempt".into(),
        stack_trace: None,
        retryable: Some(true),
    });
    backend.arm(Fault::After);
    assert_eq!(
        callback(&host, &original, "completed", &failed).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(host);

    let host = reopen();
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.permits, [None]);
    assert_eq!(authority.accepted_runs["run"].sha256, hash);
    let completion = authority.receipts["first"].completion.as_ref().unwrap();
    assert_eq!(completion.accepted_at, now);
    let (status, body) = callback(&host, &original, "completed", &failed).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["finalState"], "FAILED");
    assert_eq!(
        body["serverTime"],
        serde_json::json!(completion.accepted_at)
    );
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        selected.revision_ulid
    );

    let task = &fold.tasks[&("run".into(), original.envelope.task_key.clone())];
    let deadline = now + TimeDelta::seconds(30);
    assert_eq!(task.state, TaskState::RetryWait);
    assert_eq!(task.retry_not_before, Some(deadline));
    assert!(fold.timers.is_empty());
    assert_rivers_retry_dispatches_when_due(&host, &clock, &original, &hash, deadline).await;
}

async fn assert_rivers_retry_dispatches_when_due(
    host: &WorkerPull,
    clock: &ManualClock,
    original: &ClaimGrant,
    hash: &str,
    deadline: DateTime<Utc>,
) {
    clock.jump(29);
    let idle = manual_advance(host).await;
    assert_eq!(idle.advanced, 0);
    assert_eq!(idle.next_deadline, Some(deadline));
    assert!(matches!(
        host.claim("right", "retry").await.unwrap(),
        ClaimReply::Empty
    ));

    clock.jump(1);
    let due = manual_advance(host).await;
    assert_eq!(due.advanced, 1);
    assert_eq!(due.next_deadline, None);
    let retry = grant(host.claim("right", "retry").await.unwrap());
    assert_eq!(retry.envelope.attempt, 2);
    assert_ne!(retry.envelope.attempt_id, original.envelope.attempt_id);
    assert!(retry.generation > original.generation);
    assert_eq!(
        grant(host.claim("right", "retry").await.unwrap()).generation,
        retry.generation
    );
    assert_eq!(
        callback(
            host,
            original,
            "heartbeat",
            &heartbeat_request(original, "left")
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        selected.worker_pull.unwrap().permits,
        [Some(retry.generation)]
    );
    assert_eq!(
        fold.dispatch_outbox
            .values()
            .filter(|row| row.attempt == 2)
            .count(),
        1
    );
    assert!(fold.timers.is_empty());
    assert_rivers_retry_completes(host, &retry, hash).await;
}

async fn assert_rivers_retry_completes(host: &WorkerPull, retry: &ClaimGrant, hash: &str) {
    assert_eq!(
        callback(host, retry, "started", &started_request(retry, "right"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        callback(host, retry, "completed", &completed_request(retry, "right"))
            .await
            .0,
        StatusCode::OK
    );
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.permits, [None]);
    assert_eq!(authority.accepted_runs["run"].sha256, hash);
    assert_eq!(
        fold.runs["run"].state,
        crate::orchestration::compactor::RunState::Succeeded
    );
    assert!(fold.timers.is_empty());
}

#[tokio::test]
async fn fresh_pull_rejects_unbound_or_unsupported_retry_labels_and_supplied_hashes() {
    let host = WorkerPull::new(storage(), config()).unwrap();
    for (version, label, value) in [
        (1, RETRY_LABEL, COMPAT_PROFILE),
        (2, RETRY_LABEL, "rivers-d7cbc206-consumer-v1"),
        (2, RETRY_LABEL, "unknown"),
        (2, "user-label", "missing-policy"),
        (1, "arco.accepted_plan_sha256", "user-supplied"),
    ] {
        let mut rejected = plan("run", 1);
        rejected.version = version;
        run_labels(&mut rejected).insert(label.into(), value.into());
        assert!(
            host.accept_plan(&rejected).await.is_err(),
            "{version} {label} {value}"
        );
    }
    let idle = manual_advance(&host).await;
    assert_eq!(idle.advanced, 0);
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert!(selected.worker_pull.unwrap().accepted_runs.is_empty());
    assert!(fold.runs.is_empty());
}

#[tokio::test]
async fn rivers_accepted_plan_binder_freezes_final_causal_ids_before_admission() {
    let host = WorkerPull::new(storage(), config()).unwrap();
    let mut input = plan("run", 1);
    let timestamp = input.events[0]
        .event_id
        .parse::<Ulid>()
        .unwrap()
        .timestamp_ms();
    input.events[0].event_id = Ulid::from_parts(timestamp, (1 << 80) - 1).to_string();
    input.events[1].event_id = Ulid::nil().to_string();
    let bound = input.clone().with_rivers_retry_policy().unwrap();
    assert_eq!(bound.events[0].event_id, input.events[0].event_id);
    assert_eq!(
        bound.events[1].event_id,
        Ulid::from_parts(timestamp + 1, 0).to_string()
    );
    assert!(bound.clone().with_rivers_retry_policy().is_err());
    let rebound = input.with_rivers_retry_policy().unwrap();
    assert_eq!(
        arco_core::canonical_json::to_canonical_bytes(&bound).unwrap(),
        arco_core::canonical_json::to_canonical_bytes(&rebound).unwrap()
    );
    let hash = assert_rivers_admission(&host, &bound).await;
    assert_eq!(assert_rivers_admission(&host, &rebound).await, hash);
}

#[tokio::test]
async fn accepted_plan_v1_reader_preserves_legacy_run_labels() {
    let storage = storage();
    let mut legacy = plan("legacy", 1);
    run_labels(&mut legacy).insert(RETRY_LABEL.into(), "historical-user-label".into());
    let hash = legacy
        .persist(&storage, "legacy", "plan-legacy")
        .await
        .unwrap();
    let stored = load_accepted_run_plan(&storage, "legacy", "plan-legacy", &hash)
        .await
        .unwrap();
    assert_eq!(stored.version, 1);
    assert_eq!(
        arco_core::canonical_json::to_canonical_bytes(&stored).unwrap(),
        arco_core::canonical_json::to_canonical_bytes(&legacy).unwrap()
    );
}

#[tokio::test]
async fn historical_client_labels_never_bind_fold_capabilities() {
    let storage = storage();
    let mut legacy = plan("legacy", 1);
    // A label clients could submit before the binding existed.
    run_labels(&mut legacy).insert(
        "arco.dependency_release".into(),
        "verified-output-v1".into(),
    );
    let hash = legacy
        .persist(&storage, "legacy", "plan-legacy")
        .await
        .unwrap();
    let stored = load_accepted_run_plan(&storage, "legacy", "plan-legacy", &hash)
        .await
        .unwrap();
    assert_eq!(
        arco_core::canonical_json::to_canonical_bytes(&stored).unwrap(),
        arco_core::canonical_json::to_canonical_bytes(&legacy).unwrap()
    );
    let mut fold = FoldState::new();
    for event in stored.publication_events(&hash) {
        assert!(event.fold_capabilities.is_empty());
        fold.fold_event(&event);
    }
    assert!(
        !crate::orchestration::dependency_release::releases_on_verified_output(
            &fold.runs["legacy"]
        )
    );
}

#[tokio::test]
async fn accepted_plan_refuses_unsupported_fold_capabilities() {
    let storage = storage();
    let mut future = plan("future", 1);
    future.events[0]
        .fold_capabilities
        .insert("future_area.feature.v9".into());
    let hash = future
        .persist(&storage, "future", "plan-future")
        .await
        .unwrap_err();
    assert!(
        hash.to_string().contains("future_area.feature.v9"),
        "{hash}"
    );
}

#[tokio::test]
async fn verified_output_release_binding_is_frozen_once_and_composes_with_rivers() {
    use crate::orchestration::compactor::{
        MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES, MANIFEST_SCHEMA_VERSION_WORKER_PULL,
    };
    use crate::orchestration::fold_capabilities::{
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, manifest_supports,
    };
    let bound = plan("run", 1).with_verified_output_release().unwrap();
    assert_eq!(bound.version, 1);
    assert!(
        bound.events[0]
            .fold_capabilities
            .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
    );
    // The plan event repeats the binding for task events a replay folds
    // before the run event.
    assert!(
        bound.events[1]
            .fold_capabilities
            .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
    );
    assert!(bound.clone().with_verified_output_release().is_err());
    let pilot = bound.with_rivers_retry_policy().unwrap();
    assert_eq!(pilot.version, 2);
    // Admission asserts the frozen plan is byte-identical to the bound one.
    let host = WorkerPull::new(storage(), config()).unwrap();
    assert_rivers_admission(&host, &pilot).await;
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert!(
        crate::orchestration::dependency_release::releases_on_verified_output(&fold.runs["run"])
    );
    // The first folded bound run raises the worker-pull manifest to the
    // fold-capability barrier without losing its worker-pull authority.
    assert!(manifest_supports(
        &selected,
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
    ));
    assert_eq!(
        selected.schema_version,
        MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES
    );
    assert_eq!(
        selected.fold_capability_base_schema_version,
        Some(MANIFEST_SCHEMA_VERSION_WORKER_PULL)
    );
    assert!(selected.uses_worker_pull());
    selected.validate_delete_channel().unwrap();
    let mut supplied = plan("checksum", 1);
    run_labels(&mut supplied).insert(ACCEPTED_PLAN_SHA256_LABEL.into(), "user".into());
    assert!(supplied.with_verified_output_release().is_err());
}

#[tokio::test]
async fn verified_output_release_lets_a_computation_only_upstream_release_in_the_pilot() {
    let host = WorkerPull::new(storage(), config()).unwrap();
    let mut accepted = plan("gated", 2);
    let OrchestrationEventData::PlanCreated { tasks, .. } = &mut accepted.events[1].data else {
        panic!("expected plan");
    };
    tasks[1].depends_on = vec![tasks[0].key.clone()];
    host.accept_plan(&accepted.with_verified_output_release().unwrap())
        .await
        .unwrap();

    let upstream = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(upstream.envelope.task_key, "task-000");
    assert!(matches!(
        host.claim("right", "early").await.unwrap(),
        ClaimReply::Busy | ClaimReply::Empty
    ));
    for (kind, body) in [
        (
            "started",
            serde_json::to_value(started_request(&upstream, "left")).unwrap(),
        ),
        (
            "completed",
            serde_json::to_value(completed_request(&upstream, "left")).unwrap(),
        ),
    ] {
        let (status, body) = callback(&host, &upstream, kind, &body).await;
        assert_eq!(status, StatusCode::OK, "{kind}: {body}");
    }
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert!(
        crate::orchestration::dependency_release::releases_on_verified_output(&fold.runs["gated"])
    );
    assert_eq!(
        fold.tasks[&("gated".into(), "task-001".into())].state,
        TaskState::Ready
    );
    let downstream = grant(host.claim("right", "second").await.unwrap());
    assert_eq!(downstream.envelope.task_key, "task-001");
}

#[tokio::test]
async fn manual_wake_bounds_backlog_and_uncertain_authority_is_retryable() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host = WorkerPull::new(backend.scope(), config()).unwrap();
    host.accept_plan(&plan("run", 19)).await.unwrap();
    backend.arm(Fault::Read);
    let reply = post(
        &host.router(),
        "/run",
        config().control_token.expose_str(),
        &Value::Null,
    )
    .await;
    assert_eq!(reply.0, StatusCode::SERVICE_UNAVAILABLE);
    backend.arm(Fault::Read);
    let reply = post(
        &host.router(),
        "/api/v1/tasks/claim",
        config().sessions["left"].expose_str(),
        &serde_json::json!({"requestId": "first"}),
    )
    .await;
    assert_eq!(reply.0, StatusCode::SERVICE_UNAVAILABLE);
    let steps = [
        manual_advance(&host).await,
        manual_advance(&host).await,
        manual_advance(&host).await,
    ];
    assert_eq!(steps.each_ref().map(|step| step.advanced), [8, 8, 3]);
    assert_eq!(
        steps.each_ref().map(|step| step.immediate_work),
        [true, true, false]
    );
    assert_ne!(steps[0].observed_revision, steps[1].observed_revision);
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(manifest.revision_ulid, steps[2].observed_revision);
    assert_eq!(fold.dispatch_outbox.len(), 19);
    let idle = manual_advance(&host).await;
    assert_eq!(idle.observed_revision, manifest.revision_ulid);
    assert_eq!(idle.advanced, 0);
    assert!(!idle.immediate_work);
}

#[tokio::test]
async fn selected_cancellation_prevents_start_and_releases_only_its_permit() {
    let host = WorkerPull::new(storage(), config()).unwrap();
    host.accept_plan(&plan("one", 1)).await.unwrap();
    host.accept_plan(&plan("two", 1)).await.unwrap();
    let original = grant(host.claim("left", "first").await.unwrap());
    host.cancel_run(CancelRunRequest {
        run_id: original.envelope.run_id.clone(),
        reason: None,
        requested_by: "operator".into(),
    })
    .await
    .unwrap();
    assert_eq!(
        callback(
            &host,
            &original,
            "started",
            &started_request(&original, "left")
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    let replacement = grant(host.claim("right", "next").await.unwrap());
    assert_eq!(replacement.permit, original.permit);
    assert_ne!(replacement.envelope.run_id, original.envelope.run_id);
    assert!(matches!(
        host.claim("left", "first").await.unwrap(),
        ClaimReply::Cancelled
    ));
    let plain =
        MicroCompactor::new(host.storage.clone()).with_delta_tombstones(DeltaTombstoneMode::Emit);
    let error = plain.compact_events(vec![]).await.unwrap_err();
    assert!(error.to_string().contains("worker pull owns compaction"));
}

#[tokio::test]
async fn completion_replays_until_retention_deadline_and_prunes_without_releasing_reuse() {
    let clock = ManualClock::new();
    let storage = storage();
    let reopen = || clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
    let host = reopen();
    host.accept_plan(&plan("first-run", 1)).await.unwrap();
    let original = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(
        callback(
            &host,
            &original,
            "started",
            &started_request(&original, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    let completion = completed_request(&original, "left");
    let (status, response) = callback(&host, &original, "completed", &completion).await;
    assert_eq!(status, StatusCode::OK);
    let accepted_at: DateTime<Utc> =
        serde_json::from_value(response["serverTime"].clone()).unwrap();
    drop(host);

    clock.jump(DEDUP_HORIZON.num_seconds() - 1);
    let host = reopen();
    assert!(matches!(
        host.claim("left", "first").await.unwrap(),
        ClaimReply::Completed { generation, final_state, accepted_at: replayed }
            if generation == original.generation && final_state == "SUCCEEDED" && replayed == accepted_at
    ));
    assert!(matches!(
        host.claim("right", "first").await,
        Err(PullError::Conflict(_))
    ));
    host.accept_plan(&plan("second-run", 1)).await.unwrap();
    let replacement = grant(host.claim("right", "second").await.unwrap());
    assert_eq!(replacement.permit, original.permit);
    assert!(replacement.generation > original.generation);

    clock.jump(1);
    let host = reopen();
    let _ = manual_advance(&host).await;
    assert_eq!(
        callback(&host, &original, "completed", &completion).await.0,
        StatusCode::UNAUTHORIZED
    );
    let visible = grant(host.claim("right", "second").await.unwrap());
    assert_eq!(visible.generation, replacement.generation);
    let (manifest, _) = host.compactor.load_state().await.unwrap();
    let state = manifest.worker_pull.unwrap();
    assert!(!state.receipts.contains_key("first"));
    assert_eq!(state.permits, vec![Some(replacement.generation)]);
}

#[tokio::test]
async fn old_selected_watermark_does_not_gate_ordered_work() {
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(storage(), config()).unwrap());
    let accepted = plan("run", 1);
    let revision = host.accept_plan(&accepted).await.unwrap();
    let selected_revision = host.accept_plan(&accepted).await.unwrap();
    assert_eq!(selected_revision, revision);
    let mut conflict = plan("different", 1);
    let OrchestrationEventData::RunTriggered { run_key, .. } = &mut conflict.events[0].data else {
        panic!("expected run event");
    };
    *run_key = Some("run".into());
    conflict.events[0].idempotency_key = conflict.events[0].data.idempotency_key();
    assert!(matches!(
        host.accept_plan(&conflict).await,
        Err(PullError::Conflict(_))
    ));

    // A legacy raw append is excluded from the selected pull acceptance log.
    super::super::LedgerWriter::new(host.storage.clone())
        .append(OrchestrationEvent::new(
            "tenant",
            "pull",
            OrchestrationEventData::RunCancelRequested {
                run_id: "run".into(),
                reason: None,
                requested_by: "legacy-side-path".into(),
            },
        ))
        .await
        .unwrap();
    clock.jump(3_600);
    let first = grant(host.claim("left", "first").await.unwrap());
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert!(!fold.runs["run"].cancel_requested);
    assert_eq!(
        callback(&host, &first, "started", &started_request(&first, "left"))
            .await
            .0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn metadata_only_projection_reuses_unchanged_replacement_projection() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(backend.scope(), config()).unwrap());
    host.accept_plan(&plan("run", 2)).await.unwrap();
    let original = grant(host.claim("left", "original").await.unwrap());
    assert_eq!(
        callback(
            &host,
            &original,
            "started",
            &started_request(&original, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        callback(
            &host,
            &original,
            "heartbeat",
            &heartbeat_request(&original, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        callback(
            &host,
            &original,
            "completed",
            &completed_request(&original, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    backend.take_projection_reads();
    let (before, _) = host.compactor.load_state().await.unwrap();
    let one_fold = backend.take_projection_reads();
    assert!(one_fold > 0 && !before.should_compact_l0());
    backend.take_lock_acquisitions();

    let replacement = grant(host.claim("right", "replacement").await.unwrap());
    let claim_cost = (
        backend.take_projection_reads(),
        backend.take_lock_acquisitions(),
    );
    eprintln!(
        "replacement claim: {} projection reads, {} acquisitions",
        claim_cost.0, claim_cost.1
    );
    assert_eq!(
        claim_cost,
        (one_fold, 1),
        "no-op recovery and claim need one fenced projection load"
    );
    let (after, fold) = host.compactor.load_state().await.unwrap();
    assert_ne!(before.manifest_id, after.manifest_id);
    assert_eq!(before.l0_count, after.l0_count);
    assert_eq!(
        after.worker_pull.unwrap().permits,
        vec![Some(replacement.generation)]
    );
    assert_eq!(fold.runs["run"].tasks_completed, 1);
    assert_ne!(replacement.envelope.task_id, original.envelope.task_id);
}

#[tokio::test]
async fn started_rollover_reads_deltas_ahead_in_order() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let scope = backend.scope();
    let reopen = || {
        let mut config = config();
        config.permits = 2;
        WorkerPull::new(scope.clone(), config).unwrap()
    };
    let host = reopen();
    host.accept_plan(&plan("run", 2)).await.unwrap();
    let first = grant(host.claim("left", "first").await.unwrap());
    let request = started_request(&first, "left");
    assert_eq!(
        callback(&host, &first, "started", &request).await.0,
        StatusCode::OK
    );
    let second = grant(host.claim("right", "second").await.unwrap());
    let (before, fold) = host.compactor.load_state().await.unwrap();
    assert!(before.l0_deltas.len() >= 3);
    assert_eq!(fold.dispatch_outbox.len(), 1);
    force_rollover(&scope, before).await;

    backend.arm(Fault::PauseFirstL0Read);
    let callback_host = reopen();
    let starting = tokio::spawn(async move {
        let request = started_request(&second, "right");
        callback(&callback_host, &second, "started", &request).await
    });
    tokio::time::timeout(Duration::from_secs(1), backend.arrived.notified())
        .await
        .expect("first L0 read is paused");
    let read_ahead = tokio::time::timeout(Duration::from_secs(1), backend.later_l0_read.notified())
        .await
        .is_ok();
    backend.resume.notify_one();
    let (status, reply) = starting.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{reply}");
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert!(selected.base_snapshot.snapshot_id.is_some());
    assert_eq!(selected.l0_count, 0);
    assert_eq!(fold.tasks.len(), 2);
    assert!(
        fold.tasks
            .values()
            .all(|task| task.state == TaskState::Running)
    );
    assert!(
        fold.dispatch_outbox.is_empty(),
        "earlier dispatch upserts must not resurrect"
    );
    assert!(
        read_ahead,
        "a later delta must read while the first delta is paused"
    );
}

#[tokio::test]
async fn metadata_only_projection_rollover_reads_the_new_projection() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    host.advance().await.unwrap();
    backend.take_projection_reads();
    let (before, _) = host.compactor.load_state().await.unwrap();
    let one_fold = backend.take_projection_reads();
    assert!(one_fold > 0 && before.base_snapshot.snapshot_id.is_none());
    force_rollover(&storage, before).await;

    let granted = grant(host.claim("left", "first").await.unwrap());
    let claim_reads = backend.take_projection_reads();
    let (after, fold) = host.compactor.load_state().await.unwrap();
    let new_fold = backend.take_projection_reads();
    assert!(new_fold > 0 && after.base_snapshot.snapshot_id.is_some());
    assert_eq!(after.l0_count, 0);
    assert_eq!(
        after.worker_pull.unwrap().permits,
        vec![Some(granted.generation)]
    );
    assert_eq!(fold.dispatch_outbox.len(), 1);
    eprintln!(
        "eventless rollover: {claim_reads} projection reads ({one_fold} old, {new_fold} new)"
    );
    assert_eq!(
        claim_reads,
        one_fold + new_fold,
        "the selected rollover must hydrate its new base"
    );
}

async fn force_rollover(storage: &ScopedStorage, mut before: OrchestrationManifest) {
    before.l0_limits.max_count = before.l0_count;
    let pointer: crate::orchestration::compactor::OrchestrationManifestPointer =
        serde_json::from_slice(
            &storage
                .get_raw(crate::orchestration_manifest_pointer_path())
                .await
                .unwrap(),
        )
        .unwrap();
    assert!(matches!(
        storage
            .put_raw(
                &pointer.manifest_path,
                Bytes::from(serde_json::to_vec(&before).unwrap()),
                WritePrecondition::None
            )
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
    assert!(before.should_compact_l0());
}

#[tokio::test]
async fn callback_reads_only_predecessor_while_a_cold_load_reads_rolled_output() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let first = grant(host.claim("left", "first").await.unwrap());
    backend.take_projection_reads();
    let (before, _) = host.compactor.load_state().await.unwrap();
    let one_fold = backend.take_projection_reads();
    assert!(one_fold > 0 && before.base_snapshot.snapshot_id.is_none());
    force_rollover(&storage, before).await;

    let (status, body) = callback(&host, &first, "started", &started_request(&first, "left")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let callback_reads = backend.take_projection_reads();
    let restarted = WorkerPull::new(storage, config()).unwrap();
    let (after, fold) = restarted.compactor.load_state().await.unwrap();
    let new_fold = backend.take_projection_reads();
    assert!(new_fold > 0 && after.base_snapshot.snapshot_id.is_some());
    assert_eq!(after.l0_count, 0);
    assert_eq!(new_fold, after.base_snapshot.tables.all().len());
    let state = after.worker_pull.unwrap();
    assert_eq!(state.permits, vec![Some(first.generation)]);
    assert!(state.receipts["first"].started_at.is_some());
    assert_eq!(
        fold.tasks
            .get(&("run".into(), "task-000".into()))
            .unwrap()
            .state,
        TaskState::Running
    );
    eprintln!(
        "started rollover: {callback_reads} callback projection reads ({one_fold} predecessor); cold reload {new_fold}"
    );
    assert_eq!(
        callback_reads, one_fold,
        "the callback only needs its selected receipt after publication"
    );
}

#[tokio::test]
async fn callback_replays_selected_completion_after_readback_failure() {
    Box::pin(assert_selected_completion_replays(Fault::ReadBack)).await;
}

#[tokio::test]
async fn callback_rejects_a_changed_selected_receipt_and_replays_the_exact_completion() {
    Box::pin(assert_selected_completion_replays(
        Fault::ChangeReceiptAfter,
    ))
    .await;
}

async fn assert_selected_completion_replays(fault: Fault) {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let first = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(
        callback(&host, &first, "started", &started_request(&first, "left"))
            .await
            .0,
        StatusCode::OK
    );
    let request = completed_request(&first, "left");
    backend.arm(fault);
    let (status, body) = callback(&host, &first, "completed", &request).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let restarted = clock.attach(WorkerPull::new(storage, config()).unwrap());
    let (selected, fold) = restarted.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.permits, [None]);
    assert_eq!(fold.runs["run"].tasks_completed, 1);
    let receipt = &authority.receipts["first"];
    assert_eq!(receipt.generation, first.generation);
    let completion = receipt.completion.as_ref().unwrap();
    assert_eq!(receipt.phase, Phase::Completed);
    let (status, body) = callback(&restarted, &first, "completed", &request).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["finalState"], completion.state);
    assert_eq!(
        body["serverTime"],
        serde_json::json!(completion.accepted_at)
    );
    assert_eq!(
        restarted
            .compactor
            .load_state()
            .await
            .unwrap()
            .0
            .revision_ulid,
        selected.revision_ulid
    );
}

async fn start_pressure_task(host: &WorkerPull, run: &str) -> Box<ClaimGrant> {
    host.accept_plan(&plan(run, 1)).await.unwrap();
    let claimed = grant(host.claim("left", run).await.unwrap());
    assert_eq!(claimed.envelope.run_id, run);
    assert_eq!(claimed.permit, 0);
    assert_eq!(
        callback(
            host,
            &claimed,
            "started",
            &started_request(&claimed, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    claimed
}

async fn assert_pressure_inventory(host: &WorkerPull, admitted: usize, completed: usize) {
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let state = selected.worker_pull.unwrap();
    assert_eq!(state.accepted_runs.len(), admitted);
    assert_eq!(
        state
            .accepted_runs
            .values()
            .map(|run| run.tasks)
            .sum::<usize>(),
        admitted
    );
    assert_eq!(fold.tasks.len(), admitted);
    assert_eq!(
        fold.tasks
            .values()
            .filter(|task| task.state == TaskState::Succeeded)
            .count(),
        completed
    );
    assert_eq!(state.permits, [None]);
    assert_eq!(state.receipts.len(), completed);
    assert!(state.receipts.values().all(|receipt| {
        receipt.phase == Phase::Completed && receipt.completion.is_some() && receipt.permit == 0
    }));
}

async fn assert_pressure_completion_replay(
    host: &WorkerPull,
    claimed: &ClaimGrant,
    request: &TaskCompletedRequest,
) {
    let run = &claimed.envelope.run_id;
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(fold.runs[run].tasks_completed, 1);
    assert_eq!(fold.runs[run].tasks_succeeded, 1);
    let state = selected.worker_pull.unwrap();
    let receipt = &state.receipts[run];
    assert_eq!(receipt.generation, claimed.generation);
    let completion = receipt.completion.as_ref().unwrap();
    assert_eq!(completion.state, "SUCCEEDED");
    let [event] = state.events.as_slice() else {
        panic!("expected one selected completion event");
    };
    assert!(matches!(
        &event.data,
        OrchestrationEventData::TaskCompletionRecorded { run_id, attempt_id, outcome: TaskOutcome::Succeeded, .. }
            if run_id == run && attempt_id == &claimed.envelope.attempt_id
    ));
    assert_eq!(
        selected.watermarks.last_visible_event_id.as_ref(),
        Some(&event.event_id)
    );

    let (status, body) = callback(host, claimed, "completed", request).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        serde_json::json!({
            "acknowledged": true,
            "finalState": completion.state,
            "serverTime": completion.accepted_at,
        })
    );
    assert!(matches!(
        host.claim("left", run).await.unwrap(),
        ClaimReply::Completed { generation, final_state, accepted_at }
            if generation == receipt.generation
                && final_state == completion.state
                && accepted_at == completion.accepted_at
    ));
    let (after, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(after.revision_ulid, selected.revision_ulid);
    assert_eq!(fold.runs[run].tasks_completed, 1);
}

#[tokio::test]
async fn completed_task_history_caps_second_worker_pull_wave_with_a_free_permit() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
    for index in 1..100 {
        let claimed = Box::pin(start_pressure_task(&host, &format!("run-{index}"))).await;
        let request = completed_request(&claimed, "left");
        assert_eq!(
            callback(&host, &claimed, "completed", &request).await.0,
            StatusCode::OK
        );
    }
    let last = Box::pin(start_pressure_task(&host, "run-100")).await;
    let request = completed_request(&last, "left");
    backend.arm(Fault::ReadBack);
    let (status, body) = callback(&host, &last, "completed", &request).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    drop(host);

    // Recreate the coordinator handle over the same process-local store.
    clock.jump(1);
    let host = clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
    assert_pressure_inventory(&host, 100, 100).await;
    Box::pin(assert_pressure_completion_replay(&host, &last, &request)).await;
    let wave_two: Vec<_> = (101..=128).map(|index| format!("run-{index}")).collect();
    for run in &wave_two {
        host.accept_plan(&plan(run, 1)).await.unwrap();
    }
    assert_pressure_inventory(&host, 128, 100).await;

    let pointer = crate::paths::orchestration_manifest_pointer_path();
    let before = storage.head_raw(pointer).await.unwrap().unwrap();
    let refused = plan("run-129", 1);
    let plan_path = crate::orchestration::accepted_plan::plan_path("plan-run-129").unwrap();
    assert!(storage.head_raw(&plan_path).await.unwrap().is_none());
    assert!(matches!(
        host.accept_plan(&refused).await,
        Err(PullError::Conflict("local workspace task budget exhausted"))
    ));
    // Refusal leaves the selected state unchanged and the candidate bytes present.
    assert_eq!(
        storage.head_raw(pointer).await.unwrap().unwrap().version,
        before.version
    );
    assert_eq!(
        storage.get_raw(&plan_path).await.unwrap().as_ref(),
        arco_core::canonical_json::to_canonical_bytes(&refused)
            .unwrap()
            .as_slice()
    );
    assert_pressure_inventory(&host, 128, 100).await;
    let next = grant(host.claim("left", "wave-two-execution").await.unwrap());
    assert!(wave_two.contains(&next.envelope.run_id));
    assert_eq!(next.permit, 0);
    assert!(next.generation > last.generation);
    let (selected, _) = host.compactor.load_state().await.unwrap();
    let state = selected.worker_pull.unwrap();
    assert_eq!(state.permits, [Some(next.generation)]);
    assert_eq!(state.receipts.len(), 101);
    assert!(!state.accepted_runs.contains_key("run-129"));
}

#[tokio::test]
async fn expired_worker_pull_projection_does_not_release_accepted_task_budget() {
    use crate::orchestration::{
        accepted_plan::plan_path,
        compactor::{RetentionLimits, RunState},
    };

    let clock = ManualClock::new();
    let storage = storage();
    let reopen = || {
        let mut host = clock.attach(WorkerPull::new(storage.clone(), config()).unwrap());
        host.compactor = host.compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 1,
        });
        host
    };
    let host = reopen();
    let victim = plan("victim", 1);
    let accepted_revision = host.accept_plan(&victim).await.unwrap();
    let claimed = grant(host.claim("left", "victim").await.unwrap());
    assert_eq!(claimed.envelope.run_id, "victim");
    let started = started_request(&claimed, "left");
    assert_eq!(
        callback(&host, &claimed, "started", &started).await.0,
        StatusCode::OK
    );
    let request = completed_request(&claimed, "left");
    let completion = callback(&host, &claimed, "completed", &request).await;
    assert_eq!(completion.0, StatusCode::OK, "{}", completion.1);
    clock.jump(1);
    assert_eq!(
        callback(&host, &claimed, "completed", &request).await,
        completion
    );

    host.accept_plan(&plan("survivor", 127)).await.unwrap();
    let (before, fold) = host.compactor.load_state().await.unwrap();
    let before = before.worker_pull.unwrap();
    let identity = &before.accepted_runs["victim"];
    assert_eq!(fold.runs["victim"].state, RunState::Succeeded);
    let victim_task = ("victim".to_owned(), claimed.envelope.task_key.clone());
    assert_eq!(fold.tasks[&victim_task].state, TaskState::Succeeded);
    assert_eq!(fold.tasks.len(), 128);

    // Retention advances on the selected event ID from this cancellation.
    clock.jump(TimeDelta::days(2).num_seconds());
    host.cancel_run(CancelRunRequest {
        run_id: "survivor".into(),
        reason: None,
        requested_by: "operator".into(),
    })
    .await
    .unwrap();
    drop(host);

    let host = reopen();
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert!(!fold.runs.contains_key("victim"));
    assert!(!fold.tasks.contains_key(&victim_task));
    assert_eq!(fold.runs["survivor"].state, RunState::Cancelled);
    assert_eq!(fold.tasks.len(), 127);
    assert!(fold.tasks.values().all(|task| task.run_id == "survivor"));
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.permits, [None]);
    assert_eq!(
        serde_json::to_value(&authority.accepted_runs["victim"]).unwrap(),
        serde_json::to_value(identity).unwrap()
    );
    let path = plan_path(&identity.plan_id).unwrap();
    let frozen = arco_core::canonical_json::to_canonical_bytes(&victim).unwrap();
    assert_eq!(
        storage.get_raw(&path).await.unwrap().as_ref(),
        frozen.as_slice()
    );

    let pointer = crate::paths::orchestration_manifest_pointer_path();
    let version = storage.head_raw(pointer).await.unwrap().unwrap().version;
    assert_ne!(selected.revision_ulid, accepted_revision);
    assert_eq!(
        host.accept_plan(&victim).await.unwrap(),
        selected.revision_ulid
    );
    assert_eq!(
        storage.head_raw(pointer).await.unwrap().unwrap().version,
        version
    );
    assert!(matches!(
        host.accept_plan(&plan("new-run", 1)).await,
        Err(PullError::Conflict("local workspace task budget exhausted"))
    ));
    assert_eq!(
        storage.head_raw(pointer).await.unwrap().unwrap().version,
        version
    );
}

#[tokio::test(start_paused = true)]
async fn timeout_awaits_fenced_release_then_replays_the_selected_grant() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    host.advance().await.unwrap();
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );

    backend.arm(Fault::TimeoutAfter);
    let router = host.router();
    let config = config();
    let payload = serde_json::json!({"requestId": "first"});
    let started = tokio::time::Instant::now();
    let call = post(
        &router,
        "/api/v1/tasks/claim",
        config.sessions["left"].expose_str(),
        &payload,
    );
    tokio::pin!(call);
    tokio::select! {
        biased;
        () = backend.arrived.notified() => {}
        (status, body) = &mut call => {
            let lock = lock.read_lock_info().await.unwrap().unwrap();
            panic!("route returned {status} {body} before release; lock expired: {}", lock.is_expired());
        }
    }
    let held = lock.read_lock_info().await.unwrap().unwrap();
    assert!(!held.is_expired());
    let release_started = started.elapsed();
    assert!(release_started < OPERATION_TIMEOUT);
    tokio::time::advance(Duration::from_millis(100)).await;
    backend.resume.notify_one();
    let (status, body) = call.await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"], "worker-pull invocation timed out");
    let elapsed = started.elapsed();
    eprintln!("release began at {release_started:?}; timeout response at {elapsed:?}");
    assert!(elapsed <= OPERATION_TIMEOUT);
    let released = lock.read_lock_info().await.unwrap().unwrap();
    assert!(released.is_expired());
    assert_eq!(released.sequence_number, held.sequence_number);

    let (selected, _) = host.compactor.load_state().await.unwrap();
    let authority = selected.worker_pull.unwrap();
    let generation = authority.receipts["first"].generation;
    assert_eq!(authority.permits, vec![Some(generation)]);
    let replay = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(replay.generation, generation);
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        selected.revision_ulid
    );
}

#[tokio::test]
async fn callback_rechecks_changed_predecessor_before_using_loaded_projection() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = backend.scope();
    let host = WorkerPull::new(storage.clone(), config()).unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let first = grant(host.claim("left", "first").await.unwrap());
    let initial = host.compactor.load_state().await.unwrap().0;
    let request = started_request(&first, "left");

    backend.arm(Fault::ArmPauseHead);
    let start = callback(&host, &first, "started", &request);
    tokio::pin!(start);
    tokio::select! {
        () = backend.arrived.notified() => {}
        result = &mut start => panic!("start returned before recheck: {result:?}"),
    }
    let lock = DistributedLock::new(
        storage.backend().clone(),
        orchestration_compaction_lock_path(),
    );
    lock.force_break().await.unwrap();
    let fresh = WorkerPull::new(storage, config()).unwrap();
    fresh
        .cancel_run(CancelRunRequest {
            run_id: "run".into(),
            reason: None,
            requested_by: "operator".into(),
        })
        .await
        .unwrap();
    let cancelled = fresh.compactor.load_state().await.unwrap().0;
    assert_ne!(cancelled.revision_ulid, initial.revision_ulid);
    backend.resume.notify_one();
    let (status, body) = start.await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, cancelled.revision_ulid);
    assert!(fold.runs["run"].cancel_requested);
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.permits, vec![None]);
    assert!(authority.receipts["first"].started_at.is_none());
    assert_eq!(authority.receipts["first"].phase, Phase::Cancelled);
}

#[tokio::test]
async fn claim_recovers_at_most_one_visible_batch_even_when_busy_or_replaying() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host = WorkerPull::new(backend.scope(), config()).unwrap();
    host.accept_plan(&plan("run", 19)).await.unwrap();
    let (initial, fold) = host.compactor.load_state().await.unwrap();
    assert!(fold.dispatch_outbox.is_empty());

    let first = grant(host.claim("left", "first").await.unwrap());
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(fold.dispatch_outbox.len(), MAX_ADVANCE_ITEMS);
    assert_eq!(
        selected.worker_pull.unwrap().permits,
        vec![Some(first.generation)]
    );
    assert_ne!(initial.revision_ulid, selected.revision_ulid);
    assert!(matches!(
        host.claim("right", "second").await.unwrap(),
        ClaimReply::Busy
    ));
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(fold.dispatch_outbox.len(), 2 * MAX_ADVANCE_ITEMS);

    let replay = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(replay.generation, first.generation);
    assert_eq!(replay.envelope, first.envelope);
    let (drained, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(fold.dispatch_outbox.len(), 19);
    backend.take_lock_acquisitions();
    assert!(matches!(
        host.claim("right", "second").await.unwrap(),
        ClaimReply::Busy
    ));
    assert_eq!(backend.take_lock_acquisitions(), 1);
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        drained.revision_ulid
    );
}

#[tokio::test]
async fn metadata_only_projection_still_requires_selected_readback() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let host = WorkerPull::new(backend.scope(), config()).unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    host.advance().await.unwrap();

    backend.arm(Fault::ReadBack);
    let error = host.claim("left", "first").await.unwrap_err();
    assert!(error.to_string().contains("selected pointer read failed"));
    let (selected, _) = host.compactor.load_state().await.unwrap();
    let generation = selected.worker_pull.unwrap().receipts["first"].generation;
    let replay = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(replay.generation, generation);
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        selected.revision_ulid
    );
}

fn snapshot_hold_fixture<'a>(
    storage: &'a ScopedStorage,
    _plan: &'a str,
    _binding: &'a ManagedDeltaSnapshotBinding,
    now: DateTime<Utc>,
) -> futures::future::BoxFuture<'a, PullResult<Option<DateTime<Utc>>>> {
    Box::pin(async move {
        let bytes = storage.get_raw("fixture/snapshot-hold").await?;
        let until: DateTime<Utc> = serde_json::from_slice(&bytes)
            .map_err(|_| PullError::Retryable("unavailable snapshot hold"))?;
        Ok((now < until).then_some(until))
    })
}

fn snapshot_host(storage: ScopedStorage, clock: &ManualClock) -> (WorkerPull, AcceptedRunPlan) {
    use arco_core::managed_delta_snapshot::{
        MANAGED_DELTA_SNAPSHOT_PAYLOAD, ManagedDeltaSnapshotKey,
    };
    let workspace = SnapshotWorkspaceScope {
        organization_id: "org".into(),
        application_id: "app".into(),
        environment_id: "env".into(),
        workspace_id: "workspace".into(),
    };
    let host = clock.attach(
        WorkerPull::new(storage, config())
            .unwrap()
            .with_snapshot_hold_check(workspace.clone(), snapshot_hold_fixture),
    );
    let mut plan = plan("snapshot", 1).with_rivers_retry_policy().unwrap();
    let task = plan.task_payloads.get_mut("task-000").unwrap();
    task.as_object_mut().unwrap().insert(
        MANAGED_DELTA_SNAPSHOT_PAYLOAD.into(),
        serde_json::to_value(ManagedDeltaSnapshotBinding {
            key: ManagedDeltaSnapshotKey {
                workspace,
                catalog_id: "00000000-0000-4000-8000-000000000011".into(),
                table_id: "00000000-0000-4000-8000-000000000012".into(),
                snapshot_id: "1".repeat(64),
                delta_version: 0,
            },
            reader_lease_ref: "pin_01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            descriptor_sha256: "2".repeat(64),
        })
        .unwrap(),
    );
    (host, plan)
}

async fn snapshot_set_until(host: &WorkerPull, until: DateTime<Utc>) {
    host.storage
        .put_raw(
            "fixture/snapshot-hold",
            serde_json::to_vec(&until).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
}

async fn assert_snapshot_cancelled(host: &WorkerPull, request: &str, attempt: u32) {
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    let revision = selected.revision_ulid;
    let authority = selected.worker_pull.unwrap();
    assert_eq!(authority.permits, [None]);
    assert_eq!(authority.receipts[request].phase, Phase::Expired);
    assert_eq!(authority.receipts[request].dispatch.attempt, attempt);
    let run = &fold.runs["snapshot"];
    assert_eq!(
        run.state,
        crate::orchestration::compactor::RunState::Cancelled
    );
    assert!(run.cancel_requested);
    assert!(matches!(
        host.claim("left", request).await.unwrap(),
        ClaimReply::Expired
    ));
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        revision
    );
    assert!(matches!(
        host.claim("right", "fresh").await.unwrap(),
        ClaimReply::Empty
    ));
}

#[tokio::test]
async fn snapshot_initial_pickup_after_reader_ttl_cancels_and_releases() {
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(storage(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::minutes(5)).await;
    clock.jump(300);
    assert!(matches!(
        host.claim("left", "initial").await.unwrap(),
        ClaimReply::Expired
    ));
    Box::pin(assert_snapshot_cancelled(&host, "initial", 1)).await;
}

#[tokio::test]
async fn snapshot_retry_after_reader_ttl_cancels_the_replacement_attempt() {
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(storage(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::minutes(5)).await;
    let first = grant(host.claim("left", "first-attempt").await.unwrap());
    host.started(
        &first.envelope.task_id,
        &first.envelope.task_token,
        &started_request(&first, "left"),
    )
    .await
    .unwrap();
    let mut failed = completed_request(&first, "left");
    failed.outcome = WorkerOutcome::Failed;
    failed.error = Some(TaskError {
        category: ErrorCategory::Infrastructure,
        message: "transient fixture failure".into(),
        stack_trace: None,
        retryable: Some(true),
    });
    host.completed(&first.envelope.task_id, &first.envelope.task_token, &failed)
        .await
        .unwrap();
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        fold.tasks[&("snapshot".into(), "task-000".into())].state,
        TaskState::RetryWait
    );
    clock.jump(601);
    assert!(matches!(
        host.claim("left", "retry-attempt").await.unwrap(),
        ClaimReply::Expired
    ));
    Box::pin(assert_snapshot_cancelled(&host, "retry-attempt", 2)).await;
}

#[tokio::test]
async fn snapshot_lost_claim_reply_after_reader_ttl_is_durably_expired() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(backend.scope(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::minutes(5)).await;
    host.advance().await.unwrap();
    clock.jump(297);
    backend.arm(Fault::After);
    assert!(host.claim("left", "lost").await.is_err());
    let (selected, _) = host.compactor.load_state().await.unwrap();
    let receipt = selected.worker_pull.unwrap().receipts["lost"].clone();
    assert_eq!(receipt.phase, Phase::Active);
    let capability = host.capability(&receipt);
    clock.jump(4);
    let (reopened, _) = snapshot_host(backend.scope(), &clock);
    assert!(matches!(
        reopened.claim("right", "lost").await,
        Err(PullError::Conflict(_))
    ));
    assert!(matches!(
        reopened.claim("left", "lost").await.unwrap(),
        ClaimReply::Expired
    ));
    Box::pin(assert_snapshot_cancelled(&reopened, "lost", 1)).await;
    let callback = TaskStartedRequest {
        attempt: receipt.dispatch.attempt,
        attempt_id: receipt.dispatch.attempt_id,
        worker_id: "left".into(),
        traceparent: None,
        started_at: None,
    };
    let task_id = arco_worker_contract::callback_task_id("snapshot", "task-000");
    assert!(matches!(
        reopened.started(&task_id, &capability, &callback).await,
        Err(PullError::Conflict(_))
    ));
}

#[tokio::test]
async fn snapshot_corrupt_hold_does_not_grant_or_cancel_a_new_claim() {
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(storage(), &clock);
    host.accept_plan(&plan).await.unwrap();
    host.storage
        .put_raw(
            "fixture/snapshot-hold",
            Bytes::from_static(b"corrupt"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(
        host.claim("left", "new").await,
        Err(PullError::Retryable(_))
    ));
    let (_, fold) = host.compactor.load_state().await.unwrap();
    assert!(!fold.runs["snapshot"].cancel_requested);
    snapshot_set_until(&host, (host.clock)() + TimeDelta::minutes(5)).await;
    let recovered = grant(host.claim("left", "new").await.unwrap());
    assert_eq!(recovered.envelope.attempt, 1);
}

#[tokio::test]
async fn snapshot_running_claim_replay_after_reader_ttl_fences_callbacks() {
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(storage(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::seconds(1)).await;
    let first = grant(host.claim("left", "running").await.unwrap());
    host.started(
        &first.envelope.task_id,
        &first.envelope.task_token,
        &started_request(&first, "left"),
    )
    .await
    .unwrap();
    clock.jump(1);
    assert!(matches!(
        host.claim("left", "running").await.unwrap(),
        ClaimReply::Expired
    ));
    Box::pin(assert_snapshot_cancelled(&host, "running", 1)).await;
    assert!(matches!(
        host.heartbeat(
            &first.envelope.task_id,
            &first.envelope.task_token,
            &heartbeat_request(&first, "left")
        )
        .await,
        Err(PullError::Conflict(_))
    ));
}

#[tokio::test]
async fn snapshot_callbacks_cannot_renew_or_succeed_after_ttl_without_claim_replay() {
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(storage(), &clock);
    host.accept_plan(&plan).await.unwrap();
    let expires = (host.clock)() + TimeDelta::seconds(8);
    snapshot_set_until(&host, expires).await;
    let active = grant(host.claim("left", "running").await.unwrap());
    assert_eq!(active.start_before, expires);
    assert_eq!(active.lease_expires_at, expires);
    let token = &active.envelope.task_token;
    let task = &active.envelope.task_id;
    host.started(task, token, &started_request(&active, "left"))
        .await
        .unwrap();
    clock.jump(1);
    host.heartbeat(task, token, &heartbeat_request(&active, "left"))
        .await
        .unwrap();
    let (manifest, _) = host.compactor.load_state().await.unwrap();
    let receipt = &manifest.worker_pull.as_ref().unwrap().receipts["running"];
    assert_eq!(receipt.snapshot_deadline, Some(expires));
    assert_eq!(receipt.deadline, expires);

    clock.jump(7);
    assert!(matches!(
        host.heartbeat(task, token, &heartbeat_request(&active, "left"))
            .await,
        Err(PullError::Conflict(_))
    ));
    assert!(matches!(
        host.completed(task, token, &completed_request(&active, "left"))
            .await,
        Err(PullError::Conflict(_))
    ));
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        manifest.revision_ulid
    );

    host.advance().await.unwrap();
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(manifest.worker_pull.unwrap().permits, [None]);
    assert_eq!(
        fold.runs["snapshot"].state,
        crate::orchestration::compactor::RunState::Cancelled
    );
}

#[tokio::test]
async fn snapshot_callbacks_refuse_uncertain_hold_and_settle_release_only_for_current_worker() {
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(storage(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::minutes(5)).await;
    let active = grant(host.claim("left", "running").await.unwrap());
    let token = &active.envelope.task_token;
    let task = &active.envelope.task_id;
    host.started(task, token, &started_request(&active, "left"))
        .await
        .unwrap();
    let before = host.compactor.load_state().await.unwrap().0.revision_ulid;
    host.storage
        .put_raw(
            "fixture/snapshot-hold",
            Bytes::from_static(b"corrupt"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    clock.jump(1);
    assert!(matches!(
        host.heartbeat(task, token, &heartbeat_request(&active, "left"))
            .await,
        Err(PullError::Retryable(_))
    ));
    assert!(matches!(
        host.completed(task, token, &completed_request(&active, "left"))
            .await,
        Err(PullError::Retryable(_))
    ));
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        before
    );

    snapshot_set_until(&host, (host.clock)()).await;
    assert!(matches!(
        host.heartbeat(task, token, &heartbeat_request(&active, "right"))
            .await,
        Err(PullError::Unauthorized)
    ));
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        before
    );
    assert!(matches!(
        host.heartbeat(task, token, &heartbeat_request(&active, "left"))
            .await,
        Err(PullError::Conflict(_))
    ));
    assert!(matches!(
        host.completed(task, token, &completed_request(&active, "left"))
            .await,
        Err(PullError::Conflict(_))
    ));
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(manifest.worker_pull.unwrap().permits, [None]);
    assert_eq!(
        fold.runs["snapshot"].state,
        crate::orchestration::compactor::RunState::Cancelled
    );
}

#[tokio::test]
async fn snapshot_started_refuses_ttl_crossed_during_hold_verification() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(backend.scope(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::seconds(2)).await;
    let active = grant(host.claim("left", "running").await.unwrap());
    backend.arm(Fault::PauseSnapshotHold);
    let start = started_request(&active, "left");
    let result = tokio::join!(
        host.started(
            &active.envelope.task_id,
            &active.envelope.task_token,
            &start
        ),
        async {
            tokio::time::timeout(Duration::from_secs(3), backend.arrived.notified())
                .await
                .unwrap();
            clock.jump(2);
            backend.resume.notify_one();
        }
    )
    .0;
    assert!(matches!(result, Err(PullError::Conflict(_))));
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    let authority = manifest.worker_pull.unwrap();
    assert_eq!(authority.permits, [None]);
    assert!(authority.receipts["running"].started_at.is_none());
    assert_eq!(
        fold.runs["snapshot"].state,
        crate::orchestration::compactor::RunState::Cancelled
    );
}

#[tokio::test]
async fn snapshot_completion_replay_does_not_need_current_hold() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(backend.scope(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::seconds(3)).await;
    let active = grant(host.claim("left", "running").await.unwrap());
    let token = &active.envelope.task_token;
    let task = &active.envelope.task_id;
    host.started(task, token, &started_request(&active, "left"))
        .await
        .unwrap();
    let complete = completed_request(&active, "left");
    backend.arm(Fault::After);
    assert!(host.completed(task, token, &complete).await.is_err());
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        fold.runs["snapshot"].state,
        crate::orchestration::compactor::RunState::Succeeded
    );
    let revision = selected.revision_ulid;
    let completion = selected.worker_pull.unwrap().receipts["running"]
        .completion
        .clone()
        .unwrap();
    clock.jump(4);
    host.storage
        .put_raw(
            "fixture/snapshot-hold",
            Bytes::from_static(b"corrupt"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let (host, _) = snapshot_host(backend.scope(), &clock);
    let replay = host.completed(task, token, &complete).await.unwrap();
    assert_eq!(replay.server_time, completion.accepted_at);
    assert_eq!(replay.final_state, "SUCCEEDED");
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        revision
    );
}

#[tokio::test]
async fn snapshot_completion_prepared_before_ttl_cannot_publish_after_ttl() {
    let backend = Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())));
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(backend.scope(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::seconds(3)).await;
    let active = grant(host.claim("left", "running").await.unwrap());
    let token = &active.envelope.task_token;
    let task = &active.envelope.task_id;
    host.started(task, token, &started_request(&active, "left"))
        .await
        .unwrap();
    let prior = host.compactor.load_state().await.unwrap().0.revision_ulid;
    backend.arm(Fault::PausePreparedSnapshot);
    let complete = completed_request(&active, "left");
    let result = tokio::join!(host.completed(task, token, &complete), async {
        tokio::time::timeout(Duration::from_secs(3), backend.arrived.notified())
            .await
            .unwrap();
        clock.jump(3);
        backend.resume.notify_one();
    })
    .0;
    assert!(matches!(result, Err(PullError::Conflict(_))));
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(selected.revision_ulid, prior);
    assert!(
        selected.worker_pull.unwrap().receipts["running"]
            .completion
            .is_none()
    );
    assert_eq!(
        fold.runs["snapshot"].state,
        crate::orchestration::compactor::RunState::Running
    );
    host.advance().await.unwrap();
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(selected.worker_pull.unwrap().permits, [None]);
    assert_eq!(
        fold.runs["snapshot"].state,
        crate::orchestration::compactor::RunState::Cancelled
    );
}

#[tokio::test]
async fn snapshot_fence_lazily_classifies_pre_upgrade_ordinary_callbacks_once() {
    let clock = ManualClock::new();
    let host = clock.attach(WorkerPull::new(storage(), config()).unwrap());
    let plan = plan("legacy-ordinary", 1);
    host.accept_plan(&plan).await.unwrap();
    host.transact(
        WorkerPull::invocation_deadline(),
        true,
        None,
        |_, state, _, _| {
            state
                .accepted_runs
                .get_mut("legacy-ordinary")
                .unwrap()
                .snapshot_bound = None;
            Ok(Decision::changed((), Vec::new(), None))
        },
    )
    .await
    .unwrap();
    let active = grant(host.claim("left", "legacy").await.unwrap());
    let path = crate::orchestration::accepted_plan::plan_path("plan-legacy-ordinary").unwrap();
    let original = host.storage.get_raw(&path).await.unwrap();
    let prior = host.compactor.load_state().await.unwrap().0.revision_ulid;
    host.storage
        .put_raw(
            &path,
            Bytes::from_static(b"corrupt"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(
        host.started(
            &active.envelope.task_id,
            &active.envelope.task_token,
            &started_request(&active, "left")
        )
        .await,
        Err(PullError::Retryable(_))
    ));
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        prior
    );
    host.storage
        .put_raw(&path, original, WritePrecondition::None)
        .await
        .unwrap();
    host.started(
        &active.envelope.task_id,
        &active.envelope.task_token,
        &started_request(&active, "left"),
    )
    .await
    .unwrap();
    let (selected, _) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        selected.worker_pull.unwrap().accepted_runs["legacy-ordinary"].snapshot_bound,
        Some(false)
    );
    host.storage
        .put_raw(
            &path,
            Bytes::from_static(b"corrupt"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    clock.jump(1);
    assert!(
        host.heartbeat(
            &active.envelope.task_id,
            &active.envelope.task_token,
            &heartbeat_request(&active, "left")
        )
        .await
        .unwrap()
        .acknowledged
    );
}

#[tokio::test]
async fn snapshot_admission_rejects_plans_without_the_required_retry_profile() {
    let clock = ManualClock::new();
    let (host, mut accepted) = snapshot_host(storage(), &clock);
    run_labels(&mut accepted).remove(RETRY_POLICY_LABEL);
    assert!(matches!(
        host.accept_plan(&accepted).await,
        Err(PullError::Invalid("unsupported worker-pull retry policy"))
    ));
    // The legacy plan version permits no retry label, but cannot carry a snapshot input.
    accepted.version = 1;
    assert!(matches!(
        host.accept_plan(&accepted).await,
        Err(PullError::Authority(Error::Configuration { .. }))
    ));
    assert!(host.compactor.load_state().await.unwrap().1.runs.is_empty());
}

#[tokio::test]
async fn snapshot_callbacks_classify_without_retry_metadata_and_refuse_missing_identity() {
    for missing_identity in [false, true] {
        for kind in ["started", "heartbeat", "completed"] {
            let clock = ManualClock::new();
            let (host, plan) = snapshot_host(storage(), &clock);
            host.accept_plan(&plan).await.unwrap();
            snapshot_set_until(&host, (host.clock)() + TimeDelta::minutes(5)).await;
            let active = grant(host.claim("left", "worker").await.unwrap());
            if kind != "started" {
                host.started(
                    &active.envelope.task_id,
                    &active.envelope.task_token,
                    &started_request(&active, "left"),
                )
                .await
                .unwrap();
            }
            host.transact(
                WorkerPull::invocation_deadline(),
                true,
                None,
                |_, state, _, _| {
                    if missing_identity {
                        state.accepted_runs.remove("snapshot").unwrap();
                    } else {
                        // Leave the original accepted bytes and selected run checksum intact.
                        let identity = state.accepted_runs.get_mut("snapshot").unwrap();
                        identity.retry_policy = None;
                        identity.snapshot_bound = None;
                    }
                    Ok(Decision::changed((), Vec::new(), None))
                },
            )
            .await
            .unwrap();
            let prior = host.compactor.load_state().await.unwrap().0.revision_ulid;
            clock.jump(1);
            // Definitive early release, while the original execution permit is still live.
            snapshot_set_until(&host, (host.clock)()).await;
            let (code, body) = match kind {
                "started" => {
                    callback(&host, &active, kind, &started_request(&active, "left")).await
                }
                "heartbeat" => {
                    callback(&host, &active, kind, &heartbeat_request(&active, "left")).await
                }
                _ => callback(&host, &active, kind, &completed_request(&active, "left")).await,
            };
            let (manifest, fold) = host.compactor.load_state().await.unwrap();
            let authority = manifest.worker_pull.unwrap();
            assert!(authority.receipts["worker"].completion.is_none());
            if missing_identity {
                assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE, "{kind}: {body}");
                assert_eq!(manifest.revision_ulid, prior, "{kind}");
                assert_eq!(authority.permits, [Some(active.generation)]);
            } else {
                assert_eq!(code, StatusCode::CONFLICT, "{kind}: {body}");
                assert_eq!(authority.permits, [None]);
                assert_eq!(authority.receipts["worker"].phase, Phase::Expired);
                assert_eq!(
                    fold.runs["snapshot"].state,
                    crate::orchestration::compactor::RunState::Cancelled
                );
            }
        }
    }
}

#[tokio::test]
async fn snapshot_cancel_requested_after_hold_ended_only_allows_cancellation() {
    let clock = ManualClock::new();
    let (host, plan) = snapshot_host(storage(), &clock);
    host.accept_plan(&plan).await.unwrap();
    snapshot_set_until(&host, (host.clock)() + TimeDelta::minutes(5)).await;
    let active = grant(host.claim("left", "running").await.unwrap());
    let task = &active.envelope.task_id;
    let token = &active.envelope.task_token;
    host.started(task, token, &started_request(&active, "left"))
        .await
        .unwrap();
    host.cancel_run(CancelRunRequest {
        run_id: active.envelope.run_id.clone(),
        reason: None,
        requested_by: "operator".into(),
    })
    .await
    .unwrap();
    let (before, fold) = host.compactor.load_state().await.unwrap();
    assert!(fold.runs["snapshot"].cancel_requested);
    assert_eq!(
        fold.tasks[&("snapshot".into(), "task-000".into())].state,
        TaskState::Running
    );
    let receipt = &before.worker_pull.as_ref().unwrap().receipts["running"];
    clock.jump(1);
    assert!(receipt.deadline > (host.clock)());
    snapshot_set_until(&host, (host.clock)()).await;

    assert!(matches!(
        host.heartbeat(task, token, &heartbeat_request(&active, "right"))
            .await,
        Err(PullError::Unauthorized)
    ));
    assert!(matches!(
        host.completed(task, token, &completed_request(&active, "right"))
            .await,
        Err(PullError::Unauthorized)
    ));
    let heartbeat = host
        .heartbeat(task, token, &heartbeat_request(&active, "left"))
        .await
        .unwrap();
    assert!(heartbeat.acknowledged && heartbeat.should_cancel);
    assert_eq!(
        heartbeat.cancel_reason.as_deref(),
        Some("run cancellation requested")
    );
    let (after, _) = host.compactor.load_state().await.unwrap();
    assert_eq!(after.revision_ulid, before.revision_ulid);
    assert_eq!(
        after.worker_pull.unwrap().receipts["running"].deadline,
        receipt.deadline
    );

    let completion = completed_request(&active, "left");
    let accepted = host.completed(task, token, &completion).await.unwrap();
    assert_eq!(accepted.final_state, "CANCELLED");
    let (selected, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(selected.worker_pull.unwrap().permits, [None]);
    assert_eq!(
        fold.runs["snapshot"].state,
        crate::orchestration::compactor::RunState::Cancelled
    );
    assert_eq!(fold.runs["snapshot"].tasks_succeeded, 0);
    let replay = host.completed(task, token, &completion).await.unwrap();
    assert_eq!(replay.final_state, accepted.final_state);
    assert_eq!(replay.server_time, accepted.server_time);
    assert_eq!(
        host.compactor.load_state().await.unwrap().0.revision_ulid,
        selected.revision_ulid
    );
}

#[path = "tests/pointer_takeover.rs"]
mod pointer_takeover;
