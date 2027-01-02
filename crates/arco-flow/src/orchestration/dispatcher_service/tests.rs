use super::*;
use crate::orchestration::events::{TaskDef, TimerType, TriggerInfo};
use arco_core::MemoryBackend;
use arco_worker_contract::WorkerDispatchEnvelope;
use std::collections::HashMap;
use std::sync::Mutex;

struct DispatchQueue {
    full: bool,
    fail_until: usize,
    attempts: Mutex<Vec<String>>,
    timers: Mutex<Vec<String>>,
}

impl DispatchQueue {
    fn failing(fail_until: usize) -> Self {
        Self {
            full: false,
            fail_until,
            attempts: Mutex::default(),
            timers: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl HttpTaskEnqueuer for DispatchQueue {
    async fn enqueue_http(
        &self,
        task_id: &str,
        target_url: &str,
        body: &[u8],
        _options: EnqueueOptions,
        _audience: Option<&str>,
        _extra_headers: Option<HashMap<String, String>>,
    ) -> crate::error::Result<EnqueueResult> {
        if target_url == "https://api.example/timer" {
            let timer: serde_json::Value = serde_json::from_slice(body).unwrap();
            self.timers
                .lock()
                .unwrap()
                .push(timer["timer_id"].as_str().unwrap().into());
            return Ok(EnqueueResult::Enqueued {
                message_id: task_id.to_string(),
            });
        }
        let envelope: WorkerDispatchEnvelope = serde_json::from_slice(body).expect("envelope");
        let index: usize = envelope
            .task_key
            .strip_prefix("task")
            .expect("task prefix")
            .parse()
            .expect("task index");
        self.attempts
            .lock()
            .expect("queue lock")
            .push(envelope.dispatch_id);
        if self.full {
            Ok(EnqueueResult::QueueFull)
        } else if index < self.fail_until {
            Err(Error::dispatch("row-specific queue failure"))
        } else {
            Ok(EnqueueResult::Enqueued {
                message_id: task_id.to_string(),
            })
        }
    }
}

async fn seed_dispatches(task_count: usize) -> ScopedStorage {
    let storage =
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
    MicroCompactor::provision_workspace(&storage).await.unwrap();
    let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
    let mut events = vec![event(OrchestrationEventData::RunTriggered {
        run_id: "run".into(),
        plan_id: "plan".into(),
        trigger: TriggerInfo::Manual {
            user_id: "operator".into(),
        },
        root_assets: vec![],
        run_key: None,
        labels: HashMap::new(),
        code_version: None,
    })];
    let tasks = (0..task_count)
        .map(|i| TaskDef {
            key: format!("task{i:03}"),
            depends_on: vec![],
            asset_key: None,
            partition_key: None,
            max_attempts: 1,
            heartbeat_timeout_sec: 300,
            requires_visible_output: false,
        })
        .collect();
    events.push(event(OrchestrationEventData::PlanCreated {
        run_id: "run".into(),
        plan_id: "plan".into(),
        tasks,
    }));
    events.extend((0..task_count).map(|i| {
        event(OrchestrationEventData::DispatchRequested {
            run_id: "run".into(),
            task_key: format!("task{i:03}"),
            attempt: 1,
            attempt_id: format!("attempt{i:03}"),
            worker_queue: "default-queue".into(),
            dispatch_id: format!("dispatch{i:03}"),
        })
    }));
    append_events_and_compact(&LedgerWriter::new(storage.clone()), None, events)
        .await
        .expect("seed outbox");
    storage
}

fn dispatcher(
    storage: ScopedStorage,
    queue: Arc<DispatchQueue>,
    burst_cap: usize,
    attempt_cap: usize,
) -> Result<DispatcherServiceState, Error> {
    DispatcherServiceState::new_with_dispatch_limits(
        storage,
        queue,
        DispatcherServiceConfig {
            orch_compactor_url: None,
            worker_dispatch_headers: Redacted::default(),
            dispatch_target_url: "https://worker.example/dispatch".into(),
            dispatch_target_audience: "https://worker.example".into(),
            callback_base_url: "https://api.example".into(),
            task_token_config: TaskTokenConfig {
                hs256_secret: "test-task-token-secret-32-bytes!!".into(),
                issuer: Some("issuer".into()),
                audience: Some("audience".into()),
                ttl_seconds: 3600,
            },
            task_timeout_secs: 1800,
            timer_target_url: Some("https://api.example/timer".into()),
            timer_target_audience: None,
            timer_queue: None,
        },
        burst_cap,
        attempt_cap,
    )
}

fn activation_time(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000 + seconds, 0).unwrap()
}

async fn activate(state: &DispatcherServiceState, now: DateTime<Utc>) -> RunSummary {
    match run_activation(state, now).await {
        Ok(Json(summary)) => summary,
        Err(error) => error.summary.unwrap_or_else(|| panic!("{}", error.message)),
    }
}

#[tokio::test]
async fn queue_full_stops_worker_dispatch_after_one_attempt() {
    let queue = Arc::new(DispatchQueue {
        full: true,
        ..DispatchQueue::failing(0)
    });
    let state = dispatcher(seed_dispatches(3).await, queue.clone(), 2, 3).unwrap();
    let summary = activate(&state, activation_time(0)).await;
    assert_eq!(queue.attempts.lock().unwrap().len(), 1);
    assert_eq!(summary.dispatch_failed, 1);
    assert_eq!(summary.errors[0].kind, "dispatch_queue_full");
}

#[tokio::test]
async fn failed_dispatches_count_toward_the_attempt_cap() {
    let queue = Arc::new(DispatchQueue::failing(5));
    let state = dispatcher(seed_dispatches(5).await, queue.clone(), 2, 3).unwrap();
    let summary = activate(&state, activation_time(0)).await;
    assert_eq!(queue.attempts.lock().unwrap().len(), 3);
    assert_eq!(summary.dispatch_failed, 3);
    assert_eq!(summary.dispatch_enqueued, 0);
}

#[tokio::test]
async fn successful_dispatches_still_stop_at_the_burst_cap() {
    let queue = Arc::new(DispatchQueue::failing(0));
    let state = dispatcher(seed_dispatches(5).await, queue.clone(), 2, 4).unwrap();
    let summary = activate(&state, activation_time(0)).await;
    assert_eq!(queue.attempts.lock().unwrap().len(), 2);
    assert_eq!(summary.dispatch_failed, 0);
    assert_eq!(summary.dispatch_enqueued, 2);
}

#[tokio::test]
async fn later_dispatches_get_attempted_across_fresh_activations() {
    let storage = seed_dispatches(7).await;
    let queue = Arc::new(DispatchQueue::failing(5));
    let mut saw_only_failures = false;
    for index in 0..32 {
        let state = dispatcher(storage.clone(), queue.clone(), 1, 2).unwrap();
        let summary = activate(&state, activation_time(index * 60)).await;
        saw_only_failures |= summary.dispatch_failed == 2;
    }

    let (_, fold) = MicroCompactor::new(storage).load_state().await.unwrap();
    assert!(saw_only_failures);
    assert!(fold.dispatch_outbox["dispatch005"].cloud_task_id.is_some());
    assert!(fold.dispatch_outbox["dispatch006"].cloud_task_id.is_some());
    assert!(fold.dispatch_outbox["dispatch000"].cloud_task_id.is_none());
}

#[tokio::test]
async fn failed_queue_creations_do_not_starve_later_dispatches() {
    let queue = Arc::new(DispatchQueue::failing(3));
    let state = dispatcher(seed_dispatches(4).await, queue.clone(), 2, 4).unwrap();
    let summary = activate(&state, activation_time(0)).await;
    assert_eq!(queue.attempts.lock().unwrap().len(), 4);
    assert_eq!(summary.dispatch_failed, 3);
    assert_eq!(summary.dispatch_enqueued, 1);
}

#[tokio::test]
async fn row_preparation_failure_does_not_abort_dispatch_or_timers() {
    let storage = seed_dispatches(1).await;
    let event = |data| OrchestrationEvent::new("tenant", "workspace", data);
    append_events_and_compact(
        &LedgerWriter::new(storage.clone()),
        None,
        vec![
            event(OrchestrationEventData::DispatchRequested {
                dispatch_id: "bad-dispatch".into(),
                run_id: "run".into(),
                task_key: "missing-task".into(),
                attempt: 1,
                attempt_id: "missing-attempt".into(),
                worker_queue: "default-queue".into(),
            }),
            event(OrchestrationEventData::TimerRequested {
                timer_id: "timer-retry".into(),
                timer_type: TimerType::Retry,
                run_id: Some("run".into()),
                task_key: Some("task000".into()),
                attempt: Some(1),
                fire_at: activation_time(60),
            }),
        ],
    )
    .await
    .unwrap();

    let queue = Arc::new(DispatchQueue::failing(0));
    let state = dispatcher(storage.clone(), queue.clone(), 2, 2).unwrap();
    let summary = activate(&state, activation_time(0)).await;
    assert_eq!(summary.dispatch_failed, 1);
    assert_eq!(summary.errors[0].kind, "dispatch_prepare_failed");
    assert_eq!(summary.errors[0].id, "bad-dispatch");
    assert_eq!(summary.dispatch_enqueued, 1);
    assert_eq!(summary.timer_enqueued, 1);
    assert_eq!(*queue.attempts.lock().unwrap(), ["dispatch000"]);
    assert_eq!(*queue.timers.lock().unwrap(), ["timer-retry"]);

    let (_, fold) = MicroCompactor::new(storage).load_state().await.unwrap();
    assert!(fold.dispatch_outbox["bad-dispatch"].cloud_task_id.is_none());
    assert!(fold.dispatch_outbox["dispatch000"].cloud_task_id.is_some());
    assert!(fold.timers["timer-retry"].cloud_task_id.is_some());
}

#[test]
fn dispatcher_rejects_attempt_cap_below_burst_cap() {
    let storage =
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
    let error = dispatcher(storage, Arc::new(DispatchQueue::failing(0)), 3, 2)
        .err()
        .unwrap();
    assert!(error.to_string().contains("ARCO_FLOW_DISPATCH_ATTEMPT_CAP"));
}

#[test]
fn dispatcher_keeps_a_lost_publish_race_retryable() {
    assert_eq!(
        ApiError::from(Error::ConcurrentPublish).status,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[test]
fn dispatcher_maps_missing_pointer_to_conflict() {
    let response = ApiError::from(Error::MissingManifestPointer {
        reason: crate::error::MissingPointerReason::CanonicalSnapshots(Vec::new()),
    })
    .into_response();
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

/// Callers and queues retry by status alone, so the code cannot start a retry.
#[tokio::test]
async fn dispatcher_answers_each_workspace_refusal_with_its_code() {
    for refusal in crate::error::WorkspaceRefusal::ALL {
        let response = ApiError::from(refusal.received("refused".into())).into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["code"], refusal.code());
        assert_eq!(body["message"], "refused");
    }
}
