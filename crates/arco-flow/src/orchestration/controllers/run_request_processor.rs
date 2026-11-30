//! Runtime processor for bridging `RunRequested` intents into executable runs.
//!
//! This processor reads folded projection state and emits:
//! - `RunTriggered` when the deterministic `run_id` has not been materialized
//! - `PlanCreated` when the run has no task graph yet
//!
//! The processor is idempotent:
//! - `RunTriggered` idempotency is keyed by `run_key`
//! - `PlanCreated` idempotency is keyed by `run_id`

use std::collections::HashMap;

use arco_core::ScopedStorage;
use chrono::{DateTime, Utc};

use crate::error::{Error, Result};
use crate::orchestration::accepted_plan::ACCEPTED_PLAN_SHA256_LABEL;
use crate::orchestration::compactor::FoldState;
use crate::orchestration::compactor::fold::{BackfillChunkRow, RunKeyIndexRow};
use crate::orchestration::events::{OrchestrationEvent, OrchestrationEventData, TriggerInfo};
use crate::orchestration::interim_manifest_planning::{
    AutomationPlanRequest, freeze_plan, load_deployed_manifest, load_frozen_plan, plan_automation,
    publication_events,
};

/// Smallest heartbeat timeout a planned task may carry.
///
/// Zero used to be representable and meant two different things: the
/// anti-entropy sweeper reads `heartbeat_timeout_sec + RUNNING_TASK_STALENESS_GRACE`,
/// so zero left a 30-second force-fail window, while the Python reference
/// worker read a falsy timeout as "missing" and heartbeated on the 300-second
/// default. A task planned with zero was therefore reaped roughly a minute
/// before its worker's first heartbeat.
///
/// Planned timeouts are clamped to this floor, and the reference worker
/// rejects an envelope carrying anything lower rather than reinterpreting it,
/// so the two sides cannot disagree about what the value means.
pub const MIN_HEARTBEAT_TIMEOUT_SEC: u32 = 30;

/// Runtime processor that materializes durable runs from `RunRequested` state.
#[derive(Debug, Clone)]
pub struct RunRequestProcessor {
    partition_time_string_cutoff: Option<DateTime<Utc>>,
}

impl Default for RunRequestProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl RunRequestProcessor {
    /// Creates a processor with default acceptance settings.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            partition_time_string_cutoff: None,
        }
    }

    /// Applies the same legacy time-string cutoff as manual run acceptance.
    #[must_use]
    pub const fn with_partition_time_string_cutoff(
        mut self,
        cutoff: Option<DateTime<Utc>>,
    ) -> Self {
        self.partition_time_string_cutoff = cutoff;
        self
    }

    /// Freezes and recovers manifest-backed plans for pending automation requests.
    ///
    /// # Errors
    /// Returns an error when a request cannot be planned or its frozen proof is unavailable.
    #[allow(clippy::too_many_lines)]
    pub async fn reconcile_accepted(
        &self,
        storage: &ScopedStorage,
        state: &FoldState,
    ) -> Result<Vec<OrchestrationEvent>> {
        let mut keys: Vec<&RunKeyIndexRow> = state.run_key_index.values().collect();
        keys.sort_by(|a, b| a.run_key.cmp(&b.run_key));
        let mut events = Vec::new();
        let mut active_backfill_runs = HashMap::<String, u32>::new();
        for chunk in state.backfill_chunks.values() {
            if chunk.is_partitioned_run_format()
                && matches!(
                    chunk.state,
                    crate::orchestration::events::ChunkState::Succeeded
                        | crate::orchestration::events::ChunkState::Failed
                )
            {
                continue;
            }
            for run_key in chunk.run_keys() {
                let run_id = state
                    .run_key_index
                    .get(&run_key)
                    .map(|index| index.run_id.as_str())
                    .or(chunk.run_id.as_deref())
                    .or_else(|| {
                        state
                            .runs
                            .values()
                            .find(|run| run.run_key.as_deref() == Some(run_key.as_str()))
                            .map(|run| run.run_id.as_str())
                    });
                if run_id
                    .and_then(|id| state.effective_run_state(id))
                    .is_some_and(|state| !state.is_terminal())
                {
                    *active_backfill_runs
                        .entry(chunk.backfill_id.clone())
                        .or_default() += 1;
                }
            }
        }
        for key in keys {
            let run_exists = state.runs.contains_key(&key.run_id);
            if run_exists && run_has_tasks(state, &key.run_id) {
                continue;
            }
            let plan_id = deterministic_plan_id(&key.run_id);
            let frozen = load_frozen_plan(storage, &key.run_id, &plan_id).await?;
            let (plan, sha256) = if let Some((plan, sha256)) = frozen {
                if !run_exists {
                    let Some(OrchestrationEvent {
                        data: OrchestrationEventData::RunTriggered { labels, .. },
                        ..
                    }) = plan.events.first()
                    else {
                        return Err(Error::configuration(
                            "frozen automation plan lacks a run event",
                        ));
                    };
                    if let Some(backfill_id) = labels.get("arco.backfill_id") {
                        let backfill = state
                            .backfills
                            .get(backfill_id)
                            .ok_or_else(|| Error::configuration("backfill plan has no backfill"))?;
                        if backfill.state != crate::orchestration::events::BackfillState::Running {
                            continue;
                        }
                        let active = active_backfill_runs.entry(backfill_id.clone()).or_default();
                        if *active >= backfill.max_concurrent_runs {
                            continue;
                        }
                        *active += 1;
                    }
                }
                (plan, sha256)
            } else {
                if run_exists {
                    return Err(Error::configuration(
                        "existing automation run has no frozen plan",
                    ));
                }
                let resolved = resolve_request_payload(state, key).ok_or_else(|| {
                    Error::configuration(format!("unresolved run request: {}", key.run_key))
                })?;
                if let Some(backfill_id) = resolved.labels.get("arco.backfill_id") {
                    let backfill = state
                        .backfills
                        .get(backfill_id)
                        .ok_or_else(|| Error::configuration("backfill request has no backfill"))?;
                    if backfill.state != crate::orchestration::events::BackfillState::Running {
                        continue;
                    }
                    let active = active_backfill_runs.entry(backfill_id.clone()).or_default();
                    if *active >= backfill.max_concurrent_runs {
                        continue;
                    }
                    *active += 1;
                }
                let snapshot = load_deployed_manifest(storage).await?;
                let plan = plan_automation(
                    snapshot,
                    AutomationPlanRequest {
                        tenant: &resolved.tenant_id,
                        workspace: &resolved.workspace_id,
                        run_id: &key.run_id,
                        plan_id: &plan_id,
                        run_key: &key.run_key,
                        selection: &resolved.asset_selection,
                        partitions: resolved.partition_selection.as_deref(),
                        trigger: resolved.trigger,
                        labels: resolved.labels,
                        partition_time_string_cutoff: self.partition_time_string_cutoff,
                    },
                )?;
                freeze_plan(storage, &key.run_id, &plan_id, plan).await?
            };
            if let Some(run) = state.runs.get(&key.run_id) {
                if run.labels.get(ACCEPTED_PLAN_SHA256_LABEL) != Some(&sha256) {
                    return Err(Error::configuration(
                        "existing automation run has a mismatched frozen plan",
                    ));
                }
            }
            let Some(OrchestrationEvent {
                data:
                    OrchestrationEventData::RunTriggered {
                        run_key: Some(frozen_key),
                        ..
                    },
                ..
            }) = plan.events.first()
            else {
                return Err(Error::configuration(
                    "frozen automation plan lacks a run key",
                ));
            };
            if frozen_key != &key.run_key {
                return Err(Error::configuration("frozen automation run key mismatch"));
            }
            events.extend(publication_events(&plan, &sha256));
        }
        Ok(events)
    }
}

#[derive(Debug, Clone)]
struct ResolvedRunRequest {
    tenant_id: String,
    workspace_id: String,
    asset_selection: Vec<String>,
    partition_selection: Option<Vec<String>>,
    trigger: TriggerInfo,
    labels: HashMap<String, String>,
}

fn run_has_tasks(state: &FoldState, run_id: &str) -> bool {
    state.tasks.keys().any(|(r, _)| r == run_id)
}

fn deterministic_plan_id(run_id: &str) -> String {
    format!("plan_{run_id}")
}

fn resolve_request_payload(state: &FoldState, key: &RunKeyIndexRow) -> Option<ResolvedRunRequest> {
    resolve_from_schedule_ticks(state, key)
        .or_else(|| resolve_from_sensor_evals(state, key))
        .or_else(|| resolve_from_backfill_chunks(state, key))
}

fn resolve_from_schedule_ticks(
    state: &FoldState,
    key: &RunKeyIndexRow,
) -> Option<ResolvedRunRequest> {
    let tick = state
        .schedule_ticks
        .values()
        .filter(|tick| tick.run_key.as_deref() == Some(key.run_key.as_str()))
        .filter(|tick| {
            tick.request_fingerprint.as_deref() == Some(key.request_fingerprint.as_str())
        })
        .max_by(|a, b| {
            a.scheduled_for
                .cmp(&b.scheduled_for)
                .then_with(|| a.row_version.cmp(&b.row_version))
        })?;

    Some(ResolvedRunRequest {
        tenant_id: tick.tenant_id.clone(),
        workspace_id: tick.workspace_id.clone(),
        asset_selection: tick.asset_selection.clone(),
        partition_selection: tick.partition_selection.clone(),
        trigger: TriggerInfo::Cron {
            schedule_id: tick.schedule_id.clone(),
        },
        labels: HashMap::new(),
    })
}

fn resolve_from_sensor_evals(
    state: &FoldState,
    key: &RunKeyIndexRow,
) -> Option<ResolvedRunRequest> {
    let eval = state
        .sensor_evals
        .values()
        .filter(|eval| {
            eval.run_requests.iter().any(|req| {
                req.run_key == key.run_key && req.request_fingerprint == key.request_fingerprint
            })
        })
        .max_by(|a, b| {
            a.evaluated_at
                .cmp(&b.evaluated_at)
                .then_with(|| a.row_version.cmp(&b.row_version))
        })?;

    let request = eval.run_requests.iter().find(|req| {
        req.run_key == key.run_key && req.request_fingerprint == key.request_fingerprint
    })?;

    let cursor = eval
        .cursor_after
        .clone()
        .or_else(|| eval.cursor_before.clone())
        .unwrap_or_default();

    Some(ResolvedRunRequest {
        tenant_id: eval.tenant_id.clone(),
        workspace_id: eval.workspace_id.clone(),
        asset_selection: request.asset_selection.clone(),
        partition_selection: request.partition_selection.clone(),
        trigger: TriggerInfo::Sensor {
            sensor_id: eval.sensor_id.clone(),
            cursor,
        },
        labels: HashMap::new(),
    })
}

fn resolve_from_backfill_chunks(
    state: &FoldState,
    key: &RunKeyIndexRow,
) -> Option<ResolvedRunRequest> {
    let chunk = state
        .backfill_chunks
        .values()
        .filter(|chunk| chunk.run_keys().contains(&key.run_key))
        .max_by(|a, b| backfill_chunk_order(a, b))?;

    let backfill = state.backfills.get(&chunk.backfill_id)?;

    let mut labels = HashMap::new();
    labels.insert("arco.backfill_id".to_string(), chunk.backfill_id.clone());
    labels.insert("arco.backfill_chunk_id".to_string(), chunk.chunk_id.clone());

    let partition_selection = if chunk.is_partitioned_run_format() {
        let position = chunk
            .run_keys()
            .iter()
            .position(|run_key| run_key == &key.run_key)?;
        vec![chunk.partition_keys.get(position)?.clone()]
    } else {
        chunk.partition_keys.clone()
    };
    if chunk.is_partitioned_run_format()
        && super::backfill::compute_request_fingerprint(&partition_selection)
            != key.request_fingerprint
    {
        return None;
    }

    Some(ResolvedRunRequest {
        tenant_id: backfill.tenant_id.clone(),
        workspace_id: backfill.workspace_id.clone(),
        asset_selection: backfill.asset_selection.clone(),
        partition_selection: Some(partition_selection),
        trigger: TriggerInfo::Manual {
            user_id: "backfill".to_string(),
        },
        labels,
    })
}

fn backfill_chunk_order(a: &BackfillChunkRow, b: &BackfillChunkRow) -> std::cmp::Ordering {
    a.chunk_index
        .cmp(&b.chunk_index)
        .then_with(|| a.row_version.cmp(&b.row_version))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_core::storage::{ObjectMeta, StorageBackend, WriteResult};
    use arco_core::{ApiPaths, WritePrecondition, storage::MemoryBackend};
    use bytes::Bytes;
    use chrono::{TimeZone, Utc};
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::{ops::Range, time::Duration};

    use crate::orchestration::compactor::fold::{RunKeyIndexRow, ScheduleTickRow};
    use crate::orchestration::events::TickStatus;

    struct ManifestReadFailure {
        inner: MemoryBackend,
        fail: AtomicBool,
    }

    #[async_trait::async_trait]
    impl StorageBackend for ManifestReadFailure {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }
        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            if path.ends_with("manifests/m1.json") && self.fail.load(Ordering::SeqCst) {
                return Err(arco_core::Error::storage("injected manifest read failure"));
            }
            self.inner.get_range(path, range).await
        }
        async fn put(
            &self,
            path: &str,
            bytes: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.inner.put(path, bytes, precondition).await
        }
        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }
        async fn list(&self, path: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(path).await
        }
        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }
        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[tokio::test]
    async fn accepted_schedule_fails_closed_and_replays_frozen_graph() {
        let backend = Arc::new(ManifestReadFailure {
            inner: MemoryBackend::new(),
            fail: AtomicBool::new(false),
        });
        let storage = ScopedStorage::new(backend.clone(), "tenant-abc", "workspace-prod").unwrap();
        let mut state = FoldState::new();
        let run_key = "sched:daily:1";
        let run_id = "run_schedule";
        state.run_key_index.insert(
            run_key.into(),
            RunKeyIndexRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                run_key: run_key.into(),
                run_id: run_id.into(),
                request_fingerprint: "fp".into(),
                code_version: None,
                created_at: Utc::now(),
                row_version: "event".into(),
            },
        );
        state.schedule_ticks.insert(
            "tick".into(),
            ScheduleTickRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                tick_id: "tick".into(),
                schedule_id: "daily".into(),
                scheduled_for: Utc::now(),
                definition_version: "v1".into(),
                asset_selection: vec!["a.result".into()],
                partition_selection: None,
                status: TickStatus::Triggered,
                run_key: Some(run_key.into()),
                run_id: None,
                request_fingerprint: Some("fp".into()),
                row_version: "event".into(),
            },
        );
        let processor = RunRequestProcessor::new();
        assert!(
            processor
                .reconcile_accepted(&storage, &state)
                .await
                .is_err()
        );
        storage
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"m1","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let manifest = br#"{"manifestId":"m1","tenantId":"tenant-abc","workspaceId":"workspace-prod","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"source"},"id":"source"},{"key":{"namespace":"a","name":"other"},"id":"other"},{"key":{"namespace":"a","name":"joined"},"id":"joined","dependencies":[{"upstreamKey":{"namespace":"a","name":"source"}},{"upstreamKey":{"namespace":"a","name":"other"}}]},{"key":{"namespace":"a","name":"result"},"id":"result","publishesOutput":false,"dependencies":[{"upstreamKey":{"namespace":"a","name":"joined"}}]}]}"#;
        storage
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(manifest),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        backend.fail.store(true, Ordering::SeqCst);
        let error = processor
            .reconcile_accepted(&storage, &state)
            .await
            .expect_err("manifest read must fail closed");
        assert!(error.to_string().contains("injected manifest read failure"));
        assert!(
            storage
                .head_raw("accepted_plans/plan_run_schedule.json")
                .await
                .unwrap()
                .is_none()
        );
        backend.fail.store(false, Ordering::SeqCst);
        let first = processor
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        let OrchestrationEventData::PlanCreated { tasks, .. } = &first[1].data else {
            panic!("missing plan")
        };
        let graph = tasks
            .iter()
            .map(|task| (task.key.as_str(), task.depends_on.clone()))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            graph,
            std::collections::BTreeMap::from([
                ("a.source", vec![]),
                ("a.other", vec![]),
                (
                    "a.joined",
                    vec!["a.other".to_string(), "a.source".to_string()]
                ),
                ("a.result", vec!["a.joined".to_string()]),
            ])
        );
        assert!(
            !tasks
                .iter()
                .find(|task| task.key == "a.result")
                .unwrap()
                .requires_visible_output
        );
        storage
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"missing","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let replay = processor
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        assert_eq!(
            arco_core::canonical_json::to_canonical_bytes(&first).unwrap(),
            arco_core::canonical_json::to_canonical_bytes(&replay).unwrap()
        );
    }

    // G0-AUTO-DEPS, G0-AUTO-PLAN, and G0-BACKFILL-PARTITIONS.
    #[tokio::test]
    async fn accepted_backfill_freezes_one_dependency_graph_per_partition() {
        use crate::orchestration::controllers::{
            BackfillController, PartitionResolver, PlanBackfillChunkRequest,
        };
        use crate::orchestration::events::PartitionSelector;
        #[derive(Debug)]
        struct UnusedResolver;
        impl PartitionResolver for UnusedResolver {
            fn count_range(&self, _: &str, _: &str, _: &str) -> u32 {
                0
            }
            fn list_range_chunk(&self, _: &str, _: &str, _: &str, _: u32, _: u32) -> Vec<String> {
                vec![]
            }
        }
        let storage = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "tenant-abc",
            "workspace-prod",
        )
        .unwrap();
        storage
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"m1","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let manifest = br#"{"manifestId":"m1","tenantId":"tenant-abc","workspaceId":"workspace-prod","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"first"},"id":"1"},{"key":{"namespace":"a","name":"second"},"id":"2"},{"key":{"namespace":"a","name":"join"},"id":"3","dependencies":[{"upstreamKey":{"namespace":"a","name":"first"}},{"upstreamKey":{"namespace":"a","name":"second"}}]},{"key":{"namespace":"a","name":"total"},"id":"4","publishesOutput":false,"partitioning":{"dimensions":[{"name":"region","kind":"static","values":["a","b","c"]}]},"dependencies":[{"upstreamKey":{"namespace":"a","name":"join"}}]}]}"#;
        storage
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(manifest),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let partitions = vec![
            "region=s:YQ".to_string(),
            "region=s:Yg".to_string(),
            "region=s:Yw".to_string(),
        ];
        let assets = vec!["a.total".to_string()];
        let mut state = FoldState::new();
        state.fold_event(&OrchestrationEvent::new(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::BackfillCreated {
                backfill_id: "bf".into(),
                client_request_id: "request".into(),
                asset_selection: assets.clone(),
                code_version: None,
                partition_selector: PartitionSelector::Explicit {
                    partition_keys: partitions.clone(),
                },
                total_partitions: 3,
                chunk_size: 10,
                max_concurrent_runs: 3,
                parent_backfill_id: None,
            },
        ));
        let events = BackfillController::new(Arc::new(UnusedResolver)).plan_chunk(
            PlanBackfillChunkRequest {
                backfill_id: "bf",
                chunk_index: 0,
                partition_keys: &partitions,
                asset_selection: &assets,
                code_version: None,
                tenant_id: "tenant-abc",
                workspace_id: "workspace-prod",
            },
        );
        for event in &events {
            state.fold_event(event);
        }
        assert_eq!(state.backfill_chunks["bf:0"].run_keys().len(), 3);
        let processor = RunRequestProcessor::new();
        let plans = processor
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        assert_eq!(plans.len(), 6);
        let mut found = BTreeSet::new();
        for event in &plans {
            if let OrchestrationEventData::PlanCreated { tasks, .. } = &event.data {
                assert_eq!(tasks.len(), 4);
                let total = tasks.iter().find(|task| task.key == "a.total").unwrap();
                assert_eq!(total.depends_on, vec!["a.join"]);
                assert!(!total.requires_visible_output);
                let key = total.partition_key.clone().unwrap();
                assert!(
                    tasks
                        .iter()
                        .all(|task| task.partition_key.as_ref() == Some(&key))
                );
                found.insert(key);
            }
        }
        assert_eq!(found, partitions.iter().cloned().collect());
        let replay = processor
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        assert_eq!(
            arco_core::canonical_json::to_canonical_bytes(&plans).unwrap(),
            arco_core::canonical_json::to_canonical_bytes(&replay).unwrap()
        );
        let mut limited = state.clone();
        limited.backfills.get_mut("bf").unwrap().max_concurrent_runs = 1;
        let first = processor
            .reconcile_accepted(&storage, &limited)
            .await
            .unwrap();
        assert_eq!(first.len(), 2);
        for event in &first {
            limited.fold_event(event);
        }
        assert!(
            processor
                .reconcile_accepted(&storage, &limited)
                .await
                .unwrap()
                .is_empty()
        );
        let first_key = match &first[0].data {
            OrchestrationEventData::RunTriggered {
                run_key: Some(key), ..
            } => key.clone(),
            _ => panic!("expected a keyed run"),
        };
        limited.run_key_index.remove(&first_key);
        assert!(BackfillController::recover_missing_requests(&limited).is_err());
        assert!(
            processor
                .reconcile_accepted(&storage, &limited)
                .await
                .unwrap()
                .is_empty()
        );
        for event in &plans {
            state.fold_event(event);
        }
        assert!(
            processor
                .reconcile_accepted(&storage, &state)
                .await
                .unwrap()
                .is_empty()
        );
    }

    async fn schedule_storage() -> ScopedStorage {
        let storage = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "tenant-abc",
            "workspace-prod",
        )
        .unwrap();
        storage
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"m1","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        storage.put_raw(&ApiPaths::manifest_path("m1"), Bytes::from_static(br#"{"manifestId":"m1","tenantId":"tenant-abc","workspaceId":"workspace-prod","codeVersionId":"deployed-v2","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"analytics","name":"daily_summary"},"id":"a"}]}"#), WritePrecondition::None).await.unwrap();
        storage
    }

    #[tokio::test]
    async fn reconcile_emits_run_triggered_and_plan_created_for_schedule() {
        let mut state = FoldState::new();
        let run_key = "sched:sched_01:1736935200";
        let run_id = "run_sched_01";
        let fp = "fp_sched_01";

        state.run_key_index.insert(
            run_key.to_string(),
            RunKeyIndexRow {
                tenant_id: "tenant-abc".to_string(),
                workspace_id: "workspace-prod".to_string(),
                run_key: run_key.to_string(),
                run_id: run_id.to_string(),
                request_fingerprint: fp.to_string(),
                code_version: None,
                created_at: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
                row_version: "evt_runreq".to_string(),
            },
        );

        state.schedule_ticks.insert(
            "sched_01:1736935200".to_string(),
            ScheduleTickRow {
                tenant_id: "tenant-abc".to_string(),
                workspace_id: "workspace-prod".to_string(),
                tick_id: "sched_01:1736935200".to_string(),
                schedule_id: "sched_01".to_string(),
                scheduled_for: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
                definition_version: "def_v1".to_string(),
                asset_selection: vec!["analytics.daily_summary".to_string()],
                partition_selection: None,
                status: TickStatus::Triggered,
                run_key: Some(run_key.to_string()),
                run_id: None,
                request_fingerprint: Some(fp.to_string()),
                row_version: "evt_tick".to_string(),
            },
        );

        let processor = RunRequestProcessor::new();
        let events = processor
            .reconcile_accepted(&schedule_storage().await, &state)
            .await
            .unwrap();

        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0].data,
            OrchestrationEventData::RunTriggered { .. }
        ));
        let OrchestrationEventData::PlanCreated { tasks, .. } = &events[1].data else {
            panic!("expected PlanCreated event");
        };
        assert!(tasks[0].requires_visible_output);
    }

    #[tokio::test]
    async fn reconcile_binds_deployed_code_version_at_acceptance() {
        let mut state = FoldState::new();
        let run_key = "sched:sched_01:1736935200";
        let run_id = "run_sched_01";
        let fp = "fp_sched_01";

        state.run_key_index.insert(
            run_key.to_string(),
            RunKeyIndexRow {
                tenant_id: "tenant-abc".to_string(),
                workspace_id: "workspace-prod".to_string(),
                run_key: run_key.to_string(),
                run_id: run_id.to_string(),
                request_fingerprint: fp.to_string(),
                code_version: Some("manifest-v1".to_string()),
                created_at: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
                row_version: "evt_runreq".to_string(),
            },
        );

        state.schedule_ticks.insert(
            "sched_01:1736935200".to_string(),
            ScheduleTickRow {
                tenant_id: "tenant-abc".to_string(),
                workspace_id: "workspace-prod".to_string(),
                tick_id: "sched_01:1736935200".to_string(),
                schedule_id: "sched_01".to_string(),
                scheduled_for: Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap(),
                definition_version: "def_v1".to_string(),
                asset_selection: vec!["analytics.daily_summary".to_string()],
                partition_selection: None,
                status: TickStatus::Triggered,
                run_key: Some(run_key.to_string()),
                run_id: None,
                request_fingerprint: Some(fp.to_string()),
                row_version: "evt_tick".to_string(),
            },
        );

        let processor = RunRequestProcessor::new();
        let events = processor
            .reconcile_accepted(&schedule_storage().await, &state)
            .await
            .unwrap();

        let OrchestrationEventData::RunTriggered { code_version, .. } = &events[0].data else {
            panic!("expected RunTriggered event");
        };
        assert_eq!(code_version.as_deref(), Some("deployed-v2"));
    }
}
