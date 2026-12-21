//! Runtime processor for bridging `RunRequested` intents into executable runs.
//!
//! This processor reads folded projection state and emits:
//! - `RunTriggered` when the deterministic `run_id` has not been materialized
//! - `PlanCreated` when the run has no task graph yet
//!
//! The processor is idempotent:
//! - `RunTriggered` idempotency is keyed by `run_key`
//! - `PlanCreated` idempotency is keyed by `run_id`

use std::collections::{BTreeMap, HashMap, HashSet};

use arco_core::ScopedStorage;
use chrono::{DateTime, TimeDelta, Utc};

use crate::error::{Error, Result};
use crate::orchestration::accepted_plan::ACCEPTED_PLAN_SHA256_LABEL;
use crate::orchestration::compactor::fold::{BackfillChunkRow, BackfillRow, RunKeyIndexRow};
use crate::orchestration::compactor::{FoldState, MicroCompactor};
use crate::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, PartitionSelector, TriggerInfo,
};
use crate::orchestration::interim_manifest_planning::{
    AutomationPlanRequest, BackfillPartitionPin, DependencyRelease, ManifestSnapshot, freeze_plan,
    freeze_rejection, load_backfill_manifest, load_deployed_manifest, load_frozen_plan,
    plan_automation, publication_events,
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

#[derive(Debug)]
enum PlanningError {
    Global(Error),
    Rejected {
        reason: &'static str,
        message: String,
    },
    Integrity {
        reason: &'static str,
        message: String,
    },
}

impl From<Error> for PlanningError {
    fn from(error: Error) -> Self {
        Self::Global(error)
    }
}

/// Runtime processor that materializes durable runs from `RunRequested` state.
#[derive(Debug, Clone)]
pub struct RunRequestProcessor {
    partition_time_string_cutoff: Option<DateTime<Utc>>,
    orphan_request_grace: TimeDelta,
    /// Remote compactor that owns the workspace's compaction, used to
    /// establish the fold-capability barrier before binding a frozen plan.
    orch_compactor_url: Option<String>,
}

impl Default for RunRequestProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl RunRequestProcessor {
    /// Default time to wait for an unresolved request's companion ledger event.
    pub const DEFAULT_ORPHAN_REQUEST_GRACE: TimeDelta = TimeDelta::seconds(30);

    /// Creates a processor with default acceptance settings.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            partition_time_string_cutoff: None,
            orphan_request_grace: Self::DEFAULT_ORPHAN_REQUEST_GRACE,
            orch_compactor_url: None,
        }
    }

    /// Establishes the fold-capability barrier through this remote compactor
    /// instead of compacting in process, matching how the caller compacts.
    #[must_use]
    pub fn with_orch_compactor_url(mut self, url: Option<String>) -> Self {
        self.orch_compactor_url = url;
        self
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

    /// Overrides the grace period for unresolved requests. Zero disables the grace period.
    #[must_use]
    pub const fn with_orphan_request_grace(mut self, grace: TimeDelta) -> Self {
        self.orphan_request_grace = grace;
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
        let release = DependencyRelease::preflight(
            storage,
            &MicroCompactor::new(storage.clone()),
            self.orch_compactor_url.as_deref(),
        )
        .await?;
        self.reconcile_checked(storage, state, &tokio::sync::OnceCell::new(), None, release)
            .await
    }

    /// Shares the deployed snapshot with chunk planning. When an activation supplies an
    /// admission map, absent parents wait. A present pin still needs comparison before
    /// planning the first new key. Standalone callers load those pins here.
    /// Legacy rejection and recovery of already-started runs do not consume a slot.
    ///
    /// # Errors
    /// Returns manifest, storage, and frozen-proof failures.
    #[allow(clippy::too_many_lines)]
    pub async fn reconcile_checked(
        &self,
        storage: &ScopedStorage,
        state: &FoldState,
        deployed: &tokio::sync::OnceCell<ManifestSnapshot>,
        admissible: Option<&HashMap<&str, Option<BackfillPartitionPin>>>,
        release: DependencyRelease<'_>,
    ) -> Result<Vec<OrchestrationEvent>> {
        let mut keys: Vec<&RunKeyIndexRow> = state.run_key_index.values().collect();
        keys.sort_by(|a, b| compare_run_keys(&a.run_key, &b.run_key));
        let mut events = Vec::new();
        let mut active_backfill_runs = active_backfill_run_counts(state);
        let mut pending = Vec::new();
        let mut needs_manifest = false;
        for key in keys {
            let run_exists = state.runs.contains_key(&key.run_id);
            if run_exists && run_has_tasks(state, &key.run_id) {
                continue;
            }
            if state
                .idempotency_keys
                .contains_key(&format!("run_request_rejected:{}", key.run_key))
            {
                continue;
            }
            let chunk = backfill_chunk_for_key(state, key);
            let backfill = chunk.and_then(|chunk| state.backfills.get(&chunk.backfill_id));
            if backfill.is_some_and(|row| !row.state.admits_child(run_exists)) {
                continue;
            }
            if let Some(chunk) =
                chunk.filter(|chunk| !run_exists && !chunk.is_partitioned_run_format())
            {
                if state.runs.values().any(|run| {
                    chunk.run_id.as_deref() == Some(run.run_id.as_str())
                        || run.run_key.as_deref() == Some(key.run_key.as_str())
                }) {
                    continue;
                }
                pending.push((
                    key,
                    backfill,
                    None,
                    Err(PlanningError::Rejected {
                        reason: "legacy_shape_unsupported",
                        message:
                            "legacy backfill chunk runs cannot be started; recreate the backfill"
                                .into(),
                    }),
                ));
                continue;
            }
            if !run_exists
                && backfill.is_some_and(|row| {
                    admissible.is_some_and(|rows| !rows.contains_key(row.backfill_id.as_str()))
                })
            {
                continue;
            }
            let frozen =
                match load_frozen_plan(storage, &key.run_id, &deterministic_plan_id(&key.run_id))
                    .await
                {
                    Ok(plan) => Ok(plan),
                    Err(error @ (Error::Serialization { .. } | Error::Configuration { .. })) => {
                        Err(PlanningError::Integrity {
                            reason: "FrozenPlanCorrupt",
                            message: error.to_string(),
                        })
                    }
                    Err(error) => return Err(error),
                };
            let resolved = if matches!(&frozen, Ok(None)) && !run_exists {
                resolve_request_payload(state, key, chunk, backfill)
            } else {
                None
            };
            needs_manifest |= resolved.is_some();
            pending.push((key, backfill, resolved, frozen));
        }
        let snapshot = if needs_manifest {
            Some(
                deployed
                    .get_or_try_init(|| load_deployed_manifest(storage))
                    .await?,
            )
        } else {
            None
        };
        let now = Utc::now();
        let mut failed_backfills = if let Some(snapshot) = snapshot {
            let parents = pending
                .iter()
                .filter_map(|(_, _, request, _)| {
                    let row = request.as_ref()?.backfill?;
                    Some((row.backfill_id.as_str(), row))
                })
                .collect();
            reject_incompatible_pins(storage, snapshot, parents, admissible, &mut events).await?
        } else {
            HashSet::new()
        };
        for (key, backfill, resolved, frozen) in pending {
            if backfill.is_some_and(|row| failed_backfills.contains(row.backfill_id.as_str()))
                && !state.runs.contains_key(&key.run_id)
            {
                continue;
            }
            let resolved_backfill = resolved.as_ref().and_then(|request| request.backfill);
            let mut admitted = active_backfill_runs.clone();
            let mut slot = None;
            let result: std::result::Result<Option<Vec<OrchestrationEvent>>, PlanningError> =
                async {
                    let run_exists = state.runs.contains_key(&key.run_id);
                    let plan_id = deterministic_plan_id(&key.run_id);
                    let frozen = frozen?;
                    let (plan, sha256) = if let Some((plan, sha256)) = frozen {
                        if !run_exists {
                            let Some(OrchestrationEvent {
                                data: OrchestrationEventData::RunTriggered { labels, .. },
                                ..
                            }) = plan.events.first()
                            else {
                                return Err(PlanningError::Integrity {
                                    reason: "FrozenPlanCorrupt",
                                    message: "frozen automation plan lacks a run event".into(),
                                });
                            };
                            if let Some(backfill_id) = labels.get("arco.backfill_id") {
                                let backfill =
                                    state.backfills.get(backfill_id).ok_or_else(|| {
                                        PlanningError::Integrity {
                                            reason: "FrozenPlanCorrupt",
                                            message: "backfill plan has no backfill".into(),
                                        }
                                    })?;
                                if !backfill.state.admits_child(false) {
                                    return Ok(None);
                                }
                                let active = admitted.entry(backfill_id.clone()).or_default();
                                if *active >= backfill.max_concurrent_runs {
                                    return Ok(None);
                                }
                                slot = Some(backfill_id.clone());
                            }
                        }
                        (plan, sha256)
                    } else {
                        if run_exists {
                            return Err(PlanningError::Integrity {
                                reason: "FrozenPlanMissing",
                                message: "existing automation run has no frozen plan".into(),
                            });
                        }
                        if resolved.is_none()
                            && self.orphan_request_grace > TimeDelta::zero()
                            && FoldState::server_reference_time(&key.row_version).is_some_and(
                                |created| {
                                    now.signed_duration_since(created) < self.orphan_request_grace
                                },
                            )
                        {
                            return Ok(None);
                        }
                        let resolved = resolved.ok_or_else(|| PlanningError::Rejected {
                            reason: "OrphanedRunRequested",
                            message: format!("unresolved run request: {}", key.run_key),
                        })?;
                        if let Some(backfill) = resolved.backfill {
                            let active = admitted.entry(backfill.backfill_id.clone()).or_default();
                            if *active >= backfill.max_concurrent_runs {
                                return Ok(None);
                            }
                            slot = Some(backfill.backfill_id.clone());
                        }
                        let snapshot = snapshot.as_ref().ok_or_else(|| {
                            PlanningError::Global(Error::configuration("missing loaded manifest"))
                        })?;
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
                                evaluation_time: key.created_at,
                            },
                        )
                        .map_err(|error| match error {
                            Error::AutomationRejected { reason, message } => {
                                PlanningError::Rejected { reason, message }
                            }
                            Error::AutomationIntegrity { reason, message } => {
                                PlanningError::Integrity { reason, message }
                            }
                            Error::PartitionKey(error) => PlanningError::Rejected {
                                reason: error.reason,
                                message: error.message,
                            },
                            other => PlanningError::Global(other),
                        })?;
                        freeze_plan(storage, &key.run_id, &plan_id, plan, release).await?
                    };
                    if let Some(run) = state.runs.get(&key.run_id)
                        && run.labels.get(ACCEPTED_PLAN_SHA256_LABEL) != Some(&sha256)
                    {
                        return Err(PlanningError::Integrity {
                            reason: "FrozenPlanMismatch",
                            message: "existing automation run has a mismatched frozen plan".into(),
                        });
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
                        return Err(PlanningError::Integrity {
                            reason: "FrozenPlanCorrupt",
                            message: "frozen automation plan lacks a run key".into(),
                        });
                    };
                    if frozen_key != &key.run_key {
                        return Err(PlanningError::Integrity {
                            reason: "FrozenPlanMismatch",
                            message: "frozen automation run key mismatch".into(),
                        });
                    }
                    if let Some(backfill_id) = slot {
                        *admitted.entry(backfill_id).or_default() += 1;
                    }
                    Ok(Some(publication_events(&plan, &sha256)))
                }
                .await;
            match result {
                Ok(Some(planned)) => {
                    active_backfill_runs = admitted;
                    events.extend(planned);
                }
                Ok(None) => {}
                Err(error) => {
                    let deterministic = matches!(&error, PlanningError::Rejected { .. });
                    let (reason, message) = match error {
                        PlanningError::Rejected { reason, message }
                        | PlanningError::Integrity { reason, message } => (reason, message),
                        PlanningError::Global(error) => return Err(error),
                    };
                    let data = if let Some(backfill) = resolved_backfill.filter(|backfill| {
                        deterministic
                            && matches!(
                                backfill.partition_selector,
                                PartitionSelector::Range { .. } | PartitionSelector::Filter { .. }
                            )
                            && backfill_wide_rejection(reason)
                    }) {
                        failed_backfills.insert(backfill.backfill_id.as_str());
                        OrchestrationEventData::BackfillPlanningFailed {
                            backfill_id: backfill.backfill_id.clone(),
                            reason: format!("manifest_rejected/{reason}: {message}"),
                        }
                    } else {
                        OrchestrationEventData::RunRequestRejected {
                            run_key: key.run_key.clone(),
                            reason: reason.to_string(),
                            message,
                            manifest_sha256: snapshot
                                .as_ref()
                                .map(|snapshot| snapshot.manifest.sha256.clone()),
                            planner_version: 1,
                        }
                    };
                    let event = OrchestrationEvent::new(&key.tenant_id, &key.workspace_id, data);
                    events.push(freeze_rejection(storage, &event).await?);
                }
            }
        }
        Ok(events)
    }
}

/// Rechecks already frozen proposals against the cut used for conditional publication.
/// A trigger and its plan move together. Losing a slot leaves the freeze available for retry.
#[must_use]
pub fn admit_prepared_backfill_runs(
    state: &FoldState,
    prepared: &[OrchestrationEvent],
) -> Vec<OrchestrationEvent> {
    let mut active = active_backfill_run_counts(state);
    let mut selected = HashSet::new();
    for event in prepared {
        let OrchestrationEventData::RunTriggered {
            run_id,
            run_key: Some(key),
            labels,
            ..
        } = &event.data
        else {
            continue;
        };
        let Some(parent) = labels
            .get("arco.backfill_id")
            .and_then(|id| state.backfills.get(id))
        else {
            continue;
        };
        if !parent.state.admits_child(false)
            || state.runs.contains_key(run_id)
            || state
                .idempotency_keys
                .contains_key(&format!("run_request_rejected:{key}"))
            || state
                .run_key_index
                .get(key)
                .is_none_or(|index| index.run_id != *run_id)
        {
            continue;
        }
        let count = active.entry(parent.backfill_id.clone()).or_default();
        if *count < parent.max_concurrent_runs && selected.insert(run_id.as_str()) {
            *count += 1;
        }
    }
    prepared
        .iter()
        .filter(|event| event.data.run_id().is_some_and(|id| selected.contains(id)))
        .cloned()
        .collect()
}

fn active_backfill_run_counts(state: &FoldState) -> HashMap<String, u32> {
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
    active_backfill_runs
}

async fn reject_incompatible_pins<'a>(
    storage: &ScopedStorage,
    deployed: &ManifestSnapshot,
    parents: BTreeMap<&'a str, &'a BackfillRow>,
    admissible: Option<&HashMap<&str, Option<BackfillPartitionPin>>>,
    events: &mut Vec<OrchestrationEvent>,
) -> Result<HashSet<&'a str>> {
    let mut failed = HashSet::new();
    for (id, row) in parents {
        if matches!(row.partition_selector, PartitionSelector::Explicit { .. }) {
            continue;
        }
        let loaded;
        let pin = if let Some(rows) = admissible {
            let Some(Some(pin)) = rows.get(id) else {
                continue;
            };
            pin
        } else {
            let manifest = load_backfill_manifest(storage, id)
                .await?
                .ok_or_else(|| Error::configuration("backfill manifest reference is missing"))?;
            loaded = manifest.backfill_partition_pin(row)?;
            &loaded
        };
        if let Err(error) = pin.check(deployed) {
            failed.insert(id);
            events.push(error.freeze_backfill_rejection(storage, row).await?);
        }
    }
    Ok(failed)
}

#[derive(Debug, Clone)]
struct ResolvedRunRequest<'a> {
    tenant_id: String,
    workspace_id: String,
    asset_selection: Vec<String>,
    partition_selection: Option<Vec<String>>,
    trigger: TriggerInfo,
    labels: HashMap<String, String>,
    backfill: Option<&'a BackfillRow>,
}

fn backfill_chunk_for_key<'a>(
    state: &'a FoldState,
    key: &RunKeyIndexRow,
) -> Option<&'a BackfillChunkRow> {
    state
        .backfill_chunks
        .values()
        .filter(|chunk| chunk.run_keys().contains(&key.run_key))
        .max_by(|a, b| backfill_chunk_order(a, b))
}

fn backfill_wide_rejection(reason: &str) -> bool {
    matches!(
        reason,
        "AssetNotInManifest"
            | "InvalidAssetKey"
            | "InvalidSelection"
            | "DimensionMismatch"
            | "PartitionedAssetChanged"
            | "PartitionValueTypeMismatch"
            | "RootsPartitioningDiffer"
            | "GranularityMismatch"
            | "UnsupportedKind"
    )
}

fn run_has_tasks(state: &FoldState, run_id: &str) -> bool {
    state.tasks.keys().any(|(r, _)| r == run_id)
}

fn deterministic_plan_id(run_id: &str) -> String {
    format!("plan_{run_id}")
}

fn resolve_request_payload<'a>(
    state: &'a FoldState,
    key: &RunKeyIndexRow,
    chunk: Option<&BackfillChunkRow>,
    backfill: Option<&'a BackfillRow>,
) -> Option<ResolvedRunRequest<'a>> {
    resolve_from_schedule_ticks(state, key)
        .or_else(|| resolve_from_sensor_evals(state, key))
        .or_else(|| resolve_from_backfill_chunk(chunk?, backfill?, key))
}

fn resolve_from_schedule_ticks(
    state: &FoldState,
    key: &RunKeyIndexRow,
) -> Option<ResolvedRunRequest<'static>> {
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
        backfill: None,
    })
}

fn resolve_from_sensor_evals(
    state: &FoldState,
    key: &RunKeyIndexRow,
) -> Option<ResolvedRunRequest<'static>> {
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
        backfill: None,
    })
}

fn resolve_from_backfill_chunk<'a>(
    chunk: &BackfillChunkRow,
    backfill: &'a BackfillRow,
    key: &RunKeyIndexRow,
) -> Option<ResolvedRunRequest<'a>> {
    if !chunk.is_partitioned_run_format() {
        return None;
    }
    let position = chunk
        .run_keys()
        .iter()
        .position(|run_key| run_key == &key.run_key)?;
    let partition_selection = vec![chunk.partition_keys.get(position)?.clone()];
    if super::backfill::compute_request_fingerprint(&partition_selection) != key.request_fingerprint
    {
        return None;
    }

    let labels = HashMap::from([
        ("arco.backfill_id".to_string(), chunk.backfill_id.clone()),
        ("arco.backfill_chunk_id".to_string(), chunk.chunk_id.clone()),
    ]);

    Some(ResolvedRunRequest {
        tenant_id: backfill.tenant_id.clone(),
        workspace_id: backfill.workspace_id.clone(),
        asset_selection: backfill.asset_selection.clone(),
        partition_selection: Some(partition_selection),
        trigger: TriggerInfo::Manual {
            user_id: "backfill".to_string(),
        },
        labels,
        backfill: Some(backfill),
    })
}

fn compare_run_keys(a: &str, b: &str) -> std::cmp::Ordering {
    let parts = |key: &str| {
        let (prefix, part) = key
            .rsplit_once(":part:")
            .map_or((key, None), |(prefix, index)| {
                (prefix, index.parse::<u64>().ok())
            });
        let (base, chunk) = prefix
            .rsplit_once(":chunk:")
            .map_or((prefix, None), |(base, tail)| {
                let index = tail
                    .split(':')
                    .next()
                    .and_then(|index| index.parse::<u64>().ok());
                (base, index)
            });
        (base.to_string(), chunk, part)
    };
    parts(a).cmp(&parts(b)).then_with(|| a.cmp(b))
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
    use crate::orchestration::events::{BackfillState, TickStatus};

    struct ManifestReadFailure {
        inner: MemoryBackend,
        fail: AtomicBool,
        delete_on_get: AtomicBool,
        reported_size: Option<u64>,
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
            if self.delete_on_get.swap(false, Ordering::SeqCst) {
                self.inner.delete(path).await?;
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
            let mut meta = self.inner.head(path).await?;
            if let (Some(meta), Some(size)) = (&mut meta, self.reported_size) {
                meta.size = size;
            }
            Ok(meta)
        }
        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[tokio::test]
    async fn metadata_size_races_are_retryable_in_both_directions() {
        for reported_size in [3, 5] {
            let backend = Arc::new(ManifestReadFailure {
                inner: MemoryBackend::new(),
                fail: AtomicBool::new(false),
                delete_on_get: AtomicBool::new(false),
                reported_size: Some(reported_size),
            });
            let storage = ScopedStorage::new(backend, "tenant", "workspace").unwrap();
            storage
                .put_raw(
                    "metadata",
                    Bytes::from_static(b"1234"),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
            let result =
                crate::orchestration::accepted_plan::read_metadata(&storage, "metadata").await;
            assert!(matches!(result, Err(Error::Storage { .. })));
        }
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        assert!(matches!(
            crate::orchestration::accepted_plan::read_metadata(&storage, "metadata").await,
            Err(Error::Configuration { .. })
        ));
        let backend = Arc::new(ManifestReadFailure {
            inner: MemoryBackend::new(),
            fail: AtomicBool::new(false),
            delete_on_get: AtomicBool::new(true),
            reported_size: None,
        });
        let storage = ScopedStorage::new(backend, "tenant", "workspace").unwrap();
        storage
            .put_raw(
                "metadata",
                Bytes::from_static(b"1234"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(matches!(
            crate::orchestration::accepted_plan::read_metadata(&storage, "metadata").await,
            Err(Error::Storage { .. })
        ));
    }

    #[tokio::test]
    async fn accepted_schedule_fails_closed_and_replays_frozen_graph() {
        let backend = Arc::new(ManifestReadFailure {
            inner: MemoryBackend::new(),
            reported_size: None,
            fail: AtomicBool::new(false),
            delete_on_get: AtomicBool::new(false),
        });
        let storage = ScopedStorage::new(backend.clone(), "tenant-abc", "workspace-prod").unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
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
                asset_selection: vec![
                    "a.source".into(),
                    "a.other".into(),
                    "a.joined".into(),
                    "a.result".into(),
                ],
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
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            graph,
            BTreeMap::from([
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
        storage
            .delete(&ApiPaths::manifest_path("m1"))
            .await
            .unwrap();
        let missing = processor
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        assert!(missing.iter().any(|event| matches!(
            &event.data,
            OrchestrationEventData::RunRequestRejected { reason, .. }
                if reason == "FrozenPlanCorrupt"
        )));
    }

    /// D-9: a scheduled run's frozen plan carries the same server-authored
    /// verified-output binding as a manual run, and its downstream waits for
    /// owner-verified upstream output.
    #[tokio::test]
    async fn accepted_schedule_binds_verified_output_release_and_downstream_waits() {
        use crate::orchestration::compactor::TaskState;
        use crate::orchestration::events::{
            OutputVisibilityState, OutputVisibilityUpdate, TaskOutcome,
        };
        use crate::orchestration::fold_capabilities::{
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, manifest_supports,
        };

        let storage = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "tenant-abc",
            "workspace-prod",
        )
        .unwrap();
        MicroCompactor::provision_workspace(&storage).await.unwrap();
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
        let manifest = br#"{"manifestId":"m1","tenantId":"tenant-abc","workspaceId":"workspace-prod","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"source"},"id":"source"},{"key":{"namespace":"a","name":"joined"},"id":"joined","dependencies":[{"upstreamKey":{"namespace":"a","name":"source"}}]}]}"#;
        storage
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(manifest),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let mut state = FoldState::new();
        let (run_key, run_id) = ("sched:daily:1", "run_schedule");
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
                asset_selection: vec!["a.source".into(), "a.joined".into()],
                partition_selection: None,
                status: TickStatus::Triggered,
                run_key: Some(run_key.into()),
                run_id: None,
                request_fingerprint: Some("fp".into()),
                row_version: "event".into(),
            },
        );

        let accepted = RunRequestProcessor::new()
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        // The automation writer established the shared barrier before
        // freezing the bound plan, exactly as a manual trigger does.
        let barrier = MicroCompactor::new(storage.clone())
            .visible_manifest()
            .await
            .unwrap()
            .expect("barrier manifest");
        assert!(manifest_supports(
            &barrier,
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
        ));
        assert!(
            accepted[0]
                .fold_capabilities
                .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
        );
        let (frozen, _) = load_frozen_plan(&storage, run_id, "plan_run_schedule")
            .await
            .unwrap()
            .expect("frozen plan");
        assert!(frozen.binds_verified_output_release());

        let event = |data| OrchestrationEvent::new("tenant-abc", "workspace-prod", data);
        let mut fold = FoldState::new();
        for accepted_event in &accepted {
            fold.fold_event(accepted_event);
        }
        let task =
            |fold: &FoldState, key: &str| fold.tasks[&(run_id.to_string(), key.to_string())].state;
        assert_eq!(task(&fold, "a.joined"), TaskState::Blocked);
        fold.fold_event(&event(OrchestrationEventData::DispatchRequested {
            run_id: run_id.into(),
            task_key: "a.source".into(),
            attempt: 1,
            attempt_id: "source-1".into(),
            worker_queue: "default-queue".into(),
            dispatch_id: "dispatch:source:1".into(),
        }));
        fold.fold_event(&event(OrchestrationEventData::TaskStarted {
            run_id: run_id.into(),
            task_key: "a.source".into(),
            attempt: 1,
            attempt_id: "source-1".into(),
            worker_id: "worker".into(),
        }));
        fold.fold_event(&event(OrchestrationEventData::TaskCompletionRecorded {
            run_id: run_id.into(),
            task_key: "a.source".into(),
            attempt: 1,
            attempt_id: "source-1".into(),
            worker_id: "worker".into(),
            outcome: TaskOutcome::Succeeded,
            materialization_id: None,
            error_message: None,
            output: None,
            error: None,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some("a.source".into()),
            partition_key: None,
            code_version: None,
            output_visibility: Some(OutputVisibilityUpdate {
                visibility_state: OutputVisibilityState::Pending,
                published_at: None,
                publish_error: None,
                publication: None,
            }),
        }));
        assert_eq!(task(&fold, "a.source"), TaskState::Succeeded);
        assert_eq!(
            task(&fold, "a.joined"),
            TaskState::Blocked,
            "the scheduled run's downstream waits for verified upstream output"
        );
        fold.fold_event(&event(
            OrchestrationEventData::TaskOutputVisibilityChanged {
                run_id: run_id.into(),
                task_key: "a.source".into(),
                attempt: 1,
                attempt_id: "source-1".into(),
                visibility_state: OutputVisibilityState::Visible,
                published_at: None,
                publish_error: None,
                publication: None,
            },
        ));
        assert_eq!(task(&fold, "a.joined"), TaskState::Ready);
    }

    // G0-AUTO-DEPS, G0-AUTO-PLAN, and G0-BACKFILL-PARTITIONS.
    #[tokio::test]
    async fn accepted_backfill_freezes_one_dependency_graph_per_partition() {
        use crate::orchestration::controllers::{
            BackfillController, PartitionResolver, PlanBackfillChunkRequest,
        };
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
        MicroCompactor::provision_workspace(&storage).await.unwrap();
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
        // An invalid first partition must not consume the only admission slot.
        let isolated = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "tenant-abc",
            "workspace-prod",
        )
        .unwrap();
        MicroCompactor::provision_workspace(&isolated)
            .await
            .unwrap();
        isolated
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"m1","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        isolated
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(manifest),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let mut invalid_first = state.clone();
        invalid_first
            .backfills
            .get_mut("bf")
            .unwrap()
            .max_concurrent_runs = 1;
        invalid_first
            .backfill_chunks
            .get_mut("bf:0")
            .unwrap()
            .partition_keys[0] = "region=s:eg".into();
        let first_key = invalid_first.backfill_chunks["bf:0"].run_keys()[0].clone();
        invalid_first
            .run_key_index
            .get_mut(&first_key)
            .unwrap()
            .request_fingerprint =
            super::super::backfill::compute_request_fingerprint(&["region=s:eg".into()]);
        let admitted = RunRequestProcessor::new()
            .reconcile_accepted(&isolated, &invalid_first)
            .await
            .unwrap();
        assert_eq!(
            admitted
                .iter()
                .filter(|event| matches!(
                    event.data,
                    OrchestrationEventData::RunRequestRejected { .. }
                ))
                .count(),
            1
        );
        assert_eq!(
            admitted
                .iter()
                .filter(|event| matches!(event.data, OrchestrationEventData::RunTriggered { .. }))
                .count(),
            1
        );
        // A deployment removing the selected asset rejects every partition and the
        // ordinary backfill lifecycle can then finish and retry the failed chunk.
        let redeployed = ScopedStorage::new(
            Arc::new(MemoryBackend::new()),
            "tenant-abc",
            "workspace-prod",
        )
        .unwrap();
        MicroCompactor::provision_workspace(&redeployed)
            .await
            .unwrap();
        redeployed
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"m2","deployedAt":"2025-01-02T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        redeployed.put_raw(
            &ApiPaths::manifest_path("m2"),
            Bytes::from_static(br#"{"manifestId":"m2","tenantId":"tenant-abc","workspaceId":"workspace-prod","codeVersionId":"v2","manifestVersion":"1.0","fingerprint":"fp2","git":{},"schedules":[],"deployedAt":"2025-01-02T00:00:00Z","deployedBy":"test","metadata":null,"assets":[]}"#),
            WritePrecondition::None,
        ).await.unwrap();
        let mut removed = state.clone();
        let rejected = RunRequestProcessor::new()
            .reconcile_accepted(&redeployed, &removed)
            .await
            .unwrap();
        assert_eq!(rejected.len(), 3);
        for event in &rejected {
            assert!(
                matches!(&event.data, OrchestrationEventData::RunRequestRejected { reason, .. } if !reason.is_empty())
            );
            removed.fold_event(event);
        }
        assert_eq!(
            removed.backfill_chunks["bf:0"].state,
            crate::orchestration::events::ChunkState::Failed
        );
        let controller = BackfillController::new(Arc::new(UnusedResolver));
        let completion = controller.reconcile(
            crate::orchestration::controllers::LedgerFreshness::Current,
            &removed.backfills,
            &removed.backfill_chunks,
            &removed.runs,
        );
        assert_eq!(completion.len(), 1);
        removed.fold_event(&completion[0]);
        assert_eq!(removed.backfills["bf"].state, BackfillState::Failed);
        assert!(
            controller
                .retry_failed(
                    "retry",
                    &removed.backfills["bf"],
                    &[removed.backfill_chunks["bf:0"].clone()],
                    "retry-request",
                    "tenant-abc",
                    "workspace-prod"
                )
                .is_ok()
        );

        let processor = RunRequestProcessor::new();
        let plans = processor
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        assert_eq!(plans.len(), 6);
        let mut found = BTreeSet::new();
        for event in &plans {
            if let OrchestrationEventData::PlanCreated { tasks, .. } = &event.data {
                assert_eq!(tasks.len(), 1);
                let total = tasks.iter().find(|task| task.key == "a.total").unwrap();
                assert!(total.depends_on.is_empty());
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
        MicroCompactor::provision_workspace(&storage).await.unwrap();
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

    #[test]
    fn partition_run_keys_are_admitted_in_numeric_order() {
        let mut keys = [
            "backfill:a:chunk:0:v2:part:10",
            "backfill:a:chunk:0:v2:part:2",
            "backfill:a:chunk:0:v2:part:1",
            "backfill:a:chunk:10:v2:part:0",
            "backfill:a:chunk:2:v2:part:0",
        ];
        keys.sort_by(|a, b| compare_run_keys(a, b));
        assert_eq!(
            keys,
            [
                "backfill:a:chunk:0:v2:part:1",
                "backfill:a:chunk:0:v2:part:2",
                "backfill:a:chunk:0:v2:part:10",
                "backfill:a:chunk:2:v2:part:0",
                "backfill:a:chunk:10:v2:part:0"
            ]
        );
    }

    #[tokio::test]
    async fn orphan_request_waits_for_companion_event_before_rejection() {
        use crate::orchestration::events::SourceRef;
        use crate::orchestration::flow_service::append_events_and_compact;
        use crate::orchestration::{LedgerWriter, compactor::MicroCompactor};

        let storage = schedule_storage().await;
        let ledger = LedgerWriter::new(storage.clone());
        let compactor = MicroCompactor::new(storage.clone());
        let key = "sched:orphan:1";
        let tick = OrchestrationEvent::new(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::ScheduleTicked {
                tick_id: "tick".into(),
                schedule_id: "schedule".into(),
                scheduled_for: Utc::now(),
                definition_version: "v1".into(),
                asset_selection: vec!["analytics.daily_summary".into()],
                partition_selection: None,
                status: TickStatus::Triggered,
                run_key: Some(key.into()),
                request_fingerprint: Some("fp".into()),
            },
        );
        let request = OrchestrationEvent::new_with_timestamp(
            "tenant-abc",
            "workspace-prod",
            OrchestrationEventData::RunRequested {
                run_key: key.into(),
                request_fingerprint: "fp".into(),
                asset_selection: vec!["analytics.daily_summary".into()],
                partition_selection: None,
                trigger_source_ref: SourceRef::Schedule {
                    schedule_id: "schedule".into(),
                    tick_id: "tick".into(),
                },
                labels: HashMap::new(),
                code_version: None,
            },
            Utc::now() - chrono::Duration::hours(1),
        );
        // The request write is visible, but the earlier-ID companion write has
        // not completed. Replay the original batch after that write completes.
        append_events_and_compact(&ledger, None, vec![request.clone()])
            .await
            .unwrap();
        let (_, partial) = compactor.load_state().await.unwrap();
        assert!(partial.run_key_index.contains_key(key));
        assert!(partial.schedule_ticks.is_empty());
        let processor = RunRequestProcessor::new();
        assert!(
            processor
                .reconcile_accepted(&storage, &partial)
                .await
                .unwrap()
                .is_empty(),
            "a stale producer timestamp must not expire a freshly folded request"
        );

        append_events_and_compact(&ledger, None, vec![tick, request.clone()])
            .await
            .unwrap();
        let (_, complete) = compactor.load_state().await.unwrap();
        let accepted = processor
            .reconcile_accepted(&storage, &complete)
            .await
            .unwrap();
        assert!(matches!(
            &accepted[0].data,
            OrchestrationEventData::RunTriggered { run_key: Some(run_key), .. } if run_key == key
        ));

        let orphan_storage = schedule_storage().await;
        append_events_and_compact(
            &LedgerWriter::new(orphan_storage.clone()),
            None,
            vec![request],
        )
        .await
        .unwrap();
        let (_, orphan) = MicroCompactor::new(orphan_storage.clone())
            .load_state()
            .await
            .unwrap();
        let rejected = processor
            .with_orphan_request_grace(TimeDelta::zero())
            .reconcile_accepted(&orphan_storage, &orphan)
            .await
            .unwrap();
        assert!(matches!(
            &rejected[0].data,
            OrchestrationEventData::RunRequestRejected { reason, .. } if reason == "OrphanedRunRequested"
        ));
    }

    #[tokio::test]
    async fn invalid_request_is_rejected_without_blocking_valid_request() {
        let mut state = FoldState::new();
        for (suffix, asset) in [
            ("bad", "analytics.missing"),
            ("good", "analytics.daily_summary"),
        ] {
            let key = format!("sched:{suffix}:1");
            state.run_key_index.insert(
                key.clone(),
                RunKeyIndexRow {
                    tenant_id: "tenant-abc".into(),
                    workspace_id: "workspace-prod".into(),
                    run_key: key.clone(),
                    run_id: format!("run_{suffix}"),
                    request_fingerprint: "fp".into(),
                    code_version: None,
                    created_at: Utc::now(),
                    row_version: "event".into(),
                },
            );
            state.schedule_ticks.insert(
                suffix.into(),
                ScheduleTickRow {
                    tenant_id: "tenant-abc".into(),
                    workspace_id: "workspace-prod".into(),
                    tick_id: suffix.into(),
                    schedule_id: suffix.into(),
                    scheduled_for: Utc::now(),
                    definition_version: "v1".into(),
                    asset_selection: vec![asset.into()],
                    partition_selection: None,
                    status: TickStatus::Triggered,
                    run_key: Some(key),
                    run_id: None,
                    request_fingerprint: Some("fp".into()),
                    row_version: "event".into(),
                },
            );
        }
        let storage = schedule_storage().await;
        let first = RunRequestProcessor::new();
        let second = RunRequestProcessor::new();
        let (events, concurrent) = tokio::join!(
            first.reconcile_accepted(&storage, &state),
            second.reconcile_accepted(&storage, &state)
        );
        let events = events.unwrap();
        let concurrent = concurrent.unwrap();
        let rejection = events
            .iter()
            .find(|event| event.event_type == "RunRequestRejected")
            .unwrap();
        let replay = concurrent
            .iter()
            .find(|event| event.event_type == "RunRequestRejected")
            .unwrap();
        assert_eq!(rejection.event_id, replay.event_id);
        assert_eq!(
            serde_json::to_vec(rejection).unwrap(),
            serde_json::to_vec(replay).unwrap()
        );
        let ledger = crate::orchestration::LedgerWriter::new(storage.clone());
        let (written, repeated) = tokio::join!(
            ledger.append(rejection.clone()),
            ledger.append(replay.clone())
        );
        written.unwrap();
        repeated.unwrap();
        let mut folded = state.clone();
        folded.fold_event(rejection);
        folded.fold_event(replay);
        let after_replay = first.reconcile_accepted(&storage, &folded).await.unwrap();
        assert!(!after_replay.iter().any(|event| matches!(
            event.data,
            OrchestrationEventData::RunRequestRejected { .. }
        )));
        assert!(
            events
                .iter()
                .any(|event| event.event_type == "RunRequestRejected")
        );
        assert!(events.iter().any(|event| matches!(&event.data, OrchestrationEventData::RunTriggered { run_id, .. } if run_id == "run_good")));
    }

    #[tokio::test]
    async fn corrupt_frozen_plan_rejects_only_its_request() {
        let mut state = FoldState::new();
        for suffix in ["corrupt", "good"] {
            let key = format!("schedule:{suffix}");
            state.run_key_index.insert(
                key.clone(),
                RunKeyIndexRow {
                    tenant_id: "tenant-abc".into(),
                    workspace_id: "workspace-prod".into(),
                    run_key: key.clone(),
                    run_id: format!("run_{suffix}"),
                    request_fingerprint: "fp".into(),
                    code_version: None,
                    created_at: Utc::now(),
                    row_version: "event".into(),
                },
            );
            state.schedule_ticks.insert(
                suffix.into(),
                ScheduleTickRow {
                    tenant_id: "tenant-abc".into(),
                    workspace_id: "workspace-prod".into(),
                    tick_id: suffix.into(),
                    schedule_id: suffix.into(),
                    scheduled_for: Utc::now(),
                    definition_version: "v1".into(),
                    asset_selection: vec!["analytics.daily_summary".into()],
                    partition_selection: None,
                    status: TickStatus::Triggered,
                    run_key: Some(key),
                    run_id: None,
                    request_fingerprint: Some("fp".into()),
                    row_version: "event".into(),
                },
            );
        }
        let storage = schedule_storage().await;
        let path =
            crate::orchestration::accepted_plan::plan_path(&deterministic_plan_id("run_corrupt"))
                .unwrap();
        storage
            .put_raw(
                &path,
                Bytes::from_static(b"bad plan"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let events = RunRequestProcessor::new()
            .reconcile_accepted(&storage, &state)
            .await
            .unwrap();
        assert!(events.iter().any(|event| matches!(&event.data, OrchestrationEventData::RunRequestRejected { reason, .. } if reason == "FrozenPlanCorrupt")));
        assert!(events.iter().any(|event| matches!(&event.data, OrchestrationEventData::RunTriggered { run_id, .. } if run_id == "run_good")));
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
