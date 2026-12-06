//! Backfill controller for partition runs with pause/resume/cancel.
//!
//! This controller manages the backfill lifecycle:
//! - **Preview**: Calculate partition count and chunks before creating
//! - **Create**: Emit `BackfillCreated` with compact `PartitionSelector`
//! - **Reconcile**: Plan chunks respecting concurrency limits
//! - **State transitions**: Pause, resume, cancel
//! - **Retry-failed**: Create new backfill from failed partitions
//!
//! ## Event Flow
//!
//! ```text
//! User Request → BackfillController.create()
//!                       ↓
//!                 BackfillCreated (with PartitionSelector, not partition list)
//!                       ↓
//!                 Compactor → backfills projection
//!                       ↓
//!                 BackfillController.reconcile()
//!                       ↓
//!                 BackfillChunkPlanned + RunRequested (recoverable batch)
//!                       ↓
//!                 Compactor → backfill_chunks, runs
//! ```
//!
//! ## Design Principles
//!
//! 1. **Compact payloads**: `BackfillCreated` uses `PartitionSelector`, not full partition list (P0-6)
//! 2. **Run-per-partition**: Each chunk tracks one run for every selected partition
//! 3. **Concurrency control**: `max_concurrent_runs` limits active partition runs
//! 4. **Recovery**: Missing `RunRequested` events are reconstructed from a planned chunk

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use chrono::{Duration, Utc};
use metrics::{counter, histogram};
use tracing::warn;

use crate::metrics::{TimingGuard, labels as metrics_labels, names as metrics_names};
use crate::orchestration::compactor::FoldState;
use crate::orchestration::compactor::fold::{BackfillChunkRow, BackfillRow, RunRow};
use crate::orchestration::compactor::manifest::Watermarks;
use crate::orchestration::events::{
    BackfillState, ChunkState, OrchestrationEvent, OrchestrationEventData, PartitionSelector,
    SourceRef,
};

/// Resolves partitions for an asset across multiple partitioning schemes.
pub trait PartitionResolver: Send + Sync + std::fmt::Debug {
    /// Count partitions in a range.
    fn count_range(&self, asset_key: &str, start: &str, end: &str) -> u32;

    /// List partitions in a range with pagination.
    fn list_range_chunk(
        &self,
        asset_key: &str,
        start: &str,
        end: &str,
        offset: u32,
        limit: u32,
    ) -> Vec<String>;
}

/// Preview of a backfill before creation.
#[derive(Debug, Clone)]
pub struct BackfillPreview {
    /// Total number of partitions to materialize.
    pub total_partitions: u32,
    /// Total number of chunks (`total_partitions.div_ceil(chunk_size)`).
    pub total_chunks: u32,
    /// First chunk partition keys (for preview).
    pub first_chunk_partitions: Vec<String>,
    /// Estimated number of runs (equals `total_partitions`).
    pub estimated_runs: u32,
}

/// Request to create a new backfill.
#[derive(Debug, Clone)]
pub struct CreateBackfillRequest<'a> {
    /// Backfill identifier (ULID).
    pub backfill_id: &'a str,
    /// Tenant identifier.
    pub tenant_id: &'a str,
    /// Workspace identifier.
    pub workspace_id: &'a str,
    /// Assets to backfill.
    pub asset_selection: &'a [String],
    /// Start of partition range (inclusive).
    pub partition_start: &'a str,
    /// End of partition range (inclusive).
    pub partition_end: &'a str,
    /// Number of partitions per chunk (0 = use default).
    pub chunk_size: u32,
    /// Maximum concurrent partition runs (0 = use default).
    pub max_concurrent_runs: u32,
    /// Client request ID for idempotency.
    pub client_request_id: &'a str,
}

/// Request to plan a single backfill chunk.
#[derive(Debug, Clone, Copy)]
pub struct PlanBackfillChunkRequest<'a> {
    /// Backfill identifier.
    pub backfill_id: &'a str,
    /// Zero-based chunk index.
    pub chunk_index: u32,
    /// Partition keys included in the chunk.
    pub partition_keys: &'a [String],
    /// Assets to materialize for each partition run.
    pub asset_selection: &'a [String],
    /// Code version captured when the parent backfill was created.
    pub code_version: Option<&'a str>,
    /// Tenant identifier.
    pub tenant_id: &'a str,
    /// Workspace identifier.
    pub workspace_id: &'a str,
}

/// Error type for backfill operations.
#[derive(Debug, Clone, thiserror::Error)]
pub enum BackfillError {
    /// Version conflict during optimistic concurrency checks.
    #[error("Version conflict: expected {expected}, found {actual}")]
    VersionConflict {
        /// Expected version.
        expected: u32,
        /// Actual version observed.
        actual: u32,
    },
    /// Invalid state transition for a backfill.
    #[error("Invalid state transition from {from:?} to {to:?}")]
    InvalidTransition {
        /// Previous state.
        from: BackfillState,
        /// Target state.
        to: BackfillState,
    },
    /// Backfill record could not be found.
    #[error("Backfill not found: {0}")]
    NotFound(String),
    /// Invalid backfill request or configuration.
    #[error("Invalid backfill request: {0}")]
    InvalidRequest(String),
}

/// Controller for backfill lifecycle management.
#[derive(Debug)]
pub struct BackfillController {
    /// Default chunk size if not specified.
    default_chunk_size: u32,
    /// Default max concurrent runs if not specified.
    default_max_concurrent: u32,
    /// Maximum acceptable compaction lag for reconcile actions.
    max_compaction_lag: Duration,
    /// Partition resolver for counting and listing partitions.
    partition_resolver: Arc<dyn PartitionResolver>,
}

impl BackfillController {
    /// Creates a new backfill controller with the given partition resolver.
    #[must_use]
    pub fn new(partition_resolver: Arc<dyn PartitionResolver>) -> Self {
        Self {
            default_chunk_size: 10,
            default_max_concurrent: 2,
            max_compaction_lag: Duration::seconds(30),
            partition_resolver,
        }
    }

    /// Creates a new backfill controller with custom defaults.
    #[must_use]
    pub fn with_defaults(
        partition_resolver: Arc<dyn PartitionResolver>,
        default_chunk_size: u32,
        default_max_concurrent: u32,
        max_compaction_lag: Duration,
    ) -> Self {
        Self {
            default_chunk_size,
            default_max_concurrent,
            max_compaction_lag,
            partition_resolver,
        }
    }

    /// Preview a backfill before creating it.
    ///
    /// Returns partition count and chunk breakdown without creating any events.
    ///
    /// # Errors
    /// Returns error if `asset_key` is empty, range is invalid, or partitions resolve to zero.
    pub fn preview(
        &self,
        asset_key: &str,
        partition_start: &str,
        partition_end: &str,
        chunk_size: u32,
    ) -> Result<BackfillPreview, BackfillError> {
        self.validate_asset_key(asset_key)?;
        self.validate_range(partition_start, partition_end)?;

        let total_partitions =
            self.partition_resolver
                .count_range(asset_key, partition_start, partition_end);
        if total_partitions == 0 {
            return Err(BackfillError::InvalidRequest(
                "partition range resolves to zero partitions".to_string(),
            ));
        }

        let chunk_size = self.resolve_chunk_size(chunk_size)?;
        let total_chunks = total_partitions.div_ceil(chunk_size);
        let first_chunk = self.partition_resolver.list_range_chunk(
            asset_key,
            partition_start,
            partition_end,
            0,
            chunk_size,
        );
        if first_chunk.is_empty() {
            return Err(BackfillError::InvalidRequest(
                "partition range returned no partitions for preview".to_string(),
            ));
        }

        Ok(BackfillPreview {
            total_partitions,
            total_chunks,
            first_chunk_partitions: first_chunk,
            estimated_runs: total_partitions,
        })
    }

    /// Create a backfill from a partition range.
    ///
    /// Returns a `BackfillCreated` event with a compact `PartitionSelector`.
    /// Per P0-6, the event stores the range, not the full partition list.
    ///
    /// # Errors
    /// Returns error if validation fails (empty assets, invalid range, zero partitions).
    pub fn create(
        &self,
        request: &CreateBackfillRequest<'_>,
    ) -> Result<OrchestrationEvent, BackfillError> {
        let asset_key = self.ensure_single_asset(request.asset_selection)?;
        self.validate_range(request.partition_start, request.partition_end)?;
        self.validate_request_id(request.client_request_id, "client_request_id")?;
        self.validate_request_id(request.backfill_id, "backfill_id")?;

        let total_partitions = self.partition_resolver.count_range(
            asset_key,
            request.partition_start,
            request.partition_end,
        );
        if total_partitions == 0 {
            return Err(BackfillError::InvalidRequest(
                "partition range resolves to zero partitions".to_string(),
            ));
        }
        let sample = self.partition_resolver.list_range_chunk(
            asset_key,
            request.partition_start,
            request.partition_end,
            0,
            1,
        );
        if sample.is_empty() {
            return Err(BackfillError::InvalidRequest(
                "partition range returned no partitions".to_string(),
            ));
        }

        let chunk_size = self.resolve_chunk_size(request.chunk_size)?;
        let max_concurrent_runs = self.resolve_max_concurrent(request.max_concurrent_runs)?;

        Ok(OrchestrationEvent::new(
            request.tenant_id,
            request.workspace_id,
            OrchestrationEventData::BackfillCreated {
                backfill_id: request.backfill_id.to_string(),
                client_request_id: request.client_request_id.to_string(),
                asset_selection: request.asset_selection.to_vec(),
                code_version: None,
                partition_selector: PartitionSelector::Range {
                    start: request.partition_start.to_string(),
                    end: request.partition_end.to_string(),
                },
                total_partitions,
                chunk_size,
                max_concurrent_runs,
                parent_backfill_id: None,
            },
        ))
    }

    /// Reconcile backfills and plan next chunks.
    ///
    /// Returns events for chunks that should be planned, respecting concurrency limits.
    /// Each `BackfillChunkPlanned` is emitted with its `RunRequested` events.
    ///
    /// Checks watermark freshness before planning - if compaction is lagging, returns
    /// empty to avoid making decisions on stale state.
    #[must_use]
    #[allow(clippy::cognitive_complexity)]
    #[allow(clippy::too_many_lines)]
    pub fn reconcile(
        &self,
        watermarks: &Watermarks,
        backfills: &HashMap<String, BackfillRow>,
        chunks: &HashMap<String, BackfillChunkRow>,
        runs: &HashMap<String, RunRow>,
    ) -> Vec<OrchestrationEvent> {
        let _guard = TimingGuard::new(|duration| {
            histogram!(
                metrics_names::ORCH_CONTROLLER_RECONCILE_SECONDS,
                metrics_labels::CONTROLLER => "backfill".to_string(),
            )
            .record(duration.as_secs_f64());
        });

        // Check watermark freshness - critical guard!
        if !watermarks.is_fresh(self.max_compaction_lag) {
            return Vec::new();
        }

        let mut events = Vec::new();
        let mut run_requests = 0_u64;

        for (backfill_id, backfill) in backfills {
            if backfill.state != BackfillState::Running {
                continue;
            }

            if backfill.chunk_size == 0 || backfill.max_concurrent_runs == 0 {
                warn!(
                    backfill_id = %backfill_id,
                    chunk_size = backfill.chunk_size,
                    max_concurrent_runs = backfill.max_concurrent_runs,
                    "skipping backfill planning due to invalid configuration"
                );
                continue;
            }

            // Count active chunks
            let active_chunks = self.count_active_chunks(backfill_id, chunks, runs);

            // Plan more chunks if below concurrency limit
            let chunks_to_plan = backfill.max_concurrent_runs.saturating_sub(active_chunks);
            let total_chunks = self.total_chunks(backfill);

            if total_chunks > 0
                && backfill.planned_chunks >= total_chunks
                && backfill
                    .completed_chunks
                    .saturating_add(backfill.failed_chunks)
                    >= total_chunks
            {
                events.push(OrchestrationEvent::new(
                    &backfill.tenant_id,
                    &backfill.workspace_id,
                    OrchestrationEventData::BackfillStateChanged {
                        backfill_id: backfill_id.clone(),
                        from_state: BackfillState::Running,
                        to_state: if backfill.failed_chunks > 0 {
                            BackfillState::Failed
                        } else {
                            BackfillState::Succeeded
                        },
                        state_version: backfill.state_version.saturating_add(1),
                        changed_by: None,
                    },
                ));
                continue;
            }

            if total_chunks == 0 || chunks_to_plan == 0 {
                continue;
            }

            let mut planned = 0_u32;
            let mut next_chunk_index = backfill.planned_chunks;

            while planned < chunks_to_plan && next_chunk_index < total_chunks {
                let chunk_id = format!("{backfill_id}:{next_chunk_index}");
                if chunks.contains_key(&chunk_id) {
                    next_chunk_index += 1;
                    continue;
                }

                let partition_keys = match self.get_chunk_partitions(backfill, next_chunk_index) {
                    Ok(keys) => keys,
                    Err(err) => {
                        warn!(
                            backfill_id = %backfill_id,
                            chunk_index = next_chunk_index,
                            "skipping backfill planning due to invalid selector: {err}"
                        );
                        break;
                    }
                };

                if partition_keys.is_empty() {
                    warn!(
                        backfill_id = %backfill_id,
                        chunk_index = next_chunk_index,
                        "skipping backfill planning due to empty partition selection"
                    );
                    break;
                }

                let chunk_events = self.plan_chunk(PlanBackfillChunkRequest {
                    backfill_id,
                    chunk_index: next_chunk_index,
                    partition_keys: &partition_keys,
                    asset_selection: &backfill.asset_selection,
                    code_version: backfill.code_version.as_deref(),
                    tenant_id: &backfill.tenant_id,
                    workspace_id: &backfill.workspace_id,
                });

                if !chunk_events.is_empty() {
                    run_requests = run_requests.saturating_add(
                        chunk_events
                            .iter()
                            .filter(|e| {
                                matches!(&e.data, OrchestrationEventData::RunRequested { .. })
                            })
                            .count() as u64,
                    );
                    events.extend(chunk_events);
                    planned += 1;
                }

                next_chunk_index += 1;
            }
        }

        let actions = u64::try_from(events.len()).unwrap_or(0);
        counter!(
            metrics_names::ORCH_CONTROLLER_ACTIONS_TOTAL,
            metrics_labels::CONTROLLER => "backfill".to_string(),
        )
        .increment(actions);

        if run_requests > 0 {
            counter!(
                metrics_names::RUN_REQUESTS_TOTAL,
                metrics_labels::SOURCE => "backfill".to_string(),
            )
            .increment(run_requests);
        }

        events
    }

    /// Recovers partition requests missing after a partial chunk publication.
    ///
    /// # Errors
    /// Rejects a chunk whose recorded request fingerprint conflicts with its partition.
    pub fn recover_missing_requests(
        state: &FoldState,
    ) -> Result<Vec<OrchestrationEvent>, BackfillError> {
        Self::recover_missing_requests_inner(state, None)
    }

    /// Recovers missing requests for a single backfill.
    ///
    /// # Errors
    /// Rejects a conflicting request fingerprint or missing run index.
    pub fn recover_missing_requests_for_backfill(
        state: &FoldState,
        backfill_id: &str,
    ) -> Result<Vec<OrchestrationEvent>, BackfillError> {
        Self::recover_missing_requests_inner(state, Some(backfill_id))
    }

    fn recover_missing_requests_inner(
        state: &FoldState,
        backfill_id: Option<&str>,
    ) -> Result<Vec<OrchestrationEvent>, BackfillError> {
        let mut chunks: Vec<_> = state
            .backfill_chunks
            .values()
            .filter(|chunk| {
                backfill_id.is_none_or(|id| id == chunk.backfill_id)
                    && chunk.is_partitioned_run_format()
                    && matches!(chunk.state, ChunkState::Planned | ChunkState::Running)
            })
            .collect();
        chunks.sort_by(|a, b| a.chunk_id.cmp(&b.chunk_id));
        let mut events = Vec::new();
        for chunk in chunks {
            let Some(backfill) = state.backfills.get(&chunk.backfill_id) else {
                continue;
            };
            if backfill.state != BackfillState::Running {
                continue;
            }
            for (key, partition) in chunk.run_keys().into_iter().zip(&chunk.partition_keys) {
                let partitions = vec![partition.clone()];
                let fingerprint = compute_request_fingerprint(&partitions);
                if let Some(existing) = state.run_key_index.get(&key) {
                    if existing.request_fingerprint != fingerprint {
                        return Err(BackfillError::InvalidRequest(format!(
                            "backfill partition run key {key} has a conflicting request"
                        )));
                    }
                    continue;
                }
                if state
                    .runs
                    .values()
                    .any(|run| run.run_key.as_deref() == Some(key.as_str()))
                {
                    return Err(BackfillError::InvalidRequest(format!(
                        "backfill partition run {key} exists without its run key index"
                    )));
                }
                events.push(OrchestrationEvent::new(
                    &chunk.tenant_id,
                    &chunk.workspace_id,
                    OrchestrationEventData::RunRequested {
                        run_key: key,
                        request_fingerprint: fingerprint,
                        asset_selection: backfill.asset_selection.clone(),
                        partition_selection: Some(partitions),
                        trigger_source_ref: SourceRef::Backfill {
                            backfill_id: chunk.backfill_id.clone(),
                            chunk_id: chunk.chunk_id.clone(),
                        },
                        labels: HashMap::new(),
                        code_version: backfill.code_version.clone(),
                    },
                ));
            }
        }
        Ok(events)
    }

    /// Plan a single chunk.
    ///
    /// Returns `BackfillChunkPlanned` and `RunRequested` events for batch emission.
    #[must_use]
    pub fn plan_chunk(&self, request: PlanBackfillChunkRequest<'_>) -> Vec<OrchestrationEvent> {
        let PlanBackfillChunkRequest {
            backfill_id,
            chunk_index,
            partition_keys,
            asset_selection,
            code_version,
            tenant_id,
            workspace_id,
        } = request;

        if partition_keys.is_empty() {
            return Vec::new();
        }

        let chunk_id = format!("{backfill_id}:{chunk_index}");
        let run_key = format!("backfill:{backfill_id}:chunk:{chunk_index}:v2");
        let fingerprint = compute_request_fingerprint(partition_keys);
        let emitted_at = Utc::now();

        // Missing requests are reconstructed if the batch is only partially published.
        let mut events = vec![OrchestrationEvent::new_with_timestamp(
            tenant_id,
            workspace_id,
            OrchestrationEventData::BackfillChunkPlanned {
                backfill_id: backfill_id.to_string(),
                chunk_id: chunk_id.clone(),
                chunk_index,
                partition_keys: partition_keys.to_vec(),
                run_key: run_key.clone(),
                request_fingerprint: fingerprint,
            },
            emitted_at,
        )];
        for (index, partition_key) in partition_keys.iter().enumerate() {
            let partition_keys = vec![partition_key.clone()];
            events.push(OrchestrationEvent::new_with_timestamp(
                tenant_id,
                workspace_id,
                OrchestrationEventData::RunRequested {
                    run_key: format!("{run_key}:part:{index}"),
                    request_fingerprint: compute_request_fingerprint(&partition_keys),
                    asset_selection: asset_selection.to_vec(),
                    partition_selection: Some(partition_keys),
                    trigger_source_ref: SourceRef::Backfill {
                        backfill_id: backfill_id.to_string(),
                        chunk_id: chunk_id.clone(),
                    },
                    labels: HashMap::new(),
                    code_version: code_version.map(ToString::to_string),
                },
                emitted_at,
            ));
        }
        events
    }

    /// Pause a running backfill.
    ///
    /// # Errors
    /// Returns error if state transition is invalid.
    pub fn pause(
        &self,
        backfill_id: &str,
        current: &BackfillRow,
        tenant_id: &str,
        workspace_id: &str,
    ) -> Result<OrchestrationEvent, BackfillError> {
        self.transition(
            backfill_id,
            current,
            BackfillState::Paused,
            tenant_id,
            workspace_id,
            None,
        )
    }

    /// Resume a paused backfill.
    ///
    /// # Errors
    /// Returns error if state transition is invalid.
    pub fn resume(
        &self,
        backfill_id: &str,
        current: &BackfillRow,
        tenant_id: &str,
        workspace_id: &str,
    ) -> Result<OrchestrationEvent, BackfillError> {
        self.transition(
            backfill_id,
            current,
            BackfillState::Running,
            tenant_id,
            workspace_id,
            None,
        )
    }

    /// Cancel a backfill.
    ///
    /// # Errors
    /// Returns error if state transition is invalid.
    pub fn cancel(
        &self,
        backfill_id: &str,
        current: &BackfillRow,
        tenant_id: &str,
        workspace_id: &str,
    ) -> Result<OrchestrationEvent, BackfillError> {
        self.transition(
            backfill_id,
            current,
            BackfillState::Cancelled,
            tenant_id,
            workspace_id,
            None,
        )
    }

    /// Pause with version check for idempotent operations.
    ///
    /// # Errors
    /// Returns error if version mismatch or invalid state transition.
    pub fn pause_with_version(
        &self,
        backfill_id: &str,
        expected_version: u32,
        current: &BackfillRow,
    ) -> Result<OrchestrationEvent, BackfillError> {
        self.transition_with_version(
            backfill_id,
            expected_version,
            current,
            BackfillState::Paused,
        )
    }

    /// Resume with version check for idempotent operations.
    ///
    /// # Errors
    /// Returns error if version mismatch or invalid state transition.
    pub fn resume_with_version(
        &self,
        backfill_id: &str,
        expected_version: u32,
        current: &BackfillRow,
    ) -> Result<OrchestrationEvent, BackfillError> {
        self.transition_with_version(
            backfill_id,
            expected_version,
            current,
            BackfillState::Running,
        )
    }

    /// Cancel with version check for idempotent operations.
    ///
    /// # Errors
    /// Returns error if version mismatch or invalid state transition.
    pub fn cancel_with_version(
        &self,
        backfill_id: &str,
        expected_version: u32,
        current: &BackfillRow,
    ) -> Result<OrchestrationEvent, BackfillError> {
        self.transition_with_version(
            backfill_id,
            expected_version,
            current,
            BackfillState::Cancelled,
        )
    }

    /// Create a retry backfill from failed chunks.
    ///
    /// Creates a new backfill with `parent_backfill_id` set, containing only
    /// the failed partitions from the parent.
    ///
    /// # Errors
    /// Returns error if parent is not FAILED, chunks don't belong to parent, or validation fails.
    pub fn retry_failed(
        &self,
        new_backfill_id: &str,
        parent: &BackfillRow,
        failed_chunks: &[BackfillChunkRow],
        retry_request_id: &str,
        tenant_id: &str,
        workspace_id: &str,
    ) -> Result<OrchestrationEvent, BackfillError> {
        self.validate_request_id(new_backfill_id, "backfill_id")?;
        self.validate_request_id(retry_request_id, "retry_request_id")?;

        if parent.tenant_id != tenant_id || parent.workspace_id != workspace_id {
            return Err(BackfillError::InvalidRequest(
                "parent backfill tenant/workspace mismatch".to_string(),
            ));
        }
        if parent.state != BackfillState::Failed {
            return Err(BackfillError::InvalidRequest(
                "retry_failed requires parent backfill in FAILED state".to_string(),
            ));
        }
        if failed_chunks.is_empty() {
            return Err(BackfillError::InvalidRequest(
                "retry_failed requires at least one failed chunk".to_string(),
            ));
        }

        let mut partitions = BTreeSet::new();
        for chunk in failed_chunks {
            if chunk.backfill_id != parent.backfill_id {
                return Err(BackfillError::InvalidRequest(
                    "failed chunk does not belong to parent backfill".to_string(),
                ));
            }
            if chunk.state != ChunkState::Failed {
                return Err(BackfillError::InvalidRequest(
                    "retry_failed requires failed chunks only".to_string(),
                ));
            }
            for key in &chunk.partition_keys {
                if key.is_empty() {
                    return Err(BackfillError::InvalidRequest(
                        "partition key cannot be empty".to_string(),
                    ));
                }
                partitions.insert(key.clone());
            }
        }

        if partitions.is_empty() {
            return Err(BackfillError::InvalidRequest(
                "retry_failed resolved zero partitions".to_string(),
            ));
        }

        let partition_keys: Vec<String> = partitions.into_iter().collect();
        #[allow(clippy::cast_possible_truncation)]
        let total_partitions = partition_keys.len() as u32;

        Ok(OrchestrationEvent::new_with_idempotency_key(
            tenant_id,
            workspace_id,
            OrchestrationEventData::BackfillCreated {
                backfill_id: new_backfill_id.to_string(),
                client_request_id: retry_request_id.to_string(),
                asset_selection: parent.asset_selection.clone(),
                code_version: parent.code_version.clone(),
                partition_selector: PartitionSelector::Explicit { partition_keys },
                total_partitions,
                chunk_size: parent.chunk_size,
                max_concurrent_runs: parent.max_concurrent_runs,
                parent_backfill_id: Some(parent.backfill_id.clone()),
            },
            // Idempotency based on parent + retry_request_id
            format!("backfill_retry:{}:{}", parent.backfill_id, retry_request_id),
        ))
    }

    #[allow(clippy::unused_self)]
    fn transition(
        &self,
        backfill_id: &str,
        current: &BackfillRow,
        to_state: BackfillState,
        tenant_id: &str,
        workspace_id: &str,
        changed_by: Option<String>,
    ) -> Result<OrchestrationEvent, BackfillError> {
        if !BackfillState::is_valid_transition(current.state, to_state) {
            return Err(BackfillError::InvalidTransition {
                from: current.state,
                to: to_state,
            });
        }

        let new_version = current.state_version + 1;

        Ok(OrchestrationEvent::new(
            tenant_id,
            workspace_id,
            OrchestrationEventData::BackfillStateChanged {
                backfill_id: backfill_id.to_string(),
                from_state: current.state,
                to_state,
                state_version: new_version,
                changed_by,
            },
        ))
    }

    fn transition_with_version(
        &self,
        backfill_id: &str,
        expected_version: u32,
        current: &BackfillRow,
        to_state: BackfillState,
    ) -> Result<OrchestrationEvent, BackfillError> {
        if current.state_version != expected_version {
            return Err(BackfillError::VersionConflict {
                expected: expected_version,
                actual: current.state_version,
            });
        }

        self.transition(
            backfill_id,
            current,
            to_state,
            &current.tenant_id,
            &current.workspace_id,
            None,
        )
    }

    #[allow(clippy::unused_self)]
    fn count_active_chunks(
        &self,
        backfill_id: &str,
        chunks: &HashMap<String, BackfillChunkRow>,
        runs: &HashMap<String, RunRow>,
    ) -> u32 {
        #[allow(clippy::cast_possible_truncation)]
        let count = chunks
            .values()
            .filter(|c| c.backfill_id == backfill_id)
            .filter(|c| {
                matches!(c.state, ChunkState::Planned | ChunkState::Running)
                    || c.run_id
                        .as_ref()
                        .is_some_and(|id| runs.get(id).is_some_and(|r| !r.state.is_terminal()))
            })
            .count() as u32;
        count
    }

    fn ensure_single_asset<'a>(
        &self,
        asset_selection: &'a [String],
    ) -> Result<&'a str, BackfillError> {
        if asset_selection.is_empty() {
            return Err(BackfillError::InvalidRequest(
                "asset_selection cannot be empty".to_string(),
            ));
        }
        if asset_selection.len() != 1 {
            return Err(BackfillError::InvalidRequest(
                "multi-asset backfills are not supported yet".to_string(),
            ));
        }
        // Safe: we just checked len() == 1 above
        #[allow(clippy::expect_used)]
        let asset_key = asset_selection.first().expect("checked non-empty").as_str();
        self.validate_asset_key(asset_key)?;
        Ok(asset_key)
    }

    #[allow(clippy::unused_self)]
    fn validate_asset_key(&self, asset_key: &str) -> Result<(), BackfillError> {
        if asset_key.trim().is_empty() {
            return Err(BackfillError::InvalidRequest(
                "asset_key cannot be empty".to_string(),
            ));
        }
        Ok(())
    }

    #[allow(clippy::unused_self)]
    fn validate_range(
        &self,
        partition_start: &str,
        partition_end: &str,
    ) -> Result<(), BackfillError> {
        if partition_start.trim().is_empty() || partition_end.trim().is_empty() {
            return Err(BackfillError::InvalidRequest(
                "partition_start and partition_end are required".to_string(),
            ));
        }
        Ok(())
    }

    #[allow(clippy::unused_self)]
    fn validate_request_id(&self, value: &str, field: &str) -> Result<(), BackfillError> {
        if value.trim().is_empty() {
            return Err(BackfillError::InvalidRequest(format!(
                "{field} cannot be empty"
            )));
        }
        Ok(())
    }

    fn resolve_chunk_size(&self, chunk_size: u32) -> Result<u32, BackfillError> {
        let resolved = if chunk_size == 0 {
            self.default_chunk_size
        } else {
            chunk_size
        };

        if resolved == 0 {
            return Err(BackfillError::InvalidRequest(
                "chunk_size must be greater than zero".to_string(),
            ));
        }
        Ok(resolved)
    }

    fn resolve_max_concurrent(&self, max_concurrent_runs: u32) -> Result<u32, BackfillError> {
        let resolved = if max_concurrent_runs == 0 {
            self.default_max_concurrent
        } else {
            max_concurrent_runs
        };

        if resolved == 0 {
            return Err(BackfillError::InvalidRequest(
                "max_concurrent_runs must be greater than zero".to_string(),
            ));
        }
        Ok(resolved)
    }

    #[allow(clippy::unused_self)]
    fn total_chunks(&self, backfill: &BackfillRow) -> u32 {
        if backfill.chunk_size == 0 {
            return 0;
        }

        let Ok(asset_key) = self.ensure_single_asset(&backfill.asset_selection) else {
            return 0;
        };

        #[allow(clippy::cast_possible_truncation)]
        let total_partitions = match &backfill.partition_selector {
            PartitionSelector::Explicit { partition_keys } => partition_keys.len() as u32,
            PartitionSelector::Range { start, end } => {
                self.partition_resolver.count_range(asset_key, start, end)
            }
            PartitionSelector::Filter { filters } => {
                if let Some((start, end)) = Self::filter_start_end(filters) {
                    self.partition_resolver.count_range(asset_key, start, end)
                } else {
                    backfill.total_partitions
                }
            }
        };

        total_partitions.div_ceil(backfill.chunk_size)
    }

    /// Returns the bounds of a supported filter selector.
    #[must_use]
    pub fn filter_start_end(filters: &HashMap<String, String>) -> Option<(&str, &str)> {
        if filters.keys().any(|key| {
            !matches!(
                key.as_str(),
                "start" | "end" | "partition_start" | "partition_end"
            )
        }) {
            return None;
        }
        let start = filters
            .get("start")
            .or_else(|| filters.get("partition_start"))?;
        let end = filters
            .get("end")
            .or_else(|| filters.get("partition_end"))?;
        if filters
            .get("partition_start")
            .is_some_and(|alias| alias != start)
            || filters
                .get("partition_end")
                .is_some_and(|alias| alias != end)
        {
            return None;
        }
        Some((start.as_str(), end.as_str()))
    }

    fn get_chunk_partitions(
        &self,
        backfill: &BackfillRow,
        chunk_index: u32,
    ) -> Result<Vec<String>, BackfillError> {
        let offset = chunk_index.saturating_mul(backfill.chunk_size);
        let limit = backfill.chunk_size;

        if limit == 0 {
            return Ok(Vec::new());
        }

        let asset_key = self.ensure_single_asset(&backfill.asset_selection)?;

        match &backfill.partition_selector {
            PartitionSelector::Range { start, end } => Ok(self
                .partition_resolver
                .list_range_chunk(asset_key, start, end, offset, limit)),
            PartitionSelector::Explicit { partition_keys } => Ok(partition_keys
                .iter()
                .skip(offset as usize)
                .take(limit as usize)
                .cloned()
                .collect()),
            PartitionSelector::Filter { filters } => {
                let Some((start, end)) = Self::filter_start_end(filters) else {
                    return Err(BackfillError::InvalidRequest(
                        "filter selector requires start/end bounds".to_string(),
                    ));
                };
                Ok(self
                    .partition_resolver
                    .list_range_chunk(asset_key, start, end, offset, limit))
            }
        }
    }
}

/// Compute a fingerprint for request deduplication.
pub(super) fn compute_request_fingerprint(partition_keys: &[String]) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    for key in partition_keys {
        hasher.update(key.as_bytes());
        hasher.update(b"|");
    }
    let result = hasher.finalize();
    // Use first 16 bytes (128 bits) of the hash - SHA-256 always produces 32 bytes
    let bytes: [u8; 16] = result
        .get(..16)
        .and_then(|s| s.try_into().ok())
        .unwrap_or([0u8; 16]);
    hex::encode(bytes)
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
mod tests {
    use super::*;
    use crate::paths::orchestration_event_path;
    use chrono::{Duration, NaiveDate, Utc};

    /// Test partition resolver that generates daily partitions.
    #[derive(Debug)]
    struct TestPartitionResolver;

    impl PartitionResolver for TestPartitionResolver {
        fn count_range(&self, _asset_key: &str, start: &str, end: &str) -> u32 {
            let start = NaiveDate::parse_from_str(start, "%Y-%m-%d").unwrap();
            let end = NaiveDate::parse_from_str(end, "%Y-%m-%d").unwrap();
            (end - start).num_days() as u32 + 1
        }

        fn list_range_chunk(
            &self,
            _asset_key: &str,
            start: &str,
            end: &str,
            offset: u32,
            limit: u32,
        ) -> Vec<String> {
            let start = NaiveDate::parse_from_str(start, "%Y-%m-%d").unwrap();
            let end = NaiveDate::parse_from_str(end, "%Y-%m-%d").unwrap();

            (0..)
                .map(|i| start + Duration::days(i))
                .take_while(|d| *d <= end)
                .skip(offset as usize)
                .take(limit as usize)
                .map(|d| d.format("%Y-%m-%d").to_string())
                .collect()
        }
    }

    fn test_partition_resolver() -> Arc<dyn PartitionResolver> {
        Arc::new(TestPartitionResolver)
    }

    fn default_backfill_row() -> BackfillRow {
        BackfillRow {
            tenant_id: "tenant-abc".into(),
            workspace_id: "workspace-prod".into(),
            backfill_id: "bf_001".into(),
            asset_selection: vec!["analytics.daily".into()],
            code_version: None,
            partition_selector: PartitionSelector::Range {
                start: "2025-01-01".into(),
                end: "2025-01-10".into(),
            },
            chunk_size: 3,
            max_concurrent_runs: 2,
            state: BackfillState::Running,
            state_version: 1,
            total_partitions: 10,
            planned_chunks: 0,
            completed_chunks: 0,
            failed_chunks: 0,
            parent_backfill_id: None,
            created_at: Utc::now(),
            row_version: "row_01HQ".into(),
        }
    }

    fn fresh_watermarks() -> Watermarks {
        Watermarks {
            last_committed_event_id: Some("01HQ123".into()),
            last_visible_event_id: Some("01HQ123".into()),
            events_processed_through: Some("01HQ123".into()),
            last_processed_file: Some(orchestration_event_path("2025-01-15", "01HQ123")),
            last_processed_at: Utc::now() - Duration::seconds(5),
        }
    }

    fn stale_watermarks() -> Watermarks {
        Watermarks {
            last_committed_event_id: Some("01HQ100".into()),
            last_visible_event_id: Some("01HQ100".into()),
            events_processed_through: Some("01HQ100".into()),
            last_processed_file: Some(orchestration_event_path("2025-01-15", "01HQ100")),
            last_processed_at: Utc::now() - Duration::seconds(120), // 2 minutes stale
        }
    }

    // ========================================================================
    // Task 4.1: Backfill Preview Tests
    // ========================================================================

    #[test]
    fn test_backfill_preview_returns_partition_count_and_chunks() {
        let controller = BackfillController::new(test_partition_resolver());

        let preview = controller
            .preview("analytics.daily", "2025-01-01", "2025-01-31", 10)
            .expect("preview should succeed");

        assert_eq!(preview.total_partitions, 31);
        assert_eq!(preview.total_chunks, 4); // ceil(31/10)
        assert_eq!(preview.first_chunk_partitions.len(), 10);
        assert_eq!(preview.estimated_runs, 31);
    }

    #[test]
    fn test_backfill_preview_uses_default_chunk_size() {
        let controller = BackfillController::new(test_partition_resolver());

        let preview = controller
            .preview("analytics.daily", "2025-01-01", "2025-01-10", 0)
            .expect("preview should succeed");

        // Default chunk size is 10, so 10 partitions = 1 chunk
        assert_eq!(preview.total_partitions, 10);
        assert_eq!(preview.total_chunks, 1);
    }

    // ========================================================================
    // Task 4.2: Backfill Creation Tests
    // ========================================================================

    #[test]
    fn test_backfill_create_emits_backfill_created_event() {
        let controller = BackfillController::new(test_partition_resolver());
        let assets = vec!["analytics.daily".into()];

        let event = controller
            .create(&CreateBackfillRequest {
                backfill_id: "bf_01HQ123",
                tenant_id: "tenant-abc",
                workspace_id: "workspace-prod",
                asset_selection: &assets,
                partition_start: "2025-01-01",
                partition_end: "2025-01-31",
                chunk_size: 10,
                max_concurrent_runs: 2,
                client_request_id: "client_req_001",
            })
            .expect("create should succeed");

        if let OrchestrationEventData::BackfillCreated {
            backfill_id,
            partition_selector,
            total_partitions,
            chunk_size,
            max_concurrent_runs,
            parent_backfill_id,
            ..
        } = &event.data
        {
            assert_eq!(backfill_id, "bf_01HQ123");
            assert_eq!(*total_partitions, 31);
            assert!(matches!(
                partition_selector,
                PartitionSelector::Range { start, end }
                if start == "2025-01-01" && end == "2025-01-31"
            ));
            assert_eq!(*chunk_size, 10);
            assert_eq!(*max_concurrent_runs, 2);
            assert!(parent_backfill_id.is_none());
        } else {
            panic!("Expected BackfillCreated event");
        }
    }

    #[test]
    fn test_backfill_create_uses_compact_selector_not_partition_list() {
        let controller = BackfillController::new(test_partition_resolver());
        let assets = vec!["analytics.daily".into()];

        let event = controller
            .create(&CreateBackfillRequest {
                backfill_id: "bf_001",
                tenant_id: "tenant-abc",
                workspace_id: "workspace-prod",
                asset_selection: &assets,
                partition_start: "2025-01-01",
                partition_end: "2025-12-31", // 365 partitions
                chunk_size: 10,
                max_concurrent_runs: 2,
                client_request_id: "client_001",
            })
            .expect("create should succeed");

        // Per P0-6: should use Range selector, not Explicit with 365 partition keys
        if let OrchestrationEventData::BackfillCreated {
            partition_selector, ..
        } = &event.data
        {
            assert!(
                matches!(partition_selector, PartitionSelector::Range { .. }),
                "Should use Range selector for compact storage"
            );
        }
    }

    #[test]
    fn test_backfill_create_rejects_empty_asset_selection() {
        let controller = BackfillController::new(test_partition_resolver());
        let assets: Vec<String> = Vec::new();

        let result = controller.create(&CreateBackfillRequest {
            backfill_id: "bf_001",
            tenant_id: "tenant-abc",
            workspace_id: "workspace-prod",
            asset_selection: &assets,
            partition_start: "2025-01-01",
            partition_end: "2025-01-31",
            chunk_size: 10,
            max_concurrent_runs: 2,
            client_request_id: "client_001",
        });

        assert!(matches!(result, Err(BackfillError::InvalidRequest(_))));
    }

    #[test]
    fn test_backfill_create_rejects_multiple_assets() {
        let controller = BackfillController::new(test_partition_resolver());
        let assets = vec!["analytics.daily".into(), "analytics.weekly".into()];

        let result = controller.create(&CreateBackfillRequest {
            backfill_id: "bf_002",
            tenant_id: "tenant-abc",
            workspace_id: "workspace-prod",
            asset_selection: &assets,
            partition_start: "2025-01-01",
            partition_end: "2025-01-31",
            chunk_size: 10,
            max_concurrent_runs: 2,
            client_request_id: "client_002",
        });

        assert!(matches!(result, Err(BackfillError::InvalidRequest(_))));
    }

    // ========================================================================
    // Task 4.3: Backfill Chunk Planning Tests

    #[test]
    fn backfill_chunk_emits_one_keyed_request_per_partition() {
        let controller = BackfillController::new(test_partition_resolver());
        let partitions = [
            "date=d:2025-01-01".into(),
            "date=d:2025-01-02".into(),
            "date=d:2025-01-03".into(),
        ];
        let assets = ["analytics.daily".into()];
        let events = controller.plan_chunk(PlanBackfillChunkRequest {
            backfill_id: "bf_001",
            chunk_index: 0,
            partition_keys: &partitions,
            asset_selection: &assets,
            code_version: None,
            tenant_id: "tenant-abc",
            workspace_id: "workspace-prod",
        });
        let requests: Vec<_> = events
            .iter()
            .filter_map(|event| match &event.data {
                OrchestrationEventData::RunRequested {
                    run_key,
                    partition_selection: Some(keys),
                    ..
                } => Some((run_key, keys)),
                _ => None,
            })
            .collect();
        assert_eq!(requests.len(), partitions.len());
        for (index, (run_key, keys)) in requests.iter().enumerate() {
            assert_eq!(keys.as_slice(), [partitions[index].clone()]);
            assert_eq!(
                run_key.as_str(),
                format!("backfill:bf_001:chunk:0:v2:part:{index}")
            );
        }
    }
    // ========================================================================

    #[test]
    fn test_backfill_controller_plans_chunks_respecting_concurrency() {
        let controller = BackfillController::new(test_partition_resolver());

        let mut backfills = HashMap::new();
        backfills.insert("bf_001".into(), default_backfill_row());

        let chunks = HashMap::new();
        let runs = HashMap::new();
        let watermarks = fresh_watermarks();

        let events = controller.reconcile(&watermarks, &backfills, &chunks, &runs);

        // Should plan 2 chunks (max_concurrent) with 2 events each (chunk + run)
        let chunk_events: Vec<_> = events
            .iter()
            .filter(|e| matches!(&e.data, OrchestrationEventData::BackfillChunkPlanned { .. }))
            .collect();

        assert_eq!(chunk_events.len(), 2, "Should plan max_concurrent chunks");
    }

    #[test]
    fn test_backfill_chunk_run_key_is_deterministic() {
        let controller = BackfillController::new(test_partition_resolver());

        let partition_keys = ["2025-01-01".into(), "2025-01-02".into()];
        let asset_selection = ["analytics.daily".into()];
        let events = controller.plan_chunk(PlanBackfillChunkRequest {
            backfill_id: "bf_001",
            chunk_index: 0,
            partition_keys: &partition_keys,
            asset_selection: &asset_selection,
            code_version: None,
            tenant_id: "tenant-abc",
            workspace_id: "workspace-prod",
        });

        let chunk_event = events
            .iter()
            .find(|e| matches!(&e.data, OrchestrationEventData::BackfillChunkPlanned { .. }))
            .expect("Should have chunk event");

        if let OrchestrationEventData::BackfillChunkPlanned {
            run_key, chunk_id, ..
        } = &chunk_event.data
        {
            assert_eq!(chunk_id, "bf_001:0");
            assert_eq!(run_key, "backfill:bf_001:chunk:0:v2");
        }
    }

    #[test]
    fn test_backfill_chunk_emits_run_requested_in_same_batch() {
        let controller = BackfillController::new(test_partition_resolver());

        let partition_keys = ["2025-01-01".into()];
        let asset_selection = ["analytics.daily".into()];
        let events = controller.plan_chunk(PlanBackfillChunkRequest {
            backfill_id: "bf_001",
            chunk_index: 0,
            partition_keys: &partition_keys,
            asset_selection: &asset_selection,
            code_version: None,
            tenant_id: "tenant-abc",
            workspace_id: "workspace-prod",
        });

        // Both events should be in the same batch.
        let has_chunk = events
            .iter()
            .any(|e| matches!(&e.data, OrchestrationEventData::BackfillChunkPlanned { .. }));
        let has_run = events
            .iter()
            .any(|e| matches!(&e.data, OrchestrationEventData::RunRequested { .. }));

        assert!(has_chunk, "Should emit BackfillChunkPlanned");
        assert!(has_run, "Should emit RunRequested atomically");
        assert_eq!(events.len(), 2, "Should emit exactly 2 events");
    }

    #[test]
    fn test_backfill_chunk_run_requested_preserves_code_version() {
        let controller = BackfillController::new(test_partition_resolver());

        let partition_keys = ["2025-01-01".into()];
        let asset_selection = ["analytics.daily".into()];
        let events = controller.plan_chunk(PlanBackfillChunkRequest {
            backfill_id: "bf_001",
            chunk_index: 0,
            partition_keys: &partition_keys,
            asset_selection: &asset_selection,
            code_version: Some("manifest-v1"),
            tenant_id: "tenant-abc",
            workspace_id: "workspace-prod",
        });

        let run_req = events
            .iter()
            .find(|e| matches!(&e.data, OrchestrationEventData::RunRequested { .. }))
            .expect("plan_chunk should emit RunRequested");
        let OrchestrationEventData::RunRequested { code_version, .. } = &run_req.data else {
            panic!("expected RunRequested");
        };
        assert_eq!(code_version.as_deref(), Some("manifest-v1"));
    }

    // ========================================================================
    // Task 4.4: Backfill State Transitions Tests
    // ========================================================================

    #[test]
    fn test_backfill_pause_uses_state_version_for_idempotency() {
        let controller = BackfillController::new(test_partition_resolver());

        let current_state = BackfillRow {
            backfill_id: "bf_001".into(),
            state: BackfillState::Running,
            state_version: 2,
            ..default_backfill_row()
        };

        let event = controller
            .pause("bf_001", &current_state, "tenant-abc", "workspace-prod")
            .expect("pause should succeed");

        if let OrchestrationEventData::BackfillStateChanged {
            from_state,
            to_state,
            state_version,
            ..
        } = &event.data
        {
            assert_eq!(*from_state, BackfillState::Running);
            assert_eq!(*to_state, BackfillState::Paused);
            assert_eq!(*state_version, 3); // Incremented
        } else {
            panic!("Expected BackfillStateChanged event");
        }

        // Idempotency key uses state_version
        assert!(
            event
                .idempotency_key
                .contains("backfill_state:bf_001:3:PAUSED"),
            "Idempotency key should contain version: {}",
            event.idempotency_key
        );
    }

    #[test]
    fn test_backfill_pause_is_idempotent_with_expected_version() {
        let controller = BackfillController::new(test_partition_resolver());

        let current = BackfillRow {
            state_version: 2,
            state: BackfillState::Running,
            ..default_backfill_row()
        };

        // Pause request with expected_version=2 (current is 2)
        let result = controller.pause_with_version("bf_001", 2, &current);
        assert!(result.is_ok());

        // Pause request with expected_version=1 (current is 2) - conflict
        let result = controller.pause_with_version("bf_001", 1, &current);
        assert!(matches!(result, Err(BackfillError::VersionConflict { .. })));
    }

    #[test]
    fn test_backfill_pause_rejects_invalid_transition() {
        let controller = BackfillController::new(test_partition_resolver());

        let current = BackfillRow {
            state: BackfillState::Paused,
            ..default_backfill_row()
        };

        let result = controller.pause("bf_001", &current, "tenant-abc", "workspace-prod");
        assert!(matches!(
            result,
            Err(BackfillError::InvalidTransition { .. })
        ));
    }

    #[test]
    fn test_backfill_resume_from_paused() {
        let controller = BackfillController::new(test_partition_resolver());

        let current = BackfillRow {
            state: BackfillState::Paused,
            state_version: 3,
            ..default_backfill_row()
        };

        let event = controller
            .resume("bf_001", &current, "tenant-abc", "workspace-prod")
            .expect("resume should succeed");

        if let OrchestrationEventData::BackfillStateChanged {
            from_state,
            to_state,
            state_version,
            ..
        } = &event.data
        {
            assert_eq!(*from_state, BackfillState::Paused);
            assert_eq!(*to_state, BackfillState::Running);
            assert_eq!(*state_version, 4);
        }
    }

    #[test]
    fn test_backfill_cancel() {
        let controller = BackfillController::new(test_partition_resolver());

        let current = BackfillRow {
            state: BackfillState::Running,
            state_version: 2,
            ..default_backfill_row()
        };

        let event = controller
            .cancel("bf_001", &current, "tenant-abc", "workspace-prod")
            .expect("cancel should succeed");

        if let OrchestrationEventData::BackfillStateChanged {
            to_state,
            state_version,
            ..
        } = &event.data
        {
            assert_eq!(*to_state, BackfillState::Cancelled);
            assert_eq!(*state_version, 3);
        }
    }

    // ========================================================================
    // Task 4.5: Retry-Failed Backfill Tests
    // ========================================================================

    #[test]
    fn test_retry_failed_creates_new_backfill_with_parent() {
        let controller = BackfillController::new(test_partition_resolver());

        let parent = BackfillRow {
            backfill_id: "bf_001".into(),
            state: BackfillState::Failed,
            ..default_backfill_row()
        };

        let failed_chunks = vec![
            BackfillChunkRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                chunk_id: "bf_001:2".into(),
                backfill_id: "bf_001".into(),
                chunk_index: 2,
                state: ChunkState::Failed,
                partition_keys: vec!["2025-01-03".into()],
                run_key: "backfill:bf_001:chunk:2".into(),
                run_id: None,
                row_version: "row_001".into(),
            },
            BackfillChunkRow {
                tenant_id: "tenant-abc".into(),
                workspace_id: "workspace-prod".into(),
                chunk_id: "bf_001:5".into(),
                backfill_id: "bf_001".into(),
                chunk_index: 5,
                state: ChunkState::Failed,
                partition_keys: vec!["2025-01-06".into(), "2025-01-07".into()],
                run_key: "backfill:bf_001:chunk:5".into(),
                run_id: None,
                row_version: "row_002".into(),
            },
        ];

        let event = controller
            .retry_failed(
                "bf_002",
                &parent,
                &failed_chunks,
                "retry_req_001",
                "tenant-abc",
                "workspace-prod",
            )
            .expect("retry_failed should succeed");

        if let OrchestrationEventData::BackfillCreated {
            backfill_id,
            partition_selector,
            parent_backfill_id,
            total_partitions,
            ..
        } = &event.data
        {
            assert_eq!(backfill_id, "bf_002");
            assert_eq!(*total_partitions, 3); // 1 + 2 failed partitions

            // Only failed partitions
            if let PartitionSelector::Explicit { partition_keys } = partition_selector {
                assert_eq!(partition_keys.len(), 3);
                assert!(partition_keys.contains(&"2025-01-03".to_string()));
                assert!(partition_keys.contains(&"2025-01-06".to_string()));
                assert!(partition_keys.contains(&"2025-01-07".to_string()));
            } else {
                panic!("Expected explicit partition selector");
            }

            // Links to parent
            assert_eq!(parent_backfill_id, &Some("bf_001".to_string()));
        }
    }

    #[test]
    fn test_retry_failed_is_idempotent_with_retry_request_id() {
        let controller = BackfillController::new(test_partition_resolver());

        let parent = BackfillRow {
            backfill_id: "bf_001".into(),
            state: BackfillState::Failed,
            ..default_backfill_row()
        };

        let failed_chunks = vec![BackfillChunkRow {
            tenant_id: "tenant-abc".into(),
            workspace_id: "workspace-prod".into(),
            chunk_id: "bf_001:2".into(),
            backfill_id: "bf_001".into(),
            chunk_index: 2,
            state: ChunkState::Failed,
            partition_keys: vec!["2025-01-03".into()],
            run_key: "backfill:bf_001:chunk:2".into(),
            run_id: None,
            row_version: "row_001".into(),
        }];

        let event1 = controller
            .retry_failed(
                "bf_002",
                &parent,
                &failed_chunks,
                "retry_req_001",
                "tenant-abc",
                "workspace-prod",
            )
            .expect("retry_failed should succeed");

        let event2 = controller
            .retry_failed(
                "bf_003", // Different ID, same request
                &parent,
                &failed_chunks,
                "retry_req_001", // Same request ID
                "tenant-abc",
                "workspace-prod",
            )
            .expect("retry_failed should succeed");

        // Idempotency key based on parent + retry_request_id
        assert!(event1.idempotency_key.contains("retry_req_001"));
        assert_eq!(event1.idempotency_key, event2.idempotency_key);
    }

    #[test]
    fn test_retry_failed_rejects_non_failed_parent() {
        let controller = BackfillController::new(test_partition_resolver());

        let parent = BackfillRow {
            backfill_id: "bf_001".into(),
            state: BackfillState::Running,
            ..default_backfill_row()
        };

        let failed_chunks = vec![BackfillChunkRow {
            tenant_id: "tenant-abc".into(),
            workspace_id: "workspace-prod".into(),
            chunk_id: "bf_001:2".into(),
            backfill_id: "bf_001".into(),
            chunk_index: 2,
            state: ChunkState::Failed,
            partition_keys: vec!["2025-01-03".into()],
            run_key: "backfill:bf_001:chunk:2".into(),
            run_id: None,
            row_version: "row_001".into(),
        }];

        let result = controller.retry_failed(
            "bf_002",
            &parent,
            &failed_chunks,
            "retry_req_001",
            "tenant-abc",
            "workspace-prod",
        );

        assert!(matches!(result, Err(BackfillError::InvalidRequest(_))));
    }

    #[test]
    fn test_backfill_skip_non_running() {
        let controller = BackfillController::new(test_partition_resolver());

        let mut backfills = HashMap::new();
        backfills.insert(
            "bf_paused".into(),
            BackfillRow {
                backfill_id: "bf_paused".into(),
                state: BackfillState::Paused,
                ..default_backfill_row()
            },
        );

        let watermarks = fresh_watermarks();
        let events =
            controller.reconcile(&watermarks, &backfills, &HashMap::new(), &HashMap::new());

        assert!(
            events.is_empty(),
            "Should not plan chunks for paused backfill"
        );
    }

    #[test]
    fn test_backfill_reconcile_skips_on_stale_watermarks() {
        let controller = BackfillController::new(test_partition_resolver());

        let mut backfills = HashMap::new();
        backfills.insert("bf_001".into(), default_backfill_row());

        let watermarks = stale_watermarks();
        let events =
            controller.reconcile(&watermarks, &backfills, &HashMap::new(), &HashMap::new());

        assert!(
            events.is_empty(),
            "Should not plan chunks when compaction is lagging"
        );
    }

    #[test]
    fn test_backfill_reconcile_skips_filter_selector() {
        let controller = BackfillController::new(test_partition_resolver());

        let mut backfills = HashMap::new();
        backfills.insert(
            "bf_filter".into(),
            BackfillRow {
                backfill_id: "bf_filter".into(),
                partition_selector: PartitionSelector::Filter {
                    filters: HashMap::new(),
                },
                total_partitions: 1,
                ..default_backfill_row()
            },
        );

        let watermarks = fresh_watermarks();
        let events =
            controller.reconcile(&watermarks, &backfills, &HashMap::new(), &HashMap::new());

        assert!(
            events.is_empty(),
            "Should not plan chunks for unsupported filter selector"
        );
    }

    #[test]
    fn test_backfill_reconcile_plans_filter_selector_with_start_end_filters() {
        let controller = BackfillController::new(test_partition_resolver());

        let mut filters = HashMap::new();
        filters.insert("start".to_string(), "2025-01-01".to_string());
        filters.insert("end".to_string(), "2025-01-03".to_string());

        let mut backfills = HashMap::new();
        backfills.insert(
            "bf_filter_supported".into(),
            BackfillRow {
                backfill_id: "bf_filter_supported".into(),
                partition_selector: PartitionSelector::Filter { filters },
                total_partitions: 0,
                chunk_size: 2,
                max_concurrent_runs: 1,
                ..default_backfill_row()
            },
        );

        let watermarks = fresh_watermarks();
        let events =
            controller.reconcile(&watermarks, &backfills, &HashMap::new(), &HashMap::new());

        assert_eq!(
            events.len(),
            3,
            "Expected BackfillChunkPlanned + two RunRequested events"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e.data, OrchestrationEventData::BackfillChunkPlanned { .. })),
            "Expected BackfillChunkPlanned event"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e.data, OrchestrationEventData::RunRequested { .. })),
            "Expected RunRequested event"
        );
    }

    #[test]
    fn test_backfill_reconcile_skips_filter_selector_with_unsupported_keys() {
        let controller = BackfillController::new(test_partition_resolver());

        let mut filters = HashMap::new();
        filters.insert("start".to_string(), "2025-01-01".to_string());
        filters.insert("end".to_string(), "2025-01-03".to_string());
        filters.insert("region".to_string(), "us-*".to_string());

        let mut backfills = HashMap::new();
        backfills.insert(
            "bf_filter_unsupported".into(),
            BackfillRow {
                backfill_id: "bf_filter_unsupported".into(),
                partition_selector: PartitionSelector::Filter { filters },
                total_partitions: 0,
                chunk_size: 2,
                max_concurrent_runs: 1,
                ..default_backfill_row()
            },
        );

        let watermarks = fresh_watermarks();
        let events =
            controller.reconcile(&watermarks, &backfills, &HashMap::new(), &HashMap::new());

        assert!(
            events.is_empty(),
            "unsupported filter keys must not silently schedule chunks"
        );
    }
}
