//! Micro-compactor service for near-real-time Parquet visibility.
//!
//! The compactor processes orchestration events from the ledger and produces
//! Parquet projections that controllers read. This follows ADR-020's architecture:
//!
//! ```text
//! Ledger → MicroCompactor → Parquet (L0 deltas) → Manifest → Controllers
//! ```
//!
//! The compactor is the sole writer of Parquet files (IAM-enforced).
//!
//! Row deletions performed during a fold (consumed dispatch outbox rows,
//! retention sweeps) are recorded as explicit delta tombstones
//! ([`DeltaDeletions`]) referenced from each L0 delta, and are re-applied in
//! delta order when state is reconstructed, so deletions survive the
//! `base ⊎ Δ1 ⊎ Δ2 …` merge instead of being resurrected by older rows.
//!
//! Emission of that channel is gated by [`DeltaTombstoneMode`] and is **off by
//! default**: a pre-change compactor strips tombstones on round-trip, so every
//! reader and writer must understand them before any writer emits them. Deltas
//! recorded before emission was enabled carry no tombstones, so enabling the
//! flag does not repair earlier history — the projections must be rebuilt from
//! the ledger. See `docs/runbooks/split-services-topology.md`.
//!
//! Terminal runs (succeeded/failed/cancelled) are expired from the projection
//! after a configurable retention window; see [`RetentionLimits`] for the
//! operator knob (`ARCO_ORCH_TERMINAL_RUN_RETENTION_DAYS`). Retention is part
//! of the sequential fold algebra: a monotonic retention frontier advances at
//! deterministic event-order points, so an incremental fold and a full replay
//! of the same ledger agree row for row.

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{TryStreamExt, stream::FuturesOrdered};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};
use ulid::Ulid;

use arco_core::control_plane_transactions::{
    ControlPlaneTxDomain, ControlPlaneTxPaths, ControlPlaneTxStatus, RootTxManifest, RootTxRecord,
};
use arco_core::lock::{DEFAULT_LOCK_TTL, LockGuard};
use arco_core::publish::{
    SnapshotPointerDurability, SnapshotPointerPublishOutcome, publish_snapshot_pointer_transaction,
};
use arco_core::{
    DistributedLock, Redacted, ScopedStorage, StorageBackend, WritePrecondition, WriteResult,
};
use metrics::{counter, gauge, histogram};

use crate::error::{ClaimedPushPublishStatus, Error, Result};
use crate::metrics::{labels as metric_labels, names as metric_names};
use crate::orchestration::events::{OrchestrationEvent, OrchestrationEventData};
use crate::orchestration::fold_capabilities;
use crate::orchestration::ledger::LedgerWriter;
use crate::orchestration::worker_pull::{PULL_RECHECK, PullUpdate};
use crate::paths::{
    orchestration_base_snapshot_dir, orchestration_compaction_lock_path, orchestration_l0_dir,
    orchestration_manifest_pointer_path, orchestration_manifest_snapshot_path,
};

use super::fold::{
    CatalogRunIndexKey, CatalogRunIndexRow, FoldState, merge_backfill_chunk_rows,
    merge_backfill_rows, merge_catalog_run_index_rows, merge_dep_satisfaction_rows,
    merge_dispatch_outbox_rows, merge_idempotency_key_rows, merge_partition_status_rows,
    merge_run_rows, merge_schedule_definition_rows, merge_schedule_state_rows,
    merge_schedule_tick_rows, merge_sensor_eval_rows, merge_sensor_state_rows, merge_task_rows,
    merge_timer_rows,
};
use super::manifest::{
    BASE_SNAPSHOT_DELETE_CHANNEL_VERSION, BaseSnapshot, DeltaDeletions, EventRange, L0Delta,
    LedgerRebuildManifest, MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL, OrchestrationManifest,
    OrchestrationManifestPointer, OrchestrationPublicationWitness, PublicationOrigin,
    PublicationReplay, RowCounts, TableArtifact, TablePaths, Watermarks, next_manifest_id,
};
use super::parquet_util::{
    read_partition_status, write_backfill_chunks, write_backfills, write_catalog_run_index,
    write_dep_satisfaction, write_dispatch_outbox, write_idempotency_keys, write_partition_status,
    write_run_key_conflicts, write_run_key_index, write_runs, write_schedule_definitions,
    write_schedule_state, write_schedule_ticks, write_sensor_evals, write_sensor_state,
    write_tasks, write_timers,
};

use super::pointer::{
    self, DecodedPointer, LogicalPointer, ReadPointer,
    claim::{ClaimedPointer, LeaseIdentity, prepare_lock_floor_checked},
};
use super::protection::{
    self, ProtectedIds, WorkspaceMode, parse_manifest, parse_protected_manifest,
};
mod admission;
mod durable_push;
mod push_recovery;
mod push_renewal;
mod replay;
use durable_push::DurableAdmission;
pub(in crate::orchestration) use durable_push::refuse_durable_push_journal;
pub use push_recovery::ClaimedPushAcknowledgment;
use push_recovery::{OriginalPushPut, PushCapture, PushCaptureTarget};
pub(super) use replay::bound_artifacts;

#[derive(Clone, Copy)]
enum PublicationMode<'a> {
    Live(&'a BTreeSet<String>),
    ClaimedPush {
        capabilities: &'a BTreeSet<String>,
        claim: &'a ClaimedPointer<'a>,
        events: &'a [(String, OrchestrationEvent)],
        capture: Option<PushCaptureTarget<'a>>,
    },
    Salvage,
    Replay(&'a OrchestrationManifest),
}

#[derive(Clone, Copy)]
enum PublicationAuthority<'a> {
    Pull(&'a PullUpdate<'a>),
    ClaimedPush {
        claim: &'a ClaimedPointer<'a>,
        capture: Option<PushCapture<'a>>,
    },
}

const SENSOR_EVAL_RETENTION_DAYS: i64 = 30;
const IDEMPOTENCY_KEY_RETENTION_DAYS: i64 = 30;
/// Environment variable enabling delta tombstone emission (rollout phase 2).
const DELTA_TOMBSTONES_ENV: &str = "ARCO_ORCH_DELTA_TOMBSTONES";
/// Conservative default retention window for terminal runs, in days.
const TERMINAL_RUN_RETENTION_DAYS_DEFAULT: u32 = 90;
/// Environment variable overriding the terminal-run retention window, in days.
const TERMINAL_RUN_RETENTION_DAYS_ENV: &str = "ARCO_ORCH_TERMINAL_RUN_RETENTION_DAYS";
const COMPACTION_PUBLISH_RETRY_DELAYS_MS: [u64; 3] = [0, 5, 25];
const WORKER_PULL_L0_READ_CONCURRENCY: usize = 4;

/// Rollout phase of the L0 delta tombstone (delete) channel.
///
/// The channel changes the on-disk manifest in a way a pre-change compactor
/// cannot honour: it deserializes [`super::manifest::L0Delta`] without the
/// `deletions` fields, silently discards every tombstone, and can republish a
/// manifest — or a merged base snapshot — in which expired runs, consumed
/// dispatch outbox rows and pruned run-key index entries have all been
/// resurrected. Deploying emission before every reader and writer understands
/// tombstones is therefore a data-corruption hazard, not merely a
/// compatibility wart.
///
/// The rollout is consequently two-phase:
///
/// 1. **[`Understand`](Self::Understand)** (default). Every process learns to
///    read, apply and *preserve* tombstones, and to reject a manifest that a
///    stripping writer round-tripped
///    ([`OrchestrationManifest::validate_delete_channel`]). Nothing is
///    emitted, so no tombstone-bearing manifest exists for an old compactor to
///    strip. Fold behaviour is exactly the pre-change behaviour: retention
///    sweeps are inert, because an expiry that cannot be recorded as a
///    tombstone would resurrect from the delta chain on the next load.
/// 2. **[`Emit`](Self::Emit)**. Once phase 1 is deployed everywhere, operators
///    set `ARCO_ORCH_DELTA_TOMBSTONES=1` and folds start recording deletions,
///    stamping the manifest schema version and the base-snapshot marker, and
///    running retention.
///
/// Deltas written during phase 1 (and every delta written before this feature
/// existed) carry no tombstones, so state reconstructed from them can still
/// contain rows a fold removed in memory. Turning emission on does **not**
/// repair that history: the projections must be rebuilt from the ledger.
/// See `docs/runbooks/split-services-topology.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeltaTombstoneMode {
    /// Read, apply and preserve tombstones; never emit them.
    #[default]
    Understand,
    /// Emit tombstones, stamp the delete-channel markers, and run retention.
    Emit,
}

impl DeltaTombstoneMode {
    /// Reads the rollout phase from `ARCO_ORCH_DELTA_TOMBSTONES`.
    ///
    /// Accepts `1`, `true`, `yes` and `on` (case-insensitive) as "emit".
    /// Every other value — including an unset variable — keeps the
    /// understand-only default, so a misconfigured deployment fails safe.
    #[must_use]
    pub fn from_env() -> Self {
        let Ok(raw) = std::env::var(DELTA_TOMBSTONES_ENV) else {
            return Self::Understand;
        };
        match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Self::Emit,
            _ => Self::Understand,
        }
    }

    /// Returns true when this compactor records deletions and runs retention.
    #[must_use]
    pub const fn emits(self) -> bool {
        matches!(self, Self::Emit)
    }
}

/// Retention configuration for folded orchestration state.
///
/// Terminal runs (succeeded/failed/cancelled) whose completion time is older
/// than the configured window are expired from the projection during
/// compaction, together with their task, dependency, dispatch outbox, and
/// catalog run index rows. Expiry is recorded as explicit delta tombstones
/// ([`DeltaDeletions`]), so an expired run cannot be resurrected by folding
/// older L0 deltas or base snapshots that still contain it.
///
/// Expiring a run also expires its `run_key_index` and `run_key_conflicts`
/// rows, so the run-key dedup window equals the retention window: a
/// `RunRequested` that reuses a run key after its run expired starts a fresh
/// run instead of deduplicating against a run that no longer exists.
///
/// Operators set the window with the `ARCO_ORCH_TERMINAL_RUN_RETENTION_DAYS`
/// environment variable on every process that performs orchestration
/// compaction (the API sync-compaction path and the `arco_flow_compactor`
/// service). A value of `0` disables terminal-run expiry. The default is
/// 90 days.
///
/// Expiry only runs when the delete channel is emitting
/// ([`DeltaTombstoneMode::Emit`]); in the understand-only rollout phase a
/// removal could not be recorded as a tombstone and would resurrect from the
/// delta chain on the next load.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionLimits {
    /// Days a terminal run is retained after completion; `0` disables expiry.
    pub terminal_run_days: u32,
}

impl Default for RetentionLimits {
    fn default() -> Self {
        Self {
            terminal_run_days: TERMINAL_RUN_RETENTION_DAYS_DEFAULT,
        }
    }
}

impl RetentionLimits {
    /// Reads the retention override from the environment, when set and valid.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        let raw = std::env::var(TERMINAL_RUN_RETENTION_DAYS_ENV).ok()?;
        let terminal_run_days = raw.trim().parse::<u32>().ok()?;
        Some(Self { terminal_run_days })
    }

    /// Returns environment-provided limits, falling back to the default window.
    #[must_use]
    pub fn from_env_or_default() -> Self {
        Self::from_env().unwrap_or_default()
    }
}

/// Internal durability mode for orchestration compaction acknowledgements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityMode {
    /// Acknowledge after pointer CAS publish (state is read-visible).
    Visible,
    /// Acknowledge after immutable manifest snapshot write (may not be visible yet).
    Persisted,
}

/// Visibility outcome for a compaction publish attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionVisibility {
    /// Pointer CAS publish succeeded; state is visible to readers.
    Visible,
    /// Immutable snapshot persisted but pointer CAS lost; state is not visible.
    PersistedNotVisible,
}

impl CompactionVisibility {
    /// Returns a stable string label for API responses and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Visible => "visible",
            Self::PersistedNotVisible => "persisted_not_visible",
        }
    }
}

impl From<CompactionVisibility> for arco_core::VisibilityStatus {
    fn from(value: CompactionVisibility) -> Self {
        match value {
            CompactionVisibility::Visible => Self::Visible,
            CompactionVisibility::PersistedNotVisible => Self::PersistedNotVisible,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PublishOutcome {
    Visible {
        pointer_version: String,
        repair_pending: bool,
    },
    PersistedNotVisible,
}

impl PublishOutcome {
    fn visibility_status(&self) -> CompactionVisibility {
        match self {
            Self::Visible { .. } => CompactionVisibility::Visible,
            Self::PersistedNotVisible => CompactionVisibility::PersistedNotVisible,
        }
    }

    fn repair_pending(&self) -> bool {
        match self {
            Self::Visible { repair_pending, .. } => *repair_pending,
            Self::PersistedNotVisible => false,
        }
    }

    fn pointer_version(&self) -> Option<&str> {
        match self {
            Self::Visible {
                pointer_version, ..
            } => Some(pointer_version.as_str()),
            Self::PersistedNotVisible => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishRetryReason {
    SnapshotConflict,
    ConcurrentWrite,
}

impl PublishRetryReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::SnapshotConflict => "snapshot_conflict",
            Self::ConcurrentWrite => "concurrent_write",
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum PublishManifestError {
    #[error("storage error: immutable manifest snapshot already exists: {snapshot_path}")]
    SnapshotConflict { snapshot_path: String },
    #[error("storage error: manifest publish failed - concurrent write")]
    ConcurrentWrite,
    #[error(transparent)]
    Other(#[from] Error),
}

impl PublishManifestError {
    const fn retry_reason(&self) -> Option<PublishRetryReason> {
        match self {
            Self::SnapshotConflict { .. } => Some(PublishRetryReason::SnapshotConflict),
            Self::ConcurrentWrite => Some(PublishRetryReason::ConcurrentWrite),
            Self::Other(_) => None,
        }
    }
}

impl From<PublishManifestError> for Error {
    fn from(value: PublishManifestError) -> Self {
        match value {
            PublishManifestError::SnapshotConflict { snapshot_path } => Self::storage(format!(
                "immutable manifest snapshot already exists: {snapshot_path}"
            )),
            PublishManifestError::ConcurrentWrite => Self::ConcurrentPublish,
            PublishManifestError::Other(error) => error,
        }
    }
}

impl From<arco_core::error::Error> for PublishManifestError {
    fn from(value: arco_core::error::Error) -> Self {
        Self::Other(Error::from(value))
    }
}

/// Micro-compactor for orchestration events.
///
/// Who else can write to the storage of a compactor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageAccess {
    /// Other components can, so a protected publication needs the compaction lock.
    Shared,
    /// Nobody can. It is the memory in which a restore replays a cut, and the restore
    /// itself holds the lock of its destination.
    PrivateStage,
}

/// Processes events from the ledger and writes L0 delta Parquet files.
/// Controllers read base snapshot + L0 deltas from the manifest.
#[derive(Clone)]
pub struct MicroCompactor {
    storage: ScopedStorage,
    tenant_secret: Redacted<Vec<u8>>,
    historical_replay_keys: BTreeMap<String, Redacted<Vec<u8>>>,
    durability_mode: DurabilityMode,
    retention_limits: RetentionLimits,
    tombstone_mode: DeltaTombstoneMode,
    lease_expiry_fold_supported: bool,
    partition_materialization_order_ready: bool,
    wake_acknowledgement_ready: bool,
    workspace: WorkspaceMode,
    access: StorageAccess,
}

/// Result of a micro-compaction run.
#[derive(Debug, Clone)]
pub struct CompactionResult {
    /// Number of events processed.
    pub events_processed: u32,
    /// Delta ID if any state was written.
    pub delta_id: Option<String>,
    /// Visible immutable manifest identifier.
    pub manifest_id: String,
    /// New manifest revision.
    pub manifest_revision: String,
    /// Pointer object version returned by the visible CAS publish.
    pub pointer_version: String,
    /// Visibility outcome for this compaction acknowledgement.
    pub visibility_status: CompactionVisibility,
    /// Whether post-commit side effects failed and require repair.
    pub repair_pending: bool,
    /// See [`arco_core::orchestration_compaction::OrchestrationCompactionResponse::published`].
    pub published: bool,
}

const SALVAGE: &str = "a ledger salvage";

impl MicroCompactor {
    /// Creates a new micro-compactor.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self::with_tenant_secret(storage, Vec::new())
    }

    /// Creates a new micro-compactor with a tenant HMAC secret.
    #[must_use]
    pub fn with_tenant_secret(storage: ScopedStorage, tenant_secret: Vec<u8>) -> Self {
        Self {
            storage,
            tenant_secret: tenant_secret.into(),
            historical_replay_keys: BTreeMap::new(),
            durability_mode: DurabilityMode::Visible,
            retention_limits: RetentionLimits::from_env_or_default(),
            tombstone_mode: DeltaTombstoneMode::from_env(),
            wake_acknowledgement_ready: false,
            workspace: WorkspaceMode::UNPROTECTED,
            access: StorageAccess::Shared,
            partition_materialization_order_ready: std::env::var(
                "ARCO_FLOW_PARTITION_MATERIALIZATION_ORDER_READY",
            )
            .is_ok_and(|value| value.eq_ignore_ascii_case("true")),
            lease_expiry_fold_supported: std::env::var("ARCO_FLOW_LEASE_EXPIRY_FOLD_READY")
                .is_ok_and(|value| value.eq_ignore_ascii_case("true")),
        }
    }

    fn publication_replay(
        &self,
        mode: PublicationMode<'_>,
        from_genesis: bool,
        merged_to_base: bool,
    ) -> PublicationReplay {
        PublicationReplay {
            tenant_id: self.storage.tenant_id().into(),
            workspace_id: self.storage.workspace_id().into(),
            format_version: 1,
            fold_version: 1,
            origin: Some(match mode {
                PublicationMode::Salvage => PublicationOrigin::LedgerSalvage,
                PublicationMode::Live(_)
                | PublicationMode::ClaimedPush { .. }
                | PublicationMode::Replay(_) => PublicationOrigin::Live,
            }),
            from_genesis,
            emit_tombstones: self.tombstone_mode.emits(),
            terminal_run_days: self.retention_limits.terminal_run_days,
            tenant_key_version: sha256_prefixed(self.tenant_secret.expose()),
            merged_to_base,
            visible_durability: self.durability_mode == DurabilityMode::Visible,
        }
    }

    /// Sets internal durability mode for compaction acknowledgements.
    #[must_use]
    pub const fn with_durability_mode(mut self, durability_mode: DurabilityMode) -> Self {
        self.durability_mode = durability_mode;
        self
    }

    /// Sets retention limits for folded state, overriding environment/defaults.
    #[must_use]
    pub fn with_retention_limits(mut self, retention_limits: RetentionLimits) -> Self {
        self.retention_limits = retention_limits;
        self
    }

    /// Sets the delta tombstone rollout phase, overriding environment/defaults.
    ///
    /// Emission must not be enabled until every reader and writer of the
    /// workspace's manifest understands tombstones; see [`DeltaTombstoneMode`].
    #[must_use]
    pub const fn with_delta_tombstones(mut self, tombstone_mode: DeltaTombstoneMode) -> Self {
        self.tombstone_mode = tombstone_mode;
        self
    }

    /// Enables the lease-expiry marker after all compactor readers are upgraded.
    #[must_use]
    pub const fn with_lease_expiry_fold_support(mut self, enabled: bool) -> Self {
        self.lease_expiry_fold_supported = enabled;
        self
    }

    /// Allows first publication of the partition ordering marker in a verified-output
    /// workspace after all manifest readers and compactors support it. Turning this
    /// off still honors a marker on the selected manifest.
    #[must_use]
    pub const fn with_partition_materialization_order_ready(mut self, ready: bool) -> Self {
        self.partition_materialization_order_ready = ready;
        self
    }

    /// Allows first publication of the wake-acknowledgement marker after every reader and
    /// writer of the workspace supports it.
    #[must_use]
    pub(crate) const fn with_wake_acknowledgement_ready(mut self) -> Self {
        self.wake_acknowledgement_ready = true;
        self
    }

    /// Returns whether this compactor may first enable the wake-acknowledgement marker.
    pub(crate) const fn wake_acknowledgement_ready(&self) -> bool {
        self.wake_acknowledgement_ready
    }

    /// Returns whether this compactor is configured to advertise lease expiry.
    #[must_use]
    pub const fn lease_expiry_fold_enabled(&self) -> bool {
        self.lease_expiry_fold_supported
    }

    /// Returns whether this compactor may first enable `capability` on the
    /// selected manifest (ADR-046, "Fold capability barrier").
    ///
    /// `lease_expiry.v1` is enabled only by compactors configured as ready.
    /// `dependency_release.verified_output.v1` is enabled when its writer
    /// requests the barrier or bound work is folded. A marker the manifest
    /// already carries is never subject to this check.
    fn fold_capability_ready(&self, capability: &str) -> bool {
        match capability {
            fold_capabilities::LEASE_EXPIRY_V1 => self.lease_expiry_fold_supported,
            // The wake capability is a marker only: its fold is unchanged, so every
            // build that implements the registry entry may enable it. Its barrier
            // still needs owner review.
            fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
            | fold_capabilities::WORKER_PULL_IMMEDIATE_WAKE_V1 => true,
            fold_capabilities::PARTITION_MATERIALIZATION_ORDER_V1 => {
                self.partition_materialization_order_ready
            }
            fold_capabilities::WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1 => {
                self.wake_acknowledgement_ready
            }
            #[cfg(test)]
            fold_capabilities::COMPLETION_RECORD_V1 => {
                fold_capabilities::test_admission::is_admitted()
            }
            _ => false,
        }
    }

    /// Loads the current manifest and fold state (base snapshot + L0 deltas).
    ///
    /// This is intended for read-only consumers (API/controllers) that need a
    /// consistent view of orchestration state.
    ///
    /// # Errors
    ///
    /// Returns an error if the manifest or Parquet files cannot be read.
    pub async fn load_state(&self) -> Result<(OrchestrationManifest, FoldState)> {
        let manifest = self.load_current_manifest_only().await?;
        let state = self.load_manifest_projection(&manifest).await?;
        Ok((manifest, state))
    }

    /// Loads a projection for a legacy operation that can stage effects.
    ///
    /// # Errors
    ///
    /// Refuses a claimed pointer or an unreadable projection.
    pub async fn load_state_for_legacy_effects(
        &self,
    ) -> Result<(OrchestrationManifest, FoldState)> {
        let manifest = self.load_current_manifest_for_legacy_effects().await?;
        let state = self.load_manifest_projection(&manifest).await?;
        Ok((manifest, state))
    }

    /// Returns the current visible base snapshot artifact paths.
    ///
    /// This is a manifest-only read path for consumers that need the published
    /// base snapshot table artifacts without replaying L0 deltas or reconstructing rows.
    ///
    /// # Errors
    ///
    /// Returns an error if the current manifest cannot be read.
    pub async fn current_base_table_paths(&self) -> Result<TablePaths> {
        let manifest = self.load_current_manifest_only().await?;
        Ok(manifest.base_snapshot.tables)
    }

    /// Loads orchestration state pinned to one visible root transaction token.
    ///
    /// This opt-in read path resolves `root:{tx_id}` through the visible root
    /// transaction record and immutable super-manifest, then loads the
    /// orchestration manifest captured in that pinned cut.
    ///
    /// # Errors
    ///
    /// Returns an error if the root transaction is missing, not visible, or if
    /// the pinned orchestration manifest/state cannot be read.
    pub async fn load_state_for_root_token(
        &self,
        read_token: &str,
    ) -> Result<(OrchestrationManifest, FoldState)> {
        let manifest = self.read_manifest_for_root_token(read_token).await?;
        let mut state = self.load_current_state(&manifest).await?;
        state.tenant_secret.clone_from(&self.tenant_secret);
        Ok((manifest, state))
    }

    /// Runs micro-compaction for explicit event paths.
    ///
    /// This is the sync compaction path - events are passed explicitly,
    /// not discovered via listing. Used when API holds a distributed lock.
    ///
    /// # Arguments
    /// * `event_paths` - Explicit paths to event files to process
    ///
    /// # Returns
    /// Compaction result with events processed and new manifest revision.
    ///
    /// # Errors
    ///
    /// Returns an error if storage reads/writes or Parquet encoding fail.
    pub async fn compact_events(&self, event_paths: Vec<String>) -> Result<CompactionResult> {
        Box::pin(self.compact_events_internal(
            event_paths,
            None,
            None,
            None,
            None,
            PublicationMode::Live(&BTreeSet::new()),
        ))
        .await
    }

    /// Publishes a manifest that records `capabilities` as required, before any
    /// work that depends on them is written.
    ///
    /// This is the fold-capability rollout barrier: the published manifest has
    /// schema version [`super::manifest::MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`],
    /// which compactors released before the barrier refuse on every compaction
    /// and rebuild path. It is a no-op when the visible manifest already
    /// requires every capability.
    ///
    /// # Errors
    ///
    /// Returns an error if this build does not implement a capability, the
    /// visible manifest cannot be validated, or publication fails. In protected
    /// mode it always fails: use [`Self::require_fold_capabilities_fenced`].
    pub async fn require_fold_capabilities(
        &self,
        capabilities: &BTreeSet<String>,
    ) -> Result<CompactionResult> {
        Box::pin(self.compact_events_internal(
            Vec::new(),
            None,
            None,
            None,
            None,
            PublicationMode::Live(capabilities),
        ))
        .await
    }

    /// Fenced form of [`Self::require_fold_capabilities`] for callers that hold
    /// the orchestration compaction lock.
    ///
    /// # Errors
    ///
    /// As [`Self::require_fold_capabilities`], or if the fencing token is stale.
    pub async fn require_fold_capabilities_fenced(
        &self,
        capabilities: &BTreeSet<String>,
        fencing_token: u64,
        lock_path: &str,
    ) -> Result<CompactionResult> {
        Box::pin(self.compact_events_internal(
            Vec::new(),
            Some(fencing_token),
            Some(lock_path),
            None,
            None,
            PublicationMode::Live(capabilities),
        ))
        .await
    }

    /// Salvages explicit ledger paths in global ID order, without live-state equivalence.
    ///
    /// This path is deterministic and manifest-driven:
    /// - callers provide explicit ledger event paths
    /// - replay floor is derived from current manifest watermarks
    /// - no object-store listing is required for correctness
    ///
    /// # Errors
    ///
    /// Returns an error if rebuild manifest paths are invalid or compaction fails.
    pub async fn salvage_from_ledger_manifest(
        &self,
        rebuild_manifest: LedgerRebuildManifest,
    ) -> Result<CompactionResult> {
        self.require_unprotected_mode(SALVAGE)?;
        let (manifest, _) = self.read_manifest_selection(true).await?;
        let event_paths = rebuild_manifest
            .event_paths_after_watermark(&manifest.watermarks)
            .map_err(|message| Error::Core(arco_core::Error::InvalidInput(message)))?;
        Box::pin(self.compact_events_internal(
            event_paths,
            None,
            None,
            None,
            None,
            PublicationMode::Salvage,
        ))
        .await
    }

    /// Rebuilds orchestration projection state from a stored rebuild manifest JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if the rebuild manifest cannot be read/parsed or replay fails.
    pub async fn salvage_from_ledger_manifest_path(
        &self,
        rebuild_manifest_path: &str,
    ) -> Result<CompactionResult> {
        self.require_unprotected_mode(SALVAGE)?;
        let bytes = self.storage.get_raw(rebuild_manifest_path).await?;
        let rebuild_manifest: LedgerRebuildManifest =
            serde_json::from_slice(&bytes).map_err(|e| {
                Error::Core(arco_core::Error::InvalidInput(format!(
                    "failed to parse ledger rebuild manifest at {rebuild_manifest_path}: {e}"
                )))
            })?;
        self.salvage_from_ledger_manifest(rebuild_manifest).await
    }

    /// Fenced rebuild path for callers that hold the orchestration compaction lock.
    ///
    /// This retains the stored rebuild manifest workflow while validating the
    /// supplied lock path and fencing token against the canonical fenced contract.
    ///
    /// # Errors
    ///
    /// Returns an error if the rebuild manifest cannot be read or the supplied
    /// fencing token is stale.
    pub async fn salvage_from_ledger_manifest_path_fenced(
        &self,
        rebuild_manifest_path: &str,
        fencing_token: u64,
        lock_path: &str,
    ) -> Result<CompactionResult> {
        self.require_unprotected_mode(SALVAGE)?;
        let bytes = self.storage.get_raw(rebuild_manifest_path).await?;
        let rebuild_manifest: LedgerRebuildManifest =
            serde_json::from_slice(&bytes).map_err(|e| {
                Error::Core(arco_core::Error::InvalidInput(format!(
                    "failed to parse ledger rebuild manifest at {rebuild_manifest_path}: {e}"
                )))
            })?;
        self.salvage_from_ledger_manifest_fenced(rebuild_manifest, fencing_token, lock_path)
            .await
    }

    /// Fenced rebuild path for callers that already loaded the ledger rebuild manifest.
    ///
    /// # Errors
    ///
    /// Returns an error if replay fails or the supplied fencing token is stale.
    pub async fn salvage_from_ledger_manifest_fenced(
        &self,
        rebuild_manifest: LedgerRebuildManifest,
        fencing_token: u64,
        lock_path: &str,
    ) -> Result<CompactionResult> {
        self.require_unprotected_mode(SALVAGE)?;
        let (manifest, _) = self.read_manifest_selection(true).await?;
        let event_paths = rebuild_manifest
            .event_paths_after_watermark(&manifest.watermarks)
            .map_err(|message| Error::Core(arco_core::Error::InvalidInput(message)))?;
        Box::pin(self.compact_events_internal(
            event_paths,
            Some(fencing_token),
            Some(lock_path),
            None,
            None,
            PublicationMode::Salvage,
        ))
        .await
    }

    /// Fenced compaction path for callers that hold the orchestration lock.
    ///
    /// This validates the canonical lock path, current lock holder, and supplied
    /// fencing token before work starts and again before manifest publication.
    ///
    /// # Errors
    ///
    /// Returns an error if storage reads/writes fail, Parquet encoding fails,
    /// or the supplied fencing token is stale.
    pub async fn compact_events_fenced(
        &self,
        event_paths: Vec<String>,
        fencing_token: u64,
        lock_path: &str,
    ) -> Result<CompactionResult> {
        self.compact_events_fenced_requiring(
            event_paths,
            &BTreeSet::new(),
            fencing_token,
            lock_path,
        )
        .await
    }

    /// Fenced compaction that also records `capabilities` as required.
    ///
    /// # Errors
    ///
    /// As [`Self::compact_events_fenced`], or if this build does not implement
    /// a requested capability.
    pub async fn compact_events_fenced_requiring(
        &self,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        fencing_token: u64,
        lock_path: &str,
    ) -> Result<CompactionResult> {
        Box::pin(self.compact_events_internal(
            event_paths,
            Some(fencing_token),
            Some(lock_path),
            None,
            None,
            PublicationMode::Live(capabilities),
        ))
        .await
    }

    /// Acquires a lease for explicitly opted-in, in-process push compaction.
    ///
    /// Requires body-bound reads and conditional writes for the canonical lease
    /// and pointer. The caller owns release and must exclude legacy effects and
    /// reclamation for the scope, including in-flight operations.
    ///
    /// # Errors
    ///
    /// Refuses a missing pointer, unsupported storage, or a conflicting lease.
    pub async fn acquire_push_compaction_lease(&self) -> Result<LockGuard<dyn StorageBackend>> {
        self.validate_claimed_push_mode()?;
        let lock = DistributedLock::new(
            self.storage.backend().clone(),
            orchestration_compaction_lock_path(),
        )
        .with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id())
        .with_acquisition_identity();
        if let Some(floor) =
            prepare_lock_floor_checked(&self.storage, self.workspace, async |pointer| {
                self.validate_push_predecessor(pointer).await.map(|_| ())
            })
            .await?
        {
            return lock
                .try_acquire_after(DEFAULT_LOCK_TTL, floor)
                .await?
                .ok_or_else(|| {
                    arco_core::Error::PreconditionFailed {
                        message: "orchestration lock changed after floor recovery".into(),
                    }
                    .into()
                });
        }
        Ok(lock.acquire(DEFAULT_LOCK_TTL, 10).await?)
    }

    /// Runs normal push compaction after claiming the pointer with the original lease.
    ///
    /// The caller must hold the lease through acknowledgment and use a dedicated
    /// push scope with legacy effects and reclamation excluded. An empty request
    /// on a selected workspace only claims the pointer unless it requests a new
    /// capability. A claim-only request does not publish readiness markers.
    /// The exact provisioned pending pointer still permits initialization.
    ///
    /// # Errors
    ///
    /// Refuses unsupported work before claiming. If the final pointer PUT does not
    /// yield a verified acknowledgment, [`Error::ClaimedPushPublish`] identifies the
    /// attempted revision and reports whether storage rejected or confirmed the PUT,
    /// or its outcome is unknown. Use [`Self::compact_events_claimed_recovering_requiring`]
    /// to opt into one request-local resolution, or
    /// [`Self::compact_events_claimed_renewing_requiring`] to renew the lease while it runs.
    pub async fn compact_events_claimed_requiring(
        &self,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        guard: &LockGuard<dyn StorageBackend>,
    ) -> Result<CompactionResult> {
        self.compact_claimed(event_paths, capabilities, guard, None)
            .await
    }

    async fn compact_claimed(
        &self,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        lease: impl Into<LeaseIdentity<'_>>,
        capture: Option<PushCaptureTarget<'_>>,
    ) -> Result<CompactionResult> {
        let lease = lease.into();
        self.validate_claimed_push_mode()?;
        validate_requested_compaction_capabilities(capabilities)?;
        let durable = matches!(capture, Some(PushCaptureTarget::Durable(_)));
        if durable {
            self.require_unprotected_mode(durable_push::DURABLE_PUSH)?;
        } else {
            refuse_durable_push_journal(&self.storage).await?;
        }
        let events = self
            .load_compaction_events_with_limit(
                &event_paths,
                None,
                durable.then_some(durable_push::MAX_EVENT_BYTES),
            )
            .await?;
        let workspace = self.workspace;
        let claim =
            ClaimedPointer::acquire_checked(&self.storage, workspace, lease, async |pointer| {
                let manifest = self.validate_push_predecessor(pointer).await?;
                let first = matches!(pointer.logical, LogicalPointer::Pending);
                self.require_protection_named(capabilities, first)?;
                self.compaction_requirements(&manifest, &events, capabilities)?;
                if durable {
                    self.check_durable_predecessor(pointer, &events).await?;
                } else {
                    refuse_durable_push_journal(&self.storage).await?;
                }
                Ok(())
            })
            .await?;
        Box::pin(self.compact_events_internal(
            event_paths,
            Some(lease.sequence()),
            Some(orchestration_compaction_lock_path()),
            None,
            None,
            PublicationMode::ClaimedPush {
                capabilities,
                claim: &claim,
                events: &events,
                capture,
            },
        ))
        .await
    }

    pub(crate) async fn compact_worker_pull(
        &self,
        update: &PullUpdate<'_>,
        fence: u64,
        capture_projection: bool,
    ) -> Result<(CompactionResult, Option<(OrchestrationManifest, FoldState)>)> {
        self.require_unprotected_mode("worker pull")?;
        if self.durability_mode != DurabilityMode::Visible || !self.tombstone_mode.emits() {
            return Err(Error::configuration(
                "worker pull requires visible compaction with deletions",
            ));
        }
        if update.pointer_claim.is_some() {
            // A supplied claim bypasses the legacy pointer read and its journal check.
            refuse_durable_push_journal(&self.storage).await?;
        }
        let mut projection = None;
        let capabilities = update.capability.map(str::to_owned).into_iter().collect();
        let result = Box::pin(self.compact_events_internal(
            Vec::new(),
            Some(fence),
            Some(orchestration_compaction_lock_path()),
            Some(update),
            capture_projection.then_some(&mut projection),
            PublicationMode::Live(&capabilities),
        ))
        .await?;
        Ok((result, projection))
    }

    #[tracing::instrument(skip(self, event_paths, pull, projection, mode), fields(event_count = event_paths.len()))]
    #[allow(clippy::too_many_lines)]
    async fn compact_events_internal(
        &self,
        event_paths: Vec<String>,
        fencing_token: Option<u64>,
        lock_path: Option<&str>,
        pull: Option<&PullUpdate<'_>>,
        projection: Option<&mut Option<(OrchestrationManifest, FoldState)>>,
        mode: PublicationMode<'_>,
    ) -> Result<CompactionResult> {
        let empty = BTreeSet::new();
        let (replay, requested_capabilities, push, capture) = match mode {
            PublicationMode::Live(capabilities) => (None, capabilities, None, None),
            PublicationMode::ClaimedPush {
                capabilities,
                claim,
                events,
                capture,
            } => (None, capabilities, Some((claim, events)), capture),
            PublicationMode::Salvage => (None, &empty, None, None),
            PublicationMode::Replay(selected) => {
                (Some(selected), &selected.fold_capabilities, None, None)
            }
        };
        validate_requested_compaction_capabilities(requested_capabilities)?;
        let push_claim = push.map(|(claim, _)| claim);
        let ack_started = Instant::now();
        let claim = push_claim.or_else(|| pull.and_then(|update| update.pointer_claim));
        'retry: for retry_attempt in 0..=COMPACTION_PUBLISH_RETRY_DELAYS_MS.len() {
            if let Some(claim) = push_claim {
                claim.verify(&self.storage, &claim.version).await?;
            } else {
                self.validate_publication_lock(fencing_token, lock_path, claim)
                    .await?;
            }

            // A claimed publisher keeps the token and predecessor captured before its decision.
            let (
                mut manifest,
                pointer_version,
                previous_pointer,
                previous_pointer_bytes,
                predecessor_snapshot,
            ) = if let Some(claim) = claim {
                let selected = self
                    .manifest_with_pointer_version(&claim.decoded, claim.version.clone())
                    .await?;
                // The claim was taken after an admission. This judges what is published from.
                let _admission = self.admit(&claim.decoded, &selected.0).await?;
                selected
            } else {
                let (manifest, version, pointer, logical_bytes) = self
                    .read_manifest_with_version(ReadPointer::LegacyWrite)
                    .await?;
                (manifest, version, pointer, logical_bytes, None)
            };
            let predecessor_snapshot = predecessor_snapshot.filter(|_| capture.is_some());
            self.validate_compaction_manifest(&manifest)?;
            self.require_protection_named(requested_capabilities, previous_pointer.is_none())?;
            if let Some(update) = pull {
                let observed = previous_pointer
                    .as_ref()
                    .map(|_| manifest.revision_ulid.as_str());
                if !manifest.uses_worker_pull()
                    && (observed.is_some()
                        || self
                            .storage
                            .head_raw(arco_core::FlowPaths::orchestration_manifest_path())
                            .await?
                            .is_some())
                {
                    return Err(Error::configuration(
                        "worker pull requires a fresh exclusive workspace",
                    ));
                }
                if observed != update.expected_revision.as_deref() {
                    return Err(pull_recheck());
                }
                if let Some((predecessor, _)) = update.preloaded_projection
                    && (!manifest.uses_worker_pull()
                        || manifest.manifest_id != predecessor.manifest_id
                        || manifest.revision_ulid != predecessor.revision_ulid
                        || manifest.epoch != predecessor.epoch
                        || !manifest.shares_projection(predecessor))
                {
                    return Err(pull_recheck());
                }
            } else if manifest.uses_worker_pull() {
                return Err(Error::configuration(
                    "worker pull owns compaction for this workspace",
                ));
            }
            let mut visible_pointer_version = pointer_version.clone();
            let previous_manifest = manifest.clone();
            let from_genesis = previous_pointer.is_none()
                && pull.is_none()
                && self
                    .storage
                    .head_raw(arco_core::FlowPaths::orchestration_manifest_path())
                    .await?
                    .is_none();
            let has_lease_expiry =
                super::manifest::manifest_supports(&manifest, super::manifest::LEASE_EXPIRY_V1);
            // Compactors configured as ready publish the lease-expiry marker.
            // Once published, it is never removed.
            let lease_expiry_enabled = has_lease_expiry || self.lease_expiry_fold_supported;

            let po = fold_capabilities::PARTITION_MATERIALIZATION_ORDER_V1;
            let verified_output = fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
            let activate_existing_workspace = self.partition_materialization_order_ready
                && manifest.fold_capabilities.contains(verified_output)
                && !manifest.fold_capabilities.contains(po);

            // A capability-only request still publishes, so the barrier exists
            // before any work that depends on it is written.
            let claim_only = push_claim.is_some() && previous_pointer.is_some();
            let legacy_empty = pull.is_none()
                && fencing_token.is_none()
                && !activate_existing_workspace
                && has_lease_expiry == lease_expiry_enabled
                && replay.is_none_or(|m| m.manifest_id == super::manifest::INITIAL_MANIFEST_ID);
            if event_paths.is_empty()
                && requested_capabilities.is_subset(&manifest.fold_capabilities)
                && (claim_only || legacy_empty)
            {
                if matches!(capture, Some(PushCaptureTarget::Durable(_))) {
                    return Err(Error::configuration("durable push produced no publication"));
                }
                let mut visibility_status = CompactionVisibility::Visible;
                let mut repair_pending = false;
                if previous_pointer.is_none() {
                    // The pending pointer has no selected snapshot yet, so the first one has
                    // no immutable predecessor. A manifest read from the
                    // retired legacy root would otherwise keep that mutable
                    // object's link, which a build before v0.1.5 set to the
                    // legacy root itself (#500).
                    manifest.previous_manifest_path = None;
                    if from_genesis {
                        manifest.replay = Some(self.publication_replay(mode, true, false));
                        manifest.publication_witness =
                            Some(OrchestrationPublicationWitness { events: Vec::new() });
                    } else {
                        // A mutable legacy manifest has no independent genesis proof.
                        manifest.replay = None;
                    }
                    match Box::pin(self.publish_manifest(
                        &manifest,
                        Some(&previous_manifest),
                        &pointer_version,
                        previous_pointer.as_ref(),
                        previous_pointer_bytes.as_ref(),
                        fencing_token,
                        lock_path,
                        None,
                    ))
                    .await
                    {
                        Ok(outcome) => {
                            visibility_status = outcome.visibility_status();
                            repair_pending = outcome.repair_pending();
                            if let Some(pointer_version) = outcome.pointer_version() {
                                visible_pointer_version = pointer_version.to_string();
                            }
                        }
                        Err(publish_error) => {
                            if let (Some(delay_ms), Some(retry_reason)) = (
                                should_retry_publish_error(&publish_error, retry_attempt),
                                publish_error.retry_reason(),
                            ) {
                                record_compaction_publish_retry(
                                    self.durability_mode,
                                    retry_reason,
                                    retry_attempt + 1,
                                    delay_ms,
                                );
                                wait_for_publish_retry(delay_ms).await;
                                continue 'retry;
                            }
                            let error = Box::pin(self.publish_failure(publish_error)).await;
                            record_compaction_metrics(
                                self.durability_mode,
                                ack_started.elapsed(),
                                &manifest,
                                CompactionVisibility::Visible,
                                "error",
                            );
                            return Err(error);
                        }
                    }
                }
                if let Some(claim) = push_claim {
                    claim
                        .verify(&self.storage, &visible_pointer_version)
                        .await?;
                }
                record_compaction_metrics(
                    self.durability_mode,
                    ack_started.elapsed(),
                    &manifest,
                    visibility_status,
                    "success",
                );
                let published = previous_pointer.is_none()
                    && carries_fence(visibility_status, &manifest, fencing_token);
                return Ok(CompactionResult {
                    events_processed: 0,
                    delta_id: None,
                    manifest_id: manifest.manifest_id,
                    manifest_revision: manifest.revision_ulid,
                    pointer_version: visible_pointer_version,
                    visibility_status,
                    repair_pending,
                    published,
                });
            }

            // The pull decision loaded this exact selected projection under the fence.
            let mut state =
                if let Some((_, fold)) = pull.and_then(|update| update.preloaded_projection) {
                    fold.clone()
                } else {
                    self.load_current_state(&manifest).await?
                };
            state.tenant_secret.clone_from(&self.tenant_secret);
            let base_state = state.clone();

            let loaded_events;
            let events = if let Some((_, events)) = push {
                events
            } else {
                loaded_events = self.load_compaction_events(&event_paths, pull).await?;
                &loaded_events
            };

            let required_capabilities =
                self.compaction_requirements(&manifest, events, requested_capabilities)?;
            // Deltas keep acceptance (chain) order in every workspace whose
            // selected manifest carries the fold-capability barrier, whether or
            // not lease expiry is enabled. Only readers that implement the
            // barrier can read such a manifest, and they all merge ordered
            // deltas, so a later accepted row survives a reload even when its
            // event ID sorts below the row it replaced. Workspaces without a
            // capability keep the original merge rule, so their histories
            // reload unchanged.
            let task_acceptance_ordered = lease_expiry_enabled
                || !manifest.fold_capabilities.is_empty()
                || !required_capabilities.is_empty();
            state.partition_materialization_order =
                manifest.fold_capabilities.contains(po) || required_capabilities.contains(po);
            // What this publication records decides, never a setting or the build,
            // so a history replays to its recorded result.
            let completion_record = fold_capabilities::COMPLETION_RECORD_V1;
            if manifest.fold_capabilities.contains(completion_record)
                || required_capabilities.contains(completion_record)
            {
                state.begin_recount();
            }

            // Fold events into state, advancing the retention frontier at
            // deterministic event-order points (see `advance_retention_frontier`).
            // Retention is inert until the delete channel emits, because an
            // expiry with no tombstone resurrects on the next load.
            let mut retention_frontier = manifest
                .watermarks
                .last_committed_event_id
                .as_deref()
                .and_then(event_id_reference_time);
            let mut terminal_authority = pull
                .filter(|update| update.selected_terminal_replay)
                .map(|update| Box::new(update.state.clone()));
            for (_, event) in events {
                if self.tombstone_mode.emits()
                    && let Some(reference) = advance_retention_frontier(
                        &mut state,
                        &mut retention_frontier,
                        &event.event_id,
                    )
                {
                    let expired = expired_terminal_runs(&state, reference, &self.retention_limits);
                    if let (Some(before), Some(authority)) =
                        (manifest.worker_pull.as_ref(), terminal_authority.as_mut())
                        && !expired.is_empty()
                    {
                        Box::pin(authority.capture_expiring_terminal(
                            &self.storage,
                            before,
                            &state,
                            &expired,
                        ))
                        .await;
                    }
                    prune_terminal_runs(&mut state, &expired);
                }
                let rivers_retry = match (&event.data, pull) {
                    (
                        OrchestrationEventData::TaskCompletionRecorded { run_id, .. }
                        | OrchestrationEventData::TaskLeaseExpired { run_id, .. },
                        Some(update),
                    ) => update.state.uses_rivers_retry(run_id),
                    _ => false,
                };
                state.fold_event_with_rivers_retry(event, rivers_retry);
                if pull.is_some()
                    && matches!(event.data, OrchestrationEventData::TaskHeartbeat { .. })
                {
                    // This profile orders renewal through the selected lease and exact inline fact.
                    state.idempotency_keys.remove(&event.idempotency_key);
                }
            }
            state.partition_materialization_order = false;
            state.end_recount();
            if replay.is_some()
                && let Some(timer_id) = state.clock_timer()
            {
                return Err(replay::clock_timer(timer_id));
            }

            #[cfg(test)]
            if let (Some(update), Some(before)) = (pull, manifest.worker_pull.as_ref())
                && !update
                    .state
                    .fixture_terminal_cut_matches(before, &base_state, &state)
            {
                return Err(Error::configuration(
                    "fixture terminal cut differs from the retention fold",
                ));
            }

            // Compute delta state (rows changed by this batch) and the
            // tombstones for rows deleted by this batch.
            let delta_state = delta_from_states(&base_state, &state);
            let deletions = if self.tombstone_mode.emits() {
                deletions_from_states(&base_state, &state)
            } else {
                DeltaDeletions::default()
            };
            let has_delta = !delta_state_is_empty(&delta_state) || !deletions.is_empty();

            // Count rows
            let row_counts = RowCounts {
                runs: u32::try_from(delta_state.runs.len()).unwrap_or(u32::MAX),
                tasks: u32::try_from(delta_state.tasks.len()).unwrap_or(u32::MAX),
                catalog_run_index: u32::try_from(delta_state.catalog_run_index.len())
                    .unwrap_or(u32::MAX),
                dep_satisfaction: u32::try_from(delta_state.dep_satisfaction.len())
                    .unwrap_or(u32::MAX),
                timers: u32::try_from(delta_state.timers.len()).unwrap_or(u32::MAX),
                dispatch_outbox: u32::try_from(delta_state.dispatch_outbox.len())
                    .unwrap_or(u32::MAX),
                sensor_state: u32::try_from(delta_state.sensor_state.len()).unwrap_or(u32::MAX),
                sensor_evals: u32::try_from(delta_state.sensor_evals.len()).unwrap_or(u32::MAX),
                run_key_index: u32::try_from(delta_state.run_key_index.len()).unwrap_or(u32::MAX),
                run_key_conflicts: u32::try_from(delta_state.run_key_conflicts.len())
                    .unwrap_or(u32::MAX),
                partition_status: u32::try_from(delta_state.partition_status.len())
                    .unwrap_or(u32::MAX),
                idempotency_keys: u32::try_from(delta_state.idempotency_keys.len())
                    .unwrap_or(u32::MAX),
                schedule_definitions: u32::try_from(delta_state.schedule_definitions.len())
                    .unwrap_or(u32::MAX),
                schedule_state: u32::try_from(delta_state.schedule_state.len()).unwrap_or(u32::MAX),
                schedule_ticks: u32::try_from(delta_state.schedule_ticks.len()).unwrap_or(u32::MAX),
                backfills: u32::try_from(delta_state.backfills.len()).unwrap_or(u32::MAX),
                backfill_chunks: u32::try_from(delta_state.backfill_chunks.len())
                    .unwrap_or(u32::MAX),
            };

            // Create L0 delta entry when changes exist
            let first_event = events
                .first()
                .map(|e| e.1.event_id.clone())
                .unwrap_or_default();
            let last_event = events
                .last()
                .map(|e| e.1.event_id.clone())
                .unwrap_or_default();
            let delta_created_at = Utc::now();
            let event_range = EventRange {
                from_event: first_event.clone(),
                to_event: last_event.clone(),
                event_count: u32::try_from(events.len()).unwrap_or(u32::MAX),
            };

            let should_merge_to_base = replay.and_then(|m| m.replay.as_ref()).map_or_else(
                || {
                    if has_delta {
                        let mut projected_manifest = manifest.clone();
                        projected_manifest.l0_deltas.push(L0Delta {
                            delta_id: "pending".to_string(),
                            created_at: delta_created_at,
                            event_range: event_range.clone(),
                            tables: TablePaths::default(),
                            row_counts: row_counts.clone(),
                            deletions: None,
                            deletion_count: deletions.total(),
                            task_acceptance_ordered,
                        });
                        projected_manifest.l0_count += 1;
                        projected_manifest.should_compact_l0()
                    } else {
                        manifest.should_compact_l0()
                    }
                },
                |inputs| inputs.merged_to_base,
            );

            let had_existing_l0 = !manifest.l0_deltas.is_empty();
            let mut delta_id = None;
            let storage_changed = if should_merge_to_base {
                let snapshot_id = Ulid::new().to_string();
                let base_tables = match self.write_base_snapshot_parquet(&snapshot_id, &state).await
                {
                    Ok(paths) => paths,
                    Err(error) => {
                        if let Some(delay_ms) =
                            should_retry_l0_write_conflict(&error, retry_attempt)
                        {
                            wait_for_publish_retry(delay_ms).await;
                            continue 'retry;
                        }
                        return Err(error);
                    }
                };

                manifest.base_snapshot = BaseSnapshot {
                    snapshot_id: Some(snapshot_id),
                    published_at: Utc::now(),
                    tables: base_tables,
                    delete_channel_version: if self.tombstone_mode.emits() {
                        BASE_SNAPSHOT_DELETE_CHANNEL_VERSION
                    } else {
                        0
                    },
                };
                manifest.l0_deltas.clear();
                manifest.l0_count = 0;
                had_existing_l0 || has_delta
            } else if has_delta {
                let new_delta_id = Ulid::new().to_string();
                let delta_paths = match self.write_delta_parquet(&new_delta_id, &delta_state).await
                {
                    Ok(paths) => paths,
                    Err(error) => {
                        if let Some(delay_ms) =
                            should_retry_l0_write_conflict(&error, retry_attempt)
                        {
                            wait_for_publish_retry(delay_ms).await;
                            continue 'retry;
                        }
                        return Err(error);
                    }
                };
                // Every delta an emitting compactor writes carries a deletions
                // artifact, including an empty one. The artifact's presence is
                // the required-understanding marker: a writer that does not
                // understand the delete channel drops the reference while
                // preserving `schema_version`, and the resulting contradiction
                // is what `validate_delete_channel` fails closed on.
                let deletions_artifact = if self.tombstone_mode.emits() {
                    match self.write_delta_deletions(&new_delta_id, &deletions).await {
                        Ok(artifact) => Some(artifact),
                        Err(error) => {
                            if let Some(delay_ms) =
                                should_retry_l0_write_conflict(&error, retry_attempt)
                            {
                                wait_for_publish_retry(delay_ms).await;
                                continue 'retry;
                            }
                            return Err(error);
                        }
                    }
                } else {
                    None
                };
                manifest.l0_deltas.push(L0Delta {
                    delta_id: new_delta_id.clone(),
                    created_at: delta_created_at,
                    event_range,
                    tables: delta_paths,
                    row_counts,
                    deletions: deletions_artifact,
                    deletion_count: deletions.total(),
                    task_acceptance_ordered,
                });
                manifest.l0_count += 1;
                delta_id = Some(new_delta_id);
                true
            } else {
                false
            };

            if let (Some(before), Some(authority)) =
                (manifest.worker_pull.as_ref(), terminal_authority.as_mut())
            {
                // The same deletion diff proves expiry in an L0 delta or a direct base rewrite.
                authority.retain_expired_terminal(before, storage_changed.then_some(&deletions));
            }

            // Declare the delete channel only once every artifact the marker
            // promises is actually present. A workspace flipped to emission
            // while it still holds understand-only deltas keeps declaring the
            // legacy version until those deltas merge away, so the declaration
            // is never a lie a later reader has to fail closed on.
            if self.tombstone_mode.emits() && manifest.delete_channel_markers_complete() {
                manifest.promote_base_schema(MANIFEST_SCHEMA_VERSION_DELETE_CHANNEL);
            }

            let watermark_changed =
                update_watermarks(&mut manifest, events, &last_event, self.durability_mode);
            if watermark_changed && let Some(selected) = replay {
                manifest.watermarks.last_processed_at = selected.watermarks.last_processed_at;
            }
            let feature_changed = !has_lease_expiry && lease_expiry_enabled;
            // Work that depends on a fold capability enables it on the same
            // barrier as every other capability.
            let requirements_changed = required_capabilities
                .iter()
                .any(|capability| !manifest.fold_capabilities.contains(capability));
            for capability in &required_capabilities {
                manifest.enable_fold_capability(capability);
            }
            let manifest_changed = storage_changed
                || watermark_changed
                || pull.is_some()
                || feature_changed
                || requirements_changed
                || (push_claim.is_some() && previous_pointer.is_none())
                || (event_paths.is_empty() && (fencing_token.is_some() || replay.is_some()));
            if let Some(update) = pull {
                manifest.promote_base_schema(super::manifest::MANIFEST_SCHEMA_VERSION_WORKER_PULL);
                let mut authority =
                    terminal_authority.map_or_else(|| update.state.clone(), |authority| *authority);
                // Only the pointer-selected manifest admits inline facts. Raw ledger listings
                // cannot discover, replay, or grant authority from an abandoned proposal.
                authority.events.clone_from(&update.events);
                manifest.worker_pull = Some(authority);
                manifest.publication_witness = None;
                manifest.replay = None;
                manifest.watermarks.last_processed_file = None;
            } else if manifest_changed {
                manifest.replay =
                    Some(self.publication_replay(mode, from_genesis, should_merge_to_base));
                let witnessed_events = events
                    .iter()
                    .map(|(_, event)| event.clone())
                    .collect::<Vec<_>>();
                manifest.publication_witness = Some(
                    OrchestrationPublicationWitness::for_events(&witnessed_events)
                        .map_err(|message| Error::Serialization { message })?,
                );
            }
            if lease_expiry_enabled {
                manifest.enable_fold_capability(super::manifest::LEASE_EXPIRY_V1);
            }

            if matches!(capture, Some(PushCaptureTarget::Durable(_))) && !manifest_changed {
                return Err(Error::configuration("durable push produced no publication"));
            }
            let mut visibility_status = CompactionVisibility::Visible;
            let mut repair_pending = false;
            let manifest_revision = if manifest_changed {
                let mut skipped_snapshot = false;
                manifest.manifest_id = if pull.is_some() {
                    // One proposal per lock acquisition, including after an abandoned snapshot.
                    fencing_token
                        .map(super::manifest::format_manifest_id)
                        .ok_or_else(|| {
                            Error::configuration("worker-pull compaction requires a fence")
                        })?
                } else {
                    let mut id =
                        next_manifest_id(&manifest.manifest_id).map_err(Error::serialization)?;
                    if retry_attempt > 0 || event_paths.is_empty() {
                        while self
                            .storage
                            .head_raw(&orchestration_manifest_snapshot_path(&id))
                            .await?
                            .is_some()
                        {
                            skipped_snapshot = true;
                            id = next_manifest_id(&id).map_err(Error::serialization)?;
                        }
                    }
                    id
                };
                manifest.previous_manifest_path = previous_pointer
                    .as_ref()
                    .map(|pointer| pointer.manifest_path.clone());
                let pointer_epoch = previous_pointer.as_ref().map_or(0, |p| p.epoch);
                manifest.epoch = manifest.epoch.max(pointer_epoch);
                if let Some(fencing_token) = fencing_token {
                    manifest.epoch = manifest.epoch.max(fencing_token);
                }

                let new_revision = Ulid::new().to_string();
                manifest.revision_ulid.clone_from(&new_revision);
                // A worker-pull publication stamps the acceptances it first selects with
                // the revision it assigns, in this same candidate. The base manifest ID comes
                // from the pointer this publication read, which shows that its candidate
                // crossed the CAS, so carried stamps from that candidate gain a selected proof.
                if let Some(update) = pull
                    && let Some(authority) = manifest.worker_pull.as_mut()
                {
                    authority.stamp_acceptance_revision(
                        &new_revision,
                        &manifest.manifest_id,
                        previous_pointer
                            .as_ref()
                            .map(|pointer| pointer.manifest_id.as_str()),
                        update.binding_key.expose(),
                    );
                }
                manifest.published_at = Utc::now();
                let authority = push_claim
                    .map(|claim| PublicationAuthority::ClaimedPush {
                        claim,
                        capture: capture.map(|target| PushCapture {
                            target,
                            predecessor_snapshot: predecessor_snapshot.as_ref(),
                            delta_id: delta_id.as_deref(),
                        }),
                    })
                    .or_else(|| pull.map(PublicationAuthority::Pull));
                let publish = Box::pin(self.publish_manifest(
                    &manifest,
                    Some(&previous_manifest),
                    &pointer_version,
                    previous_pointer.as_ref(),
                    previous_pointer_bytes.as_ref(),
                    fencing_token,
                    lock_path,
                    authority,
                ))
                .await;
                if skipped_snapshot
                    && push_claim.is_none()
                    && matches!(
                        publish,
                        Err(PublishManifestError::ConcurrentWrite)
                            | Ok(PublishOutcome::PersistedNotVisible)
                    )
                {
                    // The occupied snapshot may have belonged to a still-publishing twin.
                    if let Some((selected, pointer_version)) =
                        Box::pin(self.selected_batch_after_pointer_race(
                            fencing_token,
                            &manifest,
                            &required_capabilities,
                        ))
                        .await?
                    {
                        record_compaction_metrics(
                            self.durability_mode,
                            ack_started.elapsed(),
                            &selected,
                            CompactionVisibility::Visible,
                            "success",
                        );
                        return Ok(CompactionResult {
                            events_processed: u32::try_from(events.len()).unwrap_or(u32::MAX),
                            delta_id: None,
                            manifest_id: selected.manifest_id,
                            manifest_revision: selected.revision_ulid,
                            pointer_version,
                            visibility_status: CompactionVisibility::Visible,
                            repair_pending: false,
                            // A twin with the same fence and events did.
                            published: Some(selected.epoch) == fencing_token,
                        });
                    }
                    if let Some(&delay_ms) = COMPACTION_PUBLISH_RETRY_DELAYS_MS.get(retry_attempt) {
                        record_compaction_publish_retry(
                            self.durability_mode,
                            PublishRetryReason::ConcurrentWrite,
                            retry_attempt + 1,
                            delay_ms,
                        );
                        wait_for_publish_retry(delay_ms).await;
                        continue 'retry;
                    }
                }
                match publish {
                    Ok(outcome) => {
                        visibility_status = outcome.visibility_status();
                        repair_pending = outcome.repair_pending();
                        if let Some(pointer_version) = outcome.pointer_version() {
                            visible_pointer_version = pointer_version.to_string();
                        }
                    }
                    Err(publish_error) => {
                        if pull.is_some() && publish_error.retry_reason().is_some() {
                            return Err(pull_recheck());
                        }
                        if let (Some(delay_ms), Some(retry_reason)) = (
                            should_retry_publish_error(&publish_error, retry_attempt),
                            publish_error.retry_reason(),
                        ) {
                            record_compaction_publish_retry(
                                self.durability_mode,
                                retry_reason,
                                retry_attempt + 1,
                                delay_ms,
                            );
                            wait_for_publish_retry(delay_ms).await;
                            continue 'retry;
                        }
                        let error = Box::pin(self.publish_failure(publish_error)).await;
                        record_compaction_metrics(
                            self.durability_mode,
                            ack_started.elapsed(),
                            &manifest,
                            CompactionVisibility::Visible,
                            "error",
                        );
                        return Err(error);
                    }
                }
                new_revision
            } else {
                if let Some(claim) = push_claim {
                    claim
                        .verify(&self.storage, &visible_pointer_version)
                        .await?;
                }
                manifest.revision_ulid.clone()
            };

            record_compaction_metrics(
                self.durability_mode,
                ack_started.elapsed(),
                &manifest,
                visibility_status,
                "success",
            );

            let published =
                manifest_changed && carries_fence(visibility_status, &manifest, fencing_token);
            let manifest_id = if let Some(projection) = projection {
                state.rebuild_dependency_graph();
                let manifest_id = manifest.manifest_id.clone();
                *projection = Some((manifest, state));
                manifest_id
            } else {
                manifest.manifest_id
            };
            return Ok(CompactionResult {
                events_processed: u32::try_from(events.len()).unwrap_or(u32::MAX),
                delta_id,
                manifest_id,
                manifest_revision,
                pointer_version: visible_pointer_version,
                visibility_status,
                repair_pending,
                published,
            });
        }

        unreachable!("bounded compaction publish retry loop must return or continue")
    }

    fn validate_claimed_push_mode(&self) -> Result<()> {
        if self.durability_mode != DurabilityMode::Visible {
            return Err(Error::configuration(
                "claimed push compaction requires visible durability",
            ));
        }
        Ok(())
    }

    /// Judges the predecessor of a claimed push, before anything is written.
    async fn validate_push_predecessor(
        &self,
        pointer: &DecodedPointer,
    ) -> Result<OrchestrationManifest> {
        let (manifest, _) = self
            .manifest_and_snapshot(&pointer.logical, pointer.protected)
            .await?;
        let _admission = self.admit(pointer, &manifest).await?;
        self.validate_compaction_manifest(&manifest)?;
        if manifest.uses_worker_pull() {
            return Err(Error::configuration(
                "worker pull owns compaction for this workspace",
            ));
        }
        Ok(manifest)
    }

    fn validate_compaction_manifest(&self, manifest: &OrchestrationManifest) -> Result<()> {
        // Fail closed when a writer without delete-channel support stripped
        // the tombstones out of a manifest that declares them: folding it
        // forward would republish resurrected rows.
        manifest
            .validate_delete_channel()
            .map_err(|message| Error::Core(arco_core::Error::Validation { message }))?;
        // Emission is one-way per workspace. A compactor with the flag off
        // would append tombstone-free deltas to a manifest that promises
        // tombstones, which is the same strip a pre-change binary performs.
        if manifest.declares_delete_channel() && !self.tombstone_mode.emits() {
            return Err(Error::Core(arco_core::Error::Validation {
                message: format!(
                    "orchestration manifest declares the delta delete channel \
                     (schema_version {}) but this compactor has tombstone emission \
                     disabled; set {DELTA_TOMBSTONES_ENV}=1 on every process that \
                     compacts this workspace",
                    manifest.schema_version
                ),
            }));
        }
        Ok(())
    }

    async fn load_compaction_events(
        &self,
        event_paths: &[String],
        pull: Option<&PullUpdate<'_>>,
    ) -> Result<Vec<(String, OrchestrationEvent)>> {
        self.load_compaction_events_with_limit(event_paths, pull, None)
            .await
    }

    async fn load_compaction_events_with_limit(
        &self,
        event_paths: &[String],
        pull: Option<&PullUpdate<'_>>,
        max_event_bytes: Option<usize>,
    ) -> Result<Vec<(String, OrchestrationEvent)>> {
        // Process events
        let mut events = Vec::new();
        if let Some(update) = pull {
            for event in &update.events {
                let path = LedgerWriter::event_path(event);
                self.validate_event_scope(&path, event)?;
                events.push((path, event.clone()));
            }
        }
        let mut seen_event_paths = BTreeSet::new();
        for path in event_paths {
            if !seen_event_paths.insert(path) {
                continue;
            }
            let data = if let Some(limit) = max_event_bytes {
                let (bytes, meta) = self.storage.get_bounded_with_meta(path, limit).await?;
                if meta.size != bytes.len() as u64 {
                    return Err(Error::serialization(
                        "inconsistent ledger evidence metadata",
                    ));
                }
                bytes
            } else {
                self.storage.get_raw(path).await?
            };
            let event: OrchestrationEvent =
                serde_json::from_slice(&data).map_err(|e| Error::Serialization {
                    message: format!("failed to parse event at {path}: {e}"),
                })?;
            self.validate_event_scope(path, &event)?;
            let canonical_path = LedgerWriter::event_path(&event);
            if path != &canonical_path {
                return Err(Error::from(arco_core::Error::InvalidInput(format!(
                    "noncanonical event path {path:?}: expected {canonical_path:?}"
                ))));
            }
            events.push((path.clone(), event));
        }

        // Sort within this batch; selected manifest order governs batches.
        events.sort_by(|a, b| a.1.event_id.cmp(&b.1.event_id));

        if events
            .windows(2)
            .any(|pair| matches!(pair, [a, b] if a.1.event_id == b.1.event_id))
        {
            return Err(Error::from(arco_core::Error::InvalidInput(
                "ambiguous duplicate event ID in publication".into(),
            )));
        }

        Ok(events)
    }

    fn compaction_requirements(
        &self,
        manifest: &OrchestrationManifest,
        events: &[(String, OrchestrationEvent)],
        requested_capabilities: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        let po = fold_capabilities::PARTITION_MATERIALIZATION_ORDER_V1;
        let verified_output = fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;
        // Fold-capability barrier: never fold work whose semantics this
        // build does not implement, and record what accepted work depends on.
        let mut required_capabilities =
            fold_capabilities::required_by(events.iter().map(|(_, event)| event));
        required_capabilities.extend(requested_capabilities.iter().cloned());
        if let Some(capability) = fold_capabilities::first_unsupported(&required_capabilities) {
            return Err(Error::Core(arco_core::Error::Validation {
                message: format!(
                    "orchestration events require fold capability '{capability}', which \
                     this compactor does not implement; refusing to fold them"
                ),
            }));
        }
        let verified_workspace = manifest.fold_capabilities.contains(verified_output)
            || required_capabilities.contains(verified_output);
        if required_capabilities.contains(po) && !verified_workspace {
            return Err(Error::configuration(format!(
                "{po} requires {verified_output}"
            )));
        }
        if self.partition_materialization_order_ready && verified_workspace {
            required_capabilities.insert(po.to_owned());
        }
        // Each capability is first enabled only under its own readiness
        // rule (ADR-046). A marker the selected manifest already carries is
        // kept whatever this compactor's configuration.
        if let Some(capability) = required_capabilities.iter().find(|capability| {
            !manifest.fold_capabilities.contains(*capability)
                && !self.fold_capability_ready(capability)
        }) {
            return Err(Error::Core(arco_core::Error::Validation {
                message: format!(
                    "fold capability '{capability}' is not ready on this compactor; \
                     refusing to enable it{}",
                    fold_capability_readiness_hint(capability)
                ),
            }));
        }
        Ok(required_capabilities)
    }

    /// A pointer write is also lost when the pointer is gone. That needs an
    /// operator, unlike losing to another writer.
    async fn publish_failure(&self, error: PublishManifestError) -> Error {
        if matches!(error, PublishManifestError::ConcurrentWrite)
            && matches!(
                self.storage
                    .head_raw(orchestration_manifest_pointer_path())
                    .await,
                Ok(None)
            )
        {
            return super::bootstrap::missing_pointer(&self.storage).await;
        }
        error.into()
    }

    // Replicas with different rollout settings can select different manifest features.
    // This acknowledgement proves only the fenced event batch.
    async fn selected_batch_after_pointer_race(
        &self,
        fencing_token: Option<u64>,
        proposal: &OrchestrationManifest,
        required_capabilities: &BTreeSet<String>,
    ) -> Result<Option<(OrchestrationManifest, String)>> {
        let (selected, version, pointer, _) = self
            .read_manifest_with_version(ReadPointer::LegacyWrite)
            .await?;
        if pointer.is_some()
            && Some(selected.epoch) == fencing_token
            && selected.publication_witness == proposal.publication_witness
            && required_capabilities.is_subset(&selected.fold_capabilities)
            // Recheck that selection is still current before acknowledging it.
            && self.storage.head_raw(orchestration_manifest_pointer_path()).await?
                .is_some_and(|head| head.version == version)
        {
            return Ok(Some((selected, version)));
        }
        Ok(None)
    }

    async fn validate_publication_lock(
        &self,
        fencing_token: Option<u64>,
        lock_path: Option<&str>,
        claim: Option<&ClaimedPointer<'_>>,
    ) -> Result<()> {
        if let Some(claim) = claim {
            return claim.validate_lock(&self.storage).await;
        }
        self.validate_fencing_lock(fencing_token, lock_path).await
    }

    async fn validate_fencing_lock(
        &self,
        fencing_token: Option<u64>,
        lock_path: Option<&str>,
    ) -> Result<()> {
        let (Some(fencing_token), Some(lock_path)) = (fencing_token, lock_path) else {
            // Each publication comes through here before its first read and again
            // before it writes its manifest snapshot. Push has no later check. From
            // there only the pointer's version stops a publisher that lost its lease.
            if self.workspace.is_protected() && self.access == StorageAccess::Shared {
                return Err(Error::Core(arco_core::Error::Validation {
                    message: "compaction of a protected workspace requires the compaction lock"
                        .into(),
                }));
            }
            return Ok(());
        };

        if lock_path != orchestration_compaction_lock_path() {
            return Err(Error::Core(arco_core::Error::InvalidInput(
                "invalid lock_path".to_string(),
            )));
        }

        let lock = DistributedLock::new(self.storage.backend().clone(), lock_path);
        let lock_info = lock.read_lock_info().await?;

        let Some(lock_info) = lock_info else {
            counter!(
                metric_names::ORCH_COMPACTOR_STALE_FENCING_REJECTS_TOTAL,
                metric_labels::REASON => "lock_missing".to_string(),
            )
            .increment(1);
            return Err(Error::FencingLockUnavailable {
                lock_path: lock_path.to_string(),
                provided: fencing_token,
            });
        };

        if lock_info.is_expired() {
            counter!(
                metric_names::ORCH_COMPACTOR_STALE_FENCING_REJECTS_TOTAL,
                metric_labels::REASON => "lock_expired".to_string(),
            )
            .increment(1);
            return Err(Error::FencingLockUnavailable {
                lock_path: lock_path.to_string(),
                provided: fencing_token,
            });
        }

        if lock_info.sequence_number != fencing_token {
            counter!(
                metric_names::ORCH_COMPACTOR_STALE_FENCING_REJECTS_TOTAL,
                metric_labels::REASON => "stale_token".to_string(),
            )
            .increment(1);
            return Err(Error::StaleFencingToken {
                expected: lock_info.sequence_number,
                provided: fencing_token,
            });
        }

        Ok(())
    }

    /// Reads the current manifest and pointer CAS version.
    async fn read_manifest_with_version(
        &self,
        mode: ReadPointer,
    ) -> Result<(
        OrchestrationManifest,
        String,
        Option<OrchestrationManifestPointer>,
        Option<Bytes>,
    )> {
        let observation = pointer::read_as(&self.storage, self.workspace, mode).await?;
        let version = observation
            .physical_version
            .ok_or_else(|| Error::storage("orchestration pointer read has no physical version"))?;
        let (manifest, version, pointer, logical_bytes, _) = self
            .manifest_with_pointer_version(&observation.decoded, version)
            .await?;
        if matches!(mode, ReadPointer::LegacyWrite) {
            let _admission = self.admit(&observation.decoded, &manifest).await?;
        }
        Ok((manifest, version, pointer, logical_bytes))
    }

    async fn manifest_with_pointer_version(
        &self,
        decoded: &DecodedPointer,
        version: String,
    ) -> Result<(
        OrchestrationManifest,
        String,
        Option<OrchestrationManifestPointer>,
        Option<Bytes>,
        Option<Bytes>,
    )> {
        let (manifest, snapshot) = self
            .manifest_and_snapshot(&decoded.logical, decoded.protected)
            .await?;
        let LogicalPointer::Selected(pointer) = &decoded.logical else {
            return Ok((manifest, version, None, None, None));
        };
        Ok((
            manifest,
            version,
            Some(pointer.clone()),
            Some(decoded.logical_bytes.clone()),
            snapshot,
        ))
    }

    async fn read_manifest_selection(
        &self,
        legacy_effects: bool,
    ) -> Result<(OrchestrationManifest, bool)> {
        let observation = pointer::read_as(
            &self.storage,
            self.workspace,
            ReadPointer::Manifest { legacy_effects },
        )
        .await?;
        let (manifest, _) = self
            .manifest_and_snapshot(&observation.decoded.logical, observation.decoded.protected)
            .await?;
        if legacy_effects {
            let _admission = self.admit(&observation.decoded, &manifest).await?;
        }
        Ok((
            manifest,
            matches!(observation.decoded.logical, LogicalPointer::Selected(_)),
        ))
    }

    pub(in crate::orchestration) async fn manifest_for_pointer(
        &self,
        logical: &LogicalPointer,
    ) -> Result<OrchestrationManifest> {
        self.manifest_and_snapshot(logical, None)
            .await
            .map(|(manifest, _)| manifest)
    }

    async fn manifest_and_snapshot(
        &self,
        logical: &LogicalPointer,
        protected: Option<ProtectedIds>,
    ) -> Result<(OrchestrationManifest, Option<Bytes>)> {
        let LogicalPointer::Selected(pointer) = logical else {
            let legacy_path = arco_core::FlowPaths::orchestration_manifest_path();
            let manifest = if self.storage.head_raw(legacy_path).await?.is_some() {
                if protected.is_some() {
                    // A protected history starts empty, so it cannot start from this.
                    return Err(protection::requires_recreation(
                        "it has a legacy manifest but never published",
                    ));
                }
                let bytes = self.storage.get_raw(legacy_path).await?;
                let legacy = parse_manifest(&bytes, |e| {
                    Error::serialization(format!("failed to parse legacy manifest: {e}"))
                })?;
                if legacy.uses_worker_pull() {
                    return Err(arco_core::Error::PreconditionFailed {
                        message: "worker pull requires pointer-selected authority".into(),
                    }
                    .into());
                }
                legacy
            } else {
                OrchestrationManifest::new(Ulid::new().to_string())
            };
            return Ok((manifest, None));
        };

        let manifest_data = match self.storage.get_raw(&pointer.manifest_path).await {
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. })
                if protected.is_some() =>
            {
                return Err(protection::damaged_state(
                    "the manifest that its pointer selects is missing",
                ));
            }
            read => read?,
        };
        let mut manifest = match protected {
            Some(ids) => {
                parse_protected_manifest(&manifest_data, ids.origin_id, &pointer.manifest_id)?
            }
            None => parse_manifest(&manifest_data, |e| {
                Error::serialization(format!("failed to parse manifest: {e}"))
            })?,
        };

        // One publication writes both with one epoch, and a claim keeps the pointer that
        // it wraps. The lower of two epochs would become the floor of the next lease.
        if protected.is_some() && manifest.epoch != pointer.epoch {
            return Err(protection::damaged_state(
                "its manifest does not have the epoch of its pointer",
            ));
        }

        if manifest.uses_worker_pull()
            && (manifest.manifest_id != pointer.manifest_id
                || manifest.epoch != pointer.epoch
                || pointer.manifest_path
                    != orchestration_manifest_snapshot_path(&pointer.manifest_id))
        {
            return Err(Error::serialization(
                "worker-pull pointer and selected manifest diverged",
            ));
        }
        manifest.manifest_id.clone_from(&pointer.manifest_id);
        manifest.epoch = manifest.epoch.max(pointer.epoch);

        Ok((manifest, Some(manifest_data)))
    }

    async fn read_manifest_for_root_token(
        &self,
        read_token: &str,
    ) -> Result<OrchestrationManifest> {
        let tx_id = parse_root_read_token(read_token)?;
        let tx_record_path = ControlPlaneTxPaths::record(ControlPlaneTxDomain::Root, tx_id);
        let tx_record_bytes = self.storage.get_raw(&tx_record_path).await?;
        let tx_record: RootTxRecord = serde_json::from_slice(&tx_record_bytes).map_err(|e| {
            Error::serialization(format!("failed to parse root transaction record: {e}"))
        })?;

        if tx_record.status != ControlPlaneTxStatus::Visible {
            return Err(Error::Core(arco_core::Error::PreconditionFailed {
                message: format!("root transaction '{tx_id}' is not visible"),
            }));
        }

        let super_manifest_path = tx_record
            .result
            .as_ref()
            .map(|result| result.super_manifest_path.as_str())
            .filter(|path| !path.is_empty())
            .ok_or_else(|| {
                Error::Core(arco_core::Error::Validation {
                    message: format!(
                        "visible root transaction '{tx_id}' is missing super_manifest_path"
                    ),
                })
            })?;

        let super_manifest_bytes = self.storage.get_raw(super_manifest_path).await?;
        let super_manifest: RootTxManifest = serde_json::from_slice(&super_manifest_bytes)
            .map_err(|e| {
                Error::serialization(format!("failed to parse root super-manifest: {e}"))
            })?;

        let orchestration = super_manifest
            .domains
            .get(&ControlPlaneTxDomain::Orchestration)
            .ok_or_else(|| {
                Error::Core(arco_core::Error::resource_not_found(
                    "root transaction domain",
                    "orchestration",
                ))
            })?;

        let manifest_bytes = self.storage.get_raw(&orchestration.manifest_path).await?;
        parse_manifest(&manifest_bytes, |e| {
            Error::serialization(format!("failed to parse pinned manifest: {e}"))
        })
    }

    pub(crate) async fn selected_worker_pull_manifest(
        &self,
    ) -> Result<Option<OrchestrationManifest>> {
        let (manifest, selected) = self.read_manifest_selection(true).await?;
        Ok((selected && manifest.uses_worker_pull()).then_some(manifest))
    }

    pub(in crate::orchestration) async fn read_worker_pull_manifest(
        &self,
        published: &CompactionResult,
        claim: Option<&ClaimedPointer<'_>>,
    ) -> Result<Option<OrchestrationManifest>> {
        let selected = if let Some(claim) = claim {
            if published.pointer_version == claim.version {
                return Ok(None);
            }
            let decoded = claim
                .verify(&self.storage, &published.pointer_version)
                .await?;
            self.manifest_for_pointer(&decoded.logical).await?
        } else {
            let (selected, version, _, _) = self
                .read_manifest_with_version(ReadPointer::Versioned)
                .await?;
            if version != published.pointer_version {
                return Ok(None);
            }
            selected
        };
        if published.visibility_status != CompactionVisibility::Visible
            || selected.manifest_id != published.manifest_id
            || selected.revision_ulid != published.manifest_revision
        {
            return Ok(None);
        }

        Ok(Some(selected))
    }

    pub(crate) async fn load_manifest_projection(
        &self,
        manifest: &OrchestrationManifest,
    ) -> Result<FoldState> {
        let mut state = self.load_current_state(manifest).await?;
        state.tenant_secret.clone_from(&self.tenant_secret);
        Ok(state)
    }

    /// Returns the pointer-selected orchestration manifest, or `None` when the
    /// workspace has not published one.
    ///
    /// # Errors
    ///
    /// Returns an error if the pointer or the manifest it selects cannot be read.
    pub async fn visible_manifest(&self) -> Result<Option<OrchestrationManifest>> {
        let (manifest, selected) = self.read_manifest_selection(false).await?;
        Ok(selected.then_some(manifest))
    }

    pub(crate) async fn visible_manifest_for_legacy_effects(
        &self,
    ) -> Result<Option<OrchestrationManifest>> {
        let (manifest, selected) = self.read_manifest_selection(true).await?;
        Ok(selected.then_some(manifest))
    }

    /// Loads the selected manifest without reading projection artifacts.
    ///
    /// # Errors
    ///
    /// Returns an error if the pointer or manifest cannot be read or decoded.
    pub async fn load_current_manifest_only(&self) -> Result<OrchestrationManifest> {
        let (manifest, _) = self.read_manifest_selection(false).await?;
        Ok(manifest)
    }

    /// Loads the selected manifest before a legacy operation stages effects.
    ///
    /// # Errors
    ///
    /// Refuses a claimed pointer or an unreadable selection.
    pub async fn load_current_manifest_for_legacy_effects(&self) -> Result<OrchestrationManifest> {
        let (manifest, _) = self.read_manifest_selection(true).await?;
        Ok(manifest)
    }

    #[cfg(test)]
    async fn get_or_create_manifest(&self) -> Result<OrchestrationManifest> {
        self.load_current_manifest_only().await
    }

    /// Loads current fold state from base snapshot + L0 deltas.
    async fn load_current_state(&self, manifest: &OrchestrationManifest) -> Result<FoldState> {
        manifest
            .validate_delete_channel()
            .map_err(|message| Error::Core(arco_core::Error::Validation { message }))?;
        let mut state = if let Some(ref snapshot_id) = manifest.base_snapshot.snapshot_id {
            self.load_snapshot_state(snapshot_id, &manifest.base_snapshot.tables)
                .await?
        } else {
            FoldState::new()
        };

        // Read immutable deltas ahead while applying each delta in manifest order.
        let concurrency = if manifest.uses_worker_pull() {
            WORKER_PULL_L0_READ_CONCURRENCY
        } else {
            1
        };
        let mut deltas = manifest.l0_deltas.iter();
        let mut reads: FuturesOrdered<_> = deltas
            .by_ref()
            .take(concurrency)
            .map(|delta| self.load_delta_projection(delta))
            .collect();
        while let Some((delta_state, deletions, task_acceptance_ordered)) = reads.try_next().await?
        {
            state = merge_states(state, delta_state, task_acceptance_ordered);
            if let Some(deletions) = deletions {
                apply_deletions(&mut state, &deletions);
            }
            if let Some(delta) = deltas.next() {
                reads.push_back(self.load_delta_projection(delta));
            }
        }

        // Expired sensor_evals/idempotency rows are pruned only during
        // compaction folds (see `prune_sensor_evals`/`prune_idempotency_keys`),
        // never here: a read-path prune would remove the rows before the fold
        // diffs against base state, so their expiry would never reach the
        // delta tombstone channel and the rows would resurrect from the L0
        // delta chain on every load (the read-path half of #345).
        state.rebuild_dependency_graph();

        Ok(state)
    }

    /// Loads state from a snapshot.
    #[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
    async fn load_snapshot_state(
        &self,
        _snapshot_id: &str,
        tables: &TablePaths,
    ) -> Result<FoldState> {
        let mut state = FoldState::new();

        if let Some(ref runs_path) = tables.runs {
            let data = self.storage.get_raw(runs_path.path()).await?;
            let rows = super::parquet_util::read_runs(&data)?;
            for row in rows {
                state.runs.insert(row.run_id.clone(), row);
            }
        }

        if let Some(ref tasks_path) = tables.tasks {
            let data = self.storage.get_raw(tasks_path.path()).await?;
            let rows = super::parquet_util::read_tasks(&data)?;
            for row in rows {
                state
                    .tasks
                    .insert((row.run_id.clone(), row.task_key.clone()), row);
            }
        }

        for catalog_run_index_path in tables.catalog_run_index_by_org.values() {
            let data = self.storage.get_raw(catalog_run_index_path.path()).await?;
            let rows = super::parquet_util::read_catalog_run_index(&data)?;
            for row in rows {
                state.catalog_run_index.insert(row.primary_key(), row);
            }
        }

        if let Some(ref deps_path) = tables.dep_satisfaction {
            let data = self.storage.get_raw(deps_path.path()).await?;
            let rows = super::parquet_util::read_dep_satisfaction(&data)?;
            for row in rows {
                state.dep_satisfaction.insert(
                    (
                        row.run_id.clone(),
                        row.upstream_task_key.clone(),
                        row.downstream_task_key.clone(),
                    ),
                    row,
                );
            }
        }

        if let Some(ref timers_path) = tables.timers {
            let data = self.storage.get_raw(timers_path.path()).await?;
            let rows = super::parquet_util::read_timers(&data)?;
            for row in rows {
                state.timers.insert(row.timer_id.clone(), row);
            }
        }

        if let Some(ref outbox_path) = tables.dispatch_outbox {
            let data = self.storage.get_raw(outbox_path.path()).await?;
            let rows = super::parquet_util::read_dispatch_outbox(&data)?;
            for row in rows {
                state.dispatch_outbox.insert(row.dispatch_id.clone(), row);
            }
        }

        if let Some(ref sensor_state_path) = tables.sensor_state {
            let data = self.storage.get_raw(sensor_state_path.path()).await?;
            let rows = super::parquet_util::read_sensor_state(&data)?;
            for row in rows {
                state.sensor_state.insert(row.sensor_id.clone(), row);
            }
        }

        if let Some(ref sensor_evals_path) = tables.sensor_evals {
            let data = self.storage.get_raw(sensor_evals_path.path()).await?;
            let rows = super::parquet_util::read_sensor_evals(&data)?;
            for row in rows {
                state.sensor_evals.insert(row.eval_id.clone(), row);
            }
        }

        if let Some(ref backfills_path) = tables.backfills {
            let data = self.storage.get_raw(backfills_path.path()).await?;
            let rows = super::parquet_util::read_backfills(&data)?;
            for row in rows {
                state.backfills.insert(row.backfill_id.clone(), row);
            }
        }

        if let Some(ref backfill_chunks_path) = tables.backfill_chunks {
            let data = self.storage.get_raw(backfill_chunks_path.path()).await?;
            let rows = super::parquet_util::read_backfill_chunks(&data)?;
            for row in rows {
                state.backfill_chunks.insert(row.chunk_id.clone(), row);
            }
        }

        if let Some(ref run_key_index_path) = tables.run_key_index {
            let data = self.storage.get_raw(run_key_index_path.path()).await?;
            let rows = super::parquet_util::read_run_key_index(&data)?;
            for row in rows {
                state.run_key_index.insert(row.run_key.clone(), row);
            }
        }

        if let Some(ref run_key_conflicts_path) = tables.run_key_conflicts {
            let data = self.storage.get_raw(run_key_conflicts_path.path()).await?;
            let rows = super::parquet_util::read_run_key_conflicts(&data)?;
            for row in rows {
                let conflict_id = format!("conflict:{}:{}", row.run_key, row.conflicting_event_id);
                state.run_key_conflicts.insert(conflict_id, row);
            }
        }

        if let Some(ref partition_status_path) = tables.partition_status {
            let data = self.storage.get_raw(partition_status_path.path()).await?;
            let rows = read_partition_status(&data)?;
            for row in rows {
                let key = (row.asset_key.clone(), row.partition_key.clone());
                state.partition_status.insert(key, row);
            }
        }

        if let Some(ref idempotency_keys_path) = tables.idempotency_keys {
            let data = self.storage.get_raw(idempotency_keys_path.path()).await?;
            let rows = super::parquet_util::read_idempotency_keys(&data)?;
            for row in rows {
                state
                    .idempotency_keys
                    .insert(row.idempotency_key.clone(), row);
            }
        }

        self.load_schedule_tables(&mut state, tables).await?;

        Ok(state)
    }

    async fn load_schedule_tables(&self, state: &mut FoldState, tables: &TablePaths) -> Result<()> {
        if let Some(ref schedule_definitions_path) = tables.schedule_definitions {
            let data = self
                .storage
                .get_raw(schedule_definitions_path.path())
                .await?;
            let rows = super::parquet_util::read_schedule_definitions(&data)?;
            for row in rows {
                state
                    .schedule_definitions
                    .insert(row.schedule_id.clone(), row);
            }
        }

        if let Some(ref schedule_state_path) = tables.schedule_state {
            let data = self.storage.get_raw(schedule_state_path.path()).await?;
            let rows = super::parquet_util::read_schedule_state(&data)?;
            for row in rows {
                state.schedule_state.insert(row.schedule_id.clone(), row);
            }
        }

        if let Some(ref schedule_ticks_path) = tables.schedule_ticks {
            let data = self.storage.get_raw(schedule_ticks_path.path()).await?;
            let rows = super::parquet_util::read_schedule_ticks(&data)?;
            for row in rows {
                state.schedule_ticks.insert(row.tick_id.clone(), row);
            }
        }

        Ok(())
    }

    /// Loads state from an L0 delta.
    async fn load_delta_state(&self, delta_id: &str, tables: &TablePaths) -> Result<FoldState> {
        // Same logic as snapshot loading
        self.load_snapshot_state(delta_id, tables).await
    }

    async fn load_delta_projection(
        &self,
        delta: &L0Delta,
    ) -> Result<(FoldState, Option<DeltaDeletions>, bool)> {
        let rows = self
            .load_delta_state(&delta.delta_id, &delta.tables)
            .await?;
        let deletions = if let Some(artifact) = &delta.deletions {
            Some(self.load_delta_deletions(artifact).await?)
        } else {
            None
        };
        Ok((rows, deletions, delta.task_acceptance_ordered))
    }

    /// Writes fold state to L0 delta Parquet files.
    async fn write_delta_parquet(&self, delta_id: &str, state: &FoldState) -> Result<TablePaths> {
        self.write_state_parquet(&orchestration_l0_dir(delta_id), state, false)
            .await
    }

    /// Writes the deleted-key artifact for an L0 delta.
    async fn write_delta_deletions(
        &self,
        delta_id: &str,
        deletions: &DeltaDeletions,
    ) -> Result<TableArtifact> {
        let json = serde_json::to_string_pretty(deletions).map_err(|e| Error::Serialization {
            message: format!("failed to serialize delta deletions: {e}"),
        })?;
        self.write_parquet_artifact(
            &orchestration_l0_dir(delta_id),
            "deletions.json",
            Bytes::from(json),
        )
        .await
    }

    /// Loads the deleted-key artifact referenced by an L0 delta.
    async fn load_delta_deletions(&self, artifact: &TableArtifact) -> Result<DeltaDeletions> {
        let data = self.storage.get_raw(artifact.path()).await?;
        let deletions: DeltaDeletions =
            serde_json::from_slice(&data).map_err(|e| Error::Serialization {
                message: format!(
                    "failed to parse delta deletions at {}: {e}",
                    artifact.path()
                ),
            })?;
        // Unknown deletion schemas fail closed: silently dropping keys this
        // build cannot interpret would resurrect rows the producer deleted.
        deletions.validate_schema_version().map_err(|message| {
            Error::Core(arco_core::Error::Validation {
                message: format!("{} (artifact {})", message, artifact.path()),
            })
        })?;
        Ok(deletions)
    }

    fn validate_event_scope(&self, path: &str, event: &OrchestrationEvent) -> Result<()> {
        let expected_tenant = self.storage.tenant_id();
        let expected_workspace = self.storage.workspace_id();
        if event.tenant_id == expected_tenant && event.workspace_id == expected_workspace {
            return Ok(());
        }

        Err(Error::from(arco_core::Error::InvalidInput(format!(
            "event scope mismatch at {path}: expected tenant_id={expected_tenant:?} workspace_id={expected_workspace:?}, got tenant_id={:?} workspace_id={:?}",
            event.tenant_id, event.workspace_id
        ))))
    }

    /// Writes fold state to an immutable base snapshot directory.
    async fn write_base_snapshot_parquet(
        &self,
        snapshot_id: &str,
        state: &FoldState,
    ) -> Result<TablePaths> {
        self.write_state_parquet(&orchestration_base_snapshot_dir(snapshot_id), state, true)
            .await
    }

    #[allow(clippy::too_many_lines)]
    async fn write_state_parquet(
        &self,
        base_path: &str,
        state: &FoldState,
        include_empty_tables: bool,
    ) -> Result<TablePaths> {
        let mut paths = TablePaths::default();

        macro_rules! write_table {
            ($file:literal, $rows:expr, $encode:expr, $out:expr) => {
                self.write_map_table(base_path, $file, $rows, $encode, $out, include_empty_tables)
                    .await?;
            };
        }

        write_table!("runs.parquet", &state.runs, write_runs, &mut paths.runs);
        write_table!("tasks.parquet", &state.tasks, write_tasks, &mut paths.tasks);
        self.write_catalog_run_index_by_org(
            base_path,
            &state.catalog_run_index,
            &mut paths.catalog_run_index_by_org,
            include_empty_tables,
        )
        .await?;
        write_table!(
            "dep_satisfaction.parquet",
            &state.dep_satisfaction,
            write_dep_satisfaction,
            &mut paths.dep_satisfaction
        );
        write_table!(
            "timers.parquet",
            &state.timers,
            write_timers,
            &mut paths.timers
        );
        write_table!(
            "dispatch_outbox.parquet",
            &state.dispatch_outbox,
            write_dispatch_outbox,
            &mut paths.dispatch_outbox
        );
        write_table!(
            "sensor_state.parquet",
            &state.sensor_state,
            write_sensor_state,
            &mut paths.sensor_state
        );
        write_table!(
            "sensor_evals.parquet",
            &state.sensor_evals,
            write_sensor_evals,
            &mut paths.sensor_evals
        );
        write_table!(
            "run_key_index.parquet",
            &state.run_key_index,
            write_run_key_index,
            &mut paths.run_key_index
        );
        write_table!(
            "run_key_conflicts.parquet",
            &state.run_key_conflicts,
            write_run_key_conflicts,
            &mut paths.run_key_conflicts
        );
        write_table!(
            "partition_status.parquet",
            &state.partition_status,
            write_partition_status,
            &mut paths.partition_status
        );
        write_table!(
            "idempotency_keys.parquet",
            &state.idempotency_keys,
            write_idempotency_keys,
            &mut paths.idempotency_keys
        );
        write_table!(
            "schedule_definitions.parquet",
            &state.schedule_definitions,
            write_schedule_definitions,
            &mut paths.schedule_definitions
        );
        write_table!(
            "schedule_state.parquet",
            &state.schedule_state,
            write_schedule_state,
            &mut paths.schedule_state
        );
        write_table!(
            "schedule_ticks.parquet",
            &state.schedule_ticks,
            write_schedule_ticks,
            &mut paths.schedule_ticks
        );
        write_table!(
            "backfills.parquet",
            &state.backfills,
            write_backfills,
            &mut paths.backfills
        );
        write_table!(
            "backfill_chunks.parquet",
            &state.backfill_chunks,
            write_backfill_chunks,
            &mut paths.backfill_chunks
        );

        Ok(paths)
    }

    async fn write_catalog_run_index_by_org(
        &self,
        base_path: &str,
        rows: &std::collections::HashMap<CatalogRunIndexKey, CatalogRunIndexRow>,
        out: &mut BTreeMap<String, TableArtifact>,
        include_empty_tables: bool,
    ) -> Result<()> {
        if rows.is_empty() {
            if include_empty_tables {
                let org_id = self.storage.tenant_id().to_string();
                let bytes = write_catalog_run_index(&[])?;
                let file = catalog_run_index_org_file(&org_id);
                let artifact = self.write_parquet_artifact(base_path, &file, bytes).await?;
                out.insert(org_id, artifact);
            }
            return Ok(());
        }

        let mut rows_by_org: BTreeMap<String, Vec<CatalogRunIndexRow>> = BTreeMap::new();
        for row in rows.values() {
            rows_by_org
                .entry(row.org_id.clone())
                .or_default()
                .push(row.clone());
        }

        for (org_id, mut org_rows) in rows_by_org {
            org_rows.sort_by(|left, right| {
                left.workspace_id
                    .cmp(&right.workspace_id)
                    .then_with(|| left.run_id.cmp(&right.run_id))
                    .then_with(|| left.task_key.cmp(&right.task_key))
            });
            let bytes = write_catalog_run_index(&org_rows)?;
            let file = catalog_run_index_org_file(&org_id);
            let artifact = self.write_parquet_artifact(base_path, &file, bytes).await?;
            out.insert(org_id, artifact);
        }

        Ok(())
    }

    async fn write_map_table<K, R>(
        &self,
        base_path: &str,
        file: &str,
        rows: &std::collections::HashMap<K, R>,
        encode: fn(&[R]) -> Result<Bytes>,
        out: &mut Option<TableArtifact>,
        include_empty_tables: bool,
    ) -> Result<()>
    where
        K: std::hash::Hash + Eq + Sync,
        R: Clone + Sync,
    {
        if rows.is_empty() && !include_empty_tables {
            return Ok(());
        }

        let bytes = {
            let values: Vec<R> = rows.values().cloned().collect();
            encode(&values)?
        };

        let artifact = self.write_parquet_artifact(base_path, file, bytes).await?;
        *out = Some(artifact);
        Ok(())
    }

    async fn write_parquet_artifact(
        &self,
        base_path: &str,
        file: &str,
        bytes: Bytes,
    ) -> Result<TableArtifact> {
        let checksum_sha256 = sha256_prefixed(&bytes);
        let byte_size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let path = hash_suffixed_artifact_path(base_path, file, &checksum_sha256);
        self.write_parquet_file(&path, bytes).await?;
        Ok(TableArtifact::new(path, checksum_sha256, byte_size))
    }

    /// Writes a Parquet file to storage.
    async fn write_parquet_file(&self, path: &str, bytes: Bytes) -> Result<()> {
        let result = self
            .storage
            .put_raw(path, bytes, WritePrecondition::DoesNotExist)
            .await?;

        match result {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => {
                counter!(
                    metric_names::ORCH_COMPACTOR_OVERWRITE_REJECTS_TOTAL,
                    metric_labels::REASON => "artifact_exists".to_string(),
                )
                .increment(1);
                Err(Error::Core(arco_core::Error::PreconditionFailed {
                    message: format!("immutable parquet artifact already exists: {path}"),
                }))
            }
        }
    }

    /// Publishes a new manifest version.
    ///
    /// This is the only place that writes a pointer after provisioning. It copies
    /// the IDs of a protected workspace from the pointer it replaces.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn publish_manifest(
        &self,
        manifest: &OrchestrationManifest,
        previous_manifest: Option<&OrchestrationManifest>,
        current_pointer_version: &str,
        previous_pointer: Option<&OrchestrationManifestPointer>,
        previous_pointer_bytes: Option<&Bytes>,
        fencing_token: Option<u64>,
        lock_path: Option<&str>,
        authority: Option<PublicationAuthority<'_>>,
    ) -> std::result::Result<PublishOutcome, PublishManifestError> {
        let claim = match authority {
            Some(PublicationAuthority::Pull(update)) => update.pointer_claim,
            Some(PublicationAuthority::ClaimedPush { claim, .. }) => Some(claim),
            None => None,
        };
        let protected = Box::pin(self.predecessor_ids(current_pointer_version, claim)).await?;
        // The first manifest takes the origin. Every later one already has it.
        let first = protected.filter(|_| previous_pointer.is_none());
        let first = first.map(|ids| OrchestrationManifest {
            protected_origin_id: Some(ids.origin_id),
            ..manifest.clone()
        });
        let manifest = first.as_ref().unwrap_or(manifest);
        if manifest.protected_origin_id != protected.map(|ids| ids.origin_id) {
            return Err(protection::damaged_state(
                "its next manifest does not have the origin of its pointer",
            )
            .into());
        }
        let snapshot_path = orchestration_manifest_snapshot_path(&manifest.manifest_id);
        let manifest_json =
            serde_json::to_string_pretty(manifest).map_err(|e| Error::Serialization {
                message: format!("failed to serialize manifest: {e}"),
            })?;

        let pointer_path = orchestration_manifest_pointer_path();
        let parent_pointer_hash = match (previous_pointer, previous_pointer_bytes) {
            (Some(_), Some(pointer_bytes)) => Some(sha256_prefixed(pointer_bytes)),
            (Some(_), None) => {
                return Err(Error::Core(arco_core::Error::Validation {
                    message: "missing logical pointer bytes for pointer succession validation"
                        .to_string(),
                })
                .into());
            }
            (None, _) => None,
        };

        let pointer = OrchestrationManifestPointer {
            manifest_id: manifest.manifest_id.clone(),
            manifest_path: snapshot_path.clone(),
            epoch: manifest.epoch,
            parent_pointer_hash: parent_pointer_hash.clone(),
            updated_at: Utc::now(),
        };
        let pointer_json = Bytes::from(match protected {
            Some(ids) => protection::encode_pointer(ids, &pointer)?,
            None => serde_json::to_vec_pretty(&pointer).map_err(|e| Error::Serialization {
                message: format!("failed to serialize manifest pointer: {e}"),
            })?,
        });
        self.validate_publication_lock(fencing_token, lock_path, claim)
            .await?;

        if let (Some(previous_manifest), Some(previous_pointer), Some(previous_pointer_hash)) = (
            previous_manifest,
            previous_pointer,
            parent_pointer_hash.as_deref(),
        ) {
            manifest
                .validate_succession(previous_manifest)
                .map_err(|message| Error::Core(arco_core::Error::Validation { message }))?;
            pointer
                .validate_succession(previous_pointer, previous_pointer_hash)
                .map_err(|message| Error::Core(arco_core::Error::Validation { message }))?;
        }

        if let Some(PublicationAuthority::ClaimedPush { claim, capture }) = authority {
            return self
                .publish_claimed_push(
                    manifest,
                    &snapshot_path,
                    manifest_json.into(),
                    pointer_json,
                    claim,
                    capture,
                )
                .await;
        }

        let pointer_bytes = match claim {
            Some(claim) => claim.wrap(&pointer_json)?,
            None => pointer_json,
        };
        let durability = match self.durability_mode {
            DurabilityMode::Visible => SnapshotPointerDurability::Visible,
            DurabilityMode::Persisted => SnapshotPointerDurability::Persisted,
        };
        match publish_snapshot_pointer_transaction(
            &self.storage,
            &snapshot_path,
            Bytes::from(manifest_json.clone()),
            pointer_path,
            pointer_bytes,
            Some(current_pointer_version),
            None,
            durability,
            async {
                if let Some(PublicationAuthority::Pull(update)) = authority {
                    self.validate_publication_lock(fencing_token, lock_path, claim)
                        .await
                        .map_err(|error| arco_core::Error::storage(error.to_string()))?;
                    if update
                        .valid_before
                        .is_some_and(|deadline| (update.clock)() >= deadline)
                    {
                        return Err(arco_core::Error::PreconditionFailed {
                            message: PULL_RECHECK.into(),
                        });
                    }
                }
                Ok(())
            },
        )
        .await
        {
            Ok(SnapshotPointerPublishOutcome::Visible {
                pointer_version,
                repair_pending,
            }) => Ok(PublishOutcome::Visible {
                pointer_version,
                repair_pending,
            }),
            Ok(SnapshotPointerPublishOutcome::PersistedNotVisible) => {
                tracing::warn!(
                    manifest_id = %manifest.manifest_id,
                    "pointer CAS lost race in Persisted mode; returning persisted acknowledgement"
                );
                Ok(PublishOutcome::PersistedNotVisible)
            }
            Err(arco_core::Error::PreconditionFailed { message })
                if message
                    == format!("immutable manifest snapshot already exists: {snapshot_path}") =>
            {
                Err(PublishManifestError::SnapshotConflict { snapshot_path })
            }
            Err(arco_core::Error::PreconditionFailed { message })
                if message == "manifest publish failed - concurrent write" =>
            {
                Err(PublishManifestError::ConcurrentWrite)
            }
            Err(arco_core::Error::PreconditionFailed { message }) => {
                Err(PublishManifestError::Other(Error::Core(
                    arco_core::Error::PreconditionFailed { message },
                )))
            }
            Err(error) => Err(PublishManifestError::Other(Error::from(error))),
        }
    }

    #[allow(clippy::too_many_lines)] // Keep attempt admission with the final pointer CAS.
    async fn publish_claimed_push(
        &self,
        manifest: &OrchestrationManifest,
        snapshot_path: &str,
        snapshot_bytes: Bytes,
        logical_bytes: Bytes,
        claim: &ClaimedPointer<'_>,
        capture: Option<PushCapture<'_>>,
    ) -> std::result::Result<PublishOutcome, PublishManifestError> {
        let pointer_bytes = claim.wrap(&logical_bytes)?;
        // Track the final PUT separately from staging and pre-CAS verification.
        if let WriteResult::PreconditionFailed { .. } = self
            .storage
            .put_raw(
                snapshot_path,
                snapshot_bytes.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await?
        {
            return Err(PublishManifestError::SnapshotConflict {
                snapshot_path: snapshot_path.into(),
            });
        }
        claim.verify(&self.storage, &claim.version).await?;

        let publish_error = |status, source| {
            PublishManifestError::Other(Error::ClaimedPushPublish {
                manifest_id: manifest.manifest_id.clone(),
                manifest_revision: manifest.revision_ulid.clone(),
                status,
                source: Box::new(source),
            })
        };
        let pointer_path = orchestration_manifest_pointer_path();
        let condition = WritePrecondition::MatchesVersion(claim.version.clone());
        if let Some(capture) = capture {
            match capture.target {
                PushCaptureTarget::Request(output) => {
                    if let Some(predecessor_snapshot) = capture.predecessor_snapshot
                        && manifest
                            .publication_witness
                            .as_ref()
                            .is_some_and(|witness| !witness.events.is_empty())
                    {
                        let (sequence, acquisition_id) =
                            claim.decoded.claim().ok_or_else(|| {
                                Error::configuration("claimed push has no acquisition identity")
                            })?;
                        let _ = output.set(OriginalPushPut {
                            storage: self.storage.clone(),
                            pointer_path,
                            condition: condition.clone(),
                            acquisition: (sequence, acquisition_id.into()),
                            predecessor_logical: claim.decoded.logical_bytes.clone(),
                            predecessor_snapshot: predecessor_snapshot.clone(),
                            delta_id: capture.delta_id.map(str::to_string),
                            candidate_logical: logical_bytes.clone(),
                            snapshot_path: snapshot_path.into(),
                            snapshot_bytes,
                        });
                    }
                }
                PushCaptureTarget::Durable(admission) => {
                    self.admit_durable_put(
                        admission,
                        claim,
                        capture,
                        &logical_bytes,
                        &snapshot_bytes,
                    )
                    .await?;
                    claim.verify(&self.storage, &claim.version).await?;
                }
            }
        }
        let pointer_version = match self
            .storage
            .put_raw(pointer_path, pointer_bytes, condition)
            .await
        {
            Ok(WriteResult::Success { version }) => version,
            Ok(WriteResult::PreconditionFailed { .. }) => {
                return Err(publish_error(
                    ClaimedPushPublishStatus::Rejected,
                    arco_core::Error::PreconditionFailed {
                        message: "claimed push compaction lost the pointer CAS".into(),
                    }
                    .into(),
                ));
            }
            Err(error) => {
                return Err(publish_error(
                    ClaimedPushPublishStatus::Unknown,
                    error.into(),
                ));
            }
        };

        let unverified = |error| {
            publish_error(
                ClaimedPushPublishStatus::CommittedUnverified {
                    pointer_version: pointer_version.clone(),
                },
                error,
            )
        };
        let selected = claim
            .verify(&self.storage, &pointer_version)
            .await
            .map_err(&unverified)?;
        if pointer_version == claim.version || selected.logical_bytes != logical_bytes {
            return Err(unverified(
                arco_core::Error::PreconditionFailed {
                    message: "claimed push publication did not select the proposed pointer".into(),
                }
                .into(),
            ));
        }
        Ok(PublishOutcome::Visible {
            pointer_version,
            repair_pending: false,
        })
    }
}

fn validate_requested_compaction_capabilities(capabilities: &BTreeSet<String>) -> Result<()> {
    if let Some(capability) = fold_capabilities::first_unsupported(capabilities) {
        return Err(Error::Core(arco_core::Error::Validation {
            message: format!(
                "compaction requires fold capability '{capability}', which this compactor \
                 does not implement"
            ),
        }));
    }
    Ok(())
}

fn pull_recheck() -> Error {
    Error::Core(arco_core::Error::PreconditionFailed {
        message: PULL_RECHECK.into(),
    })
}

fn parse_root_read_token(read_token: &str) -> Result<&str> {
    read_token.strip_prefix("root:").ok_or_else(|| {
        Error::Core(arco_core::Error::InvalidInput(format!(
            "invalid root read token '{read_token}'"
        )))
    })
}

/// Explains how to make `capability` ready, for a refused enabling request.
fn fold_capability_readiness_hint(capability: &str) -> &'static str {
    if capability == fold_capabilities::LEASE_EXPIRY_V1 {
        ". Only compactors with ARCO_FLOW_LEASE_EXPIRY_FOLD_READY set enable it"
    } else {
        ""
    }
}

/// Merges selected deltas, preserving checked expiry effects in chain order.
#[allow(clippy::too_many_lines)]
fn merge_states(base: FoldState, delta: FoldState, task_acceptance_ordered: bool) -> FoldState {
    // A checked expiry was folded against the selected predecessor. Its
    // effects must survive even when its producer minted a lower event ID.
    let expiry_versions: BTreeSet<_> = delta
        .idempotency_keys
        .values()
        .filter(|row| {
            row.event_type == "TaskLeaseExpired"
                && row.idempotency_key.starts_with("lease_expired:")
        })
        .map(|row| row.event_id.clone())
        .collect();
    let expiry_runs: BTreeSet<_> = delta
        .tasks
        .values()
        .filter(|task| expiry_versions.contains(&task.row_version))
        .map(|task| task.run_id.clone())
        .collect();
    let mut merged = base;

    // Merge runs (newer row_version wins)
    for (run_id, row) in delta.runs {
        merged
            .runs
            .entry(run_id)
            .and_modify(|existing| {
                if task_acceptance_ordered || expiry_versions.contains(&row.row_version) {
                    *existing = row.clone();
                } else if let Some(merged_row) = merge_run_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    // Merge tasks
    for (key, row) in delta.tasks {
        merged
            .tasks
            .entry(key)
            .and_modify(|existing| {
                if task_acceptance_ordered || expiry_versions.contains(&row.row_version) {
                    *existing = row.clone();
                } else if let Some(merged_row) =
                    merge_task_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    for (key, row) in delta.catalog_run_index {
        merged
            .catalog_run_index
            .entry(key)
            .and_modify(|existing| {
                if task_acceptance_ordered || expiry_runs.contains(&row.run_id) {
                    *existing = row.clone();
                } else if let Some(merged_row) =
                    merge_catalog_run_index_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    // Merge dep_satisfaction
    for (key, row) in delta.dep_satisfaction {
        merged
            .dep_satisfaction
            .entry(key)
            .and_modify(|existing| {
                if task_acceptance_ordered || expiry_versions.contains(&row.row_version) {
                    *existing = row.clone();
                } else if let Some(merged_row) =
                    merge_dep_satisfaction_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    // Merge timers
    for (timer_id, row) in delta.timers {
        merged
            .timers
            .entry(timer_id)
            .and_modify(|existing| {
                if let Some(merged_row) = merge_timer_rows(vec![existing.clone(), row.clone()]) {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    // Merge dispatch outbox
    for (dispatch_id, row) in delta.dispatch_outbox {
        merged
            .dispatch_outbox
            .entry(dispatch_id)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_dispatch_outbox_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    // Merge sensor state
    for (sensor_id, row) in delta.sensor_state {
        merged
            .sensor_state
            .entry(sensor_id)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_sensor_state_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    // Merge sensor evals
    for (eval_id, row) in delta.sensor_evals {
        merged
            .sensor_evals
            .entry(eval_id)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_sensor_eval_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    for (backfill_id, row) in delta.backfills {
        merged
            .backfills
            .entry(backfill_id)
            .and_modify(|existing| {
                if let Some(merged_row) = merge_backfill_rows(vec![existing.clone(), row.clone()]) {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    for (chunk_id, row) in delta.backfill_chunks {
        merged
            .backfill_chunks
            .entry(chunk_id)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_backfill_chunk_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    for (run_key, row) in delta.run_key_index {
        merged
            .run_key_index
            .entry(run_key)
            .and_modify(|existing| {
                if row.row_version > existing.row_version {
                    *existing = row.clone();
                }
            })
            .or_insert(row);
    }

    for (conflict_id, row) in delta.run_key_conflicts {
        merged.run_key_conflicts.entry(conflict_id).or_insert(row);
    }

    // Merge partition status
    for (key, row) in delta.partition_status {
        merged
            .partition_status
            .entry(key)
            .and_modify(|existing| {
                if task_acceptance_ordered || expiry_versions.contains(&row.row_version) {
                    *existing = row.clone();
                } else if let Some(merged_row) =
                    merge_partition_status_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    // Merge idempotency keys
    for (idempotency_key, row) in delta.idempotency_keys {
        merged
            .idempotency_keys
            .entry(idempotency_key)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_idempotency_key_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    for (schedule_id, row) in delta.schedule_definitions {
        merged
            .schedule_definitions
            .entry(schedule_id)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_schedule_definition_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    for (schedule_id, row) in delta.schedule_state {
        merged
            .schedule_state
            .entry(schedule_id)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_schedule_state_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    for (tick_id, row) in delta.schedule_ticks {
        merged
            .schedule_ticks
            .entry(tick_id)
            .and_modify(|existing| {
                if let Some(merged_row) =
                    merge_schedule_tick_rows(vec![existing.clone(), row.clone()])
                {
                    *existing = merged_row;
                }
            })
            .or_insert(row);
    }

    merged
}

fn sha256_prefixed(bytes: &[u8]) -> String {
    use sha2::Digest;
    let hash = sha2::Sha256::digest(bytes);
    format!("sha256:{}", hex::encode(hash))
}

fn hash_suffixed_artifact_path(base_path: &str, file: &str, checksum_sha256: &str) -> String {
    let hash = checksum_sha256
        .strip_prefix("sha256:")
        .unwrap_or(checksum_sha256);
    let short_hash = &hash[..hash.len().min(12)];

    match file.rsplit_once('.') {
        Some((stem, ext)) => format!("{base_path}/{stem}.{short_hash}.{ext}"),
        None => format!("{base_path}/{file}.{short_hash}"),
    }
}

fn catalog_run_index_org_file(org_id: &str) -> String {
    use sha2::Digest;
    let hash = sha2::Sha256::digest(org_id.as_bytes());
    let encoded_hash = hex::encode(hash);
    let org_hash = encoded_hash.get(..32).unwrap_or(encoded_hash.as_str());
    format!("catalog_run_index/org-{org_hash}.parquet")
}

fn insert_changed<K, V>(
    delta: &mut std::collections::HashMap<K, V>,
    base: &std::collections::HashMap<K, V>,
    current: &std::collections::HashMap<K, V>,
) where
    K: std::hash::Hash + Eq + Clone,
    V: PartialEq + Clone,
{
    for (key, row) in current {
        if base.get(key) != Some(row) {
            delta.insert(key.clone(), row.clone());
        }
    }
}

fn delta_from_states(base: &FoldState, current: &FoldState) -> FoldState {
    let mut delta = FoldState::new();

    insert_changed(&mut delta.runs, &base.runs, &current.runs);
    insert_changed(&mut delta.tasks, &base.tasks, &current.tasks);
    insert_changed(
        &mut delta.catalog_run_index,
        &base.catalog_run_index,
        &current.catalog_run_index,
    );
    insert_changed(
        &mut delta.dep_satisfaction,
        &base.dep_satisfaction,
        &current.dep_satisfaction,
    );
    insert_changed(&mut delta.timers, &base.timers, &current.timers);
    insert_changed(
        &mut delta.dispatch_outbox,
        &base.dispatch_outbox,
        &current.dispatch_outbox,
    );
    insert_changed(
        &mut delta.sensor_state,
        &base.sensor_state,
        &current.sensor_state,
    );
    insert_changed(
        &mut delta.sensor_evals,
        &base.sensor_evals,
        &current.sensor_evals,
    );

    insert_changed(&mut delta.backfills, &base.backfills, &current.backfills);
    insert_changed(
        &mut delta.backfill_chunks,
        &base.backfill_chunks,
        &current.backfill_chunks,
    );
    insert_changed(
        &mut delta.run_key_index,
        &base.run_key_index,
        &current.run_key_index,
    );
    insert_changed(
        &mut delta.run_key_conflicts,
        &base.run_key_conflicts,
        &current.run_key_conflicts,
    );
    insert_changed(
        &mut delta.partition_status,
        &base.partition_status,
        &current.partition_status,
    );
    insert_changed(
        &mut delta.idempotency_keys,
        &base.idempotency_keys,
        &current.idempotency_keys,
    );
    insert_changed(
        &mut delta.schedule_definitions,
        &base.schedule_definitions,
        &current.schedule_definitions,
    );
    insert_changed(
        &mut delta.schedule_state,
        &base.schedule_state,
        &current.schedule_state,
    );
    insert_changed(
        &mut delta.schedule_ticks,
        &base.schedule_ticks,
        &current.schedule_ticks,
    );

    delta
}

/// Returns keys present in `base` but absent from `current`, sorted for
/// deterministic tombstone artifacts.
fn deleted_keys<K, V>(
    base: &std::collections::HashMap<K, V>,
    current: &std::collections::HashMap<K, V>,
) -> Vec<K>
where
    K: std::hash::Hash + Eq + Ord + Clone,
{
    let mut keys: Vec<K> = base
        .keys()
        .filter(|key| !current.contains_key(*key))
        .cloned()
        .collect();
    keys.sort();
    keys
}

/// Computes the tombstones for rows deleted between two fold states.
fn deletions_from_states(base: &FoldState, current: &FoldState) -> DeltaDeletions {
    DeltaDeletions {
        runs: deleted_keys(&base.runs, &current.runs),
        tasks: deleted_keys(&base.tasks, &current.tasks),
        catalog_run_index: deleted_keys(&base.catalog_run_index, &current.catalog_run_index),
        dep_satisfaction: deleted_keys(&base.dep_satisfaction, &current.dep_satisfaction),
        timers: deleted_keys(&base.timers, &current.timers),
        dispatch_outbox: deleted_keys(&base.dispatch_outbox, &current.dispatch_outbox),
        sensor_state: deleted_keys(&base.sensor_state, &current.sensor_state),
        sensor_evals: deleted_keys(&base.sensor_evals, &current.sensor_evals),
        backfills: deleted_keys(&base.backfills, &current.backfills),
        backfill_chunks: deleted_keys(&base.backfill_chunks, &current.backfill_chunks),
        run_key_index: deleted_keys(&base.run_key_index, &current.run_key_index),
        run_key_conflicts: deleted_keys(&base.run_key_conflicts, &current.run_key_conflicts),
        partition_status: deleted_keys(&base.partition_status, &current.partition_status),
        idempotency_keys: deleted_keys(&base.idempotency_keys, &current.idempotency_keys),
        schedule_definitions: deleted_keys(
            &base.schedule_definitions,
            &current.schedule_definitions,
        ),
        schedule_state: deleted_keys(&base.schedule_state, &current.schedule_state),
        schedule_ticks: deleted_keys(&base.schedule_ticks, &current.schedule_ticks),
        ..DeltaDeletions::default()
    }
}

/// Applies one delta's tombstones to a merged fold state.
fn apply_deletions(state: &mut FoldState, deletions: &DeltaDeletions) {
    for key in &deletions.runs {
        state.runs.remove(key);
    }
    for key in &deletions.tasks {
        state.tasks.remove(key);
    }
    for key in &deletions.catalog_run_index {
        state.catalog_run_index.remove(key);
    }
    for key in &deletions.dep_satisfaction {
        state.dep_satisfaction.remove(key);
    }
    for key in &deletions.timers {
        state.timers.remove(key);
    }
    for key in &deletions.dispatch_outbox {
        state.dispatch_outbox.remove(key);
    }
    for key in &deletions.sensor_state {
        state.sensor_state.remove(key);
    }
    for key in &deletions.sensor_evals {
        state.sensor_evals.remove(key);
    }
    for key in &deletions.backfills {
        state.backfills.remove(key);
    }
    for key in &deletions.backfill_chunks {
        state.backfill_chunks.remove(key);
    }
    for key in &deletions.run_key_index {
        state.run_key_index.remove(key);
    }
    for key in &deletions.run_key_conflicts {
        state.run_key_conflicts.remove(key);
    }
    for key in &deletions.partition_status {
        state.partition_status.remove(key);
    }
    for key in &deletions.idempotency_keys {
        state.idempotency_keys.remove(key);
    }
    for key in &deletions.schedule_definitions {
        state.schedule_definitions.remove(key);
    }
    for key in &deletions.schedule_state {
        state.schedule_state.remove(key);
    }
    for key in &deletions.schedule_ticks {
        state.schedule_ticks.remove(key);
    }
}

fn delta_state_is_empty(state: &FoldState) -> bool {
    state.runs.is_empty()
        && state.tasks.is_empty()
        && state.catalog_run_index.is_empty()
        && state.dep_satisfaction.is_empty()
        && state.timers.is_empty()
        && state.dispatch_outbox.is_empty()
        && state.sensor_state.is_empty()
        && state.sensor_evals.is_empty()
        && state.backfills.is_empty()
        && state.backfill_chunks.is_empty()
        && state.run_key_index.is_empty()
        && state.run_key_conflicts.is_empty()
        && state.partition_status.is_empty()
        && state.idempotency_keys.is_empty()
        && state.schedule_definitions.is_empty()
        && state.schedule_state.is_empty()
        && state.schedule_ticks.is_empty()
}

fn should_retry_l0_write_conflict(error: &Error, retry_attempt: usize) -> Option<u64> {
    match error {
        Error::Core(arco_core::Error::PreconditionFailed { message })
            if message.starts_with("immutable parquet artifact already exists:") =>
        {
            COMPACTION_PUBLISH_RETRY_DELAYS_MS
                .get(retry_attempt)
                .copied()
        }
        _ => None,
    }
}
/// Derives one event's retention reference time from its event-id ULID.
///
/// Event ids are ULIDs minted by the appending server, so their embedded
/// timestamps cannot be moved by skewed producer clocks. `event.timestamp` is
/// producer-supplied metadata and must never be used here: a single far-future
/// timestamp would advance the frontier and irreversibly mass-prune recent
/// terminal runs.
///
/// The wall clock must not enter this path either. Clamping a reference to
/// `Utc::now()` would make the fold's output depend on when it ran, so an
/// incremental fold and a later replay of the same ledger could disagree —
/// exactly the replay determinism the projection contract rests on.
///
/// # Rule for invalid event ids
///
/// An event id that is not a ULID (or whose ULID timestamp is outside the
/// representable `DateTime<Utc>` range) contributes **nothing** to the
/// frontier: it neither advances nor blocks it, and the event is folded
/// normally. The rule is total and order-independent, so incremental folds and
/// full replays of the same ledger reach the same frontier.
fn event_id_reference_time(event_id: &str) -> Option<DateTime<Utc>> {
    let ulid = Ulid::from_string(event_id).ok()?;
    let millis = i64::try_from(ulid.timestamp_ms()).ok()?;
    DateTime::<Utc>::from_timestamp_millis(millis)
}

/// Advances the monotonic retention frontier and prunes before folding `event`.
///
/// Retention is part of the sequential fold algebra rather than a
/// once-per-batch epilogue. Pruning once at the end of a batch makes the
/// outcome depend on how the ledger happened to be cut into batches: an
/// incremental fold applies an expiry before the next event is admitted, while
/// a rebuild that replays the same ordered ledger in one batch lets later
/// events consult run-key and idempotency rows that the epilogue then deletes,
/// leaving neither the old run nor its replacement.
///
/// Advancing here — before the event that carries the frontier forward is
/// folded — gives every event exactly the same pre-state in both paths, so an
/// incremental fold and a full replay agree row for row.
///
/// The frontier is monotonic: an out-of-order or backdated event id can never
/// move it backwards, so already-applied expiries are never "undone" and the
/// prune is idempotent when the frontier does not advance.
fn advance_retention_frontier(
    state: &mut FoldState,
    frontier: &mut Option<DateTime<Utc>>,
    event_id: &str,
) -> Option<DateTime<Utc>> {
    let reference = event_id_reference_time(event_id)?;
    if frontier.is_some_and(|current| reference <= current) {
        return None;
    }
    *frontier = Some(reference);
    prune_sensor_evals(state, reference);
    prune_idempotency_keys(state, reference);
    Some(reference)
}

/// Expires sensor evaluations older than the retention window.
///
/// Runs only during compaction folds (never on read paths) and only while the
/// delete channel emits, so every expiry is captured by
/// `deletions_from_states` as a delta tombstone instead of being invisibly
/// re-pruned on each load. This closes the read-path half of #345; the delta
/// chain written before emission was enabled still needs a ledger rebuild.
/// Row timestamps are producer-supplied; only the reference time is
/// server-derived. An expiry key is retained while a task row still refers
/// to that event, even if that outlasts the ordinary retention window.
fn prune_sensor_evals(state: &mut FoldState, retention_now: DateTime<Utc>) {
    let cutoff = retention_now - chrono::Duration::days(SENSOR_EVAL_RETENTION_DAYS);
    state
        .sensor_evals
        .retain(|_, row| row.evaluated_at >= cutoff);
}

/// Expires idempotency keys older than the retention window.
///
/// Runs only during compaction folds (never on read paths) and only while the
/// delete channel emits, so every expiry is captured by
/// `deletions_from_states` as a delta tombstone instead of being invisibly
/// re-pruned on each load. This closes the read-path half of #345; the delta
/// chain written before emission was enabled still needs a ledger rebuild.
/// Row timestamps are producer-supplied; only the reference time is
/// server-derived.
///
/// A row that carries the size of a plan is kept until the run of that plan has
/// folded, because the run cannot be settled without it. That holds only while a
/// publication that records `completion_record.v1` is folded. In any other, a row
/// with such an event type expires like the rest.
fn prune_idempotency_keys(state: &mut FoldState, retention_now: DateTime<Utc>) {
    let cutoff = retention_now - chrono::Duration::days(IDEMPOTENCY_KEY_RETENTION_DAYS);
    let mut task_versions: Option<BTreeSet<&str>> = None;
    let tasks = &state.tasks;
    let runs = &state.runs;
    let recounts_runs = state.recounts_runs();
    state.idempotency_keys.retain(|_, row| {
        row.recorded_at >= cutoff
            || (recounts_runs && row.keeps_waiting_plan_size(runs))
            || (row.event_type == "TaskLeaseExpired"
                && task_versions
                    .get_or_insert_with(|| {
                        tasks
                            .values()
                            .map(|task| task.row_version.as_str())
                            .collect()
                    })
                    .contains(row.event_id.as_str()))
    });
}

/// Server-derived age reference for a terminal run.
///
/// `completed_at`/`triggered_at` are copied from `event.timestamp`, which for a
/// task completion is the worker-reported wall clock. A worker whose clock is
/// years in the past would otherwise make its own just-finished run look older
/// than the retention window and have it tombstoned in the very next fold,
/// erasing fresh terminal evidence.
///
/// `row_version` is the id of the last event applied to the run row, minted as
/// a ULID by the appending server, so it cannot be moved by a worker clock. A
/// post-terminal event (an output-visibility change, say) only pushes the
/// reference later, which retains the run for longer — the safe direction.
///
/// Rows whose `row_version` is not a ULID predate server-minted row versions
/// (or come from fixtures); they fall back to the recorded completion time,
/// which is the pre-existing behaviour and is no worse than before.
fn terminal_run_age_reference(run: &super::fold::RunRow) -> DateTime<Utc> {
    event_id_reference_time(&run.row_version)
        .unwrap_or_else(|| run.completed_at.unwrap_or(run.triggered_at))
}

/// Expires terminal runs older than the retention window, together with their
/// task, dependency, timer, dispatch outbox, catalog run index, run-key index,
/// and run-key conflict rows.
///
/// Runs only during compaction folds (never on read paths), so every expiry is
/// captured by `deletions_from_states` as delta tombstones and stays durable
/// through later folds of older deltas and base snapshots.
///
/// Pruning the run-key index alongside the run makes the run-key dedup window
/// equal to the retention window: without it a later `RunRequested` reusing
/// the key would be idempotently swallowed into a run that no longer exists,
/// handing the client a `run_id` that can never be found.
fn expired_terminal_runs(
    state: &FoldState,
    retention_now: DateTime<Utc>,
    limits: &RetentionLimits,
) -> BTreeSet<String> {
    if limits.terminal_run_days == 0 {
        return BTreeSet::new();
    }
    let window = chrono::Duration::days(i64::from(limits.terminal_run_days));
    let Some(cutoff) = retention_now.checked_sub_signed(window) else {
        return BTreeSet::new();
    };
    state
        .runs
        .values()
        .filter(|run| run.state.is_terminal() && terminal_run_age_reference(run) < cutoff)
        .map(|run| run.run_id.clone())
        .collect()
}

fn prune_terminal_runs(state: &mut FoldState, expired: &BTreeSet<String>) {
    if expired.is_empty() {
        return;
    }

    let expired_run_keys: BTreeSet<String> = state
        .run_key_index
        .iter()
        .filter(|(_, row)| expired.contains(&row.run_id))
        .map(|(run_key, _)| run_key.clone())
        .collect();

    state.runs.retain(|run_id, _| !expired.contains(run_id));
    state
        .tasks
        .retain(|(run_id, _), _| !expired.contains(run_id));
    state.forget_task_counts(expired);
    state
        .catalog_run_index
        .retain(|(_, _, run_id, _), _| !expired.contains(run_id));
    state
        .dep_satisfaction
        .retain(|(run_id, _, _), _| !expired.contains(run_id));
    // Retry/heartbeat timers reference the run they would fire for. Leaving
    // them behind after the run row is gone strands a timer whose `run_id`
    // resolves to nothing, so they expire with their run. Timers with no
    // `run_id` (cron schedule ticks) are run-independent and survive.
    state.timers.retain(|_, row| {
        row.run_id
            .as_ref()
            .is_none_or(|run_id| !expired.contains(run_id))
    });
    state
        .dispatch_outbox
        .retain(|_, row| !expired.contains(&row.run_id));
    state
        .run_key_index
        .retain(|run_key, _| !expired_run_keys.contains(run_key));
    state
        .run_key_conflicts
        .retain(|_, row| !expired_run_keys.contains(&row.run_key));
}

fn update_watermarks(
    manifest: &mut OrchestrationManifest,
    events: &[(String, OrchestrationEvent)],
    last_event_id: &str,
    durability_mode: DurabilityMode,
) -> bool {
    if events.is_empty() {
        return false;
    }

    let should_advance_committed = manifest
        .watermarks
        .last_committed_event_id
        .as_deref()
        .is_none_or(|current| last_event_id > current);
    if !should_advance_committed {
        return false;
    }

    let last_path = events.last().map(|(path, _)| path.clone());
    let previous_visible = manifest.watermarks.last_visible_event_id.clone();
    let next_visible = if durability_mode == DurabilityMode::Visible {
        Some(last_event_id.to_string())
    } else {
        previous_visible
    };

    manifest.watermarks = Watermarks {
        last_committed_event_id: Some(last_event_id.to_string()),
        last_visible_event_id: next_visible.clone(),
        events_processed_through: next_visible,
        last_processed_file: last_path,
        last_processed_at: Utc::now(),
    };
    true
}

/// Whether a published manifest is visible at exactly this request's fence. After the
/// lock record was reset, a publication keeps the higher epoch that came before.
fn carries_fence(
    visibility: CompactionVisibility,
    manifest: &OrchestrationManifest,
    fencing_token: Option<u64>,
) -> bool {
    visibility == CompactionVisibility::Visible && Some(manifest.epoch) == fencing_token
}

fn durability_mode_label(mode: DurabilityMode) -> &'static str {
    match mode {
        DurabilityMode::Visible => "visible",
        DurabilityMode::Persisted => "persisted",
    }
}

fn visibility_lag_events(watermarks: &Watermarks) -> f64 {
    match (
        watermarks.last_committed_event_id.as_deref(),
        watermarks.last_visible_event_id.as_deref(),
    ) {
        (Some(committed), Some(visible)) if committed == visible => 0.0,
        (Some(_), _) => 1.0,
        (None, _) => 0.0,
    }
}

fn record_compaction_metrics(
    durability_mode: DurabilityMode,
    ack_latency: Duration,
    manifest: &OrchestrationManifest,
    visibility_status: CompactionVisibility,
    result: &str,
) {
    let mode = durability_mode_label(durability_mode).to_string();
    counter!(
        metric_names::ORCH_COMPACTIONS_TOTAL,
        metric_labels::DURABILITY_MODE => mode.clone(),
        metric_labels::RESULT => result.to_string(),
    )
    .increment(1);
    histogram!(
        metric_names::ORCH_COMPACTOR_ACK_LATENCY_SECONDS,
        metric_labels::DURABILITY_MODE => mode.clone(),
    )
    .record(ack_latency.as_secs_f64());
    gauge!(
        metric_names::ORCH_COMPACTOR_VISIBILITY_LAG_EVENTS,
        metric_labels::DURABILITY_MODE => mode,
    )
    .set(match visibility_status {
        CompactionVisibility::Visible => visibility_lag_events(&manifest.watermarks),
        CompactionVisibility::PersistedNotVisible => 1.0,
    });
}

fn should_retry_publish_error(
    publish_error: &PublishManifestError,
    retry_attempt: usize,
) -> Option<u64> {
    match publish_error.retry_reason() {
        // Concurrent compactions deriving the next manifest ID from the same base
        // manifest collide on the immutable snapshot path before pointer CAS.
        Some(PublishRetryReason::SnapshotConflict) => COMPACTION_PUBLISH_RETRY_DELAYS_MS
            .get(retry_attempt)
            .copied(),
        Some(PublishRetryReason::ConcurrentWrite) | None => None,
    }
}

async fn wait_for_publish_retry(delay_ms: u64) {
    if delay_ms == 0 {
        tokio::task::yield_now().await;
    } else {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
}

fn record_compaction_publish_retry(
    durability_mode: DurabilityMode,
    reason: PublishRetryReason,
    attempt: usize,
    delay_ms: u64,
) {
    tracing::warn!(
        attempt,
        reason = reason.as_str(),
        delay_ms,
        "retrying compaction after concurrent manifest publish race"
    );
    counter!(
        metric_names::ORCH_COMPACTOR_PUBLISH_RETRIES_TOTAL,
        metric_labels::DURABILITY_MODE => durability_mode_label(durability_mode).to_string(),
        metric_labels::REASON => reason.as_str().to_string(),
        "attempt" => attempt.to_string(),
    )
    .increment(1);
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(
    clippy::float_cmp,
    clippy::items_after_statements,
    clippy::large_futures
)]
mod tests {
    #[cfg(feature = "test-utils")]
    mod push_lease_renewal;
    mod push_pointer_takeover;
    mod push_publish_recovery;
    mod recorded_settings;
    mod run_counters;
    mod selected_history;
    use super::super::manifest::{MANIFEST_SCHEMA_VERSION_LEGACY, parse_manifest_id};
    use super::super::reconciler::OrchestrationReconciler;
    use super::*;
    use crate::orchestration::compactor::fold::{DispatchOutboxRow, TaskState, TimerRow};
    use crate::orchestration::events::{
        OrchestrationEventData, PartitionSelector, RunRequest, SensorEvalStatus, SourceRef,
        TaskDef, TaskOutcome, TickStatus, TimerType, TriggerInfo, TriggerSource,
    };
    use crate::paths::{orchestration_compaction_lock_path, orchestration_event_path};
    use arco_core::{
        DistributedLock, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
    };
    use async_trait::async_trait;
    use chrono::DateTime;
    use std::collections::HashMap;
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Barrier;
    use ulid::Ulid;

    async fn create_test_compactor() -> Result<(MicroCompactor, ScopedStorage)> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        MicroCompactor::provision_workspace(&storage).await?;
        let compactor = MicroCompactor::new(storage.clone());
        Ok((compactor, storage))
    }

    #[tokio::test]
    async fn unsupported_fold_capability_cannot_be_loaded_for_controller_decisions() -> Result<()> {
        let (compactor, _) = create_test_compactor().await?;
        let mut manifest = OrchestrationManifest::new("revision");
        manifest.enable_fold_capability("future_area.feature.v9");
        assert!(compactor.load_current_state(&manifest).await.is_err());
        Ok(())
    }

    #[test]
    fn accepted_expiry_survives_projection_merge_with_an_older_event_id() {
        for terminal in [false, true] {
            let mut state = FoldState::new();
            let mut run = make_run_triggered_event();
            run.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAR".into();
            state.fold_event(&run);
            let mut plan = make_plan_created_event();
            plan.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAS".into();
            if let OrchestrationEventData::PlanCreated { tasks, .. } = &mut plan.data {
                tasks.first_mut().expect("extract task").max_attempts =
                    if terminal { 1 } else { 3 };
            }
            state.fold_event(&plan);
            let mut started = make_task_started_event("attempt1");
            started.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAW".into();
            state.fold_event(&started);
            if terminal {
                state.runs.get_mut("run_01").unwrap().row_version =
                    "01ARZ3NDEKTSV4RRFFQ69G5FAX".into();
                state
                    .tasks
                    .get_mut(&("run_01".into(), "transform".into()))
                    .unwrap()
                    .row_version = "01ARZ3NDEKTSV4RRFFQ69G5FAY".into();
                for row in state.catalog_run_index.values_mut() {
                    row.row_version = "01ARZ3NDEKTSV4RRFFQ69G5FAY".into();
                }
            }
            let before = state.clone();
            let task = state
                .tasks
                .get(&("run_01".into(), "extract".into()))
                .unwrap();
            let mut expiry = OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::TaskLeaseExpired {
                    run_id: "run_01".into(),
                    task_key: "extract".into(),
                    attempt: 1,
                    attempt_id: "attempt1".into(),
                    observed_row_version: task.row_version.clone(),
                    observed_last_heartbeat_at: task.last_heartbeat_at,
                    heartbeat_timeout_sec: 300,
                },
            );
            expiry.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
            state.fold_event(&expiry);
            let delta = delta_from_states(&before, &state);
            let rebuilt = merge_states(before, delta, false);
            assert_eq!(rebuilt.tasks, state.tasks);
            assert_eq!(rebuilt.runs, state.runs);
            assert_eq!(rebuilt.dep_satisfaction, state.dep_satisfaction);
            assert_eq!(rebuilt.catalog_run_index, state.catalog_run_index);
        }
    }

    #[test]
    fn accepted_heartbeat_and_completion_survive_lower_event_ids() {
        for completion in [false, true] {
            let mut state = FoldState::new();
            let mut run = make_run_triggered_event();
            run.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAM".into();
            state.fold_event(&run);
            let mut plan = make_plan_created_event();
            plan.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAN".into();
            state.fold_event(&plan);
            let mut started = make_task_started_event("attempt1");
            started.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAW".into();
            state.fold_event(&started);
            let before = state.clone();
            let data = if completion {
                OrchestrationEventData::TaskFinished {
                    run_id: "run_01".into(),
                    task_key: "extract".into(),
                    attempt: 1,
                    attempt_id: "attempt1".into(),
                    worker_id: "worker".into(),
                    outcome: TaskOutcome::Succeeded,
                    materialization_id: None,
                    error_message: None,
                    output: None,
                    error: None,
                    metrics: None,
                    cancelled_during_phase: None,
                    partial_progress_json: None,
                    asset_key: None,
                    partition_key: None,
                    code_version: None,
                }
            } else {
                OrchestrationEventData::TaskHeartbeat {
                    run_id: "run_01".into(),
                    task_key: "extract".into(),
                    attempt: 1,
                    attempt_id: "attempt1".into(),
                    worker_id: "worker".into(),
                    heartbeat_at: Some(Utc::now()),
                    progress_pct: None,
                    message: None,
                }
            };
            let mut event = OrchestrationEvent::new("tenant", "workspace", data);
            event.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
            state.fold_event(&event);
            let delta = delta_from_states(&before, &state);
            let legacy = merge_states(before.clone(), delta.clone(), false);
            assert_ne!(
                legacy.tasks, state.tasks,
                "legacy deltas retain their original version ordering"
            );
            let rebuilt = merge_states(before, delta, true);
            assert_eq!(rebuilt.tasks, state.tasks);
            assert_eq!(rebuilt.runs, state.runs);
            assert_eq!(rebuilt.dep_satisfaction, state.dep_satisfaction);
            assert_eq!(rebuilt.catalog_run_index, state.catalog_run_index);
        }
    }

    #[tokio::test]
    async fn accepted_expiry_with_older_id_remains_visible_after_compaction() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let mut run = make_run_triggered_event();
        run.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAM".into();
        let mut plan = make_plan_created_event();
        plan.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAN".into();
        let mut started = make_task_started_event("attempt1");
        started.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAW".into();
        for event in [run, plan, started] {
            compactor
                .compact_events(write_events(&storage, vec![event]).await?)
                .await?;
        }
        let (_, before) = compactor.load_state().await?;
        let task = before
            .tasks
            .get(&("run_01".into(), "extract".into()))
            .unwrap();
        assert_eq!(task.state, TaskState::Running);
        let mut expiry = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskLeaseExpired {
                run_id: "run_01".into(),
                task_key: "extract".into(),
                attempt: 1,
                attempt_id: "attempt1".into(),
                observed_row_version: task.row_version.clone(),
                observed_last_heartbeat_at: task.last_heartbeat_at,
                heartbeat_timeout_sec: 300,
            },
        );
        expiry.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
        compactor
            .compact_events(write_events(&storage, vec![expiry.clone()]).await?)
            .await?;
        let (_, after) = compactor.load_state().await?;
        assert_eq!(
            after
                .tasks
                .get(&("run_01".into(), "extract".into()))
                .unwrap()
                .state,
            TaskState::RetryWait
        );
        assert!(after.idempotency_keys.contains_key(&expiry.idempotency_key));
        assert!(
            after
                .tasks
                .get(&("run_01".into(), "extract".into()))
                .unwrap()
                .retry_not_before
                .unwrap()
                > expiry.timestamp
        );
        let heartbeat = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskHeartbeat {
                run_id: "run_01".into(),
                task_key: "extract".into(),
                attempt: 1,
                attempt_id: "attempt1".into(),
                worker_id: "worker".into(),
                heartbeat_at: Some(Utc::now()),
                progress_pct: None,
                message: None,
            },
        );
        compactor
            .compact_events(write_events(&storage, vec![heartbeat]).await?)
            .await?;
        let (_, after_heartbeat) = compactor.load_state().await?;
        assert_eq!(
            after_heartbeat
                .tasks
                .get(&("run_01".into(), "extract".into()))
                .unwrap()
                .state,
            TaskState::RetryWait
        );
        Ok(())
    }

    #[test]
    fn retention_keeps_expiry_evidence_while_the_attempt_waits_for_retry() {
        let mut state = FoldState::new();
        state.fold_event(&make_run_triggered_event());
        state.fold_event(&make_plan_created_event());
        state.fold_event(&make_task_started_event("attempt1"));
        let task = state
            .tasks
            .get(&("run_01".into(), "extract".into()))
            .unwrap();
        let mut expiry = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskLeaseExpired {
                run_id: "run_01".into(),
                task_key: "extract".into(),
                attempt: 1,
                attempt_id: "attempt1".into(),
                observed_row_version: task.row_version.clone(),
                observed_last_heartbeat_at: task.last_heartbeat_at,
                heartbeat_timeout_sec: 300,
            },
        );
        expiry.timestamp = Utc::now() - chrono::Duration::days(40);
        state.fold_event(&expiry);
        prune_idempotency_keys(&mut state, Utc::now());
        assert!(state.idempotency_keys.contains_key(&expiry.idempotency_key));
        let mut next = make_task_started_event("attempt2");
        if let OrchestrationEventData::TaskStarted { attempt, .. } = &mut next.data {
            *attempt = 2;
        }
        next.idempotency_key = next.data.idempotency_key();
        state.fold_event(&next);
        prune_idempotency_keys(&mut state, Utc::now());
        assert!(!state.idempotency_keys.contains_key(&expiry.idempotency_key));
    }

    #[tokio::test]
    async fn empty_compaction_publishes_reader_rollout_marker() -> Result<()> {
        let (mut compactor, storage) = create_test_compactor().await?;
        compactor.lease_expiry_fold_supported = false;
        compactor.compact_events(vec![]).await?;
        assert!(!super::super::manifest::manifest_supports(
            &compactor.load_state().await?.0,
            super::super::manifest::LEASE_EXPIRY_V1
        ));
        compactor.lease_expiry_fold_supported = true;
        compactor.compact_events(vec![]).await?;
        assert!(super::super::manifest::manifest_supports(
            &compactor.load_state().await?.0,
            super::super::manifest::LEASE_EXPIRY_V1
        ));
        compactor.lease_expiry_fold_supported = false;
        compactor
            .compact_events(write_events(&storage, vec![make_run_triggered_event()]).await?)
            .await?;
        let (manifest, _) = compactor.load_state().await?;
        assert!(super::super::manifest::manifest_supports(
            &manifest,
            super::super::manifest::LEASE_EXPIRY_V1
        ));
        assert!(manifest.l0_deltas.last().unwrap().task_acceptance_ordered);
        Ok(())
    }

    /// B2 (review r4): a generic compaction request cannot first enable
    /// `lease_expiry.v1` on a compactor that is not configured as ready, and it
    /// refuses the whole request. Once a ready compactor has published the
    /// marker, a readiness-off compactor keeps it.
    #[tokio::test]
    async fn lease_marker_is_first_enabled_only_by_a_ready_compactor() -> Result<()> {
        use super::super::manifest::{LEASE_EXPIRY_V1, manifest_supports};
        use crate::orchestration::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1;

        let (_, storage) = create_test_compactor().await?;
        let lease = BTreeSet::from([LEASE_EXPIRY_V1.to_string()]);
        let dependency_release =
            BTreeSet::from([DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string()]);
        let off = || MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
        off().compact_events(vec![]).await?;

        for requested in [lease.clone(), &lease | &dependency_release] {
            let error = off()
                .require_fold_capabilities(&requested)
                .await
                .expect_err("an unready capability is refused");
            assert!(
                error.to_string().contains(LEASE_EXPIRY_V1)
                    && error.to_string().contains("not ready"),
                "{error}"
            );
            let (manifest, _) = off().load_state().await?;
            assert!(!manifest_supports(&manifest, LEASE_EXPIRY_V1));
            assert!(
                !manifest_supports(&manifest, DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1),
                "a refused request enables nothing"
            );
        }

        MicroCompactor::new(storage.clone())
            .with_lease_expiry_fold_support(true)
            .require_fold_capabilities(&lease)
            .await?;
        assert!(manifest_supports(
            &off().load_state().await?.0,
            LEASE_EXPIRY_V1
        ));

        // Rollback to a readiness-off compactor: requests naming the published
        // marker succeed, and no compaction removes it.
        off().require_fold_capabilities(&lease).await?;
        off()
            .require_fold_capabilities(&(&lease | &dependency_release))
            .await?;
        off()
            .compact_events(write_events(&storage, vec![make_run_triggered_event()]).await?)
            .await?;
        let (manifest, _) = off().load_state().await?;
        assert!(manifest_supports(&manifest, LEASE_EXPIRY_V1));
        assert!(manifest_supports(
            &manifest,
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
        ));
        Ok(())
    }

    #[tokio::test]
    async fn mixed_legacy_and_ordered_deltas_reconstruct_in_selected_order() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let legacy = compactor.with_lease_expiry_fold_support(false);
        let mut run = make_run_triggered_event();
        run.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAM".into();
        let mut plan = make_plan_created_event();
        plan.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAN".into();
        let mut start = make_task_started_event("attempt1");
        start.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAW".into();
        legacy
            .compact_events(write_events(&storage, vec![run, plan, start]).await?)
            .await?;
        let ordered = legacy.with_lease_expiry_fold_support(true);
        let mut heartbeat = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskHeartbeat {
                run_id: "run_01".into(),
                task_key: "extract".into(),
                attempt: 1,
                attempt_id: "attempt1".into(),
                worker_id: "worker".into(),
                heartbeat_at: Some(Utc::now()),
                progress_pct: None,
                message: None,
            },
        );
        heartbeat.event_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV".into();
        ordered
            .compact_events(write_events(&storage, vec![heartbeat.clone()]).await?)
            .await?;
        let (manifest, state) = ordered.load_state().await?;
        assert!(!manifest.l0_deltas.first().unwrap().task_acceptance_ordered);
        assert!(manifest.l0_deltas.last().unwrap().task_acceptance_ordered);
        assert_eq!(
            state.tasks[&("run_01".into(), "extract".into())].row_version,
            heartbeat.event_id
        );
        Ok(())
    }

    /// Builds a compactor in rollout phase 2 (tombstone emission enabled).
    ///
    /// Emission is off by default so a pre-change compactor can never be
    /// handed a manifest it would strip, so every test that exercises the
    /// delete channel or retention has to opt in explicitly.
    async fn create_emitting_test_compactor() -> Result<(MicroCompactor, ScopedStorage)> {
        let (compactor, storage) = create_test_compactor().await?;
        Ok((
            compactor.with_delta_tombstones(DeltaTombstoneMode::Emit),
            storage,
        ))
    }

    async fn create_test_compactor_with_backend<B: StorageBackend>(
        backend: Arc<B>,
    ) -> Result<(MicroCompactor, ScopedStorage)> {
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        MicroCompactor::provision_workspace(&storage).await?;
        let compactor = MicroCompactor::new(storage.clone());
        Ok((compactor, storage))
    }

    async fn load_current_manifest(storage: &ScopedStorage) -> Result<OrchestrationManifest> {
        let pointer_data = storage
            .get_raw(orchestration_manifest_pointer_path())
            .await?;
        let pointer: OrchestrationManifestPointer =
            serde_json::from_slice(&pointer_data).map_err(|e| Error::Serialization {
                message: format!("failed to parse manifest pointer: {e}"),
            })?;
        let manifest_data = storage.get_raw(&pointer.manifest_path).await?;
        serde_json::from_slice(&manifest_data).map_err(|e| Error::Serialization {
            message: format!("failed to parse manifest: {e}"),
        })
    }

    // Use deterministic event IDs to avoid parallel test flakiness and to make
    // replay order explicit.
    fn make_run_triggered_event() -> OrchestrationEvent {
        OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: "run_01".to_string(),
                plan_id: "plan_01".to_string(),
                trigger: TriggerInfo::Manual {
                    user_id: "user@example.com".to_string(),
                },
                root_assets: vec!["analytics.report".to_string()],
                run_key: None,
                labels: HashMap::new(),
                code_version: None,
            },
            "evt_01_run_triggered",
        )
    }

    fn make_plan_created_event() -> OrchestrationEvent {
        OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::PlanCreated {
                run_id: "run_01".to_string(),
                plan_id: "plan_01".to_string(),
                tasks: vec![
                    TaskDef {
                        key: "extract".to_string(),
                        depends_on: vec![],
                        asset_key: Some("analytics.extract".to_string()),
                        partition_key: None,
                        max_attempts: 3,
                        heartbeat_timeout_sec: 300,
                        requires_visible_output: false,
                    },
                    TaskDef {
                        key: "transform".to_string(),
                        depends_on: vec!["extract".to_string()],
                        asset_key: Some("analytics.transform".to_string()),
                        partition_key: None,
                        max_attempts: 3,
                        heartbeat_timeout_sec: 300,
                        requires_visible_output: false,
                    },
                ],
            },
            "evt_02_plan_created",
        )
    }

    fn make_task_started_event(attempt_id: &str) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskStarted {
                run_id: "run_01".to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-01".to_string(),
            },
        )
    }

    fn make_dispatch_requested_event(
        run_id: &str,
        task_key: &str,
        attempt: u32,
        attempt_id: &str,
    ) -> OrchestrationEvent {
        let dispatch_id = DispatchOutboxRow::dispatch_id(run_id, task_key, attempt);
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::DispatchRequested {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt,
                attempt_id: attempt_id.to_string(),
                worker_queue: "default-queue".to_string(),
                dispatch_id,
            },
        )
    }

    fn make_dispatch_enqueued_event(dispatch_id: &str) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::DispatchEnqueued {
                dispatch_id: dispatch_id.to_string(),
                run_id: Some("run_01".to_string()),
                task_key: Some("extract".to_string()),
                attempt: Some(1),
                cloud_task_id: "d_cloud123".to_string(),
            },
        )
    }

    fn make_timer_requested_event(timer_id: &str, fire_at: DateTime<Utc>) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TimerRequested {
                timer_id: timer_id.to_string(),
                timer_type: TimerType::Retry,
                run_id: Some("run_01".to_string()),
                task_key: Some("extract".to_string()),
                attempt: Some(1),
                fire_at,
            },
        )
    }

    fn make_timer_enqueued_event(timer_id: &str) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::TimerEnqueued {
                timer_id: timer_id.to_string(),
                run_id: Some("run_01".to_string()),
                task_key: Some("extract".to_string()),
                attempt: Some(1),
                cloud_task_id: "t_cloud456".to_string(),
            },
        )
    }

    async fn write_basic_compaction_events(storage: &ScopedStorage) -> Result<Vec<String>> {
        let event1 = make_run_triggered_event();
        let event2 = make_plan_created_event();

        write_events(storage, vec![event1, event2]).await
    }

    async fn write_events(
        storage: &ScopedStorage,
        events: Vec<OrchestrationEvent>,
    ) -> Result<Vec<String>> {
        let mut paths = Vec::with_capacity(events.len());

        for event in events {
            let path = LedgerWriter::event_path(&event);
            storage
                .put_raw(
                    &path,
                    Bytes::from(serde_json::to_string(&event).expect("serialize")),
                    WritePrecondition::None,
                )
                .await?;
            paths.push(path);
        }

        Ok(paths)
    }

    fn make_history_run_events(index: usize) -> Vec<OrchestrationEvent> {
        let run_id = format!("run_{index:03}");
        let plan_id = format!("plan_{index:03}");
        let task_key = format!("extract_{index:03}");

        vec![
            OrchestrationEvent::new_with_event_id(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: run_id.clone(),
                    plan_id: plan_id.clone(),
                    trigger: TriggerInfo::Manual {
                        user_id: "user@example.com".to_string(),
                    },
                    root_assets: vec![format!("analytics.{task_key}")],
                    run_key: None,
                    labels: HashMap::new(),
                    code_version: None,
                },
                format!("evt_{index:03}_01_run_triggered"),
            ),
            OrchestrationEvent::new_with_event_id(
                "tenant",
                "workspace",
                OrchestrationEventData::PlanCreated {
                    run_id,
                    plan_id,
                    tasks: vec![TaskDef {
                        key: task_key.clone(),
                        depends_on: vec![],
                        asset_key: Some(format!("analytics.{task_key}")),
                        partition_key: None,
                        max_attempts: 3,
                        heartbeat_timeout_sec: 300,
                        requires_visible_output: false,
                    }],
                },
                format!("evt_{index:03}_02_plan_created"),
            ),
        ]
    }

    #[derive(Debug)]
    struct SnapshotRaceBackend {
        inner: MemoryBackend,
        write_suffix: String,
        race_barrier: Barrier,
        race_hits: AtomicUsize,
        order_pointer_writes: bool,
        pointer_writes: AtomicUsize,
        twin_published: tokio::sync::Notify,
    }

    impl SnapshotRaceBackend {
        fn new(write_suffix: impl Into<String>) -> Self {
            Self {
                inner: MemoryBackend::new(),
                write_suffix: write_suffix.into(),
                race_barrier: Barrier::new(2),
                race_hits: AtomicUsize::new(0),
                order_pointer_writes: false,
                pointer_writes: AtomicUsize::new(0),
                twin_published: tokio::sync::Notify::new(),
            }
        }

        fn should_race(&self, path: &str, precondition: &WritePrecondition) -> bool {
            path.ends_with(self.write_suffix.as_str())
                && matches!(precondition, WritePrecondition::DoesNotExist)
        }
    }

    #[async_trait]
    impl StorageBackend for SnapshotRaceBackend {
        async fn get(&self, path: &str) -> arco_core::error::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: Range<u64>,
        ) -> arco_core::error::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::error::Result<WriteResult> {
            if self.should_race(path, &precondition)
                && self.race_hits.fetch_add(1, Ordering::SeqCst) < 2
            {
                self.race_barrier.wait().await;
            }
            // The seed publication also uses CAS after workspace provisioning.
            if self.order_pointer_writes
                && self.race_hits.load(Ordering::SeqCst) >= 2
                && path.ends_with(orchestration_manifest_pointer_path())
                && matches!(precondition, WritePrecondition::MatchesVersion(_))
            {
                let pointer: OrchestrationManifestPointer = serde_json::from_slice(&data).unwrap();
                if self.pointer_writes.fetch_add(1, Ordering::SeqCst) < 2 {
                    // Both candidates now exist. Publish the unskipped ID before its twin can CAS.
                    self.race_barrier.wait().await;
                    if pointer.manifest_path == self.write_suffix {
                        let result = self.inner.put(path, data, precondition).await;
                        self.twin_published.notify_one();
                        return result;
                    }
                    self.twin_published.notified().await;
                }
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::error::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::error::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> arco_core::error::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: Duration,
        ) -> arco_core::error::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[derive(Debug)]
    struct OneShotL0WriteConflictBackend {
        inner: MemoryBackend,
        pending_conflict: AtomicBool,
        conflict_count: AtomicUsize,
    }

    impl OneShotL0WriteConflictBackend {
        fn new() -> Self {
            Self {
                inner: MemoryBackend::new(),
                pending_conflict: AtomicBool::new(true),
                conflict_count: AtomicUsize::new(0),
            }
        }

        fn conflict_count(&self) -> usize {
            self.conflict_count.load(Ordering::SeqCst)
        }

        fn should_conflict(&self, path: &str, precondition: &WritePrecondition) -> bool {
            path.contains("state/orchestration/l0/")
                && matches!(precondition, WritePrecondition::DoesNotExist)
                && self.pending_conflict.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl StorageBackend for OneShotL0WriteConflictBackend {
        async fn get(&self, path: &str) -> arco_core::error::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: Range<u64>,
        ) -> arco_core::error::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::error::Result<WriteResult> {
            if self.should_conflict(path, &precondition)
                && self.pending_conflict.swap(false, Ordering::SeqCst)
            {
                self.conflict_count.fetch_add(1, Ordering::SeqCst);
                return Ok(WriteResult::PreconditionFailed {
                    current_version: "synthetic-l0-conflict".to_string(),
                });
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::error::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::error::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> arco_core::error::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: Duration,
        ) -> arco_core::error::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[tokio::test]
    async fn compact_events_retries_after_concurrent_manifest_snapshot_conflict() -> Result<()> {
        let backend = Arc::new(SnapshotRaceBackend::new(
            "state/orchestration/manifests/00000000000000000001.json",
        ));
        let (compactor_a, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let compactor_b = MicroCompactor::new(storage.clone());
        let event_paths = write_basic_compaction_events(&storage).await?;

        let (result_a, result_b) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                compactor_a.compact_events(event_paths.clone()),
                compactor_b.compact_events(event_paths),
            )
        })
        .await
        .expect("racing compactors should not deadlock");

        let result_a = result_a?;
        let result_b = result_b?;
        assert!(
            result_a.delta_id.is_some() ^ result_b.delta_id.is_some(),
            "exactly one racing compaction should publish a new delta"
        );

        let manifest = load_current_manifest(&storage).await?;
        assert_eq!(manifest.manifest_id, "00000000000000000001");
        assert_eq!(manifest.l0_count, 1);
        assert_eq!(manifest.l0_deltas.len(), 1);

        Ok(())
    }

    #[tokio::test]
    async fn provision_reservation_race_names_the_occupied_reservation() -> Result<()> {
        let backend = Arc::new(SnapshotRaceBackend::new(
            "state/orchestration/bootstrap-reservation.v1",
        ));
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        let (left, right) = tokio::join!(
            MicroCompactor::provision_workspace(&storage),
            MicroCompactor::provision_workspace(&storage)
        );
        let ((Ok(()), Err(refusal)) | (Err(refusal), Ok(()))) = (left, right) else {
            panic!("exactly one provisioner must win");
        };
        assert!(matches!(refusal, Error::MissingManifestPointer {
            reason: crate::error::MissingPointerReason::RetainedKeys { keys, total: 1 }
        } if keys == vec!["state/orchestration/bootstrap-reservation.v1"]));
        Ok(())
    }

    #[tokio::test]
    async fn compact_events_fenced_retries_after_concurrent_manifest_snapshot_conflict()
    -> Result<()> {
        let backend = Arc::new(SnapshotRaceBackend::new(
            "state/orchestration/manifests/00000000000000000001.json",
        ));
        let (winning_compactor, storage) =
            create_test_compactor_with_backend(backend.clone()).await?;
        let stale_compactor = MicroCompactor::new(storage.clone());
        let event_paths = write_basic_compaction_events(&storage).await?;
        let lock = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        );
        let guard = lock.acquire(Duration::from_secs(30), 1).await?;
        let fencing_token = guard.fencing_token().sequence();

        let (result_a, result_b) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                stale_compactor.compact_events_fenced(
                    event_paths.clone(),
                    fencing_token,
                    orchestration_compaction_lock_path(),
                ),
                winning_compactor.compact_events_fenced(
                    event_paths,
                    fencing_token,
                    orchestration_compaction_lock_path(),
                ),
            )
        })
        .await
        .expect("fenced racing compactors should not deadlock");

        let result_a = result_a?;
        let result_b = result_b?;
        assert!(
            result_a.delta_id.is_some() ^ result_b.delta_id.is_some(),
            "exactly one fenced racing compaction should publish a new delta"
        );

        Ok(())
    }

    async fn race_fenced_batches_after_skip(
        mode: DurabilityMode,
        duplicate: bool,
    ) -> Result<(
        CompactionResult,
        CompactionResult,
        OrchestrationManifest,
        usize,
    )> {
        let backend = Arc::new(SnapshotRaceBackend {
            order_pointer_writes: true,
            ..SnapshotRaceBackend::new(orchestration_manifest_snapshot_path("00000000000000000001"))
        });
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let compactor = compactor
            .with_durability_mode(mode)
            .with_lease_expiry_fold_support(false);
        compactor.compact_events(vec![]).await?;
        let paths = write_basic_compaction_events(&storage).await?;
        let competing_paths = if duplicate {
            paths.clone()
        } else {
            write_events(&storage, make_history_run_events(2)).await?
        };
        let lock_path = orchestration_compaction_lock_path();
        let lock = DistributedLock::new(storage.backend().clone(), lock_path);
        let guard = lock.acquire(Duration::from_secs(30), 1).await?;
        let fence = guard.fencing_token().sequence();
        let (first, second) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                compactor.compact_events_fenced(competing_paths, fence, lock_path),
                compactor.compact_events_fenced(paths, fence, lock_path)
            )
        })
        .await
        .expect("both pointer writers reached the ordered CAS");
        let (first, second) = (first?, second?);
        let selected = load_current_manifest(&storage).await?;
        Ok((
            first,
            second,
            selected,
            backend.pointer_writes.load(Ordering::SeqCst),
        ))
    }

    #[tokio::test]
    async fn same_fence_duplicate_losing_pointer_cas_after_skip_returns_selected_batch()
    -> Result<()> {
        for mode in [DurabilityMode::Visible, DurabilityMode::Persisted] {
            let (first, second, selected, writes) =
                race_fenced_batches_after_skip(mode, true).await?;
            assert_eq!(writes, 2);
            assert_eq!(selected.manifest_id, "00000000000000000001");
            assert_eq!(selected.l0_count, 1);
            assert_eq!(selected.l0_deltas.len(), 1);
            assert!(first.delta_id.is_some() ^ second.delta_id.is_some());
            assert_eq!(first.pointer_version, second.pointer_version);
            for ack in [first, second] {
                assert_eq!(ack.visibility_status, CompactionVisibility::Visible);
                assert_eq!(ack.manifest_id, selected.manifest_id);
                assert_eq!(ack.manifest_revision, selected.revision_ulid);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn same_fence_and_witness_cannot_ack_a_missing_requested_barrier() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let lock_path = orchestration_compaction_lock_path();
        let guard = DistributedLock::new(storage.backend().clone(), lock_path)
            .acquire(Duration::from_secs(30), 1)
            .await?;
        let fence = guard.fencing_token().sequence();
        compactor
            .compact_events_fenced(vec![], fence, lock_path)
            .await?;
        let selected = load_current_manifest(&storage).await?;
        let requested =
            BTreeSet::from([fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_owned()]);
        assert!(
            compactor
                .selected_batch_after_pointer_race(Some(fence), &selected, &requested)
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn different_batch_losing_pointer_cas_after_skip_retries_from_selected_parent()
    -> Result<()> {
        let (first, second, selected, writes) =
            race_fenced_batches_after_skip(DurabilityMode::Visible, false).await?;
        assert_eq!(writes, 3);
        assert_eq!(
            selected.previous_manifest_path,
            Some(orchestration_manifest_snapshot_path("00000000000000000001"))
        );
        assert_eq!(selected.l0_count, 2);
        assert_eq!(selected.l0_deltas.len(), 2);
        assert!(first.delta_id.is_some() && second.delta_id.is_some());
        assert_ne!(first.manifest_revision, second.manifest_revision);
        assert_eq!(first.visibility_status, CompactionVisibility::Visible);
        assert_eq!(second.visibility_status, CompactionVisibility::Visible);
        Ok(())
    }

    #[tokio::test]
    async fn compact_empty_events_returns_current_manifest() -> Result<()> {
        let (compactor, _storage) = create_test_compactor().await?;

        let result = compactor.compact_events(vec![]).await?;

        assert_eq!(result.events_processed, 0);
        assert!(result.delta_id.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn compact_events_fenced_rejects_noncanonical_lock_path() -> Result<()> {
        let (compactor, _storage) = create_test_compactor().await?;

        let error = compactor
            .compact_events_fenced(vec![], 1, "locks/not-the-orchestration-lock.json")
            .await
            .expect_err("noncanonical lock path must be rejected");

        assert!(
            matches!(error, Error::Core(arco_core::Error::InvalidInput(ref message)) if message == "invalid lock_path"),
            "expected invalid lock path error, got {error:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_events_fenced_rejects_missing_lock_holder() -> Result<()> {
        let (compactor, _storage) = create_test_compactor().await?;

        let error = compactor
            .compact_events_fenced(vec![], 1, orchestration_compaction_lock_path())
            .await
            .expect_err("missing lock holder must be rejected");

        assert!(
            matches!(
                error,
                Error::FencingLockUnavailable { ref lock_path, provided: 1 }
                if lock_path == orchestration_compaction_lock_path()
            ),
            "expected missing lock holder error, got {error:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_events_fenced_rejects_stale_lock_holder() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let lock = DistributedLock::new(
            storage.backend().clone(),
            orchestration_compaction_lock_path(),
        );
        let guard = lock.acquire(Duration::from_secs(30), 1).await?;
        let stale_token = guard.fencing_token().sequence().saturating_sub(1);

        let error = compactor
            .compact_events_fenced(vec![], stale_token, orchestration_compaction_lock_path())
            .await
            .expect_err("stale fencing token must be rejected");

        assert!(
            matches!(
                error,
                Error::StaleFencingToken {
                    expected: 1,
                    provided: 0,
                }
            ),
            "expected stale fencing token, got {error:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn write_parquet_file_rejects_overwrite_attempts() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let path = "state/orchestration/l0/existing/runs.parquet";

        storage
            .put_raw(path, Bytes::from_static(b"old"), WritePrecondition::None)
            .await?;

        let error = compactor
            .write_parquet_file(path, Bytes::from_static(b"new"))
            .await
            .expect_err("immutable parquet writes must reject overwrite");

        assert!(
            matches!(
                error,
                Error::Core(arco_core::Error::PreconditionFailed { ref message })
                    if message.as_str()
                        == format!("immutable parquet artifact already exists: {path}")
            ),
            "expected immutable-write precondition failure, got {error:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_events_retries_after_l0_write_conflict() -> Result<()> {
        let backend = Arc::new(OneShotL0WriteConflictBackend::new());
        let (compactor, storage) = create_test_compactor_with_backend(backend.clone()).await?;
        let event_paths = write_basic_compaction_events(&storage).await?;

        let result = compactor.compact_events(event_paths).await?;

        assert!(
            result.delta_id.is_some(),
            "delta publish should still succeed"
        );
        assert_eq!(
            backend.conflict_count(),
            1,
            "expected one synthetic L0 conflict"
        );

        let manifest = load_current_manifest(&storage).await?;
        assert_eq!(
            manifest.l0_count, 1,
            "retry should publish exactly one delta"
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_manifest_records_artifact_metadata_and_hash_suffixed_names() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let event_paths = write_basic_compaction_events(&storage).await?;

        compactor.compact_events(event_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        let manifest_json = serde_json::to_value(&manifest).expect("manifest json");

        let runs_artifact = &manifest_json["l0_deltas"][0]["tables"]["runs"];
        assert!(
            runs_artifact.is_object(),
            "artifact must be stored as metadata"
        );

        let path = runs_artifact["path"]
            .as_str()
            .expect("artifact path must be a string");
        assert!(
            path.contains('.'),
            "artifact file should include a hash-derived suffix: {path}"
        );
        assert!(
            path.ends_with(".parquet"),
            "artifact file should remain parquet: {path}"
        );
        assert!(
            runs_artifact["checksum_sha256"]
                .as_str()
                .is_some_and(|value| !value.is_empty()),
            "artifact must store checksum_sha256"
        );
        assert!(
            runs_artifact["byte_size"]
                .as_u64()
                .is_some_and(|value| value > 0),
            "artifact must store byte_size"
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_merges_l0_into_base_when_limits_are_exceeded() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let mut manifest = OrchestrationManifest::new("01HQXYZ400REV");
        manifest.manifest_id = "00000000000000000000".to_string();
        manifest.l0_limits.max_count = 1;
        manifest.l0_limits.max_rows = u32::MAX;
        manifest.l0_limits.max_age_seconds = u32::MAX;
        compactor
            .publish_manifest(
                &manifest,
                None,
                &compactor
                    .read_manifest_with_version(ReadPointer::Versioned)
                    .await?
                    .1,
                None,
                None,
                None,
                None,
                None,
            )
            .await?;

        let event_paths = write_basic_compaction_events(&storage).await?;
        compactor.compact_events(event_paths).await?;

        let manifest = load_current_manifest(&storage).await?;

        assert!(
            manifest.base_snapshot.snapshot_id.is_some(),
            "base snapshot should be materialized after L0 limit is exceeded"
        );
        assert_eq!(manifest.l0_count, 0, "L0 deltas should be merged into base");
        assert!(
            manifest.l0_deltas.is_empty(),
            "merged L0 deltas should not remain referenced"
        );

        let (_loaded_manifest, state) = compactor.load_state().await?;
        assert!(
            state.runs.contains_key("run_01"),
            "merged base snapshot must preserve state"
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_creates_l0_delta_with_state() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        // Write events to ledger
        let event1 = make_run_triggered_event();
        let event2 = make_plan_created_event();

        let path1 = LedgerWriter::event_path(&event1);
        let path2 = LedgerWriter::event_path(&event2);

        storage
            .put_raw(
                &path1,
                Bytes::from(serde_json::to_string(&event1).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;

        storage
            .put_raw(
                &path2,
                Bytes::from(serde_json::to_string(&event2).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;

        // Compact events
        let result = compactor.compact_events(vec![path1, path2]).await?;

        assert_eq!(result.events_processed, 2);
        assert!(result.delta_id.is_some());

        // Verify manifest was updated
        let manifest = load_current_manifest(&storage).await?;

        assert_eq!(manifest.l0_count, 1);
        assert_eq!(manifest.l0_deltas.len(), 1);
        assert_eq!(manifest.l0_deltas[0].event_range.event_count, 2);
        assert_eq!(manifest.l0_deltas[0].row_counts.catalog_run_index, 2);
        assert!(
            manifest.l0_deltas[0]
                .tables
                .catalog_run_index_by_org
                .contains_key("tenant"),
            "catalog run index should be published as an org-scoped manifest table artifact"
        );

        let pointer_data = storage
            .get_raw(orchestration_manifest_pointer_path())
            .await?;
        let pointer: OrchestrationManifestPointer =
            serde_json::from_slice(&pointer_data).expect("parse pointer");
        assert_eq!(pointer.manifest_id, manifest.manifest_id);
        assert!(
            pointer
                .manifest_path
                .contains("state/orchestration/manifests/")
        );
        let immutable_manifest = storage.get_raw(&pointer.manifest_path).await?;
        let immutable: OrchestrationManifest =
            serde_json::from_slice(&immutable_manifest).expect("parse immutable");
        assert_eq!(immutable.manifest_id, manifest.manifest_id);

        Ok(())
    }

    #[tokio::test]
    async fn compact_rejects_event_loaded_from_noncanonical_path() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let event = make_run_triggered_event();
        let canonical_path = LedgerWriter::event_path(&event);
        let noncanonical_path = format!("{canonical_path}.copy");
        storage
            .put_raw(
                &noncanonical_path,
                Bytes::from(serde_json::to_string(&event).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;

        let error = compactor
            .compact_events(vec![noncanonical_path.clone()])
            .await
            .expect_err("noncanonical event path must be rejected");

        assert!(
            error.to_string().contains("noncanonical event path"),
            "unexpected error: {error}"
        );
        assert!(
            compactor.visible_manifest().await?.is_none(),
            "rejected event must not publish a manifest"
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_rejects_event_outside_storage_scope() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        let event1 = make_run_triggered_event();
        let event2 = make_plan_created_event();
        let event3 = OrchestrationEvent::new_with_event_id(
            "other-tenant",
            "workspace",
            OrchestrationEventData::TaskStarted {
                run_id: "run_01".to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                attempt_id: "attempt_01".to_string(),
                worker_id: "worker-01".to_string(),
            },
            "evt_03_task_started_other_tenant",
        );

        let events = [event1, event2, event3];
        let mut paths = Vec::new();
        for event in events {
            let path = LedgerWriter::event_path(&event);
            storage
                .put_raw(
                    &path,
                    Bytes::from(serde_json::to_string(&event).expect("serialize")),
                    WritePrecondition::None,
                )
                .await?;
            paths.push(path);
        }

        let err = compactor
            .compact_events(paths)
            .await
            .expect_err("mismatched event scope should fail compaction");
        assert!(
            err.to_string().contains("event scope mismatch"),
            "unexpected error: {err}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn fold_state_survives_roundtrip_through_parquet() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        // Compact initial events
        let event1 = make_run_triggered_event();
        let event2 = make_plan_created_event();

        let path1 = LedgerWriter::event_path(&event1);
        let path2 = LedgerWriter::event_path(&event2);

        storage
            .put_raw(
                &path1,
                Bytes::from(serde_json::to_string(&event1).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &path2,
                Bytes::from(serde_json::to_string(&event2).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;

        compactor.compact_events(vec![path1, path2]).await?;

        // Load state from manifest
        let manifest = compactor.get_or_create_manifest().await?;
        let state = compactor.load_current_state(&manifest).await?;

        // Verify state
        assert_eq!(state.runs.len(), 1);
        assert!(state.runs.contains_key("run_01"));
        assert_eq!(state.tasks.len(), 2);
        assert!(
            state
                .tasks
                .contains_key(&("run_01".to_string(), "extract".to_string()))
        );
        assert!(
            state
                .tasks
                .contains_key(&("run_01".to_string(), "transform".to_string()))
        );
        assert_eq!(state.dep_satisfaction.len(), 1);
        assert_eq!(state.catalog_run_index.len(), 2);
        let index_row = state
            .catalog_run_index
            .get(&(
                "tenant".to_string(),
                "workspace".to_string(),
                "run_01".to_string(),
                "extract".to_string(),
            ))
            .expect("catalog run index row should survive parquet roundtrip");
        assert_eq!(index_row.target_namespace.as_deref(), Some("analytics"));
        assert_eq!(index_row.target_table.as_deref(), Some("extract"));

        Ok(())
    }

    #[tokio::test]
    async fn cold_restart_preserves_layer2_backfills_ticks_and_sensors() -> Result<()> {
        let (_compactor, storage) = create_test_compactor().await?;

        let now = Utc::now();
        let scheduled_for = now + chrono::Duration::minutes(5);
        let schedule_id = "sched-01";
        let tick_id = format!("{schedule_id}:{}", scheduled_for.timestamp());

        let sensor_id = "sensor-01";
        let eval_id = "eval-01";

        let backfill_id = "bf-01";
        let chunk_id = "bf-01:0";

        fn event_with_id(
            event_id: &str,
            timestamp: DateTime<Utc>,
            data: OrchestrationEventData,
        ) -> OrchestrationEvent {
            let mut e =
                OrchestrationEvent::new_with_timestamp("tenant", "workspace", data, timestamp);
            e.event_id = event_id.to_string();
            e
        }

        let schedule_def = event_with_id(
            "evt_01",
            now,
            OrchestrationEventData::ScheduleDefinitionUpserted {
                schedule_id: schedule_id.to_string(),
                cron_expression: "* * * * *".to_string(),
                timezone: "UTC".to_string(),
                catchup_window_minutes: 60,
                asset_selection: vec!["asset.a".to_string()],
                code_version: None,
                max_catchup_ticks: 10,
                enabled: true,
            },
        );

        let schedule_tick = event_with_id(
            "evt_02",
            now,
            OrchestrationEventData::ScheduleTicked {
                schedule_id: schedule_id.to_string(),
                scheduled_for,
                tick_id: tick_id.clone(),
                definition_version: "v1".to_string(),
                asset_selection: vec!["asset.a".to_string()],
                partition_selection: None,
                status: TickStatus::Triggered,
                run_key: Some("sched:1".to_string()),
                request_fingerprint: Some("fp-sched-1".to_string()),
            },
        );

        let schedule_run_requested = event_with_id(
            "evt_03",
            now,
            OrchestrationEventData::RunRequested {
                run_key: "sched:1".to_string(),
                request_fingerprint: "fp-sched-1".to_string(),
                asset_selection: vec!["asset.a".to_string()],
                partition_selection: None,
                trigger_source_ref: SourceRef::Schedule {
                    schedule_id: schedule_id.to_string(),
                    tick_id: tick_id.clone(),
                },
                labels: HashMap::new(),
                code_version: None,
            },
        );

        let sensor_eval = event_with_id(
            "evt_04",
            now,
            OrchestrationEventData::SensorEvaluated {
                sensor_id: sensor_id.to_string(),
                eval_id: eval_id.to_string(),
                cursor_before: None,
                cursor_after: Some("c1".to_string()),
                expected_state_version: Some(0),
                trigger_source: TriggerSource::Poll {
                    poll_epoch: scheduled_for.timestamp(),
                },
                run_requests: vec![RunRequest {
                    run_key: "sensor:1".to_string(),
                    request_fingerprint: "fp-sensor-1".to_string(),
                    asset_selection: vec!["asset.b".to_string()],
                    partition_selection: None,
                    code_version: None,
                }],
                status: SensorEvalStatus::Triggered,
            },
        );

        let sensor_run_requested = event_with_id(
            "evt_05",
            now,
            OrchestrationEventData::RunRequested {
                run_key: "sensor:1".to_string(),
                request_fingerprint: "fp-sensor-1".to_string(),
                asset_selection: vec!["asset.b".to_string()],
                partition_selection: None,
                trigger_source_ref: SourceRef::Sensor {
                    sensor_id: sensor_id.to_string(),
                    eval_id: eval_id.to_string(),
                },
                labels: HashMap::new(),
                code_version: None,
            },
        );

        let backfill_created = event_with_id(
            "evt_06",
            now,
            OrchestrationEventData::BackfillCreated {
                backfill_id: backfill_id.to_string(),
                client_request_id: "req-01".to_string(),
                asset_selection: vec!["asset.c".to_string()],
                code_version: None,
                partition_selector: PartitionSelector::Explicit {
                    partition_keys: vec![
                        "2025-01-01".to_string(),
                        "2025-01-02".to_string(),
                        "2025-01-03".to_string(),
                    ],
                },
                total_partitions: 3,
                chunk_size: 2,
                max_concurrent_runs: 2,
                parent_backfill_id: None,
            },
        );

        let backfill_chunk_planned = event_with_id(
            "evt_07",
            now,
            OrchestrationEventData::BackfillChunkPlanned {
                backfill_id: backfill_id.to_string(),
                chunk_id: chunk_id.to_string(),
                chunk_index: 0,
                partition_keys: vec!["2025-01-01".to_string(), "2025-01-02".to_string()],
                run_key: "backfill:bf-01:0".to_string(),
                request_fingerprint: "fp-bf-0".to_string(),
            },
        );

        let backfill_run_requested = event_with_id(
            "evt_08",
            now,
            OrchestrationEventData::RunRequested {
                run_key: "backfill:bf-01:0".to_string(),
                request_fingerprint: "fp-bf-0".to_string(),
                asset_selection: vec!["asset.c".to_string()],
                partition_selection: Some(vec!["2025-01-01".to_string(), "2025-01-02".to_string()]),
                trigger_source_ref: SourceRef::Backfill {
                    backfill_id: backfill_id.to_string(),
                    chunk_id: chunk_id.to_string(),
                },
                labels: HashMap::new(),
                code_version: None,
            },
        );

        let events = vec![
            schedule_def,
            schedule_tick,
            schedule_run_requested,
            sensor_eval,
            sensor_run_requested,
            backfill_created,
            backfill_chunk_planned,
            backfill_run_requested,
        ];

        let mut paths = Vec::new();
        for event in &events {
            let path = LedgerWriter::event_path(event);
            storage
                .put_raw(
                    &path,
                    Bytes::from(serde_json::to_string(event).expect("serialize")),
                    WritePrecondition::None,
                )
                .await?;
            paths.push(path);
        }

        let compactor = MicroCompactor::new(storage.clone());
        compactor.compact_events(paths).await?;

        // Cold restart: create a fresh compactor instance and reload solely from manifest + Parquet.
        let reloaded = MicroCompactor::new(storage.clone());
        let (_manifest, state) = reloaded.load_state().await?;

        assert!(state.schedule_definitions.contains_key(schedule_id));
        assert!(state.schedule_state.contains_key(schedule_id));
        let tick = state.schedule_ticks.get(&tick_id).expect("tick");

        assert!(state.sensor_state.contains_key(sensor_id));
        assert!(state.sensor_evals.contains_key(eval_id));

        assert!(state.backfills.contains_key(backfill_id));
        let chunk = state.backfill_chunks.get(chunk_id).expect("chunk");

        let sched_run_id = tick.run_id.as_deref().expect("schedule run_id");
        let sched_index = state
            .run_key_index
            .get("sched:1")
            .expect("schedule run_key_index");
        assert_eq!(sched_index.run_id.as_str(), sched_run_id);

        let bf_run_id = chunk.run_id.as_deref().expect("backfill chunk run_id");
        let bf_index = state
            .run_key_index
            .get("backfill:bf-01:0")
            .expect("backfill run_key_index");
        assert_eq!(bf_index.run_id.as_str(), bf_run_id);
        let (exact, _) = create_test_compactor().await?;
        selected_history::assert_restores(&reloaded, &exact).await?;

        Ok(())
    }

    #[tokio::test]
    async fn compact_orders_watermarks_by_event_id() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        let event1 = make_run_triggered_event();
        let event2 = make_plan_created_event();

        let event1_id = event1.event_id.clone();
        let event2_id = event2.event_id.clone();
        let path1 = LedgerWriter::event_path(&event1);
        let path2 = LedgerWriter::event_path(&event2);

        storage
            .put_raw(
                &path1,
                Bytes::from(serde_json::to_string(&event1).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &path2,
                Bytes::from(serde_json::to_string(&event2).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;

        compactor
            .compact_events(vec![path2.clone(), path1.clone()])
            .await?;

        let manifest = load_current_manifest(&storage).await?;

        let (expected_event, expected_path) = if event1_id > event2_id {
            (event1_id, path1)
        } else {
            (event2_id, path2)
        };

        assert_eq!(
            manifest.watermarks.events_processed_through.as_deref(),
            Some(expected_event.as_str())
        );
        assert_eq!(
            manifest.watermarks.last_processed_file.as_deref(),
            Some(expected_path.as_str())
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_writes_delta_rows_only() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        let event1 = make_run_triggered_event();
        let event2 = make_plan_created_event();

        let path1 = LedgerWriter::event_path(&event1);
        let path2 = LedgerWriter::event_path(&event2);

        storage
            .put_raw(
                &path1,
                Bytes::from(serde_json::to_string(&event1).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &path2,
                Bytes::from(serde_json::to_string(&event2).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;

        compactor.compact_events(vec![path1, path2]).await?;

        let attempt_id = Ulid::new().to_string();
        let event3 = make_task_started_event(&attempt_id);
        let path3 = LedgerWriter::event_path(&event3);
        storage
            .put_raw(
                &path3,
                Bytes::from(serde_json::to_string(&event3).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;

        compactor.compact_events(vec![path3]).await?;

        let manifest = load_current_manifest(&storage).await?;

        let latest = manifest.l0_deltas.last().expect("delta");
        assert_eq!(latest.row_counts.runs, 0);
        assert_eq!(latest.row_counts.tasks, 1);
        assert_eq!(latest.row_counts.catalog_run_index, 1);
        assert_eq!(latest.row_counts.dep_satisfaction, 0);
        assert_eq!(latest.row_counts.timers, 0);
        assert_eq!(latest.row_counts.dispatch_outbox, 0);
        assert_eq!(latest.row_counts.sensor_state, 0);
        assert_eq!(latest.row_counts.sensor_evals, 0);
        assert_eq!(latest.row_counts.partition_status, 0);
        // Each event records an idempotency key; this delta has 1 TaskStarted event
        assert_eq!(latest.row_counts.idempotency_keys, 1);

        Ok(())
    }

    #[tokio::test]
    async fn callback_compaction_delta_rows_stay_bounded_with_existing_history() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        let mut history = Vec::new();
        for index in 0..32 {
            history.extend(make_history_run_events(index));
        }
        let history_paths = write_events(&storage, history).await?;
        compactor.compact_events(history_paths).await?;

        let history_manifest = load_current_manifest(&storage).await?;
        let history_delta = history_manifest.l0_deltas.last().expect("history delta");
        assert_eq!(history_delta.event_range.event_count, 64);
        assert!(
            history_delta.row_counts.total() >= 96,
            "history seed should create a non-trivial folded state baseline"
        );

        let run_id = "run_000";
        let task_key = "extract_000";
        let attempt_id = "attempt_000";
        let started = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskStarted {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt: 1,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-01".to_string(),
            },
            "evt_callback_001_started",
        );
        let started_paths = write_events(&storage, vec![started]).await?;
        compactor.compact_events(started_paths).await?;

        let heartbeat = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskHeartbeat {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt: 1,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-01".to_string(),
                heartbeat_at: Some(Utc::now()),
                progress_pct: Some(25),
                message: Some("measured heartbeat".to_string()),
            },
            "evt_callback_002_heartbeat",
        );
        let heartbeat_paths = write_events(&storage, vec![heartbeat]).await?;
        compactor.compact_events(heartbeat_paths).await?;

        let heartbeat_manifest = load_current_manifest(&storage).await?;
        let heartbeat_delta = heartbeat_manifest
            .l0_deltas
            .last()
            .expect("heartbeat delta");
        assert_eq!(heartbeat_delta.event_range.event_count, 1);
        assert_eq!(heartbeat_delta.row_counts.tasks, 1);
        assert_eq!(heartbeat_delta.row_counts.catalog_run_index, 1);
        assert_eq!(heartbeat_delta.row_counts.idempotency_keys, 1);
        assert!(
            heartbeat_delta.row_counts.total() <= 3,
            "heartbeat callback delta row budget regressed: {:?}",
            heartbeat_delta.row_counts
        );

        let finished = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskFinished {
                run_id: run_id.to_string(),
                task_key: task_key.to_string(),
                attempt: 1,
                attempt_id: attempt_id.to_string(),
                worker_id: "worker-01".to_string(),
                outcome: TaskOutcome::Succeeded,
                materialization_id: Some("mat-000".to_string()),
                error_message: None,
                output: None,
                error: None,
                metrics: None,
                cancelled_during_phase: None,
                partial_progress_json: None,
                asset_key: Some("analytics.extract_000".to_string()),
                partition_key: None,
                code_version: None,
            },
            "evt_callback_003_finished",
        );
        let finished_paths = write_events(&storage, vec![finished]).await?;
        compactor.compact_events(finished_paths).await?;

        let finished_manifest = load_current_manifest(&storage).await?;
        let finished_delta = finished_manifest.l0_deltas.last().expect("finished delta");
        assert_eq!(finished_delta.event_range.event_count, 1);
        assert_eq!(finished_delta.row_counts.runs, 1);
        assert_eq!(finished_delta.row_counts.tasks, 1);
        assert_eq!(finished_delta.row_counts.catalog_run_index, 1);
        assert_eq!(finished_delta.row_counts.idempotency_keys, 1);
        assert!(
            finished_delta.row_counts.total() <= 4,
            "completion callback delta row budget regressed: {:?}",
            finished_delta.row_counts
        );

        Ok(())
    }

    #[tokio::test]
    async fn compact_persists_out_of_order_dispatch_fields() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        let dispatch_id = DispatchOutboxRow::dispatch_id("run_01", "extract", 1);

        // DispatchEnqueued arrives first (newer ULID)
        let mut enqueued = make_dispatch_enqueued_event(&dispatch_id);
        enqueued.event_id = "01B".to_string();
        let path1 = LedgerWriter::event_path(&enqueued);
        storage
            .put_raw(
                &path1,
                Bytes::from(serde_json::to_string(&enqueued).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;
        compactor.compact_events(vec![path1]).await?;

        // DispatchRequested arrives later but with older ULID
        let mut requested = make_dispatch_requested_event("run_01", "extract", 1, "01HQ123ATT");
        requested.event_id = "01A".to_string();
        let path2 = LedgerWriter::event_path(&requested);
        storage
            .put_raw(
                &path2,
                Bytes::from(serde_json::to_string(&requested).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;
        compactor.compact_events(vec![path2]).await?;

        // Load merged state and verify attempt_id was persisted
        let manifest = compactor.get_or_create_manifest().await?;
        let state = compactor.load_current_state(&manifest).await?;
        let row = state.dispatch_outbox.get(&dispatch_id).expect("outbox row");

        assert_eq!(row.attempt_id, "01HQ123ATT");
        assert_eq!(row.cloud_task_id.as_deref(), Some("d_cloud123"));

        Ok(())
    }

    #[tokio::test]
    async fn compact_persists_out_of_order_timer_fire_at() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        let fire_epoch = 1_705_320_000i64;
        let timer_id = TimerRow::retry_timer_id("run_01", "extract", 1, fire_epoch);

        // TimerEnqueued arrives first (newer ULID)
        let mut enqueued = make_timer_enqueued_event(&timer_id);
        enqueued.event_id = "01B".to_string();
        let path1 = LedgerWriter::event_path(&enqueued);
        storage
            .put_raw(
                &path1,
                Bytes::from(serde_json::to_string(&enqueued).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;
        compactor.compact_events(vec![path1]).await?;

        // TimerRequested arrives later but with older ULID (canonical fire_at differs)
        let canonical_fire_at = DateTime::from_timestamp(fire_epoch + 30, 0).unwrap();
        let mut requested = make_timer_requested_event(&timer_id, canonical_fire_at);
        requested.event_id = "01A".to_string();
        let path2 = LedgerWriter::event_path(&requested);
        storage
            .put_raw(
                &path2,
                Bytes::from(serde_json::to_string(&requested).expect("serialize")),
                WritePrecondition::None,
            )
            .await?;
        compactor.compact_events(vec![path2]).await?;

        // Load merged state and verify fire_at was updated
        let manifest = compactor.get_or_create_manifest().await?;
        let state = compactor.load_current_state(&manifest).await?;
        let row = state.timers.get(&timer_id).expect("timer row");

        assert_eq!(row.fire_at, canonical_fire_at);
        assert_eq!(row.cloud_task_id.as_deref(), Some("t_cloud456"));

        Ok(())
    }

    #[tokio::test]
    async fn publish_manifest_rejects_stale_fencing_before_writing_snapshot() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;

        let mut manifest = OrchestrationManifest::new("01HQXYZ200REV");
        manifest.manifest_id = "00000000000000000010".to_string();
        let snapshot_path = orchestration_manifest_snapshot_path(&manifest.manifest_id);

        let error = compactor
            .publish_manifest(
                &manifest,
                None,
                &compactor
                    .read_manifest_with_version(ReadPointer::Versioned)
                    .await?
                    .1,
                None,
                None,
                Some(1),
                Some(orchestration_compaction_lock_path()),
                None,
            )
            .await
            .expect_err("missing fencing lock must reject publication");
        assert!(
            error.to_string().contains("fencing lock unavailable"),
            "unexpected stale fencing error: {error}"
        );
        assert!(
            storage.head_raw(&snapshot_path).await?.is_none(),
            "failed fencing validation must not strand an immutable manifest snapshot"
        );

        Ok(())
    }

    #[tokio::test]
    async fn publish_manifest_uses_cas() -> Result<()> {
        let (compactor, _storage) = create_test_compactor().await?;

        let mut manifest = OrchestrationManifest::new("01HQXYZ123REV");
        manifest.manifest_id = "00000000000000000000".to_string();
        compactor
            .publish_manifest(
                &manifest,
                None,
                &compactor
                    .read_manifest_with_version(ReadPointer::Versioned)
                    .await?
                    .1,
                None,
                None,
                None,
                None,
                None,
            )
            .await?;

        let (_current, version, pointer, pointer_bytes) = compactor
            .read_manifest_with_version(ReadPointer::Versioned)
            .await?;

        let pointer = pointer.expect("pointer");
        let pointer_bytes = pointer_bytes.expect("pointer bytes");
        let previous_manifest = manifest.clone();

        let mut competing = manifest.clone();
        competing.manifest_id = "00000000000000000001".to_string();
        competing.revision_ulid = "01HQXYZ124REV".to_string();
        compactor
            .publish_manifest(
                &competing,
                Some(&previous_manifest),
                &version,
                Some(&pointer),
                Some(&pointer_bytes),
                None,
                None,
                None,
            )
            .await?;

        let mut stale = manifest;
        stale.manifest_id = "00000000000000000002".to_string();
        let err = compactor
            .publish_manifest(
                &stale,
                Some(&previous_manifest),
                &version,
                Some(&pointer),
                Some(&pointer_bytes),
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("manifest publish failed"));

        Ok(())
    }

    #[tokio::test]
    async fn publish_manifest_reports_persisted_not_visible_on_cas_loss() -> Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace")?;
        MicroCompactor::provision_workspace(&storage).await?;
        let persisted_a =
            MicroCompactor::new(storage.clone()).with_durability_mode(DurabilityMode::Persisted);
        let persisted_b =
            MicroCompactor::new(storage.clone()).with_durability_mode(DurabilityMode::Persisted);

        let mut base = OrchestrationManifest::new("01HQXYZ210REV");
        base.manifest_id = "00000000000000000000".to_string();
        base.epoch = 5;
        let base_outcome = persisted_a
            .publish_manifest(
                &base,
                None,
                &persisted_a
                    .read_manifest_with_version(ReadPointer::Versioned)
                    .await?
                    .1,
                None,
                None,
                None,
                None,
                None,
            )
            .await?;
        let PublishOutcome::Visible {
            pointer_version: base_pointer_version,
            repair_pending: false,
        } = base_outcome
        else {
            panic!("base publish should be visible: {base_outcome:?}");
        };

        let (stale_manifest, stale_version, stale_pointer, stale_pointer_bytes) = persisted_a
            .read_manifest_with_version(ReadPointer::Versioned)
            .await?;

        let stale_pointer = stale_pointer.expect("pointer");
        let stale_pointer_bytes = stale_pointer_bytes.expect("pointer bytes");

        let mut winner = OrchestrationManifest::new("01HQXYZ211REV");
        winner.manifest_id = "00000000000000000001".to_string();
        winner.epoch = 5;
        let winner_outcome = persisted_a
            .publish_manifest(
                &winner,
                Some(&stale_manifest),
                &stale_version,
                Some(&stale_pointer),
                Some(&stale_pointer_bytes),
                None,
                None,
                None,
            )
            .await?;
        let PublishOutcome::Visible {
            pointer_version: winner_pointer_version,
            repair_pending: false,
        } = winner_outcome
        else {
            panic!("winner publish should be visible: {winner_outcome:?}");
        };
        assert_ne!(winner_pointer_version, base_pointer_version);

        let mut stale = OrchestrationManifest::new("01HQXYZ212REV");
        stale.manifest_id = "00000000000000000002".to_string();
        stale.epoch = 5;
        let stale_outcome = persisted_b
            .publish_manifest(
                &stale,
                Some(&stale_manifest),
                &stale_version,
                Some(&stale_pointer),
                Some(&stale_pointer_bytes),
                None,
                None,
                None,
            )
            .await?;
        assert_eq!(stale_outcome, PublishOutcome::PersistedNotVisible);

        Ok(())
    }

    #[tokio::test]
    async fn compact_events_does_not_create_legacy_manifest_or_report_repair_pending() -> Result<()>
    {
        let (compactor, storage) = create_test_compactor().await?;

        let result = compactor.compact_events(vec![]).await?;
        assert_eq!(result.visibility_status, CompactionVisibility::Visible);
        assert!(!result.repair_pending);
        assert!(
            storage
                .head_raw(orchestration_manifest_pointer_path())
                .await?
                .is_some(),
            "pointer CAS must still succeed"
        );
        assert!(
            storage
                .head_raw(arco_core::FlowPaths::orchestration_manifest_path())
                .await?
                .is_none(),
            "legacy orchestration manifest should not be created"
        );

        Ok(())
    }

    #[tokio::test]
    async fn pending_pointer_carries_forward_previously_provisioned_legacy_state() -> Result<()> {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
        MicroCompactor::provision_workspace(&storage).await?;
        let compactor = MicroCompactor::new(storage.clone());

        let mut legacy = OrchestrationManifest::new("01HQLEGACYREV00000000000001");
        legacy.manifest_id = "00000000000000000007".to_string();
        legacy.epoch = 7;
        legacy.watermarks.events_processed_through = Some("evt_legacy".to_string());
        legacy.watermarks.last_visible_event_id = Some("evt_legacy".to_string());
        legacy.watermarks.last_committed_event_id = Some("evt_legacy".to_string());
        storage
            .put_raw(
                arco_core::FlowPaths::orchestration_manifest_path(),
                Bytes::from(serde_json::to_vec(&legacy).expect("serialize legacy manifest")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let result = compactor.compact_events(vec![]).await?;
        assert_eq!(result.visibility_status, CompactionVisibility::Visible);
        assert_eq!(result.manifest_id, legacy.manifest_id);

        let pointer_data = storage
            .get_raw(orchestration_manifest_pointer_path())
            .await?;
        let pointer: OrchestrationManifestPointer =
            serde_json::from_slice(&pointer_data).expect("parse pointer");
        assert_eq!(pointer.manifest_id, legacy.manifest_id);

        let current = load_current_manifest(&storage).await?;
        assert_eq!(current.manifest_id, legacy.manifest_id);
        assert_eq!(
            current.watermarks.events_processed_through,
            legacy.watermarks.events_processed_through
        );

        Ok(())
    }

    /// Walks the chain from the pointer and returns its length, checking that
    /// every predecessor link names the canonical snapshot of a strictly
    /// smaller manifest id, so the chain cannot loop.
    async fn assert_chain_strictly_descends(storage: &ScopedStorage) -> Result<usize> {
        let mut manifest = load_current_manifest(storage).await?;
        let mut length = 1;
        while let Some(previous_path) = manifest.previous_manifest_path.clone() {
            let previous: OrchestrationManifest =
                serde_json::from_slice(&storage.get_raw(&previous_path).await?)
                    .expect("parse predecessor manifest");
            assert_eq!(
                previous_path,
                orchestration_manifest_snapshot_path(&previous.manifest_id),
                "a predecessor link must name an immutable snapshot"
            );
            assert!(
                parse_manifest_id(&previous.manifest_id).expect("predecessor id")
                    < parse_manifest_id(&manifest.manifest_id).expect("manifest id"),
                "{} links to {}",
                manifest.manifest_id,
                previous.manifest_id
            );
            manifest = previous;
            length += 1;
        }
        Ok(length)
    }

    /// Issue #500: a legacy root copied from the first pointer-layout publish
    /// of a build before v0.1.5 names itself as its predecessor. Neither
    /// bootstrap may carry that link into an immutable snapshot.
    #[tokio::test]
    async fn bootstrap_from_the_legacy_root_never_links_a_snapshot_to_it() -> Result<()> {
        for with_events in [false, true] {
            let (compactor, storage) = create_test_compactor().await?;
            let legacy_root = arco_core::FlowPaths::orchestration_manifest_path();
            let mut legacy = OrchestrationManifest::new("01HQLEGACYREV00000000000001");
            legacy.manifest_id = "00000000000000000001".to_string();
            legacy.previous_manifest_path = Some(legacy_root.to_string());
            storage
                .put_raw(
                    legacy_root,
                    Bytes::from(serde_json::to_vec(&legacy).expect("serialize legacy manifest")),
                    WritePrecondition::DoesNotExist,
                )
                .await?;

            let paths = if with_events {
                write_events(&storage, make_history_run_events(0)).await?
            } else {
                Vec::new()
            };
            compactor.compact_events(paths).await?;
            let first = load_current_manifest(&storage).await?;
            assert_eq!(
                first.previous_manifest_path, None,
                "with_events={with_events}: the first snapshot has no immutable predecessor"
            );

            for index in 1..3 {
                let paths = write_events(&storage, make_history_run_events(index)).await?;
                compactor.compact_events(paths).await?;
            }
            assert_eq!(assert_chain_strictly_descends(&storage).await?, 3);
            OrchestrationReconciler::new(storage).check().await?;
        }

        Ok(())
    }

    /// Issue #500: the current writer extends a chain that a build before
    /// v0.1.5 started, and the reconciler check keeps passing on it.
    #[tokio::test]
    async fn compaction_over_a_pre_v0_1_5_chain_keeps_reconciliation_passing() -> Result<()> {
        let (compactor, storage) = create_test_compactor().await?;
        let legacy_root = arco_core::FlowPaths::orchestration_manifest_path();

        // What the first pointer-layout publish of such a build left behind:
        // a snapshot that names the legacy root as its predecessor, a pointer
        // that selects it, and a copy of it at the legacy root.
        let mut first = OrchestrationManifest::new("01HQLEGACYREV00000000000001");
        first.manifest_id = "00000000000000000001".to_string();
        first.previous_manifest_path = Some(legacy_root.to_string());
        let first_path = orchestration_manifest_snapshot_path(&first.manifest_id);
        let first_json = Bytes::from(serde_json::to_vec(&first).expect("serialize manifest"));
        storage
            .put_raw(
                &first_path,
                first_json.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage
            .put_raw(legacy_root, first_json, WritePrecondition::DoesNotExist)
            .await?;
        let pointer = OrchestrationManifestPointer {
            manifest_id: first.manifest_id.clone(),
            manifest_path: first_path.clone(),
            epoch: 0,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        let pending = storage
            .head_raw(orchestration_manifest_pointer_path())
            .await?
            .expect("provisioned pending pointer");
        let result = storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::MatchesVersion(pending.version),
            )
            .await?;
        assert!(matches!(result, WriteResult::Success { .. }));

        for index in 0..2 {
            let paths = write_events(&storage, make_history_run_events(index)).await?;
            compactor.compact_events(paths).await?;
        }
        let head = load_current_manifest(&storage).await?;
        let head_path = orchestration_manifest_snapshot_path("00000000000000000003");
        let second_path = orchestration_manifest_snapshot_path("00000000000000000002");
        assert_eq!(head.manifest_id, "00000000000000000003");
        assert_eq!(head.previous_manifest_path, Some(second_path.clone()));
        let second: OrchestrationManifest =
            serde_json::from_slice(&storage.get_raw(&second_path).await?)
                .expect("parse second manifest");
        assert_eq!(second.previous_manifest_path, Some(first_path));

        let report = OrchestrationReconciler::new(storage.clone())
            .check()
            .await
            .unwrap_or_else(|error| panic!("check over a pre-v0.1.5 chain failed: {error}"));
        assert_eq!(report.current_manifest_path, Some(head_path));
        assert!(report.orphan_manifest_snapshots.is_empty(), "{report:?}");
        assert!(report.orphan_base_dirs.is_empty(), "{report:?}");
        assert!(report.orphan_l0_dirs.is_empty(), "{report:?}");

        Ok(())
    }

    #[tokio::test]
    async fn provision_refuses_pre_pointer_legacy_manifest() -> Result<()> {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
        let legacy = arco_core::FlowPaths::orchestration_manifest_path();
        storage
            .put_raw(
                legacy,
                Bytes::from_static(b"retained"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let retained = "state/orchestration/l0/delta-1/tasks.parquet";
        storage
            .put_raw(
                retained,
                Bytes::from_static(b"retained"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let err = MicroCompactor::provision_workspace(&storage)
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "orchestration manifest pointer is missing; bootstrap refused (observed retained orchestration keys (2 total): [{legacy:?}, {retained:?}])"
            )
        );
        assert_eq!(storage.list("").await?.len(), 2);
        assert_eq!(
            storage.get_raw(legacy).await?,
            Bytes::from_static(b"retained")
        );
        Ok(())
    }

    #[tokio::test]
    async fn provision_refuses_pre_upgrade_state_without_canonical_snapshots() -> Result<()> {
        use crate::error::MissingPointerReason;
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
        let mut paths = Vec::new();
        for i in 0..10 {
            let path = format!("state/orchestration/l0/delta-{i}/tasks.parquet");
            storage
                .put_raw(
                    &path,
                    Bytes::from_static(b"retained"),
                    WritePrecondition::DoesNotExist,
                )
                .await?;
            paths.push(path);
        }
        let err = MicroCompactor::provision_workspace(&storage)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::MissingManifestPointer {
            reason: MissingPointerReason::RetainedKeys { keys, total: 10 }
        } if keys == paths[..8]));
        let mut observed: Vec<_> = storage
            .list("")
            .await?
            .iter()
            .map(ToString::to_string)
            .collect();
        observed.sort();
        assert_eq!(observed, paths);
        Ok(())
    }

    #[test]
    fn persisted_mode_advances_committed_watermark_without_advancing_visible() {
        let mut manifest = OrchestrationManifest::new("01HQXYZ123REV");
        manifest.watermarks = Watermarks {
            last_committed_event_id: Some("evt_01".to_string()),
            last_visible_event_id: Some("evt_01".to_string()),
            events_processed_through: Some("evt_01".to_string()),
            last_processed_file: Some(orchestration_event_path("2025-01-15", "evt_01")),
            last_processed_at: Utc::now(),
        };

        let mut event = make_plan_created_event();
        event.event_id = "evt_02".to_string();
        let path = orchestration_event_path("2025-01-15", &event.event_id);
        let events = vec![(path, event.clone())];

        let changed = update_watermarks(
            &mut manifest,
            &events,
            &event.event_id,
            DurabilityMode::Persisted,
        );

        assert!(changed);
        assert_eq!(
            manifest.watermarks.last_committed_event_id.as_deref(),
            Some("evt_02")
        );
        assert_eq!(
            manifest.watermarks.last_visible_event_id.as_deref(),
            Some("evt_01")
        );
        assert_eq!(
            manifest.watermarks.events_processed_through.as_deref(),
            Some("evt_01")
        );
    }

    #[test]
    fn visibility_lag_reports_zero_when_committed_is_visible() {
        let watermarks = Watermarks {
            last_committed_event_id: Some("evt_03".to_string()),
            last_visible_event_id: Some("evt_03".to_string()),
            events_processed_through: Some("evt_03".to_string()),
            last_processed_file: None,
            last_processed_at: Utc::now(),
        };
        assert_eq!(visibility_lag_events(&watermarks), 0.0);
    }

    #[test]
    fn visibility_lag_reports_one_when_visibility_trails_commit() {
        let watermarks = Watermarks {
            last_committed_event_id: Some("evt_03".to_string()),
            last_visible_event_id: Some("evt_02".to_string()),
            events_processed_through: Some("evt_02".to_string()),
            last_processed_file: None,
            last_processed_at: Utc::now(),
        };
        assert_eq!(visibility_lag_events(&watermarks), 1.0);
    }

    /// Builds the full event chain for one run that completes successfully,
    /// with every event stamped at `timestamp` and deterministic event ids
    /// prefixed by `id_prefix` (ids must sort in fold order).
    /// Mints a ULID event id whose embedded timestamp is `timestamp`, using
    /// `seq` as the random component so ids within the same millisecond sort
    /// in `seq` order. Retention derives its reference from event-id ULID
    /// timestamps, so fixtures must align event ids with the times their
    /// events intend.
    fn ulid_event_id_at(timestamp: DateTime<Utc>, seq: u128) -> String {
        let ms = u64::try_from(timestamp.timestamp_millis()).unwrap_or(0);
        Ulid::from_parts(ms, seq).to_string()
    }

    fn make_completed_run_events(
        run_id: &str,
        timestamp: DateTime<Utc>,
        base_seq: u128,
    ) -> Vec<OrchestrationEvent> {
        make_completed_run_events_with_key(run_id, None, timestamp, base_seq)
    }

    fn make_completed_run_events_with_key(
        run_id: &str,
        run_key: Option<&str>,
        timestamp: DateTime<Utc>,
        base_seq: u128,
    ) -> Vec<OrchestrationEvent> {
        let attempt_id = format!("{run_id}_attempt_1");
        let mut events = vec![
            OrchestrationEvent::new_with_event_id(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: run_id.to_string(),
                    plan_id: format!("{run_id}_plan"),
                    trigger: TriggerInfo::Manual {
                        user_id: "user@example.com".to_string(),
                    },
                    root_assets: vec!["analytics.extract".to_string()],
                    run_key: run_key.map(ToString::to_string),
                    labels: HashMap::new(),
                    code_version: None,
                },
                ulid_event_id_at(timestamp, base_seq + 1),
            ),
            OrchestrationEvent::new_with_event_id(
                "tenant",
                "workspace",
                OrchestrationEventData::PlanCreated {
                    run_id: run_id.to_string(),
                    plan_id: format!("{run_id}_plan"),
                    tasks: vec![TaskDef {
                        key: "extract".to_string(),
                        depends_on: vec![],
                        asset_key: Some("analytics.extract".to_string()),
                        partition_key: None,
                        max_attempts: 3,
                        heartbeat_timeout_sec: 300,
                        requires_visible_output: false,
                    }],
                },
                ulid_event_id_at(timestamp, base_seq + 2),
            ),
            OrchestrationEvent::new_with_event_id(
                "tenant",
                "workspace",
                OrchestrationEventData::TaskStarted {
                    run_id: run_id.to_string(),
                    task_key: "extract".to_string(),
                    attempt: 1,
                    attempt_id: attempt_id.clone(),
                    worker_id: "worker-01".to_string(),
                },
                ulid_event_id_at(timestamp, base_seq + 3),
            ),
            OrchestrationEvent::new_with_event_id(
                "tenant",
                "workspace",
                OrchestrationEventData::TaskFinished {
                    run_id: run_id.to_string(),
                    task_key: "extract".to_string(),
                    attempt: 1,
                    attempt_id,
                    worker_id: "worker-01".to_string(),
                    outcome: TaskOutcome::Succeeded,
                    materialization_id: None,
                    error_message: None,
                    output: None,
                    error: None,
                    metrics: None,
                    cancelled_during_phase: None,
                    partial_progress_json: None,
                    asset_key: Some("analytics.extract".to_string()),
                    partition_key: None,
                    code_version: None,
                },
                ulid_event_id_at(timestamp, base_seq + 4),
            ),
        ];
        for event in &mut events {
            event.timestamp = timestamp;
        }
        events
    }

    fn make_run_requested_event(
        run_key: &str,
        request_fingerprint: &str,
        timestamp: DateTime<Utc>,
        seq: u128,
    ) -> OrchestrationEvent {
        let mut event = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::RunRequested {
                run_key: run_key.to_string(),
                request_fingerprint: request_fingerprint.to_string(),
                asset_selection: vec!["analytics.extract".to_string()],
                partition_selection: None,
                trigger_source_ref: SourceRef::Manual {
                    user_id: "user@example.com".to_string(),
                    request_id: format!("req_{run_key}"),
                },
                labels: HashMap::new(),
                code_version: None,
            },
            ulid_event_id_at(timestamp, seq),
        );
        event.timestamp = timestamp;
        event
    }

    /// Builds a requested + triggered + completed run for `run_key`, with the
    /// deterministic run id the fold derives from the key.
    fn make_completed_keyed_run_events(
        run_key: &str,
        timestamp: DateTime<Utc>,
        base_seq: u128,
    ) -> (String, Vec<OrchestrationEvent>) {
        let run_id =
            crate::orchestration::ids::run_id_from_run_key("tenant", "workspace", run_key, &[]);
        let mut events = vec![make_run_requested_event(
            run_key,
            "fp_a",
            timestamp,
            base_seq + 1,
        )];
        events.extend(make_completed_run_events_with_key(
            &run_id,
            Some(run_key),
            timestamp,
            base_seq + 1,
        ));
        (run_id, events)
    }

    /// Builds a `RunTriggered` event with an explicit event time and sequence.
    fn make_run_triggered_event_at(
        run_id: &str,
        run_key: Option<&str>,
        timestamp: DateTime<Utc>,
        seq: u128,
    ) -> OrchestrationEvent {
        let mut event = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: run_id.to_string(),
                plan_id: format!("{run_id}_plan"),
                trigger: TriggerInfo::Manual {
                    user_id: "user@example.com".to_string(),
                },
                root_assets: vec!["analytics.extract".to_string()],
                run_key: run_key.map(ToString::to_string),
                labels: HashMap::new(),
                code_version: None,
            },
            ulid_event_id_at(timestamp, seq),
        );
        event.timestamp = timestamp;
        event
    }

    /// Collects every tombstoned key recorded by a manifest's L0 deltas as
    /// sorted `table:key` strings, so two fold paths can be compared even when
    /// they spread the same deletions over a different number of deltas.
    async fn collect_manifest_tombstones(
        storage: &ScopedStorage,
        manifest: &OrchestrationManifest,
    ) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        for delta in &manifest.l0_deltas {
            let Some(artifact) = delta.deletions.as_ref() else {
                continue;
            };
            let bytes = storage.get_raw(artifact.path()).await?;
            let deletions: DeltaDeletions =
                serde_json::from_slice(&bytes).expect("parse deletions artifact");
            keys.extend(deletions.runs.iter().map(|k| format!("runs:{k}")));
            keys.extend(
                deletions
                    .tasks
                    .iter()
                    .map(|(run, task)| format!("tasks:{run}/{task}")),
            );
            keys.extend(
                deletions
                    .dispatch_outbox
                    .iter()
                    .map(|k| format!("dispatch_outbox:{k}")),
            );
            keys.extend(
                deletions
                    .run_key_index
                    .iter()
                    .map(|k| format!("run_key_index:{k}")),
            );
            keys.extend(
                deletions
                    .run_key_conflicts
                    .iter()
                    .map(|k| format!("run_key_conflicts:{k}")),
            );
            keys.extend(deletions.timers.iter().map(|k| format!("timers:{k}")));
            keys.extend(
                deletions
                    .catalog_run_index
                    .iter()
                    .map(|(org, ws, run, task)| {
                        format!("catalog_run_index:{org}/{ws}/{run}/{task}")
                    }),
            );
            keys.extend(
                deletions
                    .dep_satisfaction
                    .iter()
                    .map(|(run, up, down)| format!("dep_satisfaction:{run}/{up}/{down}")),
            );
            keys.extend(
                deletions
                    .idempotency_keys
                    .iter()
                    .map(|k| format!("idempotency_keys:{k}")),
            );
            keys.extend(
                deletions
                    .sensor_evals
                    .iter()
                    .map(|k| format!("sensor_evals:{k}")),
            );
        }
        keys.sort();
        keys.dedup();
        Ok(keys)
    }

    fn make_fresh_run_triggered_event(run_id: &str, seq: u128) -> OrchestrationEvent {
        OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: run_id.to_string(),
                plan_id: format!("{run_id}_plan"),
                trigger: TriggerInfo::Manual {
                    user_id: "user@example.com".to_string(),
                },
                root_assets: vec!["analytics.extract".to_string()],
                run_key: None,
                labels: HashMap::new(),
                code_version: None,
            },
            ulid_event_id_at(Utc::now(), seq),
        )
    }

    /// Compares the public projection tables of two fold states.
    ///
    /// The private dependency-graph maps are rebuilt from `dep_satisfaction`
    /// with `HashMap`-iteration-dependent vector ordering, so whole-struct
    /// equality would be flaky; the persisted tables are the contract.
    fn assert_fold_states_equivalent(left: &FoldState, right: &FoldState) {
        assert_eq!(left.runs, right.runs, "runs diverged");
        assert_eq!(left.tasks, right.tasks, "tasks diverged");
        assert_eq!(
            left.catalog_run_index, right.catalog_run_index,
            "catalog_run_index diverged"
        );
        assert_eq!(
            left.dep_satisfaction, right.dep_satisfaction,
            "dep_satisfaction diverged"
        );
        assert_eq!(left.timers, right.timers, "timers diverged");
        assert_eq!(
            left.dispatch_outbox, right.dispatch_outbox,
            "dispatch_outbox diverged"
        );
        assert_eq!(
            left.sensor_state, right.sensor_state,
            "sensor_state diverged"
        );
        assert_eq!(
            left.sensor_evals, right.sensor_evals,
            "sensor_evals diverged"
        );
        assert_eq!(left.backfills, right.backfills, "backfills diverged");
        assert_eq!(
            left.backfill_chunks, right.backfill_chunks,
            "backfill_chunks diverged"
        );
        assert_eq!(
            left.run_key_index, right.run_key_index,
            "run_key_index diverged"
        );
        assert_eq!(
            left.run_key_conflicts, right.run_key_conflicts,
            "run_key_conflicts diverged"
        );
        assert_eq!(
            left.partition_status, right.partition_status,
            "partition_status diverged"
        );
        assert_eq!(
            left.idempotency_keys, right.idempotency_keys,
            "idempotency_keys diverged"
        );
        assert_eq!(
            left.schedule_definitions, right.schedule_definitions,
            "schedule_definitions diverged"
        );
        assert_eq!(
            left.schedule_state, right.schedule_state,
            "schedule_state diverged"
        );
        assert_eq!(
            left.schedule_ticks, right.schedule_ticks,
            "schedule_ticks diverged"
        );
    }

    #[tokio::test]
    async fn deleted_dispatch_outbox_rows_do_not_resurrect_from_l0_deltas() -> Result<()> {
        // Regression for the missing L0 delete channel (#345): a dispatch
        // outbox row pruned by TaskStarted must not reappear after the delta
        // is written and state is reloaded from base + L0 deltas.
        let (compactor, storage) = create_emitting_test_compactor().await?;

        // Δ1: run + plan.
        let seed_paths = write_basic_compaction_events(&storage).await?;
        compactor.compact_events(seed_paths).await?;

        // Δ2: dispatch request creates the outbox row. Event ids must sort
        // after the seed events so row-version merges replay in fold order.
        let attempt_id = "attempt_extract_1".to_string();
        let dispatch_id = DispatchOutboxRow::dispatch_id("run_01", "extract", 1);
        let dispatch = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::DispatchRequested {
                run_id: "run_01".to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                attempt_id: attempt_id.clone(),
                worker_queue: "default-queue".to_string(),
                dispatch_id: dispatch_id.clone(),
            },
            "evt_03_dispatch_requested",
        );
        let dispatch_paths = write_events(&storage, vec![dispatch]).await?;
        compactor.compact_events(dispatch_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(
            state.dispatch_outbox.contains_key(&dispatch_id),
            "dispatch outbox row should exist before consumption"
        );

        // Δ3: TaskStarted consumes and prunes the outbox row.
        let started = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskStarted {
                run_id: "run_01".to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                attempt_id: attempt_id.clone(),
                worker_id: "worker-01".to_string(),
            },
            "evt_04_task_started",
        );
        let started_paths = write_events(&storage, vec![started]).await?;
        compactor.compact_events(started_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        assert!(
            manifest.base_snapshot.snapshot_id.is_none(),
            "test requires the deletion to survive via the delta chain, not a base merge"
        );
        let tombstone_delta = manifest.l0_deltas.last().expect("tombstone delta");
        assert!(
            tombstone_delta.deletion_count >= 1,
            "consuming a dispatch outbox row must record a delta tombstone"
        );
        let deletions_artifact = tombstone_delta
            .deletions
            .as_ref()
            .expect("tombstone delta must reference a deletions artifact");
        let deletions_bytes = storage.get_raw(deletions_artifact.path()).await?;
        let deletions: DeltaDeletions =
            serde_json::from_slice(&deletions_bytes).expect("parse deletions artifact");
        assert!(
            deletions.dispatch_outbox.contains(&dispatch_id),
            "deletions artifact must record the consumed dispatch outbox row"
        );

        let (_, state) = compactor.load_state().await?;
        assert!(
            !state.dispatch_outbox.contains_key(&dispatch_id),
            "deleted dispatch outbox row must not resurrect from the L0 delta chain"
        );

        // A later DispatchEnqueued for the consumed attempt is pruned by the
        // fold and must not resurrect the row either.
        let enqueued = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::DispatchEnqueued {
                dispatch_id: dispatch_id.clone(),
                run_id: Some("run_01".to_string()),
                task_key: Some("extract".to_string()),
                attempt: Some(1),
                cloud_task_id: "d_cloud123".to_string(),
            },
            "evt_05_dispatch_enqueued",
        );
        let enqueued_paths = write_events(&storage, vec![enqueued]).await?;
        compactor.compact_events(enqueued_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(
            !state.dispatch_outbox.contains_key(&dispatch_id),
            "late DispatchEnqueued must not resurrect the consumed dispatch outbox row"
        );

        Ok(())
    }

    #[tokio::test]
    async fn terminal_runs_expire_after_retention_window_via_tombstones() -> Result<()> {
        // Regression for missing terminal-run retention (#341, reopening #255):
        // terminal runs past the retention window are expired together with
        // their task, catalog index, dependency, and dispatch rows, and the
        // remaining folded state no longer scales with expired history.
        let (compactor, storage) = create_emitting_test_compactor().await?;
        let compactor = compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 30,
        });

        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let mut old_events = Vec::new();
        for index in 0..3_u128 {
            old_events.extend(make_completed_run_events(
                &format!("run_old_{index}"),
                old_timestamp,
                (index + 1) * 0x10,
            ));
        }
        let old_paths = write_events(&storage, old_events).await?;
        compactor.compact_events(old_paths).await?;

        // Not yet expired: the retention reference is the newest folded event,
        // which is itself 40 days old.
        let (_, state) = compactor.load_state().await?;
        assert_eq!(state.runs.len(), 3);
        assert!(state.runs.values().all(|run| run.state.is_terminal()));

        // A fresh event advances the retention reference to now, expiring the
        // terminal runs beyond the 30-day window.
        let trigger = make_fresh_run_triggered_event("run_new", 0x100);
        let fresh_paths = write_events(&storage, vec![trigger]).await?;
        compactor.compact_events(fresh_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        let retention_delta = manifest.l0_deltas.last().expect("retention delta");
        assert!(
            retention_delta.deletions.is_some(),
            "terminal-run expiry must be recorded as delta tombstones"
        );
        assert!(
            retention_delta.deletion_count >= 9,
            "expected tombstones for 3 runs + 3 tasks + 3 catalog index rows, got {}",
            retention_delta.deletion_count
        );

        let (_, state) = compactor.load_state().await?;
        assert!(state.runs.contains_key("run_new"), "live run must survive");
        assert!(
            !state
                .runs
                .keys()
                .any(|run_id| run_id.starts_with("run_old")),
            "expired terminal runs must leave the projection"
        );
        assert!(
            !state
                .tasks
                .keys()
                .any(|(run_id, _)| run_id.starts_with("run_old")),
            "expired runs' tasks must leave the projection"
        );
        assert!(
            !state
                .catalog_run_index
                .keys()
                .any(|(_, _, run_id, _)| run_id.starts_with("run_old")),
            "expired runs' catalog index rows must leave the projection"
        );
        assert!(
            !state
                .dep_satisfaction
                .keys()
                .any(|(run_id, _, _)| run_id.starts_with("run_old")),
            "expired runs' dependency rows must leave the projection"
        );
        assert!(
            state
                .dispatch_outbox
                .values()
                .all(|row| !row.run_id.starts_with("run_old")),
            "expired runs' dispatch outbox rows must leave the projection"
        );

        // #255 invariant: the state every compaction loads and rewrites is now
        // bounded by live history, not all-time history.
        assert_eq!(state.runs.len(), 1);

        Ok(())
    }

    #[tokio::test]
    async fn expired_terminal_run_stays_expired_when_older_deltas_still_contain_it() -> Result<()> {
        // The #341/#345 coupling property: retention tombstones must win over
        // older L0 deltas that still carry the expired run's rows. Without the
        // delete channel this exact fold order resurrects the run.
        let (compactor, storage) = create_emitting_test_compactor().await?;
        let compactor = compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 30,
        });

        // Δ1 carries the terminal run's rows (completed 40 days ago).
        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let old_paths = write_events(
            &storage,
            make_completed_run_events("run_old", old_timestamp, 0x10),
        )
        .await?;
        compactor.compact_events(old_paths).await?;

        // Δ2 carries the retention tombstones.
        let trigger = make_fresh_run_triggered_event("run_new", 0x100);
        let fresh_paths = write_events(&storage, vec![trigger]).await?;
        compactor.compact_events(fresh_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        assert!(
            manifest.base_snapshot.snapshot_id.is_none(),
            "test requires the older delta to remain in the fold chain"
        );
        assert!(manifest.l0_deltas.len() >= 2);
        let older_delta = &manifest.l0_deltas[manifest.l0_deltas.len() - 2];
        assert!(
            older_delta.row_counts.runs >= 1,
            "the older delta must still physically contain the expired run"
        );
        let newest_delta = manifest.l0_deltas.last().expect("tombstone delta");
        assert!(newest_delta.deletions.is_some());

        // Loading folds the older delta (run present) and then the tombstone
        // delta: the run must stay expired.
        let (_, state) = compactor.load_state().await?;
        assert!(
            !state.runs.contains_key("run_old"),
            "expired run resurrected by folding an older delta that still contains it"
        );

        // Further folds over the same chain must also keep it expired.
        let trigger = make_fresh_run_triggered_event("run_new_2", 0x200);
        let fresh_paths = write_events(&storage, vec![trigger]).await?;
        compactor.compact_events(fresh_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(!state.runs.contains_key("run_old"));
        assert!(state.runs.contains_key("run_new"));
        assert!(state.runs.contains_key("run_new_2"));

        Ok(())
    }

    #[tokio::test]
    async fn terminal_run_expiry_survives_base_merge() -> Result<()> {
        // Merge-path counterpart: when the retention sweep coincides with a
        // base merge, the rewritten base snapshot must exclude expired runs.
        let (compactor, storage) = create_emitting_test_compactor().await?;
        let compactor = compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 30,
        });

        let mut manifest = OrchestrationManifest::new("01HQXYZ700REV");
        manifest.manifest_id = "00000000000000000000".to_string();
        manifest.l0_limits.max_count = 1;
        manifest.l0_limits.max_rows = u32::MAX;
        manifest.l0_limits.max_age_seconds = u32::MAX;
        compactor
            .publish_manifest(
                &manifest,
                None,
                &compactor
                    .read_manifest_with_version(ReadPointer::Versioned)
                    .await?
                    .1,
                None,
                None,
                None,
                None,
                None,
            )
            .await?;

        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let old_paths = write_events(
            &storage,
            make_completed_run_events("run_old", old_timestamp, 0x10),
        )
        .await?;
        compactor.compact_events(old_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        assert!(manifest.base_snapshot.snapshot_id.is_some());
        let (_, state) = compactor.load_state().await?;
        assert!(state.runs.contains_key("run_old"));

        let trigger = make_fresh_run_triggered_event("run_new", 0x100);
        let fresh_paths = write_events(&storage, vec![trigger]).await?;
        compactor.compact_events(fresh_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        assert!(
            manifest.l0_deltas.is_empty(),
            "retention sweep should have merged into the base snapshot"
        );
        let (_, state) = compactor.load_state().await?;
        assert!(
            !state.runs.contains_key("run_old"),
            "expired run must not survive the base merge"
        );
        assert!(state.runs.contains_key("run_new"));

        Ok(())
    }

    #[tokio::test]
    async fn incremental_folds_match_full_replay_of_event_chain() -> Result<()> {
        // Phase 3A replay-equivalence: folding the chain one event at a time
        // (deltas, tombstones, retention sweeps) must produce the same state
        // as replaying the full chain in one batch on a fresh workspace.
        let limits = RetentionLimits {
            terminal_run_days: 30,
        };
        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let recent_timestamp = Utc::now() - chrono::Duration::days(1);

        let mut chain = Vec::new();
        let (keyed_run_id, keyed_events) =
            make_completed_keyed_run_events("rk_replay", old_timestamp, 0x08);
        chain.extend(keyed_events);
        chain.extend(make_completed_run_events("run_old", old_timestamp, 0x10));
        chain.extend(make_completed_run_events(
            "run_live",
            recent_timestamp,
            0x20,
        ));
        chain.push(make_fresh_run_triggered_event("run_new", 0x100));

        // The case the comparison used to miss: an event whose admissibility
        // depends on state the retention sweep removes. `rk_replay` is reused
        // after its run expired, so the request is admissible only if the
        // expiry has already been applied when the request is folded.
        let fresh_timestamp = Utc::now();
        chain.push(make_run_requested_event(
            "rk_replay",
            "fp_a",
            fresh_timestamp,
            0x300,
        ));

        // (a) Incremental: one compaction per event.
        let (incremental, incremental_storage) = create_emitting_test_compactor().await?;
        let incremental = incremental.with_retention_limits(limits.clone());
        for event in &chain {
            let paths = write_events(&incremental_storage, vec![event.clone()]).await?;
            incremental.compact_events(paths).await?;
        }
        let (_, incremental_state) = incremental.load_state().await?;

        // (b) Full replay: the entire chain in one batch.
        let (full, full_storage) = create_emitting_test_compactor().await?;
        let full = full.with_retention_limits(limits);
        let paths = write_events(&full_storage, chain).await?;
        full.compact_events(paths).await?;
        let (_, full_state) = full.load_state().await?;

        // Both paths expire run_old and the keyed run's original run row,
        // retain run_live, and see run_new.
        assert!(!full_state.runs.contains_key("run_old"));
        assert!(full_state.runs.contains_key("run_live"));
        assert!(full_state.runs.contains_key("run_new"));
        // The reused run key is re-admitted in both paths, pointing at the
        // deterministic run id the fold derives from the key.
        assert_eq!(
            full_state
                .run_key_index
                .get("rk_replay")
                .map(|row| row.run_id.as_str()),
            Some(keyed_run_id.as_str()),
            "reusing an expired run key must re-create its dedup entry"
        );
        assert_fold_states_equivalent(&incremental_state, &full_state);

        Ok(())
    }

    /// Rewrites the currently published manifest as a pre-delete-channel
    /// compactor would: parse it with the `c3c0867` structs (which have no
    /// `deletions`, `deletion_count`, or `delete_channel_version` fields) and
    /// write the re-serialized, tombstone-free document back in its place.
    async fn strip_published_manifest_like_pre_change_writer(
        storage: &ScopedStorage,
    ) -> Result<String> {
        let pointer_data = storage
            .get_raw(orchestration_manifest_pointer_path())
            .await?;
        let pointer: OrchestrationManifestPointer =
            serde_json::from_slice(&pointer_data).expect("parse pointer");
        let manifest_data = storage.get_raw(&pointer.manifest_path).await?;

        // The pre-change reader keeps every field it knows (including
        // `schema_version`) and silently drops the ones it does not.
        let mut value: serde_json::Value =
            serde_json::from_slice(&manifest_data).expect("parse manifest json");
        if let Some(deltas) = value.get_mut("l0_deltas").and_then(|d| d.as_array_mut()) {
            for delta in deltas {
                if let Some(object) = delta.as_object_mut() {
                    object.remove("deletions");
                    object.remove("deletion_count");
                }
            }
        }
        if let Some(base) = value
            .get_mut("base_snapshot")
            .and_then(|b| b.as_object_mut())
        {
            base.remove("delete_channel_version");
        }

        storage
            .put_raw(
                &pointer.manifest_path,
                Bytes::from(serde_json::to_vec(&value).expect("serialize stripped manifest")),
                WritePrecondition::None,
            )
            .await?;
        Ok(pointer.manifest_path)
    }

    #[tokio::test]
    async fn stripped_delete_channel_manifest_is_rejected_instead_of_republished() -> Result<()> {
        // A compactor at c3c0867 round-trips a tombstone-bearing manifest
        // without its `deletions` references and republishes state in which
        // every expired row is resurrected. The next fold must refuse to
        // publish from that manifest rather than compounding the corruption.
        let (compactor, storage) = create_emitting_test_compactor().await?;
        let compactor = compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 30,
        });

        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let old_paths = write_events(
            &storage,
            make_completed_run_events("run_old", old_timestamp, 0x10),
        )
        .await?;
        compactor.compact_events(old_paths).await?;
        let expiry_paths = write_events(
            &storage,
            vec![make_fresh_run_triggered_event("run_new", 0x100)],
        )
        .await?;
        compactor.compact_events(expiry_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        assert!(
            manifest.declares_delete_channel(),
            "an emitting fold must declare the delete channel"
        );
        assert!(
            manifest
                .l0_deltas
                .iter()
                .all(|delta| delta.deletions.is_some()),
            "every emitted delta carries the required-understanding artifact"
        );

        strip_published_manifest_like_pre_change_writer(&storage).await?;

        let stripped = load_current_manifest(&storage).await?;
        assert!(
            stripped.declares_delete_channel(),
            "the pre-change writer preserves schema_version"
        );
        assert!(
            stripped
                .l0_deltas
                .iter()
                .all(|delta| delta.deletions.is_none()),
            "the round trip must actually strip the tombstone references"
        );

        let next_paths = write_events(
            &storage,
            vec![make_fresh_run_triggered_event("run_later", 0x200)],
        )
        .await?;
        let error = compactor
            .compact_events(next_paths)
            .await
            .expect_err("a stripped delete-channel manifest must not be folded forward");
        let message = error.to_string();
        assert!(
            message.contains("stripped") && message.contains("Rebuild"),
            "the failure must name the strip and demand a rebuild: {message}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn legacy_delta_chain_needs_a_ledger_rebuild_to_drop_a_deleted_dispatch() -> Result<()> {
        // Deltas written before the delete channel (or during the
        // understand-only rollout phase) record no tombstones, so a row the
        // fold removed in memory resurrects from the delta chain. Enabling
        // emission does not repair that history: only a rebuild from the
        // ledger does, which is why #345 is not closed by the feature alone.
        let (legacy, legacy_storage) = create_test_compactor().await?;
        assert!(
            !legacy.tombstone_mode.emits(),
            "the default rollout phase must be understand-only"
        );

        let seed_paths = write_basic_compaction_events(&legacy_storage).await?;
        legacy.compact_events(seed_paths).await?;

        let attempt_id = "attempt_extract_1".to_string();
        let dispatch_id = DispatchOutboxRow::dispatch_id("run_01", "extract", 1);
        let dispatch = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::DispatchRequested {
                run_id: "run_01".to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                attempt_id: attempt_id.clone(),
                worker_queue: "default-queue".to_string(),
                dispatch_id: dispatch_id.clone(),
            },
            "evt_03_dispatch_requested",
        );
        let started = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::TaskStarted {
                run_id: "run_01".to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                attempt_id,
                worker_id: "worker-01".to_string(),
            },
            "evt_04_task_started",
        );

        let dispatch_paths = write_events(&legacy_storage, vec![dispatch.clone()]).await?;
        legacy.compact_events(dispatch_paths).await?;
        let started_paths = write_events(&legacy_storage, vec![started.clone()]).await?;
        legacy.compact_events(started_paths).await?;

        let legacy_manifest = load_current_manifest(&legacy_storage).await?;
        assert!(
            legacy_manifest
                .l0_deltas
                .iter()
                .all(|delta| delta.deletions.is_none()),
            "an understand-only fold must not emit tombstones"
        );
        assert_eq!(
            legacy_manifest.schema_version, MANIFEST_SCHEMA_VERSION_LEGACY,
            "an understand-only fold must not declare the delete channel"
        );
        let (_, legacy_state) = legacy.load_state().await?;
        assert!(
            legacy_state.dispatch_outbox.contains_key(&dispatch_id),
            "without tombstones the consumed dispatch row resurrects from the \
             delta chain: this is the history a rebuild has to repair"
        );

        // Upgrade: replay the same ordered ledger into a clean workspace with
        // emission enabled.
        let (rebuilt, rebuilt_storage) = create_emitting_test_compactor().await?;
        let mut event_paths = write_basic_compaction_events(&rebuilt_storage).await?;
        event_paths.extend(write_events(&rebuilt_storage, vec![dispatch]).await?);
        event_paths.extend(write_events(&rebuilt_storage, vec![started]).await?);
        rebuilt
            .salvage_from_ledger_manifest(LedgerRebuildManifest { event_paths })
            .await?;

        let (_, rebuilt_state) = rebuilt.load_state().await?;
        assert!(
            !rebuilt_state.dispatch_outbox.contains_key(&dispatch_id),
            "after a ledger rebuild the deleted dispatch must never reappear"
        );
        assert!(
            rebuilt_state
                .tasks
                .contains_key(&("run_01".to_string(), "extract".to_string())),
            "the rebuild must still reproduce the surviving projection rows"
        );

        Ok(())
    }

    #[tokio::test]
    async fn run_key_reuse_across_expiry_is_batch_boundary_independent() -> Result<()> {
        // Retention used to run once per batch, after every event in the batch
        // had been folded, which made the outcome depend on how the ledger was
        // cut into batches. Incrementally: the expiry lands before the reuse,
        // so the reuse is admitted. Rebuilt in one batch: the reuse saw the
        // stale run-key index and was suppressed, its RunTriggered saw the
        // stale run and was suppressed, and the epilogue prune then deleted the
        // stale rows — leaving neither the old run nor its replacement.
        //
        // The frontier now advances at deterministic event-order points, so
        // both paths must agree on every persisted table and on the union of
        // tombstones they recorded.
        let limits = RetentionLimits {
            terminal_run_days: 30,
        };
        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let fresh_timestamp = Utc::now();

        // 1. An old completed keyed run.
        let (keyed_run_id, mut chain) =
            make_completed_keyed_run_events("rk_recycle", old_timestamp, 0x08);
        // 2. A fresh event that carries the retention frontier past the run's
        //    expiry.
        chain.push(make_run_triggered_event_at(
            "run_barrier",
            None,
            fresh_timestamp,
            0x100,
        ));
        // 3. The same run key requested again, after the expiry.
        chain.push(make_run_requested_event(
            "rk_recycle",
            "fp_a",
            fresh_timestamp,
            0x200,
        ));
        // 4. The replacement run being triggered.
        chain.push(make_run_triggered_event_at(
            &keyed_run_id,
            Some("rk_recycle"),
            fresh_timestamp,
            0x300,
        ));

        let (incremental, incremental_storage) = create_emitting_test_compactor().await?;
        let incremental = incremental.with_retention_limits(limits.clone());
        for event in &chain {
            let paths = write_events(&incremental_storage, vec![event.clone()]).await?;
            incremental.compact_events(paths).await?;
        }
        let (incremental_manifest, incremental_state) = incremental.load_state().await?;

        let (full, full_storage) = create_emitting_test_compactor().await?;
        let full = full.with_retention_limits(limits);
        let paths = write_events(&full_storage, chain).await?;
        full.compact_events(paths).await?;
        let (full_manifest, full_state) = full.load_state().await?;

        // The replacement exists in both paths: the reuse was admitted and its
        // trigger recreated the run row.
        for (label, state) in [
            ("incremental", &incremental_state),
            ("full replay", &full_state),
        ] {
            assert!(
                state.runs.contains_key(&keyed_run_id),
                "{label}: reusing an expired run key must leave a replacement run"
            );
            assert_eq!(
                state
                    .run_key_index
                    .get("rk_recycle")
                    .map(|row| row.run_id.as_str()),
                Some(keyed_run_id.as_str()),
                "{label}: the replacement must own the run-key index entry"
            );
            assert!(
                state.runs.contains_key("run_barrier"),
                "{label}: the barrier run must survive"
            );
        }

        assert_fold_states_equivalent(&incremental_state, &full_state);

        // Tombstone artifacts are compared for what they must guarantee, not
        // for byte equality: a delta only needs to tombstone rows that were
        // already in the state it diffed against. The incremental path folded
        // the old run into an earlier delta, so its expiry must be recorded;
        // the single-batch replay created and expired the same rows inside one
        // fold, so it correctly records nothing.
        let incremental_tombstones =
            collect_manifest_tombstones(&incremental_storage, &incremental_manifest).await?;
        let full_tombstones = collect_manifest_tombstones(&full_storage, &full_manifest).await?;
        assert!(
            incremental_tombstones
                .iter()
                .any(|key| key == &format!("runs:{keyed_run_id}")),
            "the expired run must appear as a tombstone: {incremental_tombstones:?}"
        );
        assert!(
            incremental_tombstones
                .iter()
                .any(|key| key == "run_key_index:rk_recycle"),
            "the expired run-key index entry must appear as a tombstone: \
             {incremental_tombstones:?}"
        );
        // Whatever either path tombstoned, the reconstructed projections agree,
        // so no tombstone stranded a row the other path kept.
        for (label, tombstones, state) in [
            ("incremental", &incremental_tombstones, &incremental_state),
            ("full replay", &full_tombstones, &full_state),
        ] {
            for key in tombstones {
                if let Some(run_id) = key.strip_prefix("runs:") {
                    assert!(
                        !state.runs.contains_key(run_id) || run_id == keyed_run_id,
                        "{label}: tombstoned run {run_id} is still live without a re-insert"
                    );
                }
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn far_past_worker_completion_timestamp_does_not_expire_fresh_terminal_run() -> Result<()>
    {
        // A worker whose clock is a decade behind reports `completed_at` in the
        // far past, and that value reaches `RunRow::completed_at`. Retention
        // must not read it: classifying a run that finished seconds ago as
        // older than the window would tombstone fresh terminal evidence in the
        // very fold that recorded it. The age reference is the run row's
        // server-minted `row_version` instead.
        let (compactor, storage) = create_emitting_test_compactor().await?;
        let compactor = compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 30,
        });

        // Event ids are minted now (server time); the producer timestamps that
        // become `completed_at` claim ten years ago.
        let now = Utc::now();
        let mut events = make_completed_run_events("run_skewed_worker", now, 0x10);
        let far_past = now - chrono::Duration::days(3650);
        for event in &mut events {
            event.timestamp = far_past;
        }
        let paths = write_events(&storage, events).await?;
        compactor.compact_events(paths).await?;

        let (_, state) = compactor.load_state().await?;
        let run = state
            .runs
            .get("run_skewed_worker")
            .expect("the just-completed run must exist");
        assert_eq!(
            run.completed_at.map(|at| at.timestamp_millis()),
            Some(far_past.timestamp_millis()),
            "the worker-reported completion time is still recorded as observation metadata"
        );

        // A later fold must not expire it either: the frontier advances, but
        // the run's server-derived age is still seconds.
        let later_paths = write_events(
            &storage,
            vec![make_fresh_run_triggered_event("run_after", 0x100)],
        )
        .await?;
        compactor.compact_events(later_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(
            state.runs.contains_key("run_skewed_worker"),
            "a run that terminated seconds ago must not be retention-expired \
             because a worker clock claimed it finished a decade ago"
        );
        assert!(
            state
                .tasks
                .contains_key(&("run_skewed_worker".to_string(), "extract".to_string())),
            "the fresh terminal task evidence must survive with its run"
        );

        Ok(())
    }

    #[tokio::test]
    async fn skewed_producer_timestamp_does_not_mass_prune_recent_runs() -> Result<()> {
        // Regression: the retention reference must come from server-minted
        // event-id ULIDs, not producer `event.timestamp`. A single event with
        // a far-future producer clock must not advance the reference and
        // irreversibly prune terminal runs that are recent by event-id time.
        let (compactor, storage) = create_emitting_test_compactor().await?;
        let compactor = compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 30,
        });

        let recent_timestamp = Utc::now() - chrono::Duration::days(1);
        let recent_paths = write_events(
            &storage,
            make_completed_run_events("run_recent", recent_timestamp, 0x10),
        )
        .await?;
        compactor.compact_events(recent_paths).await?;

        // The skewed event's producer timestamp is ten years in the future,
        // but its event id is a ULID minted "now" by the appending server.
        let mut skewed = make_fresh_run_triggered_event("run_skewed", 0x100);
        skewed.timestamp = Utc::now() + chrono::Duration::days(3650);
        let skewed_paths = write_events(&storage, vec![skewed]).await?;
        compactor.compact_events(skewed_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(
            state.runs.contains_key("run_recent"),
            "a skewed producer timestamp must not prune runs that are recent by event-id time"
        );
        assert!(state.runs.contains_key("run_skewed"));

        Ok(())
    }

    #[tokio::test]
    async fn pruned_run_key_frees_dedup_for_a_fresh_run() -> Result<()> {
        // Regression: expiring a terminal run must expire its run_key_index
        // entry through the same tombstone channel. Otherwise a later
        // RunRequested reusing the key is idempotently swallowed into a run
        // that no longer exists and the client gets a run_id that can never
        // be found.
        let (compactor, storage) = create_emitting_test_compactor().await?;
        let compactor = compactor.with_retention_limits(RetentionLimits {
            terminal_run_days: 30,
        });

        // Δ1: a keyed run, requested/completed 40 days ago.
        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let (keyed_run_id, keyed_events) =
            make_completed_keyed_run_events("rk_retire", old_timestamp, 0x08);
        let old_paths = write_events(&storage, keyed_events).await?;
        compactor.compact_events(old_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(state.runs.contains_key(&keyed_run_id));
        assert_eq!(
            state
                .run_key_index
                .get("rk_retire")
                .map(|row| row.run_id.as_str()),
            Some(keyed_run_id.as_str())
        );

        // Δ2: a fresh event expires the keyed run together with its run-key
        // index entry, recorded as delta tombstones.
        let fresh_paths = write_events(
            &storage,
            vec![make_fresh_run_triggered_event("run_new", 0x100)],
        )
        .await?;
        compactor.compact_events(fresh_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        let tombstone_delta = manifest.l0_deltas.last().expect("tombstone delta");
        let deletions_artifact = tombstone_delta
            .deletions
            .as_ref()
            .expect("retention sweep must reference a deletions artifact");
        let deletions_bytes = storage.get_raw(deletions_artifact.path()).await?;
        let deletions: DeltaDeletions =
            serde_json::from_slice(&deletions_bytes).expect("parse deletions artifact");
        assert!(
            deletions.run_key_index.contains(&"rk_retire".to_string()),
            "expiring a keyed run must tombstone its run_key_index entry"
        );

        let (_, state) = compactor.load_state().await?;
        assert!(!state.runs.contains_key(&keyed_run_id));
        assert!(
            !state.run_key_index.contains_key("rk_retire"),
            "pruned run's run_key_index entry must leave the projection"
        );

        // Δ3: reusing the run key after expiry must create a fresh dedup
        // entry instead of being swallowed into the pruned run.
        let request = make_run_requested_event("rk_retire", "fp_a", Utc::now(), 0x200);
        let request_event_id = request.event_id.clone();
        let request_paths = write_events(&storage, vec![request]).await?;
        compactor.compact_events(request_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert_eq!(
            state
                .run_key_index
                .get("rk_retire")
                .map(|row| row.row_version.as_str()),
            Some(request_event_id.as_str()),
            "a reused run key must create a fresh run_key_index entry after expiry"
        );

        // Δ4: the re-requested run triggers and is visible again.
        let mut retrigger = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: keyed_run_id.clone(),
                plan_id: format!("{keyed_run_id}_plan"),
                trigger: TriggerInfo::Manual {
                    user_id: "user@example.com".to_string(),
                },
                root_assets: vec!["analytics.extract".to_string()],
                run_key: Some("rk_retire".to_string()),
                labels: HashMap::new(),
                code_version: None,
            },
            ulid_event_id_at(Utc::now(), 0x300),
        );
        retrigger.timestamp = Utc::now();
        let retrigger_paths = write_events(&storage, vec![retrigger]).await?;
        compactor.compact_events(retrigger_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(
            state.runs.contains_key(&keyed_run_id),
            "the reused run key must produce a live run, not a dangling run_id"
        );

        Ok(())
    }

    #[tokio::test]
    async fn expired_sensor_evals_and_idempotency_keys_prune_via_tombstones() -> Result<()> {
        // Regression mirroring #345 for sensor_evals/idempotency_keys: their
        // expiry must flow through the delta tombstone channel during folds,
        // not be silently re-applied by every read of the delta chain.
        let (compactor, storage) = create_emitting_test_compactor().await?;

        // Δ1: a sensor evaluation recorded 40 days ago.
        let old_timestamp = Utc::now() - chrono::Duration::days(40);
        let mut eval = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::SensorEvaluated {
                sensor_id: "sensor_a".to_string(),
                eval_id: "eval_old".to_string(),
                cursor_before: None,
                cursor_after: Some("cursor_1".to_string()),
                expected_state_version: None,
                trigger_source: TriggerSource::Poll {
                    poll_epoch: old_timestamp.timestamp(),
                },
                run_requests: vec![],
                status: SensorEvalStatus::NoNewData,
            },
            ulid_event_id_at(old_timestamp, 0x10),
        );
        eval.timestamp = old_timestamp;
        let old_idempotency_key = eval.idempotency_key.clone();
        let old_paths = write_events(&storage, vec![eval]).await?;
        compactor.compact_events(old_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(state.sensor_evals.contains_key("eval_old"));
        assert!(state.idempotency_keys.contains_key(&old_idempotency_key));

        // Δ2: a fresh event advances the retention reference; the expiry must
        // be recorded as delta tombstones.
        let fresh_paths = write_events(
            &storage,
            vec![make_fresh_run_triggered_event("run_new", 0x100)],
        )
        .await?;
        compactor.compact_events(fresh_paths).await?;

        let manifest = load_current_manifest(&storage).await?;
        assert!(
            manifest.base_snapshot.snapshot_id.is_none(),
            "test requires the expiry to survive via the delta chain, not a base merge"
        );
        let older_delta = &manifest.l0_deltas[manifest.l0_deltas.len() - 2];
        assert!(
            older_delta.row_counts.sensor_evals >= 1,
            "the older delta must still physically contain the expired eval"
        );
        let tombstone_delta = manifest.l0_deltas.last().expect("tombstone delta");
        let deletions_artifact = tombstone_delta
            .deletions
            .as_ref()
            .expect("sensor/idempotency expiry must reference a deletions artifact");
        let deletions_bytes = storage.get_raw(deletions_artifact.path()).await?;
        let deletions: DeltaDeletions =
            serde_json::from_slice(&deletions_bytes).expect("parse deletions artifact");
        assert!(
            deletions.sensor_evals.contains(&"eval_old".to_string()),
            "expired sensor eval must be tombstoned"
        );
        assert!(
            deletions.idempotency_keys.contains(&old_idempotency_key),
            "expired idempotency key must be tombstoned"
        );

        let (_, state) = compactor.load_state().await?;
        assert!(!state.sensor_evals.contains_key("eval_old"));
        assert!(!state.idempotency_keys.contains_key(&old_idempotency_key));

        // Further folds over the same chain must not resurrect the rows.
        let more_paths = write_events(
            &storage,
            vec![make_fresh_run_triggered_event("run_new_2", 0x200)],
        )
        .await?;
        compactor.compact_events(more_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(
            !state.sensor_evals.contains_key("eval_old"),
            "expired sensor eval resurrected from the delta chain"
        );
        assert!(
            !state.idempotency_keys.contains_key(&old_idempotency_key),
            "expired idempotency key resurrected from the delta chain"
        );

        Ok(())
    }

    #[tokio::test]
    async fn skewed_sensor_eval_timestamp_does_not_hide_recent_rows_on_load() -> Result<()> {
        // Regression for the read-path half of the prune asymmetry: the old
        // load-time prune derived its reference from producer row timestamps,
        // so one far-future `evaluated_at` invisibly suppressed recent rows
        // on every load, with no tombstones recording the removal.
        let (compactor, storage) = create_test_compactor().await?;

        let mut skewed = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::SensorEvaluated {
                sensor_id: "sensor_skew".to_string(),
                eval_id: "eval_skew".to_string(),
                cursor_before: None,
                cursor_after: None,
                expected_state_version: None,
                trigger_source: TriggerSource::Poll { poll_epoch: 1 },
                run_requests: vec![],
                status: SensorEvalStatus::NoNewData,
            },
            ulid_event_id_at(Utc::now(), 0x10),
        );
        skewed.timestamp = Utc::now() + chrono::Duration::days(3650);
        let skewed_paths = write_events(&storage, vec![skewed]).await?;
        compactor.compact_events(skewed_paths).await?;

        let mut recent = OrchestrationEvent::new_with_event_id(
            "tenant",
            "workspace",
            OrchestrationEventData::SensorEvaluated {
                sensor_id: "sensor_fresh".to_string(),
                eval_id: "eval_fresh".to_string(),
                cursor_before: None,
                cursor_after: None,
                expected_state_version: None,
                trigger_source: TriggerSource::Poll { poll_epoch: 2 },
                run_requests: vec![],
                status: SensorEvalStatus::NoNewData,
            },
            ulid_event_id_at(Utc::now(), 0x100),
        );
        recent.timestamp = Utc::now();
        let recent_paths = write_events(&storage, vec![recent]).await?;
        compactor.compact_events(recent_paths).await?;

        let (_, state) = compactor.load_state().await?;
        assert!(
            state.sensor_evals.contains_key("eval_fresh"),
            "a skewed row timestamp must not hide recent rows from readers"
        );

        Ok(())
    }

    #[test]
    fn prune_terminal_runs_respects_window_terminal_state_and_disable() {
        use crate::orchestration::compactor::fold::{
            DispatchStatus, RunKeyConflictRow, RunKeyIndexRow, RunRow, RunState, TimerState,
            TimerType as FoldTimerType,
        };

        fn make_run_row(
            run_id: &str,
            state: RunState,
            triggered_at: DateTime<Utc>,
            completed_at: Option<DateTime<Utc>>,
        ) -> RunRow {
            RunRow {
                fold_capabilities: BTreeSet::default(),
                run_id: run_id.to_string(),
                plan_id: format!("{run_id}_plan"),
                state,
                run_key: None,
                labels: HashMap::new(),
                code_version: None,
                cancel_requested: false,
                tasks_total: 1,
                tasks_completed: 1,
                tasks_succeeded: 1,
                tasks_failed: 0,
                tasks_skipped: 0,
                tasks_cancelled: 0,
                triggered_at,
                completed_at,
                row_version: "01HQXYZROWVERSION0000000000".to_string(),
            }
        }

        let now = Utc::now();
        let mut state = FoldState::new();
        // Terminal beyond the window: pruned.
        state.runs.insert(
            "run_expired".to_string(),
            make_run_row(
                "run_expired",
                RunState::Succeeded,
                now - chrono::Duration::days(41),
                Some(now - chrono::Duration::days(40)),
            ),
        );
        // Terminal within the window: kept.
        state.runs.insert(
            "run_recent".to_string(),
            make_run_row(
                "run_recent",
                RunState::Failed,
                now - chrono::Duration::days(11),
                Some(now - chrono::Duration::days(10)),
            ),
        );
        // Non-terminal, however old: kept.
        state.runs.insert(
            "run_running".to_string(),
            make_run_row(
                "run_running",
                RunState::Running,
                now - chrono::Duration::days(100),
                None,
            ),
        );
        // Terminal with missing completed_at: conservative triggered_at fallback.
        state.runs.insert(
            "run_no_completion".to_string(),
            make_run_row(
                "run_no_completion",
                RunState::Cancelled,
                now - chrono::Duration::days(50),
                None,
            ),
        );
        let expired_dispatch_id = DispatchOutboxRow::dispatch_id("run_expired", "extract", 1);
        state.dispatch_outbox.insert(
            expired_dispatch_id.clone(),
            DispatchOutboxRow {
                run_id: "run_expired".to_string(),
                task_key: "extract".to_string(),
                attempt: 1,
                dispatch_id: expired_dispatch_id.clone(),
                cloud_task_id: None,
                status: DispatchStatus::Pending,
                attempt_id: "attempt_1".to_string(),
                worker_queue: "default-queue".to_string(),
                created_at: now - chrono::Duration::days(40),
                row_version: "01HQXYZROWVERSION0000000001".to_string(),
            },
        );
        // A retry timer bound to the expired run, and a cron timer bound to no
        // run: only the first is collateral of the run's expiry.
        let expired_timer_id = "timer:retry:run_expired:extract:1".to_string();
        state.timers.insert(
            expired_timer_id.clone(),
            TimerRow {
                timer_id: expired_timer_id.clone(),
                cloud_task_id: None,
                timer_type: FoldTimerType::Retry,
                run_id: Some("run_expired".to_string()),
                task_key: Some("extract".to_string()),
                attempt: Some(1),
                fire_at: now - chrono::Duration::days(40),
                state: TimerState::Scheduled,
                payload: None,
                row_version: "01HQXYZROWVERSION0000000004".to_string(),
            },
        );
        let cron_timer_id = "timer:cron:schedule_live".to_string();
        state.timers.insert(
            cron_timer_id.clone(),
            TimerRow {
                timer_id: cron_timer_id.clone(),
                cloud_task_id: None,
                timer_type: FoldTimerType::Cron,
                run_id: None,
                task_key: None,
                attempt: None,
                fire_at: now,
                state: TimerState::Scheduled,
                payload: None,
                row_version: "01HQXYZROWVERSION0000000005".to_string(),
            },
        );

        let make_run_key_row = |run_key: &str, run_id: &str| RunKeyIndexRow {
            tenant_id: "tenant".to_string(),
            workspace_id: "workspace".to_string(),
            run_key: run_key.to_string(),
            run_id: run_id.to_string(),
            request_fingerprint: "fp_a".to_string(),
            code_version: None,
            created_at: now - chrono::Duration::days(40),
            row_version: "01HQXYZROWVERSION0000000002".to_string(),
        };
        state.run_key_index.insert(
            "rk_expired".to_string(),
            make_run_key_row("rk_expired", "run_expired"),
        );
        state.run_key_index.insert(
            "rk_recent".to_string(),
            make_run_key_row("rk_recent", "run_recent"),
        );
        let make_conflict_row = |run_key: &str| RunKeyConflictRow {
            tenant_id: "tenant".to_string(),
            workspace_id: "workspace".to_string(),
            run_key: run_key.to_string(),
            existing_fingerprint: "fp_a".to_string(),
            conflicting_fingerprint: "fp_b".to_string(),
            conflicting_event_id: "01HQXYZCONFLICTEVENT0000000".to_string(),
            detected_at: now - chrono::Duration::days(40),
        };
        state.run_key_conflicts.insert(
            "conflict:rk_expired:evt".to_string(),
            make_conflict_row("rk_expired"),
        );
        state.run_key_conflicts.insert(
            "conflict:rk_recent:evt".to_string(),
            make_conflict_row("rk_recent"),
        );

        let limits = RetentionLimits {
            terminal_run_days: 30,
        };
        let expired = expired_terminal_runs(&state, now, &limits);
        prune_terminal_runs(&mut state, &expired);

        assert!(!state.runs.contains_key("run_expired"));
        assert!(!state.runs.contains_key("run_no_completion"));
        assert!(state.runs.contains_key("run_recent"));
        assert!(state.runs.contains_key("run_running"));
        assert!(
            !state.dispatch_outbox.contains_key(&expired_dispatch_id),
            "expired run's dispatch outbox rows must be pruned with it"
        );
        assert!(
            !state.timers.contains_key(&expired_timer_id),
            "an expired run's timers must be pruned with it instead of being \
             stranded with a run_id that resolves to nothing"
        );
        assert!(
            state.timers.contains_key(&cron_timer_id),
            "run-independent schedule timers must survive terminal-run expiry"
        );
        assert!(
            !state.run_key_index.contains_key("rk_expired"),
            "expired run's run_key_index entry must be pruned with it"
        );
        assert!(
            !state
                .run_key_conflicts
                .contains_key("conflict:rk_expired:evt"),
            "expired run key's conflict rows must be pruned with it"
        );
        assert!(
            state.run_key_index.contains_key("rk_recent"),
            "live run's run_key_index entry must survive"
        );
        assert!(
            state
                .run_key_conflicts
                .contains_key("conflict:rk_recent:evt"),
            "live run key's conflict rows must survive"
        );

        // A zero-day window disables terminal-run expiry entirely.
        let mut disabled_state = FoldState::new();
        disabled_state.runs.insert(
            "run_expired".to_string(),
            make_run_row(
                "run_expired",
                RunState::Succeeded,
                now - chrono::Duration::days(400),
                Some(now - chrono::Duration::days(400)),
            ),
        );
        let expired = expired_terminal_runs(
            &disabled_state,
            now,
            &RetentionLimits {
                terminal_run_days: 0,
            },
        );
        prune_terminal_runs(&mut disabled_state, &expired);
        assert!(disabled_state.runs.contains_key("run_expired"));
    }

    #[test]
    fn deletions_from_states_records_all_removed_keys_sorted() {
        use crate::orchestration::compactor::fold::{DispatchStatus, RunRow, RunState};
        let now = Utc::now();
        let run_row = RunRow {
            fold_capabilities: BTreeSet::default(),
            run_id: "run_01".to_string(),
            plan_id: "plan_01".to_string(),
            state: RunState::Succeeded,
            run_key: None,
            labels: HashMap::new(),
            code_version: None,
            cancel_requested: false,
            tasks_total: 1,
            tasks_completed: 1,
            tasks_succeeded: 1,
            tasks_failed: 0,
            tasks_skipped: 0,
            tasks_cancelled: 0,
            triggered_at: now,
            completed_at: Some(now),
            row_version: "01HQXYZROWVERSION0000000002".to_string(),
        };
        let dispatch_row = |dispatch_id: &str| DispatchOutboxRow {
            run_id: "run_01".to_string(),
            task_key: "extract".to_string(),
            attempt: 1,
            dispatch_id: dispatch_id.to_string(),
            cloud_task_id: None,
            status: DispatchStatus::Pending,
            attempt_id: "attempt_1".to_string(),
            worker_queue: "default-queue".to_string(),
            created_at: now,
            row_version: "01HQXYZROWVERSION0000000003".to_string(),
        };

        let mut base = FoldState::new();
        base.runs.insert("run_01".to_string(), run_row.clone());
        base.dispatch_outbox
            .insert("dispatch:b".to_string(), dispatch_row("dispatch:b"));
        base.dispatch_outbox
            .insert("dispatch:a".to_string(), dispatch_row("dispatch:a"));

        let mut current = FoldState::new();
        current.runs.insert("run_01".to_string(), run_row);

        let deletions = deletions_from_states(&base, &current);
        assert!(
            deletions.runs.is_empty(),
            "retained rows must not be tombstoned"
        );
        assert_eq!(
            deletions.dispatch_outbox,
            vec!["dispatch:a".to_string(), "dispatch:b".to_string()],
            "tombstone keys must be sorted for deterministic artifacts"
        );
        assert_eq!(deletions.total(), 2);

        let mut merged = FoldState::new();
        merged.runs.insert(
            "run_01".to_string(),
            current.runs.get("run_01").cloned().expect("run row"),
        );
        merged
            .dispatch_outbox
            .insert("dispatch:a".to_string(), dispatch_row("dispatch:a"));
        merged
            .dispatch_outbox
            .insert("dispatch:b".to_string(), dispatch_row("dispatch:b"));
        apply_deletions(&mut merged, &deletions);
        assert!(merged.dispatch_outbox.is_empty());
        assert!(merged.runs.contains_key("run_01"));
    }
}
