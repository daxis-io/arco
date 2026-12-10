//! Binding a coordinator to its Delta root when the root may already hold logs,
//! and the operator migration for coordinator state written before root binding.
//!
//! Coordinator state written before root binding, by 0.3.0 and by the builds
//! that preceded root binding, has no `table_root`. The request path adopts
//! such state only when it has no reservation and at most 64 contiguous commits
//! under the registered root. [`DeltaCommitCoordinator::migrate_unbound_root`]
//! verifies a longer history with a paged listing, verifies recorded log
//! digests, can copy history that 0.3.0 Unity Catalog preview commits wrote
//! under `tables/{table_id}`, finalizes or abandons an expired reservation, and
//! then binds the root with one compare-and-swap. A dry run writes nothing, and
//! an apply writes nothing until the whole history has verified.

use arco_core::DeltaPaths;
use arco_core::storage::{WritePrecondition, WriteResult};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::{try_join, try_join_all};
use futures::stream::{self, TryStreamExt as _};
use serde::Serialize;

use super::{DeltaCommitCoordinator, MAX_PINNED_DELTA_VERSION, StoredCoordinatorState, sha256_hex};
use crate::error::{DeltaError, Result};
use crate::types::InflightCommit;

/// Largest committed history, in versions, that one migration call verifies.
pub const MAX_ROOT_MIGRATION_VERSIONS: i64 = 1_000_000;

/// Objects requested per listing page.
const LOG_PAGE: usize = 1_000;
/// Versions whose logs one call reads at once, to compare copies under both
/// roots or to read ahead of relocation. It bounds the logs held in memory.
const LOG_READ_CONCURRENCY: usize = 8;
/// Bounds one `_delta_log/` listing, which also returns the checkpoints,
/// checksums and staged commits stored next to the versions.
const MAX_LISTED_LOG_OBJECTS: usize = 4_000_000;

const INFLIGHT_LIVE: &str = "delta_root_migration_inflight_live";
const HISTORY_INCOMPLETE: &str = "delta_root_migration_history_incomplete";
const LEGACY_LOGS_PRESENT: &str = "delta_root_migration_legacy_logs_present";
const LOG_CONFLICT: &str = "delta_root_migration_log_conflict";
const INFLIGHT_UNRECOVERABLE: &str = "delta_root_migration_inflight_unrecoverable";
const DIGEST_MISMATCH: &str = "delta_root_migration_digest_mismatch";
const LOG_ONLY_HISTORY: &str = "delta_root_migration_log_only_history";
const HISTORY_TOO_LONG: &str = "delta_root_migration_history_too_long";
const STATE_INVALID: &str = "delta_root_migration_state_invalid";
const STATE_CHANGED: &str = "delta_root_migration_state_changed";

/// What an operator asks the root migration to do. Every option defaults to off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RootMigrationOptions {
    /// Writes the migration. Without it the call verifies and reports only.
    pub apply: bool,
    /// Copies versions that exist only under the default `tables/{table_id}`
    /// root to the registered root, and leaves the default-root copies in place.
    pub relocate_legacy_logs: bool,
    /// Clears an expired reservation whose staged payload is gone or replaced,
    /// when neither a log nor a commit receipt exists for it.
    pub abandon_unrecoverable_inflight: bool,
}

/// What a root migration found or did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RootMigrationOutcome {
    /// No coordinator history and no log: the first write binds the root.
    NotRequired,
    /// The coordinator is already bound to this root, and nothing was written.
    AlreadyBound,
    /// Dry run: the history verified, and an apply would bind the root.
    Ready,
    /// This call bound the root.
    Bound,
    /// The coordinator was already bound, and this call finalized its expired
    /// reservation.
    Recovered,
}

/// How the migration treats an inflight reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InflightResolution {
    /// The reservation of a bound coordinator is still live and stays with its
    /// writer.
    Live,
    /// The staged payload is intact, so the reservation finalizes at its version.
    Finalize,
    /// The reservation is cleared, and its version stays free for the next commit.
    Abandon,
}

/// The inflight reservation a migration found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InflightMigration {
    /// The reservation's commit id, which is the commit's `Idempotency-Key`.
    pub commit_id: String,
    /// The Delta log version the reservation holds.
    pub version: i64,
    /// What the migration does, or for a dry run would do, with the reservation.
    pub resolution: InflightResolution,
}

/// What happens to the log digests that pinned reads depend on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DigestResolution {
    /// The state records no digests, so pinned reads stay unavailable. The
    /// migration never creates digests.
    Absent,
    /// The recorded digests match the logs and are kept.
    Verified,
    /// The recorded digests match the logs and are dropped, because pinned
    /// reads serve only the default root.
    Cleared,
    /// The coordinator was already bound, and its digests were not checked again.
    NotChecked,
}

/// The result of a root migration call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RootMigrationReport {
    /// The root the coordinator binds to, relative to the workspace.
    pub table_root: String,
    /// What the call found or did.
    pub outcome: RootMigrationOutcome,
    /// The committed version recorded when the call started, or `-1`.
    pub latest_version: i64,
    /// The committed version after the call or, for a dry run, after an apply.
    pub finalized_version: i64,
    /// Committed versions whose logs were verified present.
    pub verified_versions: u64,
    /// Versions copied, or for a dry run to be copied, from the default root.
    pub relocated_versions: u64,
    /// The inflight reservation, when the state holds one.
    pub inflight: Option<InflightMigration>,
    /// What happens to the recorded log digests.
    pub digests: DigestResolution,
}

/// A root migration that stopped before it completed.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct RootMigrationError {
    /// Why the migration stopped. Refusals are conflicts named
    /// `delta_root_migration_*`.
    pub error: DeltaError,
    /// Whether the call may have written objects before it stopped: it had
    /// started a write of a relocated log, the root binding, or a step of
    /// reservation recovery. A write that failed may still have reached
    /// storage, so it counts.
    pub wrote: bool,
}

/// Tracks whether a migration call may have written, and announces its first
/// write before that write starts.
struct Writes<'a> {
    started: bool,
    before_first: Option<Box<dyn FnOnce() + Send + 'a>>,
}

impl<'a> Writes<'a> {
    fn new(before_first: impl FnOnce() + Send + 'a) -> Self {
        Self {
            started: false,
            before_first: Some(Box::new(before_first)),
        }
    }

    /// Runs before every write. A write that fails, or whose call is dropped
    /// while it is in progress, may still reach storage, so it counts from here.
    fn begin(&mut self) {
        self.started = true;
        if let Some(announce) = self.before_first.take() {
            announce();
        }
    }
}

/// A verified migration of unbound state, ready to apply.
struct MigrationPlan {
    latest_version: i64,
    relocations: Vec<i64>,
    digests: DigestResolution,
    inflight: Option<InflightMigration>,
}

impl MigrationPlan {
    fn resolution(&self) -> Option<InflightResolution> {
        self.inflight.as_ref().map(|inflight| inflight.resolution)
    }

    fn report(
        self,
        table_root: &str,
        outcome: RootMigrationOutcome,
        finalized_version: i64,
    ) -> RootMigrationReport {
        RootMigrationReport {
            table_root: table_root.to_string(),
            outcome,
            latest_version: self.latest_version,
            finalized_version,
            verified_versions: u64::try_from(self.latest_version.saturating_add(1))
                .unwrap_or_default(),
            relocated_versions: u64::try_from(self.relocations.len()).unwrap_or(u64::MAX),
            inflight: self.inflight,
            digests: self.digests,
        }
    }
}

impl DeltaCommitCoordinator {
    /// Whether binding an unbound coordinator would adopt a log version it
    /// never reserved.
    ///
    /// A coordinator binds its root before it reserves `latest + 1`, so that log
    /// version must not exist yet. Without committed history, a registered
    /// location must hold no object under `_delta_log/` at all: any object there
    /// belongs to an incarnation this coordinator has no record of. The default
    /// `tables/{table_id}` root is keyed by this table's own id, so it is checked
    /// by exact keys and needs no listing: the next version and, without
    /// committed history, the `_last_checkpoint` pointer, which a checkpointed
    /// log keeps after its cleanup removed version 0.
    ///
    /// A concurrent first write binds the root and then commits `latest + 1`,
    /// so an occupied slot shows a foreign log only while the state that
    /// `latest` came from is unchanged. The caller checks that.
    pub(super) async fn next_log_slot_occupied(&self, latest: i64) -> Result<bool> {
        let occupied = if latest < 0 && !self.is_canonical_root() {
            let page = self
                .log_storage
                .list_page_meta(&self.paths.delta_log_prefix(), None, 1)
                .await?;
            !page.objects.is_empty() || page.next_start_after.is_some()
        } else {
            let next = self.paths.delta_log_json(latest.saturating_add(1))?;
            let checkpoint = format!("{}_last_checkpoint", self.paths.delta_log_prefix());
            self.log_storage.head_raw(&next).await?.is_some()
                || (latest < 0 && self.log_storage.head_raw(&checkpoint).await?.is_some())
        };
        Ok(occupied)
    }

    /// Verifies coordinator state written before root binding and, with
    /// [`RootMigrationOptions::apply`], binds this coordinator's root.
    ///
    /// Every committed version `0..=latest_version` must be present under this
    /// root, or under the default root when `relocate_legacy_logs` copies it.
    /// No log may exist beyond the committed head or an expired reservation's
    /// version, and recorded digests must match the logs. After the root binds,
    /// an expired reservation with an intact staged payload is finalized by the
    /// coordinator's normal recovery; one that cannot be recovered is cleared
    /// only with `abandon_unrecoverable_inflight`. For a coordinator that is
    /// already bound, the call reports a pending reservation and, with `apply`,
    /// finalizes it once expired, so a re-run converges after a failed
    /// recovery. Nothing is written before verification completes.
    ///
    /// # Errors
    ///
    /// Returns a [`RootMigrationError`] that carries a `delta_root_migration_*`
    /// conflict for a refusal, the root mismatch for a coordinator bound to a
    /// different root, or a storage error, and says whether the call may have
    /// written anything first.
    pub async fn migrate_unbound_root(
        &self,
        options: RootMigrationOptions,
        now: DateTime<Utc>,
    ) -> std::result::Result<RootMigrationReport, RootMigrationError> {
        self.migrate_unbound_root_with_hook(options, now, || {})
            .await
    }

    /// Runs [`Self::migrate_unbound_root`] and calls `before_first_write` once,
    /// immediately before the call starts its first write.
    ///
    /// A dry run, a refusal, and a call that finds nothing to write never call
    /// it. A caller that records the call there, for example in an audit log,
    /// therefore holds a record of every call that may have written, including
    /// one that is dropped while a write is in progress or fails part-way.
    ///
    /// # Errors
    ///
    /// The same as [`Self::migrate_unbound_root`].
    pub async fn migrate_unbound_root_with_hook(
        &self,
        options: RootMigrationOptions,
        now: DateTime<Utc>,
        before_first_write: impl FnOnce() + Send,
    ) -> std::result::Result<RootMigrationReport, RootMigrationError> {
        let mut writes = Writes::new(before_first_write);
        let result = self.run_root_migration(options, now, &mut writes).await;
        result.map_err(|error| RootMigrationError {
            error,
            wrote: writes.started,
        })
    }

    async fn run_root_migration(
        &self,
        options: RootMigrationOptions,
        now: DateTime<Utc>,
        writes: &mut Writes<'_>,
    ) -> Result<RootMigrationReport> {
        let (state, version) = self.load_state().await?;
        if state.table_root.is_some() {
            self.require_bound_root(&state)?;
            return self
                .converge_bound_state(&state, options, now, writes)
                .await;
        }
        if state.core.latest_version == -1
            && state.core.inflight.is_none()
            && state.canonical_log_sha256.is_empty()
        {
            // Nothing committed and nothing reserved: the first write binds the root.
            if let Err(refusal) = self.require_empty_history().await {
                return Err(self.unless_state_changed(refusal, version.as_deref()).await);
            }
            return Ok(RootMigrationReport {
                table_root: self.paths.table_root().to_string(),
                outcome: RootMigrationOutcome::NotRequired,
                latest_version: -1,
                finalized_version: -1,
                verified_versions: 0,
                relocated_versions: 0,
                inflight: None,
                digests: DigestResolution::Absent,
            });
        }
        let Some(version) = version else {
            // Only the empty default state has no stored version.
            return Err(DeltaError::conflict(STATE_INVALID));
        };
        let plan = match self.plan_unbound_state(&state, options, now).await {
            Ok(plan) => plan,
            Err(refusal) => return Err(self.unless_state_changed(refusal, Some(&version)).await),
        };
        if !options.apply {
            let finalized = plan
                .inflight
                .as_ref()
                .filter(|inflight| inflight.resolution == InflightResolution::Finalize)
                .map_or(plan.latest_version, |inflight| inflight.version);
            return Ok(plan.report(
                self.paths.table_root(),
                RootMigrationOutcome::Ready,
                finalized,
            ));
        }
        self.apply_plan(state, &version, plan, now, writes).await
    }

    /// Verification lists the logs after it reads the state, so a request that
    /// adopts the table on first use and commits in between makes its own log
    /// look foreign. A refusal is therefore reported as a state change once the
    /// state no longer has the `version` that verification started from.
    async fn unless_state_changed(&self, refusal: DeltaError, version: Option<&str>) -> DeltaError {
        let changed = matches!(refusal, DeltaError::Conflict { .. })
            && self
                .state_version()
                .await
                .is_ok_and(|current| current.as_deref() != version);
        if changed {
            DeltaError::conflict(STATE_CHANGED)
        } else {
            refusal
        }
    }

    async fn plan_unbound_state(
        &self,
        state: &StoredCoordinatorState,
        options: RootMigrationOptions,
        now: DateTime<Utc>,
    ) -> Result<MigrationPlan> {
        let latest = state.core.latest_version;
        if latest < -1 {
            return Err(DeltaError::conflict(STATE_INVALID));
        }
        if latest >= MAX_ROOT_MIGRATION_VERSIONS {
            return Err(DeltaError::conflict(HISTORY_TOO_LONG));
        }
        require_digest_count(state)?;
        let inflight = state.core.inflight.as_ref();
        if let Some(inflight) = inflight {
            if now.timestamp_millis() < inflight.expires_at_ms {
                return Err(DeltaError::conflict(INFLIGHT_LIVE));
            }
            self.require_next_reservation(latest, inflight)?;
        }
        let head = inflight.map_or(latest, |inflight| inflight.version);

        let legacy = (!self.is_canonical_root()).then(|| DeltaPaths::legacy(self.paths.table_id()));
        let (registered, defaults) = try_join(self.log_versions(&self.paths), async {
            match &legacy {
                Some(legacy) => self.log_versions(legacy).await,
                None => Ok(Vec::new()),
            }
        })
        .await?;
        if registered.last().is_some_and(|version| *version > head)
            || defaults.last().is_some_and(|version| *version > head)
        {
            return Err(DeltaError::conflict(LOG_CONFLICT));
        }
        if !defaults.is_empty() && !options.relocate_legacy_logs {
            return Err(DeltaError::conflict(LEGACY_LOGS_PRESENT));
        }
        let relocations = self
            .compare_roots(head, latest, &registered, &defaults, legacy.as_ref())
            .await?;
        let digests = self
            .verify_digests(state, &relocations, legacy.as_ref())
            .await?;
        let inflight = match inflight {
            Some(inflight) => Some(
                self.plan_reservation(
                    state,
                    inflight,
                    legacy.as_ref(),
                    options.abandon_unrecoverable_inflight,
                )
                .await?,
            ),
            None => None,
        };
        Ok(MigrationPlan {
            latest_version: latest,
            relocations,
            digests,
            inflight,
        })
    }

    /// Walks `0..=head` over both sorted inventories, compares versions present
    /// under both roots, and returns the versions only the default root holds.
    async fn compare_roots(
        &self,
        head: i64,
        latest: i64,
        registered: &[i64],
        defaults: &[i64],
        legacy: Option<&DeltaPaths>,
    ) -> Result<Vec<i64>> {
        let mut registered = registered.iter().copied().peekable();
        let mut defaults = defaults.iter().copied().peekable();
        let mut duplicates = Vec::new();
        let mut relocations = Vec::new();
        for version in 0..=head {
            let at_registered = registered.next_if_eq(&version).is_some();
            let at_default = defaults.next_if_eq(&version).is_some();
            match (at_registered, at_default) {
                (true, true) => duplicates.push(version),
                (false, true) => relocations.push(version),
                (false, false) if version <= latest => {
                    return Err(DeltaError::conflict(HISTORY_INCOMPLETE));
                }
                _ => {}
            }
        }
        // A call after a cut-off relocation finds every version it copied under
        // both roots. Comparing several versions at a time keeps that re-check
        // well below the cost of the copies, so each re-run makes progress.
        if let Some(legacy) = legacy {
            stream::iter(duplicates.into_iter().map(Ok))
                .try_for_each_concurrent(LOG_READ_CONCURRENCY, |version| {
                    self.require_identical_copies(legacy, version)
                })
                .await?;
        }
        Ok(relocations)
    }

    /// Requires the copies of `version` under both roots to match byte for byte.
    async fn require_identical_copies(&self, legacy: &DeltaPaths, version: i64) -> Result<()> {
        let (registered, default) = try_join(
            self.read_log(&self.paths, version),
            self.read_log(legacy, version),
        )
        .await?;
        if registered != default {
            return Err(DeltaError::conflict(LOG_CONFLICT));
        }
        Ok(())
    }

    /// Checks every recorded digest of a committed version against its log.
    async fn verify_digests(
        &self,
        state: &StoredCoordinatorState,
        relocations: &[i64],
        legacy: Option<&DeltaPaths>,
    ) -> Result<DigestResolution> {
        let committed = committed_count(state.core.latest_version);
        for (version, expected) in (0_i64..).zip(state.canonical_log_sha256.iter().take(committed))
        {
            let source = match legacy {
                Some(legacy) if relocations.binary_search(&version).is_ok() => legacy,
                _ => &self.paths,
            };
            if sha256_hex(&self.read_log(source, version).await?) != *expected {
                return Err(DeltaError::conflict(DIGEST_MISMATCH));
            }
        }
        Ok(if state.canonical_log_sha256.is_empty() {
            DigestResolution::Absent
        } else if self.is_canonical_root() {
            DigestResolution::Verified
        } else {
            DigestResolution::Cleared
        })
    }

    /// Decides how an expired reservation resolves. Finalizing needs the intact
    /// staged payload, matching any log or digest already recorded for its
    /// version. Anything else is unrecoverable, unless abandonment is allowed
    /// and neither a log nor a receipt shows the commit may have been
    /// acknowledged.
    async fn plan_reservation(
        &self,
        state: &StoredCoordinatorState,
        inflight: &InflightCommit,
        legacy: Option<&DeltaPaths>,
        abandon: bool,
    ) -> Result<InflightMigration> {
        let payload = self.reserved_payload(inflight).await?;
        let mut logged = false;
        for paths in std::iter::once(&self.paths).chain(legacy) {
            if let Some(existing) = self.try_read_log(paths, inflight.version).await? {
                logged = true;
                if payload.as_ref().is_some_and(|payload| *payload != existing) {
                    return Err(DeltaError::conflict(LOG_CONFLICT));
                }
            }
        }
        let resolution = match payload {
            Some(payload) => {
                if recorded_digest(state, inflight.version)
                    .is_some_and(|digest| *digest != sha256_hex(&payload))
                {
                    return Err(DeltaError::conflict(DIGEST_MISMATCH));
                }
                InflightResolution::Finalize
            }
            None if abandon
                && !logged
                && self
                    .read_idempotency_record(&inflight.commit_id)
                    .await?
                    .is_none() =>
            {
                InflightResolution::Abandon
            }
            None => return Err(DeltaError::conflict(INFLIGHT_UNRECOVERABLE)),
        };
        Ok(InflightMigration {
            commit_id: inflight.commit_id.clone(),
            version: inflight.version,
            resolution,
        })
    }

    async fn apply_plan(
        &self,
        mut state: StoredCoordinatorState,
        version: &str,
        plan: MigrationPlan,
        now: DateTime<Utc>,
        writes: &mut Writes<'_>,
    ) -> Result<RootMigrationReport> {
        if !plan.relocations.is_empty() {
            let legacy = DeltaPaths::legacy(self.paths.table_id());
            // Reads run ahead several versions at a time, while creates stay one
            // at a time in version order, so a call cut off part-way has copied
            // every relocated version below the one it stopped at.
            for window in plan.relocations.chunks(LOG_READ_CONCURRENCY) {
                let logs = try_join_all(
                    window
                        .iter()
                        .map(|version| self.read_log(&legacy, *version)),
                )
                .await?;
                for (relocated, bytes) in window.iter().copied().zip(logs) {
                    self.relocate_log(&state, relocated, bytes, writes).await?;
                }
            }
        }
        state.table_root = Some(self.paths.table_root().to_string());
        if plan.digests == DigestResolution::Cleared {
            state.canonical_log_sha256.clear();
        }
        let resolution = plan.resolution();
        if resolution == Some(InflightResolution::Abandon) {
            state.core.inflight = None;
            state.inflight_request_fingerprint = None;
            state
                .canonical_log_sha256
                .truncate(committed_count(plan.latest_version));
        }
        writes.begin();
        if let WriteResult::PreconditionFailed { .. } =
            self.store_state(&state, Some(version)).await?
        {
            return Err(DeltaError::conflict(STATE_CHANGED));
        }
        if resolution == Some(InflightResolution::Finalize) {
            self.recover_inflight(now).await?;
        }
        let (bound, _) = self.load_state().await?;
        Ok(plan.report(
            self.paths.table_root(),
            RootMigrationOutcome::Bound,
            bound.core.latest_version,
        ))
    }

    /// Creates one version read from the default root at the registered root
    /// with create-if-absent, and accepts an existing copy only when its bytes
    /// are identical.
    async fn relocate_log(
        &self,
        state: &StoredCoordinatorState,
        version: i64,
        bytes: Bytes,
        writes: &mut Writes<'_>,
    ) -> Result<()> {
        if recorded_digest(state, version).is_some_and(|digest| *digest != sha256_hex(&bytes)) {
            return Err(DeltaError::conflict(DIGEST_MISMATCH));
        }
        let path = self.paths.delta_log_json(version)?;
        writes.begin();
        match self
            .log_storage
            .put_raw(&path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => Ok(()),
            WriteResult::PreconditionFailed { .. } => {
                if self.read_log(&self.paths, version).await? == bytes {
                    Ok(())
                } else {
                    Err(DeltaError::conflict(LOG_CONFLICT))
                }
            }
        }
    }

    /// Reports a coordinator that is already bound to this root and, with
    /// `apply`, finalizes its expired reservation through normal recovery.
    async fn converge_bound_state(
        &self,
        state: &StoredCoordinatorState,
        options: RootMigrationOptions,
        now: DateTime<Utc>,
        writes: &mut Writes<'_>,
    ) -> Result<RootMigrationReport> {
        let latest = state.core.latest_version;
        let mut report = RootMigrationReport {
            table_root: self.paths.table_root().to_string(),
            outcome: RootMigrationOutcome::AlreadyBound,
            latest_version: latest,
            finalized_version: latest,
            verified_versions: 0,
            relocated_versions: 0,
            inflight: None,
            digests: DigestResolution::NotChecked,
        };
        let Some(inflight) = state.core.inflight.as_ref() else {
            return Ok(report);
        };
        if now.timestamp_millis() < inflight.expires_at_ms {
            report.inflight = Some(InflightMigration {
                commit_id: inflight.commit_id.clone(),
                version: inflight.version,
                resolution: InflightResolution::Live,
            });
            return Ok(report);
        }
        self.require_next_reservation(latest, inflight)?;
        // Recovery reads only the bound root, and a bound reservation is never
        // abandoned.
        report.inflight = Some(self.plan_reservation(state, inflight, None, false).await?);
        report.finalized_version = inflight.version;
        if !options.apply {
            return Ok(report);
        }
        // Recovery may write the log, the receipt and the state.
        writes.begin();
        self.recover_inflight(now).await?;
        let (recovered, _) = self.load_state().await?;
        report.outcome = RootMigrationOutcome::Recovered;
        report.finalized_version = recovered.core.latest_version;
        Ok(report)
    }

    fn require_next_reservation(&self, latest: i64, inflight: &InflightCommit) -> Result<()> {
        if latest.checked_add(1) != Some(inflight.version)
            || self.validate_staged_path(&inflight.staged_path).is_err()
        {
            return Err(DeltaError::conflict(STATE_INVALID));
        }
        Ok(())
    }

    /// Requires that neither root holds any object under `_delta_log/`.
    async fn require_empty_history(&self) -> Result<()> {
        let legacy = (!self.is_canonical_root()).then(|| DeltaPaths::legacy(self.paths.table_id()));
        for paths in std::iter::once(&self.paths).chain(legacy.as_ref()) {
            let page = self
                .log_storage
                .list_page_meta(&paths.delta_log_prefix(), None, 1)
                .await?;
            if !page.objects.is_empty() || page.next_start_after.is_some() {
                return Err(DeltaError::conflict(LOG_ONLY_HISTORY));
            }
        }
        Ok(())
    }

    /// Lists the log versions under `paths` in ascending order, page by page.
    async fn log_versions(&self, paths: &DeltaPaths) -> Result<Vec<i64>> {
        let prefix = paths.delta_log_prefix();
        let max_versions = usize::try_from(MAX_ROOT_MIGRATION_VERSIONS).unwrap_or(usize::MAX);
        let mut versions = Vec::new();
        let mut listed = 0_usize;
        let mut cursor: Option<String> = None;
        loop {
            let page = self
                .log_storage
                .list_page_meta(&prefix, cursor.as_deref(), LOG_PAGE)
                .await?;
            listed = listed.saturating_add(page.objects.len());
            versions.extend(page.objects.iter().filter_map(|object| {
                object
                    .path
                    .as_str()
                    .strip_prefix(prefix.as_str())
                    .and_then(log_version)
            }));
            if listed > MAX_LISTED_LOG_OBJECTS || versions.len() > max_versions {
                return Err(DeltaError::conflict(HISTORY_TOO_LONG));
            }
            match page.next_start_after {
                Some(next) if !page.objects.is_empty() => cursor = Some(next),
                _ => break,
            }
        }
        versions.sort_unstable();
        versions.dedup();
        Ok(versions)
    }

    async fn read_log(&self, paths: &DeltaPaths, version: i64) -> Result<Bytes> {
        Ok(self
            .log_storage
            .get_raw(&paths.delta_log_json(version)?)
            .await?)
    }

    async fn try_read_log(&self, paths: &DeltaPaths, version: i64) -> Result<Option<Bytes>> {
        let path = paths.delta_log_json(version)?;
        if self.log_storage.head_raw(&path).await?.is_none() {
            return Ok(None);
        }
        Ok(Some(self.log_storage.get_raw(&path).await?))
    }

    /// Reads a reservation's staged payload. A staged object that is gone or was
    /// replaced no longer proves the reserved bytes.
    async fn reserved_payload(&self, inflight: &InflightCommit) -> Result<Option<Bytes>> {
        match self
            .read_staged_payload(&inflight.staged_path, &inflight.staged_version)
            .await
        {
            Ok(payload) => Ok(Some(payload)),
            Err(
                DeltaError::NotFound { .. }
                | DeltaError::Conflict { .. }
                | DeltaError::Storage(arco_core::Error::NotFound(_)),
            ) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// Recorded digests cover committed versions and, at most, one reservation.
fn require_digest_count(state: &StoredCoordinatorState) -> Result<()> {
    let recorded = i64::try_from(state.canonical_log_sha256.len()).unwrap_or(i64::MAX);
    let allowed = state
        .core
        .latest_version
        .saturating_add(1)
        .saturating_add(i64::from(state.core.inflight.is_some()))
        .min(MAX_PINNED_DELTA_VERSION.saturating_add(1));
    if recorded > allowed {
        return Err(DeltaError::conflict(STATE_INVALID));
    }
    Ok(())
}

fn recorded_digest(state: &StoredCoordinatorState, version: i64) -> Option<&String> {
    usize::try_from(version)
        .ok()
        .and_then(|index| state.canonical_log_sha256.get(index))
}

fn committed_count(latest: i64) -> usize {
    usize::try_from(latest.saturating_add(1)).unwrap_or_default()
}

/// Parses a Delta commit file name, `{version:020}.json`.
fn log_version(name: &str) -> Option<i64> {
    let digits = name.strip_suffix(".json")?;
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}
