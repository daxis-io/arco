//! Orchestration snapshot reconciliation and orphan cleanup.
//!
//! # Manifest chain walk
//!
//! Every check and repair walks the manifest chain from the snapshot that the
//! manifest pointer selects, through each `previous_manifest_path`. It
//! protects every manifest it reaches and the base and L0 directories those
//! manifests reference; anything else under those prefixes is an orphan.
//!
//! The walk handles the retired legacy root manifest,
//! `state/orchestration/manifest.json`, and revisits explicitly (#500):
//!
//! - **Without a pointer, the legacy root is the current manifest.** The
//!   compactor bootstraps from it, so the walk protects what it references,
//!   if it exists. The first snapshot the compactor then publishes has no
//!   predecessor, so the walk does not follow the legacy root's own link.
//! - **The legacy root ends the chain at its oldest snapshot.** Builds before
//!   v0.1.5 recorded the legacy root as the predecessor of a snapshot they
//!   published while no pointer existed, and overwrote that object with
//!   every head they published. Its own link is a copy of some head's link,
//!   so following it loops back into the chain. The walk protects what the
//!   object currently references, if it still exists, and stops there.
//!   Without a pointer no older snapshot existed either, unless the pointer
//!   had been lost. So a listed snapshot outside the chain whose path names
//!   a smaller manifest id than the path of the snapshot that links to the
//!   legacy root is history the walk cut off: that link was rewritten, or
//!   such a build published over a lost pointer. The check then fails with
//!   an [`OrchestrationManifestChainLegacyRootLink`], and a repair fails the
//!   same way when its report lists such a snapshot.
//! - **A revisited manifest fails the check and the repair.** Writers link
//!   each snapshot to the one the pointer selected when it was published,
//!   which has a smaller manifest id, so a link back to a manifest the walk
//!   already read means create-only history was rewritten. The error's
//!   source is an [`OrchestrationManifestChainCycle`].
//!
//! In both failures the snapshots that the rewritten link used to reach
//! would look like orphans, and cleanup could delete history that is still
//! live, so the reconciler fails closed instead of reporting a finding and
//! carrying on. A legacy root that does not parse fails closed too, because
//! the walk cannot tell what it references. Both errors name the current
//! manifest and every hop with the manifest id, revision and epoch it
//! records. Repair automation counts such a run as `check_failed` and
//! deletes nothing.

use std::collections::{BTreeSet, HashMap};
use std::fmt;

use chrono::{DateTime, Duration, Utc};
use metrics::counter;
use serde::{Deserialize, Serialize};

use arco_core::{FlowPaths, ScopedStorage};

use crate::error::{Error, Result};
use crate::metrics::{labels as metric_labels, names as metric_names};
use crate::paths::{
    orchestration_base_snapshot_dir, orchestration_l0_dir, orchestration_manifest_pointer_path,
};

use super::manifest::{OrchestrationManifest, OrchestrationManifestPointer, parse_manifest_id};

const ORCHESTRATION_BASE_PREFIX: &str = "state/orchestration/base";
const ORCHESTRATION_L0_PREFIX: &str = "state/orchestration/l0";
const ORCHESTRATION_MANIFEST_PREFIX: &str = "state/orchestration/manifests";
const DEFAULT_MINIMUM_REPORT_AGE_BEFORE_DELETE_SECS: i64 = 60 * 60;
/// Hops a chain error message names at each end of the chain; the rest are
/// counted.
const MESSAGE_EDGE_HOPS: usize = 8;
/// Older snapshots a legacy root link message names; the rest are counted.
const MESSAGE_OLDER_SNAPSHOTS: usize = 8;

/// One manifest the chain walk read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestChainHop {
    /// Path the manifest was read from.
    pub path: String,
    /// Manifest id the manifest records. An intact snapshot records the id
    /// that its path names.
    pub manifest_id: String,
    /// Revision the manifest records.
    pub revision_ulid: String,
    /// Epoch the manifest records.
    pub epoch: u64,
}

impl fmt::Display for OrchestrationManifestChainHop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (manifest_id {}, revision {}, epoch {})",
            self.path, self.manifest_id, self.revision_ulid, self.epoch
        )
    }
}

/// A predecessor link that revisits a manifest the chain walk already read.
///
/// [`OrchestrationReconciler`] checks and repairs fail with a storage error
/// whose source is this value; [`Self::from_error`] recovers it. The message
/// keeps the `cycle detected in orchestration manifest chain at <path>` prefix
/// that operators match on, then names the hops. Past 16 hops it names the
/// first and last eight and the revisited one, and counts the rest;
/// [`Self::hops`] always holds all of them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestChainCycle {
    /// Snapshot the manifest pointer selects, where the walk starts.
    pub current_manifest_path: String,
    /// Every manifest the walk read, in walk order from the current manifest.
    /// The last is the looping hop: its predecessor link is `revisited_path`.
    pub hops: Vec<OrchestrationManifestChainHop>,
    /// Path the looping link names, which an earlier hop already read.
    pub revisited_path: String,
}

impl OrchestrationManifestChainCycle {
    /// Returns the cycle an [`OrchestrationReconciler`] error carries, if any.
    #[must_use]
    pub fn from_error(error: &Error) -> Option<&Self> {
        storage_error_source(error)
    }

    /// Returns the index in [`Self::hops`] of the manifest the looping link
    /// revisits.
    #[must_use]
    pub fn revisited_hop_index(&self) -> Option<usize> {
        self.hops
            .iter()
            .position(|hop| hop.path == self.revisited_path)
    }
}

impl fmt::Display for OrchestrationManifestChainCycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let revisited = self.revisited_hop_index();
        write!(
            f,
            "cycle detected in orchestration manifest chain at {}: current manifest {}, {}:",
            self.revisited_path,
            self.current_manifest_path,
            counted(self.hops.len(), "hop", "hops"),
        )?;
        write_hops(f, &self.hops, revisited)?;
        match revisited {
            Some(index) => write!(f, " -> {}, which is hop {}", self.revisited_path, index + 1),
            None => write!(f, " -> {}", self.revisited_path),
        }
    }
}

impl std::error::Error for OrchestrationManifestChainCycle {}

/// A chain that ends at the retired legacy root manifest while storage lists
/// older manifest snapshots outside it.
///
/// Builds before v0.1.5 linked a snapshot to the legacy root only when they
/// published it while no pointer existed, so in an intact chain no snapshot
/// is older than the one that links to it. The module documentation
/// describes what an older one means. [`OrchestrationReconciler`] checks and repairs
/// fail with a storage error whose source is this value; [`Self::from_error`]
/// recovers it. The message starts with `orchestration manifest chain ends at
/// the legacy root manifest` and names the hops the way an
/// [`OrchestrationManifestChainCycle`] message does, then the eight newest
/// older snapshots, and counts the rest; [`Self::hops`] and
/// [`Self::older_snapshot_paths`] always hold all of them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestChainLegacyRootLink {
    /// Snapshot the manifest pointer selects, where the walk starts.
    pub current_manifest_path: String,
    /// Every manifest the walk read, in walk order from the current manifest.
    /// The last one links to the legacy root.
    pub hops: Vec<OrchestrationManifestChainHop>,
    /// Snapshots outside the chain whose path names a smaller manifest id
    /// than the path of the last hop, newest first.
    pub older_snapshot_paths: Vec<String>,
}

impl OrchestrationManifestChainLegacyRootLink {
    /// Returns the legacy root link an [`OrchestrationReconciler`] error
    /// carries, if any.
    #[must_use]
    pub fn from_error(error: &Error) -> Option<&Self> {
        storage_error_source(error)
    }
}

impl fmt::Display for OrchestrationManifestChainLegacyRootLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let legacy_root = FlowPaths::orchestration_manifest_path();
        write!(
            f,
            "orchestration manifest chain ends at the legacy root manifest {legacy_root} while \
             older manifest snapshots exist: current manifest {}, {}:",
            self.current_manifest_path,
            counted(self.hops.len(), "hop", "hops"),
        )?;
        write_hops(f, &self.hops, None)?;
        let older = self.older_snapshot_paths.len();
        write!(
            f,
            " -> {legacy_root}; {} outside the chain, newest first:",
            counted(older, "older snapshot", "older snapshots"),
        )?;
        let mut separator = " ";
        for path in self
            .older_snapshot_paths
            .iter()
            .take(MESSAGE_OLDER_SNAPSHOTS)
        {
            write!(f, "{separator}{path}")?;
            separator = ", ";
        }
        if older > MESSAGE_OLDER_SNAPSHOTS {
            write!(f, " and {} more", older - MESSAGE_OLDER_SNAPSHOTS)?;
        }
        Ok(())
    }
}

impl std::error::Error for OrchestrationManifestChainLegacyRootLink {}

/// Returns the `T` that a storage error carries as its source, if any.
fn storage_error_source<T: std::error::Error + 'static>(error: &Error) -> Option<&T> {
    match error {
        Error::Storage {
            source: Some(source),
            ..
        } => source.downcast_ref(),
        _ => None,
    }
}

/// Formats a count with the singular or plural noun.
fn counted(count: usize, singular: &str, plural: &str) -> String {
    format!("{count} {}", if count == 1 { singular } else { plural })
}

/// Writes `hops` in walk order, each as ` hop <n> <hop>` joined by ` -> `.
/// Past `2 * MESSAGE_EDGE_HOPS` hops it names the first and last
/// `MESSAGE_EDGE_HOPS` and the hop at `keep`, and counts the rest.
fn write_hops(
    f: &mut fmt::Formatter<'_>,
    hops: &[OrchestrationManifestChainHop],
    keep: Option<usize>,
) -> fmt::Result {
    let count = hops.len();
    let mut separator = " ";
    let mut omitted = 0_usize;
    for (index, hop) in hops.iter().enumerate() {
        if index >= MESSAGE_EDGE_HOPS && count - index > MESSAGE_EDGE_HOPS && Some(index) != keep {
            omitted += 1;
            continue;
        }
        if omitted > 0 {
            write!(f, " -> [{omitted} hops omitted]")?;
            omitted = 0;
        }
        write!(f, "{separator}hop {} {hop}", index + 1)?;
        separator = " -> ";
    }
    Ok(())
}

/// Returns the manifest id that a canonical snapshot path names.
fn snapshot_path_manifest_id(path: &str) -> Option<u64> {
    let manifest_id = path
        .strip_prefix(ORCHESTRATION_MANIFEST_PREFIX)?
        .strip_prefix('/')?
        .strip_suffix(".json")?;
    parse_manifest_id(manifest_id).ok()
}

/// Historical current-head legacy-manifest issue variants retained for report compatibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CurrentHeadLegacyManifestIssue {
    /// The legacy manifest path is absent.
    Missing,
    /// The legacy manifest path exists but does not match the current pointer target.
    Stale,
}

/// Reconciliation report for immutable orchestration artifacts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrchestrationReconciliationReport {
    /// When the report was generated. Repair uses this as the start of the delete quarantine.
    pub checked_at: DateTime<Utc>,
    /// Current immutable manifest snapshot protected by the pointer, when present.
    pub current_manifest_path: Option<String>,
    /// Legacy manifest mirror repair target for the current pointer-target head.
    pub missing_current_head_legacy_manifest_path: Option<String>,
    /// Why the current-head legacy manifest requires repair.
    pub current_head_legacy_manifest_issue: Option<CurrentHeadLegacyManifestIssue>,
    /// Immutable manifest snapshots not targeted by the current pointer.
    pub orphan_manifest_snapshots: Vec<String>,
    /// Base snapshot directories not referenced by the current manifest.
    pub orphan_base_dirs: Vec<String>,
    /// L0 delta directories not referenced by the current manifest.
    pub orphan_l0_dirs: Vec<String>,
}

impl OrchestrationReconciliationReport {
    /// Returns true when any orphaned storage was found.
    #[must_use]
    pub fn has_issues(&self) -> bool {
        self.current_head_legacy_manifest_issue.is_some()
            || !(self.orphan_manifest_snapshots.is_empty()
                && self.orphan_base_dirs.is_empty()
                && self.orphan_l0_dirs.is_empty())
    }
}

/// Result of deleting orphaned orchestration artifacts.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrchestrationRepairResult {
    /// Number of repaired post-commit side-effect paths.
    pub repaired_paths: u64,
    /// Number of repair attempts that failed.
    pub failed_repairs: u64,
    /// Number of deleted objects.
    pub deleted_objects: u64,
    /// Number of skipped protected paths from a stale report.
    pub skipped_paths: u64,
    /// Number of orphan paths deferred until the report ages past the delete quarantine.
    pub deferred_paths: u64,
    /// Total deleted bytes.
    pub deleted_bytes: u64,
}

/// Scope of orchestration repair actions to apply from a reconciliation report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrchestrationRepairScope {
    /// Only repair current-head side effects for the visible pointer target.
    CurrentHeadOnly,
    /// Apply all repairable items, including generic cleanup work such as orphan deletion.
    Full,
}

impl OrchestrationRepairScope {
    const fn allows_generic_cleanup(self) -> bool {
        matches!(self, Self::Full)
    }
}

/// Policy controlling destructive orchestration reconciliation behavior.
#[derive(Debug, Clone)]
pub struct OrchestrationReconciliationPolicy {
    /// Minimum age of a reconciliation report before `repair()` deletes discovered orphan paths.
    pub minimum_report_age_before_delete: Duration,
}

impl Default for OrchestrationReconciliationPolicy {
    fn default() -> Self {
        Self {
            minimum_report_age_before_delete: Duration::seconds(
                DEFAULT_MINIMUM_REPORT_AGE_BEFORE_DELETE_SECS,
            ),
        }
    }
}

/// What the chain walk reached.
#[derive(Debug, Clone, Default)]
struct ProtectedReferences {
    current_manifest_path: Option<String>,
    /// Every path the walk read a manifest from, mapped to its index in
    /// `hops`. Each path is stored once, here, so the walk order is the
    /// index order.
    manifest_paths: HashMap<String, usize>,
    /// What each manifest the walk read records, in walk order.
    hops: Vec<HopRecord>,
    /// Set when the walk ended at the retired legacy root manifest.
    legacy_root_link: Option<LegacyRootLink>,
    base_dirs: BTreeSet<String>,
    l0_dirs: BTreeSet<String>,
}

/// What a manifest the walk read records, apart from its path.
#[derive(Debug, Clone)]
struct HopRecord {
    manifest_id: String,
    revision_ulid: String,
    epoch: u64,
}

/// The snapshot whose link ended the walk at the legacy root.
#[derive(Debug, Clone, Copy)]
struct LegacyRootLink {
    /// Manifest id its path names, or `None` for a path that is not a
    /// canonical snapshot path.
    snapshot_id: Option<u64>,
}

impl ProtectedReferences {
    fn protects_manifest(&self, path: &str) -> bool {
        self.manifest_paths.contains_key(path)
    }

    /// Records the manifest the walk read at `path` and protects what it
    /// references.
    fn record_hop(&mut self, path: String, manifest: &OrchestrationManifest) {
        self.manifest_paths.insert(path, self.hops.len());
        self.hops.push(HopRecord {
            manifest_id: manifest.manifest_id.clone(),
            revision_ulid: manifest.revision_ulid.clone(),
            epoch: manifest.epoch,
        });
        self.protect_artifacts(manifest);
    }

    fn protect_artifacts(&mut self, manifest: &OrchestrationManifest) {
        if let Some(snapshot_id) = &manifest.base_snapshot.snapshot_id {
            self.base_dirs
                .insert(orchestration_base_snapshot_dir(snapshot_id));
        }

        for delta in &manifest.l0_deltas {
            self.l0_dirs.insert(orchestration_l0_dir(&delta.delta_id));
        }
    }

    /// Returns every manifest the walk read, in walk order.
    fn chain_hops(&self) -> Vec<OrchestrationManifestChainHop> {
        let mut paths = vec![""; self.hops.len()];
        for (path, &index) in &self.manifest_paths {
            if let Some(slot) = paths.get_mut(index) {
                *slot = path.as_str();
            }
        }
        paths
            .into_iter()
            .zip(&self.hops)
            .map(|(path, hop)| OrchestrationManifestChainHop {
                path: path.to_string(),
                manifest_id: hop.manifest_id.clone(),
                revision_ulid: hop.revision_ulid.clone(),
                epoch: hop.epoch,
            })
            .collect()
    }

    /// Fails when the walk ended at the legacy root and `snapshot_paths`
    /// names a snapshot outside the chain that is older than the one linking
    /// to it; the module documentation describes why.
    fn ensure_legacy_root_ends_the_chain(&self, snapshot_paths: &[String]) -> Result<()> {
        let Some(link) = self.legacy_root_link else {
            return Ok(());
        };
        let mut older: Vec<(u64, &String)> = snapshot_paths
            .iter()
            .filter(|path| !self.protects_manifest(path))
            .filter_map(|path| Some((snapshot_path_manifest_id(path)?, path)))
            .filter(|(id, _)| link.snapshot_id.is_none_or(|linked| *id < linked))
            .collect();
        if older.is_empty() {
            return Ok(());
        }
        older.sort_unstable_by_key(|&entry| std::cmp::Reverse(entry));
        older.dedup();
        let error = OrchestrationManifestChainLegacyRootLink {
            current_manifest_path: self.current_manifest_path.clone().unwrap_or_default(),
            hops: self.chain_hops(),
            older_snapshot_paths: older.into_iter().map(|(_, path)| path.clone()).collect(),
        };
        Err(Error::storage_with_source(error.to_string(), error))
    }
}

/// Reconciles immutable orchestration state against current manifest references.
#[derive(Clone)]
pub struct OrchestrationReconciler {
    storage: ScopedStorage,
    policy: OrchestrationReconciliationPolicy,
}

impl OrchestrationReconciler {
    /// Creates a new orchestration reconciler.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self::with_policy(storage, OrchestrationReconciliationPolicy::default())
    }

    /// Creates a new orchestration reconciler with an explicit repair policy.
    #[must_use]
    pub fn with_policy(
        storage: ScopedStorage,
        mut policy: OrchestrationReconciliationPolicy,
    ) -> Self {
        if policy.minimum_report_age_before_delete < Duration::zero() {
            policy.minimum_report_age_before_delete = Duration::zero();
        }

        Self { storage, policy }
    }

    /// Detects orphan immutable manifest snapshots and data directories.
    ///
    /// # Errors
    ///
    /// Returns an error if manifests or storage metadata cannot be read, if
    /// the legacy root manifest does not parse, if the manifest chain
    /// revisits a manifest, or if it ends at the legacy root while storage
    /// lists an older snapshot outside it. Those last two errors carry an
    /// [`OrchestrationManifestChainCycle`] or an
    /// [`OrchestrationManifestChainLegacyRootLink`]; see the module
    /// documentation.
    pub async fn check(&self) -> Result<OrchestrationReconciliationReport> {
        let protected = self.current_references().await?;
        let manifest_paths = self.list_paths(ORCHESTRATION_MANIFEST_PREFIX).await?;
        protected.ensure_legacy_root_ends_the_chain(&manifest_paths)?;
        let base_dirs = self.list_top_level_dirs(ORCHESTRATION_BASE_PREFIX).await?;
        let l0_dirs = self.list_top_level_dirs(ORCHESTRATION_L0_PREFIX).await?;

        let mut orphan_manifest_snapshots: Vec<String> = manifest_paths
            .into_iter()
            .filter(|path| !protected.protects_manifest(path))
            .collect();
        let mut orphan_base_dirs: Vec<String> = base_dirs
            .into_iter()
            .filter(|path| !protected.base_dirs.contains(path))
            .collect();
        let mut orphan_l0_dirs: Vec<String> = l0_dirs
            .into_iter()
            .filter(|path| !protected.l0_dirs.contains(path))
            .collect();

        orphan_manifest_snapshots.sort();
        orphan_base_dirs.sort();
        orphan_l0_dirs.sort();

        counter!(
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            metric_labels::REASON => "manifest_snapshot".to_string(),
        )
        .increment(u64::try_from(orphan_manifest_snapshots.len()).unwrap_or(u64::MAX));
        counter!(
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            metric_labels::REASON => "base_dir".to_string(),
        )
        .increment(u64::try_from(orphan_base_dirs.len()).unwrap_or(u64::MAX));
        counter!(
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            metric_labels::REASON => "l0_dir".to_string(),
        )
        .increment(u64::try_from(orphan_l0_dirs.len()).unwrap_or(u64::MAX));

        Ok(OrchestrationReconciliationReport {
            checked_at: Utc::now(),
            current_manifest_path: protected.current_manifest_path,
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots,
            orphan_base_dirs,
            orphan_l0_dirs,
        })
    }

    /// Deletes orphan immutable manifest snapshots and data directories.
    ///
    /// # Errors
    ///
    /// Returns an error if storage reads or deletes fail, or if the manifest
    /// chain fails the walk (see [`Self::repair_with_scope`]).
    pub async fn repair(
        &self,
        report: &OrchestrationReconciliationReport,
    ) -> Result<OrchestrationRepairResult> {
        self.repair_with_scope(report, OrchestrationRepairScope::Full)
            .await
    }

    /// Repairs orchestration issues found in a reconciliation report using an explicit scope.
    ///
    /// Re-walks the manifest chain first, so it deletes nothing when the
    /// chain revisits a manifest, or ends at the legacy root while the report
    /// lists an older snapshot outside it.
    ///
    /// # Errors
    ///
    /// Returns an error if storage reads or deletes fail, if the legacy root
    /// manifest does not parse, if the manifest chain revisits a manifest, or
    /// if it ends at the legacy root while the report lists an older snapshot
    /// outside it (see [`Self::check`]).
    #[allow(clippy::too_many_lines)]
    pub async fn repair_with_scope(
        &self,
        report: &OrchestrationReconciliationReport,
        scope: OrchestrationRepairScope,
    ) -> Result<OrchestrationRepairResult> {
        let protected = self.current_references().await?;
        protected.ensure_legacy_root_ends_the_chain(&report.orphan_manifest_snapshots)?;
        let report_ready_for_delete = self.report_ready_for_delete(report);
        let mut result = OrchestrationRepairResult::default();

        for manifest_path in &report.orphan_manifest_snapshots {
            if !scope.allows_generic_cleanup() {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_REPAIRS_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                    metric_labels::STATUS => "skipped".to_string(),
                )
                .increment(1);
                continue;
            }
            if protected.protects_manifest(manifest_path) {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(1);
                continue;
            }
            if !report_ready_for_delete {
                result.deferred_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(1);
                continue;
            }

            if let Some(meta) = self.storage.head_raw(manifest_path).await? {
                self.storage.delete(manifest_path).await?;
                result.deleted_objects += 1;
                result.deleted_bytes += meta.size;
                counter!(
                    metric_names::ORCH_RECONCILER_DELETES_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(1);
                counter!(
                    metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
                    metric_labels::REASON => "manifest_snapshot".to_string(),
                )
                .increment(meta.size);
            }
        }

        for prefix in &report.orphan_base_dirs {
            if !scope.allows_generic_cleanup() {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_REPAIRS_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                    metric_labels::STATUS => "skipped".to_string(),
                )
                .increment(1);
                continue;
            }
            if protected.base_dirs.contains(prefix) {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(1);
                continue;
            }
            if !report_ready_for_delete {
                result.deferred_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(1);
                continue;
            }

            let (deleted_objects, deleted_bytes) = self.delete_prefix(prefix).await?;
            result.deleted_objects += deleted_objects;
            result.deleted_bytes += deleted_bytes;
            if deleted_objects > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETES_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(deleted_objects);
            }
            if deleted_bytes > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
                    metric_labels::REASON => "base_dir".to_string(),
                )
                .increment(deleted_bytes);
            }
        }

        for prefix in &report.orphan_l0_dirs {
            if !scope.allows_generic_cleanup() {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_REPAIRS_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                    metric_labels::STATUS => "skipped".to_string(),
                )
                .increment(1);
                continue;
            }
            if protected.l0_dirs.contains(prefix) {
                result.skipped_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(1);
                continue;
            }
            if !report_ready_for_delete {
                result.deferred_paths += 1;
                counter!(
                    metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(1);
                continue;
            }

            let (deleted_objects, deleted_bytes) = self.delete_prefix(prefix).await?;
            result.deleted_objects += deleted_objects;
            result.deleted_bytes += deleted_bytes;
            if deleted_objects > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETES_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(deleted_objects);
            }
            if deleted_bytes > 0 {
                counter!(
                    metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
                    metric_labels::REASON => "l0_dir".to_string(),
                )
                .increment(deleted_bytes);
            }
        }

        Ok(result)
    }

    fn report_ready_for_delete(&self, report: &OrchestrationReconciliationReport) -> bool {
        Utc::now().signed_duration_since(report.checked_at)
            >= self.policy.minimum_report_age_before_delete
    }

    /// Walks the manifest chain; the module documentation describes the
    /// legacy root and cycle handling.
    async fn current_references(&self) -> Result<ProtectedReferences> {
        let mut protected = ProtectedReferences::default();
        let Some((current_manifest_path, mut manifest)) = self.read_current_manifest().await?
        else {
            // The compactor bootstraps from the legacy root without a pointer.
            self.protect_legacy_root_manifest(&mut protected).await?;
            return Ok(protected);
        };
        protected.current_manifest_path = Some(current_manifest_path.clone());

        let mut path = current_manifest_path;
        loop {
            let previous_path = manifest.previous_manifest_path.take();
            let links_to_legacy_root =
                previous_path.as_deref() == Some(FlowPaths::orchestration_manifest_path());
            if links_to_legacy_root {
                protected.legacy_root_link = Some(LegacyRootLink {
                    snapshot_id: snapshot_path_manifest_id(&path),
                });
            }
            protected.record_hop(path, &manifest);
            let Some(previous_path) = previous_path else {
                break;
            };
            if links_to_legacy_root {
                self.protect_legacy_root_manifest(&mut protected).await?;
                break;
            }
            if protected.protects_manifest(&previous_path) {
                let hops = protected.chain_hops();
                let cycle = OrchestrationManifestChainCycle {
                    current_manifest_path: protected.current_manifest_path.unwrap_or_default(),
                    hops,
                    revisited_path: previous_path,
                };
                return Err(Error::storage_with_source(cycle.to_string(), cycle));
            }

            manifest = self.read_manifest_at(&previous_path).await?;
            path = previous_path;
        }

        Ok(protected)
    }

    /// Protects what the retired legacy root manifest currently references.
    /// An absent object references nothing.
    async fn protect_legacy_root_manifest(
        &self,
        protected: &mut ProtectedReferences,
    ) -> Result<()> {
        let path = FlowPaths::orchestration_manifest_path();
        match self.storage.get_raw(path).await {
            Ok(bytes) => {
                let manifest = Self::parse_manifest(path, &bytes)?;
                protected.protect_artifacts(&manifest);
                Ok(())
            }
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn read_manifest_at(&self, path: &str) -> Result<OrchestrationManifest> {
        let manifest_bytes = self.storage.get_raw(path).await?;
        Self::parse_manifest(path, &manifest_bytes)
    }

    fn parse_manifest(path: &str, bytes: &[u8]) -> Result<OrchestrationManifest> {
        serde_json::from_slice(bytes).map_err(|e| Error::Serialization {
            message: format!("failed to parse manifest at {path}: {e}"),
        })
    }

    /// Reads the snapshot the manifest pointer selects, as the snapshot
    /// records itself, or returns `None` without a pointer.
    async fn read_current_manifest(&self) -> Result<Option<(String, OrchestrationManifest)>> {
        let pointer_bytes = match self
            .storage
            .get_raw(orchestration_manifest_pointer_path())
            .await
        {
            Ok(pointer_bytes) => pointer_bytes,
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let pointer: OrchestrationManifestPointer = serde_json::from_slice(&pointer_bytes)
            .map_err(|e| Error::Serialization {
                message: format!("failed to parse manifest pointer: {e}"),
            })?;
        let manifest_bytes = self.storage.get_raw(&pointer.manifest_path).await?;
        let manifest: OrchestrationManifest =
            serde_json::from_slice(&manifest_bytes).map_err(|e| Error::Serialization {
                message: format!("failed to parse manifest: {e}"),
            })?;
        Ok(Some((pointer.manifest_path, manifest)))
    }

    async fn list_paths(&self, prefix: &str) -> Result<Vec<String>> {
        let scoped_prefix = format!("{prefix}/");
        let metas = self.storage.list_meta(&scoped_prefix).await?;
        Ok(metas
            .into_iter()
            .map(|meta| meta.path.to_string())
            .filter(|path| path.starts_with(&scoped_prefix))
            .collect())
    }

    async fn list_top_level_dirs(&self, prefix: &str) -> Result<Vec<String>> {
        let metas = self.storage.list_meta(prefix).await?;
        let mut dirs = BTreeSet::new();
        let scoped_prefix = format!("{prefix}/");

        for meta in metas {
            let path = meta.path.to_string();
            if let Some(rest) = path.strip_prefix(&scoped_prefix) {
                if let Some((dir, _)) = rest.split_once('/') {
                    dirs.insert(format!("{prefix}/{dir}"));
                }
            }
        }

        Ok(dirs.into_iter().collect())
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<(u64, u64)> {
        let scoped_prefix = format!("{prefix}/");
        let entries = self.storage.list_meta(&scoped_prefix).await?;
        let mut deleted_objects = 0;
        let mut deleted_bytes = 0;

        for entry in entries {
            let path = entry.path.to_string();
            if !path.starts_with(&scoped_prefix) {
                continue;
            }
            self.storage.delete(&path).await?;
            deleted_objects += 1;
            deleted_bytes += entry.size;
        }

        Ok((deleted_objects, deleted_bytes))
    }
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::default_trait_access)]
mod tests {
    use super::*;

    use std::sync::Arc;
    use std::sync::OnceLock;

    use arco_core::WritePrecondition;
    use arco_core::storage::MemoryBackend;
    use bytes::Bytes;
    use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};

    use crate::paths::orchestration_manifest_snapshot_path;

    use super::super::manifest::{BaseSnapshot, L0Delta, RowCounts, TableArtifact, TablePaths};

    const LEGACY_ROOT_MANIFEST_PATH: &str = "state/orchestration/manifest.json";

    fn artifact(path: &str) -> TableArtifact {
        TableArtifact::new(path, "sha256:abcd", 4)
    }

    async fn create_storage() -> Result<ScopedStorage> {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "prod").map_err(Error::from)
    }

    fn init_metrics() -> PrometheusHandle {
        static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

        PROMETHEUS_HANDLE
            .get_or_init(|| {
                PrometheusBuilder::new()
                    .install_recorder()
                    .expect("install prometheus recorder for reconciler tests")
            })
            .clone()
    }

    fn assert_metric_lines_contain(metrics: &str, name: &str, needle: &str) {
        let lines: Vec<&str> = metrics
            .lines()
            .filter(|line| line.starts_with(name))
            .collect();
        assert!(!lines.is_empty(), "missing metric {name} in {metrics}");
        assert!(
            lines.iter().any(|line| line.contains(needle)),
            "missing {needle} on metric {name} in {metrics}"
        );
    }

    /// Distinct per manifest so cycle reports can be checked hop by hop.
    fn revision_for(manifest_id: &str) -> String {
        format!("01HQXYZREV{manifest_id}")
    }

    async fn write_pointer(
        storage: &ScopedStorage,
        manifest_id: &str,
        manifest_path: &str,
    ) -> Result<()> {
        let pointer = OrchestrationManifestPointer {
            manifest_id: manifest_id.to_string(),
            manifest_path: manifest_path.to_string(),
            epoch: 1,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::None,
            )
            .await?;
        Ok(())
    }

    /// Seeds the chain a build before v0.1.5 leaves behind.
    ///
    /// Its first pointer-layout snapshot names the legacy root manifest as its
    /// predecessor, and every publish overwrote the legacy root with the head
    /// it had just published. `mirrored_head` is the 1-based snapshot the
    /// legacy root still copies; `None` means the object has been removed.
    async fn seed_pre_v0_1_5_chain(
        storage: &ScopedStorage,
        mirrored_head: Option<usize>,
    ) -> Result<Vec<(String, String, String)>> {
        let mut chain: Vec<(String, String, String)> = Vec::new();
        for index in 1..=3 {
            let previous = chain.last().map_or_else(
                || LEGACY_ROOT_MANIFEST_PATH.to_string(),
                |(path, _, _)| path.clone(),
            );
            chain.push(
                write_manifest_snapshot(
                    storage,
                    &format!("{index:020}"),
                    Some(previous),
                    &format!("base-legacy-{index}"),
                    &format!("delta-legacy-{index}"),
                    &format!("legacy-{index}"),
                )
                .await?,
            );
        }
        if let Some(head) = mirrored_head {
            let mirrored = storage.get_raw(&chain[head - 1].0).await?;
            storage
                .put_raw(LEGACY_ROOT_MANIFEST_PATH, mirrored, WritePrecondition::None)
                .await?;
        }
        write_pointer(storage, &format!("{:020}", chain.len()), &chain[2].0).await?;
        Ok(chain)
    }

    async fn write_manifest_snapshot(
        storage: &ScopedStorage,
        manifest_id: &str,
        previous_manifest_path: Option<String>,
        base_snapshot_id: &str,
        delta_id: &str,
        artifact_suffix: &str,
    ) -> Result<(String, String, String)> {
        let manifest_path = orchestration_manifest_snapshot_path(manifest_id);
        let base_dir = orchestration_base_snapshot_dir(base_snapshot_id);
        let l0_dir = orchestration_l0_dir(delta_id);
        let base_path = format!("{base_dir}/runs.{artifact_suffix}.parquet");
        let l0_path = format!("{l0_dir}/runs.{artifact_suffix}.parquet");
        let manifest = OrchestrationManifest {
            manifest_id: manifest_id.to_string(),
            epoch: 1,
            previous_manifest_path,
            schema_version: 1,
            revision_ulid: revision_for(manifest_id),
            published_at: Utc::now(),
            watermarks: Default::default(),
            base_snapshot: BaseSnapshot {
                snapshot_id: Some(base_snapshot_id.to_string()),
                published_at: Utc::now(),
                tables: TablePaths {
                    runs: Some(artifact(&base_path)),
                    ..Default::default()
                },
                delete_channel_version: 0,
            },
            l0_deltas: vec![L0Delta {
                delta_id: delta_id.to_string(),
                created_at: Utc::now(),
                event_range: super::super::manifest::EventRange {
                    from_event: "evt-01".to_string(),
                    to_event: "evt-01".to_string(),
                    event_count: 1,
                },
                tables: TablePaths {
                    runs: Some(artifact(&l0_path)),
                    ..Default::default()
                },
                row_counts: RowCounts {
                    runs: 1,
                    ..Default::default()
                },
                deletions: None,
                deletion_count: 0,
            }],
            l0_count: 1,
            l0_limits: Default::default(),
            publication_witness: None,
            worker_pull: None,
        };

        storage
            .put_raw(
                &manifest_path,
                Bytes::from(serde_json::to_vec(&manifest).expect("serialize manifest")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        storage
            .put_raw(
                &base_path,
                Bytes::from_static(b"base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(&l0_path, Bytes::from_static(b"l0"), WritePrecondition::None)
            .await?;

        Ok((manifest_path, base_dir, l0_dir))
    }

    async fn seed_current_manifest(storage: &ScopedStorage) -> Result<(String, String, String)> {
        let (manifest_path, base_dir, l0_dir) = write_manifest_snapshot(
            storage,
            "00000000000000000001",
            None,
            "base-current",
            "delta-current",
            "current",
        )
        .await?;

        let pointer = OrchestrationManifestPointer {
            manifest_id: "00000000000000000001".to_string(),
            manifest_path: manifest_path.clone(),
            epoch: 1,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        Ok((manifest_path, base_dir, l0_dir))
    }

    async fn seed_manifest_history(
        storage: &ScopedStorage,
    ) -> Result<((String, String, String), (String, String, String))> {
        let history = write_manifest_snapshot(
            storage,
            "00000000000000000001",
            None,
            "base-history",
            "delta-history",
            "history",
        )
        .await?;
        let current = write_manifest_snapshot(
            storage,
            "00000000000000000002",
            Some(history.0.clone()),
            "base-current",
            "delta-current",
            "current",
        )
        .await?;

        let pointer = OrchestrationManifestPointer {
            manifest_id: "00000000000000000002".to_string(),
            manifest_path: current.0.clone(),
            epoch: 1,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        Ok((current, history))
    }

    #[tokio::test]
    async fn check_reports_only_orphaned_orchestration_artifacts() -> Result<()> {
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let orphan_base_dir = orchestration_base_snapshot_dir("base-orphan");
        storage
            .put_raw(
                &format!("{orphan_base_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;

        let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
        storage
            .put_raw(
                &format!("{orphan_l0_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let report = OrchestrationReconciler::new(storage).check().await?;

        assert_eq!(
            report.current_manifest_path,
            Some(current_manifest_path.clone())
        );
        assert_eq!(report.missing_current_head_legacy_manifest_path, None);
        assert_eq!(report.current_head_legacy_manifest_issue, None);
        assert_eq!(report.orphan_manifest_snapshots, vec![orphan_manifest_path]);
        assert_eq!(report.orphan_base_dirs, vec![orphan_base_dir]);
        assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir]);
        assert!(!report.orphan_base_dirs.contains(&current_base_dir));
        assert!(!report.orphan_l0_dirs.contains(&current_l0_dir));

        Ok(())
    }

    #[tokio::test]
    async fn check_ignores_manifest_sibling_prefixes() -> Result<()> {
        let storage = create_storage().await?;
        let (_current_manifest_path, _current_base_dir, _current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let sibling_manifest_path = "state/orchestration/manifests_backup/sibling.json";
        storage
            .put_raw(
                sibling_manifest_path,
                Bytes::from_static(b"must stay outside manifest reconciliation"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert!(
            !report
                .orphan_manifest_snapshots
                .contains(&sibling_manifest_path.to_string()),
            "sibling prefix must not be reported as an orphan manifest snapshot: {report:?}"
        );

        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;
        assert_eq!(result.deleted_objects, 0);
        assert!(
            storage.head_raw(sibling_manifest_path).await?.is_some(),
            "repair must not delete sibling-prefix data"
        );

        Ok(())
    }

    #[tokio::test]
    async fn repair_defers_fresh_orphans_until_report_ages_out() -> Result<()> {
        let storage = create_storage().await?;
        let (_current_manifest_path, _current_base_dir, _current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan")
        );
        let orphan_l0_path = format!("{}/runs.old.parquet", orchestration_l0_dir("delta-orphan"));
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let report = reconciler.check().await?;
        let result = reconciler.repair(&report).await?;

        assert_eq!(result.deleted_objects, 0);
        assert_eq!(result.deferred_paths, 3);
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_some());
        assert!(storage.head_raw(&orphan_base_path).await?.is_some());
        assert!(storage.head_raw(&orphan_l0_path).await?.is_some());

        Ok(())
    }

    #[tokio::test]
    async fn repair_deletes_aged_orphans_without_touching_current_targets() -> Result<()> {
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan")
        );
        let orphan_l0_path = format!("{}/runs.old.parquet", orchestration_l0_dir("delta-orphan"));
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;

        assert!(result.deleted_objects >= 3);
        assert_eq!(result.deferred_paths, 0);
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_none());
        assert!(storage.head_raw(&orphan_base_path).await?.is_none());
        assert!(storage.head_raw(&orphan_l0_path).await?.is_none());
        assert!(storage.head_raw(&current_manifest_path).await?.is_some());
        assert!(
            storage
                .list_meta(&current_base_dir)
                .await?
                .iter()
                .any(|meta| meta.path.as_str().ends_with(".parquet"))
        );
        assert!(
            storage
                .list_meta(&current_l0_dir)
                .await?
                .iter()
                .any(|meta| meta.path.as_str().ends_with(".parquet"))
        );

        Ok(())
    }

    #[tokio::test]
    async fn repair_with_current_head_only_scope_skips_aged_generic_cleanup_items() -> Result<()> {
        let storage = create_storage().await?;
        let (_current_manifest_path, _current_base_dir, _current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000002");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);

        let result = reconciler
            .repair_with_scope(&report, OrchestrationRepairScope::CurrentHeadOnly)
            .await?;

        assert_eq!(result.deleted_objects, 0);
        assert_eq!(result.deferred_paths, 0);
        assert_eq!(result.skipped_paths, 1);
        assert!(
            storage.head_raw(&orphan_manifest_path).await?.is_some(),
            "current-head-only repair must not delete aged generic cleanup candidates"
        );

        Ok(())
    }

    #[tokio::test]
    async fn repair_skips_stale_report_for_current_pointer_targets() -> Result<()> {
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let report = OrchestrationReconciliationReport {
            checked_at: Utc::now(),
            current_manifest_path: Some(current_manifest_path.clone()),
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots: vec![current_manifest_path.clone()],
            orphan_base_dirs: vec![current_base_dir.clone()],
            orphan_l0_dirs: vec![current_l0_dir.clone()],
        };

        let result = OrchestrationReconciler::new(storage.clone())
            .repair(&report)
            .await?;

        assert_eq!(result.deleted_objects, 0);
        assert_eq!(result.skipped_paths, 3);
        assert_eq!(result.deferred_paths, 0);
        assert!(storage.head_raw(&current_manifest_path).await?.is_some());
        assert!(!storage.list_meta(&current_base_dir).await?.is_empty());
        assert!(!storage.list_meta(&current_l0_dir).await?.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn check_preserves_reachable_manifest_history_and_artifacts() -> Result<()> {
        let storage = create_storage().await?;
        let (
            (_current_manifest_path, current_base_dir, current_l0_dir),
            (history_manifest_path, history_base_dir, history_l0_dir),
        ) = seed_manifest_history(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000003");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let orphan_base_dir = orchestration_base_snapshot_dir("base-orphan");
        let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
        storage
            .put_raw(
                &format!("{orphan_base_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &format!("{orphan_l0_dir}/runs.old.parquet"),
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let report = OrchestrationReconciler::new(storage).check().await?;

        assert!(
            !report
                .orphan_manifest_snapshots
                .contains(&history_manifest_path),
            "reachable manifest history must stay protected"
        );
        assert!(
            !report.orphan_base_dirs.contains(&history_base_dir),
            "base dir referenced by reachable history must stay protected"
        );
        assert!(
            !report.orphan_l0_dirs.contains(&history_l0_dir),
            "l0 dir referenced by reachable history must stay protected"
        );
        assert!(
            !report.orphan_base_dirs.contains(&current_base_dir)
                && !report.orphan_l0_dirs.contains(&current_l0_dir),
            "reachable current artifacts must stay protected: {report:?}"
        );
        assert_eq!(report.orphan_manifest_snapshots, vec![orphan_manifest_path]);
        assert_eq!(report.orphan_base_dirs, vec![orphan_base_dir]);
        assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir]);

        Ok(())
    }

    #[tokio::test]
    async fn repair_keeps_reachable_manifest_history_and_artifacts() -> Result<()> {
        let storage = create_storage().await?;
        let (
            (_current_manifest_path, _current_base_dir, _current_l0_dir),
            (history_manifest_path, history_base_dir, history_l0_dir),
        ) = seed_manifest_history(&storage).await?;

        let history_base_path = format!("{history_base_dir}/runs.history.parquet");
        let history_l0_path = format!("{history_l0_dir}/runs.history.parquet");
        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000003");
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan")
        );
        let orphan_l0_path = format!("{}/runs.old.parquet", orchestration_l0_dir("delta-orphan"));

        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;

        assert_eq!(result.deferred_paths, 0);
        assert!(storage.head_raw(&history_manifest_path).await?.is_some());
        assert!(storage.head_raw(&history_base_path).await?.is_some());
        assert!(storage.head_raw(&history_l0_path).await?.is_some());
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_none());
        assert!(storage.head_raw(&orphan_base_path).await?.is_none());
        assert!(storage.head_raw(&orphan_l0_path).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn repair_records_reconciliation_metrics() -> Result<()> {
        let handle = init_metrics();
        let storage = create_storage().await?;
        let (current_manifest_path, current_base_dir, current_l0_dir) =
            seed_current_manifest(&storage).await?;

        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000003");
        let orphan_base_path = format!(
            "{}/runs.old.parquet",
            orchestration_base_snapshot_dir("base-orphan-metrics")
        );
        let orphan_l0_path = format!(
            "{}/runs.old.parquet",
            orchestration_l0_dir("delta-orphan-metrics")
        );
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage
            .put_raw(
                &orphan_base_path,
                Bytes::from_static(b"orphan-base"),
                WritePrecondition::None,
            )
            .await?;
        storage
            .put_raw(
                &orphan_l0_path,
                Bytes::from_static(b"orphan-l0"),
                WritePrecondition::None,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage);
        let report = reconciler.check().await?;
        let deferred_result = reconciler.repair(&report).await?;
        assert_eq!(deferred_result.deferred_paths, 3);

        let mut aged_report = report;
        aged_report.checked_at -= Duration::hours(2);
        let deleted_result = reconciler.repair(&aged_report).await?;
        assert!(deleted_result.deleted_objects >= 3);

        let stale_report = OrchestrationReconciliationReport {
            checked_at: Utc::now(),
            current_manifest_path: Some(current_manifest_path.clone()),
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots: vec![current_manifest_path],
            orphan_base_dirs: vec![current_base_dir],
            orphan_l0_dirs: vec![current_l0_dir],
        };
        let skipped_result = reconciler.repair(&stale_report).await?;
        assert_eq!(skipped_result.skipped_paths, 3);

        let metrics = handle.render();
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_ORPHANS_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DEFERRED_PATHS_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETES_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETES_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETES_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_DELETED_BYTES_TOTAL,
            "reason=\"l0_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
            "reason=\"manifest_snapshot\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
            "reason=\"base_dir\"",
        );
        assert_metric_lines_contain(
            &metrics,
            metric_names::ORCH_RECONCILER_SKIPPED_PATHS_TOTAL,
            "reason=\"l0_dir\"",
        );

        Ok(())
    }

    /// Issue #500: a chain written by a build before v0.1.5 ends at the
    /// legacy root manifest, whose copied link points back into the chain.
    #[tokio::test]
    async fn check_ends_the_chain_at_the_retired_legacy_root_manifest() -> Result<()> {
        for mirrored_head in [Some(1), Some(2), Some(3), None] {
            let storage = create_storage().await?;
            let chain = seed_pre_v0_1_5_chain(&storage, mirrored_head).await?;
            let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000009");
            storage
                .put_raw(
                    &orphan_manifest_path,
                    Bytes::from_static(b"{}"),
                    WritePrecondition::DoesNotExist,
                )
                .await?;
            let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
            storage
                .put_raw(
                    &format!("{orphan_l0_dir}/runs.old.parquet"),
                    Bytes::from_static(b"orphan-l0"),
                    WritePrecondition::None,
                )
                .await?;

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let mut report = reconciler.check().await.unwrap_or_else(|error| {
                panic!("legacy root copying head {mirrored_head:?}: check failed: {error}")
            });

            assert_eq!(report.current_manifest_path, Some(chain[2].0.clone()));
            assert_eq!(
                report.orphan_manifest_snapshots,
                vec![orphan_manifest_path.clone()],
                "every snapshot on the chain stays protected: {report:?}"
            );
            assert!(report.orphan_base_dirs.is_empty(), "{report:?}");
            assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir.clone()]);

            // The rest of the check runs: aged orphans are deleted and the
            // chain, its artifacts and the legacy root object are kept.
            report.checked_at -= Duration::hours(2);
            let result = reconciler.repair(&report).await?;
            assert_eq!(result.deleted_objects, 2, "{result:?}");
            assert!(storage.head_raw(&orphan_manifest_path).await?.is_none());
            for (manifest_path, base_dir, l0_dir) in &chain {
                assert!(storage.head_raw(manifest_path).await?.is_some());
                assert!(!storage.list_meta(base_dir).await?.is_empty());
                assert!(!storage.list_meta(l0_dir).await?.is_empty());
            }
            assert_eq!(
                storage.head_raw(LEGACY_ROOT_MANIFEST_PATH).await?.is_some(),
                mirrored_head.is_some()
            );
        }

        Ok(())
    }

    /// No writer links a snapshot to itself or to a later snapshot, so a
    /// revisit among snapshots means create-only history was rewritten. The
    /// check and the repair fail closed and name every hop.
    #[tokio::test]
    async fn check_and_repair_fail_closed_with_the_full_chain_on_a_snapshot_cycle() -> Result<()> {
        let storage = create_storage().await?;
        let head_path = orchestration_manifest_snapshot_path("00000000000000000003");
        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            Some(head_path.clone()),
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        let second = write_manifest_snapshot(
            &storage,
            "00000000000000000002",
            Some(first.0.clone()),
            "base-2",
            "delta-2",
            "two",
        )
        .await?;
        let third = write_manifest_snapshot(
            &storage,
            "00000000000000000003",
            Some(second.0.clone()),
            "base-3",
            "delta-3",
            "three",
        )
        .await?;
        assert_eq!(third.0, head_path);
        write_pointer(&storage, "00000000000000000003", &head_path).await?;
        let orphan_manifest_path = orchestration_manifest_snapshot_path("00000000000000000009");
        storage
            .put_raw(
                &orphan_manifest_path,
                Bytes::from_static(b"{}"),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let error = reconciler
            .check()
            .await
            .expect_err("a snapshot cycle must fail the check");
        let message = error.to_string();
        assert!(
            message.starts_with(&format!(
                "storage error: cycle detected in orchestration manifest chain at {head_path}"
            )),
            "the operator-facing prefix stays stable: {message}"
        );
        assert!(
            message.contains(&format!("current manifest {head_path}")),
            "{message}"
        );
        let mut cursor = 0;
        for (path, manifest_id) in [
            (&third.0, "00000000000000000003"),
            (&second.0, "00000000000000000002"),
            (&first.0, "00000000000000000001"),
        ] {
            let hop = format!(
                "{path} (manifest_id {manifest_id}, revision {}, epoch 1)",
                revision_for(manifest_id)
            );
            let position = message[cursor..]
                .find(&hop)
                .unwrap_or_else(|| panic!("missing hop {hop} in walk order: {message}"));
            cursor += position + hop.len();
        }
        assert!(
            message[cursor..].contains(&format!("-> {head_path}, which is hop 1")),
            "the looping hop names the manifest it revisits: {message}"
        );

        let cycle = OrchestrationManifestChainCycle::from_error(&error)
            .expect("the check error carries the structured cycle");
        let expected_hop = |path: &str, manifest_id: &str| OrchestrationManifestChainHop {
            path: path.to_string(),
            manifest_id: manifest_id.to_string(),
            revision_ulid: revision_for(manifest_id),
            epoch: 1,
        };
        assert_eq!(cycle.current_manifest_path, head_path);
        assert_eq!(
            cycle.hops,
            vec![
                expected_hop(&third.0, "00000000000000000003"),
                expected_hop(&second.0, "00000000000000000002"),
                expected_hop(&first.0, "00000000000000000001"),
            ]
        );
        assert_eq!(cycle.revisited_path, head_path);
        assert_eq!(cycle.revisited_hop_index(), Some(0));

        let stale_report = OrchestrationReconciliationReport {
            checked_at: Utc::now() - Duration::hours(2),
            current_manifest_path: Some(head_path.clone()),
            missing_current_head_legacy_manifest_path: None,
            current_head_legacy_manifest_issue: None,
            orphan_manifest_snapshots: vec![orphan_manifest_path.clone()],
            orphan_base_dirs: Vec::new(),
            orphan_l0_dirs: Vec::new(),
        };
        let repair_error = reconciler
            .repair(&stale_report)
            .await
            .expect_err("repair must not delete against a cyclic chain");
        assert_eq!(
            OrchestrationManifestChainCycle::from_error(&repair_error),
            Some(cycle),
            "{repair_error}"
        );
        assert!(storage.head_raw(&orphan_manifest_path).await?.is_some());

        Ok(())
    }

    #[test]
    fn cycle_message_names_both_ends_of_a_long_chain_and_counts_the_rest() {
        let hop = |index: usize| {
            let manifest_id = format!("{index:020}");
            OrchestrationManifestChainHop {
                path: orchestration_manifest_snapshot_path(&manifest_id),
                revision_ulid: revision_for(&manifest_id),
                manifest_id,
                epoch: 1,
            }
        };
        // The walk reads 40 down to 1, and the link out of 1 revisits hop 20.
        let hops: Vec<_> = (1..=40).rev().map(hop).collect();
        let cycle = OrchestrationManifestChainCycle {
            current_manifest_path: hops[0].path.clone(),
            revisited_path: hops[19].path.clone(),
            hops,
        };
        assert_eq!(cycle.revisited_hop_index(), Some(19));

        let message = cycle.to_string();
        let hops = &cycle.hops;
        assert!(
            message.starts_with(&format!(
                "cycle detected in orchestration manifest chain at {}: current manifest {}, \
                 40 hops: hop 1 {}",
                hops[19].path, hops[0].path, hops[0]
            )),
            "{message}"
        );
        assert!(
            message.contains(&format!(
                "hop 8 {} -> [11 hops omitted] -> hop 20 {} -> [12 hops omitted] -> hop 33 {}",
                hops[7], hops[19], hops[32]
            )),
            "{message}"
        );
        assert!(
            message.ends_with(&format!(
                "hop 40 {} -> {}, which is hop 20",
                hops[39], hops[19].path
            )),
            "{message}"
        );
        for omitted in [9, 19, 21, 32] {
            assert!(!message.contains(&format!("hop {omitted} ")), "{message}");
        }
        assert!(message.len() < 4_096, "{} bytes", message.len());

        let other = Error::storage("unrelated storage failure");
        assert_eq!(OrchestrationManifestChainCycle::from_error(&other), None);
    }

    #[test]
    fn legacy_root_link_message_names_the_newest_older_snapshots_and_counts_the_rest() {
        let manifest_id = format!("{:020}", 12);
        let hop = OrchestrationManifestChainHop {
            path: orchestration_manifest_snapshot_path(&manifest_id),
            revision_ulid: revision_for(&manifest_id),
            manifest_id,
            epoch: 1,
        };
        let older: Vec<String> = (1..=10)
            .rev()
            .map(|index| orchestration_manifest_snapshot_path(&format!("{index:020}")))
            .collect();
        let link = OrchestrationManifestChainLegacyRootLink {
            current_manifest_path: hop.path.clone(),
            hops: vec![hop.clone()],
            older_snapshot_paths: older.clone(),
        };

        assert_eq!(
            link.to_string(),
            format!(
                "orchestration manifest chain ends at the legacy root manifest \
                 {LEGACY_ROOT_MANIFEST_PATH} while older manifest snapshots exist: current \
                 manifest {}, 1 hop: hop 1 {hop} -> {LEGACY_ROOT_MANIFEST_PATH}; 10 older \
                 snapshots outside the chain, newest first: {} and 2 more",
                hop.path,
                older[..8].join(", ")
            )
        );
        let error = Error::storage_with_source(link.to_string(), link.clone());
        assert_eq!(
            OrchestrationManifestChainLegacyRootLink::from_error(&error),
            Some(&link)
        );
        assert_eq!(OrchestrationManifestChainCycle::from_error(&error), None);
    }

    #[tokio::test]
    async fn check_reports_a_self_linked_manifest_as_a_one_hop_cycle() -> Result<()> {
        let storage = create_storage().await?;
        let head_path = orchestration_manifest_snapshot_path("00000000000000000001");
        write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            Some(head_path.clone()),
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        write_pointer(&storage, "00000000000000000001", &head_path).await?;

        let error = OrchestrationReconciler::new(storage)
            .check()
            .await
            .expect_err("a self-linked manifest must fail the check");
        let message = error.to_string();
        assert!(
            message.contains(&format!(
                "current manifest {head_path}, 1 hop: hop 1 {head_path} (manifest_id \
                 00000000000000000001, revision {}, epoch 1) -> {head_path}, which is hop 1",
                revision_for("00000000000000000001")
            )),
            "{message}"
        );

        Ok(())
    }

    /// Each hop records what the manifest at its path says. For the current
    /// manifest that can differ from what the pointer records, and an
    /// operator needs the snapshot's own values to spot an overwritten one.
    #[tokio::test]
    async fn cycle_hops_record_what_each_manifest_says() -> Result<()> {
        let storage = create_storage().await?;
        let head_path = orchestration_manifest_snapshot_path("00000000000000000002");
        let first = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            Some(head_path.clone()),
            "base-1",
            "delta-1",
            "one",
        )
        .await?;
        write_manifest_snapshot(
            &storage,
            "00000000000000000002",
            Some(first.0.clone()),
            "base-2",
            "delta-2",
            "two",
        )
        .await?;
        let pointer = OrchestrationManifestPointer {
            manifest_id: "00000000000000000007".to_string(),
            manifest_path: head_path.clone(),
            epoch: 9,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                orchestration_manifest_pointer_path(),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await?;

        let error = OrchestrationReconciler::new(storage)
            .check()
            .await
            .expect_err("a snapshot cycle must fail the check");
        let cycle = OrchestrationManifestChainCycle::from_error(&error)
            .expect("the check error carries the structured cycle");
        assert_eq!(
            cycle.hops.first(),
            Some(&OrchestrationManifestChainHop {
                path: head_path,
                manifest_id: "00000000000000000002".to_string(),
                revision_ulid: revision_for("00000000000000000002"),
                epoch: 1,
            }),
            "{error}"
        );

        Ok(())
    }

    /// Only the oldest snapshot a build before v0.1.5 published links to the
    /// legacy root. A later snapshot that names it cuts older history off the
    /// chain, so the check and the repair fail closed instead of reporting
    /// that history as orphans and deleting it.
    #[tokio::test]
    async fn check_and_repair_fail_closed_on_a_later_snapshot_linked_to_the_legacy_root()
    -> Result<()> {
        for legacy_root_copies_head in [false, true] {
            let storage = create_storage().await?;
            let first = write_manifest_snapshot(
                &storage,
                "00000000000000000001",
                None,
                "base-1",
                "delta-1",
                "one",
            )
            .await?;
            let second = write_manifest_snapshot(
                &storage,
                "00000000000000000002",
                Some(first.0.clone()),
                "base-2",
                "delta-2",
                "two",
            )
            .await?;
            // As if rewritten: the third snapshot names the legacy root
            // instead of the second.
            let third = write_manifest_snapshot(
                &storage,
                "00000000000000000003",
                Some(LEGACY_ROOT_MANIFEST_PATH.to_string()),
                "base-3",
                "delta-3",
                "three",
            )
            .await?;
            let fourth = write_manifest_snapshot(
                &storage,
                "00000000000000000004",
                Some(third.0.clone()),
                "base-4",
                "delta-4",
                "four",
            )
            .await?;
            let fifth = write_manifest_snapshot(
                &storage,
                "00000000000000000005",
                Some(fourth.0.clone()),
                "base-5",
                "delta-5",
                "five",
            )
            .await?;
            write_pointer(&storage, "00000000000000000005", &fifth.0).await?;
            if legacy_root_copies_head {
                let head = storage.get_raw(&fifth.0).await?;
                storage
                    .put_raw(LEGACY_ROOT_MANIFEST_PATH, head, WritePrecondition::None)
                    .await?;
            }
            // No writer creates this name, so it is not older history.
            let stray_path = format!("{ORCHESTRATION_MANIFEST_PREFIX}/stray.json");
            storage
                .put_raw(
                    &stray_path,
                    Bytes::from_static(b"{}"),
                    WritePrecondition::DoesNotExist,
                )
                .await?;

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let check = reconciler.check().await;
            assert!(
                check.is_err(),
                "legacy_root_copies_head={legacy_root_copies_head}: a later snapshot linked to \
                 the legacy root must fail the check: {check:?}"
            );
            let error = check.expect_err("checked above");
            let message = error.to_string();
            let hop = |path: &str, manifest_id: &str| {
                format!(
                    "{path} (manifest_id {manifest_id}, revision {}, epoch 1)",
                    revision_for(manifest_id)
                )
            };
            assert_eq!(
                message,
                format!(
                    "storage error: orchestration manifest chain ends at the legacy root \
                     manifest {LEGACY_ROOT_MANIFEST_PATH} while older manifest snapshots exist: \
                     current manifest {}, 3 hops: hop 1 {} -> hop 2 {} -> hop 3 {} -> \
                     {LEGACY_ROOT_MANIFEST_PATH}; 2 older snapshots outside the chain, newest \
                     first: {}, {}",
                    fifth.0,
                    hop(&fifth.0, "00000000000000000005"),
                    hop(&fourth.0, "00000000000000000004"),
                    hop(&third.0, "00000000000000000003"),
                    second.0,
                    first.0,
                )
            );
            let link = OrchestrationManifestChainLegacyRootLink::from_error(&error)
                .expect("the check error carries the structured legacy root link");
            assert_eq!(link.current_manifest_path, fifth.0);
            assert_eq!(
                link.hops
                    .iter()
                    .map(|hop| (hop.path.as_str(), hop.manifest_id.as_str()))
                    .collect::<Vec<_>>(),
                vec![
                    (fifth.0.as_str(), "00000000000000000005"),
                    (fourth.0.as_str(), "00000000000000000004"),
                    (third.0.as_str(), "00000000000000000003"),
                ]
            );
            assert_eq!(
                link.older_snapshot_paths,
                vec![second.0.clone(), first.0.clone()]
            );
            assert_eq!(OrchestrationManifestChainCycle::from_error(&error), None);

            let report = OrchestrationReconciliationReport {
                checked_at: Utc::now() - Duration::hours(2),
                current_manifest_path: Some(fifth.0.clone()),
                missing_current_head_legacy_manifest_path: None,
                current_head_legacy_manifest_issue: None,
                orphan_manifest_snapshots: vec![first.0.clone(), second.0.clone()],
                orphan_base_dirs: vec![first.1.clone(), second.1.clone()],
                orphan_l0_dirs: vec![first.2.clone(), second.2.clone()],
            };
            let repair = reconciler.repair(&report).await;
            assert!(
                repair.is_err(),
                "legacy_root_copies_head={legacy_root_copies_head}: repair must not delete the \
                 history the link cut off: {repair:?}"
            );
            let repair_error = repair.expect_err("checked above");
            assert_eq!(
                OrchestrationManifestChainLegacyRootLink::from_error(&repair_error),
                Some(link),
                "{repair_error}"
            );
            for (manifest_path, base_dir, l0_dir) in [&first, &second, &third, &fourth, &fifth] {
                assert!(storage.head_raw(manifest_path).await?.is_some());
                assert!(!storage.list_meta(base_dir).await?.is_empty());
                assert!(!storage.list_meta(l0_dir).await?.is_empty());
            }
        }

        Ok(())
    }

    /// The walk keeps what the legacy root references even when no snapshot
    /// on the chain does, as when that object still holds the manifest from
    /// before the first pointer-layout publish.
    #[tokio::test]
    async fn check_and_repair_keep_what_only_the_legacy_root_references() -> Result<()> {
        let storage = create_storage().await?;
        let chain = seed_pre_v0_1_5_chain(&storage, None).await?;
        let (pre_pointer_path, pre_pointer_base_dir, pre_pointer_l0_dir) = write_manifest_snapshot(
            &storage,
            "00000000000000000000",
            None,
            "base-pre-pointer",
            "delta-pre-pointer",
            "pre-pointer",
        )
        .await?;
        let pre_pointer = storage.get_raw(&pre_pointer_path).await?;
        storage
            .put_raw(
                LEGACY_ROOT_MANIFEST_PATH,
                pre_pointer,
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage.delete(&pre_pointer_path).await?;

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, Some(chain[2].0.clone()));
        assert!(report.orphan_manifest_snapshots.is_empty(), "{report:?}");
        assert!(report.orphan_base_dirs.is_empty(), "{report:?}");
        assert!(report.orphan_l0_dirs.is_empty(), "{report:?}");

        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;
        assert_eq!(result.deleted_objects, 0, "{result:?}");
        assert!(!storage.list_meta(&pre_pointer_base_dir).await?.is_empty());
        assert!(!storage.list_meta(&pre_pointer_l0_dir).await?.is_empty());

        Ok(())
    }

    /// Without a pointer the compactor bootstraps from the legacy root, so the
    /// check keeps what that object references, as for the layout
    /// v0.1.0-alpha.1 wrote or a workspace that lost its pointer.
    #[tokio::test]
    async fn check_and_repair_keep_the_legacy_root_references_without_a_pointer() -> Result<()> {
        let storage = create_storage().await?;
        let (legacy_path, legacy_base_dir, legacy_l0_dir) = write_manifest_snapshot(
            &storage,
            "00000000000000000001",
            None,
            "base-legacy",
            "delta-legacy",
            "legacy",
        )
        .await?;
        let legacy = storage.get_raw(&legacy_path).await?;
        storage
            .put_raw(
                LEGACY_ROOT_MANIFEST_PATH,
                legacy,
                WritePrecondition::DoesNotExist,
            )
            .await?;
        storage.delete(&legacy_path).await?;
        let orphan_base_dir = orchestration_base_snapshot_dir("base-orphan");
        let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
        for orphan_dir in [&orphan_base_dir, &orphan_l0_dir] {
            storage
                .put_raw(
                    &format!("{orphan_dir}/runs.old.parquet"),
                    Bytes::from_static(b"orphan"),
                    WritePrecondition::None,
                )
                .await?;
        }

        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        assert_eq!(report.current_manifest_path, None);
        assert!(report.orphan_manifest_snapshots.is_empty(), "{report:?}");
        assert_eq!(report.orphan_base_dirs, vec![orphan_base_dir.clone()]);
        assert_eq!(report.orphan_l0_dirs, vec![orphan_l0_dir.clone()]);

        report.checked_at -= Duration::hours(2);
        let result = reconciler.repair(&report).await?;
        assert_eq!(result.deleted_objects, 2, "{result:?}");
        assert!(!storage.list_meta(&legacy_base_dir).await?.is_empty());
        assert!(!storage.list_meta(&legacy_l0_dir).await?.is_empty());
        assert!(storage.list_meta(&orphan_base_dir).await?.is_empty());
        assert!(storage.list_meta(&orphan_l0_dir).await?.is_empty());
        assert!(storage.head_raw(LEGACY_ROOT_MANIFEST_PATH).await?.is_some());

        Ok(())
    }

    /// The walk cannot tell what a legacy root that does not parse references,
    /// so the check and the repair fail closed, with or without a pointer.
    #[tokio::test]
    async fn check_and_repair_fail_closed_on_a_legacy_root_that_does_not_parse() -> Result<()> {
        for with_pointer in [true, false] {
            let storage = create_storage().await?;
            if with_pointer {
                seed_pre_v0_1_5_chain(&storage, None).await?;
            }
            storage
                .put_raw(
                    LEGACY_ROOT_MANIFEST_PATH,
                    Bytes::from_static(b"{\"not\": \"a manifest\"}"),
                    WritePrecondition::DoesNotExist,
                )
                .await?;
            let orphan_l0_dir = orchestration_l0_dir("delta-orphan");
            storage
                .put_raw(
                    &format!("{orphan_l0_dir}/runs.old.parquet"),
                    Bytes::from_static(b"orphan-l0"),
                    WritePrecondition::None,
                )
                .await?;

            let reconciler = OrchestrationReconciler::new(storage.clone());
            let check = reconciler.check().await;
            assert!(
                matches!(
                    &check,
                    Err(error) if error.to_string().contains(&format!(
                        "failed to parse manifest at {LEGACY_ROOT_MANIFEST_PATH}"
                    ))
                ),
                "with_pointer={with_pointer}: {check:?}"
            );

            let report = OrchestrationReconciliationReport {
                checked_at: Utc::now() - Duration::hours(2),
                current_manifest_path: None,
                missing_current_head_legacy_manifest_path: None,
                current_head_legacy_manifest_issue: None,
                orphan_manifest_snapshots: Vec::new(),
                orphan_base_dirs: Vec::new(),
                orphan_l0_dirs: vec![orphan_l0_dir.clone()],
            };
            let repair = reconciler.repair(&report).await;
            assert!(repair.is_err(), "with_pointer={with_pointer}: {repair:?}");
            assert!(!storage.list_meta(&orphan_l0_dir).await?.is_empty());
        }

        Ok(())
    }
}
