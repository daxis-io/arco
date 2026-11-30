//! Orchestration snapshot reconciliation and orphan cleanup.
//!
//! # Manifest chain walk
//!
//! Every check and repair walks the manifest chain from the snapshot that the
//! manifest pointer selects, through each `previous_manifest_path`. It
//! protects every snapshot it reaches and the base and L0 directories those
//! snapshots reference; anything else under those prefixes is an orphan.
//!
//! The walk handles these shapes explicitly (#500):
//!
//! - **Without a pointer, the retired legacy root manifest is the current
//!   manifest.** The compactor bootstraps from
//!   `state/orchestration/manifest.json`, so the walk protects what it
//!   references, if it exists, and a legacy root that does not parse fails
//!   the check and the repair. The first snapshot the compactor then
//!   publishes has no predecessor, so the walk does not follow the legacy
//!   root's own link.
//! - **The retired legacy root manifest ends the chain.** Builds before
//!   v0.1.5 recorded `state/orchestration/manifest.json` as the predecessor
//!   of their first pointer-layout snapshot, and overwrote that object with
//!   every head they published. It is not an immutable snapshot: its own
//!   predecessor link is a copy of some head's link, so following it loops
//!   back into the chain. No immutable history precedes it. The walk protects
//!   what the object currently references, if it still exists, and stops.
//! - **A revisited snapshot fails the check and the repair.** Writers link
//!   each snapshot to the one the pointer selected when it was published,
//!   which has a smaller manifest id, so a link back to a manifest the walk
//!   already read means create-only history was rewritten. The snapshots
//!   that the rewritten link used to reach would then look like orphans, and
//!   cleanup against this chain could delete history that is still live. So
//!   the reconciler fails closed instead of reporting a finding and carrying
//!   on. The error's source is an [`OrchestrationManifestChainCycle`] that
//!   names the current manifest, every hop up to and including the looping
//!   hop, and each hop's manifest id, revision and epoch. Repair automation
//!   counts the run as `check_failed` and deletes nothing.

use std::collections::BTreeSet;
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

use super::manifest::{OrchestrationManifest, OrchestrationManifestPointer};

const ORCHESTRATION_BASE_PREFIX: &str = "state/orchestration/base";
const ORCHESTRATION_L0_PREFIX: &str = "state/orchestration/l0";
const ORCHESTRATION_MANIFEST_PREFIX: &str = "state/orchestration/manifests";
const DEFAULT_MINIMUM_REPORT_AGE_BEFORE_DELETE_SECS: i64 = 60 * 60;
/// Hops a cycle message names at each end of the chain; the rest are counted.
const CYCLE_MESSAGE_EDGE_HOPS: usize = 8;

/// One manifest the chain walk read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OrchestrationManifestChainHop {
    /// Path the manifest was read from.
    pub path: String,
    /// Manifest id. For the current manifest, the id the pointer records.
    pub manifest_id: String,
    /// Revision the manifest records.
    pub revision_ulid: String,
    /// Epoch the manifest records. For the current manifest, at least the
    /// pointer's epoch.
    pub epoch: u64,
}

impl OrchestrationManifestChainHop {
    fn new(path: &str, manifest: &OrchestrationManifest) -> Self {
        Self {
            path: path.to_string(),
            manifest_id: manifest.manifest_id.clone(),
            revision_ulid: manifest.revision_ulid.clone(),
            epoch: manifest.epoch,
        }
    }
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
        match error {
            Error::Storage {
                source: Some(source),
                ..
            } => source.downcast_ref(),
            _ => None,
        }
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
        let count = self.hops.len();
        let revisited = self.revisited_hop_index();
        write!(
            f,
            "cycle detected in orchestration manifest chain at {}: current manifest {}, \
             {count} {}:",
            self.revisited_path,
            self.current_manifest_path,
            if count == 1 { "hop" } else { "hops" },
        )?;
        let mut separator = " ";
        let mut omitted = 0_usize;
        for (index, hop) in self.hops.iter().enumerate() {
            if index >= CYCLE_MESSAGE_EDGE_HOPS
                && count - index > CYCLE_MESSAGE_EDGE_HOPS
                && Some(index) != revisited
            {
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
        match revisited {
            Some(index) => write!(f, " -> {}, which is hop {}", self.revisited_path, index + 1),
            None => write!(f, " -> {}", self.revisited_path),
        }
    }
}

impl std::error::Error for OrchestrationManifestChainCycle {}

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

#[derive(Debug, Clone, Default)]
struct ProtectedReferences {
    current_manifest_path: Option<String>,
    manifest_paths: BTreeSet<String>,
    base_dirs: BTreeSet<String>,
    l0_dirs: BTreeSet<String>,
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
    /// Returns an error if manifests or storage metadata cannot be read, or
    /// if the manifest chain revisits a manifest. That error carries an
    /// [`OrchestrationManifestChainCycle`]; see the module documentation.
    pub async fn check(&self) -> Result<OrchestrationReconciliationReport> {
        let protected = self.current_references().await?;
        let manifest_paths = self.list_paths(ORCHESTRATION_MANIFEST_PREFIX).await?;
        let base_dirs = self.list_top_level_dirs(ORCHESTRATION_BASE_PREFIX).await?;
        let l0_dirs = self.list_top_level_dirs(ORCHESTRATION_L0_PREFIX).await?;

        let mut orphan_manifest_snapshots: Vec<String> = manifest_paths
            .into_iter()
            .filter(|path| !protected.manifest_paths.contains(path))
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
    /// Returns an error if storage reads or deletes fail.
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
    /// chain revisits a manifest.
    ///
    /// # Errors
    ///
    /// Returns an error if storage reads or deletes fail, or if the manifest
    /// chain revisits a manifest (see [`Self::check`]).
    #[allow(clippy::too_many_lines)]
    pub async fn repair_with_scope(
        &self,
        report: &OrchestrationReconciliationReport,
        scope: OrchestrationRepairScope,
    ) -> Result<OrchestrationRepairResult> {
        let protected = self.current_references().await?;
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
            if protected.manifest_paths.contains(manifest_path) {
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
        let Some((current_manifest_path, manifest)) = self.read_current_manifest().await? else {
            // The compactor bootstraps from the legacy root without a pointer.
            self.protect_legacy_root_manifest(&mut protected).await?;
            return Ok(protected);
        };
        protected.current_manifest_path = Some(current_manifest_path.clone());
        Self::protect_manifest_artifacts(&manifest, &mut protected);
        protected
            .manifest_paths
            .insert(current_manifest_path.clone());

        let mut visited_paths = BTreeSet::from([current_manifest_path.clone()]);
        let mut hops = vec![OrchestrationManifestChainHop::new(
            &current_manifest_path,
            &manifest,
        )];
        let mut previous_manifest_path = manifest.previous_manifest_path.clone();
        while let Some(path) = previous_manifest_path.take() {
            if path == FlowPaths::orchestration_manifest_path() {
                self.protect_legacy_root_manifest(&mut protected).await?;
                break;
            }
            if !visited_paths.insert(path.clone()) {
                let cycle = OrchestrationManifestChainCycle {
                    current_manifest_path,
                    hops,
                    revisited_path: path,
                };
                return Err(Error::storage_with_source(cycle.to_string(), cycle));
            }

            let manifest = self.read_manifest_at(&path).await?;
            if path.starts_with(&format!("{ORCHESTRATION_MANIFEST_PREFIX}/")) {
                protected.manifest_paths.insert(path.clone());
            }
            Self::protect_manifest_artifacts(&manifest, &mut protected);
            hops.push(OrchestrationManifestChainHop::new(&path, &manifest));
            previous_manifest_path.clone_from(&manifest.previous_manifest_path);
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
                Self::protect_manifest_artifacts(&manifest, protected);
                Ok(())
            }
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    fn protect_manifest_artifacts(
        manifest: &OrchestrationManifest,
        protected: &mut ProtectedReferences,
    ) {
        if let Some(snapshot_id) = &manifest.base_snapshot.snapshot_id {
            protected
                .base_dirs
                .insert(orchestration_base_snapshot_dir(snapshot_id));
        }

        for delta in &manifest.l0_deltas {
            protected
                .l0_dirs
                .insert(orchestration_l0_dir(&delta.delta_id));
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

    /// Reads the snapshot the manifest pointer selects, or returns `None`
    /// without a pointer.
    async fn read_current_manifest(&self) -> Result<Option<(String, OrchestrationManifest)>> {
        let pointer_path = orchestration_manifest_pointer_path();
        match self.storage.get_raw(pointer_path).await {
            Ok(pointer_bytes) => {
                let pointer: OrchestrationManifestPointer = serde_json::from_slice(&pointer_bytes)
                    .map_err(|e| Error::Serialization {
                        message: format!("failed to parse manifest pointer: {e}"),
                    })?;

                match self.storage.get_raw(&pointer.manifest_path).await {
                    Ok(manifest_bytes) => {
                        let mut manifest: OrchestrationManifest =
                            serde_json::from_slice(&manifest_bytes).map_err(|e| {
                                Error::Serialization {
                                    message: format!("failed to parse manifest: {e}"),
                                }
                            })?;
                        manifest.manifest_id.clone_from(&pointer.manifest_id);
                        manifest.epoch = manifest.epoch.max(pointer.epoch);
                        Ok(Some((pointer.manifest_path, manifest)))
                    }
                    Err(error) => Err(error.into()),
                }
            }
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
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
