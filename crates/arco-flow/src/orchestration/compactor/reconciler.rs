//! Orchestration snapshot reconciliation and orphan cleanup.

use std::collections::BTreeSet;

use chrono::{DateTime, Duration, Utc};
use metrics::counter;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use arco_core::ScopedStorage;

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
    pointer_missing: bool,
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
    /// Returns an error if manifests or storage metadata cannot be read.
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
    /// # Errors
    ///
    /// Returns an error if storage reads or deletes fail.
    #[allow(clippy::too_many_lines)]
    pub async fn repair_with_scope(
        &self,
        report: &OrchestrationReconciliationReport,
        scope: OrchestrationRepairScope,
    ) -> Result<OrchestrationRepairResult> {
        let protected = self.current_references().await?;
        let report_ready_for_delete = self.report_ready_for_delete(report);
        if scope.allows_generic_cleanup()
            && protected.current_manifest_path.is_none()
            && !(report.orphan_manifest_snapshots.is_empty()
                && report.orphan_base_dirs.is_empty()
                && report.orphan_l0_dirs.is_empty())
        {
            if protected.pointer_missing {
                return Err(super::bootstrap::missing_pointer(&self.storage).await);
            }
            if report_ready_for_delete {
                return Err(Error::storage(
                    "refusing destructive repair without a selected orchestration pointer",
                ));
            }
        }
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
            if !manifest_path
                .strip_prefix(ORCHESTRATION_MANIFEST_PREFIX)
                .is_some_and(|suffix| suffix.starts_with('/'))
                || protected.manifest_paths.contains(manifest_path)
            {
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
            if !prefix
                .strip_prefix(ORCHESTRATION_BASE_PREFIX)
                .is_some_and(|suffix| suffix.starts_with('/'))
                || protected.base_dirs.contains(prefix)
            {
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
            if !prefix
                .strip_prefix(ORCHESTRATION_L0_PREFIX)
                .is_some_and(|suffix| suffix.starts_with('/'))
                || protected.l0_dirs.contains(prefix)
            {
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

    async fn current_references(&self) -> Result<ProtectedReferences> {
        let Some((current_manifest_path, manifest)) = self.read_current_manifest().await? else {
            return Ok(ProtectedReferences {
                pointer_missing: true,
                ..ProtectedReferences::default()
            });
        };
        let mut protected = ProtectedReferences {
            current_manifest_path: current_manifest_path.clone(),
            ..ProtectedReferences::default()
        };
        if let Some(path) = current_manifest_path.clone() {
            protected.manifest_paths.insert(path);
        }

        Self::protect_manifest_artifacts(&manifest, &mut protected);

        let mut visited_paths = BTreeSet::new();
        if let Some(path) = current_manifest_path {
            visited_paths.insert(path);
        }
        let mut previous_manifest_path = manifest.previous_manifest_path.clone();
        while let Some(path) = previous_manifest_path.take() {
            if !visited_paths.insert(path.clone()) {
                return Err(Error::storage(format!(
                    "cycle detected in orchestration manifest chain at {path}"
                )));
            }

            let manifest = self.read_manifest_at(&path).await?;
            if path.starts_with(&format!("{ORCHESTRATION_MANIFEST_PREFIX}/")) {
                protected.manifest_paths.insert(path.clone());
            }
            Self::protect_manifest_artifacts(&manifest, &mut protected);
            previous_manifest_path.clone_from(&manifest.previous_manifest_path);
        }

        Ok(protected)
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
        serde_json::from_slice(&manifest_bytes).map_err(|e| Error::Serialization {
            message: format!("failed to parse manifest at {path}: {e}"),
        })
    }

    async fn read_current_manifest(
        &self,
    ) -> Result<Option<(Option<String>, OrchestrationManifest)>> {
        let pointer_path = orchestration_manifest_pointer_path();
        match self.storage.get_raw(pointer_path).await {
            Ok(pointer_bytes) if pointer_bytes.as_ref() == super::bootstrap::PENDING => Ok(Some((
                None,
                OrchestrationManifest::new(Ulid::new().to_string()),
            ))),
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
                        Ok(Some((Some(pointer.manifest_path), manifest)))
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
            if let Some(rest) = path.strip_prefix(&scoped_prefix)
                && let Some((dir, _)) = rest.split_once('/')
            {
                dirs.insert(format!("{prefix}/{dir}"));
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
            fold_capabilities: BTreeSet::default(),
            fold_capability_base_schema_version: None,
            revision_ulid: "01HQXYZ123REV".to_string(),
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
                task_acceptance_ordered: false,
            }],
            l0_count: 1,
            l0_limits: Default::default(),
            publication_witness: None,
            replay: None,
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
    async fn destructive_repair_refuses_missing_selection() -> Result<()> {
        let storage = create_storage().await?;
        let (manifest, _, _) = seed_current_manifest(&storage).await?;
        storage
            .delete(orchestration_manifest_pointer_path())
            .await?;
        let reconciler = OrchestrationReconciler::new(storage.clone());
        let mut report = reconciler.check().await?;
        report.checked_at -= Duration::hours(2);
        assert!(report.orphan_manifest_snapshots.contains(&manifest));
        assert!(reconciler.repair(&report).await.is_err());
        assert!(storage.head_raw(&manifest).await?.is_some());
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
}
