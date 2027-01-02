//! Anti-entropy reconciler for catalog state verification and repair.
//!
//! The reconciler detects inconsistencies between manifest state and object storage.
//! It is explicitly an **anti-entropy** tool: bucket/object listing is used here for
//! verification and repair only. The normal read path remains manifest-driven.
//!
//! # Security / Isolation
//!
//! This reconciler operates on [`arco_core::ScopedStorage`], meaning all reads/writes
//! are constrained to a tenant/workspace scope. This prevents cross-tenant listing
//! or deletion when used correctly.
//!
//! # Deletion Safety
//!
//! Full-scope repair deletions are coordinated with the retention machinery:
//! they hold the workspace retention lock, claim the durable
//! [`RetentionMutationEpoch`], consult the same fail-closed GC protection set
//! (current manifest heads plus validated retention pins), and honor a
//! minimum age for unversioned orphans. Versioned snapshots are retained
//! because the object age does not establish when a snapshot was replaced.

use std::collections::HashSet;
use std::sync::Arc;

use arco_core::lock::DistributedLock;
use arco_core::{CatalogDomain, CatalogPaths, RootStorage, ScopedStorage};
use chrono::{DateTime, Duration, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, Result};
use crate::gc;
use crate::managed_delta_holds::load::load_hold_set;
use crate::manifest::{
    CatalogDomainManifest, DomainManifestPointer, ExecutionsManifest, LineageManifest, RootManifest,
};
use crate::reader::MAX_SNAPSHOT_URL_TTL_SECONDS;
use crate::retention_coordination::{RetentionMutationEpoch, RetentionMutationKind};
use crate::workspace_io_budget::WorkspaceIoBudget;
use crate::workspace_snapshot::{
    RETENTION_GC_LOCK_MAX_RETRIES, RETENTION_GC_LOCK_PATH, RETENTION_GC_LOCK_TTL,
};

// ============================================================================
// Reconciliation Report
// ============================================================================

/// Report from a reconciliation check.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationReport {
    /// Domain that was checked.
    pub domain: String,

    /// When the check was performed.
    pub checked_at: DateTime<Utc>,

    /// Current manifest snapshot version (domain-specific).
    pub manifest_snapshot_version: u64,

    /// Snapshot/state files referenced by manifest.
    pub manifest_snapshot_count: usize,

    /// Snapshot/state files found in storage (under the domain prefix).
    pub storage_snapshot_count: usize,

    /// Ledger events found in storage.
    pub ledger_event_count: usize,

    /// Issues found during reconciliation.
    pub issues: Vec<ReconciliationIssue>,
}

impl ReconciliationReport {
    /// Returns true if any issues were found.
    #[must_use]
    pub fn has_issues(&self) -> bool {
        !self.issues.is_empty()
    }

    /// Returns issues of a specific type.
    #[must_use]
    pub fn issues_of_type(&self, issue_type: IssueType) -> Vec<&ReconciliationIssue> {
        self.issues
            .iter()
            .filter(|i| i.issue_type == issue_type)
            .collect()
    }
}

/// A specific reconciliation issue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationIssue {
    /// Type of issue.
    pub issue_type: IssueType,

    /// Affected scope-relative path.
    pub path: String,

    /// Human-readable description.
    pub description: String,

    /// Severity level.
    pub severity: Severity,

    /// Whether this issue is auto-repairable.
    pub repairable: bool,
}

/// Type of reconciliation issue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueType {
    /// Snapshot/state file not referenced by the manifest.
    OrphanedSnapshot,
    /// Manifest references a missing snapshot/state file.
    MissingSnapshot,
    /// Manifest file is missing.
    MissingManifest,
    /// Old snapshot version (GC candidate).
    OldSnapshotVersion,
    /// Pointer-target current head is visible but the legacy mutable mirror is missing.
    MissingCurrentHeadLegacyMirror,
    /// Pointer-target current head is visible but the legacy mutable mirror is stale.
    StaleCurrentHeadLegacyMirror,
    /// Pointer-target current head is visible but its commit record is missing.
    MissingCurrentHeadCommitRecord,
}

impl IssueType {
    /// Returns a stable metric/log label for this issue type.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OrphanedSnapshot => "orphaned_snapshot",
            Self::MissingSnapshot => "missing_snapshot",
            Self::MissingManifest => "missing_manifest",
            Self::OldSnapshotVersion => "old_snapshot_version",
            Self::MissingCurrentHeadLegacyMirror => "missing_current_head_legacy_mirror",
            Self::StaleCurrentHeadLegacyMirror => "stale_current_head_legacy_mirror",
            Self::MissingCurrentHeadCommitRecord => "missing_current_head_commit_record",
        }
    }
}

/// Scope of repairs to apply from a reconciliation report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairScope {
    /// Only repair current-head side effects for the visible pointer target.
    CurrentHeadOnly,
    /// Apply all repairable items, including cleanup of eligible unversioned orphans.
    Full,
}

impl RepairScope {
    const fn allows_issue(self, issue_type: IssueType) -> bool {
        match self {
            Self::CurrentHeadOnly => matches!(
                issue_type,
                IssueType::MissingCurrentHeadLegacyMirror
                    | IssueType::StaleCurrentHeadLegacyMirror
                    | IssueType::MissingCurrentHeadCommitRecord
            ),
            Self::Full => true,
        }
    }
}

struct CurrentPointerHead<T> {
    manifest: T,
}

/// Severity of an issue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// Informational - no action required.
    Info,
    /// Warning - should be investigated.
    Warning,
    /// Error - requires attention.
    Error,
    /// Critical - immediate action required.
    Critical,
}

// ============================================================================
// Reconciler
// ============================================================================

/// Anti-entropy reconciler for catalog state.
///
/// Uses object listing to detect inconsistencies. This is the ONLY place
/// where bucket listing is used for correctness verification.
#[derive(Clone)]
pub struct Reconciler {
    storage: ScopedStorage,
    min_age_before_delete: Duration,
}

impl std::fmt::Debug for Reconciler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reconciler")
            .field("storage", &"ScopedStorage")
            .field("min_age_before_delete", &self.min_age_before_delete)
            .finish()
    }
}

impl Reconciler {
    /// Creates a new reconciler.
    #[must_use]
    pub fn new(storage: ScopedStorage) -> Self {
        Self {
            storage,
            min_age_before_delete: Duration::seconds(i64::from(MAX_SNAPSHOT_URL_TTL_SECONDS)),
        }
    }

    /// Overrides the minimum object age required before deleting an unversioned orphan.
    #[must_use]
    pub fn with_min_age_before_delete(mut self, min_age: Duration) -> Self {
        self.min_age_before_delete = min_age;
        self
    }

    /// Uses the supplied retention policy's `delay_hours` for unversioned orphans.
    ///
    /// Repair keeps all versioned snapshots, regardless of `keep_snapshots`.
    #[must_use]
    pub fn with_retention_policy(mut self, retention_policy: &gc::RetentionPolicy) -> Self {
        self.min_age_before_delete = Duration::hours(i64::from(retention_policy.delay_hours));
        self
    }

    /// Checks a domain for inconsistencies.
    ///
    /// This performs a scan of:
    /// - Root + domain manifest (expected paths)
    /// - Storage listing (actual objects under the domain prefixes)
    ///
    /// # Errors
    ///
    /// Returns an error if listing fails. Missing manifests are reported as issues
    /// in the returned report (no error).
    #[allow(clippy::cognitive_complexity)]
    pub async fn check(&self, domain: CatalogDomain) -> Result<ReconciliationReport> {
        tracing::info!(
            tenant = %self.storage.tenant_id(),
            workspace = %self.storage.workspace_id(),
            domain = %domain,
            "Starting reconciliation check"
        );

        let mut report = ReconciliationReport {
            domain: domain.as_str().to_string(),
            checked_at: Utc::now(),
            manifest_snapshot_version: 0,
            manifest_snapshot_count: 0,
            storage_snapshot_count: 0,
            ledger_event_count: 0,
            issues: Vec::new(),
        };

        let Some((manifest_version, expected_paths, snapshot_prefix)) =
            self.load_expected_paths(domain).await?
        else {
            report.issues.push(ReconciliationIssue {
                issue_type: IssueType::MissingManifest,
                path: Self::head_locator_path(domain),
                description: "Domain manifest not found".to_string(),
                severity: Severity::Critical,
                repairable: false,
            });
            return Ok(report);
        };

        report.manifest_snapshot_version = manifest_version;
        report.manifest_snapshot_count = expected_paths.len();

        // List actual snapshot/state files for this domain
        let actual_paths = self.list_files(&snapshot_prefix).await?;
        report.storage_snapshot_count = actual_paths.len();

        // List ledger events
        let ledger_prefix = CatalogPaths::ledger_dir(domain);
        let ledger_events = self.list_files(&ledger_prefix).await?;
        report.ledger_event_count = ledger_events.len();

        // Orphaned files: in storage but not referenced by manifest
        let expected_set: HashSet<&String> = expected_paths.iter().collect();
        for actual in &actual_paths {
            if expected_set.contains(actual) {
                continue;
            }

            let snapshot_version = Self::extract_snapshot_version(actual);
            let (issue_type, severity) = match snapshot_version {
                Some(v) if v < manifest_version => (IssueType::OldSnapshotVersion, Severity::Info),
                _ => (IssueType::OrphanedSnapshot, Severity::Warning),
            };

            report.issues.push(ReconciliationIssue {
                issue_type,
                path: actual.clone(),
                description: match issue_type {
                    IssueType::OldSnapshotVersion => {
                        format!("Snapshot from old version (current: v{manifest_version})")
                    }
                    IssueType::OrphanedSnapshot => {
                        "Snapshot/state file not referenced by manifest".to_string()
                    }
                    _ => "unexpected issue type".to_string(),
                },
                severity,
                repairable: snapshot_version.is_none(),
            });
        }

        // Missing files: referenced by manifest but not in storage
        let actual_set: HashSet<&String> = actual_paths.iter().collect();
        for expected in &expected_paths {
            if !actual_set.contains(expected) {
                report.issues.push(ReconciliationIssue {
                    issue_type: IssueType::MissingSnapshot,
                    path: expected.clone(),
                    description: "Manifest references missing snapshot/state file".to_string(),
                    severity: Severity::Critical,
                    repairable: false,
                });
            }
        }

        tracing::info!(
            tenant = %self.storage.tenant_id(),
            workspace = %self.storage.workspace_id(),
            domain = %domain,
            manifest_version,
            manifest_paths = report.manifest_snapshot_count,
            storage_paths = report.storage_snapshot_count,
            ledger_events = report.ledger_event_count,
            issues = report.issues.len(),
            "Reconciliation check complete"
        );

        for issue in &report.issues {
            crate::metrics::record_reconciler_issue(
                domain,
                issue.issue_type.as_str(),
                issue.repairable,
            );
        }

        Ok(report)
    }

    /// Repairs all repairable issues found in a reconciliation report.
    ///
    /// Only issues marked as `repairable: true` will be addressed.
    ///
    /// # Errors
    ///
    /// Returns an error if storage operations fail while attempting repairs.
    pub async fn repair(&self, report: &ReconciliationReport) -> Result<RepairResult> {
        self.repair_with_scope(report, RepairScope::Full).await
    }

    /// Repairs issues found in a reconciliation report within the requested scope.
    ///
    /// Only issues marked as `repairable: true` and allowed by `scope` will be addressed.
    ///
    /// Versioned snapshots are retained. Unversioned orphans can be deleted
    /// only while holding the workspace retention lock and the durable retention
    /// mutation epoch, after the fail-closed GC protection set (current heads
    /// plus validated retention pins) has been built, and only when the object
    /// is older than the configured minimum age.
    ///
    /// # Errors
    ///
    /// Returns an error if the retention lock or durable mutation epoch cannot
    /// be claimed, if the protection inventory cannot be validated, or if a
    /// candidate cannot be inspected (fail closed: nothing is deleted in those
    /// cases). An individual DELETE failure is counted and the pass continues,
    /// but settlement then fails and leaves the epoch in flight. Legacy objects
    /// have no generation fence: pending remote deletes must finish before a
    /// later retained reference can safely be published.
    #[allow(clippy::cognitive_complexity)]
    pub async fn repair_with_scope(
        &self,
        report: &ReconciliationReport,
        scope: RepairScope,
    ) -> Result<RepairResult> {
        let domain =
            Self::parse_domain(&report.domain).ok_or_else(|| CatalogError::Validation {
                message: "repair report has an unknown domain".to_string(),
            })?;
        let legacy_prefix = match domain {
            CatalogDomain::Executions => CatalogPaths::state_dir(domain),
            _ => format!("snapshots/{}/", domain.as_str()),
        };
        // Reports may be supplied by callers. Validate the complete candidate
        // set before authorizing any deletion, including candidates later skipped.
        for issue in &report.issues {
            if issue.repairable
                && scope.allows_issue(issue.issue_type)
                && matches!(
                    issue.issue_type,
                    IssueType::OrphanedSnapshot | IssueType::OldSnapshotVersion
                )
            {
                ScopedStorage::validate_path(&issue.path)?;
                if !issue.path.starts_with(&legacy_prefix)
                    || issue.path.len() == legacy_prefix.len()
                    || issue.path.contains("//")
                {
                    return Err(CatalogError::Validation {
                        message: format!(
                            "repair candidate is outside the canonical legacy namespace: {}",
                            issue.path
                        ),
                    });
                }
            }
        }
        let mut result = RepairResult {
            domain: report.domain.clone(),
            repaired_at: Utc::now(),
            repaired_count: 0,
            skipped_count: 0,
            failed_count: 0,
        };

        let protected_paths = self
            .load_expected_paths(domain)
            .await?
            .map_or_else(HashSet::new, |(_, expected, _)| {
                expected.into_iter().collect()
            });
        let deletions = Self::eligible_deletions(report, scope, &protected_paths, &mut result);

        if deletions.is_empty() {
            // Success must not hide a state that stops every repair. Nothing is deleted, so
            // this needs no claim. Other repairs load the set under theirs.
            load_hold_set(&self.storage, &mut WorkspaceIoBudget::new()).await?;
            return Ok(result);
        }

        // Hold the distributed lock and durable mutation epoch during repair
        // to exclude other operations that use retention coordination.
        let retention = RootStorage::from(self.storage.clone());
        let mut guard = DistributedLock::new(Arc::new(retention.clone()), RETENTION_GC_LOCK_PATH)
            .acquire_with_operation(
                RETENTION_GC_LOCK_TTL,
                RETENTION_GC_LOCK_MAX_RETRIES,
                Some("catalog-reconciler-repair".to_string()),
            )
            .await
            .map_err(CatalogError::from)?;
        let operation_id = guard.holder_id().to_string();
        let mut epoch = match RetentionMutationEpoch::claim(
            retention,
            &mut guard,
            RetentionMutationKind::CatalogRepair,
            operation_id,
        )
        .await
        {
            Ok(epoch) => epoch,
            Err(error) => {
                let _ = guard.release().await;
                return Err(error);
            }
        };
        let repair = self
            .repair_deletions_coordinated(&report.domain, &deletions, &mut epoch, &mut result)
            .await;
        let settlement = epoch.settle().await;
        let release = guard.release().await.map_err(CatalogError::from);
        match (repair, settlement, release) {
            (Ok(()), Ok(()), Ok(())) => Ok(result),
            (Err(error), _, _) | (Ok(()), Err(error), _) | (Ok(()), Ok(()), Err(error)) => {
                Err(error)
            }
        }
    }

    fn eligible_deletions<'a>(
        report: &'a ReconciliationReport,
        scope: RepairScope,
        protected_paths: &HashSet<String>,
        result: &mut RepairResult,
    ) -> Vec<&'a ReconciliationIssue> {
        let mut deletions = Vec::new();
        for issue in &report.issues {
            if !Self::is_deletion_candidate(report, scope, issue, result) {
                continue;
            }
            if protected_paths.contains(&issue.path) {
                tracing::warn!(
                    path = %issue.path,
                    domain = %report.domain,
                    "skipping repair delete for currently referenced snapshot path"
                );
                result.skipped_count += 1;
                Self::record_repair_metric(&report.domain, issue.issue_type, "skipped");
                continue;
            }
            deletions.push(issue);
        }
        deletions
    }

    fn is_deletion_candidate(
        report: &ReconciliationReport,
        scope: RepairScope,
        issue: &ReconciliationIssue,
        result: &mut RepairResult,
    ) -> bool {
        if !issue.repairable {
            result.skipped_count += 1;
            return false;
        }
        // Supplied reports can label a published snapshot as an orphan. Protect
        // all versioned paths because repair cannot establish their publication history.
        if scope.allows_issue(issue.issue_type)
            && issue.issue_type == IssueType::OrphanedSnapshot
            && Self::extract_snapshot_version(&issue.path).is_none()
        {
            return true;
        }
        result.skipped_count += 1;
        Self::record_repair_metric(&report.domain, issue.issue_type, "skipped");
        false
    }

    /// Applies the surviving deletion candidates under retention coordination.
    ///
    /// Builds the fail-closed protection set before the first delete; any
    /// inventory error aborts the pass with nothing deleted. Every candidate
    /// is additionally gated on retention-pin protection and a minimum object
    /// age; age fails closed when it cannot be established.
    ///
    /// Individual delete failures are counted, not fatal (see the loop below).
    #[allow(clippy::cognitive_complexity)]
    async fn repair_deletions_coordinated(
        &self,
        report_domain: &str,
        deletions: &[&ReconciliationIssue],
        epoch: &mut RetentionMutationEpoch,
        result: &mut RepairResult,
    ) -> Result<()> {
        let protection = gc::load_protection_set(&self.storage, Utc::now()).await?;
        let min_age_cutoff = Utc::now() - self.min_age_before_delete;

        for issue in deletions {
            if protection.protects_object(&issue.path) {
                tracing::warn!(
                    path = %issue.path,
                    domain = %report_domain,
                    "skipping repair delete for retention-protected path"
                );
                result.skipped_count += 1;
                Self::record_repair_metric(report_domain, issue.issue_type, "skipped");
                continue;
            }

            let Some(meta) = self.storage.head_raw(&issue.path).await? else {
                // Already gone; nothing to repair.
                result.skipped_count += 1;
                Self::record_repair_metric(report_domain, issue.issue_type, "skipped");
                continue;
            };
            let Some(last_modified) = meta.last_modified else {
                tracing::warn!(
                    path = %issue.path,
                    domain = %report_domain,
                    "skipping repair delete because object age cannot be established"
                );
                result.skipped_count += 1;
                Self::record_repair_metric(report_domain, issue.issue_type, "skipped");
                continue;
            };
            if last_modified >= min_age_cutoff {
                tracing::debug!(
                    path = %issue.path,
                    domain = %report_domain,
                    last_modified = %last_modified,
                    "skipping repair delete for object younger than the minimum age"
                );
                result.skipped_count += 1;
                Self::record_repair_metric(report_domain, issue.issue_type, "skipped");
                continue;
            }

            // A per-object delete failure is counted and the pass continues.
            // Remaining candidates can be processed, but the uncertainty marker
            // prevents settlement until operator recovery resolves remote work.
            // Protection, lock, and epoch errors above fail the pass closed.
            match epoch.delete(&issue.path).await {
                Ok(()) => {
                    result.repaired_count += 1;
                    Self::record_repair_metric(report_domain, issue.issue_type, "repaired");
                }
                Err(error) => {
                    tracing::error!(
                        path = %issue.path,
                        domain = %report_domain,
                        error = %error,
                        metric = "arco_reconciler_repair_delete_failed_total",
                        "failed to delete unversioned orphan; continuing with the remaining candidates"
                    );
                    result.failed_count += 1;
                    Self::record_repair_metric(report_domain, issue.issue_type, "failed");
                }
            }
        }

        Ok(())
    }

    fn record_repair_metric(report_domain: &str, issue_type: IssueType, outcome: &'static str) {
        if let Some(domain) = Self::parse_domain(report_domain) {
            crate::metrics::record_reconciler_repair(domain, issue_type.as_str(), outcome);
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn load_expected_paths(
        &self,
        domain: CatalogDomain,
    ) -> Result<Option<(u64, Vec<String>, String)>> {
        match domain {
            CatalogDomain::Catalog => {
                let Some(CurrentPointerHead { manifest, .. }) = self
                    .current_pointer_head_manifest::<CatalogDomainManifest>(domain)
                    .await?
                else {
                    return Ok(None);
                };

                let version = manifest.snapshot_version;
                let expected = expected_from_snapshot_info(manifest.snapshot.as_ref());

                let expected = if !expected.is_empty() {
                    expected
                } else if version == 0 {
                    Vec::new()
                } else {
                    vec![
                        CatalogPaths::snapshot_file(
                            CatalogDomain::Catalog,
                            version,
                            "namespaces.parquet",
                        ),
                        CatalogPaths::snapshot_file(
                            CatalogDomain::Catalog,
                            version,
                            "tables.parquet",
                        ),
                        CatalogPaths::snapshot_file(
                            CatalogDomain::Catalog,
                            version,
                            "columns.parquet",
                        ),
                    ]
                };

                let snapshot_prefix = format!("snapshots/{}/", domain.as_str());
                Ok(Some((version, expected, snapshot_prefix)))
            }
            CatalogDomain::Lineage => {
                let Some(CurrentPointerHead { manifest, .. }) = self
                    .current_pointer_head_manifest::<LineageManifest>(domain)
                    .await?
                else {
                    return Ok(None);
                };

                let version = manifest.snapshot_version;
                let expected = expected_from_snapshot_info(manifest.snapshot.as_ref());

                let expected = if !expected.is_empty() {
                    expected
                } else if version == 0 {
                    Vec::new()
                } else {
                    vec![CatalogPaths::snapshot_file(
                        CatalogDomain::Lineage,
                        version,
                        "lineage_edges.parquet",
                    )]
                };

                let snapshot_prefix = format!("snapshots/{}/", domain.as_str());
                Ok(Some((version, expected, snapshot_prefix)))
            }
            CatalogDomain::Executions => {
                let Some(mut root) = self
                    .get_json::<RootManifest>(CatalogPaths::ROOT_MANIFEST)
                    .await?
                else {
                    return Ok(None);
                };
                root.normalize_paths();
                let domain_path = root.executions_manifest_path;
                let Some(manifest) = self.get_json::<ExecutionsManifest>(&domain_path).await?
                else {
                    return Ok(None);
                };

                let version = manifest.snapshot_version;
                let mut expected = Vec::new();

                // Tier-2 invariants: checkpoint is required; snapshot_path is the visibility gate.
                expected.push(manifest.checkpoint_path);
                if let Some(snapshot) = manifest.snapshot_path {
                    expected.push(snapshot);
                }

                let snapshot_prefix = CatalogPaths::state_dir(CatalogDomain::Executions);
                Ok(Some((version, expected, snapshot_prefix)))
            }
            CatalogDomain::Search => {
                let Some(CurrentPointerHead { manifest, .. }) = self
                    .current_pointer_head_manifest::<crate::manifest::SearchManifest>(domain)
                    .await?
                else {
                    return Ok(None);
                };

                let version = manifest.snapshot_version;
                let expected = expected_from_snapshot_info(manifest.snapshot.as_ref());

                let expected = if !expected.is_empty() {
                    expected
                } else if version == 0 {
                    Vec::new()
                } else {
                    vec![CatalogPaths::snapshot_file(
                        CatalogDomain::Search,
                        version,
                        "token_postings.parquet",
                    )]
                };

                let snapshot_prefix = format!("snapshots/{}/", domain.as_str());
                Ok(Some((version, expected, snapshot_prefix)))
            }
        }
    }

    fn head_locator_path(domain: CatalogDomain) -> String {
        match domain {
            CatalogDomain::Executions => CatalogPaths::domain_manifest(domain),
            CatalogDomain::Catalog | CatalogDomain::Lineage | CatalogDomain::Search => {
                CatalogPaths::domain_manifest_pointer(domain)
            }
        }
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>> {
        let bytes = match self.storage.get_raw(path).await {
            Ok(b) => b,
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                return Ok(None);
            }
            Err(e) => return Err(CatalogError::from(e)),
        };

        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| CatalogError::Serialization {
                message: format!("failed to parse JSON at '{path}': {e}"),
            })
    }

    async fn current_pointer_head_manifest<T>(
        &self,
        domain: CatalogDomain,
    ) -> Result<Option<CurrentPointerHead<T>>>
    where
        T: DeserializeOwned,
    {
        let pointer_path = CatalogPaths::domain_manifest_pointer(domain);
        let Some(_) = self.storage.head_raw(&pointer_path).await? else {
            return Ok(None);
        };

        let pointer_bytes = self.storage.get_raw(&pointer_path).await?;
        let pointer: DomainManifestPointer =
            serde_json::from_slice(&pointer_bytes).map_err(|e| CatalogError::Serialization {
                message: format!("failed to parse JSON at '{pointer_path}': {e}"),
            })?;
        if self
            .storage
            .head_raw(&pointer.manifest_path)
            .await?
            .is_none()
        {
            return Ok(None);
        }

        let bytes = self.storage.get_raw(&pointer.manifest_path).await?;
        let manifest = serde_json::from_slice(&bytes).map_err(|e| CatalogError::Serialization {
            message: format!("failed to parse JSON at '{}': {e}", pointer.manifest_path),
        })?;
        Ok(Some(CurrentPointerHead { manifest }))
    }

    async fn list_files(&self, prefix: &str) -> Result<Vec<String>> {
        let paths = self.storage.list(prefix).await?;
        Ok(paths.into_iter().map(|p| p.to_string()).collect())
    }

    fn parse_domain(value: &str) -> Option<CatalogDomain> {
        match value {
            "catalog" | "core" => Some(CatalogDomain::Catalog),
            "lineage" => Some(CatalogDomain::Lineage),
            "executions" => Some(CatalogDomain::Executions),
            "search" | "governance" => Some(CatalogDomain::Search),
            _ => None,
        }
    }

    /// Attempts to extract a snapshot version number from a scope-relative path.
    ///
    /// Supports:
    /// - Tier-1 snapshots: `.../v{N}/...`
    /// - Tier-2 state snapshots: `.../snapshot_v{N}_{ulid}.parquet`
    fn extract_snapshot_version(path: &str) -> Option<u64> {
        for segment in path.split('/') {
            if let Some(v) = segment.strip_prefix('v')
                && let Ok(n) = v.parse::<u64>()
            {
                return Some(n);
            }

            if let Some(rest) = segment.strip_prefix("snapshot_v")
                && let Some((num, _)) = rest.split_once('_')
                && let Ok(n) = num.parse::<u64>()
            {
                return Some(n);
            }
        }
        None
    }
}

fn join_snapshot_path(dir: &str, file: &str) -> String {
    if dir.ends_with('/') {
        format!("{dir}{file}")
    } else {
        format!("{dir}/{file}")
    }
}

fn expected_from_snapshot_info(info: Option<&crate::manifest::SnapshotInfo>) -> Vec<String> {
    let Some(info) = info else {
        return Vec::new();
    };
    info.files
        .iter()
        .map(|f| join_snapshot_path(&info.path, &f.path))
        .collect()
}

/// Result of a repair operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepairResult {
    /// Domain that was repaired.
    pub domain: String,

    /// When the repair was performed.
    pub repaired_at: DateTime<Utc>,

    /// Number of issues successfully repaired.
    pub repaired_count: usize,

    /// Number of issues skipped (not repairable).
    pub skipped_count: usize,

    /// Number of repair attempts that failed.
    pub failed_count: usize,
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::future_not_send, clippy::similar_names, clippy::too_many_lines)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::gc::reachability::sha256_digest;
    use crate::manifest::DomainManifestPointer;
    use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
    use crate::state_store::{PersistedAuthorityKind, PersistedAuthorityReference, StateScope};
    use crate::workspace_snapshot::{
        DomainAuthorityReference, DomainEventArchive, RequiredObject, RequiredObjectKind,
        RetentionPinLatest, RetentionPinRevision, RetentionTarget, WorkspaceScope,
        WorkspaceSnapshot, encode_retention_pin_latest, encode_retention_pin_revision,
        encode_workspace_snapshot, retention_pin_latest_path, retention_pin_revision_path,
        snapshot_record_path,
    };
    use arco_core::storage::{
        ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
    };
    use bytes::Bytes;
    use chrono::Utc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TEST_SNAPSHOT_ID: &str = "snap_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TEST_PIN_ID: &str = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAY";

    fn reconciler_without_minimum_age(storage: ScopedStorage) -> Reconciler {
        Reconciler::new(storage).with_min_age_before_delete(Duration::zero())
    }

    async fn write_json<T: Serialize>(
        storage: &ScopedStorage,
        path: &str,
        value: &T,
        precondition: WritePrecondition,
    ) {
        storage
            .put_raw(
                path,
                Bytes::from(serde_json::to_vec(value).expect("serialize json")),
                precondition,
            )
            .await
            .expect("write json");
    }

    #[test]
    fn extract_snapshot_version_parses_tier1_and_tier2() {
        assert_eq!(
            Reconciler::extract_snapshot_version("snapshots/catalog/v1/tables.parquet"),
            Some(1)
        );
        assert_eq!(
            Reconciler::extract_snapshot_version("state/executions/snapshot_v42_01J123.parquet"),
            Some(42)
        );
        assert_eq!(
            Reconciler::extract_snapshot_version("snapshots/catalog/invalid/file.parquet"),
            None
        );
    }

    #[tokio::test]
    async fn check_uses_scope_relative_paths_and_joins_snapshot_files() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").unwrap();

        // Root manifest
        let root = RootManifest::new();
        storage
            .put_raw(
                CatalogPaths::ROOT_MANIFEST,
                Bytes::from(serde_json::to_vec(&root).unwrap()),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        // Catalog domain manifest with snapshot metadata
        let snapshot_path = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 1);
        let mut snapshot = crate::manifest::SnapshotInfo::new(1, snapshot_path.clone());
        snapshot.add_file(crate::manifest::SnapshotFile {
            path: "a.parquet".to_string(),
            checksum_sha256: "00".repeat(32),
            byte_size: 1,
            row_count: 0,
            position_range: None,
        });
        snapshot.add_file(crate::manifest::SnapshotFile {
            path: "c.parquet".to_string(),
            checksum_sha256: "11".repeat(32),
            byte_size: 1,
            row_count: 0,
            position_range: None,
        });

        let manifest = CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(1),
            epoch: 0,
            previous_manifest_path: Some("manifests/catalog/00000000000000000000.json".to_string()),
            writer_session_id: Some("reconciler-test".to_string()),
            snapshot_version: 1,
            snapshot_path: snapshot_path.clone(),
            snapshot: Some(snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: None,
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        };
        let manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &manifest.manifest_id);
        storage
            .put_raw(
                &manifest_path,
                Bytes::from(serde_json::to_vec(&manifest).unwrap()),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        storage
            .put_raw(
                &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
                Bytes::from(
                    serde_json::to_vec(&DomainManifestPointer {
                        manifest_id: manifest.manifest_id.clone(),
                        manifest_path,
                        epoch: 0,
                        parent_pointer_hash: None,
                        updated_at: Utc::now(),
                    })
                    .expect("serialize pointer"),
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        // Only write a.parquet, leave c.parquet missing.
        storage
            .put_raw(
                &CatalogPaths::snapshot_file(CatalogDomain::Catalog, 1, "a.parquet"),
                Bytes::from_static(b"x"),
                WritePrecondition::None,
            )
            .await
            .unwrap();

        let superseded = CatalogPaths::snapshot_file(CatalogDomain::Catalog, 0, "b.parquet");
        let abandoned = "snapshots/catalog/v1/attempts/abandoned/b.parquet";
        for path in [superseded.as_str(), abandoned] {
            storage
                .put_raw(path, Bytes::from_static(b"x"), WritePrecondition::None)
                .await
                .unwrap();
        }

        let reconciler = Reconciler::new(storage);
        let report = reconciler.check(CatalogDomain::Catalog).await.unwrap();

        assert!(report.has_issues());
        assert_eq!(report.issues_of_type(IssueType::MissingSnapshot).len(), 1);
        for (issue_type, path) in [
            (IssueType::OldSnapshotVersion, superseded.as_str()),
            (IssueType::OrphanedSnapshot, abandoned),
        ] {
            let issues = report.issues_of_type(issue_type);
            assert!(
                matches!(issues.as_slice(), [issue] if issue.path == path && !issue.repairable)
            );
        }

        // Paths in the report are scope-relative (no tenant/workspace prefix).
        for issue in &report.issues {
            assert!(
                !issue.path.starts_with("tenant="),
                "issue path must be scope-relative"
            );
        }
    }

    #[tokio::test]
    async fn check_prefers_pointer_manifest_over_legacy_manifest() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");

        let mut root = RootManifest::new();
        root.normalize_paths();
        storage
            .put_raw(
                CatalogPaths::ROOT_MANIFEST,
                Bytes::from(serde_json::to_vec(&root).expect("serialize root")),
                WritePrecondition::None,
            )
            .await
            .expect("write root");

        let mut legacy_snapshot = crate::manifest::SnapshotInfo::new(
            1,
            CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 1),
        );
        legacy_snapshot.add_file(crate::manifest::SnapshotFile {
            path: "legacy.parquet".to_string(),
            checksum_sha256: "00".repeat(32),
            byte_size: 1,
            row_count: 0,
            position_range: None,
        });
        let legacy = CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(1),
            epoch: 1,
            previous_manifest_path: Some("manifests/catalog/00000000000000000000.json".to_string()),
            writer_session_id: Some("legacy-session".to_string()),
            snapshot_version: 1,
            snapshot_path: CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 1),
            snapshot: Some(legacy_snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(1),
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                &CatalogPaths::domain_manifest(CatalogDomain::Catalog),
                Bytes::from(serde_json::to_vec(&legacy).expect("serialize legacy")),
                WritePrecondition::None,
            )
            .await
            .expect("write legacy");

        let pointed_manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, "00000000000000000002");
        let mut pointed_snapshot = crate::manifest::SnapshotInfo::new(
            2,
            CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 2),
        );
        pointed_snapshot.add_file(crate::manifest::SnapshotFile {
            path: "current.parquet".to_string(),
            checksum_sha256: "11".repeat(32),
            byte_size: 1,
            row_count: 0,
            position_range: None,
        });
        let pointed = CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(2),
            epoch: 2,
            previous_manifest_path: Some("manifests/catalog/00000000000000000001.json".to_string()),
            writer_session_id: Some("pointer-session".to_string()),
            snapshot_version: 2,
            snapshot_path: CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 2),
            snapshot: Some(pointed_snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(2),
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                &pointed_manifest_path,
                Bytes::from(serde_json::to_vec(&pointed).expect("serialize pointed")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write pointed");

        let pointer = DomainManifestPointer {
            manifest_id: "00000000000000000002".to_string(),
            manifest_path: pointed_manifest_path,
            epoch: 2,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::None,
            )
            .await
            .expect("write pointer");

        storage
            .put_raw(
                &CatalogPaths::snapshot_file(CatalogDomain::Catalog, 2, "current.parquet"),
                Bytes::from_static(b"ok"),
                WritePrecondition::None,
            )
            .await
            .expect("write pointed file");

        let reconciler = Reconciler::new(storage);
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check");

        assert_eq!(report.manifest_snapshot_version, 2);
        assert!(
            report
                .issues_of_type(IssueType::StaleCurrentHeadLegacyMirror)
                .is_empty()
        );
        assert!(
            report
                .issues_of_type(IssueType::MissingCurrentHeadCommitRecord)
                .is_empty()
        );
        assert!(
            report
                .issues
                .iter()
                .all(|issue| !issue.path.contains("/v2/current.parquet")),
            "current pointer-targeted snapshot file must not be flagged"
        );
    }

    #[tokio::test]
    async fn repair_skips_pointer_targeted_snapshot_paths() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");

        let mut root = RootManifest::new();
        root.normalize_paths();
        storage
            .put_raw(
                CatalogPaths::ROOT_MANIFEST,
                Bytes::from(serde_json::to_vec(&root).expect("serialize root")),
                WritePrecondition::None,
            )
            .await
            .expect("write root");

        let pointed_manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, "00000000000000000002");
        let mut pointed_snapshot = crate::manifest::SnapshotInfo::new(
            2,
            CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 2),
        );
        pointed_snapshot.add_file(crate::manifest::SnapshotFile {
            path: "current.parquet".to_string(),
            checksum_sha256: "22".repeat(32),
            byte_size: 1,
            row_count: 0,
            position_range: None,
        });
        let pointed = CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(2),
            epoch: 2,
            previous_manifest_path: Some("manifests/catalog/00000000000000000001.json".to_string()),
            writer_session_id: Some("pointer-session".to_string()),
            snapshot_version: 2,
            snapshot_path: CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 2),
            snapshot: Some(pointed_snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(2),
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                &pointed_manifest_path,
                Bytes::from(serde_json::to_vec(&pointed).expect("serialize pointed")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write pointed");

        let pointer = DomainManifestPointer {
            manifest_id: "00000000000000000002".to_string(),
            manifest_path: pointed_manifest_path,
            epoch: 2,
            parent_pointer_hash: None,
            updated_at: Utc::now(),
        };
        storage
            .put_raw(
                &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
                Bytes::from(serde_json::to_vec(&pointer).expect("serialize pointer")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write pointer");

        let protected_file =
            CatalogPaths::snapshot_file(CatalogDomain::Catalog, 2, "current.parquet");
        storage
            .put_raw(
                &protected_file,
                Bytes::from_static(b"ok"),
                WritePrecondition::None,
            )
            .await
            .expect("write protected file");

        let report = ReconciliationReport {
            domain: CatalogDomain::Catalog.as_str().to_string(),
            checked_at: Utc::now(),
            manifest_snapshot_version: 2,
            manifest_snapshot_count: 1,
            storage_snapshot_count: 1,
            ledger_event_count: 0,
            issues: vec![ReconciliationIssue {
                issue_type: IssueType::OrphanedSnapshot,
                path: protected_file.clone(),
                description: "stale report".to_string(),
                severity: Severity::Warning,
                repairable: true,
            }],
        };

        let reconciler = Reconciler::new(storage.clone());
        let result = reconciler.repair(&report).await.expect("repair");

        assert_eq!(result.repaired_count, 0);
        assert_eq!(result.skipped_count, 1);
        storage
            .get_raw(&protected_file)
            .await
            .expect("protected file must remain");
    }

    #[tokio::test]
    async fn repair_skips_snapshot_versions_newer_than_visible_manifest() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");

        let pointed_manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, "00000000000000000002");
        let mut pointed_snapshot = crate::manifest::SnapshotInfo::new(
            2,
            CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 2),
        );
        pointed_snapshot.add_file(crate::manifest::SnapshotFile {
            path: "current.parquet".to_string(),
            checksum_sha256: "22".repeat(32),
            byte_size: 1,
            row_count: 0,
            position_range: None,
        });
        let pointed = CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(2),
            epoch: 2,
            previous_manifest_path: Some("manifests/catalog/00000000000000000001.json".to_string()),
            writer_session_id: Some("pointer-session".to_string()),
            snapshot_version: 2,
            snapshot_path: CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 2),
            snapshot: Some(pointed_snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(2),
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        };
        write_json(
            &storage,
            &pointed_manifest_path,
            &pointed,
            WritePrecondition::DoesNotExist,
        )
        .await;
        write_json(
            &storage,
            &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
            &DomainManifestPointer {
                manifest_id: "00000000000000000002".to_string(),
                manifest_path: pointed_manifest_path,
                epoch: 2,
                parent_pointer_hash: None,
                updated_at: Utc::now(),
            },
            WritePrecondition::DoesNotExist,
        )
        .await;

        let in_flight_file =
            CatalogPaths::snapshot_file(CatalogDomain::Catalog, 3, "tables.parquet");
        storage
            .put_raw(
                &in_flight_file,
                Bytes::from_static(b"in-flight snapshot bytes"),
                WritePrecondition::None,
            )
            .await
            .expect("write in-flight file");
        let report = ReconciliationReport {
            domain: CatalogDomain::Catalog.as_str().to_string(),
            checked_at: Utc::now(),
            manifest_snapshot_version: 2,
            manifest_snapshot_count: 1,
            storage_snapshot_count: 2,
            ledger_event_count: 0,
            issues: vec![ReconciliationIssue {
                issue_type: IssueType::OrphanedSnapshot,
                path: in_flight_file.clone(),
                description: "newer snapshot file from an in-flight commit".to_string(),
                severity: Severity::Warning,
                repairable: true,
            }],
        };

        let reconciler = Reconciler::new(storage.clone());
        let result = reconciler.repair(&report).await.expect("repair");

        assert_eq!(result.repaired_count, 0);
        assert_eq!(result.skipped_count, 1);
        storage
            .get_raw(&in_flight_file)
            .await
            .expect("newer snapshot file must remain");
    }

    #[tokio::test]
    async fn repair_with_current_head_scope_skips_generic_cleanup_issues() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");

        let mut root = RootManifest::new();
        root.normalize_paths();
        write_json(
            &storage,
            CatalogPaths::ROOT_MANIFEST,
            &root,
            WritePrecondition::None,
        )
        .await;

        let snapshot_dir = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 1);
        let mut snapshot = crate::manifest::SnapshotInfo::new(1, snapshot_dir);
        snapshot.add_file(crate::manifest::SnapshotFile {
            path: "current.parquet".to_string(),
            checksum_sha256: "aa".repeat(32),
            byte_size: 1,
            row_count: 1,
            position_range: None,
        });

        let manifest = CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(1),
            epoch: 1,
            previous_manifest_path: None,
            writer_session_id: Some("scope-test".to_string()),
            snapshot_version: 1,
            snapshot_path: CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 1),
            snapshot: Some(snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(1),
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        };
        let manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &manifest.manifest_id);
        write_json(
            &storage,
            &manifest_path,
            &manifest,
            WritePrecondition::DoesNotExist,
        )
        .await;
        write_json(
            &storage,
            &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
            &DomainManifestPointer {
                manifest_id: manifest.manifest_id.clone(),
                manifest_path,
                epoch: 1,
                parent_pointer_hash: None,
                updated_at: Utc::now(),
            },
            WritePrecondition::None,
        )
        .await;
        storage
            .put_raw(
                &CatalogPaths::snapshot_file(CatalogDomain::Catalog, 1, "current.parquet"),
                Bytes::from_static(b"current"),
                WritePrecondition::None,
            )
            .await
            .expect("write current snapshot");

        let orphan = seed_unversioned_orphan(&storage, "stale-current-head.parquet").await;
        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check report");
        assert_eq!(
            report.issues_of_type(IssueType::OrphanedSnapshot).len(),
            1,
            "expected a generic cleanup issue in the report"
        );

        let repair = reconciler
            .repair_with_scope(&report, RepairScope::CurrentHeadOnly)
            .await
            .expect("repair with current-head scope");
        assert_eq!(repair.repaired_count, 0);
        assert!(repair.skipped_count >= 1);

        storage
            .get_raw(&orphan)
            .await
            .expect("current-head-only repair must not delete generic cleanup candidates");
    }

    /// Seeds an initialized Tier-1 workspace whose catalog head is v2 and
    /// writes the given files under the superseded v1 snapshot directory.
    async fn seed_current_v2_head_with_old_v1_files(
        storage: &ScopedStorage,
        old_files: &[&str],
    ) -> Vec<String> {
        crate::Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .expect("initialize tier1");

        let pointed_manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, "00000000000000000002");
        let snapshot_dir = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, 2);
        let mut snapshot = crate::manifest::SnapshotInfo::new(2, snapshot_dir.clone());
        snapshot.add_file(crate::manifest::SnapshotFile {
            path: "current.parquet".to_string(),
            checksum_sha256: "22".repeat(32),
            byte_size: 1,
            row_count: 0,
            position_range: None,
        });
        let pointed = CatalogDomainManifest {
            manifest_id: crate::manifest::format_manifest_id(2),
            epoch: 2,
            previous_manifest_path: Some("manifests/catalog/00000000000000000001.json".to_string()),
            writer_session_id: Some("repair-safety-test".to_string()),
            snapshot_version: 2,
            snapshot_path: snapshot_dir,
            snapshot: Some(snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(2),
            commit_ulid: None,
            parent_hash: None,
            updated_at: Utc::now(),
        };
        write_json(
            storage,
            &pointed_manifest_path,
            &pointed,
            WritePrecondition::DoesNotExist,
        )
        .await;
        write_json(
            storage,
            &CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
            &DomainManifestPointer {
                manifest_id: "00000000000000000002".to_string(),
                manifest_path: pointed_manifest_path,
                epoch: 2,
                parent_pointer_hash: None,
                updated_at: Utc::now(),
            },
            WritePrecondition::None,
        )
        .await;
        storage
            .put_raw(
                &CatalogPaths::snapshot_file(CatalogDomain::Catalog, 2, "current.parquet"),
                Bytes::from_static(b"current"),
                WritePrecondition::None,
            )
            .await
            .expect("write current snapshot file");

        let mut old_paths = Vec::new();
        for file in old_files {
            let path = CatalogPaths::snapshot_file(CatalogDomain::Catalog, 1, file);
            storage
                .put_raw(&path, Bytes::from_static(b"old"), WritePrecondition::None)
                .await
                .expect("write old snapshot file");
            old_paths.push(path);
        }
        old_paths
    }

    async fn seed_unversioned_orphan(storage: &ScopedStorage, file: &str) -> String {
        let path = format!("snapshots/catalog/{file}");
        storage
            .put_raw(
                &path,
                Bytes::from_static(b"orphan"),
                WritePrecondition::None,
            )
            .await
            .expect("write unversioned orphan");
        path
    }

    /// Seeds an active retention pin whose snapshot record requires the given
    /// exact object paths, mirroring the GC reachability test fixtures.
    async fn seed_active_pin_over(storage: &ScopedStorage, pinned_paths: &[String]) {
        let created_at = Utc::now() - Duration::hours(1);
        let deadline = Utc::now() + Duration::days(1);
        let digest = format!("sha256:{}", "1".repeat(64));
        let workspace_scope = WorkspaceScope::new(storage.tenant_id(), storage.workspace_id())
            .expect("workspace scope");
        let authority = PersistedAuthorityReference::new(
            "arco-state-control-mvp",
            StateScope::from_authority_scope(storage.scope(), "catalog").expect("state scope"),
            PersistedAuthorityKind::StateToken,
            "manifest-1",
            1,
            "state-store/control-mvp/catalog/manifests/manifest-1.json",
            &digest,
            None,
            None,
            deadline,
        )
        .expect("authority reference");
        let required_objects = pinned_paths
            .iter()
            .map(|path| {
                RequiredObject::new(path, 3, RequiredObjectKind::Other, &digest)
                    .expect("required retained object")
            })
            .collect();
        let snapshot = WorkspaceSnapshot::new(
            TEST_SNAPSHOT_ID,
            TEST_PIN_ID,
            workspace_scope.clone(),
            created_at,
            deadline,
            None,
            vec![
                DomainAuthorityReference::new("catalog", workspace_scope, authority)
                    .expect("domain authority"),
            ],
            vec![],
            vec![DomainEventArchive::empty("catalog").expect("archive")],
            required_objects,
            vec![],
        )
        .expect("snapshot");
        storage
            .put_raw(
                &snapshot_record_path(TEST_SNAPSHOT_ID).expect("snapshot record path"),
                Bytes::from(encode_workspace_snapshot(&snapshot).expect("snapshot bytes")),
                WritePrecondition::None,
            )
            .await
            .expect("write snapshot record");

        let revision = RetentionPinRevision::new(
            TEST_PIN_ID,
            1,
            RetentionTarget::snapshot(TEST_SNAPSHOT_ID).expect("target"),
            created_at,
            deadline,
            None,
        )
        .expect("pin revision");
        let revision_bytes = encode_retention_pin_revision(&revision).expect("revision bytes");
        let revision_digest = sha256_digest(&revision_bytes);
        let revision_path = retention_pin_revision_path(TEST_PIN_ID, 1).expect("pin revision path");
        storage
            .put_raw(
                &revision_path,
                Bytes::from(revision_bytes),
                WritePrecondition::None,
            )
            .await
            .expect("write revision");
        let selector = RetentionPinLatest::new(TEST_PIN_ID, 1, revision_path, revision_digest)
            .expect("selector");
        storage
            .put_raw(
                &retention_pin_latest_path(TEST_PIN_ID).expect("pin latest path"),
                Bytes::from(encode_retention_pin_latest(&selector).expect("selector bytes")),
                WritePrecondition::None,
            )
            .await
            .expect("write selector");
    }

    /// Regression for #343: the pin protects an otherwise eligible orphan,
    /// and deleting the unpinned orphan settles the durable mutation epoch.
    #[tokio::test]
    async fn repair_full_scope_preserves_retention_pinned_paths_and_deletes_aged_unpinned() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let pinned_path = seed_unversioned_orphan(&storage, "pinned.parquet").await;
        let stale_path = seed_unversioned_orphan(&storage, "stale.parquet").await;
        seed_active_pin_over(&storage, std::slice::from_ref(&pinned_path)).await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check");
        assert_eq!(
            report.issues_of_type(IssueType::OrphanedSnapshot).len(),
            2,
            "both orphan files must be flagged"
        );

        let result = reconciler
            .repair_with_scope(&report, RepairScope::Full)
            .await
            .expect("repair");
        assert_eq!(result.repaired_count, 1, "only the unpinned candidate");
        assert!(result.skipped_count >= 1, "the pinned candidate is skipped");
        assert_eq!(result.failed_count, 0);

        storage
            .get_raw(&pinned_path)
            .await
            .expect("retention-pinned path must survive a Full repair pass");
        assert!(
            storage
                .head_raw(&stale_path)
                .await
                .expect("head stale path")
                .is_none(),
            "aged unpinned candidate must be deleted"
        );

        let epoch: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("durable epoch record must exist after a deleting repair"),
        )
        .expect("epoch json");
        assert_eq!(epoch["state"], "IDLE", "epoch must settle after repair");
        assert_eq!(epoch["operation_kind"], "catalog_repair");
    }

    #[tokio::test]
    async fn repair_full_scope_skips_candidates_younger_than_minimum_age() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let stale_path = seed_unversioned_orphan(&storage, "stale.parquet").await;

        let reconciler = Reconciler::new(storage.clone());
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check");
        assert_eq!(report.issues_of_type(IssueType::OrphanedSnapshot).len(), 1);

        let result = reconciler
            .repair_with_scope(&report, RepairScope::Full)
            .await
            .expect("repair");
        assert_eq!(result.repaired_count, 0);
        assert!(result.skipped_count >= 1);

        storage
            .get_raw(&stale_path)
            .await
            .expect("recently written candidate must survive within the minimum age window");
    }

    #[tokio::test]
    async fn supplied_repair_report_cannot_escape_legacy_domain_namespace() {
        for (domain, path) in [
            ("catalog", "control/v1/catalog/manifests/forged.json"),
            ("catalog", "retention/coordination/mutation-epoch.json"),
            ("catalog", "retention/pins/forged/latest.json"),
            ("catalog", "snapshots/lineage/v1/old.parquet"),
            ("catalog", "state/executions/snapshot_v1_old.parquet"),
            ("unknown", "snapshots/catalog/v1/old.parquet"),
            ("catalog", "snapshots/catalog/../lineage/v1/old.parquet"),
        ] {
            let storage =
                ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "prod").unwrap();
            let valid = seed_current_v2_head_with_old_v1_files(&storage, &["valid.parquet"]).await;
            let reconciler =
                Reconciler::new(storage.clone()).with_min_age_before_delete(Duration::zero());
            let mut report = reconciler.check(CatalogDomain::Catalog).await.unwrap();
            report.domain = domain.to_string();
            report.issues.push(ReconciliationIssue {
                issue_type: IssueType::OrphanedSnapshot,
                path: path.to_string(),
                description: "untrusted supplied candidate".to_string(),
                severity: Severity::Warning,
                repairable: true,
            });
            assert!(
                reconciler
                    .repair_with_scope(&report, RepairScope::Full)
                    .await
                    .is_err(),
                "must reject {domain}: {path}"
            );
            for path in valid {
                assert!(
                    storage.head_raw(&path).await.unwrap().is_some(),
                    "validate entire report before first delete"
                );
            }
        }
    }

    /// Records delete attempts and can fail them for one path suffix.
    #[derive(Debug)]
    struct RecordingDeleteBackend {
        inner: MemoryBackend,
        failing_path: Option<&'static str>,
        delete_calls: AtomicUsize,
    }

    impl RecordingDeleteBackend {
        fn new(failing_path: Option<&'static str>) -> Self {
            Self {
                inner: MemoryBackend::new(),
                failing_path,
                delete_calls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl StorageBackend for RecordingDeleteBackend {
        fn has_non_reusable_version_cas(&self) -> bool {
            self.inner.has_non_reusable_version_cas()
        }

        async fn get_bounded_with_meta(
            &self,
            path: &str,
            max_bytes: usize,
        ) -> arco_core::Result<(Bytes, ObjectMeta)> {
            self.inner.get_bounded_with_meta(path, max_bytes).await
        }

        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.delete_calls.fetch_add(1, Ordering::Relaxed);
            if self
                .failing_path
                .is_some_and(|suffix| path.ends_with(suffix))
            {
                return Err(arco_core::Error::Storage {
                    message: format!("injected delete failure for {path}"),
                    source: None,
                });
            }
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn list_page(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            limit: usize,
        ) -> arco_core::Result<ListPage> {
            self.inner.list_page(prefix, start_after, limit).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: std::time::Duration,
        ) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[cfg(feature = "test-utils")]
    async fn seed_maintenance_descriptor(storage: &ScopedStorage) -> String {
        use crate::{
            ControlMvpStateStore, DurableAuthorityBinding, DurableMaintenanceWorker, TxnOptions,
        };

        let scope = StateScope::new(storage.tenant_id(), storage.workspace_id(), "catalog");
        ControlMvpStateStore::new(storage.clone(), scope.clone())
            .expect("control store")
            .begin_control_txn(TxnOptions::default())
            .await
            .expect("begin control transaction")
            .commit()
            .await
            .expect("publish control head");
        let worker = DurableMaintenanceWorker::new(
            storage.clone(),
            scope,
            DurableAuthorityBinding::new([9; 32]),
        )
        .expect("maintenance worker");
        let now = Utc::now();
        let plan = worker
            .test_prepare_forced_at(now)
            .await
            .expect("prepare maintenance")
            .expect("maintenance plan");
        worker
            .start_at(&plan, now)
            .await
            .expect("publish maintenance pin");

        format!(
            "control/v1/domains/catalog/maintenance/{}/descriptor.json",
            plan.job_id().as_str()
        )
    }

    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn repair_full_scope_rejects_corrupt_protection_before_any_delete() {
        let backend = Arc::new(RecordingDeleteBackend::new(None));
        let storage = ScopedStorage::new(backend.clone(), "acme", "prod").expect("storage");
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let orphan = "snapshots/catalog/orphan.parquet";
        storage
            .put_raw(
                orphan,
                Bytes::from_static(b"orphan"),
                WritePrecondition::None,
            )
            .await
            .expect("write orphan");
        seed_active_pin_over(&storage, &[]).await;

        let descriptor = seed_maintenance_descriptor(&storage).await;
        let revision_path = retention_pin_revision_path(TEST_PIN_ID, 1).expect("revision path");
        let selector_path = retention_pin_latest_path(TEST_PIN_ID).expect("selector path");
        let bad_selector = RetentionPinLatest::new(
            TEST_PIN_ID,
            1,
            revision_path.clone(),
            format!("sha256:{}", "f".repeat(64)),
        )
        .expect("selector shape");
        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check");
        let orphans = report.issues_of_type(IssueType::OrphanedSnapshot);
        assert_eq!(orphans.len(), 1);
        assert_eq!(orphans[0].path, orphan);
        backend.delete_calls.store(0, Ordering::Relaxed);

        for (path, corruption, expected_error) in [
            (
                revision_path,
                Bytes::from_static(b"{"),
                "failed to deserialize retention pin revision",
            ),
            (
                selector_path,
                Bytes::from(encode_retention_pin_latest(&bad_selector).expect("selector bytes")),
                "latest pin selector revision checksum is corrupt",
            ),
            (
                descriptor,
                Bytes::from_static(b"corrupt"),
                "maintenance GC descriptor mismatch",
            ),
        ] {
            let valid = storage.get_raw(&path).await.expect("valid evidence");
            storage
                .put_raw(&path, corruption, WritePrecondition::None)
                .await
                .expect("corrupt evidence");
            let error = reconciler
                .repair_with_scope(&report, RepairScope::Full)
                .await
                .expect_err("repair must reject corrupt protection evidence");
            assert!(
                error.to_string().contains(expected_error),
                "{path}: {error}"
            );
            assert_eq!(backend.delete_calls.load(Ordering::Relaxed), 0, "{path}");
            assert!(
                storage
                    .head_raw(orphan)
                    .await
                    .expect("head orphan")
                    .is_some()
            );
            storage
                .put_raw(&path, valid, WritePrecondition::None)
                .await
                .expect("restore valid evidence");
        }

        let result = reconciler
            .repair_with_scope(&report, RepairScope::Full)
            .await
            .expect("valid evidence permits repair");
        assert_eq!(result.repaired_count, 1);
        assert_eq!(backend.delete_calls.load(Ordering::Relaxed), 1);
        assert!(
            storage
                .head_raw(orphan)
                .await
                .expect("head orphan")
                .is_none()
        );
    }

    /// Continue the pass, but preserve exclusion after an ambiguous legacy DELETE.
    #[tokio::test]
    async fn repair_continues_after_failed_delete_but_retains_uncertain_epoch() {
        let backend = Arc::new(RecordingDeleteBackend::new(Some("undeletable.parquet")));
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let undeletable = seed_unversioned_orphan(&storage, "undeletable.parquet").await;
        let deletable = seed_unversioned_orphan(&storage, "deletable.parquet").await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check");
        reconciler
            .repair_with_scope(&report, RepairScope::Full)
            .await
            .expect_err("uncertain legacy DELETE must prevent settlement");

        storage
            .get_raw(&undeletable)
            .await
            .expect("the object whose delete failed is still present");
        assert!(
            storage
                .head_raw(&deletable)
                .await
                .expect("head deletable")
                .is_none(),
            "repairs after the failure must still proceed"
        );

        let epoch: serde_json::Value = serde_json::from_slice(
            &storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .expect("durable epoch record"),
        )
        .expect("epoch json");
        assert_eq!(
            epoch["state"], "IN_FLIGHT",
            "an unresolved legacy DELETE must retain workspace exclusion"
        );

        let retry_report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("retry check");
        reconciler
            .repair_with_scope(&retry_report, RepairScope::Full)
            .await
            .expect_err("repair retry must not bypass an unresolved legacy DELETE");
    }

    /// A holder that dies between claiming the durable epoch and settling it
    /// blocks every coordinated operation. The operator recovery path settles
    /// the stale record after the lease proves the holder is gone so
    /// repair can proceed.
    #[tokio::test]
    async fn operator_recovery_unblocks_repair_after_a_dead_holder() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let stale_path = seed_unversioned_orphan(&storage, "stale.parquet").await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        // A holder claims the epoch and dies: the handle goes away without
        // settling, exactly as a process crash leaves the durable record.
        let mut guard = DistributedLock::new(
            Arc::new(RootStorage::from(storage.clone())),
            RETENTION_GC_LOCK_PATH,
        )
        .acquire(RETENTION_GC_LOCK_TTL, 1)
        .await
        .expect("retention lock");
        let _dead_holder_epoch = RetentionMutationEpoch::claim(
            RootStorage::from(storage.clone()),
            &mut guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            TEST_SNAPSHOT_ID,
        )
        .await
        .expect("claim epoch");
        guard.release().await.expect("release retention lock");

        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check");
        assert!(
            reconciler
                .repair_with_scope(&report, RepairScope::Full)
                .await
                .is_err(),
            "repair must fail closed until the stale epoch is settled"
        );

        let recovered = crate::retention_coordination::recover_stale_retention_epoch(
            &RootStorage::from(storage.clone()),
            "holder dead; no publication mutations were issued in incident 4711",
        )
        .await
        .expect("recovery")
        .expect("the stale in-flight epoch must be reported");
        assert_eq!(
            recovered.operation_kind,
            RetentionMutationKind::WorkspaceSnapshotFinalize
        );
        assert!(recovered.operator_override);

        let result = reconciler
            .repair_with_scope(&report, RepairScope::Full)
            .await
            .expect("repair must succeed after recovery");
        assert_eq!(result.repaired_count, 1);
        assert!(
            storage
                .head_raw(&stale_path)
                .await
                .expect("head stale path")
                .is_none()
        );
    }

    /// Regression for #343: a Full repair pass fails closed while a foreign
    /// retention mutation epoch is in flight, deleting nothing.
    #[tokio::test]
    async fn repair_full_scope_fails_closed_while_a_retention_epoch_is_in_flight() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "acme", "prod").expect("storage");
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let stale_path = seed_unversioned_orphan(&storage, "stale.parquet").await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        // Leave a foreign epoch in flight (a crashed snapshot finalize).
        let mut guard = DistributedLock::new(
            Arc::new(RootStorage::from(storage.clone())),
            RETENTION_GC_LOCK_PATH,
        )
        .acquire(RETENTION_GC_LOCK_TTL, 1)
        .await
        .expect("retention lock");
        let _in_flight = RetentionMutationEpoch::claim(
            RootStorage::from(storage.clone()),
            &mut guard,
            RetentionMutationKind::WorkspaceSnapshotFinalize,
            TEST_SNAPSHOT_ID,
        )
        .await
        .expect("claim foreign epoch");
        guard.release().await.expect("release retention lock");

        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler
            .check(CatalogDomain::Catalog)
            .await
            .expect("check");
        assert!(
            reconciler
                .repair_with_scope(&report, RepairScope::Full)
                .await
                .is_err(),
            "repair must fail closed while a foreign retention epoch is in flight"
        );
        storage
            .get_raw(&stale_path)
            .await
            .expect("no candidate may be deleted while a foreign epoch is in flight");
    }

    /// Repair reads the hold set after its claim and before its first delete.
    #[tokio::test]
    async fn repair_sees_a_hold_that_arrives_after_its_report() {
        use crate::managed_delta_holds::tests::workspace::{Probe, enrolled_r2, root_vector};

        let (backend, storage) = Probe::workspace();
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let stale = seed_unversioned_orphan(&storage, "stale.parquet").await;
        enrolled_r2(root_vector("01-genesis.json"))
            .install(&storage)
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler.check(CatalogDomain::Catalog).await.unwrap();

        let next = enrolled_r2(root_vector("03-renewed.json"));
        next.install(&storage).await;
        backend.take();
        let result = reconciler
            .repair_with_scope(&report, RepairScope::Full)
            .await
            .unwrap();
        assert_eq!(result.repaired_count, 1);
        let requests = backend.take();
        let at = |wanted: &str| {
            let position = requests.iter().position(|request| request == wanted);
            position.unwrap_or_else(|| panic!("{wanted} is missing from {requests:?}"))
        };
        let delete = requests
            .iter()
            .position(|request| request.starts_with("DELETE ") && request.ends_with(&stale))
            .expect("deleted");
        assert!(at("PUT epoch") < at("HEAD enrollment"));
        assert!(at("GET root") < delete);
        let root = storage
            .get_raw(crate::managed_delta_holds::HOLD_SET_PATH)
            .await
            .unwrap();
        assert_eq!(Some(root.to_vec()), next.root);
    }

    #[tokio::test]
    async fn repair_deletes_nothing_in_any_block_state() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        let stale = seed_unversioned_orphan(&storage, "stale.parquet").await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let reconciler = reconciler_without_minimum_age(storage.clone());
        let report = reconciler.check(CatalogDomain::Catalog).await.unwrap();
        for state in crate::managed_delta_holds::tests::workspace::block_states() {
            state.install(&storage).await;
            let Err(error) = reconciler
                .repair_with_scope(&report, RepairScope::Full)
                .await
            else {
                panic!("{}: repaired", state.name);
            };
            // These rows have an epoch that the claim accepts.
            if [2, 11, 12].contains(&state.row) {
                let error = error.to_string();
                assert!(error.contains(state.refusal), "{}: {error}", state.name);
            }
            let kept = storage.head_raw(&stale).await.unwrap();
            assert!(kept.is_some(), "{}: deleted", state.name);
        }
    }

    #[tokio::test]
    async fn repair_deletes_nothing_and_keeps_an_oversized_epoch() {
        use crate::managed_delta_holds::tests::workspace::{plain_of_size, put};
        use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;
        use crate::workspace_io_budget::EPOCH_BYTES;

        for (size, accepted) in [(EPOCH_BYTES, true), (EPOCH_BYTES + 1, false)] {
            let storage =
                ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
            seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
            let stale = seed_unversioned_orphan(&storage, "stale.parquet").await;
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let reconciler = reconciler_without_minimum_age(storage.clone());
            let report = reconciler.check(CatalogDomain::Catalog).await.unwrap();
            let epoch = plain_of_size(7, false, size);
            put(&storage, RETENTION_MUTATION_EPOCH_PATH, epoch.clone()).await;
            for pass in 1..=2 {
                let repaired = reconciler
                    .repair_with_scope(&report, RepairScope::Full)
                    .await;
                assert_eq!(repaired.is_ok(), accepted, "{size} bytes, pass {pass}");
                let kept = storage.head_raw(&stale).await.unwrap().is_some();
                assert_eq!(kept, !accepted, "{size} bytes, pass {pass}");
                let stored = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await;
                assert_eq!(stored.unwrap() == epoch, !accepted, "{size}, pass {pass}");
            }
        }
    }

    /// A repair with nothing to delete reports success only when the hold state is sound.
    #[tokio::test]
    async fn repair_without_a_deletion_still_stops_at_a_block_state() {
        use crate::managed_delta_holds::tests::workspace::{
            block_states, enrolled, never_enrolled, root_vector,
        };
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        seed_current_v2_head_with_old_v1_files(&storage, &[]).await;
        seed_unversioned_orphan(&storage, "stale.parquet").await;
        let reconciler = reconciler_without_minimum_age(storage.clone());
        let filtered = {
            let mut report = reconciler.check(CatalogDomain::Catalog).await.unwrap();
            assert!(!report.issues.is_empty());
            for issue in &mut report.issues {
                issue.repairable = false;
            }
            report
        };
        let mut empty = filtered.clone();
        empty.issues.clear();
        for (case, report) in [("empty", &empty), ("filtered", &filtered)] {
            for state in block_states() {
                state.install(&storage).await;
                let repaired = reconciler
                    .repair_with_scope(report, RepairScope::Full)
                    .await;
                let Err(error) = repaired else {
                    panic!("{}: repaired the {case} report", state.name);
                };
                let error = error.to_string();
                assert!(error.contains(state.refusal), "{}: {error}", state.name);
            }
            for state in [
                never_enrolled().remove(0),
                enrolled(root_vector("03-renewed.json")),
            ] {
                state.install(&storage).await;
                let result = reconciler
                    .repair_with_scope(report, RepairScope::Full)
                    .await
                    .unwrap();
                assert_eq!(result.repaired_count, 0, "{}", state.name);
            }
        }
    }
}
