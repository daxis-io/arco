//! Garbage collection for Iceberg catalog artifacts.
//!
//! This module implements GC for:
//! - Idempotency markers (Section 9.2 of design doc)
//! - Orphan metadata candidate reporting
//! - Event receipts
//!
//! GC rules:
//! - `Committed`/`Failed` markers: retain for replay even after lifetime plus grace.
//! - `InProgress` markers older than `timeout + 24h`: finalize by CAS only on an exact
//!   effective pointer match and a version-bound marker read. Otherwise retain for retry.
//!   On idle tables, unresolved claims can remain indefinitely.
//! - Pending receipts: delete after 24h
//! - Committed receipts: retain 90 days or until compaction

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

use arco_core::{error::Error as StorageError, storage::StorageBackend};

use crate::error::{IcebergError, IcebergResult};
use crate::idempotency::{
    FinalizeResult, IdempotencyMarker, IdempotencyStatus, IdempotencyStore, IdempotencyStoreImpl,
};
use crate::metrics;
use crate::paths::{
    ICEBERG_IDEMPOTENCY_PREFIX, iceberg_committed_receipt_prefix, iceberg_idempotency_table_prefix,
    iceberg_pending_receipt_prefix, resolve_metadata_path,
};
use crate::pointer::{PointerStore, resolve_effective_metadata_location};
use crate::transactions::TransactionStoreImpl;
use crate::types::{ObjectVersion, TableMetadata};

/// Default grace period for marker GC eligibility.
pub const DEFAULT_GRACE_PERIOD_HOURS: i64 = 24;

/// Default in-progress timeout (10 minutes).
pub const DEFAULT_IN_PROGRESS_TIMEOUT_MINS: i64 = 10;

/// Read limit for GC's optional, version-bound recheck before marker finalization.
const MAX_GC_MARKER_RECHECK_BYTES: usize = 64 * 1024;

/// Default event receipt retention (90 days).
pub const DEFAULT_RECEIPT_RETENTION_DAYS: i64 = 90;

/// Default pending receipt expiry (24 hours).
pub const DEFAULT_PENDING_RECEIPT_EXPIRY_HOURS: i64 = 24;

/// Configuration for idempotency marker GC.
#[derive(Debug, Clone)]
pub struct IdempotencyGcConfig {
    /// Grace period added to the marker lifetime or in-progress timeout.
    pub grace_period: Duration,
    /// Age, before grace is added, at which GC starts checking in-progress markers.
    pub in_progress_timeout: Duration,
    /// Lifetime used to check terminal marker age before adding grace.
    pub marker_lifetime: Duration,
}

impl Default for IdempotencyGcConfig {
    fn default() -> Self {
        Self {
            grace_period: Duration::hours(DEFAULT_GRACE_PERIOD_HOURS),
            in_progress_timeout: Duration::minutes(DEFAULT_IN_PROGRESS_TIMEOUT_MINS),
            marker_lifetime: Duration::hours(24), // Standard marker lifetime
        }
    }
}

impl IdempotencyGcConfig {
    /// Applies the configured idempotency key lifetime (ISO 8601) if provided.
    #[must_use]
    pub fn with_idempotency_key_lifetime(mut self, lifetime: Option<&str>) -> Self {
        if let Some(value) = lifetime {
            match parse_iso8601_duration(value) {
                Some(duration) => {
                    self.marker_lifetime = duration;
                }
                None => {
                    tracing::warn!(
                        value = value,
                        "Failed to parse idempotency key lifetime; using default"
                    );
                }
            }
        }
        self
    }
}

/// Result of listing markers for a table.
#[derive(Debug, Clone)]
pub struct MarkerListEntry {
    /// Path to the marker in storage.
    pub path: String,
    /// Version returned by listing, which may differ from the version of the marker body.
    pub version: ObjectVersion,
    /// The marker itself.
    pub marker: IdempotencyMarker,
}

/// Result of listing all markers.
#[derive(Debug, Clone, Default)]
pub struct AllMarkersResult {
    /// Markers indexed by table UUID.
    pub by_table: std::collections::HashMap<Uuid, Vec<MarkerListEntry>>,
    /// Total number of markers found.
    pub total_count: usize,
    /// Number of markers that failed to parse.
    pub parse_errors: usize,
    /// Number of markers that failed to read.
    pub read_errors: usize,
    /// Number of markers whose path/table UUID mismatched.
    pub path_mismatches: usize,
}

/// Result of garbage collection for a table.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GcTableResult {
    /// Table that was processed.
    pub table_uuid: Uuid,
    /// Number of markers deleted.
    pub deleted: usize,
    /// Number of candidates processed without deletion or error, including finalizations.
    pub skipped: usize,
    /// Number of candidates whose check, finalization, or deletion returned an error.
    pub failed: usize,
    /// Legacy counter. GC no longer marks in-progress markers as Failed.
    pub marked_failed: usize,
    /// Observations of expired in-progress candidates without confirmed GC finalization
    /// or a terminal recheck. Included in skipped or failed.
    #[serde(default)]
    pub retained_in_progress: usize,
    /// In-progress markers finalized as committed by GC, included in skipped.
    #[serde(default)]
    pub finalized_committed: usize,
}

/// Result of garbage collection across all tables.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GcReport {
    /// Results per table.
    pub tables: Vec<GcTableResult>,
    /// Total markers deleted.
    pub total_deleted: usize,
    /// Total markers skipped.
    pub total_skipped: usize,
    /// Total candidates whose check, finalization, or deletion returned an error.
    pub total_failed: usize,
    /// Legacy counter. GC no longer marks in-progress markers as Failed.
    pub total_marked_failed: usize,
    /// Sum of the per-table retained in-progress observations.
    #[serde(default)]
    pub total_retained_in_progress: usize,
    /// Total in-progress markers finalized as committed by GC, included in skipped.
    #[serde(default)]
    pub total_finalized_committed: usize,
    /// Duration of the GC run in milliseconds.
    pub duration_ms: u64,
}

impl GcReport {
    /// Creates an empty report.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a table result to the report.
    pub fn add_table_result(&mut self, result: GcTableResult) {
        self.total_deleted += result.deleted;
        self.total_skipped += result.skipped;
        self.total_failed += result.failed;
        self.total_marked_failed += result.marked_failed;
        self.total_retained_in_progress += result.retained_in_progress;
        self.total_finalized_committed += result.finalized_committed;
        self.tables.push(result);
    }
}

/// Garbage collector for idempotency markers.
pub struct IdempotencyGarbageCollector<S, P> {
    storage: Arc<S>,
    pointer_store: Arc<P>,
    idempotency_store: IdempotencyStoreImpl<S>,
    config: IdempotencyGcConfig,
}

impl<S: StorageBackend, P: PointerStore> IdempotencyGarbageCollector<S, P> {
    /// Creates a new garbage collector with default configuration.
    #[must_use]
    pub fn new(storage: Arc<S>, pointer_store: Arc<P>) -> Self {
        let idempotency_store = IdempotencyStoreImpl::new(Arc::clone(&storage));
        Self {
            storage,
            pointer_store,
            idempotency_store,
            config: IdempotencyGcConfig::default(),
        }
    }

    /// Creates a new garbage collector with custom configuration.
    #[must_use]
    pub fn with_config(
        storage: Arc<S>,
        pointer_store: Arc<P>,
        config: IdempotencyGcConfig,
    ) -> Self {
        let idempotency_store = IdempotencyStoreImpl::new(Arc::clone(&storage));
        Self {
            storage,
            pointer_store,
            idempotency_store,
            config,
        }
    }

    /// Creates a new garbage collector with config and idempotency lifetime override.
    #[must_use]
    pub fn with_config_and_lifetime(
        storage: Arc<S>,
        pointer_store: Arc<P>,
        config: IdempotencyGcConfig,
        idempotency_key_lifetime: Option<&str>,
    ) -> Self {
        Self::with_config(
            storage,
            pointer_store,
            config.with_idempotency_key_lifetime(idempotency_key_lifetime),
        )
    }

    /// Returns the configuration.
    #[must_use]
    pub fn config(&self) -> &IdempotencyGcConfig {
        &self.config
    }

    /// Lists all markers for a specific table.
    ///
    /// Returns markers ordered by path for deterministic results.
    ///
    /// # Errors
    ///
    /// Returns error if storage listing or marker reading fails.
    pub async fn list_markers(&self, table_uuid: &Uuid) -> IcebergResult<Vec<MarkerListEntry>> {
        let prefix = iceberg_idempotency_table_prefix(table_uuid);
        let result = self.list_markers_with_prefix(&prefix).await?;
        if result.stats.read_errors > 0
            || result.stats.parse_errors > 0
            || result.stats.path_mismatches > 0
        {
            tracing::warn!(
                table_uuid = %table_uuid,
                read_errors = result.stats.read_errors,
                parse_errors = result.stats.parse_errors,
                path_mismatches = result.stats.path_mismatches,
                "Marker listing encountered errors"
            );
        }
        Ok(result.entries)
    }

    /// Lists all markers across all tables.
    ///
    /// # Errors
    ///
    /// Returns error if storage listing fails.
    pub async fn list_all_markers(&self) -> IcebergResult<AllMarkersResult> {
        let prefix = format!("{ICEBERG_IDEMPOTENCY_PREFIX}/");
        let list_result = self.list_markers_with_prefix(&prefix).await?;
        let entries = list_result.entries;

        let mut by_table = std::collections::HashMap::new();
        for entry in &entries {
            by_table
                .entry(entry.marker.table_uuid)
                .or_insert_with(Vec::new)
                .push(entry.clone());
        }

        Ok(AllMarkersResult {
            total_count: entries.len(),
            parse_errors: list_result.stats.parse_errors,
            read_errors: list_result.stats.read_errors,
            path_mismatches: list_result.stats.path_mismatches,
            by_table,
        })
    }

    /// Internal helper to list and parse markers with a prefix.
    #[allow(clippy::cognitive_complexity)]
    async fn list_markers_with_prefix(&self, prefix: &str) -> IcebergResult<MarkerListResult> {
        let objects = self
            .storage
            .list(prefix)
            .await
            .map_err(|e| IcebergError::Internal {
                message: format!("Failed to list markers: {e}"),
            })?;
        let mut entries = Vec::with_capacity(objects.len());
        let mut stats = MarkerListStats::default();

        for obj in objects {
            // Only process JSON files (case-sensitive is intentional for Iceberg markers)
            #[allow(clippy::case_sensitive_file_extension_comparisons)]
            if !obj.path.ends_with(".json") {
                continue;
            }

            let Some(path_table_uuid) = table_uuid_from_marker_path(&obj.path) else {
                stats.path_mismatches += 1;
                tracing::warn!(
                    path = %obj.path,
                    "Marker path did not contain a valid table UUID"
                );
                continue;
            };

            // Read and parse the marker
            match self.storage.get(&obj.path).await {
                Ok(bytes) => match serde_json::from_slice::<IdempotencyMarker>(&bytes) {
                    Ok(marker) => {
                        if marker.table_uuid != path_table_uuid {
                            stats.path_mismatches += 1;
                            tracing::warn!(
                                path = %obj.path,
                                marker_table_uuid = %marker.table_uuid,
                                path_table_uuid = %path_table_uuid,
                                "Marker table UUID did not match path"
                            );
                            continue;
                        }
                        entries.push(MarkerListEntry {
                            path: obj.path,
                            version: ObjectVersion::new(obj.version),
                            marker,
                        });
                    }
                    Err(e) => {
                        stats.parse_errors += 1;
                        tracing::warn!(path = %obj.path, error = %e, "Failed to parse marker");
                    }
                },
                Err(e) => {
                    stats.read_errors += 1;
                    tracing::warn!(path = %obj.path, error = %e, "Failed to read marker");
                }
            }
        }

        // Sort by path for deterministic ordering
        entries.sort_by(|a, b| a.path.cmp(&b.path));

        Ok(MarkerListResult { entries, stats })
    }
}

#[derive(Debug, Default)]
struct MarkerListStats {
    read_errors: usize,
    parse_errors: usize,
    path_mismatches: usize,
}

#[derive(Debug)]
struct MarkerListResult {
    entries: Vec<MarkerListEntry>,
    stats: MarkerListStats,
}

fn table_uuid_from_marker_path(path: &str) -> Option<Uuid> {
    let prefix = format!("{ICEBERG_IDEMPOTENCY_PREFIX}/");
    let rest = path.strip_prefix(&prefix)?;
    let table_part = rest.split('/').next()?;
    Uuid::parse_str(table_part).ok()
}

fn parse_iso8601_duration(value: &str) -> Option<Duration> {
    if !value.starts_with('P') {
        return None;
    }

    let mut days: i64 = 0;
    let mut hours: i64 = 0;
    let mut minutes: i64 = 0;
    let mut seconds: i64 = 0;

    let (date_part, time_part) = if let Some((date, time)) = value[1..].split_once('T') {
        (date, time)
    } else {
        (&value[1..], "")
    };

    if !date_part.is_empty() {
        let mut num = String::new();
        for ch in date_part.chars() {
            if ch.is_ascii_digit() {
                num.push(ch);
                continue;
            }
            if num.is_empty() {
                return None;
            }
            let parsed = num.parse::<i64>().ok()?;
            num.clear();
            match ch {
                'D' => days = parsed,
                _ => return None,
            }
        }
        if !num.is_empty() {
            return None;
        }
    }

    if !time_part.is_empty() {
        let mut num = String::new();
        for ch in time_part.chars() {
            if ch.is_ascii_digit() {
                num.push(ch);
                continue;
            }
            if num.is_empty() {
                return None;
            }
            let parsed = num.parse::<i64>().ok()?;
            num.clear();
            match ch {
                'H' => hours = parsed,
                'M' => minutes = parsed,
                'S' => seconds = parsed,
                _ => return None,
            }
        }
        if !num.is_empty() {
            return None;
        }
    }

    Some(
        Duration::days(days)
            + Duration::hours(hours)
            + Duration::minutes(minutes)
            + Duration::seconds(seconds),
    )
}

// ============================================================================
// GC Cleanup Logic (Task 7)
// ============================================================================

/// Action to take for an in-progress marker after pointer check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InProgressAction {
    /// The pointer names a different location. The outcome of this attempt is uncertain.
    RetainUncertain,
    /// Pointer references this marker's metadata - finalize as committed.
    FinalizeCommitted,
    /// The pointer is absent. Retain the marker.
    PointerNotFound,
}

impl<S: StorageBackend, P: PointerStore> IdempotencyGarbageCollector<S, P> {
    /// Checks whether a marker is old enough for GC to consider it.
    ///
    /// Terminal markers are retained even when eligible. In-progress markers
    /// qualify only for proof checks.
    #[must_use]
    pub fn is_eligible_for_gc(&self, marker: &IdempotencyMarker, now: DateTime<Utc>) -> bool {
        match marker.status {
            IdempotencyStatus::Committed | IdempotencyStatus::Failed => {
                // Eligible after lifetime + grace period from finalization time
                let finalized_at = marker
                    .committed_at
                    .or(marker.failed_at)
                    .unwrap_or(marker.started_at);
                finalized_at + self.config.marker_lifetime + self.config.grace_period < now
            }
            IdempotencyStatus::InProgress => {
                // Eligible after timeout + grace period from start time
                marker.started_at + self.config.in_progress_timeout + self.config.grace_period < now
            }
        }
    }

    /// Determines the action to take for an in-progress marker.
    ///
    /// An exact effective pointer match permits a committed finalization if the
    /// same claim can be updated by CAS. Missing or different pointers require
    /// retention. A different pointer may cover an earlier landed commit.
    ///
    /// # Errors
    ///
    /// Returns error if pointer loading or effective resolution fails.
    pub async fn check_in_progress_action(
        &self,
        marker: &IdempotencyMarker,
    ) -> IcebergResult<InProgressAction> {
        let pointer = self.pointer_store.load(&marker.table_uuid).await?;

        match pointer {
            None => Ok(InProgressAction::PointerNotFound),
            Some((pointer, _version)) => {
                pointer
                    .validate_version()
                    .map_err(|e| IcebergError::Internal {
                        message: format!("Unsupported pointer version: {e}"),
                    })?;

                let tx_store = TransactionStoreImpl::new(Arc::clone(&self.storage));
                let effective = resolve_effective_metadata_location(&pointer, &tx_store).await?;

                if effective.metadata_location == marker.metadata_location {
                    Ok(InProgressAction::FinalizeCommitted)
                } else {
                    Ok(InProgressAction::RetainUncertain)
                }
            }
        }
    }

    /// Cleans up a single marker.
    ///
    /// Returns the outcome for reporting.
    async fn clean_marker(&self, entry: &MarkerListEntry, now: DateTime<Utc>) -> CleanupOutcome {
        if !self.is_eligible_for_gc(&entry.marker, now) {
            return CleanupOutcome::skipped();
        }

        match entry.marker.status {
            // Without version-conditional delete, a stale collector could erase a new claim.
            IdempotencyStatus::Committed | IdempotencyStatus::Failed => CleanupOutcome::skipped(),
            IdempotencyStatus::InProgress => {
                match self.check_in_progress_action(&entry.marker).await {
                    Ok(InProgressAction::FinalizeCommitted) => {
                        self.finalize_committed_marker(entry, now).await
                    }
                    Ok(InProgressAction::RetainUncertain | InProgressAction::PointerNotFound) => {
                        CleanupOutcome::skipped().retain_in_progress()
                    }
                    Err(e) => {
                        tracing::warn!(
                            path = %entry.path,
                            error = %e,
                            "Failed to check pointer for in-progress marker"
                        );
                        CleanupOutcome::failed().retain_in_progress()
                    }
                }
            }
        }
    }

    async fn finalize_committed_marker(
        &self,
        entry: &MarkerListEntry,
        now: DateTime<Utc>,
    ) -> CleanupOutcome {
        // The listing version and marker bytes can describe different claims.
        let (bytes, meta) = match self
            .storage
            .get_bounded_with_meta(&entry.path, MAX_GC_MARKER_RECHECK_BYTES)
            .await
        {
            Ok(object) => object,
            Err(
                StorageError::UnsupportedOperation {
                    operation: "get_bounded_with_meta",
                }
                | StorageError::NotFound(_)
                | StorageError::ResourceNotFound { .. },
            ) => return CleanupOutcome::skipped().retain_in_progress(),
            Err(e) => {
                tracing::warn!(
                    path = %entry.path,
                    error = %e,
                    "Failed to read in-progress marker and version together"
                );
                return CleanupOutcome::failed().retain_in_progress();
            }
        };
        let marker: IdempotencyMarker = match serde_json::from_slice(&bytes) {
            Ok(marker) => marker,
            Err(e) => {
                tracing::warn!(path = %entry.path, error = %e, "Failed to decode marker for GC finalization");
                return CleanupOutcome::failed().retain_in_progress();
            }
        };
        if marker.status != IdempotencyStatus::InProgress {
            return CleanupOutcome::skipped();
        }
        if marker.event_id != entry.marker.event_id
            || marker.metadata_location != entry.marker.metadata_location
            || marker.idempotency_key_hash != IdempotencyMarker::hash_key(&marker.idempotency_key)
            || IdempotencyMarker::storage_path(&marker.table_uuid, &marker.idempotency_key_hash)
                != entry.path
            || !self.is_eligible_for_gc(&marker, now)
        {
            return CleanupOutcome::skipped().retain_in_progress();
        }

        let committed_marker = marker.finalize_committed(entry.marker.metadata_location.clone());
        match self
            .idempotency_store
            .finalize(&committed_marker, &ObjectVersion::new(meta.version))
            .await
        {
            Ok(FinalizeResult::Success { .. }) => CleanupOutcome {
                finalized_committed: 1,
                ..CleanupOutcome::skipped()
            },
            Ok(FinalizeResult::Conflict { .. }) => CleanupOutcome::skipped().retain_in_progress(),
            Err(e) => {
                tracing::warn!(
                    path = %entry.path,
                    error = %e,
                    "Failed to finalize in-progress marker as committed"
                );
                CleanupOutcome::failed().retain_in_progress()
            }
        }
    }

    /// Cleans up all markers for a specific table.
    ///
    /// # Errors
    ///
    /// Returns error if marker listing fails.
    #[tracing::instrument(skip(self), fields(table_uuid = %table_uuid))]
    pub async fn clean_table(&self, table_uuid: &Uuid) -> IcebergResult<GcTableResult> {
        let start = Instant::now();
        let now = Utc::now();
        let entries = self.list_markers(table_uuid).await?;

        let mut result = GcTableResult {
            table_uuid: *table_uuid,
            ..Default::default()
        };

        for entry in &entries {
            let outcome = self.clean_marker(entry, now).await;
            result.skipped += outcome.skipped;
            result.failed += outcome.failed;
            result.retained_in_progress += outcome.retained_in_progress;
            result.finalized_committed += outcome.finalized_committed;
        }

        tracing::info!(
            table_uuid = %table_uuid,
            deleted = result.deleted,
            skipped = result.skipped,
            failed = result.failed,
            retained_in_progress = result.retained_in_progress,
            finalized_committed = result.finalized_committed,
            "Cleaned table markers"
        );

        metrics::record_gc_markers_deleted("total", result.deleted as u64);
        metrics::record_gc_markers_skipped(result.skipped as u64);
        metrics::record_gc_markers_failed(result.failed as u64);
        metrics::record_gc_markers_retained_in_progress(result.retained_in_progress as u64);
        metrics::record_gc_duration("markers", start.elapsed().as_secs_f64());

        Ok(result)
    }

    /// Cleans up all markers across all tables.
    ///
    /// # Errors
    ///
    /// Returns error if marker listing fails.
    #[allow(clippy::cast_possible_truncation)]
    #[tracing::instrument(skip(self))]
    pub async fn clean_all(&self) -> IcebergResult<GcReport> {
        let start = Instant::now();
        let now = Utc::now();

        let all_markers = self.list_all_markers().await?;
        let mut report = GcReport::new();

        for (table_uuid, entries) in &all_markers.by_table {
            let mut table_result = GcTableResult {
                table_uuid: *table_uuid,
                ..Default::default()
            };

            for entry in entries {
                let outcome = self.clean_marker(entry, now).await;
                table_result.skipped += outcome.skipped;
                table_result.failed += outcome.failed;
                table_result.retained_in_progress += outcome.retained_in_progress;
                table_result.finalized_committed += outcome.finalized_committed;
            }

            report.add_table_result(table_result);
        }

        report.duration_ms = start.elapsed().as_millis() as u64;

        tracing::info!(
            tables = report.tables.len(),
            deleted = report.total_deleted,
            skipped = report.total_skipped,
            failed = report.total_failed,
            retained_in_progress = report.total_retained_in_progress,
            finalized_committed = report.total_finalized_committed,
            duration_ms = report.duration_ms,
            "Completed marker GC"
        );

        metrics::record_gc_markers_deleted("total", report.total_deleted as u64);
        metrics::record_gc_markers_skipped(report.total_skipped as u64);
        metrics::record_gc_markers_failed(report.total_failed as u64);
        metrics::record_gc_markers_retained_in_progress(report.total_retained_in_progress as u64);
        #[allow(clippy::cast_precision_loss)]
        metrics::record_gc_duration("markers", (report.duration_ms as f64) / 1000.0);

        Ok(report)
    }
}

/// Result of cleaning a single marker.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct CleanupOutcome {
    skipped: usize,
    failed: usize,
    retained_in_progress: usize,
    finalized_committed: usize,
}

impl CleanupOutcome {
    fn skipped() -> Self {
        Self {
            skipped: 1,
            ..Default::default()
        }
    }

    fn failed() -> Self {
        Self {
            failed: 1,
            ..Default::default()
        }
    }

    fn retain_in_progress(mut self) -> Self {
        self.retained_in_progress = 1;
        self
    }
}

// ============================================================================
// Orphan Metadata Cleanup (Task 8)
// ============================================================================

/// Default minimum age for reporting deferred orphan candidates (24 hours).
pub const DEFAULT_ORPHAN_MIN_AGE_HOURS: i64 = 24;

/// Configuration for orphan metadata GC.
#[derive(Debug, Clone)]
pub struct OrphanGcConfig {
    /// Minimum age for counting a candidate as deferred instead of too recent.
    pub min_age: Duration,
}

impl Default for OrphanGcConfig {
    fn default() -> Self {
        Self {
            min_age: Duration::hours(DEFAULT_ORPHAN_MIN_AGE_HOURS),
        }
    }
}

/// Result of orphan metadata cleanup for a table.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrphanCleanupResult {
    /// Table that was processed.
    pub table_uuid: Uuid,
    /// Number of listed metadata files outside the allowlist.
    pub orphans_found: usize,
    /// Legacy deletion count, always zero for new sweeps.
    pub orphans_deleted: usize,
    /// Number of candidates younger than the minimum age.
    pub orphans_skipped: usize,
    /// Legacy deletion failure count, always zero for new sweeps.
    pub orphans_failed: usize,
    /// Total files scanned in metadata directory.
    pub files_scanned: usize,
    /// Number of candidates at least as old as the minimum age that were retained.
    #[serde(default)]
    pub orphans_deferred: usize,
}

/// Orphan metadata file cleaner.
///
/// Reports metadata files outside a supplied allowlist and retains every file.
/// An allowlist and object listing cannot establish safe reclamation without
/// writer coordination and provider support for exact-object deletion.
pub struct OrphanMetadataCleaner<S> {
    storage: Arc<S>,
    config: OrphanGcConfig,
}

impl<S: StorageBackend> OrphanMetadataCleaner<S> {
    /// Creates a new orphan cleaner with default configuration.
    #[must_use]
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            config: OrphanGcConfig::default(),
        }
    }

    /// Creates a new orphan cleaner with custom configuration.
    #[must_use]
    pub fn with_config(storage: Arc<S>, config: OrphanGcConfig) -> Self {
        Self { storage, config }
    }

    /// Returns the configuration.
    #[must_use]
    pub fn config(&self) -> &OrphanGcConfig {
        &self.config
    }

    /// Lists candidate orphan metadata files in a table's metadata directory.
    ///
    /// Absence from the allowlist does not prove a file is unreachable.
    ///
    /// # Arguments
    ///
    /// * `metadata_prefix` - The storage prefix for metadata files (e.g., "metadata/")
    /// * `allowlist` - Set of valid metadata file paths to keep
    ///
    /// # Returns
    ///
    /// Scan result with orphan files and total files scanned.
    ///
    /// # Errors
    ///
    /// Returns error if storage listing fails.
    pub async fn find_orphans(
        &self,
        metadata_prefix: &str,
        allowlist: &HashSet<String>,
    ) -> IcebergResult<OrphanScanResult> {
        let objects =
            self.storage
                .list(metadata_prefix)
                .await
                .map_err(|e| IcebergError::Internal {
                    message: format!("Failed to list metadata files: {e}"),
                })?;

        let mut orphans = Vec::new();
        let mut files_scanned = 0;

        for obj in objects {
            files_scanned += 1;
            // Skip non-metadata files (case-sensitive is intentional for Iceberg files)
            #[allow(clippy::case_sensitive_file_extension_comparisons)]
            if !obj.path.ends_with(".json") && !obj.path.ends_with(".metadata.json") {
                continue;
            }

            // Check if this file is in the allowlist
            if !allowlist.contains(&obj.path) {
                orphans.push(OrphanFile {
                    path: obj.path,
                    last_modified: obj.last_modified.unwrap_or_else(Utc::now),
                    size_bytes: obj.size,
                });
            }
        }

        // Sort by path for deterministic ordering
        orphans.sort_by(|a, b| a.path.cmp(&b.path));

        Ok(OrphanScanResult {
            orphans,
            files_scanned,
        })
    }

    /// Scans for candidate orphan metadata files and reports age-eligible files
    /// as deferred. The sweep retains every file, including at zero minimum age.
    ///
    /// # Arguments
    ///
    /// * `table_uuid` - The table to scan
    /// * `metadata_prefix` - The storage prefix for metadata files
    /// * `allowlist` - Set of valid metadata file paths to keep
    ///
    /// # Errors
    ///
    /// Returns error if orphan scanning fails.
    #[tracing::instrument(skip(self, allowlist))]
    pub async fn clean_orphans(
        &self,
        table_uuid: Uuid,
        metadata_prefix: &str,
        allowlist: &HashSet<String>,
    ) -> IcebergResult<OrphanCleanupResult> {
        let start = Instant::now();
        let now = Utc::now();
        let scan_result = self.find_orphans(metadata_prefix, allowlist).await?;
        let orphans = scan_result.orphans;

        let mut result = OrphanCleanupResult {
            table_uuid,
            orphans_found: orphans.len(),
            files_scanned: scan_result.files_scanned,
            ..Default::default()
        };

        for orphan in &orphans {
            // Distinguish age-eligible candidates from recent files.
            if now - orphan.last_modified < self.config.min_age {
                tracing::debug!(
                    path = %orphan.path,
                    age_hours = (now - orphan.last_modified).num_hours(),
                    "Orphan too recent, skipping"
                );
                result.orphans_skipped += 1;
                continue;
            }

            result.orphans_deferred += 1;
        }

        if result.orphans_deferred > 0 {
            tracing::info!(
                table_uuid = %table_uuid,
                orphans_deferred = result.orphans_deferred,
                "Deferred orphan metadata reclamation without writer coordination and exact-object deletion"
            );
        }
        metrics::record_gc_duration("metadata", start.elapsed().as_secs_f64());

        Ok(result)
    }
}

/// An orphan metadata file.
#[derive(Debug, Clone)]
pub struct OrphanFile {
    /// Path to the orphan file.
    pub path: String,
    /// When the file was last modified.
    pub last_modified: DateTime<Utc>,
    /// Size of the file in bytes.
    pub size_bytes: u64,
}

/// Result of scanning a metadata prefix for orphans.
#[derive(Debug, Clone)]
pub struct OrphanScanResult {
    /// Orphan metadata files discovered.
    pub orphans: Vec<OrphanFile>,
    /// Total files scanned under the prefix.
    pub files_scanned: usize,
}

// ============================================================================
// Metadata GC Planning (Task 8.1)
// ============================================================================

/// Default maximum number of previous metadata versions to retain.
pub const DEFAULT_PREVIOUS_VERSIONS_MAX: usize = 100;

const METADATA_PREVIOUS_VERSIONS_MAX_KEY: &str = "metadata.previous-versions-max";
const METADATA_DELETE_AFTER_COMMIT_KEY: &str = "metadata.delete-after-commit";

/// Parsed metadata retention policy from Iceberg table metadata.
#[derive(Debug, Clone)]
pub struct MetadataRetentionPolicy {
    /// Policy limit on previous metadata versions included from the log.
    pub previous_versions_max: usize,
    /// Whether the table requests metadata deletion after commit.
    pub delete_after_commit: bool,
}

impl MetadataRetentionPolicy {
    /// Parses retention policy from Iceberg table metadata properties.
    #[must_use]
    pub fn from_metadata(metadata: &TableMetadata) -> Self {
        let mut previous_versions_max = DEFAULT_PREVIOUS_VERSIONS_MAX;
        if let Some(value) = metadata.properties.get(METADATA_PREVIOUS_VERSIONS_MAX_KEY) {
            if let Some(parsed) = parse_usize(value) {
                previous_versions_max = parsed;
            } else {
                tracing::warn!(
                    value = value,
                    "Invalid metadata.previous-versions-max; using default"
                );
            }
        }

        let mut delete_after_commit = false;
        if let Some(value) = metadata.properties.get(METADATA_DELETE_AFTER_COMMIT_KEY) {
            if let Some(parsed) = parse_bool(value) {
                delete_after_commit = parsed;
            } else {
                tracing::warn!(
                    value = value,
                    "Invalid metadata.delete-after-commit; using default"
                );
            }
        }

        Self {
            previous_versions_max,
            delete_after_commit,
        }
    }
}

/// Planned metadata GC inputs for a table.
#[derive(Debug, Clone)]
pub struct MetadataGcPlan {
    /// Table that was planned.
    pub table_uuid: Uuid,
    /// Current metadata location (as stored in pointer).
    pub current_metadata_location: String,
    /// Prefix for metadata directory listing.
    pub metadata_prefix: String,
    /// Allowlist of metadata files to retain (storage-relative paths).
    pub allowlist: HashSet<String>,
    /// Retention policy applied.
    pub policy: MetadataRetentionPolicy,
}

/// Result of metadata GC execution.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetadataGcResult {
    /// Table that was processed.
    pub table_uuid: Uuid,
    /// Whether the table requested metadata deletion, which enables candidate scanning.
    pub delete_after_commit: bool,
    /// Configured limit on previous versions considered for the allowlist.
    pub previous_versions_max: usize,
    /// Size of the allowlist.
    pub allowlist_len: usize,
    /// Whether GC was skipped due to policy.
    #[serde(default)]
    pub skipped_due_to_policy: bool,
    /// Orphan candidate report, if the sweep ran.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub orphan_result: Option<OrphanCleanupResult>,
}

/// Planner and executor for metadata GC.
pub struct MetadataGcPlanner<S, P> {
    storage: Arc<S>,
    pointer_store: Arc<P>,
    orphan_config: OrphanGcConfig,
}

impl<S: StorageBackend, P: PointerStore> MetadataGcPlanner<S, P> {
    /// Creates a new metadata GC planner with default configuration.
    #[must_use]
    pub fn new(storage: Arc<S>, pointer_store: Arc<P>) -> Self {
        Self {
            storage,
            pointer_store,
            orphan_config: OrphanGcConfig::default(),
        }
    }

    /// Creates a new metadata GC planner with custom orphan GC configuration.
    #[must_use]
    pub fn with_config(storage: Arc<S>, pointer_store: Arc<P>, config: OrphanGcConfig) -> Self {
        Self {
            storage,
            pointer_store,
            orphan_config: config,
        }
    }

    /// Builds a metadata GC plan for a table.
    ///
    /// # Errors
    ///
    /// Returns error if pointer load, metadata read, or metadata parse fails.
    #[tracing::instrument(skip(self), fields(table_uuid = %table_uuid, tenant = %tenant, workspace = %workspace))]
    pub async fn plan_for_table(
        &self,
        table_uuid: &Uuid,
        tenant: &str,
        workspace: &str,
    ) -> IcebergResult<MetadataGcPlan> {
        let Some((pointer, _)) = self.pointer_store.load(table_uuid).await? else {
            return Err(IcebergError::NotFound {
                message: format!("Table pointer not found: {table_uuid}"),
                error_type: "NoSuchTableException",
            });
        };

        pointer
            .validate_version()
            .map_err(|e| IcebergError::Internal {
                message: format!("Unsupported pointer version: {e}"),
            })?;

        let tx_store = TransactionStoreImpl::new(Arc::clone(&self.storage));
        let effective = resolve_effective_metadata_location(&pointer, &tx_store).await?;

        let current_path = resolve_metadata_path(&effective.metadata_location, tenant, workspace)?;
        let metadata_bytes =
            self.storage
                .get(&current_path)
                .await
                .map_err(|e| IcebergError::Internal {
                    message: format!("Failed to read metadata file: {e}"),
                })?;

        let metadata: TableMetadata =
            serde_json::from_slice(&metadata_bytes).map_err(|e| IcebergError::Internal {
                message: format!("Failed to parse table metadata: {e}"),
            })?;

        let policy = MetadataRetentionPolicy::from_metadata(&metadata);
        let metadata_prefix = metadata_directory(&current_path)?;

        let mut allowlist = HashSet::new();
        allowlist.insert(current_path);

        let stable_path =
            resolve_metadata_path(&pointer.current_metadata_location, tenant, workspace)?;
        allowlist.insert(stable_path);

        if let Some(ref pending) = pointer.pending
            && let Ok(pending_path) =
                resolve_metadata_path(&pending.metadata_location, tenant, workspace)
        {
            allowlist.insert(pending_path);
        }

        if let Some(previous) = pointer.previous_metadata_location.as_deref() {
            match resolve_metadata_path(previous, tenant, workspace) {
                Ok(path) => {
                    allowlist.insert(path);
                }
                Err(e) => tracing::warn!(
                    location = %previous,
                    error = %e,
                    "Failed to resolve previous metadata location for GC allowlist"
                ),
            }
        }

        let mut log_entries: Vec<_> = metadata.metadata_log.iter().collect();
        log_entries.sort_by_key(|entry| entry.timestamp_ms);

        let entries_to_keep = if policy.delete_after_commit {
            let start = log_entries
                .len()
                .saturating_sub(policy.previous_versions_max);
            // start is always <= log_entries.len() due to saturating_sub
            log_entries.get(start..).unwrap_or(&[])
        } else {
            &log_entries[..]
        };

        for entry in entries_to_keep {
            match resolve_metadata_path(&entry.metadata_file, tenant, workspace) {
                Ok(path) => {
                    allowlist.insert(path);
                }
                Err(e) => tracing::warn!(
                    location = %entry.metadata_file,
                    error = %e,
                    "Failed to resolve metadata-log entry for GC allowlist"
                ),
            }
        }

        Ok(MetadataGcPlan {
            table_uuid: *table_uuid,
            current_metadata_location: effective.metadata_location,
            metadata_prefix,
            allowlist,
            policy,
        })
    }

    /// Plans metadata GC and scans for candidates when the table requests
    /// deletion. All metadata files are retained regardless of policy.
    ///
    /// # Errors
    ///
    /// Returns error if planning or metadata listing fails.
    #[tracing::instrument(skip(self), fields(table_uuid = %table_uuid, tenant = %tenant, workspace = %workspace))]
    pub async fn clean_table(
        &self,
        table_uuid: &Uuid,
        tenant: &str,
        workspace: &str,
    ) -> IcebergResult<MetadataGcResult> {
        let plan = self.plan_for_table(table_uuid, tenant, workspace).await?;

        if !plan.policy.delete_after_commit {
            tracing::info!(
                table_uuid = %table_uuid,
                "Skipping metadata GC (metadata.delete-after-commit=false)"
            );
            return Ok(MetadataGcResult {
                table_uuid: *table_uuid,
                delete_after_commit: false,
                previous_versions_max: plan.policy.previous_versions_max,
                allowlist_len: plan.allowlist.len(),
                skipped_due_to_policy: true,
                orphan_result: None,
            });
        }

        let cleaner = OrphanMetadataCleaner::with_config(
            Arc::clone(&self.storage),
            self.orphan_config.clone(),
        );
        let orphan_result = cleaner
            .clean_orphans(*table_uuid, &plan.metadata_prefix, &plan.allowlist)
            .await?;

        Ok(MetadataGcResult {
            table_uuid: *table_uuid,
            delete_after_commit: plan.policy.delete_after_commit,
            previous_versions_max: plan.policy.previous_versions_max,
            allowlist_len: plan.allowlist.len(),
            skipped_due_to_policy: false,
            orphan_result: Some(orphan_result),
        })
    }
}

fn metadata_directory(path: &str) -> IcebergResult<String> {
    let Some((prefix, _)) = path.rsplit_once('/') else {
        return Err(IcebergError::Internal {
            message: format!("Invalid metadata path: {path}"),
        });
    };
    Ok(format!("{prefix}/"))
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

fn parse_usize(value: &str) -> Option<usize> {
    value.trim().parse::<usize>().ok()
}

// ============================================================================
// Event Receipt GC (Task 9)
// ============================================================================

/// Default pending receipt retention (24 hours).
pub const DEFAULT_PENDING_RECEIPT_RETENTION_HOURS: i64 = 24;

/// Configuration for event receipt GC.
#[derive(Debug, Clone)]
pub struct EventReceiptGcConfig {
    /// Minimum age before pending receipts can be deleted.
    pub pending_retention: Duration,
    /// Minimum age before committed receipts can be deleted.
    pub committed_retention: Duration,
}

impl Default for EventReceiptGcConfig {
    fn default() -> Self {
        Self {
            pending_retention: Duration::hours(DEFAULT_PENDING_RECEIPT_RETENTION_HOURS),
            committed_retention: Duration::days(DEFAULT_RECEIPT_RETENTION_DAYS),
        }
    }
}

/// Result of event receipt cleanup.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EventReceiptGcResult {
    /// Number of pending receipts deleted.
    pub pending_deleted: usize,
    /// Number of pending receipts skipped (too recent).
    pub pending_skipped: usize,
    /// Number of pending receipts that failed to delete.
    pub pending_failed: usize,
    /// Number of committed receipts deleted.
    pub committed_deleted: usize,
    /// Number of committed receipts skipped (too recent).
    pub committed_skipped: usize,
    /// Number of committed receipts that failed to delete.
    pub committed_failed: usize,
    /// Total files scanned.
    pub files_scanned: usize,
    /// Duration in milliseconds.
    pub duration_ms: u64,
}

/// Garbage collector for event receipts.
///
/// GC rules per design doc Section 9.2:
/// - Pending receipts: delete after 24h
/// - Committed receipts: retain 90 days or until compaction
pub struct EventReceiptGarbageCollector<S> {
    storage: Arc<S>,
    config: EventReceiptGcConfig,
}

impl<S: StorageBackend> EventReceiptGarbageCollector<S> {
    /// Creates a new event receipt GC with default configuration.
    #[must_use]
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            config: EventReceiptGcConfig::default(),
        }
    }

    /// Creates a new event receipt GC with custom configuration.
    #[must_use]
    pub fn with_config(storage: Arc<S>, config: EventReceiptGcConfig) -> Self {
        Self { storage, config }
    }

    /// Returns the configuration.
    #[must_use]
    pub fn config(&self) -> &EventReceiptGcConfig {
        &self.config
    }

    /// Cleans pending receipts older than the retention period.
    ///
    /// Pending receipts are at: `events/YYYY-MM-DD/iceberg/pending/`
    ///
    /// # Errors
    ///
    /// Returns error if storage listing or deletion fails.
    pub async fn clean_pending_receipts(
        &self,
        date: chrono::NaiveDate,
    ) -> IcebergResult<ReceiptCleanupResult> {
        let prefix = iceberg_pending_receipt_prefix(date);
        self.clean_receipts_in_prefix(&prefix, self.config.pending_retention)
            .await
    }

    /// Cleans committed receipts older than the retention period.
    ///
    /// Committed receipts are at: `events/YYYY-MM-DD/iceberg/committed/`
    ///
    /// # Errors
    ///
    /// Returns error if storage listing or deletion fails.
    pub async fn clean_committed_receipts(
        &self,
        date: chrono::NaiveDate,
    ) -> IcebergResult<ReceiptCleanupResult> {
        let prefix = iceberg_committed_receipt_prefix(date);
        self.clean_receipts_in_prefix(&prefix, self.config.committed_retention)
            .await
    }

    /// Cleans all eligible receipts for a specific date.
    ///
    /// Returns combined results for both pending and committed receipts.
    ///
    /// # Errors
    ///
    /// Returns error if receipt cleaning fails.
    #[allow(clippy::cast_possible_truncation)]
    #[tracing::instrument(skip(self), fields(date = %date))]
    pub async fn clean_receipts_for_date(
        &self,
        date: chrono::NaiveDate,
    ) -> IcebergResult<EventReceiptGcResult> {
        let start = Instant::now();

        let pending_result = self.clean_pending_receipts(date).await?;
        let committed_result = self.clean_committed_receipts(date).await?;

        let result = EventReceiptGcResult {
            pending_deleted: pending_result.deleted,
            pending_skipped: pending_result.skipped,
            pending_failed: pending_result.failed,
            committed_deleted: committed_result.deleted,
            committed_skipped: committed_result.skipped,
            committed_failed: committed_result.failed,
            files_scanned: pending_result.files_scanned + committed_result.files_scanned,
            duration_ms: start.elapsed().as_millis() as u64,
        };

        metrics::record_gc_receipts_deleted("pending", result.pending_deleted as u64);
        metrics::record_gc_receipts_deleted("committed", result.committed_deleted as u64);
        #[allow(clippy::cast_precision_loss)]
        metrics::record_gc_duration("receipts", (result.duration_ms as f64) / 1000.0);

        Ok(result)
    }

    /// Cleans all eligible receipts for a range of dates.
    ///
    /// Typically called with dates older than the retention period.
    ///
    /// # Errors
    ///
    /// Returns error if receipt cleaning fails.
    #[allow(clippy::cast_possible_truncation)]
    #[tracing::instrument(skip(self), fields(start_date = %start_date, end_date = %end_date))]
    pub async fn clean_receipts_for_date_range(
        &self,
        start_date: chrono::NaiveDate,
        end_date: chrono::NaiveDate,
    ) -> IcebergResult<EventReceiptGcResult> {
        let start = Instant::now();
        let mut result = EventReceiptGcResult::default();

        let mut current = start_date;
        loop {
            let day_result = self.clean_receipts_for_date(current).await?;
            result.pending_deleted += day_result.pending_deleted;
            result.pending_skipped += day_result.pending_skipped;
            result.pending_failed += day_result.pending_failed;
            result.committed_deleted += day_result.committed_deleted;
            result.committed_skipped += day_result.committed_skipped;
            result.committed_failed += day_result.committed_failed;
            result.files_scanned += day_result.files_scanned;

            if current >= end_date {
                break;
            }

            // Move to next day, break if we can't advance (at max date)
            match current.succ_opt() {
                Some(next) => current = next,
                None => break,
            }
        }

        result.duration_ms = start.elapsed().as_millis() as u64;

        tracing::info!(
            pending_deleted = result.pending_deleted,
            committed_deleted = result.committed_deleted,
            files_scanned = result.files_scanned,
            duration_ms = result.duration_ms,
            "Completed event receipt GC"
        );

        Ok(result)
    }

    /// Internal helper to clean receipts in a specific prefix.
    async fn clean_receipts_in_prefix(
        &self,
        prefix: &str,
        retention: Duration,
    ) -> IcebergResult<ReceiptCleanupResult> {
        let now = Utc::now();
        let objects = self
            .storage
            .list(prefix)
            .await
            .map_err(|e| IcebergError::Internal {
                message: format!("Failed to list receipts at {prefix}: {e}"),
            })?;

        let mut result = ReceiptCleanupResult {
            files_scanned: objects.len(),
            ..Default::default()
        };

        for obj in objects {
            // Only process JSON files (case-sensitive is intentional)
            #[allow(clippy::case_sensitive_file_extension_comparisons)]
            if !obj
                .path
                .strip_prefix(prefix)
                .is_some_and(|name| name.ends_with(".json") && !name.contains(['/', '\\', '%']))
            {
                continue;
            }

            // Check age
            let last_modified = obj.last_modified.unwrap_or_else(Utc::now);
            if now - last_modified < retention {
                result.skipped += 1;
                continue;
            }

            // Delete
            match self.storage.delete(&obj.path).await {
                Ok(()) => {
                    tracing::debug!(path = %obj.path, "Deleted expired receipt");
                    result.deleted += 1;
                }
                Err(e) => {
                    tracing::warn!(path = %obj.path, error = %e, "Failed to delete receipt");
                    result.failed += 1;
                }
            }
        }

        Ok(result)
    }
}

/// Result of cleaning receipts in a single prefix.
#[derive(Debug, Clone, Default)]
pub struct ReceiptCleanupResult {
    /// Number of receipts deleted.
    pub deleted: usize,
    /// Number of receipts skipped (too recent).
    pub skipped: usize,
    /// Number of receipts that failed to delete.
    pub failed: usize,
    /// Total files scanned.
    pub files_scanned: usize,
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::case_sensitive_file_extension_comparisons)]
// Test doubles in this module intentionally stub trait methods that the
// covered scenarios never call (#331).
#[allow(clippy::unimplemented)]
mod tests {
    use super::*;
    use arco_core::storage::{MemoryBackend, ObjectMeta, WriteResult};
    use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
    use async_trait::async_trait;
    use bytes::Bytes;

    // Mock PointerStore for testing
    struct MockPointerStore;

    #[async_trait]
    impl PointerStore for MockPointerStore {
        async fn load(
            &self,
            _table_uuid: &Uuid,
        ) -> IcebergResult<Option<(crate::pointer::IcebergTablePointer, ObjectVersion)>> {
            Ok(None)
        }

        async fn create(
            &self,
            _table_uuid: &Uuid,
            _pointer: &crate::pointer::IcebergTablePointer,
        ) -> IcebergResult<crate::pointer::CasResult> {
            unimplemented!("not needed for listing tests")
        }

        async fn compare_and_swap(
            &self,
            _table_uuid: &Uuid,
            _expected_version: &ObjectVersion,
            _new_pointer: &crate::pointer::IcebergTablePointer,
        ) -> IcebergResult<crate::pointer::CasResult> {
            unimplemented!("not needed for listing tests")
        }

        async fn delete(
            &self,
            _table_uuid: &Uuid,
            _expected_version: &ObjectVersion,
        ) -> IcebergResult<crate::pointer::CasResult> {
            unimplemented!("not needed for listing tests")
        }

        async fn list_all(&self) -> IcebergResult<Vec<Uuid>> {
            Ok(vec![])
        }
    }

    // ========================================================================
    // Task 6: Marker Listing Tests
    // ========================================================================

    #[tokio::test]
    async fn test_list_markers_empty() {
        let storage = Arc::new(MemoryBackend::new());
        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(storage, pointer_store);

        let table_uuid = Uuid::new_v4();
        let entries = gc.list_markers(&table_uuid).await.expect("list");

        assert!(entries.is_empty());
    }

    #[tokio::test]
    async fn test_list_markers_finds_all_markers() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        // Create 3 markers with different statuses
        for i in 0..3 {
            let key = format!("key_{i}");
            let key_hash = IdempotencyMarker::hash_key(&key);
            let path = IdempotencyMarker::storage_path(&table_uuid, &key_hash);

            let marker = IdempotencyMarker::new_in_progress(
                key,
                table_uuid,
                format!("request_hash_{i}"),
                "base.json".to_string(),
                format!("new_{i}.json"),
            );

            let bytes = serde_json::to_vec(&marker).expect("serialize");
            storage
                .put(
                    &path,
                    Bytes::from(bytes),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("put");
        }

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let entries = gc.list_markers(&table_uuid).await.expect("list");

        assert_eq!(entries.len(), 3);
        // Verify ordering is deterministic (by path)
        for i in 0..2 {
            assert!(entries[i].path < entries[i + 1].path);
        }
    }

    #[tokio::test]
    async fn test_list_all_markers_groups_by_table() {
        let storage = Arc::new(MemoryBackend::new());
        let table1 = Uuid::new_v4();
        let table2 = Uuid::new_v4();

        // Create 2 markers for table1
        for i in 0..2 {
            let key = format!("key_t1_{i}");
            let key_hash = IdempotencyMarker::hash_key(&key);
            let path = IdempotencyMarker::storage_path(&table1, &key_hash);

            let marker = IdempotencyMarker::new_in_progress(
                key,
                table1,
                format!("hash_{i}"),
                "base.json".to_string(),
                format!("new_{i}.json"),
            );

            let bytes = serde_json::to_vec(&marker).expect("serialize");
            storage
                .put(
                    &path,
                    Bytes::from(bytes),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("put");
        }

        // Create 3 markers for table2
        for i in 0..3 {
            let key = format!("key_t2_{i}");
            let key_hash = IdempotencyMarker::hash_key(&key);
            let path = IdempotencyMarker::storage_path(&table2, &key_hash);

            let marker = IdempotencyMarker::new_in_progress(
                key,
                table2,
                format!("hash_{i}"),
                "base.json".to_string(),
                format!("new_{i}.json"),
            );

            let bytes = serde_json::to_vec(&marker).expect("serialize");
            storage
                .put(
                    &path,
                    Bytes::from(bytes),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("put");
        }

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let result = gc.list_all_markers().await.expect("list_all");

        assert_eq!(result.total_count, 5);
        assert_eq!(result.by_table.len(), 2);
        assert_eq!(result.by_table.get(&table1).map_or(0, Vec::len), 2);
        assert_eq!(result.by_table.get(&table2).map_or(0, Vec::len), 3);
    }

    #[tokio::test]
    async fn test_list_markers_ignores_non_json_files() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        // Create a valid marker
        let key = "valid_key";
        let key_hash = IdempotencyMarker::hash_key(key);
        let path = IdempotencyMarker::storage_path(&table_uuid, &key_hash);

        let marker = IdempotencyMarker::new_in_progress(
            key.to_string(),
            table_uuid,
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );

        let bytes = serde_json::to_vec(&marker).expect("serialize");
        storage
            .put(
                &path,
                Bytes::from(bytes),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        // Create a non-JSON file in the same directory
        storage
            .put(
                &format!(
                    "{}ab/some_file.txt",
                    iceberg_idempotency_table_prefix(&table_uuid)
                ),
                Bytes::from("not a marker"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let entries = gc.list_markers(&table_uuid).await.expect("list");

        // Should only find the JSON marker
        assert_eq!(entries.len(), 1);
        assert!(entries[0].path.ends_with(".json"));
    }

    #[tokio::test]
    async fn test_list_markers_handles_parse_errors_gracefully() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        // Create a valid marker
        let key = "valid_key";
        let key_hash = IdempotencyMarker::hash_key(key);
        let valid_path = IdempotencyMarker::storage_path(&table_uuid, &key_hash);

        let marker = IdempotencyMarker::new_in_progress(
            key.to_string(),
            table_uuid,
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );

        let bytes = serde_json::to_vec(&marker).expect("serialize");
        storage
            .put(
                &valid_path,
                Bytes::from(bytes),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        // Create an invalid JSON file
        storage
            .put(
                &format!(
                    "{}ba/invalid.json",
                    iceberg_idempotency_table_prefix(&table_uuid)
                ),
                Bytes::from("not valid json"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let entries = gc.list_markers(&table_uuid).await.expect("list");

        // Should only return the valid marker
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].marker.idempotency_key, "valid_key");

        let all_markers = gc.list_all_markers().await.expect("list_all");
        assert_eq!(all_markers.parse_errors, 1);
    }

    #[tokio::test]
    async fn test_list_all_markers_detects_path_mismatch() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();
        let other_table = Uuid::new_v4();

        let key = "valid_key";
        let key_hash = IdempotencyMarker::hash_key(key);
        let path = IdempotencyMarker::storage_path(&other_table, &key_hash);

        let marker = IdempotencyMarker::new_in_progress(
            key.to_string(),
            table_uuid,
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );

        let bytes = serde_json::to_vec(&marker).expect("serialize");
        storage
            .put(
                &path,
                Bytes::from(bytes),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let result = gc.list_all_markers().await.expect("list_all");
        assert_eq!(result.total_count, 0);
        assert_eq!(result.path_mismatches, 1);
    }

    // ========================================================================
    // GC Eligibility Tests (prerequisite for Task 7)
    // ========================================================================

    #[test]
    fn test_idempotency_gc_config_parses_lifetime() {
        let config = IdempotencyGcConfig::default().with_idempotency_key_lifetime(Some("PT2H"));
        assert_eq!(config.marker_lifetime, Duration::hours(2));

        let config = IdempotencyGcConfig::default().with_idempotency_key_lifetime(Some("P1DT1H"));
        assert_eq!(config.marker_lifetime, Duration::hours(25));

        let config = IdempotencyGcConfig::default().with_idempotency_key_lifetime(Some("P1M"));
        assert_eq!(config.marker_lifetime, Duration::hours(24));
    }

    #[test]
    fn test_committed_marker_eligible_after_lifetime_plus_grace() {
        let storage = Arc::new(MemoryBackend::new());
        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(storage, pointer_store);

        let mut marker = IdempotencyMarker::new_in_progress(
            "key".to_string(),
            Uuid::new_v4(),
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );
        marker = marker.finalize_committed("new.json".to_string());

        // Set committed_at to 49 hours ago (past 48h threshold = 24h lifetime + 24h grace)
        marker.committed_at = Some(Utc::now() - Duration::hours(49));

        // With default lifetime (24h) + grace (24h) = 48h, this should be eligible
        assert!(gc.is_eligible_for_gc(&marker, Utc::now()));

        // Set committed_at to 1 day ago - not yet eligible
        marker.committed_at = Some(Utc::now() - Duration::hours(24));
        assert!(!gc.is_eligible_for_gc(&marker, Utc::now()));
    }

    #[test]
    fn test_in_progress_marker_eligible_after_timeout_plus_grace() {
        let storage = Arc::new(MemoryBackend::new());
        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(storage, pointer_store);

        let mut marker = IdempotencyMarker::new_in_progress(
            "key".to_string(),
            Uuid::new_v4(),
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );

        // Set started_at to 25 hours ago (timeout 10min + grace 24h = 24h10m)
        marker.started_at = Utc::now() - Duration::hours(25);
        assert!(gc.is_eligible_for_gc(&marker, Utc::now()));

        // Set started_at to 1 hour ago - not yet eligible
        marker.started_at = Utc::now() - Duration::hours(1);
        assert!(!gc.is_eligible_for_gc(&marker, Utc::now()));
    }

    #[test]
    fn test_failed_marker_eligible_after_lifetime_plus_grace() {
        use crate::error::IcebergErrorResponse;

        let storage = Arc::new(MemoryBackend::new());
        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(storage, pointer_store);

        let mut marker = IdempotencyMarker::new_in_progress(
            "key".to_string(),
            Uuid::new_v4(),
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );

        let error = IcebergErrorResponse {
            error: crate::error::IcebergErrorDetail {
                message: "conflict".to_string(),
                error_type: "CommitFailedException".to_string(),
                code: 409,
            },
        };
        marker = marker.finalize_failed(409, error);

        // Set failed_at to 49 hours ago (past 48h threshold = 24h lifetime + 24h grace)
        marker.failed_at = Some(Utc::now() - Duration::hours(49));

        assert!(gc.is_eligible_for_gc(&marker, Utc::now()));
    }

    // ========================================================================
    // Task 7: GC Cleanup Tests
    // ========================================================================

    /// Helper to create an expired committed marker.
    async fn create_expired_committed_marker(
        storage: &MemoryBackend,
        table_uuid: Uuid,
        key: &str,
    ) -> String {
        let key_hash = IdempotencyMarker::hash_key(key);
        let path = IdempotencyMarker::storage_path(&table_uuid, &key_hash);

        let mut marker = IdempotencyMarker::new_in_progress(
            key.to_string(),
            table_uuid,
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );
        marker = marker.finalize_committed("new.json".to_string());
        // Set committed_at to 3 days ago (past 48h expiry)
        marker.committed_at = Some(Utc::now() - Duration::hours(72));

        let bytes = serde_json::to_vec(&marker).expect("serialize");
        storage
            .put(
                &path,
                Bytes::from(bytes),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        path
    }

    /// Helper to create a fresh committed marker (not yet eligible for GC).
    async fn create_fresh_committed_marker(
        storage: &MemoryBackend,
        table_uuid: Uuid,
        key: &str,
    ) -> String {
        let key_hash = IdempotencyMarker::hash_key(key);
        let path = IdempotencyMarker::storage_path(&table_uuid, &key_hash);

        let mut marker = IdempotencyMarker::new_in_progress(
            key.to_string(),
            table_uuid,
            "hash".to_string(),
            "base.json".to_string(),
            "new.json".to_string(),
        );
        marker = marker.finalize_committed("new.json".to_string());
        // Leave committed_at at now (not expired)

        let bytes = serde_json::to_vec(&marker).expect("serialize");
        storage
            .put(
                &path,
                Bytes::from(bytes),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        path
    }

    #[tokio::test]
    async fn test_clean_table_retains_expired_terminal_markers() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        let path1 = create_expired_committed_marker(&storage, table_uuid, "expired_1").await;
        let error = IcebergError::commit_conflict("terminal conflict");
        let mut failed = expired_in_progress_marker(table_uuid, "new.json")
            .finalize_failed(409, crate::error::IcebergErrorResponse::from(&error));
        failed.failed_at = Some(Utc::now() - Duration::hours(72));
        let path2 = put_marker(storage.as_ref(), &failed).await;

        let committed_before = storage.get(&path1).await.expect("committed marker");
        let failed_before = storage.get(&path2).await.expect("failed marker");

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let result = gc.clean_table(&table_uuid).await.expect("clean_table");

        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 2);
        assert_eq!(result.failed, 0);
        assert_eq!(result.marked_failed, 0);
        assert_eq!(result.retained_in_progress, 0);
        assert_eq!(result.finalized_committed, 0);
        assert_eq!(storage.get(&path1).await.unwrap(), committed_before);
        assert_eq!(storage.get(&path2).await.unwrap(), failed_before);
    }

    #[tokio::test]
    async fn test_clean_table_skips_fresh_markers() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        // Create 1 expired and 1 fresh marker
        let expired_path = create_expired_committed_marker(&storage, table_uuid, "expired").await;
        let fresh_path = create_fresh_committed_marker(&storage, table_uuid, "fresh").await;

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let result = gc.clean_table(&table_uuid).await.expect("clean_table");

        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 2);
        assert_eq!(result.failed, 0);

        assert!(storage.head(&expired_path).await.expect("head").is_some());
        assert!(storage.head(&fresh_path).await.expect("head").is_some());
    }

    #[tokio::test]
    async fn test_clean_all_handles_multiple_tables() {
        let storage = Arc::new(MemoryBackend::new());
        let table1 = Uuid::new_v4();
        let table2 = Uuid::new_v4();

        // Create expired markers in both tables
        create_expired_committed_marker(&storage, table1, "t1_expired").await;
        create_expired_committed_marker(&storage, table2, "t2_expired_1").await;
        create_expired_committed_marker(&storage, table2, "t2_expired_2").await;

        // Create fresh marker in table1
        create_fresh_committed_marker(&storage, table1, "t1_fresh").await;

        let pointer_store = Arc::new(MockPointerStore);
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

        let report = gc.clean_all().await.expect("clean_all");

        assert_eq!(report.tables.len(), 2);
        assert_eq!(report.total_deleted, 0);
        assert_eq!(report.total_skipped, 4);
        assert_eq!(report.total_failed, 0);
        assert_eq!(report.total_marked_failed, 0);
        assert_eq!(report.total_retained_in_progress, 0);
        assert_eq!(report.total_finalized_committed, 0);
    }

    fn expired_in_progress_marker(table_uuid: Uuid, location: &str) -> IdempotencyMarker {
        let mut marker = IdempotencyMarker::new_in_progress(
            "expired_claim".into(),
            table_uuid,
            "hash".into(),
            "base.json".into(),
            location.into(),
        );
        marker.started_at = Utc::now() - Duration::hours(48);
        marker
    }

    async fn put_marker(storage: &impl StorageBackend, marker: &IdempotencyMarker) -> String {
        let path =
            IdempotencyMarker::storage_path(&marker.table_uuid, &marker.idempotency_key_hash);
        storage
            .put(
                &path,
                Bytes::from(serde_json::to_vec(marker).expect("serialize marker")),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put marker");
        path
    }

    #[tokio::test]
    async fn test_clean_in_progress_marker_retained_when_pointer_is_missing() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();
        let marker = expired_in_progress_marker(table_uuid, "new.json");
        let path = put_marker(storage.as_ref(), &marker).await;
        let before = storage.get(&path).await.expect("marker before GC");

        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), Arc::new(MockPointerStore));
        assert_eq!(
            gc.check_in_progress_action(&marker).await.expect("check"),
            InProgressAction::PointerNotFound
        );
        let report = gc.clean_all().await.expect("clean_all");

        assert_eq!(report.total_deleted, 0);
        assert_eq!(report.total_skipped, 1);
        assert_eq!(report.total_failed, 0);
        assert_eq!(report.total_retained_in_progress, 1);
        assert_eq!(report.total_finalized_committed, 0);
        assert_eq!(report.tables[0].retained_in_progress, 1);
        assert_eq!(storage.get(&path).await.expect("marker retained"), before);
    }

    /// Mock `PointerStore` that returns a specific pointer.
    struct MockPointerStoreWithPointer {
        table_uuid: Uuid,
        metadata_location: String,
    }

    #[async_trait]
    impl PointerStore for MockPointerStoreWithPointer {
        async fn load(
            &self,
            table_uuid: &Uuid,
        ) -> IcebergResult<Option<(crate::pointer::IcebergTablePointer, ObjectVersion)>> {
            if *table_uuid == self.table_uuid {
                let pointer = crate::pointer::IcebergTablePointer::new(
                    self.table_uuid,
                    self.metadata_location.clone(),
                );
                Ok(Some((pointer, ObjectVersion::new("v1"))))
            } else {
                Ok(None)
            }
        }

        async fn create(
            &self,
            _table_uuid: &Uuid,
            _pointer: &crate::pointer::IcebergTablePointer,
        ) -> IcebergResult<crate::pointer::CasResult> {
            unimplemented!()
        }

        async fn compare_and_swap(
            &self,
            _table_uuid: &Uuid,
            _expected_version: &ObjectVersion,
            _new_pointer: &crate::pointer::IcebergTablePointer,
        ) -> IcebergResult<crate::pointer::CasResult> {
            unimplemented!()
        }

        async fn delete(
            &self,
            _table_uuid: &Uuid,
            _expected_version: &ObjectVersion,
        ) -> IcebergResult<crate::pointer::CasResult> {
            unimplemented!()
        }

        async fn list_all(&self) -> IcebergResult<Vec<Uuid>> {
            Ok(vec![self.table_uuid])
        }
    }

    #[tokio::test]
    async fn test_check_in_progress_action_retains_uncertain() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        let marker = IdempotencyMarker::new_in_progress(
            "key".to_string(),
            table_uuid,
            "hash".to_string(),
            "base.json".to_string(),
            "old_metadata.json".to_string(), // Different from pointer
        );

        // Pointer points to different metadata
        let pointer_store = Arc::new(MockPointerStoreWithPointer {
            table_uuid,
            metadata_location: "new_metadata.json".to_string(),
        });

        let gc = IdempotencyGarbageCollector::new(storage, pointer_store);
        let action = gc.check_in_progress_action(&marker).await.expect("check");

        assert_eq!(action, InProgressAction::RetainUncertain);
    }

    #[tokio::test]
    async fn test_check_in_progress_action_finalize_committed() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        let marker = IdempotencyMarker::new_in_progress(
            "key".to_string(),
            table_uuid,
            "hash".to_string(),
            "base.json".to_string(),
            "same_metadata.json".to_string(), // Same as pointer
        );

        // Pointer points to same metadata as marker
        let pointer_store = Arc::new(MockPointerStoreWithPointer {
            table_uuid,
            metadata_location: "same_metadata.json".to_string(),
        });

        let gc = IdempotencyGarbageCollector::new(storage, pointer_store);
        let action = gc.check_in_progress_action(&marker).await.expect("check");

        assert_eq!(action, InProgressAction::FinalizeCommitted);
    }

    #[tokio::test]
    async fn test_clean_in_progress_marker_retained_when_transaction_lookup_fails() {
        use crate::pointer::{IcebergTablePointer, PendingPointerUpdate, PointerStoreImpl};
        use crate::transactions::TransactionRecord;

        let storage = Arc::new(TracingMemoryBackend::new());
        let table_uuid = Uuid::new_v4();
        let marker = expired_in_progress_marker(table_uuid, "current.json");
        let path = put_marker(storage.as_ref(), &marker).await;
        let before = storage.get(&path).await.expect("marker before GC");

        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));
        let tx_id = "pending-tx".to_string();
        let pointer = IcebergTablePointer::new(table_uuid, marker.metadata_location).with_pending(
            PendingPointerUpdate {
                tx_id: tx_id.clone(),
                metadata_location: "pending.json".into(),
                snapshot_id: None,
                last_sequence_number: 1,
                prepared_at: Utc::now(),
            },
        );
        pointer_store
            .create(&table_uuid, &pointer)
            .await
            .expect("create pointer");
        storage.inject_failure(TransactionRecord::storage_path(&tx_id));

        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);
        let result = gc.clean_table(&table_uuid).await.expect("clean_table");

        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 0);
        assert_eq!(result.failed, 1);
        assert_eq!(result.retained_in_progress, 1);
        assert_eq!(result.finalized_committed, 0);
        assert_eq!(storage.get(&path).await.expect("marker retained"), before);
    }

    // This backend returns a stale listing version and can install a takeover after the bound read.
    struct StaleListingBackend {
        inner: TracingMemoryBackend,
        takeover: Option<IdempotencyMarker>,
        unsupported_operation: Option<&'static str>,
    }

    #[async_trait]
    impl StorageBackend for StaleListingBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_bounded_with_meta(
            &self,
            path: &str,
            max_bytes: usize,
        ) -> arco_core::Result<(Bytes, ObjectMeta)> {
            if let Some(operation) = self.unsupported_operation {
                return Err(StorageError::UnsupportedOperation { operation });
            }
            // TracingMemoryBackend's head and get do not suspend, and these tests have one task.
            let meta = self.inner.head(path).await?.expect("existing marker");
            let bytes = self.inner.get(path).await?;
            assert!(bytes.len() <= max_bytes);
            if let Some(takeover) = &self.takeover {
                put_marker(&self.inner, takeover).await;
            }
            Ok((bytes, meta))
        }

        async fn get_range(
            &self,
            _path: &str,
            _range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            unimplemented!()
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: arco_core::storage::WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            // Exercise receipt cleanup against a backend returning unrelated keys.
            let mut listed = self
                .inner
                .list(if prefix.starts_with("events/") {
                    ""
                } else {
                    prefix
                })
                .await?;
            for object in &mut listed {
                object.version = "stale-list-version".into();
                object.last_modified = Some(Utc::now() - Duration::days(100));
            }
            Ok(listed)
        }

        async fn head(&self, _path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            unimplemented!()
        }

        async fn signed_url(
            &self,
            _path: &str,
            _expiry: std::time::Duration,
        ) -> arco_core::Result<String> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn test_clean_in_progress_marker_finalizes_only_at_the_version_bound_to_exact_proof() {
        let table_uuid = Uuid::new_v4();
        let marker = expired_in_progress_marker(table_uuid, "same_metadata.json");
        let takeover = IdempotencyMarker {
            metadata_location: "takeover.json".into(),
            event_id: ulid::Ulid::new(),
            ..marker.clone()
        };
        for replacement in [None, Some(takeover)] {
            let storage = Arc::new(StaleListingBackend {
                inner: TracingMemoryBackend::new(),
                takeover: replacement.clone(),
                unsupported_operation: None,
            });
            let path = put_marker(storage.as_ref(), &marker).await;
            let pointer_store = Arc::new(MockPointerStoreWithPointer {
                table_uuid,
                metadata_location: marker.metadata_location.clone(),
            });
            let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);
            let result = gc.clean_table(&table_uuid).await.expect("clean_table");
            assert_eq!(result.deleted, 0);
            assert_eq!(result.skipped, 1);
            assert_eq!(result.failed, 0);
            assert_eq!(result.marked_failed, 0);
            let bytes = storage.get(&path).await.expect("marker after GC");
            let stored: IdempotencyMarker = serde_json::from_slice(&bytes).expect("marker");

            if let Some(replacement) = replacement {
                assert_eq!(result.retained_in_progress, 1);
                assert_eq!(result.finalized_committed, 0);
                assert_eq!(stored.status, IdempotencyStatus::InProgress);
                assert_eq!(stored.metadata_location, replacement.metadata_location);
                assert_eq!(stored.event_id, replacement.event_id);
            } else {
                assert_eq!(result.retained_in_progress, 0);
                assert_eq!(result.finalized_committed, 1);
                assert_eq!(stored.status, IdempotencyStatus::Committed);
                assert_eq!(stored.event_id, marker.event_id);
                assert_eq!(
                    stored.response_metadata_location.as_deref(),
                    Some(marker.metadata_location.as_str())
                );
            }
        }
    }

    #[tokio::test]
    async fn test_clean_in_progress_marker_reports_terminal_recheck_and_unrelated_unsupported() {
        let table_uuid = Uuid::new_v4();
        let marker = expired_in_progress_marker(table_uuid, "same_metadata.json");
        let terminal = marker
            .clone()
            .finalize_committed(marker.metadata_location.clone());
        for (unsupported_operation, expected) in [
            (None, CleanupOutcome::skipped()),
            (
                Some("get_range"),
                CleanupOutcome::failed().retain_in_progress(),
            ),
        ] {
            let storage = Arc::new(StaleListingBackend {
                inner: TracingMemoryBackend::new(),
                takeover: None,
                unsupported_operation,
            });
            let path = put_marker(storage.as_ref(), &terminal).await;
            let before = storage.inner.head(&path).await.unwrap().unwrap();
            let observed = MarkerListEntry {
                path: path.clone(),
                version: ObjectVersion::new("before-finalization"),
                marker: marker.clone(),
            };
            let pointer_store = Arc::new(MockPointerStoreWithPointer {
                table_uuid,
                metadata_location: marker.metadata_location.clone(),
            });
            let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);

            assert_eq!(
                gc.clean_marker(&observed, Utc::now()).await,
                expected,
                "bounded read error: {unsupported_operation:?}"
            );
            let after = storage.inner.head(&path).await.unwrap().unwrap();
            assert_eq!(after.version, before.version);
        }
    }

    #[tokio::test]
    async fn test_clean_in_progress_marker_retained_without_version_bound_read() {
        let storage = Arc::new(StaleListingBackend {
            inner: TracingMemoryBackend::new(),
            takeover: None,
            unsupported_operation: Some("get_bounded_with_meta"),
        });
        let marker = expired_in_progress_marker(Uuid::new_v4(), "same_metadata.json");
        let path = put_marker(storage.as_ref(), &marker).await;
        let before = storage.get(&path).await.expect("marker before GC");
        let pointer_store = Arc::new(MockPointerStoreWithPointer {
            table_uuid: marker.table_uuid,
            metadata_location: marker.metadata_location,
        });
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), pointer_store);
        let result = gc
            .clean_table(&marker.table_uuid)
            .await
            .expect("clean_table");

        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 1);
        assert_eq!(result.failed, 0);
        assert_eq!(result.retained_in_progress, 1);
        assert_eq!(result.finalized_committed, 0);
        assert_eq!(storage.get(&path).await.expect("marker retained"), before);
    }

    // ========================================================================
    // Task 8: Orphan Metadata Cleanup Tests
    // ========================================================================

    #[tokio::test]
    async fn test_find_orphans_empty_directory() {
        let storage = Arc::new(MemoryBackend::new());
        let cleaner = OrphanMetadataCleaner::new(Arc::clone(&storage));

        let allowlist = HashSet::new();
        let scan = cleaner
            .find_orphans("metadata/", &allowlist)
            .await
            .expect("find_orphans");

        assert!(scan.orphans.is_empty());
        assert_eq!(scan.files_scanned, 0);
    }

    #[tokio::test]
    async fn test_find_orphans_all_in_allowlist() {
        let storage = Arc::new(MemoryBackend::new());

        // Create metadata files
        storage
            .put(
                "metadata/v1.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");
        storage
            .put(
                "metadata/v2.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let cleaner = OrphanMetadataCleaner::new(Arc::clone(&storage));

        let mut allowlist = HashSet::new();
        allowlist.insert("metadata/v1.metadata.json".to_string());
        allowlist.insert("metadata/v2.metadata.json".to_string());

        let scan = cleaner
            .find_orphans("metadata/", &allowlist)
            .await
            .expect("find_orphans");

        assert!(scan.orphans.is_empty());
        assert_eq!(scan.files_scanned, 2);
    }

    #[tokio::test]
    async fn test_find_orphans_detects_orphan() {
        let storage = Arc::new(MemoryBackend::new());

        // Create metadata files
        storage
            .put(
                "metadata/v1.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");
        storage
            .put(
                "metadata/orphan.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let cleaner = OrphanMetadataCleaner::new(Arc::clone(&storage));

        // Only v1 is in the allowlist
        let mut allowlist = HashSet::new();
        allowlist.insert("metadata/v1.metadata.json".to_string());

        let scan = cleaner
            .find_orphans("metadata/", &allowlist)
            .await
            .expect("find_orphans");

        assert_eq!(scan.orphans.len(), 1);
        assert_eq!(scan.orphans[0].path, "metadata/orphan.metadata.json");
    }

    #[tokio::test]
    async fn test_find_orphans_ignores_non_metadata_files() {
        let storage = Arc::new(MemoryBackend::new());

        // Create metadata file and non-metadata file
        storage
            .put(
                "metadata/v1.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");
        storage
            .put(
                "metadata/manifest.avro",
                Bytes::from("avro data"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let cleaner = OrphanMetadataCleaner::new(Arc::clone(&storage));

        // Only v1 is in allowlist
        let mut allowlist = HashSet::new();
        allowlist.insert("metadata/v1.metadata.json".to_string());

        let scan = cleaner
            .find_orphans("metadata/", &allowlist)
            .await
            .expect("find_orphans");

        // The avro file should not be counted as an orphan
        assert!(scan.orphans.is_empty());
        assert_eq!(scan.files_scanned, 2);
    }

    async fn metadata_inventory(
        storage: &TracingMemoryBackend,
        prefix: &str,
    ) -> std::collections::HashMap<String, (Bytes, String)> {
        let mut inventory = std::collections::HashMap::new();
        for object in storage.list(prefix).await.expect("list metadata") {
            let bytes = storage.get(&object.path).await.expect("read metadata");
            inventory.insert(object.path, (bytes, object.version));
        }
        inventory
    }

    #[tokio::test]
    async fn stale_scans_defer_candidates_and_only_delete_dated_receipts() {
        let storage = Arc::new(StaleListingBackend {
            inner: TracingMemoryBackend::new(),
            takeover: None,
            unsupported_operation: None,
        });
        let table = Uuid::new_v4();
        let root = format!("tables/{table}/");
        let log = format!("{root}_delta_log/");
        let date = Utc::now().date_naive();
        let current = "retention/managed-delta-holds/v1/current.json";
        for path in [
            format!("{log}00000000000000000001.json"),
            format!("{root}part.parquet"),
            format!("tables/{}/metadata/v1.metadata.json", Uuid::new_v4()),
            format!("{root}metadata/live.avro"),
            "manifests/root.json".to_string(),
            current.to_string(),
            format!(
                "{}nested/_delta_log/00000000000000000000.json",
                iceberg_pending_receipt_prefix(date)
            ),
        ] {
            storage
                .put(
                    &path,
                    Bytes::from(path.clone()),
                    arco_core::storage::WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        let before = metadata_inventory(&storage.inner, "").await;
        storage.inner.clear_operations();
        let cleaner = OrphanMetadataCleaner::new(Arc::clone(&storage));
        for (prefix, expected) in [
            ("tables/", 2),
            (root.as_str(), 1),
            (log.as_str(), 1),
            ("retention/", 1),
            ("", 5),
        ] {
            let report = cleaner
                .clean_orphans(table, prefix, &HashSet::new())
                .await
                .unwrap();
            assert_eq!(report.orphans_deferred, expected, "{prefix}");
            assert_eq!(report.orphans_deleted, 0);
            assert_eq!(metadata_inventory(&storage.inner, "").await, before);
        }
        let marker = expired_in_progress_marker(table, current);
        let marker_path = put_marker(storage.as_ref(), &marker).await;
        let gc = IdempotencyGarbageCollector::new(Arc::clone(&storage), Arc::new(MockPointerStore));
        assert_eq!(gc.clean_table(&table).await.unwrap().deleted, 0);
        assert!(
            storage
                .inner
                .operations()
                .iter()
                .all(|op| !matches!(op, StorageOp::Delete { .. }))
        );
        let receipts = [
            iceberg_pending_receipt_prefix(date),
            iceberg_committed_receipt_prefix(date),
        ]
        .map(|prefix| format!("{prefix}receipt.json"));
        for path in &receipts {
            storage
                .put(
                    path,
                    Bytes::from_static(b"{}"),
                    arco_core::storage::WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        EventReceiptGarbageCollector::new(Arc::clone(&storage))
            .clean_receipts_for_date(date)
            .await
            .unwrap();
        let deleted: Vec<_> = storage
            .inner
            .operations()
            .into_iter()
            .filter_map(|op| match op {
                StorageOp::Delete { path } => Some(path),
                _ => None,
            })
            .collect();
        assert_eq!(deleted, receipts);
        let mut after = metadata_inventory(&storage.inner, "").await;
        assert!(after.remove(&marker_path).is_some());
        assert_eq!(after, before);
    }

    #[tokio::test]
    async fn test_clean_orphans_defers_old_orphans() {
        let storage = Arc::new(TracingMemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        for (path, body) in [
            ("metadata/v1.metadata.json", r#"{"file":"current"}"#),
            ("metadata/orphan.metadata.json", r#"{"file":"orphan"}"#),
        ] {
            storage
                .put(
                    path,
                    Bytes::from(body),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("put");
        }
        let before = metadata_inventory(&storage, "metadata/").await;
        storage.clear_operations();

        let config = OrphanGcConfig {
            min_age: Duration::zero(),
        };
        let cleaner = OrphanMetadataCleaner::with_config(Arc::clone(&storage), config);
        let allowlist = HashSet::from(["metadata/v1.metadata.json".to_string()]);
        let result = cleaner
            .clean_orphans(table_uuid, "metadata/", &allowlist)
            .await
            .expect("clean_orphans");

        assert_eq!(result.files_scanned, 2);
        assert_eq!(result.orphans_found, 1);
        assert_eq!(result.orphans_deferred, 1);
        assert_eq!(result.orphans_skipped, 0);
        assert_eq!(result.orphans_deleted, 0);
        assert_eq!(result.orphans_failed, 0);
        assert!(
            !storage
                .operations()
                .iter()
                .any(|op| matches!(op, StorageOp::Delete { .. }))
        );
        assert_eq!(metadata_inventory(&storage, "metadata/").await, before);
    }

    #[tokio::test]
    async fn test_clean_orphans_skips_recent_orphans() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        // Create an orphan (it will have a recent timestamp)
        storage
            .put(
                "metadata/orphan.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        // Use default config which requires 24h minimum age
        let cleaner = OrphanMetadataCleaner::new(Arc::clone(&storage));

        let allowlist = HashSet::new();

        let result = cleaner
            .clean_orphans(table_uuid, "metadata/", &allowlist)
            .await
            .expect("clean_orphans");

        // Should find the orphan but skip it (too recent)
        assert_eq!(result.orphans_found, 1);
        assert_eq!(result.orphans_deleted, 0);
        assert_eq!(result.orphans_skipped, 1);
        assert_eq!(result.orphans_deferred, 0);

        // Orphan should still exist
        assert!(
            storage
                .head("metadata/orphan.metadata.json")
                .await
                .expect("head")
                .is_some()
        );
    }

    #[tokio::test]
    async fn test_clean_orphans_multiple_files() {
        let storage = Arc::new(MemoryBackend::new());
        let table_uuid = Uuid::new_v4();

        // Create valid and orphan files
        for i in 1..=3 {
            storage
                .put(
                    &format!("metadata/v{i}.metadata.json"),
                    Bytes::from("{}"),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("put");
        }
        for i in 1..=2 {
            storage
                .put(
                    &format!("metadata/orphan{i}.metadata.json"),
                    Bytes::from("{}"),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("put");
        }

        let config = OrphanGcConfig {
            min_age: Duration::zero(),
        };
        let cleaner = OrphanMetadataCleaner::with_config(Arc::clone(&storage), config);

        // Only v1-v3 are in allowlist
        let mut allowlist = HashSet::new();
        for i in 1..=3 {
            allowlist.insert(format!("metadata/v{i}.metadata.json"));
        }

        let result = cleaner
            .clean_orphans(table_uuid, "metadata/", &allowlist)
            .await
            .expect("clean_orphans");

        assert_eq!(result.orphans_found, 2);
        assert_eq!(result.orphans_deferred, 2);
        assert_eq!(result.orphans_deleted, 0);
        assert_eq!(result.files_scanned, 5);
    }

    // ========================================================================
    // Task 8.1: Metadata GC Planner Tests
    // ========================================================================

    fn metadata_json(table_uuid: Uuid, metadata_log: &str, properties: &str) -> String {
        format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "{table_uuid}",
                "location": "gs://bucket/warehouse/table",
                "last-sequence-number": 3,
                "last-updated-ms": 1704067200000,
                "last-column-id": 3,
                "current-schema-id": 0,
                "schemas": [],
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": {metadata_log},
                "properties": {properties},
                "default-spec-id": 0,
                "partition-specs": [],
                "last-partition-id": 0,
                "default-sort-order-id": 0,
                "sort-orders": []
            }}"#
        )
    }

    #[test]
    fn test_metadata_retention_policy_parses_properties() {
        let table_uuid = Uuid::new_v4();
        let json = metadata_json(
            table_uuid,
            "[]",
            r#"{"metadata.previous-versions-max":"5","metadata.delete-after-commit":"true"}"#,
        );
        let metadata: TableMetadata = serde_json::from_str(&json).expect("parse metadata");

        let policy = MetadataRetentionPolicy::from_metadata(&metadata);
        assert_eq!(policy.previous_versions_max, 5);
        assert!(policy.delete_after_commit);

        let json = metadata_json(
            table_uuid,
            "[]",
            r#"{"metadata.previous-versions-max":"nope","metadata.delete-after-commit":"maybe"}"#,
        );
        let metadata: TableMetadata = serde_json::from_str(&json).expect("parse metadata");
        let policy = MetadataRetentionPolicy::from_metadata(&metadata);
        assert_eq!(policy.previous_versions_max, DEFAULT_PREVIOUS_VERSIONS_MAX);
        assert!(!policy.delete_after_commit);
    }

    #[tokio::test]
    async fn test_metadata_gc_plan_respects_previous_versions_max() {
        use crate::pointer::PointerStoreImpl;

        let storage = Arc::new(MemoryBackend::new());
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));

        let table_uuid = Uuid::new_v4();
        let current_location = "warehouse/table/metadata/v3.metadata.json";

        let metadata_log = r#"[
            {"metadata-file": "warehouse/table/metadata/v1.metadata.json", "timestamp-ms": 1},
            {"metadata-file": "warehouse/table/metadata/v2.metadata.json", "timestamp-ms": 2}
        ]"#;
        let properties =
            r#"{"metadata.previous-versions-max":"1","metadata.delete-after-commit":"true"}"#;
        let json = metadata_json(table_uuid, metadata_log, properties);

        storage
            .put(
                current_location,
                Bytes::from(json),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let pointer =
            crate::pointer::IcebergTablePointer::new(table_uuid, current_location.to_string());
        pointer_store
            .create(&table_uuid, &pointer)
            .await
            .expect("create pointer");

        let planner = MetadataGcPlanner::new(storage, pointer_store);
        let plan = planner
            .plan_for_table(&table_uuid, "acme", "prod")
            .await
            .expect("plan");

        assert!(plan.allowlist.contains(current_location));
        assert!(
            plan.allowlist
                .contains("warehouse/table/metadata/v2.metadata.json")
        );
        assert!(
            !plan
                .allowlist
                .contains("warehouse/table/metadata/v1.metadata.json")
        );
        assert_eq!(plan.metadata_prefix, "warehouse/table/metadata/");
    }

    #[tokio::test]
    async fn test_metadata_gc_clean_table_skips_when_delete_after_commit_false() {
        use crate::pointer::PointerStoreImpl;

        let storage = Arc::new(TracingMemoryBackend::new());
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));

        let table_uuid = Uuid::new_v4();
        let current_location = "warehouse/table/metadata/v1.metadata.json";
        let properties = r#"{"metadata.delete-after-commit":"false"}"#;
        let json = metadata_json(table_uuid, "[]", properties);

        storage
            .put(
                current_location,
                Bytes::from(json),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put metadata");

        let pointer =
            crate::pointer::IcebergTablePointer::new(table_uuid, current_location.to_string());
        pointer_store
            .create(&table_uuid, &pointer)
            .await
            .expect("create pointer");

        storage.clear_operations();
        let planner = MetadataGcPlanner::new(Arc::clone(&storage), pointer_store);
        let result = planner
            .clean_table(&table_uuid, "acme", "prod")
            .await
            .expect("clean table");

        assert!(result.skipped_due_to_policy);
        assert!(result.orphan_result.is_none());
        assert!(!result.delete_after_commit);
        assert!(
            !storage
                .operations()
                .iter()
                .any(|op| matches!(op, StorageOp::List { .. } | StorageOp::Delete { .. }))
        );
    }

    #[tokio::test]
    async fn test_metadata_gc_clean_table_defers_orphans() {
        use crate::pointer::PointerStoreImpl;

        let storage = Arc::new(TracingMemoryBackend::new());
        let pointer_store = Arc::new(PointerStoreImpl::new(Arc::clone(&storage)));

        let table_uuid = Uuid::new_v4();
        let current_location = "warehouse/table/metadata/v2.metadata.json";
        let metadata_log = r#"[
            {"metadata-file": "warehouse/table/metadata/v1.metadata.json", "timestamp-ms": 1}
        ]"#;
        let properties = r#"{"metadata.delete-after-commit":"true"}"#;
        let json = metadata_json(table_uuid, metadata_log, properties);

        storage
            .put(
                current_location,
                Bytes::from(json),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put metadata");
        storage
            .put(
                "warehouse/table/metadata/v1.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put v1");
        storage
            .put(
                "warehouse/table/metadata/orphan.metadata.json",
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put orphan");

        let pointer =
            crate::pointer::IcebergTablePointer::new(table_uuid, current_location.to_string());
        pointer_store
            .create(&table_uuid, &pointer)
            .await
            .expect("create pointer");

        let config = OrphanGcConfig {
            min_age: Duration::zero(),
        };
        let prefix = "warehouse/table/metadata/";
        let before = metadata_inventory(&storage, prefix).await;
        storage.clear_operations();

        let planner = MetadataGcPlanner::with_config(Arc::clone(&storage), pointer_store, config);
        let result = planner
            .clean_table(&table_uuid, "acme", "prod")
            .await
            .expect("clean table");

        assert!(result.delete_after_commit);
        assert!(!result.skipped_due_to_policy);
        let orphan_result = result.orphan_result.expect("orphan result");
        assert_eq!(orphan_result.files_scanned, 3);
        assert_eq!(orphan_result.orphans_found, 1);
        assert_eq!(orphan_result.orphans_deferred, 1);
        assert_eq!(orphan_result.orphans_skipped, 0);
        assert_eq!(orphan_result.orphans_deleted, 0);
        assert_eq!(orphan_result.orphans_failed, 0);
        assert!(
            !storage
                .operations()
                .iter()
                .any(|op| matches!(op, StorageOp::Delete { .. }))
        );
        assert_eq!(metadata_inventory(&storage, prefix).await, before);
    }

    // ========================================================================
    // Task 9: Event Receipt GC Tests
    // ========================================================================

    #[tokio::test]
    async fn test_event_receipt_gc_config_defaults() {
        let config = EventReceiptGcConfig::default();
        assert_eq!(config.pending_retention, Duration::hours(24));
        assert_eq!(config.committed_retention, Duration::days(90));
    }

    #[tokio::test]
    async fn test_clean_pending_receipts_empty() {
        let storage = Arc::new(MemoryBackend::new());
        let gc = EventReceiptGarbageCollector::new(Arc::clone(&storage));

        let date = chrono::NaiveDate::from_ymd_opt(2025, 1, 15).expect("valid date");
        let result = gc.clean_pending_receipts(date).await.expect("clean");

        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 0);
        assert_eq!(result.files_scanned, 0);
    }

    #[tokio::test]
    async fn test_clean_pending_receipts_skips_recent() {
        let storage = Arc::new(MemoryBackend::new());

        let date = chrono::NaiveDate::from_ymd_opt(2025, 1, 15).expect("valid date");
        let pending_path = format!("{}abc123.json", iceberg_pending_receipt_prefix(date));

        storage
            .put(
                &pending_path,
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let gc = EventReceiptGarbageCollector::new(Arc::clone(&storage));
        let result = gc.clean_pending_receipts(date).await.expect("clean");

        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 1);
        assert_eq!(result.files_scanned, 1);

        assert!(storage.head(&pending_path).await.expect("head").is_some());
    }

    #[tokio::test]
    async fn test_clean_pending_receipts_deletes_old() {
        let storage = Arc::new(MemoryBackend::new());

        let date = chrono::NaiveDate::from_ymd_opt(2025, 1, 15).expect("valid date");
        let pending_path = format!("{}abc123.json", iceberg_pending_receipt_prefix(date));

        storage
            .put(
                &pending_path,
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let config = EventReceiptGcConfig {
            pending_retention: Duration::zero(),
            committed_retention: Duration::zero(),
        };
        let gc = EventReceiptGarbageCollector::with_config(Arc::clone(&storage), config);

        let result = gc.clean_pending_receipts(date).await.expect("clean");

        assert_eq!(result.deleted, 1);
        assert_eq!(result.skipped, 0);

        assert!(storage.head(&pending_path).await.expect("head").is_none());
    }

    #[tokio::test]
    async fn test_clean_committed_receipts_respects_90_day_retention() {
        let storage = Arc::new(MemoryBackend::new());

        let date = chrono::NaiveDate::from_ymd_opt(2025, 1, 15).expect("valid date");
        let committed_path = format!("{}abc123.json", iceberg_committed_receipt_prefix(date));

        storage
            .put(
                &committed_path,
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let gc = EventReceiptGarbageCollector::new(Arc::clone(&storage));
        let result = gc.clean_committed_receipts(date).await.expect("clean");

        // Should skip (too recent, less than 90 days)
        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 1);
    }

    #[tokio::test]
    async fn test_clean_receipts_for_date_combines_results() {
        let storage = Arc::new(MemoryBackend::new());

        let date = chrono::NaiveDate::from_ymd_opt(2025, 1, 15).expect("valid date");
        let pending_path = format!("{}pending1.json", iceberg_pending_receipt_prefix(date));
        let committed_path = format!("{}committed1.json", iceberg_committed_receipt_prefix(date));

        storage
            .put(
                &pending_path,
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");
        storage
            .put(
                &committed_path,
                Bytes::from("{}"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let config = EventReceiptGcConfig {
            pending_retention: Duration::zero(),
            committed_retention: Duration::zero(),
        };
        let gc = EventReceiptGarbageCollector::with_config(Arc::clone(&storage), config);

        let result = gc.clean_receipts_for_date(date).await.expect("clean");

        assert_eq!(result.pending_deleted, 1);
        assert_eq!(result.committed_deleted, 1);
        assert_eq!(result.files_scanned, 2);
    }

    #[tokio::test]
    async fn test_clean_receipts_for_date_range() {
        let storage = Arc::new(MemoryBackend::new());

        for day in 15..=17 {
            let date = chrono::NaiveDate::from_ymd_opt(2025, 1, day).expect("valid date");
            let path = format!("{}receipt.json", iceberg_pending_receipt_prefix(date));
            storage
                .put(
                    &path,
                    Bytes::from("{}"),
                    arco_core::storage::WritePrecondition::None,
                )
                .await
                .expect("put");
        }

        let config = EventReceiptGcConfig {
            pending_retention: Duration::zero(),
            committed_retention: Duration::zero(),
        };
        let gc = EventReceiptGarbageCollector::with_config(Arc::clone(&storage), config);

        let start = chrono::NaiveDate::from_ymd_opt(2025, 1, 15).expect("valid date");
        let end = chrono::NaiveDate::from_ymd_opt(2025, 1, 17).expect("valid date");
        let result = gc
            .clean_receipts_for_date_range(start, end)
            .await
            .expect("clean");

        assert_eq!(result.pending_deleted, 3);
        assert_eq!(result.files_scanned, 3);
    }

    #[tokio::test]
    async fn test_event_receipt_gc_ignores_non_json() {
        let storage = Arc::new(MemoryBackend::new());

        let date = chrono::NaiveDate::from_ymd_opt(2025, 1, 15).expect("valid date");
        let path = format!("{}readme.txt", iceberg_pending_receipt_prefix(date));

        storage
            .put(
                &path,
                Bytes::from("text"),
                arco_core::storage::WritePrecondition::None,
            )
            .await
            .expect("put");

        let config = EventReceiptGcConfig {
            pending_retention: Duration::zero(),
            committed_retention: Duration::zero(),
        };
        let gc = EventReceiptGarbageCollector::with_config(Arc::clone(&storage), config);

        let result = gc.clean_pending_receipts(date).await.expect("clean");

        assert_eq!(result.deleted, 0);
        assert_eq!(result.skipped, 0);
        assert_eq!(result.files_scanned, 1);

        assert!(storage.head(&path).await.expect("head").is_some());
    }
}
